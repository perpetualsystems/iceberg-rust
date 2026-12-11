// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};

use crate::delete_file_index::DeleteFileIndex;
use crate::expr::BoundPredicate;
use crate::io::object_cache::ObjectCache;
use crate::runtime::RuntimeHandle;
use crate::scan::{
    BoundPredicates, ExpressionEvaluatorCache, FileScanTask, ManifestEvaluatorCache,
    PartitionFilterCache,
};
use crate::spec::{
    ManifestContentType, ManifestEntryRef, ManifestFile, ManifestList, NameMapping,
    PartitionSpecRef, SchemaRef, SnapshotRef, StructType, TableMetadataRef,
};
use crate::util::snapshot::ancestors_between;
use crate::{Error, ErrorKind, Result};

const MANIFEST_ENTRY_BATCH_SIZE: usize = 32;

pub(super) enum ManifestEntryBatch {
    Single(ManifestEntryContext),
    Batch(Vec<ManifestEntryContext>),
}

impl ManifestEntryBatch {
    pub(super) fn into_entries(self) -> impl Iterator<Item = ManifestEntryContext> {
        let (single, batch) = match self {
            Self::Single(entry) => (Some(entry), Vec::new()),
            Self::Batch(entries) => (None, entries),
        };
        single.into_iter().chain(batch)
    }
}

/// Unique data manifests in newest-snapshot-first order and the snapshots
/// whose added entries belong to the incremental scan.
#[derive(Debug)]
pub(super) struct IncrementalManifests {
    pub(super) entries: Vec<ManifestFile>,
    pub(super) snapshot_ids: Arc<HashSet<i64>>,
}

/// Wraps a [`ManifestFile`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestFileContext {
    manifest_file: ManifestFile,

    sender: Sender<ManifestEntryBatch>,

    field_ids: Arc<Vec<i32>>,
    bound_predicates: Option<Arc<BoundPredicates>>,
    object_cache: Arc<ObjectCache>,
    snapshot_schema: SchemaRef,
    expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    delete_file_index: DeleteFileIndex,
    name_mapping: Option<Arc<NameMapping>>,
    case_sensitive: bool,
    partition_spec: Option<PartitionSpecRef>,
    unified_partition_type: Option<Arc<StructType>>,
    incremental_snapshot_ids: Option<Arc<HashSet<i64>>>,
}

/// Wraps a [`ManifestEntryRef`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestEntryContext {
    pub manifest_entry: ManifestEntryRef,

    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    pub field_ids: Arc<Vec<i32>>,
    pub bound_predicates: Option<Arc<BoundPredicates>>,
    pub partition_spec_id: i32,
    pub snapshot_schema: SchemaRef,
    pub delete_file_index: DeleteFileIndex,
    pub name_mapping: Option<Arc<NameMapping>>,
    pub case_sensitive: bool,
    pub partition_spec: Option<PartitionSpecRef>,
    pub unified_partition_type: Option<Arc<StructType>>,
}

impl ManifestFileContext {
    /// Consumes this [`ManifestFileContext`], fetching its Manifest from FileIO and then
    /// streaming its constituent [`ManifestEntries`] to the channel provided in the context
    pub(crate) async fn fetch_manifest_and_stream_manifest_entries(
        self,
        cpu: &RuntimeHandle,
        batch_entries: bool,
    ) -> Result<()> {
        let ManifestFileContext {
            object_cache,
            manifest_file,
            bound_predicates,
            snapshot_schema,
            field_ids,
            mut sender,
            expression_evaluator_cache,
            delete_file_index,
            name_mapping,
            case_sensitive,
            partition_spec,
            unified_partition_type,
            incremental_snapshot_ids,
        } = self;

        let manifest = object_cache
            .get_manifest_with_cpu(&manifest_file, Some(cpu))
            .await?;

        let mut entries = manifest
            .entries()
            .iter()
            .filter(|manifest_entry| {
                !incremental_snapshot_ids.as_ref().is_some_and(|ids| {
                    manifest_entry.status() != crate::spec::ManifestStatus::Added
                        || manifest_entry.data_file().content_type()
                            != crate::spec::DataContentType::Data
                        || manifest_entry
                            .snapshot_id()
                            .is_some_and(|id| !ids.contains(&id))
                })
            })
            .map(|manifest_entry| ManifestEntryContext {
                manifest_entry: manifest_entry.clone(),
                expression_evaluator_cache: expression_evaluator_cache.clone(),
                field_ids: field_ids.clone(),
                partition_spec_id: manifest_file.partition_spec_id,
                bound_predicates: bound_predicates.clone(),
                snapshot_schema: snapshot_schema.clone(),
                delete_file_index: delete_file_index.clone(),
                name_mapping: name_mapping.clone(),
                case_sensitive,
                partition_spec: partition_spec.clone(),
                unified_partition_type: unified_partition_type.clone(),
            });

        let send_error = |_| Error::new(ErrorKind::Unexpected, "mpsc channel SendError");
        if batch_entries {
            loop {
                let mut batch = Vec::with_capacity(MANIFEST_ENTRY_BATCH_SIZE);
                batch.extend(entries.by_ref().take(MANIFEST_ENTRY_BATCH_SIZE));
                if batch.is_empty() {
                    break;
                }
                sender
                    .send(ManifestEntryBatch::Batch(batch))
                    .map_err(send_error)
                    .await?;
            }
        } else {
            for entry in entries {
                sender
                    .send(ManifestEntryBatch::Single(entry))
                    .map_err(send_error)
                    .await?;
            }
        }

        Ok(())
    }
}

impl ManifestEntryContext {
    /// consume this `ManifestEntryContext`, returning a `FileScanTask`
    /// created from it
    pub(crate) async fn into_file_scan_task(self) -> Result<FileScanTask> {
        let deletes = self
            .delete_file_index
            .get_deletes_for_data_file(
                self.manifest_entry.data_file(),
                self.manifest_entry.sequence_number(),
            )
            .await?;

        FileScanTask::builder()
            .with_file_size_in_bytes(self.manifest_entry.file_size_in_bytes())
            .with_start(0)
            .with_length(self.manifest_entry.file_size_in_bytes())
            .with_record_count(Some(self.manifest_entry.record_count()))
            .with_first_row_id(self.manifest_entry.data_file().first_row_id())
            .with_data_sequence_number(self.manifest_entry.sequence_number())
            .with_data_file_path(self.manifest_entry.file_path().to_string())
            .with_data_file_format(self.manifest_entry.file_format())
            .with_schema(self.snapshot_schema)
            .with_project_field_ids(self.field_ids.to_vec())
            .with_predicate(
                self.bound_predicates
                    .map(|x| x.as_ref().snapshot_bound_predicate.clone()),
            )
            .with_deletes(deletes)
            .with_partition(Some(self.manifest_entry.data_file.partition.clone()))
            .with_partition_spec(self.partition_spec.clone())
            .with_name_mapping(self.name_mapping)
            .with_unified_partition_type(self.unified_partition_type.clone())
            .with_column_sizes(Some(self.manifest_entry.data_file().column_sizes().clone()))
            .with_null_value_counts(
                (!self
                    .manifest_entry
                    .data_file()
                    .null_value_counts()
                    .is_empty())
                .then(|| self.manifest_entry.data_file().null_value_counts().clone()),
            )
            .with_split_offsets(
                self.manifest_entry
                    .data_file()
                    .split_offsets()
                    .map(|offsets| offsets.to_vec()),
            )
            .with_lower_bounds(
                (!self.manifest_entry.data_file().lower_bounds().is_empty())
                    .then(|| self.manifest_entry.data_file().lower_bounds().clone()),
            )
            .with_upper_bounds(
                (!self.manifest_entry.data_file().upper_bounds().is_empty())
                    .then(|| self.manifest_entry.data_file().upper_bounds().clone()),
            )
            .with_sort_order_id(self.manifest_entry.data_file().sort_order_id())
            .with_case_sensitive(self.case_sensitive)
            .with_key_metadata(self.manifest_entry.data_file.key_metadata().map(Box::from))
            .build()
    }
}

/// PlanContext wraps a [`SnapshotRef`] alongside all the other
/// objects that are required to perform a scan file plan.
#[derive(Debug)]
pub(crate) struct PlanContext {
    pub snapshot: SnapshotRef,

    pub table_metadata: TableMetadataRef,
    pub snapshot_schema: SchemaRef,
    pub case_sensitive: bool,
    pub snapshot_bound_predicate: Option<Arc<BoundPredicate>>,
    pub object_cache: Arc<ObjectCache>,
    pub field_ids: Arc<Vec<i32>>,
    pub name_mapping: Option<Arc<NameMapping>>,

    pub partition_filter_cache: Arc<PartitionFilterCache>,
    pub manifest_evaluator_cache: Arc<ManifestEvaluatorCache>,
    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,

    pub unified_partition_type: Option<Arc<StructType>>,
    pub paged_delete_index: Arc<OnceLock<DeleteFileIndex>>,
    pub(super) incremental: Option<IncrementalScan>,
}

#[derive(Debug)]
pub(super) struct IncrementalScan {
    pub(super) start: super::IncrementalStart,
    pub(super) manifests: tokio::sync::OnceCell<IncrementalManifests>,
}

impl PlanContext {
    pub(crate) async fn get_manifest_list(&self) -> Result<Arc<ManifestList>> {
        self.object_cache
            .as_ref()
            .get_manifest_list(&self.snapshot, &self.table_metadata)
            .await
    }

    /// Returns the partition filter for a manifest. See [`PartitionFilterCache::get`] for the
    /// always-true fallback when the manifest's spec cannot be resolved against the scan schema.
    fn get_partition_filter(
        &self,
        spec_id: i32,
        snapshot_predicate: &BoundPredicate,
    ) -> Result<Arc<BoundPredicate>> {
        self.partition_filter_cache.get(
            spec_id,
            &self.table_metadata,
            &self.snapshot_schema,
            self.case_sensitive,
            snapshot_predicate,
        )
    }

    pub(super) async fn plan_manifest_contexts(
        &self,
        next_manifest: Option<usize>,
        max_manifests: Option<NonZeroUsize>,
        data_sender: &Sender<ManifestEntryBatch>,
        delete_sender: Option<&Sender<ManifestEntryBatch>>,
        delete_index: &DeleteFileIndex,
    ) -> Result<(Vec<ManifestFileContext>, Option<usize>, bool)> {
        let mut contexts = Vec::new();
        if let Some(scan) = &self.incremental
            && max_manifests.is_none()
            && scan.manifests.get().is_none()
        {
            // Without a page boundary, prune each manifest as we encounter it.
            self.visit_incremental_manifests(scan.start.exclusive_bound(), |manifest, ids| {
                self.append_manifest_context(
                    &mut contexts,
                    manifest,
                    data_sender,
                    delete_index,
                    Some(ids),
                )
            })
            .await?;
            // The incremental manifest walk rejects delete manifests.
            return Ok((contexts, None, true));
        }

        let snapshot_list;
        let incremental = self.incremental_manifests().await?;
        let entries = if let Some(manifests) = incremental {
            manifests.entries.as_slice()
        } else {
            snapshot_list = self.get_manifest_list().await?;
            snapshot_list.entries()
        };
        let start = next_manifest.unwrap_or(0);
        if next_manifest.is_some() && start >= entries.len() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Scan cursor is outside the manifest list",
            ));
        }

        // Snapshot deletes can apply outside their page. Schedule them first
        // so blocked data entries cannot prevent the index from completing.
        if let Some(sender) = delete_sender {
            for manifest in entries
                .iter()
                .filter(|m| m.content == ManifestContentType::Deletes)
            {
                self.append_manifest_context(&mut contexts, manifest, sender, delete_index, None)?;
            }
        }
        let delete_count = contexts.len();
        let page_size = max_manifests.map_or(usize::MAX, NonZeroUsize::get);
        let mut end = start;
        for range in entries[start..].chunks(page_size) {
            for manifest in range
                .iter()
                .filter(|m| m.content == ManifestContentType::Data)
            {
                self.append_manifest_context(
                    &mut contexts,
                    manifest,
                    data_sender,
                    delete_index,
                    incremental.map(|m| &m.snapshot_ids),
                )?;
            }
            end += range.len();
            if contexts.len() > delete_count || self.snapshot_bound_predicate.is_none() {
                break;
            }
        }
        // Delete manifests can affect every page, including pages that reuse an
        // already-built index. Keep per-entry scheduling for those snapshots.
        let batch_entries = entries
            .iter()
            .all(|manifest| manifest.content != ManifestContentType::Deletes);
        Ok((
            contexts,
            (end < entries.len()).then_some(end),
            batch_entries,
        ))
    }

    fn append_manifest_context(
        &self,
        contexts: &mut Vec<ManifestFileContext>,
        manifest_file: &ManifestFile,
        sender: &Sender<ManifestEntryBatch>,
        delete_file_index: &DeleteFileIndex,
        incremental_snapshot_ids: Option<&Arc<HashSet<i64>>>,
    ) -> Result<()> {
        let bound_predicates = if let Some(filter) = &self.snapshot_bound_predicate {
            let partition_filter =
                self.get_partition_filter(manifest_file.partition_spec_id, filter)?;
            if !self
                .manifest_evaluator_cache
                .get(manifest_file.partition_spec_id, partition_filter.clone())
                .eval(manifest_file)?
            {
                return Ok(());
            }
            Some(Arc::new(BoundPredicates {
                partition_bound_predicate: partition_filter.as_ref().clone(),
                snapshot_bound_predicate: filter.as_ref().clone(),
            }))
        } else {
            None
        };

        contexts.push(ManifestFileContext {
            manifest_file: manifest_file.clone(),
            bound_predicates,
            sender: sender.clone(),
            object_cache: self.object_cache.clone(),
            snapshot_schema: self.snapshot_schema.clone(),
            field_ids: self.field_ids.clone(),
            expression_evaluator_cache: self.expression_evaluator_cache.clone(),
            delete_file_index: delete_file_index.clone(),
            name_mapping: self.name_mapping.clone(),
            case_sensitive: self.case_sensitive,
            partition_spec: self
                .table_metadata
                .partition_spec_by_id(manifest_file.partition_spec_id)
                .cloned(),
            unified_partition_type: self.unified_partition_type.clone(),
            incremental_snapshot_ids: incremental_snapshot_ids.cloned(),
        });
        Ok(())
    }

    async fn incremental_manifests(&self) -> Result<Option<&IncrementalManifests>> {
        let Some(scan) = &self.incremental else {
            return Ok(None);
        };
        let manifests = scan
            .manifests
            .get_or_try_init(|| async {
                let mut entries = Vec::new();
                let snapshot_ids = self
                    .visit_incremental_manifests(scan.start.exclusive_bound(), |manifest, _| {
                        entries.push(manifest.clone());
                        Ok(())
                    })
                    .await?;
                Ok::<_, Error>(IncrementalManifests {
                    entries,
                    snapshot_ids,
                })
            })
            .await?;
        Ok(Some(manifests))
    }

    async fn visit_incremental_manifests(
        &self,
        from_snapshot_id: Option<i64>,
        mut visit: impl FnMut(&ManifestFile, &Arc<HashSet<i64>>) -> Result<()>,
    ) -> Result<Arc<HashSet<i64>>> {
        let snapshots: Vec<SnapshotRef> = ancestors_between(
            &self.table_metadata,
            self.snapshot.snapshot_id(),
            from_snapshot_id,
        )
        .filter(|snapshot| {
            matches!(
                snapshot.summary().operation,
                crate::spec::Operation::Append | crate::spec::Operation::Overwrite
            )
        })
        .collect();
        let snapshot_ids: Arc<HashSet<i64>> = Arc::new(
            snapshots
                .iter()
                .map(|snapshot| snapshot.snapshot_id())
                .collect(),
        );
        // ⚠️ Each snapshot's list repeats every manifest an earlier one added
        // that it kept, so a manifest added inside the range turns up once per
        // later snapshot in it as well. Its files must be read once.
        //
        // Keyed on the path alone, so each manifest is planned once, from the
        // newest list in the range that holds it. A writer that re-adds a
        // manifest it removed, under a second snapshot, is read once too --
        // as Java's incremental reader does, and Iceberg discourages
        // re-adding removed files.
        //
        // Every list is still walked rather than only `to_snapshot_id`'s: a
        // merging append rewrites earlier manifests into one of its own, where
        // their files are no longer `Added`, so only the list of the snapshot
        // that added a file still holds it as added.
        let mut seen_manifests = HashSet::new();
        for snapshot in snapshots {
            let manifest_list = self
                .object_cache
                .get_manifest_list(&snapshot, &self.table_metadata)
                .await?;
            for manifest_file in manifest_list.entries() {
                if !snapshot_ids.contains(&manifest_file.added_snapshot_id) {
                    continue;
                }
                if !seen_manifests.insert(manifest_file.manifest_path.clone()) {
                    continue;
                }
                if manifest_file.content == ManifestContentType::Deletes {
                    return Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        "Incremental scan does not support delete manifests",
                    ));
                }
                if manifest_file.has_added_files() {
                    visit(manifest_file, &snapshot_ids)?;
                }
            }
        }
        Ok(snapshot_ids)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::TryStreamExt;

    use crate::ErrorKind;
    use crate::expr::Reference;
    use crate::scan::{FileScanCursor, FileScanTaskStream};
    use crate::spec::{
        Datum, Literal, ManifestFile, ManifestListWriter, Operation, Schema, Snapshot, Struct,
    };
    use crate::table::Table;
    use crate::transaction::tests::{
        append_files, apply_updates_to_table, make_data_file, make_v1_table, make_v2_minimal_table,
        merge_append_files,
    };
    use crate::transaction::{Transaction, TransactionAction};

    fn head(table: &Table) -> i64 {
        table.metadata().current_snapshot_id().unwrap()
    }

    fn without_cache(table: &Table) -> Table {
        Table::builder()
            .metadata(table.metadata_ref())
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .runtime(table.runtime().clone())
            .disable_cache()
            .build()
            .unwrap()
    }

    /// `table` with snapshot `id` changed by `change`, for histories the
    /// transaction actions do not write.
    fn with_snapshot(table: &Table, id: i64, change: impl FnOnce(&mut Snapshot)) -> Table {
        let mut metadata = table.metadata().clone();
        let mut snapshot = (*metadata.snapshots[&id]).clone();
        change(&mut snapshot);
        metadata.snapshots.insert(id, Arc::new(snapshot));
        table.clone().with_metadata(Arc::new(metadata))
    }

    async fn rewrite(table: Table, from: &str, to: &str) -> Table {
        let action = Transaction::new(&table)
            .rewrite_files()
            .delete_files(vec![make_data_file(&table, from, 1)])
            .add_files(vec![make_data_file(&table, to, 1)]);
        let updates = Arc::new(action)
            .commit(&table)
            .await
            .unwrap()
            .take_updates();
        apply_updates_to_table(&table, &updates)
    }

    async fn paths(tasks: FileScanTaskStream) -> Vec<String> {
        let mut paths: Vec<_> = tasks
            .map_ok(|task| task.data_file_path().to_string())
            .try_collect()
            .await
            .unwrap();
        paths.sort();
        paths
    }

    /// Check both planning APIs against each history's expected file paths,
    /// including duplicates. Rebuild the scan between one-manifest pages.
    async fn planned(table: &Table, from: i64, to: i64) -> Vec<String> {
        let scan = || {
            table
                .scan()
                .from_snapshot_id(from)
                .to_snapshot_id(to)
                .build()
                .unwrap()
        };
        let expected = paths(scan().plan_files().await.unwrap()).await;
        let mut paged = Vec::new();
        let mut cursor = None;
        loop {
            let page = scan()
                .plan_files_page(cursor, 1.try_into().unwrap())
                .await
                .unwrap();
            paged.extend(paths(page.tasks).await);
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        paged.sort();
        assert_eq!(paged, expected);
        paged
    }

    async fn append_one(table: Table, path: &str) -> Table {
        let file = make_data_file(&table, path, 1);
        append_files(table, vec![file]).await
    }

    #[tokio::test]
    async fn snapshot_planning_keeps_the_final_partial_batch() {
        let table = make_v2_minimal_table();
        let count = 2 * super::MANIFEST_ENTRY_BATCH_SIZE + 3;
        let expected: Vec<_> = (0..count).map(|index| format!("file-{index:03}")).collect();
        let files = expected
            .iter()
            .map(|path| make_data_file(&table, path, 1))
            .collect();
        let table = append_files(table, files).await;
        let scan = table.scan().with_concurrency_limit(1).build().unwrap();
        let page = scan
            .plan_files_page(None, 1.try_into().unwrap())
            .await
            .unwrap();
        assert!(page.next_cursor.is_none());
        assert_eq!(paths(page.tasks).await, expected);
    }

    #[tokio::test]
    async fn unpaged_incremental_scan_prunes_without_building_the_page_index() {
        let table = append_one(make_v2_minimal_table(), "matching").await;
        let mut other = make_data_file(&table, "other", 1);
        other.partition = Struct::from_iter([Some(Literal::long(100))]);
        let table = append_files(table, vec![other]).await;
        let table = without_cache(&table);
        let end = table.metadata().current_snapshot().unwrap();
        let list = table.manifest_list_reader(end).load().await.unwrap();
        let other_manifest = list
            .entries()
            .iter()
            .find(|manifest| manifest.added_snapshot_id == end.snapshot_id())
            .expect("the second append added a manifest for other");
        // Opening this manifest would fail before file-level pruning could run.
        table
            .file_io()
            .delete(&other_manifest.manifest_path)
            .await
            .unwrap();
        let scan = table
            .scan()
            .to_snapshot_id(head(&table))
            .with_filter(Reference::new("x").equal_to(Datum::long(300)))
            .build()
            .unwrap();
        assert_eq!(paths(scan.plan_files().await.unwrap()).await, ["matching"]);
        let incremental = scan
            .plan_context
            .as_ref()
            .unwrap()
            .incremental
            .as_ref()
            .unwrap();
        assert!(incremental.manifests.get().is_none());
    }

    #[tokio::test]
    async fn incremental_cursor_pins_both_ends_across_cold_resumes() {
        let table = append_one(make_v2_minimal_table(), "seed").await;
        let seed = head(&table);
        let table = append_one(table, "a").await;
        let a = head(&table);
        let table = append_one(table, "b").await;
        let table = append_one(table, "c").await;
        let end = head(&table);
        let one = 1.try_into().unwrap();
        let scan = table
            .scan()
            .from_snapshot_id(seed)
            .to_snapshot_id(end)
            .build()
            .unwrap();
        let page = scan.plan_files_page(None, one).await.unwrap();
        let mut files = paths(page.tasks).await;
        assert_eq!(files.len(), 1);
        let cursor: FileScanCursor =
            serde_json::from_slice(&serde_json::to_vec(&page.next_cursor.unwrap()).unwrap())
                .unwrap();

        let table = append_one(table, "beyond the range").await;
        for builder in [
            table.scan().snapshot_id(end),
            table.scan().to_snapshot_id(end),
            // Offset 1 is valid in both ranges, so only the lower bound differs.
            table.scan().from_snapshot_id(a).to_snapshot_id(end),
            table
                .scan()
                .from_snapshot_id(seed)
                .to_snapshot_id(head(&table)),
        ] {
            let err = builder
                .build()
                .unwrap()
                .plan_files_page(Some(cursor), one)
                .await
                .err()
                .unwrap();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
        }
        let scan = table
            .scan()
            .from_snapshot_id(seed)
            .to_snapshot_id(cursor.snapshot_id())
            .build()
            .unwrap();
        let last = scan
            .plan_files_page(Some(cursor), 4.try_into().unwrap())
            .await
            .unwrap();
        assert!(last.next_cursor.is_none());
        files.extend(paths(last.tasks).await);
        files.sort();
        assert_eq!(files, ["a", "b", "c"]);

        let unbounded = table.scan().to_snapshot_id(end).build().unwrap();
        let first = unbounded.plan_files_page(None, one).await.unwrap();
        let mut all = paths(first.tasks).await;
        let cursor = first.next_cursor.unwrap();
        let last = unbounded
            .plan_files_page(Some(cursor), 3.try_into().unwrap())
            .await
            .unwrap();
        assert!(last.next_cursor.is_none());
        all.extend(paths(last.tasks).await);
        all.sort();
        assert_eq!(all, ["a", "b", "c", "seed"]);

        let mut expired = table.metadata().clone();
        expired.snapshots.remove(&seed);
        let table = table.with_metadata(Arc::new(expired));
        let scan = table.scan().to_snapshot_id(end).build().unwrap();
        assert_eq!(
            scan.plan_files_page(Some(cursor), one)
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::DataInvalid
        );
    }

    #[tokio::test]
    async fn paged_scans_resume_only_with_the_original_fallback_schema() {
        let table = append_one(make_v2_minimal_table(), "a").await;
        let table = append_one(table, "b").await;
        let end = head(&table);
        let table = with_snapshot(&table, end, |snapshot| snapshot.schema_id = None);

        // Keep both field IDs but swap their names. The same filter still binds.
        let mut fields = table
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .to_vec();
        Arc::make_mut(&mut fields[1]).name = "z".to_string();
        Arc::make_mut(&mut fields[2]).name = "y".to_string();
        let renamed = Schema::builder().with_fields(fields).build().unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(renamed)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let changed_table = table.clone().with_metadata(Arc::new(metadata));

        for incremental in [false, true] {
            let scan = |table: &Table| {
                let builder = table
                    .scan()
                    .with_filter(Reference::new("y").equal_to(Datum::long(7)));
                if incremental {
                    builder.to_snapshot_id(end)
                } else {
                    builder.snapshot_id(end)
                }
                .build()
                .unwrap()
            };
            let one = 1.try_into().unwrap();
            let first = scan(&table).plan_files_page(None, one).await.unwrap();
            let mut files = paths(first.tasks).await;
            assert_eq!(files.len(), 1);
            let cursor: FileScanCursor =
                serde_json::from_slice(&serde_json::to_vec(&first.next_cursor.unwrap()).unwrap())
                    .unwrap();

            let second = scan(&table)
                .plan_files_page(Some(cursor), one)
                .await
                .unwrap();
            assert!(second.next_cursor.is_none());
            files.extend(paths(second.tasks).await);
            files.sort();
            assert_eq!(files, ["a", "b"]);

            let err = scan(&changed_table)
                .plan_files_page(Some(cursor), one)
                .await
                .err()
                .expect("resuming would bind y to a different field");
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("schema"));
        }
    }

    #[tokio::test]
    async fn incremental_planners_skip_known_zero_additions_and_read_unknown_counts() {
        let table = append_one(make_v1_table(), "added.parquet").await;
        let end = table.metadata().current_snapshot().unwrap();
        let list = table.manifest_list_reader(end).load().await.unwrap();
        let mut added = list.entries()[0].clone();
        // V1 lists may omit the count even when the manifest contains additions.
        added.added_files_count = None;
        // No backing file: opening this existing-only manifest would fail the scan.
        let existing_only = ManifestFile {
            manifest_path: format!("{}.unavailable", added.manifest_path),
            added_files_count: Some(0),
            added_rows_count: Some(0),
            existing_files_count: Some(1),
            existing_rows_count: Some(1),
            ..added.clone()
        };
        let list_path = format!("{}.counts.avro", end.manifest_list());
        let output = table.file_io().new_output(&list_path).unwrap();
        let mut writer =
            ManifestListWriter::v1(output.writer().await.unwrap(), end.snapshot_id(), None);
        writer
            .add_manifests([existing_only, added].into_iter())
            .unwrap();
        writer.close().await.unwrap();
        let end_id = end.snapshot_id();
        let table = with_snapshot(&table, end_id, |s| s.manifest_list = list_path);
        let scan = table.scan().to_snapshot_id(end_id).build().unwrap();

        assert_eq!(paths(scan.plan_files().await.unwrap()).await, [
            "added.parquet"
        ]);
        let page = scan
            .plan_files_page(None, 1.try_into().unwrap())
            .await
            .unwrap();
        assert_eq!(paths(page.tasks).await, ["added.parquet"]);
        assert!(page.next_cursor.is_none());
    }

    #[tokio::test]
    async fn incremental_pages_read_only_the_selected_manifests_and_retry() {
        let table = append_one(make_v2_minimal_table(), "a").await;
        let table = append_one(table, "b").await;
        let table = without_cache(&table);
        let end = table.metadata().current_snapshot().unwrap();
        let manifests = table.manifest_list_reader(end).load().await.unwrap();
        assert_eq!(manifests.entries().len(), 2);
        let later = &manifests.entries()[1].manifest_path;
        let io = table.file_io();
        let bytes = io.new_input(later).unwrap().read().await.unwrap();
        io.delete(later).await.unwrap();

        let scan = table
            .scan()
            .to_snapshot_id(end.snapshot_id())
            .build()
            .unwrap();
        let one = 1.try_into().unwrap();
        let first = scan.plan_files_page(None, one).await.unwrap();
        let mut files = paths(first.tasks).await;
        assert_eq!(files.len(), 1);
        let cursor = first.next_cursor.unwrap();

        // The same scan has already indexed the lists. The missing second
        // manifest fails only its own page, and the input cursor can retry it.
        io.delete(end.manifest_list()).await.unwrap();
        let second = scan.plan_files_page(Some(cursor), one).await.unwrap();
        assert!(second.tasks.try_collect::<Vec<_>>().await.is_err());
        io.new_output(later).unwrap().write(bytes).await.unwrap();
        let retry = scan.plan_files_page(Some(cursor), one).await.unwrap();
        assert!(retry.next_cursor.is_none());
        files.extend(paths(retry.tasks).await);
        files.sort();
        assert_eq!(files, ["a", "b"]);
    }

    #[tokio::test]
    async fn an_incremental_scan_plans_each_appended_file_once() {
        let table = make_v2_minimal_table();
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/1.parquet",
            1,
        )])
        .await;
        let first = head(&table);
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/2.parquet",
            1,
        )])
        .await;
        let second = head(&table);
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/3.parquet",
            1,
        )])
        .await;
        let third = head(&table);

        assert_eq!(planned(&table, first, third).await, vec![
            "data/2.parquet",
            "data/3.parquet"
        ]);
        assert_eq!(planned(&table, first, second).await, vec!["data/2.parquet"]);
        assert_eq!(planned(&table, third, third).await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn an_incremental_scan_finds_files_a_merging_append_rewrote() {
        let table = make_v2_minimal_table();
        let updates = Arc::new(Transaction::new(&table).update_table_properties().set(
            "commit.manifest.min-count-to-merge".to_string(),
            "2".to_string(),
        ))
        .commit(&table)
        .await
        .unwrap()
        .take_updates();
        let table = apply_updates_to_table(&table, &updates);

        let table = merge_append_files(table.clone(), vec![make_data_file(
            &table,
            "data/1.parquet",
            1,
        )])
        .await;
        let first = head(&table);
        let table = merge_append_files(table.clone(), vec![make_data_file(
            &table,
            "data/2.parquet",
            1,
        )])
        .await;
        let second = head(&table);
        let table = merge_append_files(table.clone(), vec![make_data_file(
            &table,
            "data/3.parquet",
            1,
        )])
        .await;
        let third = head(&table);

        // Precondition: the last append merged what came before into one
        // manifest, so its own list no longer holds `2` as added.
        let manifests = table
            .manifest_list_reader(table.metadata().current_snapshot().unwrap())
            .load()
            .await
            .unwrap();
        assert_eq!(manifests.entries().len(), 1);

        // The range walk sees the merged manifest before it needs the older list.
        let scan = table
            .scan()
            .from_snapshot_id(first)
            .to_snapshot_id(third)
            .build()
            .unwrap();
        let older_list = table
            .metadata()
            .snapshot_by_id(second)
            .unwrap()
            .manifest_list();
        let io = table.file_io();
        let saved = io.new_input(older_list).unwrap().read().await.unwrap();
        io.delete(older_list).await.unwrap();

        let two = 2.try_into().unwrap();
        let err = scan
            .plan_files_page(None, two)
            .await
            .err()
            .expect("older manifest list is missing");
        assert!(err.to_string().contains(older_list), "{err}");

        io.new_output(older_list)
            .unwrap()
            .write(saved)
            .await
            .unwrap();
        let retry = scan.plan_files_page(None, two).await.unwrap();
        let expected = ["data/2.parquet", "data/3.parquet"];
        assert_eq!(paths(retry.tasks).await, expected);
        assert!(retry.next_cursor.is_none());

        assert_eq!(planned(&table, first, third).await, expected);
    }

    /// Files an append or an overwrite added are read, and a replace --
    /// compaction -- is skipped, so `c` is not.
    #[tokio::test]
    async fn an_incremental_scan_reads_appends_and_overwrites_but_not_replaces() {
        let table = make_v2_minimal_table();
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/seed.parquet",
            1,
        )])
        .await;
        let before = head(&table);
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/a.parquet",
            1,
        )])
        .await;
        // A replace of `a` by `b`, recorded as the overwrite it stands for:
        // no action here writes a data-only overwrite.
        let table = rewrite(table, "data/a.parquet", "data/b.parquet").await;
        let table = with_snapshot(&table, head(&table), |snapshot| {
            snapshot.summary.operation = Operation::Overwrite;
        });
        let table = rewrite(table, "data/b.parquet", "data/c.parquet").await;
        assert_eq!(
            table
                .metadata()
                .current_snapshot()
                .unwrap()
                .summary()
                .operation,
            Operation::Replace
        );

        assert_eq!(planned(&table, before, head(&table)).await, vec![
            "data/a.parquet",
            "data/b.parquet"
        ]);
    }

    /// The schema id is optional on a snapshot, and a range loads the list of
    /// every snapshot in it -- not only the end's, which a full scan reads.
    #[tokio::test]
    async fn an_incremental_scan_reads_across_a_snapshot_without_a_schema_id() {
        let table = make_v2_minimal_table();
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/1.parquet",
            1,
        )])
        .await;
        let first = head(&table);
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/2.parquet",
            1,
        )])
        .await;
        let table = with_snapshot(&table, head(&table), |snapshot| snapshot.schema_id = None);
        let table = append_files(table.clone(), vec![make_data_file(
            &table,
            "data/3.parquet",
            1,
        )])
        .await;
        assert!(
            table
                .metadata()
                .current_snapshot()
                .unwrap()
                .schema_id()
                .is_some()
        );

        assert_eq!(planned(&table, first, head(&table)).await, vec![
            "data/2.parquet",
            "data/3.parquet"
        ]);
    }
}
