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
use std::sync::Arc;

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};

use crate::delete_file_index::DeleteFileIndex;
use crate::expr::{Bind, BoundPredicate, Predicate};
use crate::io::object_cache::ObjectCache;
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

/// Predicate applied to individual manifest entries during a scan.
type ManifestEntryFilterFn = dyn Fn(&ManifestEntryRef) -> bool + Send + Sync;

/// Wraps a [`ManifestFile`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestFileContext {
    manifest_file: ManifestFile,

    sender: Sender<ManifestEntryContext>,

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
    filter_fn: Option<Arc<ManifestEntryFilterFn>>,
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
    pub(crate) async fn fetch_manifest_and_stream_manifest_entries(self) -> Result<()> {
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
            filter_fn,
        } = self;

        let manifest = object_cache.get_manifest(&manifest_file).await?;

        for manifest_entry in manifest
            .entries()
            .iter()
            .filter(|entry| filter_fn.as_ref().is_none_or(|filter| filter(entry)))
        {
            let manifest_entry_context = ManifestEntryContext {
                // TODO: refactor to avoid the expensive ManifestEntry clone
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
            };

            sender
                .send(manifest_entry_context)
                .map_err(|_| Error::new(ErrorKind::Unexpected, "mpsc channel SendError"))
                .await?;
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
    pub predicate: Option<Arc<Predicate>>,
    pub snapshot_bound_predicate: Option<Arc<BoundPredicate>>,
    pub object_cache: Arc<ObjectCache>,
    pub field_ids: Arc<Vec<i32>>,
    pub name_mapping: Option<Arc<NameMapping>>,

    pub partition_filter_cache: Arc<PartitionFilterCache>,
    pub manifest_evaluator_cache: Arc<ManifestEvaluatorCache>,
    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,

    pub unified_partition_type: Option<Arc<StructType>>,
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: Option<i64>,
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
    fn get_partition_filter(&self, manifest_file: &ManifestFile) -> Result<Arc<BoundPredicate>> {
        let partition_spec_id = manifest_file.partition_spec_id;

        let partition_filter = self.partition_filter_cache.get(
            partition_spec_id,
            &self.table_metadata,
            &self.snapshot_schema,
            self.case_sensitive,
            self.predicate
                .as_ref()
                .ok_or(Error::new(
                    ErrorKind::Unexpected,
                    "Expected a predicate but none present",
                ))?
                .as_ref()
                .bind(self.snapshot_schema.clone(), self.case_sensitive)?,
        )?;

        Ok(partition_filter)
    }

    pub(crate) fn build_manifest_file_contexts(
        &self,
        manifest_list: Arc<ManifestList>,
        tx_data: Sender<ManifestEntryContext>,
        delete_file_idx: DeleteFileIndex,
        delete_file_tx: Sender<ManifestEntryContext>,
    ) -> Result<Box<impl Iterator<Item = Result<ManifestFileContext>> + 'static>> {
        let mut manifest_files = manifest_list.entries().iter().collect::<Vec<_>>();
        // Sort manifest files to process delete manifests first.
        // This avoids a deadlock where the producer blocks on sending data manifest entries
        // (because the data channel is full) while the delete manifest consumer is waiting
        // for delete manifest entries (which haven't been produced yet).
        // By processing delete manifests first, we ensure the delete consumer can finish,
        // which then allows the data consumer to start draining the data channel.
        manifest_files.sort_by_key(|m| match m.content {
            ManifestContentType::Deletes => 0,
            ManifestContentType::Data => 1,
        });

        // TODO: Ideally we could ditch this intermediate Vec as we return an iterator.
        let mut filtered_mfcs = vec![];
        for manifest_file in manifest_files {
            let tx = if manifest_file.content == ManifestContentType::Deletes {
                delete_file_tx.clone()
            } else {
                tx_data.clone()
            };

            let partition_bound_predicate = if self.predicate.is_some() {
                let partition_bound_predicate = self.get_partition_filter(manifest_file)?;

                // evaluate the ManifestFile against the partition filter. Skip
                // if it cannot contain any matching rows
                if !self
                    .manifest_evaluator_cache
                    .get(
                        manifest_file.partition_spec_id,
                        partition_bound_predicate.clone(),
                    )
                    .eval(manifest_file)?
                {
                    continue;
                }

                Some(partition_bound_predicate)
            } else {
                None
            };

            let mfc = self.create_manifest_file_context(
                manifest_file,
                partition_bound_predicate,
                tx,
                delete_file_idx.clone(),
                None,
            );

            filtered_mfcs.push(Ok(mfc));
        }

        Ok(Box::new(filtered_mfcs.into_iter()))
    }

    fn create_manifest_file_context(
        &self,
        manifest_file: &ManifestFile,
        partition_filter: Option<Arc<BoundPredicate>>,
        sender: Sender<ManifestEntryContext>,
        delete_file_index: DeleteFileIndex,
        filter_fn: Option<Arc<ManifestEntryFilterFn>>,
    ) -> ManifestFileContext {
        let bound_predicates =
            if let (Some(ref partition_bound_predicate), Some(snapshot_bound_predicate)) =
                (partition_filter, &self.snapshot_bound_predicate)
            {
                Some(Arc::new(BoundPredicates {
                    partition_bound_predicate: partition_bound_predicate.as_ref().clone(),
                    snapshot_bound_predicate: snapshot_bound_predicate.as_ref().clone(),
                }))
            } else {
                None
            };

        ManifestFileContext {
            manifest_file: manifest_file.clone(),
            bound_predicates,
            sender,
            object_cache: self.object_cache.clone(),
            snapshot_schema: self.snapshot_schema.clone(),
            field_ids: self.field_ids.clone(),
            expression_evaluator_cache: self.expression_evaluator_cache.clone(),
            delete_file_index,
            name_mapping: self.name_mapping.clone(),
            case_sensitive: self.case_sensitive,
            partition_spec: self
                .table_metadata
                .partition_spec_by_id(manifest_file.partition_spec_id)
                .cloned(),
            unified_partition_type: self.unified_partition_type.clone(),
            filter_fn,
        }
    }

    pub(crate) async fn build_incremental_manifest_file_contexts(
        &self,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: i64,
        sender: Sender<ManifestEntryContext>,
        delete_file_index: DeleteFileIndex,
    ) -> Result<Vec<Result<ManifestFileContext>>> {
        let snapshots: Vec<SnapshotRef> =
            ancestors_between(&self.table_metadata, to_snapshot_id, from_snapshot_id)
                .filter(|snapshot| {
                    matches!(
                        snapshot.summary().operation,
                        crate::spec::Operation::Append | crate::spec::Operation::Overwrite
                    )
                })
                .collect();
        let snapshot_ids: HashSet<i64> = snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        let filter_snapshot_ids = snapshot_ids.clone();
        let filter_fn: Arc<ManifestEntryFilterFn> = Arc::new(move |entry| {
            matches!(entry.status(), crate::spec::ManifestStatus::Added)
                && matches!(
                    entry.data_file().content_type(),
                    crate::spec::DataContentType::Data
                )
                && entry
                    .snapshot_id()
                    .is_none_or(|id| filter_snapshot_ids.contains(&id))
        });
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
        let mut contexts = Vec::new();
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
                let partition_filter = if self.predicate.is_some() {
                    let predicate = self.get_partition_filter(manifest_file)?;
                    if !self
                        .manifest_evaluator_cache
                        .get(manifest_file.partition_spec_id, predicate.clone())
                        .eval(manifest_file)?
                    {
                        continue;
                    }
                    Some(predicate)
                } else {
                    None
                };
                contexts.push(Ok(self.create_manifest_file_context(
                    manifest_file,
                    partition_filter,
                    sender.clone(),
                    delete_file_index.clone(),
                    Some(filter_fn.clone()),
                )));
            }
        }
        Ok(contexts)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::TryStreamExt;

    use crate::spec::{Operation, Snapshot};
    use crate::table::Table;
    use crate::transaction::tests::{
        append_files, apply_updates_to_table, make_data_file, make_v2_minimal_table,
        merge_append_files,
    };
    use crate::transaction::{Transaction, TransactionAction};

    fn head(table: &Table) -> i64 {
        table.metadata().current_snapshot_id().unwrap()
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

    /// The data files an incremental scan from `from` to `to` plans, sorted,
    /// with any file planned twice listed twice.
    async fn planned(table: &Table, from: i64, to: i64) -> Vec<String> {
        let mut paths: Vec<String> = table
            .scan()
            .from_snapshot_id(from)
            .to_snapshot_id(to)
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .map_ok(|task| task.data_file_path().to_string())
            .try_collect()
            .await
            .unwrap();
        paths.sort();
        paths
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

        assert_eq!(planned(&table, first, third).await, vec![
            "data/2.parquet",
            "data/3.parquet"
        ]);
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
