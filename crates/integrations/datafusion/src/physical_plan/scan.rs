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

use std::pin::Pin;
use std::sync::Arc;
use std::vec;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::error::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, ExecutionPlan, Partitioning, PlanProperties};
use datafusion::prelude::Expr;
use futures::{Stream, TryStreamExt};
use iceberg::expr::Predicate;
use iceberg::table::Table;
use iceberg::{Error, ErrorKind};

use super::expr_to_predicate::convert_filters_to_predicate;
use crate::to_datafusion_error;

/// Manages the scanning process of an Iceberg [`Table`], encapsulating the
/// necessary details and computed properties required for execution planning.
#[derive(Debug)]
pub struct IcebergTableScan {
    /// A table in the catalog.
    table: Table,
    /// Snapshot of the table to scan.
    snapshot_id: Option<i64>,
    /// Exclusive start of an incremental scan, set by
    /// [`with_from_snapshot_id`](Self::with_from_snapshot_id).
    from_snapshot_id: Option<i64>,
    /// Caller-supplied table Arrow schema — forwarded to the underlying
    /// [`TableScanBuilder::with_arrow_schema`] so the reader produces Arrow
    /// types that match the caller's declaration (e.g. `Utf8View`) rather
    /// than the default Iceberg→Arrow mapping.
    table_arrow_schema: ArrowSchemaRef,
    /// Stores certain, often expensive to compute,
    /// plan properties used in query optimization.
    plan_properties: Arc<PlanProperties>,
    /// Projection column names, None means all columns
    projection: Option<Vec<String>>,
    /// Filters to apply to the table scan
    predicates: Option<Predicate>,
    /// Optional limit on the number of rows to return
    limit: Option<usize>,
}

impl IcebergTableScan {
    /// Creates a new [`IcebergTableScan`] object.
    pub fn new(
        table: Table,
        snapshot_id: Option<i64>,
        schema: ArrowSchemaRef,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Self {
        let output_schema = match projection {
            None => schema.clone(),
            Some(projection) => Arc::new(schema.project(projection).unwrap()),
        };
        let plan_properties = Self::compute_properties(output_schema.clone());
        let table_arrow_schema = schema.clone();
        let projection = get_column_names(schema, projection);
        let predicates = convert_filters_to_predicate(filters);

        Self {
            table,
            snapshot_id,
            from_snapshot_id: None,
            table_arrow_schema,
            plan_properties,
            projection,
            predicates,
            limit,
        }
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    /// Read only the data files added after `from_snapshot_id`, up to and
    /// including [`snapshot_id`](Self::snapshot_id) -- iceberg's incremental
    /// scan, rather than everything the snapshot holds. `None` reads the whole
    /// snapshot, as before.
    ///
    /// Needs a `snapshot_id` to end at, and `from_snapshot_id` must be one of
    /// its ancestors; the scan fails when it runs otherwise.
    ///
    /// ⚠️ Added files only, from `Append` and `Overwrite` snapshots: files an
    /// `Overwrite` removed are still read from before it, and `Replace`
    /// snapshots are skipped. A caller that needs "the rows that were
    /// appended" has to establish that only appends lie in between.
    pub fn with_from_snapshot_id(mut self, from_snapshot_id: Option<i64>) -> Self {
        self.from_snapshot_id = from_snapshot_id;
        self
    }

    pub fn from_snapshot_id(&self) -> Option<i64> {
        self.from_snapshot_id
    }

    pub fn projection(&self) -> Option<&[String]> {
        self.projection.as_deref()
    }

    pub fn predicates(&self) -> Option<&Predicate> {
        self.predicates.as_ref()
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Computes [`PlanProperties`] used in query optimization.
    fn compute_properties(schema: ArrowSchemaRef) -> Arc<PlanProperties> {
        // TODO:
        // This is more or less a placeholder, to be replaced
        // once we support output-partitioning
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ))
    }
}

impl ExecutionPlan for IcebergTableScan {
    fn name(&self) -> &str {
        "IcebergTableScan"
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan + 'static>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let fut = get_batch_stream(
            self.table.clone(),
            self.snapshot_id,
            self.from_snapshot_id,
            self.projection.clone(),
            self.predicates.clone(),
            Some(self.table_arrow_schema.clone()),
        );
        let stream = futures::stream::once(fut).try_flatten();

        // Apply limit if specified
        let limited_stream: Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>> =
            if let Some(limit) = self.limit {
                let mut remaining = limit;
                Box::pin(stream.try_filter_map(move |batch| {
                    futures::future::ready(if remaining == 0 {
                        Ok(None)
                    } else if batch.num_rows() <= remaining {
                        remaining -= batch.num_rows();
                        Ok(Some(batch))
                    } else {
                        let limited_batch = batch.slice(0, remaining);
                        remaining = 0;
                        Ok(Some(limited_batch))
                    })
                }))
            } else {
                Box::pin(stream)
            };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            limited_stream,
        )))
    }
}

impl DisplayAs for IcebergTableScan {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        write!(
            f,
            "IcebergTableScan projection:[{}] predicate:[{}]",
            self.projection
                .clone()
                .map_or(String::new(), |v| v.join(",")),
            self.predicates
                .clone()
                .map_or(String::from(""), |p| format!("{p}"))
        )?;
        if let Some(limit) = self.limit {
            write!(f, " limit:[{limit}]")?;
        }
        if let Some(from) = self.from_snapshot_id {
            write!(f, " from_snapshot_id:[{from}]")?;
        }
        Ok(())
    }
}

/// Asynchronously retrieves a stream of [`RecordBatch`] instances
/// from a given table.
///
/// This function initializes a [`TableScan`], builds it,
/// and then converts it into a stream of Arrow [`RecordBatch`]es.
async fn get_batch_stream(
    table: Table,
    snapshot_id: Option<i64>,
    from_snapshot_id: Option<i64>,
    column_names: Option<Vec<String>>,
    predicates: Option<Predicate>,
    arrow_schema_override: Option<ArrowSchemaRef>,
) -> DFResult<Pin<Box<dyn Stream<Item = DFResult<RecordBatch>> + Send>>> {
    let scan_builder = match (from_snapshot_id, snapshot_id) {
        (Some(from), Some(to)) => table.scan().from_snapshot_id(from).to_snapshot_id(to),
        // Ending at "whatever is current" would make the range depend on when
        // the scan runs, which is the opposite of what a caller naming a start
        // asked for.
        (Some(from), None) => {
            return Err(to_datafusion_error(Error::new(
                ErrorKind::DataInvalid,
                format!("An incremental scan from snapshot {from} needs a snapshot to end at"),
            )));
        }
        (None, Some(snapshot_id)) => table.scan().snapshot_id(snapshot_id),
        (None, None) => table.scan(),
    };

    let mut scan_builder = match column_names {
        Some(column_names) => scan_builder.select(column_names),
        None => scan_builder.select_all(),
    };
    if let Some(pred) = predicates {
        scan_builder = scan_builder.with_filter(pred);
    }
    if let Some(arrow_schema) = arrow_schema_override {
        scan_builder = scan_builder.with_arrow_schema(arrow_schema);
    }
    let table_scan = scan_builder.build().map_err(to_datafusion_error)?;

    let stream = table_scan
        .to_arrow()
        .await
        .map_err(to_datafusion_error)?
        .map_err(to_datafusion_error);
    Ok(Box::pin(stream))
}

fn get_column_names(
    schema: ArrowSchemaRef,
    projection: Option<&Vec<usize>>,
) -> Option<Vec<String>> {
    projection.map(|v| {
        v.iter()
            .map(|p| schema.field(*p).name().clone())
            .collect::<Vec<String>>()
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int32Array};
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::SessionContext;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
    use tempfile::TempDir;

    use super::*;
    use crate::IcebergTableProvider;

    /// A table with one snapshot per insert, each holding the ids it was given,
    /// and the ids of those snapshots in order.
    async fn table_with_appends(inserts: &[&[i32]]) -> (Table, Vec<i64>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let warehouse = temp_dir.path().to_str().unwrap().to_string();
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "memory",
                HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.clone())]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("ns".to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("t".to_string())
                    .location(format!("{warehouse}/t"))
                    .schema(schema)
                    .properties(HashMap::new())
                    .build(),
            )
            .await
            .unwrap();
        let catalog: Arc<dyn Catalog> = Arc::new(catalog);

        let ctx = SessionContext::new();
        let provider = IcebergTableProvider::try_new(catalog.clone(), namespace.clone(), "t")
            .await
            .unwrap();
        ctx.register_table("t", Arc::new(provider)).unwrap();
        for ids in inserts {
            let values = ids
                .iter()
                .map(|id| format!("({id})"))
                .collect::<Vec<_>>()
                .join(", ");
            ctx.sql(&format!("INSERT INTO t VALUES {values}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
        }

        let table = catalog
            .load_table(&TableIdent::new(namespace, "t".to_string()))
            .await
            .unwrap();
        let mut snapshots = table.metadata().snapshots().collect::<Vec<_>>();
        snapshots.sort_by_key(|snapshot| snapshot.sequence_number());
        let ids = snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id())
            .collect();
        (table, ids, temp_dir)
    }

    async fn scan_ids(table: &Table, from: Option<i64>, to: Option<i64>) -> DFResult<Vec<i32>> {
        let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let scan = IcebergTableScan::new(table.clone(), to, schema, None, &[], None)
            .with_from_snapshot_id(from);
        let batches = collect(Arc::new(scan), SessionContext::new().task_ctx()).await?;
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                (0..column.len())
                    .map(|row| column.value(row))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        Ok(ids)
    }

    #[tokio::test]
    async fn an_incremental_scan_reads_only_what_was_appended_after_its_start() {
        let (table, snapshots, _dir) = table_with_appends(&[&[1, 2], &[3], &[4, 5]]).await;

        assert_eq!(
            scan_ids(&table, Some(snapshots[0]), Some(snapshots[2]))
                .await
                .unwrap(),
            vec![3, 4, 5]
        );
        assert_eq!(
            scan_ids(&table, Some(snapshots[1]), Some(snapshots[2]))
                .await
                .unwrap(),
            vec![4, 5]
        );
        // The end is inclusive and a later append is not read.
        assert_eq!(
            scan_ids(&table, Some(snapshots[0]), Some(snapshots[1]))
                .await
                .unwrap(),
            vec![3]
        );
        assert_eq!(
            scan_ids(&table, Some(snapshots[2]), Some(snapshots[2]))
                .await
                .unwrap(),
            Vec::<i32>::new()
        );
    }

    #[tokio::test]
    async fn without_a_start_the_whole_snapshot_is_read() {
        let (table, snapshots, _dir) = table_with_appends(&[&[1, 2], &[3]]).await;

        assert_eq!(
            scan_ids(&table, None, Some(snapshots[1])).await.unwrap(),
            vec![1, 2, 3]
        );
        assert_eq!(
            scan_ids(&table, None, Some(snapshots[0])).await.unwrap(),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn an_incremental_scan_needs_an_end_and_a_start_behind_it() {
        let (table, snapshots, _dir) = table_with_appends(&[&[1], &[2]]).await;

        let no_end = scan_ids(&table, Some(snapshots[0]), None)
            .await
            .unwrap_err();
        assert!(
            no_end.to_string().contains("needs a snapshot to end at"),
            "{no_end}"
        );

        let reversed = scan_ids(&table, Some(snapshots[1]), Some(snapshots[0]))
            .await
            .unwrap_err();
        assert!(
            reversed.to_string().contains("is not an ancestor"),
            "{reversed}"
        );
    }

    #[tokio::test]
    async fn the_plan_shows_an_incremental_start() {
        let (table, snapshots, _dir) = table_with_appends(&[&[1], &[2]]).await;
        let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema()).unwrap());
        let scan = IcebergTableScan::new(table, Some(snapshots[1]), schema, None, &[], None)
            .with_from_snapshot_id(Some(snapshots[0]));

        let shown = displayable(&scan).one_line().to_string();
        assert!(
            shown.contains(&format!("from_snapshot_id:[{}]", snapshots[0])),
            "{shown}"
        );
    }
}
