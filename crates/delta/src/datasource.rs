//! The scan of one version of a Delta table.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use tokio::sync::OnceCell;
use tracing::debug;

use arneb_common::error::ExecutionError;
use arneb_common::memory_pool::{MemoryConsumer, MemoryReservation};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_connectors::parquet_scan::{self, FileSplits, ParquetBatchStream};
use arneb_connectors::scan_adapter::{
    adapt_batch, literal_types_match, remap_filter, ColumnSource,
};
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;

use crate::prune;
use crate::schema::{file_root, has_field_ids, nested_source, partition_value, Place};
use crate::table::Version;

/// Data source over the live files of one version.
pub struct DeltaDataSource {
    version: Version,
    columns: Vec<ColumnInfo>,
    /// The deleted rows of each file, read when its first split is.
    deleted: Vec<OnceCell<DeletedRows>>,
    splits: FileSplits,
}

struct DeletedRows {
    positions: Vec<u64>,
    _memory: MemoryReservation,
}

impl DeltaDataSource {
    pub(crate) fn new(version: Version, scan_parallelism: usize) -> Self {
        let sizes: Vec<u64> = version.files.iter().map(|f| f.size).collect();
        let columns = &version.snapshot.columns;
        Self {
            columns: columns.iter().map(|c| c.info.clone()).collect(),
            deleted: version.files.iter().map(|_| OnceCell::new()).collect(),
            version,
            splits: FileSplits::by_size(&sizes, scan_parallelism),
        }
    }

    async fn deleted_rows(&self, file: usize, ctx: &ScanContext) -> Result<&[u64], ExecutionError> {
        let deleted = self.deleted[file].get_or_try_init(|| async {
            let file = &self.version.files[file];
            // They have to be in memory whole, so a query they do not fit
            // fails.
            let mut memory =
                MemoryConsumer::new("DeltaDeletionVector").register(ctx.memory_pool.clone());
            memory.try_grow(file.deleted_count().saturating_mul(size_of::<u64>()))?;
            let positions = self.version.snapshot.deleted_rows(file).await;
            Ok::<_, ExecutionError>(DeletedRows {
                positions: positions.map_err(invalid)?,
                _memory: memory,
            })
        });
        Ok(&deleted.await?.positions)
    }
}

fn invalid(e: impl fmt::Display) -> ExecutionError {
    ExecutionError::InvalidOperation(e.to_string())
}

impl fmt::Debug for DeltaDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeltaDataSource")
            .field("version", &self.version.snapshot.version())
            .field("files", &self.version.files.len())
            .field("partitions", &self.splits.partition_count())
            .finish()
    }
}

#[async_trait]
impl DataSource for DeltaDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn uses_skip_filters(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        self.splits.partition_count()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let snapshot = &self.version.snapshot;
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.columns.len()).collect(),
        };
        if let Some(bad) = projection.iter().find(|&&i| i >= self.columns.len()) {
            return Err(ExecutionError::InvalidOperation(format!(
                "DeltaDataSource: projection index {bad} out of range"
            )));
        }
        let output_schema: SchemaRef = Arc::new(Schema::new(
            projection
                .iter()
                .map(|&i| Field::from(self.columns[i].clone()))
                .collect::<Vec<_>>(),
        ));
        if self.version.files.is_empty() {
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let at = self.splits.locate("DeltaDataSource", partition)?;
        let (file_idx, split_idx) = (at.file, at.split);
        let file = &self.version.files[file_idx];
        // The scan keeps the partition, empty, so every node numbers them alike.
        if prune::rule_out(file, &snapshot.columns, ctx) {
            debug!(path = %file.name, split_idx, "skipped file: ruled out by the Delta log");
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let deleted_rows = self.deleted_rows(file_idx, ctx).await?;
        let builder =
            parquet_scan::open_named_parquet_builder(&file.store, &file.path, &file.name).await?;
        if snapshot.maps_by_id() && !has_field_ids(builder.parquet_schema()) {
            return Err(ExecutionError::InvalidOperation(format!(
                "'{}' has no Parquet field IDs, which its table's column mapping needs",
                file.name
            )));
        }

        let place = |column: usize| Some(&snapshot.columns.get(column)?.place);
        let root_of = |column: usize| file_root(place(column)?, builder.parquet_schema());
        let roots: Vec<usize> = projection
            .iter()
            .filter_map(|&i| root_of(i))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let sources = projection
            .iter()
            .map(|&i| match place(i) {
                Some(Place::Partition(name, data_type)) => {
                    let value = file.partition_values.get(name).map(String::as_str);
                    let value = partition_value(value, data_type)
                        .map_err(|e| invalid(format!("column '{}': {e}", self.columns[i].name)))?;
                    Ok(ColumnSource::Constant(value))
                }
                _ => {
                    let Some(root) = root_of(i) else {
                        return Ok(ColumnSource::Null);
                    };
                    let position = roots.partition_point(|r| *r < root);
                    let Some(wanted) = &snapshot.columns[i].nested else {
                        return Ok(ColumnSource::File(position));
                    };
                    let schema = builder.parquet_schema();
                    let source = nested_source(schema, root, wanted, snapshot.maps_by_id());
                    let source = source.map_err(|e| {
                        let column = &self.columns[i].name;
                        invalid(format!("column '{column}' in '{}': {e}", file.name))
                    })?;
                    Ok(ColumnSource::Nested(position, source))
                }
            })
            .collect::<Result<Vec<_>, ExecutionError>>()?;

        // Filters are pushed only for columns whose type in the file is the
        // table's, so comparisons with literals and statistics are exact.
        let root_for = |column: usize| {
            if snapshot.columns.get(column)?.nested.is_some() {
                return None;
            }
            let root = root_of(column)?;
            let target: ArrowDataType = self.columns.get(column)?.data_type.clone().into();
            (builder.schema().field(root).data_type() == &target).then_some(root)
        };
        let filters: Vec<PlanExpr> = ctx
            .filters
            .iter()
            .filter(|f| literal_types_match(f, &self.columns))
            .filter_map(|f| remap_filter(f, &root_for))
            .collect();

        let buffer_bytes = parquet_scan::split_buffer_bytes(
            builder.metadata(),
            Some(&roots),
            split_idx,
            at.splits,
        ) + arneb_connectors::parquet_pushdown::row_filter_set_bytes(&filters);
        let stream = parquet_scan::build_split_stream_without_rows(
            builder,
            &file.name,
            &filters,
            // Domains are indexed by table column, and a file may have its
            // columns elsewhere.
            &[],
            Some(&roots),
            ctx.batch_size,
            split_idx,
            at.splits,
            deleted_rows,
        )?;
        let (schema, name) = (output_schema.clone(), file.name.clone());
        let stream = ParquetBatchStream::new(output_schema, stream, name.clone()).with_adapter(
            Box::new(move |batch| adapt_batch(&schema, &sources, &name, batch)),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}
