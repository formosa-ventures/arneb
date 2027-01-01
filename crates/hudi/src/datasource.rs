//! The scan of what a Hudi table has at one point of its timeline.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use object_store::ObjectStore;
use parquet::arrow::parquet_to_arrow_schema;
use tracing::debug;

use arneb_common::error::ExecutionError;
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_connectors::parquet_scan::{self, ParquetBatchStream};
use arneb_connectors::scan_adapter::{
    adapt_batch, field_by_name, literal_types_match, remap_filter, ColumnSource, ValueSource,
};
use arneb_execution::{DataSource, ScanContext};
use arneb_planner::PlanExpr;

use crate::partition;
use crate::snapshot::{DataFile, Snapshot};

/// Data source over the data files of a [`Snapshot`].
pub struct HudiDataSource {
    store: Arc<dyn ObjectStore>,
    snapshot: Arc<Snapshot>,
    columns: Vec<ColumnInfo>,
    splits_per_file: usize,
}

impl HudiDataSource {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        snapshot: Arc<Snapshot>,
        splits_per_file: usize,
    ) -> Self {
        Self {
            store,
            columns: snapshot.columns.iter().map(|c| c.info.clone()).collect(),
            snapshot,
            splits_per_file,
        }
    }

    /// The value of column `i`, which is only in the path of `file`.
    fn path_value(&self, file: &DataFile, i: usize, field: usize) -> Result<ColumnSource, String> {
        let values = partition::values(&self.snapshot.config, &file.partition);
        let values = values.ok_or_else(|| {
            let partition = &file.partition;
            format!("the partition '{partition}' does not say its value")
        })?;
        let value = partition::constant(&values[field], &self.columns[i].data_type)?;
        Ok(ColumnSource::Constant(value))
    }
}

impl fmt::Debug for HudiDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HudiDataSource")
            .field("instant", &self.snapshot.point.instant)
            .field("files", &self.snapshot.files.len())
            .field("splits_per_file", &self.splits_per_file)
            .finish()
    }
}

/// Whether a value of type `file` means the same as one of type `table`,
/// which a column may have been widened to. Numbers with a fraction have been
/// written as text in more than one way.
fn readable(file: &ArrowDataType, table: &ArrowDataType) -> bool {
    use ArrowDataType::*;
    match (file, table) {
        (file, table) if file == table => true,
        (Int8 | Int16, Int32) => true,
        (Int32, Int64 | Float32 | Float64 | Utf8) => true,
        (Int64, Float32 | Float64 | Utf8) => true,
        (Float32, Float64) => true,
        (Binary, Utf8) | (Utf8, Binary) => true,
        // Writers that do not know a logical type leave it out.
        (Int32, Date32) | (Int64, Timestamp(_, _)) => true,
        (Timestamp(_, _), Timestamp(_, _)) => true,
        (Decimal128(_, from), Decimal128(_, to)) => from <= to,
        (Int32 | Int64, Decimal128(_, _)) => true,
        (FixedSizeBinary(_), Binary) => true,
        _ => false,
    }
}

#[async_trait]
impl DataSource for HudiDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn uses_skip_filters(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        (self.snapshot.files.len() * self.splits_per_file).max(1)
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let snapshot = &self.snapshot;
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.columns.len()).collect(),
        };
        if let Some(bad) = projection.iter().find(|&&i| i >= self.columns.len()) {
            return Err(ExecutionError::InvalidOperation(format!(
                "HudiDataSource: projection index {bad} out of range"
            )));
        }
        let output_schema: SchemaRef = Arc::new(Schema::new(
            projection
                .iter()
                .map(|&i| Field::from(self.columns[i].clone()))
                .collect::<Vec<_>>(),
        ));
        if snapshot.files.is_empty() {
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let (file_idx, split_idx) = parquet_scan::split_index(
            "HudiDataSource",
            partition,
            snapshot.files.len(),
            self.splits_per_file,
        )?;
        let file = &snapshot.files[file_idx];
        // The scan keeps the partition, empty, so every node numbers them alike.
        if partition::rule_out(&snapshot.config, &snapshot.columns, &file.partition, ctx) {
            debug!(path = %file.name, split_idx, "skipped file: ruled out by its partition");
            return Ok(stream_from_batches(output_schema, vec![]));
        }
        let builder =
            parquet_scan::open_named_parquet_builder(&self.store, &file.path, &file.name).await?;

        // Not the reader's schema: that has the types of an Arrow schema some
        // writers put in the file.
        let file_schema = parquet_to_arrow_schema(builder.parquet_schema(), None)
            .map_err(|e| ExecutionError::InvalidOperation(format!("'{}': {e}", file.name)))?;
        let root_of = |column: usize| {
            let column = snapshot.columns.get(column)?;
            let mut fields = file_schema.fields().iter();
            fields
                .position(|f| *f.name() == column.info.name)
                .filter(|_| column.in_path.is_none())
        };
        let roots: Vec<usize> = projection
            .iter()
            .filter_map(|&i| root_of(i))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let sources = projection
            .iter()
            .map(|&i| {
                if let Some(field) = snapshot.columns[i].in_path {
                    return self.path_value(file, i, field);
                }
                let Some(root) = root_of(i) else {
                    return Ok(ColumnSource::Null);
                };
                let position = roots.partition_point(|r| *r < root);
                let from = file_schema.field(root).data_type();
                let to = ArrowDataType::from(self.columns[i].data_type.clone());
                Ok(
                    match ValueSource::checked(from, &to, &field_by_name, &readable)? {
                        ValueSource::Value => ColumnSource::File(position),
                        nested => ColumnSource::Nested(position, nested),
                    },
                )
            })
            .zip(&projection)
            .map(|(source, &i): (Result<_, String>, _)| {
                source.map_err(|e| {
                    ExecutionError::InvalidOperation(format!(
                        "column '{}' in '{}': {e}",
                        self.columns[i].name, file.name
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        // Filters are pushed only for columns whose type in the file is the
        // table's, so comparisons with literals and statistics are exact.
        let root_for = |column: usize| {
            let root = root_of(column)?;
            let target = ArrowDataType::from(self.columns.get(column)?.data_type.clone());
            let same = builder.schema().field(root).data_type() == &target;
            (same && !target.is_nested()).then_some(root)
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
            self.splits_per_file,
        ) + arneb_connectors::parquet_pushdown::row_filter_set_bytes(&filters);
        let stream = parquet_scan::build_split_stream(
            builder,
            &file.name,
            &filters,
            // Domains are indexed by table column, and a file may have its
            // columns elsewhere.
            &[],
            Some(&roots),
            ctx.batch_size,
            split_idx,
            self.splits_per_file,
        )?;
        let (schema, name) = (output_schema.clone(), file.name.clone());
        let stream = ParquetBatchStream::new(output_schema, stream, name.clone()).with_adapter(
            Box::new(move |batch| adapt_batch(&schema, &sources, &name, batch)),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}
