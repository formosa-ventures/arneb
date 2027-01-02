//! Shared split-based Parquet scan used by the Hive and Iceberg connectors.
//!
//! A table's files are exposed as one or more scan partitions each
//! ([`FileSplits`]); each partition reads one contiguous row-range slice of one
//! file with row-group pruning, `RowFilter` predicate pushdown, projection
//! pushdown, and the scan batch size applied. Output batches are streamed
//! (never collected per partition), optionally through a per-batch adapter
//! (Hive and Iceberg use it to cast promoted columns and null-fill added
//! ones).

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::RecordBatch;
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{
    DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit, DECIMAL128_MAX_PRECISION,
};
use futures::Stream;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::async_reader::{ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder};
use parquet::arrow::RowNumber;
use parquet::basic::Type as PhysicalType;
use parquet::errors::ParquetError;

/// The object-store-backed Parquet reader used by every scan path.
///
/// parquet 59.2 deprecated `ParquetObjectReader` in favour of hand-written
/// `AsyncFileReader` impls (apache/arrow-rs#10308). It still works, and it is
/// the I/O path our benchmarks are measured on, so the dependency bump keeps it
/// unchanged; replacing it is a separate, separately-benchmarked change. The
/// alias keeps the deprecation allowance in this one place.
#[allow(deprecated)]
pub(crate) type ParquetObjectReader = parquet::arrow::async_reader::ParquetObjectReader;

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::MemoryPool;
use arneb_common::stream::RecordBatchStream;
use arneb_execution::scan_admission::{scan_backpressure_enabled, ScanAdmission, ScanReservation};
use arneb_planner::PlanExpr;
use parquet::file::metadata::ParquetMetaData;

/// `TableScan` property carrying the scan-parallelism target the planning
/// node chose (see [`scan_parallelism`]).
pub const SCAN_PARALLELISM_PROPERTY: &str = "scan_parallelism";

/// Name of the column that [`open_positioned_parquet_builder`] adds.
pub const ROW_POSITION_COLUMN: &str = "$pos";

/// This node's scan-parallelism target: its available CPU cores.
pub fn local_scan_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8)
}

/// The scan-parallelism target for a table scan: the planning node's value
/// from [`SCAN_PARALLELISM_PROPERTY`], or this node's own when the plan
/// carries none.
///
/// In distributed mode every worker builds its own data source and the scan
/// tasks stride over its partitions ([`FileSplits`]). Those only
/// cover every partition exactly once when all nodes compute the same count,
/// so the count must not depend on each worker's core count (#157). Catalogs
/// therefore record the planning node's target in the scan's properties.
pub fn scan_parallelism(properties: &std::collections::HashMap<String, String>) -> usize {
    properties
        .get(SCAN_PARALLELISM_PROPERTY)
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(local_scan_parallelism)
}

/// Pick a `splits_per_file` so the resulting partition count reaches
/// `target` (normally [`scan_parallelism`]). For a 4-file table and a target
/// of 14 that's `ceil(14/4) = 4` splits per file → 16 scan partitions. For a
/// 16-file table we already have enough — keep splits_per_file=1.
pub fn splits_per_file(n_files: usize, target: usize) -> usize {
    let n_files = n_files.max(1);
    let target = target.max(1);
    if n_files >= target {
        1
    } else {
        target.div_ceil(n_files)
    }
}

/// Map a scan partition to `(file_idx, split_idx)`, or fail when it is out
/// of range. `source` names the data source in the error message.
pub fn split_index(
    source: &str,
    partition: usize,
    n_files: usize,
    splits_per_file: usize,
) -> Result<(usize, usize), ExecutionError> {
    let total_partitions = n_files * splits_per_file;
    if partition >= total_partitions {
        return Err(ExecutionError::InvalidOperation(format!(
            "{source}: partition {partition} out of range (have {total_partitions} \
             partitions = {n_files} files × {splits_per_file} splits)"
        )));
    }
    Ok((partition / splits_per_file, partition % splits_per_file))
}

/// A file with more than its share of a table's bytes is not cut into pieces
/// smaller than this to spread the work: each piece opens the file again.
const MIN_SPLIT_BYTES: u64 = 8 * 1024 * 1024;

/// How the files of a table are cut into scan partitions.
///
/// The cut depends on nothing but the files and the scan-parallelism target,
/// so all nodes that know the same of both agree on it (#157).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSplits {
    n_files: usize,
    cut: Cut,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Cut {
    /// Every file has this many splits.
    Even(usize),
    /// The partition each file starts at, and at the end their number.
    BySize(Vec<usize>),
}

/// The part of a file that one scan partition reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileSplit {
    /// Index of the file.
    pub file: usize,
    /// Which of the file's splits.
    pub split: usize,
    /// Splits the file has.
    pub splits: usize,
}

impl FileSplits {
    /// The same number of splits for each of `n_files` files whose sizes are
    /// not known ([`splits_per_file`]).
    pub fn even(n_files: usize, target: usize) -> Self {
        Self {
            n_files,
            cut: Cut::Even(splits_per_file(n_files, target)),
        }
    }

    /// Splits in proportion to the files' sizes in bytes, so that a file with
    /// much of the table does not keep one task busy after the others are
    /// done. Files of one size are cut as [`even`](Self::even) cuts them.
    pub fn by_size(sizes: &[u64], target: usize) -> Self {
        let total: u128 = sizes.iter().map(|&s| u128::from(s)).sum();
        if total == 0 {
            return Self::even(sizes.len(), target);
        }
        let target = target.max(1);
        let enough_files = sizes.len() >= target;
        let mut next = 0;
        let mut starts = Vec::with_capacity(sizes.len() + 1);
        starts.push(0);
        for &size in sizes {
            // In fifths of `total / target`, what one task should read.
            let share = 5 * u128::from(size) * target as u128;
            let splits = if enough_files {
                // A file a little above its share is left whole.
                let splits = share.saturating_sub(total).div_ceil(5 * total);
                splits.min(u128::from(size / MIN_SPLIT_BYTES))
            } else {
                share.div_ceil(5 * total)
            };
            // At most `target`.
            next += splits.max(1) as usize;
            starts.push(next);
        }
        let cut = if next == sizes.len() {
            Cut::Even(1)
        } else {
            Cut::BySize(starts)
        };
        Self {
            n_files: sizes.len(),
            cut,
        }
    }

    /// Scan partitions of the table; one, which is empty, without files.
    pub fn partition_count(&self) -> usize {
        match &self.cut {
            Cut::Even(splits) => self.n_files * splits,
            Cut::BySize(starts) => starts[self.n_files],
        }
        .max(1)
    }

    /// What `partition` reads, or an error when it is out of range. `source`
    /// names the data source in the error message.
    pub fn locate(&self, source: &str, partition: usize) -> Result<FileSplit, ExecutionError> {
        match &self.cut {
            Cut::Even(splits) => {
                let (file, split) = split_index(source, partition, self.n_files, *splits)?;
                Ok(FileSplit {
                    file,
                    split,
                    splits: *splits,
                })
            }
            Cut::BySize(starts) => {
                // Every file has a partition, so no two start at the same.
                let file = starts.partition_point(|&start| start <= partition) - 1;
                if file >= self.n_files {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "{source}: partition {partition} out of range (have {} partitions of {} \
                         files)",
                        starts[self.n_files], self.n_files
                    )));
                }
                Ok(FileSplit {
                    file,
                    split: partition - starts[file],
                    splits: starts[file + 1] - starts[file],
                })
            }
        }
    }
}

/// Open the Parquet stream builder for a file.
pub async fn open_parquet_builder(
    store: &Arc<dyn ObjectStore>,
    file_path: &ObjectPath,
) -> Result<ParquetRecordBatchStreamBuilder<ParquetObjectReader>, ExecutionError> {
    open_named_parquet_builder(store, file_path, file_path.as_ref()).await
}

/// [`open_parquet_builder`], with errors that call the file `name`.
pub async fn open_named_parquet_builder(
    store: &Arc<dyn ObjectStore>,
    file_path: &ObjectPath,
    name: &str,
) -> Result<ParquetRecordBatchStreamBuilder<ParquetObjectReader>, ExecutionError> {
    let meta = store.head(file_path).await.map_err(|e| {
        ExecutionError::InvalidOperation(format!("failed to stat Parquet file '{name}': {e}"))
    })?;
    parquet_builder(store, meta).await.map_err(|e| {
        ExecutionError::InvalidOperation(format!("Parquet reader error for '{name}': {e}"))
    })
}

/// [`open_parquet_builder`] for a scan that also tells where in the file each
/// row is: after the projected columns, which must be in the file's order, its
/// batches have a column [`ROW_POSITION_COLUMN`] (`BIGINT`), which counts from the first row of the
/// file, whatever row groups, filters and split are read.
pub async fn open_positioned_parquet_builder(
    store: &Arc<dyn ObjectStore>,
    file_path: &ObjectPath,
) -> Result<ParquetRecordBatchStreamBuilder<ParquetObjectReader>, ExecutionError> {
    let failed = |e: ParquetError| {
        ExecutionError::InvalidOperation(format!("Parquet reader error for '{file_path}': {e}"))
    };
    let meta = store.head(file_path).await.map_err(|e| {
        ExecutionError::InvalidOperation(format!("failed to stat Parquet file '{file_path}': {e}"))
    })?;
    let mut reader =
        ParquetObjectReader::new(store.clone(), meta.location).with_file_size(meta.size);
    let metadata = ArrowReaderMetadata::load_async(&mut reader, Default::default())
        .await
        .map_err(failed)?;
    // The reader counts from the row group's ordinal. Files put together from
    // others can have ordinals that are not their row groups' places.
    let groups = metadata.metadata().row_groups().iter();
    if let Some((place, _)) = (0..)
        .zip(groups)
        .find(|(place, group)| group.ordinal() != Some(*place))
    {
        return Err(ExecutionError::InvalidOperation(format!(
            "'{file_path}' does not number its row groups in order (at {place}), so the \
             positions of its rows are not known"
        )));
    }
    let position =
        Field::new(ROW_POSITION_COLUMN, DataType::Int64, false).with_extension_type(RowNumber);
    let mut options = ArrowReaderOptions::new()
        .with_virtual_columns(vec![Arc::new(position)])
        .map_err(failed)?;
    if let Some(schema) = read_schema(&metadata) {
        options = options.with_schema(schema);
    }
    let metadata =
        ArrowReaderMetadata::try_new(metadata.metadata().clone(), options).map_err(failed)?;
    Ok(ParquetRecordBatchStreamBuilder::new_with_metadata(
        reader, metadata,
    ))
}

/// Read the footer of the file `meta` describes and set up its reader.
///
/// Everything that needs a file's Arrow types opens it here, so that they
/// agree on them. They are the types the parquet crate derives, except that
///
/// - an INT96 timestamp is read as microseconds: as nanoseconds, the crate's
///   choice, a date outside 1677 to 2262 wraps around to another date;
/// - text, bytes and decimals have one layout each, `Utf8`, `Binary` and
///   `Decimal128` (up to 38 digits), whether the writer had them as large,
///   view or dictionary arrays, or as decimals of another width.
///
/// Types with no SQL type of their own are left for [`SplitStream`] to
/// convert (see [`sql_type`]).
pub(crate) async fn parquet_builder(
    store: &Arc<dyn ObjectStore>,
    meta: ObjectMeta,
) -> Result<ParquetRecordBatchStreamBuilder<ParquetObjectReader>, ParquetError> {
    let mut reader =
        ParquetObjectReader::new(store.clone(), meta.location).with_file_size(meta.size);
    let mut metadata = ArrowReaderMetadata::load_async(&mut reader, Default::default()).await?;
    if let Some(schema) = read_schema(&metadata) {
        // From the footer already read, not from the file.
        metadata = ArrowReaderMetadata::try_new(
            metadata.metadata().clone(),
            ArrowReaderOptions::new().with_schema(schema),
        )?;
    }
    Ok(ParquetRecordBatchStreamBuilder::new_with_metadata(
        reader, metadata,
    ))
}

/// The Arrow schema to read the file with, or `None` when it is the one the
/// parquet crate derives.
fn read_schema(metadata: &ArrowReaderMetadata) -> Option<SchemaRef> {
    let schema = metadata.schema();
    let mut leaves = metadata
        .parquet_schema()
        .columns()
        .iter()
        .map(|c| c.physical_type());
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .map(|f| read_field(f, &mut leaves))
        .collect();
    if schema.fields().iter().eq(&fields) {
        return None;
    }
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// [`read_schema`] for one field. `leaves` holds the physical types of the
/// Parquet columns from this field on: a nested Arrow type has one leaf for
/// each of its Parquet columns, in the same order.
fn read_field(field: &FieldRef, leaves: &mut impl Iterator<Item = PhysicalType>) -> FieldRef {
    let data_type =
        map_children(field.data_type(), &mut |f| read_field(f, leaves)).unwrap_or_else(|| {
            match (leaves.next(), field.data_type()) {
                (Some(PhysicalType::INT96), DataType::Timestamp(TimeUnit::Nanosecond, tz)) => {
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
                }
                (_, leaf) => plain_layout(leaf),
            }
        });
    with_type(field, data_type)
}

/// The layout the engine has for the values of a leaf.
fn plain_layout(leaf: &DataType) -> DataType {
    match leaf {
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Decimal256(p, s) if *p <= DECIMAL128_MAX_PRECISION => {
            DataType::Decimal128(*p, *s)
        }
        DataType::Dictionary(_, values) => plain_layout(values),
        other => other.clone(),
    }
}

/// The type the engine has for a file column of type `data_type`: the type
/// itself, or for one SQL has no counterpart of, a type that holds all its
/// values. A type that has neither is returned as it is.
pub fn sql_type(data_type: &DataType) -> DataType {
    let mut child = |f: &FieldRef| with_type(f, sql_type(f.data_type()));
    match map_children(data_type, &mut child).unwrap_or_else(|| data_type.clone()) {
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Float16 => DataType::Float32,
        // Days, counted in milliseconds.
        DataType::Date64 => DataType::Date32,
        DataType::FixedSizeBinary(_) => DataType::Binary,
        DataType::LargeList(f) | DataType::FixedSizeList(f, _) => DataType::List(f),
        other => other,
    }
}

/// Fails when a scan reads a column of a type the engine has no counterpart
/// of. The table lists such a column as text (see
/// [`crate::file::parquet_columns`]), so that queries on the other columns
/// work. `ctx`'s columns are the table's; `root_of` gives their file column.
pub(crate) fn check_columns_read(
    file_schema: &arrow::datatypes::Schema,
    file: &dyn fmt::Display,
    ctx: &arneb_execution::ScanContext,
    columns: usize,
    root_of: &dyn Fn(usize) -> Option<usize>,
) -> Result<(), ExecutionError> {
    let mut read: Vec<usize> = match &ctx.projection {
        Some(projection) => projection.clone(),
        None => (0..columns).collect(),
    };
    // A filter can drop every row before the column itself is read.
    for filter in &ctx.filters {
        arneb_planner::cost::visit_columns(filter, &mut |_, i| read.push(i));
    }
    read.extend(ctx.dynamic_filter_domains.iter().map(|d| d.column_index));
    for field in read
        .into_iter()
        .filter_map(root_of)
        .filter_map(|root| file_schema.fields().get(root))
    {
        if arneb_common::types::DataType::try_from(sql_type(field.data_type())).is_err() {
            return Err(ExecutionError::InvalidOperation(format!(
                "column '{}' of '{file}' has the type {}, which cannot be read; \
                 a query that does not use the column works",
                field.name(),
                field.data_type()
            )));
        }
    }
    Ok(())
}

/// `data_type` with `f` of each child field, or `None` when it is no nested
/// type.
fn map_children(
    data_type: &DataType,
    f: &mut dyn FnMut(&FieldRef) -> FieldRef,
) -> Option<DataType> {
    Some(match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(f).collect()),
        DataType::List(child) => DataType::List(f(child)),
        DataType::LargeList(child) => DataType::LargeList(f(child)),
        DataType::ListView(child) => DataType::ListView(f(child)),
        DataType::LargeListView(child) => DataType::LargeListView(f(child)),
        DataType::FixedSizeList(child, n) => DataType::FixedSizeList(f(child), *n),
        DataType::Map(child, sorted) => DataType::Map(f(child), *sorted),
        _ => return None,
    })
}

fn with_type(field: &FieldRef, data_type: DataType) -> FieldRef {
    if field.data_type() == &data_type {
        return Arc::clone(field);
    }
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// Configure an opened file for one `(split_idx, splits_per_file)`
/// sub-partition and build its stream.
///
/// - `filters` and `dynamic_domains` reference **file root column indices**
///   (for registered files the table schema equals the file schema; Hive maps
///   by name, Iceberg by field ID). They are mapped to the leaf indices the
///   Parquet pushdown works on here; one on a nested root is not pushed
///   (see [`roots_to_leaves`]).
/// - `projection_roots`: file root columns to return, in this order and as
///   often as listed (`None` = all, in the file's order).
/// - `batch_size`: `None` uses [`crate::file::scan_default_batch_size`].
///
/// When `splits_per_file == 1` no row-range slicing is applied. Otherwise
/// the read is capped to a contiguous `total_rows / splits_per_file` slice
/// via `with_row_selection` so the file's CPU work spreads across
/// `splits_per_file` parallel tasks.
#[allow(clippy::too_many_arguments)]
pub fn build_split_stream(
    builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader>,
    file_path: &dyn fmt::Display,
    filters: &[PlanExpr],
    dynamic_domains: &[arneb_execution::DynamicFilterDomain],
    projection_roots: Option<&[usize]>,
    batch_size: Option<usize>,
    split_idx: usize,
    splits_per_file: usize,
) -> Result<SplitStream, ExecutionError> {
    build_split_stream_without_rows(
        builder,
        file_path,
        filters,
        dynamic_domains,
        projection_roots,
        batch_size,
        split_idx,
        splits_per_file,
        &[],
    )
}

/// [`build_split_stream`], leaving out the rows at the positions
/// `deleted_rows` (ascending, without repeats). A position counts from the
/// first row of the file, whatever row groups, filters and split are read.
#[allow(clippy::too_many_arguments)]
pub fn build_split_stream_without_rows(
    mut builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader>,
    file_path: &dyn fmt::Display,
    filters: &[PlanExpr],
    dynamic_domains: &[arneb_execution::DynamicFilterDomain],
    projection_roots: Option<&[usize]>,
    batch_size: Option<usize>,
    split_idx: usize,
    splits_per_file: usize,
    deleted_rows: &[u64],
) -> Result<SplitStream, ExecutionError> {
    let (filters, dynamic_domains) = roots_to_leaves(&builder, filters, dynamic_domains);
    let (filters, dynamic_domains) = (&filters[..], &dynamic_domains[..]);
    let total_rows: usize = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows() as usize)
        .sum();

    // The row groups to read (`None` = all) and the rows to read of those.
    let mut row_groups: Option<Vec<usize>> = None;
    let mut selection: Option<RowSelection> = None;

    // A file with at least as many row groups as splits is split by whole
    // row groups: a row range that ends inside a row group would make two
    // splits fetch and decode that row group's column chunks.
    if let Some(groups) =
        split_row_groups(builder.metadata().row_groups(), split_idx, splits_per_file)
    {
        row_groups = Some(if filters.is_empty() {
            groups
        } else {
            let pruned = crate::parquet_pushdown::prune_row_groups(
                builder.metadata().row_groups(),
                filters,
                &[],
            );
            groups.into_iter().filter(|g| pruned.contains(g)).collect()
        });
    }
    // Otherwise apply row-group pruning (min/max) and predicate filters
    // BEFORE building the slice — the slice should reflect the
    // user-visible logical row count. Row-group pruning is OK because all
    // splits see the same min/max-pruned row groups.
    else {
        if !filters.is_empty() {
            let file_groups = builder.metadata().row_groups();
            let selected = crate::parquet_pushdown::prune_row_groups(file_groups, filters, &[]);
            if selected.len() < file_groups.len() {
                selection = Some(build_row_selection(file_groups, &selected).into());
            }
        }
        if splits_per_file > 1 {
            let slice = compute_split_selection(total_rows, split_idx, splits_per_file);
            selection = Some(match selection {
                Some(pruning) => pruning.intersection(&slice),
                None => slice,
            });
        }
    }
    if !deleted_rows.is_empty() {
        let live = live_row_selection(
            builder.metadata().row_groups(),
            row_groups.as_deref(),
            deleted_rows,
        );
        selection = Some(match selection {
            Some(selection) => selection.intersection(&live),
            None => live,
        });
    }
    if let Some(groups) = row_groups {
        builder = builder.with_row_groups(groups);
    }
    if let Some(selection) = selection {
        builder = builder.with_row_selection(selection);
    }

    // Within-row-group predicate pushdown, including cross-fragment dynamic
    // filter domains (Bloom) resolved by the scan before it started.
    if !filters.is_empty() || !dynamic_domains.is_empty() {
        if let Some(row_filter) = crate::parquet_pushdown::build_row_filter_with_dynamic_domains(
            filters,
            dynamic_domains,
            builder.parquet_schema(),
        ) {
            builder = builder.with_row_filter(row_filter);
        }
    }

    // Column projection pushdown. The mask only says which columns to read;
    // `SplitStream` puts them in the order asked for.
    if let Some(roots) = projection_roots {
        let mask =
            parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        builder = builder.with_projection(mask);
    }

    // `ctx.batch_size`, else `scan_default_batch_size()` (16384 unless
    // `ARNEB_SCAN_BATCH_SIZE` says otherwise). The in-flight working set
    // scales with batch_size × pipeline_depth × partition_count.
    let batch_size = batch_size.unwrap_or_else(crate::file::scan_default_batch_size);
    builder = builder.with_batch_size(batch_size);

    // Those of `open_positioned_parquet_builder`, which are not in the file.
    let in_file = builder.parquet_schema().root_schema().get_fields().len();
    let added: Vec<FieldRef> = builder
        .schema()
        .fields()
        .iter()
        .skip(in_file)
        .cloned()
        .collect();
    builder
        .build()
        .and_then(|reader| SplitStream::new(reader, projection_roots, &added))
        .map_err(|e| {
            ExecutionError::InvalidOperation(format!(
                "Parquet reader build error for '{file_path}': {e}"
            ))
        })
}

/// The batches of one split, as [`build_split_stream`] opens it: the
/// projected columns in the order, and as often, as the projection lists
/// them.
pub struct SplitStream {
    reader: ParquetRecordBatchStream<ParquetObjectReader>,
    /// `None` when the reader's batches are what was asked for as they are.
    order: Option<ColumnOrder>,
}

/// How to get a projection from the reader's batches when they do not have
/// it already: the reader returns the columns it reads in the file's order,
/// each once, and of the file's types.
struct ColumnOrder {
    /// The projected columns, in the order asked for, each of its
    /// [`sql_type`].
    schema: SchemaRef,
    /// Where each of them is in the reader's batches.
    positions: Vec<usize>,
}

impl SplitStream {
    fn new(
        reader: ParquetRecordBatchStream<ParquetObjectReader>,
        projection_roots: Option<&[usize]>,
        added: &[FieldRef],
    ) -> Result<Self, ParquetError> {
        let positions: Option<Vec<usize>> = match projection_roots {
            // By position, since a file can have two columns of one name.
            Some(roots) if !roots.is_sorted_by(|a, b| a < b) => {
                let mut read = roots.to_vec();
                read.sort_unstable();
                read.dedup();
                Some(
                    roots
                        .iter()
                        .map(|root| read.partition_point(|r| r < root))
                        .collect(),
                )
            }
            _ => None,
        };
        // The reader's schema leaves out what its batches have at their end.
        let schema = reader.schema();
        let in_file = schema.fields().iter().filter(|f| !added.contains(f));
        let read: Vec<&FieldRef> = in_file.collect();
        let converts = read
            .iter()
            .any(|f| &sql_type(f.data_type()) != f.data_type());
        if positions.is_none() && !converts {
            return Ok(Self {
                reader,
                order: None,
            });
        }
        let mut positions = positions.unwrap_or_else(|| (0..read.len()).collect());
        let fields = positions
            .iter()
            .map(|&i| with_type(read[i], sql_type(read[i].data_type())));
        let fields: Vec<FieldRef> = fields.chain(added.iter().cloned()).collect();
        positions.extend(read.len()..read.len() + added.len());
        let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        Ok(Self {
            reader,
            order: Some(ColumnOrder { schema, positions }),
        })
    }

    /// The schema of the batches.
    pub fn schema(&self) -> &SchemaRef {
        match &self.order {
            Some(order) => &order.schema,
            None => self.reader.schema(),
        }
    }
}

impl Stream for SplitStream {
    type Item = Result<RecordBatch, ParquetError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.reader).poll_next(cx);
        match (&self.order, polled) {
            (Some(order), Poll::Ready(Some(Ok(batch)))) => {
                let columns = order
                    .positions
                    .iter()
                    .zip(order.schema.fields())
                    .map(|(&i, field)| {
                        let column = batch.column(i);
                        if column.data_type() == field.data_type() {
                            return Ok(Arc::clone(column));
                        }
                        // The target holds every value; an error, not a NULL,
                        // if one ever did not fit.
                        let strict = CastOptions {
                            safe: false,
                            ..Default::default()
                        };
                        cast_with_options(column, field.data_type(), &strict)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let batch = RecordBatch::try_new(order.schema.clone(), columns)?;
                Poll::Ready(Some(Ok(batch)))
            }
            (_, polled) => polled,
        }
    }
}

/// Map filters and dynamic-filter domains from file root column indices to
/// the leaf column indices the Parquet pushdown (row-group statistics and
/// `RowFilter`) reads.
///
/// Root and leaf indices differ as soon as a nested column (a struct or a
/// map, which have several leaves) comes before the filtered one. A filter
/// or domain on a nested root, on a column the file does not have, or on one
/// that is converted after it is read (see [`sql_type`]: its values and
/// statistics are not of the filter's type) is dropped: it still runs above
/// the scan, which is what keeps this safe.
fn roots_to_leaves(
    builder: &ParquetRecordBatchStreamBuilder<ParquetObjectReader>,
    filters: &[PlanExpr],
    dynamic_domains: &[arneb_execution::DynamicFilterDomain],
) -> (Vec<PlanExpr>, Vec<arneb_execution::DynamicFilterDomain>) {
    let schema = builder.parquet_schema();
    let fields = builder.schema().fields();
    let roots = schema.root_schema().get_fields();
    let mut leaf_by_root: Vec<Option<usize>> = vec![None; roots.len()];
    for leaf in 0..schema.num_columns() {
        let root = schema.get_column_root_idx(leaf);
        let data_type = fields[root].data_type();
        if roots[root].is_primitive() && &sql_type(data_type) == data_type {
            leaf_by_root[root] = Some(leaf);
        }
    }
    let leaf_of = |root: usize| leaf_by_root.get(root).copied().flatten();
    let filters = filters
        .iter()
        .filter_map(|f| crate::scan_adapter::remap_filter(f, &leaf_of))
        .collect();
    let dynamic_domains = dynamic_domains
        .iter()
        .filter_map(|d| {
            Some(arneb_execution::DynamicFilterDomain {
                column_index: leaf_of(d.column_index)?,
                ..d.clone()
            })
        })
        .collect();
    (filters, dynamic_domains)
}

/// Bytes a scan of this file holds in its decode buffer: the compressed
/// size of the projected columns of its largest row group.
///
/// The async reader fetches a whole row group's projected column chunks
/// into memory before decoding it, and decoding copies into fresh Arrow
/// buffers, so this memory is separate from the batches the scan yields.
/// Row groups are read one at a time, so the largest one bounds the scan.
pub fn row_group_buffer_bytes(
    metadata: &ParquetMetaData,
    projection_roots: Option<&[usize]>,
) -> usize {
    let all: Vec<usize> = (0..metadata.row_groups().len()).collect();
    buffer_bytes_of(metadata, projection_roots, &all)
}

/// The largest projected compressed size among `row_groups`.
fn buffer_bytes_of(
    metadata: &ParquetMetaData,
    projection_roots: Option<&[usize]>,
    row_groups: &[usize],
) -> usize {
    let schema = metadata.file_metadata().schema_descr();
    let projected = |leaf: usize| {
        projection_roots.is_none_or(|roots| roots.contains(&schema.get_column_root_idx(leaf)))
    };
    row_groups
        .iter()
        .map(|&idx| {
            let rg = metadata.row_group(idx);
            rg.columns()
                .iter()
                .enumerate()
                .filter(|(leaf, _)| projected(*leaf))
                .map(|(_, col)| col.compressed_size().max(0) as usize)
                .sum::<usize>()
        })
        .max()
        .unwrap_or(0)
}

/// The row groups split `split_idx` of `splits` reads when the file is
/// split by whole row groups, or `None` when it is split by row ranges
/// (one split, or fewer row groups than splits).
///
/// A row group belongs to the split its first row falls in when the file's
/// rows are cut into `splits` equal ranges, so splits get about the same
/// number of rows and every row group exactly one split. The assignment
/// depends only on the file's metadata, so every node agrees on it.
pub fn split_row_groups(
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
    split_idx: usize,
    splits: usize,
) -> Option<Vec<usize>> {
    if splits <= 1 || row_groups.len() < splits {
        return None;
    }
    let total: usize = row_groups.iter().map(|rg| rg.num_rows() as usize).sum();
    if total == 0 {
        return None;
    }
    let mut start = 0usize;
    let mut groups = Vec::new();
    for (idx, rg) in row_groups.iter().enumerate() {
        // u128: `start * splits` can overflow usize on a huge file.
        let owner = (start as u128 * splits as u128 / total as u128) as usize;
        if owner == split_idx {
            groups.push(idx);
        }
        start += rg.num_rows() as usize;
    }
    Some(groups)
}

/// [`row_group_buffer_bytes`] for split `split_idx` of `splits`: the largest
/// row group that split reads, instead of the file's largest. A split by
/// row range counts the row groups its range overlaps.
pub fn split_buffer_bytes(
    metadata: &ParquetMetaData,
    projection_roots: Option<&[usize]>,
    split_idx: usize,
    splits: usize,
) -> usize {
    let row_groups = metadata.row_groups();
    let read: Vec<usize> = match split_row_groups(row_groups, split_idx, splits) {
        Some(groups) => groups,
        None if splits <= 1 => (0..row_groups.len()).collect(),
        None => {
            let total: usize = row_groups.iter().map(|rg| rg.num_rows() as usize).sum();
            let chunk = total.div_ceil(splits);
            let (lo, hi) = (
                (split_idx * chunk).min(total),
                ((split_idx + 1) * chunk).min(total),
            );
            let mut start = 0usize;
            let mut overlapping = Vec::new();
            for (idx, rg) in row_groups.iter().enumerate() {
                let end = start + rg.num_rows() as usize;
                if start < hi && lo < end {
                    overlapping.push(idx);
                }
                start = end;
            }
            overlapping
        }
    };
    buffer_bytes_of(metadata, projection_roots, &read)
}

/// Build a `RowSelection` that picks rows `[split_idx*chunk, (split_idx+1)*chunk)`
/// out of `total_rows` (clamped). `chunk = ceil(total_rows / splits)`.
pub fn compute_split_selection(total_rows: usize, split_idx: usize, splits: usize) -> RowSelection {
    let chunk = total_rows.div_ceil(splits);
    let start = (split_idx * chunk).min(total_rows);
    let end = ((split_idx + 1) * chunk).min(total_rows);
    let mut selectors = Vec::with_capacity(3);
    if start > 0 {
        selectors.push(RowSelector::skip(start));
    }
    if end > start {
        selectors.push(RowSelector::select(end - start));
    }
    if total_rows > end {
        selectors.push(RowSelector::skip(total_rows - end));
    }
    RowSelection::from(selectors)
}

/// Build a RowSelector list from selected row group indices.
pub fn build_row_selection(
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
    selected: &[usize],
) -> Vec<RowSelector> {
    let selected_set: std::collections::HashSet<usize> = selected.iter().copied().collect();
    let mut selectors = Vec::new();
    for (idx, rg) in row_groups.iter().enumerate() {
        let num_rows = rg.num_rows() as usize;
        if selected_set.contains(&idx) {
            selectors.push(RowSelector::select(num_rows));
        } else {
            selectors.push(RowSelector::skip(num_rows));
        }
    }
    selectors
}

/// The rows of `read` (row group indices in the order they are read; `None`
/// = all) that are not at one of the file positions `deleted`, which are
/// ascending.
fn live_row_selection(
    row_groups: &[parquet::file::metadata::RowGroupMetaData],
    read: Option<&[usize]>,
    deleted: &[u64],
) -> RowSelection {
    let mut starts = Vec::with_capacity(row_groups.len());
    let mut total = 0u64;
    for rg in row_groups {
        starts.push(total);
        total += rg.num_rows() as u64;
    }
    let all: Vec<usize>;
    let read = match read {
        Some(read) => read,
        None => {
            all = (0..row_groups.len()).collect();
            &all
        }
    };
    let mut selectors = Vec::new();
    for &group in read {
        let start = starts[group];
        let end = start + row_groups[group].num_rows() as u64;
        let from = deleted.partition_point(|&p| p < start);
        let to = deleted.partition_point(|&p| p < end);
        let mut next = start;
        for &position in &deleted[from..to] {
            selectors.push(RowSelector::select((position - next) as usize));
            selectors.push(RowSelector::skip(1));
            next = position + 1;
        }
        selectors.push(RowSelector::select((end - next) as usize));
    }
    RowSelection::from(selectors)
}

/// Per-batch transformation applied by [`ParquetBatchStream`].
pub type BatchAdapter = Box<dyn Fn(RecordBatch) -> Result<RecordBatch, ArnebError> + Send + Sync>;

/// Adapts a [`SplitStream`] into a
/// [`arneb_common::stream::SendableRecordBatchStream`] without
/// materialising the partition's batches up front. Errors are converted to
/// [`ExecutionError::InvalidOperation`] with file-path context.
pub struct ParquetBatchStream {
    schema: SchemaRef,
    inner: Pin<Box<SplitStream>>,
    file_path: String,
    adapter: Option<BatchAdapter>,
    memory: Option<ScanReservation>,
}

impl ParquetBatchStream {
    /// Stream `inner`'s batches as-is; `schema` is the output schema.
    pub fn new(schema: SchemaRef, inner: SplitStream, file_path: String) -> Self {
        Self {
            schema,
            inner: Box::pin(inner),
            file_path,
            adapter: None,
            memory: None,
        }
    }

    /// Account the scan's decode buffer (`bytes`, see
    /// [`row_group_buffer_bytes`]) against `pool` from the first poll until
    /// the stream ends, fails, or is dropped.
    ///
    /// The stream has a gate of its own, so it never waits: a scan cannot
    /// spill or shrink its buffer, and the bytes are recorded even past the
    /// pool's limit. Scans with several partitions use
    /// [`Self::with_scan_memory`], which shares one gate across them.
    pub fn with_memory_pool(self, pool: &Arc<dyn MemoryPool>, bytes: usize) -> Self {
        self.with_admission(pool, Arc::new(ScanAdmission::new()), bytes)
    }

    /// Account the decode buffer against the scan context's memory pool,
    /// admitted through the context's [`ScanAdmission`]: when the pool has
    /// no room, the first poll waits until a sibling partition of the same
    /// scan yields a batch or finishes, unless no sibling is reading (the
    /// scan always reads at least one partition). `ARNEB_SCAN_BACKPRESSURE=0`
    /// turns the wait off.
    pub fn with_scan_memory(self, ctx: &arneb_execution::ScanContext, bytes: usize) -> Self {
        self.with_admission(&ctx.memory_pool, Arc::clone(&ctx.scan_admission), bytes)
    }

    /// Account the decode buffer against `pool`, admitted through `gate`.
    pub fn with_admission(
        mut self,
        pool: &Arc<dyn MemoryPool>,
        gate: Arc<ScanAdmission>,
        bytes: usize,
    ) -> Self {
        if bytes > 0 {
            self.memory = Some(ScanReservation::new(
                pool,
                gate,
                bytes,
                scan_backpressure_enabled(),
            ));
        }
        self
    }

    /// Transform every batch with `adapter` before yielding it.
    pub fn with_adapter(mut self, adapter: BatchAdapter) -> Self {
        self.adapter = Some(adapter);
        self
    }
}

impl Stream for ParquetBatchStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(mem) = self.memory.as_mut() {
            if mem.poll_admit(cx).is_pending() {
                return Poll::Pending;
            }
        }
        let polled = self.inner.as_mut().poll_next(cx);
        if let Some(mem) = self.memory.as_mut() {
            match polled {
                Poll::Ready(Some(Ok(_))) => mem.on_batch(),
                Poll::Ready(None) | Poll::Ready(Some(Err(_))) => mem.release(),
                Poll::Pending => {}
            }
        }
        match polled {
            Poll::Ready(Some(Ok(b))) => Poll::Ready(Some(match &self.adapter {
                Some(adapt) => adapt(b),
                None => Ok(b),
            })),
            Poll::Ready(Some(Err(e))) => {
                let msg = format!("Parquet read error for '{}': {e}", self.file_path);
                Poll::Ready(Some(Err(ExecutionError::InvalidOperation(msg).into())))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for ParquetBatchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Splits of each file, after checking that the partitions are exactly
    /// the splits of every file, in order.
    fn cut(splits: &FileSplits) -> Vec<usize> {
        let mut files: Vec<usize> = Vec::new();
        for partition in 0..splits.partition_count() {
            let at = splits.locate("test", partition).unwrap();
            if at.split == 0 {
                assert_eq!(at.file, files.len());
                files.push(0);
            }
            assert_eq!((at.file + 1, at.split), (files.len(), files[at.file]));
            files[at.file] += 1;
            if at.split + 1 == at.splits {
                assert_eq!(files[at.file], at.splits);
            }
        }
        assert!(splits.locate("test", splits.partition_count()).is_err());
        files
    }

    #[test]
    fn a_large_file_gets_more_splits_than_a_small_one() {
        const MB: u64 = 1 << 20;
        // As many files as tasks, one with most of the bytes.
        let sizes = [1000 * MB, 100 * MB, 100 * MB, 100 * MB, 100 * MB, 100 * MB];
        assert_eq!(cut(&FileSplits::by_size(&sizes, 4)), vec![3, 1, 1, 1, 1, 1]);
        // Fewer files than tasks.
        assert_eq!(
            cut(&FileSplits::by_size(&[900, 50, 50, 0], 10)),
            vec![9, 1, 1, 1]
        );
        // A file a little above its share stays whole.
        assert_eq!(
            cut(&FileSplits::by_size(&[110 * MB, 100 * MB, 90 * MB], 3)),
            vec![1, 1, 1]
        );
        // Not worth opening a small file again.
        assert_eq!(
            cut(&FileSplits::by_size(&[15 * MB, 10, 10, 10], 4)),
            vec![1, 1, 1, 1]
        );
        assert_eq!(
            cut(&FileSplits::by_size(&[16 * MB, 10, 10, 10], 4)),
            vec![2, 1, 1, 1]
        );
        // No overflow.
        assert_eq!(
            cut(&FileSplits::by_size(&[u64::MAX, u64::MAX], 4)),
            vec![2, 2]
        );
    }

    #[test]
    fn files_of_one_size_are_cut_evenly() {
        for files in 1..20 {
            for target in 0..20 {
                let even = FileSplits::even(files, target);
                for size in [0, 1, 1 << 30] {
                    let by_size = FileSplits::by_size(&vec![size; files], target);
                    assert_eq!(cut(&by_size), cut(&even), "{files} files, target {target}");
                }
            }
        }
        for none in [FileSplits::even(0, 4), FileSplits::by_size(&[], 4)] {
            assert_eq!(none.partition_count(), 1);
            assert!(none.locate("test", 0).is_err());
        }
    }

    #[test]
    fn splits_per_file_depends_only_on_its_inputs() {
        assert_eq!(splits_per_file(4, 14), 4);
        assert_eq!(splits_per_file(16, 14), 1);
        assert_eq!(splits_per_file(0, 0), 1);
    }

    /// Whatever the filter does with the column, and with its other columns
    /// in front of it.
    #[test]
    fn a_filter_on_a_column_that_cannot_be_read_is_refused() {
        let column = |index: usize| PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        };
        let is_null = |index| PlanExpr::IsNull {
            expr: Box::new(column(index)),
            span: None,
        };
        let schema = Schema::new(vec![
            Field::new("c0", DataType::Int64, true),
            Field::new(
                "c1",
                DataType::Duration(arrow::datatypes::TimeUnit::Second),
                true,
            ),
        ]);
        let both = PlanExpr::BinaryOp {
            left: Box::new(is_null(0)),
            op: arneb_sql_parser::ast::BinaryOp::And,
            right: Box::new(is_null(1)),
            span: None,
        };
        for (filter, refused) in [(is_null(0), false), (is_null(1), true), (both, true)] {
            let ctx = arneb_execution::ScanContext::default()
                .with_projection(vec![0])
                .with_filters(vec![filter.clone()]);
            let result = check_columns_read(&schema, &"f", &ctx, 2, &Some);
            assert_eq!(result.is_err(), refused, "{filter}");
        }
    }

    #[test]
    fn scan_parallelism_prefers_the_plan_property() {
        let mut props = std::collections::HashMap::new();
        assert_eq!(scan_parallelism(&props), local_scan_parallelism());
        props.insert(SCAN_PARALLELISM_PROPERTY.to_string(), "3".to_string());
        assert_eq!(scan_parallelism(&props), 3);
        props.insert(SCAN_PARALLELISM_PROPERTY.to_string(), "0".to_string());
        assert_eq!(scan_parallelism(&props), local_scan_parallelism());
    }
    use arneb_common::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;
    use object_store::memory::InMemory;
    use object_store::PutPayload;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    /// Write a 3-column file with `rows` rows in row groups of `rg_rows`
    /// into an in-memory store.
    async fn store_with_parquet(rows: i64, rg_rows: usize) -> (Arc<dyn ObjectStore>, ObjectPath) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i * 7))),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("row-{i}")),
                )),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rg_rows))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("t.parquet");
        store.put(&path, PutPayload::from(buf)).await.unwrap();
        (store, path)
    }

    /// The values of column `a` split `split` of `splits` reads, with
    /// `filters` pushed down.
    async fn read_split(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        filters: &[PlanExpr],
        split: usize,
        splits: usize,
    ) -> Vec<i64> {
        let builder = open_parquet_builder(store, path).await.unwrap();
        let mut stream =
            build_split_stream(builder, path, filters, &[], None, None, split, splits).unwrap();
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            values.extend(a.values().iter().copied());
        }
        values
    }

    #[tokio::test]
    async fn split_row_groups_gives_every_row_group_to_one_split() {
        let (store, path) = store_with_parquet(10_000, 1_000).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let rgs = builder.metadata().row_groups();
        assert_eq!(rgs.len(), 10);
        // One split, or fewer row groups than splits: split by row range.
        assert_eq!(split_row_groups(rgs, 0, 1), None);
        assert_eq!(split_row_groups(rgs, 0, 11), None);
        let assigned: Vec<Vec<usize>> = (0..4)
            .map(|split| split_row_groups(rgs, split, 4).unwrap())
            .collect();
        assert_eq!(
            assigned,
            vec![vec![0, 1, 2], vec![3, 4], vec![5, 6, 7], vec![8, 9]]
        );
    }

    /// Also when `SplitStream` converts a column or changes their order.
    #[tokio::test]
    async fn positions_stay_the_last_column() {
        use arrow::array::{ArrayRef, AsArray};
        use arrow::datatypes::Int64Type;
        let numbers: ArrayRef = Arc::new(Int64Array::from(vec![5, 6, 7]));
        let bytes = [[1u8; 16], [2; 16], [3; 16]];
        let uuids = arrow::array::FixedSizeBinaryArray::try_from_iter(bytes.iter());
        let uuids: ArrayRef = Arc::new(uuids.unwrap());
        let batch = RecordBatch::try_from_iter([("n", numbers), ("u", uuids)]).unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjectPath::from("u.parquet");
        store.put(&path, file.into()).await.unwrap();
        for roots in [&[0, 1][..], &[1, 0], &[1], &[0]] {
            let builder = open_positioned_parquet_builder(&store, &path).await;
            let stream =
                build_split_stream(builder.unwrap(), &path, &[], &[], Some(roots), None, 0, 1);
            let batches: Vec<_> = stream.unwrap().collect().await;
            let batch = batches[0].as_ref().unwrap();
            assert_eq!(batch.num_columns(), roots.len() + 1, "{roots:?}");
            let positions = batch.column(roots.len()).as_primitive::<Int64Type>();
            assert_eq!(positions.values(), &[0, 1, 2]);
        }
    }

    #[tokio::test]
    async fn positions_count_from_the_start_of_the_file() {
        let (store, path) = store_with_parquet(10_000, 1_000).await;
        let filter = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op: arneb_sql_parser::ast::BinaryOp::GtEq,
            right: Box::new(PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Int64(4_500),
                span: None,
            }),
            span: None,
        };
        // By whole row groups and by ranges of rows; also without a column.
        for splits in [1, 3, 17] {
            for (roots, filters) in [
                (&[0, 2][..], &[][..]),
                (&[0], std::slice::from_ref(&filter)),
                (&[], std::slice::from_ref(&filter)),
            ] {
                let mut seen = Vec::new();
                for split in 0..splits {
                    let builder = open_positioned_parquet_builder(&store, &path)
                        .await
                        .unwrap();
                    let mut stream = build_split_stream_without_rows(
                        builder,
                        &path,
                        filters,
                        &[],
                        Some(roots),
                        None,
                        split,
                        splits,
                        &[7, 4_501, 9_999],
                    )
                    .unwrap();
                    while let Some(batch) = stream.next().await {
                        let batch = batch.unwrap();
                        assert_eq!(batch.num_columns(), roots.len() + 1);
                        let positions = batch.column(roots.len());
                        if !roots.is_empty() {
                            assert_eq!(batch.column(0), positions);
                        }
                        let positions = positions.as_any().downcast_ref::<Int64Array>();
                        seen.extend(positions.unwrap().values().iter().copied());
                    }
                }
                let first = if filters.is_empty() { 0 } else { 4_500 };
                let live = (first..10_000).filter(|p| ![7, 4_501, 9_999].contains(p));
                assert_eq!(seen, live.collect::<Vec<i64>>(), "{splits} {roots:?}");
            }
        }
    }

    #[tokio::test]
    async fn splits_by_whole_row_groups_cover_the_file_once() {
        let (store, path) = store_with_parquet(10_000, 1_000).await;
        let mut all = Vec::new();
        for split in 0..4 {
            let values = read_split(&store, &path, &[], split, 4).await;
            // Whole row groups only: no row group is shared with another split.
            assert_eq!(values.len() % 1_000, 0, "split {split}");
            all.extend(values);
        }
        assert_eq!(all, (0..10_000).collect::<Vec<_>>());

        // A filter still prunes inside each split's row groups:
        // 4_500..5_500 lies in row groups 4 and 5, split 1 and split 2.
        let col = PlanExpr::Column {
            index: 0,
            name: "a".to_string(),
            span: None,
        };
        let cmp = |op, v| PlanExpr::BinaryOp {
            left: Box::new(col.clone()),
            op,
            right: Box::new(PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Int64(v),
                span: None,
            }),
            span: None,
        };
        use arneb_sql_parser::ast::BinaryOp;
        let filters = [cmp(BinaryOp::GtEq, 4_500), cmp(BinaryOp::Lt, 5_500)];
        let mut matched = Vec::new();
        for split in 0..4 {
            let values = read_split(&store, &path, &filters, split, 4).await;
            if split == 0 || split == 3 {
                assert!(
                    values.is_empty(),
                    "split {split} reads no matching row group"
                );
            }
            matched.extend(values);
        }
        assert_eq!(matched, (4_500..5_500).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn fewer_row_groups_than_splits_still_split_by_row_range() {
        let (store, path) = store_with_parquet(10_000, 5_000).await;
        let mut all = Vec::new();
        for split in 0..4 {
            let values = read_split(&store, &path, &[], split, 4).await;
            assert_eq!(values.len(), 2_500, "split {split}");
            all.extend(values);
        }
        assert_eq!(all, (0..10_000).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_split_reserves_only_the_row_groups_it_reads() {
        // Split by row group: the largest of the split's own row groups.
        let (store, path) = store_with_parquet(10_000, 1_000).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let meta = builder.metadata();
        for split in 0..4 {
            let groups = split_row_groups(meta.row_groups(), split, 4).unwrap();
            assert_eq!(
                split_buffer_bytes(meta, None, split, 4),
                buffer_bytes_of(meta, None, &groups),
                "split {split}"
            );
        }
        // One split reads the whole file: the file's largest row group.
        assert_eq!(
            split_buffer_bytes(meta, None, 0, 1),
            row_group_buffer_bytes(meta, None)
        );

        // Split by row range: the row groups the range overlaps. Rows
        // 0..2_500 lie in row group 0, 2_500..5_000 too, 5_000.. in 1.
        let (store, path) = store_with_parquet(10_000, 5_000).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let meta = builder.metadata();
        for (split, group) in [(0, 0), (1, 0), (2, 1), (3, 1)] {
            assert_eq!(
                split_buffer_bytes(meta, None, split, 4),
                buffer_bytes_of(meta, None, &[group]),
                "split {split}"
            );
        }
    }

    #[tokio::test]
    async fn row_group_buffer_bytes_counts_only_projected_columns() {
        let (store, path) = store_with_parquet(10_000, 2_500).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let all = row_group_buffer_bytes(builder.metadata(), None);
        let one = row_group_buffer_bytes(builder.metadata(), Some(&[0]));
        assert!(one > 0);
        assert!(
            one < all,
            "projecting 1 of 3 columns must shrink the estimate"
        );
        // The estimate is one row group, not the whole file.
        let file_bytes: i64 = builder
            .metadata()
            .row_groups()
            .iter()
            .map(|rg| rg.compressed_size())
            .sum();
        assert!((all as i64) < file_bytes);
    }

    #[tokio::test]
    async fn scan_stream_reserves_while_open_and_releases_at_end() {
        let (store, path) = store_with_parquet(10_000, 2_500).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let bytes = row_group_buffer_bytes(builder.metadata(), None);
        let schema = builder.schema().clone();
        let inner = build_split_stream(builder, &path, &[], &[], None, None, 0, 1).unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let mut stream =
            ParquetBatchStream::new(schema, inner, path.to_string()).with_memory_pool(&pool, bytes);
        assert_eq!(pool.reserved(), 0, "nothing reserved before the first poll");

        let first = stream.next().await.unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert_eq!(pool.reserved(), bytes);

        let mut rows = first.num_rows();
        while let Some(b) = stream.next().await {
            rows += b.unwrap().num_rows();
        }
        assert_eq!(rows, 10_000);
        assert_eq!(pool.reserved(), 0, "released once the stream is exhausted");
    }

    #[tokio::test]
    async fn scan_stream_releases_on_drop_mid_stream() {
        let (store, path) = store_with_parquet(10_000, 2_500).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let bytes = row_group_buffer_bytes(builder.metadata(), None);
        let schema = builder.schema().clone();
        let inner = build_split_stream(builder, &path, &[], &[], None, None, 0, 1).unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let mut stream =
            ParquetBatchStream::new(schema, inner, path.to_string()).with_memory_pool(&pool, bytes);
        stream.next().await.unwrap().unwrap();
        assert_eq!(pool.reserved(), bytes);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn scan_stream_records_bytes_when_pool_is_full() {
        let (store, path) = store_with_parquet(10_000, 2_500).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let bytes = row_group_buffer_bytes(builder.metadata(), None);
        let schema = builder.schema().clone();
        let inner = build_split_stream(builder, &path, &[], &[], None, None, 0, 1).unwrap();
        // Fill the pool to its limit with another consumer: the scan must
        // still succeed, and its buffer must be recorded past the limit.
        let limit = bytes / 2;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let mut other = MemoryConsumer::new("Other").register(pool.clone());
        other.try_grow(limit).unwrap();
        let mut stream =
            ParquetBatchStream::new(schema, inner, path.to_string()).with_memory_pool(&pool, bytes);

        let mut rows = stream.next().await.unwrap().unwrap().num_rows();
        assert_eq!(pool.reserved(), limit + bytes, "recorded over the limit");
        assert!(pool.try_grow(&MemoryConsumer::new("Join"), 1).is_err());
        while let Some(b) = stream.next().await {
            rows += b.unwrap().num_rows();
        }
        assert_eq!(rows, 10_000);
        assert_eq!(pool.reserved(), limit, "scan bytes released at end");
        drop(other);
        assert_eq!(pool.reserved(), 0);
    }

    /// Read every split of `path` concurrently, one task per split, with a
    /// consumer that sleeps after each batch. `gate = None` gives each split
    /// its own gate (no back-pressure). Returns column `a`'s values, sorted.
    async fn read_splits_concurrently(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
        splits: usize,
        pool: &Arc<dyn MemoryPool>,
        gate: Option<Arc<ScanAdmission>>,
    ) -> Vec<i64> {
        let mut tasks = Vec::new();
        for split in 0..splits {
            let (store, path, pool, gate) =
                (store.clone(), path.clone(), pool.clone(), gate.clone());
            tasks.push(tokio::spawn(async move {
                let builder = open_parquet_builder(&store, &path).await.unwrap();
                let bytes = split_buffer_bytes(builder.metadata(), None, split, splits);
                let schema = builder.schema().clone();
                let inner =
                    build_split_stream(builder, &path, &[], &[], None, Some(500), split, splits)
                        .unwrap();
                let gate = gate.unwrap_or_else(|| Arc::new(ScanAdmission::new()));
                let mut stream = ParquetBatchStream::new(schema, inner, path.to_string())
                    .with_admission(&pool, gate, bytes);
                let mut values = Vec::new();
                while let Some(batch) = stream.next().await {
                    let batch = batch.unwrap();
                    let a = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    values.extend(a.values().iter().copied());
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
                values
            }));
        }
        let mut all = Vec::new();
        for t in tasks {
            all.extend(t.await.unwrap());
        }
        all.sort_unstable();
        all
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_scan_under_a_tiny_cap_waits_instead_of_growing_past_it() {
        const SPLITS: usize = 8;
        let (store, path) = store_with_parquet(16_000, 1_000).await;
        let builder = open_parquet_builder(&store, &path).await.unwrap();
        let buffer = (0..SPLITS)
            .map(|s| split_buffer_bytes(builder.metadata(), None, s, SPLITS))
            .max()
            .unwrap();
        let expected: Vec<i64> = (0..16_000).collect();

        // Without a shared gate every split records its buffer at once.
        let greedy = Arc::new(GreedyMemoryPool::new(buffer / 2));
        let pool: Arc<dyn MemoryPool> = greedy.clone();
        let values = read_splits_concurrently(&store, &path, SPLITS, &pool, None).await;
        assert_eq!(values, expected);
        assert!(
            greedy.reserved_peak() > 4 * buffer,
            "ungated peak {} should be several buffers",
            greedy.reserved_peak()
        );

        // A cap below one buffer: the forced minimum, one split at a time.
        let cap = buffer / 2;
        let greedy = Arc::new(GreedyMemoryPool::new(cap));
        let pool: Arc<dyn MemoryPool> = greedy.clone();
        let gate = Arc::new(ScanAdmission::new());
        let values =
            read_splits_concurrently(&store, &path, SPLITS, &pool, Some(gate.clone())).await;
        assert_eq!(values, expected, "same rows under the cap");
        assert!(
            greedy.reserved_peak() <= cap + buffer,
            "peak {} > cap {cap} + one buffer {buffer}",
            greedy.reserved_peak()
        );
        assert_eq!(pool.reserved(), 0);
        assert_eq!(gate.admitted(), 0);

        // Room for about two buffers, part of it held by another consumer.
        let cap = 3 * buffer;
        let greedy = Arc::new(GreedyMemoryPool::new(cap));
        let pool: Arc<dyn MemoryPool> = greedy.clone();
        let mut other = MemoryConsumer::new("Other").register(pool.clone());
        other.try_grow(buffer).unwrap();
        let values = read_splits_concurrently(
            &store,
            &path,
            SPLITS,
            &pool,
            Some(Arc::new(ScanAdmission::new())),
        )
        .await;
        assert_eq!(values, expected);
        assert!(
            greedy.reserved_peak() <= cap,
            "peak {} > cap {cap}",
            greedy.reserved_peak()
        );
        drop(other);
        assert_eq!(pool.reserved(), 0);
    }

    /// Deleted positions count from the start of the file: whatever the
    /// split, the row groups pruned and the rows filtered, the same rows go.
    #[tokio::test]
    async fn deleted_rows_go_with_any_split_and_filter() {
        use arneb_common::types::ScalarValue;
        let (store, path) = store_with_parquet(1000, 100).await;
        let column = |index| PlanExpr::Column {
            index,
            name: String::new(),
            span: None,
        };
        let from_250 = PlanExpr::BinaryOp {
            left: Box::new(column(0)),
            op: arneb_sql_parser::ast::BinaryOp::GtEq,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int64(250),
                span: None,
            }),
            span: None,
        };
        // Row group edges, runs, a whole row group, past the end.
        let mut deleted: Vec<u64> = vec![0, 99, 100, 249, 250, 251, 999, 5000];
        deleted.extend(400..500);
        deleted.sort_unstable();
        for (filters, first) in [(vec![], 0), (vec![from_250], 250)] {
            for splits in [1, 3, 10, 14] {
                let mut seen = Vec::new();
                for split in 0..splits {
                    let builder = open_parquet_builder(&store, &path).await.unwrap();
                    let mut stream = build_split_stream_without_rows(
                        builder,
                        &path,
                        &filters,
                        &[],
                        Some(&[0]),
                        Some(64),
                        split,
                        splits,
                        &deleted,
                    )
                    .unwrap();
                    while let Some(batch) = stream.next().await {
                        let batch = batch.unwrap();
                        let a = batch.column(0).as_any().downcast_ref::<Int64Array>();
                        seen.extend(a.unwrap().values().iter().copied());
                    }
                }
                seen.sort_unstable();
                let expected: Vec<i64> = (first..1000)
                    .filter(|v| !deleted.contains(&(*v as u64)))
                    .collect();
                assert_eq!(seen, expected, "{splits} splits, from {first}");
            }
        }
    }
}
