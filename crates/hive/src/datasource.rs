//! Hive data source and connector factory.
//!
//! [`HiveDataSource`] reads the Parquet or ORC data files of a Hive table
//! from an object store location (as discovered through HMS or AWS
//! Glue) and implements the [`DataSource`] trait for the execution
//! engine. The file format is taken from the partition's or table's storage
//! descriptor (see [`HiveFileFormat`]); everything else — file listing,
//! partition values, splits, projection — is shared by both formats.
//!
//! [`HiveConnectorFactory`] creates [`HiveDataSource`] instances from the
//! scan's properties: an unpartitioned table lists the files at its
//! location; a partitioned table lists the files of each partition
//! registered in the metastore, at that partition's own location.

pub(crate) mod partitions;

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, StringArray};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::DataType as ArrowDataType;
use async_trait::async_trait;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use parquet::schema::types::SchemaDescriptor;
use serde::{Deserialize, Serialize};
use tracing::debug;

use arneb_common::error::{ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::parquet_scan::{self, ParquetBatchStream};
use arneb_connectors::scan_adapter::{
    adapt_batch, field_by_name, remap_filter, ColumnSource, ValueSource,
};
use arneb_connectors::storage::{StorageRegistry, StorageUri};
use arneb_connectors::{ConnectorFactory, TableWriteProvider};
use arneb_delta::DeltaTables;
use arneb_execution::{ConstantColumns, DataSource, DynamicFilterDomain, ScanContext};
use arneb_hudi::HudiTables;
use arneb_iceberg::write_provider::IcebergWriteProvider;
use arneb_planner::pushdown::ScanPath;
use arneb_planner::PlanExpr;

use crate::catalog::HmsClient;
use crate::orc;
use crate::writes::HiveIcebergTables;

pub use partitions::encode_partitions;

/// Table-scan property keys set by
/// [`HiveTableProvider`](crate::catalog::HiveTableProvider) and read by
/// [`HiveConnectorFactory`]. They travel with the plan to workers.
pub mod props {
    /// Object-store URI of the table's data directory.
    pub const LOCATION: &str = "location";
    /// Hive storage descriptor input format class.
    pub const INPUT_FORMAT: &str = "input_format";
    /// Hive storage descriptor SerDe class.
    pub const SERDE_LIB: &str = "serde_lib";
    /// Original data column positions for files with positional names.
    pub const DATA_ORDINALS: &str = "data_ordinals";
    /// Number of partition key columns; they are the last columns of the
    /// table schema.
    pub const PARTITION_COLUMNS: &str = "partition_columns";
    /// Registered partitions encoded by [`super::encode_partitions`].
    /// Absence permits directory discovery. An empty array means no partitions.
    pub const PARTITIONS: &str = "partitions";
    /// `"true"` for Hive ACID (transactional) tables.
    pub const TRANSACTIONAL: &str = "transactional";
}

/// Hive's marker directory value for a NULL partition key.
const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Storage format declared by a Hive table or partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HiveFileFormat {
    /// Apache Parquet (`MapredParquetInputFormat` / `ParquetHiveSerDe`).
    Parquet,
    /// Apache ORC (`OrcInputFormat` / `OrcSerde`).
    Orc,
    /// A partition format error deferred until a file survives scan filters.
    Unsupported(String),
}

impl HiveFileFormat {
    /// Detect the format from the Hive input format and SerDe classes.
    /// Tables without either (e.g. registered by hand in tests) are read as
    /// Parquet; any other format (text, Avro, RCFile, ...) is rejected.
    pub fn detect(input_format: &str, serde_lib: &str) -> Result<Self, ConnectorError> {
        match Self::declared_format(Some(input_format), Some(serde_lib)) {
            Some(Self::Unsupported(reason)) => Err(ConnectorError::UnsupportedOperation(reason)),
            format => Ok(format.unwrap_or(Self::Parquet)),
        }
    }

    /// A missing declaration lets the partition inherit the table format.
    pub(crate) fn declared_format(
        input_format: Option<&str>,
        serde_lib: Option<&str>,
    ) -> Option<Self> {
        let input_format = input_format.unwrap_or_default().trim();
        let serde_lib = serde_lib.unwrap_or_default().trim();

        if input_format.is_empty() && serde_lib.is_empty() {
            return None;
        }

        let mut classes = format!("{input_format} {serde_lib}");
        classes.make_ascii_lowercase();

        if classes.contains("orcinputformat") || classes.contains("orcserde") {
            Some(Self::Orc)
        } else if classes.contains("parquet") {
            Some(Self::Parquet)
        } else {
            Some(Self::Unsupported(format!(
                "unsupported Hive storage format (input format '{input_format}', \
                 serde '{serde_lib}'): only Parquet and ORC tables can be read"
            )))
        }
    }
}

/// A partition registered in HMS or Glue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HivePartition {
    /// Raw partition values, one per partition column, in column order.
    pub values: Vec<String>,
    /// Object-store URI of the partition's data directory. Empty when HMS
    /// recorded none, in which case Hive's default layout under the table
    /// location applies.
    pub location: String,
    /// Missing declarations, including older plans, inherit the table format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<HiveFileFormat>,
}

impl HivePartition {
    /// Check positional keys both at catalog lookup and when reading a worker plan.
    pub(crate) fn validate_key_count(&self, expected: usize) -> Result<(), ConnectorError> {
        if self.values.len() != expected {
            return Err(ConnectorError::ReadError(format!(
                "Hive partition has {} values but the table has {expected} partition columns",
                self.values.len()
            )));
        }

        Ok(())
    }
}

// Bound outstanding LISTs per scan on each node.
pub(crate) const PARTITION_LIST_CONCURRENCY: usize = 16;

struct ListedPartition<'a> {
    index: usize,
    location: Cow<'a, str>,
    store: Arc<dyn ObjectStore>,
    paths: Vec<ObjectPath>,
}

/// One data file and the values of the table's partition columns for it.
#[derive(Debug, Clone)]
struct HiveFile {
    format: HiveFileFormat,
    /// Store holding the file: a partition may live in another bucket than
    /// the table.
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    /// One-row array per partition column, in the column's table type.
    partition_values: Vec<ArrayRef>,
}

// ---------------------------------------------------------------------------
// HiveDataSource
// ---------------------------------------------------------------------------

/// Data source that reads the data files of a Hive table.
///
/// The file list is computed once at construction time (by
/// [`HiveConnectorFactory::create_data_source`]). Each file is exposed as
/// `splits_per_file` scan partitions; [`scan`](DataSource::scan) for
/// partition `i` reads one split of one file.
///
/// The schema is the table's data columns followed by its partition
/// columns, whose values come from each file's registered partition or,
/// without registered partitions, from the `key=value` directories it lives under.
pub struct HiveDataSource {
    /// Column schema from the metastore: data columns, then partition columns.
    column_schema: Vec<ColumnInfo>,
    /// Set only if skipping unsupported fields shifted the remaining columns.
    data_ordinals: Option<Vec<usize>>,
    /// Number of trailing partition columns in `column_schema`.
    partition_column_count: usize,
    /// Pre-listed data files of the table.
    files: Vec<HiveFile>,
    /// Number of logical sub-partitions per file (1 = legacy
    /// one-partition-per-file). Each sub-partition reads a slice of the
    /// file (Parquet: a row range; ORC: a stripe or row range), exposing
    /// more parallel scan tasks than the raw file count when the workload
    /// has many CPU cores and few files.
    splits_per_file: usize,
}

impl HiveDataSource {
    /// Create an unpartitioned Parquet data source with a pre-listed file set.
    ///
    /// - `store`: the object store for the table location.
    /// - `column_schema`: column metadata from the metastore.
    /// - `file_paths`: pre-listed Parquet files.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        column_schema: Vec<ColumnInfo>,
        file_paths: Vec<ObjectPath>,
    ) -> Self {
        let files = file_paths
            .into_iter()
            .map(|path: ObjectPath| HiveFile {
                format: HiveFileFormat::Parquet,
                store: store.clone(),
                path,
                partition_values: Vec::new(),
            })
            .collect();
        Self::with_files(column_schema, 0, files)
    }

    fn with_files(
        column_schema: Vec<ColumnInfo>,
        partition_column_count: usize,
        files: Vec<HiveFile>,
    ) -> Self {
        let splits_per_file =
            parquet_scan::splits_per_file(files.len(), parquet_scan::local_scan_parallelism());
        Self {
            data_ordinals: None,
            column_schema,
            partition_column_count,
            files,
            splits_per_file,
        }
    }

    /// Size the splits for the planning node's scan-parallelism `target`
    /// ([`parquet_scan::scan_parallelism`]) instead of this node's cores, so
    /// every node exposes the same partitions (#157).
    pub fn with_scan_parallelism(mut self, target: usize) -> Self {
        self.splits_per_file = parquet_scan::splits_per_file(self.files.len(), target);
        self
    }

    /// Async constructor that lists the Parquet files under `prefix`
    /// before building an unpartitioned Parquet source. Convenience for
    /// callers and tests that don't already have the file list in hand.
    pub async fn from_prefix(
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        column_schema: Vec<ColumnInfo>,
    ) -> Result<Self, ExecutionError> {
        Self::open(store, prefix, column_schema, HiveFileFormat::Parquet, 0).await
    }

    /// List the data files under `prefix` and resolve each file's partition
    /// values from its `key=value` directories.
    ///
    /// `column_schema` is the table's data columns followed by its
    /// `partition_column_count` partition columns. Fails on Hive ACID
    /// directory layouts (`base_N` / `delta_N_M`). For a partitioned table,
    /// files not under a directory for every partition column are skipped,
    /// as Trino ignores them. Tables with registered partitions use
    /// [`open_partitions`](Self::open_partitions) instead.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        column_schema: Vec<ColumnInfo>,
        format: HiveFileFormat,
        partition_column_count: usize,
    ) -> Result<Self, ExecutionError> {
        let partition_columns = partition_columns(&column_schema, partition_column_count)?;
        let mut files = Vec::new();
        for path in list_data_files(&store, &prefix).await? {
            let Some(raw) = directory_partition_values(&prefix, &path, partition_columns) else {
                debug!("skipping '{path}': not under a directory for every partition column");
                continue;
            };
            let partition_values = typed_partition_values(&raw, partition_columns, &path)?;
            files.push(HiveFile {
                format: format.clone(),
                store: store.clone(),
                path,
                partition_values,
            });
        }
        Ok(Self::with_files(
            column_schema,
            partition_column_count,
            files,
        ))
    }

    /// List the data files of each registered partition, at that
    /// partition's own location, the way Trino and Hive read a partitioned
    /// table. Files under the table location that belong to no registered
    /// partition are never read.
    ///
    /// HMS partitions without a location use Hive's default layout.
    /// Listings run concurrently and yield files in metastore order.
    pub async fn open_partitions(
        registry: &StorageRegistry,
        table_location: &str,
        column_schema: Vec<ColumnInfo>,
        format: HiveFileFormat,
        partition_column_count: usize,
        partitions: &[HivePartition],
    ) -> Result<Self, ConnectorError> {
        let partition_columns = partition_columns(&column_schema, partition_column_count)
            .map_err(|e: ExecutionError| ConnectorError::ReadError(e.to_string()))?;

        let listings = (0..partitions.len()).map(|index: usize| async move {
            let partition = &partitions[index];
            partition.validate_key_count(partition_columns.len())?;

            let location = if partition.location.is_empty() {
                Cow::Owned(format!(
                    "{}/{}",
                    table_location.trim_end_matches('/'),
                    partition_name(partition_columns, &partition.values),
                ))
            } else {
                Cow::Borrowed(partition.location.as_str())
            };

            let uri = StorageUri::parse(&location)?;
            let store = registry.get_store(&uri)?;

            // An escaped partition directory (`ds=a%2Fb`) is a literal key,
            // and the location names it with the same `%`.
            let prefix = uri.object_path();
            let paths = list_data_files(&store, &prefix)
                .await
                .map_err(|e: ExecutionError| ConnectorError::ReadError(e.to_string()))?;

            Ok::<_, ConnectorError>(ListedPartition {
                index,
                location,
                store,
                paths,
            })
        });

        // Refill a slot whenever any directory completes. Keep only nonempty
        // results, then restore metastore order for stable split numbering.
        let mut directories = Vec::new();
        let mut listings =
            futures::stream::iter(listings).buffer_unordered(PARTITION_LIST_CONCURRENCY);

        while let Some(result) = listings.next().await {
            let directory = result?;

            if !directory.paths.is_empty() {
                directories.push(directory);
            }
        }

        drop(listings);
        directories.sort_unstable_by_key(|directory: &ListedPartition<'_>| directory.index);

        let mut files = Vec::new();

        for ListedPartition {
            index,
            location,
            store,
            paths,
        } in directories
        {
            let partition = &partitions[index];

            let mut file_format = partition.format.as_ref().unwrap_or(&format).clone();

            if let HiveFileFormat::Unsupported(reason) = &mut file_format {
                reason.push_str(" in partition ");
                reason.push_str(&partition_name(partition_columns, &partition.values));
            }

            let partition_values =
                typed_partition_values(&partition.values, partition_columns, &location)
                    .map_err(|e: ExecutionError| ConnectorError::ReadError(e.to_string()))?;

            files.extend(paths.into_iter().map(|path: ObjectPath| HiveFile {
                format: file_format.clone(),
                store: store.clone(),
                path,
                partition_values: partition_values.clone(),
            }));
        }

        Ok(Self::with_files(
            column_schema,
            partition_column_count,
            files,
        ))
    }

    /// Scan one split of a Parquet file. The data columns the file has (see
    /// [`parquet_roots`]) are cast to the table's types, the others read as
    /// NULL; partition columns have the file's partition values.
    async fn scan_parquet(
        &self,
        ctx: &ScanContext,
        file: &HiveFile,
        projection: &[usize],
        output_schema: arrow::datatypes::SchemaRef,
        split_idx: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let n_data = self.column_schema.len() - self.partition_column_count;
        let builder = parquet_scan::open_parquet_builder(&file.store, &file.path).await?;
        let data_roots = parquet_roots(
            builder.parquet_schema(),
            &self.column_schema[..n_data],
            self.data_ordinals.as_deref(),
        );
        // `None` for a partition column too: its value comes from the
        // partition, even when the file has a column of that name.
        let file_root_of = |i: usize| data_roots.get(i).copied().flatten();
        let mut roots: Vec<usize> = projection.iter().filter_map(|&i| file_root_of(i)).collect();
        roots.sort_unstable();
        roots.dedup();
        let sources: Vec<ColumnSource> = projection
            .iter()
            .map(|&i| match (i.checked_sub(n_data), file_root_of(i)) {
                (Some(p), _) => Ok(ColumnSource::Constant(file.partition_values[p].clone())),
                (None, Some(root)) => {
                    let at = roots.binary_search(&root).unwrap_or_default();
                    let column = &self.column_schema[i];
                    let table_type = ArrowDataType::from(column.data_type.clone());
                    if !table_type.is_nested() {
                        return Ok(ColumnSource::File(at));
                    }
                    let file_type = builder.schema().field(root).data_type();
                    let source = ValueSource::new(file_type, &table_type, &field_by_name);
                    let source = source.map_err(|e| {
                        ExecutionError::InvalidOperation(format!(
                            "column '{}' in '{}': {e}",
                            column.name, file.path
                        ))
                    })?;
                    Ok(ColumnSource::Nested(at, source))
                }
                (None, None) => Ok(ColumnSource::Null),
            })
            .collect::<Result<_, ExecutionError>>()?;
        // Filters and dynamic filter domains are pushed only on columns the
        // file has with the table's type: the row-group statistics and the
        // Parquet predicates are compared with values of that type. The
        // others stay above the scan.
        let file_fields = builder.schema().fields();
        let pushed_root_of = |i: usize| -> Option<usize> {
            let root = file_root_of(i)?;
            let table_type: ArrowDataType = self.column_schema[i].data_type.clone().into();
            (file_fields.get(root)?.data_type() == &table_type).then_some(root)
        };
        // Nothing to map when every column has the table's index in the file
        // too. This saves a copy for every split of a dynamic filter's IN
        // list, which can hold hundreds of thousands of keys.
        let same_columns = (0..self.column_schema.len()).all(|i| pushed_root_of(i) == Some(i));
        let (filters, domains): (Cow<[PlanExpr]>, Cow<[DynamicFilterDomain]>) = if same_columns {
            (
                Cow::from(&ctx.filters),
                Cow::from(&ctx.dynamic_filter_domains),
            )
        } else {
            let filters = ctx
                .filters
                .iter()
                .filter_map(|f| remap_filter(f, &pushed_root_of));
            let domains = ctx.dynamic_filter_domains.iter().filter_map(|d| {
                Some(DynamicFilterDomain {
                    column_index: pushed_root_of(d.column_index)?,
                    ..d.clone()
                })
            });
            (filters.collect(), domains.collect())
        };
        let buffer_bytes = parquet_scan::split_buffer_bytes(
            builder.metadata(),
            Some(&roots),
            split_idx,
            self.splits_per_file,
        ) + arneb_connectors::parquet_pushdown::row_filter_set_bytes(&filters);
        let stream = parquet_scan::build_split_stream(
            builder,
            &file.path,
            &filters,
            &domains,
            Some(&roots),
            ctx.batch_size,
            split_idx,
            self.splits_per_file,
        )?;

        // True pipelined streaming: yield Parquet batches as they're
        // produced instead of collecting the whole partition's output
        // into a Vec first. The earlier `collect → stream_from_batches`
        // path held an entire partition's worth of decoded Arrow
        // batches in memory before the downstream operator saw the
        // first row — for a 6M-row lineitem scan with 7 projected
        // columns that's ~336 MB per query, which dominated the
        // single-table-aggregate work-memory delta vs Trino.
        let schema = output_schema.clone();
        let path = file.path.to_string();
        let stream = ParquetBatchStream::new(output_schema, stream, path.clone()).with_adapter(
            Box::new(move |batch| adapt_batch(&schema, &sources, &path, batch)),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}

impl fmt::Debug for HiveDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HiveDataSource")
            .field("files", &self.files.len())
            .field("columns", &self.column_schema.len())
            .field("partition_columns", &self.partition_column_count)
            .finish()
    }
}

#[async_trait]
impl DataSource for HiveDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.column_schema.clone()
    }

    fn uses_skip_filters(&self) -> bool {
        self.partition_column_count > 0
    }

    fn partition_count(&self) -> usize {
        (self.files.len() * self.splits_per_file).max(1)
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let full_schema = column_info_to_arrow_schema(&self.column_schema);
        let projection: Vec<usize> = match &ctx.projection {
            Some(p) => p.clone(),
            None => (0..self.column_schema.len()).collect(),
        };
        if let Some(bad) = projection
            .iter()
            .find(|&&i| i >= full_schema.fields().len())
        {
            return Err(ExecutionError::InvalidOperation(format!(
                "HiveDataSource: projection index {bad} out of range"
            )));
        }
        let output_schema = Arc::new(arrow::datatypes::Schema::new(
            projection
                .iter()
                .map(|&i| full_schema.field(i).clone())
                .collect::<Vec<_>>(),
        ));

        if self.files.is_empty() {
            debug!("no data files registered on HiveDataSource");
            return Ok(stream_from_batches(output_schema, vec![]));
        }

        let (file_idx, split_idx) = parquet_scan::split_index(
            "HiveDataSource",
            partition,
            self.files.len(),
            self.splits_per_file,
        )?;
        let file = &self.files[file_idx];

        // Partition values the filters rule out: the file is not opened. The
        // scan keeps the partition, empty, so every node numbers them alike.
        if self.partition_column_count > 0 {
            let first = self.column_schema.len() - self.partition_column_count;
            let ruled_out = ConstantColumns::new(first, &file.partition_values)
                .is_some_and(|values| values.rule_out(ctx));

            if ruled_out {
                tracing::info!(
                    target: "arneb::profile",
                    op = "HiveScan",
                    partition,
                    splits_skipped = 1_u64,
                    "Hive split skipped"
                );

                debug!(path = %file.path, split_idx, "skipped file: partition values filtered out");
                return Ok(stream_from_batches(output_schema, vec![]));
            }
        }

        match &file.format {
            HiveFileFormat::Unsupported(reason) => {
                Err(ExecutionError::InvalidOperation(reason.clone()))
            }
            HiveFileFormat::Orc => {
                let n_data = self.column_schema.len() - self.partition_column_count;
                orc::scan(orc::OrcScan {
                    store: &file.store,
                    path: &file.path,
                    data_columns: &self.column_schema[..n_data],
                    data_ordinals: self.data_ordinals.as_deref(),
                    projection: &projection,
                    partition_values: &file.partition_values,
                    output_schema,
                    batch_size: ctx
                        .batch_size
                        .unwrap_or_else(arneb_connectors::file::scan_default_batch_size),
                    split_idx,
                    splits_per_file: self.splits_per_file,
                })
                .await
            }
            HiveFileFormat::Parquet => {
                self.scan_parquet(ctx, file, &projection, output_schema, split_idx)
                    .await
            }
        }
    }
}

/// `true` for a Hive ACID directory name: `base_N`, `delta_N_M[_S]`,
/// `delete_delta_N_M[_S]` (optionally with a `_vN` visibility suffix).
fn is_acid_dir(name: &str) -> bool {
    let rest = name
        .strip_prefix("base_")
        .or_else(|| name.strip_prefix("delete_delta_"))
        .or_else(|| name.strip_prefix("delta_"));
    rest.is_some_and(|r| {
        r.split('_')
            .next()
            .is_some_and(|n| n.parse::<u64>().is_ok())
    })
}

/// List all data files under a given prefix in an object store.
///
/// Skips hidden entries following the Hadoop/Hive convention: any file or
/// directory whose name starts with `.` or `_` is hidden (e.g. `_SUCCESS`,
/// `_committed_*`, `.part-xxx.parquet.crc`, `.trino-staging/`). This
/// matches Trino's `HiveFileIterator`. No extension-based filtering is
/// applied. The partition or table format decides how to read the remaining
/// files. Hive ACID layouts are rejected rather than misread.
async fn list_data_files(
    store: &Arc<dyn ObjectStore>,
    prefix: &ObjectPath,
) -> Result<Vec<ObjectPath>, ExecutionError> {
    let mut paths = Vec::new();
    let mut listing = store.list(Some(prefix));
    while let Some(result) = listing.next().await {
        let meta = result.map_err(|e| {
            ExecutionError::InvalidOperation(format!("failed to list files at '{}': {}", prefix, e))
        })?;
        let parts: Vec<String> = relative_parts(prefix, &meta.location);
        if parts
            .iter()
            .any(|p| p.starts_with('.') || p.starts_with('_'))
        {
            continue;
        }
        let dirs = &parts[..parts.len().saturating_sub(1)];
        if let Some(acid) = dirs.iter().find(|d| is_acid_dir(d)) {
            return Err(ExecutionError::InvalidOperation(format!(
                "Hive ACID (transactional) tables are not supported: found '{acid}' \
                 directory under '{prefix}'"
            )));
        }
        if meta.size > 0 {
            paths.push(meta.location);
        }
    }
    // Object stores need not list in a stable order. Partition `p` must name
    // the same file on every node (#157).
    paths.sort();
    Ok(paths)
}

/// Path segments of `path` below `prefix` (directories, then the file name).
fn relative_parts(prefix: &ObjectPath, path: &ObjectPath) -> Vec<String> {
    match path.prefix_match(prefix) {
        Some(parts) => parts.map(|p| p.as_ref().to_string()).collect(),
        None => path.parts().map(|p| p.as_ref().to_string()).collect(),
    }
}

/// Undo Hive's partition-path escaping (`%XX` hex escapes).
fn unescape_path_name(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = |b: u8| (b as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The trailing `count` partition columns of a table schema.
fn partition_columns(
    column_schema: &[ColumnInfo],
    count: usize,
) -> Result<&[ColumnInfo], ExecutionError> {
    if count > column_schema.len() {
        return Err(ExecutionError::InvalidOperation(format!(
            "Hive table has {count} partition columns but only {} columns",
            column_schema.len()
        )));
    }
    Ok(&column_schema[column_schema.len() - count..])
}

/// Raw partition values of one data file from its `key=value` directories
/// (keys matched case-insensitively), or `None` when a partition column
/// has no directory.
fn directory_partition_values(
    prefix: &ObjectPath,
    path: &ObjectPath,
    partition_columns: &[ColumnInfo],
) -> Option<Vec<String>> {
    if partition_columns.is_empty() {
        return Some(Vec::new());
    }
    let parts = relative_parts(prefix, path);
    let dirs = &parts[..parts.len().saturating_sub(1)];
    let kv: HashMap<String, String> = dirs
        .iter()
        .filter_map(|d| d.split_once('='))
        .map(|(k, v)| {
            (
                unescape_path_name(k).to_ascii_lowercase(),
                unescape_path_name(v),
            )
        })
        .collect();
    partition_columns
        .iter()
        .map(|col| kv.get(&col.name.to_ascii_lowercase()).cloned())
        .collect()
}

/// Convert raw partition values to one-row arrays in the columns' table
/// types. `__HIVE_DEFAULT_PARTITION__` is NULL. `source` names the file or
/// partition location in errors.
fn typed_partition_values(
    raw: &[impl AsRef<str>],
    partition_columns: &[ColumnInfo],
    source: &dyn fmt::Display,
) -> Result<Vec<ArrayRef>, ExecutionError> {
    raw.iter()
        .zip(partition_columns)
        .map(|(raw, col)| {
            let raw = raw.as_ref();
            let target: ArrowDataType = col.data_type.clone().into();
            if raw == HIVE_DEFAULT_PARTITION {
                return Ok(new_null_array(&target, 1));
            }
            let strict = CastOptions {
                safe: false,
                ..Default::default()
            };
            let text: ArrayRef = Arc::new(StringArray::from(vec![raw]));
            cast_with_options(&text, &target, &strict).map_err(|e| {
                ExecutionError::InvalidOperation(format!(
                    "partition value '{raw}' of column '{}' in '{source}' is not a valid {}: {e}",
                    col.name, col.data_type
                ))
            })
        })
        .collect()
}

/// Escape a partition key or value the way Hive's `FileUtils.escapePathName`
/// does when it lays out partition directories.
fn escape_path_name(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        let escape = matches!(
            c,
            '\u{01}'
                ..='\u{1F}'
                    | '"'
                    | '#'
                    | '%'
                    | '\''
                    | '*'
                    | '/'
                    | ':'
                    | '='
                    | '?'
                    | '\\'
                    | '\u{7F}'
                    | '{'
                    | '['
                    | ']'
                    | '^'
        );
        if escape {
            out.push_str(&format!("%{:02X}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}

/// Hive's escaped partition name, shared by default locations and errors.
fn partition_name(partition_columns: &[ColumnInfo], values: &[String]) -> String {
    let mut name = String::new();

    for (col, value) in partition_columns.iter().zip(values) {
        if !name.is_empty() {
            name.push('/');
        }

        name.push_str(&escape_path_name(&col.name.to_ascii_lowercase()));
        name.push('=');
        name.push_str(&escape_path_name(value));
    }

    name
}

/// The root column of a Parquet file each of the table's `data_columns` is
/// read from, `None` for one the file does not have.
///
/// Columns are matched by name, ignoring case; of file columns that differ
/// only in case the one spelled as in the table is taken, else the first.
/// A file with only positional names (`_col0`, `_col1`, ...), none of them a
/// column of the table, is matched by position.
fn parquet_roots(
    file: &SchemaDescriptor,
    data_columns: &[ColumnInfo],
    data_ordinals: Option<&[usize]>,
) -> Vec<Option<usize>> {
    let file_columns = file.root_schema().get_fields();
    let mut exact = HashMap::new();
    let mut any_case = HashMap::new();
    for (root, column) in file_columns.iter().enumerate() {
        exact.entry(column.name()).or_insert(root);
        any_case.entry(column.name().to_lowercase()).or_insert(root);
    }
    let by_name: Vec<Option<usize>> = data_columns
        .iter()
        .map(|c| {
            exact
                .get(c.name.as_str())
                .or_else(|| any_case.get(&c.name.to_lowercase()))
                .copied()
        })
        .collect();
    let positional = by_name.iter().all(Option::is_none)
        && file_columns
            .iter()
            .all(|c| orc::is_positional_name(c.name()));

    if positional {
        return (0..data_columns.len())
            .map(|i: usize| positional_column(data_ordinals, i, file_columns.len()))
            .collect();
    }

    by_name
}

/// Resolve a visible column in a positional file. Older files can lack trailing fields.
pub(crate) fn positional_column(
    ordinals: Option<&[usize]>,
    index: usize,
    file_columns: usize,
) -> Option<usize> {
    let ordinal = ordinals.map_or(index, |positions: &[usize]| positions[index]);

    (ordinal < file_columns).then_some(ordinal)
}

/// Convert `ColumnInfo` slice to an Arrow schema.
fn column_info_to_arrow_schema(columns: &[ColumnInfo]) -> Arc<arrow::datatypes::Schema> {
    let fields: Vec<arrow::datatypes::Field> = columns.iter().map(|c| c.clone().into()).collect();
    Arc::new(arrow::datatypes::Schema::new(fields))
}

// ---------------------------------------------------------------------------
// HiveConnectorFactory
// ---------------------------------------------------------------------------

/// The Delta and Hudi tables of a metastore, with what was read of them.
#[derive(Debug, Clone)]
pub(crate) struct LakeTables {
    pub(crate) delta: Arc<DeltaTables>,
    pub(crate) hudi: Arc<HudiTables>,
}

impl LakeTables {
    pub(crate) fn new(storage: Arc<StorageRegistry>) -> Self {
        Self {
            delta: Arc::new(DeltaTables::new(storage.clone())),
            hudi: Arc::new(HudiTables::new(storage)),
        }
    }
}

/// Connector factory for Hive tables.
///
/// Creates [`HiveDataSource`] instances from the metastore `location` that
/// `HiveTableProvider::properties()` attaches to each `TableScan` (and that
/// travels to workers with the serialized plan), listing the data files at
/// that location. The storage format, partitioning and ACID flag come from
/// the scan's properties too.
///
/// Nothing is cached per table: the scan's own properties are the source of
/// truth. A former cache keyed by bare table name made same-named tables in
/// different schemas read each other's files (#111).
pub struct HiveConnectorFactory {
    /// Storage registry for resolving object stores.
    storage_registry: Arc<StorageRegistry>,
    lake: LakeTables,
    writes: Option<Arc<dyn TableWriteProvider>>,
}

impl HiveConnectorFactory {
    /// Create a new Hive connector factory.
    pub fn new(storage_registry: Arc<StorageRegistry>) -> Self {
        let lake = LakeTables::new(storage_registry.clone());
        Self::with_lake_tables(storage_registry, lake)
    }

    /// [`Self::new`], with what `lake` has read already.
    pub(crate) fn with_lake_tables(
        storage_registry: Arc<StorageRegistry>,
        lake: LakeTables,
    ) -> Self {
        Self {
            storage_registry,
            lake,
            writes: None,
        }
    }

    /// Also append to Iceberg tables, committing through `client`.
    pub fn with_writes(mut self, client: Arc<HmsClient>) -> Self {
        let storage = Arc::clone(&self.storage_registry);
        let tables = HiveIcebergTables::new(client, Arc::clone(&storage));
        self.writes = Some(Arc::new(IcebergWriteProvider::new(
            Arc::new(tables),
            storage,
        )));
        self
    }
}

impl fmt::Debug for HiveConnectorFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HiveConnectorFactory")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ConnectorFactory for HiveConnectorFactory {
    fn name(&self) -> &str {
        "hive"
    }

    fn write_provider(&self) -> Option<Arc<dyn TableWriteProvider>> {
        self.writes.clone()
    }

    fn prune_scan(&self, scan: &ScanPath<'_>) -> Option<HashMap<String, String>> {
        // Only registered Hive partitions carry both properties. Redirects and
        // directory discovery use their own scan properties.
        let encoded = scan.properties.get(props::PARTITIONS)?;
        let count = scan
            .properties
            .get(props::PARTITION_COLUMNS)?
            .parse()
            .ok()?;
        let columns = partition_columns(scan.schema, count).ok()?;
        let first = scan.schema.len() - count;

        let filters = scan.partition_filters(first);

        if filters.is_empty() {
            return None;
        }

        let pruned = partitions::prune(encoded, columns, first, &filters)?;

        tracing::info!(
            target: "arneb::profile",
            op = "HivePartitionPruning",
            table = %scan.table,
            partitions_total = pruned.total,
            partitions_kept = pruned.kept,
            partitions_pruned = pruned.total - pruned.kept,
            "Hive partition pruning"
        );

        Some(HashMap::from([(
            props::PARTITIONS.into(),
            pruned.replacement?,
        )]))
    }

    fn validate_scan(
        &self,
        table: &TableReference,
        properties: &HashMap<String, String>,
    ) -> Result<(), ConnectorError> {
        if let Some(encoded) = properties.get(props::PARTITIONS) {
            partitions::validate_size(table, encoded)?;
        }

        Ok(())
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &std::collections::HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        // Iceberg tables redirected by the Hive catalog: read the pinned
        // snapshot's live files, never a listing of the table location.
        if arneb_iceberg::is_iceberg_table(properties) {
            return arneb_iceberg::create_data_source(&self.storage_registry, table, properties)
                .await;
        }

        // Likewise the planned version of a Delta or Hudi table.
        if let Some(source) = self.lake.delta.data_source(properties).await {
            return source;
        }
        if let Some(source) = self.lake.hudi.data_source(properties).await {
            return source;
        }

        let prop = |key: &str| properties.get(key).map(String::as_str).unwrap_or_default();

        if prop(props::TRANSACTIONAL).eq_ignore_ascii_case("true") {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "Hive table '{table}' is transactional (ACID); reading Hive ACID tables \
                 is not supported"
            )));
        }

        let format = HiveFileFormat::detect(prop(props::INPUT_FORMAT), prop(props::SERDE_LIB))?;
        let partition_column_count: usize = match prop(props::PARTITION_COLUMNS) {
            "" => 0,
            n => n.parse().map_err(|_: std::num::ParseIntError| {
                ConnectorError::ReadError(format!(
                    "Hive table '{table}': invalid partition column count '{n}'"
                ))
            })?,
        };

        let location = properties.get(props::LOCATION).ok_or_else(|| {
            ConnectorError::TableNotFound(format!(
                "Hive table '{table}' has no location in its properties"
            ))
        })?;

        let data_ordinals = if let Some(encoded) = properties.get(props::DATA_ORDINALS) {
            let ordinals: Vec<usize> =
                serde_json::from_str(encoded).map_err(|e: serde_json::Error| {
                    ConnectorError::ReadError(format!(
                        "invalid Hive data ordinals for '{table}': {e}"
                    ))
                })?;

            if schema.len().checked_sub(partition_column_count) != Some(ordinals.len())
                || !ordinals.windows(2).all(|pair: &[usize]| pair[0] < pair[1])
            {
                return Err(ConnectorError::ReadError(format!(
                    "invalid Hive data ordinals for '{table}'"
                )));
            }

            Some(ordinals)
        } else {
            None
        };

        let uri = StorageUri::parse(location)?;
        let mut source = if let Some(encoded) = properties
            .get(props::PARTITIONS)
            .filter(|_: &&String| partition_column_count > 0)
        {
            let partitions = partitions::decode(encoded)?;

            HiveDataSource::open_partitions(
                &self.storage_registry,
                location,
                schema.to_vec(),
                format,
                partition_column_count,
                &partitions,
            )
            .await
        } else {
            let store = self.storage_registry.get_store(&uri)?;

            HiveDataSource::open(
                store,
                uri.object_path(),
                schema.to_vec(),
                format,
                partition_column_count,
            )
            .await
            .map_err(|e: ExecutionError| ConnectorError::ReadError(e.to_string()))
        }
        .map_err(|e: ConnectorError| {
            ConnectorError::ReadError(format!("hive table '{table}': {e}"))
        })?;

        source.data_ordinals = data_ordinals;

        Ok(Arc::new(source.with_scan_parallelism(
            parquet_scan::scan_parallelism(properties),
        )))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::stream::collect_stream;
    use arneb_common::types::DataType;
    use arrow::array::{Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use parquet::arrow::arrow_writer::ArrowWriter;

    /// Write a Parquet file to bytes with the given rows.
    fn write_parquet_bytes(ids: Vec<i32>, names: Vec<&str>) -> Vec<u8> {
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    fn test_column_schema() -> Vec<ColumnInfo> {
        vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ]
    }

    #[tokio::test]
    async fn scan_single_parquet_file() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let parquet_bytes = write_parquet_bytes(vec![1, 2, 3], vec!["a", "b", "c"]);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/part-0.parquet"),
                PutPayload::from_bytes(parquet_bytes.into()),
            )
            .await
            .unwrap();

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        // splits_per_file may be > 1 on this machine; sum across all
        // partitions for a stable row-count assertion.
        let mut total_rows = 0;
        let mut all_batches = Vec::new();
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
            let batches = collect_stream(stream).await.unwrap();
            total_rows += batches.iter().map(|b| b.num_rows()).sum::<usize>();
            all_batches.extend(batches);
        }
        assert_eq!(total_rows, 3);

        let id_col = all_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        // Partition 0 holds the FIRST slice of the file. With 1 file +
        // many splits, that slice starts at row 0 → value(0) == 1.
        assert_eq!(id_col.value(0), 1);
    }

    #[tokio::test]
    async fn scan_multiple_parquet_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let bytes1 = write_parquet_bytes(vec![1, 2], vec!["a", "b"]);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/part-0.parquet"),
                PutPayload::from_bytes(bytes1.into()),
            )
            .await
            .unwrap();

        let bytes2 = write_parquet_bytes(vec![3, 4], vec!["c", "d"]);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/part-1.parquet"),
                PutPayload::from_bytes(bytes2.into()),
            )
            .await
            .unwrap();

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        // 2 files × splits_per_file partitions; sum across all = 4 rows.
        assert_eq!(ds.partition_count() % 2, 0);
        let mut total_rows = 0;
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
            let batches = collect_stream(stream).await.unwrap();
            total_rows += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        assert_eq!(total_rows, 4);
    }

    #[tokio::test]
    async fn scan_skips_hidden_files() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let bytes = write_parquet_bytes(vec![10], vec!["x"]);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/data.parquet"),
                PutPayload::from_bytes(bytes.into()),
            )
            .await
            .unwrap();

        // Hadoop/Hive hidden-file markers — should be skipped.
        for hidden in ["_SUCCESS", "_committed_abc", ".hidden"] {
            store
                .put(
                    &ObjectPath::from(format!("warehouse/db/table/{hidden}")),
                    PutPayload::from_static(b""),
                )
                .await
                .unwrap();
        }

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
    }

    #[tokio::test]
    async fn scan_empty_directory() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/empty_table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        // Empty directory → 0 file partitions → partition_count clamps to 1
        // but scan returns immediately with the empty-batches stream below.
        assert!(ds.partition_count() == 1);
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert!(batches.is_empty());
    }

    #[tokio::test]
    async fn scan_with_projection_pushdown() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let bytes = write_parquet_bytes(vec![1, 2], vec!["a", "b"]);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/data.parquet"),
                PutPayload::from_bytes(bytes.into()),
            )
            .await
            .unwrap();

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        // Project only the "name" column (index 1).
        let ctx = ScanContext::default().with_projection(vec![1]);
        let mut all_batches = Vec::new();
        let mut total_rows = 0;
        let mut all_names: Vec<String> = Vec::new();
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ctx, p).await.unwrap();
            let batches = collect_stream(stream).await.unwrap();
            for b in &batches {
                total_rows += b.num_rows();
                let name_col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                for r in 0..b.num_rows() {
                    all_names.push(name_col.value(r).to_string());
                }
            }
            all_batches.extend(batches);
        }
        assert_eq!(total_rows, 2);
        assert_eq!(all_batches[0].num_columns(), 1);
        all_names.sort();
        assert_eq!(all_names, vec!["a".to_string(), "b".to_string()]);
    }

    /// A scan returns the projected columns in the order asked for, and as
    /// often as asked for, whatever order the file has them in.
    #[tokio::test]
    async fn scan_returns_the_projected_columns_in_order() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("warehouse/db/table/data.parquet"),
                PutPayload::from_bytes(write_parquet_bytes(vec![1, 2], vec!["a", "b"]).into()),
            )
            .await
            .unwrap();
        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        for (projection, names, expected) in [
            (vec![0, 1], "id|name", ["1|a", "2|b"]),
            (vec![1, 0], "name|id", ["a|1", "b|2"]),
            (vec![0, 1, 0], "id|name|id", ["1|a|1", "2|b|2"]),
            (vec![1, 1], "name|name", ["a|a", "b|b"]),
        ] {
            let ctx = ScanContext::default().with_projection(projection.clone());
            let mut rows = Vec::new();
            for p in 0..ds.partition_count() {
                let stream = ds.scan(&ctx, p).await.unwrap();
                for batch in collect_stream(stream).await.unwrap() {
                    let schema = batch.schema();
                    let columns: Vec<&str> =
                        schema.fields().iter().map(|f| f.name().as_str()).collect();
                    assert_eq!(columns.join("|"), names, "projection {projection:?}");
                    for r in 0..batch.num_rows() {
                        let cells: Vec<String> = batch
                            .columns()
                            .iter()
                            .map(|c| arrow::util::display::array_value_to_string(c, r).unwrap())
                            .collect();
                        rows.push(cells.join("|"));
                    }
                }
            }
            rows.sort();
            assert_eq!(rows, expected, "projection {projection:?}");
        }
    }

    #[tokio::test]
    async fn hive_data_source_debug() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();
        let debug_str = format!("{ds:?}");
        assert!(debug_str.contains("HiveDataSource"));
        // Debug now reports file count instead of prefix.
        assert!(debug_str.contains("files"));
    }

    #[tokio::test]
    async fn hive_data_source_schema() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();
        let schema = ds.schema();
        assert_eq!(schema.len(), 2);
        assert_eq!(schema[0].name, "id");
        assert_eq!(schema[1].name, "name");
    }

    #[test]
    fn hive_data_source_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<HiveDataSource>();
        assert_send_sync::<HiveConnectorFactory>();
    }

    // -- HiveConnectorFactory tests --

    /// Table properties as `HiveTableProvider::properties()` produces them.
    fn location_props(location: &str) -> std::collections::HashMap<String, String> {
        std::collections::HashMap::from([("location".to_string(), location.to_string())])
    }

    #[tokio::test]
    async fn factory_creates_data_source() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        let bytes = write_parquet_bytes(vec![10, 20], vec!["x", "y"]);
        store
            .put(
                &ObjectPath::from("data/table/part.parquet"),
                PutPayload::from_bytes(bytes.into()),
            )
            .await
            .unwrap();

        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://test-bucket", store);

        let factory = HiveConnectorFactory::new(registry);
        let props = location_props("s3://test-bucket/data/table");

        let table_ref = TableReference::table("my_table");
        let ds = factory
            .create_data_source(&table_ref, &test_column_schema(), &props)
            .await
            .unwrap();

        let mut total_rows = 0;
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
            let batches = collect_stream(stream).await.unwrap();
            total_rows += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        assert_eq!(total_rows, 2);
    }

    /// Regression for #157: the partition count comes from the plan's
    /// scan-parallelism property, not from the node's cores, so workers with
    /// different core counts stride over the same partitions and together
    /// read every row exactly once.
    #[tokio::test]
    async fn factory_partitions_follow_the_planned_scan_parallelism() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (i, name) in ["part-b.parquet", "part-a.parquet"].iter().enumerate() {
            let base = (i as i32) * 100;
            let bytes =
                write_parquet_bytes((base..base + 50).collect(), (0..50).map(|_| "v").collect());
            store
                .put(
                    &ObjectPath::from(format!("data/table/{name}")),
                    PutPayload::from_bytes(bytes.into()),
                )
                .await
                .unwrap();
        }
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://test-bucket", store);
        let factory = HiveConnectorFactory::new(registry);
        let mut props = location_props("s3://test-bucket/data/table");
        props.insert(
            parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            "6".to_string(),
        );
        let table_ref = TableReference::table("t");

        // Two "workers" building the source from the same plan properties.
        let a = factory
            .create_data_source(&table_ref, &test_column_schema(), &props)
            .await
            .unwrap();
        let b = factory
            .create_data_source(&table_ref, &test_column_schema(), &props)
            .await
            .unwrap();
        assert_eq!(a.partition_count(), 6, "2 files x ceil(6/2) splits");
        assert_eq!(a.partition_count(), b.partition_count());

        // Stride the partitions across the two "workers" as ScanExec does.
        let mut ids = Vec::new();
        for (worker, ds) in [(0usize, &a), (1, &b)] {
            for p in (worker..ds.partition_count()).step_by(2) {
                let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
                for batch in collect_stream(stream).await.unwrap() {
                    let col = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    ids.extend(col.values().iter().copied());
                }
            }
        }
        ids.sort();
        let expected: Vec<i32> = (0..50).chain(100..150).collect();
        assert_eq!(ids, expected);
    }

    #[tokio::test]
    async fn listing_is_sorted() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for name in ["c.parquet", "a.parquet", "b/x.parquet"] {
            store
                .put(
                    &ObjectPath::from(format!("t/{name}")),
                    PutPayload::from_bytes(vec![1u8].into()),
                )
                .await
                .unwrap();
        }
        let paths = list_data_files(&store, &ObjectPath::from("t"))
            .await
            .unwrap();
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted);
        assert_eq!(paths.len(), 3);
    }

    /// Regression for #111: same-named tables in different schemas must each
    /// read their own location, whichever is created first.
    #[tokio::test]
    async fn factory_same_table_name_in_two_schemas() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (dir, ids) in [
            ("tpch/orders", vec![1, 2]),
            ("tpch_decimal/orders", vec![7]),
        ] {
            let names = vec!["x"; ids.len()];
            store
                .put(
                    &ObjectPath::from(format!("wh/{dir}/part.parquet")),
                    PutPayload::from_bytes(write_parquet_bytes(ids, names).into()),
                )
                .await
                .unwrap();
        }
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://lake", store);

        async fn ids(factory: &HiveConnectorFactory, schema: &str) -> Vec<i32> {
            let table = TableReference {
                catalog: Some("datalake".to_string()),
                schema: Some(schema.to_string()),
                table: "orders".to_string(),
            };
            let props = location_props(&format!("s3://lake/wh/{schema}/orders"));
            let ds = factory
                .create_data_source(&table, &test_column_schema(), &props)
                .await
                .unwrap();
            let mut out = Vec::new();
            for p in 0..ds.partition_count() {
                let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
                for b in collect_stream(stream).await.unwrap() {
                    let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                    out.extend(col.values().iter().copied());
                }
            }
            out.sort();
            out
        }

        for order in [["tpch", "tpch_decimal"], ["tpch_decimal", "tpch"]] {
            let factory = HiveConnectorFactory::new(registry.clone());
            for schema in order {
                let want = if schema == "tpch" {
                    vec![1, 2]
                } else {
                    vec![7]
                };
                assert_eq!(ids(&factory, schema).await, want, "schema {schema}");
            }
        }
    }

    #[tokio::test]
    async fn factory_redirects_iceberg_tables() {
        // An Iceberg table must be planned from its metadata, not by
        // listing `location`: with no metadata_location it fails instead
        // of scanning the directory.
        let registry = Arc::new(StorageRegistry::new());
        let factory = HiveConnectorFactory::new(registry);
        let mut props = std::collections::HashMap::new();
        props.insert("location".to_string(), "/tmp/ice".to_string());
        props.insert("table_type".to_string(), "ICEBERG".to_string());
        let err = factory
            .create_data_source(&TableReference::table("ice"), &[], &props)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("metadata_location"), "{err}");
    }

    /// A Delta table is planned and read from its log. A directory listing
    /// would also find the files that its commits removed.
    #[tokio::test(flavor = "multi_thread")]
    async fn factory_reads_the_planned_delta_version() {
        let table = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../delta/tests/data/spark/rewritten");
        let storage = Arc::new(StorageRegistry::new());
        let provider = DeltaTables::new(storage.clone())
            .provider(table.to_str().unwrap(), Some(("db".into(), "t".into())))
            .await
            .unwrap();
        assert_eq!(provider.canonical_name(), Some(("db".into(), "t".into())));

        // As on a worker, which has only the plan.
        let source = HiveConnectorFactory::new(storage)
            .create_data_source(
                &TableReference::table("t"),
                &provider.schema(),
                &provider.properties(),
            )
            .await
            .unwrap();
        let mut rows = 0;
        for partition in 0..source.partition_count() {
            let stream = source.scan(&ScanContext::default(), partition).await;
            let batches = arneb_common::stream::collect_stream(stream.unwrap()).await;
            rows += batches.unwrap().iter().map(|b| b.num_rows()).sum::<usize>();
        }
        assert_eq!(rows, 4);
    }

    /// Likewise a Hudi table, whose directory also has earlier versions of its
    /// files.
    #[tokio::test(flavor = "multi_thread")]
    async fn factory_reads_the_planned_hudi_commit() {
        let data = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../hudi/tests/data/v9");
        let storage = Arc::new(StorageRegistry::new());
        let tables = HudiTables::new(storage.clone());
        let name = ("db".to_string(), "t".to_string());
        let path = data.join("maintained");
        let provider = tables
            .provider(path.to_str().unwrap(), name.clone())
            .await
            .unwrap();
        assert_eq!(provider.canonical_name(), Some(name.clone()));

        // As on a worker, which has only the plan.
        let source = HiveConnectorFactory::new(storage)
            .create_data_source(
                &TableReference::table("t"),
                &provider.schema(),
                &provider.properties(),
            )
            .await
            .unwrap();
        let mut rows = 0;
        for partition in 0..source.partition_count() {
            let stream = source.scan(&ScanContext::default(), partition).await;
            let batches = arneb_common::stream::collect_stream(stream.unwrap()).await;
            rows += batches.unwrap().iter().map(|b| b.num_rows()).sum::<usize>();
        }
        assert_eq!(rows, 4);

        let path = data.join("merge_on_read");
        let refused = tables.provider(path.to_str().unwrap(), name).await;
        assert!(refused.unwrap_err().to_string().contains("MERGE_ON_READ"));
    }

    #[tokio::test]
    async fn factory_unregistered_table() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = HiveConnectorFactory::new(registry);

        let table_ref = TableReference::table("nonexistent");
        let result = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("nonexistent"));
    }

    #[test]
    fn factory_name() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = HiveConnectorFactory::new(registry);
        assert_eq!(factory.name(), "hive");
    }

    #[test]
    fn factory_debug() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = HiveConnectorFactory::new(registry);
        let debug_str = format!("{factory:?}");
        assert!(debug_str.contains("HiveConnectorFactory"));
    }

    // -- Compression codec tests --

    fn write_parquet_bytes_compressed(
        ids: Vec<i32>,
        names: Vec<&str>,
        compression: parquet::basic::Compression,
    ) -> Vec<u8> {
        use parquet::file::properties::WriterProperties;

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_compression(compression)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    async fn assert_hive_scan_reads_compressed(compression: parquet::basic::Compression) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let bytes = write_parquet_bytes_compressed(vec![1, 2, 3], vec!["a", "b", "c"], compression);
        store
            .put(
                &ObjectPath::from("warehouse/db/table/data.parquet"),
                PutPayload::from_bytes(bytes.into()),
            )
            .await
            .unwrap();

        let ds = HiveDataSource::from_prefix(
            store,
            ObjectPath::from("warehouse/db/table"),
            test_column_schema(),
        )
        .await
        .unwrap();

        let mut total_rows = 0;
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
            let batches = collect_stream(stream).await.unwrap();
            total_rows += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        }
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn scan_gzip_compressed_parquet() {
        assert_hive_scan_reads_compressed(parquet::basic::Compression::GZIP(
            parquet::basic::GzipLevel::default(),
        ))
        .await;
    }

    #[tokio::test]
    async fn scan_zstd_compressed_parquet() {
        assert_hive_scan_reads_compressed(parquet::basic::Compression::ZSTD(
            parquet::basic::ZstdLevel::default(),
        ))
        .await;
    }

    #[tokio::test]
    async fn scan_lz4_compressed_parquet() {
        assert_hive_scan_reads_compressed(parquet::basic::Compression::LZ4_RAW).await;
    }

    #[tokio::test]
    async fn scan_brotli_compressed_parquet() {
        assert_hive_scan_reads_compressed(parquet::basic::Compression::BROTLI(
            parquet::basic::BrotliLevel::default(),
        ))
        .await;
    }

    #[tokio::test]
    async fn factory_with_local_filesystem() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = HiveConnectorFactory::new(registry);
        let props = location_props("/data/warehouse/db/tbl");

        let table_ref = TableReference::table("local_table");
        let ds = factory
            .create_data_source(&table_ref, &test_column_schema(), &props)
            .await
            .unwrap();

        // Scan will find no files (directory doesn't exist), returning empty stream.
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert!(batches.is_empty());
    }
}
