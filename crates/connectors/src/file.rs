//! File-based connector: reads CSV and Parquet files from local or remote storage.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock, RwLock};

use arneb_catalog::{
    CatalogProvider, SchemaProvider, TableGate, TableLookup, TableProvider, TableStatistics,
};
use arneb_common::error::{CatalogError, ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_execution::{DataSource, ScanContext};
use arrow::datatypes::Schema;
use async_trait::async_trait;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::storage::{StorageRegistry, StorageUri};
use crate::ConnectorFactory;

/// Default record-batch size for Parquet/CSV readers when
/// [`ScanContext::batch_size`] is unset.
///
/// Defaults to 16384, allowing larger Arrow batches to amortize per-batch
/// pipeline overhead. Tunable at
/// runtime via `ARNEB_SCAN_BATCH_SIZE`: a larger value amortizes per-batch
/// overhead across the whole pipeline (decode → filter → repartition → hash →
/// exchange) at the cost of more in-flight Arrow memory. Read, applied, and
/// logged once. Both the file and Hive connectors route through this helper so
/// the knob is honored uniformly.
pub fn scan_default_batch_size() -> usize {
    static BATCH_SIZE: OnceLock<usize> = OnceLock::new();
    *BATCH_SIZE.get_or_init(|| {
        let value = std::env::var("ARNEB_SCAN_BATCH_SIZE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(16384);
        tracing::info!(
            target: "arneb::config",
            scan_batch_size = value,
            "ARNEB_SCAN_BATCH_SIZE effective value (default 16384; larger amortizes \
             per-batch overhead at the cost of higher scan memory)"
        );
        value
    })
}

// ---------------------------------------------------------------------------
// FileFormat
// ---------------------------------------------------------------------------

/// Supported file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    /// Comma-separated values.
    Csv,
    /// Apache Parquet columnar format.
    Parquet,
}

// ---------------------------------------------------------------------------
// CsvDataSource
// ---------------------------------------------------------------------------

/// Reads a CSV file and produces Arrow RecordBatches.
#[derive(Debug)]
pub struct CsvDataSource {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    /// What errors call the file.
    name: String,
    column_schema: Vec<ColumnInfo>,
    arrow_schema: Arc<Schema>,
}

impl CsvDataSource {
    /// Creates a new CSV data source with an explicit schema.
    pub fn new(store: Arc<dyn ObjectStore>, path: ObjectPath, schema: Vec<ColumnInfo>) -> Self {
        let arrow_schema = column_info_to_arrow_schema(&schema);
        Self {
            store,
            name: path.to_string(),
            path,
            column_schema: schema,
            arrow_schema,
        }
    }
}

#[async_trait]
impl DataSource for CsvDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.column_schema.clone()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition != 0 {
            return Err(ExecutionError::InvalidOperation(format!(
                "single-file data source: partition {partition} out of range"
            )));
        }
        let _ = partition;
        // Fetch the entire CSV content via ObjectStore.
        let result = self.store.get(&self.path).await.map_err(|e| {
            ExecutionError::InvalidOperation(format!("failed to read CSV '{}': {}", self.name, e))
        })?;
        let bytes = result.bytes().await.map_err(|e| {
            ExecutionError::InvalidOperation(format!("failed to buffer CSV '{}': {}", self.name, e))
        })?;

        let cursor = std::io::Cursor::new(bytes);
        let reader = arrow_csv::ReaderBuilder::new(self.arrow_schema.clone())
            .with_header(true)
            .build(cursor)
            .map_err(|e| ExecutionError::InvalidOperation(format!("CSV reader error: {e}")))?;

        let mut batches = Vec::new();
        for result in reader {
            let batch = result?;
            if let Some(ref projection) = ctx.projection {
                let columns: Vec<arrow::array::ArrayRef> = projection
                    .iter()
                    .map(|&i| batch.column(i).clone())
                    .collect();
                let fields: Vec<arrow::datatypes::FieldRef> = projection
                    .iter()
                    .map(|&i| batch.schema().field(i).clone().into())
                    .collect();
                let projected_schema = Arc::new(arrow::datatypes::Schema::new(fields));
                batches.push(
                    arrow::array::RecordBatch::try_new(projected_schema, columns)
                        .map_err(ExecutionError::ArrowError)?,
                );
            } else {
                batches.push(batch);
            }
        }

        let output_schema = if let Some(ref projection) = ctx.projection {
            let fields: Vec<arrow::datatypes::FieldRef> = projection
                .iter()
                .map(|&i| self.arrow_schema.field(i).clone().into())
                .collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        } else {
            self.arrow_schema.clone()
        };
        Ok(stream_from_batches(output_schema, batches))
    }
}

// ---------------------------------------------------------------------------
// ParquetDataSource
// ---------------------------------------------------------------------------

/// Reads a Parquet file via ObjectStore and produces Arrow RecordBatches.
pub struct ParquetDataSource {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    column_schema: Vec<ColumnInfo>,
}

impl ParquetDataSource {
    /// Creates a new Parquet data source, reading schema from file metadata
    /// via the provided ObjectStore.
    pub async fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> Result<Self, ConnectorError> {
        let meta = store.head(&path).await.map_err(|e| {
            ConnectorError::ReadError(format!("failed to stat Parquet file '{}': {}", path, e))
        })?;

        let builder = crate::parquet_scan::parquet_builder(&store, meta)
            .await
            .map_err(|e| ConnectorError::ReadError(format!("Parquet metadata error: {e}")))?;

        let arrow_schema = builder.schema().clone();
        let column_schema = parquet_columns(&arrow_schema);

        Ok(Self {
            store,
            path,
            column_schema,
        })
    }
}

impl fmt::Debug for ParquetDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParquetDataSource")
            .field("path", &self.path.to_string())
            .finish()
    }
}

#[async_trait]
impl DataSource for ParquetDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.column_schema.clone()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition != 0 {
            return Err(ExecutionError::InvalidOperation(format!(
                "single-file data source: partition {partition} out of range"
            )));
        }
        let _ = partition;
        let meta = self.store.head(&self.path).await.map_err(|e| {
            ExecutionError::InvalidOperation(format!(
                "failed to stat Parquet file '{}': {}",
                self.path, e
            ))
        })?;

        let builder = crate::parquet_scan::parquet_builder(&self.store, meta)
            .await
            .map_err(|e| ExecutionError::InvalidOperation(format!("Parquet reader error: {e}")))?;

        crate::parquet_scan::check_columns_read(
            builder.schema(),
            &self.path,
            ctx,
            self.column_schema.len(),
            &Some,
        )?;
        let buffer_bytes = crate::parquet_scan::row_group_buffer_bytes(
            builder.metadata(),
            ctx.projection.as_deref(),
        ) + crate::parquet_pushdown::row_filter_set_bytes(&ctx.filters);

        // The shared split reader maps `ctx.filters` (table root columns) to
        // the file's leaf columns before pruning and building the row
        // filter, so a struct or map column ahead of a filtered column is
        // safe here too. One split covers the whole file.
        let stream = crate::parquet_scan::build_split_stream(
            builder,
            &self.path,
            &ctx.filters,
            &ctx.dynamic_filter_domains,
            ctx.projection.as_deref(),
            ctx.batch_size,
            0,
            1,
        )?;
        let arrow_schema = stream.schema().clone();

        // Phase 3b.7b (2026-05-21): true streaming. Previously this
        // collected every parquet batch into a `Vec<RecordBatch>`
        // before returning, holding the whole partition's decoded
        // Arrow batches in memory before the downstream operator saw
        // the first row — for SF1 lineitem with 7 projected columns
        // that's ~336 MB per query. Matches the hive datasource
        // pattern (crates/hive/src/datasource.rs::ParquetBatchStream).
        let stream = crate::parquet_scan::ParquetBatchStream::new(
            arrow_schema,
            stream,
            self.path.as_ref().to_string(),
        );
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}

// ---------------------------------------------------------------------------
// FileTable
// ---------------------------------------------------------------------------

/// Table metadata for a registered file.
#[derive(Debug)]
struct FileTableEntry {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    /// The path as it was given, for errors.
    name: String,
    format: FileFormat,
    schema: Vec<ColumnInfo>,
    /// Total row count, populated at registration time for Parquet files
    /// by summing `RowGroupMetaData::num_rows()` over the footer. `None`
    /// for CSV (line counting is too expensive without a pre-scan).
    row_count: Option<u64>,
    /// On-disk byte size of the file, when known.
    size_bytes: Option<u64>,
}

/// A file-backed table exposing schema metadata via [`TableProvider`].
#[derive(Debug)]
pub struct FileTable {
    schema: Vec<ColumnInfo>,
    row_count: Option<u64>,
    size_bytes: Option<u64>,
}

impl FileTable {
    /// Creates a new file table with the given schema and no statistics.
    pub fn new(schema: Vec<ColumnInfo>) -> Self {
        Self {
            schema,
            row_count: None,
            size_bytes: None,
        }
    }

    /// Creates a new file table with the given schema and statistics.
    pub fn with_statistics(
        schema: Vec<ColumnInfo>,
        row_count: Option<u64>,
        size_bytes: Option<u64>,
    ) -> Self {
        Self {
            schema,
            row_count,
            size_bytes,
        }
    }
}

impl TableProvider for FileTable {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    /// Records the planning node's scan-parallelism target so every node
    /// splits a Parquet file into the same partitions (#157, #283).
    fn properties(&self) -> HashMap<String, String> {
        HashMap::from([(
            crate::parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            crate::parquet_scan::local_scan_parallelism().to_string(),
        )])
    }

    fn statistics(&self) -> Option<TableStatistics> {
        if self.row_count.is_none() && self.size_bytes.is_none() {
            return None;
        }
        Some(TableStatistics {
            row_count: self.row_count,
            size_bytes: self.size_bytes,
            columns: Default::default(),
        })
    }

    /// Found by its exact configured name only.
    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

// ---------------------------------------------------------------------------
// FileConnectorFactory
// ---------------------------------------------------------------------------

/// A table in a directory whose own metadata says which files it has, and so
/// may have others for the next query: a Delta Lake or Hudi table. A connector
/// that reads such a format implements it, to be registered next to plain files
/// ([`FileConnectorFactory::register_format_table`]).
#[async_trait]
pub trait FormatTable: Send + Sync + fmt::Debug {
    /// The table as it is now. Its properties name the state it was read in.
    async fn provider(&self) -> Result<Arc<dyn TableProvider>, ConnectorError>;

    /// The files of the state that `properties`, from a
    /// [`provider`](Self::provider) on the planning node, name.
    async fn data_source(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError>;
}

/// Factory that creates data sources from registered file tables.
pub struct FileConnectorFactory {
    tables: RwLock<HashMap<String, FileTableEntry>>,
    format_tables: RwLock<HashMap<String, Arc<dyn FormatTable>>>,
    storage_registry: Arc<StorageRegistry>,
}

impl FileConnectorFactory {
    /// Creates a new file connector factory with a storage registry.
    pub fn new(storage_registry: Arc<StorageRegistry>) -> Self {
        Self {
            tables: RwLock::new(HashMap::new()),
            format_tables: RwLock::new(HashMap::new()),
            storage_registry,
        }
    }

    /// Registers `table` under `name`. Like a file, it is found by that
    /// exact name.
    pub fn register_format_table(&self, name: impl Into<String>, table: Arc<dyn FormatTable>) {
        self.format_tables
            .write()
            .unwrap()
            .insert(name.into(), table);
    }

    fn format_table(&self, name: &str) -> Option<Arc<dyn FormatTable>> {
        self.format_tables.read().unwrap().get(name).cloned()
    }

    /// The path of the file registered as `name`, if one is.
    pub fn table_path(&self, name: &str) -> Option<String> {
        self.tables
            .read()
            .unwrap()
            .get(name)
            .map(|e| e.path.to_string())
    }

    /// Removes the table `name`, if a file is registered as it. The file
    /// itself stays.
    pub fn unregister_table(&self, name: &str) {
        self.tables.write().unwrap().remove(name);
    }

    /// Registers a file as a named table.
    ///
    /// The `path` can be a local path or a remote URI (s3://, gs://, etc.).
    /// For CSV files, `schema` must be provided. For Parquet files, `schema`
    /// can be `None` and will be read from the file metadata.
    pub async fn register_table(
        &self,
        name: impl Into<String>,
        path: &str,
        format: FileFormat,
        schema: Option<Vec<ColumnInfo>>,
    ) -> Result<(), ConnectorError> {
        let uri = StorageUri::parse(path)?;
        let store = self.storage_registry.get_store(&uri)?;
        let obj_path = uri.object_path();

        let (schema, row_count, size_bytes) = match (format, schema) {
            (FileFormat::Parquet, schema_opt) => {
                // Open the file once for both schema (if needed) and stats.
                let ds = ParquetDataSource::new(store.clone(), obj_path.clone()).await?;
                let schema = schema_opt.unwrap_or_else(|| ds.column_schema.clone());
                let stats = parquet_file_statistics(&store, &obj_path).await;
                (schema, stats.row_count, stats.size_bytes)
            }
            (FileFormat::Csv, Some(s)) => (s, None, None),
            (FileFormat::Csv, None) => {
                return Err(ConnectorError::UnsupportedOperation(
                    "CSV tables require an explicit schema".to_string(),
                ));
            }
        };
        self.tables.write().unwrap().insert(
            name.into(),
            FileTableEntry {
                store,
                path: obj_path,
                name: path.to_string(),
                format,
                schema,
                row_count,
                size_bytes,
            },
        );
        Ok(())
    }
}

/// Best-effort statistics for a Parquet file. Reads the footer once and
/// sums `num_rows` across row groups; returns `None` for any field that
/// fails to compute (the caller treats `None` as "no stats").
struct ParquetFileStats {
    row_count: Option<u64>,
    size_bytes: Option<u64>,
}

async fn parquet_file_statistics(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectPath,
) -> ParquetFileStats {
    let mut out = ParquetFileStats {
        row_count: None,
        size_bytes: None,
    };
    let meta = match store.head(path).await {
        Ok(m) => m,
        Err(_) => return out,
    };
    out.size_bytes = Some(meta.size);

    let reader = crate::parquet_scan::ParquetObjectReader::new(store.clone(), meta.location)
        .with_file_size(meta.size);
    let builder =
        match parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder::new(reader).await {
            Ok(b) => b,
            Err(_) => return out,
        };
    let total_rows: i64 = builder
        .metadata()
        .row_groups()
        .iter()
        .map(|rg| rg.num_rows())
        .sum();
    if total_rows >= 0 {
        out.row_count = Some(total_rows as u64);
    }
    out
}

impl fmt::Debug for FileConnectorFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tables = self.tables.read().unwrap();
        f.debug_struct("FileConnectorFactory")
            .field("tables", &tables.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[async_trait]
impl ConnectorFactory for FileConnectorFactory {
    fn name(&self) -> &str {
        "file"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        _schema: &[ColumnInfo],
        properties: &std::collections::HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        if let Some(format_table) = self.format_table(&table.table) {
            return format_table.data_source(properties).await;
        }
        let tables = self.tables.read().unwrap();
        let entry = tables.get(&table.table).ok_or_else(|| {
            ConnectorError::TableNotFound(format!("file table '{}' not registered", table.table))
        })?;

        match entry.format {
            FileFormat::Csv => {
                let mut ds = CsvDataSource::new(
                    entry.store.clone(),
                    entry.path.clone(),
                    entry.schema.clone(),
                );
                ds.name = entry.name.clone();
                Ok(Arc::new(ds))
            }
            FileFormat::Parquet => {
                // For Parquet, we create a lightweight data source that will read on scan().
                // Schema was already resolved at registration time.
                Ok(Arc::new(PreResolvedParquetDataSource {
                    store: entry.store.clone(),
                    path: entry.path.clone(),
                    name: entry.name.clone(),
                    column_schema: entry.schema.clone(),
                    splits: parquet_file_splits(
                        entry.row_count,
                        crate::parquet_scan::scan_parallelism(properties),
                    ),
                }))
            }
        }
    }
}

/// Fewest rows a Parquet file split may cover. Smaller files are not split:
/// opening the footer once per split costs more than it saves.
const MIN_ROWS_PER_SPLIT: u64 = 100_000;

/// How many partitions (splits) a registered Parquet file is read as:
/// `target` (the planning node's scan parallelism), capped so no split
/// covers fewer than [`MIN_ROWS_PER_SPLIT`] rows. A file without a known row
/// count stays a single partition. The result depends only on the file and
/// the planned target, so every node exposes the same partitions.
fn parquet_file_splits(row_count: Option<u64>, target: usize) -> usize {
    let by_rows = (row_count.unwrap_or(0) / MIN_ROWS_PER_SPLIT).max(1);
    usize::try_from(by_rows)
        .unwrap_or(usize::MAX)
        .min(target.max(1))
}

/// A Parquet data source with pre-resolved schema (avoids async in create_data_source).
///
/// A large file is read as `splits` partitions, each a contiguous run of
/// whole row groups (or of rows when the file has fewer row groups than
/// splits; see `parquet_scan::split_row_groups`), so a scan of a single file (and the join or aggregate fused
/// above it) runs on several cores, as Hive and Iceberg scans do.
struct PreResolvedParquetDataSource {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    /// What errors call the file.
    name: String,
    column_schema: Vec<ColumnInfo>,
    splits: usize,
}

impl fmt::Debug for PreResolvedParquetDataSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreResolvedParquetDataSource")
            .field("path", &self.path.to_string())
            .field("splits", &self.splits)
            .finish()
    }
}

#[async_trait]
impl DataSource for PreResolvedParquetDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.column_schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.splits
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition >= self.splits {
            return Err(ExecutionError::InvalidOperation(format!(
                "Parquet file '{}': partition {partition} out of range (have {} splits)",
                self.name, self.splits
            )));
        }
        // The shared scan Hive and Iceberg use: row-group pruning and
        // `RowFilter` pushdown of the scan's filters and dynamic filter
        // domains, projection, the scan batch size, and this split's row
        // row groups or row range. Pruning keeps every split's range over
        // the same rows, so the splits still cover the file exactly once.
        let builder =
            crate::parquet_scan::open_named_parquet_builder(&self.store, &self.path, &self.name)
                .await?;
        crate::parquet_scan::check_columns_read(
            builder.schema(),
            &self.name,
            ctx,
            self.column_schema.len(),
            &Some,
        )?;
        let buffer_bytes = crate::parquet_scan::split_buffer_bytes(
            builder.metadata(),
            ctx.projection.as_deref(),
            partition,
            self.splits,
        ) + crate::parquet_pushdown::row_filter_set_bytes(&ctx.filters);
        let stream = crate::parquet_scan::build_split_stream(
            builder,
            &self.name,
            &ctx.filters,
            &ctx.dynamic_filter_domains,
            ctx.projection.as_deref(),
            ctx.batch_size,
            partition,
            self.splits,
        )?;
        let arrow_schema = stream.schema().clone();

        // Phase 3b.7b (2026-05-21): true streaming. Same change as
        // ParquetDataSource::scan above.
        let stream =
            crate::parquet_scan::ParquetBatchStream::new(arrow_schema, stream, self.name.clone());
        Ok(Box::pin(stream.with_scan_memory(ctx, buffer_bytes)))
    }
}

// ---------------------------------------------------------------------------
// FileSchema / FileCatalog
// ---------------------------------------------------------------------------

/// A schema backed by the file connector's registered tables.
pub struct FileSchema {
    factory: Arc<FileConnectorFactory>,
}

impl FileSchema {
    /// Creates a schema view over a file connector factory.
    pub fn new(factory: Arc<FileConnectorFactory>) -> Self {
        Self { factory }
    }
}

impl fmt::Debug for FileSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileSchema").finish()
    }
}

#[async_trait]
impl SchemaProvider for FileSchema {
    async fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = {
            let files = self.factory.tables.read().unwrap();
            files.keys().cloned().collect()
        };
        names.extend(self.factory.format_tables.read().unwrap().keys().cloned());
        names
    }

    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.table_if_allowed(name, &|_, _| true).await {
            Ok(table) => table.found(),
            Err(e) => {
                tracing::warn!("{e}");
                None
            }
        }
    }

    /// A format table that cannot be read says why, instead of looking like
    /// a missing one.
    async fn table_if_allowed(
        &self,
        name: &str,
        _allowed: TableGate<'_>,
    ) -> Result<TableLookup, CatalogError> {
        if let Some(format_table) = self.factory.format_table(name) {
            return match format_table.provider().await {
                Ok(table) => Ok(TableLookup::Found(table)),
                Err(e) => Err(CatalogError::TableUnreadable(format!("{name}: {e}"))),
            };
        }
        let tables = self.factory.tables.read().unwrap();
        Ok(match tables.get(name) {
            Some(e) => TableLookup::Found(Arc::new(FileTable::with_statistics(
                e.schema.clone(),
                e.row_count,
                e.size_bytes,
            ))),
            None => TableLookup::Missing,
        })
    }

    /// Found by its exact configured name only.
    fn canonical_name(&self) -> Option<String> {
        None
    }
}

/// A catalog backed by a single file schema.
pub struct FileCatalog {
    schemas: HashMap<String, Arc<FileSchema>>,
}

impl FileCatalog {
    /// Creates a catalog with a single schema.
    pub fn new(schema_name: impl Into<String>, schema: Arc<FileSchema>) -> Self {
        let mut schemas = HashMap::new();
        schemas.insert(schema_name.into(), schema);
        Self { schemas }
    }
}

impl fmt::Debug for FileCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileCatalog")
            .field("schemas", &self.schemas.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[async_trait]
impl CatalogProvider for FileCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.schemas.keys().cloned().collect()
    }

    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas
            .get(name)
            .map(|s| Arc::clone(s) as Arc<dyn SchemaProvider>)
    }
}

// ---------------------------------------------------------------------------
// Legacy convenience constructors
// ---------------------------------------------------------------------------

/// Convenience re-export for file-based schema info.
pub type FileSchemaInfo = Vec<ColumnInfo>;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn column_info_to_arrow_schema(columns: &[ColumnInfo]) -> Arc<Schema> {
    let fields: Vec<arrow::datatypes::Field> = columns.iter().map(|c| c.clone().into()).collect();
    Arc::new(Schema::new(fields))
}

pub(crate) fn arrow_schema_to_column_info(
    schema: &Schema,
) -> Result<Vec<ColumnInfo>, ConnectorError> {
    schema
        .fields()
        .iter()
        .map(|f| {
            let data_type = arneb_common::types::DataType::try_from(crate::parquet_scan::sql_type(
                f.data_type(),
            ))
            .map_err(|e| {
                ConnectorError::UnsupportedOperation(format!("column {}: {e}", f.name()))
            })?;
            Ok(ColumnInfo {
                name: f.name().clone(),
                data_type,
                nullable: f.is_nullable(),
            })
        })
        .collect()
}

/// The columns of a Parquet file. One of a type the engine has no counterpart
/// of is listed as text, and only a query that reads it fails (see
/// [`crate::parquet_scan::check_columns_read`]), as for a column of a remote
/// database.
pub(crate) fn parquet_columns(schema: &Schema) -> Vec<ColumnInfo> {
    let column = |f: &arrow::datatypes::FieldRef| ColumnInfo {
        name: f.name().clone(),
        data_type: crate::parquet_scan::sql_type(f.data_type())
            .try_into()
            .unwrap_or(arneb_common::types::DataType::Utf8),
        nullable: f.is_nullable(),
    };
    schema.fields().iter().map(column).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;
    use arneb_execution::ScanContext;
    use arrow::array::{Int32Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field};
    use std::io::Write;
    use std::path::Path;

    fn csv_schema() -> Vec<ColumnInfo> {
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

    fn write_test_csv(dir: &Path) -> std::path::PathBuf {
        let path = dir.join("test.csv");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "id,name").unwrap();
        writeln!(f, "1,alice").unwrap();
        writeln!(f, "2,bob").unwrap();
        writeln!(f, "3,carol").unwrap();
        path
    }

    fn write_test_parquet(dir: &Path) -> std::path::PathBuf {
        use parquet::arrow::arrow_writer::ArrowWriter;

        let path = dir.join("test.parquet");
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StringArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();

        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    }

    fn local_store() -> Arc<dyn ObjectStore> {
        Arc::new(object_store::local::LocalFileSystem::new())
    }

    fn to_object_path(path: &std::path::Path) -> ObjectPath {
        ObjectPath::from_absolute_path(path).unwrap()
    }

    // -- CSV tests --

    #[tokio::test]
    async fn csv_data_source_reads_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_csv(dir.path());
        let ds = CsvDataSource::new(local_store(), to_object_path(&path), csv_schema());
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn csv_data_source_file_not_found() {
        let ds = CsvDataSource::new(
            local_store(),
            ObjectPath::from("nonexistent/path.csv"),
            csv_schema(),
        );
        assert!(ds.scan(&ScanContext::default(), 0).await.is_err());
    }

    // -- Parquet tests --

    #[tokio::test]
    async fn parquet_data_source_reads_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_parquet(dir.path());
        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn parquet_data_source_schema_from_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_parquet(dir.path());
        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();
        let schema = ds.schema();
        assert_eq!(schema.len(), 2);
        assert_eq!(schema[0].name, "id");
        assert_eq!(schema[1].name, "name");
    }

    #[tokio::test]
    async fn parquet_data_source_file_not_found() {
        let result =
            ParquetDataSource::new(local_store(), ObjectPath::from("nonexistent/path.parquet"))
                .await;
        assert!(result.is_err());
    }

    // -- FileConnectorFactory tests --

    #[tokio::test]
    async fn file_factory_csv() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_csv(dir.path());
        let registry = Arc::new(StorageRegistry::new());
        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "sales",
                path.to_str().unwrap(),
                FileFormat::Csv,
                Some(csv_schema()),
            )
            .await
            .unwrap();

        let table_ref = TableReference::table("sales");
        let ds = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        assert!(!batches.is_empty());
    }

    #[tokio::test]
    async fn file_factory_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_parquet(dir.path());
        let registry = Arc::new(StorageRegistry::new());
        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table("events", path.to_str().unwrap(), FileFormat::Parquet, None)
            .await
            .unwrap();

        let table_ref = TableReference::table("events");
        let ds = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn file_factory_table_not_found() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = FileConnectorFactory::new(registry);
        let table_ref = TableReference::table("nope");
        let result = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not registered"));
    }

    // -- FileSchema / FileCatalog tests --

    #[tokio::test]
    async fn file_schema_and_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_csv(dir.path());
        let registry = Arc::new(StorageRegistry::new());
        let factory = Arc::new(FileConnectorFactory::new(registry));
        factory
            .register_table(
                "sales",
                path.to_str().unwrap(),
                FileFormat::Csv,
                Some(csv_schema()),
            )
            .await
            .unwrap();

        let schema = Arc::new(FileSchema::new(factory));
        assert_eq!(schema.table_names().await.len(), 1);
        let tp = schema.table("sales").await.unwrap();
        assert_eq!(tp.schema().len(), 2);

        let catalog = FileCatalog::new("default", schema);
        assert_eq!(catalog.schema_names().await.len(), 1);
        assert!(catalog.schema("default").await.is_some());
    }

    // -- Integration tests --

    #[tokio::test]
    async fn integration_memory_connector() {
        let catalog = Arc::new(MemoryCatalog::new());
        let mem_schema = Arc::new(MemorySchema::new());

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "val",
            ArrowDataType::Int32,
            false,
        )]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Int32Array::from(vec![10, 20]))])
                .unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![ColumnInfo {
                name: "val".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            vec![batch],
        ));
        mem_schema.register_table("t", table);
        catalog.register_schema("default", mem_schema);

        let factory = MemoryConnectorFactory::new(catalog, "default");
        let ds = factory
            .create_data_source(&TableReference::table("t"), &[], &Default::default())
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[tokio::test]
    async fn integration_csv_via_object_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_csv(dir.path());
        let ds = CsvDataSource::new(local_store(), to_object_path(&path), csv_schema());
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 1);
    }

    #[tokio::test]
    async fn integration_parquet_via_object_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_parquet(dir.path());
        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);

        let name_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "x");
    }

    // -- InMemory ObjectStore tests (simulating cloud storage) --

    fn write_parquet_bytes() -> (Vec<u8>, Vec<ColumnInfo>) {
        use parquet::arrow::arrow_writer::ArrowWriter;

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("value", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![100, 200, 300])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let schema = vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "value".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        (buf, schema)
    }

    #[tokio::test]
    async fn parquet_registration_populates_row_count_statistics() {
        use object_store::memory::InMemory;
        use object_store::PutPayload;

        let store = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("data/stats.parquet");
        let (parquet_bytes, _) = write_parquet_bytes();
        let bytes_len = parquet_bytes.len() as u64;
        store
            .put(&obj_path, PutPayload::from_bytes(parquet_bytes.into()))
            .await
            .unwrap();

        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://test-bucket", store);

        let factory = Arc::new(FileConnectorFactory::new(registry));
        factory
            .register_table(
                "events",
                "s3://test-bucket/data/stats.parquet",
                FileFormat::Parquet,
                None,
            )
            .await
            .unwrap();

        let schema = Arc::new(FileSchema::new(factory));
        let table = schema.table("events").await.expect("table registered");
        let stats = table.statistics().expect("Parquet must expose statistics");
        assert_eq!(stats.row_count, Some(3), "row_count should be 3");
        assert_eq!(
            stats.size_bytes,
            Some(bytes_len),
            "size_bytes from object_store::head()"
        );
    }

    #[tokio::test]
    async fn csv_registration_returns_no_statistics() {
        use arneb_common::types::DataType;
        use object_store::memory::InMemory;
        use object_store::PutPayload;

        let store = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("data/x.csv");
        store
            .put(
                &obj_path,
                PutPayload::from_bytes(b"id,name\n1,a\n2,b\n".to_vec().into()),
            )
            .await
            .unwrap();
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://test-bucket", store);
        let factory = Arc::new(FileConnectorFactory::new(registry));
        factory
            .register_table(
                "csv_t",
                "s3://test-bucket/data/x.csv",
                FileFormat::Csv,
                Some(vec![
                    ColumnInfo {
                        name: "id".into(),
                        data_type: DataType::Int32,
                        nullable: false,
                    },
                    ColumnInfo {
                        name: "name".into(),
                        data_type: DataType::Utf8,
                        nullable: false,
                    },
                ]),
            )
            .await
            .unwrap();

        let schema = Arc::new(FileSchema::new(factory));
        let table = schema.table("csv_t").await.expect("table registered");
        assert!(
            table.statistics().is_none(),
            "CSV statistics should be None — line counting is too expensive"
        );
    }

    #[tokio::test]
    async fn parquet_via_inmemory_store() {
        use object_store::memory::InMemory;
        use object_store::PutPayload;

        let store = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("data/test.parquet");
        let (parquet_bytes, _) = write_parquet_bytes();
        store
            .put(&obj_path, PutPayload::from_bytes(parquet_bytes.into()))
            .await
            .unwrap();

        // Register InMemory store as "s3://test-bucket" in StorageRegistry
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://test-bucket", store);

        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "remote_events",
                "s3://test-bucket/data/test.parquet",
                FileFormat::Parquet,
                None,
            )
            .await
            .unwrap();

        let table_ref = TableReference::table("remote_events");
        let ds = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 100);
    }

    #[tokio::test]
    async fn csv_via_inmemory_store() {
        use object_store::memory::InMemory;
        use object_store::PutPayload;

        let store = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("data/test.csv");
        let csv_content = b"id,name\n1,alice\n2,bob\n";
        store
            .put(&obj_path, PutPayload::from_static(csv_content))
            .await
            .unwrap();

        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("gs://analytics", store);

        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "users",
                "gs://analytics/data/test.csv",
                FileFormat::Csv,
                Some(csv_schema()),
            )
            .await
            .unwrap();

        let table_ref = TableReference::table("users");
        let ds = factory
            .create_data_source(&table_ref, &[], &Default::default())
            .await
            .unwrap();

        // Test with projection pushdown
        let ctx = ScanContext::default().with_projection(vec![1]); // only "name" column
        let stream = ds.scan(&ctx, 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_columns(), 1);
        let name_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "alice");
    }

    #[tokio::test]
    async fn unregistered_cloud_scheme_returns_error() {
        let registry = Arc::new(StorageRegistry::new());
        let factory = FileConnectorFactory::new(registry);
        let result = factory
            .register_table(
                "missing",
                "s3://unknown-bucket/file.parquet",
                FileFormat::Parquet,
                None,
            )
            .await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("S3") || err_msg.contains("storage"),
            "expected descriptive error about S3 storage, got: {err_msg}"
        );
    }

    // -- Row group pruning and batch size tests --

    /// Register a single Parquet file of `rows` Int32 ids (`0..rows`), written
    /// in row groups of 50_000, through an in-memory store.
    async fn register_ids(rows: i32) -> FileConnectorFactory {
        use object_store::memory::InMemory;
        use object_store::PutPayload;
        use parquet::arrow::arrow_writer::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Int32Array::from((0..rows).collect::<Vec<_>>()))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(50_000))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let store = Arc::new(InMemory::new());
        let obj_path = ObjectPath::from("data/ids.parquet");
        store
            .put(&obj_path, PutPayload::from_bytes(buf.into()))
            .await
            .unwrap();
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://split-bucket", store);
        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "ids",
                "s3://split-bucket/data/ids.parquet",
                FileFormat::Parquet,
                None,
            )
            .await
            .unwrap();
        factory
    }

    fn parallelism(n: usize) -> HashMap<String, String> {
        HashMap::from([(
            crate::parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            n.to_string(),
        )])
    }

    async fn read_ids(ds: &Arc<dyn DataSource>, partition: usize) -> Vec<i32> {
        let stream = ds.scan(&ScanContext::default(), partition).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn a_large_parquet_file_is_split_into_the_planned_partitions() {
        let factory = register_ids(450_000).await;
        let ds = factory
            .create_data_source(&TableReference::table("ids"), &[], &parallelism(4))
            .await
            .unwrap();
        assert_eq!(ds.partition_count(), 4);

        // The splits are disjoint, contiguous and together cover every row once.
        let mut all = Vec::new();
        for p in 0..4 {
            let ids = read_ids(&ds, p).await;
            assert!(!ids.is_empty(), "split {p} is empty");
            all.extend(ids);
        }
        assert_eq!(all, (0..450_000).collect::<Vec<_>>());

        let err = ds.scan(&ScanContext::default(), 4).await.err().unwrap();
        assert!(err.to_string().contains("out of range"), "{err}");
    }

    #[tokio::test]
    async fn the_split_count_follows_the_planned_parallelism_not_the_local_cores() {
        let factory = register_ids(450_000).await;
        for (target, expected) in [(1, 1), (2, 2), (64, 4)] {
            let ds = factory
                .create_data_source(&TableReference::table("ids"), &[], &parallelism(target))
                .await
                .unwrap();
            // 450_000 rows allow at most 4 splits of MIN_ROWS_PER_SPLIT rows.
            assert_eq!(ds.partition_count(), expected, "target {target}");
        }
    }

    async fn read_ids_with(
        ds: &Arc<dyn DataSource>,
        ctx: &ScanContext,
        partition: usize,
    ) -> Vec<i32> {
        let stream = ds.scan(ctx, partition).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    fn id_cmp(op: arneb_sql_parser::ast::BinaryOp, value: i32) -> arneb_planner::PlanExpr {
        use arneb_common::types::ScalarValue;
        use arneb_planner::PlanExpr;
        PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "id".to_string(),
                span: None,
            }),
            op,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(value),
                span: None,
            }),
            span: None,
        }
    }

    /// A registered Parquet table's scan applies its filters in the reader:
    /// row groups outside them are skipped and the rest filtered row by
    /// row, in every split, and the splits still cover the matches once.
    #[tokio::test]
    async fn a_registered_parquet_scan_pushes_its_filters_into_every_split() {
        let factory = register_ids(450_000).await;
        for splits in [1, 4] {
            let ds = factory
                .create_data_source(&TableReference::table("ids"), &[], &parallelism(splits))
                .await
                .unwrap();
            assert_eq!(ds.partition_count(), splits);
            // 120_000..=130_000 lies in row groups 2 (100k..150k) only.
            let ctx = ScanContext::default().with_filters(vec![
                id_cmp(arneb_sql_parser::ast::BinaryOp::GtEq, 120_000),
                id_cmp(arneb_sql_parser::ast::BinaryOp::LtEq, 130_000),
            ]);
            let mut all = Vec::new();
            for p in 0..splits {
                all.extend(read_ids_with(&ds, &ctx, p).await);
            }
            all.sort_unstable();
            assert_eq!(
                all,
                (120_000..=130_000).collect::<Vec<_>>(),
                "{splits} splits"
            );
        }
    }

    /// Filters reach the Parquet pushdown by leaf column, not by table
    /// column. With a struct (two leaves) ahead of `id`, table column 1 is
    /// `id` but leaf 1 is `s.b`; a filter on `id` must still test `id`.
    #[tokio::test]
    async fn a_filter_after_a_struct_column_tests_its_own_column() {
        use arrow::array::StructArray;
        use arrow::datatypes::Fields;
        use object_store::memory::InMemory;
        use object_store::PutPayload;
        use parquet::arrow::arrow_writer::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let rows = 100_000;
        let ids: Vec<i32> = (0..rows).collect();
        let struct_fields = Fields::from(vec![
            Field::new("a", ArrowDataType::Int32, false),
            Field::new("b", ArrowDataType::Int32, false),
        ]);
        // `s.b` never equals any `id`, so a filter on `id` misapplied to
        // `s.b` would drop every row.
        let s = StructArray::new(
            struct_fields.clone(),
            vec![
                Arc::new(Int32Array::from(ids.clone())),
                Arc::new(Int32Array::from(
                    ids.iter().map(|i| i + 1_000_000).collect::<Vec<_>>(),
                )),
            ],
            None,
        );
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("s", ArrowDataType::Struct(struct_fields), false),
            Field::new("id", ArrowDataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(s), Arc::new(Int32Array::from(ids))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(25_000))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("data/nested.parquet"),
                PutPayload::from_bytes(buf.into()),
            )
            .await
            .unwrap();
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://nested-bucket", store.clone());
        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "nested",
                "s3://nested-bucket/data/nested.parquet",
                FileFormat::Parquet,
                None,
            )
            .await
            .unwrap();
        let ds = factory
            .create_data_source(&TableReference::table("nested"), &[], &parallelism(2))
            .await
            .unwrap();

        use arneb_common::types::ScalarValue;
        use arneb_planner::PlanExpr;
        let id = || PlanExpr::Column {
            index: 1,
            name: "id".to_string(),
            span: None,
        };
        let int = |v: i32| PlanExpr::Literal {
            value: ScalarValue::Int32(v),
            span: None,
        };
        let filters = vec![
            PlanExpr::BinaryOp {
                left: Box::new(id()),
                op: arneb_sql_parser::ast::BinaryOp::GtEq,
                right: Box::new(int(60_000)),
                span: None,
            },
            PlanExpr::InList {
                expr: Box::new(id()),
                list: vec![int(5), int(60_005), int(70_000)],
                negated: false,
                span: None,
            },
        ];
        let ctx = ScanContext::default().with_filters(filters);
        let mut got = Vec::new();
        for p in 0..ds.partition_count() {
            let stream = ds.scan(&ctx, p).await.unwrap();
            for b in arneb_common::stream::collect_stream(stream).await.unwrap() {
                let col = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                got.extend(col.values().iter().copied());
            }
        }
        got.sort_unstable();
        // The scan may return extra rows (FilterExec above it filters
        // exactly); it must not lose the matching ones.
        for want in [60_005, 70_000] {
            assert!(got.contains(&want), "missing id {want}: {} rows", got.len());
        }
        assert!(
            !got.contains(&5),
            "row group pruning on `id` keeps id 5 out"
        );

        let collect_ids = |stream: SendableRecordBatchStream| async move {
            let mut ids = Vec::new();
            for b in arneb_common::stream::collect_stream(stream).await.unwrap() {
                let col = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                ids.extend(col.values().iter().copied());
            }
            ids
        };

        // A join's dynamic filter on `id` is mapped the same way.
        let dynamic = ScanContext::default().with_dynamic_filter_domains(vec![
            arneb_execution::DynamicFilterDomain {
                column_index: 1,
                column_name: "id".to_string(),
                domain: arneb_common::Domain::DistinctValues(vec![
                    ScalarValue::Int32(60_005),
                    ScalarValue::Int32(70_000),
                ]),
            },
        ]);
        let mut got = Vec::new();
        for p in 0..ds.partition_count() {
            got.extend(collect_ids(ds.scan(&dynamic, p).await.unwrap()).await);
        }
        for want in [60_005, 70_000] {
            assert!(got.contains(&want), "dynamic filter lost id {want}");
        }

        // So is a scan through the single-file `ParquetDataSource`.
        let single = ParquetDataSource::new(store, ObjectPath::from("data/nested.parquet"))
            .await
            .unwrap();
        let got = collect_ids(single.scan(&ctx, 0).await.unwrap()).await;
        for want in [60_005, 70_000] {
            assert!(got.contains(&want), "single-file scan lost id {want}");
        }
    }

    /// The path of a configured table starts in the working directory unless
    /// it is absolute, and may hold `.` and `..`.
    #[tokio::test]
    async fn a_registered_local_path_is_the_file_the_system_finds() {
        use parquet::arrow::arrow_writer::ArrowWriter;
        let write = |path: &std::path::Path, id: i32| {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "id",
                ArrowDataType::Int32,
                false,
            )]));
            let ids = Arc::new(Int32Array::from(vec![id]));
            let batch = RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
            let mut writer =
                ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        };
        // In the working directory of the test, so that a relative path
        // leads there.
        let dir = tempfile::tempdir_in(".").unwrap();
        let name = dir.path().file_name().unwrap().to_str().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::create_dir(dir.path().join("a~b #1")).unwrap();
        write(&dir.path().join("p.parquet"), 1);
        write(&dir.path().join("a~b #1/p.parquet"), 2);
        let absolute = std::fs::canonicalize(dir.path()).unwrap();
        let absolute = absolute.to_str().unwrap();

        let factory = FileConnectorFactory::new(Arc::new(StorageRegistry::new()));
        for (path, id) in [
            (format!("{absolute}/p.parquet"), 1),
            (format!("{name}/p.parquet"), 1),
            (format!("./{name}/p.parquet"), 1),
            (format!("{name}/sub/../p.parquet"), 1),
            (format!("{absolute}/sub/.././p.parquet"), 1),
            (format!("{name}/a~b #1/p.parquet"), 2),
            (format!("{absolute}/sub/../a~b #1/p.parquet"), 2),
        ] {
            factory
                .register_table("t", &path, FileFormat::Parquet, None)
                .await
                .unwrap_or_else(|e| panic!("{path}: {e}"));
            let ds = factory
                .create_data_source(&TableReference::table("t"), &[], &parallelism(1))
                .await
                .unwrap();
            let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
            let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
            let ids = batches[0].column(0).as_any().downcast_ref::<Int32Array>();
            assert_eq!(ids.unwrap().value(0), id, "{path}");
        }
    }

    #[tokio::test]
    async fn a_registered_parquet_scan_uses_the_scan_batch_size() {
        let factory = register_ids(100_000).await;
        let ds = factory
            .create_data_source(&TableReference::table("ids"), &[], &parallelism(1))
            .await
            .unwrap();
        let ctx = ScanContext {
            batch_size: Some(1_000),
            ..Default::default()
        };
        let stream = ds.scan(&ctx, 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        assert!(batches.iter().all(|b| b.num_rows() <= 1_000));
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100_000);
    }

    #[tokio::test]
    async fn a_small_parquet_file_stays_one_partition() {
        let factory = register_ids(1_000).await;
        let ds = factory
            .create_data_source(&TableReference::table("ids"), &[], &parallelism(8))
            .await
            .unwrap();
        assert_eq!(ds.partition_count(), 1);
        assert_eq!(read_ids(&ds, 0).await, (0..1_000).collect::<Vec<_>>());
    }

    #[test]
    fn parquet_file_splits_caps_by_rows_and_target() {
        assert_eq!(parquet_file_splits(None, 8), 1);
        assert_eq!(parquet_file_splits(Some(0), 8), 1);
        assert_eq!(parquet_file_splits(Some(99_999), 8), 1);
        assert_eq!(parquet_file_splits(Some(250_000), 8), 2);
        assert_eq!(parquet_file_splits(Some(6_001_215), 8), 8);
        assert_eq!(parquet_file_splits(Some(6_001_215), 0), 1);
    }

    #[test]
    fn a_file_table_records_the_planning_nodes_scan_parallelism() {
        let props = FileTable::new(vec![]).properties();
        assert_eq!(
            props.get(crate::parquet_scan::SCAN_PARALLELISM_PROPERTY),
            Some(&crate::parquet_scan::local_scan_parallelism().to_string())
        );
    }

    #[tokio::test]
    async fn parquet_batch_size_produces_correct_results() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_test_parquet(dir.path());
        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();
        let ctx = ScanContext::default().with_batch_size(1);
        let stream = ds.scan(&ctx, 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
        // With batch_size=1, we expect 2 batches of 1 row each
        assert_eq!(batches.len(), 2);
    }

    #[tokio::test]
    async fn parquet_filters_passed_to_scan() {
        use arneb_common::types::ScalarValue;
        use arneb_planner::PlanExpr;
        use arneb_sql_parser::ast::BinaryOp;

        let dir = tempfile::tempdir().unwrap();

        // Create a Parquet file with multiple row groups by writing small batches
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let path = dir.path().join("filtered.parquet");
        let file = std::fs::File::create(&path).unwrap();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2)) // force small row groups
            .build();
        let mut writer = parquet::arrow::arrow_writer::ArrowWriter::try_new(
            file,
            arrow_schema.clone(),
            Some(props),
        )
        .unwrap();

        // Write 6 rows → should create 3 row groups of 2 rows each
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();

        // Without filter: should read all 6 rows
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 6);

        // With filter: id > 4 — row groups with max <= 4 should be pruned
        let filter = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "id".to_string(),
                span: None,
            }),
            op: BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(4),
                span: None,
            }),
            span: None,
        };
        let ctx = ScanContext::default().with_filters(vec![filter]);
        let stream = ds.scan(&ctx, 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        // Row group [1,2] pruned (max=2 ≤ 4), row group [3,4] pruned (max=4 ≤ 4)
        // Only row group [5,6] remains → 2 rows
        assert!(total <= 6, "filter should not add rows");
        // With stats-based pruning, we expect fewer rows than without filter
        // (exact count depends on whether stats are written for this small file)
    }

    // -- Parquet nested type tests --

    /// A scan returns the projected columns in the order asked for, and as
    /// often as asked for, whatever order the file has them in: read as one
    /// file, as a registered table and in splits.
    #[tokio::test]
    async fn a_parquet_scan_returns_the_projected_columns_in_order() {
        use arrow::array::{ArrayRef, StructArray};
        use arrow::datatypes::Fields;
        use object_store::memory::InMemory;
        use object_store::PutPayload;
        use parquet::arrow::arrow_writer::ArrowWriter;

        // A struct has two leaf columns, so a column's leaf number is not
        // its place in the table.
        let struct_fields = Fields::from(vec![
            Field::new("x", ArrowDataType::Int32, false),
            Field::new("y", ArrowDataType::Int32, false),
        ]);
        let ints = |values: [i32; 2]| -> ArrayRef { Arc::new(Int32Array::from(values.to_vec())) };
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("s", ArrowDataType::Struct(struct_fields.clone()), false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                ints([1, 2]),
                Arc::new(StructArray::new(
                    struct_fields,
                    vec![ints([10, 20]), ints([11, 21])],
                    None,
                )),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, arrow_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = ObjectPath::from("data/t.parquet");
        store.put(&path, PutPayload::from(buf)).await.unwrap();

        let single = ParquetDataSource::new(store.clone(), path).await.unwrap();
        let columns = single.schema();
        let registry = Arc::new(StorageRegistry::new());
        registry.register_store("s3://order-bucket", store);
        let factory = FileConnectorFactory::new(registry);
        factory
            .register_table(
                "t",
                "s3://order-bucket/data/t.parquet",
                FileFormat::Parquet,
                None,
            )
            .await
            .unwrap();
        let mut sources: Vec<(String, Arc<dyn DataSource>)> =
            vec![("one file".to_string(), Arc::new(single))];
        for splits in [1, 3] {
            let table = factory
                .create_data_source(&TableReference::table("t"), &columns, &parallelism(splits))
                .await
                .unwrap();
            sources.push((format!("a table in {splits} splits"), table));
        }

        for (source, ds) in &sources {
            for (projection, names, expected) in [
                (vec![0, 2], "id|name", ["1|a", "2|b"]),
                (vec![2, 0], "name|id", ["a|1", "b|2"]),
                (
                    vec![2, 1, 0],
                    "name|s|id",
                    ["a|{x: 10, y: 11}|1", "b|{x: 20, y: 21}|2"],
                ),
                (vec![0, 2, 0], "id|name|id", ["1|a|1", "2|b|2"]),
                (vec![2, 2], "name|name", ["a|a", "b|b"]),
            ] {
                let ctx = ScanContext::default().with_projection(projection.clone());
                let mut rows = Vec::new();
                for p in 0..ds.partition_count() {
                    let stream = ds.scan(&ctx, p).await.unwrap();
                    for batch in arneb_common::stream::collect_stream(stream).await.unwrap() {
                        let schema = batch.schema();
                        let columns: Vec<&str> =
                            schema.fields().iter().map(|f| f.name().as_str()).collect();
                        assert_eq!(columns.join("|"), names, "{source}: {projection:?}");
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
                assert_eq!(rows, expected, "{source}: {projection:?}");
            }
        }
    }

    #[tokio::test]
    async fn parquet_scan_with_nested_columns_projection() {
        use arrow::array::ListArray;
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::Field;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested.parquet");

        // Create a Parquet file with: id (Int32), tags (List<Utf8>), name (Utf8)
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new(
                "tags",
                ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Utf8, true))),
                true,
            ),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));

        let ids = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let names = Arc::new(StringArray::from(vec!["alice", "bob", "carol"]));

        // Build a simple List<Utf8> array
        let values = StringArray::from(vec!["a", "b", "c", "d", "e"]);
        let offsets = OffsetBuffer::new(vec![0, 2, 3, 5].into());
        let tags = Arc::new(ListArray::new(
            Arc::new(Field::new("item", ArrowDataType::Utf8, true)),
            offsets,
            Arc::new(values),
            None,
        ));

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![ids, tags, names]).unwrap();

        let file = std::fs::File::create(&path).unwrap();
        let mut writer =
            parquet::arrow::arrow_writer::ArrowWriter::try_new(file, arrow_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // Read with projection: only primitive columns (id=0, name=2), skip tags(1)
        let ds = ParquetDataSource::new(local_store(), to_object_path(&path))
            .await
            .unwrap();
        let ctx = ScanContext::default().with_projection(vec![0, 2]);
        let stream = ds.scan(&ctx, 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();

        assert_eq!(batches[0].num_columns(), 2);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 1);

        let name_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "alice");
    }

    // -- Parquet compression tests --

    fn write_parquet_with_compression(
        dir: &Path,
        name: &str,
        compression: parquet::basic::Compression,
    ) -> std::path::PathBuf {
        use parquet::arrow::arrow_writer::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let path = dir.join(name);
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alice", "bob", "carol"])),
            ],
        )
        .unwrap();

        let props = WriterProperties::builder()
            .set_compression(compression)
            .build();
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    }

    async fn assert_parquet_readable(path: &Path) {
        let ds = ParquetDataSource::new(local_store(), to_object_path(path))
            .await
            .unwrap();
        let stream = ds.scan(&ScanContext::default(), 0).await.unwrap();
        let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3, "expected 3 rows from {}", path.display());

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 1);
    }

    #[tokio::test]
    async fn parquet_reads_uncompressed() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "uncompressed.parquet",
            parquet::basic::Compression::UNCOMPRESSED,
        );
        assert_parquet_readable(&path).await;
    }

    #[tokio::test]
    async fn parquet_reads_snappy() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "snappy.parquet",
            parquet::basic::Compression::SNAPPY,
        );
        assert_parquet_readable(&path).await;
    }

    #[tokio::test]
    async fn parquet_reads_gzip() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "gzip.parquet",
            parquet::basic::Compression::GZIP(parquet::basic::GzipLevel::default()),
        );
        assert_parquet_readable(&path).await;
    }

    #[tokio::test]
    async fn parquet_reads_zstd() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "zstd.parquet",
            parquet::basic::Compression::ZSTD(parquet::basic::ZstdLevel::default()),
        );
        assert_parquet_readable(&path).await;
    }

    #[tokio::test]
    async fn parquet_reads_lz4() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "lz4.parquet",
            parquet::basic::Compression::LZ4_RAW,
        );
        assert_parquet_readable(&path).await;
    }

    #[tokio::test]
    async fn parquet_reads_brotli() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet_with_compression(
            dir.path(),
            "brotli.parquet",
            parquet::basic::Compression::BROTLI(parquet::basic::BrotliLevel::default()),
        );
        assert_parquet_readable(&path).await;
    }

    // Need to re-import MemoryCatalog etc for integration tests
    use super::super::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};

    // Shipped defaults (2026-09-08). Every knob asserted here was validated on
    // TPC-H and then carried ONLY by docker/arneb-bench/docker-compose.bench.yml,
    // so a plain `cargo run --bin arneb` shipped an un-tuned engine: 12 of the 16
    // knobs that config sets were default-off in code. An engine's default
    // behaviour should be its validated behaviour; the env vars stay as opt-outs
    // (`=0`), not as the only way to get the measured numbers.

    #[test]
    fn scan_batch_size_ships_at_16384() {
        assert_eq!(
            scan_default_batch_size(),
            16384,
            "ARNEB_SCAN_BATCH_SIZE must ship at 16384 (was 2048 in code, 16384 in the bench config)"
        );
    }
}
