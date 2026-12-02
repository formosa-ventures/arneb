//! Arneb's SQL engine, embedded in a Rust program.
//!
//! Open a [`Connection`], register data as tables, and query it with
//! Trino SQL. Results come back as Arrow [`RecordBatch`]es. No server, no
//! configuration file, and no network listener: the same planner and
//! executor the Arneb server runs, in your process.
//!
//! ```no_run
//! # async fn demo() -> arneb::Result<()> {
//! let conn = arneb::Connection::open_in_memory()?;
//! conn.register_parquet("trips", "data/trips.parquet").await?;
//! let result = conn
//!     .sql("SELECT vendor, count(*) FROM trips GROUP BY vendor ORDER BY 2 DESC")
//!     .await?;
//! for batch in result.batches() {
//!     println!("{} rows", batch.num_rows());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! With the `blocking` feature, [`blocking::Connection`] offers the same
//! calls without async, over a private runtime.
//!
//! Embedded mode is local: it reads local files, object stores (S3, GCS,
//! Azure, through the standard credential environment variables) and
//! in-memory batches. Reach a cluster through its SQL endpoints instead.

#![warn(missing_docs)]

mod local;
mod params;

#[cfg(feature = "blocking")]
pub mod blocking;

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::error::ArnebError;
use arneb_common::types::ColumnInfo;
use arneb_connectors::file::{FileConnectorFactory, FileFormat};
use arneb_connectors::memory::MemoryTable;
use arneb_connectors::{ConnectorRegistry, StorageRegistry, StorageUri};
use arneb_engine::Engine;
use arrow::datatypes::SchemaRef;
use object_store::ObjectStoreExt;
use tokio::sync::watch;

pub use arneb_common::stream::SendableRecordBatchStream;
pub use arrow::record_batch::RecordBatch;
pub use params::Value;

use local::LocalTables;

/// What can go wrong running SQL or registering a table.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The statement failed to parse, plan or execute. The error carries
    /// the same message the server would send.
    #[error(transparent)]
    Query(#[from] ArnebError),
    /// [`Connection::cancel`] stopped the statement.
    #[error("the statement was cancelled")]
    Cancelled,
    /// A table could not be registered, or an argument was invalid.
    #[error("{0}")]
    Invalid(String),
}

/// `Result` with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A connection to an embedded engine with its own tables.
///
/// Cheap to clone: clones share the tables and can run statements
/// concurrently. In-memory tables live as long as the last clone.
#[derive(Clone)]
pub struct Connection {
    inner: Arc<Inner>,
}

struct Inner {
    engine: Engine,
    tables: Arc<LocalTables>,
    storage: Arc<StorageRegistry>,
    /// Bumped by [`Connection::cancel`]; a statement stops when it changes.
    cancel: watch::Sender<u64>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").finish_non_exhaustive()
    }
}

impl Connection {
    /// A connection with no tables, whose data lives in memory and is gone
    /// when the connection is dropped.
    ///
    /// Object stores read their credentials from the environment
    /// (`AWS_ACCESS_KEY_ID`, `GOOGLE_APPLICATION_CREDENTIALS`, ...).
    pub fn open_in_memory() -> Result<Self> {
        let storage = Arc::new(StorageRegistry::new());
        let tables = Arc::new(LocalTables::new(Arc::new(FileConnectorFactory::new(
            Arc::clone(&storage),
        ))));
        let catalogs = CatalogManager::new(local::CATALOG, local::SCHEMA);
        catalogs.register_catalog(local::CATALOG, tables.catalog());
        let connectors = ConnectorRegistry::new();
        connectors.register(local::CATALOG, tables.connector());
        let engine = Engine::builder(Arc::new(catalogs), Arc::new(connectors))
            .memory_pool(arneb_engine::node_memory_pool(None))
            .build();
        Ok(Self {
            inner: Arc::new(Inner {
                engine,
                tables,
                storage,
                cancel: watch::channel(0).0,
            }),
        })
    }

    /// Runs one SQL statement and returns its result. Must be called
    /// within a Tokio runtime (the statement runs as a spawned task); use
    /// [`blocking::Connection`] (feature `blocking`) without one.
    ///
    /// Queries (`SELECT`, `WITH`, set operations, `VALUES`) and `EXPLAIN`
    /// run as on the server. DDL and DML (`CREATE TABLE`, `INSERT`, ...)
    /// are not executed yet, here or on the server: register data with
    /// [`Self::register_batches`], [`Self::register_parquet`] and
    /// [`Self::register_csv`] instead.
    pub async fn sql(&self, sql: &str) -> Result<QueryResult> {
        let mut cancelled = self.inner.cancel.subscribe();
        let engine = self.inner.engine.clone();
        let sql = sql.to_string();
        // The statement runs as its own task, so `cancel` can return at once
        // even while an operator is busy: the task is aborted and stops at
        // its next await point.
        let mut task = AbortOnDrop(tokio::spawn(async move {
            arneb_engine::execute_query_with_limit(
                &sql,
                engine.catalog_manager(),
                engine.connector_registry(),
                None,
                engine.memory_pool(),
                engine.query_memory_limit(),
            )
            .await
        }));
        tokio::select! {
            joined = &mut task.0 => {
                let (plan, batches) = joined.map_err(|e| {
                    Error::Invalid(format!("the statement's task failed: {e}"))
                })??;
                // The batches' own schema when there are any: it carries
                // the exact Arrow types the executor produced.
                let schema = match batches.first() {
                    Some(batch) => batch.schema(),
                    None => arneb_execution::column_info_to_arrow_schema(&plan.schema()),
                };
                Ok(QueryResult { schema, batches })
            }
            _ = cancelled.changed() => Err(Error::Cancelled),
        }
    }

    /// Parses nothing yet: returns a statement whose `$1`, `$2`, ...
    /// placeholders are bound on each [`Statement::query`].
    pub fn prepare(&self, sql: &str) -> Statement {
        Statement {
            connection: self.clone(),
            sql: sql.to_string(),
        }
    }

    /// Stops every statement running on this connection (and its clones);
    /// each returns [`Error::Cancelled`] at once. The work behind it stops
    /// at its next await point. Statements started afterwards run normally.
    ///
    /// Dropping the future [`Self::sql`] returned stops that statement the
    /// same way.
    pub fn cancel(&self) {
        self.inner.cancel.send_modify(|generation| *generation += 1);
    }

    /// Registers `batches` as the in-memory table `name`, replacing an
    /// in-memory table of that name. Every batch must have the same schema,
    /// and there must be at least one.
    pub async fn register_batches(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        let first = batches.first().ok_or_else(|| {
            Error::Invalid(format!("register_batches({name}): no batches to register"))
        })?;
        let schema = first.schema();
        if let Some(other) = batches.iter().find(|b| b.schema() != schema) {
            return Err(Error::Invalid(format!(
                "register_batches({name}): batches differ in schema: {schema} and {}",
                other.schema()
            )));
        }
        let columns = columns_of(&schema)
            .map_err(|e| Error::Invalid(format!("register_batches({name}): {e}")))?;
        self.check_free(name, Kind::Memory).await?;
        self.inner
            .tables
            .memory
            .register_table(name, Arc::new(MemoryTable::new(columns, batches)));
        Ok(())
    }

    /// Registers the Parquet file at `path` (a local path or an `s3://`,
    /// `gs://` or `az://` URI) as the table `name`. The file is read when
    /// queried, with row-group pruning and predicate pushdown.
    pub async fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.register_file(name, path, FileFormat::Parquet, None)
            .await
    }

    /// Registers the CSV file at `path` as the table `name`. The first line
    /// names the columns; their types are inferred from the first 8 MiB.
    pub async fn register_csv(&self, name: &str, path: &str) -> Result<()> {
        let uri = absolute(path);
        let columns = self
            .csv_columns(&uri)
            .await
            .map_err(|e| Error::Invalid(format!("register_csv({name}, {path}): {e}")))?;
        self.register_file(name, path, FileFormat::Csv, Some(columns))
            .await
    }

    async fn register_file(
        &self,
        name: &str,
        path: &str,
        format: FileFormat,
        columns: Option<Vec<ColumnInfo>>,
    ) -> Result<()> {
        self.check_free(name, Kind::File).await?;
        self.inner
            .tables
            .files
            .register_table(name, &absolute(path), format, columns)
            .await
            .map_err(|e| Error::Invalid(format!("cannot register {name} ({path}): {e}")))
    }

    /// The columns of a CSV file with a header, inferred from its start.
    async fn csv_columns(&self, uri: &str) -> Result<Vec<ColumnInfo>, String> {
        const SAMPLE_BYTES: u64 = 8 * 1024 * 1024;
        let parsed = StorageUri::parse(uri).map_err(|e| e.to_string())?;
        let store = self
            .inner
            .storage
            .get_store(&parsed)
            .map_err(|e| e.to_string())?;
        let location = parsed.object_path();
        let size = store.head(&location).await.map_err(|e| e.to_string())?.size;
        let head = store
            .get_range(&location, 0..size.min(SAMPLE_BYTES))
            .await
            .map_err(|e| e.to_string())?;
        // A cut-off last line would infer wrong types.
        let sample = if size > SAMPLE_BYTES {
            let end = head
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(head.len(), |i| i + 1);
            head.slice(..end)
        } else {
            head
        };
        let (inferred, _) = arrow_csv::reader::Format::default()
            .with_header(true)
            .infer_schema(std::io::Cursor::new(sample), None)
            .map_err(|e| e.to_string())?;
        // A column with no values reads as text.
        let fields: Vec<arrow::datatypes::Field> = inferred
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                arrow::datatypes::DataType::Null => f
                    .as_ref()
                    .clone()
                    .with_data_type(arrow::datatypes::DataType::Utf8),
                _ => f.as_ref().clone(),
            })
            .collect();
        columns_of(&arrow::datatypes::Schema::new(fields))
    }

    /// Fails when `name` is taken by a table of the other kind: in-memory
    /// tables and registered files share one namespace.
    async fn check_free(&self, name: &str, kind: Kind) -> Result<()> {
        let tables = &self.inner.tables;
        let taken = match kind {
            Kind::Memory => tables.has_file_table(name).await.then_some("file"),
            Kind::File => tables.has_memory_table(name).then_some("in-memory"),
        };
        match taken {
            Some(other) => Err(Error::Invalid(format!(
                "a {other} table named {name} is already registered"
            ))),
            None => Ok(()),
        }
    }
}

/// Aborts a statement's task when the caller stops waiting for it.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Memory,
    File,
}

/// The result of a statement: its schema and every batch it produced.
#[derive(Debug, Clone)]
pub struct QueryResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl QueryResult {
    /// The result's columns.
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// The result's batches, in order.
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// The result's batches, by value.
    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// How many rows the result has.
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// The result as a stream of batches, for code that consumes Arneb's
    /// or DataFusion-style streams.
    pub fn into_stream(self) -> SendableRecordBatchStream {
        arneb_common::stream::stream_from_batches(self.schema, self.batches)
    }
}

/// A statement with `$1`, `$2`, ... placeholders, from
/// [`Connection::prepare`].
#[derive(Debug, Clone)]
pub struct Statement {
    connection: Connection,
    sql: String,
}

impl Statement {
    /// Runs the statement with `params` bound to its placeholders in
    /// order. Each value becomes a typed SQL literal, so a string can never
    /// change the statement's structure.
    pub async fn query(&self, params: &[Value]) -> Result<QueryResult> {
        let literals: Vec<String> = params.iter().map(Value::to_sql_literal).collect();
        let bound = arneb_engine::bind_parameters(&self.sql, &literals);
        self.connection.sql(&bound).await
    }

    /// The statement's SQL, as prepared.
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

/// Arneb columns for an Arrow schema.
fn columns_of(schema: &arrow::datatypes::Schema) -> Result<Vec<ColumnInfo>, String> {
    schema
        .fields()
        .iter()
        .map(|field| {
            let data_type = arneb_common::types::DataType::try_from(field.data_type().clone())
                .map_err(|e| format!("column {}: {e}", field.name()))?;
            Ok(ColumnInfo {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
            })
        })
        .collect()
}

/// `path` with a relative local path made absolute against the current
/// directory; URIs and absolute paths are unchanged.
fn absolute(path: &str) -> String {
    if path.contains("://") || path.starts_with('/') {
        return path.to_string();
    }
    match std::env::current_dir() {
        Ok(dir) => format!("{}/{path}", dir.display()),
        Err(_) => path.to_string(),
    }
}
