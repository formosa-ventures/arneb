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
//! [`Connection::open`] opens a database in a directory instead: the
//! tables `CREATE TABLE` and the other writes make are kept there as
//! Parquet files plus a manifest, and are there again the next time it is
//! opened. See [`Connection::open`] for its format, locking and crash
//! safety.
//!
//! With the `blocking` feature, [`blocking::Connection`] offers the same
//! calls without async, over a private runtime.
//!
//! Embedded mode is local: it reads local files, S3 (through the standard
//! AWS credential environment variables) and in-memory batches. Reach a
//! cluster through its SQL endpoints instead.

#![warn(missing_docs)]

mod database;
mod local;
mod params;
mod roots;

#[cfg(feature = "blocking")]
pub mod blocking;

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::error::ArnebError;
use arneb_common::types::ColumnInfo;
use arneb_connectors::file::FileConnectorFactory;
use arneb_connectors::files::{FilesConnectorFactory, FilesResolver, FILES_CATALOG};
use arneb_connectors::memory::MemoryTable;
use arneb_connectors::{ConnectorRegistry, StorageRegistry, StorageUri};
use arneb_engine::Engine;
use arrow::datatypes::SchemaRef;
use object_store::ObjectStoreExt;
use tokio::sync::watch;

pub use arrow::record_batch::RecordBatch;
pub use params::Value;

use database::RegisteredFormat;
use local::LocalTables;

/// What can go wrong running SQL or registering a table.
///
/// New variants may be added, so a `match` needs a wildcard arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The statement failed to parse, plan or execute.
    #[error(transparent)]
    Query(QueryError),
    /// [`Connection::cancel`] stopped the statement.
    #[error("the statement was cancelled")]
    Cancelled,
    /// A table could not be registered, or an argument was invalid.
    #[error("{0}")]
    Invalid(String),
}

/// A statement that failed to parse, plan or execute. Its message is the
/// one the server would send.
#[derive(Debug)]
pub struct QueryError(ArnebError);

impl QueryError {
    /// The error's message.
    pub fn message(&self) -> String {
        self.0.to_string()
    }

    /// The PostgreSQL SQLSTATE the server sends for the same error
    /// (`42P01` table not found, `22012` division by zero, `53200` out of
    /// memory, ...). The Python package maps it to a DB-API exception.
    pub fn sqlstate(&self) -> &'static str {
        self.0.sqlstate()
    }
}

impl std::fmt::Display for QueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for QueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl From<ArnebError> for Error {
    fn from(err: ArnebError) -> Self {
        Error::Query(QueryError(err))
    }
}

/// How to open a [`Connection`]: `OpenOptions::default()` and the `with_`
/// methods.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct OpenOptions {
    memory_limit: Option<usize>,
    read_only: bool,
    file_roots: Option<Vec<String>>,
}

impl OpenOptions {
    /// Caps the memory all statements on the connection may hold at once,
    /// in bytes. Joins, aggregations and sorts spill to disk to stay under
    /// it; a statement that cannot fails with an out-of-memory error. The
    /// default is no limit.
    pub fn with_memory_limit(mut self, bytes: usize) -> Self {
        self.memory_limit = Some(bytes);
        self
    }

    /// Refuses every statement that writes (`CREATE TABLE`, CTAS,
    /// `INSERT`, `DELETE`, `DROP TABLE`, `COPY ... TO`) with an
    /// access-denied error.
    /// [`Connection::register_parquet`] and the other `register_` methods
    /// still add tables. Off by default.
    pub fn with_read_only(mut self, on: bool) -> Self {
        self.read_only = on;
        self
    }

    /// Lets queries read files directly (`read_parquet('...')`, `FROM
    /// 'path'`) and write them (`COPY ... TO`) only under `roots`: local files or directories, which must
    /// exist, or object-store URI prefixes (`s3://bucket/data`). A path
    /// outside them, through `..` or a symlink included, fails with an
    /// access-denied error, as does a wildcard that matches a file outside
    /// them through a symlinked file or directory. The same goes for a file
    /// that a database keeps registered from an earlier connection. An empty
    /// list allows none. By default any file the process can read or write may be.
    pub fn with_file_roots<S: Into<String>>(mut self, roots: impl IntoIterator<Item = S>) -> Self {
        self.file_roots = Some(roots.into_iter().map(Into::into).collect());
        self
    }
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
    /// S3 reads its credentials from the environment
    /// (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, ...). Memory is not
    /// limited; see [`Self::open_in_memory_with`].
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with(OpenOptions::default())
    }

    /// [`Self::open_in_memory`] with `options`.
    pub fn open_in_memory_with(options: OpenOptions) -> Result<Self> {
        Self::build(options, None)
    }

    /// Opens the database in the directory `path`, creating it when
    /// nothing is there. `CREATE TABLE`, `CREATE TABLE ... AS SELECT`,
    /// `INSERT`, `DELETE` and `DROP TABLE` change its tables, and each
    /// change is on disk when the statement returns: the tables are there
    /// again the next time the database is opened, by this process or
    /// another.
    ///
    /// The directory holds one directory of Parquet files per table under
    /// `data/`, plus `manifest.json`, which lists each table's columns and
    /// files. A write adds a new Parquet file and then replaces the
    /// manifest with a rename, so a crash at any point leaves the database
    /// as it was before the statement or after it: never a table without
    /// its rows, nor rows a failed statement wrote. Files no manifest lists
    /// (from such a crash, or replaced by `DELETE` and `DROP TABLE`) are
    /// deleted when the database is next opened or closed, not before (a
    /// query may still be reading them): a writer kept open for long that
    /// rewrites tables again and again grows the directory until then.
    ///
    /// One connection may have a database open to write it, or any number
    /// with [`OpenOptions::with_read_only`], but not both: opening fails at
    /// once with [`Error::Invalid`] while another connection or process
    /// holds it. Clones of the connection share it; a `DELETE ... WHERE`
    /// that another clone's write to the same table overtakes (between
    /// reading the rows that stay and committing) fails rather than lose
    /// that write's rows, and can be run again. A read-only open needs
    /// read access only, so a database on a read-only mount opens. A
    /// read-only open of a directory with no database fails, as does
    /// opening a directory that holds other files.
    ///
    /// The files registered with [`Self::register_parquet`] and
    /// [`Self::register_csv`] stay registered, unless the connection is
    /// read-only. Tables registered with [`Self::register_batches`] are not
    /// kept: they last as long as the connection.
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::open_with(path, OpenOptions::default())
    }

    /// [`Self::open`] with `options`.
    pub fn open_with(path: impl AsRef<std::path::Path>, options: OpenOptions) -> Result<Self> {
        let db =
            database::Database::open(path.as_ref(), options.read_only).map_err(Error::Invalid)?;
        Self::build(options, Some(Arc::new(db)))
    }

    /// The directory of the database this connection opened, absolute;
    /// `None` for an in-memory connection.
    pub fn database_path(&self) -> Option<&std::path::Path> {
        self.inner.tables.db.as_ref().map(|db| db.dir())
    }

    /// The path of the file the open database keeps registered as `name`,
    /// when that is another file than `path`: registering `path` would put
    /// it in place of that one. For the `arneb` commands, which name tables
    /// after files. Not a stable API.
    #[doc(hidden)]
    pub fn kept_for_another_file(&self, name: &str, path: &str) -> Option<String> {
        let kept = self.inner.tables.db.as_ref()?.file(name)?.path;
        let leads_to = |path: &str| {
            StorageUri::parse(path)
                .and_then(StorageUri::follow_symlinks)
                .map(|uri| (uri.cache_key(), uri.object_path()))
                .ok()
        };
        (kept != path && leads_to(&kept) != leads_to(path)).then_some(kept)
    }

    fn build(options: OpenOptions, db: Option<Arc<database::Database>>) -> Result<Self> {
        let storage = Arc::new(StorageRegistry::new());
        let roots = match &options.file_roots {
            Some(roots) => Some(Arc::new(
                roots::Roots::new(roots).map_err(|e| Error::Invalid(format!("file roots: {e}")))?,
            )),
            None => None,
        };
        let tables = Arc::new(LocalTables::new(
            &storage,
            Arc::new(FileConnectorFactory::new(Arc::clone(&storage))),
            db,
            roots.clone(),
        ));
        // Queries may read files directly (`read_parquet('x.parquet')`,
        // `FROM 'x.csv'`) and write them (`COPY ... TO`): embedded mode runs
        // in the caller's process with the caller's file access, so there
        // is no one else to gate. Read-only refuses the writes.
        let mut files = FilesResolver::new(Arc::clone(&storage));
        if let Some(roots) = roots {
            files = files.with_file_check(Arc::new(move |path: &str, verb: &str| {
                roots.check(path, verb)
            }));
        }
        let catalogs = CatalogManager::new(local::CATALOG, local::SCHEMA)
            .with_file_resolver(Arc::new(files), None)
            .with_file_writes(true)
            .with_read_only(options.read_only);
        catalogs.register_catalog(local::CATALOG, tables.catalog());
        let connectors = ConnectorRegistry::new();
        connectors.register(local::CATALOG, tables.connector());
        connectors.register(
            FILES_CATALOG,
            Arc::new(FilesConnectorFactory::new(Arc::clone(&storage))),
        );
        let engine = Engine::builder(Arc::new(catalogs), Arc::new(connectors))
            .memory_pool(arneb_engine::node_memory_pool(options.memory_limit))
            .build();
        Ok(Self {
            inner: Arc::new(Inner {
                engine,
                tables,
                cancel: watch::channel(0).0,
            }),
        })
    }

    /// Runs one SQL statement and returns its result. Must be called
    /// within a Tokio runtime (the statement runs as a spawned task); use
    /// [`blocking::Connection`] (feature `blocking`) without one.
    ///
    /// Queries (`SELECT`, `WITH`, set operations, `VALUES`) and `EXPLAIN`
    /// run as on the server. DDL and DML (`CREATE TABLE`, CTAS, `INSERT`,
    /// `DELETE`, `DROP TABLE`) write the tables of the database
    /// [`Self::open`] opened, or in-memory tables of this connection
    /// without one; files are added with [`Self::register_parquet`] and
    /// [`Self::register_csv`].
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

    /// Starts one SQL statement and returns its batches as the engine
    /// produces them, so a large result never sits in memory whole: the
    /// statement waits while a few batches are unread. Must be called
    /// within a Tokio runtime, like [`Self::sql`].
    ///
    /// Dropping the stream stops the statement. [`Self::cancel`] stops it
    /// too, and the next [`ResultStream::next`] fails with
    /// [`Error::Cancelled`].
    pub fn sql_stream(&self, sql: &str) -> ResultStream {
        let (tx, rx) = tokio::sync::mpsc::channel(STREAM_BATCHES);
        let engine = self.inner.engine.clone();
        let sql = sql.to_string();
        let task = AbortOnDrop(tokio::spawn(async move {
            let mut sink = ChannelSink {
                tx,
                waiting: std::collections::VecDeque::new(),
            };
            let (plan, batches) = arneb_engine::execute_query_capped(
                &sql,
                engine.catalog_manager(),
                engine.connector_registry(),
                None,
                engine.memory_pool(),
                engine.query_memory_limit(),
                Some(arneb_engine::RowCap {
                    rows: usize::MAX,
                    sink: &mut sink,
                }),
                arneb_engine::SqlDialect::PostgreSql,
            )
            .await?;
            // A statement that is not a query (EXPLAIN, DDL) returns its
            // batches instead of streaming them.
            sink.waiting.extend(batches);
            sink.flush().await;
            Ok(arneb_execution::column_info_to_arrow_schema(&plan.schema()))
        }));
        ResultStream {
            rx,
            task: Some(task),
            schema: None,
            cancelled: self.inner.cancel.subscribe(),
            ended: None,
        }
    }

    /// The engine behind this connection, for serving it over another
    /// interface (the `arneb mcp` command). Not a stable API.
    #[doc(hidden)]
    pub fn engine(&self) -> &Engine {
        &self.inner.engine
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
    /// This is connection-wide by design and stays so. To stop one
    /// statement, drop the future [`Self::sql`] returned: that stops it the
    /// same way, and leaves the others running.
    pub fn cancel(&self) {
        self.inner.cancel.send_modify(|generation| *generation += 1);
    }

    /// The names of the tables of this connection (in-memory tables, the
    /// open database's tables and registered files), sorted.
    pub async fn tables(&self) -> Vec<String> {
        self.inner.tables.schema().table_names().await
    }

    /// The columns of the table `name`, as an Arrow schema.
    /// Fails with [`Error::Invalid`] when no table has that name.
    pub async fn table_schema(&self, name: &str) -> Result<SchemaRef> {
        let table = self
            .inner
            .tables
            .schema()
            .table(name)
            .await
            .ok_or_else(|| Error::Invalid(format!("no table named {name}")))?;
        Ok(arneb_execution::column_info_to_arrow_schema(
            &table.schema(),
        ))
    }

    /// Registers `batches` as the in-memory table `name`, replacing an
    /// in-memory table of that name. Every batch must have the same schema,
    /// and there must be at least one; use
    /// [`Self::register_batches_with_schema`] for a table that may be
    /// empty.
    pub async fn register_batches(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        let first = batches.first().ok_or_else(|| {
            Error::Invalid(format!(
                "register_batches({name}): no batches to register (use \
                 register_batches_with_schema for an empty table)"
            ))
        })?;
        let schema = first.schema();
        self.register_batches_with_schema(name, schema, batches)
            .await
    }

    /// Registers `batches`, each with schema `schema`, as the in-memory
    /// table `name`, replacing an in-memory table of that name. `batches`
    /// may be empty, as a zero-row [`QueryResult`]'s are.
    pub async fn register_batches_with_schema(
        &self,
        name: &str,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<()> {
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

    /// Registers the Parquet file at `path` (a local path or an `s3://`
    /// URI) as the table `name`. The file is read when
    /// queried, with row-group pruning and predicate pushdown.
    ///
    /// A database opened for writing ([`Self::open`]) keeps the file
    /// registered: the next connection has the table too. It keeps the
    /// file's absolute path, not its rows, so the table reads the file as it
    /// is then, and fails when it is gone. `DROP TABLE` removes the
    /// registration and leaves the file.
    pub async fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.register_file(name, path, RegisteredFormat::Parquet)
            .await
    }

    /// Registers the CSV file at `path` as the table `name`. The first line
    /// names the columns; their types are inferred from the first 8 MiB.
    ///
    /// A database keeps it registered as it does a Parquet file
    /// ([`Self::register_parquet`]), and infers the types again in each
    /// connection.
    pub async fn register_csv(&self, name: &str, path: &str) -> Result<()> {
        self.register_file(name, path, RegisteredFormat::Csv).await
    }

    async fn register_file(&self, name: &str, path: &str, format: RegisteredFormat) -> Result<()> {
        self.check_free(name, Kind::File).await?;
        self.inner
            .tables
            .register_file(name, path, format)
            .await
            .map_err(|e| Error::Invalid(format!("cannot register {name} ({path}): {e}")))
    }

    /// Fails when `name` is taken by a table of another kind: in-memory
    /// tables, database tables and registered files share one namespace.
    async fn check_free(&self, name: &str, kind: Kind) -> Result<()> {
        let tables = &self.inner.tables;
        if tables.has_view(name) {
            return Err(Error::Invalid(format!("{name} is a view already")));
        }
        let taken = if tables.has_db_table(name) {
            Some("database")
        } else {
            match kind {
                Kind::Memory => tables.file_path(name).map(|_| "file"),
                Kind::File => tables.has_memory_table(name).then_some("in-memory"),
            }
        };
        match taken {
            Some(other) => Err(Error::Invalid(format!(
                "a {other} table named {name} is already registered"
            ))),
            None => Ok(()),
        }
    }
}

/// Batches a [`ResultStream`] lets the statement get ahead of its reader.
const STREAM_BATCHES: usize = 4;

/// Hands a streamed statement's batches to its [`ResultStream`].
struct ChannelSink {
    tx: tokio::sync::mpsc::Sender<RecordBatch>,
    /// Pushed, not yet sent: [`arneb_engine::BatchSink::ready`] sends them.
    waiting: std::collections::VecDeque<RecordBatch>,
}

impl ChannelSink {
    async fn flush(&mut self) {
        while let Some(batch) = self.waiting.pop_front() {
            if self.tx.send(batch).await.is_err() {
                // The reader is gone; the task is being aborted.
                self.waiting.clear();
            }
        }
    }
}

impl arneb_engine::BatchSink for ChannelSink {
    fn push(&mut self, batch: RecordBatch) {
        self.waiting.push_back(batch);
    }

    /// An embedded statement is never re-run, so there is nothing sent to
    /// take back.
    fn reset(&mut self) {
        self.waiting.clear();
    }

    fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(self.flush())
    }
}

/// The batches of a statement started with [`Connection::sql_stream`].
pub struct ResultStream {
    rx: tokio::sync::mpsc::Receiver<RecordBatch>,
    /// Until the end has been reached: the statement, answering with its
    /// result's columns.
    task: Option<AbortOnDrop<std::result::Result<SchemaRef, ArnebError>>>,
    schema: Option<SchemaRef>,
    cancelled: watch::Receiver<u64>,
    /// How the stream ended, once it has.
    ended: Option<Ended>,
}

/// How a [`ResultStream`] ended, so later calls answer the same.
#[derive(Debug, Clone)]
enum Ended {
    Done,
    Cancelled,
    /// The statement failed with this message.
    Failed(String),
}

impl std::fmt::Debug for ResultStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultStream").finish_non_exhaustive()
    }
}

impl ResultStream {
    /// The next batch; `Ok(None)` once every batch has been returned. A
    /// statement that fails part-way fails here, after the batches it
    /// produced before. The stream has ended after `Ok(None)` or an error,
    /// and later calls answer the same way: `Ok(None)`, or an error again
    /// ([`Error::Cancelled`], or [`Error::Invalid`] with the failure's
    /// message), never a normal end after a failure.
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        match &self.ended {
            None => {}
            Some(Ended::Done) => return Ok(None),
            Some(Ended::Cancelled) => return Err(Error::Cancelled),
            Some(Ended::Failed(message)) => {
                return Err(Error::Invalid(format!("the statement failed: {message}")))
            }
        }
        let result = self.advance().await;
        match &result {
            Ok(Some(_)) => {}
            Ok(None) => self.ended = Some(Ended::Done),
            Err(Error::Cancelled) => self.ended = Some(Ended::Cancelled),
            Err(e) => self.ended = Some(Ended::Failed(e.to_string())),
        }
        result
    }

    async fn advance(&mut self) -> Result<Option<RecordBatch>> {
        let received = tokio::select! {
            // A cancel wins over a batch that is already waiting.
            biased;
            // An `Err` (the connection dropped) is no cancel: the branch
            // is skipped and the statement runs on.
            Ok(()) = self.cancelled.changed() => {
                self.task = None;
                return Err(Error::Cancelled);
            }
            received = self.rx.recv() => received,
        };
        if let Some(batch) = received {
            if self.schema.is_none() {
                self.schema = Some(batch.schema());
            }
            return Ok(Some(batch));
        }
        // Every batch is read: the statement has ended.
        let Some(mut task) = self.task.take() else {
            return Ok(None);
        };
        let schema = (&mut task.0)
            .await
            .map_err(|e| Error::Invalid(format!("the statement's task failed: {e}")))??;
        // The batches' own schema when there were any: it carries the
        // exact Arrow types the executor produced.
        self.schema.get_or_insert(schema);
        Ok(None)
    }

    /// The result's columns: known from the first batch, or once
    /// [`Self::next`] has returned `Ok(None)` for a result with no rows.
    pub fn schema(&self) -> Option<SchemaRef> {
        self.schema.clone()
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

    /// The result as a stream of batches, for code that consumes a
    /// `Stream` of record batches.
    pub fn into_stream(self) -> futures::stream::BoxStream<'static, Result<RecordBatch>> {
        Box::pin(futures::stream::iter(self.batches.into_iter().map(Ok)))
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
    ///
    /// `params` must have one value per placeholder, up to the highest
    /// `$N` the SQL uses; more or fewer is [`Error::Invalid`].
    pub async fn query(&self, params: &[Value]) -> Result<QueryResult> {
        if let Some(expected) = arneb_engine::parameter_count(&self.sql) {
            if params.len() != expected {
                return Err(Error::Invalid(format!(
                    "the statement takes {expected} parameters, {} given",
                    params.len()
                )));
            }
        }
        let literals: Vec<String> = params.iter().map(Value::to_sql_literal).collect();
        let bound = arneb_engine::bind_parameters(&self.sql, &literals);
        self.connection.sql(&bound).await
    }

    /// The statement's SQL, as prepared.
    pub fn sql(&self) -> &str {
        &self.sql
    }
}

/// The columns of a CSV file with a header, inferred from its start.
pub(crate) async fn csv_columns(
    storage: &StorageRegistry,
    uri: &str,
) -> Result<Vec<ColumnInfo>, String> {
    const SAMPLE_BYTES: u64 = 8 * 1024 * 1024;
    let parsed = StorageUri::parse(uri).map_err(|e| e.to_string())?;
    let store = storage.get_store(&parsed).map_err(|e| e.to_string())?;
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
    let format = arrow_csv::reader::Format::default().with_header(true);
    let inferred = arneb_connectors::files::infer_csv_columns(&format, &sample, None)
        .map_err(|e| e.to_string())?
        .schema;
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
