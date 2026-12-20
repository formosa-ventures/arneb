//! A synchronous API (`blocking` feature): the same calls as
//! [`crate::Connection`], each run to completion on a private runtime.
//!
//! ```no_run
//! # fn demo() -> arneb::Result<()> {
//! let conn = arneb::blocking::Connection::open_in_memory()?;
//! conn.register_csv("sales", "sales.csv")?;
//! let result = conn.sql("SELECT city, sum(amount) FROM sales GROUP BY city")?;
//! println!("{} rows", result.num_rows());
//! # Ok(())
//! # }
//! ```
//!
//! Don't call it from inside an async runtime: use [`crate::Connection`]
//! there.

use std::sync::Arc;

use crate::{OpenOptions, QueryResult, RecordBatch, Result, Value};

/// A [`crate::Connection`] whose calls block until they finish.
///
/// Cheap to clone; clones share the tables and the runtime. Call
/// [`Connection::cancel`] from another thread to stop a running statement.
#[derive(Clone)]
pub struct Connection {
    inner: crate::Connection,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("blocking::Connection")
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// See [`crate::Connection::open_in_memory`]. Starts a runtime with one
    /// thread per core for query execution.
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with(OpenOptions::default())
    }

    /// See [`crate::Connection::open_in_memory_with`].
    pub fn open_in_memory_with(options: OpenOptions) -> Result<Self> {
        let runtime = runtime()?;
        Ok(Self {
            inner: crate::Connection::open_in_memory_with(options)?,
            runtime: Arc::new(runtime),
        })
    }

    /// See [`crate::Connection::open`].
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self> {
        Self::open_with(path, OpenOptions::default())
    }

    /// See [`crate::Connection::open_with`].
    pub fn open_with(path: impl AsRef<std::path::Path>, options: OpenOptions) -> Result<Self> {
        let runtime = runtime()?;
        Ok(Self {
            inner: crate::Connection::open_with(path, options)?,
            runtime: Arc::new(runtime),
        })
    }

    /// The async connection underneath, sharing the same tables.
    pub fn as_async(&self) -> &crate::Connection {
        &self.inner
    }

    /// See [`crate::Connection::sql`].
    pub fn sql(&self, sql: &str) -> Result<QueryResult> {
        self.runtime.block_on(self.inner.sql(sql))
    }

    /// See [`crate::Connection::prepare`].
    pub fn prepare(&self, sql: &str) -> Statement {
        Statement {
            inner: self.inner.prepare(sql),
            runtime: Arc::clone(&self.runtime),
        }
    }

    /// See [`crate::Connection::cancel`].
    pub fn cancel(&self) {
        self.inner.cancel();
    }

    /// See [`crate::Connection::tables`].
    pub fn tables(&self) -> Vec<String> {
        self.runtime.block_on(self.inner.tables())
    }

    /// See [`crate::Connection::table_schema`].
    pub fn table_schema(&self, name: &str) -> Result<arrow::datatypes::SchemaRef> {
        self.runtime.block_on(self.inner.table_schema(name))
    }

    /// See [`crate::Connection::register_batches`].
    pub fn register_batches(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        self.runtime
            .block_on(self.inner.register_batches(name, batches))
    }

    /// See [`crate::Connection::register_batches_with_schema`].
    pub fn register_batches_with_schema(
        &self,
        name: &str,
        schema: arrow::datatypes::SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<()> {
        self.runtime.block_on(
            self.inner
                .register_batches_with_schema(name, schema, batches),
        )
    }

    /// See [`crate::Connection::register_parquet`].
    pub fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.runtime
            .block_on(self.inner.register_parquet(name, path))
    }

    /// See [`crate::Connection::register_csv`].
    pub fn register_csv(&self, name: &str, path: &str) -> Result<()> {
        self.runtime.block_on(self.inner.register_csv(name, path))
    }
}

/// A [`crate::Statement`] whose queries block until they finish.
#[derive(Debug, Clone)]
pub struct Statement {
    inner: crate::Statement,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl Statement {
    /// See [`crate::Statement::query`].
    pub fn query(&self, params: &[Value]) -> Result<QueryResult> {
        self.runtime.block_on(self.inner.query(params))
    }
}

/// The private runtime of a blocking connection: one thread per core.
fn runtime() -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("arneb-embedded")
        .enable_all()
        .build()
        .map_err(|e| crate::Error::Invalid(format!("cannot start a runtime: {e}")))
}
