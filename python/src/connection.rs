//! The native connection: an `arneb::Connection` whose calls run with the
//! GIL released. `arneb.Connection` (Python) wraps it with the DB-API and
//! the `register` conveniences.

use std::sync::Mutex;

use arneb::OpenOptions;
use pyo3::prelude::*;

use crate::result::QueryResult;
use crate::{arrow_capsule, errors, params, run};

/// A connection to an in-process engine with its own tables.
#[pyclass(module = "arneb._arneb", name = "NativeConnection", frozen)]
pub(crate) struct Connection {
    /// `None` once closed.
    inner: Mutex<Option<arneb::Connection>>,
}

impl Connection {
    fn get(&self) -> PyResult<arneb::Connection> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| errors::interface_error("the connection is closed"))
    }
}

#[pymethods]
impl Connection {
    #[new]
    #[pyo3(signature = (memory_limit = None, file_roots = None, read_only = false, database = None))]
    fn new(
        memory_limit: Option<usize>,
        file_roots: Option<Vec<String>>,
        read_only: bool,
        database: Option<std::path::PathBuf>,
    ) -> PyResult<Self> {
        let mut options = OpenOptions::default().with_read_only(read_only);
        if let Some(bytes) = memory_limit {
            options = options.with_memory_limit(bytes);
        }
        if let Some(roots) = file_roots {
            options = options.with_file_roots(roots);
        }
        let conn = match database {
            Some(path) => arneb::Connection::open_with(path, options),
            None => arneb::Connection::open_in_memory_with(options),
        }
        .map_err(errors::from_arneb)?;
        Ok(Self {
            inner: Mutex::new(Some(conn)),
        })
    }

    /// Runs one statement and returns its whole result. `params` (a list or
    /// tuple) binds the `?` (or `$1`, `$2`, ...) placeholders as typed
    /// literals. The GIL is released while it runs; Ctrl-C stops it.
    #[pyo3(signature = (sql, params = None))]
    fn sql(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<Bound<'_, PyAny>>,
    ) -> PyResult<QueryResult> {
        let conn = self.get()?;
        let result = match params {
            None => {
                let sql = sql.to_string();
                run(py, async move { conn.sql(&sql).await })?
            }
            Some(params) => {
                let (sql, values) = params::prepare(sql, &params)?;
                let statement = conn.prepare(&sql);
                run(py, async move { statement.query(&values).await })?
            }
        }
        .map_err(errors::from_arneb)?;
        let schema = result.schema();
        Ok(QueryResult::new(schema, result.into_batches(), false))
    }

    /// Registers the Arrow data of `data` (any object with
    /// `__arrow_c_stream__`) as the in-memory table `name`, replacing an
    /// in-memory table of that name.
    fn register_arrow(&self, py: Python<'_>, name: &str, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let conn = self.get()?;
        let (schema, batches) = arrow_capsule::import(data)?;
        let (schema, batches) = arrow_capsule::normalize(schema, batches)?;
        let name = name.to_string();
        run(py, async move {
            conn.register_batches_with_schema(&name, schema, batches)
                .await
        })?
        .map_err(errors::from_arneb)
    }

    /// Registers the Parquet file at `path` as the table `name`.
    fn register_parquet(&self, py: Python<'_>, name: &str, path: &str) -> PyResult<()> {
        let conn = self.get()?;
        let (name, path) = (name.to_string(), path.to_string());
        run(py, async move { conn.register_parquet(&name, &path).await })?
            .map_err(errors::from_arneb)
    }

    /// Registers the CSV file (with a header) at `path` as the table `name`.
    fn register_csv(&self, py: Python<'_>, name: &str, path: &str) -> PyResult<()> {
        let conn = self.get()?;
        let (name, path) = (name.to_string(), path.to_string());
        run(py, async move { conn.register_csv(&name, &path).await })?.map_err(errors::from_arneb)
    }

    /// The registered tables' names, sorted.
    fn tables(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let conn = self.get()?;
        run(py, async move { conn.tables().await })
    }

    /// Stops every statement running on this connection; each raises
    /// `OperationalError`. Safe to call from another thread.
    fn interrupt(&self) -> PyResult<()> {
        self.get()?.cancel();
        Ok(())
    }

    /// Drops the connection's tables. Statements already running finish.
    fn close(&self) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).take();
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    }
}
