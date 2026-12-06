//! `arneb._arneb`: the native half of the `arneb` Python package.
//!
//! It wraps the `arneb` embedding crate: a [`connection::Connection`] runs
//! statements on the embedded engine and returns a [`result::QueryResult`],
//! which hands its Arrow batches to Python zero-copy through the Arrow
//! PyCapsule interface, or row by row as Python values. Every statement runs
//! with the GIL released, and Ctrl-C stops it. The pure-Python half
//! (`python/arneb`) adds the DB-API cursor, the exceptions and the remote
//! client.

use std::future::Future;
use std::sync::OnceLock;
use std::time::Duration;

use pyo3::prelude::*;

mod arrow_capsule;
mod connection;
mod errors;
mod params;
mod remote;
mod result;
mod to_python;
mod types;

/// One runtime for every connection in the process: a statement runs as a
/// task on it while the calling thread waits with the GIL released.
fn runtime() -> PyResult<&'static tokio::runtime::Runtime> {
    static RUNTIME: OnceLock<std::io::Result<tokio::runtime::Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .thread_name("arneb-python")
                .enable_all()
                .build()
        })
        .as_ref()
        .map_err(|e| errors::interface_error(format!("cannot start the engine's runtime: {e}")))
}

/// How often a waiting statement looks for a pending Ctrl-C.
const SIGNAL_POLL: Duration = Duration::from_millis(50);

/// Runs `work` on the runtime and waits for it with the GIL released, so
/// other Python threads run meanwhile. A signal (Ctrl-C) while it waits
/// stops the work (its task is aborted, which drops the statement and stops
/// it at its next await point) and raises the signal's exception
/// (`KeyboardInterrupt`).
pub(crate) fn run<T, F>(py: Python<'_>, work: F) -> PyResult<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let runtime = runtime()?;
    let mut task = runtime.spawn(work);
    loop {
        let waited = py.detach(|| {
            runtime.block_on(async { tokio::time::timeout(SIGNAL_POLL, &mut task).await })
        });
        match waited {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(e)) => {
                return Err(errors::internal_error(format!(
                    "the statement's task failed: {e}"
                )))
            }
            Err(_still_running) => {
                if let Err(signal) = py.check_signals() {
                    task.abort();
                    return Err(signal);
                }
            }
        }
    }
}

#[pymodule]
fn _arneb(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<connection::Connection>()?;
    m.add_class::<result::QueryResult>()?;
    m.add_function(wrap_pyfunction!(params::bind_parameters, m)?)?;
    m.add_function(wrap_pyfunction!(remote::result_from_trino_json, m)?)?;
    Ok(())
}
