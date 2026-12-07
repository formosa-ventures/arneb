//! The DB-API exceptions, raised from Rust. They are defined in Python
//! (`arneb/exceptions.py`), which also maps a SQLSTATE to its class, so the
//! embedded and remote paths raise the same classes.

use pyo3::prelude::*;

/// SQLSTATE of a statement stopped by `cancel()` (PostgreSQL's
/// `query_canceled`).
const CANCELLED: &str = "57014";

/// An exception of class `class` (a name in `arneb.exceptions`) with
/// `message` and `sqlstate`.
fn make(class: &str, message: String, sqlstate: Option<&str>) -> PyErr {
    Python::attach(|py| {
        let built = (|| -> PyResult<PyErr> {
            let module = py.import("arneb.exceptions")?;
            let exc = module.getattr(class)?.call1((message.as_str(),))?;
            exc.setattr("sqlstate", sqlstate)?;
            Ok(PyErr::from_value(exc))
        })();
        built.unwrap_or_else(|e| e)
    })
}

/// The exception for an error with this SQLSTATE: the class is chosen by
/// `arneb.exceptions._class_for_sqlstate`.
fn from_sqlstate(message: String, sqlstate: &str) -> PyErr {
    Python::attach(|py| {
        let built = (|| -> PyResult<PyErr> {
            let module = py.import("arneb.exceptions")?;
            let class = module.getattr("_class_for_sqlstate")?.call1((sqlstate,))?;
            let exc = class.call1((message.as_str(),))?;
            exc.setattr("sqlstate", sqlstate)?;
            Ok(PyErr::from_value(exc))
        })();
        built.unwrap_or_else(|e| e)
    })
}

/// The Python exception for an error of the embedding crate.
pub(crate) fn from_arneb(err: arneb::Error) -> PyErr {
    match err {
        arneb::Error::Query(query) => from_sqlstate(query.message(), query.sqlstate()),
        arneb::Error::Cancelled => make(
            "OperationalError",
            "the statement was cancelled".to_string(),
            Some(CANCELLED),
        ),
        arneb::Error::Invalid(message) => programming_error(message),
        other => make("DatabaseError", other.to_string(), None),
    }
}

pub(crate) fn programming_error(message: impl Into<String>) -> PyErr {
    make("ProgrammingError", message.into(), None)
}

pub(crate) fn not_supported(message: impl Into<String>) -> PyErr {
    make("NotSupportedError", message.into(), None)
}

pub(crate) fn interface_error(message: impl Into<String>) -> PyErr {
    make("InterfaceError", message.into(), None)
}

pub(crate) fn internal_error(message: impl Into<String>) -> PyErr {
    make("InternalError", message.into(), Some("XX000"))
}

pub(crate) fn data_error(message: impl Into<String>) -> PyErr {
    make("DataError", message.into(), None)
}
