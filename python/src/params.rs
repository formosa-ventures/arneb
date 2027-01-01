//! Statement parameters: the DB-API `qmark` style (`?`) rewritten to the
//! engine's `$1`, `$2`, ..., and Python values turned into
//! [`arneb::Value`]s, which bind as typed SQL literals.

use arneb::Value;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyString, PyType};

use crate::errors;

/// `sql` with each `?` outside string literals, quoted identifiers and
/// comments replaced by `$1`, `$2`, ... in order, and how many there were.
pub(crate) fn qmarks_to_dollars(sql: &str) -> (String, usize) {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len() + 8);
    let mut count = 0;
    let mut i = 0;
    // Copies chars[i..] up to and including the `close` that ends a quoted
    // run; a doubled `close` is an escaped one.
    fn quoted(chars: &[char], mut i: usize, close: char, out: &mut String) -> usize {
        out.push(chars[i]);
        i += 1;
        while i < chars.len() {
            out.push(chars[i]);
            if chars[i] == close {
                if chars.get(i + 1) == Some(&close) {
                    out.push(close);
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i += 1;
        }
        i
    }
    while i < chars.len() {
        match chars[i] {
            '\'' => i = quoted(&chars, i, '\'', &mut out),
            '"' => i = quoted(&chars, i, '"', &mut out),
            '-' if chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && chars[i] != '\n' {
                    out.push(chars[i]);
                    i += 1;
                }
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                out.push_str("/*");
                i += 2;
                while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                    out.push(chars[i]);
                    i += 1;
                }
                if i < chars.len() {
                    out.push_str("*/");
                    i += 2;
                }
            }
            '?' => {
                count += 1;
                out.push('$');
                out.push_str(&count.to_string());
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    (out, count)
}

/// `sql` in the engine's `$N` style and `params` as values. `params` is a
/// sequence (a list or tuple); `sql` uses either `?` (DB-API `qmark`) or
/// `$1`, `$2`, ..., not both.
pub(crate) fn prepare(sql: &str, params: &Bound<'_, PyAny>) -> PyResult<(String, Vec<Value>)> {
    if params.is_instance_of::<PyDict>() {
        return Err(errors::not_supported(
            "named parameters are not supported: pass a list or tuple for the ? (or $1, $2, ...) placeholders",
        ));
    }
    if params.is_instance_of::<PyString>() || params.hasattr("__arrow_c_stream__")? {
        return Err(errors::programming_error(
            "parameters must be a list or tuple of values",
        ));
    }
    let values = params
        .try_iter()
        .map_err(|_| errors::programming_error("parameters must be a list or tuple of values"))?
        .map(|item| to_value(&item?))
        .collect::<PyResult<Vec<Value>>>()?;
    let (rewritten, qmarks) = qmarks_to_dollars(sql);
    if qmarks == 0 {
        return Ok((sql.to_string(), values));
    }
    if arneb_engine::parameter_count(sql).unwrap_or(0) > 0 {
        return Err(errors::programming_error(
            "the statement mixes ? and $N placeholders; use one style",
        ));
    }
    Ok((rewritten, values))
}

fn class<'py>(
    py: Python<'py>,
    cell: &'static PyOnceLock<Py<PyType>>,
    module: &str,
    name: &str,
) -> PyResult<&'py Bound<'py, PyType>> {
    cell.import(py, module, name)
}

/// The value a Python object binds as.
fn to_value(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    static DATETIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static DATE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let py = obj.py();
    if obj.is_none() {
        return Ok(Value::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(obj.extract()?));
    }
    if obj.is_instance_of::<PyInt>() {
        // Beyond BIGINT: an exact DECIMAL, as Trino types such a literal.
        return Ok(match obj.extract::<i64>() {
            Ok(i) => Value::Int(i),
            Err(_) => Value::Decimal(obj.str()?.to_string()),
        });
    }
    if obj.is_instance_of::<PyFloat>() {
        return Ok(Value::Float(obj.extract()?));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(Value::Text(obj.extract()?));
    }
    if obj.is_instance_of::<PyBytes>() || obj.is_instance_of::<PyByteArray>() {
        return Ok(Value::Bytes(obj.extract()?));
    }
    // datetime before date: a datetime is a date.
    if obj.is_instance(class(py, &DATETIME, "datetime", "datetime")?)? {
        if !obj.call_method0("utcoffset")?.is_none() {
            return Err(errors::not_supported(
                "a timezone-aware datetime cannot be bound: TIMESTAMP has no time zone; \
                 convert it (e.g. to UTC) and drop tzinfo",
            ));
        }
        let text: String = obj.call_method1("isoformat", (" ",))?.extract()?;
        return Ok(Value::Timestamp(text));
    }
    if obj.is_instance(class(py, &DATE, "datetime", "date")?)? {
        return Ok(Value::Date(obj.call_method0("isoformat")?.extract()?));
    }
    if obj.is_instance(class(py, &DECIMAL, "decimal", "Decimal")?)? {
        if !obj.call_method0("is_finite")?.extract::<bool>()? {
            return Err(errors::data_error(format!(
                "{} cannot be bound as a DECIMAL",
                obj.str()?
            )));
        }
        // Plain digits, never an exponent (`1E+3`).
        let digits: String = py
            .import("builtins")?
            .getattr("format")?
            .call1((obj, "f"))?
            .extract()?;
        return Ok(Value::Decimal(digits));
    }
    Err(errors::not_supported(format!(
        "cannot bind a parameter of type {}: use None, bool, int, float, str, bytes, \
         decimal.Decimal, datetime.date or datetime.datetime",
        obj.get_type().name()?
    )))
}

/// `sql` with `params` bound into it as typed SQL literals, for a client
/// that sends finished SQL (the remote client). The placeholders are `?`
/// or `$1`, `$2`, ...; their number must match `params`.
#[pyfunction]
pub(crate) fn bind_parameters(sql: &str, params: &Bound<'_, PyAny>) -> PyResult<String> {
    let (sql, values) = prepare(sql, params)?;
    if let Some(expected) = arneb_engine::parameter_count(&sql) {
        if expected != values.len() {
            return Err(errors::programming_error(format!(
                "the statement takes {expected} parameters, {} given",
                values.len()
            )));
        }
    }
    let literals: Vec<String> = values.iter().map(Value::to_sql_literal).collect();
    Ok(arneb_engine::bind_parameters(&sql, &literals))
}
