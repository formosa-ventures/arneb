//! Remote results: the rows a server's `/api/v2` returns as Trino-encoded
//! JSON, read into Arrow so a remote result is the same `arneb.Result` as
//! an embedded one. The HTTP calls themselves are in Python
//! (`arneb/_remote.py`).

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use arrow_json::{ReaderBuilder, StructMode};
use pyo3::prelude::*;
use serde_json::Value;

use crate::result::QueryResult;
use crate::{errors, types};

/// A `Result` from a remote statement: `columns` is its `[(name, type)]`
/// as `/api/v2` reports them, `rows_json` its rows (a JSON array of
/// arrays, Trino-encoded), `truncated` whether the server dropped rows.
#[pyfunction]
#[pyo3(signature = (columns, rows_json, truncated = false))]
pub(crate) fn result_from_trino_json(
    columns: Vec<(String, String)>,
    rows_json: &str,
    truncated: bool,
) -> PyResult<QueryResult> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, ty)| Field::new(name, types::from_trino(ty), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let mut rows: Vec<Value> = serde_json::from_str(rows_json)
        .map_err(|e| errors::interface_error(format!("the server sent malformed rows: {e}")))?;
    // `timestamp(p) with time zone` reads `... UTC`: Arrow wants an offset.
    let zoned: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| matches!(f.data_type(), DataType::Timestamp(_, Some(_))))
        .map(|(i, _)| i)
        .collect();
    if !zoned.is_empty() {
        for row in &mut rows {
            for &i in &zoned {
                if let Some(Value::String(s)) = row.get_mut(i) {
                    if let Some(at) = s.strip_suffix(" UTC") {
                        *s = format!("{at}+00:00");
                    }
                }
            }
        }
    }
    if rows.is_empty() {
        return Ok(QueryResult::new(schema, Vec::new(), truncated));
    }
    let mut decoder = ReaderBuilder::new(Arc::clone(&schema))
        .with_struct_mode(StructMode::ListOnly)
        .with_coerce_primitive(true)
        .build_decoder()
        .map_err(|e| errors::interface_error(e.to_string()))?;
    decoder
        .serialize(&rows)
        .map_err(|e| errors::interface_error(format!("cannot read the server's rows: {e}")))?;
    let batch = decoder
        .flush()
        .map_err(|e| errors::interface_error(format!("cannot read the server's rows: {e}")))?;
    Ok(QueryResult::new(
        schema,
        batch.into_iter().collect(),
        truncated,
    ))
}
