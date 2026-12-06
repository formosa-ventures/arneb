//! Remote results: the rows a server's `/api/v2` returns as Trino-encoded
//! JSON, read into Arrow so a remote result is the same `arneb.Result` as
//! an embedded one. The HTTP calls themselves are in Python
//! (`arneb/_remote.py`).

use std::sync::Arc;

use arrow::array::{make_array, ArrayRef, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow_json::{ReaderBuilder, StructMode};
use pyo3::prelude::*;
use serde_json::Value;

use crate::result::QueryResult;
use crate::{errors, types};

/// A `Result` from a remote statement: `columns` is its `[(name, type)]`
/// as `/api/v2` reports them, `rows_json` its rows (a JSON array of
/// arrays, Trino-encoded), `truncated` whether the server dropped rows or cut values.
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
    // A list, map or row value longer than the server's `max_cell_bytes`
    // comes back cut, as text: it cannot be read as its type.
    for (i, field) in schema.fields().iter().enumerate() {
        let nested = matches!(
            field.data_type(),
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(..)
                | DataType::Map(..)
                | DataType::Struct(_)
        );
        if nested
            && rows
                .iter()
                .any(|r| matches!(r.get(i), Some(Value::String(_))))
        {
            return Err(errors::data_error(format!(
                "a value of column {:?} is longer than the server's max_cell_bytes \
                 and was cut to text, so it cannot be read as {}; raise the server's \
                 [agent_api] max_cell_bytes, select a smaller value, or query with \
                 arneb.connect()",
                field.name(),
                columns[i].1,
            )));
        }
    }
    if rows.is_empty() {
        return Ok(QueryResult::new(schema, Vec::new(), truncated));
    }
    // The rows are read with each zoned column labelled `+00:00` (this
    // build of Arrow parses offsets, not zone names), then labelled `UTC`
    // again, as an embedded result is.
    let read_schema = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                DataType::Timestamp(unit, Some(_)) => f
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(*unit, Some("+00:00".into()))),
                _ => f.as_ref().clone(),
            })
            .collect::<Vec<_>>(),
    ));
    let mut decoder = ReaderBuilder::new(read_schema)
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
    let batch = batch
        .map(|batch| relabel(&schema, batch))
        .transpose()
        .map_err(|e| errors::interface_error(format!("cannot read the server's rows: {e}")))?;
    Ok(QueryResult::new(
        schema,
        batch.into_iter().collect(),
        truncated,
    ))
}

/// `batch` with `schema`'s types: only the time zone labels differ.
fn relabel(schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                return Ok(Arc::clone(column));
            }
            let data = column
                .to_data()
                .into_builder()
                .data_type(field.data_type().clone())
                .build()?;
            Ok(make_array(data))
        })
        .collect::<Result<Vec<ArrayRef>, ArrowError>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns)
}
