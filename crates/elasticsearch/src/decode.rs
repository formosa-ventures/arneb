//! Search hits → Arrow.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, ListArray, RecordBatch, RecordBatchOptions, StringArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::kernels::cast_utils::string_to_timestamp_nanos;
use arrow::datatypes::{DataType, SchemaRef};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::client::error_text;
use crate::mapping::{Column, Kind, Read};

/// One page of a scroll.
#[derive(Debug, Deserialize)]
pub(crate) struct Page {
    #[serde(rename = "_scroll_id")]
    pub(crate) scroll_id: Option<String>,
    #[serde(default)]
    timed_out: bool,
    #[serde(rename = "_shards")]
    pub(crate) shards: Shards,
    /// A search that finds nothing and does not count leaves this out.
    #[serde(default)]
    pub(crate) hits: Hits,
    /// What a sorted search asked for besides its rows.
    #[serde(default)]
    pub(crate) aggregations: Map<String, Value>,
}

/// How many shards answered.
#[derive(Debug, Deserialize)]
pub(crate) struct Shards {
    failed: u64,
    #[serde(default)]
    failures: Vec<Value>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct Hits {
    /// Absent when the search did not ask to count.
    #[serde(default)]
    pub(crate) total: Total,
    /// Absent from a page without hits.
    #[serde(default)]
    pub(crate) hits: Vec<Hit>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct Total {
    pub(crate) value: u64,
    pub(crate) relation: String,
}

/// One document.
#[derive(Debug, Deserialize)]
pub(crate) struct Hit {
    #[serde(rename = "_id")]
    id: String,
    #[serde(default)]
    fields: HashMap<String, Vec<Value>>,
    #[serde(rename = "_source")]
    source: Option<Value>,
    /// The sort keys, if the search had any.
    #[serde(default)]
    pub(crate) sort: Vec<Value>,
}

impl Shards {
    /// A server answers with what the other shards have.
    pub(crate) fn check(&self) -> Result<(), String> {
        if self.failed == 0 {
            return Ok(());
        }
        let reason = self
            .failures
            .first()
            .and_then(|failure| error_text(failure.get("reason")?))
            .unwrap_or_else(|| "no reason given".into());
        Err(format!("{} shards failed: {reason}", self.failed))
    }
}

impl Page {
    /// Refuses a page that does not hold everything it should.
    pub(crate) fn check(&self) -> Result<(), String> {
        self.check_shards()?;
        if self.hits.total.relation != "eq" {
            return Err("the server did not count the documents".into());
        }
        Ok(())
    }

    /// Refuses a page some of the shards had no part in.
    pub(crate) fn check_shards(&self) -> Result<(), String> {
        self.shards.check()?;
        if self.timed_out {
            return Err("the search timed out on the server".into());
        }
        Ok(())
    }
}

/// The hits as one batch of `columns`, whose Arrow types are in `schema`.
pub(crate) fn batch(
    hits: &[Hit],
    columns: &[&Column],
    schema: &SchemaRef,
) -> Result<RecordBatch, String> {
    let arrays = columns
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            build(hits, column, field.data_type())
                .map_err(|e| format!("field '{}': {e}", column.path))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new_with_options(
        schema.clone(),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(hits.len())),
    )
    .map_err(|e| e.to_string())
}

/// `rows` rows without columns.
pub(crate) fn empty_rows(schema: &SchemaRef, rows: usize) -> Result<RecordBatch, String> {
    RecordBatch::try_new_with_options(
        schema.clone(),
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(|e| e.to_string())
}

fn build(hits: &[Hit], column: &Column, data_type: &DataType) -> Result<ArrayRef, String> {
    if column.kind == Kind::Id {
        return Ok(Arc::new(StringArray::from_iter_values(
            hits.iter().map(|hit| &hit.id),
        )));
    }
    if let (Read::Constant(value), false) = (&column.read, column.array) {
        return Ok(Arc::new(StringArray::from_iter_values(
            hits.iter().map(|_| value),
        )));
    }
    let constant = match &column.read {
        Read::Constant(value) => Some(Value::from(value.as_str())),
        _ => None,
    };
    let mut values: Vec<Option<&Value>> = Vec::with_capacity(hits.len());
    let mut lengths = Vec::with_capacity(hits.len());
    let mut of_hit = Vec::new();
    for hit in hits {
        of_hit.clear();
        match (&column.read, &constant) {
            (_, Some(value)) => of_hit.push(value),
            (Read::Source, _) => {
                if let Some(source) = &hit.source {
                    collect(source, &column.path, &mut of_hit);
                }
            }
            _ => of_hit.extend(hit.fields.get(&column.path).into_iter().flatten()),
        }
        of_hit.retain(|v| !v.is_null());
        if column.array {
            lengths.push(of_hit.len());
            values.extend(of_hit.iter().copied().map(Some));
        } else if of_hit.len() > 1 {
            return Err(format!(
                "document '{}' has {} values. To read this field as an array, declare it in the \
                 index mapping's _meta.trino with \"isArray\": true",
                hit.id,
                of_hit.len()
            ));
        } else {
            values.push(of_hit.first().copied());
        }
    }
    if !column.array {
        return flat(column.kind, &values);
    }
    let DataType::List(item) = data_type else {
        return Err(format!("an array column of type {data_type}"));
    };
    ListArray::try_new(
        item.clone(),
        OffsetBuffer::from_lengths(lengths.iter().copied()),
        flat(column.kind, &values)?,
        // The answer does not tell an empty array from a missing one.
        Some(NullBuffer::from_iter(lengths.iter().map(|n| *n > 0))),
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(|e| e.to_string())
}

/// The values at a dotted `path` of a document. `{"a": {"b": 1}}`,
/// `{"a.b": 1}` and `{"a": [{"b": 1}]}` all have one at `a.b`.
fn collect<'a>(at: &'a Value, path: &str, out: &mut Vec<&'a Value>) {
    match at {
        Value::Array(items) => {
            for item in items {
                collect(item, path, out);
            }
        }
        Value::Object(map) => {
            if let Some(value) = map.get(path) {
                leaves(value, out);
            }
            for (i, _) in path.match_indices('.') {
                if let Some(inner) = map.get(&path[..i]) {
                    collect(inner, &path[i + 1..], out);
                }
            }
        }
        _ => {}
    }
}

fn leaves<'a>(value: &'a Value, out: &mut Vec<&'a Value>) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| leaves(item, out)),
        other => out.push(other),
    }
}

/// An array of single values.
pub(crate) fn flat(kind: Kind, values: &[Option<&Value>]) -> Result<ArrayRef, String> {
    macro_rules! array {
        ($array:ty, $read:expr) => {
            Arc::new(
                values
                    .iter()
                    .map(|v| v.map(|v| $read(v).ok_or_else(|| unexpected(v))).transpose())
                    .collect::<Result<$array, String>>()?,
            )
        };
    }
    fn int<T: TryFrom<i64>>(v: &Value) -> Option<T> {
        T::try_from(v.as_i64()?).ok()
    }
    Ok(match kind {
        Kind::Bool => array!(BooleanArray, |v: &Value| v.as_bool().or_else(|| {
            match v.as_str()? {
                "true" => Some(true),
                "false" | "" => Some(false),
                _ => None,
            }
        })),
        Kind::Byte => array!(Int8Array, int::<i8>),
        Kind::Short => array!(Int16Array, int::<i16>),
        Kind::Int => array!(Int32Array, int::<i32>),
        Kind::Long => array!(Int64Array, int::<i64>),
        Kind::UnsignedLong => Arc::new(
            values
                .iter()
                .map(|v| {
                    v.map(|v| v.as_u64().map(i128::from).ok_or_else(|| unexpected(v)))
                        .transpose()
                })
                .collect::<Result<Decimal128Array, String>>()?
                .with_precision_and_scale(20, 0)
                .map_err(|e| e.to_string())?,
        ),
        Kind::Float => array!(Float32Array, |v: &Value| v.as_f64().map(|v| v as f32)),
        Kind::Double => array!(Float64Array, Value::as_f64),
        Kind::Id | Kind::Keyword | Kind::Text | Kind::Ip => array!(StringArray, string),
        Kind::Date => array!(TimestampMicrosecondArray, |v: &Value| {
            let millis: i64 = v.as_str()?.parse().ok()?;
            millis.checked_mul(1000)
        }),
        Kind::DateNanos => array!(TimestampNanosecondArray, |v: &Value| {
            string_to_timestamp_nanos(v.as_str()?).ok()
        }),
    })
}

/// A string field also takes numbers and booleans.
fn string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn unexpected(value: &Value) -> String {
    let mut text = value.to_string();
    if let Some((end, _)) = text.char_indices().nth(100) {
        text.truncate(end);
        text.push_str("...");
    }
    format!("cannot read {text}")
}

#[cfg(test)]
mod tests {
    use arneb_execution::column_info_to_arrow_schema;
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use serde_json::json;

    use super::*;

    fn column(path: &str, kind: Kind) -> Column {
        Column {
            name: path.into(),
            path: path.into(),
            kind,
            array: false,
            read: Read::Fields,
            search: None,
        }
    }

    fn read(column: Column, hits: Value) -> Result<Vec<String>, String> {
        let hits: Vec<Hit> = serde_json::from_value(hits).unwrap();
        let schema = column_info_to_arrow_schema(&[column.info()]);
        let batch = batch(&hits, &[&column], &schema)?;
        let options = FormatOptions::default().with_null("NULL");
        let shown = ArrayFormatter::try_new(batch.column(0), &options).unwrap();
        Ok((0..batch.num_rows())
            .map(|row| shown.value(row).to_string())
            .collect())
    }

    fn values(kind: Kind, values: &[Value]) -> Result<Vec<String>, String> {
        let hits = values
            .iter()
            .map(|v| json!({"_id": "1", "fields": {"f": [v]}}))
            .collect();
        read(column("f", kind), Value::Array(hits))
    }

    #[test]
    fn every_kind_is_read() {
        for (kind, sent, shown) in [
            (Kind::Bool, json!(true), "true"),
            (Kind::Byte, json!(-128), "-128"),
            (Kind::Short, json!(300), "300"),
            (Kind::Int, json!(70000), "70000"),
            (Kind::Long, json!(i64::MIN), "-9223372036854775808"),
            (Kind::UnsignedLong, json!(u64::MAX), "18446744073709551615"),
            (Kind::Float, json!(1.1), "1.1"),
            (Kind::Double, json!(0.1), "0.1"),
            (Kind::Double, json!(3), "3.0"),
            (Kind::Keyword, json!("a"), "a"),
            (Kind::Ip, json!("::1"), "::1"),
            (Kind::Date, json!("-1500"), "1969-12-31T23:59:58.500"),
            (
                Kind::DateNanos,
                json!("2026-01-02T03:04:05.123456789Z"),
                "2026-01-02T03:04:05.123456789",
            ),
            (Kind::Text, Value::Null, "NULL"),
        ] {
            assert_eq!(values(kind, &[sent]).unwrap(), [shown], "{kind:?}");
        }
    }

    #[test]
    fn values_that_do_not_fit_are_errors() {
        for (kind, sent) in [
            (Kind::Int, json!(1i64 << 40)),
            (Kind::Long, json!(1.5)),
            (Kind::Long, json!("x")),
            (Kind::Date, json!("2026-01-02")),
            (Kind::Keyword, json!({"a": 1})),
        ] {
            let e = values(kind, &[sent]).unwrap_err();
            assert!(e.starts_with("field 'f': cannot read"), "{e}");
        }
    }

    #[test]
    fn several_values_need_an_array_column() {
        let hits = json!([
            {"_id": "a", "fields": {"f": [1]}},
            {"_id": "b", "fields": {"f": [1, 2]}},
            {"_id": "c"},
        ]);
        let mut column = column("f", Kind::Long);
        let e = read(column.clone(), hits.clone()).unwrap_err();
        assert!(
            e.contains("'b' has 2 values") && e.contains("isArray"),
            "{e}"
        );
        column.array = true;
        assert_eq!(read(column, hits).unwrap(), ["[1]", "[1, 2]", "NULL"]);
    }

    #[test]
    fn documents_are_searched_for_dotted_names() {
        let hits = json!([
            {"_id": "1", "_source": {"a": {"b": {"c": "x"}}}},
            {"_id": "2", "_source": {"a.b": {"c": "x"}}},
            {"_id": "3", "_source": {"a": [{"b.c": ["x"]}]}},
            {"_id": "4", "_source": {"a": {"b": {"c": null}}}},
            {"_id": "5", "_source": {"a": {"b": {"c": 12}}}},
            {"_id": "6"},
        ]);
        let mut column = column("a.b.c", Kind::Keyword);
        column.read = Read::Source;
        assert_eq!(
            read(column, hits).unwrap(),
            ["x", "x", "x", "NULL", "12", "NULL"]
        );
    }

    #[test]
    fn pages_that_miss_documents_are_refused() {
        let page = |timed_out: bool, failed: u64, relation: &str| -> Result<(), String> {
            serde_json::from_value::<Page>(json!({
                "_scroll_id": "s", "timed_out": timed_out,
                "_shards": {"failed": failed, "failures": [
                    {"shard": 0, "reason": {"type": "circuit_breaking_exception", "reason": "too large"}}
                ]},
                "hits": {"total": {"value": 1, "relation": relation}},
            }))
            .unwrap()
            .check()
        };
        assert_eq!(page(false, 0, "eq"), Ok(()));
        assert_eq!(
            page(false, 2, "eq").unwrap_err(),
            "2 shards failed: circuit_breaking_exception: too large"
        );
        assert!(page(true, 0, "eq").unwrap_err().contains("timed out"));
        assert!(page(false, 0, "gte").is_err());
    }
}
