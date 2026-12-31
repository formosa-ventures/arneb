//! `CAST(value AS JSON)` of an array, map or struct, planned as
//! `__to_json(value, type)`.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use arrow::datatypes::{DataType as ArrowDataType, Float32Type, Float64Type};

use super::args::{check_arity, constant_str, invalid, utf8};
use super::json_text::write_double;
use super::ScalarFunction;
use crate::expression::cast_array;

pub(crate) fn to_json() -> Arc<dyn ScalarFunction> {
    Arc::new(ToJson)
}

/// `__to_json(value, type)`: the JSON text Trino's cast gives. A struct is an
/// object, and a map one with its keys sorted. `type` is the
/// [`DataType`] of the value as JSON: in Arrow a JSON value is a string, and
/// here it must not be quoted.
#[derive(Debug)]
struct ToJson;

impl ScalarFunction for ToJson {
    fn name(&self) -> &str {
        "__TO_JSON"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Json)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__to_json", args, 2, 2)?;
        let types = utf8(&args[1], "__to_json")?;
        let mut out = StringBuilder::new();
        if types.is_empty() {
            return Ok(Arc::new(out.finish()));
        }
        let data_type: DataType = constant_str(&types)
            .and_then(|text| serde_json::from_str(text).ok())
            .ok_or_else(|| invalid("__to_json needs the type of the value"))?;
        let writer = Writer::new(&args[0], &data_type)?;
        let mut text = String::new();
        for row in 0..args[0].len() {
            if writer.is_null(row) {
                out.append_null();
                continue;
            }
            text.clear();
            writer.write(row, &mut text);
            out.append_value(&text);
        }
        Ok(Arc::new(out.finish()))
    }
}

/// An array with the text of its scalar values.
struct Writer {
    /// The array itself, for its NULLs and offsets.
    array: ArrayRef,
    kind: Kind,
}

enum Kind {
    /// The text of each value, and whether it is a JSON string.
    Scalar(StringArray, bool),
    List(Box<Writer>),
    Struct(Vec<(String, Writer)>),
    Map(StringArray, Box<Writer>),
}

fn quoted(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

impl Writer {
    fn new(array: &ArrayRef, data_type: &DataType) -> Result<Self, ExecutionError> {
        let mismatch = || {
            invalid(format!(
                "cannot write {} as the JSON of {data_type}",
                array.data_type()
            ))
        };
        let kind = match data_type {
            DataType::List(element) => {
                let list = array.as_list_opt::<i32>().ok_or_else(mismatch)?;
                Kind::List(Box::new(Writer::new(list.values(), element)?))
            }
            DataType::Struct(fields) => {
                let row = array.as_struct_opt().ok_or_else(mismatch)?;
                let columns = fields.iter().zip(row.columns());
                Kind::Struct(
                    columns
                        .map(|((name, t), column)| Ok((quoted(name), Writer::new(column, t)?)))
                        .collect::<Result<_, ExecutionError>>()?,
                )
            }
            DataType::Map(key, value) => {
                let map = array.as_map_opt().ok_or_else(mismatch)?;
                let (keys, _) = scalar_text(map.keys(), key)?;
                Kind::Map(keys, Box::new(Writer::new(map.values(), value)?))
            }
            _ => {
                let (text, is_string) = scalar_text(array, data_type)?;
                Kind::Scalar(text, is_string)
            }
        };
        Ok(Self {
            array: array.clone(),
            kind,
        })
    }

    fn is_null(&self, row: usize) -> bool {
        self.array.is_null(row) || self.array.data_type() == &ArrowDataType::Null
    }

    fn write(&self, row: usize, out: &mut String) {
        if self.is_null(row) {
            out.push_str("null");
            return;
        }
        match &self.kind {
            Kind::Scalar(text, true) => out.push_str(&quoted(text.value(row))),
            // NaN and the infinities are strings: JSON has no such numbers.
            Kind::Scalar(text, false) => match text.value(row) {
                text @ ("NaN" | "Infinity" | "-Infinity") => out.push_str(&quoted(text)),
                text => out.push_str(text),
            },
            Kind::List(elements) => {
                let offsets = self.array.as_list::<i32>().value_offsets();
                let range = offsets[row] as usize..offsets[row + 1] as usize;
                write_joined(('[', ']'), range, out, |i, out| elements.write(i, out));
            }
            Kind::Struct(fields) => {
                write_joined(('{', '}'), fields, out, |(name, column), out| {
                    out.push_str(name);
                    out.push(':');
                    column.write(row, out);
                });
            }
            Kind::Map(keys, values) => {
                let offsets = self.array.as_map().value_offsets();
                let mut entries: Vec<usize> =
                    (offsets[row] as usize..offsets[row + 1] as usize).collect();
                entries.sort_by_key(|&i| keys.value(i));
                write_joined(('{', '}'), entries, out, |i, out| {
                    out.push_str(&quoted(keys.value(i)));
                    out.push(':');
                    values.write(i, out);
                });
            }
        }
    }
}

/// `items` with commas between them and `brackets` around them.
fn write_joined<T>(
    brackets: (char, char),
    items: impl IntoIterator<Item = T>,
    out: &mut String,
    mut write: impl FnMut(T, &mut String),
) {
    out.push(brackets.0);
    for (i, item) in items.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        write(item, out);
    }
    out.push(brackets.1);
}

/// The text of scalar values, and whether JSON has them as strings.
fn scalar_text(
    array: &ArrayRef,
    data_type: &DataType,
) -> Result<(StringArray, bool), ExecutionError> {
    fn floats<T>(value: T) -> String
    where
        T: Copy + Into<f64> + std::fmt::Debug + std::fmt::LowerExp,
    {
        let double: f64 = value.into();
        if double.is_nan() {
            return "NaN".to_string();
        }
        if double.is_infinite() {
            return if double > 0.0 {
                "Infinity"
            } else {
                "-Infinity"
            }
            .to_string();
        }
        let mut text = String::new();
        write_double(value, &mut text);
        text
    }
    let text = match array.data_type() {
        ArrowDataType::Float32 => {
            let values = array.as_primitive::<Float32Type>();
            values.iter().map(|v| v.map(floats)).collect()
        }
        ArrowDataType::Float64 => {
            let values = array.as_primitive::<Float64Type>();
            values.iter().map(|v| v.map(floats)).collect()
        }
        _ => cast_array(array, &DataType::Utf8)?
            .as_string::<i32>()
            .clone(),
    };
    let is_string = matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Varchar(_)
            | DataType::Date32
            | DataType::Timestamp { .. }
    );
    Ok((text, is_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Builder, ListBuilder, NullArray, StringBuilder};

    fn json(array: ArrayRef, data_type: &DataType) -> Vec<Option<String>> {
        let shape = serde_json::to_string(data_type).unwrap();
        let types: ArrayRef = Arc::new(StringArray::from(vec![shape; array.len()]));
        let out = ToJson.evaluate(&[array, types]).unwrap();
        out.as_string::<i32>()
            .iter()
            .map(|text| text.map(str::to_string))
            .collect()
    }

    #[test]
    fn a_sliced_list_writes_its_own_elements() {
        let mut list = ListBuilder::new(Int64Builder::new());
        list.append_value([Some(1), Some(2)]);
        list.append_value([Some(3), None]);
        list.append_null();
        list.append_value(Vec::<Option<i64>>::new());
        let list: ArrayRef = Arc::new(list.finish().slice(1, 3));
        let got = json(list, &DataType::List(Box::new(DataType::Int64)));
        assert_eq!(got, [Some("[3,null]".into()), None, Some("[]".into())]);
    }

    /// Both are strings in Arrow; only the type tells JSON from text.
    #[test]
    fn json_elements_are_not_quoted() {
        let mut list = ListBuilder::new(StringBuilder::new());
        list.append_value([Some(r#"{"a":1}"#)]);
        let list: ArrayRef = Arc::new(list.finish());
        let of = |element| json(list.clone(), &DataType::List(Box::new(element)));
        assert_eq!(of(DataType::Json), [Some(r#"[{"a":1}]"#.into())]);
        assert_eq!(of(DataType::Utf8), [Some(r#"["{\"a\":1}"]"#.into())]);
        let nulls: ArrayRef = Arc::new(NullArray::new(1));
        assert_eq!(json(nulls, &DataType::Null), [None]);
    }
}
