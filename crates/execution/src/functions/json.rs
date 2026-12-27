//! Trino's JSON functions, and `json_build_object`.
//!
//! A JSON value is stored as its text: [`DataType::Json`] is Utf8 in Arrow,
//! so functions cannot see from an argument whether it is JSON or VARCHAR.
//! Where that matters the analyzer plans an internal function instead
//! (`__JSON_EXTRACT`, `__JSON_KEY`, `__JSON_TO_*`; see its `json` module).
//!
//! `json_build_object` is there for PostgreSQL clients (SQLAlchemy's identity
//! and collation reflection). It returns text in PostgreSQL's `json` output
//! format (`{"a" : 1, "b" : "x"}`); a nested object is therefore a string.

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::Arc;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::types::DataType;
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, StringBuilder,
};
use arrow::datatypes::DataType as ArrowDataType;

use super::args::{check_arity, constant_str, int64, invalid, utf8};
use super::json_text::{self, JsonError, JsonPath, Scalar, Style};
use super::registry::ScalarFunction;

pub(crate) fn all_json_functions() -> Vec<Arc<dyn ScalarFunction>> {
    vec![
        Arc::new(JsonBuildObject),
        Arc::new(JsonExtract {
            style: Style::Extract,
        }),
        Arc::new(JsonExtract { style: Style::Keep }),
        Arc::new(JsonExtractScalar),
        Arc::new(JsonParse),
        Arc::new(JsonFormat),
        Arc::new(JsonKey),
        Arc::new(JsonToText(TextTarget::Varchar)),
        Arc::new(JsonToText(TextTarget::Decimal)),
        Arc::new(JsonToText(TextTarget::Date)),
        Arc::new(JsonToBigint),
        Arc::new(JsonToDouble),
        Arc::new(JsonToBoolean),
    ]
}

/// A JSON (or JSON text) argument; other types are refused, as in Trino.
fn json_argument(arg: &ArrayRef, name: &str) -> Result<StringArray, ExecutionError> {
    use ArrowDataType as T;
    match arg.data_type() {
        T::Utf8 | T::LargeUtf8 | T::Utf8View | T::Null | T::Dictionary(..) => utf8(arg, name),
        other => Err(invalid(format!(
            "{name} expects a JSON or VARCHAR argument, got {other}"
        ))),
    }
}

fn too_deep() -> ExecutionError {
    invalid("JSON value is nested more than 1000 levels deep")
}

/// Calls `row` with each row's JSON and path, or `None` when either is NULL.
fn for_each_path(
    args: &[ArrayRef],
    name: &str,
    mut row: impl FnMut(Option<(&str, &JsonPath)>) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    check_arity(name, args, 2, 2)?;
    let json = json_argument(&args[0], name)?;
    let paths = utf8(&args[1], name)?;
    let parse = |path: &str| {
        JsonPath::parse(path).ok_or_else(|| invalid(format!("Invalid JSON path: '{path}'")))
    };
    let constant = constant_str(&paths).map(parse).transpose()?;
    for i in 0..json.len() {
        if json.is_null(i) || paths.is_null(i) {
            row(None)?;
        } else if let Some(path) = &constant {
            row(Some((json.value(i), path)))?;
        } else {
            row(Some((json.value(i), &parse(paths.value(i))?)))?;
        }
    }
    Ok(())
}

/// `json_extract(json, path)`: the value at `path`, as JSON. NULL when there
/// is none or the text up to it is not JSON.
#[derive(Debug)]
struct JsonExtract {
    style: Style,
}

impl ScalarFunction for JsonExtract {
    fn name(&self) -> &str {
        match self.style {
            Style::Extract => "JSON_EXTRACT",
            // Planned for an argument of type JSON.
            Style::Keep => "__JSON_EXTRACT",
        }
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Json)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let mut out = StringBuilder::new();
        let mut text = String::new();
        for_each_path(args, "json_extract", |row| {
            text.clear();
            let found = match row {
                Some((json, path)) => match json_text::extract(json, path, self.style, &mut text) {
                    Ok(found) => found,
                    Err(JsonError::Malformed) => false,
                    Err(JsonError::TooDeep) => return Err(too_deep()),
                },
                None => false,
            };
            out.append_option(found.then_some(text.as_str()));
            Ok(())
        })?;
        Ok(Arc::new(out.finish()))
    }
}

/// `json_extract_scalar(json, path)`: like `json_extract`, but a string,
/// number or boolean as VARCHAR and NULL for anything else.
#[derive(Debug)]
struct JsonExtractScalar;

impl ScalarFunction for JsonExtractScalar {
    fn name(&self) -> &str {
        "JSON_EXTRACT_SCALAR"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let mut out = StringBuilder::new();
        for_each_path(args, "json_extract_scalar", |row| {
            let value =
                row.and_then(|(json, path)| json_text::extract_scalar(json, path).ok().flatten());
            out.append_option(value);
            Ok(())
        })?;
        Ok(Arc::new(out.finish()))
    }
}

/// `json_parse(varchar)`: the text as a JSON value; an error when it is not
/// one.
#[derive(Debug)]
struct JsonParse;

impl ScalarFunction for JsonParse {
    fn name(&self) -> &str {
        "JSON_PARSE"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Json)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("json_parse", args, 1, 1)?;
        let json = json_argument(&args[0], "json_parse")?;
        let mut out = StringBuilder::new();
        let mut text = String::new();
        for value in &json {
            text.clear();
            if let Some(value) = value {
                json_text::normalize(value, &mut text).map_err(|e| match e {
                    JsonError::Malformed => bad_value(format!(
                        "Cannot convert value to JSON: '{}'",
                        shortened(value)
                    )),
                    JsonError::TooDeep => too_deep(),
                })?;
            }
            out.append_option(value.map(|_| text.as_str()));
        }
        Ok(Arc::new(out.finish()))
    }
}

/// `json_format(json)`: the text of a JSON value.
#[derive(Debug)]
struct JsonFormat;

impl ScalarFunction for JsonFormat {
    fn name(&self) -> &str {
        "JSON_FORMAT"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("json_format", args, 1, 1)?;
        Ok(Arc::new(json_argument(&args[0], "json_format")?))
    }
}

/// `__json_key(json)`: text that is equal for equal JSON values, for `=`.
#[derive(Debug)]
struct JsonKey;

impl ScalarFunction for JsonKey {
    fn name(&self) -> &str {
        "__JSON_KEY"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let json = json_argument(&args[0], self.name())?;
        let keys = json
            .iter()
            .map(|value| value.map(json_text::comparison_key).transpose())
            .collect::<Result<StringArray, _>>()
            .map_err(|_| invalid("not a JSON value"))?;
        Ok(Arc::new(keys))
    }
}

fn bad_value(message: String) -> ExecutionError {
    ExecutionError::Data {
        kind: DataErrorKind::InvalidTextRepresentation,
        message,
    }
}

fn cannot_cast(json: &str, target: &str) -> ExecutionError {
    bad_value(format!("Cannot cast '{}' to {target}", shortened(json)))
}

fn out_of_range(value: impl std::fmt::Display, target: &str) -> ExecutionError {
    ExecutionError::Data {
        kind: DataErrorKind::NumericValueOutOfRange,
        message: format!("Out of range for {target}: {value}"),
    }
}

/// `text` for an error message.
fn shortened(text: &str) -> Cow<'_, str> {
    const LONGEST: usize = 200;
    match text.char_indices().nth(LONGEST) {
        Some((end, _)) => Cow::Owned(format!("{}...", &text[..end])),
        None => Cow::Borrowed(text),
    }
}

/// Casts each JSON value with `cast`; NULL and `null` are NULL.
fn cast_json<T, A: FromIterator<Option<T>>>(
    args: &[ArrayRef],
    target: &str,
    cast: impl Fn(&str, Scalar<'_>) -> Result<T, ExecutionError>,
) -> Result<A, ExecutionError> {
    let json = json_argument(&args[0], "CAST")?;
    json.iter()
        .map(|value| {
            let Some(value) = value else { return Ok(None) };
            match json_text::scalar(value).map_err(|_| cannot_cast(value, target))? {
                Scalar::Null => Ok(None),
                Scalar::Container => Err(cannot_cast(value, target)),
                scalar => cast(value, scalar).map(Some),
            }
        })
        .collect()
}

/// `CAST(json AS ...)` by way of text.
#[derive(Debug)]
struct JsonToText(TextTarget);

#[derive(Debug)]
enum TextTarget {
    /// The final result; a second argument is the length of `VARCHAR(n)`.
    Varchar,
    /// Text for a cast to DECIMAL.
    Decimal,
    /// Text for a cast to DATE.
    Date,
}

impl ScalarFunction for JsonToText {
    fn name(&self) -> &str {
        match self.0 {
            TextTarget::Varchar => "__JSON_TO_VARCHAR",
            TextTarget::Decimal => "__JSON_TO_DECIMAL_TEXT",
            TextTarget::Date => "__JSON_TO_DATE_TEXT",
        }
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 2)?;
        let length = match args.get(1) {
            Some(length) => int64(length, self.name())?.iter().next().flatten(),
            None => None,
        };
        let length = length.and_then(|n| usize::try_from(n).ok());
        let target = match (&self.0, length) {
            (TextTarget::Varchar, Some(n)) => format!("varchar({n})"),
            (TextTarget::Varchar, None) => "varchar".to_string(),
            (TextTarget::Decimal, _) => "decimal".to_string(),
            (TextTarget::Date, _) => "date".to_string(),
        };
        let out: StringArray = cast_json(args, &target, |json, scalar| {
            let text = match (&self.0, scalar) {
                (_, Scalar::String(text)) => text.into_owned(),
                (TextTarget::Date, _) => return Err(cannot_cast(json, &target)),
                (_, Scalar::Number(text)) => text.to_string(),
                (TextTarget::Decimal, scalar) => {
                    i32::from(scalar == Scalar::Boolean(true)).to_string()
                }
                (_, scalar) => (scalar == Scalar::Boolean(true)).to_string(),
            };
            match length {
                Some(n) if text.chars().nth(n).is_some() => Err(cannot_cast(json, &target)),
                _ => Ok(text),
            }
        })?;
        Ok(Arc::new(out))
    }
}

/// `CAST(json AS BIGINT)`, also on the way to a narrower integer.
#[derive(Debug)]
struct JsonToBigint;

impl ScalarFunction for JsonToBigint {
    fn name(&self) -> &str {
        "__JSON_TO_BIGINT"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let out: Int64Array = cast_json(args, "bigint", |json, scalar| match scalar {
            Scalar::Number(text) if text.contains(['e', 'E']) => {
                let value: f64 = text.parse().map_err(|_| cannot_cast(json, "bigint"))?;
                let rounded = value.round();
                // `i64::MAX as f64` is 2^63, the first value too large.
                if (i64::MIN as f64..i64::MAX as f64).contains(&rounded) {
                    Ok(rounded as i64)
                } else {
                    Err(out_of_range(text, "bigint"))
                }
            }
            Scalar::Number(text) => {
                // Rounded half away from zero, on the digits: a DOUBLE could
                // not hold all of them.
                let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
                let away = i64::from(fraction.starts_with(['5', '6', '7', '8', '9']));
                let away = if text.starts_with('-') { -away } else { away };
                whole
                    .parse::<i64>()
                    .ok()
                    .and_then(|whole| whole.checked_add(away))
                    .ok_or_else(|| out_of_range(text, "bigint"))
            }
            Scalar::String(text) => text
                .trim()
                .parse()
                .map_err(|_| cannot_cast(&text, "bigint")),
            scalar => Ok(i64::from(scalar == Scalar::Boolean(true))),
        })?;
        Ok(Arc::new(out))
    }
}

/// `CAST(json AS DOUBLE)`, also on the way to REAL.
#[derive(Debug)]
struct JsonToDouble;

impl ScalarFunction for JsonToDouble {
    fn name(&self) -> &str {
        "__JSON_TO_DOUBLE"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Float64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let out: Float64Array = cast_json(args, "double", |json, scalar| match scalar {
            Scalar::Number(text) => text.parse().map_err(|_| cannot_cast(json, "double")),
            Scalar::String(text) => text
                .trim()
                .parse()
                .map_err(|_| cannot_cast(&text, "double")),
            scalar => Ok(f64::from(u8::from(scalar == Scalar::Boolean(true)))),
        })?;
        Ok(Arc::new(out))
    }
}

/// `CAST(json AS BOOLEAN)`.
#[derive(Debug)]
struct JsonToBoolean;

impl ScalarFunction for JsonToBoolean {
    fn name(&self) -> &str {
        "__JSON_TO_BOOLEAN"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Boolean)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let out: BooleanArray = cast_json(args, "boolean", |json, scalar| match scalar {
            Scalar::Number(text) => {
                let value: f64 = text.parse().map_err(|_| cannot_cast(json, "boolean"))?;
                Ok(value != 0.0)
            }
            Scalar::String(text) => match text.to_ascii_lowercase().as_str() {
                "t" | "true" | "1" => Ok(true),
                "f" | "false" | "0" => Ok(false),
                _ => Err(cannot_cast(&text, "boolean")),
            },
            scalar => Ok(scalar == Scalar::Boolean(true)),
        })?;
        Ok(Arc::new(out))
    }
}

/// `json_build_object(key, value, ...)`: the pairs as a JSON object in
/// text. An odd argument count is refused (at plan time by the planner,
/// again here); a NULL key is an error; a NULL value is `null`.
#[derive(Debug)]
struct JsonBuildObject;

impl ScalarFunction for JsonBuildObject {
    fn name(&self) -> &str {
        "JSON_BUILD_OBJECT"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        // Nullary calls have no array to take the row count from.
        self.invoke(args, 0)
    }
    fn invoke(&self, args: &[ArrayRef], num_rows: usize) -> Result<ArrayRef, ExecutionError> {
        if !args.len().is_multiple_of(2) {
            return Err(invalid(
                "json_build_object requires an even number of arguments",
            ));
        }
        let rows = args.first().map_or(num_rows, |a| a.len());
        let keys: Vec<StringArray> = args
            .iter()
            .step_by(2)
            .map(|a| utf8(a, "JSON_BUILD_OBJECT"))
            .collect::<Result<_, _>>()?;
        let values: Vec<JsonColumn> = args
            .iter()
            .skip(1)
            .step_by(2)
            .map(JsonColumn::new)
            .collect::<Result<_, _>>()?;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut text = String::from("{");
            for (n, (key, value)) in keys.iter().zip(&values).enumerate() {
                if key.is_null(row) {
                    return Err(invalid("null value not allowed for object key"));
                }
                if n > 0 {
                    text.push_str(", ");
                }
                write_json_string(&mut text, key.value(row));
                text.push_str(" : ");
                value.write(&mut text, row);
            }
            text.push('}');
            out.push(text);
        }
        Ok(Arc::new(StringArray::from(out)))
    }
}

/// One value column, as the text of each row and whether it is quoted.
struct JsonColumn {
    text: StringArray,
    kind: Kind,
}

enum Kind {
    /// Always `null`.
    Null,
    /// Numbers and booleans: the text, unquoted (NaN and infinities are
    /// quoted, as PostgreSQL does).
    Bare,
    /// Everything else: a quoted, escaped string.
    Quoted,
}

impl JsonColumn {
    fn new(array: &ArrayRef) -> Result<Self, ExecutionError> {
        use ArrowDataType as T;
        let kind = match array.data_type() {
            T::Null => Kind::Null,
            T::Boolean
            | T::Int8
            | T::Int16
            | T::Int32
            | T::Int64
            | T::UInt8
            | T::UInt16
            | T::UInt32
            | T::UInt64
            | T::Float32
            | T::Float64
            | T::Decimal128(..) => Kind::Bare,
            _ => Kind::Quoted,
        };
        let text = utf8(array, "JSON_BUILD_OBJECT")?;
        Ok(Self { text, kind })
    }

    fn write(&self, out: &mut String, row: usize) {
        if self.text.is_null(row) || matches!(self.kind, Kind::Null) {
            out.push_str("null");
            return;
        }
        let text = self.text.value(row);
        let finite = !matches!(text, "NaN" | "inf" | "-inf" | "Infinity" | "-Infinity");
        if matches!(self.kind, Kind::Bare) && finite {
            out.push_str(text);
        } else {
            write_json_string(out, text);
        }
    }
}

/// `s` as a JSON string literal, escaped as PostgreSQL's `json` does.
fn write_json_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::NullArray;

    fn build(args: Vec<ArrayRef>) -> Vec<String> {
        let out = JsonBuildObject.invoke(&args, 2).unwrap();
        let out = out.as_any().downcast_ref::<StringArray>().unwrap();
        (0..out.len()).map(|i| out.value(i).to_string()).collect()
    }

    #[test]
    fn encodes_each_type_with_postgres_spacing() {
        let out = build(vec![
            Arc::new(StringArray::from(vec!["a", "a"])),
            Arc::new(Int64Array::from(vec![Some(1), None])),
            Arc::new(StringArray::from(vec!["b", "b"])),
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(StringArray::from(vec!["c", "c"])),
            Arc::new(NullArray::new(2)),
            Arc::new(StringArray::from(vec!["d", "d"])),
            Arc::new(StringArray::from(vec!["x\"y\\z\n", "plain"])),
            Arc::new(StringArray::from(vec!["f", "f"])),
            Arc::new(Float64Array::from(vec![1.5, f64::NAN])),
        ]);
        assert_eq!(
            out[0],
            r#"{"a" : 1, "b" : true, "c" : null, "d" : "x\"y\\z\n", "f" : 1.5}"#
        );
        assert_eq!(
            out[1],
            r#"{"a" : null, "b" : false, "c" : null, "d" : "plain", "f" : "NaN"}"#
        );
    }

    #[test]
    fn empty_object_and_bad_arguments() {
        assert_eq!(build(vec![]), ["{}", "{}"]);
        let odd = JsonBuildObject.invoke(&[Arc::new(StringArray::from(vec!["a"]))], 1);
        assert!(odd.unwrap_err().to_string().contains("even number"));
        let null_key = JsonBuildObject.invoke(
            &[
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(Int64Array::from(vec![1])),
            ],
            1,
        );
        assert!(null_key.unwrap_err().to_string().contains("object key"));
    }
}
