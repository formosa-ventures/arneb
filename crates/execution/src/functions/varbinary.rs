//! The `VARBINARY` forms of string functions, which work on bytes where the
//! `VARCHAR` forms work on characters: `concat` (`||`), `length`,
//! `substring`, `reverse`, `lpad` and `rpad`, as in Trino.
//!
//! Any other string function reads a `VARBINARY` argument as UTF-8 text.
//!
//! Also the conversions between the two: `to_hex`, `from_hex`, `to_base64`,
//! `from_base64`, `to_utf8` and `from_utf8`.

use std::sync::Arc;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::types::DataType;
use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int64Array, StringArray};
use arrow::datatypes::DataType as ArrowDataType;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
use base64::engine::DecodePaddingMode;
use base64::{alphabet, Engine};

use super::args::{cast_to, check_arity, int64, invalid};
use super::registry::ScalarFunction;

/// Whether `arg` is `VARBINARY`.
pub(super) fn is_binary(arg: &ArrayRef) -> bool {
    matches!(arg.data_type(), ArrowDataType::Binary)
}

pub(super) fn binary(arg: &ArrayRef, name: &str) -> Result<BinaryArray, ExecutionError> {
    Ok(cast_to(arg, &ArrowDataType::Binary, name)?
        .as_binary::<i32>()
        .clone())
}

/// `concat(a, b, ...)`; NULL when an argument is.
pub(super) fn concat(args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
    let args = args
        .iter()
        .map(|arg| binary(arg, "CONCAT"))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = BinaryBuilder::new();
    let mut value = Vec::new();
    for row in 0..args[0].len() {
        if args.iter().any(|arg| arg.is_null(row)) {
            out.append_null();
            continue;
        }
        value.clear();
        for arg in &args {
            value.extend_from_slice(arg.value(row));
        }
        out.append_value(&value);
    }
    Ok(Arc::new(out.finish()))
}

/// `length(value)`: the number of bytes.
pub(super) fn length(arg: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let result: Int64Array = binary(arg, "LENGTH")?
        .iter()
        .map(|value| value.map(|bytes| bytes.len() as i64))
        .collect();
    Ok(Arc::new(result))
}

/// `reverse(value)`.
pub(super) fn reverse(arg: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let result: BinaryArray = binary(arg, "REVERSE")?
        .iter()
        .map(|value| value.map(|bytes| bytes.iter().rev().copied().collect::<Vec<_>>()))
        .collect();
    Ok(Arc::new(result))
}

/// `substring(value, start [, length])`. `start` counts from 1, or from the
/// end when negative.
pub(super) fn substring(args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
    let values = binary(&args[0], "SUBSTRING")?;
    let starts = int64(&args[1], "SUBSTRING")?;
    let lengths = args.get(2).map(|arg| int64(arg, "SUBSTRING")).transpose()?;
    let result: BinaryArray = (0..values.len())
        .map(|row| {
            let absent = values.is_null(row)
                || starts.is_null(row)
                || lengths.as_ref().is_some_and(|l| l.is_null(row));
            (!absent).then(|| {
                let length = lengths.as_ref().map(|l| l.value(row));
                slice(values.value(row), starts.value(row), length)
            })
        })
        .collect();
    Ok(Arc::new(result))
}

fn slice(bytes: &[u8], start: i64, length: Option<i64>) -> &[u8] {
    // unsigned_abs also handles i64::MIN.
    let distance = usize::try_from(start.unsigned_abs()).unwrap_or(usize::MAX);
    if distance == 0 || distance > bytes.len() {
        return &[];
    }
    let from = if start > 0 {
        distance - 1
    } else {
        bytes.len() - distance
    };
    let rest = &bytes[from..];
    let length = length.map_or(rest.len(), |length| {
        usize::try_from(length.max(0)).map_or(rest.len(), |length| length.min(rest.len()))
    });
    &rest[..length]
}

/// `lpad(value, size, pad)` with `left`, otherwise `rpad`.
pub(super) fn pad(args: &[ArrayRef], left: bool, name: &str) -> Result<ArrayRef, ExecutionError> {
    let values = binary(&args[0], name)?;
    let sizes = int64(&args[1], name)?;
    let pads = binary(&args[2], name)?;
    let mut out = BinaryBuilder::new();
    for row in 0..values.len() {
        if values.is_null(row) || sizes.is_null(row) || pads.is_null(row) {
            out.append_null();
            continue;
        }
        let (value, pad) = (values.value(row), pads.value(row));
        let Ok(size) = usize::try_from(sizes.value(row)) else {
            return Err(invalid(format!("{name}: target size must be non-negative")));
        };
        if pad.is_empty() {
            return Err(invalid(format!("{name}: padding bytes must not be empty")));
        }
        if value.len() >= size {
            out.append_value(&value[..size]);
            continue;
        }
        let filler = pad.iter().copied().cycle().take(size - value.len());
        let padded: Vec<u8> = if left {
            filler.chain(value.iter().copied()).collect()
        } else {
            value.iter().copied().chain(filler).collect()
        };
        out.append_value(padded);
    }
    Ok(Arc::new(out.finish()))
}

/// A conversion between `VARBINARY` and text.
#[derive(Debug)]
struct Conversion {
    name: &'static str,
    form: Form,
}

#[derive(Debug, Clone, Copy)]
enum Form {
    /// Gives a text.
    Encode(fn(&[u8]) -> String),
    /// Reads the bytes of a text; an error message when it is not one of its
    /// form.
    Decode(fn(&[u8]) -> Result<Vec<u8>, String>),
}

pub(super) fn conversions() -> Vec<Arc<dyn ScalarFunction>> {
    [
        ("TO_HEX", Form::Encode(to_hex)),
        ("FROM_HEX", Form::Decode(from_hex)),
        ("TO_BASE64", Form::Encode(|bytes| STANDARD.encode(bytes))),
        ("FROM_BASE64", Form::Decode(from_base64)),
        ("TO_UTF8", Form::Decode(|text| Ok(text.to_vec()))),
        ("FROM_UTF8", Form::Encode(from_utf8)),
    ]
    .into_iter()
    .map(|(name, form)| Arc::new(Conversion { name, form }) as _)
    .collect()
}

impl ScalarFunction for Conversion {
    fn name(&self) -> &str {
        self.name
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match self.form {
            Form::Encode(_) => DataType::Utf8,
            Form::Decode(_) => DataType::Binary,
        })
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name, args, 1, 1)?;
        match self.form {
            Form::Encode(encode) => {
                let values = binary(&args[0], self.name)?;
                let texts: StringArray = values.iter().map(|v| v.map(encode)).collect();
                Ok(Arc::new(texts))
            }
            Form::Decode(decode) => {
                use ArrowDataType as T;
                let from = args[0].data_type();
                if !matches!(
                    from,
                    T::Utf8 | T::LargeUtf8 | T::Utf8View | T::Binary | T::Null
                ) {
                    return Err(invalid(format!("{} takes text, not {from}", self.name)));
                }
                let mut out = BinaryBuilder::new();
                for value in binary(&args[0], self.name)?.iter() {
                    let bytes =
                        value
                            .map(decode)
                            .transpose()
                            .map_err(|message| ExecutionError::Data {
                                kind: DataErrorKind::InvalidFunctionArgument,
                                message: format!("{}: {message}", self.name.to_lowercase()),
                            })?;
                    out.append_option(bytes);
                }
                Ok(Arc::new(out.finish()))
            }
        }
    }
}

fn to_hex(bytes: &[u8]) -> String {
    let digit = |d: u8| char::from(b"0123456789ABCDEF"[usize::from(d)]);
    bytes
        .iter()
        .flat_map(|b| [digit(b >> 4), digit(b & 15)])
        .collect()
}

fn from_hex(text: &[u8]) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) {
        return Err("an odd number of hexadecimal digits".to_string());
    }
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .map(|d| d as u8)
            .ok_or_else(|| "a character that is no hexadecimal digit".to_string())
    };
    text.chunks(2)
        .map(|pair| Ok(digit(pair[0])? << 4 | digit(pair[1])?))
        .collect()
}

/// As Trino (Java) reads it: the padding may be left out.
fn from_base64(text: &[u8]) -> Result<Vec<u8>, String> {
    const LENIENT: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new()
            .with_decode_padding_mode(DecodePaddingMode::Indifferent)
            .with_decode_allow_trailing_bits(true),
    );
    if text.ends_with(b"=") && !text.len().is_multiple_of(4) {
        return Err("the padding is not complete".to_string());
    }
    LENIENT.decode(text).map_err(|e| e.to_string())
}

/// The text of UTF-8 bytes, with U+FFFD for each sequence that is not valid.
/// A sequence of the length its first byte announces counts as one, as in
/// Trino; `String::from_utf8_lossy` counts an encoded surrogate as three.
fn from_utf8(mut bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len());
    loop {
        let valid = match std::str::from_utf8(bytes) {
            Ok(rest) => {
                text.push_str(rest);
                return text;
            }
            Err(e) => e.valid_up_to(),
        };
        text.push_str(std::str::from_utf8(&bytes[..valid]).expect("valid up to there"));
        text.push(char::REPLACEMENT_CHARACTER);
        bytes = &bytes[valid..];
        let announced = match bytes[0] {
            0xC0..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF7 => 4,
            0xF8..=0xFB => 5,
            0xFC..=0xFD => 6,
            _ => 1,
        };
        let continued = bytes[1..]
            .iter()
            .take(announced - 1)
            .take_while(|b| **b & 0xC0 == 0x80)
            .count();
        bytes = &bytes[1 + continued..];
    }
}
