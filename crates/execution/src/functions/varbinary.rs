//! The `VARBINARY` forms of string functions, which work on bytes where the
//! `VARCHAR` forms work on characters: `concat` (`||`), `length`,
//! `substring`, `reverse`, `lpad` and `rpad`, as in Trino.
//!
//! Any other string function reads a `VARBINARY` argument as UTF-8 text.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int64Array};
use arrow::datatypes::DataType as ArrowDataType;

use super::args::{cast_to, int64, invalid};

/// Whether `arg` is `VARBINARY`.
pub(super) fn is_binary(arg: &ArrayRef) -> bool {
    matches!(arg.data_type(), ArrowDataType::Binary)
}

fn binary(arg: &ArrayRef, name: &str) -> Result<BinaryArray, ExecutionError> {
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
