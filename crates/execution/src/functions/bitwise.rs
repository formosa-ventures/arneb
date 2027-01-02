//! Functions over integers as in Trino: their bits (`bitwise_and`,
//! `bitwise_left_shift`, `bit_count`, ...), other bases (`to_base`,
//! `from_base`) and `width_bucket`.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::compute::kernels::{arity, bitwise};
use arrow::datatypes::DataType as ArrowDataType;

use super::args::{cast_result, check_arity, float64, int64, invalid, out_of_domain, utf8};
use super::registry::ScalarFunction;

pub(super) fn all_bitwise_functions() -> Vec<Arc<dyn ScalarFunction>> {
    vec![
        Arc::new(Bitwise::And),
        Arc::new(Bitwise::Or),
        Arc::new(Bitwise::Xor),
        Arc::new(Bitwise::Not),
        Arc::new(Shift::Left),
        Arc::new(Shift::Right),
        Arc::new(Shift::RightArithmetic),
        Arc::new(BitCount),
        Arc::new(ToBase),
        Arc::new(FromBase),
        Arc::new(WidthBucket),
    ]
}

/// An integer argument. Other numbers are refused: a cast would round them.
fn integers(arg: &ArrayRef, name: &str) -> Result<Int64Array, ExecutionError> {
    let t = arg.data_type();
    if t.is_numeric() && !t.is_integer() {
        return Err(invalid(format!(
            "{} takes an integer, not {t}",
            name.to_lowercase()
        )));
    }
    int64(arg, name)
}

#[derive(Debug, Clone, Copy)]
enum Bitwise {
    And,
    Or,
    Xor,
    Not,
}

impl ScalarFunction for Bitwise {
    fn name(&self) -> &str {
        match self {
            Bitwise::And => "BITWISE_AND",
            Bitwise::Or => "BITWISE_OR",
            Bitwise::Xor => "BITWISE_XOR",
            Bitwise::Not => "BITWISE_NOT",
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let count = if matches!(self, Bitwise::Not) { 1 } else { 2 };
        check_arity(self.name(), args, count, count)?;
        let args = args
            .iter()
            .map(|arg| integers(arg, self.name()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(match self {
            Bitwise::And => bitwise::bitwise_and(&args[0], &args[1])?,
            Bitwise::Or => bitwise::bitwise_or(&args[0], &args[1])?,
            Bitwise::Xor => bitwise::bitwise_xor(&args[0], &args[1])?,
            Bitwise::Not => bitwise::bitwise_not(&args[0])?,
        }))
    }
}

/// Shifts keep the type of the value: `bitwise_left_shift` of a `TINYINT`
/// drops the bits past the eighth.
#[derive(Debug, Clone, Copy)]
enum Shift {
    Left,
    /// Fills with zeros.
    Right,
    /// Fills with the sign.
    RightArithmetic,
}

impl Shift {
    /// Shifts `value`, an integer of `width` bits. A shift of `width` or more
    /// leaves no bit; a negative one counts modulo 64, as Java has it and
    /// Trino shows it.
    fn apply(self, value: i64, shift: i64, width: i64) -> i64 {
        let bits = (shift & 63) as u32;
        match self {
            Shift::Left if shift >= width => 0,
            Shift::Left => value.wrapping_shl(bits),
            Shift::Right if shift >= width => 0,
            Shift::Right if shift == 0 => value,
            Shift::Right => ((value as u64 & (u64::MAX >> (64 - width))) >> bits) as i64,
            Shift::RightArithmetic if shift >= width => value >> 63,
            Shift::RightArithmetic => value >> bits,
        }
    }
}

impl ScalarFunction for Shift {
    fn name(&self) -> &str {
        match self {
            Shift::Left => "BITWISE_LEFT_SHIFT",
            Shift::Right => "BITWISE_RIGHT_SHIFT",
            Shift::RightArithmetic => "BITWISE_RIGHT_SHIFT_ARITHMETIC",
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match arg_types.first() {
            Some(t @ (DataType::Int8 | DataType::Int16 | DataType::Int32)) => t.clone(),
            _ => DataType::Int64,
        })
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 2, 2)?;
        let values = integers(&args[0], self.name())?;
        let shifts = integers(&args[1], self.name())?;
        let (width, narrow): (i64, fn(i64) -> i64) = match args[0].data_type() {
            ArrowDataType::Int8 => (8, |v| (v as i8).into()),
            ArrowDataType::Int16 => (16, |v| (v as i16).into()),
            ArrowDataType::Int32 => (32, |v| (v as i32).into()),
            _ => (64, |v| v),
        };
        let out: Int64Array = arity::binary(&values, &shifts, |value, shift| {
            narrow(self.apply(value, shift, width))
        })?;
        let out: ArrayRef = Arc::new(out);
        match width {
            64 => Ok(out),
            _ => cast_result(out, args[0].data_type()),
        }
    }
}

/// `bit_count(x, bits)`: the set bits of `x` as a two's complement number of
/// `bits` bits.
#[derive(Debug)]
struct BitCount;

impl ScalarFunction for BitCount {
    fn name(&self) -> &str {
        "BIT_COUNT"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 2, 2)?;
        let values = integers(&args[0], self.name())?;
        let widths = integers(&args[1], self.name())?;
        let out: Int64Array = arity::try_binary(&values, &widths, |value, width| {
            bit_count(value, width).map_err(arrow::error::ArrowError::ComputeError)
        })
        .map_err(|e| match e {
            arrow::error::ArrowError::ComputeError(message) => out_of_domain(self.name(), message),
            e => e.into(),
        })?;
        Ok(Arc::new(out))
    }
}

fn bit_count(value: i64, width: i64) -> Result<i64, String> {
    if !(2..=64).contains(&width) {
        return Err(format!(
            "the number of bits must be from 2 to 64, not {width}"
        ));
    }
    let unused = 64 - width as u32;
    if (value << unused) >> unused != value {
        return Err(format!("{value} does not fit into {width} bits"));
    }
    Ok(i64::from((value << unused).count_ones()))
}

fn radix(name: &str, radix: i64) -> Result<u32, ExecutionError> {
    match u32::try_from(radix) {
        Ok(radix @ 2..=36) => Ok(radix),
        _ => Err(out_of_domain(name, "the radix must be from 2 to 36")),
    }
}

/// `to_base(x, radix) -> varchar`.
#[derive(Debug)]
struct ToBase;

impl ScalarFunction for ToBase {
    fn name(&self) -> &str {
        "TO_BASE"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 2, 2)?;
        let values = integers(&args[0], self.name())?;
        let radixes = integers(&args[1], self.name())?;
        let out = values
            .iter()
            .zip(radixes.iter())
            .map(|pair| match pair {
                (Some(value), Some(r)) => Ok(Some(to_base(value, radix(self.name(), r)?))),
                _ => Ok(None),
            })
            .collect::<Result<StringArray, ExecutionError>>()?;
        Ok(Arc::new(out))
    }
}

fn to_base(value: i64, radix: u32) -> String {
    let mut rest = value.unsigned_abs();
    let mut digits = Vec::new();
    loop {
        let digit = (rest % u64::from(radix)) as u32;
        digits.push(char::from_digit(digit, radix).expect("a digit of the radix"));
        rest /= u64::from(radix);
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        digits.push('-');
    }
    digits.iter().rev().collect()
}

/// `from_base(string, radix) -> bigint`.
#[derive(Debug)]
struct FromBase;

impl ScalarFunction for FromBase {
    fn name(&self) -> &str {
        "FROM_BASE"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 2, 2)?;
        let texts = utf8(&args[0], self.name())?;
        let radixes = integers(&args[1], self.name())?;
        let out = texts
            .iter()
            .zip(radixes.iter())
            .map(|pair| match pair {
                (Some(text), Some(r)) => {
                    let r = radix(self.name(), r)?;
                    i64::from_str_radix(text, r).map(Some).map_err(|_| {
                        out_of_domain(self.name(), format!("not a base-{r} BIGINT: {text}"))
                    })
                }
                _ => Ok(None),
            })
            .collect::<Result<Int64Array, ExecutionError>>()?;
        Ok(Arc::new(out))
    }
}

/// `width_bucket(x, bound1, bound2, n) -> bigint`: which of `n` buckets of
/// the same width between the bounds holds `x`, 0 and `n + 1` being those
/// outside.
#[derive(Debug)]
struct WidthBucket;

impl ScalarFunction for WidthBucket {
    fn name(&self) -> &str {
        "WIDTH_BUCKET"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 4, 4)?;
        let numbers = args[..3]
            .iter()
            .map(|arg| float64(arg, self.name()))
            .collect::<Result<Vec<Float64Array>, _>>()?;
        let counts = integers(&args[3], self.name())?;
        let out = (0..counts.len())
            .map(|row| {
                if counts.is_null(row) || numbers.iter().any(|n| n.is_null(row)) {
                    return Ok(None);
                }
                let [x, from, to] = [0, 1, 2].map(|i| numbers[i].value(row));
                width_bucket(x, from, to, counts.value(row))
                    .map(Some)
                    .map_err(|message| out_of_domain(self.name(), message))
            })
            .collect::<Result<Int64Array, ExecutionError>>()?;
        Ok(Arc::new(out))
    }
}

fn width_bucket(x: f64, from: f64, to: f64, count: i64) -> Result<i64, &'static str> {
    if count <= 0 {
        return Err("the number of buckets must be positive");
    }
    if x.is_nan() {
        return Err("the operand must not be NaN");
    }
    if !from.is_finite() || !to.is_finite() {
        return Err("the bounds must be finite");
    }
    if from == to {
        return Err("the bounds must differ");
    }
    let (low, high) = (from.min(to), from.max(to));
    let bucket = if x < low {
        0
    } else if x >= high {
        count
            .checked_add(1)
            .ok_or("the bucket is out of the range of BIGINT")?
    } else {
        // `as` saturates, as the cast of Java does.
        (count as f64 * (x - low) / (high - low) + 1.0) as i64
    };
    Ok(if from > to {
        count - bucket + 1
    } else {
        bucket
    })
}
