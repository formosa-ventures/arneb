//! Built-in math scalar functions.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arneb_planner::analyzer::{integral_decimal_type, modulo_type};
use arneb_sql_parser::ast::BinaryOp;
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
};
use arrow::datatypes::{DataType as ArrowDataType, Decimal128Type, Float64Type, Int64Type};

use super::args::{check_arity, float64, int64, invalid};
use super::registry::ScalarFunction;
use crate::aggregate::div_round_half_up;
use crate::approx_distinct::Sketch;
use crate::expression::evaluate_binary_op;

/// Return all built-in math functions.
pub(crate) fn all_math_functions() -> Vec<Arc<dyn ScalarFunction>> {
    vec![
        Arc::new(AbsFunction),
        Arc::new(RoundFunction),
        Arc::new(CeilFunction),
        Arc::new(FloorFunction),
        Arc::new(ModFunction),
        Arc::new(PowerFunction),
        // Trino batch 1 (trino-functions-batch1)
        unary_f64("SQRT", f64::sqrt),
        unary_f64("CBRT", f64::cbrt),
        unary_f64("EXP", f64::exp),
        unary_f64("LN", f64::ln),
        unary_f64("LOG2", f64::log2),
        unary_f64("LOG10", f64::log10),
        unary_f64("DEGREES", f64::to_degrees),
        unary_f64("RADIANS", f64::to_radians),
        unary_f64("SIN", f64::sin),
        unary_f64("COS", f64::cos),
        unary_f64("TAN", f64::tan),
        unary_f64("ASIN", f64::asin),
        unary_f64("ACOS", f64::acos),
        unary_f64("ATAN", f64::atan),
        unary_f64("SINH", f64::sinh),
        unary_f64("COSH", f64::cosh),
        unary_f64("TANH", f64::tanh),
        // log(b, x) = ln(x) / ln(b)
        binary_f64("LOG", |b, x| x.ln() / b.ln()),
        binary_f64("ATAN2", f64::atan2),
        constant_f64("PI", std::f64::consts::PI),
        constant_f64("E", std::f64::consts::E),
        constant_f64("NAN", f64::NAN),
        constant_f64("INFINITY", f64::INFINITY),
        f64_predicate("IS_NAN", f64::is_nan),
        f64_predicate("IS_FINITE", f64::is_finite),
        f64_predicate("IS_INFINITE", f64::is_infinite),
        Arc::new(SignFunction),
        Arc::new(TruncateFunction),
        Arc::new(RandomFunction),
        Arc::new(DecimalAvgFunction),
        Arc::new(ApproxSetCardinality),
    ]
}

fn as_f64_array(arr: &ArrayRef) -> Result<Float64Array, ExecutionError> {
    // Try to cast to Float64 for uniform handling
    match arr.data_type() {
        ArrowDataType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().clone()),
        _ => {
            let casted = arrow::compute::cast(arr, &ArrowDataType::Float64).map_err(|e| {
                ExecutionError::InvalidOperation(format!("cannot cast to Float64: {e}"))
            })?;
            Ok(casted
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .clone())
        }
    }
}

fn is_integer_arrow(dt: &ArrowDataType) -> bool {
    matches!(
        dt,
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
    )
}

fn is_integer_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

/// `ABS` returns an integer or DECIMAL argument's own type, as in Trino
/// (`abs(x) → [same as input]`), and DOUBLE otherwise.
fn abs_type(arg_types: &[DataType]) -> DataType {
    match arg_types.first() {
        Some(t @ DataType::Decimal128 { .. }) => t.clone(),
        Some(t) if is_integer_type(t) => t.clone(),
        _ => DataType::Float64,
    }
}

/// `CEIL`, `FLOOR` and one-argument `ROUND` keep an integer argument's
/// type, turn `DECIMAL(p, s)` into Trino's `DECIMAL(p - s + min(s, 1), 0)`
/// and return DOUBLE otherwise.
fn integral_type(arg_types: &[DataType]) -> DataType {
    match arg_types.first() {
        Some(DataType::Decimal128 { precision, scale }) => {
            integral_decimal_type(*precision, *scale)
        }
        Some(t) if is_integer_type(t) => t.clone(),
        _ => DataType::Float64,
    }
}

/// `abs` of a signed integer array in its own width. The smallest value
/// has no positive counterpart, so it is an error, as in Trino.
fn integer_abs(arr: &ArrayRef) -> Result<Option<ArrayRef>, ExecutionError> {
    macro_rules! abs_of {
        ($ty:ty, $sql:literal) => {{
            let a = arr.as_primitive::<$ty>();
            let out: arrow::array::PrimitiveArray<$ty> = a.try_unary(|x| {
                x.checked_abs().ok_or_else(|| {
                    ExecutionError::InvalidOperation(format!(
                        "Value {x} is out of range for abs({})",
                        $sql
                    ))
                })
            })?;
            Ok(Some(Arc::new(out) as ArrayRef))
        }};
    }
    match arr.data_type() {
        ArrowDataType::Int8 => abs_of!(arrow::datatypes::Int8Type, "tinyint"),
        ArrowDataType::Int16 => abs_of!(arrow::datatypes::Int16Type, "smallint"),
        ArrowDataType::Int32 => abs_of!(arrow::datatypes::Int32Type, "integer"),
        ArrowDataType::Int64 => abs_of!(Int64Type, "bigint"),
        ArrowDataType::Decimal128(..) => {
            // A valid DECIMAL(p <= 38) is below 10^38 in magnitude, so its
            // absolute value fits the same precision and scale.
            let a = arr.as_primitive::<Decimal128Type>();
            let out = a
                .try_unary::<_, Decimal128Type, _>(|x| {
                    x.checked_abs().ok_or_else(|| {
                        ExecutionError::InvalidOperation(format!(
                            "Value {x} is out of range for abs(decimal)"
                        ))
                    })
                })?
                .with_data_type(arr.data_type().clone());
            Ok(Some(Arc::new(out)))
        }
        _ => Ok(None),
    }
}

/// `ceil` (`up`) or `floor` of a DECIMAL array, typed by [`integral_type`].
/// The result needs at most one digit more than the integer part, which
/// that type has, so it cannot overflow.
fn decimal_ceil_floor(arr: &ArrayRef, up: bool) -> Result<Option<ArrayRef>, ExecutionError> {
    let ArrowDataType::Decimal128(precision, scale) = *arr.data_type() else {
        return Ok(None);
    };
    if scale <= 0 {
        return Ok(Some(Arc::clone(arr)));
    }
    let factor = 10i128.pow(scale as u32);
    let out = arr
        .as_primitive::<Decimal128Type>()
        .unary::<_, Decimal128Type>(|x| {
            let (q, r) = (x / factor, x % factor);
            if up && r > 0 {
                q + 1
            } else if !up && r < 0 {
                q - 1
            } else {
                q
            }
        });
    let DataType::Decimal128 { precision, scale } = integral_decimal_type(precision, scale) else {
        unreachable!("integral_decimal_type returns a decimal")
    };
    let out = out
        .with_precision_and_scale(precision, scale)
        .map_err(|e| ExecutionError::InvalidOperation(format!("decimal ceil/floor: {e}")))?;
    Ok(Some(Arc::new(out)))
}

/// `round(x, d)` of a signed integer array, in its own width, as in Trino:
/// `d >= 0` keeps `x`; `d < 0` rounds half away from zero to a multiple of
/// `10^-d`. A multiple beyond BIGINT (`d <= -19`) or a result outside the
/// type is an error. NULL `x` or `d` gives NULL.
fn integer_round(
    arr: &ArrayRef,
    decimals: Option<&Int64Array>,
) -> Result<Option<ArrayRef>, ExecutionError> {
    fn round_i64(x: i64, d: i64, sql: &str) -> Result<i64, ExecutionError> {
        if d >= 0 {
            return Ok(x);
        }
        let out_of_range = || {
            ExecutionError::InvalidOperation(format!(
                "Value {x} is out of range for round({sql}, {d})"
            ))
        };
        let factor = u32::try_from(d.unsigned_abs())
            .ok()
            .and_then(|n| 10i64.checked_pow(n))
            .ok_or_else(out_of_range)?;
        let (q, r) = (x / factor, x % factor);
        // `r` has the sign of `x`; `|r| >= factor / 2` rounds away from 0.
        let q = if r.unsigned_abs() * 2 >= factor as u64 {
            q + x.signum()
        } else {
            q
        };
        q.checked_mul(factor).ok_or_else(out_of_range)
    }
    macro_rules! round_of {
        ($ty:ty, $sql:literal) => {{
            let Some(decimals) = decimals else {
                return Ok(Some(Arc::clone(arr)));
            };
            let a = arr.as_primitive::<$ty>();
            let out: arrow::array::PrimitiveArray<$ty> = a
                .iter()
                .zip(decimals.iter())
                .map(|(x, d)| match (x, d) {
                    (Some(x), Some(d)) => {
                        let rounded = round_i64(x.into(), d, $sql)?;
                        rounded.try_into().map(Some).map_err(|_| {
                            ExecutionError::InvalidOperation(format!(
                                "Value {rounded} is out of range for {}",
                                $sql
                            ))
                        })
                    }
                    _ => Ok(None),
                })
                .collect::<Result<_, ExecutionError>>()?;
            Ok(Some(Arc::new(out) as ArrayRef))
        }};
    }
    match arr.data_type() {
        ArrowDataType::Int8 => round_of!(arrow::datatypes::Int8Type, "tinyint"),
        ArrowDataType::Int16 => round_of!(arrow::datatypes::Int16Type, "smallint"),
        ArrowDataType::Int32 => round_of!(arrow::datatypes::Int32Type, "integer"),
        ArrowDataType::Int64 => round_of!(Int64Type, "bigint"),
        _ => Ok(None),
    }
}

/// `ceil` / `floor` of a signed integer array: the array itself.
fn is_signed_integer_arrow(dt: &ArrowDataType) -> bool {
    matches!(
        dt,
        ArrowDataType::Int8 | ArrowDataType::Int16 | ArrowDataType::Int32 | ArrowDataType::Int64
    )
}

// -- Unary DOUBLE -> DOUBLE (sqrt, ln, sin, ...) --

/// `name(x) -> double`. The argument is cast to DOUBLE (integers and
/// decimals included) and the function is applied with Arrow's
/// vectorised `unary` kernel; NULL in → NULL out. Domain errors follow
/// IEEE-754 exactly like Trino (which delegates to `java.lang.Math`):
/// `sqrt(-1)` and `ln(-1)` are NaN, `ln(0)` is -Infinity.
#[derive(Debug)]
struct UnaryF64Function {
    name: &'static str,
    f: fn(f64) -> f64,
}

fn unary_f64(name: &'static str, f: fn(f64) -> f64) -> Arc<dyn ScalarFunction> {
    Arc::new(UnaryF64Function { name, f })
}

impl ScalarFunction for UnaryF64Function {
    fn name(&self) -> &str {
        self.name
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Float64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name, args, 1, 1)?;
        let x = float64(&args[0], self.name)?;
        Ok(Arc::new(x.unary::<_, Float64Type>(self.f)))
    }
}

// -- Binary DOUBLE x DOUBLE -> DOUBLE (log(b, x), atan2) --

#[derive(Debug)]
struct BinaryF64Function {
    name: &'static str,
    f: fn(f64, f64) -> f64,
}

fn binary_f64(name: &'static str, f: fn(f64, f64) -> f64) -> Arc<dyn ScalarFunction> {
    Arc::new(BinaryF64Function { name, f })
}

impl ScalarFunction for BinaryF64Function {
    fn name(&self) -> &str {
        self.name
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Float64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name, args, 2, 2)?;
        let a = float64(&args[0], self.name)?;
        let b = float64(&args[1], self.name)?;
        let out: Float64Array = arrow::compute::binary(&a, &b, self.f)?;
        Ok(Arc::new(out))
    }
}

// -- Nullary constants (pi(), e(), nan(), infinity()) --

#[derive(Debug)]
struct ConstantF64Function {
    name: &'static str,
    value: f64,
}

fn constant_f64(name: &'static str, value: f64) -> Arc<dyn ScalarFunction> {
    Arc::new(ConstantF64Function { name, value })
}

impl ScalarFunction for ConstantF64Function {
    fn name(&self) -> &str {
        self.name
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Float64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        self.invoke(args, 1)
    }
    fn invoke(&self, args: &[ArrayRef], num_rows: usize) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name, args, 0, 0)?;
        Ok(Arc::new(Float64Array::from_value(self.value, num_rows)))
    }
}

// -- DOUBLE predicates (is_nan, is_finite, is_infinite) --

#[derive(Debug)]
struct F64PredicateFunction {
    name: &'static str,
    f: fn(f64) -> bool,
}

fn f64_predicate(name: &'static str, f: fn(f64) -> bool) -> Arc<dyn ScalarFunction> {
    Arc::new(F64PredicateFunction { name, f })
}

impl ScalarFunction for F64PredicateFunction {
    fn name(&self) -> &str {
        self.name
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Boolean)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name, args, 1, 1)?;
        let x = float64(&args[0], self.name)?;
        Ok(Arc::new(BooleanArray::from_unary(&x, self.f)))
    }
}

// -- SIGN --

/// `sign(x)`: -1, 0 or 1 (NaN for NaN). Integer inputs return BIGINT,
/// everything else returns DOUBLE. Trino returns `decimal(1,0)` for a
/// DECIMAL input; arneb returns DOUBLE there (same numeric value).
#[derive(Debug)]
struct SignFunction;

impl ScalarFunction for SignFunction {
    fn name(&self) -> &str {
        "SIGN"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match arg_types.first() {
            Some(t) if is_integer_type(t) => DataType::Int64,
            _ => DataType::Float64,
        })
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("SIGN", args, 1, 1)?;
        if is_integer_arrow(args[0].data_type()) {
            let x = int64(&args[0], "SIGN")?;
            return Ok(Arc::new(x.unary::<_, Int64Type>(i64::signum)));
        }
        let x = float64(&args[0], "SIGN")?;
        Ok(Arc::new(x.unary::<_, Float64Type>(|v| {
            if v == 0.0 || v.is_nan() {
                v
            } else {
                v.signum()
            }
        })))
    }
}

// -- TRUNCATE --

/// `truncate(x)` removes the fractional part (rounds toward zero);
/// `truncate(x, n)` keeps `n` decimal places (negative `n` zeroes
/// digits left of the decimal point). Integer inputs return BIGINT,
/// everything else DOUBLE. Trino only defines the 2-argument form for
/// DECIMAL and returns DECIMAL there; arneb returns DOUBLE.
#[derive(Debug)]
struct TruncateFunction;

impl ScalarFunction for TruncateFunction {
    fn name(&self) -> &str {
        "TRUNCATE"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(match arg_types.first() {
            Some(t) if is_integer_type(t) => DataType::Int64,
            _ => DataType::Float64,
        })
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("TRUNCATE", args, 1, 2)?;
        if is_integer_arrow(args[0].data_type()) {
            let x = int64(&args[0], "TRUNCATE")?;
            if args.len() == 1 {
                return Ok(Arc::new(x));
            }
            let n = int64(&args[1], "TRUNCATE")?;
            let out: Int64Array = arrow::compute::binary(&x, &n, |v, n| {
                if n >= 0 {
                    v
                } else {
                    match 10i64.checked_pow(n.unsigned_abs() as u32) {
                        Some(factor) => v / factor * factor,
                        None => 0,
                    }
                }
            })?;
            return Ok(Arc::new(out));
        }
        let x = float64(&args[0], "TRUNCATE")?;
        if args.len() == 1 {
            return Ok(Arc::new(x.unary::<_, Float64Type>(f64::trunc)));
        }
        let n = int64(&args[1], "TRUNCATE")?;
        let out: Float64Array = arrow::compute::binary(&x, &n, |v, n| {
            let factor = 10f64.powi(n as i32);
            (v * factor).trunc() / factor
        })?;
        Ok(Arc::new(out))
    }
}

// -- RANDOM / RAND --

thread_local! {
    static RNG_STATE: std::cell::Cell<u64> = std::cell::Cell::new(seed_rng());
}

fn seed_rng() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    // Mix in a per-thread stack address so threads seeded in the same
    // nanosecond still diverge.
    let local = 0u8;
    nanos ^ (&local as *const u8 as u64).rotate_left(32) ^ 0x9E37_79B9_7F4A_7C15
}

/// SplitMix64 step — small, fast, statistically solid non-crypto PRNG.
fn next_u64() -> u64 {
    RNG_STATE.with(|s| {
        let mut z = s.get().wrapping_add(0x9E37_79B9_7F4A_7C15);
        s.set(z);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    })
}

/// `random()` / `rand()`: a pseudo-random DOUBLE in `[0.0, 1.0)`, a
/// fresh value per row. `random(n)`: a pseudo-random BIGINT in
/// `[0, n)`; `n <= 0` is an error (as in Trino). Not cryptographically
/// secure. Trino's `random(n)` returns the type of `n`; arneb always
/// returns BIGINT.
#[derive(Debug)]
struct RandomFunction;

impl ScalarFunction for RandomFunction {
    fn name(&self) -> &str {
        "RANDOM"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(if arg_types.is_empty() {
            DataType::Float64
        } else {
            DataType::Int64
        })
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let len = args.first().map_or(1, |a| a.len());
        self.invoke(args, len)
    }
    fn invoke(&self, args: &[ArrayRef], num_rows: usize) -> Result<ArrayRef, ExecutionError> {
        check_arity("RANDOM", args, 0, 1)?;
        if args.is_empty() {
            let values: Vec<f64> = (0..num_rows)
                .map(|_| (next_u64() >> 11) as f64 * (1.0 / (1u64 << 53) as f64))
                .collect();
            return Ok(Arc::new(Float64Array::from(values)));
        }
        let bound = int64(&args[0], "RANDOM")?;
        let out: Int64Array = bound.try_unary::<_, Int64Type, ExecutionError>(|n| {
            if n <= 0 {
                return Err(invalid("RANDOM: bound must be positive"));
            }
            Ok((next_u64() % n as u64) as i64)
        })?;
        Ok(Arc::new(out))
    }
}

/// `__decimal_avg(sum, count)`: internal, planted by the fragmenter when it
/// splits an AVG over a DECIMAL into a SUM and a COUNT. It divides and rounds
/// as the AVG accumulator does, at the sum's scale; NULL when there was
/// nothing to average.
#[derive(Debug)]
struct DecimalAvgFunction;

impl ScalarFunction for DecimalAvgFunction {
    fn name(&self) -> &str {
        "__DECIMAL_AVG"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        match arg_types {
            [sum @ DataType::Decimal128 { .. }, _] => Ok(sum.clone()),
            _ => Err(invalid("__decimal_avg requires a DECIMAL sum and a count")),
        }
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__decimal_avg", args, 2, 2)?;
        let ArrowDataType::Decimal128(precision, scale) = *args[0].data_type() else {
            return Err(invalid(format!(
                "__decimal_avg requires a DECIMAL sum, got {}",
                args[0].data_type()
            )));
        };
        let counts = int64(&args[1], "__decimal_avg")?;
        let averages: Decimal128Array = args[0]
            .as_primitive::<Decimal128Type>()
            .iter()
            .zip(counts.iter())
            .map(|(sum, count)| {
                let count = count.filter(|&n| n > 0)?;
                Some(div_round_half_up(sum?, i128::from(count)))
            })
            .collect();
        Ok(Arc::new(
            averages.with_precision_and_scale(precision, scale)?,
        ))
    }
}

/// `__approx_set_cardinality(sketch)`: internal, planted by the fragmenter
/// when it splits an `approx_distinct`. A group without values has no sketch
/// and counts 0.
#[derive(Debug)]
struct ApproxSetCardinality;

impl ScalarFunction for ApproxSetCardinality {
    fn name(&self) -> &str {
        "__APPROX_SET_CARDINALITY"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Int64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__approx_set_cardinality", args, 1, 1)?;
        if *args[0].data_type() == ArrowDataType::Null {
            return Ok(Arc::new(Int64Array::from(vec![0; args[0].len()])));
        }
        let sketches = args[0]
            .as_binary_opt::<i32>()
            .ok_or_else(|| invalid("__approx_set_cardinality requires a sketch"))?;
        let counts = sketches
            .iter()
            .map(|sketch| match sketch {
                Some(bytes) => Sketch::from_bytes(bytes).map(|s| s.cardinality()),
                None => Ok(0),
            })
            .collect::<Result<Vec<i64>, _>>()?;
        Ok(Arc::new(Int64Array::from(counts)))
    }
}

// -- ABS --

#[derive(Debug)]
struct AbsFunction;

impl ScalarFunction for AbsFunction {
    fn name(&self) -> &str {
        "ABS"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        if arg_types.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "ABS requires 1 argument".to_string(),
            ));
        }
        Ok(abs_type(arg_types))
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        if args.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "ABS requires 1 argument".to_string(),
            ));
        }
        if let Some(out) = integer_abs(&args[0])? {
            return Ok(out);
        }
        let arr = as_f64_array(&args[0])?;
        let result: Float64Array = arr.iter().map(|v| v.map(|x| x.abs())).collect();
        Ok(Arc::new(result))
    }
}

// -- ROUND --

#[derive(Debug)]
struct RoundFunction;

impl ScalarFunction for RoundFunction {
    fn name(&self) -> &str {
        "ROUND"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        match arg_types.first() {
            Some(DataType::Decimal128 { precision, scale }) if arg_types.len() > 1 => {
                Ok(DataType::Decimal128 {
                    precision: precision.saturating_add(1).min(38),
                    scale: *scale,
                })
            }
            _ => Ok(integral_type(arg_types)),
        }
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        if args.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "ROUND requires at least 1 argument".to_string(),
            ));
        }
        let decimal_values = if args.len() > 1 {
            if !matches!(
                args[1].data_type(),
                ArrowDataType::Int32 | ArrowDataType::Int64 | ArrowDataType::Null
            ) {
                return Err(ExecutionError::InvalidOperation(
                    "ROUND decimals must be integer".to_string(),
                ));
            }
            let casted = arrow::compute::cast(&args[1], &ArrowDataType::Int64).map_err(|e| {
                ExecutionError::InvalidOperation(format!("ROUND decimals must be integer: {e}"))
            })?;
            Some(
                casted
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone(),
            )
        } else {
            None
        };
        let decimals = decimal_values.as_ref();

        if let Some(out) = integer_round(&args[0], decimals)? {
            return Ok(out);
        }

        if let ArrowDataType::Decimal128(precision, scale) = args[0].data_type() {
            let arr = args[0].as_any().downcast_ref::<Decimal128Array>().unwrap();
            let input_types = if args.len() > 1 {
                vec![
                    DataType::Decimal128 {
                        precision: *precision,
                        scale: *scale,
                    },
                    DataType::Int64,
                ]
            } else {
                vec![DataType::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                }]
            };
            let result_type = self.return_type(&input_types)?;
            let DataType::Decimal128 {
                precision: output_precision,
                scale: output_scale,
            } = result_type
            else {
                unreachable!()
            };
            let values: Vec<Option<i128>> = (0..arr.len())
                .map(|i| {
                    if arr.is_null(i) || decimals.is_some_and(|d| d.is_null(i)) {
                        return Ok(None);
                    }
                    let places = decimals.map_or(0, |d| d.value(i));
                    let shift = *scale as i128 - places as i128;
                    let value = arr.value(i);
                    if shift <= 0 {
                        return Ok(Some(value));
                    }
                    if shift > 38 {
                        return Ok(Some(0));
                    }
                    let factor = 10i128.pow(shift as u32);
                    let quotient = value / factor;
                    let remainder = value % factor;
                    let rounded = quotient
                        + if remainder.abs() >= factor / 2 {
                            value.signum()
                        } else {
                            0
                        };
                    let result = if decimals.is_some() {
                        rounded.checked_mul(factor)
                    } else {
                        Some(rounded)
                    };
                    result.map(Some).ok_or_else(|| {
                        ExecutionError::InvalidOperation("ROUND decimal overflow".to_string())
                    })
                })
                .collect::<Result<_, _>>()?;
            let result = Decimal128Array::from(values)
                .with_precision_and_scale(output_precision, output_scale)
                .map_err(|e| ExecutionError::InvalidOperation(format!("ROUND decimal: {e}")))?;
            return Ok(Arc::new(result));
        }

        let arr = as_f64_array(&args[0])?;

        let result: Float64Array = (0..arr.len())
            .map(|i| {
                if arr.is_null(i) {
                    return None;
                }
                let val = arr.value(i);
                let d = match decimals {
                    Some(da) if !da.is_null(i) => da.value(i),
                    _ => 0,
                };
                let factor = 10f64.powi(d as i32);
                Some((val * factor).round() / factor)
            })
            .collect();
        Ok(Arc::new(result))
    }
}

// -- CEIL --

#[derive(Debug)]
struct CeilFunction;

impl ScalarFunction for CeilFunction {
    fn name(&self) -> &str {
        "CEIL"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(integral_type(arg_types))
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        if args.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "CEIL requires 1 argument".to_string(),
            ));
        }
        if is_signed_integer_arrow(args[0].data_type()) {
            return Ok(Arc::clone(&args[0]));
        }
        if let Some(out) = decimal_ceil_floor(&args[0], true)? {
            return Ok(out);
        }
        let arr = as_f64_array(&args[0])?;
        let result: Float64Array = arr.iter().map(|v| v.map(|x| x.ceil())).collect();
        Ok(Arc::new(result))
    }
}

// -- FLOOR --

#[derive(Debug)]
struct FloorFunction;

impl ScalarFunction for FloorFunction {
    fn name(&self) -> &str {
        "FLOOR"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(integral_type(arg_types))
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        if args.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "FLOOR requires 1 argument".to_string(),
            ));
        }
        if is_signed_integer_arrow(args[0].data_type()) {
            return Ok(Arc::clone(&args[0]));
        }
        if let Some(out) = decimal_ceil_floor(&args[0], false)? {
            return Ok(out);
        }
        let arr = as_f64_array(&args[0])?;
        let result: Float64Array = arr.iter().map(|v| v.map(|x| x.floor())).collect();
        Ok(Arc::new(result))
    }
}

// -- MOD --

/// `mod(a, b)` is `a % b`, evaluated by the operator's own kernel. Type
/// coercion gives the arguments the types of that operator's operands.
#[derive(Debug)]
struct ModFunction;

impl ScalarFunction for ModFunction {
    fn name(&self) -> &str {
        "MOD"
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        let [a, b] = arg_types else {
            return Err(invalid("MOD requires 2 arguments"));
        };
        modulo_type(a, b)
            .ok_or_else(|| invalid(format!("MOD does not take arguments of types {a} and {b}")))
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        let [a, b] = args else {
            return Err(invalid("MOD requires 2 arguments"));
        };
        evaluate_binary_op(a, &BinaryOp::Modulo, b)
    }
}

// -- POWER --

#[derive(Debug)]
struct PowerFunction;

impl ScalarFunction for PowerFunction {
    fn name(&self) -> &str {
        "POWER"
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Float64)
    }
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        if args.len() < 2 {
            return Err(ExecutionError::InvalidOperation(
                "POWER requires 2 arguments".to_string(),
            ));
        }
        let base = as_f64_array(&args[0])?;
        let exp = as_f64_array(&args[1])?;
        let result: Float64Array = (0..base.len())
            .map(|i| {
                if base.is_null(i) || exp.is_null(i) {
                    None
                } else {
                    Some(base.value(i).powf(exp.value(i)))
                }
            })
            .collect();
        Ok(Arc::new(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::Int32Type;

    fn make_f64(vals: &[Option<f64>]) -> ArrayRef {
        Arc::new(Float64Array::from(vals.to_vec()))
    }

    fn make_i64(vals: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(vals.to_vec()))
    }

    /// Every average equals the one the AVG accumulators compute from the
    /// rows, however the rows were spread over tasks that sum and count.
    #[test]
    fn decimal_avg_of_partial_sums_equals_the_avg_accumulators() {
        use crate::aggregate::{
            Accumulator, AvgAccumulator, CountAccumulator, GroupedAccumulator,
            GroupedAvgAccumulator, SumAccumulator,
        };
        use arneb_common::types::ScalarValue;

        const PRECISION: u8 = 20;
        const SCALE: i8 = 2;
        let decimals = |values: Vec<Option<i128>>, precision: u8| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(precision, SCALE)
                    .unwrap(),
            )
        };
        let unscaled = |value: ScalarValue, expected_precision: u8| match value {
            ScalarValue::Null => None,
            ScalarValue::Decimal128 {
                value,
                precision,
                scale: SCALE,
            } if precision == expected_precision => Some(value),
            other => panic!("unexpected decimal {other:?}"),
        };
        let evaluate = |acc: &mut dyn Accumulator, values: &ArrayRef| {
            acc.update_batch(values).unwrap();
            acc.evaluate().unwrap()
        };

        let widest = 10i128.pow(u32::from(PRECISION)) - 1;
        // 12499 / 25000 = 0.49996 rounds to 0, but to 1 when it is rounded
        // to four digits (0.5000) on the way.
        let mut below_half = vec![Some(0); 24_999];
        below_half.push(Some(12_499));
        let cases: Vec<Vec<Vec<Option<i128>>>> = vec![
            vec![vec![Some(1)], vec![Some(2)]],
            vec![vec![Some(-1)], vec![Some(-2)]],
            vec![vec![Some(1), None], vec![Some(0), Some(0)]],
            vec![vec![Some(-4), Some(-1)], vec![Some(0)]],
            vec![vec![Some(5)], vec![Some(-5)]],
            // A task without a value, a task without rows, no value at all.
            vec![vec![None, None], vec![Some(7), Some(8)]],
            vec![vec![], vec![Some(-7), Some(-8)]],
            vec![vec![None], vec![None, None]],
            vec![vec![], vec![]],
            vec![vec![Some(widest); 3], vec![Some(widest - 1)]],
            vec![vec![Some(-widest); 2], vec![Some(1 - widest)]],
            vec![below_half.clone(), vec![]],
            vec![below_half.iter().map(|v| v.map(|v| -v)).collect()],
        ];
        for tasks in cases {
            let rows = decimals(tasks.concat(), PRECISION);
            let expected = evaluate(&mut AvgAccumulator::new(), &rows);
            let mut grouped = GroupedAvgAccumulator::new();
            grouped.ensure_capacity(1);
            grouped.add_input(&vec![0; rows.len()], &rows).unwrap();
            assert_eq!(grouped.evaluate(0).unwrap(), expected);

            // Each task's partial row, then the final SUM of both columns.
            let (mut sums, mut counts) = (Vec::new(), Vec::new());
            for rows in &tasks {
                let rows = decimals(rows.clone(), PRECISION);
                sums.push(unscaled(evaluate(&mut SumAccumulator::new(), &rows), 38));
                match evaluate(&mut CountAccumulator::new(), &rows) {
                    ScalarValue::Int64(count) => counts.push(Some(count)),
                    other => panic!("unexpected count {other:?}"),
                }
            }
            let sum = evaluate(&mut SumAccumulator::new(), &decimals(sums, 38));
            let ScalarValue::Int64(count) =
                evaluate(&mut SumAccumulator::new(), &make_i64(&counts))
            else {
                panic!("the final count is a BIGINT");
            };
            let average = DecimalAvgFunction
                .evaluate(&[
                    decimals(vec![unscaled(sum, 38)], 38),
                    make_i64(&[Some(count)]),
                ])
                .unwrap();
            assert_eq!(average.data_type(), &ArrowDataType::Decimal128(38, SCALE));
            let average = average.as_primitive::<Decimal128Type>();
            assert_eq!(
                average.iter().next().unwrap(),
                unscaled(expected, PRECISION)
            );
        }
    }

    #[test]
    fn decimal_avg_of_no_rows_is_null_and_needs_a_decimal_sum() {
        let sums: ArrayRef = Arc::new(
            Decimal128Array::from(vec![None, Some(0), Some(5), None, Some(-5)])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let counts = make_i64(&[Some(0), Some(0), None, None, Some(2)]);
        let out = DecimalAvgFunction.evaluate(&[sums, counts]).unwrap();
        assert_eq!(
            out.as_primitive::<Decimal128Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![None, None, None, None, Some(-3)]
        );
        assert!(DecimalAvgFunction
            .evaluate(&[make_f64(&[Some(1.0)]), make_i64(&[Some(1)])])
            .is_err());
    }

    #[test]
    fn test_abs_float() {
        let f = AbsFunction;
        let result = f
            .evaluate(&[make_f64(&[Some(-3.5), Some(2.0), None])])
            .unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((arr.value(0) - 3.5).abs() < f64::EPSILON);
        assert!((arr.value(1) - 2.0).abs() < f64::EPSILON);
        assert!(arr.is_null(2));
    }

    #[test]
    fn test_abs_int() {
        let f = AbsFunction;
        let result = f.evaluate(&[make_i64(&[Some(-5), Some(3)])]).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 5);
        assert_eq!(arr.value(1), 3);
    }

    #[test]
    fn test_abs_int32() {
        let f = AbsFunction;
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(-10), Some(20)]));
        let result = f.evaluate(&[input]).unwrap();
        // INTEGER, the argument's own type, as in Trino.
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.values(), &[10, 20]);
    }

    fn dec(values: &[Option<i128>], precision: u8, scale: i8) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values.to_vec())
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        )
    }

    fn decs(a: &ArrayRef) -> (ArrowDataType, Vec<Option<i128>>) {
        let values = a.as_primitive::<Decimal128Type>().iter().collect();
        (a.data_type().clone(), values)
    }

    /// Every result is of the type `return_type` (and so the planner) gives.
    #[test]
    fn abs_ceil_floor_round_evaluate_to_their_return_type() {
        let i8s: ArrayRef = Arc::new(arrow::array::Int8Array::from(vec![Some(-15), None]));
        let i16s: ArrayRef = Arc::new(arrow::array::Int16Array::from(vec![Some(-15), None]));
        let i32s: ArrayRef = Arc::new(Int32Array::from(vec![Some(-15), None]));
        let i64s = make_i64(&[Some(-15), None]);
        let digits = make_i64(&[Some(-1), Some(-1)]);
        let inputs = [
            i8s,
            i16s,
            i32s,
            i64s,
            dec(&[Some(-150), None], 5, 2),
            dec(&[Some(-150), None], 38, 38),
            dec(&[Some(-150), None], 5, 0),
            dec(&[Some(-150), None], 5, -2),
            make_f64(&[Some(-1.5), None]),
        ];
        let functions: [&dyn ScalarFunction; 4] =
            [&AbsFunction, &CeilFunction, &FloorFunction, &RoundFunction];
        for input in &inputs {
            let arg_type = DataType::try_from(input.data_type().clone()).unwrap();
            for f in functions {
                let out = f.evaluate(std::slice::from_ref(input)).unwrap();
                let expected = f.return_type(std::slice::from_ref(&arg_type)).unwrap();
                assert_eq!(
                    out.data_type(),
                    &ArrowDataType::from(expected),
                    "{}({arg_type:?})",
                    f.name()
                );
            }
            let out = RoundFunction
                .evaluate(&[Arc::clone(input), Arc::clone(&digits)])
                .unwrap();
            let expected = RoundFunction
                .return_type(&[arg_type.clone(), DataType::Int64])
                .unwrap();
            assert_eq!(
                out.data_type(),
                &ArrowDataType::from(expected),
                "ROUND({arg_type:?}, d)"
            );
        }
    }

    #[test]
    fn decimal_abs_ceil_floor_round_keep_a_decimal() {
        let input = dec(&[Some(-150), Some(151), Some(-1), Some(0), None], 5, 2);
        let abs = AbsFunction.evaluate(std::slice::from_ref(&input)).unwrap();
        assert_eq!(
            decs(&abs),
            (
                ArrowDataType::Decimal128(5, 2),
                vec![Some(150), Some(151), Some(1), Some(0), None]
            )
        );
        let ceil = CeilFunction.evaluate(std::slice::from_ref(&input)).unwrap();
        assert_eq!(
            decs(&ceil),
            (
                ArrowDataType::Decimal128(4, 0),
                vec![Some(-1), Some(2), Some(0), Some(0), None]
            )
        );
        let floor = FloorFunction
            .evaluate(std::slice::from_ref(&input))
            .unwrap();
        assert_eq!(
            decs(&floor),
            (
                ArrowDataType::Decimal128(4, 0),
                vec![Some(-2), Some(1), Some(-1), Some(0), None]
            )
        );
        let round = RoundFunction.evaluate(&[input]).unwrap();
        assert_eq!(
            decs(&round),
            (
                ArrowDataType::Decimal128(4, 0),
                vec![Some(-2), Some(2), Some(0), Some(0), None]
            )
        );

        // The largest DECIMAL(38, s) values do not overflow.
        let max = 10i128.pow(38) - 1;
        let wide = dec(&[Some(-max), Some(max)], 38, 1);
        assert_eq!(
            decs(&AbsFunction.evaluate(std::slice::from_ref(&wide)).unwrap()).1,
            vec![Some(max), Some(max)]
        );
        let tenth = 10i128.pow(37);
        assert_eq!(
            decs(&CeilFunction.evaluate(std::slice::from_ref(&wide)).unwrap()),
            (
                ArrowDataType::Decimal128(38, 0),
                vec![Some(-tenth + 1), Some(tenth)]
            )
        );
        assert_eq!(
            decs(&FloorFunction.evaluate(&[wide]).unwrap()).1,
            vec![Some(-tenth), Some(tenth - 1)]
        );
        // A scale of 0 or below already holds whole numbers.
        let whole = dec(&[Some(-7)], 3, -1);
        let out = CeilFunction.evaluate(std::slice::from_ref(&whole)).unwrap();
        assert_eq!(decs(&out), decs(&whole));
        let out = RoundFunction
            .evaluate(std::slice::from_ref(&whole))
            .unwrap();
        assert_eq!(decs(&out), decs(&whole));
    }

    #[test]
    fn integer_round_keeps_the_type_and_checks_range() {
        let i32s =
            |v: &ArrayRef| -> Vec<Option<i32>> { v.as_primitive::<Int32Type>().iter().collect() };
        let input: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(-25),
            Some(25),
            Some(-24),
            Some(14),
            Some(7),
            None,
            Some(7),
        ]));
        let d = make_i64(&[
            Some(-1),
            Some(-1),
            Some(-1),
            Some(-1),
            Some(3),
            Some(-1),
            None,
        ]);
        let out = RoundFunction.evaluate(&[Arc::clone(&input), d]).unwrap();
        // Half away from zero, as in Trino; NULL places give NULL.
        assert_eq!(
            i32s(&out),
            vec![
                Some(-30),
                Some(30),
                Some(-20),
                Some(10),
                Some(7),
                None,
                None
            ]
        );
        let out = RoundFunction
            .evaluate(std::slice::from_ref(&input))
            .unwrap();
        assert_eq!(i32s(&out), i32s(&input));

        // Exact for BIGINT values a DOUBLE cannot hold.
        let out = RoundFunction
            .evaluate(&[
                make_i64(&[Some(9_007_199_254_740_993), Some(5_000_000_000_000_000_000)]),
                make_i64(&[Some(-1), Some(-18)]),
            ])
            .unwrap();
        assert_eq!(
            out.as_primitive::<Int64Type>().values(),
            &[9_007_199_254_740_990, 5_000_000_000_000_000_000]
        );

        let err = |arr: ArrayRef, d: i64| {
            RoundFunction
                .evaluate(&[arr, make_i64(&[Some(d)])])
                .unwrap_err()
                .to_string()
        };
        let tiny: ArrayRef = Arc::new(arrow::array::Int8Array::from(vec![125]));
        assert!(err(tiny, -1).contains("out of range for tinyint"));
        let int: ArrayRef = Arc::new(Int32Array::from(vec![i32::MAX]));
        assert!(err(int, -1).contains("out of range for integer"));
        assert!(err(make_i64(&[Some(i64::MAX)]), -1).contains("out of range for round(bigint, -1)"));
        assert!(err(make_i64(&[Some(i64::MIN)]), -1).contains("out of range for round(bigint, -1)"));
        // 10^19 is beyond BIGINT, so Trino rejects it whatever the value.
        assert!(err(make_i64(&[Some(0)]), -19).contains("out of range for round(bigint, -19)"));
        assert!(err(make_i64(&[Some(5)]), i64::MIN).contains("out of range for round(bigint"));
    }

    #[test]
    fn test_round() {
        let f = RoundFunction;
        let result = f
            .evaluate(&[
                make_f64(&[Some(3.456), Some(2.5), Some(-1.5)]),
                make_i64(&[Some(2), Some(0), Some(0)]),
            ])
            .unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((arr.value(0) - 3.46).abs() < 1e-10);
        assert!((arr.value(1) - 3.0).abs() < f64::EPSILON); // Rust rounds 2.5 to 2.0 (banker's) ... actually round() rounds to nearest even
        assert!((arr.value(2) - -2.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_ceil_floor() {
        let cf = CeilFunction;
        let result = cf.evaluate(&[make_f64(&[Some(2.3), Some(-1.7)])]).unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((arr.value(0) - 3.0).abs() < f64::EPSILON);
        assert!((arr.value(1) - -1.0).abs() < f64::EPSILON);

        let ff = FloorFunction;
        let result = ff.evaluate(&[make_f64(&[Some(2.3), Some(-1.7)])]).unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((arr.value(0) - 2.0).abs() < f64::EPSILON);
        assert!((arr.value(1) - -2.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_mod_function() {
        let f = ModFunction;
        let result = f
            .evaluate(&[
                make_f64(&[Some(10.0), Some(7.0), Some(-5.5), None]),
                make_f64(&[Some(3.0), Some(0.0), Some(2.0), Some(0.0)]),
            ])
            .unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(arr.value(0), 1.0);
        // By zero: NaN, as Trino's mod(double, double).
        assert!(arr.is_valid(1) && arr.value(1).is_nan());
        assert_eq!(arr.value(2), -1.5);
        assert!(arr.is_null(3));
    }

    /// BIGINT and DECIMAL stay exact: a DOUBLE does not hold every value of
    /// either (#591).
    #[test]
    fn mod_of_integers_and_decimals_is_exact() {
        let f = ModFunction;
        let result = f
            .evaluate(&[
                make_i64(&[
                    Some(i64::MAX),
                    Some(-9_007_199_254_740_993),
                    Some(i64::MIN),
                    None,
                ]),
                make_i64(&[Some(10), Some(2), Some(-1), Some(0)]),
            ])
            .unwrap();
        assert_eq!(result.data_type(), &ArrowDataType::Int64);
        assert_eq!(
            result
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), Some(-1), Some(0), None]
        );

        let decimal = |value: i128| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![value])
                    .with_precision_and_scale(19, 2)
                    .unwrap(),
            )
        };
        let result = f
            .evaluate(&[decimal(1_234_567_890_123_456_701), decimal(100)])
            .unwrap();
        assert_eq!(result.data_type(), &ArrowDataType::Decimal128(19, 2));
        assert_eq!(result.as_primitive::<Decimal128Type>().value(0), 1);

        let by_zero = f.evaluate(&[make_i64(&[Some(5)]), make_i64(&[Some(0)])]);
        assert!(by_zero.is_err(), "{by_zero:?}");
    }

    #[test]
    fn test_power() {
        let f = PowerFunction;
        let result = f
            .evaluate(&[
                make_f64(&[Some(2.0), Some(3.0), None]),
                make_f64(&[Some(3.0), Some(2.0), Some(1.0)]),
            ])
            .unwrap();
        let arr = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((arr.value(0) - 8.0).abs() < f64::EPSILON);
        assert!((arr.value(1) - 9.0).abs() < f64::EPSILON);
        assert!(arr.is_null(2));
    }

    // -- Trino batch 1 --

    fn by_name(name: &str) -> Arc<dyn ScalarFunction> {
        all_math_functions()
            .into_iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("no math function {name}"))
    }

    fn f64s(a: &ArrayRef) -> Vec<Option<f64>> {
        a.as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn unary_double_functions() {
        let cases: [(&str, f64, f64); 17] = [
            ("SQRT", 16.0, 4.0),
            ("CBRT", 27.0, 3.0),
            ("EXP", 0.0, 1.0),
            ("LN", std::f64::consts::E, 1.0),
            ("LOG2", 8.0, 3.0),
            ("LOG10", 1000.0, 3.0),
            ("DEGREES", std::f64::consts::PI, 180.0),
            ("RADIANS", 180.0, std::f64::consts::PI),
            ("SIN", 0.0, 0.0),
            ("COS", 0.0, 1.0),
            ("TAN", 0.0, 0.0),
            ("ASIN", 1.0, std::f64::consts::FRAC_PI_2),
            ("ACOS", 1.0, 0.0),
            ("ATAN", 0.0, 0.0),
            ("SINH", 0.0, 0.0),
            ("COSH", 0.0, 1.0),
            ("TANH", 0.0, 0.0),
        ];
        for (name, input, expected) in cases {
            let out = by_name(name)
                .evaluate(&[make_f64(&[Some(input), None])])
                .unwrap();
            let out = f64s(&out);
            assert!(close(out[0].unwrap(), expected), "{name}({input})");
            assert_eq!(out[1], None, "{name}(NULL)");
        }
    }

    #[test]
    fn unary_double_accepts_integers_and_follows_ieee_domain() {
        let out = by_name("SQRT")
            .evaluate(&[Arc::new(Int32Array::from(vec![9, -1]))])
            .unwrap();
        let out = f64s(&out);
        assert_eq!(out[0], Some(3.0));
        assert!(out[1].unwrap().is_nan(), "sqrt(-1) is NaN like Trino");
        let out = by_name("LN").evaluate(&[make_f64(&[Some(0.0)])]).unwrap();
        assert_eq!(f64s(&out)[0], Some(f64::NEG_INFINITY));
    }

    #[test]
    fn log_with_base_and_atan2() {
        let out = by_name("LOG")
            .evaluate(&[
                make_f64(&[Some(2.0), None]),
                make_f64(&[Some(8.0), Some(1.0)]),
            ])
            .unwrap();
        let out = f64s(&out);
        assert!(close(out[0].unwrap(), 3.0));
        assert_eq!(out[1], None);
        let out = by_name("ATAN2")
            .evaluate(&[make_f64(&[Some(1.0)]), make_f64(&[Some(1.0)])])
            .unwrap();
        assert!(close(f64s(&out)[0].unwrap(), std::f64::consts::FRAC_PI_4));
    }

    #[test]
    fn constants_fill_the_batch() {
        for (name, v) in [("PI", std::f64::consts::PI), ("E", std::f64::consts::E)] {
            let out = by_name(name).invoke(&[], 3).unwrap();
            assert_eq!(f64s(&out), vec![Some(v); 3], "{name}");
        }
        assert!(f64s(&by_name("NAN").invoke(&[], 1).unwrap())[0]
            .unwrap()
            .is_nan());
        assert_eq!(
            f64s(&by_name("INFINITY").invoke(&[], 1).unwrap())[0],
            Some(f64::INFINITY)
        );
    }

    #[test]
    fn float_predicates() {
        let input = make_f64(&[Some(1.0), Some(f64::NAN), Some(f64::INFINITY), None]);
        let check = |name: &str| -> Vec<Option<bool>> {
            by_name(name)
                .evaluate(std::slice::from_ref(&input))
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .iter()
                .collect()
        };
        assert_eq!(
            check("IS_NAN"),
            vec![Some(false), Some(true), Some(false), None]
        );
        assert_eq!(
            check("IS_FINITE"),
            vec![Some(true), Some(false), Some(false), None]
        );
        assert_eq!(
            check("IS_INFINITE"),
            vec![Some(false), Some(false), Some(true), None]
        );
    }

    #[test]
    fn sign_keeps_integers_integral() {
        let out = SignFunction
            .evaluate(&[make_i64(&[Some(-5), Some(0), Some(7), None])])
            .unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            out.iter().collect::<Vec<_>>(),
            vec![Some(-1), Some(0), Some(1), None]
        );
        let out = SignFunction
            .evaluate(&[make_f64(&[Some(-2.5), Some(0.0), Some(f64::NAN)])])
            .unwrap();
        let out = f64s(&out);
        assert_eq!(out[0], Some(-1.0));
        assert_eq!(out[1], Some(0.0), "sign(0.0) is 0, not 1");
        assert!(out[2].unwrap().is_nan());
    }

    #[test]
    fn truncate_semantics() {
        let out = TruncateFunction
            .evaluate(&[make_f64(&[Some(-3.7), Some(3.7), None])])
            .unwrap();
        assert_eq!(f64s(&out), vec![Some(-3.0), Some(3.0), None]);
        let out = TruncateFunction
            .evaluate(&[make_f64(&[Some(1.23456)]), make_i64(&[Some(2)])])
            .unwrap();
        assert!(close(f64s(&out)[0].unwrap(), 1.23));
        let out = TruncateFunction
            .evaluate(&[make_i64(&[Some(1234)]), make_i64(&[Some(-2)])])
            .unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.value(0), 1200);
    }

    #[test]
    fn random_ranges() {
        let out = RandomFunction.invoke(&[], 1000).unwrap();
        let vals = f64s(&out);
        assert_eq!(vals.len(), 1000);
        assert!(vals.iter().all(|v| (0.0..1.0).contains(&v.unwrap())));
        let distinct: std::collections::HashSet<u64> =
            vals.iter().map(|v| v.unwrap().to_bits()).collect();
        assert!(distinct.len() > 990, "values should differ per row");

        let out = RandomFunction
            .invoke(&[make_i64(&[Some(10); 500])], 500)
            .unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(out.iter().all(|v| (0..10).contains(&v.unwrap())));
        assert!(RandomFunction.invoke(&[make_i64(&[Some(0)])], 1).is_err());
    }
}
