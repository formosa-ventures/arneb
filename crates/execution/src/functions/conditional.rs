//! Conditional scalar functions: `GREATEST`, `LEAST`, and the internal one
//! behind `IS [NOT] DISTINCT FROM`.
//!
//! `IF(cond, a [, b])` is desugared to `CASE` by the SQL parser and
//! `TRY(expr)` is handled directly by the expression evaluator (it has
//! to observe evaluation errors of its argument), so neither lives in
//! the registry.

use std::sync::Arc;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::types::DataType;
use arneb_planner::analyzer::variadic_supertype;
use arrow::array::{
    make_array, make_comparator, Array, ArrayRef, AsArray, BooleanArray, GenericListArray,
    NullArray,
};
use arrow::buffer::NullBuffer;
use arrow::compute::kernels::{cmp, zip::zip};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType as ArrowDataType, Float32Type, Float64Type};

use super::args::{check_arity, invalid};
use super::registry::ScalarFunction;
use crate::expression::CHECKED_CAST;

/// Return all built-in conditional functions.
pub(crate) fn all_conditional_functions() -> Vec<Arc<dyn ScalarFunction>> {
    vec![
        Arc::new(ExtremumFunction { greatest: true }),
        Arc::new(ExtremumFunction { greatest: false }),
        Arc::new(SingleRowCheck),
        Arc::new(IsDistinctFrom),
        Arc::new(RecursionLimit),
    ]
}

/// `__single_row_check(rows, value)`: internal, planted by the planner when
/// it decorrelates a non-aggregate scalar subquery in a SELECT list. `rows`
/// is the number of subquery rows matching the outer row; the function
/// returns `value` unchanged and raises PostgreSQL's error when any row it
/// is evaluated on has more than one match. It sits in a `CASE` branch, so
/// it only sees the rows that take that branch.
#[derive(Debug)]
struct SingleRowCheck;

impl ScalarFunction for SingleRowCheck {
    fn name(&self) -> &str {
        "__SINGLE_ROW_CHECK"
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        match arg_types {
            [_, value] => Ok(value.clone()),
            _ => Err(invalid("__single_row_check requires 2 arguments")),
        }
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__single_row_check", args, 2, 2)?;
        let rows = arrow::compute::cast(&args[0], &arrow::datatypes::DataType::Int64)?;
        let rows = rows
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("cast to Int64");
        if rows.iter().any(|n| n.is_some_and(|n| n > 1)) {
            return Err(ExecutionError::InvalidOperation(
                "more than one row returned by a subquery used as an expression".to_string(),
            ));
        }
        Ok(args[1].clone())
    }
}

/// `__recursion_limit(depth)`: internal, planted by the planner over the
/// step after the last one a recursive query may take. Fails on any row.
#[derive(Debug)]
struct RecursionLimit;

impl ScalarFunction for RecursionLimit {
    fn name(&self) -> &str {
        "__RECURSION_LIMIT"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Boolean)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__recursion_limit", args, 1, 1)?;
        if args[0].is_empty() {
            return Ok(Arc::new(BooleanArray::from(Vec::<bool>::new())));
        }
        let depth = arrow::util::display::array_value_to_string(&args[0], 0)?;
        Err(ExecutionError::Data {
            kind: DataErrorKind::RecursionLimit,
            message: format!(
                "Recursion depth limit exceeded ({depth}). Use 'max_recursion_depth' session \
                 property to modify the limit."
            ),
        })
    }
}

/// `__is_distinct_from(a, b)`: internal, planted by the SQL parser for
/// `a IS [NOT] DISTINCT FROM b`. Never NULL: two NULLs are not distinct, and
/// neither are two NaNs. Type coercion gives both arguments one type.
#[derive(Debug)]
struct IsDistinctFrom;

impl ScalarFunction for IsDistinctFrom {
    fn name(&self) -> &str {
        "__IS_DISTINCT_FROM"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Boolean)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity("__is_distinct_from", args, 2, 2)?;
        let (left, right) = (one_float_form(&args[0]), one_float_form(&args[1]));
        if left.data_type() != right.data_type() {
            return Err(invalid(format!(
                "IS DISTINCT FROM: arguments of different types: {} and {}",
                left.data_type(),
                right.data_type()
            )));
        }
        let nested = left.data_type().is_nested() || left.data_type().is_null();
        let distinct = if nested {
            let compare = make_comparator(&left, &right, SortOptions::default())?;
            (0..left.len())
                .map(|row| Some(compare(row, row).is_ne()))
                .collect::<BooleanArray>()
        } else {
            cmp::distinct(&left, &right)?
        };
        Ok(Arc::new(distinct))
    }
}

/// `array` with one zero and one NaN in its floating-point values, those of
/// array elements included: Arrow compares the bits, which tell `-0.0` from
/// `0.0`.
fn one_float_form(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        ArrowDataType::Float32 => Arc::new(
            array
                .as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|v| if v.is_nan() { f32::NAN } else { v + 0.0 }),
        ),
        ArrowDataType::Float64 => Arc::new(
            array
                .as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|v| if v.is_nan() { f64::NAN } else { v + 0.0 }),
        ),
        ArrowDataType::List(field) => {
            let list = array.as_list::<i32>();
            Arc::new(GenericListArray::new(
                field.clone(),
                list.offsets().clone(),
                one_float_form(list.values()),
                list.nulls().cloned(),
            ))
        }
        _ => array.clone(),
    }
}

/// `GREATEST(v1, ..., vn)` / `LEAST(v1, ..., vn)`.
///
/// Trino semantics:
/// - All arguments are coerced to their common supertype, which is
///   also the return type (e.g. `greatest(int, bigint) -> bigint`,
///   `greatest(bigint, double) -> double`).
/// - The result is NULL if **any** argument is NULL.
///
/// NaN ordering follows Arrow's IEEE-754 total order (NaN sorts above
/// +Infinity), so `greatest(1.0, nan())` is NaN and `least(1.0, nan())`
/// is 1.0. Trino's NaN handling for these functions has changed across
/// releases; this is documented as a known edge-case difference.
#[derive(Debug)]
struct ExtremumFunction {
    greatest: bool,
}

impl ExtremumFunction {
    fn fn_name(&self) -> &'static str {
        if self.greatest {
            "GREATEST"
        } else {
            "LEAST"
        }
    }
}

impl ScalarFunction for ExtremumFunction {
    fn name(&self) -> &str {
        self.fn_name()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        if arg_types.is_empty() {
            return Err(invalid(format!(
                "{} requires at least 1 argument",
                self.fn_name()
            )));
        }
        variadic_supertype(arg_types).ok_or_else(|| {
            invalid(format!(
                "{}: arguments have no common type: {arg_types:?}",
                self.fn_name()
            ))
        })
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.fn_name(), args, 1, usize::MAX)?;
        let len = args[0].len();
        let arg_types = args
            .iter()
            .map(|a| DataType::try_from(a.data_type().clone()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| invalid(format!("{}: {e}", self.fn_name())))?;
        let target = self.return_type(&arg_types)?;
        if target == DataType::Null {
            return Ok(Arc::new(NullArray::new(len)));
        }
        let target: arrow::datatypes::DataType = target.into();
        let casted = args
            .iter()
            .map(|a| {
                if a.data_type() == &target {
                    Ok(a.clone())
                } else {
                    // A value that the common type cannot hold, such as
                    // 9999-12-31 in nanoseconds, is an error, not a NULL.
                    arrow::compute::cast_with_options(a, &target, &CHECKED_CAST)
                        .map_err(ExecutionError::from)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut acc = casted[0].clone();
        for next in &casted[1..] {
            // Pick `next` where it beats the accumulator; NULL comparisons
            // are irrelevant because the NULL mask is applied below.
            let take_next = if self.greatest {
                cmp::gt(next, &acc)?
            } else {
                cmp::lt(next, &acc)?
            };
            acc = zip(&take_next, next, &acc)?;
        }

        // NULL if any argument is NULL.
        let nulls = casted.iter().fold(None::<NullBuffer>, |acc, a| {
            NullBuffer::union(acc.as_ref(), a.logical_nulls().as_ref())
        });
        let data = acc.to_data().into_builder().nulls(nulls).build()?;
        Ok(make_array(data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};

    fn greatest() -> ExtremumFunction {
        ExtremumFunction { greatest: true }
    }
    fn least() -> ExtremumFunction {
        ExtremumFunction { greatest: false }
    }

    #[test]
    fn greatest_ints_with_null_propagation() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(5), None]));
        let b: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), Some(2), Some(9)]));
        let out = greatest().evaluate(&[a, b]).unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.value(0), 3);
        assert_eq!(out.value(1), 5);
        assert!(out.is_null(2), "any NULL argument yields NULL");
    }

    #[test]
    fn least_widens_mixed_numeric_types() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![1, 7]));
        let b: ArrayRef = Arc::new(Float64Array::from(vec![0.5, 9.0]));
        let f = least();
        assert_eq!(
            f.return_type(&[DataType::Int32, DataType::Float64])
                .unwrap(),
            DataType::Float64
        );
        let out = f.evaluate(&[a, b]).unwrap();
        let out = out.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(out.value(0), 0.5);
        assert_eq!(out.value(1), 7.0);
    }

    #[test]
    fn greatest_strings_and_three_args() {
        let a: ArrayRef = Arc::new(StringArray::from(vec!["apple", "kiwi"]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["banana", "fig"]));
        let c: ArrayRef = Arc::new(StringArray::from(vec!["cherry", "date"]));
        let out = greatest().evaluate(&[a, b, c]).unwrap();
        let out = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(out.value(0), "cherry");
        assert_eq!(out.value(1), "kiwi");
    }

    #[test]
    fn null_literal_argument_yields_null() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let b: ArrayRef = Arc::new(NullArray::new(2));
        let out = greatest().evaluate(&[a, b]).unwrap();
        assert_eq!(out.null_count(), 2);
    }

    #[test]
    fn timestamps_of_two_units_give_the_finer_one() {
        use arrow::array::{TimestampMicrosecondArray, TimestampNanosecondArray};
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_001]));
        let us = |value| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![value])) };
        let out = greatest().evaluate(&[us(1), ns.clone()]).unwrap();
        let out = out.as_any().downcast_ref::<TimestampNanosecondArray>();
        assert_eq!(out.unwrap().values(), &[1_001]);
        // 9999-12-31 does not fit nanoseconds: an error, not NULL.
        let far = us(253_402_214_400_000_000);
        assert!(least().evaluate(&[ns, far]).is_err());
    }

    #[test]
    fn single_argument_is_identity() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![4, 2]));
        let out = least().evaluate(&[a]).unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.values(), &[4, 2]);
    }
}
