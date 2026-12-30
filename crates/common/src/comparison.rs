//! The SQL comparison operators over Arrow arrays.
//!
//! Arrow's comparison kernels order floating-point values by the IEEE 754
//! total order: NaN is equal to itself and above every number, and `-0.0` is
//! below `0.0`. SQL, as Trino has it, compares by IEEE 754: NaN is not equal
//! to any value, itself included, nor less or greater, and `-0.0` is equal
//! to `0.0`. Every `=`, `<>`, `<`, `<=`, `>` and `>=` goes through
//! [`compare`], so that a filter gives one answer wherever it runs.
//!
//! Grouping and sorting are not comparisons in this sense: there NaN is one
//! value, see [`crate::float_zero`].

use arrow::array::{Array, ArrowPrimitiveType, AsArray, BooleanArray, Datum};
use arrow::compute::kernels::cmp;
use arrow::datatypes::{DataType, Float32Type, Float64Type};
use arrow::error::ArrowError;

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    /// `=`
    Eq,
    /// `<>`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
}

/// `left op right` for each row; NULL where either side is. Both sides have
/// one type, and either may be a scalar.
pub fn compare(
    left: &dyn Datum,
    right: &dyn Datum,
    op: CompareOp,
) -> Result<BooleanArray, ArrowError> {
    match (left.get().0.data_type(), right.get().0.data_type()) {
        (DataType::Float32, DataType::Float32) => compare_floats::<Float32Type>(left, right, op),
        (DataType::Float64, DataType::Float64) => compare_floats::<Float64Type>(left, right, op),
        _ => match op {
            CompareOp::Eq => cmp::eq(left, right),
            CompareOp::NotEq => cmp::neq(left, right),
            CompareOp::Lt => cmp::lt(left, right),
            CompareOp::LtEq => cmp::lt_eq(left, right),
            CompareOp::Gt => cmp::gt(left, right),
            CompareOp::GtEq => cmp::gt_eq(left, right),
        },
    }
}

fn compare_floats<T: ArrowPrimitiveType>(
    left: &dyn Datum,
    right: &dyn Datum,
    op: CompareOp,
) -> Result<BooleanArray, ArrowError> {
    // One loop per operator, so that each vectorizes.
    match op {
        CompareOp::Eq => apply::<T>(left, right, |l, r| l == r),
        CompareOp::NotEq => apply::<T>(left, right, |l, r| l != r),
        CompareOp::Lt => apply::<T>(left, right, |l, r| l < r),
        CompareOp::LtEq => apply::<T>(left, right, |l, r| l <= r),
        CompareOp::Gt => apply::<T>(left, right, |l, r| l > r),
        CompareOp::GtEq => apply::<T>(left, right, |l, r| l >= r),
    }
}

fn apply<T: ArrowPrimitiveType>(
    left: &dyn Datum,
    right: &dyn Datum,
    op: impl Fn(T::Native, T::Native) -> bool,
) -> Result<BooleanArray, ArrowError> {
    let ((left, left_scalar), (right, right_scalar)) = (left.get(), right.get());
    let (l, r) = (left.as_primitive::<T>(), right.as_primitive::<T>());
    match (left_scalar, right_scalar) {
        (_, true) if r.is_null(0) => Ok(BooleanArray::new_null(l.len())),
        (true, false) if l.is_null(0) => Ok(BooleanArray::new_null(r.len())),
        (_, true) => {
            let r = r.value(0);
            Ok(BooleanArray::from_unary(l, |l| op(l, r)))
        }
        (true, false) => {
            let l = l.value(0);
            Ok(BooleanArray::from_unary(r, |r| op(l, r)))
        }
        (false, false) if l.len() != r.len() => Err(ArrowError::InvalidArgumentError(format!(
            "cannot compare arrays of {} and {} rows",
            l.len(),
            r.len()
        ))),
        (false, false) => Ok(BooleanArray::from_binary(l, r, op)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Array, Float64Array, Int64Array};
    use CompareOp::*;

    const OPS: [CompareOp; 6] = [Eq, NotEq, Lt, LtEq, Gt, GtEq];

    fn values() -> Vec<Option<f64>> {
        vec![
            Some(f64::NAN),
            Some(-f64::NAN),
            Some(f64::NEG_INFINITY),
            Some(-1.5),
            Some(-0.0),
            Some(0.0),
            Some(1.5),
            Some(f64::INFINITY),
            None,
        ]
    }

    fn expected(l: Option<f64>, op: CompareOp, r: Option<f64>) -> Option<bool> {
        let (l, r) = (l?, r?);
        Some(match op {
            Eq => l == r,
            NotEq => l != r,
            Lt => l < r,
            LtEq => l <= r,
            Gt => l > r,
            GtEq => l >= r,
        })
    }

    #[test]
    fn floats_compare_as_ieee_754_values_for_arrays_and_scalars() {
        let array = Float64Array::from(values());
        for op in OPS {
            for scalar in values() {
                let repeated = Float64Array::from(vec![scalar; array.len()]);
                let one = Float64Array::from(vec![scalar]);
                let one = arrow::array::Scalar::new(&one);
                let right: BooleanArray =
                    values().iter().map(|v| expected(*v, op, scalar)).collect();
                let left: BooleanArray =
                    values().iter().map(|v| expected(scalar, op, *v)).collect();
                assert_eq!(compare(&array, &repeated, op).unwrap(), right, "{op:?}");
                assert_eq!(compare(&array, &one, op).unwrap(), right, "{op:?}");
                assert_eq!(compare(&repeated, &array, op).unwrap(), left, "{op:?}");
                assert_eq!(compare(&one, &array, op).unwrap(), left, "{op:?}");
            }
        }
    }

    #[test]
    fn nan_only_differs() {
        let nan = Float32Array::from(vec![f32::NAN]);
        for op in OPS {
            for other in [f32::NAN, 1.0] {
                let result = compare(&nan, &Float32Array::from(vec![other]), op).unwrap();
                assert_eq!(result.value(0), op == NotEq, "{op:?} {other}");
            }
        }
    }

    #[test]
    fn other_types_use_the_kernels_and_a_mismatch_is_an_error() {
        let ints = Int64Array::from(vec![Some(1), Some(2), None]);
        let result = compare(&ints, &Int64Array::new_scalar(2), Lt).unwrap();
        assert_eq!(
            result,
            BooleanArray::from(vec![Some(true), Some(false), None])
        );
        let floats = Float64Array::from(vec![1.0]);
        assert!(compare(&ints, &floats, Eq).is_err());
        assert!(compare(&floats, &Float64Array::from(vec![1.0, 2.0]), Eq).is_err());
    }
}
