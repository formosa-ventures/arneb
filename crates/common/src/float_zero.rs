//! One key for both signs of zero and one for all NaNs.
//!
//! Arrow's total order distinguishes the signs of zero and the signs and
//! payloads of NaNs. For grouping and sorting, use positive zero and a
//! positive NaN, which sorts above every number. Stored values keep their
//! bits. The comparison operators ([`crate::comparison`]) and equi-joins
//! still treat NaN as unequal to everything.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, GenericListArray,
    OffsetSizeTrait,
};
use arrow::datatypes::{DataType, Float32Type, Float64Type};

/// Key bits with both zeros mapped to `0.0` and all NaNs to [`f32::NAN`].
#[inline]
pub fn f32_key_bits(value: f32) -> u32 {
    positive_zero_f32(value).to_bits()
}

/// Key bits with both zeros mapped to `0.0` and all NaNs to [`f64::NAN`].
#[inline]
pub fn f64_key_bits(value: f64) -> u64 {
    positive_zero_f64(value).to_bits()
}

/// `value` with `-0.0` as `0.0` and every NaN as [`f32::NAN`].
#[inline]
pub fn positive_zero_f32(value: f32) -> f32 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f32::NAN
    } else {
        value
    }
}

/// `value` with `-0.0` as `0.0` and every NaN as [`f64::NAN`].
#[inline]
pub fn positive_zero_f64(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}

/// Give both zeros and all NaNs one representation each, also inside lists.
/// Return the original array without a copy when no bits need changing.
pub fn unify_zeros(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Float32 => unify_primitive::<Float32Type>(array, positive_zero_f32),
        DataType::Float64 => unify_primitive::<Float64Type>(array, positive_zero_f64),
        DataType::List(_) => unify_list::<i32>(array),
        DataType::LargeList(_) => unify_list::<i64>(array),
        _ => array.clone(),
    }
}

/// [`unify_zeros`] for the columns of a key. Borrows them when no type among
/// them holds floating-point values.
pub fn unify_zeros_all(arrays: &[ArrayRef]) -> Cow<'_, [ArrayRef]> {
    if arrays.iter().any(|a| may_hold_floats(a.data_type())) {
        Cow::Owned(arrays.iter().map(unify_zeros).collect())
    } else {
        Cow::Borrowed(arrays)
    }
}

fn may_hold_floats(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float32 | DataType::Float64 => true,
        DataType::List(field) | DataType::LargeList(field) => may_hold_floats(field.data_type()),
        _ => false,
    }
}

fn unify_primitive<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    canonical: impl Fn(T::Native) -> T::Native,
) -> ArrayRef {
    let typed = array.as_primitive::<T>();
    // Arrow's is_ne compares bits, so a canonical NaN needs no copy.
    // Scan without an early exit so the common case vectorizes.
    let found = typed
        .values()
        .iter()
        .fold(false, |found, &v| found | v.is_ne(canonical(v)));
    if found {
        Arc::new(typed.unary::<_, T>(canonical))
    } else {
        array.clone()
    }
}

fn unify_list<O: OffsetSizeTrait>(array: &ArrayRef) -> ArrayRef {
    let list = array.as_list::<O>();
    let values = unify_zeros(list.values());
    if Arc::ptr_eq(&values, list.values()) {
        return array.clone();
    }
    let (DataType::List(field) | DataType::LargeList(field)) = list.data_type() else {
        return array.clone();
    };
    Arc::new(GenericListArray::<O>::new(
        field.clone(),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float32Array, Float64Array, Int64Array, ListArray};

    #[test]
    fn zeros_and_nans_become_one_value_each_and_nothing_else_changes() {
        let values = [
            -0.0,
            0.0,
            -1.5,
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0001),
            f64::MIN_POSITIVE,
            -5e-324,
        ];
        let array: ArrayRef = Arc::new(Float64Array::from_iter(
            values.iter().copied().map(Some).chain([None]),
        ));
        let out = unify_zeros(&array);
        let out = out.as_primitive::<Float64Type>();
        assert!(out.is_null(values.len()));
        for (i, v) in values.into_iter().enumerate() {
            let expected = match v {
                0.0 => 0.0_f64,
                v if v.is_nan() => f64::NAN,
                v => v,
            };
            assert_eq!(out.value(i).to_bits(), expected.to_bits(), "{v}");
            assert_eq!(f64_key_bits(v), expected.to_bits(), "{v}");
        }

        let array: ArrayRef = Arc::new(Float32Array::from(vec![-0.0, 2.0, -f32::NAN]));
        let out = unify_zeros(&array);
        let out = out.as_primitive::<Float32Type>();
        for (i, expected) in [0.0, 2.0, f32::NAN].into_iter().enumerate() {
            assert_eq!(out.value(i).to_bits(), expected.to_bits());
        }
        assert_eq!(f32_key_bits(-f32::NAN), f32::NAN.to_bits());
    }

    #[test]
    fn an_array_with_nothing_to_unify_is_not_copied() {
        for array in [
            Arc::new(Float64Array::from(vec![0.0, 1.0, f64::NAN, f64::INFINITY])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0])),
        ] {
            assert!(Arc::ptr_eq(&array, &unify_zeros(&array)));
        }
        let ints: [ArrayRef; 1] = [Arc::new(Int64Array::from(vec![0]))];
        assert!(matches!(unify_zeros_all(&ints), Cow::Borrowed(_)));
    }

    #[test]
    fn lists_are_unified_too() {
        let list = |v: Vec<Option<Vec<Option<f64>>>>| -> ArrayRef {
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(v))
        };
        let negative = list(vec![
            Some(vec![Some(-0.0), Some(-f64::NAN), None]),
            None,
            Some(vec![Some(1.0)]),
        ]);
        let positive = list(vec![
            Some(vec![Some(0.0), Some(f64::NAN), None]),
            None,
            Some(vec![Some(1.0)]),
        ]);
        // Sliced, so that the offsets do not start at zero.
        for (from, len) in [(0, 3), (1, 2)] {
            let out = unify_zeros(&negative.slice(from, len));
            assert_eq!(
                out.to_data(),
                unify_zeros(&positive.slice(from, len)).to_data()
            );
        }
        let out = unify_zeros(&negative);
        let values = out.as_list::<i32>().values().clone();
        assert_eq!(values.as_primitive::<Float64Type>().value(0).to_bits(), 0);
    }
}
