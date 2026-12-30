//! `-0.0` and `0.0` as one value.
//!
//! They are equal in SQL, but Arrow's comparison kernels and row encoding
//! follow the IEEE 754 total order, where `-0.0` comes before `0.0`, and
//! their bits differ. Whatever compares, hashes, groups or sorts
//! floating-point values goes through this module first, except for the
//! comparison operators ([`crate::comparison`]). The stored values stay as
//! they are. NaN is not touched.

use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, GenericListArray, OffsetSizeTrait,
};
use arrow::datatypes::{DataType, Float32Type, Float64Type};

/// The bits of `value` with `-0.0` as `0.0`: equal for equal values.
#[inline]
pub fn f32_key_bits(value: f32) -> u32 {
    positive_zero_f32(value).to_bits()
}

/// The bits of `value` with `-0.0` as `0.0`: equal for equal values.
#[inline]
pub fn f64_key_bits(value: f64) -> u64 {
    positive_zero_f64(value).to_bits()
}

/// `value`, or `0.0` for `-0.0`.
#[inline]
pub fn positive_zero_f32(value: f32) -> f32 {
    if value == 0.0 {
        0.0
    } else {
        value
    }
}

/// `value`, or `0.0` for `-0.0`.
#[inline]
pub fn positive_zero_f64(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else {
        value
    }
}

/// `array` with every `-0.0` as `0.0`, also inside lists. An array without
/// one, or of another type, is returned as it is, without a copy.
pub fn unify_zeros(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Float32 => {
            unify_primitive::<Float32Type>(array, |v| v.to_bits() == 1 << 31, positive_zero_f32)
        }
        DataType::Float64 => {
            unify_primitive::<Float64Type>(array, |v| v.to_bits() == 1 << 63, positive_zero_f64)
        }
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
    is_negative_zero: impl Fn(T::Native) -> bool,
    positive_zero: impl Fn(T::Native) -> T::Native,
) -> ArrayRef {
    let typed = array.as_primitive::<T>();
    // No early exit, so that the loop vectorizes: a `-0.0` is rare.
    let found = typed
        .values()
        .iter()
        .fold(false, |found, &v| found | is_negative_zero(v));
    if found {
        Arc::new(typed.unary::<_, T>(positive_zero))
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
    fn negative_zero_becomes_zero_and_nothing_else_changes() {
        let values = [
            -0.0,
            0.0,
            -1.5,
            f64::NAN,
            -f64::NAN,
            f64::MIN_POSITIVE,
            -5e-324,
        ];
        let array: ArrayRef = Arc::new(Float64Array::from_iter(
            values.iter().copied().map(Some).chain([None]),
        ));
        let out = unify_zeros(&array);
        let out = out.as_primitive::<Float64Type>();
        assert!(out.is_null(values.len()));
        for (i, v) in values.into_iter().enumerate().skip(1) {
            assert_eq!(out.value(i).to_bits(), v.to_bits());
            assert_eq!(f64_key_bits(v), v.to_bits());
        }
        assert_eq!(out.value(0).to_bits(), 0);

        let array: ArrayRef = Arc::new(Float32Array::from(vec![-0.0, 2.0]));
        let out = unify_zeros(&array);
        let out = out.as_primitive::<Float32Type>();
        assert_eq!(out.value(0).to_bits(), 0);
        assert_eq!(out.value(1), 2.0);
    }

    #[test]
    fn an_array_without_a_negative_zero_is_not_copied() {
        for array in [
            Arc::new(Float64Array::from(vec![0.0, 1.0])) as ArrayRef,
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
            Some(vec![Some(-0.0), None]),
            None,
            Some(vec![Some(1.0)]),
        ]);
        let positive = list(vec![
            Some(vec![Some(0.0), None]),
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
