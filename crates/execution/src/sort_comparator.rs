//! Sort-key preparation and comparison for Sort, TopK and streaming merge.

use std::cmp::Ordering;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::float_zero::unify_zeros;
use arneb_planner::{PlanExpr, SortExpr};
use arrow::array::{
    new_null_array, Array, ArrayRef, ArrowNativeTypeOp, BooleanArray, GenericStringArray,
    OffsetSizeTrait, PrimitiveArray, RecordBatch, StringViewArray,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Schema};
use arrow::row::{RowConverter, Rows, SortField};

use crate::{expression, operator::materialize_dictionary_array};

/// Prepares batch-local keys that can be compared across input streams.
pub trait MergeComparator: Clone + Debug + Send + Sync + 'static {
    /// Prepared sort keys for one input batch.
    type Keys: Send + 'static;

    /// Prepare the sort keys for a batch.
    fn prepare(&mut self, batch: &RecordBatch) -> Result<Self::Keys, ExecutionError>;

    /// Compare two prepared rows in output order.
    fn compare(
        &self,
        left: &Self::Keys,
        left_index: usize,
        right: &Self::Keys,
        right_index: usize,
    ) -> Ordering;

    /// Retained heap bytes for the prepared keys.
    fn key_bytes(&self, _keys: &Self::Keys) -> usize {
        0
    }
}

/// Default lexicographic comparator using Arrow's row encoding.
#[derive(Debug, Clone)]
pub struct RowComparator {
    order_by: Arc<[SortExpr]>,
    converter: Option<Arc<RowConverter>>,
}

impl RowComparator {
    /// Create a comparator for the query's sort expressions and options.
    pub fn new(order_by: Vec<SortExpr>) -> Self {
        Self::with_shared_order(order_by.into())
    }

    /// Create a comparator that shares the merge's sort expressions.
    pub(crate) fn with_shared_order(order_by: Arc<[SortExpr]>) -> Self {
        Self {
            order_by,
            converter: None,
        }
    }

    /// No keys yet, to push rows of earlier [`MergeComparator::prepare`]
    /// results to. Panics if `prepare` was never called.
    pub(crate) fn empty_keys(&self, row_capacity: usize) -> Rows {
        self.converter
            .as_ref()
            .expect("row converter initialized")
            .empty_rows(row_capacity, 0)
    }
}

impl MergeComparator for RowComparator {
    type Keys = Rows;

    fn prepare(&mut self, batch: &RecordBatch) -> Result<Rows, ExecutionError> {
        let mut arrays: Vec<ArrayRef> = self
            .order_by
            .iter()
            .map(|sort| evaluate_sort_key(sort, batch))
            .collect::<Result<_, _>>()?;
        if arrays.is_empty() {
            // With no sort keys all rows compare equal.
            arrays.push(new_null_array(&DataType::Null, batch.num_rows()));
        }
        if self.converter.is_none() {
            let fields = arrays
                .iter()
                .enumerate()
                .map(|(index, array)| {
                    let options = self
                        .order_by
                        .get(index)
                        .map_or_else(SortOptions::default, sort_options);
                    SortField::new_with_options(array.data_type().clone(), options)
                })
                .collect();
            self.converter = Some(Arc::new(RowConverter::new(fields).map_err(|e| {
                ExecutionError::InvalidOperation(format!("RowConverter init: {e}"))
            })?));
        }
        self.converter
            .as_ref()
            .expect("row converter initialized")
            .convert_columns(&arrays)
            .map_err(|e| {
                ExecutionError::InvalidOperation(format!("RowConverter convert_columns: {e}"))
            })
    }

    fn compare(
        &self,
        left: &Rows,
        left_index: usize,
        right: &Rows,
        right_index: usize,
    ) -> Ordering {
        left.row(left_index).cmp(&right.row(right_index))
    }

    fn key_bytes(&self, keys: &Rows) -> usize {
        keys.size()
    }
}

/// The physical type of a single direct sort key, after dictionary decoding.
pub(crate) fn direct_sort_key_type<'a>(
    order_by: &[SortExpr],
    schema: &'a Schema,
) -> Option<&'a DataType> {
    let [sort] = order_by else {
        return None;
    };
    let PlanExpr::Column { index, .. } = &sort.expr else {
        return None;
    };
    let data_type = schema.fields().get(*index)?.data_type();
    match data_type {
        DataType::Dictionary(_, value) => Some(value.as_ref()),
        _ => Some(data_type),
    }
}

pub(crate) fn sort_options(sort: &SortExpr) -> SortOptions {
    SortOptions {
        descending: !sort.asc,
        nulls_first: sort.nulls_first,
    }
}

/// The values of `sort` over `batch`, only to be compared: `-0.0` is `0.0`,
/// so that rows with either are ordered by the next key.
pub(crate) fn evaluate_sort_key(
    sort: &SortExpr,
    batch: &RecordBatch,
) -> Result<ArrayRef, ExecutionError> {
    expression::evaluate(&sort.expr, batch, None)
        .and_then(|array| materialize_dictionary_array(&array))
        .map(|array| unify_zeros(&array))
}

/// An Arrow array with a native comparison for non-null values.
pub trait NativeSortArray: Array + Clone + 'static {
    /// Compare two non-null rows in ascending order.
    fn compare_values(&self, left_index: usize, right: &Self, right_index: usize) -> Ordering;
}

impl<T: ArrowPrimitiveType> NativeSortArray for PrimitiveArray<T> {
    #[inline]
    fn compare_values(&self, left_index: usize, right: &Self, right_index: usize) -> Ordering {
        self.value(left_index).compare(right.value(right_index))
    }
}

impl NativeSortArray for BooleanArray {
    #[inline]
    fn compare_values(&self, left_index: usize, right: &Self, right_index: usize) -> Ordering {
        self.value(left_index).cmp(&right.value(right_index))
    }
}

impl<O: OffsetSizeTrait> NativeSortArray for GenericStringArray<O> {
    #[inline]
    fn compare_values(&self, left_index: usize, right: &Self, right_index: usize) -> Ordering {
        compare_utf8(self.value(left_index), right.value(right_index))
    }
}

impl NativeSortArray for StringViewArray {
    #[inline]
    fn compare_values(&self, left_index: usize, right: &Self, right_index: usize) -> Ordering {
        compare_utf8(self.value(left_index), right.value(right_index))
    }
}

// Match Arrow's binary UTF-8 ordering.
#[inline]
fn compare_utf8(left: &str, right: &str) -> Ordering {
    left.as_bytes().cmp(right.as_bytes())
}

/// Prepared native keys. Direct columns share the retained input buffers.
pub struct NativeKeys<A> {
    array: A,
    retained_bytes: usize,
}

/// Single-key comparator that compares Arrow values without row encoding.
///
/// All batches must have the same key type. String keys use binary UTF-8
/// ordering.
#[derive(Debug, Clone)]
pub struct NativeComparator<A> {
    sort: SortExpr,
    key_type: Option<DataType>,
    array_type: PhantomData<fn() -> A>,
}

/// Native comparator for an Arrow primitive array.
pub type PrimitiveComparator<T> = NativeComparator<PrimitiveArray<T>>;

/// Binary UTF-8 comparator for Arrow string arrays (32- or 64-bit offsets).
pub type StringComparator<O> = NativeComparator<GenericStringArray<O>>;

/// Binary UTF-8 comparator for Arrow string-view arrays.
pub type StringViewComparator = NativeComparator<StringViewArray>;

/// Native comparator for Arrow boolean arrays.
pub type BooleanComparator = NativeComparator<BooleanArray>;

impl<A: NativeSortArray> NativeComparator<A> {
    /// Create a single-key comparator with the query's sort options.
    pub fn new(sort: SortExpr) -> Self {
        Self {
            sort,
            key_type: None,
            array_type: PhantomData,
        }
    }
}

/// A cached scalar in final sort order. Max is an EOF marker, never a
/// physical maximum value. NULL placement is independent of direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CachedKey {
    NullFirst,
    Value(u64),
    NullLast,
    Max,
}

/// Order-preserving representations for native values of at most 64 bits.
/// The signed and floating transforms preserve Arrow's total ordering.
pub(crate) trait OrderedKey {
    fn ordered_bits(self) -> u64;
}

macro_rules! signed_key {
    ($($t:ty),*) => { $(
        impl OrderedKey for $t {
            #[inline]
            fn ordered_bits(self) -> u64 {
                (self as i64 as u64) ^ (1u64 << 63)
            }
        }
    )* };
}
macro_rules! unsigned_key {
    ($($t:ty),*) => { $(
        impl OrderedKey for $t {
            #[inline]
            fn ordered_bits(self) -> u64 { self as u64 }
        }
    )* };
}
signed_key!(i8, i16, i32, i64);
unsigned_key!(u8, u16, u32, u64);

impl OrderedKey for f32 {
    #[inline]
    fn ordered_bits(self) -> u64 {
        let bits = self.to_bits();
        let sign = 1u32 << 31;
        (if bits & sign == 0 { bits ^ sign } else { !bits }) as u64
    }
}
impl OrderedKey for f64 {
    #[inline]
    fn ordered_bits(self) -> u64 {
        let bits = self.to_bits();
        let sign = 1u64 << 63;
        if bits & sign == 0 {
            bits ^ sign
        } else {
            !bits
        }
    }
}

impl<T: ArrowPrimitiveType> NativeComparator<PrimitiveArray<T>> {
    /// Read a new head once; subsequent tournament comparisons use this value.
    pub(crate) fn cached_key(&self, keys: &NativeKeys<PrimitiveArray<T>>, row: usize) -> CachedKey
    where
        T::Native: OrderedKey,
    {
        if keys.array.is_null(row) {
            if self.sort.nulls_first {
                CachedKey::NullFirst
            } else {
                CachedKey::NullLast
            }
        } else {
            let bits = keys.array.value(row).ordered_bits();
            CachedKey::Value(if self.sort.asc { bits } else { !bits })
        }
    }
}

impl<A: NativeSortArray> MergeComparator for NativeComparator<A> {
    type Keys = NativeKeys<A>;

    fn prepare(&mut self, batch: &RecordBatch) -> Result<Self::Keys, ExecutionError> {
        // A direct non-dictionary key borrows the existing batch column.
        // The typed clone below shares its buffers, without temporary ArrayRef
        // clones or a scan over all input columns to detect ownership.
        let evaluated;
        let direct = match &self.sort.expr {
            PlanExpr::Column { index, .. } => batch.columns().get(*index),
            _ => None,
        }
        .filter(|array| !matches!(array.data_type(), DataType::Dictionary(_, _)));
        let array = if let Some(array) = direct {
            evaluated = unify_zeros(array);
            &evaluated
        } else {
            evaluated = evaluate_sort_key(&self.sort, batch)?;
            &evaluated
        };
        let typed = array.as_any().downcast_ref::<A>().ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "NativeComparator cannot compare key type {}",
                array.data_type()
            ))
        })?;
        if let Some(key_type) = &self.key_type {
            if key_type != array.data_type() {
                return Err(ExecutionError::InvalidOperation(format!(
                    "NativeComparator key type changed from {key_type} to {}",
                    array.data_type()
                )));
            }
        } else {
            self.key_type = Some(array.data_type().clone());
        }

        // The input batch already accounts for direct column buffers.
        let retained_bytes = if direct.is_some_and(|direct| Arc::ptr_eq(direct, array))
            || batch
                .columns()
                .iter()
                .any(|column| Arc::ptr_eq(column, array))
        {
            0
        } else {
            array.get_array_memory_size()
        };
        Ok(NativeKeys {
            array: typed.clone(),
            retained_bytes,
        })
    }

    #[inline]
    fn compare(
        &self,
        left: &Self::Keys,
        left_index: usize,
        right: &Self::Keys,
        right_index: usize,
    ) -> Ordering {
        match (
            left.array.is_null(left_index),
            right.array.is_null(right_index),
        ) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if self.sort.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if self.sort.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let order = left
                    .array
                    .compare_values(left_index, &right.array, right_index);
                if self.sort.asc {
                    order
                } else {
                    order.reverse()
                }
            }
        }
    }

    fn key_bytes(&self, keys: &Self::Keys) -> usize {
        keys.retained_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_planner::PlanExpr;
    use arneb_sql_parser::ast::UnaryOp;
    use arrow::array::{Int32Array, StringDictionaryBuilder};
    use arrow::datatypes::{Field, Int32Type, Schema};

    fn column(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    fn dictionary_batch(values: &[&str]) -> RecordBatch {
        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        for value in values {
            builder.append(*value).unwrap();
        }
        RecordBatch::try_from_iter(vec![("key", Arc::new(builder.finish()) as ArrayRef)]).unwrap()
    }

    #[test]
    fn direct_sort_key_type_uses_the_physical_schema() {
        let dictionary = dictionary_batch(&["a", "z"]);
        let sort = SortExpr {
            expr: column(0, "key"),
            asc: true,
            nulls_first: false,
        };
        assert_eq!(
            direct_sort_key_type(std::slice::from_ref(&sort), &dictionary.schema()),
            Some(&DataType::Utf8)
        );
        assert!(
            direct_sort_key_type(&[sort.clone(), sort.clone()], &dictionary.schema()).is_none()
        );
        let computed = SortExpr {
            expr: PlanExpr::UnaryOp {
                expr: Box::new(sort.expr),
                op: UnaryOp::Minus,
                span: None,
            },
            ..sort
        };
        assert!(direct_sort_key_type(&[computed], &dictionary.schema()).is_none());
    }

    #[test]
    fn expression_keys_compare_across_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let a = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 3]))])
            .unwrap();
        let b = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![2, 4]))]).unwrap();
        let mut comparator = RowComparator::new(vec![SortExpr {
            expr: PlanExpr::UnaryOp {
                expr: Box::new(column(0, "id")),
                op: UnaryOp::Minus,
                span: None,
            },
            asc: true,
            nulls_first: false,
        }]);
        let a = comparator.prepare(&a).unwrap();
        let b = comparator.prepare(&b).unwrap();
        assert_eq!(comparator.compare(&a, 0, &b, 0), Ordering::Greater);
        assert_eq!(comparator.compare(&a, 1, &b, 0), Ordering::Less);
    }

    #[test]
    fn dictionary_keys_compare_values_across_batches() {
        let mut comparator = RowComparator::new(vec![SortExpr {
            expr: column(0, "key"),
            asc: true,
            nulls_first: false,
        }]);
        let a = comparator.prepare(&dictionary_batch(&["z", "a"])).unwrap();
        let b = comparator.prepare(&dictionary_batch(&["b", "a"])).unwrap();
        assert_eq!(comparator.compare(&a, 0, &b, 0), Ordering::Greater);
        assert_eq!(comparator.compare(&a, 1, &b, 1), Ordering::Equal);
        assert_eq!(comparator.compare(&a, 1, &b, 0), Ordering::Less);
    }

    fn check_cached<T: ArrowPrimitiveType>(array: PrimitiveArray<T>)
    where
        T::Native: OrderedKey,
    {
        let batch = RecordBatch::try_from_iter(vec![("key", Arc::new(array) as ArrayRef)]).unwrap();
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let mut comparator = PrimitiveComparator::<T>::new(SortExpr {
                expr: column(0, "key"),
                asc,
                nulls_first,
            });
            let keys = comparator.prepare(&batch).unwrap();
            for i in 0..batch.num_rows() {
                let cached = comparator.cached_key(&keys, i);
                assert!(cached < CachedKey::Max);
                for j in 0..batch.num_rows() {
                    assert_eq!(
                        cached.cmp(&comparator.cached_key(&keys, j)),
                        comparator.compare(&keys, i, &keys, j),
                        "asc={asc}, nulls_first={nulls_first}, rows {i}/{j}",
                    );
                }
            }
        }
    }

    #[test]
    fn cached_keys_match_native_order_including_extrema_and_nan() {
        use arrow::array::{Float32Array, Float64Array, Int64Array, UInt64Array};
        check_cached(Int64Array::from(vec![
            None,
            Some(i64::MIN),
            Some(-1),
            Some(0),
            Some(i64::MAX),
        ]));
        check_cached(UInt64Array::from(vec![
            None,
            Some(0),
            Some(1),
            Some(u64::MAX),
        ]));
        check_cached(Float32Array::from(vec![
            None,
            Some(-f32::NAN),
            Some(f32::NEG_INFINITY),
            Some(-0.0),
            Some(0.0),
            Some(f32::INFINITY),
            Some(f32::NAN),
        ]));
        check_cached(Float64Array::from(vec![
            None,
            Some(-f64::NAN),
            Some(f64::NEG_INFINITY),
            Some(-0.0),
            Some(0.0),
            Some(f64::INFINITY),
            Some(f64::NAN),
            Some(f64::from_bits(0x7ff8_0000_0000_0001)),
        ]));
    }

    #[test]
    fn cached_keys_cover_remaining_runtime_primitive_types() {
        use arrow::array::*;
        macro_rules! signed {
            ($array:ident, $native:ty) => {
                check_cached($array::from(vec![
                    None,
                    Some(<$native>::MIN),
                    Some(-1),
                    Some(0),
                    Some(<$native>::MAX),
                ]));
            };
        }
        macro_rules! unsigned {
            ($array:ident, $native:ty) => {
                check_cached($array::from(vec![
                    None,
                    Some(0),
                    Some(1),
                    Some(<$native>::MAX),
                ]));
            };
        }
        signed!(Int8Array, i8);
        signed!(Int16Array, i16);
        signed!(Int32Array, i32);
        unsigned!(UInt8Array, u8);
        unsigned!(UInt16Array, u16);
        unsigned!(UInt32Array, u32);
        signed!(Date32Array, i32);
        signed!(Date64Array, i64);
        signed!(TimestampSecondArray, i64);
        signed!(TimestampMillisecondArray, i64);
        signed!(TimestampMicrosecondArray, i64);
        signed!(TimestampNanosecondArray, i64);
        check_cached(
            Decimal64Array::from(vec![None, Some(-123), Some(0), Some(123)])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
    }

    fn check_native<A: NativeSortArray>(left: A, right: A) {
        let left = RecordBatch::try_from_iter(vec![("key", Arc::new(left) as ArrayRef)]).unwrap();
        let right = RecordBatch::try_from_iter(vec![("key", Arc::new(right) as ArrayRef)]).unwrap();
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let sort = SortExpr {
                expr: column(0, "key"),
                asc,
                nulls_first,
            };
            let mut native = NativeComparator::<A>::new(sort.clone());
            let mut row = RowComparator::new(vec![sort]);
            let a = native.prepare(&left).unwrap();
            let b = native.prepare(&right).unwrap();
            let ar = row.prepare(&left).unwrap();
            let br = row.prepare(&right).unwrap();
            // Only a key with a `-0.0` or a NaN to unify is copied.
            let column = left.column(0);
            assert_eq!(
                native.key_bytes(&a) == 0,
                Arc::ptr_eq(column, &unify_zeros(column))
            );
            for i in 0..left.num_rows() {
                for j in 0..right.num_rows() {
                    assert_eq!(
                        native.compare(&a, i, &b, j),
                        row.compare(&ar, i, &br, j),
                        "asc={asc} nulls_first={nulls_first}, rows={i},{j}"
                    );
                }
            }
        }
    }

    #[test]
    fn native_primitives_match_row_ordering() {
        use arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
            TimestampMicrosecondArray,
        };
        check_native(
            Int32Array::from(vec![Some(i32::MIN), None, Some(0), Some(i32::MAX)]),
            Int32Array::from(vec![None, Some(-1), Some(i32::MIN), Some(i32::MAX)]),
        );
        check_native(
            Int64Array::from(vec![Some(i64::MIN), None, Some(0), Some(i64::MAX)]),
            Int64Array::from(vec![None, Some(-1), Some(i64::MIN), Some(i64::MAX)]),
        );
        check_native(
            Date32Array::from(vec![Some(-10), None, Some(0)]),
            Date32Array::from(vec![None, Some(1), Some(-10)]),
        );
        check_native(
            TimestampMicrosecondArray::from(vec![Some(-100), None, Some(0)]),
            TimestampMicrosecondArray::from(vec![None, Some(1), Some(-100)]),
        );
        check_native(
            Decimal128Array::from(vec![Some(-100), None, Some(0)])
                .with_precision_and_scale(10, 2)
                .unwrap(),
            Decimal128Array::from(vec![None, Some(1), Some(-100)])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        check_native(
            Float64Array::from(vec![Some(-f64::NAN), Some(-0.0), Some(f64::INFINITY), None]),
            Float64Array::from(vec![
                None,
                Some(0.0),
                Some(f64::NAN),
                Some(f64::NEG_INFINITY),
            ]),
        );
        check_native(
            BooleanArray::from(vec![Some(false), None, Some(true)]),
            BooleanArray::from(vec![None, Some(true), Some(false)]),
        );
    }

    #[test]
    fn remaining_native_primitive_types_match_row_ordering() {
        use arrow::array::{
            Date64Array, Decimal64Array, Float32Array, Int16Array, Int8Array,
            TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
            UInt32Array, UInt64Array, UInt8Array,
        };
        macro_rules! check_signed {
            ($array:ty) => {
                check_native(
                    <$array>::from(vec![Some(-1), None, Some(0)]),
                    <$array>::from(vec![Some(1), Some(-1), None]),
                );
            };
        }
        macro_rules! check_unsigned {
            ($array:ty, $native:ty) => {
                check_native(
                    <$array>::from(vec![Some(<$native>::MAX), None, Some(0)]),
                    <$array>::from(vec![Some(1), Some(<$native>::MAX), None]),
                );
            };
        }
        check_signed!(Int8Array);
        check_signed!(Int16Array);
        check_signed!(Date64Array);
        check_signed!(TimestampSecondArray);
        check_signed!(TimestampMillisecondArray);
        check_signed!(TimestampNanosecondArray);
        check_unsigned!(UInt8Array, u8);
        check_unsigned!(UInt16Array, u16);
        check_unsigned!(UInt32Array, u32);
        check_unsigned!(UInt64Array, u64);
        check_native(
            Decimal64Array::from(vec![Some(-10), None, Some(0)])
                .with_precision_and_scale(10, 2)
                .unwrap(),
            Decimal64Array::from(vec![Some(1), Some(-10), None])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        check_native(
            Float32Array::from(vec![Some(-f32::NAN), Some(-0.0), Some(f32::INFINITY), None]),
            Float32Array::from(vec![
                None,
                Some(0.0),
                Some(f32::NAN),
                Some(f32::NEG_INFINITY),
            ]),
        );
    }

    #[test]
    fn native_strings_match_binary_utf8_ordering() {
        use arrow::array::{LargeStringArray, StringArray, StringViewArray};
        let a = vec![
            Some(""),
            Some("a"),
            Some("A"),
            Some("é"),
            Some("中"),
            None,
            Some("a\0b"),
        ];
        let b = vec![
            None,
            Some("ab"),
            Some("é"),
            Some("e\u{301}"),
            Some("😀"),
            Some("A"),
        ];
        check_native(StringArray::from(a.clone()), StringArray::from(b.clone()));
        check_native(
            LargeStringArray::from(a.clone()),
            LargeStringArray::from(b.clone()),
        );
        check_native(StringViewArray::from(a), StringViewArray::from(b));
    }

    #[test]
    fn native_dictionary_keys_compare_decoded_values() {
        let sort = SortExpr {
            expr: column(0, "key"),
            asc: false,
            nulls_first: true,
        };
        let mut native = StringComparator::<i32>::new(sort.clone());
        let mut row = RowComparator::new(vec![sort]);
        let a = dictionary_batch(&["z", "a", "é"]);
        let b = dictionary_batch(&["a", "b", "z"]);
        let ak = native.prepare(&a).unwrap();
        let bk = native.prepare(&b).unwrap();
        let ar = row.prepare(&a).unwrap();
        let br = row.prepare(&b).unwrap();
        assert!(native.key_bytes(&ak) > 0);
        for i in 0..3 {
            for j in 0..3 {
                assert_eq!(native.compare(&ak, i, &bk, j), row.compare(&ar, i, &br, j));
            }
        }
    }

    #[test]
    fn native_comparator_rejects_incompatible_keys() {
        use arrow::array::Decimal128Array;
        let sort = SortExpr {
            expr: column(0, "key"),
            asc: true,
            nulls_first: false,
        };
        let mut native = PrimitiveComparator::<arrow::datatypes::Decimal128Type>::new(sort);
        let batch = |scale| {
            RecordBatch::try_from_iter(vec![(
                "key",
                Arc::new(
                    Decimal128Array::from(vec![1])
                        .with_precision_and_scale(10, scale)
                        .unwrap(),
                ) as ArrayRef,
            )])
            .unwrap()
        };
        native.prepare(&batch(2)).unwrap();
        assert!(native.prepare(&batch(3)).is_err());
        let wrong_array =
            RecordBatch::try_from_iter([("key", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        assert!(
            matches!(native.prepare(&wrong_array), Err(ExecutionError::InvalidOperation(msg)) if msg.contains("cannot compare key type"))
        );
    }

    #[test]
    fn native_computed_keys_account_for_their_buffers() {
        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )])
        .unwrap();
        let sort = SortExpr {
            expr: PlanExpr::UnaryOp {
                expr: Box::new(column(0, "id")),
                op: UnaryOp::Minus,
                span: None,
            },
            asc: true,
            nulls_first: false,
        };
        let mut native = PrimitiveComparator::<Int32Type>::new(sort);
        let keys = native.prepare(&batch).unwrap();
        assert!(native.key_bytes(&keys) > 0);
        assert_eq!(native.compare(&keys, 0, &keys, 1), Ordering::Greater);
    }
}
