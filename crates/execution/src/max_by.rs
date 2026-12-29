//! `max_by(x, y)`, `min_by(x, y)` and `arbitrary(x)`: aggregates that keep
//! one input row per group.
//!
//! `max_by` and `min_by` return the `x` of the row with the best `y`, as in
//! Trino: rows with a NULL `y` are skipped, a NULL `x` counts, the first of
//! several rows with equal keys wins, and a NaN key loses to every number.
//! `arbitrary` keeps the first non-NULL value.

use std::cmp::Ordering;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::ScalarValue;
use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Float32Type, Float64Type};

use crate::aggregate::{
    cmp_scalar, exact_array, scalar_heap_bytes, vec_bytes, Accumulator, GroupedAccumulator,
    SKIP_GROUP,
};
use crate::operator::{extract_scalar, materialize_dictionary_array};

/// Which row of a group is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pick {
    /// The first non-NULL value.
    First,
    /// The value of the greatest key.
    Max,
    /// The value of the least key.
    Min,
}

impl Pick {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "ARBITRARY" | "ANY_VALUE" => Some(Self::First),
            "MAX_BY" => Some(Self::Max),
            "MIN_BY" => Some(Self::Min),
            _ => None,
        }
    }

    /// True when a key that compares as `new_to_old` to the kept one
    /// replaces it.
    fn prefers(self, new_to_old: Ordering) -> bool {
        match self {
            Self::First => false,
            Self::Max => new_to_old == Ordering::Greater,
            Self::Min => new_to_old == Ordering::Less,
        }
    }

    /// Like [`Self::prefers`] for floating-point keys: `-0.0` equals `0.0`
    /// and a NaN never replaces a number.
    fn prefers_float(self, new: f64, old: f64) -> bool {
        match (new.is_nan(), old.is_nan()) {
            (true, _) => false,
            (false, true) => self != Self::First,
            _ => self.prefers(new.partial_cmp(&old).unwrap_or(Ordering::Equal)),
        }
    }

    fn prefers_scalar(self, new: &ScalarValue, old: &ScalarValue) -> bool {
        match (new, old) {
            (ScalarValue::Float32(n), ScalarValue::Float32(o)) => {
                self.prefers_float(f64::from(*n), f64::from(*o))
            }
            (ScalarValue::Float64(n), ScalarValue::Float64(o)) => self.prefers_float(*n, *o),
            _ => self.prefers(cmp_scalar(new, old)),
        }
    }
}

/// Packs the value and the key of `max_by` / `min_by` into one column.
pub(crate) fn pack_input(value: ArrayRef, key: ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let value = materialize_dictionary_array(&value)?;
    let key = materialize_dictionary_array(&key)?;
    let fields = vec![
        Field::new("v", value.data_type().clone(), true),
        Field::new("k", key.data_type().clone(), true),
    ];
    let packed = StructArray::try_new(fields.into(), vec![value, key], None)?;
    Ok(Arc::new(packed))
}

/// One batch: the values, and the keys unless the first value is wanted.
struct Input<'a> {
    values: &'a ArrayRef,
    keys: Option<&'a ArrayRef>,
}

impl<'a> Input<'a> {
    fn new(pick: Pick, input: &'a ArrayRef) -> Result<Self, ExecutionError> {
        if pick == Pick::First {
            return Ok(Self {
                values: input,
                keys: None,
            });
        }
        let packed = input
            .as_struct_opt()
            .filter(|packed| packed.num_columns() == 2)
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "MAX_BY/MIN_BY: expected a packed struct input".to_string(),
                )
            })?;
        Ok(Self {
            values: packed.column(0),
            keys: Some(packed.column(1)),
        })
    }

    /// True when the row can be kept at all.
    fn counts(&self, row: usize) -> bool {
        let deciding = self.keys.unwrap_or(self.values);
        !deciding.data_type().is_null() && deciding.is_valid(row)
    }

    /// A test for whether row `new` replaces row `old`.
    fn prefers(
        &self,
        pick: Pick,
    ) -> Result<Box<dyn Fn(usize, usize) -> bool + 'a>, ExecutionError> {
        let Some(keys) = self.keys else {
            return Ok(Box::new(|_, _| false));
        };
        Ok(match keys.data_type() {
            DataType::Null => Box::new(|_, _| false),
            DataType::Float32 => {
                let keys = keys.as_primitive::<Float32Type>();
                Box::new(move |new, old| {
                    pick.prefers_float(f64::from(keys.value(new)), f64::from(keys.value(old)))
                })
            }
            DataType::Float64 => {
                let keys = keys.as_primitive::<Float64Type>();
                Box::new(move |new, old| pick.prefers_float(keys.value(new), keys.value(old)))
            }
            other if other.is_nested() => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "MAX_BY/MIN_BY cannot order by a key of type {other}"
                )))
            }
            _ => {
                let compare = arrow::array::make_comparator(keys, keys, SortOptions::default())?;
                Box::new(move |new, old| pick.prefers(compare(new, old)))
            }
        })
    }

    fn row(&self, row: usize) -> Result<Kept, ExecutionError> {
        Ok(Kept {
            value: extract_scalar(self.values, row)?,
            key: match self.keys {
                Some(keys) => extract_scalar(keys, row)?,
                None => ScalarValue::Null,
            },
        })
    }
}

/// The row a group keeps.
#[derive(Debug, Clone, PartialEq)]
struct Kept {
    value: ScalarValue,
    key: ScalarValue,
}

impl Kept {
    fn heap_bytes(&self) -> usize {
        scalar_heap_bytes(&self.value) + scalar_heap_bytes(&self.key)
    }
}

/// `max_by` / `min_by` / `arbitrary` for one group.
#[derive(Debug)]
pub(crate) struct PickAccumulator {
    pick: Pick,
    kept: Option<Kept>,
}

impl PickAccumulator {
    pub(crate) fn new(pick: Pick) -> Self {
        Self { pick, kept: None }
    }

    fn offer(&mut self, new: Kept) {
        if self
            .kept
            .as_ref()
            .is_none_or(|old| self.pick.prefers_scalar(&new.key, &old.key))
        {
            self.kept = Some(new);
        }
    }
}

impl Accumulator for PickAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        if self.pick == Pick::First && self.kept.is_some() {
            return Ok(());
        }
        let input = Input::new(self.pick, values)?;
        let prefers = input.prefers(self.pick)?;
        let mut rows = (0..values.len()).filter(|&row| input.counts(row));
        let best = if self.pick == Pick::First {
            rows.next()
        } else {
            rows.reduce(|old, new| if prefers(new, old) { new } else { old })
        };
        if let Some(row) = best {
            self.offer(input.row(row)?);
        }
        Ok(())
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation("PickAccumulator::merge: type mismatch".to_string())
        })?;
        if let Some(kept) = &other.kept {
            self.offer(kept.clone());
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self
            .kept
            .as_ref()
            .map_or(ScalarValue::Null, |kept| kept.value.clone()))
    }

    fn reset(&mut self) {
        self.kept = None;
    }

    fn heap_bytes(&self) -> usize {
        self.kept.as_ref().map_or(0, Kept::heap_bytes)
    }
}

/// Marks a group that no row of the batch belongs to.
const NO_ROW: u32 = u32::MAX;

/// Per-group `max_by` / `min_by` / `arbitrary`.
#[derive(Debug)]
pub(crate) struct GroupedPickAccumulator {
    pick: Pick,
    groups: Vec<Option<Kept>>,
    /// Sum of the kept rows' `heap_bytes`.
    payload_bytes: usize,
    /// The best row of the current batch per group, [`NO_ROW`] in between.
    best: Vec<u32>,
}

impl GroupedPickAccumulator {
    pub(crate) fn new(pick: Pick) -> Self {
        Self {
            pick,
            groups: Vec::new(),
            payload_bytes: 0,
            best: Vec::new(),
        }
    }

    fn offer(&mut self, group: usize, new: Kept) {
        let slot = &mut self.groups[group];
        if let Some(old) = slot {
            if !self.pick.prefers_scalar(&new.key, &old.key) {
                return;
            }
            self.payload_bytes -= old.heap_bytes();
        }
        self.payload_bytes += new.heap_bytes();
        *slot = Some(new);
    }
}

/// Bytes the values of a column hold outside their fixed-size slots.
fn payload_of(column: &ArrayRef) -> Result<usize, ExecutionError> {
    Ok(if column.data_type().is_primitive() {
        0
    } else {
        column.to_data().get_slice_memory_size()?
    })
}

impl GroupedAccumulator for GroupedPickAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + vec_bytes(&self.best, groups) + self.payload_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let input = Input::new(self.pick, values)?;
        let mut bytes = self.heap_bytes(groups) + payload_of(input.values)?;
        if let Some(keys) = input.keys {
            bytes += payload_of(keys)?;
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.groups.len() < n {
            self.groups.resize_with(n, || None);
            self.best.resize(n, NO_ROW);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        let input = Input::new(self.pick, values)?;
        let prefers = input.prefers(self.pick)?;
        let mut touched = Vec::new();
        for (row, &group) in group_ids.iter().enumerate() {
            let g = group as usize;
            if !input.counts(row) || (self.pick == Pick::First && self.groups[g].is_some()) {
                continue;
            }
            let best = &mut self.best[g];
            if *best == NO_ROW {
                touched.push(group);
                *best = row as u32;
            } else if prefers(row, *best as usize) {
                *best = row as u32;
            }
        }
        for group in touched {
            let row = std::mem::replace(&mut self.best[group as usize], NO_ROW);
            self.offer(group as usize, input.row(row as usize)?);
        }
        Ok(())
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for slot in &mut self.groups[groups] {
            self.payload_bytes -= slot.take().map_or(0, |kept| kept.heap_bytes());
        }
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        let (ids, kept): (Vec<u32>, Vec<&Kept>) = groups
            .filter_map(|g| Some((g as u32, self.groups.get(g)?.as_ref()?)))
            .unzip();
        // Rows without a payload are as large on disk as in memory.
        if kept.iter().all(|kept| kept.heap_bytes() == 0) {
            return Ok(None);
        }
        let values: Vec<ScalarValue> = kept.iter().map(|kept| kept.value.clone()).collect();
        let rows: ArrayRef = match (self.pick, input_type) {
            (Pick::First, _) => match exact_array(&values, input_type) {
                Some(values) => values,
                None => return Ok(None),
            },
            (_, DataType::Struct(fields)) if fields.len() == 2 => {
                let keys: Vec<ScalarValue> = kept.iter().map(|kept| kept.key.clone()).collect();
                let columns = exact_array(&values, fields[0].data_type())
                    .zip(exact_array(&keys, fields[1].data_type()));
                let Some((values, keys)) = columns else {
                    return Ok(None);
                };
                Arc::new(StructArray::try_new(
                    fields.clone(),
                    vec![values, keys],
                    None,
                )?)
            }
            _ => return Ok(None),
        };
        let input = Input::new(self.pick, &rows)?;
        let exact = kept
            .iter()
            .enumerate()
            .all(|(row, kept)| input.row(row).is_ok_and(|read| read == **kept));
        Ok(exact.then_some((ids, rows)))
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        Ok(match self.groups.get(group_id as usize) {
            Some(Some(kept)) => kept.value.clone(),
            _ => ScalarValue::Null,
        })
    }

    fn num_groups(&self) -> usize {
        self.groups.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "GroupedPickAccumulator::merge_from: type mismatch".to_string(),
            )
        })?;
        for (kept, &group) in other.groups.iter().zip(group_remap) {
            if group == SKIP_GROUP {
                continue;
            }
            self.ensure_capacity(group as usize + 1);
            if let Some(kept) = kept {
                self.offer(group as usize, kept.clone());
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Float64Array, Int32Array, StringArray};

    fn both(pick: Pick, input: &ArrayRef) -> ScalarValue {
        let mut single = PickAccumulator::new(pick);
        // One row at a time and as one batch must agree.
        for row in 0..input.len() {
            single.update_batch(&input.slice(row, 1)).unwrap();
        }
        let mut grouped = GroupedPickAccumulator::new(pick);
        grouped.ensure_capacity(1);
        grouped.add_input(&vec![0; input.len()], input).unwrap();
        let result = single.evaluate().unwrap();
        assert_eq!(grouped.evaluate(0).unwrap(), result);
        result
    }

    fn packed(values: Vec<Option<i32>>, keys: ArrayRef) -> ArrayRef {
        pack_input(Arc::new(Int32Array::from(values)), keys).unwrap()
    }

    #[test]
    fn best_key_decides_and_nulls_are_skipped() {
        let keys = |k: Vec<Option<f64>>| -> ArrayRef { Arc::new(Float64Array::from(k)) };
        let int = ScalarValue::Int32;
        let nan = f64::NAN;
        let cases = [
            // A NULL key is skipped, a NULL value is kept.
            (
                packed(
                    vec![Some(1), None, Some(3), Some(4)],
                    keys(vec![Some(1.0), Some(2.0), Some(0.0), None]),
                ),
                ScalarValue::Null,
                int(3),
            ),
            // The first of equal keys, -0.0 and 0.0 among them.
            (
                packed(vec![Some(1), Some(2)], keys(vec![Some(0.0), Some(-0.0)])),
                int(1),
                int(1),
            ),
            // NaN loses to every number, on either side of it.
            (
                packed(
                    vec![Some(1), Some(2), Some(3), Some(4)],
                    keys(vec![Some(nan), Some(1.0), Some(5.0), Some(nan)]),
                ),
                int(3),
                int(2),
            ),
            (
                packed(vec![Some(1), Some(2)], keys(vec![Some(nan), Some(nan)])),
                int(1),
                int(1),
            ),
            (
                packed(vec![Some(1)], keys(vec![None])),
                ScalarValue::Null,
                ScalarValue::Null,
            ),
            (
                packed(
                    vec![Some(1), Some(2)],
                    Arc::new(BooleanArray::from(vec![false, true])),
                ),
                int(2),
                int(1),
            ),
        ];
        for (i, (input, max, min)) in cases.into_iter().enumerate() {
            assert_eq!(both(Pick::Max, &input), max, "max_by, case {i}");
            assert_eq!(both(Pick::Min, &input), min, "min_by, case {i}");
        }
    }

    #[test]
    fn arbitrary_takes_a_value_that_is_not_null() {
        let input: ArrayRef = Arc::new(BooleanArray::from(vec![None, Some(true), Some(false)]));
        assert_eq!(both(Pick::First, &input), ScalarValue::Boolean(true));
        let nulls = arrow::array::new_null_array(&DataType::Null, 2);
        assert_eq!(both(Pick::First, &nulls), ScalarValue::Null);
    }

    #[test]
    fn state_with_text_is_written_as_rows_and_read_back() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")]));
        let keys: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let input = pack_input(text.clone(), keys).unwrap();
        for (pick, input) in [(Pick::Max, &input), (Pick::First, &text)] {
            let mut acc = GroupedPickAccumulator::new(pick);
            acc.ensure_capacity(4);
            acc.add_input(&[0, 1, 2], input).unwrap();
            assert_eq!(acc.payload_bytes, 4);
            let before: Vec<_> = (0..4).map(|g| acc.evaluate(g).unwrap()).collect();
            let (ids, rows) = acc
                .state_as_input(0..4, input.data_type())
                .unwrap()
                .unwrap();
            acc.release_payloads(0..4);
            assert_eq!(acc.payload_bytes, 0);
            acc.add_input(&ids, &rows).unwrap();
            let after: Vec<_> = (0..4).map(|g| acc.evaluate(g).unwrap()).collect();
            assert_eq!(after, before);
        }
        // Numbers are not worth moving.
        let ints = packed(vec![Some(1)], Arc::new(Int32Array::from(vec![1])));
        let mut acc = GroupedPickAccumulator::new(Pick::Max);
        acc.ensure_capacity(1);
        acc.add_input(&[0], &ints).unwrap();
        assert!(acc
            .state_as_input(0..1, ints.data_type())
            .unwrap()
            .is_none());
    }
}
