//! `approx_distinct(x [, e])`: the number of distinct values, estimated
//! with HyperLogLog.
//!
//! A group's [`Sketch`] keeps the hashes themselves while they are few, so
//! small counts are exact and a group of a few values takes a few bytes.
//! After that it is an array of registers, one byte each, whose number
//! follows from the maximum standard error `e` as in Trino: 2048 for the
//! default of 2.3%.
//!
//! A distributed plan splits the aggregate (see `rewrite_avg_for_split` in
//! the planner's `fragment.rs`): `__approx_set` makes a sketch on each
//! worker, `__approx_set_merge` merges them, and the scalar function
//! `__approx_set_cardinality` reads the count. Workers must therefore agree
//! on the hash, which rules out AHash: it depends on the process and the
//! CPU.

use std::mem::size_of;

use arneb_common::error::ExecutionError;
use arneb_common::types::ScalarValue;
use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use arrow::datatypes::{self, DataType as ArrowType, Field};
use std::sync::Arc;
use twox_hash::XxHash64;

use crate::aggregate::{vec_bytes, Accumulator, GroupedAccumulator, SKIP_GROUP};

/// Trino's default maximum standard error.
const DEFAULT_ERROR: f64 = 0.023;

/// Hashes a sketch keeps before it switches to registers. At most an eighth
/// of the registers, as a hash takes eight bytes and a register one.
const MAX_HASHES: usize = 256;

fn invalid(message: impl Into<String>) -> ExecutionError {
    ExecutionError::InvalidOperation(message.into())
}

/// log2 of the registers needed for a maximum standard error.
fn index_bits(error: f64) -> Result<u32, ExecutionError> {
    if !(arneb_planner::APPROX_DISTINCT_MIN_ERROR..=arneb_planner::APPROX_DISTINCT_MAX_ERROR)
        .contains(&error)
    {
        return Err(invalid(format!(
            "approx_distinct: standard error {error} is out of range"
        )));
    }
    let registers = (1.0816 / (error * error)).ceil() as u32;
    Ok(registers.next_power_of_two().ilog2())
}

/// The distinct values seen by one group.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Sketch {
    /// log2 of the number of registers.
    bits: u32,
    state: State,
}

#[derive(Debug, Clone, PartialEq)]
enum State {
    /// The distinct hashes, sorted.
    Hashes(Vec<u64>),
    Registers(Vec<u8>),
}

impl Sketch {
    fn new(bits: u32) -> Self {
        Self {
            bits,
            state: State::Hashes(Vec::new()),
        }
    }

    fn max_hashes(bits: u32) -> usize {
        MAX_HASHES.min((1 << bits) / size_of::<u64>())
    }

    fn insert(&mut self, hash: u64) {
        match &mut self.state {
            State::Registers(registers) => set_register(registers, self.bits, hash),
            State::Hashes(hashes) => {
                let Err(position) = hashes.binary_search(&hash) else {
                    return;
                };
                if hashes.len() < Self::max_hashes(self.bits) {
                    hashes.insert(position, hash);
                    return;
                }
                let mut registers = vec![0; 1 << self.bits];
                for &h in hashes.iter().chain([&hash]) {
                    set_register(&mut registers, self.bits, h);
                }
                self.state = State::Registers(registers);
            }
        }
    }

    fn merge(&mut self, other: &Sketch) -> Result<(), ExecutionError> {
        if self.bits != other.bits {
            return Err(invalid("approx_distinct: sketches of different sizes"));
        }
        match (&mut self.state, &other.state) {
            (_, State::Hashes(hashes)) => hashes.iter().for_each(|&hash| self.insert(hash)),
            (State::Registers(ours), State::Registers(theirs)) => {
                for (our, &their) in ours.iter_mut().zip(theirs) {
                    *our = (*our).max(their);
                }
            }
            (State::Hashes(hashes), State::Registers(theirs)) => {
                let mut registers = theirs.clone();
                for &hash in hashes.iter() {
                    set_register(&mut registers, self.bits, hash);
                }
                self.state = State::Registers(registers);
            }
        }
        Ok(())
    }

    /// The estimated number of distinct values.
    pub(crate) fn cardinality(&self) -> i64 {
        match &self.state {
            State::Hashes(hashes) => hashes.len() as i64,
            State::Registers(registers) => estimate(registers, self.bits).round() as i64,
        }
    }

    fn heap_bytes(&self) -> usize {
        match &self.state {
            State::Hashes(hashes) => hashes.capacity() * size_of::<u64>(),
            State::Registers(registers) => registers.capacity(),
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = vec![self.bits as u8];
        match &self.state {
            State::Hashes(hashes) => {
                bytes.push(0);
                bytes.extend(hashes.iter().flat_map(|h| h.to_le_bytes()));
            }
            State::Registers(registers) => {
                bytes.push(1);
                bytes.extend_from_slice(registers);
            }
        }
        bytes
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self, ExecutionError> {
        let malformed = || invalid("approx_distinct: malformed sketch");
        let [bits @ 4..=16, kind, payload @ ..] = bytes else {
            return Err(malformed());
        };
        let bits = u32::from(*bits);
        let state = match kind {
            0 if payload.len().is_multiple_of(size_of::<u64>()) => State::Hashes(
                payload
                    .as_chunks()
                    .0
                    .iter()
                    .map(|h| u64::from_le_bytes(*h))
                    .collect(),
            ),
            1 if payload.len() == 1 << bits => State::Registers(payload.to_vec()),
            _ => return Err(malformed()),
        };
        Ok(Self { bits, state })
    }
}

/// The high bits of the hash choose the register; it keeps the longest run
/// of leading zeros seen in the rest, plus one.
fn set_register(registers: &mut [u8], bits: u32, hash: u64) {
    let register = &mut registers[(hash >> (64 - bits)) as usize];
    let rank = (hash << bits).leading_zeros().min(64 - bits) + 1;
    *register = (*register).max(rank as u8);
}

/// The improved raw estimator of O. Ertl, "New cardinality estimation
/// algorithms for HyperLogLog sketches" (2017), algorithm 6. It has no bias
/// to correct at any cardinality, so it needs no empirical tables.
fn estimate(registers: &[u8], bits: u32) -> f64 {
    let m = registers.len() as f64;
    let q = (64 - bits) as usize;
    let mut counts = vec![0u32; q + 2];
    for &register in registers {
        counts[usize::from(register).min(q + 1)] += 1;
    }
    let mut z = m * tau(1.0 - f64::from(counts[q + 1]) / m);
    for &count in counts[1..=q].iter().rev() {
        z = 0.5 * (z + f64::from(count));
    }
    z += m * sigma(f64::from(counts[0]) / m);
    m * m / (2.0 * std::f64::consts::LN_2 * z)
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let (mut y, mut z) = (1.0, x);
    loop {
        x *= x;
        let previous = z;
        z += x * y;
        y += y;
        if z == previous {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let (mut y, mut z) = (1.0, 1.0 - x);
    loop {
        x = x.sqrt();
        let previous = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if z == previous {
            return z / 3.0;
        }
    }
}

/// Calls `each(row, hash)` for every value of `values` that is not NULL.
/// Equal values have equal hashes in every process.
fn for_each_hash(
    values: &ArrayRef,
    mut each: impl FnMut(usize, u64),
) -> Result<(), ExecutionError> {
    let nulls = values.logical_nulls();
    let mut rows = |hash: &dyn Fn(usize) -> u64| {
        for row in 0..values.len() {
            if nulls.as_ref().is_none_or(|n| n.is_valid(row)) {
                each(row, hash(row));
            }
        }
    };
    let bytes = |bytes: &[u8]| XxHash64::oneshot(0, bytes);
    macro_rules! primitive {
        ($type:ident, |$v:ident| $bits:expr) => {{
            let array = values.as_primitive::<datatypes::$type>();
            rows(&|row| {
                let $v = array.value(row);
                bytes(&$bits.to_le_bytes())
            })
        }};
    }
    // `-0.0 = 0.0`, and all NaNs count as one value.
    let double = |v: f64| {
        if v.is_nan() {
            f64::NAN.to_bits()
        } else {
            (v + 0.0).to_bits()
        }
    };
    match values.data_type() {
        ArrowType::Null => {}
        ArrowType::Boolean => {
            let array = values.as_boolean();
            rows(&|row| bytes(&[u8::from(array.value(row))]));
        }
        ArrowType::Int8 => primitive!(Int8Type, |v| i64::from(v)),
        ArrowType::Int16 => primitive!(Int16Type, |v| i64::from(v)),
        ArrowType::Int32 => primitive!(Int32Type, |v| i64::from(v)),
        ArrowType::Int64 => primitive!(Int64Type, |v| v),
        ArrowType::Date32 => primitive!(Date32Type, |v| i64::from(v)),
        ArrowType::Float32 => primitive!(Float32Type, |v| double(f64::from(v))),
        ArrowType::Float64 => primitive!(Float64Type, |v| double(v)),
        ArrowType::Decimal64(..) => primitive!(Decimal64Type, |v| i128::from(v)),
        ArrowType::Decimal128(..) => primitive!(Decimal128Type, |v| v),
        ArrowType::Utf8 => {
            let array = values.as_string::<i32>();
            rows(&|row| bytes(array.value(row).as_bytes()));
        }
        ArrowType::LargeUtf8 => {
            let array = values.as_string::<i64>();
            rows(&|row| bytes(array.value(row).as_bytes()));
        }
        ArrowType::Binary => {
            let array = values.as_binary::<i32>();
            rows(&|row| bytes(array.value(row)));
        }
        // Timestamps, arrays, rows, dictionaries, ...
        other => {
            let field = arrow::row::SortField::new(other.clone());
            let encoded = arrow::row::RowConverter::new(vec![field])?
                .convert_columns(std::slice::from_ref(values))?;
            rows(&|row| bytes(encoded.row(row).as_ref()));
        }
    }
    Ok(())
}

/// The field of the standard error in a packed input.
const ERROR_FIELD: &str = "__approx_distinct_error";

/// Packs the value and the standard error of `approx_distinct(x, e)`.
pub(crate) fn pack_input(value: ArrayRef, error: ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let error = arrow::compute::cast(&error, &ArrowType::Float64)?;
    let fields = vec![
        Field::new("v", value.data_type().clone(), true),
        Field::new(ERROR_FIELD, ArrowType::Float64, true),
    ];
    Ok(Arc::new(StructArray::try_new(
        fields.into(),
        vec![value, error],
        None,
    )?))
}

/// The values of an input and log2 of its sketches' registers.
fn unpack_input(input: &ArrayRef) -> Result<(ArrayRef, u32), ExecutionError> {
    if let Some(packed) = input.as_struct_opt() {
        if packed.num_columns() == 2 && packed.fields()[1].name() == ERROR_FIELD {
            // The planner accepts only a constant.
            let errors = packed.column(1).as_primitive::<datatypes::Float64Type>();
            let error = errors.iter().next().flatten().unwrap_or(DEFAULT_ERROR);
            return Ok((packed.column(0).clone(), index_bits(error)?));
        }
    }
    Ok((input.clone(), index_bits(DEFAULT_ERROR)?))
}

/// Which of the aggregates over sketches this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// `approx_distinct`: values to a count.
    Single,
    /// `__approx_set`: values to a sketch.
    Partial,
    /// `__approx_set_merge`: sketches to a sketch.
    Merge,
}

impl Step {
    /// The step an aggregate name (in upper case) stands for.
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        match name {
            "APPROX_DISTINCT" => Some(Self::Single),
            "__APPROX_SET" => Some(Self::Partial),
            "__APPROX_SET_MERGE" => Some(Self::Merge),
            _ => None,
        }
    }
}

/// Per-group sketches.
#[derive(Debug)]
pub(crate) struct GroupedApproxDistinctAccumulator {
    step: Step,
    /// `None` until the group sees a value.
    groups: Vec<Option<Sketch>>,
    /// Sum of the sketches' `heap_bytes`.
    sketch_bytes: usize,
}

impl GroupedApproxDistinctAccumulator {
    pub(crate) fn new(step: Step) -> Self {
        Self {
            step,
            groups: Vec::new(),
            sketch_bytes: 0,
        }
    }

    fn update(
        &mut self,
        group: usize,
        bits: u32,
        change: impl FnOnce(&mut Sketch) -> Result<(), ExecutionError>,
    ) -> Result<(), ExecutionError> {
        let sketch = self.groups[group].get_or_insert_with(|| Sketch::new(bits));
        let before = sketch.heap_bytes();
        let result = change(sketch);
        self.sketch_bytes = self.sketch_bytes - before + sketch.heap_bytes();
        result
    }
}

impl GroupedAccumulator for GroupedApproxDistinctAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + self.sketch_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let bits = match self.step {
            Step::Merge => None,
            _ => Some(unpack_input(values)?.1),
        };
        // At most one more hash per row, and never more than the registers.
        let mut rows = std::collections::HashMap::<u32, usize>::new();
        for &id in ids {
            *rows.entry(id).or_default() += 1;
        }
        let mut bytes = self.heap_bytes(groups);
        for (id, rows) in rows {
            let sketch = self.groups.get(id as usize).and_then(Option::as_ref);
            let held = sketch.map_or(0, Sketch::heap_bytes);
            let registers = 1usize << sketch.map(|s| s.bits).or(bits).unwrap_or(16);
            let needed = match sketch.map(|s| &s.state) {
                _ if self.step == Step::Merge => registers,
                Some(State::Registers(_)) => held,
                Some(State::Hashes(hashes)) => hash_bytes(hashes.len() + rows).min(registers),
                None => hash_bytes(rows).min(registers),
            };
            bytes += needed.saturating_sub(held);
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.groups.len() < n {
            self.groups.resize(n, None);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        if self.step == Step::Merge {
            let sketches = values
                .as_binary_opt::<i32>()
                .ok_or_else(|| invalid("__approx_set_merge expects sketches"))?;
            for (sketch, &group) in sketches.iter().zip(group_ids) {
                if let Some(sketch) = sketch {
                    let sketch = Sketch::from_bytes(sketch)?;
                    self.update(group as usize, sketch.bits, |s| s.merge(&sketch))?;
                }
            }
            return Ok(());
        }
        let (values, bits) = unpack_input(values)?;
        let mut result = Ok(());
        for_each_hash(&values, |row, hash| {
            let group = group_ids[row] as usize;
            let updated = self.update(group, bits, |sketch| {
                sketch.insert(hash);
                Ok(())
            });
            if updated.is_err() {
                result = updated;
            }
        })?;
        result
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for sketch in &mut self.groups[groups] {
            self.sketch_bytes -= sketch.take().map_or(0, |s| s.heap_bytes());
        }
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        let sketch = self.groups.get(group_id as usize).and_then(Option::as_ref);
        Ok(match (self.step, sketch) {
            (Step::Single, sketch) => ScalarValue::Int64(sketch.map_or(0, Sketch::cardinality)),
            (_, Some(sketch)) => ScalarValue::Binary(sketch.to_bytes()),
            (_, None) => ScalarValue::Null,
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
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| invalid("approx_distinct: merge of another aggregate"))?;
        for (sketch, &group) in other.groups.iter().zip(group_remap) {
            if group == SKIP_GROUP {
                continue;
            }
            self.ensure_capacity(group as usize + 1);
            if let Some(sketch) = sketch {
                self.update(group as usize, sketch.bits, |s| s.merge(sketch))?;
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Bytes of a `Vec` grown to hold `n` hashes by doubling from four.
fn hash_bytes(n: usize) -> usize {
    n.next_power_of_two().max(4) * size_of::<u64>()
}

/// The same aggregate for one group.
#[derive(Debug)]
pub(crate) struct ApproxDistinctAccumulator(GroupedApproxDistinctAccumulator);

impl ApproxDistinctAccumulator {
    pub(crate) fn new(step: Step) -> Self {
        let mut grouped = GroupedApproxDistinctAccumulator::new(step);
        grouped.ensure_capacity(1);
        Self(grouped)
    }
}

impl Accumulator for ApproxDistinctAccumulator {
    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        self.0.add_input(&vec![0; values.len()], values)
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        self.0.evaluate(0)
    }

    fn reset(&mut self) {
        *self = Self::new(self.0.step);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| invalid("approx_distinct: merge of another aggregate"))?;
        self.0.merge_from(&other.0, &[0])
    }

    fn heap_bytes(&self) -> usize {
        self.0.heap_bytes(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, ListArray, StringArray};

    fn ints(range: std::ops::Range<i64>) -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(range))
    }

    fn count(input: &ArrayRef) -> i64 {
        let mut acc = ApproxDistinctAccumulator::new(Step::Single);
        acc.update_batch(input).unwrap();
        match acc.evaluate().unwrap() {
            ScalarValue::Int64(n) => n,
            other => panic!("not a count: {other:?}"),
        }
    }

    #[test]
    fn registers_follow_trinos_formula() {
        for (error, registers) in [(0.0040625, 65536), (0.01, 16384), (0.023, 2048), (0.26, 16)] {
            assert_eq!(1 << index_bits(error).unwrap(), registers, "{error}");
        }
        assert!(index_bits(0.004).is_err());
        assert!(index_bits(0.3).is_err());
        assert!(index_bits(f64::NAN).is_err());
    }

    /// Pins the hash: workers of different builds exchange sketches.
    #[test]
    fn hash_is_stable() {
        let mut hashes = Vec::new();
        for_each_hash(&ints(1..2), |_, h| hashes.push(h)).unwrap();
        let text: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
        for_each_hash(&text, |_, h| hashes.push(h)).unwrap();
        // XXH64 with seed 0; the second value is the published one for "a".
        assert_eq!(hashes[1], 0xd24e_c4f1_a98c_6e5b);
        assert_eq!(hashes[0], XxHash64::oneshot(0, &1i64.to_le_bytes()));
    }

    #[test]
    fn small_counts_are_exact_and_large_ones_within_the_error() {
        assert_eq!(count(&ints(0..0)), 0);
        assert_eq!(count(&ints(0..256)), 256);
        // The root mean square of the relative error is the standard error.
        for error in [0.023, 0.26, 0.01] {
            let (mut squares, mut runs, mut start) = (0.0, 0, 0);
            for size in [300i64, 1000, 3000, 10_000] {
                for _ in 0..100 {
                    // No two runs share a value, so the errors are independent.
                    let values = ints(start..start + size);
                    start += size;
                    let errors: ArrayRef = Arc::new(Float64Array::from(vec![error; values.len()]));
                    let estimate = count(&pack_input(values, errors).unwrap());
                    let relative = (estimate - size) as f64 / size as f64;
                    squares += relative * relative;
                    runs += 1;
                }
            }
            let rms = (squares / f64::from(runs)).sqrt();
            // Registers are a power of two, so the error is below the one
            // asked for, except with the fewest: 16 registers give 0.30 here
            // and 0.29 in Trino 484.
            assert!(rms < 1.2 * error, "error {error}: {rms}");
        }
    }

    #[test]
    fn equal_values_count_once() {
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(0.0),
            Some(-0.0),
            Some(f64::NAN),
            Some(-f64::NAN),
            None,
        ]));
        assert_eq!(count(&floats), 2);
        let nulls: ArrayRef = Arc::new(arrow::array::NullArray::new(3));
        assert_eq!(count(&nulls), 0);
        let lists: ArrayRef = Arc::new(
            ListArray::from_iter_primitive::<datatypes::Int64Type, _, _>(vec![
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(2), Some(1)]),
                None,
            ]),
        );
        assert_eq!(count(&lists), 2);
    }

    /// Splitting the rows over sketches, serialized or not, gives the
    /// estimate of one sketch.
    #[test]
    fn merged_sketches_equal_one_sketch() {
        for size in [0i64, 10, 200, 400, 20_000] {
            let whole = count(&ints(0..size));
            // Overlapping parts of different sizes.
            let parts = [ints(0..size / 10), ints(size / 20..size), ints(0..0)];
            let mut merged = GroupedApproxDistinctAccumulator::new(Step::Merge);
            merged.ensure_capacity(1);
            let mut direct = ApproxDistinctAccumulator::new(Step::Single);
            for part in &parts {
                let mut partial = ApproxDistinctAccumulator::new(Step::Partial);
                partial.update_batch(part).unwrap();
                let sketch: ArrayRef = match partial.evaluate().unwrap() {
                    ScalarValue::Binary(b) => {
                        Arc::new(arrow::array::BinaryArray::from(vec![b.as_slice()]))
                    }
                    _ => Arc::new(arrow::array::BinaryArray::from(vec![None::<&[u8]>])),
                };
                merged.add_input(&[0], &sketch).unwrap();
                let mut single = ApproxDistinctAccumulator::new(Step::Single);
                single.update_batch(part).unwrap();
                direct.merge(&single).unwrap();
            }
            let from_sketches = match merged.evaluate(0).unwrap() {
                ScalarValue::Binary(b) => Sketch::from_bytes(&b).unwrap().cardinality(),
                _ => 0,
            };
            assert_eq!(from_sketches, whole, "{size}");
            assert_eq!(direct.evaluate().unwrap(), ScalarValue::Int64(whole));
        }
        assert!(Sketch::from_bytes(&[]).is_err());
        assert!(Sketch::from_bytes(&[11, 1, 0]).is_err());
        assert!(Sketch::from_bytes(&[99, 0]).is_err());
    }

    #[test]
    fn memory_is_projected_before_and_tracked_after_each_batch() {
        let mut acc = GroupedApproxDistinctAccumulator::new(Step::Single);
        for batch in 0..6i64 {
            let values = ints(batch * 400..(batch + 1) * 400);
            let ids: Vec<u32> = (0..400)
                .map(|row| if row < 300 { 0 } else { row })
                .collect();
            let projected = acc.batch_heap_bytes(400, &ids, &values).unwrap();
            acc.ensure_capacity(400);
            acc.add_input(&ids, &values).unwrap();
            let held: usize = acc.groups.iter().flatten().map(Sketch::heap_bytes).sum();
            assert_eq!(acc.sketch_bytes, held);
            assert!(acc.heap_bytes(400) <= projected, "batch {batch}");
        }
        acc.release_payloads(0..400);
        assert_eq!(acc.sketch_bytes, 0);
    }
}
