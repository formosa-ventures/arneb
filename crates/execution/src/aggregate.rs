//! Accumulator trait and built-in aggregate function implementations.
//!
//! Each accumulator processes batches of values and produces a single
//! scalar result. Used by [`super::operator::HashAggregateExec`].

use arneb_common::error::ExecutionError;
use arneb_common::float_zero::{positive_zero_f32, positive_zero_f64};
use arneb_common::types::{ScalarValue, TimeUnit};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::datatypes;

use crate::approx_distinct::{self, ApproxDistinctAccumulator, GroupedApproxDistinctAccumulator};
use crate::approx_percentile::{ApproxPercentileAccumulator, GroupedApproxPercentileAccumulator};
use crate::fast_hash::FastHashSet;
use crate::group_key::{DistinctKey, GroupKey};
use crate::max_by::{GroupedPickAccumulator, Pick, PickAccumulator};

// Vec::resize uses amortized growth when the requested length exceeds capacity.
pub(crate) fn vec_bytes<T>(values: &Vec<T>, groups: usize) -> usize {
    let size = size_of::<T>();
    let capacity = values.capacity();
    if groups <= capacity {
        capacity * size
    } else {
        let minimum = if size == 1 {
            8
        } else if size <= 1024 {
            4
        } else {
            1
        };
        groups.max(capacity.saturating_mul(2)).max(minimum) * size
    }
}

pub(crate) fn scalar_heap_bytes(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) => s.capacity(),
        ScalarValue::Binary(b) => b.capacity(),
        ScalarValue::Timestamp {
            timezone: Some(s), ..
        } => s.capacity(),
        ScalarValue::List { element, values } => {
            size_of_val(element.as_ref())
                + vec_bytes(values, 0)
                + values.iter().map(scalar_heap_bytes).sum::<usize>()
        }
        _ => 0,
    }
}

/// A `group_remap` entry that [`GroupedAccumulator::merge_from`] skips: the
/// group is left out of the merge. A grace partition merges only its own
/// groups of a state this way (`agg_state_grace`), so the state of other
/// partitions is never added anywhere, where it could overflow.
pub(crate) const SKIP_GROUP: u32 = u32::MAX;

/// A batch-aware aggregate accumulator that owns the per-group state for
/// **one** aggregate function across **all** groups.
///
/// Compare with [`Accumulator`]: that trait expects one instance per
/// group, which forces the caller to dispatch per-row through a
/// `Box<dyn Accumulator>` and slice the input array down to a single
/// row. `GroupedAccumulator` lets the operator pass a whole batch in a
/// single call, with a pre-computed `group_ids: &[u32]` (one id per
/// row). The inner position loop lives inside the concrete impl, which
/// can use direct typed-array access — no per-row allocation, no
/// per-row dyn dispatch.
///
/// Used by `HashAggregateExec`; a DISTINCT aggregate is a
/// [`GroupedDistinctAccumulator`].
pub trait GroupedAccumulator: Send + Sync {
    /// Heap bytes after ensuring capacity for this many groups (zero measures current state).
    fn heap_bytes(&self, groups: usize) -> usize;

    /// Project state after this batch, including payloads retained by add_input.
    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        _values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        Ok(self.heap_bytes(groups))
    }

    /// Grow internal per-group state to at least `num_groups` slots.
    ///
    /// `HashAggregateExec` calls this once per batch with the current
    /// `GroupByHash::num_groups()` before invoking [`add_input`]. Calls
    /// MUST be monotonic — `num_groups` only ever grows.
    fn ensure_capacity(&mut self, num_groups: usize);

    /// For every row `i` in `values`, fold `values[i]` into the
    /// accumulator slot indexed by `group_ids[i]`. Rows where
    /// `values.is_null(i)` are skipped per the standard SQL aggregate
    /// null-semantics (`COUNT(*)` is the exception — it counts every
    /// position regardless of the value column).
    ///
    /// `group_ids.len()` MUST equal `values.len()`.
    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError>;

    /// Drop variable-size payloads once these groups have been emitted.
    fn release_payloads(&mut self, _groups: std::ops::Range<usize>) {}

    /// The state of `groups` as input rows: `(group ids, values)` in
    /// `input_type`, the type `add_input` takes, such that passing them to
    /// `add_input` after [`Self::release_payloads`] rebuilds exactly this
    /// state. A spilling aggregate writes them to disk to free the state
    /// (#316). `None` when there is nothing to free (fixed-size state) or
    /// the rows would not rebuild the state exactly; the state then stays
    /// in memory.
    fn state_as_input(
        &self,
        _groups: std::ops::Range<usize>,
        _input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        Ok(None)
    }

    /// Materialise the aggregate for a single group.
    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError>;

    /// Number of groups for which this accumulator has reserved state.
    fn num_groups(&self) -> usize;

    /// Merge `other`'s state into `self`, mapping each `g` in
    /// `0..other.num_groups()` through `group_remap` (so
    /// `self.state[group_remap[g]] ⊕= other.state[g]`). Groups mapped to
    /// [`SKIP_GROUP`] are left out: their state is neither read into `self`
    /// nor does it make `self` grow.
    ///
    /// Used by the parallel partial-merge step in
    /// `HashAggregateExec::execute_parallel`. Default impl returns
    /// `Err` to make missing impls obvious.
    fn merge_from(
        &mut self,
        _other: &dyn GroupedAccumulator,
        _group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        Err(ExecutionError::InvalidOperation(
            "this GroupedAccumulator does not support merge_from".to_string(),
        ))
    }

    /// Up-cast for `merge_from` to downcast `other` back to the
    /// concrete type. Each concrete impl returns `&self`.
    fn as_any(&self) -> &dyn std::any::Any;
}

/// An accumulator that consumes array batches and produces a single scalar.
pub trait Accumulator: Send + Sync {
    /// Incorporates a batch of values into the running aggregate.
    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError>;

    /// Returns the final aggregate value.
    fn evaluate(&self) -> Result<ScalarValue, ExecutionError>;

    /// Resets the accumulator to its initial state.
    fn reset(&mut self);

    /// Up-cast for partial-state merge via downcasting. Each concrete
    /// accumulator type returns `&self` here.
    fn as_any(&self) -> &dyn std::any::Any;

    /// Merge another accumulator's partial state into `self`. Used by
    /// parallel hash aggregate to combine per-partition sub-maps.
    /// Returns `Err` when the implementor does not support merge (the
    /// caller falls back to a single-partition aggregate path).
    fn merge(&mut self, _other: &dyn Accumulator) -> Result<(), ExecutionError> {
        Err(ExecutionError::InvalidOperation(
            "this accumulator does not support parallel merge".to_string(),
        ))
    }

    /// Approximate heap bytes the accumulator's state holds, for memory
    /// accounting against the query's pool. An accumulator whose state
    /// does not grow with its input keeps the default 0; one that keeps
    /// input values (`DISTINCT`) reports them. Must be cheap: the
    /// aggregate operators call it after every update.
    fn heap_bytes(&self) -> usize {
        0
    }
}

// ---------------------------------------------------------------------------
// COUNT
// ---------------------------------------------------------------------------

/// Counts non-null values (or all rows for `COUNT(*)`).
#[derive(Debug, Default)]
pub struct CountAccumulator {
    count: i64,
    count_star: bool,
}

impl CountAccumulator {
    /// Creates a `COUNT(expr)` accumulator (counts non-null values).
    pub fn new() -> Self {
        Self {
            count: 0,
            count_star: false,
        }
    }

    /// Creates a `COUNT(*)` accumulator (counts all rows).
    pub fn count_star() -> Self {
        Self {
            count: 0,
            count_star: true,
        }
    }
}

impl Accumulator for CountAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<CountAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "CountAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        self.count += other.count;
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        if self.count_star {
            self.count += values.len() as i64;
        } else {
            // Count non-null values. Logical nulls, so a `NullArray`
            // (`count(NULL)`), which has no validity buffer, counts none.
            self.count += (values.len() - values.logical_null_count()) as i64;
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(ScalarValue::Int64(self.count))
    }

    fn reset(&mut self) {
        self.count = 0;
    }
}

fn checked_decimal_add(a: i128, b: i128) -> Result<i128, ExecutionError> {
    a.checked_add(b)
        .ok_or_else(|| ExecutionError::InvalidOperation("Decimal overflow".to_string()))
}

/// Largest unscaled value a DECIMAL(38, _) can hold.
const MAX_DECIMAL38: i128 = 10i128.pow(38) - 1;

/// [`checked_decimal_add`] that also rejects results outside DECIMAL(38):
/// SUM's DECIMAL(38, s) output can't hold a value between 10^38 - 1 and
/// `i128::MAX`. AVG keeps the plain i128 check, since its result is divided
/// back into range.
fn checked_decimal38_add(a: i128, b: i128) -> Result<i128, ExecutionError> {
    let sum = checked_decimal_add(a, b)?;
    if sum.unsigned_abs() > MAX_DECIMAL38 as u128 {
        return Err(ExecutionError::InvalidOperation(
            "Decimal overflow".to_string(),
        ));
    }
    Ok(sum)
}

/// A BIGINT sum that left the signed 64-bit range. Trino's `sum(bigint)`
/// adds with `Math.addExact` and fails the same way, rather than wrapping.
fn bigint_sum_overflow() -> ExecutionError {
    ExecutionError::Data {
        kind: arneb_common::error::DataErrorKind::NumericValueOutOfRange,
        message: "bigint addition overflow".to_string(),
    }
}

fn checked_bigint_add(a: i64, b: i64) -> Result<i64, ExecutionError> {
    a.checked_add(b).ok_or_else(bigint_sum_overflow)
}

/// Adds `v` to `*sum`, wrapping, and records whether it overflowed. Hot
/// loops OR the flags together and check once after the loop, so the
/// per-row add stays branch-free.
#[inline(always)]
fn add_flagging_overflow(sum: &mut i64, v: i64, overflowed: &mut bool) {
    let (next, o) = sum.overflowing_add(v);
    *sum = next;
    *overflowed |= o;
}

/// Widens TINYINT/SMALLINT input to BIGINT so SUM/AVG reuse the Int64 path
/// (Trino types them BIGINT/DOUBLE; see `function_return_type`).
fn widen_small_int(values: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    use arrow::datatypes::DataType::{Int16, Int64, Int8};
    match values.data_type() {
        Int8 | Int16 => Ok(arrow::compute::cast(values, &Int64)?),
        _ => Ok(std::sync::Arc::clone(values)),
    }
}

// ---------------------------------------------------------------------------
// SUM
// ---------------------------------------------------------------------------

/// Sums numeric values.
#[derive(Debug, Default)]
pub struct SumAccumulator {
    sum_i64: i64,
    sum_f64: f64,
    sum_decimal: i128,
    decimal_precision: u8,
    decimal_scale: i8,
    is_float: bool,
    is_decimal: bool,
    has_values: bool,
}

impl SumAccumulator {
    /// Creates a new sum accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for SumAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<SumAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("SumAccumulator::merge: type mismatch".to_string())
            })?;
        self.sum_i64 = checked_bigint_add(self.sum_i64, other.sum_i64)?;
        self.sum_f64 += other.sum_f64;
        self.sum_decimal = checked_decimal38_add(self.sum_decimal, other.sum_decimal)?;
        self.has_values |= other.has_values;
        self.is_float |= other.is_float;
        if other.is_decimal {
            self.is_decimal = true;
            self.decimal_precision = self.decimal_precision.max(other.decimal_precision);
            // Both sides must share scale by SQL invariant.
            self.decimal_scale = other.decimal_scale;
        }
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        use arrow::datatypes::DataType::*;
        let values = &widen_small_int(values)?;

        match values.data_type() {
            Int32 => {
                let arr = values.as_primitive::<datatypes::Int32Type>();
                let mut overflowed = false;
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        add_flagging_overflow(
                            &mut self.sum_i64,
                            i64::from(arr.value(i)),
                            &mut overflowed,
                        );
                        self.has_values = true;
                    }
                }
                if overflowed {
                    return Err(bigint_sum_overflow());
                }
            }
            Int64 => {
                let arr = values.as_primitive::<datatypes::Int64Type>();
                let mut overflowed = false;
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        add_flagging_overflow(&mut self.sum_i64, arr.value(i), &mut overflowed);
                        self.has_values = true;
                    }
                }
                if overflowed {
                    return Err(bigint_sum_overflow());
                }
            }
            Float32 => {
                self.is_float = true;
                let arr = values.as_primitive::<datatypes::Float32Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum_f64 += arr.value(i) as f64;
                        self.has_values = true;
                    }
                }
            }
            Float64 => {
                self.is_float = true;
                let arr = values.as_primitive::<datatypes::Float64Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum_f64 += arr.value(i);
                        self.has_values = true;
                    }
                }
            }
            Decimal128(p, s) => {
                self.is_decimal = true;
                self.decimal_precision = *p;
                self.decimal_scale = *s;
                let arr = values.as_primitive::<datatypes::Decimal128Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum_decimal = checked_decimal38_add(self.sum_decimal, arr.value(i))?;
                        self.has_values = true;
                    }
                }
            }
            dt => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "SUM not supported for type {dt:?}"
                )));
            }
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        if !self.has_values {
            return Ok(ScalarValue::Null);
        }
        if self.is_decimal {
            Ok(ScalarValue::Decimal128 {
                value: self.sum_decimal,
                precision: 38, // widen to max precision for SUM
                scale: self.decimal_scale,
            })
        } else if self.is_float {
            Ok(ScalarValue::Float64(self.sum_f64 + self.sum_i64 as f64))
        } else {
            Ok(ScalarValue::Int64(self.sum_i64))
        }
    }

    fn reset(&mut self) {
        self.sum_i64 = 0;
        self.sum_f64 = 0.0;
        self.sum_decimal = 0;
        self.is_float = false;
        self.is_decimal = false;
        self.has_values = false;
    }
}

// ---------------------------------------------------------------------------
// AVG
// ---------------------------------------------------------------------------

/// Computes the average of numeric values: DOUBLE for integer/float input,
/// `DECIMAL(p, s)` (exact, rounded half-up) for `DECIMAL(p, s)` input.
#[derive(Debug, Default)]
pub struct AvgAccumulator {
    sum: f64,
    sum_decimal: i128,
    /// `(precision, scale)` of the input once a Decimal128 batch is seen.
    decimal: Option<(u8, i8)>,
    count: i64,
}

impl AvgAccumulator {
    /// Creates a new average accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for AvgAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<AvgAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("AvgAccumulator::merge: type mismatch".to_string())
            })?;
        self.sum += other.sum;
        self.sum_decimal = checked_decimal_add(self.sum_decimal, other.sum_decimal)?;
        self.decimal = self.decimal.or(other.decimal);
        self.count += other.count;
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        use arrow::datatypes::DataType::*;
        let values = &widen_small_int(values)?;

        match values.data_type() {
            Int32 => {
                let arr = values.as_primitive::<datatypes::Int32Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum += arr.value(i) as f64;
                        self.count += 1;
                    }
                }
            }
            Int64 => {
                let arr = values.as_primitive::<datatypes::Int64Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum += arr.value(i) as f64;
                        self.count += 1;
                    }
                }
            }
            Float32 => {
                let arr = values.as_primitive::<datatypes::Float32Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum += arr.value(i) as f64;
                        self.count += 1;
                    }
                }
            }
            Float64 => {
                let arr = values.as_primitive::<datatypes::Float64Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum += arr.value(i);
                        self.count += 1;
                    }
                }
            }
            Decimal128(p, s) => {
                self.decimal = Some((*p, *s));
                let arr = values.as_primitive::<datatypes::Decimal128Type>();
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        self.sum_decimal = checked_decimal_add(self.sum_decimal, arr.value(i))?;
                        self.count += 1;
                    }
                }
            }
            dt => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "AVG not supported for type {dt:?}"
                )));
            }
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(avg_value(
            self.count,
            self.sum,
            self.sum_decimal,
            self.decimal,
        ))
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Final AVG value shared by the single and grouped accumulators.
fn avg_value(count: i64, sum: f64, sum_decimal: i128, decimal: Option<(u8, i8)>) -> ScalarValue {
    if count == 0 {
        return ScalarValue::Null;
    }
    match decimal {
        Some((precision, scale)) => ScalarValue::Decimal128 {
            value: div_round_half_up(sum_decimal, count as i128),
            precision,
            scale,
        },
        None => ScalarValue::Float64(sum / count as f64),
    }
}

/// `n / d` rounded half away from zero (Trino's decimal AVG rounding).
pub(crate) fn div_round_half_up(n: i128, d: i128) -> i128 {
    let (q, r) = (n / d, n % d);
    if 2 * r.abs() >= d {
        q + n.signum()
    } else {
        q
    }
}

// ---------------------------------------------------------------------------
// Variance and standard deviation
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, Copy)]
struct VarianceState {
    count: u64,
    mean: f64,
    m2: f64,
}

impl VarianceState {
    fn add(&mut self, value: f64) {
        self.count += 1;
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        self.m2 += delta * (value - self.mean);
    }

    fn merge(&mut self, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        let total = self.count + other.count;
        let delta = other.mean - self.mean;
        self.m2 += other.m2 + delta * delta * self.count as f64 * other.count as f64 / total as f64;
        self.mean += delta * other.count as f64 / total as f64;
        self.count = total;
    }

    fn evaluate(&self, sample: bool, stddev: bool) -> ScalarValue {
        if self.count == 0 || (sample && self.count < 2) {
            return ScalarValue::Null;
        }
        let variance = (self.m2 / (self.count - u64::from(sample)) as f64).max(0.0);
        ScalarValue::Float64(if stddev { variance.sqrt() } else { variance })
    }
}

fn variance_input(values: &ArrayRef, index: usize) -> Result<Option<f64>, ExecutionError> {
    use arrow::datatypes::DataType::*;
    if values.is_null(index) {
        return Ok(None);
    }
    let value = match values.data_type() {
        Int8 => values.as_primitive::<datatypes::Int8Type>().value(index) as f64,
        Int16 => values.as_primitive::<datatypes::Int16Type>().value(index) as f64,
        Int32 => values.as_primitive::<datatypes::Int32Type>().value(index) as f64,
        Int64 => values.as_primitive::<datatypes::Int64Type>().value(index) as f64,
        Float32 => values.as_primitive::<datatypes::Float32Type>().value(index) as f64,
        Float64 => values.as_primitive::<datatypes::Float64Type>().value(index),
        Decimal128(_, scale) => {
            values
                .as_primitive::<datatypes::Decimal128Type>()
                .value(index) as f64
                / 10_f64.powi(i32::from(*scale))
        }
        dt => {
            return Err(ExecutionError::InvalidOperation(format!(
                "variance not supported for type {dt:?}"
            )))
        }
    };
    Ok(Some(value))
}

#[derive(Debug)]
struct VarianceAccumulator {
    state: VarianceState,
    sample: bool,
    stddev: bool,
}

impl Accumulator for VarianceAccumulator {
    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        for i in 0..values.len() {
            if let Some(value) = variance_input(values, i)? {
                self.state.add(value);
            }
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.state.evaluate(self.sample, self.stddev))
    }

    fn reset(&mut self) {
        self.state = VarianceState::default();
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation("variance accumulator type mismatch".to_string())
        })?;
        self.state.merge(other.state);
        Ok(())
    }
}

#[derive(Debug)]
struct GroupedVarianceAccumulator {
    states: Vec<VarianceState>,
    sample: bool,
    stddev: bool,
}

impl GroupedAccumulator for GroupedVarianceAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.states, groups)
    }

    fn ensure_capacity(&mut self, n: usize) {
        self.states.resize(n, VarianceState::default());
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        for (i, &group) in group_ids.iter().enumerate() {
            if let Some(value) = variance_input(values, i)? {
                self.states[group as usize].add(value);
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        Ok(self.states[group_id as usize].evaluate(self.sample, self.stddev))
    }

    fn num_groups(&self) -> usize {
        self.states.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "grouped variance accumulator type mismatch".to_string(),
            )
        })?;
        for (i, &group) in group_remap.iter().enumerate().take(other.states.len()) {
            if group == SKIP_GROUP {
                continue;
            }
            self.states[group as usize].merge(other.states[i]);
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn variance_mode(name: &str) -> Option<(bool, bool)> {
    match name {
        "STDDEV_SAMP" | "STDDEV" => Some((true, true)),
        "STDDEV_POP" => Some((false, true)),
        "VAR_SAMP" | "VARIANCE" => Some((true, false)),
        "VAR_POP" => Some((false, false)),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// MIN
// ---------------------------------------------------------------------------

/// Tracks the minimum value.
#[derive(Debug, Default)]
pub struct MinAccumulator {
    min: Option<OrdScalar>,
}

impl MinAccumulator {
    /// Creates a new min accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for MinAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<MinAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("MinAccumulator::merge: type mismatch".to_string())
            })?;
        if let Some(o) = &other.min {
            self.min = Some(match self.min.take() {
                Some(current) if o < &current => o.clone(),
                Some(current) => current,
                None => o.clone(),
            });
        }
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        for i in 0..values.len() {
            if values.is_null(i) {
                continue;
            }
            let val = extract_ordscalar(values, i)?;
            self.min = Some(match self.min.take() {
                Some(current) if val < current => val,
                Some(current) => current,
                None => val,
            });
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        match &self.min {
            Some(v) => Ok(v.to_scalar()),
            None => Ok(ScalarValue::Null),
        }
    }

    fn reset(&mut self) {
        self.min = None;
    }
}

// ---------------------------------------------------------------------------
// MAX
// ---------------------------------------------------------------------------

/// Tracks the maximum value.
#[derive(Debug, Default)]
pub struct MaxAccumulator {
    max: Option<OrdScalar>,
}

impl MaxAccumulator {
    /// Creates a new max accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for MaxAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<MaxAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("MaxAccumulator::merge: type mismatch".to_string())
            })?;
        if let Some(o) = &other.max {
            self.max = Some(match self.max.take() {
                Some(current) if o > &current => o.clone(),
                Some(current) => current,
                None => o.clone(),
            });
        }
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        for i in 0..values.len() {
            if values.is_null(i) {
                continue;
            }
            let val = extract_ordscalar(values, i)?;
            self.max = Some(match self.max.take() {
                Some(current) if val > current => val,
                Some(current) => current,
                None => val,
            });
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        match &self.max {
            Some(v) => Ok(v.to_scalar()),
            None => Ok(ScalarValue::Null),
        }
    }

    fn reset(&mut self) {
        self.max = None;
    }
}

// ---------------------------------------------------------------------------
// Comparable scalar helper
// ---------------------------------------------------------------------------

/// A scalar value that supports total ordering for min/max.
#[derive(Debug, Clone)]
enum OrdScalar {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Date32(i32),
    Decimal128(i128, u8, i8),
    Timestamp(i64, arneb_common::types::TimeUnit, Option<String>),
}

impl OrdScalar {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Utf8(s) | Self::Timestamp(_, _, Some(s)) => s.capacity(),
            Self::Binary(b) => b.capacity(),
            _ => 0,
        }
    }

    fn to_scalar(&self) -> ScalarValue {
        match self {
            OrdScalar::Boolean(v) => ScalarValue::Boolean(*v),
            // `ScalarValue` has no 8/16-bit integer; `scalars_to_array`
            // narrows these back to the column's declared type.
            OrdScalar::Int8(v) => ScalarValue::Int32(i32::from(*v)),
            OrdScalar::Int16(v) => ScalarValue::Int32(i32::from(*v)),
            OrdScalar::Int32(v) => ScalarValue::Int32(*v),
            OrdScalar::Int64(v) => ScalarValue::Int64(*v),
            OrdScalar::Float32(v) => ScalarValue::Float32(*v),
            OrdScalar::Float64(v) => ScalarValue::Float64(*v),
            OrdScalar::Utf8(v) => ScalarValue::Utf8(v.clone()),
            OrdScalar::Binary(v) => ScalarValue::Binary(v.clone()),
            OrdScalar::Date32(v) => ScalarValue::Date32(*v),
            OrdScalar::Decimal128(v, p, s) => ScalarValue::Decimal128 {
                value: *v,
                precision: *p,
                scale: *s,
            },
            OrdScalar::Timestamp(v, u, tz) => ScalarValue::Timestamp {
                value: *v,
                unit: *u,
                timezone: tz.clone(),
            },
        }
    }
}

impl PartialEq for OrdScalar {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for OrdScalar {}

impl PartialOrd for OrdScalar {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdScalar {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (OrdScalar::Boolean(a), OrdScalar::Boolean(b)) => a.cmp(b),
            (OrdScalar::Int8(a), OrdScalar::Int8(b)) => a.cmp(b),
            (OrdScalar::Int16(a), OrdScalar::Int16(b)) => a.cmp(b),
            (OrdScalar::Int32(a), OrdScalar::Int32(b)) => a.cmp(b),
            (OrdScalar::Int64(a), OrdScalar::Int64(b)) => a.cmp(b),
            (OrdScalar::Float32(a), OrdScalar::Float32(b)) => a.total_cmp(b),
            (OrdScalar::Float64(a), OrdScalar::Float64(b)) => a.total_cmp(b),
            (OrdScalar::Utf8(a), OrdScalar::Utf8(b)) => a.cmp(b),
            (OrdScalar::Binary(a), OrdScalar::Binary(b)) => a.cmp(b),
            (OrdScalar::Date32(a), OrdScalar::Date32(b)) => a.cmp(b),
            (OrdScalar::Decimal128(a, _, _), OrdScalar::Decimal128(b, _, _)) => a.cmp(b),
            (OrdScalar::Timestamp(a, _, _), OrdScalar::Timestamp(b, _, _)) => a.cmp(b),
            _ => std::cmp::Ordering::Equal, // mismatched types — shouldn't happen
        }
    }
}

fn ord_input_payload_bytes(values: &ArrayRef) -> usize {
    match values.data_type() {
        datatypes::DataType::Utf8 => values
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::len)
            .sum(),
        datatypes::DataType::Binary => values
            .as_binary::<i32>()
            .iter()
            .flatten()
            .map(<[u8]>::len)
            .sum(),
        datatypes::DataType::Timestamp(_, Some(zone)) => {
            zone.len() * (values.len() - values.null_count())
        }
        _ => 0,
    }
}

/// MIN/MAX state as one input row per group that has a value. Only
/// types with a heap payload are worth moving; the rows are checked to
/// read back as the same value.
fn ord_state_as_input(
    state: &[Option<OrdScalar>],
    groups: std::ops::Range<usize>,
    input_type: &datatypes::DataType,
) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
    if !matches!(
        input_type,
        datatypes::DataType::Utf8
            | datatypes::DataType::Binary
            | datatypes::DataType::Timestamp(_, Some(_))
    ) {
        return Ok(None);
    }
    let (ids, values): (Vec<u32>, Vec<ScalarValue>) = groups
        .filter_map(|g| Some((g as u32, state.get(g)?.as_ref()?.to_scalar())))
        .unzip();
    if ids.is_empty() {
        return Ok(None);
    }
    let Some(array) = exact_array(&values, input_type) else {
        return Ok(None);
    };
    let exact = values.iter().enumerate().all(|(i, v)| {
        array.is_valid(i) && extract_ordscalar(&array, i).is_ok_and(|read| read.to_scalar() == *v)
    });
    Ok(exact.then_some((ids, array)))
}

/// `values` as an array of exactly `data_type`, or `None` if they do not
/// convert to it.
pub(crate) fn exact_array(
    values: &[ScalarValue],
    data_type: &datatypes::DataType,
) -> Option<ArrayRef> {
    let array = crate::operator::scalars_to_array(values, data_type).ok()?;
    (array.data_type() == data_type && array.len() == values.len()).then_some(array)
}

fn extract_ordscalar(arr: &ArrayRef, index: usize) -> Result<OrdScalar, ExecutionError> {
    use arrow::datatypes::DataType::*;
    match arr.data_type() {
        Boolean => Ok(OrdScalar::Boolean(arr.as_boolean().value(index))),
        Int8 => {
            let a = arr.as_primitive::<datatypes::Int8Type>();
            Ok(OrdScalar::Int8(a.value(index)))
        }
        Int16 => {
            let a = arr.as_primitive::<datatypes::Int16Type>();
            Ok(OrdScalar::Int16(a.value(index)))
        }
        Int32 => {
            let a = arr.as_primitive::<datatypes::Int32Type>();
            Ok(OrdScalar::Int32(a.value(index)))
        }
        Int64 => {
            let a = arr.as_primitive::<datatypes::Int64Type>();
            Ok(OrdScalar::Int64(a.value(index)))
        }
        Float32 => {
            let a = arr.as_primitive::<datatypes::Float32Type>();
            Ok(OrdScalar::Float32(a.value(index)))
        }
        Float64 => {
            let a = arr.as_primitive::<datatypes::Float64Type>();
            Ok(OrdScalar::Float64(a.value(index)))
        }
        Utf8 => {
            let a = arr.as_string::<i32>();
            Ok(OrdScalar::Utf8(a.value(index).to_string()))
        }
        Binary => Ok(OrdScalar::Binary(
            arr.as_binary::<i32>().value(index).to_vec(),
        )),
        Date32 => {
            let a = arr.as_primitive::<datatypes::Date32Type>();
            Ok(OrdScalar::Date32(a.value(index)))
        }
        Decimal128(p, s) => {
            let a = arr.as_primitive::<datatypes::Decimal128Type>();
            Ok(OrdScalar::Decimal128(a.value(index), *p, *s))
        }
        Timestamp(unit, tz) => {
            let tu: arneb_common::types::TimeUnit = (*unit).into();
            let tz_str = tz.as_ref().map(|s| s.to_string());
            let val = match unit {
                datatypes::TimeUnit::Second => arr
                    .as_primitive::<datatypes::TimestampSecondType>()
                    .value(index),
                datatypes::TimeUnit::Millisecond => arr
                    .as_primitive::<datatypes::TimestampMillisecondType>()
                    .value(index),
                datatypes::TimeUnit::Microsecond => arr
                    .as_primitive::<datatypes::TimestampMicrosecondType>()
                    .value(index),
                datatypes::TimeUnit::Nanosecond => arr
                    .as_primitive::<datatypes::TimestampNanosecondType>()
                    .value(index),
            };
            Ok(OrdScalar::Timestamp(val, tu, tz_str))
        }
        dt => Err(ExecutionError::InvalidOperation(format!(
            "MIN/MAX not supported for type {dt:?}"
        ))),
    }
}

/// Creates an accumulator for the given aggregate function name.
///
/// When `distinct` is true, the returned accumulator deduplicates its
/// inputs (by value) before feeding them to the underlying aggregate.
/// `DISTINCT` is a no-op on `MIN`/`MAX` and on `COUNT(*)`, so we skip
/// the wrapper in those cases.
pub(crate) fn create_accumulator(
    func_name: &str,
    is_count_star: bool,
    distinct: bool,
) -> Result<Box<dyn Accumulator>, ExecutionError> {
    let upper = func_name.to_uppercase();
    if distinct && variance_mode(&upper).is_some() {
        return Err(ExecutionError::InvalidOperation(format!(
            "{upper}(DISTINCT) is not supported"
        )));
    }
    // DISTINCT changes nothing for a count of distinct values.
    if let Some(step) = approx_distinct::Step::from_name(&upper) {
        return Ok(Box::new(ApproxDistinctAccumulator::new(step)));
    }
    // Nor for these, which keep one row.
    if let Some(pick) = Pick::from_name(&upper) {
        return Ok(Box::new(PickAccumulator::new(pick)));
    }
    let inner: Box<dyn Accumulator> = match upper.as_str() {
        "COUNT" => {
            if is_count_star {
                Box::new(CountAccumulator::count_star())
            } else {
                Box::new(CountAccumulator::new())
            }
        }
        "SUM" => Box::new(SumAccumulator::new()),
        "AVG" => Box::new(AvgAccumulator::new()),
        "MIN" => Box::new(MinAccumulator::new()),
        "MAX" => Box::new(MaxAccumulator::new()),
        "BOOL_OR" => Box::new(BoolOrAccumulator::new()),
        "BOOL_AND" => Box::new(BoolAndAccumulator::new()),
        "ARRAY_AGG" | "MAX_N" | "MIN_N" | "MAX_BY_N" | "MIN_BY_N" => {
            return Ok(Box::new(ArrayAggAccumulator::new(distinct)))
        }
        "PERCENTILE_CONT" | "PERCENTILE_DISC" if distinct => {
            return Err(ExecutionError::InvalidOperation(format!(
                "{upper}(DISTINCT) is not supported"
            )))
        }
        "APPROX_PERCENTILE" if distinct => {
            return Err(ExecutionError::InvalidOperation(
                "APPROX_PERCENTILE(DISTINCT) is not supported".to_string(),
            ))
        }
        "APPROX_PERCENTILE" => Box::new(ApproxPercentileAccumulator::default()),
        "PERCENTILE_CONT" => Box::new(PercentileAccumulator::new(true)),
        "PERCENTILE_DISC" => Box::new(PercentileAccumulator::new(false)),
        name if variance_mode(name).is_some() => {
            let (sample, stddev) = variance_mode(name).unwrap();
            Box::new(VarianceAccumulator {
                state: VarianceState::default(),
                sample,
                stddev,
            })
        }
        other => {
            return Err(ExecutionError::InvalidOperation(format!(
                "unknown aggregate function: {other}"
            )))
        }
    };

    if distinct && !is_count_star && upper != "MIN" && upper != "MAX" {
        Ok(Box::new(DistinctAccumulator::new(inner)))
    } else {
        Ok(inner)
    }
}

// ---------------------------------------------------------------------------
// BOOL_OR (tri-state, mirrors Trino's BooleanOrAggregation +
// TriStateBooleanState — NULL=unknown, TRUE=found a true,
// FALSE=found at least one false but no true)
// ---------------------------------------------------------------------------

/// `bool_or(col)` over a Boolean column. Skips NULL inputs.
/// Returns NULL only when zero non-null values were ever seen — used
/// by `CorrelatedExistsToLeftJoin` to distinguish "matched but
/// residual failed" (FALSE) from "no match at all" (NULL).
#[derive(Debug, Default)]
pub(crate) struct BoolOrAccumulator {
    state: Option<bool>,
}

impl BoolOrAccumulator {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for BoolOrAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<BoolOrAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "BoolOrAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        // Tri-state combine: TRUE is sticky, FALSE only when NULL.
        self.state = match (self.state, other.state) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (None, x) => x,
            (Some(false), _) => Some(false),
        };
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let arr = values
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "BoolOrAccumulator: expected BooleanArray".to_string(),
                )
            })?;
        // Short-circuit if state is already TRUE — nothing can change it.
        if self.state == Some(true) {
            return Ok(());
        }
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            if arr.value(i) {
                self.state = Some(true);
                return Ok(());
            }
            // FALSE seen → state becomes Some(false) if it was None.
            if self.state.is_none() {
                self.state = Some(false);
            }
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        match self.state {
            Some(v) => Ok(ScalarValue::Boolean(v)),
            None => Ok(ScalarValue::Null),
        }
    }

    fn reset(&mut self) {
        self.state = None;
    }
}

// ---------------------------------------------------------------------------
// BOOL_AND (tri-state, the dual of BOOL_OR)
// ---------------------------------------------------------------------------

/// Folds `v` into a `bool_and` state: NULL inputs are skipped, FALSE is
/// sticky, and the state is NULL only when no non-NULL value was seen.
fn bool_and_fold(state: Option<bool>, v: bool) -> Option<bool> {
    Some(state.unwrap_or(true) && v)
}

fn bool_and_combine(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x && y),
        (x, None) | (None, x) => x,
    }
}

/// `bool_and(col)` over a Boolean column. Skips NULL inputs; NULL when no
/// non-NULL value was seen.
#[derive(Debug, Default)]
pub(crate) struct BoolAndAccumulator {
    state: Option<bool>,
}

impl BoolAndAccumulator {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl Accumulator for BoolAndAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<BoolAndAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "BoolAndAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        self.state = bool_and_combine(self.state, other.state);
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let arr = values
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "BoolAndAccumulator: expected BooleanArray".to_string(),
                )
            })?;
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                self.state = bool_and_fold(self.state, arr.value(i));
            }
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.state.map_or(ScalarValue::Null, ScalarValue::Boolean))
    }

    fn reset(&mut self) {
        self.state = None;
    }
}

/// Per-group `bool_and`.
#[derive(Debug, Default)]
pub(crate) struct GroupedBoolAndAccumulator {
    state: Vec<Option<bool>>,
}

impl GroupedAccumulator for GroupedBoolAndAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.state, groups)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.state.len() < n {
            self.state.resize(n, None);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        let arr = values
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("BOOL_AND expects a Boolean argument".to_string())
            })?;
        for (i, &g) in group_ids.iter().enumerate() {
            if !arr.is_null(i) {
                let slot = &mut self.state[g as usize];
                *slot = bool_and_fold(*slot, arr.value(i));
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        Ok(self
            .state
            .get(group_id as usize)
            .copied()
            .flatten()
            .map_or(ScalarValue::Null, ScalarValue::Boolean))
    }

    fn num_groups(&self) -> usize {
        self.state.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedBoolAndAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedBoolAndAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        for (g, &o_slot) in other.state.iter().enumerate() {
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.state.len() <= dest {
                self.state.resize(dest + 1, None);
            }
            self.state[dest] = bool_and_combine(self.state[dest], o_slot);
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ---------------------------------------------------------------------------
// ARRAY_AGG [ORDER BY ...]
// ---------------------------------------------------------------------------
//
// The operator hands `ARRAY_AGG` one `StructArray` per batch (see
// `pack_array_agg_input`): field 0 `v` is the value, fields 1.. are the
// ORDER BY keys. Each key field's name carries its direction
// (`k<i>_<a|d><f|l>`: ascending/descending, nulls first/last), which keeps
// the `Accumulator`/`GroupedAccumulator` signatures and factories unchanged.

/// Packs the value and ORDER BY keys of an `ARRAY_AGG` into one struct.
/// `keys` holds `(array, ascending, nulls_first)`. Rows that `filter` rejects
/// are NULL structs, which the accumulators skip.
pub(crate) fn pack_array_agg_input(
    value: ArrayRef,
    keys: Vec<(ArrayRef, bool, bool)>,
    filter: Option<ArrayRef>,
) -> Result<ArrayRef, ExecutionError> {
    use arrow::datatypes::Field;
    let materialize = |a: ArrayRef| crate::operator::materialize_dictionary_array(&a);
    let mut fields = vec![Field::new("v", value.data_type().clone(), true)];
    let mut arrays = vec![materialize(value)?];
    fields[0] = Field::new("v", arrays[0].data_type().clone(), true);
    for (i, (key, asc, nulls_first)) in keys.into_iter().enumerate() {
        let key = materialize(key)?;
        let name = format!(
            "k{i}_{}{}",
            if asc { 'a' } else { 'd' },
            if nulls_first { 'f' } else { 'l' }
        );
        fields.push(Field::new(name, key.data_type().clone(), true));
        arrays.push(key);
    }
    let kept = filter.map(|filter| {
        let filter = filter.as_boolean_opt().ok_or_else(|| {
            ExecutionError::InvalidOperation("FILTER requires a boolean condition".to_string())
        })?;
        let kept: arrow::buffer::BooleanBuffer = filter.iter().map(|f| f == Some(true)).collect();
        Ok::<_, ExecutionError>(arrow::buffer::NullBuffer::new(kept))
    });
    let packed = arrow::array::StructArray::try_new(fields.into(), arrays, kept.transpose()?)?;
    Ok(Arc::new(packed))
}

/// Packs the input of `max(x, n)`, `min(x, n)`, `max_by(x, y, n)` and
/// `min_by(x, y, n)`, which are an `ARRAY_AGG` of `value` ordered by `key` that
/// keeps its first `n` rows: the name of field 0 is `v<n>`. Rows with a NULL
/// key do not count, and NaN comes after every number in both orders.
pub(crate) fn pack_best_n_input(
    value: ArrayRef,
    key: ArrayRef,
    n: usize,
    greatest: bool,
) -> Result<ArrayRef, ExecutionError> {
    use arrow::datatypes::{DataType, Field};
    let value = crate::operator::materialize_dictionary_array(&value)?;
    let key = crate::operator::materialize_dictionary_array(&key)?;
    let mut fields = vec![Field::new(format!("v{n}"), value.data_type().clone(), true)];
    let mut arrays = vec![value];
    let is_nan: Option<arrow::array::BooleanArray> = match key.data_type() {
        DataType::Float32 if greatest => {
            let key = key.as_primitive::<datatypes::Float32Type>();
            Some(key.iter().map(|k| k.map(f32::is_nan)).collect())
        }
        DataType::Float64 if greatest => {
            let key = key.as_primitive::<datatypes::Float64Type>();
            Some(key.iter().map(|k| k.map(f64::is_nan)).collect())
        }
        _ => None,
    };
    if let Some(is_nan) = is_nan {
        fields.push(Field::new("k0_al", DataType::Boolean, true));
        arrays.push(Arc::new(is_nan));
    }
    let name = if greatest { "k1_dl" } else { "k1_al" };
    fields.push(Field::new(name, key.data_type().clone(), true));
    // A `NullArray` has no validity of its own.
    let counted = key.logical_nulls();
    arrays.push(key);
    let packed = arrow::array::StructArray::try_new(fields.into(), arrays, counted)?;
    Ok(Arc::new(packed))
}

/// One buffered `ARRAY_AGG` input row.
#[derive(Debug, Clone)]
struct ArrayAggRow {
    keys: Vec<ScalarValue>,
    value: ScalarValue,
}

/// Rows of one group plus what the packed input says about them.
#[derive(Debug, Default)]
struct ArrayAggBuffer {
    rows: Vec<ArrayAggRow>,
    /// `DISTINCT`: the values of `rows`.
    seen: FastHashSet<DistinctKey>,
    /// With a limit: the first `limit` rows are in order and the best of those
    /// so far, so a row that does not come before the last of them is dropped.
    pruned: bool,
    /// Approximate heap bytes `rows` and `seen` hold, for memory accounting.
    /// The grouped state keeps a total of its own.
    bytes: usize,
}

impl ArrayAggRow {
    /// What the row holds besides its place in the rows, for the grouped state.
    fn payload_bytes(&self) -> usize {
        vec_bytes(&self.keys, 0)
            + self.keys.iter().map(scalar_heap_bytes).sum::<usize>()
            + scalar_heap_bytes(&self.value)
    }

    /// Approximate bytes this row holds once buffered.
    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.keys.len() * std::mem::size_of::<ScalarValue>()
            + crate::group_key::scalar_heap_bytes(&self.value)
            + self
                .keys
                .iter()
                .map(crate::group_key::scalar_heap_bytes)
                .sum::<usize>()
    }
}

/// What a packed batch declares: element type and key directions.
#[derive(Debug, Clone)]
struct ArrayAggShape {
    element: arneb_common::types::DataType,
    /// `(ascending, nulls_first)` per key.
    dirs: Vec<(bool, bool)>,
    /// How many of the first rows are wanted, if not all.
    limit: Option<usize>,
}

/// Splits a packed batch into its shape and per-column arrays.
fn unpack_array_agg(
    values: &ArrayRef,
) -> Result<(ArrayAggShape, &arrow::array::StructArray), ExecutionError> {
    let packed = values.as_struct_opt().ok_or_else(|| {
        ExecutionError::InvalidOperation("ARRAY_AGG: expected a packed struct input".to_string())
    })?;
    let fields = packed.fields();
    let element = arneb_common::types::DataType::try_from(fields[0].data_type().clone())
        .map_err(|e| ExecutionError::InvalidOperation(format!("ARRAY_AGG: {e}")))?;
    let dirs = fields[1..]
        .iter()
        .map(|f| {
            let n = f.name();
            (n.contains("_a"), n.ends_with('f'))
        })
        .collect();
    let limit = fields[0].name()[1..].parse().ok();
    let shape = ArrayAggShape {
        element,
        dirs,
        limit,
    };
    Ok((shape, packed))
}

/// The keys of row `i` of a packed batch.
fn array_agg_keys(
    packed: &arrow::array::StructArray,
    i: usize,
) -> Result<Vec<ScalarValue>, ExecutionError> {
    let columns = &packed.columns()[1..];
    // Collecting results would reserve room for four keys.
    let mut keys = Vec::with_capacity(columns.len());
    for column in columns {
        keys.push(crate::operator::extract_scalar(column, i)?);
    }
    Ok(keys)
}

impl ArrayAggBuffer {
    /// Whether a row with these keys may be among those that `shape` wants.
    fn wants(&self, keys: &[ScalarValue], shape: &ArrayAggShape) -> bool {
        match shape.limit {
            Some(limit) if self.pruned => {
                cmp_array_agg_keys(keys, &self.rows[limit - 1].keys, &shape.dirs).is_lt()
            }
            _ => true,
        }
    }

    /// Takes out the rows that are not among the first `limit`, once there are
    /// twice as many.
    fn prune(&mut self, shape: &ArrayAggShape) -> Vec<ArrayAggRow> {
        match shape.limit {
            Some(limit) if self.rows.len() >= (2 * limit).max(16) => {
                self.rows
                    .sort_by(|a, b| cmp_array_agg_keys(&a.keys, &b.keys, &shape.dirs));
                self.pruned = true;
                self.rows.split_off(limit)
            }
            _ => vec![],
        }
    }

    /// Whether `DISTINCT` keeps a row of `value`, which is then seen. Adds
    /// what that takes to `bytes`.
    fn is_new(&mut self, value: &ScalarValue, bytes: &mut usize) -> bool {
        let key = DistinctKey(value.clone());
        let entry = key.entry_bytes();
        let new = self.seen.insert(key);
        if new {
            *bytes += entry;
        }
        new
    }

    fn push(&mut self, row: ArrayAggRow) {
        self.bytes += row.bytes();
        self.rows.push(row);
    }

    /// Appends copies of `other`'s rows.
    fn extend_from(&mut self, other: &ArrayAggBuffer, shape: &ArrayAggShape, distinct: bool) {
        for row in &other.rows {
            if self.wants(&row.keys, shape) {
                self.push_kept(row.clone(), shape, distinct);
            }
        }
    }

    fn push_kept(&mut self, row: ArrayAggRow, shape: &ArrayAggShape, distinct: bool) {
        let mut bytes = 0;
        if !distinct || self.is_new(&row.value, &mut bytes) {
            self.bytes += bytes;
            self.push(row);
            for dropped in self.prune(shape) {
                self.bytes -= dropped.bytes();
            }
        }
    }

    fn push_batch(
        &mut self,
        packed: &arrow::array::StructArray,
        shape: &ArrayAggShape,
        distinct: bool,
    ) -> Result<(), ExecutionError> {
        for i in (0..packed.len()).filter(|&i| packed.is_valid(i)) {
            let keys = array_agg_keys(packed, i)?;
            if self.wants(&keys, shape) {
                let value = crate::operator::extract_scalar(packed.column(0), i)?;
                self.push_kept(ArrayAggRow { value, keys }, shape, distinct);
            }
        }
        Ok(())
    }

    /// The group's array, or NULL when it has no rows.
    fn finish(&self, shape: Option<&ArrayAggShape>) -> ScalarValue {
        let Some(shape) = shape.filter(|_| !self.rows.is_empty()) else {
            return ScalarValue::Null;
        };
        let mut rows: Vec<&ArrayAggRow> = self.rows.iter().collect();
        if !shape.dirs.is_empty() {
            rows.sort_by(|a, b| cmp_array_agg_keys(&a.keys, &b.keys, &shape.dirs));
        }
        ScalarValue::List {
            element: Box::new(shape.element.clone()),
            values: rows
                .into_iter()
                .take(shape.limit.unwrap_or(usize::MAX))
                .map(|r| r.value.clone())
                .collect(),
        }
    }
}

fn cmp_array_agg_keys(
    a: &[ScalarValue],
    b: &[ScalarValue],
    dirs: &[(bool, bool)],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    for ((x, y), &(asc, nulls_first)) in a.iter().zip(b).zip(dirs) {
        let ord = match (
            matches!(x, ScalarValue::Null),
            matches!(y, ScalarValue::Null),
        ) {
            (true, true) => Ordering::Equal,
            // NULLS FIRST/LAST is absolute, independent of ASC/DESC.
            (true, false) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let o = cmp_scalar(x, y);
                if asc {
                    o
                } else {
                    o.reverse()
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Total order over two non-NULL scalars of the same type. `-0.0` and `0.0`
/// are equal.
pub(crate) fn cmp_scalar(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    use ScalarValue as S;
    match (a, b) {
        (S::Boolean(x), S::Boolean(y)) => x.cmp(y),
        (S::Int32(x), S::Int32(y)) | (S::Date32(x), S::Date32(y)) => x.cmp(y),
        (S::Int64(x), S::Int64(y)) => x.cmp(y),
        (S::Float32(x), S::Float32(y)) => positive_zero_f32(*x).total_cmp(&positive_zero_f32(*y)),
        (S::Float64(x), S::Float64(y)) => positive_zero_f64(*x).total_cmp(&positive_zero_f64(*y)),
        (S::Utf8(x), S::Utf8(y)) => x.cmp(y),
        (S::Binary(x), S::Binary(y)) => x.cmp(y),
        (S::Decimal128 { value: x, .. }, S::Decimal128 { value: y, .. }) => x.cmp(y),
        (S::Timestamp { value: x, .. }, S::Timestamp { value: y, .. }) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    }
}

/// `array_agg([DISTINCT] value [ORDER BY keys])` for one group.
#[derive(Debug, Default)]
pub(crate) struct ArrayAggAccumulator {
    distinct: bool,
    shape: Option<ArrayAggShape>,
    buffer: ArrayAggBuffer,
}

impl ArrayAggAccumulator {
    fn new(distinct: bool) -> Self {
        Self {
            distinct,
            ..Self::default()
        }
    }
}

impl Accumulator for ArrayAggAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let (shape, packed) = unpack_array_agg(values)?;
        let shape = self.shape.get_or_insert(shape);
        self.buffer.push_batch(packed, shape, self.distinct)
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<ArrayAggAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "ArrayAggAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        if self.shape.is_none() {
            self.shape = other.shape.clone();
        }
        if let Some(shape) = &self.shape {
            self.buffer.extend_from(&other.buffer, shape, self.distinct);
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.buffer.finish(self.shape.as_ref()))
    }

    fn reset(&mut self) {
        self.buffer.rows.clear();
        self.buffer.seen.clear();
        self.buffer.pruned = false;
        self.buffer.bytes = 0;
    }

    fn heap_bytes(&self) -> usize {
        self.buffer.bytes
    }
}

/// Per-group `array_agg`.
#[derive(Debug, Default)]
pub(crate) struct GroupedArrayAggAccumulator {
    distinct: bool,
    payload_bytes: usize,
    shape: Option<ArrayAggShape>,
    groups: Vec<ArrayAggBuffer>,
}

impl GroupedArrayAggAccumulator {
    fn new(distinct: bool) -> Self {
        Self {
            distinct,
            ..Self::default()
        }
    }

    /// Adds a row that the group [wants](ArrayAggBuffer::wants).
    fn push_row(&mut self, group: usize, row: ArrayAggRow) {
        let buffer = &mut self.groups[group];
        if self.distinct && !buffer.is_new(&row.value, &mut self.payload_bytes) {
            return;
        }
        self.payload_bytes += row.payload_bytes();
        let before = buffer.rows.capacity();
        buffer.rows.push(row);
        self.payload_bytes += (buffer.rows.capacity() - before) * size_of::<ArrayAggRow>();
        if let Some(shape) = &self.shape {
            let dropped = buffer.prune(shape);
            self.payload_bytes -= dropped
                .iter()
                .map(ArrayAggRow::payload_bytes)
                .sum::<usize>();
        }
    }
}

impl GroupedAccumulator for GroupedArrayAggAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + self.payload_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let (_, packed) = unpack_array_agg(values)?;
        let mut counts = std::collections::HashMap::<u32, usize>::new();
        let mut bytes = self.heap_bytes(groups);
        let kept = ids.iter().enumerate().filter(|(i, _)| packed.is_valid(*i));
        let mut new = FastHashSet::default();
        for (i, &id) in kept {
            if self.distinct {
                let key = DistinctKey(crate::operator::extract_scalar(packed.column(0), i)?);
                let held = self.groups.get(id as usize);
                if held.is_some_and(|g| g.seen.contains(&key)) {
                    continue;
                }
                let entry = key.entry_bytes();
                if !new.insert((id, key)) {
                    continue;
                }
                bytes += entry;
            }
            *counts.entry(id).or_default() += 1;
            bytes += (packed.num_columns() - 1) * size_of::<ScalarValue>();
            for col in packed.columns() {
                bytes += scalar_heap_bytes(&crate::operator::extract_scalar(col, i)?);
            }
        }
        for (id, count) in counts {
            let rows = self.groups.get(id as usize).map(|g| &g.rows);
            let cap = rows.map_or(0, Vec::capacity);
            let needed = rows.map_or(0, Vec::len) + count;
            let mut projected = cap;
            while projected < needed {
                projected = (projected * 2).max(4);
            }
            bytes += (projected - cap) * size_of::<ArrayAggRow>();
        }
        Ok(bytes)
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        let datatypes::DataType::Struct(fields) = input_type else {
            return Ok(None);
        };
        let mut ids = Vec::new();
        let mut columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); fields.len()];
        for g in groups {
            for row in self.groups.get(g).map_or(&[][..], |b| &b.rows[..]) {
                if row.keys.len() + 1 != fields.len() {
                    return Ok(None);
                }
                ids.push(g as u32);
                columns[0].push(row.value.clone());
                for (column, key) in columns[1..].iter_mut().zip(&row.keys) {
                    column.push(key.clone());
                }
            }
        }
        if ids.is_empty() {
            return Ok(None);
        }
        let Some(arrays) = columns
            .iter()
            .zip(fields.iter())
            .map(|(values, field)| exact_array(values, field.data_type()))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let exact = columns.iter().zip(&arrays).all(|(values, array)| {
            values.iter().enumerate().all(|(i, v)| {
                crate::operator::extract_scalar(array, i).is_ok_and(|read| read == *v)
            })
        });
        if !exact {
            return Ok(None);
        }
        let Ok(packed) = arrow::array::StructArray::try_new(fields.clone(), arrays, None) else {
            return Ok(None);
        };
        Ok(Some((ids, Arc::new(packed))))
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for group in &mut self.groups[groups] {
            let rows = std::mem::take(&mut group.rows);
            let seen = std::mem::take(&mut group.seen);
            group.pruned = false;
            self.payload_bytes -= seen.iter().map(DistinctKey::entry_bytes).sum::<usize>();
            self.payload_bytes -= vec_bytes(&rows, 0);
            self.payload_bytes -= rows.iter().map(ArrayAggRow::payload_bytes).sum::<usize>();
        }
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.groups.len() < n {
            self.groups.resize_with(n, ArrayAggBuffer::default);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        let (shape, packed) = unpack_array_agg(values)?;
        self.shape.get_or_insert_with(|| shape.clone());
        let kept = group_ids
            .iter()
            .enumerate()
            .filter(|(i, _)| packed.is_valid(*i));
        for (i, &g) in kept {
            let keys = array_agg_keys(packed, i)?;
            if self.groups[g as usize].wants(&keys, &shape) {
                let value = crate::operator::extract_scalar(packed.column(0), i)?;
                self.push_row(g as usize, ArrayAggRow { value, keys });
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        Ok(self
            .groups
            .get(group_id as usize)
            .map_or(ScalarValue::Null, |g| g.finish(self.shape.as_ref())))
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
            .downcast_ref::<GroupedArrayAggAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedArrayAggAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        if self.shape.is_none() {
            self.shape = other.shape.clone();
        }
        for (g, buf) in other.groups.iter().enumerate() {
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.groups.len() <= dest {
                self.groups.resize_with(dest + 1, ArrayAggBuffer::default);
            }
            // Exactly what is merged, not a doubled capacity: a spilled
            // aggregate hands the source's bytes over to this state, and
            // the merged rows then take no more than the source held.
            let rows = &mut self.groups[dest].rows;
            let before = rows.capacity();
            rows.reserve_exact(buf.rows.len());
            self.payload_bytes += (rows.capacity() - before) * size_of::<ArrayAggRow>();
            for row in &buf.rows {
                let wanted = |shape| self.groups[dest].wants(&row.keys, shape);
                if self.shape.as_ref().is_none_or(wanted) {
                    self.push_row(dest, row.clone());
                }
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ---------------------------------------------------------------------------
// PERCENTILE_CONT / PERCENTILE_DISC (ordered-set aggregates)
// ---------------------------------------------------------------------------
//
// Like `ARRAY_AGG ORDER BY`, the values are buffered per group and the
// aggregate is single-phase. The operator packs each batch (see
// `pack_percentile_input`) as field 0 `v_a`/`v_d`, the WITHIN GROUP value
// with its direction in the name, and field 1 `f`, the constant fraction.

/// Packs the fraction and the WITHIN GROUP value of a percentile.
pub(crate) fn pack_percentile_input(
    fraction: ArrayRef,
    value: ArrayRef,
    ascending: bool,
) -> Result<ArrayRef, ExecutionError> {
    use arrow::datatypes::{DataType as ArrowType, Field};
    let value = crate::operator::materialize_dictionary_array(&value)?;
    let fraction = arrow::compute::cast(&fraction, &ArrowType::Float64)?;
    let name = if ascending { "v_a" } else { "v_d" };
    let fields = vec![
        Field::new(name, value.data_type().clone(), true),
        Field::new("f", ArrowType::Float64, true),
    ];
    let packed = arrow::array::StructArray::try_new(fields.into(), vec![value, fraction], None)?;
    Ok(Arc::new(packed))
}

/// What a packed percentile batch declares.
#[derive(Debug, Clone)]
struct PercentileShape {
    ascending: bool,
    fraction: f64,
}

fn unpack_percentile(
    values: &ArrayRef,
) -> Result<(Option<PercentileShape>, &arrow::array::StructArray), ExecutionError> {
    let packed = values.as_struct_opt().ok_or_else(|| {
        ExecutionError::InvalidOperation("PERCENTILE: expected a packed struct input".to_string())
    })?;
    let fraction = packed.column(1).as_primitive::<datatypes::Float64Type>();
    let shape = (!packed.is_empty() && fraction.is_valid(0)).then(|| PercentileShape {
        ascending: packed.fields()[0].name() == "v_a",
        fraction: fraction.value(0),
    });
    Ok((shape, packed))
}

/// Approximate bytes one buffered percentile value holds.
fn percentile_value_bytes(value: &ScalarValue) -> usize {
    std::mem::size_of::<ScalarValue>() + crate::group_key::scalar_heap_bytes(value)
}

fn percentile_value(
    packed: &arrow::array::StructArray,
    row: usize,
) -> Result<Option<ScalarValue>, ExecutionError> {
    let col = packed.column(0);
    if col.is_valid(row) {
        // `ScalarValue` has no TINYINT/SMALLINT: keep them as INTEGER (a
        // `percentile_disc` result narrows back in `scalars_to_array`).
        let value = match col.data_type() {
            arrow::datatypes::DataType::Int8 => ScalarValue::Int32(i32::from(
                col.as_primitive::<datatypes::Int8Type>().value(row),
            )),
            arrow::datatypes::DataType::Int16 => ScalarValue::Int32(i32::from(
                col.as_primitive::<datatypes::Int16Type>().value(row),
            )),
            _ => crate::operator::extract_scalar(col, row)?,
        };
        Ok(Some(value))
    } else {
        Ok(None)
    }
}

fn scalar_to_f64(v: &ScalarValue) -> Result<f64, ExecutionError> {
    use ScalarValue as S;
    Ok(match v {
        S::Int32(x) => f64::from(*x),
        S::Int64(x) => *x as f64,
        S::Float32(x) => f64::from(*x),
        S::Float64(x) => *x,
        S::Decimal128 { value, scale, .. } => *value as f64 / 10f64.powi(i32::from(*scale)),
        other => {
            return Err(ExecutionError::InvalidOperation(format!(
                "PERCENTILE_CONT: unsupported value {other:?}"
            )))
        }
    })
}

/// PostgreSQL's rule over one group's non-NULL values: sort them by the
/// key's direction, then `percentile_disc` takes row `ceil(f*N)` (1-based,
/// at least 1) and `percentile_cont` interpolates at `f*(N-1)`.
fn finish_percentile(
    values: &[ScalarValue],
    shape: Option<&PercentileShape>,
    continuous: bool,
) -> Result<ScalarValue, ExecutionError> {
    let Some(shape) = shape.filter(|_| !values.is_empty()) else {
        return Ok(ScalarValue::Null);
    };
    let mut sorted: Vec<&ScalarValue> = values.iter().collect();
    sorted.sort_by(|a, b| {
        let o = cmp_scalar(a, b);
        if shape.ascending {
            o
        } else {
            o.reverse()
        }
    });
    let n = sorted.len();
    let f = shape.fraction;
    if !continuous {
        let row = ((f * n as f64).ceil() as usize).clamp(1, n);
        return Ok(sorted[row - 1].clone());
    }
    let pos = f * (n - 1) as f64;
    let (lo, hi) = (pos.floor() as usize, pos.ceil() as usize);
    let lo_v = scalar_to_f64(sorted[lo])?;
    if lo == hi {
        return Ok(ScalarValue::Float64(lo_v));
    }
    let hi_v = scalar_to_f64(sorted[hi])?;
    Ok(ScalarValue::Float64(
        lo_v + (hi_v - lo_v) * (pos - lo as f64),
    ))
}

/// `percentile_cont` / `percentile_disc` for one group.
#[derive(Debug)]
pub(crate) struct PercentileAccumulator {
    continuous: bool,
    shape: Option<PercentileShape>,
    values: Vec<ScalarValue>,
    /// Approximate heap bytes `values` holds, for memory accounting.
    bytes: usize,
}

impl PercentileAccumulator {
    fn new(continuous: bool) -> Self {
        Self {
            continuous,
            shape: None,
            values: Vec::new(),
            bytes: 0,
        }
    }
}

impl Accumulator for PercentileAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let (shape, packed) = unpack_percentile(values)?;
        if self.shape.is_none() {
            self.shape = shape;
        }
        for row in 0..packed.len() {
            if let Some(value) = percentile_value(packed, row)? {
                self.bytes += percentile_value_bytes(&value);
                self.values.push(value);
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<PercentileAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "PercentileAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        if self.shape.is_none() {
            self.shape = other.shape.clone();
        }
        self.values.extend(other.values.iter().cloned());
        self.bytes += other.bytes;
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        finish_percentile(&self.values, self.shape.as_ref(), self.continuous)
    }

    fn reset(&mut self) {
        self.values.clear();
        self.bytes = 0;
    }

    fn heap_bytes(&self) -> usize {
        self.bytes
    }
}

/// Per-group `percentile_cont` / `percentile_disc`.
#[derive(Debug)]
pub(crate) struct GroupedPercentileAccumulator {
    payload_bytes: usize,
    continuous: bool,
    shape: Option<PercentileShape>,
    groups: Vec<Vec<ScalarValue>>,
}

impl GroupedPercentileAccumulator {
    fn new(continuous: bool) -> Self {
        Self {
            payload_bytes: 0,
            continuous,
            shape: None,
            groups: Vec::new(),
        }
    }

    fn push_value(&mut self, group: usize, value: ScalarValue) {
        let values = &mut self.groups[group];
        let before = values.capacity();
        self.payload_bytes += scalar_heap_bytes(&value);
        values.push(value);
        self.payload_bytes += (values.capacity() - before) * size_of::<ScalarValue>();
    }
}

impl GroupedAccumulator for GroupedPercentileAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + self.payload_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let (_, packed) = unpack_percentile(values)?;
        let mut counts = std::collections::HashMap::<u32, usize>::new();
        let mut bytes = self.heap_bytes(groups);
        for (row, &id) in ids.iter().enumerate() {
            if let Some(value) = percentile_value(packed, row)? {
                *counts.entry(id).or_default() += 1;
                bytes += scalar_heap_bytes(&value);
            }
        }
        for (id, count) in counts {
            let values = self.groups.get(id as usize);
            let capacity = values.map_or(0, Vec::capacity);
            let needed = values.map_or(0, Vec::len) + count;
            let mut projected = capacity;
            while projected < needed {
                projected = (projected * 2).max(4);
            }
            bytes += (projected - capacity) * size_of::<ScalarValue>();
        }
        Ok(bytes)
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        let (datatypes::DataType::Struct(fields), Some(shape)) = (input_type, &self.shape) else {
            return Ok(None);
        };
        if fields.len() != 2 || fields[1].data_type() != &datatypes::DataType::Float64 {
            return Ok(None);
        }
        let (ids, values): (Vec<u32>, Vec<ScalarValue>) = groups
            .flat_map(|g| {
                let values = self.groups.get(g).map_or(&[][..], |v| &v[..]);
                values.iter().map(move |v| (g as u32, v.clone()))
            })
            .unzip();
        if ids.is_empty() {
            return Ok(None);
        }
        let Some(value) = exact_array(&values, fields[0].data_type()) else {
            return Ok(None);
        };
        let fraction: ArrayRef = Arc::new(arrow::array::Float64Array::from(vec![
            shape.fraction;
            values.len()
        ]));
        let Ok(packed) =
            arrow::array::StructArray::try_new(fields.clone(), vec![value, fraction], None)
        else {
            return Ok(None);
        };
        let exact = values
            .iter()
            .enumerate()
            .all(|(i, v)| percentile_value(&packed, i).is_ok_and(|read| read.as_ref() == Some(v)));
        Ok(exact.then(|| (ids, Arc::new(packed) as ArrayRef)))
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for group in &mut self.groups[groups] {
            let values = std::mem::take(group);
            self.payload_bytes -=
                vec_bytes(&values, 0) + values.iter().map(scalar_heap_bytes).sum::<usize>();
        }
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.groups.len() < n {
            self.groups.resize_with(n, Vec::new);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        let (shape, packed) = unpack_percentile(values)?;
        if self.shape.is_none() {
            self.shape = shape;
        }
        for (row, &g) in group_ids.iter().enumerate() {
            if let Some(value) = percentile_value(packed, row)? {
                self.push_value(g as usize, value);
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        match self.groups.get(group_id as usize) {
            Some(values) => finish_percentile(values, self.shape.as_ref(), self.continuous),
            None => Ok(ScalarValue::Null),
        }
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
            .downcast_ref::<GroupedPercentileAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedPercentileAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        if self.shape.is_none() {
            self.shape = other.shape.clone();
        }
        for (g, values) in other.groups.iter().enumerate() {
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.groups.len() <= dest {
                self.groups.resize_with(dest + 1, Vec::new);
            }
            // Exactly what is merged (see the array_agg merge).
            let dest_values = &mut self.groups[dest];
            let before = dest_values.capacity();
            dest_values.reserve_exact(values.len());
            self.payload_bytes += (dest_values.capacity() - before) * size_of::<ScalarValue>();
            for value in values {
                self.push_value(dest, value.clone());
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

// ===========================================================================
// Batch-aware GroupedAccumulator impls (one instance covers all groups,
// state indexed by group_id: u32). See `GroupedAccumulator` trait above.
// ===========================================================================

/// COUNT(*) / COUNT(col), with per-group state.
#[derive(Debug, Default)]
pub struct GroupedCountAccumulator {
    counts: Vec<i64>,
    count_star: bool,
}

impl GroupedCountAccumulator {
    /// `COUNT(col)` — skips nulls.
    pub fn new() -> Self {
        Self {
            counts: Vec::new(),
            count_star: false,
        }
    }

    /// `COUNT(*)` — counts every row regardless of the value column.
    pub fn count_star() -> Self {
        Self {
            counts: Vec::new(),
            count_star: true,
        }
    }
}

impl GroupedAccumulator for GroupedCountAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.counts, groups)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.counts.len() < n {
            self.counts.resize(n, 0);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        debug_assert_eq!(group_ids.len(), values.len());
        if self.count_star {
            for &g in group_ids {
                self.counts[g as usize] += 1;
            }
        } else {
            // Skip nulls. Logical nulls, so a `NullArray` (`count(NULL)`),
            // which has no validity buffer, counts none. With no nulls at
            // all, count every row as the count_star branch does.
            match values.logical_nulls() {
                None => {
                    for &g in group_ids {
                        self.counts[g as usize] += 1;
                    }
                }
                Some(nulls) => {
                    for (i, &g) in group_ids.iter().enumerate() {
                        if nulls.is_valid(i) {
                            self.counts[g as usize] += 1;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        let count = self.counts.get(group_id as usize).copied().unwrap_or(0);
        Ok(ScalarValue::Int64(count))
    }

    fn num_groups(&self) -> usize {
        self.counts.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedCountAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedCountAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        for (g, &count) in other.counts.iter().enumerate() {
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.counts.len() <= dest {
                self.counts.resize(dest + 1, 0);
            }
            self.counts[dest] += count;
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Per-group SUM state, typed by the input: only the vector the input
/// type needs is allocated (#247). `Unset` until the first batch fixes
/// the type; it holds no per-group vector.
#[derive(Debug, Default)]
enum SumState {
    #[default]
    Unset,
    /// BIGINT sums (TINYINT..BIGINT input).
    Int(Vec<i64>),
    /// DOUBLE sums (REAL/DOUBLE input).
    Float(Vec<f64>),
    /// DECIMAL(38, scale) unscaled sums.
    Decimal { sums: Vec<i128>, scale: i8 },
}

/// Which [`SumState`] variant an input type folds into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SumKind {
    Int,
    Float,
    Decimal(i8),
}

impl SumKind {
    fn of(dt: &datatypes::DataType) -> Result<Self, ExecutionError> {
        use arrow::datatypes::DataType::*;
        match dt {
            Int8 | Int16 | Int32 | Int64 => Ok(Self::Int),
            Float32 | Float64 => Ok(Self::Float),
            Decimal128(_, s) => Ok(Self::Decimal(*s)),
            dt => Err(ExecutionError::InvalidOperation(format!(
                "SUM not supported for type {dt:?}"
            ))),
        }
    }

    /// Bytes of one group's sum in this kind's state.
    fn width(self) -> usize {
        match self {
            Self::Int => size_of::<i64>(),
            Self::Float => size_of::<f64>(),
            Self::Decimal(_) => size_of::<i128>(),
        }
    }
}

impl SumState {
    fn kind(&self) -> Option<SumKind> {
        match self {
            Self::Unset => None,
            Self::Int(_) => Some(SumKind::Int),
            Self::Float(_) => Some(SumKind::Float),
            Self::Decimal { scale, .. } => Some(SumKind::Decimal(*scale)),
        }
    }

    fn heap_bytes(&self, groups: usize) -> usize {
        match self {
            Self::Unset => 0,
            Self::Int(v) => vec_bytes(v, groups),
            Self::Float(v) => vec_bytes(v, groups),
            Self::Decimal { sums, .. } => vec_bytes(sums, groups),
        }
    }

    fn resize(&mut self, n: usize) {
        match self {
            Self::Unset => {}
            Self::Int(v) => v.resize(n, 0),
            Self::Float(v) => v.resize(n, 0.0),
            Self::Decimal { sums, .. } => sums.resize(n, 0),
        }
    }

    /// Makes the state able to take `kind` input over `n` groups. An unset
    /// state allocates the kind's vector; a BIGINT state widens to DOUBLE
    /// for float input (and DOUBLE takes integer input as is). DECIMAL
    /// never mixes with the other kinds.
    fn adopt(&mut self, kind: SumKind, n: usize) -> Result<(), ExecutionError> {
        match (self.kind(), kind) {
            (None, SumKind::Int) => *self = Self::Int(vec![0; n]),
            (None, SumKind::Float) => *self = Self::Float(vec![0.0; n]),
            (None, SumKind::Decimal(scale)) => {
                *self = Self::Decimal {
                    sums: vec![0; n],
                    scale,
                }
            }
            (Some(SumKind::Int), SumKind::Int)
            | (Some(SumKind::Float), SumKind::Int | SumKind::Float) => {}
            (Some(SumKind::Int), SumKind::Float) => {
                let Self::Int(v) = std::mem::take(self) else {
                    unreachable!()
                };
                *self = Self::Float(v.into_iter().map(|x| x as f64).collect());
            }
            (Some(SumKind::Decimal(_)), SumKind::Decimal(scale)) => {
                if let Self::Decimal { scale: s, .. } = self {
                    *s = scale;
                }
            }
            (Some(have), want) => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "SUM state mismatch: {have:?} state cannot take {want:?} input"
                )))
            }
        }
        Ok(())
    }
}

/// SUM(col), with per-group state. Supports `Int8/16/32/64`, `Float32/64`,
/// `Decimal128(p, s)` — matches the single-instance `SumAccumulator`.
///
/// The per-group sums live in one vector typed by the input (see
/// [`SumState`]), plus one `bool` per group marking groups that saw a
/// non-null value: 9 B per group for BIGINT/DOUBLE, 17 B for DECIMAL.
#[derive(Debug, Default)]
pub struct GroupedSumAccumulator {
    state: SumState,
    has_values: Vec<bool>,
}

impl GroupedSumAccumulator {
    /// Creates a new per-group sum accumulator.
    pub fn new() -> Self {
        Self::default()
    }

    /// Grows `has_values` and the typed sums to `n` groups.
    fn grow(&mut self, n: usize) {
        if self.has_values.len() < n {
            self.has_values.resize(n, false);
            self.state.resize(n);
        }
    }
}

impl GroupedAccumulator for GroupedSumAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        self.state.heap_bytes(groups) + vec_bytes(&self.has_values, groups)
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let mut bytes = self.heap_bytes(groups);
        // The first batch fixes the type and allocates its sums; a BIGINT
        // state widening to DOUBLE is rebuilt at the same width.
        if self.state.kind().is_none() {
            bytes += SumKind::of(values.data_type())?.width() * groups.max(self.has_values.len());
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, n: usize) {
        self.grow(n);
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        use arrow::datatypes::DataType::*;
        debug_assert_eq!(group_ids.len(), values.len());
        let values = &widen_small_int(values)?;
        self.state
            .adopt(SumKind::of(values.data_type())?, self.has_values.len())?;
        let has_values = &mut self.has_values;

        match (&mut self.state, values.data_type()) {
            (SumState::Int(sums), Int32) => {
                let arr = values.as_primitive::<datatypes::Int32Type>();
                let mut overflowed = false;
                for (i, &g) in group_ids.iter().enumerate() {
                    if !arr.is_null(i) {
                        let g = g as usize;
                        add_flagging_overflow(
                            &mut sums[g],
                            i64::from(arr.value(i)),
                            &mut overflowed,
                        );
                        has_values[g] = true;
                    }
                }
                if overflowed {
                    return Err(bigint_sum_overflow());
                }
            }
            (SumState::Int(sums), Int64) => {
                let arr = values.as_primitive::<datatypes::Int64Type>();
                // Fast path: no null bitmap (typical for TPC-H lineitem
                // keys/measures). Eliminates per-row `is_null` branch
                // and lets LLVM auto-vectorize the scatter-add inner
                // loop. Empirically halves Q01's aggregate cost.
                let mut overflowed = false;
                if arr.null_count() == 0 {
                    let vs = arr.values();
                    for (g, v) in group_ids.iter().zip(vs.iter()) {
                        let g = *g as usize;
                        add_flagging_overflow(&mut sums[g], *v, &mut overflowed);
                        has_values[g] = true;
                    }
                } else {
                    for (i, &g) in group_ids.iter().enumerate() {
                        if !arr.is_null(i) {
                            let g = g as usize;
                            add_flagging_overflow(&mut sums[g], arr.value(i), &mut overflowed);
                            has_values[g] = true;
                        }
                    }
                }
                if overflowed {
                    return Err(bigint_sum_overflow());
                }
            }
            (SumState::Float(sums), Int32) => {
                let arr = values.as_primitive::<datatypes::Int32Type>();
                fold_f64(sums, has_values, group_ids, arr, |v| v as f64);
            }
            (SumState::Float(sums), Int64) => {
                let arr = values.as_primitive::<datatypes::Int64Type>();
                fold_f64(sums, has_values, group_ids, arr, |v| v as f64);
            }
            (SumState::Float(sums), Float32) => {
                let arr = values.as_primitive::<datatypes::Float32Type>();
                fold_f64(sums, has_values, group_ids, arr, |v| v as f64);
            }
            (SumState::Float(sums), Float64) => {
                let arr = values.as_primitive::<datatypes::Float64Type>();
                fold_f64(sums, has_values, group_ids, arr, |v| v);
            }
            (SumState::Decimal { sums, .. }, Decimal128(..)) => {
                let arr = values.as_primitive::<datatypes::Decimal128Type>();
                for (i, &g) in group_ids.iter().enumerate() {
                    if !arr.is_null(i) {
                        let g = g as usize;
                        sums[g] = checked_decimal38_add(sums[g], arr.value(i))?;
                        has_values[g] = true;
                    }
                }
            }
            (_, dt) => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "SUM not supported for type {dt:?}"
                )))
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        let g = group_id as usize;
        if g >= self.has_values.len() || !self.has_values[g] {
            return Ok(ScalarValue::Null);
        }
        Ok(match &self.state {
            SumState::Unset => ScalarValue::Null,
            SumState::Int(sums) => ScalarValue::Int64(sums[g]),
            SumState::Float(sums) => ScalarValue::Float64(sums[g]),
            SumState::Decimal { sums, scale } => ScalarValue::Decimal128 {
                value: sums[g],
                precision: 38,
                scale: *scale,
            },
        })
    }

    fn num_groups(&self) -> usize {
        self.has_values.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedSumAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedSumAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        let Some(kind) = other.state.kind() else {
            // Nothing folded into `other` yet.
            return Ok(());
        };
        let needed = group_remap
            .iter()
            .take(other.has_values.len())
            .filter(|&&g| g != SKIP_GROUP)
            .map(|&g| g as usize + 1)
            .max()
            .unwrap_or(0);
        self.grow(needed);
        self.state.adopt(kind, self.has_values.len())?;
        for (g, &mapped) in group_remap.iter().enumerate().take(other.has_values.len()) {
            if !other.has_values[g] {
                continue;
            }
            if mapped == SKIP_GROUP {
                continue;
            }
            let dest = mapped as usize;
            match (&mut self.state, &other.state) {
                (SumState::Int(d), SumState::Int(s)) => {
                    d[dest] = checked_bigint_add(d[dest], s[g])?
                }
                (SumState::Float(d), SumState::Int(s)) => d[dest] += s[g] as f64,
                (SumState::Float(d), SumState::Float(s)) => d[dest] += s[g],
                (SumState::Decimal { sums: d, .. }, SumState::Decimal { sums: s, .. }) => {
                    d[dest] = checked_decimal38_add(d[dest], s[g])?
                }
                _ => unreachable!("adopt rejects mixed SUM states"),
            }
            self.has_values[dest] = true;
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Folds `arr` into DOUBLE `sums`, converting each value with `to_f64`.
#[inline]
fn fold_f64<T: datatypes::ArrowPrimitiveType>(
    sums: &mut [f64],
    has_values: &mut [bool],
    group_ids: &[u32],
    arr: &arrow::array::PrimitiveArray<T>,
    to_f64: impl Fn(T::Native) -> f64,
) {
    if arr.null_count() == 0 {
        for (g, v) in group_ids.iter().zip(arr.values().iter()) {
            let g = *g as usize;
            sums[g] += to_f64(*v);
            has_values[g] = true;
        }
    } else {
        for (i, &g) in group_ids.iter().enumerate() {
            if !arr.is_null(i) {
                let g = g as usize;
                sums[g] += to_f64(arr.value(i));
                has_values[g] = true;
            }
        }
    }
}

/// Per-group AVG sums, typed by the input like [`SumState`]: DOUBLE sums
/// for integer/float input, exact `i128` sums for `DECIMAL(p, s)` input
/// (see [`AvgAccumulator`]). `Unset` until the first batch.
#[derive(Debug, Default)]
enum AvgSums {
    #[default]
    Unset,
    Float(Vec<f64>),
    Decimal {
        sums: Vec<i128>,
        precision: u8,
        scale: i8,
    },
}

impl AvgSums {
    fn heap_bytes(&self, groups: usize) -> usize {
        match self {
            Self::Unset => 0,
            Self::Float(v) => vec_bytes(v, groups),
            Self::Decimal { sums, .. } => vec_bytes(sums, groups),
        }
    }

    fn resize(&mut self, n: usize) {
        match self {
            Self::Unset => {}
            Self::Float(v) => v.resize(n, 0.0),
            Self::Decimal { sums, .. } => sums.resize(n, 0),
        }
    }

    /// Bytes of one group's sum for input of type `dt`.
    fn width(dt: &datatypes::DataType) -> usize {
        if matches!(dt, datatypes::DataType::Decimal128(..)) {
            size_of::<i128>()
        } else {
            size_of::<f64>()
        }
    }

    /// Makes the sums able to take input of type `dt` over `n` groups.
    /// DECIMAL and non-DECIMAL input never mix.
    fn adopt(&mut self, dt: &datatypes::DataType, n: usize) -> Result<(), ExecutionError> {
        use arrow::datatypes::DataType::*;
        match (&mut *self, dt) {
            (Self::Unset, Decimal128(p, s)) => {
                *self = Self::Decimal {
                    sums: vec![0; n],
                    precision: *p,
                    scale: *s,
                }
            }
            (Self::Unset, Int8 | Int16 | Int32 | Int64 | Float32 | Float64) => {
                *self = Self::Float(vec![0.0; n])
            }
            (
                Self::Decimal {
                    precision, scale, ..
                },
                Decimal128(p, s),
            ) => {
                (*precision, *scale) = (*p, *s);
            }
            (Self::Float(_), Int8 | Int16 | Int32 | Int64 | Float32 | Float64) => {}
            (Self::Unset, dt) => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "AVG not supported for type {dt:?}"
                )))
            }
            (_, dt) => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "AVG state mismatch: cannot take {dt:?} input"
                )))
            }
        }
        Ok(())
    }

    fn decimal(&self) -> Option<(u8, i8)> {
        match self {
            Self::Decimal {
                precision, scale, ..
            } => Some((*precision, *scale)),
            _ => None,
        }
    }
}

/// AVG(col), with per-group `count_i64` plus a sum typed by the input
/// (see [`AvgSums`]): 16 B per group for integer/float input, 24 B for
/// DECIMAL.
#[derive(Debug, Default)]
pub struct GroupedAvgAccumulator {
    sums: AvgSums,
    counts: Vec<i64>,
}

impl GroupedAvgAccumulator {
    /// Creates a new per-group average accumulator.
    pub fn new() -> Self {
        Self::default()
    }

    fn grow(&mut self, n: usize) {
        if self.counts.len() < n {
            self.counts.resize(n, 0);
            self.sums.resize(n);
        }
    }
}

impl GroupedAccumulator for GroupedAvgAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        self.sums.heap_bytes(groups) + vec_bytes(&self.counts, groups)
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let mut bytes = self.heap_bytes(groups);
        if matches!(self.sums, AvgSums::Unset) {
            bytes += AvgSums::width(values.data_type()) * groups.max(self.counts.len());
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, n: usize) {
        self.grow(n);
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        use arrow::datatypes::DataType::*;
        debug_assert_eq!(group_ids.len(), values.len());
        let values = &widen_small_int(values)?;
        self.sums.adopt(values.data_type(), self.counts.len())?;
        let counts = &mut self.counts;

        match (&mut self.sums, values.data_type()) {
            (AvgSums::Float(sums), Int32) => {
                let arr = values.as_primitive::<datatypes::Int32Type>();
                fold_avg_f64(sums, counts, group_ids, arr, |v| v as f64);
            }
            (AvgSums::Float(sums), Int64) => {
                let arr = values.as_primitive::<datatypes::Int64Type>();
                fold_avg_f64(sums, counts, group_ids, arr, |v| v as f64);
            }
            (AvgSums::Float(sums), Float32) => {
                let arr = values.as_primitive::<datatypes::Float32Type>();
                fold_avg_f64(sums, counts, group_ids, arr, |v| v as f64);
            }
            (AvgSums::Float(sums), Float64) => {
                let arr = values.as_primitive::<datatypes::Float64Type>();
                fold_avg_f64(sums, counts, group_ids, arr, |v| v);
            }
            (AvgSums::Decimal { sums, .. }, Decimal128(..)) => {
                let arr = values.as_primitive::<datatypes::Decimal128Type>();
                for (i, &g) in group_ids.iter().enumerate() {
                    if !arr.is_null(i) {
                        let g = g as usize;
                        sums[g] = checked_decimal_add(sums[g], arr.value(i))?;
                        counts[g] += 1;
                    }
                }
            }
            (_, dt) => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "AVG not supported for type {dt:?}"
                )))
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        let g = group_id as usize;
        if g >= self.counts.len() {
            return Ok(ScalarValue::Null);
        }
        let (sum, decimal_sum) = match &self.sums {
            AvgSums::Unset => (0.0, 0),
            AvgSums::Float(sums) => (sums[g], 0),
            AvgSums::Decimal { sums, .. } => (0.0, sums[g]),
        };
        Ok(avg_value(
            self.counts[g],
            sum,
            decimal_sum,
            self.sums.decimal(),
        ))
    }

    fn num_groups(&self) -> usize {
        self.counts.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedAvgAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedAvgAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        let input_type = match &other.sums {
            AvgSums::Unset => return Ok(()),
            AvgSums::Float(_) => datatypes::DataType::Float64,
            AvgSums::Decimal {
                precision, scale, ..
            } => datatypes::DataType::Decimal128(*precision, *scale),
        };
        let needed = group_remap
            .iter()
            .take(other.counts.len())
            .filter(|&&g| g != SKIP_GROUP)
            .map(|&g| g as usize + 1)
            .max()
            .unwrap_or(0);
        self.grow(needed);
        self.sums.adopt(&input_type, self.counts.len())?;
        for (g, &mapped) in group_remap.iter().enumerate().take(other.counts.len()) {
            if other.counts[g] == 0 {
                continue;
            }
            if mapped == SKIP_GROUP {
                continue;
            }
            let dest = mapped as usize;
            self.counts[dest] += other.counts[g];
            match (&mut self.sums, &other.sums) {
                (AvgSums::Float(d), AvgSums::Float(s)) => d[dest] += s[g],
                (AvgSums::Decimal { sums: d, .. }, AvgSums::Decimal { sums: s, .. }) => {
                    d[dest] = checked_decimal_add(d[dest], s[g])?
                }
                _ => unreachable!("adopt rejects mixed AVG states"),
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Folds `arr` into DOUBLE AVG `sums` and `counts`.
#[inline]
fn fold_avg_f64<T: datatypes::ArrowPrimitiveType>(
    sums: &mut [f64],
    counts: &mut [i64],
    group_ids: &[u32],
    arr: &arrow::array::PrimitiveArray<T>,
    to_f64: impl Fn(T::Native) -> f64,
) {
    if arr.null_count() == 0 {
        for (g, v) in group_ids.iter().zip(arr.values().iter()) {
            let g = *g as usize;
            sums[g] += to_f64(*v);
            counts[g] += 1;
        }
    } else {
        for (i, &g) in group_ids.iter().enumerate() {
            if !arr.is_null(i) {
                let g = g as usize;
                sums[g] += to_f64(arr.value(i));
                counts[g] += 1;
            }
        }
    }
}

/// MIN(col), per-group state using the existing `OrdScalar` enum.
#[derive(Debug, Default)]
pub struct GroupedMinAccumulator {
    payload_bytes: usize,
    state: Vec<Option<OrdScalar>>,
}

impl GroupedMinAccumulator {
    /// Creates a new per-group min accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl GroupedAccumulator for GroupedMinAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.state, groups) + self.payload_bytes
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        ord_state_as_input(&self.state, groups, input_type)
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        Ok(self.heap_bytes(groups) + ord_input_payload_bytes(values))
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for slot in &mut self.state[groups] {
            self.payload_bytes -= slot.take().as_ref().map_or(0, OrdScalar::heap_bytes);
        }
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.state.len() < n {
            self.state.resize(n, None);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        debug_assert_eq!(group_ids.len(), values.len());
        for (i, &g) in group_ids.iter().enumerate() {
            if values.is_null(i) {
                continue;
            }
            let val = extract_ordscalar(values, i)?;
            let g = g as usize;
            self.payload_bytes -= self.state[g].as_ref().map_or(0, OrdScalar::heap_bytes);
            self.state[g] = Some(match self.state[g].take() {
                Some(current) if val < current => val,
                Some(current) => current,
                None => val,
            });
            self.payload_bytes += self.state[g].as_ref().map_or(0, OrdScalar::heap_bytes);
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        match self.state.get(group_id as usize).and_then(|o| o.as_ref()) {
            Some(v) => Ok(v.to_scalar()),
            None => Ok(ScalarValue::Null),
        }
    }

    fn num_groups(&self) -> usize {
        self.state.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedMinAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedMinAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        for (g, slot) in other.state.iter().enumerate() {
            let Some(o) = slot else { continue };
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.state.len() <= dest {
                self.state.resize(dest + 1, None);
            }
            self.payload_bytes -= self.state[dest].as_ref().map_or(0, OrdScalar::heap_bytes);
            self.state[dest] = Some(match self.state[dest].take() {
                Some(current) if o < &current => o.clone(),
                Some(current) => current,
                None => o.clone(),
            });
            self.payload_bytes += self.state[dest].as_ref().map_or(0, OrdScalar::heap_bytes);
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// MAX(col), per-group state.
#[derive(Debug, Default)]
pub struct GroupedMaxAccumulator {
    payload_bytes: usize,
    state: Vec<Option<OrdScalar>>,
}

impl GroupedMaxAccumulator {
    /// Creates a new per-group max accumulator.
    pub fn new() -> Self {
        Self::default()
    }
}

impl GroupedAccumulator for GroupedMaxAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.state, groups) + self.payload_bytes
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        ord_state_as_input(&self.state, groups, input_type)
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        _ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        Ok(self.heap_bytes(groups) + ord_input_payload_bytes(values))
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for slot in &mut self.state[groups] {
            self.payload_bytes -= slot.take().as_ref().map_or(0, OrdScalar::heap_bytes);
        }
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.state.len() < n {
            self.state.resize(n, None);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        debug_assert_eq!(group_ids.len(), values.len());
        for (i, &g) in group_ids.iter().enumerate() {
            if values.is_null(i) {
                continue;
            }
            let val = extract_ordscalar(values, i)?;
            let g = g as usize;
            self.payload_bytes -= self.state[g].as_ref().map_or(0, OrdScalar::heap_bytes);
            self.state[g] = Some(match self.state[g].take() {
                Some(current) if val > current => val,
                Some(current) => current,
                None => val,
            });
            self.payload_bytes += self.state[g].as_ref().map_or(0, OrdScalar::heap_bytes);
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        match self.state.get(group_id as usize).and_then(|o| o.as_ref()) {
            Some(v) => Ok(v.to_scalar()),
            None => Ok(ScalarValue::Null),
        }
    }

    fn num_groups(&self) -> usize {
        self.state.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedMaxAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedMaxAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        for (g, slot) in other.state.iter().enumerate() {
            let Some(o) = slot else { continue };
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.state.len() <= dest {
                self.state.resize(dest + 1, None);
            }
            self.payload_bytes -= self.state[dest].as_ref().map_or(0, OrdScalar::heap_bytes);
            self.state[dest] = Some(match self.state[dest].take() {
                Some(current) if o > &current => o.clone(),
                Some(current) => current,
                None => o.clone(),
            });
            self.payload_bytes += self.state[dest].as_ref().map_or(0, OrdScalar::heap_bytes);
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// `BOOL_OR(col)` — per-group tri-state aggregator. Required for the
/// Q21-style correlated EXISTS rewrite (`LeftJoin + AssignUniqueId +
/// bool_or` mirrors Trino's `TransformExistsApplyToCorrelatedJoin`
/// pipeline; the `bool_or` step folds matched-vs-unmatched outer
/// rows back to a TRUE/FALSE/NULL boolean per outer row).
///
/// State encoding mirrors Trino's `TriStateBooleanState` (NULL=0,
/// TRUE=1, FALSE=-1), stored here as `Option<bool>`:
/// - `None` → group has seen only NULLs (or no rows yet)
/// - `Some(false)` → group has seen at least one FALSE, no TRUEs
/// - `Some(true)` → group has seen at least one TRUE
#[derive(Debug, Default)]
pub(crate) struct GroupedBoolOrAccumulator {
    state: Vec<Option<bool>>,
}

impl GroupedBoolOrAccumulator {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

impl GroupedAccumulator for GroupedBoolOrAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.state, groups)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.state.len() < n {
            self.state.resize(n, None);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        debug_assert_eq!(group_ids.len(), values.len());
        let arr = values
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("BOOL_OR expects a Boolean argument".to_string())
            })?;
        for (i, &g) in group_ids.iter().enumerate() {
            if arr.is_null(i) {
                // Skip NULL inputs — matches Trino's
                // `@SqlNullable` semantics (NULL inputs don't
                // transition the tri-state).
                continue;
            }
            let v = arr.value(i);
            let slot = &mut self.state[g as usize];
            match (*slot, v) {
                (Some(true), _) => {}                 // already TRUE — sticky
                (_, true) => *slot = Some(true),      // first TRUE
                (None, false) => *slot = Some(false), // first FALSE
                (Some(false), false) => {}            // still FALSE
            }
        }
        Ok(())
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        match self.state.get(group_id as usize).and_then(|s| *s) {
            Some(b) => Ok(ScalarValue::Boolean(b)),
            None => Ok(ScalarValue::Null),
        }
    }

    fn num_groups(&self) -> usize {
        self.state.len()
    }

    fn merge_from(
        &mut self,
        other: &dyn GroupedAccumulator,
        group_remap: &[u32],
    ) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<GroupedBoolOrAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedBoolOrAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        for (g, &o_slot) in other.state.iter().enumerate() {
            if group_remap[g] == SKIP_GROUP {
                continue;
            }
            let dest = group_remap[g] as usize;
            if self.state.len() <= dest {
                self.state.resize(dest + 1, None);
            }
            // Combine tri-state: TRUE is sticky; FALSE only sets
            // when current is NULL; otherwise unchanged. Mirrors
            // `TriStateBooleanState.combine` in Trino.
            let slot = &mut self.state[dest];
            *slot = match (*slot, o_slot) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (None, x) => x,
                (Some(false), _) => Some(false),
            };
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Factory mirroring `create_accumulator` but for the batch-aware API.
pub(crate) fn create_grouped_accumulator(
    func_name: &str,
    is_count_star: bool,
    distinct: bool,
) -> Result<Box<dyn GroupedAccumulator>, ExecutionError> {
    let upper = func_name.to_uppercase();
    // Like `create_accumulator`: DISTINCT changes nothing for these.
    if let Some(step) = approx_distinct::Step::from_name(&upper) {
        return Ok(Box::new(GroupedApproxDistinctAccumulator::new(step)));
    }
    if let Some(pick) = Pick::from_name(&upper) {
        return Ok(Box::new(GroupedPickAccumulator::new(pick)));
    }
    // It keeps its rows in order, NULL too, so it drops repeated ones itself.
    if matches!(
        upper.as_str(),
        "ARRAY_AGG" | "MAX_N" | "MIN_N" | "MAX_BY_N" | "MIN_BY_N"
    ) {
        return Ok(Box::new(GroupedArrayAggAccumulator::new(distinct)));
    }
    if distinct && !is_count_star && upper != "MIN" && upper != "MAX" {
        // Refuses the functions that have no DISTINCT form.
        create_accumulator(func_name, false, true)?;
        return Ok(Box::new(GroupedDistinctAccumulator::new(upper)));
    }
    let acc: Box<dyn GroupedAccumulator> = match upper.as_str() {
        "COUNT" => {
            if is_count_star {
                Box::new(GroupedCountAccumulator::count_star())
            } else {
                Box::new(GroupedCountAccumulator::new())
            }
        }
        "SUM" => Box::new(GroupedSumAccumulator::new()),
        "AVG" => Box::new(GroupedAvgAccumulator::new()),
        "MIN" => Box::new(GroupedMinAccumulator::new()),
        "MAX" => Box::new(GroupedMaxAccumulator::new()),
        "BOOL_OR" => Box::new(GroupedBoolOrAccumulator::new()),
        "BOOL_AND" => Box::new(GroupedBoolAndAccumulator::default()),
        "APPROX_PERCENTILE" => Box::new(GroupedApproxPercentileAccumulator::default()),
        "PERCENTILE_CONT" => Box::new(GroupedPercentileAccumulator::new(true)),
        "PERCENTILE_DISC" => Box::new(GroupedPercentileAccumulator::new(false)),
        name if variance_mode(name).is_some() => {
            let (sample, stddev) = variance_mode(name).unwrap();
            Box::new(GroupedVarianceAccumulator {
                states: Vec::new(),
                sample,
                stddev,
            })
        }
        other => {
            return Err(ExecutionError::InvalidOperation(format!(
                "unknown aggregate function: {other}"
            )))
        }
    };
    Ok(acc)
}

// ---------------------------------------------------------------------------
// DISTINCT wrapper
// ---------------------------------------------------------------------------

/// Wraps another accumulator to deduplicate inputs before forwarding
/// them. Used to implement `SUM/AVG/COUNT(DISTINCT expr)`.
///
/// Dedup keys are stringified (type-prefixed to avoid cross-type
/// collisions such as `1_i64` vs `"1"`). NULL values are skipped so
/// that `COUNT(DISTINCT x)` matches SQL semantics (NULLs never count).
pub(crate) struct DistinctAccumulator {
    inner: Box<dyn Accumulator>,
    seen: FastHashSet<GroupKey>,
    /// Running [`GroupKey::entry_bytes`] total of `seen`.
    seen_bytes: usize,
}

impl DistinctAccumulator {
    pub(crate) fn new(inner: Box<dyn Accumulator>) -> Self {
        Self {
            inner,
            seen: FastHashSet::default(),
            seen_bytes: 0,
        }
    }

    /// Records `key` as seen; true when it is new.
    fn insert(&mut self, key: GroupKey) -> bool {
        let bytes = key.entry_bytes();
        let new = self.seen.insert(key);
        if new {
            self.seen_bytes += bytes;
        }
        new
    }
}

impl Accumulator for DistinctAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other
            .as_any()
            .downcast_ref::<DistinctAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "DistinctAccumulator::merge: type mismatch".to_string(),
                )
            })?;
        // Union the dedup sets; re-feed only the keys that this side
        // had not yet seen so the inner accumulator gets each unique
        // value exactly once across all partitions.
        for k in &other.seen {
            if self.insert(k.clone()) {
                // Inner ingestion happens by way of the GroupKey
                // scalar values; we re-materialise to a single-row
                // array per scalar so the inner Accumulator's
                // update_batch sees the same shape as the original
                // value path.
                let arr = crate::expression::scalar_to_array(&k.0[0], 1)?;
                self.inner.update_batch(&arr)?;
            }
        }
        Ok(())
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let mut new_indices: Vec<u32> = Vec::new();
        // Logical nulls: a `NullArray` (`count(DISTINCT NULL)`) has no
        // validity buffer, so `is_null` would report none of its rows.
        let nulls = values.logical_nulls();
        for i in 0..values.len() {
            if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                continue;
            }
            let scalar = scalar_from_array(values, i)?;
            let key = GroupKey::single(scalar);
            if self.insert(key) {
                new_indices.push(i as u32);
            }
        }

        if new_indices.is_empty() {
            return Ok(());
        }

        let indices = UInt32Array::from(new_indices);
        let filtered = arrow::compute::take(values.as_ref(), &indices, None)
            .map_err(|e| ExecutionError::InvalidOperation(format!("distinct take: {e}")))?;
        self.inner.update_batch(&filtered)
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        self.inner.evaluate()
    }

    fn reset(&mut self) {
        self.inner.reset();
        self.seen.clear();
        self.seen_bytes = 0;
    }

    fn heap_bytes(&self) -> usize {
        self.seen_bytes + self.inner.heap_bytes()
    }
}

/// `COUNT/SUM/AVG/...(DISTINCT expr)` per group. A group's state is only the
/// set of its values: the function runs over them when the group is
/// evaluated. So the state can be written to disk as input rows, one per
/// value, and a spilling aggregate can free it (#316).
pub(crate) struct GroupedDistinctAccumulator {
    func_name: String,
    /// Type of the input, once a batch was seen.
    input_type: Option<datatypes::DataType>,
    groups: Vec<DistinctValues>,
    /// Total of [`DistinctValues::bytes`].
    payload_bytes: usize,
}

#[derive(Default)]
struct DistinctValues {
    values: FastHashSet<DistinctKey>,
    /// [`DistinctKey::entry_bytes`] total of `values`.
    bytes: usize,
}

impl GroupedDistinctAccumulator {
    fn new(func_name: String) -> Self {
        Self {
            func_name,
            input_type: None,
            groups: Vec::new(),
            payload_bytes: 0,
        }
    }

    fn insert(&mut self, group: usize, key: DistinctKey) {
        let bytes = key.entry_bytes();
        let group = &mut self.groups[group];
        if group.values.insert(key) {
            group.bytes += bytes;
            self.payload_bytes += bytes;
        }
    }

    /// The values of `group` as an array of the input type.
    fn array(&self, group: &DistinctValues) -> Result<Option<ArrayRef>, ExecutionError> {
        let Some(input_type) = &self.input_type else {
            return Ok(None);
        };
        let values: Vec<ScalarValue> = group.values.iter().map(|k| k.0.clone()).collect();
        Ok(Some(crate::operator::scalars_to_array(
            &values, input_type,
        )?))
    }
}

impl GroupedAccumulator for GroupedDistinctAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + self.payload_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        ids: &[u32],
        values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let nulls = values.logical_nulls();
        let mut bytes = self.heap_bytes(groups);
        // A new value that repeats within the batch counts once.
        let mut new = FastHashSet::default();
        for (i, &id) in ids.iter().enumerate() {
            if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                continue;
            }
            let key = DistinctKey(scalar_from_array(values, i)?);
            let held = self.groups.get(id as usize);
            if held.is_some_and(|g| g.values.contains(&key)) {
                continue;
            }
            let entry = key.entry_bytes();
            if new.insert((id, key)) {
                bytes += entry;
            }
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, num_groups: usize) {
        if self.groups.len() < num_groups {
            self.groups.resize_with(num_groups, Default::default);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        self.input_type
            .get_or_insert_with(|| values.data_type().clone());
        // Logical nulls: a `NullArray` (`count(DISTINCT NULL)`) has no
        // validity buffer.
        let nulls = values.logical_nulls();
        for (i, &group) in group_ids.iter().enumerate() {
            if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                continue;
            }
            let key = DistinctKey(scalar_from_array(values, i)?);
            self.insert(group as usize, key);
        }
        Ok(())
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for group in &mut self.groups[groups] {
            self.payload_bytes -= std::mem::take(group).bytes;
        }
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &datatypes::DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        let mut ids = Vec::new();
        let mut values = Vec::new();
        for g in groups {
            for key in self.groups.get(g).iter().flat_map(|g| &g.values) {
                ids.push(g as u32);
                values.push(key.0.clone());
            }
        }
        if ids.is_empty() {
            return Ok(None);
        }
        Ok(exact_array(&values, input_type).map(|array| (ids, array)))
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        let group = self.groups.get(group_id as usize);
        if self.func_name == "COUNT" {
            let count = group.map_or(0, |g| g.values.len());
            return Ok(ScalarValue::Int64(count as i64));
        }
        let mut function = create_accumulator(&self.func_name, false, false)?;
        if let Some(group) = group.filter(|g| !g.values.is_empty()) {
            if let Some(values) = self.array(group)? {
                function.update_batch(&values)?;
            }
        }
        function.evaluate()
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
            .downcast_ref::<GroupedDistinctAccumulator>()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "GroupedDistinctAccumulator::merge_from: type mismatch".to_string(),
                )
            })?;
        if self.input_type.is_none() {
            self.input_type.clone_from(&other.input_type);
        }
        for (group, &dest) in other.groups.iter().zip(group_remap) {
            if dest == SKIP_GROUP {
                continue;
            }
            self.ensure_capacity(dest as usize + 1);
            for key in &group.values {
                self.insert(dest as usize, key.clone());
            }
        }
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Extract a single `ScalarValue` at `index` from an Arrow array.
/// Caller is responsible for null-checking; this function does not
/// special-case NULL — pass a non-null index. Returns
/// `InvalidOperation` for unsupported Arrow types so DISTINCT cannot
/// silently accept rows it cannot deduplicate. Also backs
/// `operator::extract_scalar` (group keys).
pub(crate) fn scalar_from_array(
    arr: &ArrayRef,
    index: usize,
) -> Result<ScalarValue, ExecutionError> {
    use arrow::datatypes::DataType::*;
    match arr.data_type() {
        // `ScalarValue` has no 8/16-bit integer; TINYINT and SMALLINT
        // values travel as Int32.
        Int8 => Ok(ScalarValue::Int32(i32::from(
            arr.as_primitive::<datatypes::Int8Type>().value(index),
        ))),
        Int16 => Ok(ScalarValue::Int32(i32::from(
            arr.as_primitive::<datatypes::Int16Type>().value(index),
        ))),
        Int32 => Ok(ScalarValue::Int32(
            arr.as_primitive::<datatypes::Int32Type>().value(index),
        )),
        Int64 => Ok(ScalarValue::Int64(
            arr.as_primitive::<datatypes::Int64Type>().value(index),
        )),
        Float32 => Ok(ScalarValue::Float32(
            arr.as_primitive::<datatypes::Float32Type>().value(index),
        )),
        Float64 => Ok(ScalarValue::Float64(
            arr.as_primitive::<datatypes::Float64Type>().value(index),
        )),
        Utf8 => Ok(ScalarValue::Utf8(
            arr.as_string::<i32>().value(index).to_string(),
        )),
        LargeUtf8 => Ok(ScalarValue::Utf8(
            arr.as_string::<i64>().value(index).to_string(),
        )),
        Binary => Ok(ScalarValue::Binary(
            arr.as_binary::<i32>().value(index).to_vec(),
        )),
        Boolean => Ok(ScalarValue::Boolean(arr.as_boolean().value(index))),
        Date32 => Ok(ScalarValue::Date32(
            arr.as_primitive::<datatypes::Date32Type>().value(index),
        )),
        // Date64 currently has no ScalarValue variant; degrade to a
        // distinct GroupKey via the Timestamp/Date32 fallthrough is
        // not safe. Reject for now — TPC-H doesn't exercise Date64
        // under DISTINCT.
        Decimal128(p, s) => Ok(ScalarValue::Decimal128 {
            value: arr.as_primitive::<datatypes::Decimal128Type>().value(index),
            precision: *p,
            scale: *s,
        }),
        Timestamp(unit, tz) => {
            let value = match unit {
                arrow::datatypes::TimeUnit::Second => arr
                    .as_primitive::<datatypes::TimestampSecondType>()
                    .value(index),
                arrow::datatypes::TimeUnit::Millisecond => arr
                    .as_primitive::<datatypes::TimestampMillisecondType>()
                    .value(index),
                arrow::datatypes::TimeUnit::Microsecond => arr
                    .as_primitive::<datatypes::TimestampMicrosecondType>()
                    .value(index),
                arrow::datatypes::TimeUnit::Nanosecond => arr
                    .as_primitive::<datatypes::TimestampNanosecondType>()
                    .value(index),
            };
            let common_unit = match unit {
                arrow::datatypes::TimeUnit::Second => TimeUnit::Second,
                arrow::datatypes::TimeUnit::Millisecond => TimeUnit::Millisecond,
                arrow::datatypes::TimeUnit::Microsecond => TimeUnit::Microsecond,
                arrow::datatypes::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
            };
            Ok(ScalarValue::Timestamp {
                value,
                unit: common_unit,
                timezone: tz.as_ref().map(|s| s.to_string()),
            })
        }
        List(_) | LargeList(_) => {
            if arr.is_null(index) {
                return Ok(ScalarValue::Null);
            }
            let (child, element) = match arr.data_type() {
                List(field) => (arr.as_list::<i32>().value(index), field.data_type().clone()),
                LargeList(field) => (arr.as_list::<i64>().value(index), field.data_type().clone()),
                other => unreachable!("matched a list type, got {other:?}"),
            };
            let element = arneb_common::types::DataType::try_from(element)
                .map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
            let values = (0..child.len())
                .map(|i| crate::operator::extract_scalar(&child, i))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ScalarValue::List {
                element: Box::new(element),
                values,
            })
        }
        dt => Err(ExecutionError::InvalidOperation(format!(
            "cannot extract scalar from type {dt:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes groups 1..3 as input rows, frees them, replays the rows and
    /// checks every group evaluates as before (#316).
    fn state_round_trips(mut acc: Box<dyn GroupedAccumulator>, ids: &[u32], values: ArrayRef) {
        acc.ensure_capacity(4);
        acc.add_input(ids, &values).unwrap();
        let before: Vec<_> = (0..4).map(|g| acc.evaluate(g).unwrap()).collect();
        let (state_ids, state) = acc
            .state_as_input(1..3, values.data_type())
            .unwrap()
            .expect("state written as rows");
        assert!(state_ids.iter().all(|g| (1..3).contains(g)));
        let held = acc.heap_bytes(0);
        acc.release_payloads(1..3);
        assert!(acc.heap_bytes(0) < held);
        acc.add_input(&state_ids, &state).unwrap();
        let after: Vec<_> = (0..4).map(|g| acc.evaluate(g).unwrap()).collect();
        assert_eq!(after, before);
    }

    #[test]
    fn variable_size_state_round_trips_through_input_rows() {
        let ids = [0, 1, 2, 1, 2, 3, 2, 1];
        let strings: ArrayRef = Arc::new(arrow::array::StringArray::from(vec![
            Some("q"),
            Some("bb"),
            None,
            Some("zz"),
            Some(""),
            Some("x"),
            Some("é"),
            Some("a"),
        ]));
        for name in ["MIN", "MAX"] {
            state_round_trips(
                create_grouped_accumulator(name, false, false).unwrap(),
                &ids,
                strings.clone(),
            );
        }
        let keys: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![
            Some(3),
            None,
            Some(1),
            Some(1),
            Some(-2),
            None,
            Some(9),
            Some(1),
        ]));
        let packed =
            pack_array_agg_input(strings.clone(), vec![(keys, false, true)], None).unwrap();
        state_round_trips(
            Box::new(GroupedArrayAggAccumulator::default()),
            &ids,
            packed.clone(),
        );
        let unordered = pack_array_agg_input(strings.clone(), vec![], None).unwrap();
        state_round_trips(
            Box::new(GroupedArrayAggAccumulator::default()),
            &ids,
            unordered.clone(),
        );
        for repeated in [packed, unordered] {
            let twice = arrow::compute::concat(&[&repeated, &repeated]).unwrap();
            state_round_trips(
                Box::new(GroupedArrayAggAccumulator::new(true)),
                &[ids, ids].concat(),
                twice,
            );
        }
        let fraction: ArrayRef = Arc::new(arrow::array::Float64Array::from(vec![0.4; 8]));
        let small: ArrayRef = Arc::new(arrow::array::Int8Array::from(vec![
            Some(5),
            Some(-1),
            None,
            Some(7),
            Some(2),
            Some(0),
            Some(-1),
            Some(3),
        ]));
        for continuous in [true, false] {
            let percentile = pack_percentile_input(fraction.clone(), small.clone(), false).unwrap();
            state_round_trips(
                Box::new(GroupedPercentileAccumulator::new(continuous)),
                &ids,
                percentile,
            );
        }
        let text = pack_percentile_input(fraction, strings, true).unwrap();
        state_round_trips(
            Box::new(GroupedPercentileAccumulator::new(false)),
            &ids,
            text,
        );
    }

    /// Fixed-size state has nothing to free and is never written out.
    #[test]
    fn fixed_size_state_is_not_written_as_rows() {
        let ints: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3]));
        for name in ["SUM", "COUNT", "AVG", "MIN", "MAX", "STDDEV"] {
            let mut acc = create_grouped_accumulator(name, false, false).unwrap();
            acc.ensure_capacity(2);
            acc.add_input(&[0, 1, 1], &ints).unwrap();
            assert!(
                acc.state_as_input(0..2, ints.data_type())
                    .unwrap()
                    .is_none(),
                "{name}"
            );
        }
    }

    /// Groups mapped to `SKIP_GROUP` are left out of `merge_from`: the
    /// target neither grows for them nor adds their state, so two groups of
    /// `i64::MAX` that are skipped cannot overflow (`agg_state_grace`).
    #[test]
    fn merge_from_leaves_out_skipped_groups() {
        use arrow::array::{BooleanArray, StructArray};
        use arrow::datatypes::Field;
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![i64::MAX, 1, i64::MAX, 2]));
        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![false, true, false, true]));
        let packed: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("v", datatypes::DataType::Int64, true)),
            ints.clone(),
        )]));
        let fraction: ArrayRef = Arc::new(Float64Array::from(vec![0.5; 4]));
        let approx_percentile =
            crate::approx_percentile::pack_input(ints.clone(), fraction.clone()).unwrap();
        let pair = crate::max_by::pack_input(bools.clone(), ints.clone()).unwrap();
        let percentile = pack_percentile_input(fraction, ints.clone(), false).unwrap();
        let cases: Vec<(&str, &ArrayRef)> = vec![
            ("SUM", &ints),
            ("COUNT", &ints),
            ("AVG", &ints),
            ("MIN", &ints),
            ("MAX", &ints),
            ("STDDEV", &ints),
            ("BOOL_AND", &bools),
            ("BOOL_OR", &bools),
            ("ARRAY_AGG", &packed),
            ("APPROX_PERCENTILE", &approx_percentile),
            ("MAX_BY", &pair),
            ("MIN_BY", &pair),
            ("ARBITRARY", &ints),
            ("PERCENTILE_CONT", &percentile),
            ("PERCENTILE_DISC", &percentile),
        ];
        for (name, values) in cases {
            // Groups 0 and 2 hold the extremes; 1 and 3 are merged.
            let mut other = create_grouped_accumulator(name, false, false).unwrap();
            other.ensure_capacity(4);
            other.add_input(&[0, 1, 2, 3], values).unwrap();
            let mut merged = create_grouped_accumulator(name, false, false).unwrap();
            merged.ensure_capacity(2);
            merged
                .merge_from(other.as_ref(), &[SKIP_GROUP, 1, SKIP_GROUP, 0])
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(merged.num_groups(), 2, "{name}");
            assert_eq!(
                merged.evaluate(0).unwrap(),
                other.evaluate(3).unwrap(),
                "{name}"
            );
            assert_eq!(
                merged.evaluate(1).unwrap(),
                other.evaluate(1).unwrap(),
                "{name}"
            );
        }
    }

    /// `count(NULL)` counts no rows. Arrow's `NullArray` has no validity
    /// buffer, so its nulls are only visible as logical nulls.
    #[test]
    fn count_of_a_null_array_is_zero() {
        let values: ArrayRef = Arc::new(arrow::array::NullArray::new(3));
        let mut single = CountAccumulator::new();
        single.update_batch(&values).unwrap();
        assert_eq!(single.evaluate().unwrap(), ScalarValue::Int64(0));

        let mut grouped = GroupedCountAccumulator::new();
        grouped.ensure_capacity(2);
        grouped.add_input(&[0, 1, 1], &values).unwrap();
        assert_eq!(grouped.evaluate(0).unwrap(), ScalarValue::Int64(0));
        assert_eq!(grouped.evaluate(1).unwrap(), ScalarValue::Int64(0));
    }

    /// `array_agg(DISTINCT x)` keeps the first of equal values, NULL too, in
    /// the order they came, whichever way they reach the group.
    #[test]
    fn array_agg_distinct_keeps_the_first_of_equal_values() {
        let pack = |values: Vec<Option<f64>>| {
            let values: ArrayRef = Arc::new(Float64Array::from(values));
            pack_array_agg_input(values, vec![], None).unwrap()
        };
        let first = pack(vec![Some(2.0), None, Some(-0.0), Some(2.0), Some(f64::NAN)]);
        let second = pack(vec![Some(1.0), Some(0.0), None, Some(-f64::NAN), Some(2.0)]);
        let text = |value: ScalarValue| format!("{value:?}");
        let expected = text(ScalarValue::List {
            element: Box::new(arneb_common::types::DataType::Float64),
            values: vec![
                ScalarValue::Float64(2.0),
                ScalarValue::Null,
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(1.0),
            ],
        });

        let single = |batches: &[&ArrayRef]| {
            let mut acc = create_accumulator("ARRAY_AGG", false, true).unwrap();
            for batch in batches {
                acc.update_batch(batch).unwrap();
            }
            acc
        };
        let mut merged = single(&[&first]);
        merged.merge(single(&[&second]).as_ref()).unwrap();
        for acc in [single(&[&first, &second]), merged] {
            assert_eq!(text(acc.evaluate().unwrap()), expected);
        }
        let mut reused = single(&[&first]);
        reused.reset();
        assert_eq!(reused.heap_bytes(), 0);
        reused.update_batch(&second).unwrap();
        assert!(text(reused.evaluate().unwrap()).contains("Float64(2.0)"));

        let grouped = |batches: &[&ArrayRef]| {
            let mut acc = create_grouped_accumulator("ARRAY_AGG", false, true).unwrap();
            acc.ensure_capacity(2);
            for batch in batches {
                let bound = acc.batch_heap_bytes(2, &[1; 5], batch).unwrap();
                acc.add_input(&[1; 5], batch).unwrap();
                assert!(acc.heap_bytes(2) <= bound);
            }
            acc
        };
        let mut merged = grouped(&[&first]);
        merged
            .merge_from(grouped(&[&second]).as_ref(), &[0, 1])
            .unwrap();
        for acc in [grouped(&[&first, &second]), merged] {
            assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Null);
            assert_eq!(text(acc.evaluate(1).unwrap()), expected);
        }
        // A repeated batch takes no more memory.
        let mut acc = grouped(&[&first]);
        let held = acc.heap_bytes(2);
        acc.add_input(&[1; 5], &first).unwrap();
        assert_eq!(acc.heap_bytes(2), held);
    }

    /// `max(x, n)` and `min(x, n)` hold few rows more than they return, and
    /// the same values come out whichever way the rows reach a group.
    #[test]
    fn the_best_n_values_of_many() {
        const N: usize = 20;
        // 0..4000 in another order, with a NULL now and then.
        let numbers: Vec<Option<i64>> = (0..4000)
            .map(|i| (i % 50 != 7).then_some((i * 1789) % 4001))
            .collect();
        let batch = |greatest: bool, rows: &[Option<i64>]| {
            let x: ArrayRef = Arc::new(Int64Array::from(rows.to_vec()));
            pack_best_n_input(x.clone(), x, N, greatest).unwrap()
        };
        let list = |values: Vec<i64>| ScalarValue::List {
            element: Box::new(arneb_common::types::DataType::Int64),
            values: values.into_iter().map(ScalarValue::Int64).collect(),
        };
        for (name, greatest) in [("MAX_N", true), ("MIN_N", false)] {
            let best = |rows: Vec<Option<i64>>| {
                let mut rows: Vec<i64> = rows.into_iter().flatten().collect();
                rows.sort_by_key(|&x| if greatest { -x } else { x });
                rows.truncate(N);
                list(rows)
            };
            let half = |odd: usize| {
                let rows = numbers.iter().enumerate();
                best(
                    rows.filter(|(i, _)| i % 2 == odd)
                        .map(|(_, x)| *x)
                        .collect(),
                )
            };
            let mut singles = Vec::new();
            let mut groups = Vec::new();
            for rows in numbers.chunks(2000) {
                let mut single = create_accumulator(name, false, false).unwrap();
                let mut grouped = create_grouped_accumulator(name, false, false).unwrap();
                grouped.ensure_capacity(3);
                for rows in rows.chunks(100) {
                    let input = batch(greatest, rows);
                    let ids: Vec<u32> = (0..rows.len() as u32).map(|i| i % 2).collect();
                    let bound = grouped.batch_heap_bytes(3, &ids, &input).unwrap();
                    grouped.add_input(&ids, &input).unwrap();
                    assert!(grouped.heap_bytes(3) <= bound, "{name}");
                    single.update_batch(&input).unwrap();
                }
                // 1,000 rows of a group were read.
                assert!(grouped.heap_bytes(3) < 2 * 4 * N * 200, "{name}");
                assert!(single.heap_bytes() < 2 * N * 200, "{name}");
                singles.push(single);
                groups.push(grouped);
            }
            let other = singles.pop().unwrap();
            singles[0].merge(other.as_ref()).unwrap();
            assert_eq!(singles[0].evaluate().unwrap(), best(numbers.clone()));
            let other = groups.pop().unwrap();
            groups[0].merge_from(other.as_ref(), &[0, 1, 2]).unwrap();
            assert_eq!(groups[0].evaluate(0).unwrap(), half(0), "{name}");
            assert_eq!(groups[0].evaluate(1).unwrap(), half(1), "{name}");
            assert_eq!(groups[0].evaluate(2).unwrap(), ScalarValue::Null);
            groups[0].release_payloads(0..3);
            let mut empty = create_grouped_accumulator(name, false, false).unwrap();
            empty.ensure_capacity(3);
            assert_eq!(groups[0].heap_bytes(0), empty.heap_bytes(0), "{name}");
            state_round_trips(
                create_grouped_accumulator(name, false, false).unwrap(),
                &(0..100).map(|i| i % 4).collect::<Vec<u32>>(),
                batch(greatest, &numbers[..100]),
            );
            singles[0].reset();
            assert_eq!(singles[0].heap_bytes(), 0);
        }
    }

    /// MIN and MAX of booleans: false is less than true.
    #[test]
    fn min_and_max_of_booleans() {
        use arrow::array::BooleanArray;
        let values: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
            None,
        ]));
        for (name, all) in [("MIN", false), ("MAX", true)] {
            let mut single = create_accumulator(name, false, false).unwrap();
            single.update_batch(&values).unwrap();
            assert_eq!(single.evaluate().unwrap(), ScalarValue::Boolean(all));
            let mut grouped = create_grouped_accumulator(name, false, false).unwrap();
            grouped.ensure_capacity(3);
            grouped.add_input(&[0, 0, 0, 1, 2], &values).unwrap();
            let got: Vec<_> = (0..3).map(|g| grouped.evaluate(g).unwrap()).collect();
            let expected = [
                ScalarValue::Boolean(all),
                ScalarValue::Boolean(true),
                ScalarValue::Null,
            ];
            assert_eq!(got, expected, "{name}");
        }
    }

    /// `array_agg` keeps every input value, so it reports them for memory
    /// accounting, in both its single-group and grouped forms.
    #[test]
    fn array_agg_reports_the_values_it_buffers() {
        use arrow::array::{StringArray, StructArray};
        use arrow::datatypes::{DataType as ArrowDataType, Field};
        let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(100); 50]));
        let packed: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("v", ArrowDataType::Utf8, true)),
            values,
        )]));
        let mut single = ArrayAggAccumulator::default();
        assert_eq!(Accumulator::heap_bytes(&single), 0);
        single.update_batch(&packed).unwrap();
        assert!(Accumulator::heap_bytes(&single) >= 50 * 100);

        let mut grouped = GroupedArrayAggAccumulator::default();
        grouped.ensure_capacity(2);
        let ids: Vec<u32> = (0..50).map(|i| i % 2).collect();
        grouped.add_input(&ids, &packed).unwrap();
        let after_input = GroupedAccumulator::heap_bytes(&grouped, 0);
        assert!(after_input >= 50 * 100);
        let mut merged = GroupedArrayAggAccumulator::default();
        merged.ensure_capacity(1);
        merged.merge_from(&grouped, &[0, 0]).unwrap();
        // The merged rows hold every value but no more than the source:
        // the merge reserves exactly the rows it takes.
        let merged_bytes = GroupedAccumulator::heap_bytes(&merged, 0);
        assert!(merged_bytes >= 50 * 100 && merged_bytes <= after_input);
        single.reset();
        assert_eq!(Accumulator::heap_bytes(&single), 0);
    }
    use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
    use std::sync::Arc;

    #[test]
    fn percentiles_report_the_values_they_buffer() {
        let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(100); 50]));
        let fraction: ArrayRef = Arc::new(Float64Array::from(vec![0.5; 50]));
        let packed = pack_percentile_input(fraction, values, true).unwrap();
        let mut single = PercentileAccumulator::new(false);
        assert_eq!(Accumulator::heap_bytes(&single), 0);
        single.update_batch(&packed).unwrap();
        assert!(Accumulator::heap_bytes(&single) >= 50 * 100);
        let mut other = PercentileAccumulator::new(false);
        other.update_batch(&packed).unwrap();
        let one = Accumulator::heap_bytes(&single);
        single.merge(&other).unwrap();
        assert_eq!(Accumulator::heap_bytes(&single), 2 * one);
        single.reset();
        assert_eq!(Accumulator::heap_bytes(&single), 0);

        let mut grouped = GroupedPercentileAccumulator::new(true);
        grouped.ensure_capacity(2);
        let ids: Vec<u32> = (0..50).map(|i| i % 2).collect();
        grouped.add_input(&ids, &packed).unwrap();
        // The grouped form counts allocated slots, so it reports at least
        // what the values themselves take.
        assert!(GroupedAccumulator::heap_bytes(&grouped, 2) >= one);
        let mut merged = GroupedPercentileAccumulator::new(true);
        merged.ensure_capacity(1);
        merged.merge_from(&grouped, &[0, 0]).unwrap();
        assert!(GroupedAccumulator::heap_bytes(&merged, 1) >= one);
    }

    #[test]
    fn percentile_nulls_add_no_bytes() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(1), None]));
        let fraction: ArrayRef = Arc::new(Float64Array::from(vec![0.5; 3]));
        let packed = pack_percentile_input(fraction, values, true).unwrap();
        let mut single = PercentileAccumulator::new(true);
        single.update_batch(&packed).unwrap();
        assert_eq!(
            Accumulator::heap_bytes(&single),
            std::mem::size_of::<ScalarValue>()
        );
    }

    #[test]
    fn count_non_null() {
        let mut acc = CountAccumulator::new();
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(2));
    }

    #[test]
    fn count_star() {
        let mut acc = CountAccumulator::count_star();
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(3));
    }

    #[test]
    fn sum_int() {
        let mut acc = SumAccumulator::new();
        let arr: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(60));
    }

    #[test]
    fn sum_float() {
        let mut acc = SumAccumulator::new();
        let arr: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5, 3.0]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Float64(7.0));
    }

    #[test]
    fn sum_empty() {
        let acc = SumAccumulator::new();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Null);
    }

    #[test]
    fn avg_int() {
        let mut acc = AvgAccumulator::new();
        let arr: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Float64(20.0));
    }

    #[test]
    fn avg_empty() {
        let acc = AvgAccumulator::new();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Null);
    }

    #[test]
    fn min_int() {
        let mut acc = MinAccumulator::new();
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![3, 1, 2]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int32(1));
    }

    #[test]
    fn max_string() {
        let mut acc = MaxAccumulator::new();
        let arr: ArrayRef = Arc::new(StringArray::from(vec!["banana", "apple", "cherry"]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Utf8("cherry".to_string())
        );
    }

    #[test]
    fn min_empty() {
        let acc = MinAccumulator::new();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Null);
    }

    #[test]
    fn sum_decimal128() {
        let mut acc = SumAccumulator::new();
        let arr: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![1000, 2000, 3000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Decimal128 {
                value: 6000,
                precision: 38,
                scale: 2,
            }
        );
    }

    /// AVG(DECIMAL(p, s)) is an exact DECIMAL(p, s), rounded half away
    /// from zero (Trino): avg(1.00, 1.01) = 1.005 -> 1.01; negated -> -1.01.
    #[test]
    fn avg_decimal128_rounds_half_up() {
        let dec = |v: Vec<i128>| -> ArrayRef {
            Arc::new(
                arrow::array::Decimal128Array::from(v)
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            )
        };
        let expected = |value| ScalarValue::Decimal128 {
            value,
            precision: 10,
            scale: 2,
        };
        let mut acc = AvgAccumulator::new();
        acc.update_batch(&dec(vec![100, 101])).unwrap();
        assert_eq!(acc.evaluate().unwrap(), expected(101));

        let mut grouped = GroupedAvgAccumulator::new();
        grouped.ensure_capacity(2);
        grouped
            .add_input(&[0, 0, 1, 1], &dec(vec![100, 101, -100, -101]))
            .unwrap();
        assert_eq!(grouped.evaluate(0).unwrap(), expected(101));
        assert_eq!(grouped.evaluate(1).unwrap(), expected(-101));
    }

    /// The planner's declared SUM/AVG type (`function_return_type`), the
    /// Trino result type, and what both accumulator flavours produce must
    /// all agree — `AggregateExec` rejects any mismatch at runtime.
    #[test]
    fn array_agg_and_bool_and_types_agree_and_merge() {
        use arneb_common::types::{ColumnInfo, DataType};
        use arneb_planner::analyzer::plan_expr_type;
        use arneb_planner::PlanExpr;

        let schema = [ColumnInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: true,
        }];
        let call = |name: &str| PlanExpr::Function {
            order_by: None,
            name: name.into(),
            args: vec![PlanExpr::Column {
                index: 0,
                name: "x".into(),
                span: None,
            }],
            distinct: false,
            span: None,
        };
        assert_eq!(
            plan_expr_type(&call("ARRAY_AGG"), &schema),
            Some(DataType::List(Box::new(DataType::Int64)))
        );
        assert_eq!(
            plan_expr_type(&call("BOOL_AND"), &schema),
            Some(DataType::Boolean)
        );

        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), None, Some(1)]));
        let keys: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let packed = pack_array_agg_input(values, vec![(keys, false, false)], None).unwrap();
        let want = ScalarValue::List {
            element: Box::new(DataType::Int64),
            values: vec![
                ScalarValue::Int64(1),
                ScalarValue::Null,
                ScalarValue::Int64(3),
            ],
        };
        let mut single = create_accumulator("ARRAY_AGG", false, false).unwrap();
        single.update_batch(&packed).unwrap();
        assert_eq!(single.evaluate().unwrap(), want);
        // Merging two halves sorts across both.
        let mut a = create_accumulator("ARRAY_AGG", false, false).unwrap();
        a.update_batch(&packed.slice(0, 1)).unwrap();
        let mut b = create_accumulator("ARRAY_AGG", false, false).unwrap();
        b.update_batch(&packed.slice(1, 2)).unwrap();
        a.merge(b.as_ref()).unwrap();
        assert_eq!(a.evaluate().unwrap(), want);
        let mut grouped = create_grouped_accumulator("ARRAY_AGG", false, false).unwrap();
        grouped.ensure_capacity(2);
        grouped.add_input(&[1, 1, 1], &packed).unwrap();
        assert_eq!(grouped.evaluate(1).unwrap(), want);
        assert_eq!(grouped.evaluate(0).unwrap(), ScalarValue::Null);
    }

    /// Grouped percentiles keep every input value until the end, so they
    /// report those values for memory accounting, and the projection made
    /// before a batch is added covers what the batch then keeps.
    #[test]
    fn grouped_percentiles_report_the_values_they_keep() {
        for name in ["PERCENTILE_CONT", "PERCENTILE_DISC"] {
            let n = 10_000usize;
            let values: ArrayRef = Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>()));
            let fraction: ArrayRef = Arc::new(Float64Array::from(vec![0.5; n]));
            let packed = pack_percentile_input(fraction, values, true).unwrap();
            let ids: Vec<u32> = (0..n as u32).map(|i| i % 4).collect();
            let kept = n * std::mem::size_of::<ScalarValue>();

            let mut grouped = create_grouped_accumulator(name, false, false).unwrap();
            grouped.ensure_capacity(4);
            let empty = grouped.heap_bytes(0);
            let projected = grouped.batch_heap_bytes(4, &ids, &packed).unwrap();
            grouped.add_input(&ids, &packed).unwrap();
            let after = grouped.heap_bytes(0);
            assert!(after >= empty + kept, "{name}: {after} B for {kept} B kept");
            assert!(
                projected >= after,
                "{name}: projected {projected} B, kept {after} B"
            );

            // Merged state carries the values with it.
            let mut merged = create_grouped_accumulator(name, false, false).unwrap();
            merged.ensure_capacity(1);
            merged.merge_from(grouped.as_ref(), &[0, 0, 0, 0]).unwrap();
            assert!(merged.heap_bytes(0) >= kept, "{name}: merged");

            // The same batch delivered again is kept again.
            let projected = grouped.batch_heap_bytes(4, &ids, &packed).unwrap();
            grouped.add_input(&ids, &packed).unwrap();
            let twice = grouped.heap_bytes(0);
            assert!(
                twice >= empty + 2 * kept,
                "{name}: {twice} B after two batches"
            );
            assert!(
                projected >= twice,
                "{name}: projected {projected} B, kept {twice} B"
            );
        }
    }

    /// `percentile_cont` / `percentile_disc` follow PostgreSQL: NULLs are
    /// skipped, DESC sorts descending (not `1 - f`), an empty group is
    /// NULL, and the planner's types match what the accumulators produce.
    #[test]
    fn percentile_accumulators_follow_postgresql() {
        use arneb_common::types::{ColumnInfo, DataType};
        use arneb_planner::analyzer::plan_expr_type;
        use arneb_planner::PlanExpr;

        let schema = [ColumnInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: true,
        }];
        let call = |name: &str| PlanExpr::Function {
            order_by: None,
            name: name.into(),
            args: vec![
                PlanExpr::Literal {
                    value: ScalarValue::Float64(0.5),
                    span: None,
                },
                PlanExpr::Column {
                    index: 0,
                    name: "x".into(),
                    span: None,
                },
            ],
            distinct: false,
            span: None,
        };
        assert_eq!(
            plan_expr_type(&call("PERCENTILE_CONT"), &schema),
            Some(DataType::Float64)
        );
        assert_eq!(
            plan_expr_type(&call("PERCENTILE_DISC"), &schema),
            Some(DataType::Int64)
        );

        let run = |name: &str, f: f64, asc: bool, xs: Vec<Option<i64>>| {
            let n = xs.len();
            let values: ArrayRef = Arc::new(Int64Array::from(xs));
            let fraction: ArrayRef = Arc::new(Float64Array::from(vec![f; n]));
            let packed = pack_percentile_input(fraction, values, asc).unwrap();
            let mut single = create_accumulator(name, false, false).unwrap();
            single.update_batch(&packed).unwrap();
            // Merging two halves, and the grouped flavour, agree.
            let mut a = create_accumulator(name, false, false).unwrap();
            a.update_batch(&packed.slice(0, n / 2)).unwrap();
            let mut b = create_accumulator(name, false, false).unwrap();
            b.update_batch(&packed.slice(n / 2, n - n / 2)).unwrap();
            a.merge(b.as_ref()).unwrap();
            let mut grouped = create_grouped_accumulator(name, false, false).unwrap();
            grouped.ensure_capacity(2);
            grouped.add_input(&vec![1; n], &packed).unwrap();
            let got = single.evaluate().unwrap();
            assert_eq!(a.evaluate().unwrap(), got);
            assert_eq!(grouped.evaluate(1).unwrap(), got);
            assert_eq!(grouped.evaluate(0).unwrap(), ScalarValue::Null);
            got
        };
        let f64v = ScalarValue::Float64;
        let ints = || vec![Some(3), None, Some(1), Some(2)];
        assert_eq!(run("PERCENTILE_CONT", 0.5, true, ints()), f64v(2.0));
        assert_eq!(run("PERCENTILE_CONT", 0.25, true, ints()), f64v(1.5));
        assert_eq!(run("PERCENTILE_CONT", 0.25, false, ints()), f64v(2.5));
        assert_eq!(run("PERCENTILE_CONT", 0.0, true, ints()), f64v(1.0));
        assert_eq!(run("PERCENTILE_CONT", 1.0, true, ints()), f64v(3.0));
        assert_eq!(
            run("PERCENTILE_DISC", 0.5, true, ints()),
            ScalarValue::Int64(2)
        );
        assert_eq!(
            run("PERCENTILE_DISC", 0.0, true, ints()),
            ScalarValue::Int64(1)
        );
        // DESC is not `1 - f`: over 1..4 the ascending median is 2, the
        // descending one 3.
        let four = || vec![Some(1), Some(2), Some(3), Some(4)];
        assert_eq!(
            run("PERCENTILE_DISC", 0.5, true, four()),
            ScalarValue::Int64(2)
        );
        assert_eq!(
            run("PERCENTILE_DISC", 0.5, false, four()),
            ScalarValue::Int64(3)
        );
        assert_eq!(run("PERCENTILE_CONT", 0.5, true, four()), f64v(2.5));
        assert_eq!(
            run("PERCENTILE_CONT", 0.5, true, vec![None, None]),
            ScalarValue::Null
        );
        assert_eq!(run("PERCENTILE_DISC", 0.5, true, vec![]), ScalarValue::Null);
        // DISTINCT is refused.
        assert!(create_accumulator("PERCENTILE_CONT", false, true).is_err());
    }

    #[test]
    fn planner_and_accumulator_types_agree() {
        use arneb_common::types::{ColumnInfo, DataType};
        use arneb_planner::analyzer::plan_expr_type;
        use arneb_planner::PlanExpr;

        let dec = DataType::Decimal128 {
            precision: 15,
            scale: 2,
        };
        let sum_dec = DataType::Decimal128 {
            precision: 38,
            scale: 2,
        };
        let (int, dbl) = (DataType::Int64, DataType::Float64);
        let cases = [
            ("SUM", DataType::Int8, int.clone()),
            ("SUM", DataType::Int16, int.clone()),
            ("SUM", DataType::Int32, int.clone()),
            ("SUM", DataType::Int64, int.clone()),
            ("SUM", dbl.clone(), dbl.clone()),
            ("SUM", dec.clone(), sum_dec),
            ("AVG", DataType::Int8, dbl.clone()),
            ("AVG", DataType::Int16, dbl.clone()),
            ("AVG", DataType::Int32, dbl.clone()),
            ("AVG", DataType::Int64, dbl.clone()),
            ("AVG", dbl.clone(), dbl.clone()),
            ("AVG", dec.clone(), dec.clone()),
        ];
        for (func, input, expected) in cases {
            let schema = [ColumnInfo {
                name: "x".into(),
                data_type: input.clone(),
                nullable: true,
            }];
            let call = PlanExpr::Function {
                order_by: None,
                name: func.into(),
                args: vec![PlanExpr::Column {
                    index: 0,
                    name: "x".into(),
                    span: None,
                }],
                distinct: false,
                span: None,
            };
            let planned = plan_expr_type(&call, &schema);
            assert_eq!(
                planned.as_ref(),
                Some(&expected),
                "planner {func}({input:?})"
            );

            let three: ArrayRef = Arc::new(Int64Array::from(vec![3]));
            let values = arrow::compute::cast(&three, &input.clone().into()).unwrap();
            let mut single = create_accumulator(func, false, false).unwrap();
            single.update_batch(&values).unwrap();
            let mut grouped = create_grouped_accumulator(func, false, false).unwrap();
            grouped.ensure_capacity(1);
            grouped.add_input(&[0], &values).unwrap();
            for got in [single.evaluate().unwrap(), grouped.evaluate(0).unwrap()] {
                assert_eq!(got.data_type(), expected, "executor {func}({input:?})");
            }
        }
    }

    /// TINYINT/SMALLINT SUM widens to i64, so totals beyond the input
    /// type's range are exact (issue #93).
    #[test]
    fn sum_avg_small_ints_widen() {
        let tiny: ArrayRef = Arc::new(arrow::array::Int8Array::from(vec![
            Some(127),
            None,
            Some(127),
        ]));
        let small: ArrayRef = Arc::new(arrow::array::Int16Array::from(vec![32767, 32767, -1]));
        for (values, sum, avg) in [(tiny, 254, 127.0), (small, 65533, 65533.0 / 3.0)] {
            let mut s = SumAccumulator::new();
            s.update_batch(&values).unwrap();
            assert_eq!(s.evaluate().unwrap(), ScalarValue::Int64(sum));
            let mut a = AvgAccumulator::new();
            a.update_batch(&values).unwrap();
            assert_eq!(a.evaluate().unwrap(), ScalarValue::Float64(avg));

            let mut gs = GroupedSumAccumulator::new();
            gs.ensure_capacity(1);
            gs.add_input(&[0, 0, 0], &values).unwrap();
            assert_eq!(gs.evaluate(0).unwrap(), ScalarValue::Int64(sum));
            let mut ga = GroupedAvgAccumulator::new();
            ga.ensure_capacity(1);
            ga.add_input(&[0, 0, 0], &values).unwrap();
            assert_eq!(ga.evaluate(0).unwrap(), ScalarValue::Float64(avg));
        }
    }

    #[test]
    fn min_decimal128() {
        let mut acc = MinAccumulator::new();
        let arr: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![3000, 1000, 2000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Decimal128 {
                value: 1000,
                precision: 10,
                scale: 2,
            }
        );
    }

    #[test]
    fn max_decimal128() {
        let mut acc = MaxAccumulator::new();
        let arr: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![1000, 3000, 2000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Decimal128 {
                value: 3000,
                precision: 10,
                scale: 2,
            }
        );
    }

    #[test]
    fn min_timestamp() {
        use arneb_common::types::TimeUnit;
        let mut acc = MinAccumulator::new();
        let arr: ArrayRef = Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
            3000000, 1000000, 2000000,
        ]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Timestamp {
                value: 1000000,
                unit: TimeUnit::Microsecond,
                timezone: None,
            }
        );
    }

    #[test]
    fn max_timestamp() {
        use arneb_common::types::TimeUnit;
        let mut acc = MaxAccumulator::new();
        let arr: ArrayRef = Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
            1000000, 3000000, 2000000,
        ]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Timestamp {
                value: 3000000,
                unit: TimeUnit::Microsecond,
                timezone: None,
            }
        );
    }

    // -------------------------------------------------------------------
    // PB-003: COUNT(DISTINCT ...) deduplication
    // -------------------------------------------------------------------

    /// COUNT(DISTINCT x) must count each distinct non-null value once.
    /// Historically the execution layer ignored the `distinct` flag and
    /// degraded to plain COUNT(x), over-counting whenever a group saw
    /// the same value more than once.
    #[test]
    fn count_distinct_over_arrays_drops_duplicates_and_nulls() {
        let mut acc = DistinctAccumulator::new(Box::new(CountAccumulator::new()));

        // First batch: 1, 1, 2, NULL, 3.
        let a: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(1),
            Some(1),
            Some(2),
            None,
            Some(3),
        ]));
        acc.update_batch(&a).unwrap();

        // Second batch: 2 (dup), 4 (new), NULL.
        let b: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(4), None]));
        acc.update_batch(&b).unwrap();

        // Distinct non-null values: {1, 2, 3, 4} → 4.
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(4));
    }

    #[test]
    fn count_distinct_resets_between_groups() {
        let mut acc = DistinctAccumulator::new(Box::new(CountAccumulator::new()));
        let a: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 2]));
        acc.update_batch(&a).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(2));
        acc.reset();
        let b: ArrayRef = Arc::new(Int64Array::from(vec![5, 5]));
        acc.update_batch(&b).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(1));
    }

    #[test]
    fn accumulator_reset() {
        let mut acc = CountAccumulator::new();
        let arr: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        acc.update_batch(&arr).unwrap();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(3));
        acc.reset();
        assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(0));
    }

    // -------------------------------------------------------------------
    // Batch-aware GroupedAccumulator tests
    // -------------------------------------------------------------------

    #[test]
    fn grouped_count_star_counts_every_row() {
        let mut acc = GroupedCountAccumulator::count_star();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1];
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(30)]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(2));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Int64(1));
    }

    #[test]
    fn grouped_count_col_skips_nulls() {
        let mut acc = GroupedCountAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1];
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(30)]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(1));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Int64(1));
    }

    #[test]
    fn grouped_count_unused_group_returns_zero() {
        let mut acc = GroupedCountAccumulator::new();
        acc.ensure_capacity(3);
        assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Int64(0));
    }

    #[test]
    fn grouped_sum_int64_two_groups() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 1, 0, 1];
        let values: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 40]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(40));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Int64(60));
    }

    #[test]
    fn grouped_sum_decimal_widens_to_38() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1];
        let values: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![1000, 2000, 3000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Decimal128 {
                value: 3000,
                precision: 38,
                scale: 2,
            }
        );
        assert_eq!(
            acc.evaluate(1).unwrap(),
            ScalarValue::Decimal128 {
                value: 3000,
                precision: 38,
                scale: 2,
            }
        );
    }

    fn max_decimal38(n: usize) -> ArrayRef {
        Arc::new(
            arrow::array::Decimal128Array::from(vec![10i128.pow(38) - 1; n])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )
    }

    /// `n` DECIMAL(38,0) values of 5·10^37: two or more sum past
    /// DECIMAL(38)'s 10^38 - 1 while still fitting in i128.
    fn half_max_decimal38(n: usize) -> ArrayRef {
        Arc::new(
            arrow::array::Decimal128Array::from(vec![5 * 10i128.pow(37); n])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )
    }

    #[test]
    fn sum_decimal_beyond_precision_38_errors() {
        let mut acc = SumAccumulator::new();
        let err = acc.update_batch(&half_max_decimal38(3)).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        // 5·10^37 + 5·10^37 = 10^38: each partial is in range, the merge isn't.
        let mut a = SumAccumulator::new();
        a.update_batch(&half_max_decimal38(1)).unwrap();
        let mut b = SumAccumulator::new();
        b.update_batch(&half_max_decimal38(1)).unwrap();
        let err = a.merge(&b).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        let err = acc
            .add_input(&[0, 0, 0], &half_max_decimal38(3))
            .unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut a = GroupedSumAccumulator::new();
        a.ensure_capacity(1);
        a.add_input(&[0], &half_max_decimal38(1)).unwrap();
        let mut b = GroupedSumAccumulator::new();
        b.ensure_capacity(1);
        b.add_input(&[0], &half_max_decimal38(1)).unwrap();
        let err = a.merge_from(&b, &[0]).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        // Exactly 10^38 - 1 is still in range.
        let mut acc = SumAccumulator::new();
        acc.update_batch(&max_decimal38(1)).unwrap();
        assert!(acc.evaluate().is_ok());
    }

    fn max_bigints(n: usize, nulls: bool) -> ArrayRef {
        let mut values: Vec<Option<i64>> = vec![Some(i64::MAX); n];
        if nulls {
            values.push(None);
        }
        Arc::new(arrow::array::Int64Array::from(values))
    }

    fn assert_bigint_overflow(err: ExecutionError) {
        assert!(
            matches!(
                err,
                ExecutionError::Data {
                    kind: arneb_common::error::DataErrorKind::NumericValueOutOfRange,
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(
            err.to_string().contains("bigint addition overflow"),
            "{err}"
        );
    }

    /// Trino's `sum(bigint)` adds with `Math.addExact`; a wrapped sum would
    /// be a wrong answer in a release build (#345).
    #[test]
    fn sum_bigint_overflow_errors() {
        for nulls in [false, true] {
            let mut acc = SumAccumulator::new();
            assert_bigint_overflow(acc.update_batch(&max_bigints(2, nulls)).unwrap_err());

            let mut a = SumAccumulator::new();
            a.update_batch(&max_bigints(1, nulls)).unwrap();
            let mut b = SumAccumulator::new();
            b.update_batch(&max_bigints(1, nulls)).unwrap();
            assert_bigint_overflow(a.merge(&b).unwrap_err());

            let mut acc = GroupedSumAccumulator::new();
            acc.ensure_capacity(1);
            let ids = vec![0; 2 + usize::from(nulls)];
            assert_bigint_overflow(acc.add_input(&ids, &max_bigints(2, nulls)).unwrap_err());

            let mut a = GroupedSumAccumulator::new();
            a.ensure_capacity(1);
            let ids = vec![0; 1 + usize::from(nulls)];
            a.add_input(&ids, &max_bigints(1, nulls)).unwrap();
            let mut b = GroupedSumAccumulator::new();
            b.ensure_capacity(1);
            b.add_input(&ids, &max_bigints(1, nulls)).unwrap();
            assert_bigint_overflow(a.merge_from(&b, &[0]).unwrap_err());
        }

        // INTEGER input sums into a BIGINT too.
        let ints: ArrayRef = Arc::new(arrow::array::Int32Array::from(vec![i32::MAX; 4]));
        let mut acc = SumAccumulator::new();
        acc.update_batch(&ints).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Int64(4 * i64::from(i32::MAX))
        );

        // i64::MAX and i64::MIN on their own are in range.
        let edge: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![i64::MAX, -1, 1]));
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        acc.add_input(&[0, 0, 0], &edge).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(i64::MAX));
    }

    #[test]
    fn sum_decimal_overflow_errors() {
        let mut acc = SumAccumulator::new();
        let err = acc.update_batch(&max_decimal38(2)).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut a = SumAccumulator::new();
        a.update_batch(&max_decimal38(1)).unwrap();
        let mut b = SumAccumulator::new();
        b.update_batch(&max_decimal38(1)).unwrap();
        let err = a.merge(&b).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");
    }

    #[test]
    fn avg_decimal_overflow_errors() {
        let mut acc = AvgAccumulator::new();
        let err = acc.update_batch(&max_decimal38(2)).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut a = AvgAccumulator::new();
        a.update_batch(&max_decimal38(1)).unwrap();
        let mut b = AvgAccumulator::new();
        b.update_batch(&max_decimal38(1)).unwrap();
        let err = a.merge(&b).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(1);
        let err = acc.add_input(&[0, 0], &max_decimal38(2)).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut a = GroupedAvgAccumulator::new();
        a.ensure_capacity(1);
        a.add_input(&[0], &max_decimal38(1)).unwrap();
        let mut b = GroupedAvgAccumulator::new();
        b.ensure_capacity(1);
        b.add_input(&[0], &max_decimal38(1)).unwrap();
        let err = a.merge_from(&b, &[0]).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");
    }

    #[test]
    fn grouped_sum_decimal_overflow_errors() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        let err = acc.add_input(&[0, 0], &max_decimal38(2)).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");

        let mut a = GroupedSumAccumulator::new();
        a.ensure_capacity(1);
        a.add_input(&[0], &max_decimal38(1)).unwrap();
        let mut b = GroupedSumAccumulator::new();
        b.ensure_capacity(1);
        b.add_input(&[0], &max_decimal38(1)).unwrap();
        let err = a.merge_from(&b, &[0]).unwrap_err();
        assert!(err.to_string().contains("Decimal overflow"), "{err}");
    }

    #[test]
    fn grouped_sum_empty_group_returns_null() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(2);
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Null);
    }

    #[test]
    fn grouped_avg_int_two_groups() {
        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1, 1];
        let values: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 50]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Float64(15.0));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Float64(40.0));
    }

    #[test]
    fn grouped_avg_empty_group_returns_null() {
        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(2);
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Null);
    }

    #[test]
    fn grouped_min_int_two_groups() {
        let mut acc = GroupedMinAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1, 1];
        let values: ArrayRef = Arc::new(Int32Array::from(vec![3, 1, 5, 2]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int32(1));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Int32(2));
    }

    #[test]
    fn grouped_max_string_two_groups() {
        let mut acc = GroupedMaxAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1];
        let values: ArrayRef = Arc::new(StringArray::from(vec!["banana", "apple", "cherry"]));
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Utf8("banana".to_string())
        );
        assert_eq!(
            acc.evaluate(1).unwrap(),
            ScalarValue::Utf8("cherry".to_string())
        );
    }

    #[test]
    fn grouped_min_decimal128() {
        let mut acc = GroupedMinAccumulator::new();
        acc.ensure_capacity(2);
        let group_ids: Vec<u32> = vec![0, 0, 1];
        let values: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![3000, 1000, 5000])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        acc.add_input(&group_ids, &values).unwrap();
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Decimal128 {
                value: 1000,
                precision: 10,
                scale: 2,
            }
        );
    }

    #[test]
    fn grouped_merge_sum_with_remap() {
        // Partial A has groups {0=>10, 1=>20}; remap A → final ids [0,1].
        let mut a = GroupedSumAccumulator::new();
        a.ensure_capacity(2);
        a.add_input(
            &[0u32, 1u32],
            &(Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
        )
        .unwrap();
        // Partial B has groups {0=>30, 1=>40}; B's group 0 maps to final 1,
        // B's group 1 maps to final 0.
        let mut b = GroupedSumAccumulator::new();
        b.ensure_capacity(2);
        b.add_input(
            &[0u32, 1u32],
            &(Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef),
        )
        .unwrap();
        let mut final_acc = GroupedSumAccumulator::new();
        final_acc.ensure_capacity(2);
        final_acc.merge_from(&a, &[0u32, 1u32]).unwrap();
        final_acc.merge_from(&b, &[1u32, 0u32]).unwrap();
        // Final group 0 ⇐ A.0 (10) + B.1 (40) = 50.
        // Final group 1 ⇐ A.1 (20) + B.0 (30) = 50.
        assert_eq!(final_acc.evaluate(0).unwrap(), ScalarValue::Int64(50));
        assert_eq!(final_acc.evaluate(1).unwrap(), ScalarValue::Int64(50));
    }

    #[test]
    fn grouped_merge_type_mismatch_errors() {
        let final_acc = GroupedSumAccumulator::new();
        let other = GroupedCountAccumulator::new();
        let mut final_acc = final_acc;
        let err = final_acc.merge_from(&other, &[]).unwrap_err();
        assert!(matches!(err, ExecutionError::InvalidOperation(_)));
    }

    #[test]
    fn grouped_distinct_folds_each_value_once_per_group() {
        let ids = [0, 1, 0, 0, 1, 2, 0];
        let values: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![
            Some(5),
            Some(5),
            Some(5),
            Some(7),
            Some(1),
            None,
            None,
        ]));
        let expected = [
            ("COUNT", [2, 2, 0].map(ScalarValue::Int64)),
            (
                "SUM",
                [
                    ScalarValue::Int64(12),
                    ScalarValue::Int64(6),
                    ScalarValue::Null,
                ],
            ),
            (
                "AVG",
                [
                    ScalarValue::Float64(6.0),
                    ScalarValue::Float64(3.0),
                    ScalarValue::Null,
                ],
            ),
        ];
        for (name, expected) in expected {
            let new = || create_grouped_accumulator(name, false, true).unwrap();
            let mut acc = new();
            let projected = acc.batch_heap_bytes(3, &ids, &values).unwrap();
            acc.ensure_capacity(3);
            acc.add_input(&ids, &values).unwrap();
            assert!(acc.heap_bytes(0) <= projected, "{name}");
            // Merging a state with itself adds no value; groups can be skipped.
            let mut merged = new();
            merged.merge_from(acc.as_ref(), &[0, 1, 2]).unwrap();
            merged
                .merge_from(acc.as_ref(), &[0, SKIP_GROUP, 2])
                .unwrap();
            for acc in [&acc, &merged] {
                let got = [0, 1, 2].map(|g| acc.evaluate(g).unwrap());
                assert_eq!(got, expected, "{name}");
            }
            state_round_trips(new(), &ids, values.clone());
        }
        assert!(create_grouped_accumulator("STDDEV", false, true).is_err());
    }

    #[test]
    fn create_grouped_accumulator_dispatches() {
        let acc = create_grouped_accumulator("SUM", false, false).unwrap();
        assert!(acc.as_any().is::<GroupedSumAccumulator>());
        let acc = create_grouped_accumulator("COUNT", true, false).unwrap();
        assert!(acc.as_any().is::<GroupedCountAccumulator>());
        let acc = create_grouped_accumulator("AVG", false, false).unwrap();
        assert!(acc.as_any().is::<GroupedAvgAccumulator>());
        let acc = create_grouped_accumulator("MIN", false, false).unwrap();
        assert!(acc.as_any().is::<GroupedMinAccumulator>());
        let acc = create_grouped_accumulator("MAX", false, false).unwrap();
        assert!(acc.as_any().is::<GroupedMaxAccumulator>());
    }

    fn grouped_sum(values: ArrayRef, ids: &[u32], groups: usize) -> GroupedSumAccumulator {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(groups);
        acc.add_input(ids, &values).unwrap();
        acc
    }

    #[test]
    fn grouped_sum_each_integer_width_sums_as_bigint() {
        let ids = [0u32, 1, 0, 2];
        let inputs: Vec<ArrayRef> = vec![
            Arc::new(arrow::array::Int8Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                None,
            ])),
            Arc::new(arrow::array::Int16Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                None,
            ])),
            Arc::new(arrow::array::Int32Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                None,
            ])),
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), None])),
        ];
        for values in inputs {
            let dt = values.data_type().clone();
            let acc = grouped_sum(values, &ids, 3);
            assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(4), "{dt}");
            assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Int64(2), "{dt}");
            // Group 2 saw only a NULL; group 3 is out of range.
            assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Null, "{dt}");
            assert_eq!(acc.evaluate(3).unwrap(), ScalarValue::Null, "{dt}");
        }
    }

    #[test]
    fn grouped_sum_bigint_overflow_errors() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        let err = acc
            .add_input(
                &[0, 0],
                &(Arc::new(Int64Array::from(vec![i64::MAX, 1])) as ArrayRef),
            )
            .unwrap_err();
        assert!(err.to_string().contains("bigint"), "{err}");
    }

    #[test]
    fn grouped_sum_floats_sum_as_double() {
        let ids = [0u32, 1, 0, 2];
        let inputs: Vec<ArrayRef> = vec![
            Arc::new(arrow::array::Float32Array::from(vec![
                Some(1.5),
                Some(2.0),
                Some(3.25),
                None,
            ])),
            Arc::new(arrow::array::Float64Array::from(vec![
                Some(1.5),
                Some(2.0),
                Some(3.25),
                None,
            ])),
        ];
        for values in inputs {
            let acc = grouped_sum(values, &ids, 3);
            assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Float64(4.75));
            assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Float64(2.0));
            assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Null);
        }
    }

    #[test]
    fn grouped_sum_decimal_with_nulls_keeps_scale() {
        let values: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![Some(125), None, Some(-25), None])
                .with_precision_and_scale(7, 2)
                .unwrap(),
        );
        let acc = grouped_sum(values, &[0, 1, 0, 2], 3);
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Decimal128 {
                value: 100,
                precision: 38,
                scale: 2,
            }
        );
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Null);
        assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Null);
    }

    #[test]
    fn grouped_sum_decimal_past_i64_stays_exact() {
        // Sums beyond i64 but within DECIMAL(38) are kept exactly in i128.
        let big = i64::MAX as i128 * 4;
        let values: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![big, big, big])
                .with_precision_and_scale(38, 0)
                .unwrap(),
        );
        let acc = grouped_sum(values, &[0, 0, 0], 1);
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Decimal128 {
                value: big * 3,
                precision: 38,
                scale: 0,
            }
        );
    }

    /// The state holds only the input type's sums: 9 B per group for
    /// BIGINT/DOUBLE and 17 B for DECIMAL, not the 33 B of four vectors
    /// (#247 item 5).
    #[test]
    fn grouped_sum_and_avg_size_only_the_input_types_state() {
        const N: usize = 10_000;
        let ids: Vec<u32> = (0..N as u32).collect();
        let int: ArrayRef = Arc::new(Int64Array::from(vec![1i64; N]));
        let float: ArrayRef = Arc::new(arrow::array::Float64Array::from(vec![1.0; N]));
        let decimal: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![1i128; N])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        );
        let old_sum_bytes = N * (8 + 8 + 16 + 1);
        for (values, per_group) in [(&int, 9), (&float, 9), (&decimal, 17)] {
            let mut acc = GroupedSumAccumulator::new();
            acc.ensure_capacity(N);
            // Before the first batch only the flags exist; the projection
            // covers the sums the batch allocates.
            assert_eq!(acc.heap_bytes(0), N);
            let projected = acc.batch_heap_bytes(N, &ids, values).unwrap();
            acc.add_input(&ids, values).unwrap();
            assert_eq!(acc.heap_bytes(0), N * per_group);
            assert_eq!(projected, acc.heap_bytes(0));
            assert!(acc.heap_bytes(0) < old_sum_bytes);
        }
        // AVG: an i64 count plus an f64 (24 B with the i128 sum for DECIMAL,
        // which used to carry an unused f64 sum too).
        for (values, per_group) in [(&int, 16), (&float, 16), (&decimal, 24)] {
            let mut acc = GroupedAvgAccumulator::new();
            acc.ensure_capacity(N);
            assert_eq!(acc.heap_bytes(0), N * 8);
            let projected = acc.batch_heap_bytes(N, &ids, values).unwrap();
            acc.add_input(&ids, values).unwrap();
            assert_eq!(acc.heap_bytes(0), N * per_group);
            assert_eq!(projected, acc.heap_bytes(0));
        }
    }

    #[test]
    fn grouped_sum_capacity_grows_typed_state() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        acc.add_input(&[0], &(Arc::new(Int64Array::from(vec![5])) as ArrayRef))
            .unwrap();
        acc.ensure_capacity(3);
        acc.add_input(&[2], &(Arc::new(Int64Array::from(vec![7])) as ArrayRef))
            .unwrap();
        assert_eq!(acc.num_groups(), 3);
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Int64(5));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Null);
        assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Int64(7));
    }

    #[test]
    fn grouped_sum_bigint_state_widens_for_float_input() {
        let mut acc = grouped_sum(Arc::new(Int64Array::from(vec![2, 3])), &[0, 1], 2);
        acc.add_input(
            &[0],
            &(Arc::new(arrow::array::Float64Array::from(vec![0.5])) as ArrayRef),
        )
        .unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Float64(2.5));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Float64(3.0));
    }

    #[test]
    fn grouped_sum_and_avg_reject_decimal_mixed_with_other_types() {
        let decimal: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![1i128])
                .with_precision_and_scale(10, 0)
                .unwrap(),
        );
        let int: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let mut acc = grouped_sum(decimal.clone(), &[0], 1);
        assert!(acc.add_input(&[0], &int).is_err());
        let mut acc = grouped_sum(int.clone(), &[0], 1);
        assert!(acc.add_input(&[0], &decimal).is_err());

        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(1);
        acc.add_input(&[0], &decimal).unwrap();
        assert!(acc.add_input(&[0], &int).is_err());
    }

    #[test]
    fn grouped_sum_unsupported_type_errors() {
        let mut acc = GroupedSumAccumulator::new();
        acc.ensure_capacity(1);
        let values: ArrayRef = Arc::new(arrow::array::StringArray::from(vec!["x"]));
        assert!(acc.add_input(&[0], &values).is_err());
        assert!(acc.batch_heap_bytes(1, &[0], &values).is_err());
    }

    #[test]
    fn grouped_sum_merge_into_unset_and_from_unset() {
        let decimal: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![150i128, 250])
                .with_precision_and_scale(10, 1)
                .unwrap(),
        );
        let partial = grouped_sum(decimal, &[0, 1], 2);
        // An empty final accumulator adopts the partial's type and grows
        // to the remapped ids.
        let mut final_acc = GroupedSumAccumulator::new();
        final_acc.merge_from(&partial, &[3, 1]).unwrap();
        assert_eq!(final_acc.num_groups(), 4);
        assert_eq!(
            final_acc.evaluate(3).unwrap(),
            ScalarValue::Decimal128 {
                value: 150,
                precision: 38,
                scale: 1,
            }
        );
        assert_eq!(final_acc.evaluate(0).unwrap(), ScalarValue::Null);
        // Merging an accumulator that never saw input changes nothing.
        let mut empty = GroupedSumAccumulator::new();
        empty.ensure_capacity(2);
        final_acc.merge_from(&empty, &[0, 2]).unwrap();
        assert_eq!(final_acc.evaluate(0).unwrap(), ScalarValue::Null);
        // Float partials merge into a float final.
        let f = |v: Vec<f64>| -> ArrayRef { Arc::new(arrow::array::Float64Array::from(v)) };
        let a = grouped_sum(f(vec![1.5]), &[0], 1);
        let b = grouped_sum(f(vec![2.0]), &[0], 1);
        let mut final_acc = GroupedSumAccumulator::new();
        final_acc.merge_from(&a, &[0]).unwrap();
        final_acc.merge_from(&b, &[0]).unwrap();
        assert_eq!(final_acc.evaluate(0).unwrap(), ScalarValue::Float64(3.5));
    }

    #[test]
    fn grouped_avg_types_and_nulls() {
        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(3);
        acc.add_input(
            &[0, 0, 1, 2],
            &(Arc::new(arrow::array::Int16Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(4),
            ])) as ArrayRef),
        )
        .unwrap();
        assert_eq!(acc.evaluate(0).unwrap(), ScalarValue::Float64(1.5));
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Null);
        assert_eq!(acc.evaluate(2).unwrap(), ScalarValue::Float64(4.0));

        let mut acc = GroupedAvgAccumulator::new();
        acc.ensure_capacity(2);
        acc.add_input(
            &[0, 0, 1],
            &(Arc::new(
                arrow::array::Decimal128Array::from(vec![Some(100), Some(105), None])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            ) as ArrayRef),
        )
        .unwrap();
        // (1.00 + 1.05) / 2 = 1.025, rounded half up to 1.03.
        assert_eq!(
            acc.evaluate(0).unwrap(),
            ScalarValue::Decimal128 {
                value: 103,
                precision: 5,
                scale: 2,
            }
        );
        assert_eq!(acc.evaluate(1).unwrap(), ScalarValue::Null);
        let mut final_acc = GroupedAvgAccumulator::new();
        final_acc.merge_from(&acc, &[1, 0]).unwrap();
        assert_eq!(final_acc.evaluate(1).unwrap(), acc.evaluate(0).unwrap());
        assert_eq!(final_acc.evaluate(0).unwrap(), ScalarValue::Null);
    }

    /// SUM/AVG state is fixed-size, so a spilling aggregate keeps it in
    /// memory rather than writing it as rows (#507).
    #[test]
    fn grouped_sum_and_avg_state_stays_resident() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let mut sum = grouped_sum(values.clone(), &[0, 1, 2, 3], 4);
        assert!(sum
            .state_as_input(1..3, values.data_type())
            .unwrap()
            .is_none());
        sum.release_payloads(1..3);
        assert_eq!(sum.evaluate(1).unwrap(), ScalarValue::Int64(2));
        let mut avg = GroupedAvgAccumulator::new();
        avg.ensure_capacity(4);
        avg.add_input(&[0, 1, 2, 3], &values).unwrap();
        assert!(avg
            .state_as_input(1..3, values.data_type())
            .unwrap()
            .is_none());
        avg.release_payloads(1..3);
        assert_eq!(avg.evaluate(2).unwrap(), ScalarValue::Float64(3.0));
    }
}
