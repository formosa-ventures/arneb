//! `approx_percentile(x, p)`: the value at fraction `p` of the ordered
//! values, from a bounded sketch.
//!
//! A group keeps its values as they are up to [`MAX_POINTS`]. Beyond that,
//! neighbouring values are merged into weighted means (a t-digest), fine
//! at the ends and coarse in the middle, so a group never holds more than
//! 64 KiB. The result is exact until the first merge and within about 0.2%
//! of the requested rank after it.
//!
//! The result is the value of row `floor(p * n)` (from 0) of the ordered
//! values, Trino's choice: the median of 1, 2, 3, 4 is 3.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::ScalarValue;
use arrow::array::{Array, ArrayRef, AsArray, Float64Array, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Float64Type, Int64Type};

use crate::aggregate::{vec_bytes, Accumulator, GroupedAccumulator, SKIP_GROUP};
use crate::operator::materialize_dictionary_array;

/// Points a group holds before it merges neighbours.
const MAX_POINTS: usize = 4096;

/// Merging leaves about this many points, at most twice as many.
const MERGED_POINTS: f64 = 1000.0;

/// The result type, given by the input's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Output {
    BigInt,
    Real,
    Double,
}

/// What a batch declares: the result type and the constant fraction.
#[derive(Debug, Clone, Copy)]
struct Shape {
    output: Output,
    fraction: f64,
}

/// A value and how many input values it stands for.
#[derive(Debug, Clone, Copy)]
struct Point {
    value: f64,
    weight: f64,
}

/// Packs the values and the fraction into one column: field 0 the values as
/// DOUBLE, named after the result type, 1 their weights, 2 the fraction.
pub(crate) fn pack_input(value: ArrayRef, fraction: ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let value = materialize_dictionary_array(&value)?;
    let float = value.data_type().is_floating();
    let name = match value.data_type() {
        DataType::Float64 => "double",
        // Trino reads a DECIMAL as REAL here.
        DataType::Float32 | DataType::Decimal64(..) | DataType::Decimal128(..) => "real",
        DataType::Null => "bigint",
        other if other.is_integer() => "bigint",
        other => {
            return Err(ExecutionError::InvalidOperation(format!(
                "APPROX_PERCENTILE: unsupported type {other}"
            )))
        }
    };
    let integers = value;
    let value = arrow::compute::cast(&integers, &DataType::Float64)?;
    if float {
        let values = value.as_primitive::<Float64Type>();
        if let Some(bad) = values.iter().flatten().find(|v| !v.is_finite()) {
            return Err(ExecutionError::InvalidOperation(format!(
                "approx_percentile: value must be finite; was {bad}"
            )));
        }
    }
    if name == "bigint" {
        check_exact(&integers, &value)?;
    }
    let fraction = arrow::compute::cast(&fraction, &DataType::Float64)?;
    let weight: ArrayRef = Arc::new(Float64Array::from(vec![1.0; value.len()]));
    let fields: Fields = vec![
        Field::new(name, DataType::Float64, true),
        Field::new("weight", DataType::Float64, true),
        Field::new("fraction", DataType::Float64, true),
    ]
    .into();
    Ok(Arc::new(StructArray::try_new(
        fields,
        vec![value, weight, fraction],
        None,
    )?))
}

/// Refuses integers that DOUBLE cannot hold, as Trino does: the result would
/// be a value that is not in the data.
fn check_exact(integers: &ArrayRef, doubles: &ArrayRef) -> Result<(), ExecutionError> {
    let integers = arrow::compute::cast(integers, &DataType::Int64)?;
    let integers = integers.as_primitive::<Int64Type>();
    let doubles = doubles.as_primitive::<Float64Type>();
    let mut pairs = integers.iter().flatten().zip(doubles.iter().flatten());
    match pairs.find(|&(i, d)| i != d as i64) {
        Some((i, _)) => Err(ExecutionError::InvalidOperation(format!(
            "approx_percentile: no exact double representation for {i}"
        ))),
        None => Ok(()),
    }
}

/// One batch as written by [`pack_input`].
struct Input<'a> {
    shape: Option<Shape>,
    values: &'a Float64Array,
    weights: &'a Float64Array,
}

impl<'a> Input<'a> {
    fn new(input: &'a ArrayRef) -> Result<Self, ExecutionError> {
        let packed = input
            .as_struct_opt()
            .filter(|packed| packed.num_columns() == 3)
            .ok_or_else(|| {
                ExecutionError::InvalidOperation(
                    "APPROX_PERCENTILE: expected a packed struct input".to_string(),
                )
            })?;
        let fraction = packed.column(2).as_primitive::<Float64Type>();
        let output = match packed.fields()[0].name().as_str() {
            "bigint" => Output::BigInt,
            "real" => Output::Real,
            _ => Output::Double,
        };
        Ok(Self {
            shape: (!packed.is_empty() && fraction.is_valid(0)).then(|| Shape {
                output,
                fraction: fraction.value(0),
            }),
            values: packed.column(0).as_primitive::<Float64Type>(),
            weights: packed.column(1).as_primitive::<Float64Type>(),
        })
    }

    fn point(&self, row: usize) -> Option<Point> {
        self.values.is_valid(row).then(|| Point {
            value: self.values.value(row),
            weight: self.weights.value(row),
        })
    }
}

/// The values of one group.
#[derive(Debug, Default, Clone)]
struct Digest {
    points: Vec<Point>,
}

impl Digest {
    fn add(&mut self, point: Point) {
        if self.points.len() >= MAX_POINTS {
            self.merge_neighbours();
        }
        self.points.push(point);
    }

    /// Merges neighbours while their joint weight stays within a limit that
    /// is widest at the median and falls to zero at both ends, so that the
    /// least and the greatest value are kept as they are.
    fn merge_neighbours(&mut self) {
        self.points.sort_by(|a, b| a.value.total_cmp(&b.value));
        let total: f64 = self.points.iter().map(|p| p.weight).sum();
        let limit_at = |rank: f64| {
            let q = (rank / total).clamp(0.0, 1.0);
            total * std::f64::consts::PI / MERGED_POINTS * (q * (1.0 - q)).sqrt()
        };
        let mut kept = 0;
        // Weight of the points before `kept`.
        let mut before = 0.0;
        for i in 1..self.points.len() {
            let next = self.points[i];
            let current = self.points[kept];
            let weight = current.weight + next.weight;
            if weight <= limit_at(before).min(limit_at(before + weight)) {
                let value = current.value + (next.value - current.value) * (next.weight / weight);
                self.points[kept] = Point { value, weight };
            } else {
                before += current.weight;
                kept += 1;
                self.points[kept] = next;
            }
        }
        self.points.truncate(kept + 1);
    }

    fn merge(&mut self, other: &Self) {
        for &point in &other.points {
            self.add(point);
        }
    }

    fn quantile(&self, shape: Option<Shape>) -> ScalarValue {
        let mut points = self.points.clone();
        points.sort_by(|a, b| a.value.total_cmp(&b.value));
        let (Some(shape), Some(last)) = (shape, points.last()) else {
            return ScalarValue::Null;
        };
        let total: f64 = points.iter().map(|p| p.weight).sum();
        let target = shape.fraction * total;
        let mut seen = 0.0;
        let found = points.iter().find(|p| {
            seen += p.weight;
            seen > target
        });
        let value = found.unwrap_or(last).value;
        match shape.output {
            Output::BigInt => ScalarValue::Int64(value.round() as i64),
            Output::Real => ScalarValue::Float32(value as f32),
            Output::Double => ScalarValue::Float64(value),
        }
    }

    fn heap_bytes(&self) -> usize {
        self.points.capacity() * size_of::<Point>()
    }
}

/// `approx_percentile` for one group.
#[derive(Debug, Default)]
pub(crate) struct ApproxPercentileAccumulator {
    shape: Option<Shape>,
    digest: Digest,
}

impl Accumulator for ApproxPercentileAccumulator {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let input = Input::new(values)?;
        self.shape = self.shape.or(input.shape);
        for row in 0..values.len() {
            if let Some(point) = input.point(row) {
                self.digest.add(point);
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "ApproxPercentileAccumulator::merge: type mismatch".to_string(),
            )
        })?;
        self.shape = self.shape.or(other.shape);
        self.digest.merge(&other.digest);
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.digest.quantile(self.shape))
    }

    fn reset(&mut self) {
        self.digest = Digest::default();
    }

    fn heap_bytes(&self) -> usize {
        self.digest.heap_bytes()
    }
}

/// Per-group `approx_percentile`.
#[derive(Debug, Default)]
pub(crate) struct GroupedApproxPercentileAccumulator {
    shape: Option<Shape>,
    groups: Vec<Digest>,
    /// Sum of the digests' `heap_bytes`.
    digest_bytes: usize,
}

impl GroupedApproxPercentileAccumulator {
    fn update(&mut self, group: usize, change: impl FnOnce(&mut Digest)) {
        let digest = &mut self.groups[group];
        let before = digest.heap_bytes();
        change(digest);
        self.digest_bytes = self.digest_bytes - before + digest.heap_bytes();
    }
}

impl GroupedAccumulator for GroupedApproxPercentileAccumulator {
    fn heap_bytes(&self, groups: usize) -> usize {
        vec_bytes(&self.groups, groups) + self.digest_bytes
    }

    fn batch_heap_bytes(
        &self,
        groups: usize,
        ids: &[u32],
        _values: &ArrayRef,
    ) -> Result<usize, ExecutionError> {
        let mut rows = std::collections::HashMap::<u32, usize>::new();
        for &id in ids {
            *rows.entry(id).or_default() += 1;
        }
        let mut bytes = self.heap_bytes(groups);
        for (id, rows) in rows {
            let points = self.groups.get(id as usize).map(|digest| &digest.points);
            let held = points.map_or(0, Vec::capacity);
            let needed = (points.map_or(0, Vec::len) + rows).min(MAX_POINTS);
            if needed > held {
                let grown = needed.max(held * 2).max(4);
                bytes += (grown - held) * size_of::<Point>();
            }
        }
        Ok(bytes)
    }

    fn ensure_capacity(&mut self, n: usize) {
        if self.groups.len() < n {
            self.groups.resize_with(n, Digest::default);
        }
    }

    fn add_input(&mut self, group_ids: &[u32], values: &ArrayRef) -> Result<(), ExecutionError> {
        let input = Input::new(values)?;
        self.shape = self.shape.or(input.shape);
        for (row, &group) in group_ids.iter().enumerate() {
            if let Some(point) = input.point(row) {
                self.update(group as usize, |digest| digest.add(point));
            }
        }
        Ok(())
    }

    fn release_payloads(&mut self, groups: std::ops::Range<usize>) {
        for digest in &mut self.groups[groups] {
            self.digest_bytes -= std::mem::take(digest).heap_bytes();
        }
    }

    fn state_as_input(
        &self,
        groups: std::ops::Range<usize>,
        input_type: &DataType,
    ) -> Result<Option<(Vec<u32>, ArrayRef)>, ExecutionError> {
        let (DataType::Struct(fields), Some(shape)) = (input_type, self.shape) else {
            return Ok(None);
        };
        let (ids, points): (Vec<u32>, Vec<Point>) = groups
            .flat_map(|g| {
                let points = self.groups.get(g).map_or(&[][..], |digest| &digest.points);
                points.iter().map(move |&point| (g as u32, point))
            })
            .unzip();
        if ids.is_empty() {
            return Ok(None);
        }
        let column = |value: fn(&Point) -> f64| -> ArrayRef {
            Arc::new(Float64Array::from_iter_values(points.iter().map(value)))
        };
        let fraction: ArrayRef = Arc::new(Float64Array::from(vec![shape.fraction; ids.len()]));
        let rows = StructArray::try_new(
            fields.clone(),
            vec![column(|p| p.value), column(|p| p.weight), fraction],
            None,
        )?;
        Ok(Some((ids, Arc::new(rows))))
    }

    fn evaluate(&self, group_id: u32) -> Result<ScalarValue, ExecutionError> {
        Ok(match self.groups.get(group_id as usize) {
            Some(digest) => digest.quantile(self.shape),
            None => ScalarValue::Null,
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
                "GroupedApproxPercentileAccumulator::merge_from: type mismatch".to_string(),
            )
        })?;
        self.shape = self.shape.or(other.shape);
        for (digest, &group) in other.groups.iter().zip(group_remap) {
            if group == SKIP_GROUP {
                continue;
            }
            self.ensure_capacity(group as usize + 1);
            self.update(group as usize, |merged| merged.merge(digest));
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
    use arrow::array::{Decimal128Array, Int32Array};

    fn packed(values: ArrayRef, fraction: f64) -> ArrayRef {
        let fraction = Arc::new(Float64Array::from(vec![fraction; values.len()]));
        pack_input(values, fraction).unwrap()
    }

    fn percentile(values: ArrayRef, fraction: f64) -> ScalarValue {
        let mut acc = ApproxPercentileAccumulator::default();
        acc.update_batch(&packed(values, fraction)).unwrap();
        acc.evaluate().unwrap()
    }

    /// The row Trino 484 returns, and its result types.
    #[test]
    fn small_groups_are_exact() {
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(3),
            None,
            Some(1),
            Some(4),
            Some(2),
        ]));
        for (fraction, expected) in [(0.0, 1), (0.25, 2), (0.3, 2), (0.5, 3), (0.75, 4), (1.0, 4)] {
            let got = percentile(ints.clone(), fraction);
            assert_eq!(got, ScalarValue::Int64(expected), "{fraction}");
        }
        let doubles: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5]));
        assert_eq!(percentile(doubles, 0.5), ScalarValue::Float64(2.5));
        let decimals = Decimal128Array::from(vec![150, 250])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(
            percentile(Arc::new(decimals), 0.0),
            ScalarValue::Float32(1.5)
        );
        let nulls: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));
        assert_eq!(percentile(nulls, 0.5), ScalarValue::Null);
    }

    #[test]
    fn values_must_be_finite() {
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::INFINITY]));
        let error = pack_input(values.clone(), values).unwrap_err().to_string();
        assert!(error.contains("value must be finite"), "{error}");
    }

    /// 2^53 + 1 would come back as 2^53.
    #[test]
    fn integers_must_fit_a_double() {
        let pack = |v: i64| {
            let value: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![Some(v), None]));
            pack_input(value, Arc::new(Float64Array::from(vec![0.5; 2])))
        };
        for v in [(1 << 53) + 1, -(1 << 53) - 1, i64::MAX - 1] {
            let error = pack(v).unwrap_err().to_string();
            assert!(error.contains("no exact double"), "{v}: {error}");
        }
        for v in [1 << 53, (1 << 53) + 2, 1 << 62, i64::MAX, i64::MIN] {
            let mut acc = ApproxPercentileAccumulator::default();
            acc.update_batch(&pack(v).unwrap()).unwrap();
            assert_eq!(acc.evaluate().unwrap(), ScalarValue::Int64(v));
        }
    }

    /// Large groups stay bounded and close to the exact rank, whatever the
    /// order of the input and however it was divided.
    #[test]
    fn large_groups_are_bounded_and_close() {
        const N: usize = 1_000_000;
        // `i * step mod N` visits every value once.
        for step in [1, N - 1, 386_171] {
            let mut parts: Vec<Digest> = vec![Digest::default(); 3];
            for i in 0..N {
                parts[i % 3].add(Point {
                    value: (i * step % N) as f64,
                    weight: 1.0,
                });
            }
            let mut digest = Digest::default();
            for part in &parts {
                digest.merge(part);
            }
            assert!(digest.points.len() <= MAX_POINTS);
            assert!(digest.points.capacity() <= MAX_POINTS);
            digest.merge_neighbours();
            assert!(digest.points.len() <= 2 * MERGED_POINTS as usize + 50);
            for fraction in [0.0, 0.001, 0.01, 0.25, 0.5, 0.9, 0.99, 0.999, 1.0] {
                let got = digest.quantile(Some(Shape {
                    output: Output::Double,
                    fraction,
                }));
                let ScalarValue::Float64(got) = got else {
                    panic!("{got:?}")
                };
                let exact = (fraction * N as f64).min((N - 1) as f64);
                let error = (got - exact).abs() / N as f64;
                assert!(error < 0.002, "step {step}, {fraction}: {got}");
            }
        }
    }

    #[test]
    fn state_as_rows_rebuilds_the_state() {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..20_000));
        let input = packed(values, 0.5);
        let ids: Vec<u32> = (0..20_000).map(|i| i % 2).collect();
        let mut acc = GroupedApproxPercentileAccumulator::default();
        acc.ensure_capacity(3);
        acc.add_input(&ids, &input).unwrap();
        let before: Vec<_> = (0..3).map(|g| acc.evaluate(g).unwrap()).collect();
        let (ids, rows) = acc
            .state_as_input(0..3, input.data_type())
            .unwrap()
            .unwrap();
        acc.release_payloads(0..3);
        assert_eq!(acc.digest_bytes, 0);
        acc.add_input(&ids, &rows).unwrap();
        let after: Vec<_> = (0..3).map(|g| acc.evaluate(g).unwrap()).collect();
        assert_eq!(after, before);
    }
}
