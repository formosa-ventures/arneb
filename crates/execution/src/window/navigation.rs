//! The window functions that read other rows of the partition: LAG, LEAD,
//! FIRST_VALUE, LAST_VALUE and NTH_VALUE, and those that need its row count:
//! NTILE, PERCENT_RANK and CUME_DIST. The in-memory path and the pass over a spilled partition share this code.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::types::ScalarValue;
use arneb_planner::{PlanExpr, WindowFunctionDef};
use arneb_sql_parser::ast::WindowFrame;
use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch,
    RecordBatchOptions, UInt32Array,
};
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType as ArrowDataType, Int64Type, Schema};

use crate::aggregate::Accumulator;
use crate::expression;
use crate::operator::extract_scalar;

/// `array` as `data_type`; a value that does not convert is an error.
pub(super) fn cast_strict(
    array: &ArrayRef,
    data_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    if array.data_type() == data_type {
        return Ok(array.clone());
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    Ok(arrow::compute::cast_with_options(
        array, data_type, &options,
    )?)
}

/// The rows of `array` that hold a value.
fn non_null_rows(array: &ArrayRef) -> Vec<u32> {
    let nulls = array.logical_nulls();
    let is_valid = |&row: &u32| nulls.as_ref().is_none_or(|n| n.is_valid(row as usize));
    (0..array.len() as u32).filter(is_valid).collect()
}

/// FIRST_VALUE or LAST_VALUE over the rows seen so far.
pub(super) struct FrameEdgeAccumulator {
    last: bool,
    ignore_nulls: bool,
    value: Option<ScalarValue>,
}

impl FrameEdgeAccumulator {
    pub(super) fn new(last: bool, ignore_nulls: bool) -> Self {
        Self {
            last,
            ignore_nulls,
            value: None,
        }
    }
}

impl Accumulator for FrameEdgeAccumulator {
    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        if !self.last && self.value.is_some() {
            return Ok(());
        }
        let nulls = self.ignore_nulls.then(|| values.logical_nulls()).flatten();
        let mut rows = 0..values.len();
        let is_value = |&row: &usize| nulls.as_ref().is_none_or(|n| n.is_valid(row));
        let row = if self.last {
            rows.rfind(is_value)
        } else {
            rows.find(is_value)
        };
        if let Some(row) = row {
            self.value = Some(extract_scalar(values, row)?);
        }
        Ok(())
    }

    /// `other` has seen the rows after these.
    fn merge(&mut self, other: &dyn Accumulator) -> Result<(), ExecutionError> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "FrameEdgeAccumulator::merge: type mismatch".to_string(),
            )
        })?;
        if other.value.is_some() && (self.last || self.value.is_none()) {
            self.value = other.value.clone();
        }
        Ok(())
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.value.clone().unwrap_or(ScalarValue::Null))
    }

    fn reset(&mut self) {
        self.value = None;
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// PERCENT_RANK of a row of rank `rank` in a partition of `rows` rows.
pub(super) fn percent_rank(rank: i64, rows: i64) -> f64 {
    if rows == 1 {
        return 0.0;
    }
    (rank - 1) as f64 / (rows - 1) as f64
}

/// CUME_DIST of a row when its last peer is the `through`th row of `rows`.
pub(super) fn cume_dist(through: i64, rows: i64) -> f64 {
    through as f64 / rows as f64
}

fn check_position(position: i64) -> Result<u64, ExecutionError> {
    u64::try_from(position)
        .ok()
        .filter(|&position| position > 0)
        .ok_or_else(|| {
            invalid_argument(format!(
                "the position of NTH_VALUE must be at least 1, not {position}"
            ))
        })
}

/// The position of an NTH_VALUE if it is the same for every row.
pub(super) fn constant_position(
    func: &WindowFunctionDef,
) -> Option<Result<Option<i64>, ExecutionError>> {
    let position = func.args.get(1)?;
    let mut value = position;
    while let PlanExpr::Cast { expr, .. } = value {
        value = expr;
    }
    if !matches!(value, PlanExpr::Literal { .. }) {
        return None;
    }
    let evaluate = || {
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        let schema = Arc::new(Schema::empty());
        let row = RecordBatch::try_new_with_options(schema, vec![], &options)?;
        let position = expression::evaluate(position, &row, None)?;
        let position = cast_strict(&position, &ArrowDataType::Int64)?;
        let position = position.as_primitive::<Int64Type>();
        Ok(position.iter().next().flatten())
    };
    Some(evaluate())
}

/// NTH_VALUE at a constant position over the rows seen so far.
pub(super) struct NthValueAccumulator {
    position: Option<i64>,
    ignore_nulls: bool,
    /// Values passed, without the NULL ones under IGNORE NULLS.
    passed: u64,
    value: Option<ScalarValue>,
}

impl NthValueAccumulator {
    pub(super) fn new(position: Option<i64>, ignore_nulls: bool) -> Self {
        Self {
            position,
            ignore_nulls,
            passed: 0,
            value: None,
        }
    }
}

impl Accumulator for NthValueAccumulator {
    fn update_batch(&mut self, values: &ArrayRef) -> Result<(), ExecutionError> {
        let Some(position) = self.position.filter(|_| !values.is_empty()) else {
            return Ok(());
        };
        // As in Trino, a wrong position is an error only for a frame that
        // has rows.
        let position = check_position(position)?;
        if self.value.is_some() {
            return Ok(());
        }
        let ahead = usize::try_from(position - 1 - self.passed).unwrap_or(usize::MAX);
        let (row, passed) = if self.ignore_nulls {
            let kept = non_null_rows(values);
            (kept.get(ahead).map(|&row| row as usize), kept.len())
        } else {
            (Some(ahead).filter(|&row| row < values.len()), values.len())
        };
        self.passed += passed as u64;
        self.value = row.map(|row| extract_scalar(values, row)).transpose()?;
        Ok(())
    }

    /// Used only for frames that start with the partition, which add rows
    /// and never merge.
    fn merge(&mut self, _other: &dyn Accumulator) -> Result<(), ExecutionError> {
        Err(ExecutionError::InvalidOperation(
            "NthValueAccumulator::merge is not supported".to_string(),
        ))
    }

    fn evaluate(&self) -> Result<ScalarValue, ExecutionError> {
        Ok(self.value.clone().unwrap_or(ScalarValue::Null))
    }

    fn reset(&mut self) {
        self.passed = 0;
        self.value = None;
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// The NTH_VALUE column of `batch`, which holds whole partitions, those at
/// `partitions`. `values` is the function's argument over the batch, and
/// `changed` the rows that are no peers of the one before, if its frame ends
/// with the peers of the current row. `frames` are the rows of each row's
/// frame if that is one of [`super::frames`].
pub(super) fn nth_value_column(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    values: &ArrayRef,
    partitions: impl Iterator<Item = (usize, usize)>,
    changed: &[bool],
    frames: &[Range<usize>],
) -> Result<ArrayRef, ExecutionError> {
    let positions = expression::evaluate(&func.args[1], batch, None)?;
    let positions = cast_strict(&positions, &ArrowDataType::Int64)?;
    let positions = positions.as_primitive::<Int64Type>();
    let kept = func.ignore_nulls.then(|| non_null_rows(values));
    let nth = |row: usize, frame: Range<usize>| -> Result<Option<u32>, ExecutionError> {
        if frame.is_empty() || positions.is_null(row) {
            return Ok(None);
        }
        let ahead = check_position(positions.value(row))? - 1;
        let ahead = usize::try_from(ahead).unwrap_or(usize::MAX);
        let found = match &kept {
            Some(kept) => {
                let first = kept.partition_point(|&row| (row as usize) < frame.start);
                let found = first.checked_add(ahead).and_then(|i| kept.get(i));
                found.map(|&row| row as usize)
            }
            None => frame.start.checked_add(ahead),
        };
        Ok(found.filter(|&row| row < frame.end).map(|row| row as u32))
    };
    let mut rows = Vec::with_capacity(batch.num_rows());
    for (start, end) in partitions {
        let mut peer_end = start;
        #[allow(clippy::needless_range_loop)] // `frames` is empty for the other frames
        for row in start..end {
            let frame = match func.frame {
                WindowFrame::Rows => start..row + 1,
                WindowFrame::Range if !changed.is_empty() => {
                    if row == peer_end {
                        peer_end = (row + 1..end).find(|&i| changed[i]).unwrap_or(end);
                    }
                    start..peer_end
                }
                WindowFrame::Range | WindowFrame::Partition => start..end,
                WindowFrame::RowsBetween { .. }
                | WindowFrame::GroupsBetween { .. }
                | WindowFrame::RangeBetween { .. } => frames[row].clone(),
            };
            rows.push(nth(row, frame)?);
        }
    }
    Ok(arrow::compute::take(
        values,
        &UInt32Array::from(rows),
        None,
    )?)
}

/// A row's place in its partition, for NTILE.
pub(super) struct NtileRow {
    /// Counted from 0.
    pub(super) position: u64,
    pub(super) partition_rows: u64,
}

/// The bucket count of an NTILE for each row of `batch`.
pub(super) fn ntile_buckets(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
) -> Result<ArrayRef, ExecutionError> {
    let buckets = expression::evaluate(&func.args[0], batch, None)?;
    cast_strict(&buckets, &ArrowDataType::Int64)
}

/// NTILE of each row: the partition cut into `buckets` runs whose sizes
/// differ by at most one, the larger ones first.
pub(super) fn ntile_column(
    buckets: &ArrayRef,
    rows: &[NtileRow],
) -> Result<ArrayRef, ExecutionError> {
    let buckets = buckets.as_primitive::<Int64Type>();
    let column = buckets
        .iter()
        .zip(rows)
        .map(|(buckets, row)| {
            let Some(buckets) = buckets else {
                return Ok(None);
            };
            if buckets <= 0 {
                return Err(invalid_argument(
                    "the bucket count of NTILE must be greater than 0".to_string(),
                ));
            }
            let buckets = buckets as u64;
            let size = row.partition_rows / buckets;
            let larger = row.partition_rows % buckets;
            // With fewer rows than buckets `size` is 0 and every row is in a
            // larger bucket.
            let bucket = if row.position < (size + 1) * larger {
                row.position / (size + 1)
            } else {
                (row.position - larger) / size
            };
            Ok(Some(bucket as i64 + 1))
        })
        .collect::<Result<Int64Array, ExecutionError>>()?;
    Ok(Arc::new(column))
}

/// Whether every row of a LAG or LEAD has the same offset.
pub(super) fn has_one_offset(func: &WindowFunctionDef) -> bool {
    let mut constant = true;
    if let Some(offset) = func.args.get(1) {
        arneb_planner::cost::visit_columns(offset, &mut |_, _| constant = false);
    }
    constant
}

/// The offset of a LAG or LEAD that [`has_one_offset`], 1 if it has none.
pub(super) fn lag_offset(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
) -> Result<usize, ExecutionError> {
    Ok(lag_offsets(func, &batch.slice(0, 1))?[0])
}

/// The offset of a LAG or LEAD for each row of `batch`.
pub(super) fn lag_offsets(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
) -> Result<Vec<usize>, ExecutionError> {
    let Some(offset) = func.args.get(1) else {
        return Ok(vec![1; batch.num_rows()]);
    };
    let offsets = expression::evaluate(offset, batch, None)?;
    let offsets = cast_strict(&offsets, &ArrowDataType::Int64)?;
    if offsets.null_count() > 0 {
        return Err(invalid_argument(format!(
            "the offset of {} must not be NULL",
            func.name
        )));
    }
    let offsets = offsets.as_primitive::<Int64Type>().values().iter();
    let offsets = offsets.map(|&offset| {
        usize::try_from(offset).map_err(|_| {
            invalid_argument(format!(
                "the offset of {} must be at least 0, not {offset}",
                func.name
            ))
        })
    });
    offsets.collect()
}

fn invalid_argument(message: String) -> ExecutionError {
    ExecutionError::Data {
        kind: DataErrorKind::InvalidFunctionArgument,
        message,
    }
}

struct ValueChunk {
    values: ArrayRef,
    /// The row and the partition number of each value.
    rows: Vec<u64>,
    partitions: Vec<u64>,
}

/// Consecutive values of a LAG or LEAD argument in row order, without the
/// NULL ones under IGNORE NULLS.
#[derive(Default)]
pub(super) struct ValueQueue {
    /// None is empty.
    chunks: VecDeque<ValueChunk>,
}

impl ValueQueue {
    /// Adds the values of the rows from `first_row` on.
    pub(super) fn push(
        &mut self,
        values: &ArrayRef,
        first_row: u64,
        partitions: &[u64],
        ignore_nulls: bool,
    ) -> Result<(), ExecutionError> {
        let chunk = if ignore_nulls {
            let kept = non_null_rows(values);
            ValueChunk {
                rows: kept.iter().map(|&i| first_row + u64::from(i)).collect(),
                partitions: kept.iter().map(|&i| partitions[i as usize]).collect(),
                values: arrow::compute::take(values, &UInt32Array::from(kept), None)?,
            }
        } else {
            ValueChunk {
                rows: (first_row..first_row + values.len() as u64).collect(),
                partitions: partitions.to_vec(),
                values: values.clone(),
            }
        };
        if !chunk.rows.is_empty() {
            self.chunks.push_back(chunk);
        }
        Ok(())
    }

    /// [`Self::push`] with a copy of `values`, so the queue does not keep
    /// the batch they came from.
    pub(super) fn push_copy(
        &mut self,
        values: &ArrayRef,
        first_row: u64,
        partitions: &[u64],
        ignore_nulls: bool,
    ) -> Result<(), ExecutionError> {
        let all = UInt32Array::from_iter_values(0..values.len() as u32);
        let values = arrow::compute::take(values, &all, None)?;
        self.push(&values, first_row, partitions, ignore_nulls)
    }

    fn len(&self) -> usize {
        self.chunks.iter().map(|c| c.rows.len()).sum()
    }

    /// How many values come after `row`.
    pub(super) fn values_after(&self, row: u64) -> usize {
        let after = |c: &ValueChunk| c.rows.len() - c.rows.partition_point(|&r| r <= row);
        self.chunks.iter().map(after).sum()
    }

    /// Drops the chunks that the last `count` values do not need.
    pub(super) fn keep_last(&mut self, count: usize) {
        let mut len = self.len();
        while let Some(front) = self.chunks.front() {
            len -= front.rows.len();
            if len < count {
                break;
            }
            self.chunks.pop_front();
        }
    }

    /// Drops the chunks without a value after `row`.
    pub(super) fn drop_through(&mut self, row: u64) {
        while self
            .chunks
            .front()
            .is_some_and(|c| c.rows.last().is_some_and(|&last| last <= row))
        {
            self.chunks.pop_front();
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.chunks
            .iter()
            .map(|c| {
                c.values.get_array_memory_size()
                    + (c.rows.capacity() + c.partitions.capacity()) * std::mem::size_of::<u64>()
            })
            .sum()
    }

    /// Where each row finds its value, as `interleave` takes it: the chunk,
    /// counted from 1, and the place in it. `None` if it is outside of the
    /// row's partition, or the row itself (offset 0). `partitions` has the partition number of each row
    /// from `first_row` on.
    fn locate(
        &self,
        lead: bool,
        offsets: impl Fn(usize) -> usize,
        first_row: u64,
        partitions: &[u64],
    ) -> Vec<Option<(usize, usize)>> {
        let mut starts = Vec::with_capacity(self.chunks.len());
        let mut len = 0;
        for chunk in &self.chunks {
            starts.push(len);
            len += chunk.rows.len();
        }
        let place = |index: usize| {
            let chunk = starts.partition_point(|&start| start <= index) - 1;
            (chunk, index - starts[chunk])
        };
        // The number of values before the current row (LAG), or up to and
        // with it (LEAD).
        let mut passed = 0usize;
        let mut rows = self.chunks.iter().flat_map(|c| &c.rows).peekable();
        partitions
            .iter()
            .zip(first_row..)
            .enumerate()
            .map(|(i, (&partition, row))| {
                while rows
                    .next_if(|&&r| if lead { r <= row } else { r < row })
                    .is_some()
                {
                    passed += 1;
                }
                let offset = offsets(i);
                if offset == 0 {
                    return None;
                }
                let index = if lead {
                    passed.checked_add(offset - 1)
                } else {
                    passed.checked_sub(offset)
                };
                let (chunk, i) = place(index.filter(|&index| index < len)?);
                (self.chunks[chunk].partitions[i] == partition).then_some((chunk + 1, i))
            })
            .collect()
    }
}

/// The LAG or LEAD column of `batch`, whose first row is `first_row`.
/// `values` is the function's argument over the batch; `queue` has the
/// values around it, as far as the offsets reach.
#[allow(clippy::too_many_arguments)]
pub(super) fn lag_or_lead(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    output_type: &ArrowDataType,
    values: &ArrayRef,
    queue: &ValueQueue,
    first_row: u64,
    partitions: &[u64],
    offsets: impl Fn(usize) -> usize,
) -> Result<ArrayRef, ExecutionError> {
    let lead = func.name.eq_ignore_ascii_case("LEAD");
    let mut places = queue.locate(lead, &offsets, first_row, partitions);
    for (row, place) in places.iter_mut().enumerate() {
        if offsets(row) == 0 {
            *place = Some((queue.chunks.len() + 1, row));
        }
    }
    let null = new_null_array(output_type, 1);
    let sources: Vec<&dyn Array> = std::iter::once(null.as_ref())
        .chain(queue.chunks.iter().map(|c| c.values.as_ref()))
        .chain(std::iter::once(values.as_ref()))
        .collect();
    let indices: Vec<(usize, usize)> = places.iter().map(|p| p.unwrap_or((0, 0))).collect();
    let column = arrow::compute::interleave(&sources, &indices)?;
    let Some(default) = func.args.get(2) else {
        return Ok(column);
    };
    let default = cast_strict(&expression::evaluate(default, batch, None)?, output_type)?;
    let found: BooleanArray = places.iter().map(|p| Some(p.is_some())).collect();
    Ok(arrow::compute::kernels::zip::zip(
        &found, &column, &default,
    )?)
}
