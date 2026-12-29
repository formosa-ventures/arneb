//! The window functions that read other rows of the partition: LAG, LEAD,
//! FIRST_VALUE and LAST_VALUE, and NTILE, which needs its row count. The
//! in-memory path and the pass over a spilled partition share this code.

use std::collections::VecDeque;
use std::sync::Arc;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::types::ScalarValue;
use arneb_planner::WindowFunctionDef;
use arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, UInt32Array,
};
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType as ArrowDataType, Int64Type};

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

/// The offset of a LAG or LEAD, 1 if it has none. The planner allows only
/// constants, so the first row of `batch` has it.
pub(super) fn lag_offset(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
) -> Result<usize, ExecutionError> {
    let Some(offset) = func.args.get(1) else {
        return Ok(1);
    };
    let offset = expression::evaluate(offset, &batch.slice(0, 1), None)?;
    let offset = cast_strict(&offset, &ArrowDataType::Int64)?;
    if offset.is_null(0) {
        return Err(invalid_argument(format!(
            "the offset of {} must not be NULL",
            func.name
        )));
    }
    let offset = offset.as_primitive::<Int64Type>().value(0);
    usize::try_from(offset).map_err(|_| {
        invalid_argument(format!(
            "the offset of {} must be at least 0, not {offset}",
            func.name
        ))
    })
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
    /// row's partition. `partitions` has the partition number of each row
    /// from `first_row` on.
    fn locate(
        &self,
        lead: bool,
        offset: usize,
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
            .map(|(&partition, row)| {
                while rows
                    .next_if(|&&r| if lead { r <= row } else { r < row })
                    .is_some()
                {
                    passed += 1;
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
/// values around it, as far as `offset` reaches.
#[allow(clippy::too_many_arguments)]
pub(super) fn lag_or_lead(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    output_type: &ArrowDataType,
    values: &ArrayRef,
    queue: &ValueQueue,
    first_row: u64,
    partitions: &[u64],
    offset: usize,
) -> Result<ArrayRef, ExecutionError> {
    if offset == 0 {
        return Ok(values.clone());
    }
    let lead = func.name.eq_ignore_ascii_case("LEAD");
    let places = queue.locate(lead, offset, first_row, partitions);
    let null = new_null_array(output_type, 1);
    let sources: Vec<&dyn Array> = std::iter::once(null.as_ref())
        .chain(queue.chunks.iter().map(|c| c.values.as_ref()))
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
