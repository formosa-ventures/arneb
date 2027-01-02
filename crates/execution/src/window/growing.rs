//! Aggregates whose state grows with the frame: `DISTINCT` ones,
//! `array_agg`, `approx_distinct` and `approx_percentile`. Merging two such
//! states costs as much as reading the rows again, so a frame is read anew
//! unless it contains the one before it. What they hold is reserved as it
//! grows.

use std::ops::Range;

use arneb_common::error::ExecutionError;
use arneb_common::types::ScalarValue;
use arneb_planner::WindowFunctionDef;
use arneb_sql_parser::ast::WindowFrame;
use arrow::array::{new_empty_array, ArrayRef, UInt32Array};
use arrow::datatypes::DataType as ArrowDataType;

use super::{sliding, typed_values, window_accumulator};
use crate::aggregate::scalar_heap_bytes;

/// Reserves this many bytes more.
pub(super) type Grow<'a> = dyn FnMut(usize) -> Result<(), ExecutionError> + 'a;

/// Reservations smaller than this are put together.
const RESERVE_STEP: usize = 64 * 1024;

pub(super) fn is_growing(func: &WindowFunctionDef) -> bool {
    func.distinct
        || matches!(
            func.name.to_ascii_uppercase().as_str(),
            "ARRAY_AGG" | "APPROX_DISTINCT" | "APPROX_PERCENTILE"
        )
}

struct Meter<'a, 'b> {
    grow: &'a mut Grow<'b>,
    pending: usize,
}

impl Meter<'_, '_> {
    fn add(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        self.pending = self.pending.saturating_add(bytes);
        if self.pending >= RESERVE_STEP {
            (self.grow)(std::mem::take(&mut self.pending))?;
        }
        Ok(())
    }
}

/// The frame of each row of `partition`. `changed` marks the first row of
/// each peer group, and is empty without ORDER BY.
fn default_frames(
    frame: WindowFrame,
    partition: Range<usize>,
    changed: &[bool],
) -> Vec<Range<usize>> {
    let (start, end) = (partition.start, partition.end);
    let mut frames = Vec::with_capacity(partition.len());
    let mut peer_end = start;
    for row in partition {
        if row == peer_end {
            peer_end = match frame {
                WindowFrame::Rows => row + 1,
                WindowFrame::Range if !changed.is_empty() => {
                    (row + 1..end).find(|&i| changed[i]).unwrap_or(end)
                }
                _ => end,
            };
        }
        frames.push(start..peer_end);
    }
    frames
}

/// The column of `func`, one that [`is_growing`], over `values`. `frames` has
/// the rows' frames if they are not the default ones.
pub(super) fn column(
    func: &WindowFunctionDef,
    values: &ArrayRef,
    partitions: impl Iterator<Item = (usize, usize)>,
    frames: &[Range<usize>],
    changed: &[bool],
    output_type: &ArrowDataType,
    grow: &mut Grow<'_>,
) -> Result<ArrayRef, ExecutionError> {
    let mut meter = Meter { grow, pending: 0 };
    let in_order = func.name.eq_ignore_ascii_case("ARRAY_AGG");
    // From the last row on, each frame that ends with the partition contains
    // the one before it.
    let backwards = sliding::unbounded(func.frame).1 && !in_order;
    let mut acc = window_accumulator(func)?;
    let mut held = 0;
    let mut groups: Vec<ScalarValue> = Vec::new();
    let mut row_group = vec![0u32; values.len()];
    let mut elements = 0usize;
    for (from, to) in partitions {
        let own;
        let frames = if frames.is_empty() {
            own = default_frames(func.frame, from..to, changed);
            &own
        } else {
            &frames[from..to]
        };
        acc.reset();
        // The rows `acc` has read, and the group it made.
        let mut read = from..from;
        let mut group = None;
        for position in 0..frames.len() {
            let position = if backwards {
                frames.len() - 1 - position
            } else {
                position
            };
            let frame = &frames[position];
            if group.is_none() || *frame != read {
                let contains = frame.start <= read.start && read.end <= frame.end;
                if !contains || read.is_empty() || (in_order && frame.start != read.start) {
                    acc.reset();
                    read = frame.start..frame.start;
                }
                for part in [frame.start..read.start, read.end..frame.end] {
                    if !part.is_empty() {
                        acc.update_batch(&values.slice(part.start, part.len()))?;
                    }
                }
                read = frame.clone();
                let now = acc.heap_bytes();
                meter.add(now.saturating_sub(held))?;
                held = held.max(now);
                let value = acc.evaluate()?;
                meter.add(scalar_heap_bytes(&value))?;
                groups.push(value);
                group = Some(groups.len() - 1);
            }
            let group = group.expect("set above");
            let (bytes, length) = copied(&groups[group]);
            meter.add(bytes)?;
            elements += length;
            row_group[from + position] = group as u32;
        }
    }
    // Arrow's list offsets have 32 bits.
    if i32::try_from(elements).is_err() {
        return Err(ExecutionError::ResourceExhausted(format!(
            "window {}: more than {} array elements in one partition",
            func.name,
            i32::MAX
        )));
    }
    if groups.is_empty() {
        return Ok(new_empty_array(output_type));
    }
    let groups = typed_values(func, &groups, output_type)?;
    Ok(arrow::compute::take(
        &groups,
        &UInt32Array::from(row_group),
        None,
    )?)
}

/// The bytes that `value` takes in a column for one row, beside a slot of
/// fixed size, and how many array elements it has.
fn copied(value: &ScalarValue) -> (usize, usize) {
    match value {
        ScalarValue::List { values, .. } => {
            let bytes = values.iter().map(|value| 8 + copied(value).0).sum();
            (bytes, values.len())
        }
        ScalarValue::Utf8(text) => (text.len(), 0),
        ScalarValue::Binary(bytes) => (bytes.len(), 0),
        ScalarValue::Decimal128 { .. } => (8, 0),
        _ => (0, 0),
    }
}
