//! Aggregates over a frame that does not start at the start of the
//! partition or ends elsewhere than at the current row or its peers, such as
//! `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`. The in-memory path and the pass
//! over a spilled partition share this code.

use std::collections::VecDeque;
use std::ops::Range;

use arneb_common::error::ExecutionError;
use arneb_common::types::ScalarValue;
use arneb_planner::WindowFunctionDef;
use arneb_sql_parser::ast::{RangeBound, WindowFrame};
use arrow::array::{Array, ArrayRef};
use arrow::datatypes::DataType as ArrowDataType;

use super::{aggregate_argument, number_partitions, read_marked, window_accumulator, Boundaries};
use crate::aggregate::Accumulator;
use crate::operator::record_batch_bytes;
use crate::spill::SpillReader;

/// A frame of up to this many rows is added up row by row for each row, in
/// order, as Trino does: the sum of doubles depends on the order. A longer
/// one is added up in parts.
const ROW_BY_ROW: i64 = 64;

/// About what one held accumulator takes.
const ACCUMULATOR_BYTES: usize = 160;

type BoxedAccumulator = Box<dyn Accumulator>;

/// The aggregate of a frame that moves down a partition. Rows are numbered
/// from anywhere; both ends of the frame only move forward.
///
/// Accumulators cannot take a row back out, so the frame is kept as two
/// parts. `back` has the newest rows, one accumulator each, and their total.
/// When the oldest row must go and `front` is empty, the rows of `back` move
/// there, each merged with the ones after it: the last element of `front` is
/// the total of all of `front`, and the one below it the total without the
/// oldest row. Each row moves once, so a frame costs the same however long
/// it is.
pub(super) struct SlidingFrame {
    func: WindowFunctionDef,
    /// The ends of the frame, counted from the current row. `None`: the
    /// start of the partition.
    start: Option<i64>,
    end: i64,
    row_by_row: bool,
    front: Vec<BoxedAccumulator>,
    back: VecDeque<BoxedAccumulator>,
    /// With `start: None`, the whole frame.
    back_total: BoxedAccumulator,
    scratch: BoxedAccumulator,
    /// The oldest row held, and the row that [`Self::push`] adds next.
    first: i64,
    next: i64,
}

impl SlidingFrame {
    pub(super) fn new(
        func: &WindowFunctionDef,
        start: Option<i64>,
        end: i64,
    ) -> Result<Self, ExecutionError> {
        Ok(Self {
            start,
            end,
            row_by_row: start.is_some_and(|start| end.saturating_sub(start) < ROW_BY_ROW),
            front: Vec::new(),
            back: VecDeque::new(),
            back_total: window_accumulator(func)?,
            scratch: window_accumulator(func)?,
            first: 0,
            next: 0,
            func: func.clone(),
        })
    }

    /// Starts a partition whose first row is `row`.
    pub(super) fn start_partition(&mut self, row: i64) {
        self.front.clear();
        self.back.clear();
        self.back_total.reset();
        self.first = row;
        self.next = row;
    }

    /// Whether the frame of `row` reaches the row that comes next.
    pub(super) fn wants_next(&self, row: i64) -> bool {
        self.next <= row.saturating_add(self.end)
    }

    /// Adds the next row, the only one of `value`.
    pub(super) fn push(&mut self, value: &ArrayRef) -> Result<(), ExecutionError> {
        self.next += 1;
        if self.start.is_none() {
            return self.back_total.update_batch(value);
        }
        let mut one = window_accumulator(&self.func)?;
        one.update_batch(value)?;
        if !self.row_by_row {
            self.back_total.merge(one.as_ref())?;
        }
        self.back.push_back(one);
        Ok(())
    }

    fn pop(&mut self) -> Result<(), ExecutionError> {
        self.first += 1;
        if self.row_by_row {
            self.back.pop_front();
            return Ok(());
        }
        if self.front.is_empty() {
            while let Some(mut one) = self.back.pop_back() {
                if let Some(newer) = self.front.last() {
                    one.merge(newer.as_ref())?;
                }
                self.front.push(one);
            }
            self.back_total.reset();
        }
        self.front.pop();
        Ok(())
    }

    /// The aggregate for `row`, once the rows its frame reaches are added.
    pub(super) fn evaluate(&mut self, row: i64) -> Result<ScalarValue, ExecutionError> {
        let start = self.start.map(|start| row.saturating_add(start));
        self.evaluate_from(start)
    }

    /// The aggregate of the rows from `start` on that are added, or of all
    /// of them if the frame starts with the partition.
    fn evaluate_from(&mut self, start: Option<i64>) -> Result<ScalarValue, ExecutionError> {
        let Some(start) = start else {
            return self.back_total.evaluate();
        };
        while self.first < start.min(self.next) {
            self.pop()?;
        }
        self.scratch.reset();
        if self.row_by_row {
            for one in &self.back {
                self.scratch.merge(one.as_ref())?;
            }
        } else {
            if let Some(front) = self.front.last() {
                self.scratch.merge(front.as_ref())?;
            }
            self.scratch.merge(self.back_total.as_ref())?;
        }
        self.scratch.evaluate()
    }

    fn bytes(&self) -> usize {
        (self.front.capacity() + self.back.capacity()) * ACCUMULATOR_BYTES
    }
}

/// Bytes a [`SlidingFrame`] holds at most over partitions of `rows` rows.
pub(super) fn frame_bytes(frame: WindowFrame, rows: usize) -> usize {
    let width = match frame {
        WindowFrame::RowsBetween {
            start: Some(start),
            end: Some(end),
        } => end.saturating_sub(start).saturating_add(1).max(0),
        WindowFrame::GroupsBetween {
            start: Some(_),
            end: Some(_),
        } => i64::MAX,
        WindowFrame::RangeBetween { start, end }
            if start != RangeBound::Unbounded && end != RangeBound::Unbounded =>
        {
            i64::MAX
        }
        _ => 0,
    };
    // A vector may have room for twice its length.
    rows.min(usize::try_from(width).unwrap_or(usize::MAX))
        .saturating_mul(2 * ACCUMULATOR_BYTES)
}

/// Whether `frame` starts with the partition, and whether it ends with it.
pub(super) fn unbounded(frame: WindowFrame) -> (bool, bool) {
    match frame {
        WindowFrame::RowsBetween { start, end } | WindowFrame::GroupsBetween { start, end } => {
            (start.is_none(), end.is_none())
        }
        WindowFrame::RangeBetween { start, end } => {
            (start == RangeBound::Unbounded, end == RangeBound::Unbounded)
        }
        WindowFrame::Range | WindowFrame::Rows => (true, false),
        WindowFrame::Partition => (true, true),
    }
}

/// The aggregate of each row of the partition at `partition` of `values`,
/// whose rows have the frames `frames`.
pub(super) fn partition_values(
    func: &WindowFunctionDef,
    values: &ArrayRef,
    partition: Range<usize>,
    frames: &[Range<usize>],
    out: &mut Vec<ScalarValue>,
) -> Result<(), ExecutionError> {
    let (from_start, to_end) = unbounded(func.frame);
    if to_end {
        return tail_values(func, values, partition, frames, out);
    }
    let longest = frames.iter().map(Range::len).max().unwrap_or(0);
    let mut sliding = SlidingFrame::new(func, (!from_start).then_some(0), 0)?;
    sliding.row_by_row = !from_start && longest as i64 <= ROW_BY_ROW;
    sliding.start_partition(partition.start as i64);
    let mut pushed = partition.start;
    let mut last: Option<(&Range<usize>, ScalarValue)> = None;
    for frame in frames {
        // Peers have the same frame.
        if let Some((_, value)) = last.as_ref().filter(|(before, _)| *before == frame) {
            out.push(value.clone());
            continue;
        }
        while pushed < frame.end {
            sliding.push(&values.slice(pushed, 1))?;
            pushed += 1;
        }
        let value = sliding.evaluate_from((!from_start).then_some(frame.start as i64))?;
        out.push(value.clone());
        last = Some((frame, value));
    }
    Ok(())
}

/// [`partition_values`] of frames that end with the partition: totals from
/// each row to the end, built from the end.
fn tail_values(
    func: &WindowFunctionDef,
    values: &ArrayRef,
    partition: Range<usize>,
    frames: &[Range<usize>],
    out: &mut Vec<ScalarValue>,
) -> Result<(), ExecutionError> {
    let (rows, end) = (partition.len(), partition.end);
    let mut tail = window_accumulator(func)?;
    let mut totals = Vec::with_capacity(rows + 1);
    totals.push(tail.evaluate()?);
    for row in partition.rev() {
        let mut one = window_accumulator(func)?;
        one.update_batch(&values.slice(row, 1))?;
        one.merge(tail.as_ref())?;
        tail = one;
        totals.push(tail.evaluate()?);
    }
    out.extend(frames.iter().map(|frame| totals[end - frame.start].clone()));
    Ok(())
}

/// A [`SlidingFrame`] over a spilled run: a reader over the same file that
/// feeds it, as far ahead of the emitting one (or behind it) as the frame
/// ends.
pub(super) struct FrameCursor {
    reader: SpillReader,
    output_type: ArrowDataType,
    bounds: Boundaries,
    frame: SlidingFrame,
    batch: Option<FrameBatch>,
    /// The number of the partition of the last row read, plus 1.
    partitions: u64,
    /// The partition of the frame.
    partition: Option<u64>,
}

struct FrameBatch {
    values: ArrayRef,
    partitions: Vec<u64>,
    pos: usize,
    bytes: usize,
}

impl FrameCursor {
    pub(super) fn new(
        reader: SpillReader,
        func: &WindowFunctionDef,
        output_type: &ArrowDataType,
        start: Option<i64>,
        end: i64,
    ) -> Result<Self, ExecutionError> {
        // Only partitions matter here, not the peers of a row.
        let func = WindowFunctionDef {
            order_by: vec![],
            ..func.clone()
        };
        Ok(Self {
            reader,
            output_type: output_type.clone(),
            bounds: Boundaries::default(),
            frame: SlidingFrame::new(&func, start, end)?,
            batch: None,
            partitions: 0,
            partition: None,
        })
    }

    /// The partition of the next row of the file.
    fn peek(&mut self) -> Result<Option<u64>, ExecutionError> {
        loop {
            if let Some(batch) = &self.batch {
                if let Some(partition) = batch.partitions.get(batch.pos) {
                    return Ok(Some(*partition));
                }
            }
            self.batch = None;
            let func = &self.frame.func;
            let Some(marked) = read_marked(&mut self.reader, func, &mut self.bounds)? else {
                return Ok(None);
            };
            let values = aggregate_argument(func, &marked.batch, &self.output_type)?;
            self.batch = Some(FrameBatch {
                bytes: record_batch_bytes(&marked.batch) + values.get_array_memory_size(),
                values,
                partitions: number_partitions(&marked.partition_start, &mut self.partitions),
                pos: 0,
            });
        }
    }

    /// The next row's value; [`Self::peek`] has found one.
    fn take(&mut self) -> ArrayRef {
        let batch = self.batch.as_mut().expect("a row to take");
        let value = batch.values.slice(batch.pos, 1);
        batch.pos += 1;
        value
    }

    /// The aggregate for `row`, in partition number `partition`. Rows are
    /// asked for in order.
    pub(super) fn value(
        &mut self,
        row: u64,
        partition: u64,
    ) -> Result<ScalarValue, ExecutionError> {
        if self.partition != Some(partition) {
            // The rest of the last partition, which its frames did not reach.
            while self.peek()?.is_some_and(|next| next < partition) {
                self.take();
            }
            self.partition = Some(partition);
            self.frame.start_partition(row as i64);
        }
        while self.frame.wants_next(row as i64) && self.peek()? == Some(partition) {
            let value = self.take();
            self.frame.push(&value)?;
        }
        self.frame.evaluate(row as i64)
    }

    pub(super) fn bytes(&self) -> usize {
        self.frame.bytes() + self.batch.as_ref().map_or(0, |b| b.bytes)
    }
}
