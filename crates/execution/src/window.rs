//! Window function physical operator.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::float_zero::{positive_zero_f32, positive_zero_f64};
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, ScalarValue};
use arneb_planner::{PlanExpr, WindowFunctionDef};
use arneb_sql_parser::ast::WindowFrame;
use arrow::array::{
    make_array, Array, ArrayData, ArrayRef, ArrowNativeTypeOp, Float64Array, Int64Array,
    PrimitiveArray, RecordBatch, UInt32Array,
};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType as ArrowDataType, Field, Float16Type, Float32Type, Float64Type,
    Schema, SchemaRef,
};
use arrow::row::{RowConverter, Rows, SortField};
use async_trait::async_trait;
use futures::{Stream, StreamExt};

use crate::aggregate::{create_accumulator, Accumulator};
use crate::expression;
use crate::fast_hash::FastHasher;
use crate::operator::{
    aggregate_input, materialize_dictionary_array, record_batch_bytes, scalars_to_array,
    ExecutionPlan, COALESCE_TARGET_ROWS,
};
use crate::spill::{SpillFile, SpillReader, SpillWriter};

mod frames;
mod growing;
mod navigation;
mod sliding;

use navigation::{
    constant_position, cume_dist, has_one_offset, lag_offset, lag_offsets, lag_or_lead,
    nth_value_column, ntile_buckets, ntile_column, percent_rank, FrameEdgeAccumulator,
    NthValueAccumulator, NtileRow, ValueQueue,
};
use sliding::FrameCursor;

/// Window function operator.
///
/// The input must arrive sorted by the PARTITION BY then ORDER BY keys
/// (the SQL planner places a Sort below each Window, and every function
/// of one Window shares its OVER spec); partitions and peer groups are
/// detected as runs of adjacent rows.
///
/// The operator streams by input batch: the rows of each batch that
/// finish their partitions are computed (in chunks of about
/// [`COALESCE_TARGET_ROWS`] rows, cut at partition starts) and emitted as
/// one batch, and only the partition still open at the end of a batch is
/// carried over.
/// Everything it holds is reserved in the query memory pool as
/// `WindowExec` (#513): the input it has taken over (the current batch
/// and the rows of a partition still open), their partition ids, the
/// concatenation of a partition that spans batches, each function's
/// per-chunk workspace and the window columns until they are emitted. A
/// partition that does not fit fails with `ResourceExhausted` instead
/// of growing past the cap.
///
/// A partition that does not fit (or the whole input without PARTITION
/// BY) degrades instead of failing: when a reservation fails, the rows
/// held from the start of the open partition through the end of the
/// current batch, then the rest of that partition as it streams in, are
/// written to disk, and the window columns are computed by streaming
/// over the file with bounded state ([`SpilledWindow`]): ROW_NUMBER,
/// RANK, DENSE_RANK and aggregates under `ROWS UNBOUNDED PRECEDING` in
/// one pass; aggregates under the default RANGE frame (peers of the
/// current row, or the whole partition without ORDER BY) or a frame of
/// the whole partition with a second reader that runs one group ahead,
/// and so for the row counts that NTILE, PERCENT_RANK and CUME_DIST need.
/// FIRST_VALUE and LAST_VALUE run as aggregates, and so does NTH_VALUE if
/// its position is a constant and its frame starts with the partition; any
/// other NTH_VALUE is not spilled, but fails. A frame with its ends some rows
/// from the current one has its own reader and holds the frame's rows ([`FrameCursor`]); one from
/// there to the end of the partition is not spilled, but fails, and so does a GROUPS or RANGE frame
/// other than the default and the whole partition. LAG keeps the last values it has read, LEAD reads
/// ahead by its offset. Results are identical to the
/// in-memory path: same rows, same order, same accumulation order. Only
/// a failure to spill (or to reserve one read-back batch) fails the
/// query. A single sorted input batch (an in-memory sort) is computed
/// whole when it fits.
#[derive(Debug)]
pub(crate) struct WindowExec {
    child: Arc<dyn ExecutionPlan>,
    functions: Vec<WindowFunctionDef>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl WindowExec {
    pub(crate) fn new(
        child: Arc<dyn ExecutionPlan>,
        functions: Vec<WindowFunctionDef>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            child,
            functions,
            memory_pool,
        }
    }
}

impl fmt::Display for WindowExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WindowExec")
    }
}

/// Compute a window function over a single combined batch.
///
/// `batch` holds whole window partitions only; `partition_ids` (one per
/// row, from [`partition_ids`]) marks them as runs of equal ids.
fn compute_window_function(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    partition_ids: &[u64],
    output_type: &ArrowDataType,
    grow: &mut growing::Grow<'_>,
) -> Result<ArrayRef, ExecutionError> {
    let num_rows = batch.num_rows();
    debug_assert_eq!(partition_ids.len(), num_rows);
    let name_upper = func.name.to_uppercase();

    match name_upper.as_str() {
        "ROW_NUMBER" => {
            let mut results = vec![0i64; num_rows];
            let mut prev_partition = u64::MAX;
            let mut counter = 0i64;
            for row in 0..num_rows {
                if partition_ids[row] != prev_partition {
                    counter = 0;
                    prev_partition = partition_ids[row];
                }
                counter += 1;
                results[row] = counter;
            }
            Ok(Arc::new(Int64Array::from(results)))
        }
        "RANK" => {
            let changed = order_changes(func, batch, &mut Vec::new())?;

            let mut results = vec![0i64; num_rows];
            let mut prev_partition = u64::MAX;
            let mut rank = 0i64;
            let mut counter = 0i64;

            for row in 0..num_rows {
                if partition_ids[row] != prev_partition {
                    prev_partition = partition_ids[row];
                    rank = 1;
                    counter = 1;
                } else {
                    counter += 1;
                    if changed[row] {
                        rank = counter;
                    }
                }
                results[row] = rank;
            }
            Ok(Arc::new(Int64Array::from(results)))
        }
        "DENSE_RANK" => {
            let changed = order_changes(func, batch, &mut Vec::new())?;

            let mut results = vec![0i64; num_rows];
            let mut prev_partition = u64::MAX;
            let mut rank = 0i64;

            for row in 0..num_rows {
                if partition_ids[row] != prev_partition {
                    prev_partition = partition_ids[row];
                    rank = 1;
                } else if changed[row] {
                    rank += 1;
                }
                results[row] = rank;
            }
            Ok(Arc::new(Int64Array::from(results)))
        }
        "PERCENT_RANK" | "CUME_DIST" => {
            let changed = order_changes(func, batch, &mut Vec::new())?;
            let mut results = Vec::with_capacity(num_rows);
            for (start, end) in partition_runs(partition_ids) {
                let rows = (end - start) as i64;
                let mut peer = start;
                while peer < end {
                    let peer_end = (peer + 1..end).find(|&i| changed[i]).unwrap_or(end);
                    let value = if name_upper == "CUME_DIST" {
                        cume_dist((peer_end - start) as i64, rows)
                    } else {
                        percent_rank((peer - start) as i64 + 1, rows)
                    };
                    results.extend(std::iter::repeat_n(value, peer_end - peer));
                    peer = peer_end;
                }
            }
            Ok(Arc::new(Float64Array::from(results)))
        }
        "NTH_VALUE" => {
            let values = typed_argument(func, batch, output_type)?;
            let changed = if func.frame == WindowFrame::Range && !func.order_by.is_empty() {
                order_changes(func, batch, &mut Vec::new())?
            } else {
                Vec::new()
            };
            let frames = if has_own_frames(func) {
                frames::frames(func, batch, partition_runs(partition_ids))?
            } else {
                Vec::new()
            };
            nth_value_column(
                func,
                batch,
                &values,
                partition_runs(partition_ids),
                &changed,
                &frames,
            )
        }
        "LAG" | "LEAD" => {
            let values = typed_argument(func, batch, output_type)?;
            let partitions = partition_ordinals(partition_ids);
            let mut queue = ValueQueue::default();
            queue.push(&values, 0, &partitions, func.ignore_nulls)?;
            let offsets = lag_offsets(func, batch)?;
            lag_or_lead(
                func,
                batch,
                output_type,
                &values,
                &queue,
                0,
                &partitions,
                |row| offsets[row],
            )
        }
        "NTILE" => {
            let mut rows = Vec::with_capacity(num_rows);
            for (start, end) in partition_runs(partition_ids) {
                rows.extend((0..end - start).map(|position| NtileRow {
                    position: position as u64,
                    partition_rows: (end - start) as u64,
                }));
            }
            ntile_column(&ntile_buckets(func, batch)?, &rows)
        }
        _ if is_aggregate(func) => {
            // Evaluated with the GROUP BY accumulators, so values and result
            // types match the non-window aggregates (Trino types).
            // COUNT(*) has no argument: any non-null column counts rows.
            let values = aggregate_argument(func, batch, output_type)?;
            if has_own_frames(func) {
                let frames = frames::frames(func, batch, partition_runs(partition_ids))?;
                if growing::is_growing(func) {
                    let partitions = partition_runs(partition_ids);
                    return growing::column(
                        func,
                        &values,
                        partitions,
                        &frames,
                        &[],
                        output_type,
                        grow,
                    );
                }
                let mut out = Vec::with_capacity(num_rows);
                for (from, to) in partition_runs(partition_ids) {
                    sliding::partition_values(
                        func,
                        &values,
                        from..to,
                        &frames[from..to],
                        &mut out,
                    )?;
                }
                return typed_values(func, &out, output_type);
            }
            let changed = if func.frame == WindowFrame::Range && !func.order_by.is_empty() {
                order_changes(func, batch, &mut Vec::new())?
            } else {
                Vec::new()
            };

            if growing::is_growing(func) {
                return growing::column(
                    func,
                    &values,
                    partition_runs(partition_ids),
                    &[],
                    &changed,
                    output_type,
                    grow,
                );
            }

            // One value per peer group (or per partition without ORDER BY),
            // expanded to every row with `take`.
            let mut group_values: Vec<ScalarValue> = Vec::new();
            let mut row_group: Vec<u32> = Vec::with_capacity(num_rows);
            let mut acc = window_accumulator(func)?;
            for (start, end) in partition_runs(partition_ids) {
                acc.reset();
                // ROWS advances one physical row at a time. The default and
                // explicit RANGE frames include all peers at once, and a
                // frame of the whole partition every row.
                let mut peer = start;
                while peer < end {
                    let peer_end = match func.frame {
                        WindowFrame::Rows => peer + 1,
                        WindowFrame::Range if !changed.is_empty() => {
                            (peer + 1..end).find(|&i| changed[i]).unwrap_or(end)
                        }
                        WindowFrame::Range | WindowFrame::Partition => end,
                        WindowFrame::RowsBetween { .. }
                        | WindowFrame::GroupsBetween { .. }
                        | WindowFrame::RangeBetween { .. } => unreachable!("returned above"),
                    };
                    acc.update_batch(&values.slice(peer, peer_end - peer))?;
                    let group = u32::try_from(group_values.len()).map_err(|_| {
                        ExecutionError::InvalidOperation(
                            "window input has too many peer groups".to_string(),
                        )
                    })?;
                    group_values.push(acc.evaluate()?);
                    row_group.extend(std::iter::repeat_n(group, peer_end - peer));
                    peer = peer_end;
                }
            }
            let groups = scalars_to_array(&group_values, output_type)?;
            if groups.data_type() != output_type {
                return Err(ExecutionError::InvalidOperation(format!(
                    "window {} produced {} but its declared type is {output_type}",
                    func.name,
                    groups.data_type()
                )));
            }
            Ok(arrow::compute::take(
                &groups,
                &UInt32Array::from(row_group),
                None,
            )?)
        }
        _ => Err(ExecutionError::InvalidOperation(format!(
            "unsupported window function: {}",
            func.name
        ))),
    }
}

/// The runs of equal ids in `ids`, as start and end rows.
fn partition_runs(ids: &[u64]) -> impl Iterator<Item = (usize, usize)> + '_ {
    let mut start = 0;
    ids.chunk_by(|a, b| a == b).map(move |run| {
        let from = start;
        start += run.len();
        (from, start)
    })
}

/// The number of the partition of each row, counted from 0.
fn partition_ordinals(ids: &[u64]) -> Vec<u64> {
    let runs = partition_runs(ids).enumerate();
    runs.flat_map(|(i, (start, end))| std::iter::repeat_n(i as u64, end - start))
        .collect()
}

/// One id per row of `batch`: a hash of the row's PARTITION BY values.
/// The input is sorted by those values, so a window partition is a run
/// of equal ids. Row-local, so a batch's ids do not depend on its
/// neighbours.
fn partition_ids(
    partition_by: &[PlanExpr],
    batch: &RecordBatch,
) -> Result<Vec<u64>, ExecutionError> {
    let keys: Vec<ArrayRef> = partition_by
        .iter()
        .map(|e| expression::evaluate(e, batch, None))
        .collect::<Result<Vec<_>, _>>()?;
    compute_partition_ids(&keys, batch.num_rows())
}

/// Arrow rows preserve the bits of floats. Give both signs of zero and all
/// NaNs one representation each, including in children of nested keys.
/// Only rebuild arrays on the path to a changed float.
fn normalize_floats(data: &ArrayData) -> Result<Option<ArrayData>, ExecutionError> {
    fn normalize<T: ArrowPrimitiveType>(
        data: &ArrayData,
        canonical: impl Fn(T::Native) -> T::Native,
    ) -> Option<ArrayData> {
        let values = PrimitiveArray::<T>::from(data.clone());
        let changed = values
            .values()
            .iter()
            .fold(false, |found, &v| found | v.is_ne(canonical(v)));
        changed.then(|| values.unary::<_, T>(canonical).into_data())
    }
    match data.data_type() {
        ArrowDataType::Float16 => {
            type Float = <Float16Type as ArrowPrimitiveType>::Native;
            Ok(normalize::<Float16Type>(data, |v| {
                if v.is_nan() {
                    Float::NAN
                } else if v.is_zero() {
                    Float::ZERO
                } else {
                    v
                }
            }))
        }
        ArrowDataType::Float32 => Ok(normalize::<Float32Type>(data, positive_zero_f32)),
        ArrowDataType::Float64 => Ok(normalize::<Float64Type>(data, positive_zero_f64)),
        _ => {
            let mut children = None;
            for (i, child) in data.child_data().iter().enumerate() {
                if let Some(normalized) = normalize_floats(child)? {
                    children.get_or_insert_with(|| data.child_data().to_vec())[i] = normalized;
                }
            }
            match children {
                Some(children) => Ok(Some(
                    data.clone().into_builder().child_data(children).build()?,
                )),
                None => Ok(None),
            }
        }
    }
}

/// Use the same self-delimiting row encoding as GROUP BY. Reuse the scratch
/// space in chunks, since a sorted input can be one very large batch.
fn key_chunks(keys: &[ArrayRef], mut visit: impl FnMut(&Rows)) -> Result<(), ExecutionError> {
    let keys = keys
        .iter()
        .map(|key| {
            let key = materialize_dictionary_array(key)?;
            let ty = key.data_type();
            if !ty.is_floating()
                && !ty.is_nested()
                && !matches!(ty, ArrowDataType::RunEndEncoded(..))
            {
                return Ok(key);
            }
            Ok(normalize_floats(&key.to_data())?
                .map(make_array)
                .unwrap_or(key))
        })
        .collect::<Result<Vec<_>, ExecutionError>>()?;
    let fields = keys
        .iter()
        .map(|k| SortField::new(k.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields)?;
    let len = keys[0].len();
    if (1..=COALESCE_TARGET_ROWS).contains(&len) {
        visit(&converter.convert_columns(&keys)?);
        return Ok(());
    }
    let mut rows = converter.empty_rows(len.min(COALESCE_TARGET_ROWS), 0);
    for start in (0..len).step_by(COALESCE_TARGET_ROWS) {
        let n = (len - start).min(COALESCE_TARGET_ROWS);
        let chunk: Vec<_> = keys.iter().map(|k| k.slice(start, n)).collect();
        rows.clear();
        converter.append(&mut rows, &chunk)?;
        visit(&rows);
    }
    Ok(())
}

fn compute_partition_ids(keys: &[ArrayRef], num_rows: usize) -> Result<Vec<u64>, ExecutionError> {
    use std::hash::{Hash, Hasher};

    if keys.is_empty() {
        return Ok(vec![0; num_rows]);
    }
    let mut ids = Vec::with_capacity(num_rows);
    key_chunks(keys, |rows| {
        ids.extend(rows.iter().map(|row| {
            let mut hasher = FastHasher::default();
            row.hash(&mut hasher);
            hasher.finish()
        }));
    })?;
    Ok(ids)
}

fn order_changes(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    previous: &mut Vec<u8>,
) -> Result<Vec<bool>, ExecutionError> {
    let keys = func
        .order_by
        .iter()
        .map(|s| expression::evaluate(&s.expr, batch, None))
        .collect::<Result<Vec<_>, _>>()?;
    key_changes(&keys, batch.num_rows(), previous)
}

/// Compare adjacent rows exactly. Only the final key needs to survive the
/// chunk, including when the next chunk comes from another spill batch.
fn key_changes(
    keys: &[ArrayRef],
    num_rows: usize,
    previous: &mut Vec<u8>,
) -> Result<Vec<bool>, ExecutionError> {
    if keys.is_empty() {
        return Ok(vec![false; num_rows]);
    }
    let mut changed = Vec::with_capacity(num_rows);
    key_chunks(keys, |rows| {
        let mut prev = previous.as_slice();
        for row in rows {
            changed.push(row.data() != prev);
            prev = row.data();
        }
        previous.clear();
        previous.extend_from_slice(rows.row(rows.num_rows() - 1).data());
    })?;
    Ok(changed)
}

/// Bytes of one row's partition id.
const ID_BYTES: usize = std::mem::size_of::<u64>();

fn to_arrow_schema(columns: &[ColumnInfo]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.clone().into(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// Bytes an input batch holds for the window: [`record_batch_bytes`],
/// but no more than its rows' share when it is a slice of a larger
/// allocation (consecutive slices of one sorted batch would otherwise
/// each be charged the whole batch).
fn input_bytes(batch: &RecordBatch) -> usize {
    let whole = record_batch_bytes(batch);
    let sliced: Option<usize> = batch
        .columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().ok())
        .sum();
    sliced.map_or(whole, |sliced| sliced.min(whole))
}

/// The next non-empty input batch. Drops the input stream once it ends,
/// which releases whatever the producer still holds for it.
async fn next_batch(
    input: &mut Option<SendableRecordBatchStream>,
) -> Result<Option<RecordBatch>, ExecutionError> {
    while let Some(stream) = input.as_mut() {
        match stream.next().await {
            Some(Ok(batch)) if batch.num_rows() == 0 => {}
            Some(Ok(batch)) => return Ok(Some(batch)),
            Some(Err(e)) => return Err(ExecutionError::upstream("window input", e)),
            None => *input = None,
        }
    }
    Ok(None)
}

/// Where the last partition of a batch starts, if every row before it
/// belongs to a partition that has ended. `open_id` is the id of the
/// partition still open from earlier batches. `None`: the whole batch
/// continues one partition, which may go on in the next batch.
fn last_partition_start(ids: &[u64], open_id: Option<u64>) -> Option<usize> {
    if let Some(i) = (1..ids.len()).rev().find(|&i| ids[i] != ids[i - 1]) {
        return Some(i);
    }
    match (open_id, ids.first()) {
        (Some(open), Some(&first)) if open != first => Some(0),
        _ => None,
    }
}

/// End of the chunk that starts at `start`: the first partition start at
/// least `target` rows in, or the end of `ids`.
fn chunk_end(ids: &[u64], start: usize, target: usize) -> usize {
    let mut end = start.saturating_add(target.max(1)).min(ids.len());
    while end < ids.len() && ids[end] == ids[end - 1] {
        end += 1;
    }
    end
}

/// Bytes `compute_window_function` allocates beyond its result column
/// for `rows` rows holding `partitions` partitions: the
/// result vector of the ranking functions, peer changes where needed,
/// and for the aggregates the evaluated argument, the per-row group
/// index and one value per
/// group (per peer group or row with ORDER BY or a ROWS frame, else
/// per partition) before it is expanded with `take`; for LAG and LEAD the
/// evaluated argument, the row and partition of each value and, per row,
/// the value it takes; for NTILE the bucket count and the row's position;
/// for NTH_VALUE the position, the rows that are not NULL, the peer changes
/// and the row it takes.
fn workspace_bytes(func: &WindowFunctionDef, rows: usize, partitions: usize) -> usize {
    match func.name.to_uppercase().as_str() {
        "RANK" | "DENSE_RANK" | "PERCENT_RANK" | "CUME_DIST" => {
            rows.saturating_mul(std::mem::size_of::<i64>() + std::mem::size_of::<bool>())
        }
        "LAG" | "LEAD" => rows.saturating_mul(ID_BYTES * 9),
        "NTH_VALUE" => rows.saturating_mul(ID_BYTES * 4),
        "NTILE" => {
            rows.saturating_mul(2 * std::mem::size_of::<i64>() + std::mem::size_of::<NtileRow>())
        }
        _ if is_aggregate(func) => {
            let per_partition = match func.frame {
                WindowFrame::Rows
                | WindowFrame::RowsBetween { .. }
                | WindowFrame::GroupsBetween { .. }
                | WindowFrame::RangeBetween { .. } => false,
                WindowFrame::Range => func.order_by.is_empty(),
                WindowFrame::Partition => true,
            };
            let groups = if per_partition { partitions } else { rows };
            let held = match func.frame {
                // Where each frame starts and ends, the peer changes and the
                // ORDER BY keys.
                _ if has_own_frames(func) => {
                    sliding::frame_bytes(func.frame, rows).saturating_add(rows * ID_BYTES * 6)
                }
                WindowFrame::Range if !func.order_by.is_empty() => {
                    rows * std::mem::size_of::<bool>()
                }
                _ => 0,
            };
            rows.saturating_mul(ID_BYTES + std::mem::size_of::<u32>())
                .saturating_add(groups.saturating_mul(
                    std::mem::size_of::<ScalarValue>() + std::mem::size_of::<u64>(),
                ))
                .saturating_add(held)
        }
        _ => rows.saturating_mul(std::mem::size_of::<i64>()),
    }
}

/// Rows of the window partition that has not ended yet, carried over
/// to the next input batch.
#[derive(Default)]
struct OpenPartition {
    batches: Vec<RecordBatch>,
    ids: Vec<u64>,
    /// Reserved for `batches` and `ids`.
    bytes: usize,
}

/// Rows of whole window partitions going to disk because they did not
/// fit under the memory cap (see [`WindowState::spill`]). The run goes
/// on while the input continues the partition of its last row.
struct SpillingRun {
    writer: SpillWriter,
    /// Partition id of the last row written.
    last_id: u64,
    rows: usize,
    /// The reservation failure that started the run, for errors.
    reason: ExecutionError,
}

impl SpillingRun {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), ExecutionError> {
        // Written in chunks, so the second pass reads bounded batches
        // back even from one sorted batch holding the whole input.
        let mut start = 0;
        while start < batch.num_rows() {
            let n = COALESCE_TARGET_ROWS.min(batch.num_rows() - start);
            self.writer
                .write(&batch.slice(start, n))
                .map_err(|e| spill_failed(&self.reason, e))?;
            start += n;
        }
        self.rows += batch.num_rows();
        Ok(())
    }
}

/// The error when a window partition that does not fit in memory could
/// not be spilled either: the reservation failure and the spill's.
fn spill_failed(reason: &ExecutionError, spill: ExecutionError) -> ExecutionError {
    let reason = match reason {
        ExecutionError::ResourceExhausted(msg) => msg.clone(),
        other => other.to_string(),
    };
    let msg = format!(
        "{reason}; a window partition (all rows with one PARTITION BY value, the whole input \
         without PARTITION BY) that does not fit in memory is spilled to disk, and spilling \
         it failed: {spill}"
    );
    match spill {
        ExecutionError::ResourceExhausted(_) => ExecutionError::ResourceExhausted(msg),
        _ => ExecutionError::InvalidOperation(msg),
    }
}

/// A region whose window columns could not be computed in memory: the
/// error and the region's rows, in order, to spill.
struct RegionFailure {
    error: ExecutionError,
    rows: Vec<RecordBatch>,
}

/// The most a batch read back from a spilled window partition may be
/// forced past a refusing pool. A spilled run cannot spill any further,
/// so when the pool refuses one read-back batch, it is forced (as for
/// other consumers that cannot spill) up to this floor; past it, the
/// refusal stands. The pool can be over the cap while a window spills:
/// other operators of the query (scans still reading other UNION
/// branches) hold memory with reservations that do not fail, and a strict
/// reservation here failed TPC-DS q49 at 96 MiB for want of 11-24 KB right
/// after spilling a few hundred rows. The same floor as the aggregate's
/// spilled-partition reload.
const SPILLED_BATCH_FLOOR: usize = 256 << 10;

/// The streaming state of one [`WindowExec`] execution.
struct WindowState {
    functions: Vec<WindowFunctionDef>,
    output_types: Vec<ArrowDataType>,
    output_schema: SchemaRef,
    reservation: MemoryReservation,
}

impl WindowState {
    fn reserve(
        reservation: &mut MemoryReservation,
        bytes: usize,
        what: &str,
        rows: usize,
    ) -> Result<(), ExecutionError> {
        reservation.try_grow(bytes).map_err(|e| match e {
            ExecutionError::ResourceExhausted(msg) => ExecutionError::ResourceExhausted(format!(
                "WindowExec could not reserve {bytes} bytes for {what} ({rows} rows): {msg}"
            )),
            other => other,
        })
    }

    /// Reserves `bytes` for a batch read back from a spilled run, forced
    /// past a refusing pool up to [`SPILLED_BATCH_FLOOR`].
    fn reserve_spilled_batch(
        reservation: &mut MemoryReservation,
        bytes: usize,
        rows: usize,
    ) -> Result<(), ExecutionError> {
        let what = "a batch of a spilled window partition";
        match Self::reserve(reservation, bytes, what, rows) {
            Err(ExecutionError::ResourceExhausted(_)) if bytes <= SPILLED_BATCH_FLOOR => {
                reservation.grow(bytes);
                Ok(())
            }
            other => other,
        }
    }

    /// Degrades after `error`, a failed reservation: `rows` (whole
    /// partitions from the start of the open one through the end of the
    /// current batch, in order; `last_id` the partition of the last row)
    /// go to disk and everything reserved is released. The run goes on
    /// while the input continues that partition; its window columns are
    /// then computed by streaming over the file ([`SpilledWindow`]).
    /// Any other error is returned as is.
    fn spill(
        &mut self,
        error: ExecutionError,
        rows: &[RecordBatch],
        last_id: u64,
    ) -> Result<SpillingRun, ExecutionError> {
        if !matches!(error, ExecutionError::ResourceExhausted(_)) {
            return Err(error);
        }
        let Some(schema) = rows.first().map(RecordBatch::schema) else {
            return Err(error);
        };
        if let Some(func) = self.functions.iter().find(|f| !can_spill(f)) {
            return Err(ExecutionError::ResourceExhausted(format!(
                "{error}; {} over {} cannot be spilled to disk",
                func.name, func.frame
            )));
        }
        let writer =
            SpillWriter::new(schema, "window_partition").map_err(|e| spill_failed(&error, e))?;
        let mut run = SpillingRun {
            writer,
            last_id,
            rows: 0,
            reason: error,
        };
        for batch in rows {
            run.write(batch)?;
        }
        tracing::info!(
            target: "arneb::mem",
            operator = "WindowExec",
            rows = run.rows,
            reason = %run.reason,
            "window: spilling a window partition that does not fit in memory",
        );
        self.reservation.free();
        Ok(run)
    }

    /// Seals a spilled run and opens the streaming pass over it.
    fn spilled_window(&self, run: SpillingRun) -> Result<SpilledWindow, ExecutionError> {
        let rows = run.rows;
        let file = run.writer.finish()?;
        tracing::info!(
            target: "arneb::mem",
            operator = "WindowExec",
            rows,
            spilled_bytes = file.bytes_written(),
            spilled_batches = file.num_batches(),
            "window: computing a spilled window partition by streaming",
        );
        SpilledWindow::open(
            file,
            &self.functions,
            &self.output_types,
            self.output_schema.clone(),
        )
    }

    /// The output batch for `parts` (whole partitions, in order; `ids`
    /// their partition ids) and the bytes reserved for its window
    /// columns. `estimate` is reserved for concatenating several parts,
    /// after which the open ones (`open_batch_bytes`) are released. On
    /// failure the rows come back, to be spilled.
    fn compute_region(
        &mut self,
        mut parts: Vec<RecordBatch>,
        ids: &[u64],
        estimate: usize,
        open_batch_bytes: usize,
    ) -> Result<(RecordBatch, usize), RegionFailure> {
        let rows = ids.len();
        let region = if parts.len() == 1 {
            parts.pop().expect("one part")
        } else {
            // A partition spanning batches is concatenated: a second copy
            // of its rows while the parts are alive.
            let what = "a window partition spanning input batches";
            if let Err(error) = Self::reserve(&mut self.reservation, estimate, what, rows) {
                return Err(RegionFailure { error, rows: parts });
            }
            let region = match arrow::compute::concat_batches(&parts[0].schema(), &parts) {
                Ok(region) => region,
                Err(e) => {
                    return Err(RegionFailure {
                        error: e.into(),
                        rows: parts,
                    })
                }
            };
            drop(parts);
            let actual = record_batch_bytes(&region);
            if actual > estimate {
                if let Err(error) =
                    Self::reserve(&mut self.reservation, actual - estimate, what, rows)
                {
                    return Err(RegionFailure {
                        error,
                        rows: vec![region],
                    });
                }
            } else {
                self.reservation.shrink(estimate - actual);
            }
            // The open batches are gone (the current one may still back
            // the tail).
            self.reservation.shrink(open_batch_bytes);
            region
        };
        self.window_columns(&region, ids)
            .map_err(|error| RegionFailure {
                error,
                rows: vec![region],
            })
    }

    /// The window columns of `region` (whole partitions) appended to its
    /// columns, and the bytes reserved for them.
    fn window_columns(
        &mut self,
        region: &RecordBatch,
        region_ids: &[u64],
    ) -> Result<(RecordBatch, usize), ExecutionError> {
        let region_rows = region_ids.len();
        // The window columns are computed in chunks of about
        // `COALESCE_TARGET_ROWS` rows cut at partition starts, which
        // bounds the per-function workspace (one accumulator value per
        // row under a ROWS frame). They are emitted as one batch with the
        // stretch's own columns: those share the input batch's buffers,
        // so emitting several batches would make every consumer that
        // sizes a batch by its allocations (output buffers, collecting
        // operators) count the whole input batch once per batch.
        let mut pieces: Vec<Vec<ArrayRef>> = vec![Vec::new(); self.functions.len()];
        let mut window_bytes = 0usize;
        let mut start = 0;
        while start < region_rows {
            let end = chunk_end(region_ids, start, COALESCE_TARGET_ROWS);
            let n = end - start;
            let chunk = region.slice(start, n);
            let chunk_ids = &region_ids[start..end];
            let partitions = 1 + chunk_ids.windows(2).filter(|w| w[0] != w[1]).count();
            // Functions run one after another: each one's workspace is
            // freed before the next.
            for ((func, output_type), pieces) in self
                .functions
                .iter()
                .zip(&self.output_types)
                .zip(&mut pieces)
            {
                let workspace = workspace_bytes(func, n, partitions);
                Self::reserve(
                    &mut self.reservation,
                    workspace,
                    "window function workspace",
                    n,
                )?;
                let mut grown = 0;
                let reservation = &mut self.reservation;
                let mut grow = |bytes| {
                    Self::reserve(reservation, bytes, "window function state", n)?;
                    grown += bytes;
                    Ok(())
                };
                let column =
                    compute_window_function(func, &chunk, chunk_ids, output_type, &mut grow);
                self.reservation.shrink(workspace + grown);
                let column = column?;
                let column_bytes = column.get_array_memory_size();
                Self::reserve(
                    &mut self.reservation,
                    column_bytes,
                    "window function results",
                    n,
                )?;
                window_bytes += column_bytes;
                pieces.push(column);
            }
            start = end;
        }
        let mut columns = region.columns().to_vec();
        for pieces in pieces {
            if pieces.len() == 1 {
                columns.extend(pieces);
                continue;
            }
            let piece_bytes: usize = pieces.iter().map(|c| c.get_array_memory_size()).sum();
            Self::reserve(
                &mut self.reservation,
                piece_bytes,
                "window function results",
                region_rows,
            )?;
            let refs: Vec<&dyn Array> = pieces.iter().map(|c| c.as_ref()).collect();
            let column = arrow::compute::concat(&refs)?;
            drop(refs);
            drop(pieces);
            // The pieces are freed; the column takes their place.
            let column_bytes = column.get_array_memory_size();
            self.reservation.shrink(piece_bytes);
            window_bytes = window_bytes - piece_bytes + column_bytes;
            if column_bytes > piece_bytes {
                Self::reserve(
                    &mut self.reservation,
                    column_bytes - piece_bytes,
                    "window function results",
                    region_rows,
                )?;
            } else {
                self.reservation.shrink(piece_bytes - column_bytes);
            }
            columns.push(column);
        }
        let output = RecordBatch::try_new(self.output_schema.clone(), columns)?;
        Ok((output, window_bytes))
    }

    fn run(
        mut self,
        input: SendableRecordBatchStream,
    ) -> impl Stream<Item = Result<RecordBatch, ExecutionError>> + Send {
        async_stream::try_stream! {
            let mut input = Some(input);
            let mut open = OpenPartition::default();
            // Rows going to disk, and a run that has ended, computed next.
            let mut spilling: Option<SpillingRun> = None;
            let mut spilled: Option<SpillingRun> = None;
            // The rest of a batch whose first rows ended a spilled run.
            let mut carry: Option<RecordBatch> = None;
            let mut next = next_batch(&mut input).await?;
            loop {
                if let Some(run) = spilled.take() {
                    // Second pass: stream over the spilled rows with
                    // bounded state, one read-back batch at a time.
                    let mut window = self.spilled_window(run)?;
                    while let Some(output) = window.next_batch()? {
                        let held = record_batch_bytes(&output)
                            .saturating_add(window.read_ahead_bytes());
                        Self::reserve_spilled_batch(
                            &mut self.reservation,
                            held,
                            output.num_rows(),
                        )?;
                        yield output;
                        self.reservation.shrink(held);
                    }
                }
                let batch = match carry.take() {
                    Some(batch) => batch,
                    None => {
                        let Some(batch) = next.take() else { break };
                        // Pull the next batch before taking this one over:
                        // once the input ends its stream is dropped, and
                        // with it any reservation the producer kept for
                        // this batch (a sorted batch), so the rows are never
                        // reserved twice. Until then the batch is in
                        // flight, like any streaming operator's.
                        next = next_batch(&mut input).await?;
                        batch
                    }
                };
                let is_last = next.is_none();
                let rows = batch.num_rows();
                let ids = partition_ids(&self.functions[0].partition_by, &batch)?;

                if let Some(run) = spilling.as_mut() {
                    // The rows that continue the spilled run's last
                    // partition go to disk too; the run ends at the first
                    // other partition or with the input.
                    let prefix = ids.iter().take_while(|&&id| id == run.last_id).count();
                    if prefix > 0 {
                        run.write(&batch.slice(0, prefix))?;
                    }
                    if prefix < rows {
                        carry = Some(batch.slice(prefix, rows - prefix));
                    }
                    if prefix < rows || is_last {
                        spilled = spilling.take();
                    }
                    continue;
                }

                let batch_bytes = input_bytes(&batch);
                let ids_bytes = rows.saturating_mul(ID_BYTES);
                if let Err(error) = Self::reserve(&mut self.reservation, batch_bytes.saturating_add(ids_bytes), "an input batch", rows) {
                    let mut held = std::mem::take(&mut open).batches;
                    held.push(batch);
                    spilling = Some(self.spill(error, &held, ids[rows - 1])?);
                    if is_last {
                        spilled = spilling.take();
                    }
                    continue;
                }

                let cut = if is_last {
                    Some(rows)
                } else {
                    last_partition_start(&ids, open.ids.last().copied())
                };
                let Some(cut) = cut else {
                    // The batch continues one open partition: hold it.
                    open.batches.push(batch);
                    open.ids.extend_from_slice(&ids);
                    open.bytes = open.bytes.saturating_add(batch_bytes + ids_bytes);
                    continue;
                };

                // Rows before `cut` (after the open ones) finish every
                // partition they touch: compute and emit them.
                let open_rows = open.ids.len();
                let open_batch_bytes = open.bytes.saturating_sub(open_rows * ID_BYTES);
                let mut parts = std::mem::take(&mut open.batches);
                let mut region_ids = std::mem::take(&mut open.ids);
                open.bytes = 0;
                if cut > 0 {
                    parts.push(batch.slice(0, cut));
                }
                region_ids.extend_from_slice(&ids[..cut]);
                let estimate = open_batch_bytes.saturating_add(batch_bytes / rows * cut);
                let (output, window_bytes) = match self.compute_region(parts, &region_ids, estimate, open_batch_bytes) {
                    Ok(done) => done,
                    Err(RegionFailure { error, rows: mut held }) => {
                        // The partitions do not fit: spill them with the
                        // rest of the batch.
                        if cut < rows {
                            held.push(batch.slice(cut, rows - cut));
                        }
                        spilling = Some(self.spill(error, &held, ids[rows - 1])?);
                        if is_last {
                            spilled = spilling.take();
                        }
                        continue;
                    }
                };
                yield output;
                // Handed over: the consumer owns the batch now, the
                // window columns and the input rows it references.
                self.reservation.shrink(window_bytes);
                drop(region_ids);

                if cut < rows {
                    // The batch's last partition stays open. It is copied
                    // out, so the emitted rows and the open ones never
                    // share an allocation (see above) and the rest of the
                    // batch can be freed.
                    let tail_rows = rows - cut;
                    let estimate = batch_bytes / rows * tail_rows;
                    let what = "an open window partition";
                    if let Err(error) = Self::reserve(&mut self.reservation, estimate, what, tail_rows) {
                        spilling = Some(self.spill(error, &[batch.slice(cut, tail_rows)], ids[rows - 1])?);
                        continue;
                    }
                    let indices = UInt32Array::from_iter_values(cut as u32..rows as u32);
                    let tail = arrow::compute::take_record_batch(&batch, &indices)?;
                    let tail_bytes = record_batch_bytes(&tail);
                    if tail_bytes > estimate {
                        if let Err(error) = Self::reserve(&mut self.reservation, tail_bytes - estimate, what, tail_rows) {
                            spilling = Some(self.spill(error, &[tail], ids[rows - 1])?);
                            continue;
                        }
                    }
                    open.batches.push(tail);
                    open.ids.extend_from_slice(&ids[cut..]);
                    open.bytes = tail_bytes.saturating_add(tail_rows * ID_BYTES);
                }
                drop(batch);
                drop(ids);
                // What is left reserved is exactly the open partition.
                let excess = self.reservation.size().saturating_sub(open.bytes);
                self.reservation.shrink(excess);
            }
            self.reservation.free();
        }
    }
}

/// Per-row partition and peer-group starts of a sorted row stream read
/// in batches; the previous row is carried across batches.
#[derive(Default)]
struct Boundaries {
    prev_id: Option<u64>,
    /// The previous row's encoded ORDER BY values.
    prev_order: Vec<u8>,
}

impl Boundaries {
    /// For each row: whether it starts a partition, and whether it starts
    /// a peer group (a partition start, or ORDER BY values that differ
    /// from the previous row's, compared as the in-memory path does).
    fn mark(
        &mut self,
        ids: &[u64],
        spec: &WindowFunctionDef,
        batch: &RecordBatch,
    ) -> Result<(Vec<bool>, Vec<bool>), ExecutionError> {
        let mut partition_start = Vec::with_capacity(ids.len());
        let mut peer_start = order_changes(spec, batch, &mut self.prev_order)?;
        for (&id, peer) in ids.iter().zip(&mut peer_start) {
            let start = self.prev_id != Some(id);
            partition_start.push(start);
            *peer |= start;
            self.prev_id = Some(id);
        }
        Ok((partition_start, peer_start))
    }
}

/// A batch read back from a spilled run, with each row's partition and
/// peer-group starts.
struct MarkedBatch {
    batch: RecordBatch,
    partition_start: Vec<bool>,
    peer_start: Vec<bool>,
}

/// The next non-empty batch of `reader`, marked by `bounds` under the
/// OVER spec of `spec`.
fn read_marked(
    reader: &mut SpillReader,
    spec: &WindowFunctionDef,
    bounds: &mut Boundaries,
) -> Result<Option<MarkedBatch>, ExecutionError> {
    for batch in reader.by_ref() {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let ids = partition_ids(&spec.partition_by, &batch)?;
        let (partition_start, peer_start) = bounds.mark(&ids, spec, &batch)?;
        return Ok(Some(MarkedBatch {
            batch,
            partition_start,
            peer_start,
        }));
    }
    Ok(None)
}

/// The argument of an aggregate window function over `batch` (COUNT(*): a
/// non-null column).
fn aggregate_argument(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    output_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    match func.args.first() {
        Some(_) if is_frame_value(func) => typed_argument(func, batch, output_type),
        Some(_) => aggregate_input(&func.name, &func.args, &func.arg_order, batch),
        None => Ok(Arc::new(Int64Array::from(vec![0i64; batch.num_rows()]))),
    }
}

/// The first argument of `func` over `batch`, in the function's declared
/// type (the argument may arrive dictionary-encoded).
fn typed_argument(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    output_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    let values = expression::evaluate(&func.args[0], batch, None)?;
    navigation::cast_strict(&values, output_type)
}

/// `values` as an array of the function's declared type.
fn typed_values(
    func: &WindowFunctionDef,
    values: &[ScalarValue],
    output_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    let array = scalars_to_array(values, output_type)?;
    if array.data_type() != output_type {
        return Err(ExecutionError::InvalidOperation(format!(
            "window {} produced {} but its declared type is {output_type}",
            func.name,
            array.data_type()
        )));
    }
    Ok(array)
}

/// Whether [`SpilledWindow`] can compute `func`: it reads a partition from
/// its start, so not when a frame needs the total of the rows to the end. A
/// `RANGE` or `GROUPS` frame with an end of its own is not found that way
/// either, and the state of a growing aggregate has no limit.
/// NTH_VALUE must find the same value for every row whose frame has it.
fn can_spill(func: &WindowFunctionDef) -> bool {
    if func.name.eq_ignore_ascii_case("NTH_VALUE") {
        let from_start = match func.frame {
            WindowFrame::RowsBetween { start, end } => start.is_none() && end.is_some(),
            WindowFrame::Rows | WindowFrame::Range | WindowFrame::Partition => true,
            WindowFrame::GroupsBetween { .. } | WindowFrame::RangeBetween { .. } => false,
        };
        return from_start && constant_position(func).is_some();
    }
    if ["LAG", "LEAD"].contains(&func.name.to_uppercase().as_str()) {
        return has_one_offset(func);
    }
    !is_aggregate(func)
        || !growing::is_growing(func)
            && !matches!(
                func.frame,
                WindowFrame::RowsBetween { end: None, .. }
                    | WindowFrame::GroupsBetween { .. }
                    | WindowFrame::RangeBetween { .. }
            )
}

/// Whether the rows of `func`'s frames come from [`frames::frames`].
fn has_own_frames(func: &WindowFunctionDef) -> bool {
    matches!(
        func.frame,
        WindowFrame::RowsBetween { .. }
            | WindowFrame::GroupsBetween { .. }
            | WindowFrame::RangeBetween { .. }
    )
}

/// Whether `func` is computed from the rows of its frame with an
/// accumulator.
fn is_aggregate(func: &WindowFunctionDef) -> bool {
    is_frame_value(func)
        || matches!(
            func.name.to_uppercase().as_str(),
            "SUM"
                | "AVG"
                | "COUNT"
                | "MIN"
                | "MAX"
                | "BOOL_AND"
                | "BOOL_OR"
                | "ARRAY_AGG"
                | "MAX_BY"
                | "MIN_BY"
                | "ARBITRARY"
                | "ANY_VALUE"
                | "APPROX_DISTINCT"
                | "APPROX_PERCENTILE"
                | "STDDEV"
                | "STDDEV_SAMP"
                | "STDDEV_POP"
                | "VARIANCE"
                | "VAR_SAMP"
                | "VAR_POP"
        )
}

/// Whether `func` is the value of one row of its frame.
fn is_frame_value(func: &WindowFunctionDef) -> bool {
    matches!(
        func.name.to_uppercase().as_str(),
        "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE"
    )
}

/// The accumulator of a function that [`is_aggregate`].
fn window_accumulator(func: &WindowFunctionDef) -> Result<Box<dyn Accumulator>, ExecutionError> {
    let name = func.name.to_uppercase();
    if name == "NTH_VALUE" {
        let position = constant_position(func).ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "NTH_VALUE: the position is not a constant".to_string(),
            )
        })?;
        return Ok(Box::new(NthValueAccumulator::new(
            position?,
            func.ignore_nulls,
        )));
    }
    if is_frame_value(func) {
        return Ok(Box::new(FrameEdgeAccumulator::new(
            name == "LAST_VALUE",
            func.ignore_nulls,
        )));
    }
    create_accumulator(&name, func.args.is_empty(), func.distinct)
}

/// The read-ahead pass over a spilled run, for the aggregates whose frame
/// ends with the current row's peers (RANGE, the default) or with the
/// partition: every row of a group shares one value, the aggregate from
/// the partition start through the group's end, where a group is a peer
/// group or the whole partition (the two-pass case). A second reader
/// over the same file, ahead of the emitting one by at most one group;
/// it holds one batch and one accumulator per function.
struct GroupCursor {
    reader: SpillReader,
    /// The OVER spec; without its ORDER BY, a group is a partition.
    spec: WindowFunctionDef,
    functions: Vec<WindowFunctionDef>,
    output_types: Vec<ArrowDataType>,
    accumulators: Vec<Box<dyn Accumulator>>,
    bounds: Boundaries,
    batch: Option<CursorBatch>,
    /// Rows left in the group returned last, and its values.
    group_left: usize,
    group_current: Vec<ScalarValue>,
}

/// The groups of the rows of one batch: the values of each function, one per
/// group, and the group of each row.
struct BatchGroups {
    values: Vec<Vec<ScalarValue>>,
    row_group: UInt32Array,
}

impl BatchGroups {
    /// The value of each row, from a COUNT(*) at `index`.
    fn row_counts(&self, index: usize) -> Result<Vec<i64>, ExecutionError> {
        let groups = self.row_group.values().iter();
        groups
            .map(|&group| match self.values[index][group as usize] {
                ScalarValue::Int64(count) => Ok(count),
                _ => Err(ExecutionError::InvalidOperation(
                    "spilled window: a group without a row count".to_string(),
                )),
            })
            .collect()
    }
}

struct CursorBatch {
    /// Each function's argument.
    values: Vec<ArrayRef>,
    partition_start: Vec<bool>,
    group_start: Vec<bool>,
    /// The next row to aggregate.
    pos: usize,
    bytes: usize,
}

impl GroupCursor {
    /// The groups of the next `n` rows.
    fn next_rows(&mut self, n: usize) -> Result<BatchGroups, ExecutionError> {
        let mut values: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.functions.len()];
        let mut row_group: Vec<u32> = Vec::with_capacity(n);
        let mut groups = 0u32;
        while row_group.len() < n {
            // A group may go on from the previous batch.
            if self.group_left == 0 {
                let (len, current) = self.next_group()?.ok_or_else(|| {
                    ExecutionError::InvalidOperation(
                        "spilled window: the read-ahead pass ended before the rows".to_string(),
                    )
                })?;
                self.group_left = len;
                self.group_current = current;
            }
            for (values, value) in values.iter_mut().zip(&self.group_current) {
                values.push(value.clone());
            }
            let rows = self.group_left.min(n - row_group.len());
            row_group.extend(std::iter::repeat_n(groups, rows));
            self.group_left -= rows;
            groups += 1;
        }
        Ok(BatchGroups {
            values,
            row_group: UInt32Array::from(row_group),
        })
    }

    /// Whether a batch with rows left is loaded.
    fn load(&mut self) -> Result<bool, ExecutionError> {
        if self
            .batch
            .as_ref()
            .is_some_and(|b| b.pos < b.partition_start.len())
        {
            return Ok(true);
        }
        self.batch = None;
        let Some(marked) = read_marked(&mut self.reader, &self.spec, &mut self.bounds)? else {
            return Ok(false);
        };
        let values = self
            .functions
            .iter()
            .zip(&self.output_types)
            .map(|(f, output_type)| aggregate_argument(f, &marked.batch, output_type))
            .collect::<Result<Vec<_>, _>>()?;
        let group_start = if self.spec.order_by.is_empty() {
            marked.partition_start.clone()
        } else {
            marked.peer_start
        };
        self.batch = Some(CursorBatch {
            bytes: record_batch_bytes(&marked.batch)
                + values
                    .iter()
                    .map(|v| v.get_array_memory_size())
                    .sum::<usize>(),
            values,
            partition_start: marked.partition_start,
            group_start,
            pos: 0,
        });
        Ok(true)
    }

    /// The row count and per-function values of the next group. The
    /// accumulators see the same rows in the same order as in memory
    /// (they add values one by one), so the results are identical,
    /// floating-point sums included.
    fn next_group(&mut self) -> Result<Option<(usize, Vec<ScalarValue>)>, ExecutionError> {
        let mut len = 0usize;
        loop {
            if !self.load()? {
                return if len == 0 {
                    Ok(None)
                } else {
                    Ok(Some((len, self.evaluate()?)))
                };
            }
            let b = self.batch.as_mut().expect("loaded");
            if len == 0 {
                if b.partition_start[b.pos] {
                    self.accumulators.iter_mut().for_each(|a| a.reset());
                }
            } else if b.group_start[b.pos] {
                return Ok(Some((len, self.evaluate()?)));
            }
            let rows = b.group_start.len();
            let end = (b.pos + 1..rows)
                .find(|&i| b.group_start[i])
                .unwrap_or(rows);
            for (acc, values) in self.accumulators.iter_mut().zip(&b.values) {
                acc.update_batch(&values.slice(b.pos, end - b.pos))?;
            }
            len += end - b.pos;
            b.pos = end;
            if end < rows {
                return Ok(Some((len, self.evaluate()?)));
            }
        }
    }

    fn evaluate(&self) -> Result<Vec<ScalarValue>, ExecutionError> {
        self.accumulators.iter().map(|a| a.evaluate()).collect()
    }

    fn bytes(&self) -> usize {
        self.batch.as_ref().map_or(0, |b| b.bytes)
    }
}

/// Per-function state of the emitting pass over a spilled run.
enum RunningState {
    RowNumber(i64),
    Rank {
        rank: i64,
        count: i64,
    },
    DenseRank(i64),
    /// An aggregate under `ROWS UNBOUNDED PRECEDING`: one physical row at
    /// a time.
    Rows(Box<dyn Accumulator>),
    /// An aggregate whose value comes from a [`GroupCursor`].
    Group(CursorValue),
    /// NTILE: the position of the next row in its partition, and the
    /// partition's row count.
    Ntile {
        position: u64,
        rows: CursorValue,
    },
    /// PERCENT_RANK: the rank and the place of the last row, and the
    /// partition's row count.
    PercentRank {
        rank: i64,
        count: i64,
        rows: CursorValue,
    },
    /// CUME_DIST: the rows through the current one's last peer, and the
    /// partition's row count.
    CumeDist {
        through: CursorValue,
        rows: CursorValue,
    },
    /// LAG, over the last values read.
    Lag(ValueQueue),
    Lead(Box<LeadCursor>),
    /// An aggregate over a frame with an end some rows from the current one.
    Frame(Box<FrameCursor>),
}

/// Which [`GroupCursor`] computes a value, and at which place in it.
struct CursorValue {
    per_partition: bool,
    index: usize,
}

/// The read-ahead pass of one LEAD over a spilled run: a reader over the
/// same file that runs ahead of the emitting one until it has the value of
/// every row emitted. Holds the values from the current row on, about as
/// many as the offset and at most one batch more.
struct LeadCursor {
    reader: SpillReader,
    /// The function without its ORDER BY: only partitions matter here.
    func: WindowFunctionDef,
    output_type: ArrowDataType,
    bounds: Boundaries,
    queue: ValueQueue,
    /// Rows read, and the number of the partition of the last one plus 1.
    rows: u64,
    partitions: u64,
    ended: bool,
}

impl LeadCursor {
    /// Reads ahead until the value `offset` places after `last_row`, a row
    /// of partition number `partition`, is known.
    fn advance(
        &mut self,
        last_row: u64,
        partition: u64,
        offset: usize,
    ) -> Result<(), ExecutionError> {
        while !self.ended
            && self.partitions <= partition + 1
            && self.queue.values_after(last_row) < offset
        {
            let Some(marked) = read_marked(&mut self.reader, &self.func, &mut self.bounds)? else {
                self.ended = true;
                break;
            };
            let partitions = number_partitions(&marked.partition_start, &mut self.partitions);
            let values = typed_argument(&self.func, &marked.batch, &self.output_type)?;
            self.queue
                .push_copy(&values, self.rows, &partitions, self.func.ignore_nulls)?;
            self.rows += partitions.len() as u64;
        }
        Ok(())
    }
}

/// The partition number of each row; `count` is the number of partitions
/// started so far.
fn number_partitions(partition_start: &[bool], count: &mut u64) -> Vec<u64> {
    let number = |&start: &bool| {
        *count += u64::from(start);
        *count - 1
    };
    partition_start.iter().map(number).collect()
}

/// The second pass over a spilled run of whole window partitions: reads
/// the rows back one batch at a time and appends their window columns,
/// with O(1) state per function (ROW_NUMBER, RANK, DENSE_RANK, running
/// aggregates under ROWS), a read-ahead cursor (aggregates under the
/// default RANGE frame and over the whole partition, NTILE, PERCENT_RANK,
/// CUME_DIST) or the values
/// within the offset (LAG, LEAD).
/// Each output batch owns its rows, read back from disk.
struct SpilledWindow {
    reader: SpillReader,
    /// One group per peer group, and one per partition.
    peer_groups: Option<GroupCursor>,
    partition_groups: Option<GroupCursor>,
    bounds: Boundaries,
    functions: Vec<WindowFunctionDef>,
    output_types: Vec<ArrowDataType>,
    output_schema: SchemaRef,
    states: Vec<RunningState>,
    /// Rows and partitions emitted.
    rows: u64,
    partitions: u64,
    /// Dropped last: removes the file once the readers are gone.
    _file: SpillFile,
}

impl SpilledWindow {
    fn open(
        file: SpillFile,
        functions: &[WindowFunctionDef],
        output_types: &[ArrowDataType],
        output_schema: SchemaRef,
    ) -> Result<Self, ExecutionError> {
        let mut states = Vec::with_capacity(functions.len());
        // The functions of each cursor, with their types.
        let mut by_peers = Vec::new();
        let mut by_partition = Vec::new();
        for (func, output_type) in functions.iter().zip(output_types) {
            let mut in_cursor = |func: WindowFunctionDef, per_partition: bool| {
                let cursor = if per_partition {
                    &mut by_partition
                } else {
                    &mut by_peers
                };
                cursor.push((func, output_type.clone()));
                CursorValue {
                    per_partition,
                    index: cursor.len() - 1,
                }
            };
            let row_count = || WindowFunctionDef {
                name: "COUNT".to_string(),
                args: vec![],
                ..func.clone()
            };
            states.push(match func.name.to_uppercase().as_str() {
                "ROW_NUMBER" => RunningState::RowNumber(0),
                "RANK" => RunningState::Rank { rank: 0, count: 0 },
                "DENSE_RANK" => RunningState::DenseRank(0),
                "NTILE" => RunningState::Ntile {
                    position: 0,
                    rows: in_cursor(row_count(), true),
                },
                "PERCENT_RANK" => RunningState::PercentRank {
                    rank: 0,
                    count: 0,
                    rows: in_cursor(row_count(), true),
                },
                "CUME_DIST" => RunningState::CumeDist {
                    through: in_cursor(row_count(), func.order_by.is_empty()),
                    rows: in_cursor(row_count(), true),
                },
                "LAG" => RunningState::Lag(ValueQueue::default()),
                "LEAD" => RunningState::Lead(Box::new(LeadCursor {
                    reader: file.open_reader()?,
                    func: WindowFunctionDef {
                        order_by: vec![],
                        ..func.clone()
                    },
                    output_type: output_type.clone(),
                    bounds: Boundaries::default(),
                    queue: ValueQueue::default(),
                    rows: 0,
                    partitions: 0,
                    ended: false,
                })),
                _ if is_aggregate(func) => match func.frame {
                    WindowFrame::Rows => RunningState::Rows(window_accumulator(func)?),
                    WindowFrame::Range => {
                        RunningState::Group(in_cursor(func.clone(), func.order_by.is_empty()))
                    }
                    WindowFrame::Partition => RunningState::Group(in_cursor(func.clone(), true)),
                    WindowFrame::RowsBetween { start, end } => {
                        let end = end.ok_or_else(|| {
                            ExecutionError::InvalidOperation(format!(
                                "spilled window: {} over {}",
                                func.name, func.frame
                            ))
                        })?;
                        let reader = file.open_reader()?;
                        RunningState::Frame(Box::new(FrameCursor::new(
                            reader,
                            func,
                            output_type,
                            start,
                            end,
                        )?))
                    }
                    WindowFrame::GroupsBetween { .. } | WindowFrame::RangeBetween { .. } => {
                        return Err(ExecutionError::InvalidOperation(format!(
                            "spilled window: {} over {}",
                            func.name, func.frame
                        )))
                    }
                },
                _ => {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "unsupported window function: {}",
                        func.name
                    )))
                }
            });
        }
        let cursor = |group_functions: Vec<(WindowFunctionDef, ArrowDataType)>,
                      per_partition: bool|
         -> Result<Option<GroupCursor>, ExecutionError> {
            if group_functions.is_empty() {
                return Ok(None);
            }
            let mut spec = functions[0].clone();
            if per_partition {
                spec.order_by.clear();
            }
            let (group_functions, output_types): (Vec<_>, Vec<_>) =
                group_functions.into_iter().unzip();
            Ok(Some(GroupCursor {
                reader: file.open_reader()?,
                spec,
                accumulators: group_functions
                    .iter()
                    .map(window_accumulator)
                    .collect::<Result<_, _>>()?,
                functions: group_functions,
                output_types,
                bounds: Boundaries::default(),
                batch: None,
                group_left: 0,
                group_current: Vec::new(),
            }))
        };
        let peer_groups = cursor(by_peers, false)?;
        let partition_groups = cursor(by_partition, true)?;
        Ok(Self {
            reader: file.open_reader()?,
            peer_groups,
            partition_groups,
            bounds: Boundaries::default(),
            functions: functions.to_vec(),
            output_types: output_types.to_vec(),
            output_schema,
            states,
            rows: 0,
            partitions: 0,
            _file: file,
        })
    }

    /// Bytes held besides the output batch: the read-ahead cursors and the
    /// values kept for LAG and LEAD.
    fn read_ahead_bytes(&self) -> usize {
        let cursors = [&self.peer_groups, &self.partition_groups];
        let cursors = cursors.into_iter().flatten().map(GroupCursor::bytes);
        let queues = self.states.iter().map(|state| match state {
            RunningState::Lag(queue) => queue.bytes(),
            RunningState::Lead(cursor) => cursor.queue.bytes(),
            RunningState::Frame(cursor) => cursor.bytes(),
            _ => 0,
        });
        cursors.chain(queues).sum()
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        let Some(marked) = read_marked(&mut self.reader, &self.functions[0], &mut self.bounds)?
        else {
            return Ok(None);
        };
        let MarkedBatch {
            batch,
            partition_start,
            peer_start,
        } = marked;
        let n = batch.num_rows();

        let peer_groups = match self.peer_groups.as_mut() {
            Some(cursor) => Some(cursor.next_rows(n)?),
            None => None,
        };
        let partition_groups = match self.partition_groups.as_mut() {
            Some(cursor) => Some(cursor.next_rows(n)?),
            None => None,
        };
        let groups_of = |value: &CursorValue| {
            let groups = if value.per_partition {
                &partition_groups
            } else {
                &peer_groups
            };
            groups.as_ref().expect("a cursor for its functions")
        };
        let first_row = self.rows;
        self.rows += n as u64;
        let partitions = number_partitions(&partition_start, &mut self.partitions);

        let mut columns = batch.columns().to_vec();
        for ((func, output_type), state) in self
            .functions
            .iter()
            .zip(&self.output_types)
            .zip(&mut self.states)
        {
            let column: ArrayRef = match state {
                RunningState::RowNumber(counter) => {
                    let mut out = Vec::with_capacity(n);
                    for &start in &partition_start {
                        if start {
                            *counter = 0;
                        }
                        *counter += 1;
                        out.push(*counter);
                    }
                    Arc::new(Int64Array::from(out))
                }
                RunningState::Rank { rank, count } => {
                    let mut out = Vec::with_capacity(n);
                    for (&start, &peer) in partition_start.iter().zip(&peer_start) {
                        if start {
                            *rank = 1;
                            *count = 1;
                        } else {
                            *count += 1;
                            if peer {
                                *rank = *count;
                            }
                        }
                        out.push(*rank);
                    }
                    Arc::new(Int64Array::from(out))
                }
                RunningState::DenseRank(rank) => {
                    let mut out = Vec::with_capacity(n);
                    for (&start, &peer) in partition_start.iter().zip(&peer_start) {
                        if start {
                            *rank = 1;
                        } else if peer {
                            *rank += 1;
                        }
                        out.push(*rank);
                    }
                    Arc::new(Int64Array::from(out))
                }
                RunningState::Rows(acc) => {
                    let values = aggregate_argument(func, &batch, output_type)?;
                    let mut out = Vec::with_capacity(n);
                    for (row, &start) in partition_start.iter().enumerate() {
                        if start {
                            acc.reset();
                        }
                        acc.update_batch(&values.slice(row, 1))?;
                        out.push(acc.evaluate()?);
                    }
                    typed_values(func, &out, output_type)?
                }
                RunningState::Group(value) => {
                    let groups = groups_of(value);
                    let values = typed_values(func, &groups.values[value.index], output_type)?;
                    arrow::compute::take(&values, &groups.row_group, None)?
                }
                RunningState::Ntile { position, rows } => {
                    let counts = groups_of(rows).row_counts(rows.index)?;
                    let mut out = Vec::with_capacity(n);
                    for (&start, count) in partition_start.iter().zip(counts) {
                        if start {
                            *position = 0;
                        }
                        out.push(NtileRow {
                            position: *position,
                            partition_rows: count as u64,
                        });
                        *position += 1;
                    }
                    ntile_column(&ntile_buckets(func, &batch)?, &out)?
                }
                RunningState::PercentRank { rank, count, rows } => {
                    let counts = groups_of(rows).row_counts(rows.index)?;
                    let mut out = Vec::with_capacity(n);
                    for ((&start, &peer), rows) in
                        partition_start.iter().zip(&peer_start).zip(counts)
                    {
                        *count = if start { 1 } else { *count + 1 };
                        if peer {
                            *rank = *count;
                        }
                        out.push(percent_rank(*rank, rows));
                    }
                    Arc::new(Float64Array::from(out))
                }
                RunningState::CumeDist { through, rows } => {
                    let through = groups_of(through).row_counts(through.index)?;
                    let counts = groups_of(rows).row_counts(rows.index)?;
                    let out = through.into_iter().zip(counts);
                    Arc::new(Float64Array::from_iter_values(
                        out.map(|(through, rows)| cume_dist(through, rows)),
                    ))
                }
                RunningState::Lag(queue) => {
                    let values = typed_argument(func, &batch, output_type)?;
                    let offset = lag_offset(func, &batch)?;
                    if offset > 0 {
                        queue.push_copy(&values, first_row, &partitions, func.ignore_nulls)?;
                    }
                    let column = lag_or_lead(
                        func,
                        &batch,
                        output_type,
                        &values,
                        queue,
                        first_row,
                        &partitions,
                        |_| offset,
                    )?;
                    queue.keep_last(offset);
                    column
                }
                RunningState::Lead(cursor) => {
                    let values = typed_argument(func, &batch, output_type)?;
                    let offset = lag_offset(func, &batch)?;
                    let last_row = first_row + n as u64 - 1;
                    cursor.advance(last_row, partitions[n - 1], offset)?;
                    let column = lag_or_lead(
                        func,
                        &batch,
                        output_type,
                        &values,
                        &cursor.queue,
                        first_row,
                        &partitions,
                        |_| offset,
                    )?;
                    cursor.queue.drop_through(last_row);
                    column
                }
                RunningState::Frame(cursor) => {
                    let out = (first_row..)
                        .zip(&partitions)
                        .map(|(row, &partition)| cursor.value(row, partition))
                        .collect::<Result<Vec<_>, _>>()?;
                    typed_values(func, &out, output_type)?
                }
            };
            columns.push(column);
        }
        Ok(Some(RecordBatch::try_new(
            self.output_schema.clone(),
            columns,
        )?))
    }
}

/// `RecordBatchStream` over [`WindowState::run`].
struct WindowOutputStream {
    schema: SchemaRef,
    inner: Pin<Box<dyn Stream<Item = Result<RecordBatch, ExecutionError>> + Send>>,
}

impl Stream for WindowOutputStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner
            .as_mut()
            .poll_next(cx)
            .map(|item| item.map(|res| res.map_err(ArnebError::Execution)))
    }
}

impl RecordBatchStream for WindowOutputStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[async_trait]
impl ExecutionPlan for WindowExec {
    fn can_reexecute(&self) -> bool {
        self.child.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        let mut schema = self.child.schema();
        for f in &self.functions {
            let data_type = f.output_type(&schema);
            schema.push(ColumnInfo {
                name: f.output_name.clone(),
                data_type,
                nullable: true,
            });
        }
        schema
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let input = self.child.execute(0).await?;
        if self.functions.is_empty() {
            return Ok(input);
        }
        let output_schema = to_arrow_schema(&self.schema());
        let window = WindowState {
            functions: self.functions.clone(),
            output_types: output_schema.fields()[self.child.schema().len()..]
                .iter()
                .map(|f| f.data_type().clone())
                .collect(),
            output_schema: output_schema.clone(),
            reservation: MemoryConsumer::new("WindowExec").register(Arc::clone(&self.memory_pool)),
        };
        Ok(Box::pin(WindowOutputStream {
            schema: output_schema,
            inner: Box::pin(window.run(input)),
        }))
    }

    fn display_name(&self) -> &str {
        "WindowExec"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arneb_common::types::DataType;
    use arneb_planner::SortExpr;
    use arrow::array::{AsArray, Float64Array, StringArray};
    use arrow::datatypes::Int64Type;

    /// Replays fixed batches.
    #[derive(Debug)]
    struct BatchesInput {
        columns: Vec<ColumnInfo>,
        batches: Vec<RecordBatch>,
    }

    #[async_trait]
    impl ExecutionPlan for BatchesInput {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.columns.clone()
        }

        async fn execute(
            &self,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            Ok(arneb_common::stream::stream_from_batches(
                to_arrow_schema(&self.columns),
                self.batches.clone(),
            ))
        }

        fn display_name(&self) -> &str {
            "BatchesInput"
        }

        fn can_reexecute(&self) -> bool {
            true
        }
    }

    const NAMES: [&str; 4] = ["k", "o", "v", "d"];

    fn columns() -> Vec<ColumnInfo> {
        NAMES
            .iter()
            .zip([
                DataType::Utf8,
                DataType::Int64,
                DataType::Int64,
                DataType::Float64,
            ])
            .map(|(name, data_type)| ColumnInfo {
                name: name.to_string(),
                data_type,
                nullable: true,
            })
            .collect()
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: NAMES[index].to_string(),
            span: None,
        }
    }

    /// `rows` rows sorted by `k` (NULLs last) then `o` (NULLs last), with
    /// NULL keys, NULL and tied order values and NULL arguments; `d` is a
    /// DOUBLE whose sums depend on the order they are added in.
    fn sorted_rows(rows: usize, keys: u64) -> RecordBatch {
        sorted_rows_with(rows, keys, None)
    }

    /// [`sorted_rows`], with about half the rows in partition `hot`.
    fn sorted_rows_with(rows: usize, keys: u64, hot: Option<u64>) -> RecordBatch {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        type Row = (Option<String>, Option<i64>, Option<i64>, Option<f64>);
        let mut data: Vec<Row> = (0..rows)
            .map(|_| {
                let k = match hot {
                    Some(hot) if next() % 2 == 0 => hot,
                    _ => next() % (keys + 1),
                };
                let k = (k != keys).then(|| format!("key{k:05}"));
                let o = next() % 8;
                let o = (o != 7).then_some(o as i64);
                let v = next() % 10;
                let v = (v != 9).then_some(v as i64 - 3);
                let d = next() % 1000;
                let d = (d != 999).then_some(d as f64 * 0.1 - 33.3 + 1e-7);
                (k, o, v, d)
            })
            .collect();
        data.sort_by(|a, b| {
            let nulls_last = |x: &Option<String>, y: &Option<String>| match (x, y) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, _) => std::cmp::Ordering::Greater,
                (_, None) => std::cmp::Ordering::Less,
                (Some(x), Some(y)) => x.cmp(y),
            };
            let o_last = |x: &Option<i64>, y: &Option<i64>| match (x, y) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, _) => std::cmp::Ordering::Greater,
                (_, None) => std::cmp::Ordering::Less,
                (Some(x), Some(y)) => x.cmp(y),
            };
            nulls_last(&a.0, &b.0).then(o_last(&a.1, &b.1))
        });
        RecordBatch::try_new(
            to_arrow_schema(&columns()),
            vec![
                Arc::new(StringArray::from(
                    data.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    data.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    data.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    data.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    /// `batch` cut into batches of the given sizes, cycling.
    fn split(batch: &RecordBatch, sizes: &[usize]) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        let mut start = 0;
        let mut i = 0;
        while start < batch.num_rows() {
            let len = sizes[i % sizes.len()].min(batch.num_rows() - start);
            out.push(batch.slice(start, len));
            start += len;
            i += 1;
        }
        out
    }

    fn func(
        name: &str,
        args: Vec<PlanExpr>,
        partitioned: bool,
        ordered: bool,
        rows_frame: bool,
    ) -> WindowFunctionDef {
        WindowFunctionDef {
            name: name.to_string(),
            args,
            partition_by: if partitioned { vec![col(0)] } else { vec![] },
            order_by: if ordered {
                vec![SortExpr {
                    expr: col(1),
                    asc: true,
                    nulls_first: false,
                }]
            } else {
                vec![]
            },
            frame: if rows_frame {
                WindowFrame::Rows
            } else {
                WindowFrame::Range
            },
            ignore_nulls: false,
            distinct: false,
            arg_order: vec![],
            output_name: format!("{name}_{rows_frame}"),
        }
    }

    /// One OVER spec per set, as `plan_windows` groups them.
    fn specs() -> Vec<Vec<WindowFunctionDef>> {
        let all = |partitioned: bool, ordered: bool| {
            vec![
                func("ROW_NUMBER", vec![], partitioned, ordered, false),
                func("RANK", vec![], partitioned, ordered, false),
                func("DENSE_RANK", vec![], partitioned, ordered, false),
                func("SUM", vec![col(2)], partitioned, ordered, false),
                func("SUM", vec![col(2)], partitioned, ordered, true),
                func("AVG", vec![col(2)], partitioned, ordered, false),
                func("COUNT", vec![col(2)], partitioned, ordered, false),
                func("COUNT", vec![], partitioned, ordered, true),
                func("MIN", vec![col(2)], partitioned, ordered, false),
                func("MAX", vec![col(2)], partitioned, ordered, true),
                func("SUM", vec![col(3)], partitioned, ordered, false),
                func("SUM", vec![col(3)], partitioned, ordered, true),
                func("AVG", vec![col(3)], partitioned, ordered, true),
                func("MIN", vec![col(3)], partitioned, ordered, false),
            ]
        };
        let mut others = all(true, true);
        others.truncate(8);
        others.extend([
            func("STDDEV", vec![col(3)], true, true, false),
            func("VAR_POP", vec![col(2)], true, true, true),
            func("MAX_BY", vec![col(3), col(2)], true, true, false),
            func("MIN_BY", vec![col(2), col(3)], true, true, true),
            func("ARBITRARY", vec![col(2)], true, true, true),
        ]);
        vec![
            all(true, true),
            all(true, false),
            all(false, true),
            all(false, false),
            others,
        ]
    }

    /// The functions that read other rows of the partition or its row count,
    /// and frames of the whole partition.
    fn navigation_specs(partitioned: bool, ordered: bool) -> Vec<Vec<WindowFunctionDef>> {
        let f = |name: &str, args: Vec<PlanExpr>, frame: WindowFrame, ignore_nulls: bool| {
            let mut f = func(name, args, partitioned, ordered, false);
            f.frame = frame;
            f.ignore_nulls = ignore_nulls;
            f
        };
        let int = |v: i64| PlanExpr::Literal {
            value: ScalarValue::Int64(v),
            span: None,
        };
        use WindowFrame::{Partition, Range, Rows};
        let mut lags = Vec::new();
        let mut leads = Vec::new();
        for ignore_nulls in [false, true] {
            for offset in [0, 1, 3, 2_000] {
                let args = vec![col(2), int(offset), int(-1)];
                lags.push(f("LAG", args.clone(), Range, ignore_nulls));
                leads.push(f("LEAD", args, Range, ignore_nulls));
            }
        }
        let mut edges = Vec::new();
        for frame in [Range, Rows, Partition] {
            for ignore_nulls in [false, true] {
                edges.push(f("FIRST_VALUE", vec![col(2)], frame, ignore_nulls));
                edges.push(f("LAST_VALUE", vec![col(2)], frame, ignore_nulls));
                for position in [1, 2_500, i64::MAX] {
                    let args = vec![col(2), int(position)];
                    edges.push(f("NTH_VALUE", args, frame, ignore_nulls));
                }
            }
        }
        let partition = vec![
            f("NTILE", vec![int(7)], Range, false),
            f("NTILE", vec![int(50_000)], Range, false),
            f("PERCENT_RANK", vec![], Range, false),
            f("CUME_DIST", vec![], Range, false),
            f("SUM", vec![col(3)], Partition, false),
            f("SUM", vec![col(3)], Range, false),
            f("COUNT", vec![], Partition, false),
            f("LAG", vec![col(0)], Range, false),
            f("LAST_VALUE", vec![col(0)], Partition, false),
        ];
        vec![lags, leads, edges, partition]
    }

    /// Frames with an end some rows from the current one, short and longer
    /// than [`sliding`] adds up row by row.
    fn frame_specs(partitioned: bool, ordered: bool) -> Vec<Vec<WindowFunctionDef>> {
        [
            (Some(-6), Some(0)),
            (Some(-1), Some(1)),
            (Some(-300), Some(5)),
            (Some(-100), Some(-3)),
            (Some(2), Some(90)),
            (Some(3), Some(1)),
            (Some(-1_000_000), Some(0)),
            (None, Some(-2)),
            (None, Some(70)),
            (Some(0), None),
            (Some(-80), None),
            (Some(4), None),
        ]
        .into_iter()
        .map(|(start, end)| {
            let f = |name: &str, args: Vec<PlanExpr>, ignore_nulls: bool| {
                let mut f = func(name, args, partitioned, ordered, false);
                f.frame = WindowFrame::RowsBetween { start, end };
                f.ignore_nulls = ignore_nulls;
                f
            };
            let position = |v: i64| PlanExpr::Literal {
                value: ScalarValue::Int64(v),
                span: None,
            };
            vec![
                f("SUM", vec![col(2)], false),
                f("AVG", vec![col(3)], false),
                f("COUNT", vec![], false),
                f("COUNT", vec![col(2)], false),
                f("MIN", vec![col(2)], false),
                f("MAX", vec![col(3)], false),
                f("FIRST_VALUE", vec![col(2)], false),
                f("LAST_VALUE", vec![col(2)], true),
                f("MAX_BY", vec![col(3), col(2)], false),
                f("ARBITRARY", vec![col(2)], false),
                f("NTH_VALUE", vec![col(2), position(2)], false),
                f("NTH_VALUE", vec![col(2), position(40)], true),
            ]
        })
        .collect()
    }

    /// Each frame's rows given to an accumulator, one frame at a time.
    #[test]
    fn frames_match_a_row_by_row_computation() {
        // Whole numbers, so that a sum does not depend on the order.
        let whole = |batch: RecordBatch| {
            let mut columns = batch.columns().to_vec();
            let whole = arrow::compute::cast(&columns[3], &ArrowDataType::Int64).unwrap();
            columns[3] = arrow::compute::cast(&whole, &ArrowDataType::Float64).unwrap();
            RecordBatch::try_new(batch.schema(), columns).unwrap()
        };
        let input = whole(sorted_rows(1_500, 6));
        for (partitioned, ordered) in [(true, true), (false, false)] {
            for functions in frame_specs(partitioned, ordered) {
                let out = reference(&functions, &input);
                let ids = partition_ids(&functions[0].partition_by, &input).unwrap();
                for (func, column) in functions.iter().zip(&out.columns()[NAMES.len()..]) {
                    let WindowFrame::RowsBetween { start, end } = func.frame else {
                        unreachable!()
                    };
                    let values = aggregate_argument(func, &input, column.data_type()).unwrap();
                    let mut expected = Vec::new();
                    for (from, to) in partition_runs(&ids) {
                        for row in from as i64..to as i64 {
                            let clamp = |r: i64| r.clamp(from as i64, to as i64) as usize;
                            let first = start.map_or(from, |s| clamp(row + s));
                            let last = end.map_or(to, |e| clamp(row + e + 1));
                            let mut acc = window_accumulator(func).unwrap();
                            let rows = last.saturating_sub(first);
                            acc.update_batch(&values.slice(first.min(last), rows))
                                .unwrap();
                            expected.push(acc.evaluate().unwrap());
                        }
                    }
                    let expected = typed_values(func, &expected, column.data_type()).unwrap();
                    assert_eq!(column, &expected, "{} {}", func.name, func.frame);
                }
            }
        }
    }

    /// The aggregates that read a frame anew, over every kind of frame.
    #[test]
    fn growing_aggregates_match_their_definition() {
        let input = sorted_rows(400, 4);
        let specs = frame_specs(true, true);
        let frames = specs.iter().map(|functions| functions[0].frame);
        let defaults = [
            WindowFrame::Range,
            WindowFrame::Rows,
            WindowFrame::Partition,
        ];
        for frame in frames.chain(defaults) {
            let f = |name: &str, args: Vec<PlanExpr>, distinct: bool, keys: usize| {
                let mut f = func(name, args, true, true, false);
                f.frame = frame;
                f.distinct = distinct;
                f.arg_order = vec![(false, true); keys];
                f
            };
            let functions = vec![
                f("COUNT", vec![col(2)], true, 0),
                f("SUM", vec![col(2)], true, 0),
                f("APPROX_DISTINCT", vec![col(2)], false, 0),
                f("ARRAY_AGG", vec![col(2)], false, 0),
                f("ARRAY_AGG", vec![col(2)], true, 0),
                f("ARRAY_AGG", vec![col(2), col(3), col(2)], false, 2),
            ];
            assert!(functions.iter().all(|f| !can_spill(f)));
            let out = reference(&functions, &input);
            let ids = partition_ids(&functions[0].partition_by, &input).unwrap();
            let peers = order_changes(&functions[0], &input, &mut Vec::new()).unwrap();
            for (func, column) in functions.iter().zip(&out.columns()[NAMES.len()..]) {
                let values = aggregate_argument(func, &input, column.data_type()).unwrap();
                let mut expected = Vec::new();
                for (from, to) in partition_runs(&ids) {
                    for row in from..to {
                        let at = |o: i64| (row as i64 + o).clamp(from as i64, to as i64) as usize;
                        let (first, last) = match frame {
                            WindowFrame::RowsBetween { start, end } => {
                                (start.map_or(from, at), end.map_or(to, |e| at(e + 1)))
                            }
                            WindowFrame::Rows => (from, row + 1),
                            WindowFrame::Range => {
                                (from, (row + 1..to).find(|&i| peers[i]).unwrap_or(to))
                            }
                            _ => (from, to),
                        };
                        let rows = last.saturating_sub(first);
                        let mut acc = window_accumulator(func).unwrap();
                        acc.update_batch(&values.slice(first.min(last), rows))
                            .unwrap();
                        expected.push(acc.evaluate().unwrap());
                    }
                }
                let expected = typed_values(func, &expected, column.data_type()).unwrap();
                assert_eq!(column, &expected, "{} {frame}", func.name);
            }
        }
    }

    /// An array for each row of a partition is more than the pool has.
    #[tokio::test]
    async fn the_state_of_a_growing_aggregate_is_reserved() {
        let input = sorted_rows(4_000, 1);
        for frame in [WindowFrame::Range, WindowFrame::Partition] {
            let mut function = func("ARRAY_AGG", vec![col(2)], true, true, false);
            function.frame = frame;
            let pool = Arc::new(GreedyMemoryPool::new(4 << 20));
            let error = run(&[function], split(&input, &[1_000]), pool.clone())
                .await
                .unwrap_err();
            assert!(
                arneb_common::error::is_resource_exhausted(&error),
                "{error}"
            );
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// `RANGE` and `GROUPS` frames over `o`, by their definition.
    #[test]
    fn range_and_groups_frames_match_their_definition() {
        use arneb_sql_parser::ast::{RangeBound, RangeOffset};
        let input = sorted_rows(700, 4);
        let keys = input.column(1).as_primitive::<Int64Type>();
        let key = |row: usize| keys.is_valid(row).then(|| keys.value(row));
        let offset = |value| RangeBound::Offset(RangeOffset::Number { value, scale: 0 });
        let ends = [
            None,
            Some(-9),
            Some(-2),
            Some(-1),
            Some(0),
            Some(1),
            Some(3),
        ];
        for (start, end) in ends.iter().flat_map(|&s| ends.iter().map(move |&e| (s, e))) {
            let range = |end: Option<i64>| match end {
                None => RangeBound::Unbounded,
                Some(0) => RangeBound::CurrentRow,
                Some(n) => offset(n),
            };
            for frame in [
                WindowFrame::GroupsBetween { start, end },
                WindowFrame::RangeBetween {
                    start: range(start),
                    end: range(end),
                },
            ] {
                let functions = [
                    ("SUM", vec![col(2)]),
                    ("COUNT", vec![]),
                    ("LAST_VALUE", vec![col(2)]),
                    (
                        "NTH_VALUE",
                        vec![
                            col(2),
                            PlanExpr::Literal {
                                value: ScalarValue::Int64(3),
                                span: None,
                            },
                        ],
                    ),
                ]
                .map(|(name, args)| WindowFunctionDef {
                    frame,
                    ..func(name, args, true, true, false)
                });
                let out = reference(&functions, &input);
                let ids = partition_ids(&functions[0].partition_by, &input).unwrap();
                let mut expected = vec![Vec::new(); functions.len()];
                for (from, to) in partition_runs(&ids) {
                    // The rank of each row's group of peers.
                    let mut group = vec![0i64; to - from];
                    for i in 1..group.len() {
                        let same = key(from + i) == key(from + i - 1);
                        group[i] = group[i - 1] + i64::from(!same);
                    }
                    for row in from..to {
                        let distance = |other: usize| match frame {
                            WindowFrame::GroupsBetween { .. } => {
                                group[other - from] - group[row - from]
                            }
                            // NULL is as far as can be, and sorted last.
                            _ => match (key(other), key(row)) {
                                (Some(other), Some(row)) => other - row,
                                (other, row) => {
                                    1_000 * (i64::from(other.is_none()) - i64::from(row.is_none()))
                                }
                            },
                        };
                        // A NULL is at no distance but its own place.
                        let by_place =
                            key(row).is_none() && matches!(frame, WindowFrame::RangeBetween { .. });
                        let within = |other: &usize| {
                            let end_of = |n: i64| if by_place { 0 } else { n };
                            start.is_none_or(|n| distance(*other) >= end_of(n))
                                && end.is_none_or(|n| distance(*other) <= end_of(n))
                        };
                        let rows: Vec<u32> =
                            (from..to).filter(within).map(|row| row as u32).collect();
                        let rows = UInt32Array::from(rows);
                        for (func, expected) in functions.iter().zip(&mut expected) {
                            let values =
                                aggregate_argument(func, &input, &ArrowDataType::Int64).unwrap();
                            let values = arrow::compute::take(&values, &rows, None).unwrap();
                            let mut acc = window_accumulator(func).unwrap();
                            acc.update_batch(&values).unwrap();
                            expected.push(acc.evaluate().unwrap());
                        }
                    }
                }
                let columns = functions.iter().zip(&out.columns()[NAMES.len()..]);
                for ((func, column), expected) in columns.zip(&expected) {
                    let expected = typed_values(func, expected, column.data_type()).unwrap();
                    assert_eq!(column, &expected, "{} {}", func.name, func.frame);
                }
            }
        }
    }

    /// Frames larger and smaller than a batch, over partitions that do not
    /// fit in memory.
    #[tokio::test]
    async fn frames_spill_and_match() {
        let input = sorted_rows(90_000, 1);
        for functions in frame_specs(true, true) {
            let (start, end) = match functions[0].frame {
                WindowFrame::RowsBetween { start, end } => (start, end),
                _ => unreachable!(),
            };
            // One holds the whole partition, and one cannot be spilled.
            if end.is_none() || start.is_some_and(|s| s < -1_000) {
                continue;
            }
            let (spilled, refused): (Vec<_>, Vec<_>) = functions.into_iter().partition(can_spill);
            let nth_only = refused.iter().all(|f| f.name == "NTH_VALUE");
            assert!(nth_only && refused.is_empty() == start.is_none());
            for functions in spilled.chunks(2) {
                assert_spills_and_matches(functions, &input, &[1_000], 5 << 19).await;
            }
        }
        // A frame to the end, one of GROUPS, an NTH_VALUE in a frame whose start moves, and
        // one at a position that is not the same for every row.
        let by_row = func("NTH_VALUE", vec![col(2), col(2)], true, true, false);
        for function in [
            frame_specs(true, true)[9][0].clone(),
            WindowFunctionDef {
                frame: WindowFrame::GroupsBetween {
                    start: Some(-1),
                    end: Some(0),
                },
                ..func("SUM", vec![col(2)], true, true, false)
            },
            frame_specs(true, true)[0][10].clone(),
            by_row,
        ] {
            let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
            let error = run(&[function], split(&input, &[1_000]), pool.clone())
                .await
                .unwrap_err();
            assert!(arneb_common::error::is_resource_exhausted(&error));
            assert!(error.to_string().contains("cannot be spilled"), "{error}");
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// The values of LAG and LEAD, looked up row by row.
    #[test]
    fn lag_and_lead_match_a_row_by_row_lookup() {
        let input = sorted_rows(3_000, 40);
        let values = input.column(2).as_primitive::<Int64Type>();
        for functions in navigation_specs(true, true).into_iter().take(2) {
            let out = reference(&functions, &input);
            let ids = partition_ids(&functions[0].partition_by, &input).unwrap();
            for (func, column) in functions.iter().zip(&out.columns()[NAMES.len()..]) {
                let offset = lag_offset(func, &input).unwrap();
                let step = if func.name == "LAG" { -1i64 } else { 1 };
                let expected: Int64Array = (0..input.num_rows())
                    .map(|row| {
                        let (mut at, mut left) = (row as i64, offset);
                        while left > 0 {
                            at += step;
                            if at < 0 || ids.get(at as usize) != Some(&ids[row]) {
                                return Some(-1);
                            }
                            if !func.ignore_nulls || values.is_valid(at as usize) {
                                left -= 1;
                            }
                        }
                        values
                            .is_valid(at as usize)
                            .then(|| values.value(at as usize))
                    })
                    .collect();
                assert_eq!(
                    column.as_primitive::<Int64Type>(),
                    &expected,
                    "{} {offset} ignore_nulls {}",
                    func.name,
                    func.ignore_nulls
                );
            }
        }
    }

    #[test]
    fn ntile_sizes_differ_by_at_most_one() {
        let ntile = |rows: u64, buckets: i64| -> Vec<i64> {
            let places: Vec<NtileRow> = (0..rows)
                .map(|position| NtileRow {
                    position,
                    partition_rows: rows,
                })
                .collect();
            let buckets: ArrayRef = Arc::new(Int64Array::from(vec![buckets; rows as usize]));
            let column = ntile_column(&buckets, &places).unwrap();
            column.as_primitive::<Int64Type>().values().to_vec()
        };
        assert_eq!(ntile(7, 3), [1, 1, 1, 2, 2, 3, 3]);
        assert_eq!(ntile(6, 3), [1, 1, 2, 2, 3, 3]);
        assert_eq!(ntile(2, 5), [1, 2]);
        assert_eq!(ntile(3, 1), [1, 1, 1]);
    }

    /// The operator before streaming: the whole input as one batch.
    fn reference(functions: &[WindowFunctionDef], input: &RecordBatch) -> RecordBatch {
        let exec = WindowExec::new(
            Arc::new(BatchesInput {
                columns: columns(),
                batches: vec![],
            }),
            functions.to_vec(),
            Arc::new(GreedyMemoryPool::new(usize::MAX)),
        );
        let schema = to_arrow_schema(&exec.schema());
        let ids = partition_ids(&functions[0].partition_by, input).unwrap();
        let mut columns = input.columns().to_vec();
        for (func, field) in functions.iter().zip(&schema.fields()[NAMES.len()..]) {
            columns.push(
                compute_window_function(func, input, &ids, field.data_type(), &mut |_| Ok(()))
                    .unwrap(),
            );
        }
        RecordBatch::try_new(schema, columns).unwrap()
    }

    async fn run(
        functions: &[WindowFunctionDef],
        batches: Vec<RecordBatch>,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        let exec = WindowExec::new(
            Arc::new(BatchesInput {
                columns: columns(),
                batches,
            }),
            functions.to_vec(),
            pool,
        );
        arneb_common::stream::collect_stream(exec.execute(0).await?).await
    }

    fn concat(batches: &[RecordBatch], schema: &SchemaRef) -> RecordBatch {
        arrow::compute::concat_batches(schema, batches).unwrap()
    }

    #[tokio::test]
    async fn streaming_matches_whole_input_for_any_batching() {
        // 30k rows: a whole-input batch is computed in several chunks.
        let input = sorted_rows(30_000, 37);
        let navigation = [(true, true), (false, true), (true, false)];
        let navigation = navigation.map(|(p, o)| navigation_specs(p, o));
        for functions in specs()
            .into_iter()
            .chain(navigation.into_iter().flatten())
            .chain(frame_specs(true, true).into_iter().step_by(4))
        {
            let expected = reference(&functions, &input);
            for sizes in [&[30_000][..], &[1], &[7, 1, 300], &[1024], &[9000, 3]] {
                let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
                let out = run(&functions, split(&input, sizes), pool.clone())
                    .await
                    .unwrap();
                assert_eq!(
                    concat(&out, &expected.schema()),
                    expected,
                    "spec {:?} batches {sizes:?}",
                    functions[0].partition_by.len()
                );
                assert_eq!(pool.reserved(), 0, "reservation returns to zero");
            }
        }
    }

    #[tokio::test]
    async fn empty_input_yields_no_rows() {
        for functions in specs() {
            let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
            let out = run(&functions, vec![], pool.clone()).await.unwrap();
            assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// Rows that must be told apart, each once: two equal rows of them would
    /// make every check below fail.
    fn distinct_keys() -> Vec<ArrayRef> {
        use arrow::array::{Int32Array, ListArray, StructArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        let text = |values: Vec<Option<&str>>| Arc::new(StringArray::from(values)) as ArrayRef;
        // [], [NULL], [''], ['a, b'], ['a', 'b'], ['NULL'], NULL
        let values = text(vec![
            None,
            Some(""),
            Some("a, b"),
            Some("a"),
            Some("b"),
            Some("NULL"),
        ]);
        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", arrow::datatypes::DataType::Utf8, true)),
            OffsetBuffer::from_lengths([0, 1, 1, 1, 2, 1, 0]),
            values,
            Some(NullBuffer::from(vec![
                true, true, true, true, true, true, false,
            ])),
        ));
        // (NULL, 1), ('', 1), ('', NULL), (NULL, NULL), NULL, ('a, n: 1', 2), ('a', 1)
        let columns = vec![
            text(vec![
                None,
                Some(""),
                Some(""),
                None,
                None,
                Some("a, n: 1"),
                Some("a"),
            ]),
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(1),
                None,
                None,
                None,
                Some(2),
                Some(1),
            ])) as ArrayRef,
        ];
        let fields = arrow::datatypes::Fields::from(vec![
            Field::new("s", arrow::datatypes::DataType::Utf8, true),
            Field::new("n", arrow::datatypes::DataType::Int32, true),
        ]);
        let row: ArrayRef = Arc::new(StructArray::new(
            fields,
            columns,
            Some(NullBuffer::from(vec![
                true, true, true, true, false, true, true,
            ])),
        ));
        // Lists of lists: [], [[]], [[NULL]], [[''], []], [[], ['']], NULL
        let inner = ListArray::new(
            Arc::new(Field::new("item", arrow::datatypes::DataType::Utf8, true)),
            OffsetBuffer::from_lengths([0, 1, 1, 0, 0, 1]),
            text(vec![None, Some(""), Some("")]),
            None,
        );
        let lists: ArrayRef = Arc::new(ListArray::new(
            Arc::new(Field::new("item", inner.data_type().clone(), true)),
            OffsetBuffer::from_lengths([0, 1, 1, 2, 2, 0]),
            Arc::new(inner),
            Some(NullBuffer::from(vec![true, true, true, true, true, false])),
        ));
        vec![
            list,
            row,
            lists,
            text(vec![None, Some(""), Some("NULL"), Some("a")]),
            Arc::new(Float64Array::from(vec![
                None,
                Some(0.0),
                Some(f64::NAN),
                Some(1.5),
            ])),
        ]
    }

    /// A row's partition is told by its values, not by how they print:
    /// `[]`, `[NULL]` and `['']` print alike.
    #[test]
    fn partitions_and_peers_are_told_apart_by_value() {
        let ids = |keys: &[ArrayRef]| compute_partition_ids(keys, keys[0].len()).unwrap();
        // Whether a row of `left` and a row of the next batch are peers.
        let peers = |left: &ArrayRef, a: usize, right: &ArrayRef, b: usize| {
            let mut previous = Vec::new();
            key_changes(&[left.slice(a, 1)], 1, &mut previous).unwrap();
            !key_changes(&[right.slice(b, 1)], 1, &mut previous).unwrap()[0]
        };
        for keys in distinct_keys() {
            let name = keys.data_type().to_string();
            let rows = keys.len();
            let expected = ids(std::slice::from_ref(&keys));
            for a in 0..rows {
                for b in 0..rows {
                    assert_eq!(expected[a] == expected[b], a == b, "{name}: rows {a}, {b}");
                    assert_eq!(peers(&keys, a, &keys, b), a == b, "{name}: peers {a}, {b}");
                }
            }
            // The same values in another batch, cut out of a longer one, and
            // together with a second key.
            let twice = arrow::compute::concat(&[&keys, &keys]).unwrap();
            let again = twice.slice(rows, rows);
            assert_eq!(ids(std::slice::from_ref(&again)), expected, "{name}");
            assert_eq!(
                ids(&[twice.slice(rows + 1, rows - 1)]),
                expected[1..],
                "{name}"
            );
            for row in 0..rows {
                assert!(
                    peers(&keys, row, &again, row),
                    "{name}: row {row} in another batch"
                );
            }
            let pairs = ids(&[keys.clone(), again]);
            let distinct: std::collections::HashSet<_> = pairs.iter().collect();
            assert_eq!(distinct.len(), rows, "{name}: two keys");
        }
    }

    /// Neighbours are compared across the chunks a large batch is encoded in,
    /// and the last row is kept for the next batch.
    #[test]
    fn peers_across_chunks_and_batches() {
        let rows = 2 * COALESCE_TARGET_ROWS + 3;
        let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..rows as i64).map(|row| (row + 1) / 5),
        ));
        let changed = |sizes: &[usize]| {
            let (mut out, mut previous, mut start, mut i) = (Vec::new(), Vec::new(), 0, 0);
            while start < rows {
                let n = sizes[i % sizes.len()].min(rows - start);
                out.extend(key_changes(&[keys.slice(start, n)], n, &mut previous).unwrap());
                (start, i) = (start + n, i + 1);
            }
            out
        };
        let expected: Vec<bool> = (0..rows)
            .map(|row| row == 0 || (row + 1) % 5 == 0)
            .collect();
        assert_eq!(changed(&[rows]), expected);
        assert_eq!(changed(&[1, 7, 4096]), expected);
        // Both zeros are one value, and so are all NaNs.
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![0.0, -0.0, f64::NAN, -f64::NAN]));
        assert_eq!(
            key_changes(&[floats], 4, &mut Vec::new()).unwrap(),
            [true, false, true, false]
        );
    }

    #[test]
    fn partition_boundaries() {
        assert_eq!(last_partition_start(&[1, 1, 2, 2], None), Some(2));
        assert_eq!(last_partition_start(&[1, 1], None), None);
        assert_eq!(last_partition_start(&[1, 1], Some(1)), None);
        assert_eq!(last_partition_start(&[1, 1], Some(2)), Some(0));
        assert_eq!(chunk_end(&[1, 1, 1, 2, 2, 3], 0, 2), 3);
        assert_eq!(chunk_end(&[1, 1, 1, 2, 2, 3], 3, 2), 5);
        assert_eq!(chunk_end(&[1, 1, 1], 0, 1), 3);
    }

    #[tokio::test]
    async fn reservation_tracks_held_rows_and_returns_to_zero() {
        let input = sorted_rows(200_000, 10_000);
        let functions = &specs()[0];
        let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let exec = WindowExec::new(
            Arc::new(BatchesInput {
                columns: columns(),
                batches: split(&input, &[4_000]),
            }),
            functions.clone(),
            pool.clone(),
        );
        let mut stream = exec.execute(0).await.unwrap();
        let first = stream.next().await.unwrap().unwrap();
        // While the consumer holds an output batch, the input batch it came from
        // and the open partition are reserved.
        assert!(pool.reserved() >= input_bytes(&input.slice(0, 4_000)));
        drop(first);
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        assert_eq!(pool.reserved(), 0);
        // Streaming: the peak is a few batches, not the whole input.
        let peak = pool.reserved_peak();
        assert!(peak > 0);
        assert!(
            peak < record_batch_bytes(&input) / 2,
            "peak {peak} vs input {}",
            record_batch_bytes(&input)
        );
        drop(stream);
    }

    /// Output batches never share an allocation: consumers that size a
    /// batch by its allocations (output buffers, collecting operators)
    /// would otherwise count a shared input batch once per output batch.
    #[tokio::test]
    async fn output_batches_do_not_share_allocations() {
        let one = |b: &RecordBatch| {
            let all = UInt32Array::from_iter_values(0..b.num_rows() as u32);
            arrow::compute::take_record_batch(b, &all).unwrap()
        };
        for (keys, size) in [(300, 1_500), (10, 1_500), (300, 20_000)] {
            let input = sorted_rows(20_000, keys);
            let batches: Vec<RecordBatch> = split(&input, &[size]).iter().map(one).collect();
            for functions in specs() {
                let pool = Arc::new(GreedyMemoryPool::new(usize::MAX));
                let out = run(&functions, batches.clone(), pool).await.unwrap();
                let separate: usize = out.iter().map(record_batch_bytes).sum();
                let mut sizer = arneb_common::memory_pool::BatchMemorySizer::default();
                let shared: usize = out.iter().map(|b| sizer.add(b)).sum();
                assert_eq!(separate, shared, "keys {keys} batch {size}");
            }
        }
    }

    /// Runs `functions` over `input` cut into batches of `sizes` under a
    /// pool of `cap` bytes. With spilling forbidden the run must fail with
    /// a clear `ResourceExhausted` (so the cap does force a spill); with
    /// spilling it must give exactly the uncapped result, in batches that
    /// share no allocation, and the pool must return to zero both times.
    async fn assert_spills_and_matches(
        functions: &[WindowFunctionDef],
        input: &RecordBatch,
        sizes: &[usize],
        cap: usize,
    ) {
        let what = format!(
            "partitioned {} ordered {} batches {sizes:?} cap {cap}",
            !functions[0].partition_by.is_empty(),
            !functions[0].order_by.is_empty()
        );
        let batches = split(input, sizes);
        {
            let _guard = crate::spill::forbid_spill_writes_for_test();
            let pool = Arc::new(GreedyMemoryPool::new(cap));
            let err = run(functions, batches.clone(), pool.clone())
                .await
                .expect_err(&format!("the cap must force a spill: {what}"));
            let msg = err.to_string();
            assert!(
                arneb_common::error::is_resource_exhausted(&err),
                "{what}: {msg}"
            );
            assert!(msg.contains("WindowExec could not reserve"), "{msg}");
            assert!(msg.contains("spilling it failed"), "{msg}");
            assert_eq!(pool.reserved(), 0, "released on failure: {what}");
        }
        let expected = reference(functions, input);
        let pool = Arc::new(GreedyMemoryPool::new(cap));
        let out = run(functions, batches, pool.clone()).await.unwrap();
        assert_eq!(concat(&out, &expected.schema()), expected, "{what}");
        assert_eq!(pool.reserved(), 0, "reservation returns to zero: {what}");
        assert!(pool.reserved_peak() <= cap);
        let separate: usize = out.iter().map(record_batch_bytes).sum();
        let mut sizer = arneb_common::memory_pool::BatchMemorySizer::default();
        let shared: usize = out.iter().map(|b| sizer.add(b)).sum();
        assert_eq!(
            separate, shared,
            "output batches share no allocation: {what}"
        );
    }

    /// Every function and frame kind, with and without PARTITION BY and
    /// ORDER BY, on partitions larger than the cap: spilled and computed
    /// by streaming, identical to the uncapped result (ties, NULL keys,
    /// NULL order values and arguments, DOUBLE sums).
    #[tokio::test]
    async fn partitions_larger_than_the_cap_spill_and_match() {
        // A few partitions of ~15k rows each. A read-back batch holds up
        // to `COALESCE_TARGET_ROWS` rows (about 2 MiB with the read-ahead
        // batch); a partition needs about twice that in memory.
        let input = sorted_rows(60_000, 3);
        for functions in specs() {
            // Small batches: the open partition stops fitting.
            assert_spills_and_matches(&functions, &input, &[1_000], 5 << 19).await;
            assert_spills_and_matches(&functions, &input, &[7, 1, 300], 5 << 19).await;
            // One sorted batch holding the whole input (an in-memory
            // sort) does not fit at all.
            assert_spills_and_matches(&functions, &input, &[60_000], 5 << 19).await;
            // Two batches that fit, but not their window columns.
            assert_spills_and_matches(&functions, &input, &[30_000], 3 << 20).await;
        }
    }

    /// The same for LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE, NTILE,
    /// PERCENT_RANK, CUME_DIST and frames of the whole partition, whose values can come from other batches of the
    /// file.
    #[tokio::test]
    async fn navigation_functions_spill_and_match() {
        let input = sorted_rows(90_000, 1);
        for (partitioned, ordered) in [(true, true), (false, true), (true, false)] {
            for functions in navigation_specs(partitioned, ordered) {
                // Each LEAD reads ahead on its own.
                for functions in functions.chunks(4) {
                    assert_spills_and_matches(functions, &input, &[1_000], 5 << 19).await;
                }
            }
        }
    }

    /// One huge partition among small ones: the small ones are computed
    /// in memory, the huge one spills, and the operator goes back to
    /// memory for the partitions after it.
    #[tokio::test]
    async fn one_large_partition_spills_and_the_rest_stay_in_memory() {
        let input = sorted_rows_with(60_000, 40, Some(17));
        for functions in specs()
            .into_iter()
            .filter(|f| !f[0].partition_by.is_empty())
        {
            for sizes in [&[1_000][..], &[333, 4_000]] {
                assert_spills_and_matches(&functions, &input, sizes, 5 << 19).await;
            }
        }
    }

    #[tokio::test]
    async fn capped_partitions_stream_and_one_unbounded_partition_spills() {
        let input = sorted_rows(40_000, 2_000);
        let batches = split(&input, &[2_000]);
        let batch_bytes = input_bytes(&batches[0]);
        let cap = 12 * batch_bytes;
        assert!(cap < record_batch_bytes(&input));

        // Many small partitions: held one at a time, so the query fits
        // without spilling.
        let functions = &specs()[0];
        let pool = Arc::new(GreedyMemoryPool::new(cap));
        let out = {
            let _guard = crate::spill::forbid_spill_writes_for_test();
            run(functions, batches.clone(), pool.clone()).await.unwrap()
        };
        let expected = reference(functions, &input);
        assert_eq!(concat(&out, &expected.schema()), expected);
        assert_eq!(pool.reserved(), 0);

        // No PARTITION BY: the whole input is one partition and does not
        // fit, so it spills instead of growing past the cap.
        assert_spills_and_matches(&specs()[2], &input, &[2_000], cap).await;
        assert_spills_and_matches(&specs()[3], &input, &[2_000], cap).await;
    }

    /// The operator infers the type of its functions' arguments while it
    /// runs, on the 2 MiB of a test thread, like those of a server.
    #[tokio::test]
    async fn a_function_with_a_deep_argument_runs() {
        let plus = |left, value| PlanExpr::BinaryOp {
            left: Box::new(left),
            op: arneb_sql_parser::ast::BinaryOp::Plus,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int64(value),
                span: None,
            }),
            span: None,
        };
        let levels = 3000;
        let deep = (0..levels).fold(col(2), |sum, _| plus(sum, 1));
        let sum = |argument| [func("SUM", vec![argument], true, true, true)];
        let input = sorted_rows(1_000, 7);
        let expected = reference(&sum(plus(col(2), levels)), &input);
        let out = run(
            &sum(deep),
            vec![input],
            Arc::new(GreedyMemoryPool::new(usize::MAX)),
        )
        .await
        .unwrap();
        assert_eq!(concat(&out, &expected.schema()), expected);
    }

    /// Another consumer holds the pool past its cap with reservations that
    /// do not fail (a scan still reading other UNION branches): every
    /// partition spills on its first input batch, and its read-back
    /// batches, under [`SPILLED_BATCH_FLOOR`], are forced instead of
    /// failing the query right after the spill (TPC-DS q49 at 96 MiB).
    #[tokio::test]
    async fn spilled_batches_under_the_floor_are_forced_past_a_full_pool() {
        let input = sorted_rows(4_000, 40);
        let batches = split(&input, &[100]);
        let cap = 64 << 10;
        for functions in specs() {
            let pool = Arc::new(GreedyMemoryPool::new(cap));
            let mut hog = MemoryConsumer::new("ParquetScan").register(pool.clone());
            hog.grow(2 * cap);
            let held = pool.reserved();
            {
                let _guard = crate::spill::forbid_spill_writes_for_test();
                let err = run(&functions, batches.clone(), pool.clone())
                    .await
                    .expect_err("a full pool must force a spill");
                assert!(err.to_string().contains("spilling it failed"), "{err}");
                assert_eq!(pool.reserved(), held);
            }
            let out = run(&functions, batches.clone(), pool.clone())
                .await
                .unwrap();
            let expected = reference(&functions, &input);
            assert_eq!(concat(&out, &expected.schema()), expected);
            assert_eq!(pool.reserved(), held, "only the hog is left reserved");
            assert!(
                pool.reserved_peak() <= held + SPILLED_BATCH_FLOOR,
                "forced no further than the floor"
            );
            hog.free();
        }
    }

    /// A read-back batch past the forced floor that does not fit either
    /// fails with a clear error, and releases everything.
    #[tokio::test]
    async fn a_cap_below_one_batch_fails_clearly() {
        // Two partitions of 20k rows: a read-back batch holds
        // `COALESCE_TARGET_ROWS` rows, past `SPILLED_BATCH_FLOOR`.
        let input = sorted_rows(40_000, 2);
        let pool = Arc::new(GreedyMemoryPool::new(4 << 10));
        let err = run(&specs()[2], split(&input, &[1_000]), pool.clone())
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(arneb_common::error::is_resource_exhausted(&err), "{msg}");
        assert!(
            msg.contains("WindowExec could not reserve")
                && msg.contains("spilled window partition"),
            "{msg}"
        );
        assert_eq!(pool.reserved(), 0);
    }
}
