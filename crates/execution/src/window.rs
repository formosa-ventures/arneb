//! Window function physical operator.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, ScalarValue};
use arneb_planner::{PlanExpr, WindowFunctionDef};
use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use futures::{Stream, StreamExt};

use crate::aggregate::{create_accumulator, Accumulator};
use crate::expression;
use crate::fast_hash::FastHasher;
use crate::operator::{record_batch_bytes, scalars_to_array, ExecutionPlan, COALESCE_TARGET_ROWS};
use crate::spill::{SpillFile, SpillReader, SpillWriter};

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
/// current row, or the whole partition without ORDER BY) with a second
/// reader that runs one group ahead. Results are identical to the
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
            let order_vals: Vec<ArrayRef> = func
                .order_by
                .iter()
                .map(|s| expression::evaluate(&s.expr, batch, None))
                .collect::<Result<Vec<_>, _>>()?;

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
                    let same = row > 0 && same_order_values(&order_vals, row, row - 1);
                    if !same {
                        rank = counter;
                    }
                }
                results[row] = rank;
            }
            Ok(Arc::new(Int64Array::from(results)))
        }
        "DENSE_RANK" => {
            let order_vals: Vec<ArrayRef> = func
                .order_by
                .iter()
                .map(|s| expression::evaluate(&s.expr, batch, None))
                .collect::<Result<Vec<_>, _>>()?;

            let mut results = vec![0i64; num_rows];
            let mut prev_partition = u64::MAX;
            let mut rank = 0i64;

            for row in 0..num_rows {
                if partition_ids[row] != prev_partition {
                    prev_partition = partition_ids[row];
                    rank = 1;
                } else {
                    let same = row > 0 && same_order_values(&order_vals, row, row - 1);
                    if !same {
                        rank += 1;
                    }
                }
                results[row] = rank;
            }
            Ok(Arc::new(Int64Array::from(results)))
        }
        "SUM" | "AVG" | "COUNT" | "MIN" | "MAX" => {
            // Evaluated with the GROUP BY accumulators, so values and result
            // types match the non-window aggregates (Trino types).
            // COUNT(*) has no argument: any non-null column counts rows.
            let is_count_star = func.args.is_empty();
            let values: ArrayRef = match func.args.first() {
                Some(arg) => expression::evaluate(arg, batch, None)?,
                None => Arc::new(Int64Array::from(vec![0i64; num_rows])),
            };
            let order_vals: Vec<ArrayRef> = func
                .order_by
                .iter()
                .map(|s| expression::evaluate(&s.expr, batch, None))
                .collect::<Result<Vec<_>, _>>()?;
            let has_order = !order_vals.is_empty();

            // One value per peer group (or per partition without ORDER BY),
            // expanded to every row with `take`.
            let mut group_values: Vec<ScalarValue> = Vec::new();
            let mut row_group: Vec<u32> = Vec::with_capacity(num_rows);
            let mut acc = create_accumulator(&name_upper, is_count_star, false)?;
            let mut start = 0;
            while start < num_rows {
                let end = (start + 1..num_rows)
                    .find(|&i| partition_ids[i] != partition_ids[start])
                    .unwrap_or(num_rows);
                acc.reset();
                // ROWS advances one physical row at a time. The default and
                // explicit RANGE frames include all peers at once.
                let mut peer = start;
                while peer < end {
                    let peer_end = if func.rows_frame {
                        peer + 1
                    } else if has_order {
                        (peer + 1..end)
                            .find(|&i| !same_order_values(&order_vals, i, peer))
                            .unwrap_or(end)
                    } else {
                        end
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
                start = end;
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
    Ok(compute_partition_ids(&keys, batch.num_rows()))
}

fn compute_partition_ids(keys: &[ArrayRef], num_rows: usize) -> Vec<u64> {
    use std::hash::{Hash, Hasher};

    (0..num_rows)
        .map(|row| {
            let mut hasher = FastHasher::default();
            for key in keys {
                // NULL is its own partition, distinct from an empty string.
                key.is_null(row).hash(&mut hasher);
                let s = arrow::util::display::array_value_to_string(key, row).unwrap_or_default();
                s.hash(&mut hasher);
            }
            hasher.finish()
        })
        .collect()
}

fn same_order_values(order_vals: &[ArrayRef], row_a: usize, row_b: usize) -> bool {
    order_values_equal(order_vals, row_a, order_vals, row_b)
}

/// Whether row `row_a` of `left` and row `row_b` of `right` (the same
/// ORDER BY expressions over two batches) are peers.
fn order_values_equal(left: &[ArrayRef], row_a: usize, right: &[ArrayRef], row_b: usize) -> bool {
    for (left, right) in left.iter().zip(right) {
        if left.is_null(row_a) || right.is_null(row_b) {
            if left.is_null(row_a) != right.is_null(row_b) {
                return false;
            }
            continue;
        }
        let a = arrow::util::display::array_value_to_string(left, row_a).unwrap_or_default();
        let b = arrow::util::display::array_value_to_string(right, row_b).unwrap_or_default();
        if a != b {
            return false;
        }
    }
    true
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
/// result vector of the ranking functions; for the aggregates the
/// evaluated argument, the per-row group index and one value per
/// group (per peer group or row with ORDER BY or a ROWS frame, else
/// per partition) before it is expanded with `take`.
fn workspace_bytes(func: &WindowFunctionDef, rows: usize, partitions: usize) -> usize {
    match func.name.to_uppercase().as_str() {
        "SUM" | "AVG" | "COUNT" | "MIN" | "MAX" => {
            let groups = if func.rows_frame || !func.order_by.is_empty() {
                rows
            } else {
                partitions
            };
            rows.saturating_mul(ID_BYTES + std::mem::size_of::<u32>())
                .saturating_add(groups.saturating_mul(
                    std::mem::size_of::<ScalarValue>() + std::mem::size_of::<u64>(),
                ))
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
                let column = compute_window_function(func, &chunk, chunk_ids, output_type)?;
                self.reservation.shrink(workspace);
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
    /// The previous row's ORDER BY values (one-row copies).
    prev_order: Vec<ArrayRef>,
}

impl Boundaries {
    /// For each row: whether it starts a partition, and whether it starts
    /// a peer group (a partition start, or ORDER BY values that differ
    /// from the previous row's, compared as the in-memory path does).
    fn mark(
        &mut self,
        ids: &[u64],
        order: &[ArrayRef],
    ) -> Result<(Vec<bool>, Vec<bool>), ExecutionError> {
        let n = ids.len();
        let mut partition_start = Vec::with_capacity(n);
        let mut peer_start = Vec::with_capacity(n);
        for i in 0..n {
            let (new_partition, same_peers) = if i == 0 {
                let new = self.prev_id != Some(ids[0]);
                (
                    new,
                    !new && order_values_equal(order, 0, &self.prev_order, 0),
                )
            } else {
                let new = ids[i] != ids[i - 1];
                (new, !new && same_order_values(order, i, i - 1))
            };
            partition_start.push(new_partition);
            peer_start.push(!same_peers);
        }
        if n > 0 {
            self.prev_id = Some(ids[n - 1]);
            let last = UInt32Array::from(vec![(n - 1) as u32]);
            self.prev_order = order
                .iter()
                .map(|a| arrow::compute::take(a, &last, None))
                .collect::<Result<_, _>>()?;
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
        let order: Vec<ArrayRef> = spec
            .order_by
            .iter()
            .map(|s| expression::evaluate(&s.expr, &batch, None))
            .collect::<Result<_, _>>()?;
        let (partition_start, peer_start) = bounds.mark(&ids, &order)?;
        return Ok(Some(MarkedBatch {
            batch,
            partition_start,
            peer_start,
        }));
    }
    Ok(None)
}

/// The argument of an aggregate window function over `batch`, as the
/// in-memory path evaluates it (COUNT(*): a non-null column).
fn aggregate_argument(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
) -> Result<ArrayRef, ExecutionError> {
    match func.args.first() {
        Some(arg) => expression::evaluate(arg, batch, None),
        None => Ok(Arc::new(Int64Array::from(vec![0i64; batch.num_rows()]))),
    }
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

fn is_aggregate(func: &WindowFunctionDef) -> bool {
    matches!(
        func.name.to_uppercase().as_str(),
        "SUM" | "AVG" | "COUNT" | "MIN" | "MAX"
    )
}

/// The read-ahead pass over a spilled run, for the aggregates whose frame
/// ends with the current row's peers (RANGE, the default): every row of
/// a group shares one value, the aggregate from the partition start
/// through the group's end, where a group is a peer group with ORDER BY
/// and the whole partition without (the two-pass case). A second reader
/// over the same file, ahead of the emitting one by at most one group;
/// it holds one batch and one accumulator per function.
struct GroupCursor {
    reader: SpillReader,
    spec: WindowFunctionDef,
    functions: Vec<WindowFunctionDef>,
    accumulators: Vec<Box<dyn Accumulator>>,
    bounds: Boundaries,
    batch: Option<CursorBatch>,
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
            .map(|f| aggregate_argument(f, &marked.batch))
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
    /// An aggregate whose value comes from the [`GroupCursor`].
    Group,
}

/// The second pass over a spilled run of whole window partitions: reads
/// the rows back one batch at a time and appends their window columns,
/// with O(1) state per function (ROW_NUMBER, RANK, DENSE_RANK, running
/// aggregates under ROWS) or a read-ahead cursor (aggregates under the
/// default RANGE frame, and over the whole partition without ORDER BY).
/// Each output batch owns its rows, read back from disk.
struct SpilledWindow {
    reader: SpillReader,
    groups: Option<GroupCursor>,
    bounds: Boundaries,
    functions: Vec<WindowFunctionDef>,
    output_types: Vec<ArrowDataType>,
    output_schema: SchemaRef,
    states: Vec<RunningState>,
    /// Rows left in the group the cursor returned last, and its values.
    group_left: usize,
    group_current: Vec<ScalarValue>,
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
        let mut group_functions = Vec::new();
        let mut accumulators = Vec::new();
        for func in functions {
            let name = func.name.to_uppercase();
            states.push(match name.as_str() {
                "ROW_NUMBER" => RunningState::RowNumber(0),
                "RANK" => RunningState::Rank { rank: 0, count: 0 },
                "DENSE_RANK" => RunningState::DenseRank(0),
                _ if is_aggregate(func) => {
                    let acc = create_accumulator(&name, func.args.is_empty(), false)?;
                    if func.rows_frame {
                        RunningState::Rows(acc)
                    } else {
                        group_functions.push(func.clone());
                        accumulators.push(acc);
                        RunningState::Group
                    }
                }
                _ => {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "unsupported window function: {}",
                        func.name
                    )))
                }
            });
        }
        let groups = if group_functions.is_empty() {
            None
        } else {
            Some(GroupCursor {
                reader: file.open_reader()?,
                spec: functions[0].clone(),
                functions: group_functions,
                accumulators,
                bounds: Boundaries::default(),
                batch: None,
            })
        };
        Ok(Self {
            reader: file.open_reader()?,
            groups,
            bounds: Boundaries::default(),
            functions: functions.to_vec(),
            output_types: output_types.to_vec(),
            output_schema,
            states,
            group_left: 0,
            group_current: Vec::new(),
            _file: file,
        })
    }

    /// Bytes the read-ahead cursor holds.
    fn read_ahead_bytes(&self) -> usize {
        self.groups.as_ref().map_or(0, GroupCursor::bytes)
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

        // One value per group (per function), expanded with `take`.
        let mut group_values: Vec<Vec<ScalarValue>> = Vec::new();
        let mut row_group: Vec<u32> = Vec::new();
        if let Some(cursor) = self.groups.as_mut() {
            group_values = vec![Vec::new(); cursor.functions.len()];
            row_group.reserve(n);
            if self.group_left > 0 {
                // A group that goes on from the previous batch.
                for (group, value) in group_values.iter_mut().zip(&self.group_current) {
                    group.push(value.clone());
                }
            }
            for _ in 0..n {
                if self.group_left == 0 {
                    let (len, values) = cursor.next_group()?.ok_or_else(|| {
                        ExecutionError::InvalidOperation(
                            "spilled window: the read-ahead pass ended before the rows".to_string(),
                        )
                    })?;
                    for (group, value) in group_values.iter_mut().zip(&values) {
                        group.push(value.clone());
                    }
                    self.group_current = values;
                    self.group_left = len;
                }
                row_group.push((group_values[0].len() - 1) as u32);
                self.group_left -= 1;
            }
        }
        let row_group = UInt32Array::from(row_group);

        let mut columns = batch.columns().to_vec();
        let mut group_values = group_values.into_iter();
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
                    let values = aggregate_argument(func, &batch)?;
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
                RunningState::Group => {
                    let values = group_values
                        .next()
                        .expect("one value list per group function");
                    let groups = typed_values(func, &values, output_type)?;
                    arrow::compute::take(&groups, &row_group, None)?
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
    use arrow::array::{Float64Array, StringArray};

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
            rows_frame,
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
        vec![
            all(true, true),
            all(true, false),
            all(false, true),
            all(false, false),
        ]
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
            columns.push(compute_window_function(func, input, &ids, field.data_type()).unwrap());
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
        for functions in specs() {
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
