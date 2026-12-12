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

use crate::aggregate::create_accumulator;
use crate::expression;
use crate::fast_hash::FastHasher;
use crate::operator::{record_batch_bytes, scalars_to_array, ExecutionPlan, COALESCE_TARGET_ROWS};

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
/// of growing past the cap. Without PARTITION BY the whole input is one
/// partition, as before. A single sorted input batch (an in-memory
/// sort) is computed whole, as before, and now reserved.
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
    for arr in order_vals {
        if arr.is_null(row_a) || arr.is_null(row_b) {
            if arr.is_null(row_a) != arr.is_null(row_b) {
                return false;
            }
            continue;
        }
        let a = arrow::util::display::array_value_to_string(arr, row_a).unwrap_or_default();
        let b = arrow::util::display::array_value_to_string(arr, row_b).unwrap_or_default();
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
                "WindowExec could not reserve {bytes} bytes for {what} ({rows} rows): {msg}; \
                 a window partition (all rows with one PARTITION BY value, the whole \
                 input without PARTITION BY) is processed in memory"
            )),
            other => other,
        })
    }

    fn run(
        mut self,
        input: SendableRecordBatchStream,
    ) -> impl Stream<Item = Result<RecordBatch, ExecutionError>> + Send {
        async_stream::try_stream! {
            let mut input = Some(input);
            let mut open = OpenPartition::default();
            let mut next = next_batch(&mut input).await?;
            while let Some(batch) = next.take() {
                // Pull the next batch before taking this one over: once the
                // input ends its stream is dropped, and with it any
                // reservation the producer kept for this batch (a sorted
                // batch), so the rows are never reserved twice. Until then
                // the batch is in flight, like any streaming operator's.
                next = next_batch(&mut input).await?;
                let is_last = next.is_none();
                let rows = batch.num_rows();
                let batch_bytes = input_bytes(&batch);
                let ids_bytes = rows.saturating_mul(ID_BYTES);
                Self::reserve(&mut self.reservation, batch_bytes.saturating_add(ids_bytes), "an input batch", rows)?;
                let ids = partition_ids(&self.functions[0].partition_by, &batch)?;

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
                let region_rows = region_ids.len();
                let region = if parts.len() == 1 {
                    parts.pop().expect("one part")
                } else {
                    // A partition spanning batches is concatenated: a
                    // second copy of its rows while the parts are alive.
                    let estimate = open_batch_bytes
                        .saturating_add(batch_bytes / rows * cut);
                    Self::reserve(&mut self.reservation, estimate, "a window partition spanning input batches", region_rows)?;
                    let region = arrow::compute::concat_batches(&parts[0].schema(), &parts)?;
                    drop(parts);
                    let actual = record_batch_bytes(&region);
                    if actual > estimate {
                        Self::reserve(&mut self.reservation, actual - estimate, "a window partition spanning input batches", region_rows)?;
                    } else {
                        self.reservation.shrink(estimate - actual);
                    }
                    // The open batches are gone (the current one may still
                    // back the tail below).
                    self.reservation.shrink(open_batch_bytes);
                    region
                };

                // The window columns are computed in chunks of about
                // `COALESCE_TARGET_ROWS` rows cut at partition starts, which
                // bounds the per-function workspace (one accumulator value
                // per row under a ROWS frame). They are emitted as one batch
                // with the stretch's own columns: those share the input
                // batch's buffers, so emitting several batches would make
                // every consumer that sizes a batch by its allocations
                // (output buffers, collecting operators) count the whole
                // input batch once per batch.
                let mut pieces: Vec<Vec<ArrayRef>> = vec![Vec::new(); self.functions.len()];
                let mut window_bytes = 0usize;
                let mut start = 0;
                while start < region_rows {
                    let end = chunk_end(&region_ids, start, COALESCE_TARGET_ROWS);
                    let n = end - start;
                    let chunk = region.slice(start, n);
                    let chunk_ids = &region_ids[start..end];
                    let partitions = 1 + chunk_ids.windows(2).filter(|w| w[0] != w[1]).count();
                    // Functions run one after another: each one's workspace
                    // is freed before the next.
                    for ((func, output_type), pieces) in
                        self.functions.iter().zip(&self.output_types).zip(&mut pieces)
                    {
                        let workspace = workspace_bytes(func, n, partitions);
                        Self::reserve(&mut self.reservation, workspace, "window function workspace", n)?;
                        let column = compute_window_function(func, &chunk, chunk_ids, output_type)?;
                        self.reservation.shrink(workspace);
                        let column_bytes = column.get_array_memory_size();
                        Self::reserve(&mut self.reservation, column_bytes, "window function results", n)?;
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
                    Self::reserve(&mut self.reservation, piece_bytes, "window function results", region_rows)?;
                    let refs: Vec<&dyn Array> = pieces.iter().map(|c| c.as_ref()).collect();
                    let column = arrow::compute::concat(&refs)?;
                    drop(refs);
                    drop(pieces);
                    // The pieces are freed; the column takes their place.
                    let column_bytes = column.get_array_memory_size();
                    self.reservation.shrink(piece_bytes);
                    window_bytes = window_bytes - piece_bytes + column_bytes;
                    if column_bytes > piece_bytes {
                        Self::reserve(&mut self.reservation, column_bytes - piece_bytes, "window function results", region_rows)?;
                    } else {
                        self.reservation.shrink(piece_bytes - column_bytes);
                    }
                    columns.push(column);
                }
                let output = RecordBatch::try_new(self.output_schema.clone(), columns)?;
                yield output;
                // Handed over: the consumer owns the batch now, the
                // window columns and the input rows it references.
                self.reservation.shrink(window_bytes);
                drop(region);
                drop(region_ids);

                if cut < rows {
                    // The batch's last partition stays open. It is copied
                    // out, so the emitted rows and the open ones never
                    // share an allocation (see above) and the rest of the
                    // batch can be freed.
                    let tail_rows = rows - cut;
                    let estimate = batch_bytes / rows * tail_rows;
                    Self::reserve(&mut self.reservation, estimate, "an open window partition", tail_rows)?;
                    let indices = UInt32Array::from_iter_values(cut as u32..rows as u32);
                    let tail = arrow::compute::take_record_batch(&batch, &indices)?;
                    let tail_bytes = record_batch_bytes(&tail);
                    if tail_bytes > estimate {
                        Self::reserve(&mut self.reservation, tail_bytes - estimate, "an open window partition", tail_rows)?;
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
    use arrow::array::StringArray;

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

    fn columns() -> Vec<ColumnInfo> {
        ["k", "o", "v"]
            .iter()
            .zip([DataType::Utf8, DataType::Int64, DataType::Int64])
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
            name: ["k", "o", "v"][index].to_string(),
            span: None,
        }
    }

    /// `rows` rows sorted by `k` (NULLs last) then `o` (NULLs last), with
    /// NULL keys, NULL and tied order values and NULL arguments.
    fn sorted_rows(rows: usize, keys: u64) -> RecordBatch {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut data: Vec<(Option<String>, Option<i64>, Option<i64>)> = (0..rows)
            .map(|_| {
                let k = next() % (keys + 1);
                let k = (k != keys).then(|| format!("key{k:05}"));
                let o = next() % 8;
                let o = (o != 7).then_some(o as i64);
                let v = next() % 10;
                let v = (v != 9).then_some(v as i64 - 3);
                (k, o, v)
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
        for (func, field) in functions.iter().zip(&schema.fields()[3..]) {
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

    #[tokio::test]
    async fn capped_partitions_stream_and_one_unbounded_partition_fails() {
        let input = sorted_rows(40_000, 2_000);
        let batches = split(&input, &[2_000]);
        let batch_bytes = input_bytes(&batches[0]);
        let cap = 12 * batch_bytes;
        assert!(cap < record_batch_bytes(&input));

        // Many small partitions: held one at a time, so the query fits.
        let functions = &specs()[0];
        let pool = Arc::new(GreedyMemoryPool::new(cap));
        let out = run(functions, batches.clone(), pool.clone()).await.unwrap();
        let expected = reference(functions, &input);
        assert_eq!(concat(&out, &expected.schema()), expected);
        assert_eq!(pool.reserved(), 0);

        // No PARTITION BY: the whole input is one partition and does not
        // fit, so the operator fails instead of growing past the cap.
        let functions = &specs()[2];
        let pool = Arc::new(GreedyMemoryPool::new(cap));
        let err = run(functions, batches, pool.clone()).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            arneb_common::error::is_resource_exhausted(&err),
            "unexpected error: {msg}"
        );
        assert!(msg.contains("WindowExec"), "{msg}");
        assert_eq!(pool.reserved(), 0, "released on failure");
    }
}
