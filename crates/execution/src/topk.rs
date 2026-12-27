//! The rows an `ORDER BY ... LIMIT k` still needs, kept while its input
//! streams by (`TopKExec`).

use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::SortExpr;
use arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::compute;
use arrow::datatypes::SchemaRef;
use arrow::row::Rows;
use async_trait::async_trait;
use futures::{Stream, StreamExt};

use crate::memory_pool::MemoryReservation;
use crate::operator::{record_batch_bytes, ExecutionPlan};
use crate::sort_comparator::{MergeComparator, RowComparator};

/// Rows held beyond the best `k` before the rest is dropped, at least.
const MIN_SLACK_ROWS: usize = 8192;

/// Bytes the held rows may take even when the pool is full, as a sort's
/// first run may: a small `LIMIT` must not fail because the operator below
/// it holds the whole limit.
const MIN_BYTES: usize = 1 << 20;

/// Holds the `k` smallest rows seen so far plus the candidates that arrived
/// since they were last selected: at most about `2 * k` rows, or `k` plus
/// [`MIN_SLACK_ROWS`] for a small `k`, plus one batch. Once `k` rows are
/// selected, a new row is only held if it sorts before the `k`-th.
///
/// Rows with equal keys keep their input order. Each sort key is evaluated
/// once per row, so `ORDER BY random()` orders by one value per row.
pub(crate) struct TopK {
    k: usize,
    comparator: RowComparator,
    reservation: MemoryReservation,
    batches: Vec<RecordBatch>,
    /// The sort key of every held row, in the order of `batches`.
    keys: Option<Rows>,
    batch_bytes: usize,
    /// Whether rows `0..k` are the sorted best `k` of all rows before them.
    selected: bool,
}

impl TopK {
    pub(crate) fn new(k: usize, order_by: Vec<SortExpr>, reservation: MemoryReservation) -> Self {
        Self {
            k,
            comparator: RowComparator::new(order_by),
            reservation,
            batches: Vec::new(),
            keys: None,
            batch_bytes: 0,
            selected: false,
        }
    }

    fn rows(&self) -> usize {
        self.keys.as_ref().map_or(0, Rows::num_rows)
    }

    /// Adds the rows of `batch` that can still be among the best `k`. After
    /// a `ResourceExhausted` error they are held all the same, for
    /// [`RestOfInput`].
    pub(crate) fn push(&mut self, batch: RecordBatch) -> Result<(), ExecutionError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let new_keys = self.comparator.prepare(&batch)?;
        let batch = match &mut self.keys {
            None => {
                self.keys = Some(new_keys);
                batch
            }
            Some(keys) if self.selected => {
                let last = keys.row(self.k - 1);
                let better: Vec<u32> = (0..batch.num_rows())
                    .filter(|&row| new_keys.row(row) < last)
                    .map(|row| row as u32)
                    .collect();
                if better.is_empty() {
                    return Ok(());
                }
                for &row in &better {
                    keys.push(new_keys.row(row as usize));
                }
                if better.len() == batch.num_rows() {
                    batch
                } else {
                    compute::take_record_batch(&batch, &UInt32Array::from(better))?
                }
            }
            Some(keys) => {
                for row in new_keys.iter() {
                    keys.push(row);
                }
                batch
            }
        };
        self.batch_bytes += record_batch_bytes(&batch);
        self.batches.push(batch);

        if self.rows() >= self.k.saturating_add(self.k.max(MIN_SLACK_ROWS)) {
            self.select()?;
        }
        match self.reserve() {
            // Under memory pressure, drop what is not needed sooner.
            Err(ExecutionError::ResourceExhausted(_)) if self.rows() > self.k => {
                self.select()?;
                self.reserve()
            }
            other => other,
        }
    }

    fn reserve(&mut self) -> Result<(), ExecutionError> {
        let bytes = self.batch_bytes + self.keys.as_ref().map_or(0, Rows::size);
        match self.reservation.try_resize(bytes) {
            Err(ExecutionError::ResourceExhausted(_)) if bytes <= MIN_BYTES => {
                self.reservation.grow(bytes - self.reservation.size());
                Ok(())
            }
            other => other,
        }
    }

    /// Reduces the held rows to the best `k`, sorted, in one batch.
    fn select(&mut self) -> Result<(), ExecutionError> {
        let Some(keys) = self.keys.take() else {
            return Ok(());
        };
        // Input order breaks ties. Rows selected before come first here.
        let order = |&a: &u32, &b: &u32| {
            keys.row(a as usize)
                .cmp(&keys.row(b as usize))
                .then(a.cmp(&b))
        };
        let mut best: Vec<u32> = (0..keys.num_rows() as u32).collect();
        if self.k < best.len() {
            best.select_nth_unstable_by(self.k - 1, order);
            best.truncate(self.k);
        }
        best.sort_unstable_by(order);

        // Where each held row lives.
        let starts: Vec<usize> = self
            .batches
            .iter()
            .scan(0, |next, batch| {
                let start = *next;
                *next += batch.num_rows();
                Some(start)
            })
            .collect();
        let positions: Vec<(usize, usize)> = best
            .iter()
            .map(|&row| {
                let batch = starts.partition_point(|&start| start <= row as usize) - 1;
                (batch, row as usize - starts[batch])
            })
            .collect();
        let schema = self.batches[0].schema();
        let columns = (0..schema.fields().len())
            .map(|column| {
                let arrays: Vec<&dyn Array> = self
                    .batches
                    .iter()
                    .map(|batch| batch.column(column).as_ref())
                    .collect();
                Ok(compute::interleave(&arrays, &positions)?)
            })
            .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(best.len()));
        let batch = RecordBatch::try_new_with_options(schema, columns, &options)?;

        let mut best_keys = self.comparator.empty_keys(best.len());
        for &row in &best {
            best_keys.push(keys.row(row as usize));
        }
        self.selected = best.len() == self.k;
        self.keys = Some(best_keys);
        self.batch_bytes = record_batch_bytes(&batch);
        self.batches = vec![batch];
        Ok(())
    }

    /// The best `k` rows in order; `None` when the input had no rows.
    pub(crate) fn finish(mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        self.select()?;
        Ok(self.batches.pop())
    }
}

/// The rows a [`TopK`] held when the memory limit refused them, then the
/// input it had not read yet: all rows that can still be among the best `k`,
/// as the input of another operator. Read once.
#[derive(Debug)]
pub(crate) struct RestOfInput {
    columns: Vec<ColumnInfo>,
    rows: Mutex<Option<HeldThenRest>>,
}

impl RestOfInput {
    /// Frees the reservation of `topk`.
    pub(crate) fn new(
        columns: Vec<ColumnInfo>,
        topk: TopK,
        rest: SendableRecordBatchStream,
    ) -> Self {
        Self {
            columns,
            rows: Mutex::new(Some(HeldThenRest {
                held: topk.batches.into_iter(),
                rest,
            })),
        }
    }
}

#[async_trait]
impl ExecutionPlan for RestOfInput {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let rows = self.rows.lock().ok().and_then(|mut rows| rows.take());
        match rows {
            Some(rows) => Ok(Box::pin(rows)),
            None => Err(ExecutionError::InvalidOperation(
                "rest of the TopK input read twice".into(),
            )),
        }
    }

    fn display_name(&self) -> &str {
        "RestOfInput"
    }
}

struct HeldThenRest {
    held: std::vec::IntoIter<RecordBatch>,
    rest: SendableRecordBatchStream,
}

impl std::fmt::Debug for HeldThenRest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldThenRest").finish_non_exhaustive()
    }
}

impl Stream for HeldThenRest {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.held.next() {
            Some(batch) => Poll::Ready(Some(Ok(batch))),
            None => self.rest.poll_next_unpin(cx),
        }
    }
}

impl RecordBatchStream for HeldThenRest {
    fn schema(&self) -> SchemaRef {
        self.rest.schema()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
    use arneb_planner::PlanExpr;
    use arrow::array::{AsArray, DictionaryArray, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema};

    fn sort(index: usize, asc: bool, nulls_first: bool) -> SortExpr {
        SortExpr {
            expr: PlanExpr::Column {
                index,
                name: String::new(),
                span: None,
            },
            asc,
            nulls_first,
        }
    }

    fn topk(k: usize, order_by: Vec<SortExpr>, pool_bytes: usize) -> (TopK, Arc<dyn MemoryPool>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(pool_bytes));
        let reservation = MemoryConsumer::new("test").register(pool.clone());
        (TopK::new(k, order_by, reservation), pool)
    }

    /// Batches of `(key, tag, id)`: `tag` is the key as a dictionary with
    /// its own values per batch, `id` the row's position in the input.
    fn batches(keys: &[Option<i64>], batch_rows: usize) -> Vec<RecordBatch> {
        let mut id = 0;
        keys.chunks(batch_rows)
            .map(|chunk| {
                let ids: Vec<i64> = (id..id + chunk.len() as i64).collect();
                id += chunk.len() as i64;
                let tags: Vec<Option<String>> =
                    chunk.iter().map(|k| k.map(|k| format!("t{k}"))).collect();
                let tags: DictionaryArray<Int32Type> = tags.iter().map(|t| t.as_deref()).collect();
                let schema = Schema::new(vec![
                    Field::new("k", DataType::Int64, true),
                    Field::new("t", tags.data_type().clone(), true),
                    Field::new("id", DataType::Int64, false),
                ]);
                RecordBatch::try_new(
                    Arc::new(schema),
                    vec![
                        Arc::new(Int64Array::from(chunk.to_vec())),
                        Arc::new(tags),
                        Arc::new(Int64Array::from(ids)),
                    ],
                )
                .unwrap()
            })
            .collect()
    }

    fn pseudo_random(n: usize, distinct: u64) -> Vec<Option<i64>> {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let v = x % (distinct + 1);
                (v < distinct).then_some(v as i64)
            })
            .collect()
    }

    /// The first `k` rows of a stable sort, ties and NULLs included, in
    /// every direction, for inputs that are random, sorted and reversed.
    #[test]
    fn keeps_the_first_k_rows_of_a_stable_sort() {
        let mut inputs = vec![pseudo_random(20_000, 40), pseudo_random(20_000, 1 << 40)];
        let mut sorted = pseudo_random(20_000, 1000);
        sorted.sort();
        inputs.push(sorted.clone());
        sorted.reverse();
        inputs.push(sorted);
        for keys in &inputs {
            for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
                let mut expected: Vec<usize> = (0..keys.len()).collect();
                expected.sort_by(|&a, &b| match (keys[a], keys[b]) {
                    (Some(a), Some(b)) if asc => a.cmp(&b),
                    (Some(a), Some(b)) => b.cmp(&a),
                    (a, b) if nulls_first => a.is_some().cmp(&b.is_some()),
                    (a, b) => b.is_some().cmp(&a.is_some()),
                });
                for (k, batch_rows) in [(1, 1000), (10, 7), (9000, 4096), (60_000, 8192)] {
                    let (mut topk, _) = topk(k, vec![sort(0, asc, nulls_first)], usize::MAX);
                    for batch in batches(keys, batch_rows) {
                        topk.push(batch).unwrap();
                    }
                    let out = topk.finish().unwrap().unwrap();
                    let ids = out.column(2).as_primitive::<Int64Type>();
                    let want: Vec<i64> = expected.iter().take(k).map(|&i| i as i64).collect();
                    assert_eq!(ids.values(), &want[..], "k={k} asc={asc}");
                    // The dictionary column moved with its row.
                    let tags = compute::cast(out.column(1), &DataType::Utf8).unwrap();
                    let tags: &StringArray = tags.as_string();
                    for (row, &id) in want.iter().enumerate() {
                        let tag = (!tags.is_null(row)).then(|| tags.value(row).to_string());
                        assert_eq!(tag, keys[id as usize].map(|k| format!("t{k}")));
                    }
                }
            }
        }
    }

    /// The held rows, not the input, decide the memory: here the input is
    /// 24 MB, and comes in the worst order, so every row is a candidate.
    #[test]
    fn memory_does_not_grow_with_the_input() {
        let (mut topk, pool) = topk(10, vec![sort(0, false, false)], 1 << 20);
        for start in 0..1000i64 {
            let ids: Vec<i64> = (start * 1000..(start + 1) * 1000).collect();
            let schema = Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new("w", DataType::Int64, false),
            ]);
            let column: ArrayRef = Arc::new(Int64Array::from(ids));
            topk.push(
                RecordBatch::try_new(
                    Arc::new(schema),
                    vec![column.clone(), column.clone(), column],
                )
                .unwrap(),
            )
            .unwrap();
        }
        let out = topk.finish().unwrap().unwrap();
        let keys = out.column(0).as_primitive::<Int64Type>();
        assert_eq!(keys.value(0), 999_999);
        assert_eq!(keys.value(9), 999_990);
        assert_eq!(pool.reserved(), 0);
    }

    /// The operator below may hold the whole limit.
    #[test]
    fn a_small_k_runs_on_a_full_pool() {
        let (mut topk, pool) = topk(10, vec![sort(0, true, false)], 1024);
        let mut other = MemoryConsumer::new("other").register(pool.clone());
        other.try_grow(1024).unwrap();
        for batch in batches(&pseudo_random(20_000, 1000), 8192) {
            topk.push(batch).unwrap();
        }
        assert_eq!(topk.finish().unwrap().unwrap().num_rows(), 10);
        assert_eq!(pool.reserved(), 1024);
    }

    /// `k` rows that do not fit still fail with the memory limit error.
    #[test]
    fn a_large_k_past_the_limit_fails() {
        let (mut topk, _) = topk(100_000, vec![sort(0, true, false)], 64 * 1024);
        let result = batches(&pseudo_random(50_000, 1000), 8192)
            .into_iter()
            .try_for_each(|batch| topk.push(batch));
        assert!(matches!(result, Err(ExecutionError::ResourceExhausted(_))));
    }

    #[test]
    fn no_rows() {
        let (mut topk, _) = topk(3, vec![sort(0, true, false)], usize::MAX);
        topk.push(batches(&[Some(1)], 1)[0].slice(0, 0)).unwrap();
        assert!(topk.finish().unwrap().is_none());
    }
}
