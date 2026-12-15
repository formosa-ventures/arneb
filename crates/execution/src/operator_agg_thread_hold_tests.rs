//! A spilling aggregate over several input partitions must give the
//! runtime thread back while it merges the partitions' states and replays
//! the rows that overflowed to disk (TPC-DS SF30 under a 256 MiB cap: 20-40 s
//! runtime stalls around `parallel-agg-spill: replaying overflowed
//! partitions`).

use super::*;
use arneb_common::types::DataType;
use arrow::array::AsArray;
use arrow::datatypes;

/// Clears the thread's aggregation-spill override on drop.
struct AggSpillGuard;
impl Drop for AggSpillGuard {
    fn drop(&mut self) {
        set_agg_spill_for_test(None);
    }
}

/// A stream that returns `Pending` once before each batch, as a stream
/// fed by an exchange or a scan does, so a consumer of it gives the
/// thread back between input batches.
struct YieldingBatches {
    schema: arrow::datatypes::SchemaRef,
    batches: std::collections::VecDeque<RecordBatch>,
    yielded: bool,
    ticks: Arc<Ticks>,
    ended: bool,
}

/// How often a task that only yields got to run, and the count when
/// the last input partition ended.
#[derive(Debug, Default)]
struct Ticks {
    count: std::sync::atomic::AtomicU64,
    partitions_left: std::sync::atomic::AtomicUsize,
    at_input_end: std::sync::atomic::AtomicU64,
}

impl futures::Stream for YieldingBatches {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if !self.yielded {
            self.yielded = true;
            cx.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        self.yielded = false;
        let next = self.batches.pop_front();
        if next.is_none() && !self.ended {
            use std::sync::atomic::Ordering;
            self.ended = true;
            if self.ticks.partitions_left.fetch_sub(1, Ordering::SeqCst) == 1 {
                let now = self.ticks.count.load(Ordering::SeqCst);
                self.ticks.at_input_end.store(now, Ordering::SeqCst);
            }
        }
        std::task::Poll::Ready(next.map(Ok))
    }
}

impl arneb_common::stream::RecordBatchStream for YieldingBatches {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

/// `n` input partitions of (k INT, v BIGINT), each read through a
/// [`YieldingBatches`].
#[derive(Debug)]
struct YieldingInput {
    columns: Vec<ColumnInfo>,
    batches: Vec<Vec<RecordBatch>>,
    partitioning: crate::partitioning::Partitioning,
    ticks: Arc<Ticks>,
}

#[async_trait]
impl ExecutionPlan for YieldingInput {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        self.partitioning.clone()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let batches = self.batches.get(partition).cloned().ok_or_else(|| {
            ExecutionError::InvalidOperation(format!("partition {partition} out of range"))
        })?;
        Ok(Box::pin(YieldingBatches {
            schema: crate::datasource::column_info_to_arrow_schema(&self.columns),
            batches: batches.into(),
            yielded: false,
            ticks: self.ticks.clone(),
            ended: false,
        }))
    }

    fn display_name(&self) -> &str {
        "YieldingInput"
    }
}

/// `SELECT k, COUNT(v), SUM(v) FROM t GROUP BY k` over `partitions`
/// input partitions, declared hash-partitioned on `k` when `hashed` (the
/// final aggregate after an exchange) or of unknown layout otherwise.
/// Every key in `0..groups` appears twice, first ascending then
/// descending, in batches of 8192 rows dealt to the partitions in turn.
fn count_sum_over_yielding_input(
    groups: i32,
    partitions: usize,
    hashed: bool,
    pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ticks: Arc<Ticks>,
) -> HashAggregateExec {
    let col = |name: &str, data_type| ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: false,
    };
    let columns = vec![col("k", DataType::Int32), col("v", DataType::Int64)];
    let schema = crate::datasource::column_info_to_arrow_schema(&columns);
    let keys: Vec<i32> = (0..groups).chain((0..groups).rev()).collect();
    let mut batches: Vec<Vec<RecordBatch>> = vec![Vec::new(); partitions];
    for (i, chunk) in keys.chunks(8192).enumerate() {
        let v: Vec<i64> = chunk.iter().map(|&k| i64::from(k)).collect();
        batches[i % partitions].push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(arrow::array::Int32Array::from(chunk.to_vec())),
                    Arc::new(arrow::array::Int64Array::from(v)),
                ],
            )
            .unwrap(),
        );
    }
    let v = || PlanExpr::Column {
        index: 1,
        name: "v".to_string(),
        span: None,
    };
    let agg = |name: &str| PlanExpr::Function {
        order_by: None,
        name: name.to_string(),
        args: vec![v()],
        distinct: false,
        span: None,
    };
    let k = || PlanExpr::Column {
        index: 0,
        name: "k".to_string(),
        span: None,
    };
    let partitioning = if hashed {
        crate::partitioning::Partitioning::Hash(vec![k()], partitions)
    } else {
        crate::partitioning::Partitioning::UnknownPartitioning(partitions)
    };
    HashAggregateExec {
        input: Arc::new(YieldingInput {
            columns,
            batches,
            partitioning,
            ticks,
        }),
        group_by: vec![k()],
        aggr_exprs: vec![agg("COUNT"), agg("SUM")],
        output_schema: vec![
            col("k", DataType::Int32),
            col("cnt", DataType::Int64),
            col("sum", DataType::Int64),
        ],
        output_order: None,
        estimated_groups: None,
        memory_pool: pool,
    }
}

/// Runs `agg` to the end of its output on this (current-thread) runtime
/// next to a task that does nothing but yield and counts how often it
/// ran, with a consumer that gives the thread back after each batch (as
/// one that sends to a full bounded channel does). Returns how often
/// the yielding task ran between the end of the last input partition and
/// the first output batch, and the output.
async fn ticks_before_first_output(
    agg: &HashAggregateExec,
    ticks: Arc<Ticks>,
) -> (u64, Vec<RecordBatch>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let done = Arc::new(AtomicBool::new(false));
    let ticker = tokio::spawn({
        let done = done.clone();
        let ticks = ticks.clone();
        async move {
            while !done.load(Ordering::SeqCst) {
                ticks.count.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        }
    });
    let mut stream = agg.execute(0).await.unwrap();
    let mut batches = Vec::new();
    let mut at_first_output = None;
    while let Some(batch) = futures::StreamExt::next(&mut stream).await {
        at_first_output.get_or_insert(ticks.count.load(Ordering::SeqCst));
        batches.push(batch.unwrap());
        tokio::task::yield_now().await;
    }
    done.store(true, Ordering::SeqCst);
    ticker.await.unwrap();
    assert_eq!(
        ticks.partitions_left.load(Ordering::SeqCst),
        0,
        "every input partition was read to its end"
    );
    let at_input_end = ticks.at_input_end.load(Ordering::SeqCst);
    (
        at_first_output.unwrap_or(at_input_end) - at_input_end,
        batches,
    )
}

/// (k, count, sum) of every output row, sorted by k.
fn count_sum_of(batches: &[RecordBatch]) -> Vec<(i32, i64, i64)> {
    let mut rows = Vec::new();
    for b in batches {
        let k = b.column(0).as_primitive::<datatypes::Int32Type>();
        let c = b.column(1).as_primitive::<datatypes::Int64Type>();
        let s = b.column(2).as_primitive::<datatypes::Int64Type>();
        for i in 0..b.num_rows() {
            rows.push((k.value(i), c.value(i), s.value(i)));
        }
    }
    rows.sort_unstable();
    rows
}

/// A spilling aggregate over several input partitions merges the
/// partitions' states and replays the rows that overflowed to disk
/// before its first output batch. That work must not hold the thread in
/// one stretch: other tasks of the worker (exchange connections, S3
/// reads, other operators) run on the same runtime threads, and at
/// TPC-DS SF30 under a 256 MiB cap the runtime stalled for 20-40 s at a
/// time around `parallel-agg-spill: replaying overflowed partitions`.
/// Checked for both the unknown-layout input and the input declared
/// hash-partitioned on the group key (the final aggregate after an
/// exchange), with keys that recur across partitions in reverse order,
/// and the result must stay exact.
#[tokio::test(flavor = "current_thread")]
async fn a_spilling_multi_partition_aggregate_does_not_hold_the_thread_while_it_merges() {
    set_agg_spill_for_test(Some(true));
    let _reset = AggSpillGuard;
    for hashed in [false, true] {
        let mut ran_per_size = Vec::new();
        for groups in [100_000, 200_000] {
            let expected: Vec<(i32, i64, i64)> =
                (0..groups).map(|k| (k, 2, 2 * i64::from(k))).collect();
            let ticks = Arc::new(Ticks::default());
            ticks
                .partitions_left
                .store(4, std::sync::atomic::Ordering::SeqCst);
            // Far below the 2.5-5 MB the groups need in memory: the rows
            // overflow to disk (25 or 49 input batches).
            let agg = count_sum_over_yielding_input(
                groups,
                4,
                hashed,
                Arc::new(crate::memory_pool::GreedyMemoryPool::new(256 << 10)),
                ticks.clone(),
            );
            let (ran, batches) = ticks_before_first_output(&agg, ticks).await;
            assert_eq!(
                count_sum_of(&batches),
                expected,
                "hashed={hashed} groups={groups}"
            );
            ran_per_size.push(ran);
        }
        let (small, large) = (ran_per_size[0], ran_per_size[1]);
        // Other tasks run while the merge goes on, and more often when
        // there is twice as much to replay: the thread is given back as
        // the work proceeds, not a fixed number of times around it.
        assert!(
            small >= 8 && large >= small + 8,
            "hashed={hashed}: between the end of the input and the first output \
             batch, other tasks ran {small} times for 100 000 groups and {large} \
             times for 200 000 (want at least 8, and at least 8 more for twice \
             the rows)"
        );
    }
}
