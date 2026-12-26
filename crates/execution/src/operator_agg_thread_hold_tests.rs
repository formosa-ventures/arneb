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

/// Clears the thread's time-slice override on drop.
struct TimeSliceGuard;
impl Drop for TimeSliceGuard {
    fn drop(&mut self) {
        crate::coop::set_time_slice_for_test(None);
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
    input_ended_at: std::sync::Mutex<Option<std::time::Instant>>,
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
                *self.ticks.input_ended_at.lock().unwrap() = Some(std::time::Instant::now());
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
/// descending, in batches of `batch_rows` rows dealt to the partitions in
/// turn.
fn count_sum_over_yielding_input(
    groups: i32,
    batch_rows: usize,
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
    for (i, chunk) in keys.chunks(batch_rows).enumerate() {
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
/// the first output batch, how long that stretch took, and the output.
async fn ticks_before_first_output(
    agg: &HashAggregateExec,
    ticks: Arc<Ticks>,
) -> (u64, std::time::Duration, Vec<RecordBatch>) {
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
    let mut first_output_at = None;
    while let Some(batch) = futures::StreamExt::next(&mut stream).await {
        at_first_output.get_or_insert(ticks.count.load(Ordering::SeqCst));
        first_output_at.get_or_insert_with(std::time::Instant::now);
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
    let input_ended_at = ticks.input_ended_at.lock().unwrap().expect("input ended");
    let took = first_output_at.map_or(std::time::Duration::ZERO, |t| {
        t.saturating_duration_since(input_ended_at)
    });
    (
        at_first_output.unwrap_or(at_input_end) - at_input_end,
        took,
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
    // A zero time slice yields at every chance, so the count below
    // measures where the merge gives the thread back, not how fast this
    // machine is.
    crate::coop::set_time_slice_for_test(Some(std::time::Duration::ZERO));
    let _slice = TimeSliceGuard;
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
                8192,
                4,
                hashed,
                Arc::new(crate::memory_pool::GreedyMemoryPool::new(256 << 10)),
                ticks.clone(),
            );
            let (ran, _, batches) = ticks_before_first_output(&agg, ticks).await;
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

/// The merge gives the thread back through the shared time slice
/// (`crate::coop`), not after every partial and every replayed batch:
/// each yield also polls the runtime's I/O and timer driver, and at
/// SF30 the replay is thousands of batches per partition. With a slice
/// longer than the whole merge, the merge does not yield at all, and
/// the result stays exact.
#[tokio::test(flavor = "current_thread")]
async fn a_spilling_merge_yields_through_the_time_slice_not_per_batch() {
    set_agg_spill_for_test(Some(true));
    let _reset = AggSpillGuard;
    crate::coop::set_time_slice_for_test(Some(std::time::Duration::from_secs(3600)));
    let _slice = TimeSliceGuard;
    for hashed in [false, true] {
        let groups = 200_000;
        let expected: Vec<(i32, i64, i64)> =
            (0..groups).map(|k| (k, 2, 2 * i64::from(k))).collect();
        let ticks = Arc::new(Ticks::default());
        ticks
            .partitions_left
            .store(4, std::sync::atomic::Ordering::SeqCst);
        let agg = count_sum_over_yielding_input(
            groups,
            8192,
            4,
            hashed,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(256 << 10)),
            ticks.clone(),
        );
        let (ran, took, batches) = ticks_before_first_output(&agg, ticks).await;
        assert_eq!(count_sum_of(&batches), expected, "hashed={hashed}");
        assert_eq!(
            ran, 0,
            "hashed={hashed}: with a one-hour time slice, other tasks still ran {ran} times \
             in the {took:?} between the end of the input and the first output batch"
        );
    }
}

/// An aggregate's output source whose every batch costs `per_batch` of
/// CPU, as the reload of one spilled grace partition does, and that
/// fails instead of producing batch number `fail_at` (counted from 0).
struct SlowOutput {
    schema: arrow::datatypes::SchemaRef,
    left: usize,
    produced: usize,
    fail_at: Option<usize>,
    per_batch: std::time::Duration,
}

impl crate::agg_output::OutputSource for SlowOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        if self.left == 0 {
            return Ok(None);
        }
        let start = std::time::Instant::now();
        while start.elapsed() < self.per_batch {
            std::hint::spin_loop();
        }
        if self.fail_at == Some(self.produced) {
            self.left = 0;
            return Err(ExecutionError::InvalidOperation(
                "reload failed".to_string(),
            ));
        }
        self.left -= 1;
        self.produced += 1;
        let k = arrow::array::Int32Array::from(vec![i32::try_from(self.produced).unwrap()]);
        Ok(Some(
            RecordBatch::try_new(self.schema.clone(), vec![Arc::new(k)]).unwrap(),
        ))
    }
}

/// Drives an `AggregateOutputStream` over a [`SlowOutput`] of `batches`
/// batches of 3 ms each with a consumer that asks for the next batch as
/// soon as it has one, next to a task that only yields. Returns how
/// often that task ran before the stream ended, and the stream's items
/// (`Ok(k)` or `Err(message)`).
async fn ticks_while_output_runs(
    batches: usize,
    fail_at: Option<usize>,
) -> (u64, Vec<Result<i32, String>>) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
    ]));
    let source = SlowOutput {
        schema: schema.clone(),
        left: batches,
        produced: 0,
        fail_at,
        per_batch: std::time::Duration::from_millis(3),
    };
    let pool: Arc<dyn crate::memory_pool::MemoryPool> =
        Arc::new(crate::memory_pool::GreedyMemoryPool::new(1 << 30));
    let mut stream = crate::agg_output::AggregateOutputStream::boxed(
        schema,
        Box::new(source),
        pool,
        crate::agg_output::ProfileInfo {
            op: "HashAggregateExec",
            started: std::time::Instant::now(),
            partition: 0,
            n_input_partitions: 1,
        },
    );
    let done = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    let ticker = tokio::spawn({
        let done = done.clone();
        let count = count.clone();
        async move {
            while !done.load(Ordering::SeqCst) {
                count.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        }
    });
    let mut items = Vec::new();
    while let Some(item) = futures::StreamExt::next(&mut stream).await {
        items.push(match item {
            Ok(batch) => Ok(batch
                .column(0)
                .as_primitive::<datatypes::Int32Type>()
                .value(0)),
            Err(err) => Err(err.to_string()),
        });
    }
    let ran = count.load(Ordering::SeqCst);
    done.store(true, Ordering::SeqCst);
    ticker.await.unwrap();
    (ran, items)
}

/// A spilled aggregate builds each output batch by reloading a grace
/// partition from disk inside the synchronous `next_batch`. With a
/// consumer that polls again as soon as it gets a batch, every
/// partition's reload would run inside one poll and hold the thread for
/// the whole output (#542 lists the reload next to the replay as a
/// source of 20-40 s stalls). The output stream must give the thread
/// back once a time slice of such work has passed, and deliver every
/// batch in order.
#[tokio::test(flavor = "current_thread")]
async fn aggregate_output_gives_the_thread_back_between_slow_batches() {
    let (ran, items) = ticks_while_output_runs(20, None).await;
    assert_eq!(items, (1..=20).map(Ok).collect::<Vec<_>>());
    // 20 batches of 3 ms are 60 ms of work: six 10 ms slices.
    assert!(
        ran >= 2,
        "another task ran {ran} times during 60 ms of output work (want at least 2)"
    );
}

/// The failure path: a reload that fails after the slice is used up
/// still reaches the consumer, after the batches before it, and the
/// stream ends there.
#[tokio::test(flavor = "current_thread")]
async fn aggregate_output_delivers_a_failed_reload_after_giving_the_thread_back() {
    let (ran, items) = ticks_while_output_runs(20, Some(8)).await;
    let expected: Vec<Result<i32, String>> = (1..=8).map(Ok).collect();
    assert_eq!(items[..8], expected[..], "the batches before the failure");
    assert_eq!(items.len(), 9, "one error, then the end: {items:?}");
    let err = items[8].clone().unwrap_err();
    assert!(err.contains("reload failed"), "{err}");
    assert!(
        ran >= 1,
        "another task ran {ran} times during 27 ms of output work (want at least 1)"
    );
}

/// Polls an `AggregateOutputStream` over `batches` instant reloads (the
/// reload at `fail_at` fails) once per item, the way a slow consumer
/// does: it sleeps longer than the time slice before each poll. Returns
/// each poll's outcome: `Some(Ok(k))`, `Some(Err(message))`, `None` for
/// the end, and stops at the first `Pending` (recorded as `Err("Pending")`).
fn polls_with_a_slow_consumer(
    batches: usize,
    fail_at: Option<usize>,
) -> Vec<Option<Result<i32, String>>> {
    polls_of_output(
        batches,
        fail_at,
        std::time::Duration::from_millis(5),
        std::time::Duration::ZERO,
        std::time::Duration::from_millis(15),
    )
}

/// Polls an `AggregateOutputStream` once per item under a time slice of
/// `slice`, with reloads of `per_batch` each and a consumer that spends
/// `consumer` before each poll. Outcomes as in [`polls_with_a_slow_consumer`].
fn polls_of_output(
    batches: usize,
    fail_at: Option<usize>,
    slice: std::time::Duration,
    per_batch: std::time::Duration,
    consumer: std::time::Duration,
) -> Vec<Option<Result<i32, String>>> {
    use std::task::{Context, Poll};
    let _guard = TimeSliceGuard;
    crate::coop::set_time_slice_for_test(Some(slice));
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
    ]));
    let source = SlowOutput {
        schema: schema.clone(),
        left: batches,
        produced: 0,
        fail_at,
        per_batch,
    };
    let pool: Arc<dyn crate::memory_pool::MemoryPool> =
        Arc::new(crate::memory_pool::GreedyMemoryPool::new(1 << 30));
    let mut stream = crate::agg_output::AggregateOutputStream::boxed(
        schema,
        Box::new(source),
        pool,
        crate::agg_output::ProfileInfo {
            op: "HashAggregateExec",
            started: std::time::Instant::now(),
            partition: 0,
            n_input_partitions: 1,
        },
    );
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut polls = Vec::new();
    loop {
        // The consumer's own work between batches.
        std::thread::sleep(consumer);
        match stream.as_mut().poll_next(&mut cx) {
            Poll::Pending => {
                polls.push(Some(Err("Pending".to_string())));
                return polls;
            }
            Poll::Ready(None) => {
                polls.push(None);
                return polls;
            }
            Poll::Ready(Some(item)) => polls.push(Some(match item {
                Ok(batch) => Ok(batch
                    .column(0)
                    .as_primitive::<datatypes::Int32Type>()
                    .value(0)),
                Err(err) => Err(err.to_string()),
            })),
        }
    }
}

/// The slice measures the output stream's own work. A consumer that
/// spends longer than the slice between polls (a join probe or a sort
/// above the aggregate) must not make instant reloads give the thread
/// back: that would cost a self-wake and an extra poll per batch.
#[test]
fn aggregate_output_does_not_yield_for_the_consumers_time() {
    let polls = polls_with_a_slow_consumer(5, None);
    let mut expected: Vec<Option<Result<i32, String>>> = (1..=5).map(|k| Some(Ok(k))).collect();
    expected.push(None);
    assert_eq!(polls, expected);
}

/// The failure path: with the same slow consumer, a failed instant
/// reload reaches it on the poll that asked for it, and the stream ends.
#[test]
fn aggregate_output_delivers_a_failed_reload_to_a_slow_consumer_at_once() {
    let polls = polls_with_a_slow_consumer(5, Some(2));
    assert_eq!(
        polls.len(),
        4,
        "two batches, one error, then the end: {polls:?}"
    );
    assert_eq!(polls[..2], [Some(Ok(1)), Some(Ok(2))]);
    let err = polls[2].clone().unwrap().unwrap_err();
    assert!(err.contains("reload failed"), "{err}");
    assert_eq!(polls[3], None);
}

/// The stream's own reload work is measured against the same slice as
/// every other operator's (`crate::coop`), not a copy of its length: one
/// reload longer than the slice gives the thread back on that poll, and
/// the batch follows on the next.
#[test]
fn aggregate_output_yields_once_its_reloads_use_up_the_slice() {
    let polls = polls_of_output(
        3,
        None,
        std::time::Duration::from_millis(1),
        std::time::Duration::from_millis(3),
        std::time::Duration::ZERO,
    );
    assert_eq!(polls, vec![Some(Err("Pending".to_string()))]);
}
