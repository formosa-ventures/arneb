//! A distributed `PartialAggregate` only pre-reduces rows for the
//! `FinalAggregate` behind the exchange, which merges every group again.
//! It must therefore not hold every group of its whole input before it
//! emits anything: on TPC-DS q23b at SF30 the partial aggregates over
//! `store_sales` grew with the scan to ~4.5 GiB per worker (most keys
//! unique), and were the query's memory peak.
//!
//! These tests plan `PartialAggregate` (and `FinalAggregate` above it)
//! through `ExecutionContext`, the way a worker plans its fragment.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use arneb_common::error::ArnebError;
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_planner::{LogicalPlan, PlanExpr};
use arrow::array::{Array, Int64Array};
use arrow::record_batch::RecordBatch;
use futures::stream::{self, Stream, StreamExt};

use super::*;
use crate::datasource::column_info_to_arrow_schema;
use crate::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

const BATCH_ROWS: usize = 8192;

fn schema() -> Vec<ColumnInfo> {
    ["k", "v"]
        .into_iter()
        .map(|name| ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: false,
        })
        .collect()
}

fn batches(keys: impl Iterator<Item = i64>, values: impl Iterator<Item = i64>) -> Vec<RecordBatch> {
    let keys: Vec<i64> = keys.collect();
    let values: Vec<i64> = values.collect();
    let arrow = column_info_to_arrow_schema(&schema());
    keys.chunks(BATCH_ROWS)
        .zip(values.chunks(BATCH_ROWS))
        .map(|(k, v)| {
            RecordBatch::try_new(
                arrow.clone(),
                vec![
                    Arc::new(Int64Array::from(k.to_vec())),
                    Arc::new(Int64Array::from(v.to_vec())),
                ],
            )
            .unwrap()
        })
        .collect()
}

/// One stream per partition. With `held_open`, each partition's stream
/// stays pending after its batches instead of ending, like an exchange or
/// a scan that has more to deliver.
#[derive(Debug)]
struct PartitionedSource {
    partitions: Vec<Vec<RecordBatch>>,
    held_open: bool,
}

struct SourceStream {
    schema: arrow::datatypes::SchemaRef,
    inner: Pin<Box<dyn Stream<Item = Result<RecordBatch, ArnebError>> + Send>>,
}

impl Stream for SourceStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for SourceStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

#[async_trait::async_trait]
impl DataSource for PartitionedSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        schema()
    }

    fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let full = schema();
        let indices: Vec<usize> = ctx
            .projection
            .clone()
            .unwrap_or_else(|| (0..full.len()).collect());
        let projected: Vec<ColumnInfo> = indices.iter().map(|&i| full[i].clone()).collect();
        let arrow = column_info_to_arrow_schema(&projected);
        let mut out = Vec::new();
        for batch in &self.partitions[partition] {
            let columns = indices.iter().map(|&i| batch.column(i).clone()).collect();
            out.push(Ok(RecordBatch::try_new(arrow.clone(), columns)?));
        }
        let batches = stream::iter(out);
        let inner: Pin<Box<dyn Stream<Item = _> + Send>> = if self.held_open {
            Box::pin(batches.chain(stream::pending()))
        } else {
            Box::pin(batches)
        };
        Ok(Box::pin(SourceStream {
            schema: arrow,
            inner,
        }))
    }
}

fn col(index: usize, name: &str) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: name.to_string(),
        span: None,
    }
}

fn func(name: &str, arg: PlanExpr) -> PlanExpr {
    PlanExpr::Function {
        order_by: None,
        name: name.to_string(),
        args: vec![arg],
        distinct: false,
        span: None,
    }
}

fn int64(name: &str) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type: DataType::Int64,
        nullable: true,
    }
}

/// `PartialAggregate(k; COUNT(v), MIN(v), MAX(v))` over the source.
fn partial_plan() -> LogicalPlan {
    LogicalPlan::PartialAggregate {
        input: Box::new(LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: schema(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        }),
        group_by: vec![col(0, "k")],
        aggr_exprs: vec![
            func("COUNT", col(1, "v")),
            func("MIN", col(1, "v")),
            func("MAX", col(1, "v")),
        ],
        schema: vec![
            schema()[0].clone(),
            int64("count(v)"),
            int64("min(v)"),
            int64("max(v)"),
        ],
    }
}

/// `FinalAggregate(k; SUM(count), MIN(min), MAX(max))` over `partial_plan`.
fn final_plan() -> LogicalPlan {
    LogicalPlan::FinalAggregate {
        input: Box::new(partial_plan()),
        group_by: vec![col(0, "k")],
        aggr_exprs: vec![
            func("SUM", col(1, "count(v)")),
            func("MIN", col(2, "min(v)")),
            func("MAX", col(3, "max(v)")),
        ],
        schema: vec![
            schema()[0].clone(),
            int64("sum(count(v))"),
            int64("min(min(v))"),
            int64("max(max(v))"),
        ],
    }
}

fn context(source: PartitionedSource) -> ExecutionContext {
    let mut ctx = ExecutionContext::new();
    ctx.register_data_source("t", Arc::new(source));
    ctx
}

/// Every output partition of `plan`, collected.
async fn collect_all(ctx: &ExecutionContext, plan: &LogicalPlan) -> Vec<RecordBatch> {
    let exec = ctx.create_physical_plan(plan).unwrap();
    let mut out = Vec::new();
    for partition in 0..exec.output_partitioning().partition_count() {
        let mut stream = exec.execute(partition).await.unwrap();
        while let Some(batch) = stream.next().await {
            out.push(batch.unwrap());
        }
    }
    out
}

/// Waits for the first non-empty output batch of the partial aggregate,
/// polling every output partition at once. `None` if none arrives in time.
async fn first_output_rows(ctx: &ExecutionContext) -> Option<usize> {
    let exec = ctx.create_physical_plan(&partial_plan()).unwrap();
    let partitions = exec.output_partitioning().partition_count();
    let first = futures::future::select_all((0..partitions).map(|partition| {
        let exec = exec.clone();
        Box::pin(async move {
            let mut stream = exec.execute(partition).await.unwrap();
            loop {
                match stream.next().await {
                    Some(Ok(batch)) if batch.num_rows() > 0 => return batch.num_rows(),
                    Some(Ok(_)) => continue,
                    Some(Err(e)) => panic!("partial aggregate failed: {e}"),
                    None => std::future::pending::<()>().await,
                }
            }
        })
    }));
    tokio::time::timeout(Duration::from_secs(60), first)
        .await
        .ok()
        .map(|(rows, _, _)| rows)
}

/// Reads every output partition of the partial aggregate over an input that
/// stays open, until `want` rows arrived or `limit` passed. Returns the rows
/// that arrived.
async fn rows_emitted_while_open(ctx: &ExecutionContext, want: usize, limit: Duration) -> usize {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let exec = ctx.create_physical_plan(&partial_plan()).unwrap();
    let emitted = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..exec.output_partitioning().partition_count())
        .map(|partition| {
            let exec = exec.clone();
            let emitted = emitted.clone();
            tokio::spawn(async move {
                let mut stream = exec.execute(partition).await.unwrap();
                while let Some(batch) = stream.next().await {
                    emitted.fetch_add(batch.unwrap().num_rows(), Ordering::Relaxed);
                }
            })
        })
        .collect();
    let deadline = tokio::time::Instant::now() + limit;
    while emitted.load(Ordering::Relaxed) < want && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for reader in readers {
        reader.abort();
    }
    emitted.load(Ordering::Relaxed)
}

/// Merges partial output by key and checks that each of `keys` keys counts
/// `repeats` rows, with the values `k`, `k + keys`, `k + 2 * keys`, ...
fn assert_every_row_counted_once(out: &[RecordBatch], keys: i64, repeats: i64) {
    let mut merged = vec![(0i64, i64::MAX, i64::MIN); keys as usize];
    for batch in out {
        let cols: Vec<&Int64Array> = (0..4)
            .map(|c| {
                batch
                    .column(c)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            })
            .collect();
        for row in 0..batch.num_rows() {
            let state = &mut merged[cols[0].value(row) as usize];
            state.0 += cols[1].value(row);
            state.1 = state.1.min(cols[2].value(row));
            state.2 = state.2.max(cols[3].value(row));
        }
    }
    for (k, state) in merged.iter().enumerate() {
        let k = k as i64;
        assert_eq!(
            *state,
            (repeats, k, k + (repeats - 1) * keys),
            "count, min and max of key {k}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_emits_before_its_input_ends() {
    // Two million distinct keys, then the input stays open. Waiting for
    // the end of input means holding two million groups and emitting
    // nothing.
    let n = 2_000_000i64;
    let ctx = context(PartitionedSource {
        partitions: vec![batches(0..n, 0..n)],
        held_open: true,
    });
    let rows = first_output_rows(&ctx).await;
    assert!(
        rows.is_some(),
        "the partial aggregate emitted nothing while its input, \
         {n} distinct keys so far, stayed open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_over_partitions_emits_before_its_input_ends() {
    // Three input partitions of a million distinct keys each, all held
    // open (the multi-partition path, as on a worker's scan).
    let n = 1_000_000i64;
    let ctx = context(PartitionedSource {
        partitions: (0..3).map(|p| batches(p * n..(p + 1) * n, 0..n)).collect(),
        held_open: true,
    });
    let rows = first_output_rows(&ctx).await;
    assert!(
        rows.is_some(),
        "the partial aggregate emitted nothing while its three input \
         partitions ({n} distinct keys each) stayed open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_aggregate_counts_every_row_once_across_partial_outputs() {
    // Each key appears twice in each of two partitions, a million rows
    // apart; the second partition is in reverse order. However often the
    // partial aggregate emits a key, the final aggregate must merge them.
    let n = 1_000_000i64;
    let forward = batches((0..2 * n).map(|i| i % n), 0..2 * n);
    let reverse = batches((0..2 * n).rev().map(|i| i % n), (0..2 * n).rev());
    let ctx = context(PartitionedSource {
        partitions: vec![forward, reverse],
        held_open: false,
    });
    let out = collect_all(&ctx, &final_plan()).await;
    let mut seen = vec![false; n as usize];
    let mut groups = 0usize;
    for batch in &out {
        let cols: Vec<&Int64Array> = (0..4)
            .map(|c| {
                batch
                    .column(c)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            })
            .collect();
        for row in 0..batch.num_rows() {
            let k = cols[0].value(row);
            assert!(
                !seen[k as usize],
                "key {k} appears twice in the final output"
            );
            seen[k as usize] = true;
            groups += 1;
            assert_eq!(cols[1].value(row), 4, "count of key {k}");
            assert_eq!(cols[2].value(row), k, "min of key {k}");
            assert_eq!(cols[3].value(row), k + n, "max of key {k}");
            assert!(!cols[1].is_null(row) && !cols[2].is_null(row) && !cols[3].is_null(row));
        }
    }
    assert_eq!(groups, n as usize, "every key reaches the final output");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_still_reduces_repeated_keys() {
    // 100 keys over three partitions of 700k rows: the partial aggregate
    // must still collapse them, not pass rows through.
    let rows_per_partition = 700_000i64;
    let ctx = context(PartitionedSource {
        partitions: (0..3)
            .map(|_| {
                batches(
                    (0..rows_per_partition).map(|i| i % 100),
                    0..rows_per_partition,
                )
            })
            .collect(),
        held_open: false,
    });
    let out = collect_all(&ctx, &partial_plan()).await;
    let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert!(
        (100..=3_000).contains(&rows),
        "partial aggregate of 100 keys emitted {rows} rows"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_reduces_keys_that_repeat_far_apart() {
    // Two million keys, each seen six times, two million rows apart (the
    // shape of TPC-H q17: 180M `lineitem` rows over 6M `l_partkey`s in
    // scan order). No stretch of the input short enough to fit a small
    // state repeats a key, yet the whole input reduces six times. Passing
    // these rows through costs more in the exchange and the final
    // aggregate than the state saves: q17 at SF30 went from 25 s to 60 s
    // when the partial aggregates emitted 176M of their 180M input rows.
    let keys = 2_000_000i64;
    let repeats = 6i64;
    let n = keys * repeats;
    let ctx = context(PartitionedSource {
        partitions: vec![batches((0..n).map(|i| i % keys), 0..n)],
        held_open: false,
    });
    let out = collect_all(&ctx, &partial_plan()).await;
    let rows: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert!(
        rows <= (n / 2) as usize,
        "partial aggregate emitted {rows} rows for {n} input rows over \
         {keys} keys: it passed most of its input through"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_keeps_emitting_keys_that_never_repeat() {
    // Six million distinct keys, then the input stays open (the shape of
    // TPC-DS q23b, where the state was the query's memory peak). Holding
    // them buys no reduction, so most must have been emitted by the time
    // the input goes quiet: at most a third may still be held.
    let n = 6_000_000i64;
    let ctx = context(PartitionedSource {
        partitions: vec![batches(0..n, 0..n)],
        held_open: true,
    });
    let want = (n as usize) * 2 / 3;
    let rows = rows_emitted_while_open(&ctx, want, Duration::from_secs(120)).await;
    assert!(
        rows >= want,
        "the partial aggregate emitted {rows} of {n} distinct keys while \
         its input stayed open: it holds the rest"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_emits_instead_of_spilling_when_the_pool_refuses() {
    // A pool smaller than the partial's own bound refuses its table first.
    // Emitting the table frees the memory and the final aggregate merges the
    // keys anyway. Spilling reads the rest of the input to disk before the
    // first row comes out, so nothing would arrive while the input is open.
    let n = 1_000_000i64;
    let pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    let ctx = context(PartitionedSource {
        partitions: vec![batches(0..n, 0..n)],
        held_open: true,
    })
    .with_memory_pool(pool);
    let want = (n as usize) * 2 / 3;
    let rows = rows_emitted_while_open(&ctx, want, Duration::from_secs(30)).await;
    assert!(
        rows >= want,
        "under a 4 MiB pool the partial aggregate emitted {rows} of {n} \
         distinct keys while its input stayed open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_counts_every_row_once_when_the_pool_refuses() {
    // The batch the pool refuses is partly in the table already: its rows
    // must be neither lost nor counted twice when the table is emitted.
    let (keys, repeats) = (300_000i64, 4i64);
    let pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    let ctx = context(PartitionedSource {
        partitions: vec![batches(
            (0..keys * repeats).map(|i| i % keys),
            0..keys * repeats,
        )],
        held_open: false,
    })
    .with_memory_pool(pool.clone());
    let out = collect_all(&ctx, &partial_plan()).await;
    assert_every_row_counted_once(&out, keys, repeats);
    assert_eq!(
        pool.reserved(),
        0,
        "the partial aggregate released its memory"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_aggregate_finishes_when_the_pool_has_no_room_for_one_batch() {
    // Another operator holds all but 64 KiB, so even an empty table cannot
    // take the first batch. There is nothing to emit that would make room;
    // the aggregate must still get through its input.
    let (keys, repeats) = (50_000i64, 2i64);
    let pool = Arc::new(GreedyMemoryPool::new(4 * 1024 * 1024));
    let mut other = MemoryConsumer::new("other operator").register(pool.clone());
    other.try_grow(4 * 1024 * 1024 - 64 * 1024).unwrap();
    let ctx = context(PartitionedSource {
        partitions: vec![batches(
            (0..keys * repeats).map(|i| i % keys),
            0..keys * repeats,
        )],
        held_open: false,
    })
    .with_memory_pool(pool);
    let out = tokio::time::timeout(Duration::from_secs(30), collect_all(&ctx, &partial_plan()))
        .await
        .expect("the partial aggregate never finished");
    assert_every_row_counted_once(&out, keys, repeats);
}
