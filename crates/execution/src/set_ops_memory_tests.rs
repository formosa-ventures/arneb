//! Memory accounting of DISTINCT, INTERSECT and EXCEPT (#564).
//!
//! Each operator reserves its row set against the query's pool, writes the
//! rows it has no room for to disk, and releases the reservation when its
//! stream ends or is dropped.

use super::*;
use arneb_common::error::ArnebError;
use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
use arneb_common::types::DataType;
use arrow::array::Int64Array;
use arrow::datatypes::{DataType as ArrowDataType, Field};

const BATCH_ROWS: i64 = 4096;

/// A leaf of `Int64` batches.
#[derive(Debug)]
struct Ints {
    batches: Vec<RecordBatch>,
}

#[async_trait]
impl ExecutionPlan for Ints {
    fn schema(&self) -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "v".to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }]
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        Ok(stream_from_batches(
            build_schema(&self.schema()),
            self.batches.clone(),
        ))
    }

    fn display_name(&self) -> &str {
        "Ints"
    }
}

/// The values `range`, in batches of `BATCH_ROWS`.
fn ints(range: std::ops::Range<i64>) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Int64,
        false,
    )]));
    let values: Vec<i64> = range.collect();
    let batches = values
        .chunks(BATCH_ROWS as usize)
        .map(|chunk| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(chunk.to_vec()))],
            )
            .unwrap()
        })
        .collect();
    Arc::new(Ints { batches })
}

fn values(batches: &[RecordBatch]) -> Vec<i64> {
    let mut out: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    out.sort_unstable();
    out
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Distinct,
    Intersect,
    Except,
}

const OPS: [Op; 3] = [Op::Distinct, Op::Intersect, Op::Except];

/// The operator over `n` distinct rows held in its set, plus the rows it
/// must return. DISTINCT sees every value twice; INTERSECT and EXCEPT build
/// their set from a right side of `n` rows.
fn plan(op: Op, n: i64, pool: Arc<dyn MemoryPool>) -> (Arc<dyn ExecutionPlan>, Vec<i64>) {
    match op {
        Op::Distinct => {
            let child = Arc::new(UnionAllExec::new(vec![ints(0..n), ints(0..n)]));
            (Arc::new(DistinctExec::new(child, pool)), (0..n).collect())
        }
        Op::Intersect => (
            Arc::new(IntersectExec::new(ints(n / 2..n + n / 2), ints(0..n), pool)),
            (n / 2..n).collect(),
        ),
        Op::Except => (
            Arc::new(ExceptExec::new(ints(n / 2..n + n / 2), ints(0..n), pool)),
            (n..n + n / 2).collect(),
        ),
    }
}

/// Runs `plan` to the end, surfacing an error from `execute` or the stream.
async fn run(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<RecordBatch>, ArnebError> {
    let stream = plan.execute(0).await.map_err(ArnebError::Execution)?;
    collect_stream(stream).await
}

/// Bytes past the limit that are recorded, not refused: the encoder and the
/// rows of one batch, and INTERSECT's bitset.
const FORCED: usize = 512 * 1024;

#[tokio::test]
async fn set_ops_spill_under_a_small_pool() {
    const LIMIT: usize = 512 * 1024;
    for op in OPS {
        let pool = Arc::new(GreedyMemoryPool::new(LIMIT));
        let (plan, expected) = plan(op, 100_000, pool.clone());
        // `values` sorts, so a row returned twice shows.
        assert_eq!(values(&run(&plan).await.unwrap()), expected, "{op:?}");
        assert!(
            pool.reserved_peak() <= LIMIT + FORCED,
            "{op:?}: peak {} over the limit {LIMIT}",
            pool.reserved_peak()
        );
        assert_eq!(pool.reserved(), 0, "{op:?}: reservation leaked");
    }
}

/// Another operator holds the whole pool: every pass has only
/// [`MIN_SET_BYTES`], so partitions spill again.
#[tokio::test]
async fn set_ops_finish_when_the_pool_has_no_room_at_all() {
    for op in OPS {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let mut other = MemoryConsumer::new("other").register(pool.clone());
        other.try_grow(1 << 20).unwrap();
        let (plan, expected) = plan(op, 100_000, pool.clone());
        assert_eq!(values(&run(&plan).await.unwrap()), expected, "{op:?}");
        assert_eq!(pool.reserved(), 1 << 20, "{op:?}: reservation leaked");
    }
}

#[tokio::test]
async fn dropping_a_spilling_set_op_releases_the_reservation() {
    for op in OPS {
        let pool = Arc::new(GreedyMemoryPool::new(512 * 1024));
        let (plan, _) = plan(op, 100_000, pool.clone());
        let mut stream = plan.execute(0).await.unwrap();
        stream.next().await.unwrap().unwrap();
        drop(stream);
        assert_eq!(pool.reserved(), 0, "{op:?}");
    }
}

/// `(k, s)` rows with NULLs and repeats, in batches of 500.
#[derive(Debug)]
struct Pairs {
    rows: Vec<Pair>,
    nullable: bool,
}

type Pair = (Option<i64>, Option<String>);

#[async_trait]
impl ExecutionPlan for Pairs {
    fn schema(&self) -> Vec<ColumnInfo> {
        [("k", DataType::Int64), ("s", DataType::Utf8)]
            .map(|(name, data_type)| ColumnInfo {
                name: name.to_string(),
                data_type,
                nullable: self.nullable,
            })
            .to_vec()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let schema = build_schema(&self.schema());
        let batches = self
            .rows
            .chunks(500)
            .map(|rows| {
                let k: Int64Array = rows.iter().map(|r| r.0).collect();
                let s: arrow::array::StringArray = rows.iter().map(|r| r.1.clone()).collect();
                RecordBatch::try_new(schema.clone(), vec![Arc::new(k), Arc::new(s)]).unwrap()
            })
            .collect();
        Ok(stream_from_batches(schema, batches))
    }

    fn display_name(&self) -> &str {
        "Pairs"
    }
}

fn pairs(rows: Vec<Pair>, nullable: bool) -> Arc<dyn ExecutionPlan> {
    Arc::new(Pairs { rows, nullable })
}

async fn run_pairs(plan: Arc<dyn ExecutionPlan>) -> Vec<Pair> {
    let mut out = Vec::new();
    for batch in run(&plan).await.unwrap() {
        let k = batch.column(0).as_any().downcast_ref::<Int64Array>();
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>();
        out.extend(
            k.unwrap()
                .iter()
                .zip(s.unwrap())
                .map(|(k, s)| (k, s.map(String::from))),
        );
    }
    out.sort();
    out
}

/// Repeats and NULLs on both sides, compared with sets built in the test.
#[tokio::test]
async fn spilled_set_ops_match_a_reference_set() {
    use std::collections::BTreeSet;
    // splitmix64
    let mut seed = 7u64;
    let mut random = |n: u64| {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let x = (seed ^ (seed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        (x ^ (x >> 27)) % n
    };
    let mut side = |n: usize| -> Vec<Pair> {
        (0..n)
            .map(|_| {
                let k = random(12_000);
                (
                    (k % 11 != 0).then_some(k as i64),
                    (k % 7 != 0).then(|| format!("text {}", k + random(2))),
                )
            })
            .collect()
    };
    let (left, right) = (side(24_000), side(16_000));
    let l: BTreeSet<_> = left.iter().cloned().collect();
    let r: BTreeSet<_> = right.iter().cloned().collect();
    // From "everything spills" to "nothing does".
    for limit in [1, 600 << 10, 64 << 20] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let (left, right) = (pairs(left.clone(), true), pairs(right.clone(), true));
        let distinct = DistinctExec::new(left.clone(), pool.clone());
        let intersect = IntersectExec::new(left.clone(), right.clone(), pool.clone());
        let except = ExceptExec::new(left, right, pool.clone());
        assert_eq!(
            run_pairs(Arc::new(distinct)).await,
            l.iter().cloned().collect::<Vec<_>>()
        );
        assert_eq!(
            run_pairs(Arc::new(intersect)).await,
            l.intersection(&r).cloned().collect::<Vec<_>>()
        );
        assert_eq!(
            run_pairs(Arc::new(except)).await,
            l.difference(&r).cloned().collect::<Vec<_>>()
        );
        assert_eq!(pool.reserved(), 0);
    }
}

/// The result takes the left side's schema, but NULLs on the right side
/// must still reach the disk.
#[tokio::test]
async fn nulls_on_the_right_spill_under_a_non_nullable_left() {
    let left: Vec<Pair> = (0..20_000)
        .map(|k| (Some(k), Some(k.to_string())))
        .collect();
    let right = (0..20_000)
        .map(|k| ((k % 2 == 0).then_some(k), Some(k.to_string())))
        .collect();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    let except = ExceptExec::new(pairs(left.clone(), false), pairs(right, true), pool);
    let mut expected: Vec<Pair> = left.into_iter().filter(|r| r.0.unwrap() % 2 == 1).collect();
    expected.sort();
    assert_eq!(run_pairs(Arc::new(except)).await, expected);
}

/// Rows larger than what a set may take past a refusal.
#[tokio::test]
async fn rows_larger_than_the_floor_still_finish() {
    let rows: Vec<Pair> = (0..40)
        .map(|k| {
            (
                Some(k % 20),
                Some("x".repeat(MIN_SET_BYTES + k as usize % 20)),
            )
        })
        .collect();
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
    let distinct = DistinctExec::new(pairs(rows, true), pool.clone());
    assert_eq!(run_pairs(Arc::new(distinct)).await.len(), 20);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn set_ops_within_the_pool_return_the_same_rows_as_unbounded() {
    for op in OPS {
        let (unbounded_plan, expected) = plan(op, 20_000, Arc::new(UnboundedMemoryPool::new()));
        let unbounded = values(&run(&unbounded_plan).await.unwrap());
        assert_eq!(unbounded, expected, "{op:?}");

        let pool = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let (plan, _) = plan(op, 20_000, pool.clone());
        let bounded = values(&run(&plan).await.unwrap());
        assert_eq!(bounded, unbounded, "{op:?}");
        assert!(pool.reserved_peak() > 0, "{op:?}: nothing was reserved");
        assert_eq!(pool.reserved(), 0, "{op:?}");
    }
}

#[tokio::test]
async fn reservation_is_released_when_the_stream_finishes() {
    for op in OPS {
        let pool = Arc::new(UnboundedMemoryPool::new());
        let (plan, _) = plan(op, 20_000, pool.clone());
        let mut stream = plan.execute(0).await.unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        // The stream is still alive; finishing it must already free the set.
        assert_eq!(pool.reserved(), 0, "{op:?}: set held after end of stream");
        assert!(pool.reserved_peak() > 0, "{op:?}");
        drop(stream);
        assert_eq!(pool.reserved(), 0, "{op:?}");
    }
}

#[tokio::test]
async fn reservation_is_released_when_the_stream_is_dropped_early() {
    for op in OPS {
        let pool = Arc::new(UnboundedMemoryPool::new());
        let (plan, _) = plan(op, 20_000, pool.clone());
        let mut stream = plan.execute(0).await.unwrap();
        // A LIMIT stops after its first batch and drops the stream.
        stream.next().await.unwrap().unwrap();
        assert!(pool.reserved() > 0, "{op:?}: the live set must be reserved");
        drop(stream);
        assert_eq!(pool.reserved(), 0, "{op:?}: set held after early drop");
    }
}

#[tokio::test]
async fn limit_over_set_op_releases_the_reservation() {
    for op in OPS {
        let pool = Arc::new(UnboundedMemoryPool::new());
        let (plan, _) = plan(op, 20_000, pool.clone());
        let limit = crate::operator::LimitExec {
            input: plan,
            limit: Some(10),
            offset: None,
        };
        let out = collect_stream(limit.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(out.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        assert_eq!(pool.reserved(), 0, "{op:?}");
    }
}

/// The reservation is the set's allocated capacity, not its length: a
/// `Vec` that just doubled counts at its new capacity.
#[test]
fn row_set_reserves_its_allocated_capacity() {
    let schema = Schema::new(vec![Field::new("v", ArrowDataType::Int64, false)]);
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let mut set = RowSet::new(&schema, MemoryConsumer::new("test").register(pool.clone())).unwrap();
    for start in (0..50_000i64).step_by(1000) {
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(start..start + 1000));
        set.insert_batch(&[col], 1000).unwrap();
        let RowSetStorage::Flat {
            converter,
            scratch,
            buffer,
            offsets,
            hashes,
            table,
            ..
        } = &set.storage
        else {
            unreachable!()
        };
        let allocated = converter.size()
            + scratch.size()
            + buffer.capacity()
            + offsets.capacity() * std::mem::size_of::<usize>()
            + hashes.capacity() * std::mem::size_of::<u64>()
            + table.allocation_size();
        assert_eq!(set.reserved_bytes(), allocated);
        assert_eq!(pool.reserved(), allocated);
    }
    assert_eq!(set.len(), 50_000);
    drop(set);
    assert_eq!(pool.reserved(), 0);
}
