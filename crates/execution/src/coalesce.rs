//! `CoalescePartitionsExec`: merges N input partitions into 1 output stream.
//!
//! Each input partition is driven by its own `tokio::spawn`ed task. The
//! spawned tasks push their batches into a bounded `mpsc::channel`; the
//! returned `Stream` forwards batches in arrival order (no ordering
//! guarantee across partitions — operators that need ordering wrap a
//! sort-merge instead).
//!
//! Bounded channel capacity (default 4 batches per partition × N) gives
//! back-pressure: when downstream stalls, the channel fills, the
//! producer tasks `await` on `send` and stop reading the source.
//!
//! Batches waiting in the channel are counted on the operator's memory pool
//! (the query pool under the planner) until the consumer receives them, and
//! a producer waits for room in the pool once the channel holds a batch; see
//! [`crate::channel_memory`]. Nothing is counted when that pool is unbounded.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arrow::array::RecordBatch;
use async_trait::async_trait;
use futures::Stream;

use crate::channel_memory::{ChannelBytes, ChannelMemory, ChannelReservation};
use crate::memory_pool::{MemoryPool, UnboundedMemoryPool};
use crate::operator::ExecutionPlan;
use crate::panics;
use crate::partitioning::Partitioning;
use crate::task_guard::TaskGroup;

const DEFAULT_CHANNEL_CAPACITY: usize = 4;

/// Single-output operator that drains every input partition concurrently
/// and forwards batches into one merged stream.
#[derive(Debug)]
pub struct CoalescePartitionsExec {
    input: Arc<dyn ExecutionPlan>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl CoalescePartitionsExec {
    /// Wrap `input` so its multiple output partitions are merged into one
    /// sequential stream.
    pub fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            input,
            memory_pool: Arc::new(UnboundedMemoryPool::new()),
        }
    }

    /// Count the batches buffered in the merge channel on `memory_pool`
    /// (normally the query's pool) instead of an unbounded one.
    pub fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = memory_pool;
        self
    }
}

#[async_trait]
impl ExecutionPlan for CoalescePartitionsExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    fn display_name(&self) -> &str {
        "CoalescePartitionsExec"
    }

    fn output_partitioning(&self) -> Partitioning {
        Partitioning::UnknownPartitioning(1)
    }

    fn required_input_partitioning(&self) -> Vec<Partitioning> {
        vec![self.input.output_partitioning()]
    }

    fn inject_dynamic_filter(&self, filter: arneb_planner::PlanExpr, target_index: usize) {
        // Schema-preserving: same column layout, pass through.
        self.input.inject_dynamic_filter(filter, target_index);
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        self.input.is_leaf_scan_subtree()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition != 0 {
            return Err(ExecutionError::InvalidOperation(format!(
                "CoalescePartitionsExec is single-output; partition {partition} out of range"
            )));
        }

        let n = self.input.output_partitioning().partition_count();
        // Fast path: nothing to coalesce.
        if n <= 1 {
            return self.input.execute(0).await;
        }

        let capacity = DEFAULT_CHANNEL_CAPACITY * n;
        let (tx, rx) = tokio::sync::mpsc::channel::<ChannelItem>(capacity);
        let memory = ChannelMemory::new(
            Arc::clone(&self.memory_pool),
            "CoalescePartitionsExec.channel",
        );
        let channel = Arc::new(ChannelBytes::default());
        let schema = crate::datasource::column_info_to_arrow_schema(&self.schema());

        // Dropping the output stream aborts the tasks, so an input still
        // waiting for its first batch is dropped too (#335).
        let mut tasks = TaskGroup::default();
        for p in 0..n {
            let tx = tx.clone();
            let input = Arc::clone(&self.input);
            let (memory, channel) = (memory.clone(), Arc::clone(&channel));
            tasks.spawn(async move {
                match panics::execute(input.as_ref(), p).await {
                    Ok(mut stream) => {
                        while let Some(item) = panics::next(&mut stream).await {
                            let item = match item {
                                Ok(batch) => {
                                    let reservation = memory
                                        .reserve_with(&channel, || {
                                            crate::operator::record_batch_bytes(&batch)
                                        })
                                        .await;
                                    Ok((batch, reservation))
                                }
                                Err(e) => Err(e),
                            };
                            let failed = item.is_err();
                            if tx.send(item).await.is_err() || failed {
                                // Receiver dropped — graceful shutdown — or
                                // an input that must not be read any more.
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(ArnebError::Execution(e))).await;
                    }
                }
            });
        }
        drop(tx); // channel closes when all spawned senders drop

        Ok(Box::pin(CoalesceStream {
            rx,
            schema,
            _tasks: tasks,
        }))
    }
}

/// A batch with its channel reservation, or an error.
type ChannelItem = Result<(RecordBatch, ChannelReservation), ArnebError>;

struct CoalesceStream {
    rx: tokio::sync::mpsc::Receiver<ChannelItem>,
    schema: arrow::datatypes::SchemaRef,
    _tasks: TaskGroup,
}

impl Stream for CoalesceStream {
    type Item = Result<RecordBatch, ArnebError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Receiving the batch drops its reservation: it has left the
        // channel and is now the consumer's memory.
        self.rx
            .poll_recv(cx)
            .map(|item| item.map(|r| r.map(|(batch, _reservation)| batch)))
    }
}

impl RecordBatchStream for CoalesceStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task_guard::tests::{dropped_soon, StalledExec};
    use futures::StreamExt;

    #[tokio::test]
    async fn dropping_the_stream_drops_an_input_that_never_produced() {
        let (input, dropped) = StalledExec::new(2);
        let stream = CoalescePartitionsExec::new(input).execute(0).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
        drop(stream);
        assert!(dropped_soon(&dropped).await);
    }

    use crate::memory_pool::GreedyMemoryPool;
    use arneb_common::types::{ColumnInfo, DataType};
    use arrow::array::Int64Array;
    use std::time::Duration;

    /// `partitions` partitions of `batches` batches of 1 000 Int64 rows.
    #[derive(Debug)]
    struct BatchesExec {
        partitions: usize,
        batches: usize,
    }

    impl BatchesExec {
        fn batch(first: i64) -> RecordBatch {
            let schema = crate::datasource::column_info_to_arrow_schema(&Self::columns());
            RecordBatch::try_new(
                schema,
                vec![Arc::new(Int64Array::from_iter_values(first..first + 1000))],
            )
            .unwrap()
        }

        fn batch_bytes() -> usize {
            crate::operator::record_batch_bytes(&Self::batch(0))
        }

        fn columns() -> Vec<ColumnInfo> {
            vec![ColumnInfo {
                name: "v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }]
        }
    }

    #[async_trait]
    impl ExecutionPlan for BatchesExec {
        fn schema(&self) -> Vec<ColumnInfo> {
            Self::columns()
        }

        fn display_name(&self) -> &str {
            "BatchesExec"
        }

        fn output_partitioning(&self) -> Partitioning {
            Partitioning::UnknownPartitioning(self.partitions)
        }

        async fn execute(
            &self,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            let start = (partition * self.batches * 1000) as i64;
            let batches = (0..self.batches)
                .map(|b| Self::batch(start + b as i64 * 1000))
                .collect();
            let schema = crate::datasource::column_info_to_arrow_schema(&Self::columns());
            Ok(arneb_common::stream::stream_from_batches(schema, batches))
        }
    }

    /// Poll `f` until it holds or 2 s pass.
    async fn eventually(f: impl Fn() -> bool) -> bool {
        for _ in 0..200 {
            if f() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        f()
    }

    fn values(batches: &[RecordBatch]) -> Vec<i64> {
        let mut v: Vec<i64> = batches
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
        v.sort_unstable();
        v
    }

    #[tokio::test]
    async fn the_pool_counts_the_batches_waiting_in_the_channel() {
        // 4 × 3 batches fit in the channel (capacity 4 per partition).
        let input = Arc::new(BatchesExec {
            partitions: 4,
            batches: 3,
        });
        let bytes = BatchesExec::batch_bytes();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let mut stream = CoalescePartitionsExec::new(input)
            .with_memory_pool(pool.clone())
            .execute(0)
            .await
            .unwrap();
        assert!(eventually(|| pool.reserved() == 12 * bytes).await);
        // Receiving a batch hands it to the consumer and releases it.
        let mut out = vec![stream.next().await.unwrap().unwrap()];
        assert_eq!(pool.reserved(), 11 * bytes);
        while let Some(b) = stream.next().await {
            out.push(b.unwrap());
        }
        assert_eq!(pool.reserved(), 0, "released at end of stream");
        assert_eq!(values(&out), (0..12_000).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn dropping_the_stream_releases_the_buffered_batches() {
        let input = Arc::new(BatchesExec {
            partitions: 4,
            batches: 50,
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let mut stream = CoalescePartitionsExec::new(input)
            .with_memory_pool(pool.clone())
            .execute(0)
            .await
            .unwrap();
        stream.next().await.unwrap().unwrap();
        assert!(eventually(|| pool.reserved() >= 16 * BatchesExec::batch_bytes()).await);
        drop(stream);
        assert!(
            eventually(|| pool.reserved() == 0).await,
            "still reserved: {}",
            pool.reserved()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn under_a_cap_the_producers_wait_instead_of_growing_past_it() {
        const PARTITIONS: usize = 8;
        const BATCHES: usize = 20;
        let bytes = BatchesExec::batch_bytes();
        let expected: Vec<i64> = (0..(PARTITIONS * BATCHES * 1000) as i64).collect();
        let run = |pool: Arc<dyn MemoryPool>| async move {
            let input = Arc::new(BatchesExec {
                partitions: PARTITIONS,
                batches: BATCHES,
            });
            let mut stream = CoalescePartitionsExec::new(input)
                .with_memory_pool(pool.clone())
                .execute(0)
                .await
                .unwrap();
            let mut out = Vec::new();
            while let Some(b) = stream.next().await {
                out.push(b.unwrap());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            values(&out)
        };

        // Uncapped, a slow consumer leaves the channel full: 4 batches per
        // partition. Before #247 item 4 none of it was on the pool.
        let roomy = Arc::new(GreedyMemoryPool::new(1 << 30));
        assert_eq!(run(roomy.clone()).await, expected);
        assert_eq!(roomy.reserved(), 0);
        assert!(
            roomy.reserved_peak() >= 16 * bytes,
            "uncapped peak {} should be most of the channel",
            roomy.reserved_peak()
        );

        // Capped at 3 batches, another consumer holding one: the pool's
        // count stays within the cap (a forced batch is not counted on it),
        // same rows.
        let cap = 3 * bytes;
        let capped = Arc::new(GreedyMemoryPool::new(cap));
        let pool: Arc<dyn MemoryPool> = capped.clone();
        let mut other = crate::memory_pool::MemoryConsumer::new("Other").register(pool.clone());
        other.try_grow(bytes).unwrap();
        assert_eq!(run(pool.clone()).await, expected, "same rows under the cap");
        assert_eq!(
            pool.reserved(),
            bytes,
            "only the other consumer's bytes remain"
        );
        assert!(
            capped.reserved_peak() <= cap,
            "peak {} > cap {cap}",
            capped.reserved_peak()
        );
        drop(other);
        assert_eq!(pool.reserved(), 0);
    }
}
