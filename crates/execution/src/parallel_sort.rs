//! Global sort over independently sorted input partitions.
//!
//! Each partition materializes one sorted batch in the query memory pool.
//! [`MergeExec`] reads the sorted runs and emits the final stream in bounded
//! batches. A shared semaphore caps the number of blocking sorts.

use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Instant;

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::{BatchMemorySizer, MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::SortExpr;
use arrow::array::{Array, RecordBatch};
use arrow::compute;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::Stream;
use tokio::sync::Semaphore;

use crate::merge::{MergeConfig, MergeExec};
use crate::operator::{
    collect_stream_pool_tracked, profile_stream, record_batch_bytes, sort_indices, ExecutionPlan,
};
use crate::task_guard::AbortOnDrop;

/// Build one sort per input partition and merge them into a single output.
pub(crate) fn parallel_sort(
    input: Arc<dyn ExecutionPlan>,
    order_by: Vec<SortExpr>,
    pool: Arc<dyn MemoryPool>,
    parallelism: usize,
) -> Arc<dyn ExecutionPlan> {
    let partitions = input.output_partitioning().partition_count();
    let slots = Arc::new(Semaphore::new(parallelism.max(1)));
    let order_by: Arc<[SortExpr]> = order_by.into();

    let lanes = (0..partitions)
        .map(|partition| {
            Arc::new(PartitionSortExec {
                input: input.clone(),
                partition,
                order_by: order_by.clone(),
                pool: pool.clone(),
                slots: slots.clone(),
            }) as Arc<dyn ExecutionPlan>
        })
        .collect();

    Arc::new(MergeExec::with_shared_order(
        lanes,
        order_by,
        input.schema(),
        MergeConfig::default(),
        pool,
    ))
}

/// Sort one fixed partition of the input for the global merge.
#[derive(Debug)]
struct PartitionSortExec {
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    order_by: Arc<[SortExpr]>,
    pool: Arc<dyn MemoryPool>,
    /// Shared by all partition sorts in this plan.
    slots: Arc<Semaphore>,
}

#[async_trait]
impl ExecutionPlan for PartitionSortExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    fn display_name(&self) -> &str {
        "PartitionSortExec"
    }

    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        if partition != 0 {
            return Err(ExecutionError::InvalidOperation(format!(
                "PartitionSortExec has one output, got partition {partition}"
            )));
        }

        let started = Instant::now();
        let input = self.input.clone();
        let pool = self.pool.clone();
        let input_partition = self.partition;

        // Scan partitions concurrently. Cancelling the merge open also aborts
        // scans still waiting on upstream batches.
        let (schema, batches, reservation) = AbortOnDrop::spawn(async move {
            let stream = input.execute(input_partition).await?;
            let schema = stream.schema();

            let (batches, reservation) =
                collect_stream_pool_tracked(stream, pool, "PartitionSortExec").await?;
            Ok::<_, ExecutionError>((schema, batches, reservation))
        })
        .await
        .map_err(|err| ExecutionError::InvalidOperation(format!("partition scan task: {err}")))??;
        let collect_ms = started.elapsed().as_millis() as u64;

        // Only the blocking sort holds a permit. It keeps the permit until
        // it exits, even if the caller cancels while an Arrow kernel is running.
        let permit = self.slots.clone().acquire_owned().await.map_err(|err| {
            ExecutionError::InvalidOperation(format!("partition sort semaphore: {err}"))
        })?;
        let order_by = self.order_by.clone();
        let pool = self.pool.clone();
        let sorted = run_sort_task(move |cancellation| {
            let _permit = permit;
            materialize_sorted(batches, reservation, &order_by, pool, cancellation)
        })
        .await?;

        let schema = sorted.as_ref().map_or(schema, |(batch, _)| batch.schema());
        tracing::info!(
            target: "arneb::profile",
            op = "PartitionSortExec.phases",
            partition = self.partition,
            collect_ms,
            total_ms = started.elapsed().as_millis() as u64,
            rows = sorted.as_ref().map_or(0, |(batch, _)| batch.num_rows()),
            pool_peak_bytes = self.pool.reserved_peak(),
            "partition sort complete"
        );

        let stream = Box::pin(SortedStream { schema, sorted });
        if tracing::enabled!(target: "arneb::profile", tracing::Level::INFO) {
            Ok(profile_stream("PartitionSortExec", self.partition, stream))
        } else {
            Ok(stream)
        }
    }
}

/// Run a blocking sort with a cancellation signal tied to the awaiting future.
async fn run_sort_task<T: Send + 'static>(
    work: impl FnOnce(&Weak<()>) -> Result<T, ExecutionError> + Send + 'static,
) -> Result<T, ExecutionError> {
    let live = Arc::new(());
    let cancellation = Arc::downgrade(&live);

    // A running blocking task stops at the next checkpoint after the future
    // drops its strong reference.
    let result = AbortOnDrop::spawn_blocking(move || work(&cancellation))
        .await
        .map_err(|err| ExecutionError::InvalidOperation(format!("partition sort task: {err}")))?;
    drop(live);
    result
}

fn check_cancelled(live: &Weak<()>) -> Result<(), ExecutionError> {
    if live.strong_count() == 0 {
        return Err(ExecutionError::InvalidOperation(
            "partition sort cancelled".into(),
        ));
    }

    Ok(())
}

/// Materialize a sorted run and keep its retained buffers charged to the pool.
fn materialize_sorted(
    mut batches: Vec<RecordBatch>,
    mut reservation: MemoryReservation,
    order_by: &[SortExpr],
    pool: Arc<dyn MemoryPool>,
    live: &Weak<()>,
) -> Result<Option<(RecordBatch, MemoryReservation)>, ExecutionError> {
    check_cancelled(live)?;

    batches.retain(|batch| batch.num_rows() > 0);
    if batches.is_empty() {
        return Ok(None);
    }

    // Reuse a single input batch. When concatenating, reserve room for the
    // combined batch while the original buffers are still live.
    let combined = if batches.len() == 1 {
        batches.pop().unwrap()
    } else {
        reservation.try_grow(reservation.size())?;
        compute::concat_batches(&batches[0].schema(), &batches)?
    };
    drop(batches);
    reservation.try_resize(record_batch_bytes(&combined))?;

    check_cancelled(live)?;

    // Reserve the row permutation before sorting, then settle to its actual size.
    let mut index_reservation =
        MemoryConsumer::new("PartitionSortExec.indices").register(pool.clone());
    index_reservation.try_grow(
        combined
            .num_rows()
            .saturating_mul(std::mem::size_of::<u32>()),
    )?;
    let indices = sort_indices(&combined, order_by)?;
    index_reservation.try_resize(indices.get_buffer_memory_size())?;

    check_cancelled(live)?;

    // The merger handles output batching, so take the whole run in one pass.
    let sorted = compute::take_record_batch(&combined, &indices)?;
    check_cancelled(live)?;

    // Arrow take can share buffers with the input (for example, string view
    // data). Count the output first, then release only input-exclusive bytes.
    let mut sizer = BatchMemorySizer::default();
    let sorted_bytes = sizer.add(&sorted);
    let input_only_bytes = sizer.add(&combined);
    reservation.try_resize(sorted_bytes + input_only_bytes)?;
    drop(combined);
    reservation.shrink(input_only_bytes);

    Ok(Some((sorted, reservation)))
}

/// Keep the sorted run charged until it is handed off to the merge.
struct SortedStream {
    schema: SchemaRef,
    sorted: Option<(RecordBatch, MemoryReservation)>,
}

impl Stream for SortedStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.sorted.take().map(|(batch, _reservation)| Ok(batch)))
    }
}

impl RecordBatchStream for SortedStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task_guard::tests::{dropped_soon, StalledExec};
    use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use arneb_common::stream::stream_from_batches;
    use arneb_planner::PlanExpr;
    use arrow::array::{ArrayRef, Int64Array};
    use std::time::Duration;

    fn order_by_id() -> SortExpr {
        SortExpr {
            expr: PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            },
            asc: true,
            nulls_first: false,
        }
    }

    fn id_batch() -> RecordBatch {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values((0..1024).rev()));
        RecordBatch::try_from_iter([("id", ids)]).unwrap()
    }

    async fn assert_sort_exhausted(batches: Vec<RecordBatch>, limit: usize, expected_peak: usize) {
        let pool = Arc::new(GreedyMemoryPool::new(limit));
        let stream = stream_from_batches(batches[0].schema(), batches);
        let (batches, reservation) =
            collect_stream_pool_tracked(stream, pool.clone(), "PartitionSortExec")
                .await
                .unwrap();
        let live = Arc::new(());
        let result = materialize_sorted(
            batches,
            reservation,
            &[order_by_id()],
            pool.clone(),
            &Arc::downgrade(&live),
        );
        assert!(matches!(result, Err(ExecutionError::ResourceExhausted(_))));
        assert_eq!(pool.reserved_peak(), expected_peak);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn partition_sort_releases_input_when_concat_exceeds_budget() {
        let batches = vec![id_batch(), id_batch()];
        let input_bytes = batches.iter().map(record_batch_bytes).sum();
        // Let the indices fit so a missing concat reservation raises the observed peak.
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let index_bytes = rows * std::mem::size_of::<u32>();
        assert_sort_exhausted(batches, input_bytes + index_bytes, input_bytes).await;
    }

    #[tokio::test]
    async fn partition_sort_releases_input_and_indices_when_take_exceeds_budget() {
        // A single batch skips concat. Its indices fit, but the take result does not.
        let batch = id_batch();
        let input_bytes = record_batch_bytes(&batch);
        let index_bytes = batch.num_rows() * std::mem::size_of::<u32>();
        assert_sort_exhausted(vec![batch], 2 * input_bytes, input_bytes + index_bytes).await;
    }

    #[tokio::test]
    async fn cancelling_started_sort_releases_its_reservation() {
        let pool = Arc::new(UnboundedMemoryPool::new());
        let mut reservation = MemoryConsumer::new("test sort").register(pool.clone());
        reservation.try_grow(1024).unwrap();

        let (started, wait_for_start) = tokio::sync::oneshot::channel();
        let (resume, wait_for_resume) = tokio::sync::oneshot::channel();
        let (finished, wait_for_finish) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(run_sort_task(move |cancellation| {
            started.send(()).unwrap();
            wait_for_resume.blocking_recv().unwrap();
            let result = check_cancelled(cancellation);
            drop(reservation);
            finished.send(result.is_err()).unwrap();
            result
        }));

        tokio::time::timeout(Duration::from_secs(5), wait_for_start)
            .await
            .unwrap()
            .unwrap();

        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(pool.reserved(), 1024);

        resume.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), wait_for_finish)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn cancelling_open_drops_pending_partition_scans() {
        let (input, dropped) = StalledExec::new(4);
        let pool = Arc::new(UnboundedMemoryPool::new());
        let exec = parallel_sort(input, vec![order_by_id()], pool.clone(), 2);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), exec.execute(0))
                .await
                .is_err()
        );

        assert!(dropped_soon(&dropped).await);
        assert_eq!(pool.reserved(), 0);
    }
}
