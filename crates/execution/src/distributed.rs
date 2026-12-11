//! Distributed execution operators: shuffle, broadcast, merge.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::stream::{collect_stream, stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{self, DataType as ArrowDataType};
use async_trait::async_trait;

use crate::datasource::column_info_to_arrow_schema;
use crate::operator::ExecutionPlan;

pub use crate::merge::MergeExec;

// ===========================================================================
// ShuffleWriteExec
// ===========================================================================

/// Hash-partitions input rows and writes them to an OutputBuffer.
///
/// This is a terminal operator — it doesn't produce a stream. Instead,
/// `execute()` returns an empty stream after writing all data.
#[derive(Debug)]
pub struct ShuffleWriteExec {
    /// Input plan to read from.
    pub input: Arc<dyn ExecutionPlan>,
    /// Column indices to hash for partitioning.
    pub partition_columns: Vec<usize>,
    /// Number of output partitions.
    pub num_partitions: usize,
}

impl ShuffleWriteExec {
    /// Hash-partition a batch of rows. Returns a Vec of (partition_id, row_indices).
    pub fn partition_batch(&self, batch: &RecordBatch) -> Result<Vec<Vec<u32>>, ExecutionError> {
        let mut partitions: Vec<Vec<u32>> = vec![Vec::new(); self.num_partitions];

        for row in 0..batch.num_rows() {
            // Check for nulls in partition columns — assign to partition 0.
            let has_null = self
                .partition_columns
                .iter()
                .any(|&col| batch.column(col).is_null(row));

            let partition = if has_null {
                0
            } else {
                let hash = hash_row(batch, &self.partition_columns, row)?;
                (hash % self.num_partitions as u64) as usize
            };

            partitions[partition].push(row as u32);
        }

        Ok(partitions)
    }
}

#[async_trait]
impl ExecutionPlan for ShuffleWriteExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        // Collect input and partition — actual writing to OutputBuffer is done
        // by the TaskManager that wraps this operator.
        let stream = self.input.execute(partition).await?;
        let batches = collect_stream(stream)
            .await
            .map_err(|e| ExecutionError::upstream("shuffle collect", e))?;

        // For now, return all batches as-is (the partition_batch method is
        // available for the TaskManager to use when writing to OutputBuffer).
        let schema = column_info_to_arrow_schema(&self.schema());
        Ok(stream_from_batches(schema, batches))
    }

    fn display_name(&self) -> &str {
        "ShuffleWriteExec"
    }
}

// ===========================================================================
// BroadcastExec
// ===========================================================================

/// Replicates all input data — the output stream contains all input batches.
/// The actual replication to multiple partitions is handled by the TaskManager.
#[derive(Debug)]
pub struct BroadcastExec {
    /// Input plan to read from.
    pub input: Arc<dyn ExecutionPlan>,
}

#[async_trait]
impl ExecutionPlan for BroadcastExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        // Just pass through — broadcasting (writing to all partitions) is
        // handled by the TaskManager.
        self.input.execute(partition).await
    }

    fn display_name(&self) -> &str {
        "BroadcastExec"
    }
}

// ===========================================================================
// Hash helpers
// ===========================================================================

fn hash_row(batch: &RecordBatch, key_indices: &[usize], row: usize) -> Result<u64, ExecutionError> {
    use std::hash::Hasher;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();

    for &col_idx in key_indices {
        let col = batch.column(col_idx);
        hash_value(col, row, &mut hasher)?;
    }

    Ok(hasher.finish())
}

fn hash_value(
    arr: &ArrayRef,
    index: usize,
    hasher: &mut impl std::hash::Hasher,
) -> Result<(), ExecutionError> {
    use std::hash::Hash;
    match arr.data_type() {
        ArrowDataType::Int32 => {
            i64::from(arr.as_primitive::<datatypes::Int32Type>().value(index)).hash(hasher);
        }
        ArrowDataType::Int64 => {
            arr.as_primitive::<datatypes::Int64Type>()
                .value(index)
                .hash(hasher);
        }
        ArrowDataType::Utf8 => {
            arr.as_string::<i32>().value(index).hash(hasher);
        }
        dt => {
            return Err(ExecutionError::InvalidOperation(format!(
                "unsupported shuffle key type: {dt:?}"
            )));
        }
    }
    Ok(())
}

// ===========================================================================
// DistributionStrategy
// ===========================================================================

/// Strategy for distributing join data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistributionStrategy {
    /// Broadcast the smaller side to all workers.
    Broadcast,
    /// Hash-partition both sides on join keys.
    HashPartition,
}

impl DistributionStrategy {
    /// Choose strategy based on estimated row count.
    /// If the smaller side has fewer rows than the threshold, broadcast.
    pub fn choose(smaller_side_rows: Option<usize>, threshold: usize) -> Self {
        match smaller_side_rows {
            Some(rows) if rows <= threshold => Self::Broadcast,
            _ => Self::HashPartition,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasource::InMemoryDataSource;
    use crate::operator::ScanExec;
    use crate::scan_context::ScanContext;
    use arneb_common::memory_pool::UnboundedMemoryPool;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn make_source(ids: Vec<i32>, names: Vec<&str>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();
        let ds = InMemoryDataSource::new(
            vec![
                ColumnInfo {
                    name: "id".into(),
                    data_type: arneb_common::types::DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "name".into(),
                    data_type: arneb_common::types::DataType::Utf8,
                    nullable: false,
                },
            ],
            vec![batch],
        );
        Arc::new(ScanExec {
            source: Arc::new(ds),
            _table_name: "test".into(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        })
    }

    #[tokio::test]
    async fn shuffle_partition_distribution() {
        let source = make_source(vec![1, 2, 3, 4, 5, 6], vec!["a", "b", "c", "d", "e", "f"]);
        let shuffle = ShuffleWriteExec {
            input: source,
            partition_columns: vec![0],
            num_partitions: 3,
        };

        let stream = shuffle.input.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let partitions = shuffle.partition_batch(&batches[0]).unwrap();

        // All 6 rows should be distributed across 3 partitions.
        let total: usize = partitions.iter().map(|p| p.len()).sum();
        assert_eq!(total, 6);
        assert_eq!(partitions.len(), 3);
    }

    #[tokio::test]
    async fn broadcast_passes_through() {
        let source = make_source(vec![1, 2, 3], vec!["a", "b", "c"]);
        let broadcast = BroadcastExec { input: source };

        let stream = broadcast.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn merge_two_sorted_inputs() {
        use crate::merge::MergeConfig;
        use arneb_planner::{PlanExpr, SortExpr};

        let src1 = make_source(vec![1, 3, 5], vec!["a", "c", "e"]);
        let src2 = make_source(vec![2, 4, 6], vec!["b", "d", "f"]);
        let schema = src1.schema();
        let merge = MergeExec::new(
            vec![src1, src2],
            vec![SortExpr {
                expr: PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                },
                asc: true,
                nulls_first: false,
            }],
            schema,
            MergeConfig::default(),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let stream = merge.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_primitive::<datatypes::Int32Type>()
                .values(),
            &[1, 2, 3, 4, 5, 6]
        );
    }

    #[tokio::test]
    async fn merge_empty_inputs() {
        let merge = MergeExec::new(
            vec![],
            vec![],
            vec![ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            crate::merge::MergeConfig::default(),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let stream = merge.execute(0).await.unwrap();
        assert!(collect_stream(stream).await.unwrap().is_empty());
    }

    #[test]
    fn distribution_strategy_broadcast() {
        assert_eq!(
            DistributionStrategy::choose(Some(100), 10_000),
            DistributionStrategy::Broadcast
        );
    }

    #[test]
    fn distribution_strategy_hash() {
        assert_eq!(
            DistributionStrategy::choose(Some(100_000), 10_000),
            DistributionStrategy::HashPartition
        );
    }

    #[test]
    fn distribution_strategy_unknown_defaults_to_hash() {
        assert_eq!(
            DistributionStrategy::choose(None, 10_000),
            DistributionStrategy::HashPartition
        );
    }
}

// ===========================================================================
// ExchangeExec — reads from a remote worker's OutputBuffer via Flight RPC
// ===========================================================================

/// Physical operator that reads data from a remote worker via Arrow Flight.
#[derive(Debug)]
pub struct ExchangeExec {
    /// Remote worker's Flight RPC address (e.g., "http://127.0.0.1:9091").
    remote_address: String,
    /// Task ID on the remote worker.
    task_id: String,
    /// Partition to fetch.
    partition_id: u32,
    /// Expected output schema.
    schema_info: Vec<ColumnInfo>,
    /// The query's pool the received batches are reserved on while this
    /// node holds them (#247; see [`crate::operator::CoalescingStream`]).
    // Read only when the `distributed` feature reads remote workers.
    #[cfg_attr(not(feature = "distributed"), allow(dead_code))]
    memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
    /// High-water mark of that reservation, for
    /// [`ExecutionPlan::peak_bytes_reserved`].
    peak_reserved: Arc<std::sync::atomic::AtomicUsize>,
}

impl ExchangeExec {
    /// Create a new ExchangeExec for reading from a remote worker. The
    /// batches it has received and not yet handed on are reserved on
    /// `memory_pool`.
    pub fn new(
        remote_address: String,
        task_id: String,
        partition_id: u32,
        schema_info: Vec<ColumnInfo>,
        memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ) -> Self {
        Self {
            remote_address,
            task_id,
            partition_id,
            schema_info,
            memory_pool,
            peak_reserved: Arc::default(),
        }
    }
}

impl std::fmt::Display for ExchangeExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ExchangeExec({}:{}:{})",
            self.remote_address, self.task_id, self.partition_id
        )
    }
}

#[async_trait]
impl ExecutionPlan for ExchangeExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema_info.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        // Pull batches from the remote worker's OutputBuffer via Arrow
        // Flight `do_get` with ticket `task_id:partition_id`. The
        // worker registered its buffer on `flight_state` at the end
        // of `task_manager::execute_task`; this call now produces the
        // actual cross-node stream that distributed coord plans need.
        #[cfg(not(feature = "distributed"))]
        {
            Err(ExecutionError::InvalidOperation(format!(
                "ExchangeExec({}): this build reads no remote workers (the \
                 `distributed` feature of arneb-execution is off)",
                self.remote_address
            )))
        }
        #[cfg(feature = "distributed")]
        {
            let client = arneb_rpc::ExchangeClient::new(self.remote_address.clone());
            let inner = client
                .fetch_partition(&self.task_id, self.partition_id as usize)
                .await?;
            // N2-Q18 (2026-05-29): coalesce the tiny batches that arrive over
            // Flight (a join→filter→exchange pipeline fragments lineitem-scale
            // intermediates down to ~850 rows/batch). Without this, downstream
            // ProjectionExec/Aggregate pay per-batch overhead on tens of
            // thousands of micro-batches (Q18 SF10: 35257 batches, 7.2 s in
            // ProjectionExec alone). Coalescing to ~8192 rows cuts the batch
            // count ~10×. Pure batching transform — preserves order + content.
            // The batches it holds are reserved on the query's pool (#247).
            let reservation = crate::memory_pool::MemoryConsumer::new("ExchangeExec")
                .register(Arc::clone(&self.memory_pool));
            let coalesced = crate::operator::coalesce_stream(
                inner,
                reservation,
                Arc::clone(&self.peak_reserved),
            );
            Ok(crate::operator::profile_stream(
                "ExchangeExec",
                self.partition_id as usize,
                coalesced,
            ))
        }
    }

    fn display_name(&self) -> &str {
        "ExchangeExec"
    }

    fn peak_bytes_reserved(&self) -> usize {
        self.peak_reserved
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(all(test, feature = "distributed"))]
mod exchange_tests {
    use super::*;
    use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;

    /// `ExchangeExec` reserves the batches it receives over Flight on the
    /// query's pool while it holds them, and the reservation returns to
    /// zero once the stream is drained; the rows are unchanged.
    #[tokio::test]
    async fn exchange_reserves_received_batches_and_releases_them() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let state = arneb_rpc::FlightState::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state.clone()));

        // 50 batches of 500 rows, which the exchange coalesces.
        let mut buf = arneb_rpc::OutputBuffer::single(64, schema.clone());
        let sender = buf.take_senders().into_iter().next().unwrap();
        state.register_partitioned_buffer("q.task-1".into(), buf);
        let sent: Vec<i32> = (0..25_000).collect();
        for chunk in sent.chunks(500) {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(chunk.to_vec()))],
            )
            .unwrap();
            sender.send(batch).await.unwrap();
        }
        drop(sender);

        let pool = Arc::new(GreedyMemoryPool::new(1 << 40));
        let exchange = ExchangeExec::new(
            addr,
            "q.task-1".into(),
            0,
            vec![ColumnInfo {
                name: "v".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            pool.clone() as Arc<dyn MemoryPool>,
        );
        let mut stream = exchange.execute(0).await.unwrap();
        let mut received = Vec::new();
        let mut batches = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            // The batch handed on stays reserved until the next poll.
            assert!(pool.reserved() >= crate::operator::record_batch_bytes(&batch));
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            received.extend(col.values().iter().copied());
            batches += 1;
        }
        assert_eq!(received, sent);
        // 500-row inputs flush at the first count >= 8192: 8500 + 8500 + 8000.
        assert_eq!(batches, 3, "the received batches are coalesced");
        assert_eq!(pool.reserved(), 0);
        assert!(exchange.peak_bytes_reserved() > 0);
        assert!(exchange.peak_bytes_reserved() <= pool.reserved_peak());
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }
}
