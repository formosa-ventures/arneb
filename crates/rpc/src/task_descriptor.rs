//! Task descriptor for distributed task submission.

use arneb_common::identifiers::{QueryId, StageId, TaskId};
use arneb_common::{Domain, DynamicFilterId};
use serde::{Deserialize, Serialize};

/// Describes a task to be executed on a worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskDescriptor {
    /// Unique task identifier.
    pub task_id: TaskId,
    /// Stage this task belongs to.
    pub stage_id: StageId,
    /// Parent query identifier.
    pub query_id: QueryId,
    /// Serialized LogicalPlan fragment (JSON).
    pub plan_json: String,
    /// Output partitioning scheme.
    pub output_partitions: usize,
    /// A1.3 (2026-05-27): cross-fragment dynamic filters that already
    /// resolved on the coordinator before this task was dispatched. The
    /// worker seeds its per-task `DynamicFilterCollector` with these
    /// at admission time. Late arrivals (resolution after dispatch)
    /// come via the separate `notify_dynamic_filter` Flight Action.
    /// Default empty; inert until A1.4 wires the scan-side consumer.
    #[serde(default)]
    pub pending_dynamic_filters: Vec<(DynamicFilterId, Domain)>,
    /// W3-Hash.4 (2026-05-20): column indices the worker should hash on
    /// when producing >1 output partitions. When `output_partitions > 1`
    /// and this is non-empty, the worker wraps its physical plan with
    /// `RepartitionExec(Hash(cols, output_partitions))` so each output
    /// partition holds rows that hash to that bucket. Empty when no
    /// hash redistribution is needed (single-partition producer).
    #[serde(default)]
    pub output_hash_columns: Vec<u32>,
    /// B.1 (2026-05-20): when `true`, this task's output is broadcast —
    /// every downstream consumer task fetches the FULL output set
    /// independently rather than slicing by partition. The worker
    /// allocates a `BroadcastOutputBuffer` instead of a partitioned
    /// `OutputBuffer`. Ports the Ballista `shuffle_reader.broadcast`
    /// flag pattern (Apache-2.0). Default `false` keeps prior semantics.
    #[serde(default)]
    pub broadcast: bool,
    /// How many consumer tasks read this task's broadcast output, as
    /// consumers `0..n` (the `partition_id` of their tickets). Once all of
    /// them have read it to the end the worker frees the buffer without
    /// waiting for `release_query` (#181). `0` (the default): unknown, the
    /// buffer waits for `release_query` or the cleanup ceiling.
    #[serde(default)]
    pub broadcast_consumers: u32,
    /// How many stages read this task's output (shared-stages): equal stages
    /// of a query run once, and the readers of all of them read that one.
    /// With more than one, a partitioned output is kept until every reader has
    /// read all of its partitions, and reader `r` reads partition `p` of `n`
    /// under the ticket `r * n + p`. A broadcast output already serves any
    /// number of consumers: its tickets stay the consumers `0..n` of
    /// [`Self::broadcast_consumers`], counted over all readers. `1` (the
    /// default): one reader, which takes each partition as it is written.
    #[serde(default = "default_output_readers")]
    pub output_readers: u32,
    /// Source exchange addresses: (task_id_str, worker_flight_address).
    pub source_exchanges: Vec<SourceExchange>,
    /// Multi-worker scan parallelism `M`: how many parallel tasks the
    /// coordinator scheduled for this scan SOURCE fragment. The worker
    /// threads it into `ExecutionContext::with_scan_task_count` so each
    /// scan task reads only its strided 1/M of the table's partitions
    /// (stride index = `task_id.partition_id`). Default `1` — a
    /// single-task whole-table scan, the pre-multi-worker behavior;
    /// `#[serde(default)]` keeps old descriptors (without the field)
    /// decoding to 1.
    #[serde(default = "default_scan_task_count")]
    pub scan_task_count: usize,
    /// q21 SF30 silent-truncation fix (2026-06-12): when `true`, this task's
    /// CONSUMER reads this output to its end, whatever happens above it: no
    /// `LIMIT` reads from it, or an operator that reads its whole input before
    /// it returns a row (a sort, an aggregate, the build side of a join) stands
    /// between them. If the consumer's receiver is dropped while this producer
    /// still has rows (an upstream stall/reset under SF30 load), returning `Ok`
    /// would SILENTLY truncate the partition → wrong results (q21 returned
    /// ~62/100 wrong suppliers, non-deterministic). With `must_drain` the
    /// producer fails loud (the query errors, like q18's broken pipe) instead.
    /// `false` (the default) when the consumer may stop reading early: a
    /// `LIMIT` in it has enough rows, or a `LIMIT` in a fragment above has and
    /// the consumer, whose own reader is gone, streams from this output (the
    /// probe side of a join). Decided per exchange, not per consumer, by the
    /// coordinator via `arneb_planner::LogicalPlan::may_stop_exchange_early`.
    #[serde(default)]
    pub must_drain: bool,
    /// Set on a task that writes its rows to files of a table (an
    /// `INSERT` or `CREATE TABLE AS`) and sends their descriptions instead:
    /// an `arneb_engine::RemoteWrite`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<serde_json::Value>,
    /// runtime-config: the coordinator's catalog set the query was planned
    /// against: its `(epoch, generation)`, each catalog's fingerprint and
    /// the default catalog and schema. A worker whose copy of a scanned
    /// catalog has another fingerprint pulls once and, if it still differs,
    /// fails the task rather than scan another version of that catalog;
    /// a change to a catalog the task does not scan never fails it.
    /// `None` (an untagged set) skips the check.
    #[serde(default)]
    pub catalog_version: Option<arneb_common::CatalogVersion>,
    /// Whether this task runs cross-fragment dynamic filtering: its scans
    /// wait for the filters they consume and its joins publish the filters
    /// they produce. The coordinator sets it once per query from its own
    /// `ARNEB_DISTRIBUTED_DF`, so every task of a query agrees: a worker whose
    /// own setting differs can neither wait for a filter that no task
    /// publishes nor leave another task's scans waiting (#534). `None` (a
    /// descriptor without the field) falls back to the worker's own setting.
    #[serde(default)]
    pub dynamic_filtering: Option<bool>,
}

fn default_scan_task_count() -> usize {
    1
}

fn default_output_readers() -> u32 {
    1
}

/// Describes a source exchange — where to fetch input data from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceExchange {
    /// The stage that produced the output (matches `ExchangeNode.stage_id.0`
    /// in the receiving worker's serialized plan; the worker uses this to
    /// build its `stage_results` map keyed by `stage_id.0`).
    pub source_stage_id: u32,
    /// The buffer key on the source worker (matches the format used by
    /// `task_manager::execute_task`: `"{query_id}.{task_id}"`).
    pub source_task_id: String,
    /// The Flight RPC address of the worker holding the data.
    pub flight_address: String,
    /// The partition index to fetch, after the partitions of the earlier
    /// readers when several stages read the output
    /// ([`TaskDescriptor::output_readers`]). When `broadcast = true` the
    /// consumer pulls the full upstream output, and this is the consumer
    /// task's index instead, so the producer knows when every consumer is
    /// done.
    pub partition_id: u32,
    /// B.1 (2026-05-20): mirror of [`TaskDescriptor::broadcast`] on the
    /// consumer side. When `true`, the worker's `ExchangeExec` should
    /// drain the upstream's broadcast output rather than fetching a
    /// single partition. Default `false`.
    #[serde(default)]
    pub broadcast: bool,
}

impl TaskDescriptor {
    /// Encode to JSON bytes for Flight action payload.
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("TaskDescriptor serialization should not fail")
    }

    /// Decode from JSON bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes).map_err(|e| format!("TaskDescriptor decode error: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A descriptor without the later fields, as an older coordinator sends
    /// it: one reader takes the output.
    #[test]
    fn output_readers_default_to_one() {
        let old = format!(
            r#"{{"task_id": {{"stage_id": 1, "partition_id": 0}}, "stage_id": 1,
                "query_id": "{}", "plan_json": "", "output_partitions": 2,
                "source_exchanges": []}}"#,
            QueryId::new()
        );
        let mut task = TaskDescriptor::decode(old.as_bytes()).unwrap();
        assert_eq!(task.output_readers, 1);
        task.output_readers = 3;
        let sent = TaskDescriptor::decode(&task.encode()).unwrap();
        assert_eq!(sent.output_readers, 3);
    }
}
