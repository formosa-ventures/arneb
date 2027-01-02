//! Physical planner: converts [`LogicalPlan`] trees into executable
//! [`ExecutionPlan`] operator trees.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arneb_common::error::ExecutionError;
use arneb_common::inflight_budget::InflightBudget;
use arneb_common::stack::{step_with_room, with_planning_stack};
use arneb_common::types::TableReference;
use arneb_planner::{
    estimated_cardinality, pushdown::rewrite_column_indices, simple_column_projection_indices,
    CatalogStats, LogicalPlan, PlanExpr,
};

use crate::datasource::{AggregatePushdown, DataSource};
use crate::deep_plan::{nests_deep, DeepPlanExec, SHALLOW_LEVELS};
use crate::dynamic_filter_collector::DynamicFilterCollector;
use crate::dynamic_filter_publisher::DynamicFilterPublisherRef;
use crate::functions::{default_registry, FunctionRegistry};
use crate::hash_join::{extract_equi_join_keys, is_hash_join_key_type, HashJoinExec};
use crate::memory_pool::{MemoryPool, UnboundedMemoryPool};
use crate::operator::{
    AggregateOutputColumn, ExecutionPlan, ExplainExec, FilterExec, HashAggregateExec, LimitExec,
    NestedLoopJoinExec, ProjectionExec, RemoteAggregateExec, RollupAggregateExec, ScanExec,
    SortExec, TopKExec,
};
use crate::scalar_subquery::{scalar_subquery_expr, scalar_subquery_value};
use crate::scan_context::ScanContext;

/// Default wait timeout for cross-fragment dynamic filters at the
/// scan side. Mirrors Trino's `dynamic_filtering_wait_timeout`
/// default of 10 s. A1.7 (2026-05-27) extended producer coverage to
/// every HJ build path (Grace + non-Grace single, per-partition
/// spill / no-spill, residual paths) + SemiJoin, so the timeout
/// should rarely fire on TPC-H workloads. A1.6.2 will wire a
/// `SET dynamic_filtering_wait_timeout` session param for per-query
/// tuning.
pub const DEFAULT_DYNAMIC_FILTERING_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Most rows, `LIMIT` and `OFFSET` together, for which [`limit_sort_below`]
/// replaces a full sort. For an input of not many more rows than are wanted
/// the full sort is the faster one, and how many rows come is not known here;
/// up to this many the difference does not matter.
const MAX_TOPK_ROWS: usize = 100_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortMode {
    Sort,
    Merge,
}

impl SortMode {
    fn configured() -> Self {
        static MODE: OnceLock<SortMode> = OnceLock::new();

        *MODE.get_or_init(|| {
            let (mode, value) = match std::env::var_os("ARNEB_SORT_MODE") {
                None => (Self::Sort, "sort"),
                Some(value) => match value.to_str() {
                    Some("sort") => (Self::Sort, "sort"),
                    Some("merge") => (Self::Merge, "merge"),
                    _ => {
                        tracing::warn!(target: "arneb::config", ?value, "Invalid ARNEB_SORT_MODE; using sort");
                        (Self::Sort, "sort")
                    }
                },
            };
            tracing::info!(target: "arneb::config", sort_mode = value, "ARNEB_SORT_MODE effective value");
            mode
        })
    }
}

/// Resolves and logs the process-wide global sort mode after tracing is initialized.
pub fn init_sort_mode() {
    SortMode::configured();
}

/// Execution context holding registered data sources and function registry.
///
/// Data sources are registered by a key that matches the table reference
/// used in the logical plan. The key is [`arneb_planner::scan_name`]: the
/// table's fully-qualified name, with the version for a past one. It can be
/// just the table name for simple references.
#[derive(Debug)]
pub struct ExecutionContext {
    data_sources: HashMap<String, Arc<dyn DataSource>>,
    function_registry: Arc<FunctionRegistry>,
    /// Distributed execution: maps `stage_id.0` → list of `(remote_flight_addr,
    /// task_id_string, partition_id)` produced by `QueryCoordinator::execute`
    /// or constructed on a worker from `descriptor.source_exchanges`. When the
    /// physical planner converts a `LogicalPlan::ExchangeNode { stage_id, .. }`
    /// it looks the stage up here to instantiate an `ExchangeExec` that pulls
    /// from the right worker's `OutputBuffer`. The third tuple field is the
    /// partition_id pre-resolved per consumer (M×N step 3a/3b) — the planner
    /// uses it directly so it doesn't need to know upstream output cardinality.
    /// Empty in single-node mode.
    stage_results: HashMap<u32, Vec<(String, String, u32)>>,
    /// W3-Hash.2: which output partition of the upstream stage this task
    /// should fetch via its `ExchangeExec`. In partitioned-probe mode the
    /// coord launches N tasks per consuming stage with `partition_id`
    /// 0..N-1; each task's physical plan bakes that partition id into
    /// every `ExchangeExec` so it pulls its own slice. Defaults to 0
    /// (single-task / coalesced stage).
    consumer_partition_id: u32,
    /// Memory pool that spillable operators (currently SemiJoinExec
    /// build phase) reserve from. Defaults to [`UnboundedMemoryPool`]
    /// for single-node tests and the standalone server — no budget
    /// enforcement. Distributed worker tasks should call
    /// [`Self::with_memory_pool`] with a [`GreedyMemoryPool`] sized
    /// to a fraction of the container's cgroup limit so build-phase
    /// allocations fail fast (and, once spill lands in Phase 2b,
    /// trigger an on-disk grace hash join instead of a kernel OOM-kill).
    memory_pool: Arc<dyn MemoryPool>,
    /// Per-stage byte budget shared by repartition hand-offs in this plan.
    inflight_budget: Arc<InflightBudget>,
    /// A1.4 (2026-05-27): per-task dynamic-filter collector threaded
    /// into ScanExec. Set on worker tasks by `TaskManager::handle_task`
    /// from the per-task collector keyed by `(QueryId, TaskId)`. `None`
    /// on the coord and in unit tests — ScanExec then skips the
    /// cross-fragment wait regardless of `dynamic_filtering_enabled`.
    dynamic_filter_collector: Option<DynamicFilterCollector>,
    /// A1.4: session-level switch for the cross-fragment dynamic
    /// filtering feature. Default `false`; A1.6 flips it on once the
    /// SF10 Q09 gate passes. The flag gates the await in ScanExec —
    /// when off, the runtime behaves exactly as pre-A1.
    dynamic_filtering_enabled: bool,
    /// A1.4: timeout applied to each per-DF wait in ScanExec. The
    /// fallback on timeout is "no filter, scan everything", so this
    /// is purely a perf cap; correctness is preserved either way.
    dynamic_filtering_wait_timeout: Duration,
    /// A1.5 (2026-05-27): producer-side hook. HashJoinExec /
    /// SemiJoinExec call this once per `DynamicFilterProducer`
    /// annotation when their build phase finishes, shipping the
    /// partition's Domain to the coordinator's `DynamicFilterService`.
    /// `None` on coord-side / standalone / unit tests — operators
    /// then build no Domain and skip the publish.
    dynamic_filter_publisher: Option<DynamicFilterPublisherRef>,
    /// A2.2 (2026-05-28): broadcast-join size cap. When `Some(n)`, the
    /// `PlanFragmenter` marks a Join's build (right) child fragment as
    /// `PartitioningScheme::Broadcast` if its estimated output bytes
    /// fit within `n`. Mirrors Trino's `join_max_broadcast_table_size`
    /// session property (default 100 MB). `None` = broadcast disabled
    /// (the A2.2-landed default — A2.4 flips on for measurement).
    broadcast_max_build_bytes: Option<usize>,
    /// A2.2 (2026-05-28): per-query `CatalogStats` snapshot. Used by
    /// `PlanFragmenter` to estimate Join build-side bytes for the
    /// broadcast eligibility decision. Threaded through from
    /// `protocol::handler` via `plan_statement_with_context`. `None`
    /// on workers (only coord-side fragmenter consults it) and in
    /// unit tests.
    catalog_stats: Option<Arc<CatalogStats>>,
    /// The runtime catalog set the statement was planned against (its
    /// pinned connector registry's tag). The coordinator ships it with
    /// every distributed task, and a worker scans each catalog only at the
    /// version planned. `None` when untagged.
    catalog_version: Option<Arc<arneb_common::CatalogVersion>>,
    /// Multi-worker scan parallelism `M`: the number of parallel tasks the
    /// coordinator scheduled for this scan SOURCE fragment. Each ScanExec
    /// built from this context reads only the strided 1/M of its
    /// DataSource partitions (stride index = `consumer_partition_id`).
    /// Standalone execution leaves this unset and reads every partition.
    scan_task_count: Option<usize>,
    sort_mode: SortMode,
}

impl Default for ExecutionContext {
    fn default() -> Self {
        Self {
            data_sources: HashMap::new(),
            function_registry: Arc::new(default_registry()),
            stage_results: HashMap::new(),
            consumer_partition_id: 0,
            memory_pool: Arc::new(UnboundedMemoryPool::new()),
            inflight_budget: Arc::new(InflightBudget::new(0)),
            dynamic_filter_collector: None,
            // A1.6 (2026-05-27): default OFF. A1.5/A1.7 wire every
            // major HJ build path + SemiJoin's execute_inner pre-probe
            // emit, but several TPC-H SF1 queries (Q10/Q12/Q16/Q18/Q20)
            // still regress when the flag is default-ON — their
            // worker-side execution paths bypass the emit sites, so
            // the probe-side scan waits the full 10 s timeout. A1.6
            // is gated on the SF10 Q09 measurement; flipping the
            // default ON before that gate clears would be a SF1
            // latency regression with no observed win. Future work:
            // wire `SET dynamic_filtering_enabled = true` (session
            // param) so deployments can opt in per query; once every
            // producer path is covered + SF10 Q09 < 12 s gate clears,
            // flip the default back to true.
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: DEFAULT_DYNAMIC_FILTERING_WAIT_TIMEOUT,
            dynamic_filter_publisher: None,
            // A2.2 (2026-05-28): default OFF. A2.4 flips on for the
            // SF10 Q09 measurement; if the gate clears, a follow-up
            // commit can switch the default to `Some(100 MiB)`.
            broadcast_max_build_bytes: None,
            catalog_stats: None,
            catalog_version: None,
            scan_task_count: None,
            sort_mode: SortMode::configured(),
        }
    }
}

impl ExecutionContext {
    /// Creates an execution context with the default function registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a reference to the function registry.
    pub fn function_registry(&self) -> &Arc<FunctionRegistry> {
        &self.function_registry
    }

    /// Registers a data source under the given key.
    pub fn register_data_source(&mut self, name: impl Into<String>, source: Arc<dyn DataSource>) {
        self.data_sources.insert(name.into(), source);
    }

    /// The name and data source of a scan of `table`.
    fn scan_source(
        &self,
        table: &TableReference,
        properties: &HashMap<String, String>,
    ) -> Option<(String, &Arc<dyn DataSource>)> {
        let key = arneb_planner::scan_name(table, properties);
        let source = self.data_sources.get(&key).or_else(|| {
            // Never the table's current state in place of a past one.
            let past = properties.contains_key(arneb_planner::TABLE_VERSION_PROPERTY);
            (!past)
                .then(|| self.data_sources.get(&table.table))
                .flatten()
        })?;
        Some((key, source))
    }

    fn required_scan_source(
        &self,
        table: &TableReference,
        properties: &HashMap<String, String>,
    ) -> Result<(String, &Arc<dyn DataSource>), ExecutionError> {
        self.scan_source(table, properties).ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "data source not found for table '{}'",
                arneb_planner::scan_name(table, properties)
            ))
        })
    }

    /// Build a transient clone of this context carrying distributed stage
    /// results, so the physical planner can wire `ExchangeNode` placeholders
    /// to concrete `ExchangeExec` operators that pull from remote workers.
    ///
    /// The `Arc<dyn DataSource>` clones are cheap; `data_sources` typically
    /// holds ≲ 20 entries even for TPC-H, so this is intended to be called
    /// once per distributed query on the coordinator.
    pub fn with_stage_results(
        &self,
        stage_results: HashMap<u32, Vec<(String, String, u32)>>,
    ) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results,
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// Build a transient clone with a specific `consumer_partition_id`. The
    /// worker that runs N parallel tasks of a partitioned stage calls this
    /// for each task so each task's `ExchangeExec` instances fetch their
    /// own partition slice of the upstream output.
    pub fn with_consumer_partition_id(&self, consumer_partition_id: u32) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// Multi-worker scan: install the scan parallelism `M` so every
    /// ScanExec built from this context reads only its strided 1/M of the
    /// DataSource partitions (stride index = `consumer_partition_id`). The
    /// worker sets this from `TaskDescriptor::scan_task_count`; `1` (the
    /// default) keeps the single-task whole-table scan.
    pub fn with_scan_task_count(&self, scan_task_count: usize) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: Some(scan_task_count),
            sort_mode: self.sort_mode,
        }
    }

    /// Override the memory pool used by spillable operators built from
    /// this context. Distributed worker tasks call this to install a
    /// [`GreedyMemoryPool`](crate::memory_pool::GreedyMemoryPool) sized
    /// to a fraction of the container's memory budget.
    pub fn with_memory_pool(&self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool,
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// Override the shared in-flight byte budget used by repartition
    /// operators planned inside this stage.
    pub fn with_inflight_budget(&self, inflight_budget: Arc<InflightBudget>) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget,
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A1.4 (2026-05-27): install the per-task
    /// [`DynamicFilterCollector`] that scans will subscribe against.
    /// Workers call this from `TaskManager::handle_task` once per
    /// task; coord side and tests leave it `None` so ScanExec skips
    /// the cross-fragment wait.
    pub fn with_dynamic_filter_collector(
        &self,
        dynamic_filter_collector: Option<DynamicFilterCollector>,
    ) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector,
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A1.4 (2026-05-27): toggle the cross-fragment dynamic filtering
    /// feature flag. Default off; A1.6 will flip the default after the
    /// SF10 Q09 gate passes. With the flag off, ScanExec does not
    /// wait on the collector regardless of whether it has annotations.
    pub fn with_dynamic_filtering_enabled(&self, enabled: bool) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A1.4 (2026-05-27): override the per-DF wait timeout. Default
    /// is `DEFAULT_DYNAMIC_FILTERING_WAIT_TIMEOUT` (10 s). Soundness
    /// fallback on timeout is "no filter" so this only affects
    /// performance, not correctness.
    pub fn with_dynamic_filtering_wait_timeout(&self, timeout: Duration) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A1.5 (2026-05-27): install the per-task
    /// [`DynamicFilterPublisher`]. Workers call this from
    /// `TaskManager::handle_task` once per task; coord side and unit
    /// tests leave it `None`, in which case HashJoinExec /
    /// SemiJoinExec skip the Domain build entirely.
    pub fn with_dynamic_filter_publisher(
        &self,
        publisher: Option<DynamicFilterPublisherRef>,
    ) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: publisher,
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A2.2 (2026-05-28): set the broadcast-eligibility size cap. When
    /// `Some(n)`, the fragmenter marks Join builds smaller than `n`
    /// bytes for broadcast distribution. `None` disables the check —
    /// the fragmenter falls back to the W3-Hash α-model partitioning.
    pub fn with_broadcast_max_build_bytes(&self, bytes: Option<usize>) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: bytes,
            catalog_stats: self.catalog_stats.clone(),
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A2.2 (2026-05-28): attach a per-query `CatalogStats` snapshot.
    /// Threaded from `protocol::handler` after the planner runs the
    /// analyzer pipeline. Used by the fragmenter's broadcast decision.
    pub fn with_catalog_stats(&self, stats: Option<Arc<CatalogStats>>) -> Self {
        Self {
            data_sources: self.data_sources.clone(),
            function_registry: self.function_registry.clone(),
            stage_results: self.stage_results.clone(),
            consumer_partition_id: self.consumer_partition_id,
            memory_pool: self.memory_pool.clone(),
            inflight_budget: Arc::clone(&self.inflight_budget),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            dynamic_filter_publisher: self.dynamic_filter_publisher.clone(),
            broadcast_max_build_bytes: self.broadcast_max_build_bytes,
            catalog_stats: stats,
            catalog_version: self.catalog_version.clone(),
            scan_task_count: self.scan_task_count,
            sort_mode: self.sort_mode,
        }
    }

    /// A2.2: read accessor for the broadcast-eligibility cap.
    pub fn broadcast_max_build_bytes(&self) -> Option<usize> {
        self.broadcast_max_build_bytes
    }

    /// A2.2: read accessor for the per-query stats snapshot.
    pub fn catalog_stats(&self) -> Option<&Arc<CatalogStats>> {
        self.catalog_stats.as_ref()
    }

    /// Sets the version of the catalog set the statement was planned
    /// against.
    pub fn with_catalog_version(
        mut self,
        version: Option<Arc<arneb_common::CatalogVersion>>,
    ) -> Self {
        self.catalog_version = version;
        self
    }

    /// The version of the catalog set the statement was planned against.
    pub fn catalog_version(&self) -> Option<Arc<arneb_common::CatalogVersion>> {
        self.catalog_version.clone()
    }

    /// Access the per-task dynamic-filter collector, if installed.
    /// A1.4: ScanExec construction reads this to bake a clone into
    /// each leaf scan operator.
    pub fn dynamic_filter_collector(&self) -> Option<&DynamicFilterCollector> {
        self.dynamic_filter_collector.as_ref()
    }

    /// Access the cross-fragment dynamic filtering flag.
    pub fn dynamic_filtering_enabled(&self) -> bool {
        self.dynamic_filtering_enabled
    }

    /// Access the configured per-DF wait timeout.
    pub fn dynamic_filtering_wait_timeout(&self) -> Duration {
        self.dynamic_filtering_wait_timeout
    }

    /// A1.5: access the worker-side publisher used by HJ/SJ build
    /// phases. `None` on coord and standalone — those paths skip the
    /// publish.
    pub fn dynamic_filter_publisher(&self) -> Option<&DynamicFilterPublisherRef> {
        self.dynamic_filter_publisher.as_ref()
    }

    /// The publisher a hash join gets: the task's publisher, wrapped so the
    /// join also resolves its filters in this task's collector (see
    /// [`TaskLocalPublisher`](crate::dynamic_filter_publisher::TaskLocalPublisher)).
    fn hash_join_df_publisher(&self) -> Option<DynamicFilterPublisherRef> {
        let inner = self.dynamic_filter_publisher.clone()?;
        Some(match &self.dynamic_filter_collector {
            Some(collector) => Arc::new(crate::dynamic_filter_publisher::TaskLocalPublisher {
                inner,
                collector: collector.clone(),
            }),
            None => inner,
        })
    }

    /// `Filter(p1) → … → Filter(pn) → [Projection(columns)] → TableScan` over
    /// a source that wants every stacked predicate
    /// ([`DataSource::pushdown_stacked_filters`] or
    /// [`DataSource::uses_skip_filters`]): one scan carrying all
    /// predicates, under the same FilterExecs (which keep results exact
    /// whatever the source applies). The optional column-only Projection is
    /// the one the column-pruning pre-pass inserts; the scan then also takes
    /// it as its projection, and the predicates are mapped back to
    /// table-schema indices for the source. `None` when the shape or the
    /// source does not qualify (the default paths then apply).
    fn try_stacked_filter_scan(
        &self,
        predicate: &PlanExpr,
        input: &LogicalPlan,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, ExecutionError> {
        let mut predicates = vec![predicate];
        let mut node = input;
        while let LogicalPlan::Filter { input, predicate } = node {
            predicates.push(predicate);
            node = input;
        }
        // Column-only projections between the filters and the scan (the
        // column-pruning pre-pass adds one; a user projection may sit on
        // it), composed into one table-index list. `exprs`/`schema` are the
        // topmost projection's.
        let mut projection: Option<(
            Vec<usize>,
            &[PlanExpr],
            &Vec<arneb_common::types::ColumnInfo>,
        )> = None;
        while let LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } = node
        {
            let Some(level) = simple_column_projection_indices(exprs) else {
                return Ok(None);
            };
            projection = Some(match projection {
                None => (level, exprs.as_slice(), schema),
                Some((upper, top_exprs, top_schema)) => {
                    let Some(composed) = upper
                        .iter()
                        .map(|&i| level.get(i).copied())
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Ok(None);
                    };
                    (composed, top_exprs, top_schema)
                }
            });
            node = input;
        }
        let LogicalPlan::TableScan {
            table,
            properties,
            dynamic_filters_consumed,
            ..
        } = node
        else {
            return Ok(None);
        };
        // A single filter directly on the scan is already pushed by the
        // default path.
        if predicates.len() < 2 && projection.is_none() {
            return Ok(None);
        }
        let Some((key, source)) = self.scan_source(table, properties) else {
            return Ok(None);
        };
        let stacked = source.pushdown_stacked_filters();
        let skip = source.uses_skip_filters();
        if !stacked && !skip {
            return Ok(None);
        }
        let all: Vec<PlanExpr> = match &projection {
            Some((indices, ..)) => {
                let to_table: HashMap<usize, usize> = indices.iter().copied().enumerate().collect();
                predicates
                    .iter()
                    .map(|p| rewrite_column_indices(p, &to_table))
                    .collect()
            }
            None => predicates.iter().map(|p| (*p).clone()).collect(),
        };
        // For skipping files only, `filters` holds what the default paths
        // pass: the predicate directly on the scan, if any.
        let filters = if stacked {
            all.clone()
        } else if projection.is_none() {
            all.last().cloned().into_iter().collect()
        } else {
            Vec::new()
        };
        let scan_ctx = ScanContext {
            filters,
            skip_filters: if skip { all.into() } else { Arc::new([]) },
            projection: projection.as_ref().map(|(indices, ..)| indices.clone()),
            ..Default::default()
        };
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(self.build_scan_exec(
            source.clone(),
            key,
            scan_ctx,
            dynamic_filters_consumed.clone(),
        ));
        if let Some((_, exprs, schema)) = projection {
            // As the Projection-over-TableScan pushdown does: the scan emits
            // the projected columns in order, so each output is column `i`.
            let identity = exprs
                .iter()
                .enumerate()
                .map(|(i, e)| match e {
                    PlanExpr::Column { name, span, .. } => PlanExpr::Column {
                        index: i,
                        name: name.clone(),
                        span: *span,
                    },
                    other => other.clone(),
                })
                .collect();
            plan = Arc::new(ProjectionExec {
                input: plan,
                exprs: identity,
                output_schema: schema.clone(),
            });
        }
        // Innermost filter first, as the stack would evaluate them.
        for (filters_below, p) in predicates.into_iter().rev().enumerate() {
            if filters_below >= SHALLOW_LEVELS {
                plan = Arc::new(DeepPlanExec::new(plan));
            }
            plan = Arc::new(FilterExec {
                input: plan,
                predicate: p.clone(),
            });
        }
        Ok(Some(plan))
    }

    /// Internal helper: build a `ScanExec` from a `DataSource` and
    /// the per-scan context, populating the four A1.4 cross-fragment
    /// dynamic-filter fields from `self`. Centralises the boilerplate
    /// shared by the four `ScanExec` construction sites in `convert()`.
    fn build_scan_exec(
        &self,
        source: Arc<dyn DataSource>,
        table_name: String,
        scan_context: ScanContext,
        dynamic_filters_consumed: Vec<arneb_planner::DynamicFilterConsumer>,
    ) -> ScanExec {
        ScanExec {
            source,
            _table_name: table_name,
            scan_context: scan_context.with_memory_pool(self.memory_pool.clone()),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed,
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            // Multi-worker scan: this task is `consumer_partition_id` of
            // `scan_task_count` (set by the worker from the TaskDescriptor);
            // the ScanExec reads only its strided 1/M of the partitions.
            scan_task_index: self.consumer_partition_id as usize,
            scan_task_count: self.scan_task_count.unwrap_or(1),
        }
    }

    /// Access the active memory pool (e.g. so a spillable operator can
    /// register a [`MemoryConsumer`](crate::memory_pool::MemoryConsumer)).
    pub fn memory_pool(&self) -> &Arc<dyn MemoryPool> {
        &self.memory_pool
    }

    fn estimated_groups_for(&self, logical: &LogicalPlan) -> Option<usize> {
        self.catalog_stats.as_ref().and_then(|stats| {
            let estimate = estimated_cardinality(logical, stats);
            if estimate.is_finite() && estimate > 0.0 {
                Some(estimate.ceil() as usize)
            } else {
                None
            }
        })
    }

    fn all_scans_have_row_count(logical: &LogicalPlan, stats: &CatalogStats) -> bool {
        match logical {
            LogicalPlan::TableScan { table, .. } => {
                stats.get(table).and_then(|s| s.row_count).is_some()
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. }
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::FinalAggregate { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::ProjectSet { input, .. }
            | LogicalPlan::AssignUniqueId { input, .. }
            | LogicalPlan::ScalarSubquery { subplan: input } => {
                Self::all_scans_have_row_count(input, stats)
            }
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::SemiJoin { left, right, .. }
            | LogicalPlan::AntiJoin { left, right, .. }
            | LogicalPlan::Intersect { left, right }
            | LogicalPlan::Except { left, right } => {
                Self::all_scans_have_row_count(left, stats)
                    && Self::all_scans_have_row_count(right, stats)
            }
            LogicalPlan::UnionAll { inputs } => inputs
                .iter()
                .all(|input| Self::all_scans_have_row_count(input, stats)),
            LogicalPlan::ExchangeNode { .. } => false,
            LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::OneRow
            | LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::InsertInto { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. } => true,
        }
    }

    fn semi_mark_join_build_left(&self, left: &LogicalPlan, right: &LogicalPlan) -> bool {
        if !crate::semi_join::semi_mark_join_enabled() {
            return false;
        }
        let Some(stats) = self.catalog_stats.as_ref() else {
            return false;
        };
        if !Self::all_scans_have_row_count(left, stats)
            || !Self::all_scans_have_row_count(right, stats)
        {
            return false;
        }
        let left_rows = estimated_cardinality(left, stats);
        let right_rows = estimated_cardinality(right, stats);
        left_rows.is_finite()
            && right_rows.is_finite()
            && left_rows > 0.0
            && right_rows > 0.0
            && left_rows * 4.0 < right_rows
    }

    /// Out-of-line so the recursive future of `resolve_scalar_subqueries`
    /// does not grow (stack depth) for the rare aggregate `ORDER BY`.
    async fn resolve_order_by_subqueries(
        &self,
        order_by: &[arneb_planner::SortExpr],
    ) -> Result<Vec<arneb_planner::SortExpr>, ExecutionError> {
        let mut resolved = Vec::with_capacity(order_by.len());
        for s in order_by {
            resolved.push(arneb_planner::SortExpr {
                expr: self.resolve_scalar_subqueries(&s.expr).await?,
                asc: s.asc,
                nulls_first: s.nulls_first,
            });
        }
        Ok(resolved)
    }

    /// Pre-evaluate scalar subqueries in a PlanExpr, replacing them with their
    /// values ([`scalar_subquery_expr`]).
    pub async fn resolve_scalar_subqueries(
        &self,
        expr: &PlanExpr,
    ) -> Result<PlanExpr, ExecutionError> {
        step_with_room(Box::pin(self.resolve_scalar_subqueries_of_node(expr))).await
    }

    async fn resolve_scalar_subqueries_of_node(
        &self,
        expr: &PlanExpr,
    ) -> Result<PlanExpr, ExecutionError> {
        match expr {
            PlanExpr::ScalarSubquery { subplan, span } => {
                let exec =
                    coalesce_if_multi(self.create_physical_plan(subplan)?, &self.memory_pool);
                let stream = exec.execute(0).await?;
                let batches = arneb_common::stream::collect_stream(stream)
                    .await
                    .map_err(|e| ExecutionError::upstream("scalar subquery failed", e))?;
                let value = scalar_subquery_value(&batches)?;
                Ok(scalar_subquery_expr(value, subplan, *span))
            }
            PlanExpr::BinaryOp {
                left,
                op,
                right,
                span,
            } => {
                let l = Box::pin(self.resolve_scalar_subqueries(left)).await?;
                let r = Box::pin(self.resolve_scalar_subqueries(right)).await?;
                Ok(PlanExpr::BinaryOp {
                    left: Box::new(l),
                    op: *op,
                    right: Box::new(r),
                    span: *span,
                })
            }
            // The analyzer's coercions wrap a subquery operand in a cast
            // (TPC-H Q11: `SUM(..) / CAST((SELECT COUNT(*) ..) AS ..)`).
            PlanExpr::Cast {
                expr: inner,
                data_type,
                span,
            } => Ok(PlanExpr::Cast {
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(inner)).await?),
                data_type: data_type.clone(),
                span: *span,
            }),
            PlanExpr::UnaryOp {
                op,
                expr: inner,
                span,
            } => Ok(PlanExpr::UnaryOp {
                op: *op,
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(inner)).await?),
                span: *span,
            }),
            PlanExpr::Function {
                name,
                args,
                distinct,
                order_by,
                span,
            } => {
                let mut resolved = Vec::with_capacity(args.len());
                for arg in args {
                    resolved.push(Box::pin(self.resolve_scalar_subqueries(arg)).await?);
                }
                let resolved_order_by = match order_by {
                    None => None,
                    Some(keys) => Some(Box::new(
                        Box::pin(self.resolve_order_by_subqueries(keys)).await?,
                    )),
                };
                Ok(PlanExpr::Function {
                    order_by: resolved_order_by,
                    name: name.clone(),
                    args: resolved,
                    distinct: *distinct,
                    span: *span,
                })
            }
            PlanExpr::IsNull { expr, span } => Ok(PlanExpr::IsNull {
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(expr)).await?),
                span: *span,
            }),
            PlanExpr::IsNotNull { expr, span } => Ok(PlanExpr::IsNotNull {
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(expr)).await?),
                span: *span,
            }),
            PlanExpr::Between {
                expr,
                negated,
                low,
                high,
                span,
            } => Ok(PlanExpr::Between {
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(expr)).await?),
                negated: *negated,
                low: Box::new(Box::pin(self.resolve_scalar_subqueries(low)).await?),
                high: Box::new(Box::pin(self.resolve_scalar_subqueries(high)).await?),
                span: *span,
            }),
            PlanExpr::InList {
                expr,
                list,
                negated,
                span,
            } => {
                let mut resolved = Vec::with_capacity(list.len());
                for item in list {
                    resolved.push(Box::pin(self.resolve_scalar_subqueries(item)).await?);
                }
                Ok(PlanExpr::InList {
                    expr: Box::new(Box::pin(self.resolve_scalar_subqueries(expr)).await?),
                    list: resolved,
                    negated: *negated,
                    span: *span,
                })
            }
            PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                span,
            } => {
                let operand = match operand {
                    Some(expr) => Some(Box::new(
                        Box::pin(self.resolve_scalar_subqueries(expr)).await?,
                    )),
                    None => None,
                };
                let mut resolved = Vec::with_capacity(when_clauses.len());
                for (condition, result) in when_clauses {
                    resolved.push((
                        Box::pin(self.resolve_scalar_subqueries(condition)).await?,
                        Box::pin(self.resolve_scalar_subqueries(result)).await?,
                    ));
                }
                let else_result = match else_result {
                    Some(expr) => Some(Box::new(
                        Box::pin(self.resolve_scalar_subqueries(expr)).await?,
                    )),
                    None => None,
                };
                Ok(PlanExpr::CaseExpr {
                    operand,
                    when_clauses: resolved,
                    else_result,
                    span: *span,
                })
            }
            PlanExpr::ArrayElement(pair) => {
                let array = Box::pin(self.resolve_scalar_subqueries(&pair.0)).await?;
                let index = Box::pin(self.resolve_scalar_subqueries(&pair.1)).await?;
                Ok(PlanExpr::ArrayElement(Box::new((array, index))))
            }
            PlanExpr::GetField(pair) => {
                let inner = Box::pin(self.resolve_scalar_subqueries(&pair.0)).await?;
                Ok(PlanExpr::GetField(Box::new((inner, pair.1.clone()))))
            }
            PlanExpr::Array {
                elements,
                element_type,
                span,
            } => {
                let mut resolved = Vec::with_capacity(elements.len());
                for item in elements {
                    resolved.push(Box::pin(self.resolve_scalar_subqueries(item)).await?);
                }
                Ok(PlanExpr::Array {
                    elements: resolved,
                    element_type: element_type.clone(),
                    span: *span,
                })
            }
            PlanExpr::ArrayContains {
                expr,
                array,
                negated,
                span,
            } => Ok(PlanExpr::ArrayContains {
                expr: Box::new(Box::pin(self.resolve_scalar_subqueries(expr)).await?),
                array: Box::new(Box::pin(self.resolve_scalar_subqueries(array)).await?),
                negated: *negated,
                span: *span,
            }),
            PlanExpr::Column { .. }
            | PlanExpr::Literal { .. }
            | PlanExpr::Wildcard
            | PlanExpr::Parameter { .. } => Ok(expr.clone()),
        }
    }

    /// Creates a physical execution plan from a logical plan.
    pub fn create_physical_plan(
        &self,
        logical: &LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        // Step CP2 (2026-05-16): logical pre-pass that propagates
        // "needed columns" top-down through Filter/Projection/
        // Aggregate/Sort/Limit/Join into TableScans, wrapping
        // each pruned scan with a `Projection(needed cols)` and
        // rewriting all upstream column references through an
        // old→new index mapping. The existing Projection-over-
        // TableScan pushdown in `convert` then translates the
        // wrapped Projection into a `ScanContext.projection`, so
        // the Parquet reader skips unused columns at decode time.
        //
        // For multi-table inner joins (Q12, parts of Q05/Q10) this
        // extends the single-table CP gain (Q01 -67%) to join paths
        // — lineitem's 16 cols typically reduce to 3-5 actually
        // used. Unsupported variants bail out
        // (return original subtree + identity mapping).
        with_planning_stack(|| {
            let needed_at_root: std::collections::BTreeSet<usize> = (0..logical.width()).collect();
            let (pruned, _) = prune_for_columns(logical, &needed_at_root);
            self.convert(&pruned)
        })
    }

    fn convert(&self, logical: &LogicalPlan) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        let plan = self.convert_node(logical)?;
        Ok(if nests_deep(logical) {
            Arc::new(DeepPlanExec::new(plan))
        } else {
            plan
        })
    }

    fn convert_node(
        &self,
        logical: &LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        // (`wrap_multipartition_scan` lives at module scope — see below.)
        match logical {
            LogicalPlan::TableScan {
                table,
                properties,
                dynamic_filters_consumed,
                ..
            } => {
                let (key, source) = self.required_scan_source(table, properties)?;
                let scan: Arc<dyn ExecutionPlan> = Arc::new(self.build_scan_exec(
                    source.clone(),
                    key,
                    ScanContext::default(),
                    dynamic_filters_consumed.clone(),
                ));
                // Expose multi-partition output downstream; stateful
                // operators (Aggregate/Sort/Join/Limit/...) coalesce
                // their own inputs via `coalesce_if_multi`.
                Ok(scan)
            }

            LogicalPlan::Projection {
                input,
                exprs,
                schema,
            } => {
                if let LogicalPlan::FinalAggregate {
                    input: agg_input,
                    group_by,
                    aggr_exprs,
                    schema: _,
                } = input.as_ref()
                {
                    if let Some(output_order) =
                        aggregate_projection_output_order(exprs, group_by.len(), aggr_exprs.len())
                    {
                        let estimated_groups = self.estimated_groups_for(input.as_ref());
                        let input_plan = self.convert(agg_input)?;
                        return Ok(Arc::new(HashAggregateExec {
                            input: input_plan,
                            group_by: group_by.clone(),
                            aggr_exprs: aggr_exprs.clone(),
                            output_schema: schema.clone(),
                            output_order: Some(output_order),
                            estimated_groups,
                            memory_pool: self.memory_pool.clone(),
                        }));
                    }
                }

                // Attempt projection pushdown: if input is a TableScan and all
                // exprs are simple column references, push projection into ScanContext.
                if let LogicalPlan::TableScan {
                    table,
                    properties,
                    dynamic_filters_consumed,
                    ..
                } = input.as_ref()
                {
                    if let Some(indices) = simple_column_projection_indices(exprs) {
                        let (key, source) = self.required_scan_source(table, properties)?;
                        let scan_ctx = ScanContext::default().with_projection(indices.clone());
                        let scan: Arc<dyn ExecutionPlan> = Arc::new(self.build_scan_exec(
                            source.clone(),
                            key,
                            scan_ctx,
                            dynamic_filters_consumed.clone(),
                        ));
                        // ProjectionExec is stateless and inherits the
                        // scan's multi-partition output.
                        // Rewrite exprs to use sequential indices since the scan
                        // output now contains only the projected columns in order.
                        let rewritten_exprs: Vec<_> = indices
                            .iter()
                            .enumerate()
                            .map(|(new_idx, _)| {
                                let orig = &exprs[new_idx];
                                match orig {
                                    arneb_planner::PlanExpr::Column { name, span, .. } => {
                                        arneb_planner::PlanExpr::Column {
                                            index: new_idx,
                                            name: name.clone(),
                                            span: *span,
                                        }
                                    }
                                    other => other.clone(),
                                }
                            })
                            .collect();
                        return Ok(Arc::new(ProjectionExec {
                            input: scan,
                            exprs: rewritten_exprs,
                            output_schema: schema.clone(),
                        }));
                    }
                }

                // The columns that no expression reads, such as an unnested
                // array, are not repeated for every element.
                if let LogicalPlan::ProjectSet {
                    input: set_input,
                    srfs,
                    schema: set_schema,
                } = input.as_ref()
                {
                    let mut used = std::collections::BTreeSet::new();
                    for expr in exprs {
                        collect_column_indices_into(expr, &mut used);
                    }
                    let project_set = crate::project_set::ProjectSetExec::new(
                        self.convert(set_input)?,
                        srfs.clone(),
                        set_schema.clone(),
                    );
                    return Ok(Arc::new(ProjectionExec {
                        input: Arc::new(project_set.reading_only(&used)),
                        exprs: exprs.clone(),
                        output_schema: schema.clone(),
                    }));
                }

                let input_plan = self.convert(input)?;
                Ok(Arc::new(ProjectionExec {
                    input: input_plan,
                    exprs: exprs.clone(),
                    output_schema: schema.clone(),
                }))
            }

            LogicalPlan::Filter { input, predicate } => {
                if let Some(plan) = self.try_stacked_filter_scan(predicate, input)? {
                    return Ok(plan);
                }
                // When filtering a table scan, pass the filter to ScanContext
                // for potential pushdown into the connector. The FilterExec is
                // still kept for correctness — the connector may only partially
                // support the predicate.
                let input_plan = if let LogicalPlan::TableScan {
                    table,
                    properties,
                    dynamic_filters_consumed,
                    ..
                } = input.as_ref()
                {
                    let (key, source) = self.required_scan_source(table, properties)?;
                    let scan_ctx = ScanContext::default().with_filters(vec![predicate.clone()]);
                    let scan: Arc<dyn ExecutionPlan> = Arc::new(self.build_scan_exec(
                        source.clone(),
                        key,
                        scan_ctx,
                        dynamic_filters_consumed.clone(),
                    ));
                    // FilterExec inherits scan's multi-partition output;
                    // no coalesce here, downstream stateful ops decide.
                    scan
                } else {
                    self.convert(input)?
                };
                Ok(Arc::new(FilterExec {
                    input: input_plan,
                    predicate: predicate.clone(),
                }))
            }

            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
                dynamic_filter_ids,
            } => {
                let mut left_plan = self.convert(left)?;
                let mut right_plan = self.convert(right)?;
                let left_col_count = left_plan.schema().len();
                let right_col_count = right_plan.schema().len();
                let mut expression_keys = false;
                let mut split = extract_equi_join_keys(condition, left_col_count);
                // For a key that is an expression, the left column whose value
                // it compares, if there is one.
                let mut key_columns: Vec<Option<usize>> = Vec::new();
                // Read before the key columns are added: the projection that
                // adds them makes an exchange look like a scan, and a join on
                // one cannot send its keys to the other side when it is
                // partitioned here once more.
                let reads_exchange = [left, right]
                    .iter()
                    .any(|input| matches!(***input, LogicalPlan::ExchangeNode { .. }));
                if let Some((pairs, residual)) =
                    extract_expression_join_keys(condition, left_col_count)
                {
                    let mut left_schema = left_plan.schema();
                    let mut right_schema = right_plan.schema();
                    // Type every key. A non-column key whose type the hash
                    // join or the hash repartition cannot handle goes back
                    // into the residual, so it is evaluated as on a
                    // nested-loop join. Column-to-column keys are left as
                    // `extract_equi_join_keys` treats them.
                    let mut usable = Vec::new();
                    let mut demoted = Vec::new();
                    for key in pairs {
                        let left_type =
                            arneb_planner::analyzer::plan_expr_type(&key.left, &left_schema);
                        let right_type =
                            arneb_planner::analyzer::plan_expr_type(&key.right, &right_schema);
                        let (Some(left_type), Some(right_type)) = (left_type, right_type) else {
                            usable.clear();
                            break;
                        };
                        let columns = matches!(
                            (&key.left, &key.right),
                            (PlanExpr::Column { .. }, PlanExpr::Column { .. })
                        );
                        if columns
                            || (is_hash_join_key_type(&left_type.clone().into())
                                && is_hash_join_key_type(&right_type.clone().into()))
                        {
                            usable.push((key, left_type, right_type, columns));
                        } else {
                            demoted.push(key.conjunct);
                        }
                    }
                    if usable.iter().any(|(_, _, _, columns)| !columns) {
                        let mut left_exprs = Vec::new();
                        let mut right_exprs = Vec::new();
                        let mut key_pairs = Vec::new();
                        for (key, left_type, right_type, _) in usable {
                            let left_index = left_schema.len();
                            let right_index = right_schema.len();
                            key_columns
                                .push(arneb_planner::join_key_column(&key.left, &left_schema));
                            left_exprs.push(key.left);
                            right_exprs.push(key.right);
                            left_schema.push(arneb_common::types::ColumnInfo {
                                name: format!("__join_key_{left_index}"),
                                data_type: left_type,
                                nullable: true,
                            });
                            right_schema.push(arneb_common::types::ColumnInfo {
                                name: format!("__join_key_{right_index}"),
                                data_type: right_type,
                                nullable: true,
                            });
                            key_pairs.push((left_index, right_index));
                        }
                        left_plan = append_join_keys(left_plan, left_exprs, left_schema);
                        right_plan = append_join_keys(right_plan, right_exprs, right_schema);
                        let residual =
                            PlanExpr::conjunction(residual.into_iter().chain(demoted).collect())
                                .map(|expr| {
                                    let mapping = (left_col_count
                                        ..left_col_count + right_col_count)
                                        .map(|index| (index, index + key_pairs.len()))
                                        .collect();
                                    rewrite_column_indices(&expr, &mapping)
                                });
                        split = Some((key_pairs, residual));
                        expression_keys = true;
                    }
                }

                // Try to use hash join for equi-join conditions. A residual
                // non-equi predicate (e.g. `AND o_comment NOT LIKE '%x%'` in
                // TPC-H Q13) is carried through and re-evaluated on each
                // candidate match so outer-join semantics stay correct.
                if let Some((key_pairs, residual)) = split {
                    let (left_keys, right_keys): (Vec<usize>, Vec<usize>) =
                        key_pairs.into_iter().unzip();
                    let expression_key_count = left_keys.len();
                    // Same-fragment dynamic-filter targets: for each probe key,
                    // the probe-subtree columns join-equal to it (its
                    // equivalence class). The build-side IN(...) filter is
                    // injected only at these indices, never by name — so a
                    // self-join twin that merely shares the key's name is not
                    // misrouted (TPC-H Q08), while a transitively-equal
                    // cross-table sibling still is (Q18). Indices are in the
                    // left (probe) child's output schema, which `build_join_inputs`
                    // preserves, so the runtime index descent aligns.
                    let targets =
                        |column| arneb_planner::properties::equivalent_output_columns(left, column);
                    let df_targets: Vec<Vec<usize>> = if expression_keys {
                        key_columns
                            .into_iter()
                            .map(|column| column.map(targets).unwrap_or_default())
                            .collect()
                    } else {
                        left_keys.iter().map(|&key| targets(key)).collect()
                    };
                    let leaf_to_leaf =
                        !reads_exchange && is_scan_like(&left_plan) && is_scan_like(&right_plan);
                    let (left_arg, right_arg) = build_join_inputs(
                        left_plan,
                        right_plan,
                        (&left_keys, &right_keys),
                        *join_type,
                        leaf_to_leaf,
                        &self.inflight_budget,
                        &self.memory_pool,
                    );
                    let join = HashJoinExec {
                        left: left_arg,
                        right: right_arg,
                        join_type: *join_type,
                        left_keys,
                        right_keys,
                        residual,
                        build_state: Default::default(),
                        peak_build_bytes: Default::default(),
                        memory_pool: self.memory_pool.clone(),
                        // A1.5 (2026-05-27): pass through the planner
                        // annotation. With flag OFF and/or no publisher
                        // installed, the build phase just ignores it.
                        dynamic_filter_producers: dynamic_filter_ids.clone(),
                        dynamic_filter_publisher: self.hash_join_df_publisher(),
                        dynamic_filtering_enabled: self.dynamic_filtering_enabled,
                        df_targets,
                    }
                    .new_arc();
                    if expression_keys {
                        let schema = logical.schema();
                        let exprs = (0..schema.len())
                            .map(|index| PlanExpr::Column {
                                index: if index < left_col_count {
                                    index
                                } else {
                                    index + expression_key_count
                                },
                                name: schema[index].name.clone(),
                                span: None,
                            })
                            .collect();
                        return Ok(Arc::new(ProjectionExec {
                            input: join,
                            exprs,
                            output_schema: schema,
                        }));
                    }
                    return Ok(join);
                }

                // Fall back to nested loop for non-equi joins.
                Ok(Arc::new(NestedLoopJoinExec {
                    left: coalesce_if_multi(left_plan, &self.memory_pool),
                    right: coalesce_if_multi(right_plan, &self.memory_pool),
                    join_type: *join_type,
                    condition: condition.clone(),
                    memory_pool: self.memory_pool.clone(),
                }))
            }

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            } => {
                if let Some(remote) =
                    self.try_pushdown_aggregate(input, group_by, aggr_exprs, schema, false)
                {
                    return Ok(remote);
                }
                if let Some(split) = split_global_distinct(input, group_by, aggr_exprs, schema) {
                    return self.convert(&split);
                }
                let estimated_groups = self.estimated_groups_for(logical);
                // Step CP (2026-05-16): combined column-projection
                // and predicate pushdown for `Aggregate over
                // [Filter] over TableScan` — the dominant shape for
                // pure-aggregate TPC-H queries (Q01, Q06). The
                // earlier Projection-over-TableScan pushdown didn't
                // fire on these because there is no intermediate
                // Projection — the Aggregate references TableScan
                // columns directly. Without pruning, Q01 reads 16
                // lineitem columns when it only needs 6; Q06 reads
                // 16 when it needs 4. Parquet decode is per-column,
                // so the saved I/O is large.
                if let Some(pruned) = self.try_aggregate_with_scan_pruning(
                    input.as_ref(),
                    group_by,
                    aggr_exprs,
                    schema,
                    estimated_groups,
                )? {
                    return Ok(pruned);
                }

                // Streaming fast path: when group_by contains a column
                // produced by an `AssignUniqueId` (i.e., monotone /
                // contiguous-runs in the input stream), use the
                // hash-free fold aggregate. Saves the 36-key row-hash
                // overhead in the F-Perf11c Q21 rewrite.
                if let Some(unique_idx) = find_unique_key_idx(input.as_ref(), group_by) {
                    let input_plan = coalesce_if_multi(self.convert(input)?, &self.memory_pool);
                    return Ok(Arc::new(crate::operator::StreamingHashAggregateExec {
                        input: input_plan,
                        group_by: group_by.clone(),
                        aggr_exprs: aggr_exprs.clone(),
                        output_schema: schema.clone(),
                        unique_key_idx: unique_idx,
                        memory_pool: self.memory_pool.clone(),
                    }));
                }

                // HashAggregateExec handles multi-partition input natively:
                // each input partition is processed in parallel and the
                // partial maps merged via `Accumulator::merge`. No
                // coalesce wrap needed.
                let input_plan = self.convert(input)?;
                Ok(Arc::new(HashAggregateExec {
                    input: input_plan,
                    group_by: group_by.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    output_schema: schema.clone(),
                    output_order: None,
                    estimated_groups,
                    memory_pool: self.memory_pool.clone(),
                }))
            }

            LogicalPlan::RollupAggregate {
                input,
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            } => Ok(Arc::new(RollupAggregateExec {
                input: coalesce_if_multi(self.convert(input)?, &self.memory_pool),
                group_by: group_by.clone(),
                grouping_sets: grouping_sets.clone(),
                aggr_exprs: aggr_exprs.clone(),
                output_schema: schema.clone(),
                memory_pool: self.memory_pool.clone(),
            })),

            LogicalPlan::Sort { input, order_by } => {
                let input_plan = self.convert(input)?;
                let partitions = input_plan.output_partitioning().partition_count();
                if self.sort_mode == SortMode::Merge
                    && partitions > 1
                    && order_by
                        .iter()
                        .all(|sort| matches!(sort.expr, PlanExpr::Column { .. }))
                {
                    let parallelism = partitions.min(target_partitions());
                    tracing::info!(target: "arneb::profile", op = "MergeExec", partitions, parallelism, "global sort strategy");
                    return Ok(crate::parallel_sort::parallel_sort(
                        input_plan,
                        order_by.clone(),
                        self.memory_pool.clone(),
                        parallelism,
                    ));
                }
                tracing::info!(target: "arneb::profile", op = "SortExec", partitions, parallelism = 1, "global sort strategy");
                Ok(Arc::new(SortExec {
                    input: coalesce_if_multi(input_plan, &self.memory_pool),
                    order_by: order_by.clone(),
                    memory_pool: self.memory_pool.clone(),
                }))
            }

            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => {
                // `LIMIT n` directly over a scan: pass `n` to the source as a
                // hint (remote-SQL connectors push it when exact; others
                // ignore it). LimitExec stays on top. Skipped when the scan
                // awaits dynamic filters, which apply after the source.
                if let Some(normalized) = arneb_planner::topn::topn_below_projection(logical) {
                    return self.convert(&normalized);
                }
                if let (Some(n), None | Some(0)) = (*limit, *offset) {
                    if let LogicalPlan::TableScan {
                        table,
                        properties,
                        dynamic_filters_consumed,
                        ..
                    } = input.as_ref()
                    {
                        if dynamic_filters_consumed.is_empty() {
                            let (key, source) = self.required_scan_source(table, properties)?;
                            let scan: Arc<dyn ExecutionPlan> = Arc::new(self.build_scan_exec(
                                source.clone(),
                                key,
                                ScanContext::default().with_limit(n),
                                Vec::new(),
                            ));
                            return Ok(Arc::new(LimitExec {
                                input: coalesce_if_multi(scan, &self.memory_pool),
                                limit: *limit,
                                offset: *offset,
                            }));
                        }
                    }
                }
                // Top-K rewrite: `LIMIT k` directly on top of a Sort
                // (no OFFSET, finite k) collapses into TopKExec to
                // skip the full O(n log n) sort. Saves big on TPC-H
                // Q02/Q03/Q10 where k is small and the sort input is
                // millions of rows.
                if let (Some(k), None) = (*limit, *offset) {
                    if let LogicalPlan::Sort {
                        input: sort_input,
                        order_by,
                    } = input.as_ref()
                    {
                        if let Some(remote) = self.try_pushdown_topn(sort_input, order_by, k) {
                            return Ok(remote);
                        }
                        let inner = coalesce_if_multi(self.convert(sort_input)?, &self.memory_pool);
                        return Ok(Arc::new(TopKExec {
                            input: inner,
                            order_by: order_by.clone(),
                            fetch: k,
                            memory_pool: self.memory_pool.clone(),
                        }));
                    }
                }
                if let Some(limited) = limit_sort_below(logical) {
                    return self.convert(&limited);
                }
                let input_plan = coalesce_if_multi(self.convert(input)?, &self.memory_pool);
                Ok(Arc::new(LimitExec {
                    input: input_plan,
                    limit: *limit,
                    offset: *offset,
                }))
            }

            LogicalPlan::Explain { input, analyze } => {
                let inner_physical = if *analyze {
                    Some(self.convert(input)?)
                } else {
                    None
                };
                Ok(Arc::new(ExplainExec {
                    plan: *input.clone(),
                    analyze_inner: inner_physical,
                }))
            }

            LogicalPlan::PartialAggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            }
            | LogicalPlan::FinalAggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            } => {
                let partial = matches!(logical, LogicalPlan::PartialAggregate { .. });
                if partial {
                    if let Some(remote) =
                        self.try_pushdown_aggregate(input, group_by, aggr_exprs, schema, true)
                    {
                        return Ok(remote);
                    }
                }
                let aggregate = HashAggregateExec {
                    input: self.convert(input)?,
                    group_by: group_by.clone(),
                    aggr_exprs: aggr_exprs.clone(),
                    output_schema: schema.clone(),
                    output_order: None,
                    estimated_groups: self.estimated_groups_for(logical),
                    memory_pool: self.memory_pool.clone(),
                };
                if partial {
                    Ok(aggregate.into_partial())
                } else {
                    Ok(Arc::new(aggregate))
                }
            }

            LogicalPlan::ExchangeNode { stage_id, schema } => {
                // Look up the worker tasks that produced this stage. The
                // coordinator populates `stage_results` in
                // `QueryCoordinator::execute` before calling
                // `create_physical_plan_with_stages` (which in turn builds
                // the transient context via `with_stage_results`).
                let stage_key = stage_id.0;
                let candidates = self.stage_results.get(&stage_key).ok_or_else(|| {
                    ExecutionError::InvalidOperation(format!(
                        "ExchangeNode references stage {stage_key} but no stage_results \
                         entry exists; the coordinator must dispatch the source fragment \
                         and populate stage_results before building the root physical plan"
                    ))
                })?;
                if candidates.is_empty() {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "ExchangeNode stage {stage_key} resolved to empty result list"
                    )));
                }
                if candidates.len() == 1 {
                    // Single producer task — fetch the pre-resolved partition.
                    // Coord (M×N step 3a) set `sx.partition_id` per consumer
                    // task: 0 for single-partition upstreams, `consumer_k`
                    // for multi-partition upstreams (β: 1 task × N parts).
                    let (addr, task_id, partition_id) = candidates[0].clone();
                    Ok(Arc::new(crate::distributed::ExchangeExec::new(
                        addr,
                        task_id,
                        partition_id,
                        schema.clone(),
                        self.memory_pool.clone(),
                    )))
                } else {
                    // M producer tasks — gather via UnionAll. Each sibling's
                    // partition_id is pre-resolved by coord (step 3a):
                    //   - upstream emits 1 partition/task (current α model
                    //     with empty hash cols): partition_id = 0 for all.
                    //   - upstream emits N partitions/task (M×N, post step 4):
                    //     partition_id = consumer_k for all M siblings,
                    //     making each consumer pull its own bucket from
                    //     every upstream task.
                    let exchanges: Vec<Arc<dyn ExecutionPlan>> = candidates
                        .iter()
                        .map(|(addr, task_id, partition_id)| {
                            Arc::new(crate::distributed::ExchangeExec::new(
                                addr.clone(),
                                task_id.clone(),
                                *partition_id,
                                schema.clone(),
                                self.memory_pool.clone(),
                            )) as Arc<dyn ExecutionPlan>
                        })
                        .collect();
                    Ok(Arc::new(crate::set_ops::UnionAllExec::new(exchanges)))
                }
            }

            LogicalPlan::SemiJoin {
                left,
                right,
                left_key,
                right_key,
                residual,
                dynamic_filter_ids,
                probe_side_filter_ids,
            } => {
                let left_exec =
                    coalesce_if_multi(self.create_physical_plan(left)?, &self.memory_pool);
                let right_exec =
                    coalesce_if_multi(self.create_physical_plan(right)?, &self.memory_pool);
                let build_left = self.semi_mark_join_build_left(left, right);
                // Same-fragment dynamic-filter targets for the probe key:
                // its equivalence class within the left subtree (index
                // descent, never by name — so a self-join twin sharing the
                // key's name is not misrouted).
                let df_targets = arneb_planner::join_key_column(left_key, &left.schema())
                    .map(|index| arneb_planner::properties::equivalent_output_columns(left, index))
                    .unwrap_or_default();
                Ok(Arc::new(
                    crate::semi_join::SemiJoinExec::new(
                        left_exec,
                        right_exec,
                        left_key.clone(),
                        right_key.clone(),
                        residual.clone(),
                        false,
                        self.memory_pool.clone(),
                    )
                    .with_build_left(build_left)
                    .with_dynamic_filters(
                        dynamic_filter_ids.clone(),
                        self.dynamic_filter_publisher.clone(),
                        self.dynamic_filtering_enabled,
                    )
                    .with_probe_side_filters(probe_side_filter_ids.clone())
                    .with_df_targets(df_targets),
                ))
            }

            LogicalPlan::AntiJoin {
                left,
                right,
                left_key,
                right_key,
                residual,
                probe_side_filter_ids,
            } => {
                let left_exec =
                    coalesce_if_multi(self.create_physical_plan(left)?, &self.memory_pool);
                let right_exec =
                    coalesce_if_multi(self.create_physical_plan(right)?, &self.memory_pool);
                let build_left = self.semi_mark_join_build_left(left, right);
                Ok(Arc::new(
                    crate::semi_join::SemiJoinExec::new(
                        left_exec,
                        right_exec,
                        left_key.clone(),
                        right_key.clone(),
                        residual.clone(),
                        true,
                        self.memory_pool.clone(),
                    )
                    .with_build_left(build_left)
                    // Anti joins produce no forward (build→probe) filters,
                    // only probe-side ones.
                    .with_dynamic_filters(
                        Vec::new(),
                        self.dynamic_filter_publisher.clone(),
                        self.dynamic_filtering_enabled,
                    )
                    .with_probe_side_filters(probe_side_filter_ids.clone()),
                ))
            }

            LogicalPlan::ScalarSubquery { subplan } => {
                let sub_exec =
                    coalesce_if_multi(self.create_physical_plan(subplan)?, &self.memory_pool);
                Ok(Arc::new(crate::scalar_subquery::ScalarSubqueryExec::new(
                    sub_exec,
                )))
            }

            LogicalPlan::UnionAll { inputs } => {
                let children: Vec<Arc<dyn ExecutionPlan>> = inputs
                    .iter()
                    .map(|p| {
                        self.create_physical_plan(p)
                            .map(|c| coalesce_if_multi(c, &self.memory_pool))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Arc::new(crate::set_ops::UnionAllExec::new(children)))
            }

            LogicalPlan::Distinct { input } => {
                let child = coalesce_if_multi(self.create_physical_plan(input)?, &self.memory_pool);
                Ok(Arc::new(crate::set_ops::DistinctExec::new(
                    child,
                    self.memory_pool.clone(),
                )))
            }

            LogicalPlan::Intersect { left, right } => {
                let l = coalesce_if_multi(self.create_physical_plan(left)?, &self.memory_pool);
                let r = coalesce_if_multi(self.create_physical_plan(right)?, &self.memory_pool);
                Ok(Arc::new(crate::set_ops::IntersectExec::new(
                    l,
                    r,
                    self.memory_pool.clone(),
                )))
            }

            LogicalPlan::Except { left, right } => {
                let l = coalesce_if_multi(self.create_physical_plan(left)?, &self.memory_pool);
                let r = coalesce_if_multi(self.create_physical_plan(right)?, &self.memory_pool);
                Ok(Arc::new(crate::set_ops::ExceptExec::new(
                    l,
                    r,
                    self.memory_pool.clone(),
                )))
            }

            // DDL/DML plans are handled at the protocol/server level, not here
            LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::InsertInto { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. } => Err(ExecutionError::InvalidOperation(
                "DDL/DML plans are handled at the protocol level, not the execution engine"
                    .to_string(),
            )),

            LogicalPlan::Window { input, functions } => {
                let child = coalesce_if_multi(self.create_physical_plan(input)?, &self.memory_pool);
                Ok(Arc::new(crate::window::WindowExec::new(
                    child,
                    functions.clone(),
                    self.memory_pool.clone(),
                )))
            }

            LogicalPlan::ProjectSet {
                input,
                srfs,
                schema,
            } => {
                // Stateless per input row: keep multi-partition input.
                let child = self.convert(input)?;
                Ok(Arc::new(crate::project_set::ProjectSetExec::new(
                    child,
                    srfs.clone(),
                    schema.clone(),
                )))
            }

            LogicalPlan::AssignUniqueId { input, id_column } => {
                // Stateless per-row pass-through: keep multi-partition
                // input so downstream parallelism survives.
                let child = self.convert(input)?;
                Ok(Arc::new(crate::operator::AssignUniqueIdExec::new(
                    child,
                    id_column.clone(),
                )))
            }

            LogicalPlan::OneRow => Ok(Arc::new(crate::operator::OneRowExec)),
            LogicalPlan::EmptyRelation { schema } => Ok(Arc::new(crate::operator::EmptyExec {
                schema: schema.clone(),
            })),
        }
    }

    fn try_pushdown_topn(
        &self,
        input: &LogicalPlan,
        order_by: &[arneb_planner::SortExpr],
        limit: usize,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let PushdownScan {
            table,
            properties,
            projection,
            filters,
        } = pushdown_scan(input)?;
        let mapping = projection.iter().copied().enumerate().collect();
        let mut keys = order_by.to_vec();
        for sort in &mut keys {
            sort.expr = rewrite_column_indices(&sort.expr, &mapping);
        }
        let (key, source) = self.scan_source(table, properties)?;
        let source = source.pushdown_topn(&crate::TopNPushdown {
            order_by: &keys,
            filters: &filters,
            projection: &projection,
            output_schema: &schema,
            limit,
            partial: self.scan_task_count.is_some(),
        })?;
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(self.build_scan_exec(source, key, ScanContext::default(), Vec::new()));
        if scan.output_partitioning().partition_count() <= 1 {
            return Some(scan);
        }
        Some(Arc::new(TopKExec {
            input: coalesce_if_multi(scan, &self.memory_pool),
            order_by: order_by.to_vec(),
            fetch: limit,
            memory_pool: self.memory_pool.clone(),
        }))
    }

    /// Replace an aggregate over a scan when the source can apply both the
    /// aggregate and every pre-aggregate predicate exactly.
    fn try_pushdown_aggregate(
        &self,
        input: &LogicalPlan,
        group_by: &[PlanExpr],
        aggregates: &[PlanExpr],
        schema: &[arneb_common::types::ColumnInfo],
        partial: bool,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        let PushdownScan {
            table,
            properties,
            projection,
            filters,
        } = pushdown_scan(input)?;
        let mapping = projection.into_iter().enumerate().collect();
        let remap = |expr| rewrite_column_indices(expr, &mapping);
        let group_by: Vec<_> = group_by.iter().map(remap).collect();
        let aggregates: Vec<_> = aggregates.iter().map(remap).collect();
        if !partial && self.scan_task_count.unwrap_or(1) > 1 {
            return None;
        }
        let (key, source) = self.scan_source(table, properties)?;
        let source = source.pushdown_aggregate(&AggregatePushdown {
            group_by: &group_by,
            aggregates: &aggregates,
            filters: &filters,
            output_schema: schema,
            partial,
        })?;
        if !partial && source.partition_count() != 1 {
            return None;
        }
        let scan: Arc<dyn ExecutionPlan> = Arc::new(RemoteAggregateExec {
            scan: self.build_scan_exec(source, key, ScanContext::default(), Vec::new()),
            partial,
        });
        match scan.output_partitioning().partition_count() {
            0 => None,
            1 => Some(scan),
            _ => {
                // A worker can own several source splits. Preserve the
                // PartialAggregate contract by merging their states first.
                let group_count = group_by.len();
                let group_by = schema[..group_count]
                    .iter()
                    .enumerate()
                    .map(|(index, column)| PlanExpr::Column {
                        index,
                        name: column.name.clone(),
                        span: None,
                    })
                    .collect();
                let aggr_exprs = aggregates
                    .iter()
                    .enumerate()
                    .map(|(i, expr)| {
                        arneb_planner::fragment::build_final_aggr_expr(
                            expr,
                            group_count + i,
                            schema,
                        )
                    })
                    .collect();
                Some(Arc::new(HashAggregateExec {
                    input: scan,
                    group_by,
                    aggr_exprs,
                    output_schema: schema.to_vec(),
                    output_order: None,
                    estimated_groups: None,
                    memory_pool: self.memory_pool.clone(),
                }))
            }
        }
    }

    /// Prune scan columns for an aggregate over an optional filter and table scan.
    fn try_aggregate_with_scan_pruning(
        &self,
        input: &LogicalPlan,
        group_by: &[PlanExpr],
        aggr_exprs: &[PlanExpr],
        out_schema: &[arneb_common::types::ColumnInfo],
        estimated_groups: Option<usize>,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>, ExecutionError> {
        use std::collections::BTreeSet;

        // Detect `Aggregate over Filter over TableScan` or
        // `Aggregate over TableScan`.
        let (filter_predicate, scan_node) = match input {
            LogicalPlan::Filter {
                input: f_in,
                predicate,
            } => (Some(predicate), f_in.as_ref()),
            other => (None, other),
        };
        let (table_ref, scan_properties, scan_schema, scan_consumed) = match scan_node {
            LogicalPlan::TableScan {
                table,
                properties,
                schema,
                dynamic_filters_consumed,
                ..
            } => (table, properties, schema, dynamic_filters_consumed),
            _ => return Ok(None),
        };

        // Collect used column indices from all the expressions that
        // reference scan output.
        let mut used: BTreeSet<usize> = BTreeSet::new();
        for e in group_by.iter().chain(aggr_exprs.iter()) {
            collect_column_indices_into(e, &mut used);
        }
        if let Some(p) = filter_predicate {
            collect_column_indices_into(p, &mut used);
        }

        // No pruning win when every column is used. Skip the empty-
        // set case too (COUNT(*) over a filter only — leaving the
        // default path is harmless and avoids reasoning about
        // empty-projection semantics in the connector).
        if used.is_empty() || used.len() >= scan_schema.len() {
            return Ok(None);
        }

        let indices: Vec<usize> = used.iter().copied().collect();
        let mapping: HashMap<usize, usize> = indices
            .iter()
            .enumerate()
            .map(|(new, &old)| (old, new))
            .collect();

        let (key, source) = self.required_scan_source(table_ref, scan_properties)?;

        // Push only the projection. The Parquet pushdown layer
        // (`crates/connectors/src/parquet_pushdown.rs`) resolves the
        // filter against the SCAN's full (pre-projection) schema for
        // row-group min/max statistics, so our rewritten predicate
        // (which uses the new projected indices) would mismatch and
        // raise "Float64 <= Date32"-style type errors. The filter
        // therefore runs only at the FilterExec level above the
        // ScanExec — we still get the I/O win from reading fewer
        // columns, just not the row-group pruning.
        let mut scan_ctx = ScanContext::default().with_projection(indices.clone());
        if let Some(p) = filter_predicate.filter(|_| source.uses_skip_filters()) {
            scan_ctx = scan_ctx.with_skip_filters([p.clone()]);
        }
        let rewritten_predicate = filter_predicate.map(|p| rewrite_column_indices(p, &mapping));
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(self.build_scan_exec(source.clone(), key, scan_ctx, scan_consumed.clone()));

        let after_filter: Arc<dyn ExecutionPlan> = if let Some(rp) = rewritten_predicate {
            Arc::new(FilterExec {
                input: scan,
                predicate: rp,
            })
        } else {
            scan
        };

        let new_group_by: Vec<PlanExpr> = group_by
            .iter()
            .map(|e| rewrite_column_indices(e, &mapping))
            .collect();
        let new_aggr_exprs: Vec<PlanExpr> = aggr_exprs
            .iter()
            .map(|e| rewrite_column_indices(e, &mapping))
            .collect();

        Ok(Some(Arc::new(HashAggregateExec {
            input: after_filter,
            group_by: new_group_by,
            aggr_exprs: new_aggr_exprs,
            output_schema: out_schema.to_vec(),
            output_order: None,
            estimated_groups,
            memory_pool: self.memory_pool.clone(),
        })))
    }
}

/// Walks `expr` and inserts every `Column { index }` it finds into
/// `out`. Stops at `ScalarSubquery` boundaries — those reference
/// columns from a different scope.
fn collect_column_indices_into(expr: &PlanExpr, out: &mut std::collections::BTreeSet<usize>) {
    use PlanExpr as E;
    match expr {
        E::Column { index, .. } => {
            out.insert(*index);
        }
        E::Literal { .. } | E::Wildcard | E::Parameter { .. } => {}
        E::BinaryOp { left, right, .. } => {
            collect_column_indices_into(left, out);
            collect_column_indices_into(right, out);
        }
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => collect_column_indices_into(expr, out),
        E::Between {
            expr, low, high, ..
        } => {
            collect_column_indices_into(expr, out);
            collect_column_indices_into(low, out);
            collect_column_indices_into(high, out);
        }
        E::InList { expr, list, .. } => {
            collect_column_indices_into(expr, out);
            for e in list {
                collect_column_indices_into(e, out);
            }
        }
        E::Array { elements, .. } => {
            for e in elements {
                collect_column_indices_into(e, out);
            }
        }
        E::ArrayContains { expr, array, .. } => {
            collect_column_indices_into(expr, out);
            collect_column_indices_into(array, out);
        }
        E::ArrayElement(pair) => {
            collect_column_indices_into(&pair.0, out);
            collect_column_indices_into(&pair.1, out);
        }
        E::GetField(pair) => collect_column_indices_into(&pair.0, out),
        E::Function { args, order_by, .. } => {
            for a in args {
                collect_column_indices_into(a, out);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                collect_column_indices_into(&s.expr, out);
            }
        }
        E::ScalarSubquery { .. } => {
            // Subquery columns belong to a different scope.
        }
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                collect_column_indices_into(o, out);
            }
            for (w, r) in when_clauses {
                collect_column_indices_into(w, out);
                collect_column_indices_into(r, out);
            }
            if let Some(e) = else_result {
                collect_column_indices_into(e, out);
            }
        }
    }
}

fn aggregate_projection_output_order(
    exprs: &[PlanExpr],
    group_count: usize,
    aggr_count: usize,
) -> Option<Vec<AggregateOutputColumn>> {
    exprs
        .iter()
        .map(|expr| match expr {
            PlanExpr::Column { index, .. } if *index < group_count => {
                Some(AggregateOutputColumn::Group(*index))
            }
            PlanExpr::Column { index, .. } if *index < group_count + aggr_count => {
                Some(AggregateOutputColumn::Aggregate(*index - group_count))
            }
            _ => None,
        })
        .collect()
}

struct PushdownScan<'a> {
    table: &'a TableReference,
    properties: &'a HashMap<String, String>,
    projection: Vec<usize>,
    filters: Vec<PlanExpr>,
}

/// Resolve filters and column projections into base-table indices.
fn pushdown_scan(input: &LogicalPlan) -> Option<PushdownScan<'_>> {
    let scan = arneb_planner::pushdown::resolve_scan_path(input)?;
    let filters = scan.resolve_filters();
    Some(PushdownScan {
        table: scan.table,
        properties: scan.properties,
        projection: scan.projection,
        filters,
    })
}

/// The keys of the Sort the planner puts below a window: PARTITION BY
/// ascending, then ORDER BY (`QueryPlanner::plan_windows`).
fn window_sort_keys(function: &arneb_planner::WindowFunctionDef) -> Vec<arneb_planner::SortExpr> {
    function
        .partition_by
        .iter()
        .map(|expr| arneb_planner::SortExpr {
            expr: expr.clone(),
            asc: true,
            nulls_first: false,
        })
        .chain(function.order_by.iter().cloned())
        .collect()
}

fn same_sort_keys(a: &[arneb_planner::SortExpr], b: &[arneb_planner::SortExpr]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| a.expr == b.expr && a.asc == b.asc && a.nulls_first == b.nulls_first)
}

/// The column a row-count-only read keeps: the one with the narrowest
/// type (fixed-width before variable-width), the first on a tie.
fn narrowest_column(schema: &[arneb_common::types::ColumnInfo]) -> usize {
    use arneb_common::types::DataType as T;
    fn width(data_type: &T) -> u32 {
        match data_type {
            T::Null => 0,
            T::Boolean | T::Int8 => 1,
            T::Int16 => 2,
            T::Int32 | T::Float32 | T::Date32 => 4,
            T::Int64 | T::Float64 | T::Decimal64 { .. } | T::Timestamp { .. } => 8,
            T::Decimal128 { .. } => 16,
            T::Utf8 | T::Char(_) | T::LargeUtf8 | T::Json | T::Binary => 32,
            _ => 64,
        }
    }
    (0..schema.len())
        .min_by_key(|&index| width(&schema[index].data_type))
        .unwrap_or(0)
}

/// Logical pre-pass that propagates a "needed columns" set top-down
/// through the tree and rewrites column indices bottom-up. Returns
/// the pruned plan and a mapping from the original output indices to
/// the new (post-prune) output indices.
///
/// Supported variants:
/// - TableScan: wraps with `Projection(needed cols)` when prunable.
/// - Filter / Sort / Limit: pass-through schema; child needed =
///   self needed ∪ predicate / sort cols.
/// - Projection / Aggregate: schema-changing — child needed is what
///   the node's own expressions reference (parent needed becomes
///   irrelevant once the schema is rewritten). Output mapping is
///   identity since these nodes emit the same logical schema.
/// - Join (all types): split output and ON condition columns by side,
///   prune both inputs, and combine their mappings in left-to-right order.
/// - Distinct: needs every input column, since all of them take part in
///   the comparison.
/// - UnionAll: every branch is pruned to the same needed set (the
///   narrowest column when only the row count is needed) and projected to
///   the same layout.
/// - Window: functions whose output the parent does not need are dropped
///   (the whole window when none is left); child needed = parent needed
///   below the window outputs ∪ the kept functions' argument, partition
///   and order columns.
/// - ProjectSet: child needed = parent needed below the function outputs ∪ the
///   functions' arguments. Every function stays, since each one can add
///   rows; a Projection above drops the columns the parent does not need.
/// - Other variants: identity bail-out.
pub fn prune_for_columns(
    plan: &arneb_planner::LogicalPlan,
    needed: &std::collections::BTreeSet<usize>,
) -> (arneb_planner::LogicalPlan, HashMap<usize, usize>) {
    prune_for_columns_with_exchange_fallback(plan, needed, &HashMap::new())
}

/// Prune a fragment while using a surviving column from each child stage
/// when only its row count is needed.
pub fn prune_for_columns_with_exchange_fallback(
    plan: &arneb_planner::LogicalPlan,
    needed: &std::collections::BTreeSet<usize>,
    exchange_fallback: &HashMap<arneb_common::identifiers::StageId, usize>,
) -> (arneb_planner::LogicalPlan, HashMap<usize, usize>) {
    use arneb_common::types::ColumnInfo;
    use arneb_planner::{JoinCondition, LogicalPlan as L, PlanExpr};
    use std::collections::BTreeSet;

    let n_out = plan.width();

    match plan {
        L::Distinct { input } => {
            // DISTINCT compares every input column, including those its parent drops.
            let all_columns = (0..n_out).collect();
            let (input, mapping) =
                prune_for_columns_with_exchange_fallback(input, &all_columns, exchange_fallback);
            (
                L::Distinct {
                    input: Box::new(input),
                },
                mapping,
            )
        }
        L::UnionAll { inputs } => {
            // Even a row-count-only union needs the same typed column in every
            // branch: the narrowest one, so no branch carries a wide string.
            let mut kept = needed.clone();
            if kept.is_empty() && n_out > 0 {
                kept.insert(narrowest_column(&plan.schema()));
            }
            let inputs = inputs
                .iter()
                .map(|input| {
                    let (pruned, mapping) =
                        prune_for_columns_with_exchange_fallback(input, &kept, exchange_fallback);
                    let schema = pruned.schema();
                    let positions = kept.iter().map(|old| mapping[old]);
                    if schema.len() == kept.len() && positions.clone().eq(0..kept.len()) {
                        return pruned;
                    }
                    // Filters can retain predicate columns and DISTINCT retains the whole row.
                    // Select the union's columns only after those operators have used them.
                    let exprs = positions
                        .clone()
                        .map(|index| PlanExpr::Column {
                            index,
                            name: schema[index].name.clone(),
                            span: None,
                        })
                        .collect();
                    L::Projection {
                        input: Box::new(pruned),
                        exprs,
                        schema: positions.map(|index| schema[index].clone()).collect(),
                    }
                })
                .collect();
            let mapping = kept.into_iter().zip(0..).collect();
            (L::UnionAll { inputs }, mapping)
        }
        L::TableScan {
            table,
            schema,
            alias,
            properties,
            dynamic_filters_consumed,
        } => {
            // Keep one column when only the row count is needed so
            // record batches can still carry their row count: the
            // narrowest, which is the cheapest to read and carry.
            if needed.len() >= n_out {
                return (plan.clone(), identity_map(n_out));
            }
            let indices: Vec<usize> = if needed.is_empty() {
                vec![narrowest_column(schema)]
            } else {
                needed.iter().copied().collect()
            };
            let proj_exprs: Vec<PlanExpr> = indices
                .iter()
                .map(|&i| PlanExpr::Column {
                    index: i,
                    name: schema[i].name.clone(),
                    span: None,
                })
                .collect();
            let projected_schema: Vec<ColumnInfo> =
                indices.iter().map(|&i| schema[i].clone()).collect();
            // A1.4 (2026-05-27): the wrapped TableScan keeps its
            // ORIGINAL schema (the projection lives in the wrapping
            // node below), so the `column_index` inside each
            // `DynamicFilterConsumer` still points at the right
            // column. Preserve the annotations so `convert()` can
            // hand them to `ScanExec` and the cross-fragment wait
            // actually fires when the feature flag is on.
            let scan = L::TableScan {
                table: table.clone(),
                schema: schema.clone(),
                alias: alias.clone(),
                properties: properties.clone(),
                dynamic_filters_consumed: dynamic_filters_consumed.clone(),
            };
            let projection = L::Projection {
                input: Box::new(scan),
                exprs: proj_exprs,
                schema: projected_schema,
            };
            let mapping: HashMap<usize, usize> = indices
                .iter()
                .enumerate()
                .map(|(new, &old)| (old, new))
                .collect();
            (projection, mapping)
        }
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => {
            let width = schema.len() - srfs.len();
            let mut child_needed: BTreeSet<usize> = needed.range(..width).copied().collect();
            for (_, array) in srfs {
                collect_column_indices_into(array, &mut child_needed);
            }
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let new_width = new_input.width();
            let new_srfs = srfs
                .iter()
                .map(|(kind, array)| (*kind, rewrite_column_indices(array, &child_mapping)))
                .collect();
            let project_set = L::rebuild_project_set(Box::new(new_input), new_srfs, schema.clone());
            let mapping: HashMap<usize, usize> = child_mapping
                .into_iter()
                .chain((0..srfs.len()).map(|i| (width + i, new_width + i)))
                .collect();
            if needed.len() == project_set.width() {
                return (project_set, mapping);
            }
            // One column has to stay to carry the row count.
            let kept: Vec<usize> = if needed.is_empty() {
                vec![narrowest_column(&project_set.schema())]
            } else {
                needed.iter().map(|old| mapping[old]).collect()
            };
            let set_schema = project_set.schema();
            let projection = L::Projection {
                input: Box::new(project_set),
                exprs: kept
                    .iter()
                    .map(|&index| PlanExpr::Column {
                        index,
                        name: set_schema[index].name.clone(),
                        span: None,
                    })
                    .collect(),
                schema: kept.iter().map(|&i| set_schema[i].clone()).collect(),
            };
            (projection, needed.iter().copied().zip(0..).collect())
        }
        L::Filter { input, predicate } => {
            let mut child_needed = needed.clone();
            collect_column_indices_into(predicate, &mut child_needed);
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let new_predicate = rewrite_column_indices(predicate, &child_mapping);
            (
                L::Filter {
                    input: Box::new(new_input),
                    predicate: new_predicate,
                },
                child_mapping,
            )
        }
        L::Projection {
            input,
            exprs,
            schema,
        } => {
            if needed.is_empty() {
                let (new_input, child_mapping) =
                    prune_for_columns_with_exchange_fallback(input, needed, exchange_fallback);
                // Drop the projection only when its pruned input still
                // carries a column. An empty-schema input (`OneRow`, the
                // source of a constant `SELECT`) would leave this branch
                // with zero-column batches, and several operators (the
                // nested-loop join, `count(*)`) need a column to see the
                // row count. Keep the first expression instead, the same
                // "keep one" rule a scan follows.
                if !new_input.schema().is_empty() || exprs.is_empty() {
                    return (new_input, HashMap::new());
                }
                let mut child_needed = BTreeSet::new();
                collect_column_indices_into(&exprs[0], &mut child_needed);
                let (new_input, child_mapping) = if child_needed.is_empty() {
                    (new_input, child_mapping)
                } else {
                    prune_for_columns_with_exchange_fallback(
                        input,
                        &child_needed,
                        exchange_fallback,
                    )
                };
                return (
                    L::Projection {
                        input: Box::new(new_input),
                        exprs: vec![rewrite_column_indices(&exprs[0], &child_mapping)],
                        schema: vec![schema[0].clone()],
                    },
                    HashMap::new(),
                );
            }
            // Keep only the projection outputs the parent actually
            // references (`needed`). Without this, a Projection that
            // forwards every input column acts as an opaque barrier:
            // parent's Aggregate may need 6 cols but the Projection
            // carries all 32 from below, defeating pruning into the
            // scans (Q18 saw 32-col Projection → 6-col Aggregate;
            // pre-aggregate data movement dominated runtime).
            //
            // Keep all expressions when the parent needs every column.
            if needed.len() >= exprs.len() {
                let mut child_needed = BTreeSet::new();
                for e in exprs {
                    collect_column_indices_into(e, &mut child_needed);
                }
                let (new_input, child_mapping) = prune_for_columns_with_exchange_fallback(
                    input,
                    &child_needed,
                    exchange_fallback,
                );
                let new_exprs: Vec<PlanExpr> = exprs
                    .iter()
                    .map(|e| rewrite_column_indices(e, &child_mapping))
                    .collect();
                return (
                    L::Projection {
                        input: Box::new(new_input),
                        exprs: new_exprs,
                        schema: schema.clone(),
                    },
                    identity_map(schema.len()),
                );
            }
            let kept_indices: Vec<usize> = needed.iter().copied().collect();
            let kept_exprs: Vec<PlanExpr> =
                kept_indices.iter().map(|&i| exprs[i].clone()).collect();
            let kept_schema: Vec<ColumnInfo> =
                kept_indices.iter().map(|&i| schema[i].clone()).collect();
            let mut child_needed = BTreeSet::new();
            for e in &kept_exprs {
                collect_column_indices_into(e, &mut child_needed);
            }
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let new_exprs: Vec<PlanExpr> = kept_exprs
                .iter()
                .map(|e| rewrite_column_indices(e, &child_mapping))
                .collect();
            let mapping: HashMap<usize, usize> = kept_indices
                .iter()
                .enumerate()
                .map(|(new, &old)| (old, new))
                .collect();
            (
                L::Projection {
                    input: Box::new(new_input),
                    exprs: new_exprs,
                    schema: kept_schema,
                },
                mapping,
            )
        }
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        }
        | L::RollupAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
            ..
        }
        | L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        }
        | L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let mut child_needed = BTreeSet::new();
            for e in group_by.iter().chain(aggr_exprs.iter()) {
                collect_column_indices_into(e, &mut child_needed);
            }
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let new_group_by: Vec<PlanExpr> = group_by
                .iter()
                .map(|e| rewrite_column_indices(e, &child_mapping))
                .collect();
            let new_aggr_exprs: Vec<PlanExpr> = aggr_exprs
                .iter()
                .map(|e| rewrite_column_indices(e, &child_mapping))
                .collect();
            let rebuilt = match plan {
                L::RollupAggregate { grouping_sets, .. } => L::RollupAggregate {
                    input: Box::new(new_input),
                    group_by: new_group_by,
                    grouping_sets: grouping_sets.clone(),
                    aggr_exprs: new_aggr_exprs,
                    schema: schema.clone(),
                },
                L::PartialAggregate { .. } => L::PartialAggregate {
                    input: Box::new(new_input),
                    group_by: new_group_by,
                    aggr_exprs: new_aggr_exprs,
                    schema: schema.clone(),
                },
                L::FinalAggregate { .. } => L::FinalAggregate {
                    input: Box::new(new_input),
                    group_by: new_group_by,
                    aggr_exprs: new_aggr_exprs,
                    schema: schema.clone(),
                },
                _ => L::Aggregate {
                    input: Box::new(new_input),
                    group_by: new_group_by,
                    aggr_exprs: new_aggr_exprs,
                    schema: schema.clone(),
                },
            };
            (rebuilt, identity_map(schema.len()))
        }
        L::Window { input, functions } => {
            let input_width = n_out - functions.len();
            // A window function whose output nobody reads is not computed: it
            // neither filters nor adds rows, so dropping it changes nothing
            // else. With none left, the window itself goes, and so does the
            // Sort the planner put below it for its keys (`plan_windows`):
            // that order only served the window.
            let kept: Vec<usize> = (0..functions.len())
                .filter(|index| needed.contains(&(input_width + index)))
                .collect();
            if kept.is_empty() {
                let input = match input.as_ref() {
                    L::Sort {
                        input: sorted,
                        order_by,
                    } if functions
                        .first()
                        .is_some_and(|f| same_sort_keys(order_by, &window_sort_keys(f))) =>
                    {
                        sorted
                    }
                    other => other,
                };
                return prune_for_columns_with_exchange_fallback(
                    input,
                    &needed.range(..input_width).copied().collect(),
                    exchange_fallback,
                );
            }
            let functions: Vec<_> = kept.iter().map(|&index| functions[index].clone()).collect();
            let mut child_needed = needed.range(..input_width).copied().collect();
            for function in &functions {
                for expr in function
                    .args
                    .iter()
                    .chain(&function.partition_by)
                    .chain(function.order_by.iter().map(|sort| &sort.expr))
                {
                    collect_column_indices_into(expr, &mut child_needed);
                }
            }
            let (new_input, mut mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let mut functions = functions;
            for function in &mut functions {
                for expr in function
                    .args
                    .iter_mut()
                    .chain(&mut function.partition_by)
                    .chain(function.order_by.iter_mut().map(|sort| &mut sort.expr))
                {
                    *expr = rewrite_column_indices(expr, &mapping);
                }
            }
            let new_input_width = new_input.width();
            for (new, &old) in kept.iter().enumerate() {
                mapping.insert(input_width + old, new_input_width + new);
            }
            (
                L::Window {
                    input: Box::new(new_input),
                    functions,
                },
                mapping,
            )
        }
        L::Sort { input, order_by } => {
            let mut child_needed = needed.clone();
            for s in order_by {
                collect_column_indices_into(&s.expr, &mut child_needed);
            }
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, &child_needed, exchange_fallback);
            let new_order_by: Vec<arneb_planner::SortExpr> = order_by
                .iter()
                .map(|s| arneb_planner::SortExpr {
                    expr: rewrite_column_indices(&s.expr, &child_mapping),
                    asc: s.asc,
                    nulls_first: s.nulls_first,
                })
                .collect();
            (
                L::Sort {
                    input: Box::new(new_input),
                    order_by: new_order_by,
                },
                child_mapping,
            )
        }
        L::Limit {
            input,
            limit,
            offset,
        } => {
            let (new_input, child_mapping) =
                prune_for_columns_with_exchange_fallback(input, needed, exchange_fallback);
            (
                L::Limit {
                    input: Box::new(new_input),
                    limit: *limit,
                    offset: *offset,
                },
                child_mapping,
            )
        }
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => {
            // Every join outputs left || right. The join type determines
            // which unmatched rows are kept and padded with NULLs.
            let left_n = left.width();
            let _right_n = right.width();

            // Collect cols used by the join condition. These MUST stay
            // alive in their respective sides regardless of `needed`.
            let mut cond_cols: BTreeSet<usize> = BTreeSet::new();
            if let JoinCondition::On(expr) = condition {
                collect_column_indices_into(expr, &mut cond_cols);
            }

            // Split `needed` and `cond_cols` by side (joined output
            // is `left || right`, so indices < left_n live on the
            // left, indices >= left_n live on the right shifted by
            // -left_n).
            let mut left_needed: BTreeSet<usize> =
                needed.iter().filter(|&&i| i < left_n).copied().collect();
            let mut right_needed: BTreeSet<usize> = needed
                .iter()
                .filter(|&&i| i >= left_n)
                .map(|&i| i - left_n)
                .collect();
            for &c in &cond_cols {
                if c < left_n {
                    left_needed.insert(c);
                } else {
                    right_needed.insert(c - left_n);
                }
            }

            let (new_left, left_mapping) =
                prune_for_columns_with_exchange_fallback(left, &left_needed, exchange_fallback);
            let (new_right, right_mapping) =
                prune_for_columns_with_exchange_fallback(right, &right_needed, exchange_fallback);

            let new_left_n = new_left.width();
            let mut combined: HashMap<usize, usize> = HashMap::new();
            for (&old, &new) in &left_mapping {
                combined.insert(old, new);
            }
            for (&old, &new) in &right_mapping {
                combined.insert(old + left_n, new + new_left_n);
            }

            let new_condition = match condition {
                JoinCondition::On(expr) => {
                    JoinCondition::On(rewrite_column_indices(expr, &combined))
                }
                JoinCondition::None => JoinCondition::None,
            };

            // A1.5 (2026-05-27): preserve cross-fragment DF producers,
            // rewriting `build_index` (right schema) and `probe_index`
            // (left schema) through the per-side mappings. Producers
            // whose columns were entirely pruned away are dropped —
            // the matching consumer scan times out and falls back to
            // the static-filter path (sound).
            let new_dynamic_filter_ids: Vec<arneb_planner::DynamicFilterProducer> =
                dynamic_filter_ids
                    .iter()
                    .filter_map(|p| {
                        let new_build = right_mapping.get(&p.build_index)?;
                        let new_probe = left_mapping.get(&p.probe_index)?;
                        Some(arneb_planner::DynamicFilterProducer {
                            id: p.id,
                            build_index: *new_build,
                            probe_index: *new_probe,
                            column_name: p.column_name.clone(),
                        })
                    })
                    .collect();
            (
                L::Join {
                    left: Box::new(new_left),
                    right: Box::new(new_right),
                    join_type: *join_type,
                    condition: new_condition,
                    dynamic_filter_ids: new_dynamic_filter_ids,
                },
                combined,
            )
        }
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        }
        | L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            // SemiJoin/AntiJoin output schema = left schema. Right side
            // is purely consumed by `right_key` (equi-match) and the
            // residual predicate's right half. Prune right down to those.
            // Without this, lineitem's 16 cols stay in the build side
            // (Q21: 1 GB build vs ~100 MB needed — kills container bench).
            let left_width = left.width();

            // Parent's `needed` indices refer to SemiJoin output ==
            // left schema, so they map straight into left_needed.
            let mut left_needed: BTreeSet<usize> = needed.clone();
            let mut right_needed: BTreeSet<usize> = BTreeSet::new();

            collect_column_indices_into(left_key, &mut left_needed);
            collect_column_indices_into(right_key, &mut right_needed);

            if let Some(res) = residual {
                let mut res_cols: BTreeSet<usize> = BTreeSet::new();
                collect_column_indices_into(res, &mut res_cols);
                for &c in &res_cols {
                    if c < left_width {
                        left_needed.insert(c);
                    } else {
                        right_needed.insert(c - left_width);
                    }
                }
            }

            let (new_left, left_mapping) =
                prune_for_columns_with_exchange_fallback(left, &left_needed, exchange_fallback);
            let (new_right, right_mapping) =
                prune_for_columns_with_exchange_fallback(right, &right_needed, exchange_fallback);

            let new_left_width = new_left.width();
            let new_left_key = rewrite_column_indices(left_key, &left_mapping);
            let new_right_key = rewrite_column_indices(right_key, &right_mapping);

            // Residual uses concat [left || right] indices; old right
            // col `j` lived at `left_width + j` and now lives at
            // `new_left_width + right_mapping[j]`.
            let new_residual = residual.as_ref().map(|res| {
                let mut combined: HashMap<usize, usize> = HashMap::new();
                for (&old, &new) in &left_mapping {
                    combined.insert(old, new);
                }
                for (&old, &new) in &right_mapping {
                    combined.insert(old + left_width, new + new_left_width);
                }
                rewrite_column_indices(res, &combined)
            });

            // Reverse-direction (probe-side) DF producers carry the same
            // `build_index` (right) / `probe_index` (left) layout; remap them
            // the same way. One whose key column was pruned drops out and the
            // build-side scan times out to an unfiltered read.
            let remap_producers = |producers: &[arneb_planner::DynamicFilterProducer]| {
                producers
                    .iter()
                    .filter_map(|p| {
                        let new_build = right_mapping.get(&p.build_index)?;
                        let new_probe = left_mapping.get(&p.probe_index)?;
                        Some(arneb_planner::DynamicFilterProducer {
                            id: p.id,
                            build_index: *new_build,
                            probe_index: *new_probe,
                            column_name: p.column_name.clone(),
                        })
                    })
                    .collect::<Vec<_>>()
            };
            let preserved_probe_side = match plan {
                L::SemiJoin {
                    probe_side_filter_ids,
                    ..
                }
                | L::AntiJoin {
                    probe_side_filter_ids,
                    ..
                } => remap_producers(probe_side_filter_ids),
                _ => Vec::new(),
            };

            let new_plan = if matches!(plan, L::AntiJoin { .. }) {
                L::AntiJoin {
                    left: Box::new(new_left),
                    right: Box::new(new_right),
                    left_key: new_left_key,
                    right_key: new_right_key,
                    residual: new_residual,
                    probe_side_filter_ids: preserved_probe_side,
                }
            } else {
                // A1.5 (2026-05-27): preserve cross-fragment DF
                // producers on SemiJoin too, remapping `build_index`
                // (right) and `probe_index` (left). Producers whose
                // columns were pruned away drop out — soundness
                // fallback at the scan side handles the missing DF.
                let preserved_dfs: Vec<arneb_planner::DynamicFilterProducer> =
                    if let L::SemiJoin {
                        dynamic_filter_ids, ..
                    } = plan
                    {
                        remap_producers(dynamic_filter_ids)
                    } else {
                        Vec::new()
                    };
                L::SemiJoin {
                    left: Box::new(new_left),
                    right: Box::new(new_right),
                    left_key: new_left_key,
                    right_key: new_right_key,
                    residual: new_residual,
                    dynamic_filter_ids: preserved_dfs,
                    probe_side_filter_ids: preserved_probe_side,
                }
            };

            // Output mapping = left_mapping since output schema = left.
            (new_plan, left_mapping)
        }
        L::ExchangeNode { stage_id, schema } => {
            // Cross-exchange column pruning (2026-05-26): the
            // ExchangeNode is a leaf to the parent fragment but the
            // parent often consumes only a small subset of the columns
            // the upstream stage produces. Q09's coord-side Aggregate
            // input arrives as a 49-column batch but only needs 5
            // columns (`n_name` for GROUP BY, `l_extendedprice` /
            // `l_discount` / `l_quantity` / `ps_supplycost` for the SUM
            // expression). Wrap the ExchangeNode in a Projection here
            // so the parent's hash table / sort buffer / etc. see only
            // the needed columns. Saves coord peak memory by ~80%.
            //
            // This does NOT save network transfer or worker-side
            // memory — the upstream stage is independently planned and
            // still emits the full schema. A follow-up pass that
            // pushes the Projection INTO the upstream fragment would
            // give worker-side wins too, but even this parent-side
            // pruning is a strict improvement.
            if needed.len() >= n_out {
                return (plan.clone(), identity_map(n_out));
            }
            let indices: Vec<usize> = if needed.is_empty() {
                vec![*exchange_fallback.get(stage_id).unwrap_or(&0)]
            } else {
                needed.iter().copied().collect()
            };
            let proj_exprs: Vec<PlanExpr> = indices
                .iter()
                .map(|&i| PlanExpr::Column {
                    index: i,
                    name: schema[i].name.clone(),
                    span: None,
                })
                .collect();
            let projected_schema: Vec<ColumnInfo> =
                indices.iter().map(|&i| schema[i].clone()).collect();
            let exchange = L::ExchangeNode {
                stage_id: *stage_id,
                schema: schema.clone(),
            };
            let projection = L::Projection {
                input: Box::new(exchange),
                exprs: proj_exprs,
                schema: projected_schema,
            };
            let mapping: HashMap<usize, usize> = indices
                .iter()
                .enumerate()
                .map(|(new, &old)| (old, new))
                .collect();
            (projection, mapping)
        }
        // Unsupported variants bail out — the plan stays as-is.
        _ => (plan.clone(), identity_map(n_out)),
    }
}

fn identity_map(n: usize) -> HashMap<usize, usize> {
    (0..n).map(|i| (i, i)).collect()
}

/// `count(DISTINCT x), sum(DISTINCT x), max(x) FROM t` without a GROUP BY as
/// `count(x), sum(x), max(x) FROM (SELECT x FROM t GROUP BY x)`, when every
/// aggregate takes the same `x`. One group's set of values cannot be split
/// to spill it; the groups of a GROUP BY can.
fn split_global_distinct(
    input: &LogicalPlan,
    group_by: &[PlanExpr],
    aggr_exprs: &[PlanExpr],
    schema: &[arneb_common::types::ColumnInfo],
) -> Option<LogicalPlan> {
    if !group_by.is_empty() {
        return None;
    }
    let mut key: Option<&PlanExpr> = None;
    let mut has_distinct = false;
    let mut outer = Vec::with_capacity(aggr_exprs.len());
    for aggr in aggr_exprs {
        let PlanExpr::Function {
            name,
            args,
            distinct,
            order_by: None,
            span,
        } = aggr
        else {
            return None;
        };
        let upper = name.to_uppercase();
        let any_multiplicity = matches!(upper.as_str(), "MIN" | "MAX");
        if !any_multiplicity && !(*distinct && matches!(upper.as_str(), "COUNT" | "SUM" | "AVG")) {
            return None;
        }
        has_distinct |= !any_multiplicity;
        let [arg] = args.as_slice() else {
            return None;
        };
        if matches!(arg, PlanExpr::Wildcard) || key.is_some_and(|key| key != arg) {
            return None;
        }
        key = Some(arg);
        outer.push(PlanExpr::Function {
            name: name.clone(),
            args: vec![PlanExpr::Column {
                index: 0,
                name: "distinct_value".to_string(),
                span: None,
            }],
            distinct: false,
            order_by: None,
            span: *span,
        });
    }
    let key = key.filter(|_| has_distinct)?;
    let data_type = arneb_planner::analyzer::plan_expr_type(key, &input.schema())?;
    Some(LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Aggregate {
            input: Box::new(input.clone()),
            group_by: vec![key.clone()],
            aggr_exprs: vec![],
            schema: vec![arneb_common::types::ColumnInfo {
                name: "distinct_value".to_string(),
                data_type,
                nullable: true,
            }],
        }),
        group_by: vec![],
        aggr_exprs: outer,
        schema: schema.to_vec(),
    })
}

/// If `group_by` contains a `Column` reference whose `name` matches an
/// `AssignUniqueId.id_column` somewhere in `input`'s subtree, return
/// that column's index in `group_by`. The match implies the column is
/// monotone non-decreasing within each input partition AND that
/// equal-key rows are contiguous, so `StreamingHashAggregateExec` is
/// sound.
///
/// Walk strategy: descend through plan nodes that preserve row order
/// and don't introduce hashing that could reshuffle the unique
/// column. `AssignUniqueId` is the terminating success case;
/// `Aggregate` / `HashJoinExec` / `Repartition(Hash)` / set-op-style
/// nodes break the property and return `None`.
fn find_unique_key_idx(
    input: &arneb_planner::LogicalPlan,
    group_by: &[arneb_planner::PlanExpr],
) -> Option<usize> {
    let id_col = find_assign_unique_id_column(input)?;
    group_by.iter().position(|e| {
        matches!(
            e,
            arneb_planner::PlanExpr::Column { name, .. } if name == &id_col
        )
    })
}

/// Walk `plan` looking for an `AssignUniqueId` whose `id_column` we
/// can match against a parent aggregate's group_by. Recurse only
/// through nodes that preserve "same-key rows are contiguous"
/// (Projection / Filter / Sort / Limit / Join / LEFT-side joins). On
/// anything that could break the contiguity (Aggregate, Distinct,
/// hash-repartition exchanges), bail out — returning `None` is safe;
/// the caller falls back to the regular `HashAggregateExec` path.
fn find_assign_unique_id_column(plan: &arneb_planner::LogicalPlan) -> Option<String> {
    use arneb_planner::LogicalPlan as L;
    match plan {
        L::AssignUniqueId { id_column, .. } => Some(id_column.clone()),
        L::Projection { input, .. }
        | L::Filter { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. } => find_assign_unique_id_column(input),
        // For Join: the unique-id column on the LEFT propagates
        // through INNER and LEFT joins as long as same-rowid runs are
        // contiguous in the output. arneb's streaming probe
        // (Step ST) preserves left-row order within each output
        // partition, so this holds for INNER and LEFT.
        L::Join {
            left,
            join_type:
                arneb_sql_parser::ast::JoinType::Inner | arneb_sql_parser::ast::JoinType::Left,
            ..
        } => find_assign_unique_id_column(left),
        L::Join { .. } => None,
        // Aggregate, Distinct, set ops, etc. break the run-contiguity
        // property — bail out.
        _ => None,
    }
}

/// Wrap `input` in `CoalescePartitionsExec` if it exposes more than one
/// output partition. Stateful operators (Aggregate, Sort, Join, Limit,
/// etc.) call this on each child so they see a single merged stream;
/// stateless operators (Projection, Filter) skip the wrap and inherit
/// their input's partitioning for downstream parallelism.
///
/// The merge channel's batches are counted on `memory_pool` (the query's
/// pool; see [`crate::channel_memory`]).
fn coalesce_if_multi(
    input: Arc<dyn ExecutionPlan>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Arc<dyn ExecutionPlan> {
    if input.output_partitioning().partition_count() > 1 {
        Arc::new(
            crate::CoalescePartitionsExec::new(input).with_memory_pool(Arc::clone(memory_pool)),
        )
    } else {
        input
    }
}

fn append_join_keys(
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<PlanExpr>,
    output_schema: Vec<arneb_common::types::ColumnInfo>,
) -> Arc<dyn ExecutionPlan> {
    let mut exprs: Vec<PlanExpr> = input
        .schema()
        .iter()
        .enumerate()
        .map(|(index, column)| PlanExpr::Column {
            index,
            name: column.name.clone(),
            span: None,
        })
        .collect();
    exprs.extend(keys);
    Arc::new(ProjectionExec {
        input,
        exprs,
        output_schema,
    })
}

/// One expression equality usable as a join key: the left-side operand, the
/// right-side operand remapped to right-local indices, and the original
/// conjunct (in join-input indices), kept so a key the hash join cannot use
/// can go back into the residual unchanged.
struct ExpressionJoinKey {
    left: PlanExpr,
    right: PlanExpr,
    conjunct: PlanExpr,
}

type ExpressionJoinSplit = (Vec<ExpressionJoinKey>, Option<PlanExpr>);

fn extract_expression_join_keys(
    condition: &arneb_planner::JoinCondition,
    left_width: usize,
) -> Option<ExpressionJoinSplit> {
    fn collect(
        expr: &PlanExpr,
        left_width: usize,
        keys: &mut Vec<ExpressionJoinKey>,
        residuals: &mut Vec<PlanExpr>,
    ) {
        if let PlanExpr::BinaryOp {
            left,
            op: arneb_sql_parser::ast::BinaryOp::And,
            right,
            ..
        } = expr
        {
            collect(left, left_width, keys, residuals);
            collect(right, left_width, keys, residuals);
            return;
        }
        if let PlanExpr::BinaryOp {
            left,
            op: arneb_sql_parser::ast::BinaryOp::Eq,
            right,
            ..
        } = expr
        {
            let mut left_columns = std::collections::BTreeSet::new();
            let mut right_columns = std::collections::BTreeSet::new();
            collect_column_indices_into(left, &mut left_columns);
            collect_column_indices_into(right, &mut right_columns);
            let pair = if !left_columns.is_empty()
                && !right_columns.is_empty()
                && left_columns.iter().all(|&i| i < left_width)
                && right_columns.iter().all(|&i| i >= left_width)
            {
                Some((left.as_ref(), right.as_ref()))
            } else if !left_columns.is_empty()
                && !right_columns.is_empty()
                && right_columns.iter().all(|&i| i < left_width)
                && left_columns.iter().all(|&i| i >= left_width)
            {
                Some((right.as_ref(), left.as_ref()))
            } else {
                None
            };
            if let Some((left, right)) = pair {
                let mapping = right_columns
                    .union(&left_columns)
                    .filter(|&&i| i >= left_width)
                    .map(|&i| (i, i - left_width))
                    .collect();
                keys.push(ExpressionJoinKey {
                    left: left.clone(),
                    right: rewrite_column_indices(right, &mapping),
                    conjunct: expr.clone(),
                });
                return;
            }
        }
        residuals.push(expr.clone());
    }

    let arneb_planner::JoinCondition::On(expr) = condition else {
        return None;
    };
    let mut keys = Vec::new();
    let mut residuals = Vec::new();
    collect(expr, left_width, &mut keys, &mut residuals);
    if keys.is_empty() {
        return None;
    }
    Some((keys, PlanExpr::conjunction(residuals)))
}

/// Target number of partitions for hash-repartitioned joins. Hardware-
/// derived; the value caps both sides' shuffle width so an N-way join
/// uses at most `target` cores per level. Mirrors Trino's
/// `driverInstanceCount`.
fn target_partitions() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8)
}

/// Wrap an `ExecutionPlan` in `RepartitionExec(Hash(...))` keyed by
/// column indices in its schema. Used to feed `HashJoinExec` two
/// co-partitioned inputs so each partition can independently build
/// and probe its own hash table (no shared OnceCell).
fn hash_repartition(
    input: Arc<dyn ExecutionPlan>,
    key_indices: &[usize],
    n: usize,
    inflight_budget: &Arc<InflightBudget>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Arc<dyn ExecutionPlan> {
    let schema = input.schema();
    let exprs: Vec<PlanExpr> = key_indices
        .iter()
        .map(|&i| PlanExpr::Column {
            index: i,
            name: schema[i].name.clone(),
            span: None,
        })
        .collect();
    Arc::new(
        crate::RepartitionExec::new(input, crate::partitioning::Partitioning::Hash(exprs, n))
            .with_inflight_budget(Arc::clone(inflight_budget))
            .with_memory_pool(Arc::clone(memory_pool)),
    )
}

/// Build the `(left, right)` execution-plan inputs to a `HashJoinExec`,
/// optionally inserting hash-repartition shuffles so each partition can
/// build+probe independently (Trino-style parallel hash join).
///
/// Behaviour:
/// - INNER joins with a 2+ partition input on either side get hashed
///   on both sides via `RepartitionExec(Hash([...keys], N))`. Per-
///   partition build kicks in inside `HashJoinExec`. Only when both read a
///   table directly (`leaf_to_leaf`).
/// - INNER joins with both sides already 1-partition: nothing to gain
///   from a shuffle; fall through to single-shared-build path.
/// - LEFT joins keep the prior probe-side-parallel behaviour (multi-
///   partition left, single-partition right).
/// - INNER and LEFT joins whose probe scans a single-partition source get
///   that probe spread round-robin (`spread_single_scan_probe`).
/// - RIGHT/FULL joins coalesce both sides (legacy execute_single path).
fn build_join_inputs(
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    (left_keys, right_keys): (&[usize], &[usize]),
    join_type: arneb_sql_parser::ast::JoinType,
    leaf_to_leaf: bool,
    inflight_budget: &Arc<InflightBudget>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
    use arneb_sql_parser::ast::JoinType as JT;
    match join_type {
        JT::Inner => {
            // Hash-shuffle ONLY at the leaf level. The all-level variant
            // was tried 2026-05-15 and regressed deep multi-join queries
            // (Q05 +175%, Q07 +85%, Q08 +180%) because each upper-level
            // re-shuffle of the cumulative 6M-row intermediate dominated
            // any parallel-build benefit. Leaf-only keeps Q08 at 3.06×
            // vs Trino (was 5×+) without regressing other queries.
            let some_multi = left.output_partitioning().partition_count() > 1
                || right.output_partitioning().partition_count() > 1;
            if leaf_to_leaf && some_multi {
                let n = target_partitions().max(2);
                let left_hashed =
                    hash_repartition(left, left_keys, n, inflight_budget, memory_pool);
                let right_hashed =
                    hash_repartition(right, right_keys, n, inflight_budget, memory_pool);
                (left_hashed, right_hashed)
            } else {
                (
                    spread_single_scan_probe(left, inflight_budget, memory_pool),
                    coalesce_if_multi(right, memory_pool),
                )
            }
        }
        JT::Left => (
            spread_single_scan_probe(left, inflight_budget, memory_pool),
            coalesce_if_multi(right, memory_pool),
        ),
        _ => (
            coalesce_if_multi(left, memory_pool),
            coalesce_if_multi(right, memory_pool),
        ),
    }
}

/// A probe that scans a single-partition source (a CSV or in-memory table,
/// a remote table read as one split) would run the whole join on one
/// stream: `HashJoinExec` takes its single-partition path. Hand its batches
/// round-robin to `target_partitions()` streams instead, so the probe runs
/// on the shared build across the cores (#283). The shuffle is a pure
/// pass-through, so dynamic filters still reach the scan.
fn spread_single_scan_probe(
    left: Arc<dyn ExecutionPlan>,
    inflight_budget: &Arc<InflightBudget>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Arc<dyn ExecutionPlan> {
    let n = target_partitions();
    if n <= 1 || left.output_partitioning().partition_count() != 1 || !left.is_leaf_scan_subtree() {
        return left;
    }
    Arc::new(
        crate::RepartitionExec::new(left, crate::partitioning::Partitioning::RoundRobinBatch(n))
            .with_inflight_budget(Arc::clone(inflight_budget))
            .with_memory_pool(Arc::clone(memory_pool)),
    )
}

/// A leaf for the hash-shuffle choice: a table scan (a joined remote scan,
/// `RemoteJoinScanExec`, is one too: under a lifted filter it already
/// counted as `FilterExec`), or a filter or projection.
fn is_scan_like(plan: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(
        plan.display_name(),
        "ScanExec" | "RemoteJoinScanExec" | "FilterExec" | "ProjectionExec"
    )
}

/// Moves a limit down to the sort it reads through an `OFFSET` or through
/// projections, which `ORDER BY` a column outside the output leaves above the
/// sort: `Limit(Projection(Sort))` becomes `Projection(Limit(Sort))`. With an
/// offset the limit below covers the skipped rows too, and what stays on top
/// only skips them.
///
/// Only projections are crossed: they return one row for each they read.
/// `None` for any other plan, for a limit straight on the sort, and when no
/// rows are asked for: a TopK of zero rows does not read its input, while the
/// coordinator expects this plan to (`LogicalPlan::may_stop_input_early`).
fn limit_sort_below(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Limit {
        input,
        limit: Some(limit),
        offset,
    } = plan
    else {
        return None;
    };
    let rows = limit
        .checked_add(offset.unwrap_or(0))
        .filter(|rows| (1..=MAX_TOPK_ROWS).contains(rows))?;
    let mut projections = Vec::new();
    let mut sort = input.as_ref();
    while let LogicalPlan::Projection {
        input,
        exprs,
        schema,
    } = sort
    {
        projections.push((exprs, schema));
        sort = input;
    }
    if !matches!(sort, LogicalPlan::Sort { .. }) || (projections.is_empty() && offset.is_none()) {
        return None;
    }
    let limited = LogicalPlan::Limit {
        input: Box::new(sort.clone()),
        limit: Some(rows),
        offset: None,
    };
    let input = projections
        .into_iter()
        .rev()
        .fold(limited, |input, (exprs, schema)| LogicalPlan::Projection {
            input: Box::new(input),
            exprs: exprs.clone(),
            schema: schema.clone(),
        });
    Some(match offset {
        None | Some(0) => input,
        Some(_) => LogicalPlan::Limit {
            input: Box::new(input),
            limit: None,
            offset: *offset,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasource::{column_info_to_arrow_schema, InMemoryDataSource};
    use arneb_common::stream::{collect_stream, stream_from_batches, SendableRecordBatchStream};
    use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
    use arneb_planner::{JoinCondition, PlanExpr, SortExpr, WindowFunctionDef};
    use arneb_sql_parser::ast;
    use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    #[test]
    fn pruning_keeps_one_column_over_an_empty_schema_input() {
        // `(SELECT 1 AS x) a CROSS JOIN (SELECT 2 AS y) b` under count(*):
        // dropping either projection would leave a bare `OneRow` with no
        // column, so each side keeps its first expression.
        let one = |name: &str, v: i32| arneb_planner::LogicalPlan::Projection {
            input: Box::new(arneb_planner::LogicalPlan::OneRow),
            exprs: vec![PlanExpr::Literal {
                value: ScalarValue::Int32(v),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: name.to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
        };
        let join = arneb_planner::LogicalPlan::Join {
            left: Box::new(one("x", 1)),
            right: Box::new(one("y", 2)),
            join_type: ast::JoinType::Cross,
            condition: JoinCondition::None,
            dynamic_filter_ids: vec![],
        };
        let (pruned, _) = prune_for_columns(&join, &std::collections::BTreeSet::new());
        let arneb_planner::LogicalPlan::Join { left, right, .. } = &pruned else {
            panic!("expected a join, got {pruned:?}");
        };
        for side in [left, right] {
            assert!(
                matches!(side.as_ref(), arneb_planner::LogicalPlan::Projection { exprs, .. } if exprs.len() == 1),
                "{side:?}"
            );
        }
        assert_eq!(pruned.schema().len(), 2);
    }

    fn test_context() -> (ExecutionContext, Vec<ColumnInfo>) {
        let schema = vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
            ColumnInfo {
                name: "value".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    "alice", "bob", "carol", "dave", "eve",
                ])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
            ],
        )
        .unwrap();

        let source = Arc::new(InMemoryDataSource::new(schema.clone(), vec![batch]));
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("users", source);
        (ctx, schema)
    }

    #[tokio::test]
    async fn a_union_all_reads_only_the_columns_its_parent_uses() {
        let (ctx, schema) = test_context();
        let scan = || LogicalPlan::TableScan {
            table: TableReference::table("users"),
            schema: schema.clone(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        // One branch is a bare scan; the other filters on a column the
        // parent does not read, which must not shift the columns it does.
        let filtered = LogicalPlan::Filter {
            input: Box::new(scan()),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                }),
                op: ast::BinaryOp::Gt,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int32(3),
                    span: None,
                }),
                span: None,
            },
        };
        let plan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::UnionAll {
                inputs: vec![scan(), filtered],
            }),
            exprs: vec![PlanExpr::Column {
                index: 2,
                name: "value".to_string(),
                span: None,
            }],
            schema: vec![schema[2].clone()],
        };

        let needed: std::collections::BTreeSet<usize> = [0].into_iter().collect();
        let (pruned, _) = prune_for_columns(&plan, &needed);
        fn union_of(plan: &LogicalPlan) -> &[LogicalPlan] {
            match plan {
                LogicalPlan::UnionAll { inputs } => inputs,
                LogicalPlan::Projection { input, .. } => union_of(input),
                other => panic!("unexpected plan: {other:?}"),
            }
        }
        for input in union_of(&pruned) {
            let names: Vec<String> = input.schema().iter().map(|c| c.name.clone()).collect();
            assert_eq!(names, ["value"], "{input:?}");
        }

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let mut values = Vec::new();
        for partition in 0..exec.output_partitioning().partition_count() {
            let stream = exec.execute(partition).await.unwrap();
            for batch in collect_stream(stream).await.unwrap() {
                assert_eq!(batch.num_columns(), 1);
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                values.extend(column.iter().map(|v| v.unwrap()));
            }
        }
        values.sort_unstable();
        assert_eq!(values, [100, 200, 300, 400, 400, 500, 500]);
    }

    #[test]
    fn a_global_distinct_is_split_when_every_aggregate_takes_one_value() {
        use arneb_common::types::ColumnInfo;
        let column = |name: &str| ColumnInfo {
            name: name.into(),
            data_type: DataType::Int64,
            nullable: true,
        };
        let input = table_scan("t", vec![column("x"), column("y")]);
        let call = |name: &str, index, distinct| PlanExpr::Function {
            name: name.into(),
            args: vec![PlanExpr::Column {
                index,
                name: String::new(),
                span: None,
            }],
            distinct,
            order_by: None,
            span: None,
        };
        let split = |group_by: &[PlanExpr], aggrs: &[PlanExpr]| {
            let schema: Vec<_> = aggrs.iter().map(|_| column("o")).collect();
            split_global_distinct(&input, group_by, aggrs, &schema)
        };
        let count = call("COUNT", 0, true);
        let Some(LogicalPlan::Aggregate {
            input: inner,
            group_by,
            aggr_exprs,
            ..
        }) = split(&[], &[count.clone(), call("max", 0, false)])
        else {
            panic!("not split");
        };
        assert!(group_by.is_empty());
        assert!(aggr_exprs.iter().all(|e| matches!(
            e,
            PlanExpr::Function {
                distinct: false,
                ..
            }
        )));
        assert!(matches!(
            *inner,
            LogicalPlan::Aggregate { ref group_by, ref aggr_exprs, .. }
                if group_by.len() == 1 && aggr_exprs.is_empty()
        ));

        // Another value, a plain COUNT or SUM, no DISTINCT, a GROUP BY.
        assert!(split(&[], &[count.clone(), call("COUNT", 1, true)]).is_none());
        assert!(split(&[], &[count.clone(), call("SUM", 0, false)]).is_none());
        assert!(split(&[], &[call("MAX", 0, false)]).is_none());
        let key = [PlanExpr::Column {
            index: 1,
            name: String::new(),
            span: None,
        }];
        assert!(split(&key, &[count]).is_none());
    }

    #[tokio::test]
    async fn a_distinct_prunes_below_its_input_and_keeps_whole_rows() {
        let (ctx, schema) = test_context();
        let scan = LogicalPlan::TableScan {
            table: TableReference::table("users"),
            schema: schema.clone(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        // (id > 3, value): five different rows, two different `big` values.
        let rows = LogicalPlan::Projection {
            input: Box::new(scan),
            exprs: vec![
                PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "id".to_string(),
                        span: None,
                    }),
                    op: ast::BinaryOp::Gt,
                    right: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Int32(3),
                        span: None,
                    }),
                    span: None,
                },
                PlanExpr::Column {
                    index: 2,
                    name: "value".to_string(),
                    span: None,
                },
            ],
            schema: vec![
                ColumnInfo {
                    name: "big".to_string(),
                    data_type: DataType::Boolean,
                    nullable: false,
                },
                schema[2].clone(),
            ],
        };
        let plan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(rows),
            }),
            exprs: vec![PlanExpr::Column {
                index: 0,
                name: "big".to_string(),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "big".to_string(),
                data_type: DataType::Boolean,
                nullable: false,
            }],
        };

        let needed: std::collections::BTreeSet<usize> = [0].into_iter().collect();
        let (pruned, _) = prune_for_columns(&plan, &needed);
        fn names(plan: &LogicalPlan) -> Vec<String> {
            plan.schema().iter().map(|c| c.name.clone()).collect()
        }
        // What the scan hands on, and what DISTINCT compares.
        fn scan_output(plan: &LogicalPlan) -> Vec<String> {
            match plan {
                LogicalPlan::Projection { input, .. }
                    if matches!(input.as_ref(), LogicalPlan::TableScan { .. }) =>
                {
                    names(plan)
                }
                LogicalPlan::Projection { input, .. } | LogicalPlan::Distinct { input } => {
                    scan_output(input)
                }
                other => panic!("unexpected plan: {other:?}"),
            }
        }
        fn distinct_input(plan: &LogicalPlan) -> Vec<String> {
            match plan {
                LogicalPlan::Distinct { input } => names(input),
                LogicalPlan::Projection { input, .. } => distinct_input(input),
                other => panic!("unexpected plan: {other:?}"),
            }
        }
        assert_eq!(scan_output(&pruned), ["id", "value"], "{pruned:?}");
        assert_eq!(distinct_input(&pruned), ["big", "value"], "{pruned:?}");

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let mut big = Vec::new();
        for partition in 0..exec.output_partitioning().partition_count() {
            let stream = exec.execute(partition).await.unwrap();
            for batch in collect_stream(stream).await.unwrap() {
                assert_eq!(batch.num_columns(), 1);
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::BooleanArray>()
                    .unwrap();
                big.extend(column.iter().map(|v| v.unwrap()));
            }
        }
        big.sort_unstable();
        assert_eq!(big, [false, false, false, true, true]);
    }

    #[tokio::test]
    async fn plan_table_scan() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::TableScan {
            table: TableReference::table("users"),
            schema,
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 5);
    }

    #[tokio::test]
    async fn window_sum_avg_over_decimal() {
        let schema = vec![
            ColumnInfo {
                name: "d".to_string(),
                data_type: DataType::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                nullable: true,
            },
            ColumnInfo {
                name: "s".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("d", ArrowDataType::Decimal128(10, 2), true),
                Field::new("s", ArrowDataType::Utf8, false),
            ])),
            vec![
                Arc::new(
                    arrow::array::Decimal128Array::from(vec![Some(150), None, Some(300)])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source(
            "t",
            Arc::new(InMemoryDataSource::new(schema.clone(), vec![batch])),
        );
        let func = |name: &str, index: usize| WindowFunctionDef {
            name: name.into(),
            args: vec![PlanExpr::Column {
                index,
                name: schema[index].name.clone(),
                span: None,
            }],
            partition_by: Vec::new(),
            order_by: Vec::new(),
            frame: arneb_sql_parser::ast::WindowFrame::Range,
            ignore_nulls: false,
            distinct: false,
            arg_order: vec![],
            output_name: name.to_lowercase(),
        };
        let plan = LogicalPlan::Window {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("t"),
                schema: schema.clone(),
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            functions: vec![func("SUM", 0), func("AVG", 0), func("COUNT", 1)],
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let batches = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        // Trino types, as in GROUP BY: SUM -> DECIMAL(38, s), AVG -> DECIMAL(p, s).
        let dec_at = |col: usize| {
            let a = batches[0]
                .column(col)
                .as_any()
                .downcast_ref::<arrow::array::Decimal128Array>()
                .unwrap();
            (a.value(0), a.precision(), a.scale())
        };
        assert_eq!(dec_at(2), (450, 38, 2));
        assert_eq!(dec_at(3), (225, 10, 2));
        let count = batches[0]
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 3);
    }

    #[tokio::test]
    async fn cte_self_agg_window_plan_matches_scalar_subquery_boundary() {
        let (ctx, supplier_schema, revenue_schema) = revenue0_context();
        let scalar_plan = resolve_top_filter_scalar_subquery(
            &ctx,
            q15_scalar_revenue_filter_plan(&supplier_schema, &revenue_schema),
        )
        .await;
        let window_plan = q15_window_revenue_filter_plan(&supplier_schema, &revenue_schema);

        let scalar_rows = execute_supplier_revenue_rows(&ctx, &scalar_plan).await;
        let window_rows = execute_supplier_revenue_rows(&ctx, &window_plan).await;

        assert_eq!(scalar_rows, vec![(1, 100.0), (2, 99.995)]);
        assert_eq!(window_rows, scalar_rows);
    }

    fn revenue0_context() -> (ExecutionContext, Vec<ColumnInfo>, Vec<ColumnInfo>) {
        let supplier_schema = vec![
            ColumnInfo {
                name: "s_suppkey".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "s_name".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        let revenue_schema = vec![
            ColumnInfo {
                name: "supplier_no".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "total_revenue".into(),
                data_type: DataType::Float64,
                nullable: false,
            },
        ];

        let supplier_arrow = Arc::new(Schema::new(vec![
            Field::new("s_suppkey", ArrowDataType::Int64, false),
            Field::new("s_name", ArrowDataType::Utf8, false),
        ]));
        let supplier_batch = RecordBatch::try_new(
            supplier_arrow,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["top", "near", "low"])),
            ],
        )
        .unwrap();

        let revenue_arrow = Arc::new(Schema::new(vec![
            Field::new("supplier_no", ArrowDataType::Int64, false),
            Field::new("total_revenue", ArrowDataType::Float64, false),
        ]));
        let revenue_batch = RecordBatch::try_new(
            revenue_arrow,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Float64Array::from(vec![100.0, 99.995, 99.98])),
            ],
        )
        .unwrap();

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source(
            "supplier",
            Arc::new(InMemoryDataSource::new(
                supplier_schema.clone(),
                vec![supplier_batch],
            )),
        );
        ctx.register_data_source(
            "revenue0",
            Arc::new(InMemoryDataSource::new(
                revenue_schema.clone(),
                vec![revenue_batch],
            )),
        );

        (ctx, supplier_schema, revenue_schema)
    }

    fn supplier_scan(schema: &[ColumnInfo]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("supplier"),
            schema: schema.to_vec(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn revenue_scan(schema: &[ColumnInfo]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("revenue0"),
            schema: schema.to_vec(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn q15_join(supplier_schema: &[ColumnInfo], revenue_input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(supplier_scan(supplier_schema)),
            right: Box::new(revenue_input),
            join_type: ast::JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "s_suppkey".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "supplier_no".into(),
                    span: None,
                }),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn q15_scalar_revenue_filter_plan(
        supplier_schema: &[ColumnInfo],
        revenue_schema: &[ColumnInfo],
    ) -> LogicalPlan {
        let scalar_subquery = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(revenue_scan(revenue_schema)),
                group_by: Vec::new(),
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "MAX".into(),
                    args: vec![PlanExpr::Column {
                        index: 1,
                        name: "total_revenue".into(),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                }],
                schema: vec![ColumnInfo {
                    name: "MAX(total_revenue)".into(),
                    data_type: DataType::Float64,
                    nullable: true,
                }],
            }),
            exprs: vec![PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "MAX(total_revenue)".into(),
                    span: None,
                }),
                op: ast::BinaryOp::Minus,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Float64(0.01),
                    span: None,
                }),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "MAX(total_revenue) - 0.01".into(),
                data_type: DataType::Float64,
                nullable: true,
            }],
        };

        project_supplier_revenue(LogicalPlan::Filter {
            input: Box::new(q15_join(supplier_schema, revenue_scan(revenue_schema))),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 3,
                    name: "total_revenue".into(),
                    span: None,
                }),
                op: ast::BinaryOp::GtEq,
                right: Box::new(PlanExpr::ScalarSubquery {
                    subplan: Box::new(scalar_subquery),
                    span: None,
                }),
                span: None,
            },
        })
    }

    fn q15_window_revenue_filter_plan(
        supplier_schema: &[ColumnInfo],
        revenue_schema: &[ColumnInfo],
    ) -> LogicalPlan {
        let windowed_revenue = LogicalPlan::Window {
            input: Box::new(revenue_scan(revenue_schema)),
            functions: vec![WindowFunctionDef {
                name: "MAX".into(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "total_revenue".into(),
                    span: None,
                }],
                partition_by: Vec::new(),
                order_by: Vec::new(),
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "__cte_max".into(),
            }],
        };

        project_supplier_revenue(LogicalPlan::Filter {
            input: Box::new(q15_join(supplier_schema, windowed_revenue)),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 3,
                    name: "total_revenue".into(),
                    span: None,
                }),
                op: ast::BinaryOp::GtEq,
                right: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index: 4,
                        name: "__cte_max".into(),
                        span: None,
                    }),
                    op: ast::BinaryOp::Minus,
                    right: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Float64(0.01),
                        span: None,
                    }),
                    span: None,
                }),
                span: None,
            },
        })
    }

    fn project_supplier_revenue(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Projection {
            input: Box::new(input),
            exprs: vec![
                PlanExpr::Column {
                    index: 0,
                    name: "s_suppkey".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 3,
                    name: "total_revenue".into(),
                    span: None,
                },
            ],
            schema: vec![
                ColumnInfo {
                    name: "s_suppkey".into(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                ColumnInfo {
                    name: "total_revenue".into(),
                    data_type: DataType::Float64,
                    nullable: false,
                },
            ],
        }
    }

    async fn execute_supplier_revenue_rows(
        ctx: &ExecutionContext,
        plan: &LogicalPlan,
    ) -> Vec<(i64, f64)> {
        let exec = ctx.create_physical_plan(plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let suppkeys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let revenues = batch
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((suppkeys.value(row), revenues.value(row)));
            }
        }
        rows.sort_by_key(|(suppkey, _)| *suppkey);
        rows
    }

    async fn resolve_top_filter_scalar_subquery(
        ctx: &ExecutionContext,
        plan: LogicalPlan,
    ) -> LogicalPlan {
        let LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } = plan
        else {
            panic!("expected projection over filter");
        };
        let LogicalPlan::Filter {
            input: filter_input,
            predicate,
        } = *input
        else {
            panic!("expected projection over filter");
        };
        let predicate = ctx.resolve_scalar_subqueries(&predicate).await.unwrap();
        LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Filter {
                input: filter_input,
                predicate,
            }),
            exprs,
            schema,
        }
    }

    #[tokio::test]
    async fn plan_filter() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                }),
                op: ast::BinaryOp::LtEq,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int32(3),
                    span: None,
                }),
                span: None,
            },
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn plan_projection() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            exprs: vec![PlanExpr::Column {
                index: 1,
                name: "name".to_string(),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            }],
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_columns(), 1);
    }

    #[tokio::test]
    async fn test_computing_projection_over_final_aggregate() {
        let schema = vec![
            ColumnInfo {
                name: "a".to_string(),
                data_type: DataType::Float64,
                nullable: false,
            },
            ColumnInfo {
                name: "b".to_string(),
                data_type: DataType::Float64,
                nullable: false,
            },
        ];

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowDataType::Float64, false),
            Field::new("b", ArrowDataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Float64Array::from(vec![10.0, 20.0])),
                Arc::new(Float64Array::from(vec![50.0, 70.0])),
            ],
        )
        .unwrap();

        let source = Arc::new(InMemoryDataSource::new(schema.clone(), vec![batch]));
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("metrics", source);

        let aggregate_schema = vec![
            ColumnInfo {
                name: "sum_a".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            },
            ColumnInfo {
                name: "sum_b".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            },
        ];

        let plan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::FinalAggregate {
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("metrics"),
                    schema,
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: Vec::new(),
                }),
                group_by: vec![],
                aggr_exprs: vec![
                    PlanExpr::Function {
                        order_by: None,
                        name: "SUM".to_string(),
                        args: vec![PlanExpr::Column {
                            index: 0,
                            name: "a".to_string(),
                            span: None,
                        }],
                        distinct: false,
                        span: None,
                    },
                    PlanExpr::Function {
                        order_by: None,
                        name: "SUM".to_string(),
                        args: vec![PlanExpr::Column {
                            index: 1,
                            name: "b".to_string(),
                            span: None,
                        }],
                        distinct: false,
                        span: None,
                    },
                ],
                schema: aggregate_schema,
            }),
            exprs: vec![PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Float64(100.0),
                        span: None,
                    }),
                    op: ast::BinaryOp::Multiply,
                    right: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "sum_a".to_string(),
                        span: None,
                    }),
                    span: None,
                }),
                op: ast::BinaryOp::Divide,
                right: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "sum_b".to_string(),
                    span: None,
                }),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "ratio".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            }],
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let projection = exec.as_any().downcast_ref::<ProjectionExec>().unwrap();
        projection
            .input
            .as_any()
            .downcast_ref::<HashAggregateExec>()
            .unwrap();

        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let ratio = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(ratio.value(0), 25.0);
    }

    /// A source that records the limit hint it was scanned with.
    #[derive(Debug)]
    struct LimitRecordingSource {
        inner: InMemoryDataSource,
        seen: std::sync::Mutex<Vec<Option<usize>>>,
    }

    #[async_trait::async_trait]
    impl DataSource for LimitRecordingSource {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            self.inner.schema()
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            self.seen.lock().unwrap().push(ctx.limit);
            self.inner.scan(ctx, partition).await
        }
    }

    /// A two-partition source that names its scan like a connector does.
    #[derive(Debug)]
    struct NamedScanSource(&'static str);

    #[async_trait::async_trait]
    impl DataSource for NamedScanSource {
        fn scan_name(&self) -> &'static str {
            self.0
        }

        fn schema(&self) -> Vec<ColumnInfo> {
            vec![ColumnInfo {
                name: "k".into(),
                data_type: DataType::Int32,
                nullable: false,
            }]
        }

        fn partition_count(&self) -> usize {
            2
        }

        async fn scan(
            &self,
            _ctx: &ScanContext,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            unreachable!("only planned")
        }
    }

    #[test]
    fn a_remote_join_scan_takes_the_leaf_hash_shuffle() {
        let scan = |name: &'static str| -> Arc<dyn ExecutionPlan> {
            Arc::new(ScanExec {
                source: Arc::new(NamedScanSource(name)),
                _table_name: "t".to_string(),
                scan_context: ScanContext::default(),
                dynamic_filters: Default::default(),
                dynamic_filters_consumed: Vec::new(),
                dynamic_filter_collector: None,
                dynamic_filtering_enabled: false,
                dynamic_filtering_wait_timeout: Duration::from_secs(10),
                scan_task_index: 0,
                scan_task_count: 1,
            })
        };
        let budget = Arc::new(InflightBudget::new(0));
        for name in ["ScanExec", "RemoteJoinScanExec"] {
            let (left, right) = (scan(name), scan("ScanExec"));
            let leaf_to_leaf = is_scan_like(&left) && is_scan_like(&right);
            let (left, right) = build_join_inputs(
                left,
                right,
                (&[0], &[0]),
                ast::JoinType::Inner,
                leaf_to_leaf,
                &budget,
                &(Arc::new(crate::memory_pool::UnboundedMemoryPool::new()) as Arc<dyn MemoryPool>),
            );
            assert_eq!(left.display_name(), "RepartitionExec", "{name}");
            assert_eq!(right.display_name(), "RepartitionExec", "{name}");
        }
    }

    #[tokio::test]
    async fn limit_over_scan_passes_the_limit_hint() {
        let (ctx, schema) = test_context();
        let users = ctx.data_sources.get("users").unwrap().clone();
        let batches = collect_stream(users.scan(&ScanContext::default(), 0).await.unwrap())
            .await
            .unwrap();
        let recording = Arc::new(LimitRecordingSource {
            inner: InMemoryDataSource::new(users.schema(), batches),
            seen: Default::default(),
        });
        let mut ctx = ctx;
        ctx.register_data_source("users", recording.clone());
        let scan = || {
            Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema: schema.clone(),
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            })
        };
        let run = |plan: LogicalPlan| {
            let exec = ctx.create_physical_plan(&plan).unwrap();
            async move {
                collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap()
            }
        };

        let out = run(LogicalPlan::Limit {
            input: scan(),
            limit: Some(2),
            offset: None,
        })
        .await;
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        // With an offset the hint would be wrong, so none is passed.
        let out = run(LogicalPlan::Limit {
            input: scan(),
            limit: Some(2),
            offset: Some(1),
        })
        .await;
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        assert_eq!(*recording.seen.lock().unwrap(), vec![Some(2), None]);
    }

    /// A source that opts into stacked-filter pushdown and records the
    /// filters it was scanned with.
    #[derive(Debug)]
    struct StackedFilterSource {
        inner: InMemoryDataSource,
        opt_in: bool,
        seen: std::sync::Mutex<Vec<usize>>,
    }

    #[async_trait::async_trait]
    impl DataSource for StackedFilterSource {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            self.inner.schema()
        }

        fn pushdown_stacked_filters(&self) -> bool {
            self.opt_in
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            self.seen.lock().unwrap().push(ctx.filters.len());
            self.inner.scan(ctx, partition).await
        }
    }

    #[tokio::test]
    async fn stacked_filters_reach_sources_that_opt_in() {
        for opt_in in [true, false] {
            let (ctx, schema) = test_context();
            let users = ctx.data_sources.get("users").unwrap().clone();
            let batches = collect_stream(users.scan(&ScanContext::default(), 0).await.unwrap())
                .await
                .unwrap();
            let source = Arc::new(StackedFilterSource {
                inner: InMemoryDataSource::new(users.schema(), batches),
                opt_in,
                seen: Default::default(),
            });
            let mut ctx = ctx;
            ctx.register_data_source("users", source.clone());
            let gt = |v| PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                }),
                op: arneb_sql_parser::ast::BinaryOp::Gt,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int32(v),
                    span: None,
                }),
                span: None,
            };
            let plan = LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Filter {
                    input: Box::new(LogicalPlan::TableScan {
                        table: TableReference::table("users"),
                        schema: schema.clone(),
                        alias: None,
                        properties: Default::default(),
                        dynamic_filters_consumed: Vec::new(),
                    }),
                    predicate: gt(1),
                }),
                predicate: gt(2),
            };
            let exec = ctx.create_physical_plan(&plan).unwrap();
            let out = collect_stream(exec.execute(0).await.unwrap())
                .await
                .unwrap();
            let ids: Vec<i32> = out
                .iter()
                .flat_map(|b| {
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert!(ids.iter().all(|&id| id > 2), "{ids:?}");
            let expected = if opt_in { 2 } else { 1 };
            assert_eq!(*source.seen.lock().unwrap(), vec![expected]);
        }
    }

    /// A source that skips files, and records the filters and skip filters
    /// it was scanned with.
    #[derive(Debug)]
    struct SkippingSource {
        inner: InMemoryDataSource,
        seen: std::sync::Mutex<Vec<(Vec<String>, Vec<String>)>>,
    }

    #[async_trait::async_trait]
    impl DataSource for SkippingSource {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            self.inner.schema()
        }

        fn uses_skip_filters(&self) -> bool {
            true
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            // The column's table index and the literal of each comparison.
            let shown = |filters: &[PlanExpr]| -> Vec<String> {
                filters
                    .iter()
                    .map(|f| match f {
                        PlanExpr::BinaryOp { left, right, .. } => match &**left {
                            PlanExpr::Column { index, .. } => format!("#{index} > {right}"),
                            other => panic!("unexpected operand {other:?}"),
                        },
                        other => panic!("unexpected filter {other:?}"),
                    })
                    .collect()
            };
            self.seen
                .lock()
                .unwrap()
                .push((shown(&ctx.filters), shown(&ctx.skip_filters)));
            self.inner.scan(ctx, partition).await
        }
    }

    #[tokio::test]
    async fn skip_filters_hold_every_predicate_in_table_indices() {
        let (ctx, schema) = test_context();
        let users = ctx.data_sources.get("users").unwrap().clone();
        let batches = collect_stream(users.scan(&ScanContext::default(), 0).await.unwrap())
            .await
            .unwrap();
        let source = Arc::new(SkippingSource {
            inner: InMemoryDataSource::new(users.schema(), batches),
            seen: Default::default(),
        });
        let mut ctx = ctx;
        ctx.register_data_source("users", source.clone());
        let column = |index: usize, name: &str| PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        };
        let filter = |input, column, value| LogicalPlan::Filter {
            input: Box::new(input),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(column),
                op: arneb_sql_parser::ast::BinaryOp::Gt,
                right: Box::new(PlanExpr::Literal { value, span: None }),
                span: None,
            },
        };
        let scan = || LogicalPlan::TableScan {
            table: TableReference::table("users"),
            schema: schema.clone(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        // Four of the five users pass: id > 1 AND value > 150.
        let over_projection = |input| LogicalPlan::Projection {
            input: Box::new(input),
            exprs: vec![column(2, "value"), column(0, "id")],
            schema: vec![schema[2].clone(), schema[0].clone()],
        };
        let stacked = filter(
            filter(scan(), column(0, "id"), ScalarValue::Int32(1)),
            column(2, "value"),
            ScalarValue::Int64(150),
        );
        let projected = filter(
            filter(
                over_projection(scan()),
                column(1, "id"),
                ScalarValue::Int32(1),
            ),
            column(0, "value"),
            ScalarValue::Int64(150),
        );
        let aggregated = LogicalPlan::Aggregate {
            input: Box::new(filter(scan(), column(0, "id"), ScalarValue::Int32(1))),
            group_by: vec![column(0, "id")],
            aggr_exprs: vec![],
            schema: vec![schema[0].clone()],
        };
        for plan in [&stacked, &projected, &aggregated] {
            let exec = ctx.create_physical_plan(plan).unwrap();
            let out = collect_stream(exec.execute(0).await.unwrap())
                .await
                .unwrap();
            assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 4);
        }
        let ids = || vec!["#0 > 1".to_string()];
        let both = || vec!["#2 > 150".to_string(), "#0 > 1".to_string()];
        assert_eq!(
            *source.seen.lock().unwrap(),
            // `filters`, which run on rows, are what other sources get.
            vec![(ids(), both()), (vec![], both()), (vec![], ids())]
        );
    }

    /// A source that records the filters it was scanned with.
    #[derive(Debug)]
    struct FilterRecordingSource {
        inner: InMemoryDataSource,
        seen: std::sync::Mutex<Vec<Vec<PlanExpr>>>,
    }

    #[async_trait::async_trait]
    impl DataSource for FilterRecordingSource {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            self.inner.schema()
        }

        fn pushdown_stacked_filters(&self) -> bool {
            true
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            self.seen.lock().unwrap().push(ctx.filters.clone());
            self.inner.scan(ctx, partition).await
        }
    }

    #[tokio::test]
    async fn filters_over_a_pruning_projection_reach_the_source_in_table_indices() {
        let (ctx, schema) = test_context();
        let users = ctx.data_sources.get("users").unwrap().clone();
        let batches = collect_stream(users.scan(&ScanContext::default(), 0).await.unwrap())
            .await
            .unwrap();
        let source = Arc::new(FilterRecordingSource {
            inner: InMemoryDataSource::new(users.schema(), batches),
            seen: Default::default(),
        });
        let mut ctx = ctx;
        ctx.register_data_source("users", source.clone());
        let column = |index: usize, name: &str| PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        };
        // Filter(value > 250) → Projection[value, id] → TableScan(id, name, value)
        let predicate = PlanExpr::BinaryOp {
            left: Box::new(column(0, "value")),
            op: arneb_sql_parser::ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int64(250),
                span: None,
            }),
            span: None,
        };
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::Projection {
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("users"),
                    schema: schema.clone(),
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: Vec::new(),
                }),
                exprs: vec![column(2, "value"), column(0, "id")],
                schema: vec![schema[2].clone(), schema[0].clone()],
            }),
            predicate,
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let out = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        let ids: Vec<i32> = out
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, vec![3, 4, 5]);
        let seen = source.seen.lock().unwrap();
        // The source saw the predicate on table column 2 (`value`).
        let PlanExpr::BinaryOp { left, .. } = &seen[0][0] else {
            panic!("{seen:?}");
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 2, .. }));
    }

    #[tokio::test]
    async fn complete_aggregate_pushdown_requires_exactly_one_partition() {
        struct Options {
            partition_count: usize,
            expected_pushdown: bool,
            expected_average: f64,
        }

        let cases = [
            Options {
                partition_count: 0,
                expected_pushdown: false,
                expected_average: 3.0,
            },
            Options {
                partition_count: 1,
                expected_pushdown: true,
                expected_average: 42.0,
            },
            Options {
                partition_count: 2,
                expected_pushdown: false,
                expected_average: 3.0,
            },
        ];
        let result_schema = vec![ColumnInfo {
            name: "avg_id".into(),
            data_type: DataType::Float64,
            nullable: true,
        }];
        let remote_batch = RecordBatch::try_new(
            column_info_to_arrow_schema(&result_schema),
            vec![Arc::new(Float64Array::from(vec![42.0]))],
        )
        .unwrap();

        for Options {
            partition_count,
            expected_pushdown,
            expected_average,
        } in cases
        {
            let (mut ctx, schema) = test_context();
            let source = Arc::new(AggregateRecordingSource {
                rows: ctx.data_sources["users"].clone(),
                aggregate_partitions: vec![remote_batch.clone(); partition_count],
                requests: Default::default(),
            });
            ctx.register_data_source("users", source.clone());
            let plan = LogicalPlan::Aggregate {
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("users"),
                    schema,
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: vec![],
                }),
                group_by: vec![],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "AVG".into(),
                    args: vec![PlanExpr::Column {
                        index: 0,
                        name: "id".into(),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                }],
                schema: result_schema.clone(),
            };
            let exec = ctx.create_physical_plan(&plan).unwrap();
            assert_eq!(
                exec.display_name() == "RemoteAggregateExec",
                expected_pushdown,
                "{partition_count} partitions"
            );
            let batches = collect_stream(exec.execute(0).await.unwrap())
                .await
                .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            let averages = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(
                averages.iter().collect::<Vec<_>>(),
                vec![Some(expected_average)],
                "{partition_count} partitions"
            );
            assert_eq!(
                *source.requests.lock().unwrap(),
                vec![RecordedAggregateRequest {
                    partial: false,
                    group_by_columns: vec![],
                    aggregate_columns: vec![vec![0]],
                    filter_columns: vec![],
                }]
            );
        }
    }

    #[tokio::test]
    async fn partial_aggregate_pushdown_remaps_columns_and_merges_partitions() {
        let (mut ctx, schema) = test_context();
        let result_schema = vec![
            schema[1].clone(),
            ColumnInfo {
                name: "count_value".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let aggregate_partitions = [2, 3, 5]
            .into_iter()
            .map(|count| {
                RecordBatch::try_new(
                    column_info_to_arrow_schema(&result_schema),
                    vec![
                        Arc::new(StringArray::from(vec!["shared"])),
                        Arc::new(Int64Array::from(vec![count])),
                    ],
                )
                .unwrap()
            })
            .collect();
        let source = Arc::new(AggregateRecordingSource {
            rows: ctx.data_sources["users"].clone(),
            aggregate_partitions,
            requests: Default::default(),
        });
        ctx.register_data_source("users", source.clone());
        let column = |index, name: &str| PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        };
        let gt = |left, value| PlanExpr::BinaryOp {
            left: Box::new(left),
            op: ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal { value, span: None }),
            span: None,
        };
        let plan = LogicalPlan::PartialAggregate {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Projection {
                    input: Box::new(LogicalPlan::Filter {
                        input: Box::new(LogicalPlan::TableScan {
                            table: TableReference::table("users"),
                            schema: schema.clone(),
                            alias: None,
                            properties: Default::default(),
                            dynamic_filters_consumed: vec![],
                        }),
                        predicate: gt(column(0, "id"), ScalarValue::Int32(1)),
                    }),
                    exprs: vec![column(2, "value"), column(0, "id"), column(1, "name")],
                    schema: vec![schema[2].clone(), schema[0].clone(), schema[1].clone()],
                }),
                predicate: gt(column(0, "value"), ScalarValue::Int64(200)),
            }),
            group_by: vec![column(2, "name")],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".into(),
                args: vec![column(0, "value")],
                distinct: false,
                span: None,
            }],
            schema: result_schema,
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        assert_eq!(
            *source.requests.lock().unwrap(),
            vec![RecordedAggregateRequest {
                partial: true,
                group_by_columns: vec![vec![1]],
                aggregate_columns: vec![vec![2]],
                filter_columns: vec![vec![0], vec![2]],
            }]
        );
        assert_eq!(exec.output_partitioning().partition_count(), 1);
        let batches = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let groups = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counts = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(groups.value(0), "shared");
        assert_eq!(counts.values().as_ref(), &[10]);
    }

    #[derive(Debug)]
    struct TopNRecordingSource {
        schema: Vec<ColumnInfo>,
        partitions: Vec<RecordBatch>,
        requests: std::sync::Mutex<Vec<RecordedTopNRequest>>,
    }

    #[derive(Debug, PartialEq)]
    struct RecordedTopNRequest {
        projection: Vec<usize>,
        order_by: Vec<(usize, bool, bool)>,
        filters: Vec<(usize, ScalarValue)>,
        limit: usize,
        partial: bool,
    }

    #[async_trait::async_trait]
    impl DataSource for TopNRecordingSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.schema.clone()
        }

        fn pushdown_topn(&self, request: &crate::TopNPushdown<'_>) -> Option<Arc<dyn DataSource>> {
            let index = |expr: &PlanExpr| match expr {
                PlanExpr::Column { index, .. } => *index,
                _ => panic!("expected column, got {expr:?}"),
            };
            let mut filters: Vec<_> = request
                .filters
                .iter()
                .map(|expr| {
                    let PlanExpr::BinaryOp {
                        left,
                        op: ast::BinaryOp::Gt,
                        right,
                        ..
                    } = expr
                    else {
                        panic!("expected > predicate")
                    };
                    let PlanExpr::Literal { value, .. } = right.as_ref() else {
                        panic!("expected literal")
                    };
                    (index(left), value.clone())
                })
                .collect();
            filters.sort_by_key(|(index, _)| *index);
            self.requests.lock().unwrap().push(RecordedTopNRequest {
                projection: request.projection.to_vec(),
                order_by: request
                    .order_by
                    .iter()
                    .map(|k| (index(&k.expr), k.asc, k.nulls_first))
                    .collect(),
                filters,
                limit: request.limit,
                partial: request.partial,
            });
            Some(Arc::new(PartitionedResultSource {
                schema: request.output_schema.to_vec(),
                partitions: self.partitions.clone(),
            }))
        }

        async fn scan(
            &self,
            _: &ScanContext,
            _: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            panic!("expected a pushed TopN scan")
        }
    }

    #[tokio::test]
    async fn partial_topn_pushdown_remaps_columns_and_merges_candidates() {
        let (ctx, schema) = test_context();
        let mut ctx = ctx.with_scan_task_count(1);
        let projected = vec![schema[2].clone(), schema[0].clone()];
        let partitions =
            [([9, 5], [4, 7]), ([10, 3], [3, 6]), ([9, 2], [1, 2])].map(|(values, ids)| {
                RecordBatch::try_new(
                    column_info_to_arrow_schema(&projected),
                    vec![
                        Arc::new(Int64Array::from(values.to_vec())),
                        Arc::new(Int32Array::from(ids.to_vec())),
                    ],
                )
                .unwrap()
            });
        let source = Arc::new(TopNRecordingSource {
            schema: schema.clone(),
            partitions: partitions.to_vec(),
            requests: Default::default(),
        });
        ctx.register_data_source("users", source.clone());
        let col = |index, name: &str| PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        };
        let gt = |expr, value| PlanExpr::BinaryOp {
            left: Box::new(expr),
            op: ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal { value, span: None }),
            span: None,
        };
        let scan = LogicalPlan::TableScan {
            table: TableReference::table("users"),
            schema,
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let inner = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: gt(col(0, "id"), ScalarValue::Int32(0)),
        };
        let projection = LogicalPlan::Projection {
            input: Box::new(inner),
            exprs: vec![col(2, "value"), col(0, "id")],
            schema: projected,
        };
        let outer = LogicalPlan::Filter {
            input: Box::new(projection),
            predicate: gt(col(0, "value"), ScalarValue::Int64(1)),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(outer),
            order_by: vec![
                arneb_planner::SortExpr {
                    expr: col(0, "value"),
                    asc: false,
                    nulls_first: false,
                },
                arneb_planner::SortExpr {
                    expr: col(1, "id"),
                    asc: true,
                    nulls_first: true,
                },
            ],
        };
        let exec = ctx
            .create_physical_plan(&LogicalPlan::Limit {
                input: Box::new(sort),
                limit: Some(3),
                offset: None,
            })
            .unwrap();
        assert_eq!(
            *source.requests.lock().unwrap(),
            vec![RecordedTopNRequest {
                projection: vec![2, 0],
                order_by: vec![(2, false, false), (0, true, true)],
                filters: vec![(0, ScalarValue::Int32(0)), (2, ScalarValue::Int64(1))],
                limit: 3,
                partial: true,
            }]
        );
        let batches = collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            rows.extend(values.iter().zip(ids.iter()));
        }
        assert_eq!(
            rows,
            [(Some(10), Some(3)), (Some(9), Some(1)), (Some(9), Some(4))]
        );
    }

    #[derive(Debug)]
    struct AggregateRecordingSource {
        rows: Arc<dyn DataSource>,
        aggregate_partitions: Vec<RecordBatch>,
        requests: std::sync::Mutex<Vec<RecordedAggregateRequest>>,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct RecordedAggregateRequest {
        partial: bool,
        group_by_columns: Vec<Vec<usize>>,
        aggregate_columns: Vec<Vec<usize>>,
        filter_columns: Vec<Vec<usize>>,
    }

    #[async_trait::async_trait]
    impl DataSource for AggregateRecordingSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.rows.schema()
        }

        fn pushdown_aggregate(
            &self,
            request: &AggregatePushdown<'_>,
        ) -> Option<Arc<dyn DataSource>> {
            let column_indices = |exprs: &[PlanExpr]| -> Vec<Vec<usize>> {
                exprs
                    .iter()
                    .map(|expr| {
                        let mut indices = std::collections::BTreeSet::new();
                        collect_column_indices_into(expr, &mut indices);
                        indices.into_iter().collect()
                    })
                    .collect()
            };
            let mut filter_columns = column_indices(request.filters);
            filter_columns.sort_unstable();
            self.requests
                .lock()
                .unwrap()
                .push(RecordedAggregateRequest {
                    partial: request.partial,
                    group_by_columns: column_indices(request.group_by),
                    aggregate_columns: column_indices(request.aggregates),
                    filter_columns,
                });
            Some(Arc::new(PartitionedResultSource {
                schema: request.output_schema.to_vec(),
                partitions: self.aggregate_partitions.clone(),
            }))
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            self.rows.scan(ctx, partition).await
        }
    }

    #[derive(Debug)]
    struct PartitionedResultSource {
        schema: Vec<ColumnInfo>,
        partitions: Vec<RecordBatch>,
    }

    #[async_trait::async_trait]
    impl DataSource for PartitionedResultSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.schema.clone()
        }

        fn partition_count(&self) -> usize {
            self.partitions.len()
        }

        async fn scan(
            &self,
            _ctx: &ScanContext,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            let batch = self.partitions[partition].clone();
            Ok(stream_from_batches(batch.schema(), vec![batch]))
        }
    }

    #[tokio::test]
    async fn plan_limit_offset() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            limit: Some(2),
            offset: Some(1),
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 2);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 2);
        assert_eq!(ids.value(1), 3);
    }

    #[tokio::test]
    async fn merge_mode_uses_sort_exec_for_single_partition() {
        let (mut ctx, schema) = test_context();
        ctx.sort_mode = SortMode::Merge;
        let plan = LogicalPlan::Sort {
            input: Box::new(table_scan("users", schema)),
            order_by: vec![SortExpr {
                expr: PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                },
                asc: false,
                nulls_first: false,
            }],
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        assert_eq!(exec.display_name(), "SortExec");
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 5);
        assert_eq!(ids.value(4), 1);
    }

    fn partitioned_sort(second_key: PlanExpr) -> (ExecutionContext, LogicalPlan) {
        let schema = vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: true,
            },
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        let arrow_schema = column_info_to_arrow_schema(&schema);
        let batch = |keys: Vec<Option<i32>>, ids: Vec<i32>| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(keys)),
                    Arc::new(Int32Array::from(ids)),
                ],
            )
            .unwrap()
        };
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source(
            "t",
            Arc::new(PartitionedResultSource {
                schema: schema.clone(),
                partitions: vec![
                    batch(vec![Some(3), None, Some(1)], vec![1, 4, 6]),
                    batch(vec![Some(3), Some(1), None], vec![2, 5, 7]),
                    batch(vec![], vec![]),
                    batch(vec![Some(3), Some(3)], vec![2, 8]),
                ],
            }),
        );
        let order_by = vec![
            SortExpr {
                expr: PlanExpr::Column {
                    index: 0,
                    name: "key".into(),
                    span: None,
                },
                asc: false,
                nulls_first: true,
            },
            SortExpr {
                expr: second_key,
                asc: true,
                nulls_first: false,
            },
        ];
        let logical = LogicalPlan::Sort {
            input: Box::new(table_scan("t", schema)),
            order_by,
        };
        (ctx, logical)
    }

    #[test]
    fn merge_mode_uses_sort_exec_for_non_column_key() {
        let (mut ctx, logical) = partitioned_sort(cast_key(1, "id", DataType::Int64));
        ctx.sort_mode = SortMode::Merge;
        let plan = ctx.create_physical_plan(&logical).unwrap();
        assert_eq!(plan.display_name(), "SortExec");
    }

    #[tokio::test]
    async fn empty_relation_reexecutes_with_the_same_schema() {
        let schema = vec![ColumnInfo {
            name: "label".into(),
            data_type: DataType::Utf8,
            nullable: true,
        }];
        let logical = LogicalPlan::EmptyRelation {
            schema: schema.clone(),
        };
        let plan = ExecutionContext::new()
            .create_physical_plan(&logical)
            .unwrap();

        assert_eq!(plan.display_name(), "EmptyExec");
        assert_eq!(plan.schema(), schema);
        assert!(plan.can_reexecute());

        for _ in 0..2 {
            let stream = plan.execute(0).await.unwrap();

            assert_eq!(stream.schema(), column_info_to_arrow_schema(&schema));
            assert!(collect_stream(stream).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn topk_zero_preserves_schema_without_collecting_input() {
        let (ctx, sort) = partitioned_sort(PlanExpr::Column {
            index: 1,
            name: "id".into(),
            span: None,
        });

        let schema = column_info_to_arrow_schema(&sort.schema());
        let pool = Arc::new(UnboundedMemoryPool::new());
        let ctx = ctx.with_memory_pool(pool.clone());

        let plan = ctx
            .create_physical_plan(&LogicalPlan::Limit {
                input: Box::new(sort),
                limit: Some(0),
                offset: None,
            })
            .unwrap();

        assert_eq!(plan.display_name(), "TopKExec");

        let stream = plan.execute(0).await.unwrap();

        assert_eq!(stream.schema(), schema);
        assert!(collect_stream(stream).await.unwrap().is_empty());
        assert_eq!(pool.reserved_peak(), 0);
    }

    fn column(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    /// An unnested array is read from the table but not carried above its
    /// `ProjectSet`, and columns that nobody reads are not read at all.
    #[test]
    fn pruning_reads_the_arrays_and_drops_them_above_unnest() {
        use arneb_planner::{LogicalPlan as L, SrfKind};
        let info = |name: &str, data_type| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        };
        let list = DataType::List(Box::new(DataType::Int64));
        let scan = L::TableScan {
            table: TableReference::table("t"),
            schema: vec![
                info("wide", DataType::Utf8),
                info("id", DataType::Int64),
                info("a", list),
            ],
            alias: None,
            properties: HashMap::new(),
            dynamic_filters_consumed: Vec::new(),
        };
        let mut schema = scan.schema();
        schema.push(info("x", DataType::Int64));
        let plan = L::ProjectSet {
            input: Box::new(scan),
            srfs: vec![(SrfKind::Unnest, column(2, "a"))],
            schema,
        };
        let names = |plan: &L| -> Vec<String> {
            let schema = plan.schema();
            schema.into_iter().map(|c| c.name).collect()
        };
        let (pruned, mapping) = prune_for_columns(&plan, &[1, 3].into());
        assert_eq!(names(&pruned), ["id", "x"]);
        assert_eq!(mapping, HashMap::from([(1, 0), (3, 1)]));
        let L::Projection { input, .. } = &pruned else {
            panic!("expected a Projection, got {pruned}");
        };
        let L::ProjectSet { input, srfs, .. } = input.as_ref() else {
            panic!("expected a ProjectSet, got {input}");
        };
        assert_eq!(names(input), ["id", "a"]);
        assert_eq!(srfs, &[(SrfKind::Unnest, column(1, "a"))]);

        // Only the number of rows is needed.
        let (pruned, _) = prune_for_columns(&plan, &[].into());
        assert_eq!(names(&pruned).len(), 1);
        let (pruned, mapping) = prune_for_columns(&plan, &(0..4).collect());
        assert_eq!(names(&pruned), ["wide", "id", "a", "x"]);
        assert!(mapping.iter().all(|(old, new)| old == new));
    }

    /// `SELECT <column index> FROM (<input>)`, with `input` as it is.
    fn project(input: LogicalPlan, index: usize) -> LogicalPlan {
        let schema = vec![input.schema()[index].clone()];
        LogicalPlan::Projection {
            exprs: vec![column(index, &schema[0].name)],
            input: Box::new(input),
            schema,
        }
    }

    fn limit(input: LogicalPlan, limit: Option<usize>, offset: Option<usize>) -> LogicalPlan {
        LogicalPlan::Limit {
            input: Box::new(input),
            limit,
            offset,
        }
    }

    #[test]
    fn a_limit_moves_down_to_the_sort_through_projections_and_offset() {
        let (_, sort) = partitioned_sort(column(1, "id"));
        let top = |rows| limit(sort.clone(), Some(rows), None);
        let below = limit_sort_below;

        let one = project(sort.clone(), 1);
        for offset in [None, Some(0)] {
            assert_eq!(
                below(&limit(one.clone(), Some(3), offset)),
                Some(project(top(3), 1))
            );
        }
        assert_eq!(
            below(&limit(project(one.clone(), 0), Some(3), Some(2))),
            Some(limit(project(project(top(5), 1), 0), None, Some(2)))
        );
        assert_eq!(
            below(&limit(sort.clone(), Some(3), Some(2))),
            Some(limit(top(5), None, Some(2)))
        );
        assert_eq!(
            below(&limit(one.clone(), Some(0), Some(2))),
            Some(limit(project(top(2), 1), None, Some(2)))
        );

        // Nothing to move, no rows asked for, too many rows, or a sum that
        // overflows.
        for (rows, offset) in [
            (None, Some(2)),
            (Some(0), None),
            (Some(0), Some(0)),
            (Some(MAX_TOPK_ROWS), Some(1)),
            (Some(usize::MAX), Some(1)),
        ] {
            assert_eq!(below(&limit(one.clone(), rows, offset)), None);
        }
        assert_eq!(below(&top(3)), None);

        // Operators that return more or fewer rows than they read.
        let filter = LogicalPlan::Filter {
            input: Box::new(sort.clone()),
            predicate: PlanExpr::IsNotNull {
                expr: Box::new(column(0, "key")),
                span: None,
            },
        };
        let project_set = LogicalPlan::ProjectSet {
            schema: sort.schema(),
            input: Box::new(sort.clone()),
            srfs: vec![],
        };
        let distinct = LogicalPlan::Distinct {
            input: Box::new(sort.clone()),
        };
        for between in [filter, project_set, distinct, top(4)] {
            assert_eq!(below(&limit(project(between, 1), Some(3), Some(1))), None);
        }
    }

    #[tokio::test]
    async fn a_source_that_takes_topn_gets_the_skipped_rows_too() {
        let schema = vec![
            ColumnInfo {
                name: "k".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        // What the source answers: its best three rows, in order.
        let best = RecordBatch::try_new(
            column_info_to_arrow_schema(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int32Array::from(vec![30, 10, 20])),
            ],
        )
        .unwrap();
        let source = Arc::new(TopNRecordingSource {
            schema: schema.clone(),
            partitions: vec![best],
            requests: Default::default(),
        });
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("t", source.clone());
        let sort = LogicalPlan::Sort {
            input: Box::new(table_scan("t", schema)),
            order_by: vec![SortExpr {
                expr: column(0, "k"),
                asc: true,
                nulls_first: false,
            }],
        };
        let plan = limit(project(sort, 1), Some(2), Some(1));
        let plan = ctx.create_physical_plan(&plan).unwrap();
        assert_eq!(
            *source.requests.lock().unwrap(),
            [RecordedTopNRequest {
                projection: vec![0, 1],
                order_by: vec![(0, true, false)],
                filters: vec![],
                limit: 3,
                partial: false,
            }]
        );
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let ids = batches[0].column(0).as_any().downcast_ref::<Int32Array>();
        assert_eq!(ids.unwrap().values(), &[10, 20]);
    }

    /// The best rows are the last ones of the input and do not fit into the
    /// memory limit, after rows that did fit were dropped already.
    #[tokio::test]
    async fn limited_rows_past_the_memory_limit_are_sorted_on_disk() {
        const ROWS: i32 = 60_000;
        let schema = vec![
            ColumnInfo {
                name: "k".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "s".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        // `k` counts down; the text is long in the second half.
        let text = |k: i32| {
            let width = if k < ROWS / 2 { 200 } else { 8 };
            format!("{k:0width$}")
        };
        let keys: Vec<i32> = (0..ROWS).rev().collect();
        let batches: Vec<RecordBatch> = keys
            .chunks(1000)
            .map(|keys| {
                let texts: Vec<String> = keys.iter().map(|&k| text(k)).collect();
                RecordBatch::try_new(
                    column_info_to_arrow_schema(&schema),
                    vec![
                        Arc::new(Int32Array::from(keys.to_vec())),
                        Arc::new(StringArray::from(texts)),
                    ],
                )
                .unwrap()
            })
            .collect();
        let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(2 << 20));
        let mut ctx = ExecutionContext::new().with_memory_pool(pool.clone());
        ctx.register_data_source(
            "t",
            Arc::new(InMemoryDataSource::new(schema.clone(), batches)),
        );
        let sort = LogicalPlan::Sort {
            input: Box::new(table_scan("t", schema)),
            order_by: vec![SortExpr {
                expr: column(0, "k"),
                asc: true,
                nulls_first: false,
            }],
        };
        let plan = limit(project(sort, 1), Some(9_000), Some(4_000));
        let plan = ctx.create_physical_plan(&plan).unwrap();
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let mut got = Vec::new();
        for batch in &batches {
            let texts = batch.column(0).as_any().downcast_ref::<StringArray>();
            got.extend(texts.unwrap().iter().map(|s| s.unwrap().to_string()));
        }
        let expected: Vec<String> = (4_000..13_000).map(text).collect();
        assert!(got == expected, "{} rows, or wrong ones", got.len());
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn parallel_sort_matches_global_sort_and_preserves_topk() {
        let (ctx, logical) = partitioned_sort(PlanExpr::Column {
            index: 1,
            name: "id".into(),
            span: None,
        });
        let pool = Arc::new(UnboundedMemoryPool::new());
        let mut ctx = ctx.with_memory_pool(pool.clone());
        ctx.sort_mode = SortMode::Sort;
        let baseline = ctx.create_physical_plan(&logical).unwrap();
        assert_eq!(baseline.display_name(), "SortExec");
        let expected = collect_stream(baseline.execute(0).await.unwrap())
            .await
            .unwrap();
        ctx.sort_mode = SortMode::Merge;
        let plan = ctx.create_physical_plan(&logical).unwrap();
        assert_eq!(plan.display_name(), "MergeExec");
        assert_eq!(plan.output_partitioning().partition_count(), 1);
        let actual = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let actual = arrow::compute::concat_batches(&expected[0].schema(), &actual).unwrap();
        assert_eq!(&actual, &expected[0]);
        assert_eq!(pool.reserved(), 0);

        let stream = plan.execute(0).await.unwrap();
        assert!(pool.reserved() > 0);
        drop(stream);
        assert_eq!(pool.reserved(), 0);

        let topk = ctx
            .create_physical_plan(&LogicalPlan::Limit {
                input: Box::new(logical),
                limit: Some(3),
                offset: None,
            })
            .unwrap();
        assert_eq!(topk.display_name(), "TopKExec");
    }

    /// Pool spy: the names of the consumers that reserved, and the bytes
    /// still reserved.
    #[derive(Debug, Default)]
    struct NamesPool {
        names: std::sync::Mutex<std::collections::BTreeSet<String>>,
        used: std::sync::atomic::AtomicUsize,
    }

    impl MemoryPool for NamesPool {
        fn register(&self, _c: &crate::memory_pool::MemoryConsumer) {}
        fn unregister(&self, _c: &crate::memory_pool::MemoryConsumer) {}
        fn try_grow(
            &self,
            c: &crate::memory_pool::MemoryConsumer,
            additional: usize,
        ) -> Result<(), ExecutionError> {
            self.grow(c, additional);
            Ok(())
        }
        fn grow(&self, c: &crate::memory_pool::MemoryConsumer, additional: usize) {
            self.names.lock().unwrap().insert(c.name().to_string());
            self.used
                .fetch_add(additional, std::sync::atomic::Ordering::SeqCst);
        }
        fn shrink(&self, _c: &crate::memory_pool::MemoryConsumer, bytes: usize) {
            self.used
                .fetch_sub(bytes, std::sync::atomic::Ordering::SeqCst);
        }
        fn reserved(&self) -> usize {
            self.used.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn planned_merge_channels_count_on_the_query_pool() {
        let (ctx, logical) = partitioned_sort(PlanExpr::Column {
            index: 1,
            name: "id".into(),
            span: None,
        });
        let spy = Arc::new(NamesPool::default());
        let mut ctx = ctx.with_memory_pool(spy.clone());
        ctx.sort_mode = SortMode::Sort;
        let plan = ctx.create_physical_plan(&logical).unwrap();
        collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        assert!(
            spy.names
                .lock()
                .unwrap()
                .contains("CoalescePartitionsExec.channel"),
            "{:?}",
            spy.names.lock().unwrap()
        );
        assert_eq!(spy.reserved(), 0);
    }

    #[tokio::test]
    async fn parallel_sort_counts_shared_arrow_buffers_once() {
        use crate::operator::COALESCE_TARGET_ROWS;
        use arneb_common::memory_pool::GreedyMemoryPool;
        use arrow::array::{AsArray, StringViewArray};
        use arrow::datatypes::Int32Type;

        let rows_per_partition = 24_000;
        let schema = vec![
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "payload".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("payload", ArrowDataType::Utf8View, false),
        ]));
        let prefix = "x".repeat(300);
        let partitions = (0..2)
            .map(|partition| {
                let ids = (0..rows_per_partition).rev().map(|row| row * 2 + partition);
                RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from_iter_values(ids.clone())),
                        Arc::new(StringViewArray::from_iter_values(
                            ids.map(|id| format!("{prefix}{id}")),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect();
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source(
            "t",
            Arc::new(PartitionedResultSource {
                schema: schema.clone(),
                partitions,
            }),
        );
        let pool = Arc::new(GreedyMemoryPool::new(40 * 1024 * 1024));
        let mut ctx = ctx.with_memory_pool(pool.clone());
        ctx.sort_mode = SortMode::Merge;
        let logical = LogicalPlan::Sort {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("t"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: vec![],
            }),
            order_by: vec![SortExpr {
                expr: PlanExpr::Column {
                    index: 0,
                    name: "id".into(),
                    span: None,
                },
                asc: true,
                nulls_first: false,
            }],
        };
        let plan = ctx.create_physical_plan(&logical).unwrap();
        assert_eq!(plan.display_name(), "MergeExec");
        let stream = plan.execute(0).await.unwrap();
        assert!(pool.reserved() > 0);
        let batches = collect_stream(stream).await.unwrap();
        let mut expected_id = 0;
        for batch in batches {
            assert!(batch.num_rows() <= COALESCE_TARGET_ROWS);
            let ids = batch.column(0).as_primitive::<Int32Type>();
            let payload = batch.column(1).as_string_view();
            for (id, value) in ids.values().iter().zip(payload.iter()) {
                assert_eq!(*id, expected_id);
                assert_eq!(value, Some(format!("{prefix}{id}").as_str()));
                expected_id += 1;
            }
        }
        assert_eq!(expected_id, 2 * rows_per_partition);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn plan_aggregate_count_sum() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            group_by: vec![],
            aggr_exprs: vec![
                PlanExpr::Function {
                    order_by: None,
                    name: "COUNT".to_string(),
                    args: vec![],
                    distinct: false,
                    span: None,
                },
                PlanExpr::Function {
                    order_by: None,
                    name: "SUM".to_string(),
                    args: vec![PlanExpr::Column {
                        index: 2,
                        name: "value".to_string(),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                },
            ],
            schema: vec![
                ColumnInfo {
                    name: "count".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                ColumnInfo {
                    name: "sum_value".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 5);
        let sum = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(sum.value(0), 1500);
    }

    #[tokio::test]
    async fn plan_explain() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Explain {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("users"),
                schema,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            analyze: false,
        };
        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let text = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(text.value(0).contains("TableScan"));
    }

    #[test]
    fn plan_table_not_found() {
        let ctx = ExecutionContext::new();
        let plan = LogicalPlan::TableScan {
            table: TableReference::table("nonexistent"),
            schema: vec![],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let result = ctx.create_physical_plan(&plan);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("not found"));
    }

    #[tokio::test]
    async fn end_to_end_filter_project_limit() {
        let (ctx, schema) = test_context();
        let plan = LogicalPlan::Limit {
            limit: Some(2),
            offset: None,
            input: Box::new(LogicalPlan::Projection {
                exprs: vec![PlanExpr::Column {
                    index: 1,
                    name: "name".to_string(),
                    span: None,
                }],
                schema: vec![ColumnInfo {
                    name: "name".to_string(),
                    data_type: DataType::Utf8,
                    nullable: false,
                }],
                input: Box::new(LogicalPlan::Filter {
                    predicate: PlanExpr::BinaryOp {
                        left: Box::new(PlanExpr::Column {
                            index: 0,
                            name: "id".to_string(),
                            span: None,
                        }),
                        op: ast::BinaryOp::Gt,
                        right: Box::new(PlanExpr::Literal {
                            value: ScalarValue::Int32(2),
                            span: None,
                        }),
                        span: None,
                    },
                    input: Box::new(LogicalPlan::TableScan {
                        table: TableReference::table("users"),
                        schema,
                        alias: None,
                        properties: Default::default(),
                        dynamic_filters_consumed: Vec::new(),
                    }),
                }),
            }),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 2);
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "carol");
        assert_eq!(names.value(1), "dave");
    }

    #[tokio::test]
    async fn end_to_end_having_filter_after_aggregate() {
        // Build data with duplicate names to test GROUP BY + HAVING
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("name", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec![
                    "alice", "alice", "bob", "carol", "carol", "carol",
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            ],
        )
        .unwrap();
        let schema = vec![
            ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
            ColumnInfo {
                name: "value".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let source = Arc::new(InMemoryDataSource::new(schema.clone(), vec![batch]));
        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("t", source);

        // GROUP BY name, COUNT(*) → HAVING COUNT(*) > 1
        let agg_schema = vec![
            ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
            ColumnInfo {
                name: "cnt".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 1,
                    name: "cnt".to_string(),
                    span: None,
                }),
                op: ast::BinaryOp::Gt,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int64(1),
                    span: None,
                }),
                span: None,
            },
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("t"),
                    schema,
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: Vec::new(),
                }),
                group_by: vec![PlanExpr::Column {
                    index: 0,
                    name: "name".to_string(),
                    span: None,
                }],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "COUNT".to_string(),
                    args: vec![],
                    distinct: false,
                    span: None,
                }],
                schema: agg_schema,
            }),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        // alice (2) and carol (3) have count > 1; bob (1) filtered out
        assert_eq!(total_rows, 2);
    }

    fn join_equivalence_sources() -> (
        ExecutionContext,
        Vec<ColumnInfo>,
        Vec<ColumnInfo>,
        Vec<ColumnInfo>,
    ) {
        let left_info = vec![
            ColumnInfo {
                name: "l_id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "l_val".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        let right_info = vec![
            ColumnInfo {
                name: "r_id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "r_val".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        let left_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("l_id", ArrowDataType::Int32, false),
                Field::new("l_val", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let right_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("r_id", ArrowDataType::Int32, false),
                Field::new("r_val", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![2, 1, 3, 2])),
                Arc::new(Int32Array::from(vec![200, 100, 300, 201])),
            ],
        )
        .unwrap();
        let mut output_schema = left_info.clone();
        output_schema.extend(right_info.clone());

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source(
            "left_t",
            Arc::new(InMemoryDataSource::new(left_info.clone(), vec![left_batch])),
        );
        ctx.register_data_source(
            "right_t",
            Arc::new(InMemoryDataSource::new(
                right_info.clone(),
                vec![right_batch],
            )),
        );
        (ctx, left_info, right_info, output_schema)
    }

    fn table_scan(name: &str, schema: Vec<ColumnInfo>) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema,
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn inner_join_condition(left_idx: usize, right_idx: usize) -> arneb_planner::JoinCondition {
        arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: left_idx,
                name: "left_key".into(),
                span: None,
            }),
            op: ast::BinaryOp::Eq,
            right: Box::new(PlanExpr::Column {
                index: right_idx,
                name: "right_key".into(),
                span: None,
            }),
            span: None,
        })
    }

    async fn collect_i32_rows(
        ctx: &ExecutionContext,
        plan: &LogicalPlan,
    ) -> (Vec<ColumnInfo>, Vec<[i32; 4]>) {
        let exec = ctx.create_physical_plan(plan).unwrap();
        let schema = exec.schema();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let c0 = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let c1 = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let c2 = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let c3 = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push([c0.value(row), c1.value(row), c2.value(row), c3.value(row)]);
            }
        }
        rows.sort();
        (schema, rows)
    }

    #[tokio::test]
    async fn swapped_inner_join_projection_matches_unswapped_rows_and_columns() {
        let (ctx, left_info, right_info, output_schema) = join_equivalence_sources();
        let unswapped = LogicalPlan::Join {
            left: Box::new(table_scan("left_t", left_info.clone())),
            right: Box::new(table_scan("right_t", right_info.clone())),
            join_type: ast::JoinType::Inner,
            condition: inner_join_condition(0, 2),
            dynamic_filter_ids: Vec::new(),
        };
        let swapped_join = LogicalPlan::Join {
            left: Box::new(table_scan("right_t", right_info)),
            right: Box::new(table_scan("left_t", left_info)),
            join_type: ast::JoinType::Inner,
            condition: inner_join_condition(2, 0),
            dynamic_filter_ids: Vec::new(),
        };
        let swapped_restored = LogicalPlan::Projection {
            input: Box::new(swapped_join),
            exprs: vec![
                PlanExpr::Column {
                    index: 2,
                    name: "l_id".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 3,
                    name: "l_val".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 0,
                    name: "r_id".into(),
                    span: None,
                },
                PlanExpr::Column {
                    index: 1,
                    name: "r_val".into(),
                    span: None,
                },
            ],
            schema: output_schema.clone(),
        };

        let (unswapped_schema, unswapped_rows) = collect_i32_rows(&ctx, &unswapped).await;
        let (swapped_schema, swapped_rows) = collect_i32_rows(&ctx, &swapped_restored).await;

        assert_eq!(unswapped_schema, output_schema);
        assert_eq!(swapped_schema, output_schema);
        assert_eq!(swapped_rows, unswapped_rows);
        assert_eq!(
            swapped_rows,
            vec![[1, 10, 1, 100], [2, 20, 2, 200], [2, 20, 2, 201]]
        );
    }

    /// A probe that scans one partition is spread round-robin, so the join
    /// takes its parallel probe path instead of running on one stream
    /// (#283). Rows are unchanged, for INNER and for LEFT joins, including
    /// a LEFT join whose build is empty: that path must reuse the probe
    /// stream it opened, since a read-once shuffle cannot be executed twice.
    #[tokio::test]
    async fn single_partition_scan_probe_is_spread_across_partitions() {
        let n = target_partitions();
        let (mut ctx, left_info, right_info, _) = join_equivalence_sources();
        ctx.register_data_source(
            "empty_t",
            Arc::new(InMemoryDataSource::new(right_info.clone(), Vec::new())),
        );
        let join = |join_type, right: &str| LogicalPlan::Join {
            left: Box::new(table_scan("left_t", left_info.clone())),
            right: Box::new(table_scan(right, right_info.clone())),
            join_type,
            condition: inner_join_condition(0, 2),
            dynamic_filter_ids: Vec::new(),
        };
        let cases = [
            (
                ast::JoinType::Inner,
                "right_t",
                vec![[1, 10, 1, 100], [2, 20, 2, 200], [2, 20, 2, 201]],
            ),
            (
                ast::JoinType::Left,
                "right_t",
                vec![[1, 10, 1, 100], [2, 20, 2, 200], [2, 20, 2, 201]],
            ),
        ];
        for (join_type, right, expected) in cases {
            let plan = join(join_type, right);
            let exec = ctx.create_physical_plan(&plan).unwrap();
            let hash_join = exec
                .as_any()
                .downcast_ref::<HashJoinExec>()
                .expect("an equi-join plans as a hash join");
            if n > 1 {
                assert_eq!(hash_join.left.display_name(), "RepartitionExec");
                assert_eq!(hash_join.left.output_partitioning().partition_count(), n);
            }
            let mut rows = Vec::new();
            for partition in 0..exec.output_partitioning().partition_count() {
                let batches = collect_stream(exec.execute(partition).await.unwrap())
                    .await
                    .unwrap();
                for batch in batches {
                    let col = |i: usize| {
                        batch
                            .column(i)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .clone()
                    };
                    let (c0, c1, c2, c3) = (col(0), col(1), col(2), col(3));
                    for row in 0..batch.num_rows() {
                        rows.push([c0.value(row), c1.value(row), c2.value(row), c3.value(row)]);
                    }
                }
            }
            rows.sort();
            assert_eq!(rows, expected, "{join_type:?}");
        }

        // LEFT join, empty build: every probe row, padded with NULLs.
        let exec = ctx
            .create_physical_plan(&join(ast::JoinType::Left, "empty_t"))
            .unwrap();
        let mut left_rows = Vec::new();
        for partition in 0..exec.output_partitioning().partition_count() {
            let batches = collect_stream(exec.execute(partition).await.unwrap())
                .await
                .unwrap();
            for batch in batches {
                assert_eq!(batch.column(2).null_count(), batch.num_rows());
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                left_rows.extend(ids.values().iter().copied());
            }
        }
        left_rows.sort();
        assert_eq!(left_rows, vec![1, 2]);
    }

    /// Which rows a join keeps does not depend on the columns it carries, so
    /// RIGHT and FULL joins read as little as INNER and LEFT joins do.
    #[tokio::test]
    async fn every_join_type_reads_only_the_columns_used() {
        use arrow::array::Array as _;

        let (ctx, left_info, right_info, _) = join_equivalence_sources();
        // `l_id > 1` is false for one matching pair, so both sides have rows
        // without a match.
        let over_one = PlanExpr::BinaryOp {
            left: Box::new(column_ref(0, "l_id")),
            op: ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }),
            span: None,
        };
        let JoinCondition::On(keys_equal) = inner_join_condition(0, 2) else {
            unreachable!()
        };
        let condition = PlanExpr::BinaryOp {
            left: Box::new(keys_equal),
            op: ast::BinaryOp::And,
            right: Box::new(over_one),
            span: None,
        };
        let matched = [[Some(2), Some(200)], [Some(2), Some(201)]];
        let left_only = [[Some(1), None]];
        let right_only = [[None, Some(100)], [None, Some(300)]];
        for (join_type, unmatched) in [
            (ast::JoinType::Inner, vec![]),
            (ast::JoinType::Left, left_only.to_vec()),
            (ast::JoinType::Right, right_only.to_vec()),
            (
                ast::JoinType::Full,
                [&left_only[..], &right_only[..]].concat(),
            ),
        ] {
            let plan = LogicalPlan::Join {
                left: Box::new(table_scan("left_t", left_info.clone())),
                right: Box::new(table_scan("right_t", right_info.clone())),
                join_type,
                condition: JoinCondition::On(condition.clone()),
                dynamic_filter_ids: Vec::new(),
            };
            // `l_val` is not used at all: the join reads three of the four.
            let (pruned, mapping) = prune_for_columns(&plan, &[0, 3].into());
            let names: Vec<String> = pruned.schema().into_iter().map(|c| c.name).collect();
            assert_eq!(names, ["l_id", "r_id", "r_val"], "{join_type:?}");
            assert_eq!((mapping[&0], mapping[&3]), (0, 2), "{join_type:?}");

            let project = LogicalPlan::Projection {
                input: Box::new(plan),
                exprs: vec![column_ref(0, "l_id"), column_ref(3, "r_val")],
                schema: vec![left_info[0].clone(), right_info[1].clone()]
                    .into_iter()
                    .map(|c| ColumnInfo {
                        nullable: true,
                        ..c
                    })
                    .collect(),
            };
            let exec = ctx.create_physical_plan(&project).unwrap();
            let mut rows = Vec::new();
            for partition in 0..exec.output_partitioning().partition_count() {
                let stream = exec.execute(partition).await.unwrap();
                for batch in collect_stream(stream).await.unwrap() {
                    let value = |column: usize, row: usize| {
                        let ints = batch.column(column).as_any();
                        let ints = ints.downcast_ref::<Int32Array>().unwrap();
                        ints.is_valid(row).then(|| ints.value(row))
                    };
                    rows.extend((0..batch.num_rows()).map(|row| [value(0, row), value(1, row)]));
                }
            }
            rows.sort();
            let mut expected = [&matched[..], &unmatched[..]].concat();
            expected.sort();
            assert_eq!(rows, expected, "{join_type:?}");
        }
    }

    fn column_ref(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    /// `CAST(column AS data_type)`, a non-column join key operand.
    fn cast_key(index: usize, name: &str, data_type: DataType) -> PlanExpr {
        PlanExpr::Cast {
            expr: Box::new(PlanExpr::Column {
                index,
                name: name.into(),
                span: None,
            }),
            data_type,
            span: None,
        }
    }

    fn cast_keys_equal(data_type: DataType) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(cast_key(0, "l_id", data_type.clone())),
            op: ast::BinaryOp::Eq,
            right: Box::new(cast_key(2, "r_id", data_type)),
            span: None,
        }
    }

    /// The hash join under `plan`, if expression keys made it one
    /// (`ProjectionExec` over `HashJoinExec`).
    fn expression_hash_join(plan: &Arc<dyn ExecutionPlan>) -> Option<&HashJoinExec> {
        plan.as_any()
            .downcast_ref::<ProjectionExec>()?
            .input
            .as_any()
            .downcast_ref::<HashJoinExec>()
    }

    #[tokio::test]
    async fn expression_join_keys_hash_only_on_supported_key_types() {
        let (ctx, left_info, right_info, output_schema) = join_equivalence_sources();
        let join = |condition: PlanExpr| LogicalPlan::Join {
            left: Box::new(table_scan("left_t", left_info.clone())),
            right: Box::new(table_scan("right_t", right_info.clone())),
            join_type: ast::JoinType::Inner,
            condition: arneb_planner::JoinCondition::On(condition),
            dynamic_filter_ids: Vec::new(),
        };
        let expected = vec![[1, 10, 1, 100], [2, 20, 2, 200], [2, 20, 2, 201]];

        // BIGINT keys hash.
        let supported = join(cast_keys_equal(DataType::Int64));
        let exec = ctx.create_physical_plan(&supported).unwrap();
        let hash_join = expression_hash_join(&exec).expect("BIGINT keys should hash-join");
        assert!(hash_join.residual.is_none());
        assert_eq!(
            collect_i32_rows(&ctx, &supported).await,
            (output_schema.clone(), expected.clone())
        );

        // TIMESTAMP keys hash too (they used to fall back to a nested loop),
        // alone and next to a BIGINT key.
        let timestamp = DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let both = join(PlanExpr::BinaryOp {
            left: Box::new(cast_keys_equal(DataType::Int64)),
            op: ast::BinaryOp::And,
            right: Box::new(cast_keys_equal(timestamp.clone())),
            span: None,
        });
        for plan in [join(cast_keys_equal(timestamp)), both] {
            let exec = ctx.create_physical_plan(&plan).unwrap();
            let hash_join = expression_hash_join(&exec).expect("TIMESTAMP keys should hash-join");
            assert!(hash_join.residual.is_none());
            assert_eq!(
                collect_i32_rows(&ctx, &plan).await,
                (output_schema.clone(), expected.clone())
            );
        }
    }

    /// An in-memory table that notes the filters of each scan.
    #[derive(Debug)]
    struct RecordingSource {
        inner: InMemoryDataSource,
        filters: Arc<std::sync::Mutex<Vec<PlanExpr>>>,
    }

    #[async_trait::async_trait]
    impl crate::DataSource for RecordingSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.inner.schema()
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            self.filters.lock().unwrap().extend(ctx.filters.clone());
            self.inner.scan(ctx, partition).await
        }
    }

    /// A join on another stage's rows is not partitioned once more when its
    /// keys are cast, however many tasks that stage has: a partitioned join
    /// sends no filter.
    #[test]
    fn a_join_on_an_exchange_with_cast_keys_keeps_one_build() {
        let schema = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        let source = InMemoryDataSource::from_batch(
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "id",
                    ArrowDataType::Int32,
                    true,
                )])),
                vec![Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap(),
        )
        .unwrap();
        for tasks in [1, 2] {
            let mut ctx = ExecutionContext::new();
            ctx.register_data_source("probe", Arc::new(source.clone()));
            let results = (0..tasks)
                .map(|i| ("http://127.0.0.1:1".to_string(), format!("1.{i}"), 0))
                .collect();
            let plan = LogicalPlan::Join {
                left: Box::new(table_scan("probe", schema.clone())),
                right: Box::new(LogicalPlan::ExchangeNode {
                    stage_id: arneb_common::identifiers::StageId(1),
                    schema: schema.clone(),
                }),
                join_type: ast::JoinType::Inner,
                condition: arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
                    left: Box::new(cast_key(0, "id", DataType::Int64)),
                    op: ast::BinaryOp::Eq,
                    right: Box::new(cast_key(1, "id", DataType::Int64)),
                    span: None,
                }),
                dynamic_filter_ids: Vec::new(),
            };
            let exec = ctx
                .with_stage_results(HashMap::from([(1, results)]))
                .create_physical_plan(&plan)
                .unwrap();
            let join = expression_hash_join(&exec).unwrap();
            assert_ne!(join.right.display_name(), "RepartitionExec", "{tasks}");
        }
    }

    /// The keys of a join reach the other side's scan in the type of the
    /// column they filter, also when the two sides differ in type.
    #[tokio::test]
    async fn join_keys_of_another_numeric_type_filter_the_probe_scan() {
        let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
        // Hundredths; only whole numbers go into a BIGINT column.
        let table = |name: &str, hundredths: Vec<i128>, data_type: &DataType| {
            let keys: arrow::array::ArrayRef = Arc::new(
                arrow::array::Decimal128Array::from(hundredths)
                    .with_precision_and_scale(20, 2)
                    .unwrap(),
            );
            let arrow_type = ArrowDataType::from(data_type.clone());
            let keys = arrow::compute::cast(&keys, &arrow_type).unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new(name, arrow_type, true)]));
            InMemoryDataSource::from_batch(RecordBatch::try_new(schema, vec![keys]).unwrap())
                .unwrap()
        };
        let long = DataType::Int64;
        // (probe type, build type, type compared in, the keys the scan gets)
        let cases = [
            (
                decimal(12, 2),
                decimal(12, 2),
                None,
                Some(vec![300, 450, 900]),
            ),
            (
                decimal(12, 2),
                decimal(10, 4),
                Some(decimal(14, 4)),
                Some(vec![300, 450, 900]),
            ),
            (
                decimal(10, 1),
                decimal(12, 2),
                Some(decimal(12, 2)),
                Some(vec![30, 45, 90]),
            ),
            (
                long.clone(),
                decimal(12, 2),
                Some(decimal(21, 2)),
                Some(vec![3, 9]),
            ),
            (
                decimal(12, 2),
                DataType::Int32,
                Some(decimal(12, 2)),
                Some(vec![300, 400, 900]),
            ),
            (
                DataType::Int32,
                long.clone(),
                Some(long.clone()),
                Some(vec![3, 4, 9]),
            ),
            // The cast could overflow, or is not exact.
            (decimal(38, 2), decimal(20, 4), Some(decimal(38, 4)), None),
            (
                decimal(12, 2),
                DataType::Float64,
                Some(DataType::Float64),
                None,
            ),
        ];
        for (probe_type, build_type, compared_in, expected) in cases {
            let what = format!("{probe_type} = {build_type}");
            let build = match build_type {
                DataType::Int32 | DataType::Int64 => vec![300, 900, 400],
                _ => vec![300, 900, 450],
            };
            let probe = table("p", vec![100, 300, 700, 900, 900], &probe_type);
            let build = table("b", build, &build_type);
            let (probe_info, build_info) = (
                crate::DataSource::schema(&probe),
                crate::DataSource::schema(&build),
            );
            let filters = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut ctx = ExecutionContext::new();
            ctx.register_data_source(
                "probe",
                Arc::new(RecordingSource {
                    inner: probe,
                    filters: filters.clone(),
                }),
            );
            ctx.register_data_source("build", Arc::new(build));
            let key = |index, name: &str| match &compared_in {
                Some(data_type) => cast_key(index, name, data_type.clone()),
                None => PlanExpr::Column {
                    index,
                    name: name.into(),
                    span: None,
                },
            };
            let left = Box::new(table_scan("probe", probe_info));
            let right = Box::new(table_scan("build", build_info));
            let join = LogicalPlan::Join {
                left: left.clone(),
                right: right.clone(),
                join_type: ast::JoinType::Inner,
                condition: arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
                    left: Box::new(key(0, "p")),
                    op: ast::BinaryOp::Eq,
                    right: Box::new(key(1, "b")),
                    span: None,
                }),
                dynamic_filter_ids: Vec::new(),
            };
            let semi_join = LogicalPlan::SemiJoin {
                left,
                right,
                left_key: key(0, "p"),
                right_key: key(0, "b"),
                residual: None,
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids: Vec::new(),
            };
            for plan in [join, semi_join] {
                filters.lock().unwrap().clear();
                let exec = ctx.create_physical_plan(&plan).unwrap();
                let batches = collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap();
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(rows, 3, "{what}");
                // A hash join's spillable build adds the same keys twice.
                let got = match filters.lock().unwrap().as_slice() {
                    [] => None,
                    [PlanExpr::InList { expr, list, .. }, ..] => {
                        assert!(
                            matches!(**expr, PlanExpr::Column { index: 0, .. }),
                            "{what}"
                        );
                        let mut keys: Vec<i128> = list
                            .iter()
                            .map(|item| match item {
                                PlanExpr::Literal { value, .. } => {
                                    assert_eq!(value.data_type(), probe_type, "{what}");
                                    match value {
                                        ScalarValue::Int32(v) => i128::from(*v),
                                        ScalarValue::Int64(v) => i128::from(*v),
                                        ScalarValue::Decimal128 { value, .. } => *value,
                                        other => panic!("{what}: {other}"),
                                    }
                                }
                                other => panic!("{what}: {other:?}"),
                            })
                            .collect();
                        keys.sort_unstable();
                        Some(keys)
                    }
                    other => panic!("{what}: {other:?}"),
                };
                assert_eq!(got, expected, "{what}");
            }
        }
    }

    // ---------------------------------------------------------------
    // Semi-join / Anti-join / Scalar subquery tests
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn end_to_end_semi_join() {
        // Left: orders with customer_ids [1, 2, 3, 4]
        // Right: customers with ids [2, 4]
        // SemiJoin should return orders for customers 2 and 4
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("order_id", ArrowDataType::Int64, false),
            Field::new("customer_id", ArrowDataType::Int64, false),
        ]));
        let left_batch = RecordBatch::try_new(
            left_schema,
            vec![
                Arc::new(Int64Array::from(vec![100, 200, 300, 400])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap();
        let left_info = vec![
            ColumnInfo {
                name: "order_id".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "customer_id".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];

        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let right_batch =
            RecordBatch::try_new(right_schema, vec![Arc::new(Int64Array::from(vec![2, 4]))])
                .unwrap();
        let right_info = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];

        let left_src = Arc::new(InMemoryDataSource::new(left_info.clone(), vec![left_batch]));
        let right_src = Arc::new(InMemoryDataSource::new(
            right_info.clone(),
            vec![right_batch],
        ));

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("orders", left_src);
        ctx.register_data_source("customers", right_src);

        let plan = LogicalPlan::SemiJoin {
            left: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("orders"),
                schema: left_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            right: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("customers"),
                schema: right_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            left_key: PlanExpr::Column {
                index: 1,
                name: "customer_id".into(),
                span: None,
            },
            right_key: PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            },
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn end_to_end_anti_join() {
        let left_schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let left_batch = RecordBatch::try_new(
            left_schema,
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))],
        )
        .unwrap();
        let left_info = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];

        let right_schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let right_batch =
            RecordBatch::try_new(right_schema, vec![Arc::new(Int64Array::from(vec![2, 4]))])
                .unwrap();
        let right_info = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];

        let left_src = Arc::new(InMemoryDataSource::new(left_info.clone(), vec![left_batch]));
        let right_src = Arc::new(InMemoryDataSource::new(
            right_info.clone(),
            vec![right_batch],
        ));

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("left_t", left_src);
        ctx.register_data_source("right_t", right_src);

        // AntiJoin: returns rows from left NOT in right
        let plan = LogicalPlan::AntiJoin {
            left: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("left_t"),
                schema: left_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            right: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("right_t"),
                schema: right_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            left_key: PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            },
            right_key: PlanExpr::Column {
                index: 0,
                name: "id".into(),
                span: None,
            },
            residual: None,
            probe_side_filter_ids: Vec::new(),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        // 1, 3, 5 NOT IN [2, 4]
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn end_to_end_scalar_subquery() {
        let schema_info = vec![ColumnInfo {
            name: "val".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "val",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Int64Array::from(vec![42]))]).unwrap();
        let src = Arc::new(InMemoryDataSource::new(schema_info.clone(), vec![batch]));

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("t", src);

        let plan = LogicalPlan::ScalarSubquery {
            subplan: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("t"),
                schema: schema_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(arr.value(0), 42);
    }

    #[tokio::test]
    async fn scalar_subquery_zero_rows_returns_null() {
        let schema_info = vec![ColumnInfo {
            name: "val".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let src = Arc::new(InMemoryDataSource::new(schema_info.clone(), vec![]));

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("empty", src);

        let plan = LogicalPlan::ScalarSubquery {
            subplan: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("empty"),
                schema: schema_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let stream = exec.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert!(batches[0].column(0).is_null(0));
    }

    #[tokio::test]
    async fn scalar_subquery_multi_row_errors() {
        let schema_info = vec![ColumnInfo {
            name: "val".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "val",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Int64Array::from(vec![1, 2]))])
                .unwrap();
        let src = Arc::new(InMemoryDataSource::new(schema_info.clone(), vec![batch]));

        let mut ctx = ExecutionContext::new();
        ctx.register_data_source("multi", src);

        let plan = LogicalPlan::ScalarSubquery {
            subplan: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("multi"),
                schema: schema_info,
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
        };

        let exec = ctx.create_physical_plan(&plan).unwrap();
        let result = exec.execute(0).await;
        assert!(result.is_err());
    }

    #[test]
    fn end_to_end_scalar_function_via_evaluate() {
        use crate::expression;
        use crate::functions::default_registry;
        use arrow::array::StringArray;

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("name", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(StringArray::from(vec!["alice", "bob", "carol"])),
                Arc::new(Int64Array::from(vec![-10, 20, -30])),
            ],
        )
        .unwrap();

        let reg = default_registry();

        // Test UPPER(name)
        let upper_expr = PlanExpr::Function {
            order_by: None,
            name: "UPPER".to_string(),
            args: vec![PlanExpr::Column {
                index: 0,
                name: "name".to_string(),
                span: None,
            }],
            distinct: false,
            span: None,
        };
        let result = expression::evaluate(&upper_expr, &batch, Some(&reg)).unwrap();
        let arr = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "ALICE");
        assert_eq!(arr.value(1), "BOB");
        assert_eq!(arr.value(2), "CAROL");

        // Test ABS(value)
        let abs_expr = PlanExpr::Function {
            order_by: None,
            name: "ABS".to_string(),
            args: vec![PlanExpr::Column {
                index: 1,
                name: "value".to_string(),
                span: None,
            }],
            distinct: false,
            span: None,
        };
        let result = expression::evaluate(&abs_expr, &batch, Some(&reg)).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 10);
        assert_eq!(arr.value(1), 20);
        assert_eq!(arr.value(2), 30);
    }

    /// #328: a remote source may answer a GROUP BY that has no aggregate
    /// functions with one statement per split. A group that lives in
    /// several splits then arrives several times, and the partial step
    /// still returns it once.
    mod remote_group_by_without_aggregates {
        use super::*;
        use crate::datasource::AggregatePushdown;

        fn key_schema() -> Vec<ColumnInfo> {
            vec![ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }]
        }

        /// One partition per split, each holding the keys that split returns.
        #[derive(Debug)]
        struct Splits(Vec<InMemoryDataSource>);

        #[async_trait::async_trait]
        impl DataSource for Splits {
            fn schema(&self) -> Vec<ColumnInfo> {
                key_schema()
            }

            fn partition_count(&self) -> usize {
                self.0.len()
            }

            async fn scan(
                &self,
                ctx: &ScanContext,
                partition: usize,
            ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError>
            {
                self.0[partition].scan(ctx, 0).await
            }
        }

        /// A table that refuses to be scanned and answers a keys-only
        /// partial aggregate with `splits`.
        #[derive(Debug)]
        struct Remote {
            splits: Vec<Vec<i32>>,
        }

        #[async_trait::async_trait]
        impl DataSource for Remote {
            fn schema(&self) -> Vec<ColumnInfo> {
                key_schema()
            }

            fn pushdown_aggregate(
                &self,
                request: &AggregatePushdown<'_>,
            ) -> Option<Arc<dyn DataSource>> {
                assert!(request.aggregates.is_empty());
                assert!(request.partial);
                assert_eq!(request.group_by.len(), 1);
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "k",
                    ArrowDataType::Int32,
                    false,
                )]));
                Some(Arc::new(Splits(
                    self.splits
                        .iter()
                        .map(|keys| {
                            let batch = RecordBatch::try_new(
                                schema.clone(),
                                vec![Arc::new(Int32Array::from(keys.clone()))],
                            )
                            .unwrap();
                            InMemoryDataSource::new(key_schema(), vec![batch])
                        })
                        .collect(),
                )))
            }

            async fn scan(
                &self,
                _ctx: &ScanContext,
                _partition: usize,
            ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError>
            {
                Err(ExecutionError::InvalidOperation(
                    "the table must not be scanned".to_string(),
                ))
            }
        }

        async fn partial_group_by_keys(splits: Vec<Vec<i32>>) -> Vec<i32> {
            let mut ctx = ExecutionContext::new();
            ctx.register_data_source("t", Arc::new(Remote { splits }));
            let plan = LogicalPlan::PartialAggregate {
                input: Box::new(LogicalPlan::TableScan {
                    table: TableReference::table("t"),
                    schema: key_schema(),
                    alias: None,
                    properties: Default::default(),
                    dynamic_filters_consumed: Vec::new(),
                }),
                group_by: vec![PlanExpr::Column {
                    index: 0,
                    name: "k".to_string(),
                    span: None,
                }],
                aggr_exprs: Vec::new(),
                schema: key_schema(),
            };
            let exec = ctx.create_physical_plan(&plan).unwrap();
            let mut keys = Vec::new();
            for partition in 0..exec.output_partitioning().partition_count() {
                let stream = exec.execute(partition).await.unwrap();
                for batch in collect_stream(stream).await.unwrap() {
                    let k = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    keys.extend(k.values().iter().copied());
                }
            }
            keys.sort_unstable();
            keys
        }

        #[tokio::test]
        async fn a_group_in_several_splits_comes_back_once() {
            let keys = partial_group_by_keys(vec![vec![1, 2, 3], vec![2, 3, 4], vec![4, 5]]).await;
            assert_eq!(keys, [1, 2, 3, 4, 5]);
        }

        #[tokio::test]
        async fn a_single_split_is_returned_as_it_is() {
            assert_eq!(partial_group_by_keys(vec![vec![7, 8]]).await, [7, 8]);
        }

        #[tokio::test]
        async fn splits_without_rows_return_no_groups() {
            let keys = partial_group_by_keys(vec![vec![], vec![], vec![]]).await;
            assert!(keys.is_empty(), "{keys:?}");
        }
    }
}

#[cfg(test)]
#[path = "partial_agg_bound_tests.rs"]
mod partial_agg_bound_tests;
