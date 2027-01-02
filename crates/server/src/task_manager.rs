//! Worker-side TaskManager: receives, executes, and serves task output.

use std::collections::{hash_map::Entry, HashMap};
use std::sync::{Arc, Mutex, RwLock, Weak};

use arneb_catalog::CatalogManager;
use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::inflight_budget::InflightBudget;
use arneb_common::stack::planning_step;
use arneb_common::types::TableReference;
use arneb_common::{Domain, DynamicFilterId, QueryId, TaskId};
use arneb_connectors::ConnectorRegistry;
use arneb_engine::RemoteWrite;
use arneb_execution::memory_pool::{MemoryPool, QueryMemoryPool};
use arneb_execution::{panics, DynamicFilterCollector};
use arneb_planner::LogicalPlan;
use arneb_rpc::{FlightState, OutputBuffer, TaskDescriptor};
use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType as ArrowDataType, SchemaRef};

use crate::memory_probe::MemoryProbe;
use crate::plan_json;

/// Whether a task runs distributed dynamic filtering: the coordinator's
/// per-query value when the descriptor carries one, else `worker_default`
/// (this worker's `ARNEB_DISTRIBUTED_DF`).
fn task_dynamic_filtering(descriptor: &TaskDescriptor, worker_default: fn() -> bool) -> bool {
    descriptor.dynamic_filtering.unwrap_or_else(worker_default)
}

/// Per-partition OutputBuffer channel capacity: batches buffered before
/// back-pressure/spill on the lineitem-class exchange output (task_manager
/// :593). Default 64 (history at that call site). The 2026-05-22 Q09 profile
/// pinned OutputBuffer + RepartitionExec channels + intermediate Arrow batches
/// as the dominant un-tracked per-worker memory; lowering this bounds in-flight
/// resident, trading latency headroom for memory on memory-bound queries (q05).
/// Cell-safe: pure buffering depth, never changes results. `ARNEB_OUTPUT_BUFFER_CAPACITY`.
fn output_buffer_capacity() -> usize {
    use std::sync::OnceLock;
    static CAP: OnceLock<usize> = OnceLock::new();
    *CAP.get_or_init(|| {
        let cap = std::env::var("ARNEB_OUTPUT_BUFFER_CAPACITY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(64);
        tracing::info!(
            target: "arneb::config",
            output_buffer_capacity = cap,
            "ARNEB_OUTPUT_BUFFER_CAPACITY effective value (default 64; lower trades latency for memory, cell-safe)"
        );
        cap
    })
}

/// Per-stage byte budget for batches buffered between operators. `0` disables
/// byte gating and preserves the existing count-cap-only behavior.
fn inflight_budget_bytes() -> u64 {
    use std::sync::OnceLock;
    static BYTES: OnceLock<u64> = OnceLock::new();
    *BYTES.get_or_init(|| {
        let bytes = std::env::var("ARNEB_INFLIGHT_BUDGET_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        tracing::info!(
            target: "arneb::config",
            inflight_budget_bytes = bytes,
            "ARNEB_INFLIGHT_BUDGET_BYTES effective value (default 0; 0 disables byte in-flight back-pressure)"
        );
        bytes
    })
}

fn emit_memory_profile(task_id: &str, memory_pool: &Arc<dyn MemoryPool>) {
    if !crate::memory_profile::mem_profile_enabled() {
        return;
    }

    let Some(snapshot) = memory_pool.memory_profile_snapshot() else {
        return;
    };
    let top_consumers = snapshot
        .top_consumers
        .iter()
        .map(|(name, bytes)| format!("{name}={bytes}B"))
        .collect::<Vec<_>>()
        .join(", ");
    let untracked_estimate_bytes = snapshot
        .jemalloc_resident_peak_bytes
        .saturating_sub(snapshot.pool_peak_bytes);

    tracing::info!(
        target: "arneb::memprofile",
        task_id = %task_id,
        pool_peak_bytes = snapshot.pool_peak_bytes,
        jemalloc_resident_peak_bytes = snapshot.jemalloc_resident_peak_bytes,
        jemalloc_allocated_peak_bytes = snapshot.jemalloc_allocated_peak_bytes,
        jemalloc_active_peak_bytes = snapshot.jemalloc_active_peak_bytes,
        jemalloc_retained_peak_bytes = snapshot.jemalloc_retained_peak_bytes,
        untracked_estimate_bytes,
        top_consumers = %top_consumers,
        "task memory profile"
    );
}

/// Task execution state.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskStatus {
    Running,
    Finished,
    Failed(arneb_rpc::TaskFailure),
}

/// How long a cancelled query's tombstone refuses its late tasks: the
/// cleanup ceiling, by which an orphaned task would have been freed anyway.
const TOMBSTONE_TTL: std::time::Duration = std::time::Duration::from_secs(600);
/// How often a finished task's cleanup checks whether its output was read.
const CLEANUP_POLL: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a broadcast buffer every consumer has read stays registered,
/// with no stream opening or closing, before it is freed (#181). It covers a
/// consumer whose connection broke after the last frame left: the client's
/// keep-alive (10 s interval, 20 s timeout) notices, then it resumes the
/// read (#139) within a second.
const BROADCAST_RESUME_GRACE: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a finished task's output waits for consumers that never come (the
/// coordinator went away) before it is dropped.
const CLEANUP_CEILING: std::time::Duration = std::time::Duration::from_secs(600);
/// Most tombstones kept at once; past it the oldest is dropped.
const MAX_TOMBSTONES: usize = 4096;

/// The queries of this node: abort handles of running task bodies and
/// pumpers, and tombstones of cancelled queries. One lock covers both, so
/// a task is either tracked before its query's cancel (and aborted by it)
/// or refused after it.
#[derive(Default)]
struct QueryTasks {
    /// query → task buffer key → handles.
    running: HashMap<QueryId, HashMap<String, Vec<tokio::task::AbortHandle>>>,
    /// Cancelled queries and when. A cancel can reach the worker before
    /// `submit_task` for the same query does (#145); the tombstone makes
    /// `handle_task` refuse that late task instead of running it orphaned.
    cancelled: HashMap<QueryId, std::time::Instant>,
    /// The epoch of the coordinator that planned each query in `running`,
    /// from its tasks' catalog version (#181). A query from an older epoch
    /// belongs to a coordinator that has since restarted, which will never
    /// release it. Queries whose tasks carry no epoch are not listed.
    epochs: HashMap<QueryId, u64>,
}

impl QueryTasks {
    fn tombstone(&mut self, query_id: QueryId, now: std::time::Instant) {
        self.cancelled
            .retain(|_, at| now.saturating_duration_since(*at) < TOMBSTONE_TTL);
        if self.cancelled.len() >= MAX_TOMBSTONES && !self.cancelled.contains_key(&query_id) {
            let oldest = self
                .cancelled
                .iter()
                .min_by_key(|(_, at)| **at)
                .map(|(q, _)| *q);
            if let Some(oldest) = oldest {
                self.cancelled.remove(&oldest);
            }
        }
        self.cancelled.insert(query_id, now);
    }

    fn is_cancelled(&self, query_id: QueryId, now: std::time::Instant) -> bool {
        self.cancelled
            .get(&query_id)
            .is_some_and(|at| now.saturating_duration_since(*at) < TOMBSTONE_TTL)
    }
}

/// Manages task execution on a worker node.
#[derive(Clone)]
pub struct TaskManager {
    flight_state: FlightState,
    catalog_manager: Arc<CatalogManager>,
    connector_registry: Arc<ConnectorRegistry>,
    /// A1.5 (2026-05-27): coordinator's Flight address (e.g.
    /// "http://coord:9090"). Workers use this to report build-side
    /// dynamic filter Domains via `arneb_rpc::report_dynamic_filters`.
    /// `None` on standalone-equivalent setups (single-node tests);
    /// the publisher then stays absent and producers skip the publish.
    coord_address: Option<String>,
    task_statuses: Arc<RwLock<HashMap<String, TaskStatus>>>,
    /// A1.3 (2026-05-27): per-task dynamic-filter collectors keyed by
    /// `(QueryId, TaskId)`. `handle_task` inserts an entry seeded
    /// from `descriptor.pending_dynamic_filters` so the FlightState
    /// `df_notify_callback` can route late arrivals into the right
    /// collector via `insert`. The 30s cleanup spawn drops the entry
    /// along with the OutputBuffer. A1.4 will wire `ScanExec` to read
    /// from this map; A1.3 only populates it.
    df_collectors: Arc<RwLock<HashMap<(QueryId, TaskId), DynamicFilterCollector>>>,
    /// Memory pool that spillable operators (currently SemiJoinExec
    /// build) reserve against. Phase 2c (2026-05-21): wired in from
    /// `main.rs` based on `[memory]` config + cgroup auto-detect, so
    /// the build phase will spill to disk before the kernel OOM-kills
    /// the worker process. Defaults to UnboundedMemoryPool when the
    /// caller doesn't override.
    memory_pool: Arc<dyn MemoryPool>,
    /// Phase 3b.6b (2026-05-21): optional jemalloc RSS probe. When
    /// configured with a threshold, `execute_task` checks the probe
    /// before kicking off task body and defers admission (returns a
    /// `ResourceExhausted`-shaped error after a safety timeout) until
    /// RSS drops back below the threshold. Catches the untracked Arrow
    /// allocations that the per-operator pool doesn't see. Unlike the
    /// removed `concurrency_limit` semaphore (Phase A, 2026-05-23),
    /// this gate does NOT hold a permit across an `.await` — it polls
    /// then proceeds, which is compatible with downstream stream
    /// back-pressure.
    memory_probe: Option<Arc<MemoryProbe>>,
    /// Per-query memory limit on this node (`query_max_memory_per_node`).
    /// `None` means a query is limited only by the node pool.
    query_memory_limit: Option<usize>,
    /// Live per-query pools, keyed by query. Every task of a query on this
    /// node reserves from the same `QueryMemoryPool`; the pool goes away
    /// with the query's last reservation, so entries are `Weak`.
    query_pools: Arc<Mutex<HashMap<QueryId, Weak<QueryMemoryPool>>>>,
    /// Abort handles of every running task body and pumper, per query and
    /// task buffer key, so `cancel_query` can stop a query on this node
    /// (admission-control D4). Entries are removed by the task's cleanup.
    query_tasks: Arc<Mutex<QueryTasks>>,
    /// runtime-config D8: pulls the coordinator's catalogs when a task
    /// names a catalog with no connector here, plus this worker's id for
    /// the error when the pull does not bring it. `None` keeps the old
    /// behaviour (the scan is skipped and planning reports it).
    catalog_puller: Option<(crate::catalogs::CatalogPuller, String)>,
    /// [`CLEANUP_POLL`] and [`BROADCAST_RESUME_GRACE`]; tests shorten them.
    cleanup_timing: (std::time::Duration, std::time::Duration),
    /// [`CLEANUP_CEILING`]; tests shorten it.
    cleanup_ceiling: std::time::Duration,
}

impl TaskManager {
    /// Construct without an RSS-based admission probe. Used by tests
    /// and standalone-mode setup. Phase A (2026-05-23) removed the
    /// count-based concurrency semaphore — see `with_admission_gate`
    /// for the only remaining admission lever.
    pub fn new(
        flight_state: FlightState,
        catalog_manager: Arc<CatalogManager>,
        connector_registry: Arc<ConnectorRegistry>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self::with_admission_gate(
            flight_state,
            catalog_manager,
            connector_registry,
            memory_pool,
            None,
            None,
        )
    }

    /// Construct with an optional RSS-based admission probe
    /// (Phase 3b.6b). When `memory_probe` is set, `execute_task`
    /// defers admission whenever the probe reports current RSS above
    /// its configured threshold — catches the untracked Arrow
    /// allocations the per-operator pool misses.
    ///
    /// Phase A (2026-05-23): the count-based `concurrency_limit`
    /// semaphore was removed. It held a permit across the entire task
    /// body, which deadlocked downstream stream back-pressure
    /// producers (see streaming refactor diagnosis in commit history).
    /// Worker concurrency is now bounded by tokio worker threads +
    /// per-operator `MemoryPool` reservations + the optional RSS
    /// probe — none of which hold a permit across an `.await`.
    pub fn with_admission_gate(
        flight_state: FlightState,
        catalog_manager: Arc<CatalogManager>,
        connector_registry: Arc<ConnectorRegistry>,
        memory_pool: Arc<dyn MemoryPool>,
        memory_probe: Option<Arc<MemoryProbe>>,
        coord_address: Option<String>,
    ) -> Self {
        Self {
            flight_state,
            catalog_manager,
            connector_registry,
            coord_address,
            task_statuses: Arc::new(RwLock::new(HashMap::new())),
            df_collectors: Arc::new(RwLock::new(HashMap::new())),
            memory_pool,
            memory_probe,
            query_memory_limit: None,
            query_pools: Arc::new(Mutex::new(HashMap::new())),
            query_tasks: Arc::new(Mutex::new(QueryTasks::default())),
            catalog_puller: None,
            cleanup_timing: (CLEANUP_POLL, BROADCAST_RESUME_GRACE),
            cleanup_ceiling: CLEANUP_CEILING,
        }
    }

    /// Pull the coordinator's catalogs once per task when a scan names a
    /// catalog this worker has no connector for (runtime-config D8), and
    /// fail with `catalog '<name>' is not registered on worker <worker_id>`
    /// when the pull does not bring it.
    pub fn with_catalog_puller(
        mut self,
        puller: crate::catalogs::CatalogPuller,
        worker_id: String,
    ) -> Self {
        self.catalog_puller = Some((puller, worker_id));
        self
    }

    /// Shorten the cleanup poll and the broadcast resume grace.
    #[cfg(test)]
    fn with_cleanup_timing(
        mut self,
        poll: std::time::Duration,
        broadcast_grace: std::time::Duration,
    ) -> Self {
        self.cleanup_timing = (poll, broadcast_grace);
        self
    }

    /// Registers a data source for every scan in a task's plan, and returns
    /// the connector of the table it writes, if any. With a puller and a
    /// `planned` catalog version (the coordinator's set the query was planned
    /// against), they resolve against exactly that set: this worker pulls
    /// once when its own differs, and the task fails when it still does.
    async fn register_task_sources(
        &self,
        plan: &LogicalPlan,
        ctx: &mut arneb_execution::ExecutionContext,
        planned: Option<arneb_common::CatalogVersion>,
        write: Option<&RemoteWrite>,
    ) -> Result<Option<Arc<dyn arneb_connectors::ConnectorFactory>>, String> {
        let mut sources = TaskSources {
            catalog_manager: &self.catalog_manager,
            connector_registry: &self.connector_registry,
            puller: self.catalog_puller.as_ref(),
            pulled: false,
            resolved: HashMap::new(),
            planned,
        };
        sources.register(plan, ctx).await?;
        match write {
            Some(write) => sources.connector(write.catalog()).await,
            None => Ok(None),
        }
    }

    /// [`register_task_sources`](Self::register_task_sources) of a task that
    /// writes nothing.
    #[cfg(test)]
    async fn register_data_sources(
        &self,
        plan: &LogicalPlan,
        ctx: &mut arneb_execution::ExecutionContext,
        planned: Option<arneb_common::CatalogVersion>,
    ) -> Result<(), String> {
        let written = self.register_task_sources(plan, ctx, planned, None).await?;
        assert!(written.is_none());
        Ok(())
    }

    /// Remember `handle` as part of task `task_key` of `query_id`, so
    /// `cancel_query` can abort it. When the query was already cancelled
    /// the handle is aborted instead, and `false` returned.
    fn track(&self, query_id: QueryId, task_key: &str, handle: tokio::task::AbortHandle) -> bool {
        self.track_with_epoch(query_id, task_key, handle, None)
    }

    /// [`track`](Self::track), also recording `epoch`, the epoch of the
    /// coordinator that planned the query (`None` or 0: unknown).
    pub(crate) fn track_with_epoch(
        &self,
        query_id: QueryId,
        task_key: &str,
        handle: tokio::task::AbortHandle,
        epoch: Option<u64>,
    ) -> bool {
        let mut tasks = self.query_tasks.lock().unwrap_or_else(|e| e.into_inner());
        if tasks.is_cancelled(query_id, std::time::Instant::now()) {
            handle.abort();
            return false;
        }
        if let Some(epoch) = epoch.filter(|e| *e != 0) {
            tasks.epochs.insert(query_id, epoch);
        }
        tasks
            .running
            .entry(query_id)
            .or_default()
            .entry(task_key.to_owned())
            .or_default()
            .push(handle);
        true
    }

    /// Track the pumpers of task `task_key` once its output buffer is
    /// registered. If the query was cancelled since the buffer went into
    /// `flight_state` (so `cancel_query` may have found no buffer to fail),
    /// the pumpers are aborted, the buffer is marked failed and
    /// unregistered, and the failure is returned, so a consumer reads an
    /// error instead of a clean EOF.
    fn track_pumpers(
        &self,
        query_id: QueryId,
        task_key: &str,
        pumpers: &[tokio::task::AbortHandle],
        failure_flag: &Mutex<Option<arneb_rpc::TaskFailure>>,
    ) -> Result<(), arneb_rpc::TaskFailure> {
        let mut live = true;
        for handle in pumpers {
            live &= self.track(query_id, task_key, handle.clone());
        }
        if live {
            return Ok(());
        }
        for handle in pumpers {
            handle.abort();
        }
        let failure = {
            let mut guard = failure_flag.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .get_or_insert_with(|| "query cancelled".into())
                .clone()
        };
        self.flight_state.remove_buffer(task_key);
        tracing::info!(
            target: "arneb::cluster",
            task_id = %task_key,
            "task of a cancelled query stopped after its buffer was registered"
        );
        Err(failure)
    }

    /// Whether `query_id` was cancelled on this node (within the tombstone
    /// lifetime).
    fn is_cancelled(&self, query_id: QueryId) -> bool {
        let tasks = self.query_tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks.is_cancelled(query_id, std::time::Instant::now())
    }

    /// Forget task `task_key` of `query_id` (it finished and was cleaned up).
    fn untrack(query_tasks: &Mutex<QueryTasks>, query_id: QueryId, task_key: &str) {
        let mut tasks = query_tasks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = tasks.running.get_mut(&query_id) {
            entry.remove(task_key);
            if entry.is_empty() {
                tasks.running.remove(&query_id);
                tasks.epochs.remove(&query_id);
            }
        }
    }

    /// Whether a task of `query_id` is running on this node.
    fn runs(query_tasks: &Mutex<QueryTasks>, query_id: QueryId) -> bool {
        let tasks = query_tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks
            .running
            .get(&query_id)
            .is_some_and(|tasks| tasks.values().flatten().any(|h| !h.is_finished()))
    }

    /// Cancel every task of `query_id` on this node: mark its output
    /// buffers failed (so a consumer sees an error, never a silent EOF),
    /// abort the task bodies and pumpers (dropping their operators and
    /// reservations), and drop the buffers, statuses and dynamic-filter
    /// collectors. A task of the query submitted later is refused (see
    /// [`QueryTasks::cancelled`]). Idempotent; returns the number of tasks
    /// cancelled.
    pub fn cancel_query(&self, query_id: QueryId) -> usize {
        self.end_query(query_id, false)
    }

    /// The coordinator collected `query_id`'s result: tear its tasks down
    /// as [`TaskManager::cancel_query`] does, without logging a cancel.
    /// Nothing reads them any more (a producer under a satisfied `LIMIT`
    /// may still be running). Idempotent; returns the number of tasks.
    pub fn release_query(&self, query_id: QueryId) -> usize {
        self.end_query(query_id, true)
    }

    /// Queries with a task on this node that the coordinator has not
    /// released or cancelled yet (or whose cleanup poll has not run).
    pub fn active_queries(&self) -> usize {
        let tasks = self.query_tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks.running.len()
    }

    /// Release every query whose coordinator epoch `abandoned` accepts
    /// (a coordinator that has since been replaced) and whose tasks have
    /// all finished, so only their outputs are left waiting for a
    /// `release_query` (#181). The new coordinator holds no record of such
    /// a query, so nothing will ever read or release those outputs. A
    /// query with a task still running, one whose epoch `abandoned`
    /// rejects, and one with no epoch are left alone. Returns the number of
    /// queries released.
    pub fn release_abandoned(&self, abandoned: impl Fn(u64) -> bool) -> usize {
        let abandoned: Vec<(QueryId, u64)> = {
            let tasks = self.query_tasks.lock().unwrap_or_else(|e| e.into_inner());
            tasks
                .running
                .iter()
                .filter_map(|(query_id, entry)| {
                    let epoch = *tasks.epochs.get(query_id)?;
                    let finished = entry.values().flatten().all(|h| h.is_finished());
                    (finished && abandoned(epoch)).then_some((*query_id, epoch))
                })
                .collect()
        };
        for (query_id, query_epoch) in &abandoned {
            let released = self.release_query(*query_id);
            tracing::info!(
                target: "arneb::cluster",
                query_id = %query_id,
                query_epoch,
                tasks = released,
                "outputs of a query from a restarted coordinator released: \
                 the new coordinator will never read or release them"
            );
        }
        abandoned.len()
    }

    fn end_query(&self, query_id: QueryId, released: bool) -> usize {
        let entry = {
            let mut tasks = self.query_tasks.lock().unwrap_or_else(|e| e.into_inner());
            // A release follows a successful query, whose every task was
            // already submitted, so no late task needs turning away.
            if !released {
                tasks.tombstone(query_id, std::time::Instant::now());
            }
            tasks.epochs.remove(&query_id);
            tasks.running.remove(&query_id)
        };
        let Some(entry) = entry else {
            if !released {
                tracing::debug!(
                    target: "arneb::cluster",
                    query_id = %query_id,
                    "query cancelled on worker before any of its tasks arrived"
                );
            }
            return 0;
        };
        let cancelled = entry.len();
        for (task_key, handles) in entry {
            self.flight_state
                .fail_output(&task_key, || "query cancelled".into());
            for handle in handles {
                handle.abort();
            }
            self.flight_state.remove_buffer(&task_key);
            if let Ok(mut statuses) = self.task_statuses.write() {
                statuses.remove(&task_key);
            }
        }
        if let Ok(mut collectors) = self.df_collectors.write() {
            collectors.retain(|(q, _), _| *q != query_id);
        }
        if released {
            tracing::debug!(
                target: "arneb::cluster",
                query_id = %query_id,
                tasks = cancelled,
                "query released on worker"
            );
        } else {
            tracing::info!(
                target: "arneb::cluster",
                query_id = %query_id,
                tasks = cancelled,
                "query cancelled on worker"
            );
        }
        cancelled
    }

    /// Limit each query to `limit` bytes of this node's pool (default: no
    /// per-query limit).
    pub fn with_query_memory_limit(mut self, limit: Option<usize>) -> Self {
        self.query_memory_limit = limit;
        self
    }

    /// The pool a task of `query_id` reserves from: the query's
    /// `QueryMemoryPool` on this node (created on first use), or the node
    /// pool when there is no per-query limit.
    pub fn query_pool(&self, query_id: QueryId) -> Arc<dyn MemoryPool> {
        let Some(limit) = self.query_memory_limit else {
            return Arc::clone(&self.memory_pool);
        };
        let mut pools = self.query_pools.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pool) = pools.get(&query_id).and_then(Weak::upgrade) {
            return pool;
        }
        pools.retain(|_, pool| pool.strong_count() > 0);
        let pool = Arc::new(QueryMemoryPool::new(Arc::clone(&self.memory_pool), limit));
        pools.insert(query_id, Arc::downgrade(&pool));
        pool
    }

    /// Number of queries that currently hold a per-query pool on this node.
    pub fn live_query_pools(&self) -> usize {
        let pools = self.query_pools.lock().unwrap_or_else(|e| e.into_inner());
        pools.values().filter(|p| p.strong_count() > 0).count()
    }

    /// Returns the per-task `DynamicFilterCollector` for the given
    /// `(query_id, task_id)`, if one was registered by `handle_task`.
    /// Used by the FlightState `df_notify_callback` to route a
    /// coord-pushed Domain to the right task.
    pub fn df_collector(
        &self,
        query_id: QueryId,
        task_id: TaskId,
    ) -> Option<DynamicFilterCollector> {
        self.df_collectors
            .read()
            .unwrap()
            .get(&(query_id, task_id))
            .cloned()
    }

    /// Routes a Domain into the matching per-task collector. Returns
    /// `false` if no collector is registered for that `(query, task)`
    /// (the task already finished or never started). Used by main.rs
    /// to wire the FlightState `df_notify_callback`.
    pub async fn route_notify(
        &self,
        query_id: QueryId,
        task_id: TaskId,
        df_id: DynamicFilterId,
        domain: Domain,
    ) -> bool {
        let collector = self
            .df_collectors
            .read()
            .unwrap()
            .get(&(query_id, task_id))
            .cloned();
        match collector {
            Some(c) => {
                c.insert(df_id, domain).await;
                true
            }
            None => false,
        }
    }

    /// Handle an incoming task submission. Spawns execution in a background task.
    pub fn handle_task(&self, descriptor: TaskDescriptor) {
        // Buffer key includes the query_id so two queries with the same
        // local stage numbering (the fragmenter restarts at 0 per query)
        // never collide on the worker's `flight_state.buffers` map. The
        // old "0.0" reuse pattern caused intermittent "partition already
        // consumed" errors when coord's do_get hit the *previous* query's
        // drained buffer instead of the new one.
        let task_id_str = format!("{}.{}", descriptor.query_id, descriptor.task_id);
        if self.is_cancelled(descriptor.query_id) {
            tracing::info!(
                target: "arneb::cluster",
                task_id = %task_id_str,
                "task of a cancelled query refused"
            );
            return;
        }
        // A lost acknowledgement can cause a retry even after the task ended.
        {
            let mut statuses = self.task_statuses.write().unwrap();
            let Entry::Vacant(entry) = statuses.entry(task_id_str.clone()) else {
                return;
            };
            entry.insert(TaskStatus::Running);
        }
        let manager = self.clone();

        // A1.3 (2026-05-27): register a per-task `DynamicFilterCollector`
        // seeded with the DFs that already resolved on coord before
        // dispatch. Inert until A1.4 wires `ScanExec` to read it.
        let df_collector = DynamicFilterCollector::with_pending(
            descriptor.pending_dynamic_filters.iter().cloned(),
        );
        manager
            .df_collectors
            .write()
            .unwrap()
            .insert((descriptor.query_id, descriptor.task_id), df_collector);
        let df_collector_key = (descriptor.query_id, descriptor.task_id);

        let query_id = descriptor.query_id;
        let several_readers = descriptor.output_readers > 1;
        let planned_epoch = descriptor.catalog_version.as_ref().map(|v| v.epoch);
        let task_key = task_id_str.clone();
        let report_to = self.coord_address.clone();
        let tracker = self.clone();
        // The body starts only once it is tracked, so a cancel racing this
        // submission either aborts it or makes `track` refuse it.
        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            if start_rx.await.is_err() {
                return;
            }
            let task_id_for_cleanup = task_id_str.clone();
            match manager.execute_task(descriptor).await {
                Ok(()) => {
                    let mut statuses = manager.task_statuses.write().unwrap();
                    statuses.insert(task_id_str, TaskStatus::Finished);
                }
                Err(e) => {
                    tracing::error!(task_id = %task_id_for_cleanup, error = %e, "task failed");
                    // #279: tell the coordinator now, so it fails the query
                    // with this error rather than with a consumer's later,
                    // knock-on one. Best effort: a lost report only delays
                    // the failure until a consumer reads this task's output.
                    if let Some(coord) = report_to {
                        let report =
                            arneb_rpc::TaskFailureReport::new(query_id, task_id_str.clone(), &e);
                        tokio::spawn(async move {
                            if let Err(err) = arneb_rpc::report_task_failure(&coord, &report).await
                            {
                                tracing::warn!(
                                    target: "arneb::cluster",
                                    task_id = %report.task_id,
                                    error = %err,
                                    "task failure report to the coordinator failed"
                                );
                            }
                        });
                    }
                    let mut statuses = manager.task_statuses.write().unwrap();
                    statuses.insert(task_id_str, TaskStatus::Failed(e));
                }
            }
            emit_memory_profile(&task_id_for_cleanup, &manager.memory_pool);

            // Consume-aware cleanup: poll every 5 s until all receivers
            // have been taken by consumers (do_get), or every expected
            // consumer has read a broadcast buffer, or one kept for several
            // stages, to the end (#181), then drop the entry. 600 s safety
            // ceiling for tasks whose consumers
            // never connect (query cancelled, coordinator crashed, a
            // broadcast with an unknown consumer count or a producer still
            // running under a satisfied LIMIT that `release_query` missed).
            // The second stage that reads an output may start long after its
            // task ended (a join builds from another stage first), so for one
            // with several readers the ceiling counts from the last time the
            // query did something here.
            let (poll, broadcast_grace) = manager.cleanup_timing;
            let ceiling = manager.cleanup_ceiling;
            let flight_state = manager.flight_state.clone();
            let task_statuses = Arc::clone(&manager.task_statuses);
            let df_collectors = Arc::clone(&manager.df_collectors);
            let query_tasks = Arc::clone(&manager.query_tasks);
            tokio::spawn(async move {
                let mut deadline = tokio::time::Instant::now() + ceiling;
                loop {
                    tokio::time::sleep(poll).await;
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    let mut in_use = false;
                    let consumed = match flight_state.get_buffer(&task_id_for_cleanup) {
                        Some(arneb_rpc::BufferKind::Partitioned(buf)) => {
                            buf.lock().await.all_receivers_taken()
                        }
                        Some(arneb_rpc::BufferKind::Broadcast(buf)) => {
                            in_use = buf.is_being_read();
                            let consumed = buf.fully_consumed(broadcast_grace);
                            if consumed {
                                tracing::debug!(
                                    target: "arneb::cluster",
                                    task_id = %task_id_for_cleanup,
                                    "broadcast output read by every consumer, freed"
                                );
                            }
                            consumed
                        }
                        Some(arneb_rpc::BufferKind::Shared(buf)) => {
                            in_use = buf.is_being_read();
                            buf.fully_consumed(broadcast_grace)
                        }
                        None => true,
                    };
                    if consumed {
                        break;
                    }
                    if several_readers && (in_use || TaskManager::runs(&query_tasks, query_id)) {
                        deadline = tokio::time::Instant::now() + ceiling;
                    }
                }
                flight_state.remove_buffer(&task_id_for_cleanup);
                if let Ok(mut statuses) = task_statuses.write() {
                    statuses.remove(&task_id_for_cleanup);
                }
                if let Ok(mut collectors) = df_collectors.write() {
                    collectors.remove(&df_collector_key);
                }
                TaskManager::untrack(&query_tasks, df_collector_key.0, &task_id_for_cleanup);
            });
        });
        if tracker.track_with_epoch(query_id, &task_key, handle.abort_handle(), planned_epoch) {
            let _ = start_tx.send(());
        } else {
            tracing::info!(
                target: "arneb::cluster",
                task_id = %task_key,
                "task of a cancelled query refused"
            );
            if let Ok(mut statuses) = tracker.task_statuses.write() {
                statuses.remove(&task_key);
            }
            if let Ok(mut collectors) = tracker.df_collectors.write() {
                collectors.remove(&df_collector_key);
            }
        }
    }

    /// Get the status of a task.
    pub fn task_status(&self, task_id: &str) -> Option<TaskStatus> {
        self.task_statuses.read().unwrap().get(task_id).cloned()
    }

    /// Map local `TaskStatus` to the RPC-layer `TaskStatusResponse`.
    /// Used by the `do_get` liveness check (D1 — replaces the hard
    /// 5-minute OutputBuffer-registration deadline).
    pub fn task_status_as_response(&self, task_id: &str) -> Option<arneb_rpc::TaskStatusResponse> {
        match self.task_status(task_id)? {
            TaskStatus::Running | TaskStatus::Finished => {
                Some(arneb_rpc::TaskStatusResponse::Running)
            }
            TaskStatus::Failed(reason) => Some(arneb_rpc::TaskStatusResponse::Failed(reason)),
        }
    }

    /// Execute a task: deserialize plan, run it, write output to buffer.
    async fn execute_task(&self, descriptor: TaskDescriptor) -> Result<(), arneb_rpc::TaskFailure> {
        // Same query-scoped key as handle_task — see comment there.
        let task_id_str = format!("{}.{}", descriptor.query_id, descriptor.task_id);
        // admission-control D1: every reservation this task makes counts
        // against its query's limit on this node.
        let query_pool = self.query_pool(descriptor.query_id);

        // Phase A (2026-05-23): the count-based admission semaphore was
        // removed. It held a permit across the entire task body, which
        // deadlocked downstream stream back-pressure producers (per-batch
        // probe yields → bounded OutputBuffer fills → producer blocks →
        // permit not released → consumer never admitted). Concurrency is
        // now bounded by tokio worker threads + per-operator MemoryPool +
        // the RSS-based gate below.

        // Phase 3b.6b: RSS-based admission gate. Wait for jemalloc's
        // resident-bytes reading to drop below the configured threshold
        // before kicking off the task body. Catches untracked Arrow
        // allocations (Filter / Project / RepartitionExec channel) that
        // overflow the container before the per-operator pool fires.
        // Unlike the removed concurrency semaphore, this is a polling
        // wait — it does not hold a permit across the task's `.await`s.
        if let Some(probe) = &self.memory_probe {
            let mut waited_ms = 0u64;
            while probe.over_threshold() {
                if waited_ms == 0 {
                    tracing::warn!(
                        task_id = %task_id_str,
                        rss_bytes = probe.resident_bytes(),
                        threshold_bytes = probe.threshold_bytes(),
                        "task admission deferred: worker RSS over threshold",
                    );
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                waited_ms += 100;
                // Safety cap: after 30 s of waiting, fail the task with
                // ResourceExhausted instead of admitting it into a
                // worker that's already in OOM-kill territory. Phase
                // M.2c+Z.1 (2026-05-22) bench showed: when 5+ Q09
                // fragments fan into one worker and RSS climbs to
                // ~2.8 GB, admitting a 6th task on the safety timeout
                // *guarantees* a kernel SIGKILL within ~20 s. Better
                // to surface a clean ResourceExhausted that the coord
                // can retry on the other worker than to lose the
                // entire worker process.
                if waited_ms > 30_000 {
                    let msg = format!(
                        "task {task_id_str} admission gate timed out after 30 s; \
                         worker RSS {} bytes exceeds threshold {} bytes — refusing \
                         admission to avoid kernel OOM-kill",
                        probe.resident_bytes(),
                        probe.threshold_bytes(),
                    );
                    tracing::warn!(target: "arneb::mem", "{msg}");
                    return Err(arneb_rpc::TaskFailure::resource_exhausted(msg));
                }
            }
            if waited_ms > 0 {
                tracing::info!(
                    task_id = %task_id_str,
                    waited_ms,
                    rss_bytes = probe.resident_bytes(),
                    "task admission resumed",
                );
            }
        }

        tracing::info!(task_id = %task_id_str, "executing task");
        let inflight_budget = Arc::new(InflightBudget::new(inflight_budget_bytes()));

        // Deserialize the logical plan
        let plan: LogicalPlan = plan_json::from_json(&descriptor.plan_json)
            .map_err(|e| format!("failed to deserialize plan: {e}"))?;

        // Create execution context with the worker's memory pool
        // (Phase 2c: cgroup-derived budget) and register real data
        // sources via connectors. The pool is shared across all tasks
        // running on this worker; concurrent SemiJoinExec builds will
        // serialise on the pool's lock when the budget tightens.
        //
        // A1.4 (2026-05-27): also thread the per-task
        // `DynamicFilterCollector` (already registered by `handle_task`
        // and seeded from `descriptor.pending_dynamic_filters`). The
        // physical planner bakes a clone into every `ScanExec` so it
        // can await cross-fragment DFs at execute time. The feature
        // flag is left at its default (`false`) here; A1.6 will flip
        // the default once the SF10 Q09 gate passes. Until then this
        // is purely additive — ScanExec skips the wait when the flag
        // is off, so runtime behaviour is unchanged.
        let df_collector = self.df_collector(descriptor.query_id, descriptor.task_id);
        // A1.5 (2026-05-27): per-task publisher closed over coord
        // address + ids. Absent when the worker has no coord address
        // (single-node tests); HJ/SJ producers then skip the emit.
        let df_publisher: Option<arneb_execution::DynamicFilterPublisherRef> = self
            .coord_address
            .as_ref()
            .map(|addr| -> arneb_execution::DynamicFilterPublisherRef {
                Arc::new(crate::dynamic_filter::FlightDynamicFilterPublisher::new(
                    addr.clone(),
                    descriptor.query_id,
                    descriptor.task_id,
                ))
            });
        let mut exec_ctx = arneb_execution::ExecutionContext::new()
            .with_memory_pool(query_pool.clone())
            .with_inflight_budget(Arc::clone(&inflight_budget))
            .with_dynamic_filter_collector(df_collector)
            .with_dynamic_filter_publisher(df_publisher)
            // Master switch for distributed dynamic filtering (scan waits and
            // join publishes alike). The coordinator decides it per query, so
            // every task agrees (#534); an older descriptor without the field
            // falls back to this worker's ARNEB_DISTRIBUTED_DF.
            .with_dynamic_filtering_enabled(task_dynamic_filtering(
                &descriptor,
                crate::dynamic_filter::distributed_df_enabled,
            ));
        let write: Option<RemoteWrite> = match descriptor.write {
            Some(write) => Some(
                serde_json::from_value(write)
                    .map_err(|e| format!("failed to deserialize write: {e}"))?,
            ),
            None => None,
        };
        let writer = planning_step(self.register_task_sources(
            &plan,
            &mut exec_ctx,
            descriptor.catalog_version,
            write.as_ref(),
        ))
        .await?;

        // W2 (2026-05-20): if the coord told us about upstream stages, hand
        // them to the physical planner so it can wire `ExchangeNode`
        // placeholders into `ExchangeExec` that pulls from the upstream
        // worker's `OutputBuffer`. Single-source fragments (leaf
        // TableScans) get an empty map and behave like before.
        // W3-Hash.6 fix (2026-05-20): aggregate by source_stage_id. The
        // coord emits one SourceExchange per upstream task (potentially
        // N per stage for α-model partitioned stages), so we group them
        // into Vec<(addr, task_id, partition_id)> per stage. The earlier
        // `.map` form overwrote duplicates and only kept the LAST entry
        // per stage — dropping N-1 sibling tasks' addresses.
        // M×N (2026-05-20, step 3b): the tuple's third field is
        // `sx.partition_id` — pre-resolved by coord per consumer task,
        // so this worker's planner can use it directly without knowing
        // upstream cardinality.
        let mut stage_results: HashMap<u32, Vec<(String, String, u32)>> = HashMap::new();
        for sx in &descriptor.source_exchanges {
            stage_results.entry(sx.source_stage_id).or_default().push((
                sx.flight_address.clone(),
                sx.source_task_id.clone(),
                sx.partition_id,
            ));
        }

        // Layer the consumer partition id on top of any stage_results — this
        // task is one of potentially N parallel instances of its stage, and
        // its plan's ExchangeExec instances should each fetch the matching
        // upstream partition slice.
        // Multi-worker scan: also install `scan_task_count` (M) so every
        // ScanExec strides 1/M of its DataSource partitions, with the
        // stride index = this task's `consumer_partition_id`. `1` (the
        // default) keeps the single-task whole-table scan.
        let plan_ctx = if stage_results.is_empty() {
            exec_ctx
                .with_consumer_partition_id(descriptor.task_id.partition_id)
                .with_scan_task_count(descriptor.scan_task_count)
        } else {
            exec_ctx
                .with_stage_results(stage_results)
                .with_consumer_partition_id(descriptor.task_id.partition_id)
                .with_scan_task_count(descriptor.scan_task_count)
        };

        let physical_plan = plan_ctx
            .create_physical_plan(&plan)
            .map_err(|e| format!("physical plan creation failed: {e}"))?;

        // W3-Hash.1 / W3-Hash.4 (2026-05-20): expose
        // `descriptor.output_partitions` output streams via the
        // OutputBuffer. Three cases:
        //
        // (a) `output_partitions == 1`: single-stream producer. If the
        // inner plan happens to be multi-partition (per-file row-range
        // scan splits), wrap with `CoalescePartitionsExec` so we drain
        // every input partition into the single output.
        //
        // (b) `output_partitions > 1` AND `output_hash_columns` is
        // non-empty: hash-partitioned producer. Wrap the plan with
        // `RepartitionExec(Hash(cols, N))` and drain all N output
        // partitions into the N-partition buffer. This is the
        // foundation for partitioned probe — the consumer stage's N
        // tasks each pull their own bucket.
        //
        // (c) `output_partitions > 1` AND `output_hash_columns` is
        // empty: caller didn't specify a hash key. Best-effort: leave
        // the plan alone and assume it already produces N partitions
        // (e.g. plan top is already a RepartitionExec). Mismatch will
        // surface as a `partition out of range` execute() error.
        let n_out = std::cmp::max(1, descriptor.output_partitions);
        let physical_plan: Arc<dyn arneb_execution::ExecutionPlan> =
            if n_out == 1 && physical_plan.output_partitioning().partition_count() > 1 {
                Arc::new(
                    arneb_execution::CoalescePartitionsExec::new(physical_plan)
                        .with_memory_pool(query_pool.clone()),
                )
            } else if n_out > 1 && !descriptor.output_hash_columns.is_empty() {
                // Coalesce any incidental multi-partition input first so the
                // RepartitionExec sees a single stream to hash-route.
                let coalesced: Arc<dyn arneb_execution::ExecutionPlan> =
                    if physical_plan.output_partitioning().partition_count() > 1 {
                        Arc::new(
                            arneb_execution::CoalescePartitionsExec::new(physical_plan)
                                .with_memory_pool(query_pool.clone()),
                        )
                    } else {
                        physical_plan
                    };
                let schema = coalesced.schema();
                let hash_exprs: Vec<arneb_planner::PlanExpr> = descriptor
                    .output_hash_columns
                    .iter()
                    .map(|col_idx| {
                        let col_name = schema
                            .get(*col_idx as usize)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| format!("col{col_idx}"));
                        arneb_planner::PlanExpr::Column {
                            index: *col_idx as usize,
                            name: col_name,
                            span: None,
                        }
                    })
                    .collect();
                let partitioning = arneb_execution::Partitioning::Hash(hash_exprs, n_out);
                Arc::new(
                    arneb_execution::RepartitionExec::new(coalesced, partitioning)
                        .with_memory_pool(query_pool.clone())
                        .with_inflight_budget(Arc::clone(&inflight_budget)),
                )
            } else {
                physical_plan
            };
        let physical_plan = match (write, writer) {
            // The coordinator gives a stage that writes a single output.
            (Some(write), Some(connector)) if n_out == 1 => write
                .over(physical_plan, &*connector, query_pool.clone())
                .map_err(|e| e.to_string())?,
            (Some(_), _) => return Err("this task cannot write to its table".to_owned().into()),
            (None, _) => physical_plan,
        };
        let output_schema = arneb_execution::column_info_to_arrow_schema(&physical_plan.schema());

        // A2.1.2 (2026-05-28): broadcast producer branch. When the coord
        // marks this fragment broadcast (`descriptor.broadcast == true`),
        // we route output through `BroadcastOutputBuffer` instead of the
        // partitioned `OutputBuffer`. Producer is a single pumper draining
        // partition 0 (the `n_out == 1 && partition_count() > 1` wrap
        // above already inserted a `CoalescePartitionsExec` if needed).
        // Consumers each `subscribe()` an independent `BroadcastStream`
        // via the `do_get` Broadcast arm — no per-consumer fan-out logic
        // is needed on this side. Inert until A2.2 teaches the fragmenter
        // to set this flag; until then the early-return branch is dead.
        if descriptor.broadcast {
            if n_out != 1 {
                return Err(
                    format!("broadcast task expected output_partitions=1, got {n_out}").into(),
                );
            }
            let bbuf = Arc::new(
                arneb_rpc::BroadcastOutputBuffer::new(output_schema.clone())
                    .with_expected_consumers(descriptor.broadcast_consumers as usize),
            );
            let failure_flag = bbuf.failure_handle();
            self.flight_state
                .register_broadcast_buffer(task_id_str.clone(), Arc::clone(&bbuf));

            let plan_for_pump = physical_plan.clone();
            let task_id_for_log = task_id_str.clone();
            let bbuf_for_pump = Arc::clone(&bbuf);
            let pumper = tokio::spawn(async move {
                let record_failure = |err: arneb_rpc::TaskFailure| {
                    if let Ok(mut guard) = failure_flag.lock() {
                        if guard.is_none() {
                            *guard = Some(err.clone());
                        }
                    }
                    err
                };

                let mut stream = match panics::execute(plan_for_pump.as_ref(), 0).await {
                    Ok(s) => s,
                    Err(e) => {
                        let msg = record_failure(arneb_rpc::TaskFailure::from_execution_error(
                            "execute(0) failed",
                            &e,
                        ));
                        bbuf_for_pump.finish();
                        return Err(msg);
                    }
                };
                let mut rows: usize = 0;
                while let Some(batch_result) = panics::next(&mut stream).await {
                    let batch = match batch_result.and_then(|b| exchange_batch(b, &output_schema)) {
                        Ok(b) => b,
                        Err(e) => {
                            let msg = record_failure(arneb_rpc::TaskFailure::from_error(
                                "stream error during execution",
                                &e,
                            ));
                            bbuf_for_pump.finish();
                            return Err(msg);
                        }
                    };
                    rows += batch.num_rows();
                    bbuf_for_pump.write_batch(batch);
                }
                bbuf_for_pump.finish();
                Ok::<usize, arneb_rpc::TaskFailure>(rows)
            });

            if let Err(failure) = self.track_pumpers(
                descriptor.query_id,
                &task_id_str,
                &[pumper.abort_handle()],
                &bbuf.failure_handle(),
            ) {
                bbuf.finish();
                return Err(failure);
            }
            let rows_emitted = pumper
                .await
                .map_err(|e| format!("broadcast pumper panicked: {e}"))??;

            tracing::info!(
                task_id = %task_id_for_log,
                broadcast = true,
                rows = rows_emitted,
                "task completed"
            );

            return Ok(());
        }

        if descriptor.output_readers > 1 {
            let readers = descriptor.output_readers as usize;
            return self
                .fill_shared_output(
                    descriptor.query_id,
                    &task_id_str,
                    physical_plan,
                    (n_out, readers),
                    query_pool,
                )
                .await;
        }

        // OutputBuffer per-channel cap.
        // History: 1024 was the original. Phase 3b.5 (2026-05-21)
        // tried 32 to bound Q09 worker RSS — didn't help at the time
        // because the channel pool was not actually being filled to
        // capacity in the lineitem-class fragments.
        // 2026-05-22 Q09 profile (see project_2026-05-22_q09_profile)
        // identified OutputBuffer + RepartitionExec channels +
        // intermediate Arrow batches as the dominant ~3 GB of
        // un-tracked per-worker memory at b60b185. With 25 MB batches
        // and 1024 cap, a SINGLE pumper that emits faster than the
        // remote consumer reads can park 25 GB worth of batches before
        // back-pressure kicks in — bounded only by what the consumer
        // happens to pull. Drop cap to 64 to bound the in-flight
        // buffer to ~1.6 GB worst-case per partition (still generous;
        // typical lineitem-class fragments fit far smaller).
        let mut buffer = OutputBuffer::new(n_out, output_buffer_capacity(), output_schema.clone())
            .with_memory_pool(query_pool.clone())
            .with_inflight_budget(Arc::clone(&inflight_budget));
        let senders = buffer.take_senders();
        // B-fix-3 (2026-05-22): pumpers share this flag so a stream
        // error becomes a propagated Flight error to the coord,
        // instead of a silent EOF that produces partial results.
        let failure_flag = buffer.failure_handle();
        self.flight_state
            .register_partitioned_buffer(task_id_str.clone(), buffer);

        // q21 SF30 fix: when our consumer must drain this output fully, a
        // mid-stream dropped receiver is a SILENT truncation (not a legitimate
        // LIMIT early-stop) — fail loud instead of returning Ok with missing
        // rows. Set by the coordinator from the consumer fragment's root.
        // `ARNEB_MUST_DRAIN=0` disables the guard (reverts to the old tolerate-Ok
        // behaviour): a diagnostic escape hatch to observe the underlying stall
        // without the early abort cascade (Layer-2 §1 measure-first), and a
        // safety valve if the guard is ever found to over-fire.
        let must_drain_disabled = std::env::var("ARNEB_MUST_DRAIN")
            .map(|v| v == "0")
            .unwrap_or(false);
        if must_drain_disabled {
            // Loud, once-per-process: this override silently re-enables the
            // q21-class truncation. Never set it for a correctness run (the
            // SF30 oracle refuses to run when it sees this).
            static WARN_ONCE: std::sync::Once = std::sync::Once::new();
            WARN_ONCE.call_once(|| {
                tracing::warn!(
                    "ARNEB_MUST_DRAIN=0 is set — the SF30 silent-truncation guard is \
                     DISABLED. must-drain exchanges will tolerate a mid-stream consumer \
                     drop and may SILENTLY return TRUNCATED results. Diagnostic escape \
                     hatch only — unset it for any correctness-sensitive run."
                );
            });
        }
        let must_drain = descriptor.must_drain && !must_drain_disabled;
        let mut pumpers = Vec::with_capacity(n_out);
        for (partition_idx, sender) in senders.into_iter().enumerate() {
            let plan_for_pump = physical_plan.clone();
            let task_id_for_log = task_id_str.clone();
            let failure_flag = Arc::clone(&failure_flag);
            let schema = output_schema.clone();
            pumpers.push(tokio::spawn(async move {
                let record_failure = |err: arneb_rpc::TaskFailure| {
                    if let Ok(mut guard) = failure_flag.lock() {
                        if guard.is_none() {
                            *guard = Some(err.clone());
                        }
                    }
                    err
                };

                let mut stream = match panics::execute(plan_for_pump.as_ref(), partition_idx).await {
                    Ok(s) => s,
                    Err(e) => {
                        return Err(record_failure(arneb_rpc::TaskFailure::from_execution_error(
                            &format!("execute({partition_idx}) failed"),
                            &e,
                        )));
                    }
                };

                // D2 (2026-06-01): spillable producer. Use try_send
                // for the fast path; once the channel fills, start
                // spilling to Arrow IPC on disk. Once spilling starts,
                // ALL subsequent batches go to disk (preserves order).
                // After the execution stream ends, drain the spill
                // file back through the channel.
                let mut rows: usize = 0;
                let mut spill: Option<arneb_execution::spill::SpillWriter> = None;
                let mut consumer_gone = false;

                while let Some(batch_result) = panics::next(&mut stream).await {
                    let batch = match batch_result.and_then(|b| exchange_batch(b, &schema)) {
                        Ok(b) => b,
                        Err(e) => {
                            return Err(record_failure(arneb_rpc::TaskFailure::from_error(
                                "stream error during execution",
                                &e,
                            )));
                        }
                    };
                    rows += batch.num_rows();

                    if let Some(ref mut sw) = spill {
                        if let Err(e) = sw.write(&batch) {
                            return Err(record_failure(
                                arneb_rpc::TaskFailure::from_execution_error(
                                    "exchange spill write failed",
                                    &e,
                                ),
                            ));
                        }
                        continue;
                    }

                    // exec-memory-accounting D2: spill the overflow on GLOBAL
                    // POOL PRESSURE (`PoolFull`), not only on the fixed channel
                    // cap (`ChannelFull`). With the default Unbounded pool
                    // (single-node) `PoolFull` never fires, so behaviour is
                    // unchanged; the distributed worker's cgroup-derived pool
                    // makes the exchange degrade to disk before it thrashes the
                    // host. The returned batch carries no live reservation in
                    // either spill case, so no pool bytes are held across the
                    // spill I/O (the D4 deadlock-safety invariant).
                    use arneb_rpc::TrackedSendOutcome;
                    let overflow = match sender.send_pooled(batch).await {
                        TrackedSendOutcome::Sent => None,
                        TrackedSendOutcome::PoolFull(returned)
                        | TrackedSendOutcome::ChannelFull(returned) => Some(returned),
                        TrackedSendOutcome::Closed(_) => {
                            if must_drain {
                                // q21 SF30 silent-truncation guard: a
                                // must-drain consumer (join / aggregate / sort)
                                // never legitimately stops reading mid-stream,
                                // so a dropped receiver here means an upstream
                                // stall/reset truncated this partition.
                                // Returning Ok would silently drop rows (q21
                                // returned ~62/100 wrong suppliers); fail loud.
                                return Err(record_failure(format!(
                                    "partition {partition_idx} consumer dropped receiver mid-stream \
                                     on a must-drain exchange — an upstream stall/reset truncated the \
                                     partition (q21 SF30 silent-truncation guard)"
                                ).into()));
                            }
                            // Legitimate LIMIT early-stop or query teardown:
                            // the consumer can stop before EOF, so stop quietly.
                            tracing::warn!(
                                task_id = %task_id_for_log,
                                partition = partition_idx,
                                "consumer dropped receiver mid-stream — cancelling partition (LIMIT early-stop / teardown)"
                            );
                            consumer_gone = true;
                            break;
                        }
                    };
                    if let Some(returned) = overflow {
                        let mut sw = match arneb_execution::spill::SpillWriter::new(
                            schema.clone(),
                            &format!("exchange_{task_id_for_log}_p{partition_idx}"),
                        ) {
                            Ok(w) => w,
                            Err(e) => {
                                return Err(record_failure(format!(
                                    "exchange spill create failed: {e}"
                                ).into()));
                            }
                        };
                        if let Err(e) = sw.write(&returned) {
                            return Err(record_failure(
                                arneb_rpc::TaskFailure::from_execution_error(
                                    "exchange spill write failed",
                                    &e,
                                ),
                            ));
                        }
                        spill = Some(sw);
                    }
                }

                // Drain spill file back through the channel.
                if !consumer_gone {
                    if let Some(sw) = spill {
                        match drain_spill_to_sender(sw, &sender, must_drain).await {
                            Ok((spill_batches, spill_bytes)) => {
                                tracing::info!(
                                    target: "arneb::profile",
                                    task_id = %task_id_for_log,
                                    partition = partition_idx,
                                    spill_batches,
                                    spill_bytes,
                                    "exchange overflow spilled to disk, drained"
                                );
                            }
                            Err(e) => return Err(record_failure(e.into())),
                        }
                    }
                }

                Ok::<usize, arneb_rpc::TaskFailure>(rows)
            }));
        }

        let pumper_handles: Vec<_> = pumpers.iter().map(|p| p.abort_handle()).collect();
        self.track_pumpers(
            descriptor.query_id,
            &task_id_str,
            &pumper_handles,
            &failure_flag,
        )?;
        let mut rows_emitted: usize = 0;
        for (idx, pumper) in pumpers.into_iter().enumerate() {
            let rows = pumper
                .await
                .map_err(|e| format!("partition {idx} pumper panicked: {e}"))??;
            rows_emitted += rows;
        }

        tracing::info!(
            task_id = %task_id_str,
            partitions = n_out,
            rows = rows_emitted,
            "task completed"
        );

        // exec-memory-accounting D1 observability: the worker's tracked
        // high-water (RepartitionExec channels + OutputBuffer staging +
        // join/aggregate build) vs the externally-measured RSS gives the
        // "tracked fraction". The SF30 goal is to drive tracked_peak_bytes
        // toward RSS so D2/D3 spill decisions act on an honest view.
        tracing::info!(
            target: "arneb::mem",
            task_id = %task_id_str,
            tracked_peak_bytes = self.memory_pool.reserved_peak(),
            tracked_now_bytes = self.memory_pool.reserved(),
            "worker tracked memory"
        );

        Ok(())
    }

    /// Run `plan` into an output of `partitions` partitions that `readers`
    /// stages read (shared-stages). Waits neither for a reader nor for room
    /// in `pool`: what the pool has no room for goes to disk.
    async fn fill_shared_output(
        &self,
        query_id: QueryId,
        task_id_str: &str,
        plan: Arc<dyn arneb_execution::ExecutionPlan>,
        (partitions, readers): (usize, usize),
        pool: Arc<dyn MemoryPool>,
    ) -> Result<(), arneb_rpc::TaskFailure> {
        let schema = arneb_execution::column_info_to_arrow_schema(&plan.schema());
        let buffer = Arc::new(arneb_rpc::SharedOutputBuffer::new(
            partitions, readers, schema, pool,
        ));
        self.flight_state
            .register_shared_buffer(task_id_str.to_string(), Arc::clone(&buffer));

        let pumpers: Vec<_> = (0..partitions)
            .map(|partition| {
                let plan = Arc::clone(&plan);
                let buffer = Arc::clone(&buffer);
                let spill_name = format!("shared_{task_id_str}_p{partition}");
                tokio::spawn(async move {
                    let filled = fill_shared_partition(plan, partition, &buffer, &spill_name).await;
                    // Now, not when the other partitions end: readers of
                    // every partition wait for it.
                    if let Err(failure) = &filled {
                        buffer.fail(failure.clone());
                    }
                    filled
                })
            })
            .collect();
        drop(plan);
        let handles: Vec<_> = pumpers.iter().map(|p| p.abort_handle()).collect();

        let filled: Result<_, arneb_rpc::TaskFailure> = async {
            self.track_pumpers(query_id, task_id_str, &handles, &buffer.failure_handle())?;
            let mut rows = 0;
            let mut spilled_bytes = 0;
            for (partition, pumper) in pumpers.into_iter().enumerate() {
                let part = pumper
                    .await
                    .map_err(|e| format!("partition {partition} pumper panicked: {e}"))??;
                rows += part.rows;
                spilled_bytes += part.spilled_bytes;
            }
            Ok((rows, spilled_bytes))
        }
        .await;
        match filled {
            Ok((rows, spilled_bytes)) => {
                buffer.finish();
                tracing::info!(
                    task_id = %task_id_str,
                    partitions,
                    readers,
                    rows,
                    spilled_bytes,
                    "task completed"
                );
                Ok(())
            }
            Err(failure) => {
                for handle in handles {
                    handle.abort();
                }
                buffer.fail(failure.clone());
                Err(failure)
            }
        }
    }
}

/// What [`fill_shared_partition`] wrote.
struct FilledPartition {
    rows: usize,
    spilled_bytes: usize,
}

/// Write partition `partition` of `plan` to `buffer`: in memory while the
/// pool has room, then the rest to one spill file.
async fn fill_shared_partition(
    plan: Arc<dyn arneb_execution::ExecutionPlan>,
    partition: usize,
    buffer: &arneb_rpc::SharedOutputBuffer,
    spill_name: &str,
) -> Result<FilledPartition, arneb_rpc::TaskFailure> {
    use arneb_execution::spill::SpillWriter;
    use arneb_rpc::TaskFailure;

    let spill_failed =
        |e| TaskFailure::from_execution_error("spilling a shared task output failed", &e);
    let mut stream = panics::execute(plan.as_ref(), partition)
        .await
        .map_err(|e| {
            TaskFailure::from_execution_error(&format!("execute({partition}) failed"), &e)
        })?;
    let schema = buffer.schema();
    let mut rows = 0;
    let mut spill: Option<SpillWriter> = None;
    while let Some(batch) = panics::next(&mut stream).await {
        let batch = batch
            .and_then(|b| exchange_batch(b, &schema))
            .map_err(|e| TaskFailure::from_error("stream error during execution", &e))?;
        rows += batch.num_rows();
        let batch = match &spill {
            Some(_) => batch,
            None => match buffer.keep(partition, batch) {
                Ok(()) => continue,
                Err(batch) => batch,
            },
        };
        // Once one batch is on disk all later ones follow it: every reader
        // gets the rows in the same order.
        if spill.is_none() {
            spill = Some(SpillWriter::new(schema.clone(), spill_name).map_err(spill_failed)?);
        }
        if let Some(writer) = &mut spill {
            writer.write(&batch).map_err(spill_failed)?;
        }
    }
    let mut spilled_bytes = 0;
    if let Some(writer) = spill {
        let file = writer.finish().map_err(spill_failed)?;
        spilled_bytes = file.bytes_written();
        buffer.spilled(
            partition,
            Arc::new(move || Ok(Box::new(file.open_reader()?))),
        );
    }
    Ok(FilledPartition {
        rows,
        spilled_bytes,
    })
}

/// What a task's scans resolve connectors through.
struct TaskSources<'a> {
    catalog_manager: &'a CatalogManager,
    connector_registry: &'a ConnectorRegistry,
    puller: Option<&'a (crate::catalogs::CatalogPuller, String)>,
    /// Whether this task already pulled the coordinator's catalogs to learn
    /// its default catalog and schema.
    pulled: bool,
    /// The connector each catalog resolved to, so every scan of one task
    /// uses the same one even if the catalog changes mid-task.
    resolved: HashMap<String, Arc<dyn arneb_connectors::ConnectorFactory>>,
    /// The catalog set the query was planned against, from the task: each
    /// catalog's fingerprint and the default catalog and schema.
    planned: Option<arneb_common::CatalogVersion>,
}

impl TaskSources<'_> {
    /// `table` as this worker resolves it. A task that names its planned
    /// set fills a missing catalog or schema from that set's defaults (the
    /// coordinator's at planning). Otherwise, with a puller (a worker), from
    /// the coordinator's last pushed defaults (Ruling R12), pulling the set
    /// once first when none was ever applied; the worker's own config no
    /// longer decides. Without either, unchanged.
    async fn qualify(&mut self, table: &TableReference) -> TableReference {
        if table.catalog.is_some() && table.schema.is_some() {
            return table.clone();
        }
        let (catalog, schema) = if let Some(planned) = &self.planned {
            (
                planned.default_catalog.clone(),
                planned.default_schema.clone(),
            )
        } else {
            let Some((puller, _)) = self.puller else {
                return table.clone();
            };
            let live = puller.live();
            if table.catalog.is_none()
                && !self.pulled
                && !live.has_pushed_defaults()
                && live.epoch() == 0
            {
                self.pulled = true;
                if let Err(e) = puller.pull().await {
                    tracing::warn!(target: "arneb::cluster", error = %e, "catalog pull failed");
                }
            }
            live.scan_defaults()
        };
        TableReference {
            catalog: Some(table.catalog.clone().unwrap_or(catalog)),
            schema: Some(table.schema.clone().unwrap_or(schema)),
            table: table.table.clone(),
        }
    }

    /// The connector for `catalog` (the one this task already resolved, so
    /// all its scans share it), pulling the coordinator's catalogs once per
    /// catalog on a miss when a puller is set.
    async fn connector(
        &mut self,
        catalog: &str,
    ) -> Result<Option<Arc<dyn arneb_connectors::ConnectorFactory>>, String> {
        if let Some(factory) = self.resolved.get(catalog) {
            return Ok(Some(Arc::clone(factory)));
        }
        let found = self.lookup(catalog).await?;
        if let Some(factory) = &found {
            self.resolved
                .insert(catalog.to_owned(), Arc::clone(factory));
        }
        Ok(found)
    }

    /// The connector for `catalog` at the version the task was planned
    /// with. Only the scanned catalog is checked: a change to any other
    /// catalog of the set never fails the task. On a miss (not registered,
    /// or another fingerprint) a worker pulls the coordinator's set once
    /// and looks again, even when it is already past the planned set (the
    /// coordinator may have changed the catalog back since). When the pull
    /// it joined was already running (its fetch may predate the change) and
    /// the catalog still does not match, it starts one fresh pull; tasks
    /// arriving together still share those fetches. A catalog that failed
    /// to build is rebuilt by that pull (Ruling R8).
    async fn lookup(
        &mut self,
        catalog: &str,
    ) -> Result<Option<Arc<dyn arneb_connectors::ConnectorFactory>>, String> {
        let registry = self.connector_registry;
        let Some((puller, worker_id)) = self.puller else {
            return Ok(registry.get(catalog));
        };
        // The factory and the tag it is installed under, read together.
        let held = || registry.consistent(|| (registry.get(catalog), registry.version()));
        let held_fingerprint = |tag: &Option<Arc<arneb_common::CatalogVersion>>| {
            tag.as_ref().and_then(|t| t.catalog(catalog))
        };
        let planned = self.planned.as_ref();
        let fits = |(factory, tag): &(
            Option<Arc<dyn arneb_connectors::ConnectorFactory>>,
            Option<Arc<arneb_common::CatalogVersion>>,
        )| {
            factory.is_some() && planned.is_none_or(|p| held_fingerprint(tag) == p.catalog(catalog))
        };
        let mut now = held();
        if fits(&now) {
            return Ok(now.0);
        }
        let ahead = match (planned, &now.1) {
            (Some(p), Some(tag)) => {
                tag.epoch == p.epoch
                    && tag.generation > p.generation
                    && held_fingerprint(&now.1).is_some()
            }
            _ => false,
        };
        tracing::info!(
            target: "arneb::cluster",
            catalog = %catalog,
            registered = now.0.is_some(),
            ahead,
            "task names a catalog not registered here at the planned version, pulling \
             catalogs"
        );
        // A fresh pull when the one joined fetched before the change (or,
        // ahead, before the coordinator changed the catalog back).
        let pulled = puller.pull_until(|| fits(&held())).await;
        if let Err(e) = pulled {
            tracing::warn!(target: "arneb::cluster", error = %e, "catalog pull failed");
        }
        now = held();
        if fits(&now) {
            return Ok(now.0);
        }
        if let (Some(planned), Some(_)) = (planned, &now.0) {
            return Err(version_mismatch(
                worker_id,
                catalog,
                now.1.as_deref(),
                planned,
            ));
        }
        // Read together, so the generation named is the one it failed at.
        let live = puller.live();
        let (failed, generation) =
            registry.consistent(|| (live.failed_to_build(catalog), live.generation()));
        if failed {
            return Err(format!(
                "catalog '{catalog}' failed to build on worker {worker_id} at generation \
                 {generation}; retry the query"
            ));
        }
        Err(format!(
            "catalog '{catalog}' is not registered on worker {worker_id}"
        ))
    }

    /// Register data sources for a task's plan using actual connectors.
    #[allow(clippy::double_must_use)] // async_recursion emits a bare #[must_use]
    #[async_recursion::async_recursion]
    async fn register(
        &mut self,
        plan: &LogicalPlan,
        ctx: &mut arneb_execution::ExecutionContext,
    ) -> Result<(), String> {
        match plan {
            LogicalPlan::TableScan {
                table,
                schema,
                properties,
                ..
            } => {
                let key = arneb_planner::scan_name(table, properties);
                let scan_ref = self.qualify(table).await;
                let connector_name = scan_ref
                    .catalog
                    .clone()
                    .unwrap_or_else(|| self.catalog_manager.default_catalog().to_owned());

                if let Some(factory) = self.connector(&connector_name).await? {
                    // Surface connector errors to the coordinator instead of
                    // degrading them to a generic "data source not found".
                    let ds = factory
                        .create_data_source(&scan_ref, schema, properties)
                        .await
                        .map_err(|e| format!("failed to create data source for '{key}': {e}"))?;
                    ctx.register_data_source(key, ds);
                }
                Ok(())
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. }
            // A1 map-side fuse puts a PartialAggregate directly over the scan in
            // a SOURCE fragment, so we must recurse through it (and its Final
            // counterpart) to reach the TableScan and register its data source.
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::FinalAggregate { input, .. }
            | LogicalPlan::Distinct { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::ProjectSet { input, .. }
            | LogicalPlan::AssignUniqueId { input, .. }
            | LogicalPlan::Explain { input, .. } => self.register(input, ctx).await,
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::SemiJoin { left, right, .. }
            | LogicalPlan::AntiJoin { left, right, .. }
            | LogicalPlan::Intersect { left, right, .. }
            | LogicalPlan::Except { left, right, .. } => {
                self.register(left, ctx).await?;
                self.register(right, ctx).await
            }
            LogicalPlan::UnionAll { inputs } => {
                for input in inputs {
                    self.register(input, ctx).await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// Why a task cannot scan `catalog` on this worker: its copy is not the
/// version the query was planned with.
fn version_mismatch(
    worker_id: &str,
    catalog: &str,
    held: Option<&arneb_common::CatalogVersion>,
    planned: &arneb_common::CatalogVersion,
) -> String {
    let (held_epoch, held_generation) = held.map_or((0, 0), |h| (h.epoch, h.generation));
    let epochs = if held_epoch == planned.epoch {
        String::new()
    } else {
        format!(
            "; coordinator epoch {held_epoch} here, {} at planning",
            planned.epoch
        )
    };
    format!(
        "catalog '{catalog}' on worker {worker_id} is not the version the query was planned \
         with (worker at generation {held_generation}, query planned at {}{epochs}); retry the \
         query",
        planned.generation
    )
}

/// Flight and spill IPC use one planned schema even when successive batches
/// come from files with different field metadata or list element declarations.
fn exchange_batch(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, ArnebError> {
    if batch.schema_ref() == schema {
        return Ok(batch);
    }

    let (_, mut columns, rows) = batch.into_parts();
    for (column, field) in columns.iter_mut().zip(schema.fields()) {
        let actual = column.data_type();
        let expected = field.data_type();
        if actual == expected {
            continue;
        }

        // Only reconcile representations of the same SQL type. Arrow can
        // otherwise cast even a scalar to a list, hiding a bad plan.
        if !arneb_common::DataType::try_from(actual.clone())
            .is_ok_and(|ty| ArrowDataType::from(ty) == *expected)
        {
            return Err(ExecutionError::InvalidOperation(format!(
                "exchange column '{}': expected {expected}, got {actual}",
                field.name()
            ))
            .into());
        }
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        *column = cast_with_options(column, expected, &strict).map_err(|e| {
            ExecutionError::InvalidOperation(format!(
                "exchange column '{}': cannot cast {actual} to {expected}: {e}",
                field.name()
            ))
        })?;
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options)
        .map_err(|e| ExecutionError::from(e).into())
}

/// exec-memory-accounting D2: drain a finished exchange spill file back through
/// the (tracked) sender in FIFO order — re-reserving best-effort on read-back
/// via `TrackedSender::send`. Extracted from the pumper so the spill-overflow
/// round-trip is unit-testable. Returns `(batches, bytes)`.
///
/// `must_drain` mirrors the main send-loop guard (q21 SF30 silent-truncation
/// fix): when our consumer must drain this output fully, a receiver that closes
/// *during the spill drain* (not just the main loop) is the SAME silent
/// truncation — fail loud. Without `must_drain` (a legitimate LIMIT early-stop
/// or query teardown) the drain stops cleanly. Layer-1 had this hole: the
/// guard lived only in the main loop, so a close during this phase slipped
/// through silently.
async fn drain_spill_to_sender(
    sw: arneb_execution::spill::SpillWriter,
    sender: &arneb_rpc::TrackedSender,
    must_drain: bool,
) -> Result<(usize, usize), String> {
    let spill_batches = sw.num_batches();
    let spill_bytes = sw.bytes_written();
    let sf = sw
        .finish()
        .map_err(|e| format!("exchange spill finish failed: {e}"))?;
    let reader = sf
        .open_reader()
        .map_err(|e| format!("exchange spill read failed: {e}"))?;
    for batch_result in reader {
        let batch = batch_result.map_err(|e| format!("exchange spill read batch failed: {e}"))?;
        if sender.send(batch).await.is_err() {
            if must_drain {
                // q21 SF30 silent-truncation guard (spill-drain phase): a
                // must-drain consumer never legitimately stops mid-stream, so a
                // dropped receiver here means an upstream stall/reset truncated
                // this partition's spilled remainder — fail loud, don't return
                // Ok with the unsent tail silently lost.
                return Err(
                    "consumer dropped receiver during spill drain on a must-drain exchange — \
                     an upstream stall/reset truncated the partition (q21 SF30 silent-truncation \
                     guard)"
                        .to_string(),
                );
            }
            break; // consumer gone — stop cleanly (LIMIT early-stop / teardown)
        }
    }
    Ok((spill_batches, spill_bytes))
}

/// How long the output of a task that several stages read stays.
#[cfg(test)]
mod shared_output_cleanup {
    use super::*;
    use arneb_execution::memory_pool::UnboundedMemoryPool;
    use arneb_rpc::BufferKind;
    use std::time::Duration;

    /// A worker that ran `SELECT 1` for two readers, and drops an output
    /// 500 ms after the last sign of its query.
    async fn worker(broadcast: bool) -> (TaskManager, QueryId, String) {
        let mut tm = TaskManager::new(
            FlightState::new(),
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            Arc::new(UnboundedMemoryPool::new()),
        );
        tm.cleanup_timing = (Duration::from_millis(20), Duration::from_millis(50));
        tm.cleanup_ceiling = Duration::from_millis(500);
        let query_id = QueryId::new();
        let stage_id = arneb_common::StageId(1);
        let task = serde_json::json!({
            "task_id": TaskId { stage_id, partition_id: 0 },
            "stage_id": stage_id,
            "query_id": query_id,
            "plan_json": serde_json::to_string(&LogicalPlan::OneRow).unwrap(),
            "output_partitions": 1,
            "broadcast": broadcast,
            "broadcast_consumers": 2,
            "output_readers": 2,
            "source_exchanges": [],
        });
        tm.handle_task(serde_json::from_value(task).unwrap());
        let key = format!("{query_id}.1.0");
        while tm.flight_state.get_buffer(&key).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        (tm, query_id, key)
    }

    async fn gone(tm: &TaskManager, key: &str) {
        let wait = async {
            while tm.flight_state.get_buffer(key).is_some() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let within = Duration::from_secs(10);
        tokio::time::timeout(within, wait).await.expect("dropped");
        assert_eq!(tm.active_queries(), 0);
    }

    /// The reader of the second copy may come only after a long join: while
    /// a task of the query runs here, the output stays.
    #[tokio::test]
    async fn it_stays_while_the_query_runs() {
        for broadcast in [false, true] {
            let (tm, query_id, key) = worker(broadcast).await;
            let join = tokio::spawn(std::future::pending::<()>());
            assert!(tm.track(query_id, "a long join", join.abort_handle()));
            tokio::time::sleep(Duration::from_millis(1200)).await;
            assert!(tm.flight_state.get_buffer(&key).is_some(), "{broadcast}");
            join.abort();
            TaskManager::untrack(&tm.query_tasks, query_id, "a long join");
            gone(&tm, &key).await;
        }
    }

    /// So does one that somebody reads, however slowly.
    #[tokio::test]
    async fn it_stays_while_it_is_read() {
        let (tm, _, key) = worker(false).await;
        let Some(BufferKind::Shared(buffer)) = tm.flight_state.get_buffer(&key) else {
            panic!("an output with two readers");
        };
        let slow = buffer.subscribe(0, 0).unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(tm.flight_state.get_buffer(&key).is_some());
        // A worker that drains waits for it as well.
        assert_eq!(tm.active_queries(), 1);
        drop(slow);
        gone(&tm, &key).await;
    }

    /// Nobody read it, and the coordinator went away without a word.
    #[tokio::test]
    async fn it_goes_when_the_query_is_gone() {
        let (tm, _, key) = worker(false).await;
        gone(&tm, &key).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int32Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;
    use std::sync::Arc;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }
    fn batch(s: &Arc<Schema>, v: i32) -> RecordBatch {
        RecordBatch::try_new(s.clone(), vec![Arc::new(Int32Array::from(vec![v]))]).unwrap()
    }

    fn manager_with_limit(node: Arc<dyn MemoryPool>, limit: Option<usize>) -> TaskManager {
        TaskManager::new(
            FlightState::new(),
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            node,
        )
        .with_query_memory_limit(limit)
    }

    /// A scan of `cat1.default.users`.
    fn cat1_scan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: arneb_common::types::TableReference {
                catalog: Some("cat1".into()),
                schema: Some("default".into()),
                table: "users".into(),
            },
            schema: vec![],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        }
    }

    /// runtime-config D8: a task naming a catalog this worker does not have
    /// yet pulls the coordinator's set once and retries; when the pull does
    /// not bring it, the error names the catalog and the worker.
    #[tokio::test]
    async fn task_with_unknown_catalog_pulls_once() {
        use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let registry = Arc::new(ConnectorRegistry::new());
        let catalogs = crate::catalogs::LiveCatalogs::new(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            crate::config::StorageConfig::default(),
        );
        let manager = |puller: crate::catalogs::CatalogPuller| {
            TaskManager::new(
                FlightState::new(),
                Arc::new(CatalogManager::new("memory", "default")),
                registry.clone(),
                Arc::new(UnboundedMemoryPool::new()),
            )
            .with_catalog_puller(puller, "w1".into())
        };

        // The pull installs `cat1`: the scan registers after one pull.
        let pulls = Arc::new(AtomicUsize::new(0));
        let (r, n) = (registry.clone(), pulls.clone());
        let puller = crate::catalogs::CatalogPuller::new(catalogs.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let mem = Arc::new(MemoryCatalog::new());
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "users",
                Arc::new(arneb_connectors::memory::MemoryTable::new(vec![], vec![])),
            );
            mem.register_schema("default", schema);
            r.register(
                "cat1",
                Arc::new(MemoryConnectorFactory::new(mem, "default")),
            );
            Box::pin(async { Ok(()) })
        });
        let tm = manager(puller);
        let mut ctx = arneb_execution::ExecutionContext::new();
        tm.register_data_sources(&cat1_scan(), &mut ctx, None)
            .await
            .unwrap();
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
        // Now registered: no further pull.
        tm.register_data_sources(&cat1_scan(), &mut ctx, None)
            .await
            .unwrap();
        assert_eq!(pulls.load(Ordering::SeqCst), 1);

        // A pull that brings nothing: one pull per task, then the error.
        registry.deregister("cat1");
        let pulls = Arc::new(AtomicUsize::new(0));
        let n = pulls.clone();
        let puller = crate::catalogs::CatalogPuller::new(catalogs.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        });
        let tm = manager(puller);
        let two_scans = LogicalPlan::UnionAll {
            inputs: vec![cat1_scan(), cat1_scan()],
        };
        let err = tm
            .register_data_sources(
                &two_scans,
                &mut arneb_execution::ExecutionContext::new(),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err, "catalog 'cat1' is not registered on worker w1");
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
    }

    /// Ruling R12: a worker with no `[[catalogs]]` (its own default is
    /// `memory`) resolves an unqualified or schema-only scan in the
    /// coordinator's pushed default catalog and schema, pulling the set
    /// first when none was applied yet.
    #[tokio::test]
    async fn unqualified_scan_resolves_to_the_pushed_default() {
        use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        // The worker's own memory catalog has no `users` table.
        let own = Arc::new(MemoryCatalog::new());
        own.register_schema(
            "default",
            Arc::new(arneb_connectors::memory::MemorySchema::new()),
        );
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(own, "default")),
        );
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|_| Ok(users_built())),
        );
        let pushed = arneb_rpc::CatalogSet {
            epoch: 4,
            generation: 1,
            catalogs: vec![serde_json::json!({
                "name": "datalake", "type": "hive", "metastore_uri": "h:9083"
            })],
            default_catalog: Some("datalake".into()),
            default_schema: Some("default".into()),
        };
        let pulls = Arc::new(AtomicUsize::new(0));
        let (n, l) = (pulls.clone(), live.clone());
        let puller = crate::catalogs::CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let (l, s) = (l.clone(), pushed.clone());
            Box::pin(async move {
                l.apply_remote(s).await;
                Ok(())
            })
        });
        let tm = worker_tm(registry, puller);
        let scan = |schema: Option<&str>| LogicalPlan::TableScan {
            table: TableReference {
                catalog: None,
                schema: schema.map(Into::into),
                table: "users".into(),
            },
            schema: vec![],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let mut ctx = arneb_execution::ExecutionContext::new();
        tm.register_data_sources(&scan(None), &mut ctx, None)
            .await
            .expect("resolved in the pushed default catalog");
        assert_eq!(pulls.load(Ordering::SeqCst), 1, "pulled once: no set yet");
        assert_eq!(
            live.scan_defaults(),
            ("datalake".to_owned(), "default".to_owned())
        );
        // Synced now: a schema-only scan resolves without another pull.
        tm.register_data_sources(&scan(Some("default")), &mut ctx, None)
            .await
            .expect("schema-only scan in the pushed default catalog");
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
    }

    /// A worker registers the scans below every pass-through node. Broadcast
    /// v2b inlines a probe scan under its join, so a worker fragment can be
    /// `Join(Projection(ProjectSet(TableScan)), ..)`; Window and
    /// AssignUniqueId wrap scans the same way.
    #[tokio::test]
    async fn scans_below_project_set_window_and_assign_unique_id_are_registered() {
        use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        use arneb_planner::{PlanExpr, SrfKind};

        let id = arneb_common::types::ColumnInfo {
            name: "id".into(),
            data_type: arneb_common::types::DataType::Int64,
            nullable: false,
        };
        let mem = Arc::new(MemoryCatalog::new());
        let schema = Arc::new(MemorySchema::new());
        schema.register_table(
            "users",
            Arc::new(arneb_connectors::memory::MemoryTable::new(
                vec![id.clone()],
                vec![],
            )),
        );
        // The join's other side scans a different table, so only the
        // ProjectSet side can register `users`.
        schema.register_table(
            "small",
            Arc::new(arneb_connectors::memory::MemoryTable::new(
                vec![id.clone()],
                vec![],
            )),
        );
        mem.register_schema("default", schema);
        let registry = Arc::new(ConnectorRegistry::new());
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(mem, "default")),
        );
        let tm = TaskManager::new(
            FlightState::new(),
            Arc::new(CatalogManager::new("memory", "default")),
            registry,
            Arc::new(UnboundedMemoryPool::new()),
        );
        let scan_of = |name: &str| LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: vec![id.clone()],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let scan = || scan_of("users");
        let column = PlanExpr::Column {
            index: 0,
            name: "id".into(),
            span: None,
        };
        let project_set = LogicalPlan::rebuild_project_set(
            Box::new(scan()),
            vec![(
                SrfKind::Unnest,
                PlanExpr::Array {
                    elements: vec![column.clone()],
                    element_type: arneb_common::types::DataType::Int64,
                    span: None,
                },
            )],
            vec![arneb_common::types::ColumnInfo {
                name: "unnest".into(),
                data_type: arneb_common::types::DataType::Int64,
                nullable: true,
            }],
        );
        let probe = LogicalPlan::Projection {
            schema: vec![id.clone()],
            exprs: vec![column],
            input: Box::new(project_set),
        };
        let plans = [
            LogicalPlan::Join {
                left: Box::new(probe),
                right: Box::new(scan_of("small")),
                join_type: arneb_sql_parser::ast::JoinType::Inner,
                condition: arneb_planner::JoinCondition::None,
                dynamic_filter_ids: vec![],
            },
            LogicalPlan::Window {
                input: Box::new(scan()),
                functions: vec![],
            },
            LogicalPlan::AssignUniqueId {
                input: Box::new(scan()),
                id_column: "__rowid".into(),
            },
        ];
        for plan in plans {
            let mut ctx = arneb_execution::ExecutionContext::new();
            tm.register_data_sources(&plan, &mut ctx, None)
                .await
                .unwrap();
            ctx.create_physical_plan(&plan)
                .unwrap_or_else(|e| panic!("scan not registered under {plan}: {e}"));
        }
    }

    /// A memory-backed catalog holding `default.users`.
    fn users_built() -> crate::catalogs::BuiltCatalog {
        use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
        let mem = Arc::new(MemoryCatalog::new());
        let schema = Arc::new(MemorySchema::new());
        schema.register_table(
            "users",
            Arc::new(arneb_connectors::memory::MemoryTable::new(vec![], vec![])),
        );
        mem.register_schema("default", schema);
        crate::catalogs::BuiltCatalog {
            provider: mem.clone(),
            connector: Arc::new(MemoryConnectorFactory::new(mem, "default")),
        }
    }

    fn worker_tm(
        registry: Arc<ConnectorRegistry>,
        puller: crate::catalogs::CatalogPuller,
    ) -> TaskManager {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        TaskManager::new(
            FlightState::new(),
            Arc::new(CatalogManager::new("memory", "default")),
            registry,
            Arc::new(UnboundedMemoryPool::new()),
        )
        .with_catalog_puller(puller, "w1".into())
    }

    /// The registry tag a node holds after applying `set`: what a
    /// coordinator serving `set` tags its statements with.
    async fn tag_of(set: arneb_rpc::CatalogSet) -> arneb_common::CatalogVersion {
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|_| Ok(users_built())),
        );
        assert!(live.apply_remote(set).await.applied);
        (*registry.version().unwrap()).clone()
    }

    /// A task scans each catalog only at the version its query was planned
    /// with: a worker holding another version pulls once and runs once it
    /// matches, and fails (without mixing versions) when the pull does not
    /// bring it, also when already past it (round 5: the catalog may have
    /// been changed back). Round 4: a
    /// change to a catalog the task does not scan never fails it.
    #[tokio::test]
    async fn a_task_scans_each_catalog_only_at_its_planned_version() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|_| Ok(users_built())),
        );
        let set = |epoch, generation, cat1: &str, other: &[&str]| {
            arneb_rpc::CatalogSet {
            epoch,
            generation,
            catalogs: std::iter::once(("cat1", cat1))
                .chain(other.iter().map(|name| (*name, "o:9083")))
                .map(|(name, uri)| {
                    serde_json::json!({"name": name, "type": "hive", "metastore_uri": uri})
                })
                .collect(),
            ..Default::default()
        }
        };
        assert!(live.apply_remote(set(9, 3, "h1:9083", &[])).await.applied);
        let at3 = tag_of(set(9, 3, "h1:9083", &[])).await;
        assert_eq!(
            *registry.version().unwrap(),
            at3,
            "worker and coordinator agree"
        );
        let served = Arc::new(std::sync::Mutex::new(set(9, 3, "h1:9083", &[])));
        let pulls = Arc::new(AtomicUsize::new(0));
        let (n, l, s) = (pulls.clone(), live.clone(), served.clone());
        let puller = crate::catalogs::CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let (l, set) = (l.clone(), s.lock().unwrap().clone());
            Box::pin(async move {
                l.apply_remote(set).await;
                Ok(())
            })
        });
        let tm = worker_tm(registry.clone(), puller);
        let run = |planned: &arneb_common::CatalogVersion| {
            let (tm, planned) = (&tm, planned.clone());
            async move {
                tm.register_data_sources(
                    &cat1_scan(),
                    &mut arneb_execution::ExecutionContext::new(),
                    Some(planned),
                )
                .await
            }
        };
        run(&at3).await.expect("same version: runs");
        assert_eq!(pulls.load(Ordering::SeqCst), 0);
        // The coordinator changed cat1 at 4 and this worker missed the push.
        *served.lock().unwrap() = set(9, 4, "h2:9083", &[]);
        let at4 = tag_of(set(9, 4, "h2:9083", &[])).await;
        run(&at4).await.expect("pulled the planned version");
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
        assert_eq!(live.generation(), 4);
        // Round 4: an unrelated catalog created at 5 (applied here) does not
        // fail a task planned at 4 that scans cat1, and needs no pull.
        assert!(
            live.apply_remote(set(9, 5, "h2:9083", &["x"]))
                .await
                .applied
        );
        *served.lock().unwrap() = set(9, 5, "h2:9083", &["x"]);
        run(&at4)
            .await
            .expect("cat1 unchanged since planning: runs");
        assert_eq!(pulls.load(Ordering::SeqCst), 1);
        // Planned at a version of cat1 the pull does not bring: fail, never
        // mix.
        let at6 = tag_of(set(9, 6, "h3:9083", &["x"])).await;
        assert_eq!(
            run(&at6).await.unwrap_err(),
            "catalog 'cat1' on worker w1 is not the version the query was planned with \
             (worker at generation 5, query planned at 6); retry the query"
        );
        assert_eq!(pulls.load(Ordering::SeqCst), 2);
        // Already past the planned set, with another cat1: one pull, which
        // does not bring it back here, so the task fails.
        assert_eq!(
            run(&at3).await.unwrap_err(),
            "catalog 'cat1' on worker w1 is not the version the query was planned with \
             (worker at generation 5, query planned at 3); retry the query"
        );
        assert_eq!(pulls.load(Ordering::SeqCst), 3);
        // Round 5: the coordinator changed cat1 back to the planned spec
        // (gen 7) and this worker missed it: the pull brings it, and the
        // task planned at 3 runs.
        *served.lock().unwrap() = set(9, 7, "h1:9083", &["x"]);
        run(&at3)
            .await
            .expect("cat1 reverted to the planned version: runs");
        assert_eq!(pulls.load(Ordering::SeqCst), 4);
        assert_eq!(live.generation(), 7);
        let other_epoch = run(&tag_of(set(8, 4, "h3:9083", &[])).await)
            .await
            .unwrap_err();
        assert!(
            other_epoch.contains("; coordinator epoch 9 here, 8 at planning)"),
            "{other_epoch}"
        );
        // An untagged task is not checked.
        tm.register_data_sources(
            &cat1_scan(),
            &mut arneb_execution::ExecutionContext::new(),
            None,
        )
        .await
        .unwrap();
    }

    /// Round 6: past the planned set, a task that joins a pull already
    /// running (fetched before the coordinator changed the catalog back)
    /// starts one fresh pull rather than failing on the stale answer.
    #[tokio::test]
    async fn an_ahead_task_does_not_trust_a_pull_older_than_itself() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|_| Ok(users_built())),
        );
        let set = |generation, cat1: &str| arneb_rpc::CatalogSet {
            epoch: 9,
            generation,
            catalogs: vec![serde_json::json!({
                "name": "cat1", "type": "hive", "metastore_uri": cat1
            })],
            ..Default::default()
        };
        let at3 = tag_of(set(3, "h1:9083")).await;
        assert!(live.apply_remote(set(5, "h2:9083")).await.applied);
        let served = Arc::new(std::sync::Mutex::new(set(5, "h2:9083")));
        let pulls = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        let (n, l, s, g) = (pulls.clone(), live.clone(), served.clone(), gate.clone());
        let puller = crate::catalogs::CatalogPuller::new(live.clone(), move || {
            // The set is read when the fetch starts; the first one waits.
            let first = n.fetch_add(1, Ordering::SeqCst) == 0;
            let (l, set, g) = (l.clone(), s.lock().unwrap().clone(), g.clone());
            Box::pin(async move {
                if first {
                    g.notified().await;
                }
                l.apply_remote(set).await;
                Ok(())
            })
        });
        // A heartbeat's pull is under way, with the gen-5 set.
        let running = tokio::spawn({
            let p = puller.clone();
            async move { p.pull().await }
        });
        while pulls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        // The coordinator then changed cat1 back to the planned spec.
        *served.lock().unwrap() = set(7, "h1:9083");
        let tm = worker_tm(registry.clone(), puller);
        let (scan, mut ctx) = (cat1_scan(), arneb_execution::ExecutionContext::new());
        let (ran, ()) = tokio::join!(
            tm.register_data_sources(&scan, &mut ctx, Some(at3)),
            async {
                for _ in 0..20 {
                    tokio::task::yield_now().await;
                }
                gate.notify_one();
            }
        );
        ran.expect("a fresh pull brings the reverted catalog");
        running.await.unwrap().unwrap();
        assert_eq!(pulls.load(Ordering::SeqCst), 2);
        assert_eq!(live.generation(), 7);
    }

    /// Round 4: an unqualified scan of a task resolves in the default
    /// catalog and schema of the set its query was planned against, not in
    /// whatever defaults the worker's live set carries now; the defaults
    /// are part of the registry tag, committed with the catalogs.
    #[tokio::test]
    async fn an_unqualified_scan_resolves_in_the_planned_defaults() {
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|_| Ok(users_built())),
        );
        let set = |generation, default: &str| arneb_rpc::CatalogSet {
            epoch: 9,
            generation,
            catalogs: vec![serde_json::json!({
                "name": "cat1", "type": "hive", "metastore_uri": "h:9083"
            })],
            default_catalog: Some(default.into()),
            default_schema: Some("default".into()),
        };
        assert!(live.apply_remote(set(1, "cat1")).await.applied);
        let planned = (*registry.version().unwrap()).clone();
        assert_eq!(planned.default_catalog, "cat1");
        // The coordinator's default moved to a catalog this worker lacks.
        assert!(live.apply_remote(set(2, "gone")).await.applied);
        assert_eq!(registry.version().unwrap().default_catalog, "gone");
        let puller =
            crate::catalogs::CatalogPuller::new(live.clone(), || Box::pin(async { Ok(()) }));
        let tm = worker_tm(registry, puller);
        let scan = LogicalPlan::TableScan {
            table: TableReference {
                catalog: None,
                schema: None,
                table: "users".into(),
            },
            schema: vec![],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        tm.register_data_sources(
            &scan,
            &mut arneb_execution::ExecutionContext::new(),
            Some(planned),
        )
        .await
        .expect("resolved in the planned default catalog");
        let err = tm
            .register_data_sources(&scan, &mut arneb_execution::ExecutionContext::new(), None)
            .await
            .unwrap_err();
        assert_eq!(err, "catalog 'gone' is not registered on worker w1");
    }

    /// Round 3 (I1): a changed catalog whose rebuild fails on this worker
    /// is not left at its old spec under the new tag. A task planned at
    /// that generation retries the build once and then fails; it never
    /// scans the old connector.
    #[tokio::test]
    async fn a_failed_rebuild_never_serves_the_old_spec_under_the_new_tag() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(|spec| match spec.metastore_uri.as_deref() {
                Some("unreachable:9083") => Err(crate::catalogs::CatalogBuildError::Unreachable(
                    "no route".into(),
                )),
                _ => Ok(users_built()),
            }),
        );
        let set = |generation, uri: &str| arneb_rpc::CatalogSet {
            epoch: 9,
            generation,
            catalogs: vec![serde_json::json!({
                "name": "cat1", "type": "hive", "metastore_uri": uri
            })],
            ..Default::default()
        };
        assert!(live.apply_remote(set(4, "h1:9083")).await.applied);
        assert!(registry.get("cat1").is_some());
        let report = live.apply_remote(set(5, "unreachable:9083")).await;
        assert!(report.applied && report.failed.len() == 1);
        let at5 = (*registry.version().unwrap()).clone();
        assert_eq!((at5.epoch, at5.generation), (9, 5));
        assert!(
            registry.get("cat1").is_none(),
            "the old spec is not served under generation 5"
        );
        let pulls = Arc::new(AtomicUsize::new(0));
        let (n, l) = (pulls.clone(), live.clone());
        let puller = crate::catalogs::CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let l = l.clone();
            Box::pin(async move {
                l.apply_remote(set(5, "unreachable:9083")).await;
                Ok(())
            })
        });
        let tm = worker_tm(registry.clone(), puller);
        let err = tm
            .register_data_sources(
                &cat1_scan(),
                &mut arneb_execution::ExecutionContext::new(),
                Some(tag_of(set(5, "unreachable:9083")).await),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err,
            "catalog 'cat1' failed to build on worker w1 at generation 5; retry the query"
        );
        assert_eq!(pulls.load(Ordering::SeqCst), 1, "one rebuild attempt");
        assert!(registry.get("cat1").is_none());
    }

    /// Ruling R8: `cat1` failed to build at generation 5; once its backend
    /// is reachable, a task's pull-once fetches the same set (same epoch
    /// and generation), rebuilds `cat1` and the scan registers.
    #[tokio::test]
    async fn failed_build_is_installed_by_the_task_pull_once_reachable() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        let reachable = Arc::new(AtomicBool::new(false));
        let r = reachable.clone();
        let live = crate::catalogs::LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            Box::new(move |_| {
                if r.load(Ordering::SeqCst) {
                    Ok(users_built())
                } else {
                    Err(crate::catalogs::CatalogBuildError::Unreachable(
                        "down".into(),
                    ))
                }
            }),
        );
        let held = arneb_rpc::CatalogSet {
            epoch: 9,
            generation: 5,
            catalogs: vec![serde_json::json!({
                "name": "cat1", "type": "hive", "metastore_uri": "h:9083"
            })],
            ..Default::default()
        };
        assert!(live.apply_remote(held.clone()).await.applied);
        assert!(live.has_failed_builds());
        assert_eq!(live.generation(), 5);

        let pulls = Arc::new(AtomicUsize::new(0));
        let (n, l) = (pulls.clone(), live.clone());
        let puller = crate::catalogs::CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let (l, s) = (l.clone(), held.clone());
            Box::pin(async move {
                l.apply_remote(s).await;
                Ok(())
            })
        });
        let tm = worker_tm(registry, puller);
        // Still down: the task fails naming the catalog and the failure.
        let err = tm
            .register_data_sources(
                &cat1_scan(),
                &mut arneb_execution::ExecutionContext::new(),
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err,
            "catalog 'cat1' failed to build on worker w1 at generation 5; retry the query"
        );
        // Reachable: the next task's pull rebuilds it.
        reachable.store(true, Ordering::SeqCst);
        tm.register_data_sources(
            &cat1_scan(),
            &mut arneb_execution::ExecutionContext::new(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(pulls.load(Ordering::SeqCst), 2);
        assert!(!live.has_failed_builds());
        assert_eq!(live.generation(), 5);
    }

    /// A task that joins a pull already running (whose fetch predates
    /// `cat1`) and still misses `cat1` starts one fresh pull, which brings it.
    #[tokio::test]
    async fn task_joining_a_stale_pull_starts_a_fresh_one() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registry = Arc::new(ConnectorRegistry::new());
        let live = crate::catalogs::LiveCatalogs::new(
            Arc::new(CatalogManager::new("memory", "default")),
            registry.clone(),
            crate::config::StorageConfig::default(),
        );
        let gate = Arc::new(tokio::sync::Notify::new());
        let pulls = Arc::new(AtomicUsize::new(0));
        let (n, g, r) = (pulls.clone(), gate.clone(), registry.clone());
        let puller = crate::catalogs::CatalogPuller::new(live, move || {
            let nth = n.fetch_add(1, Ordering::SeqCst);
            let (g, r) = (g.clone(), r.clone());
            Box::pin(async move {
                if nth == 0 {
                    // The heartbeat's pull: fetched before cat1 existed.
                    g.notified().await;
                } else {
                    r.register("cat1", users_built().connector);
                }
                Ok(())
            })
        });
        let heartbeat_pull = {
            let p = puller.clone();
            tokio::spawn(async move { p.pull().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let tm = worker_tm(registry, puller);
        let task = tokio::spawn(async move {
            tm.register_data_sources(
                &cat1_scan(),
                &mut arneb_execution::ExecutionContext::new(),
                None,
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(pulls.load(Ordering::SeqCst), 1, "the task joined");
        gate.notify_one();
        heartbeat_pull.await.unwrap().unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(pulls.load(Ordering::SeqCst), 2, "one fresh pull");
    }

    /// admission-control D1: each query gets its own pool on the node; one
    /// query over its limit fails while another keeps reserving, tasks of
    /// the same query share a pool, and the node returns to its baseline
    /// once the query's reservations are gone.
    #[test]
    fn query_pools_are_per_query_and_released() {
        use arneb_execution::memory_pool::{GreedyMemoryPool, MemoryConsumer};
        let node: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10_000));
        let tm = manager_with_limit(Arc::clone(&node), Some(1_000));
        let (q1, q2) = (QueryId::new(), QueryId::new());

        let pool_q1 = tm.query_pool(q1);
        let mut r1 = MemoryConsumer::new("q1-op").register(Arc::clone(&pool_q1));
        r1.try_grow(900).unwrap();
        let err = r1.try_grow(200).unwrap_err();
        assert!(matches!(
            err,
            arneb_common::error::ExecutionError::ResourceExhausted(_)
        ));

        // A second task of q1 shares q1's budget.
        let mut r1b = MemoryConsumer::new("q1-op2").register(tm.query_pool(q1));
        assert!(r1b.try_grow(200).is_err());

        // q2 is unaffected by q1 being at its limit.
        let mut r2 = MemoryConsumer::new("q2-op").register(tm.query_pool(q2));
        r2.try_grow(900).unwrap();
        assert_eq!(node.reserved(), 1_800);
        assert_eq!(tm.live_query_pools(), 2);

        drop((r1, r1b, pool_q1));
        assert_eq!(node.reserved(), 900);
        assert_eq!(tm.live_query_pools(), 1);
        drop(r2);
        assert_eq!(node.reserved(), 0);
        assert_eq!(tm.live_query_pools(), 0);
    }

    /// worker-graceful-drain: `release_query` tears a finished query down
    /// like a cancel, and `active_queries` counts what is left.
    #[tokio::test]
    async fn release_query_drops_the_query_and_active_queries_counts_the_rest() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let (q, other) = (QueryId::new(), QueryId::new());
        let sleeper = || tokio::spawn(tokio::time::sleep(std::time::Duration::from_secs(600)));
        let (body, survivor) = (sleeper(), sleeper());
        let key = format!("{q}.1.0");
        tm.flight_state.register_broadcast_buffer(
            key.clone(),
            Arc::new(arneb_rpc::BroadcastOutputBuffer::new(schema())),
        );
        tm.track(q, &key, body.abort_handle());
        tm.track(other, &format!("{other}.1.0"), survivor.abort_handle());
        assert_eq!(tm.active_queries(), 2);

        assert_eq!(tm.release_query(q), 1);
        assert!(body.await.unwrap_err().is_cancelled());
        assert!(tm.flight_state.get_buffer(&key).is_none());
        assert_eq!(tm.active_queries(), 1);
        assert_eq!(tm.release_query(q), 0);
        assert_eq!(tm.release_query(other), 1);
        assert_eq!(tm.active_queries(), 0);
    }

    /// #181: after a coordinator restart only the queries of the replaced
    /// epoch whose tasks have all finished are released; a running task, a
    /// query of the current epoch and an untagged query keep waiting for
    /// the coordinator.
    #[tokio::test]
    async fn release_abandoned_takes_only_finished_queries_of_an_older_epoch() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let done = || tokio::spawn(async {});
        let sleeper = || tokio::spawn(tokio::time::sleep(std::time::Duration::from_secs(600)));
        let (old_done, old_running, current, untagged) = (
            QueryId::new(),
            QueryId::new(),
            QueryId::new(),
            QueryId::new(),
        );
        let old_done_key = format!("{old_done}.1.0");
        tm.flight_state.register_broadcast_buffer(
            old_done_key.clone(),
            Arc::new(arneb_rpc::BroadcastOutputBuffer::new(schema())),
        );
        let finished = done();
        tm.track_with_epoch(old_done, &old_done_key, finished.abort_handle(), Some(1));
        finished.await.unwrap();
        // One task finished, one still running.
        let (f, r) = (done(), sleeper());
        tm.track_with_epoch(
            old_running,
            &format!("{old_running}.1.0"),
            f.abort_handle(),
            Some(1),
        );
        tm.track_with_epoch(
            old_running,
            &format!("{old_running}.2.0"),
            r.abort_handle(),
            Some(1),
        );
        f.await.unwrap();
        let c = done();
        tm.track_with_epoch(
            current,
            &format!("{current}.1.0"),
            c.abort_handle(),
            Some(2),
        );
        let u = done();
        tm.track_with_epoch(
            untagged,
            &format!("{untagged}.1.0"),
            u.abort_handle(),
            Some(0),
        );
        let _ = (c.await, u.await);
        assert_eq!(tm.active_queries(), 4);

        // The coordinator still answers with the epoch that planned them.
        assert_eq!(tm.release_abandoned(|_| false), 0);
        assert_eq!(tm.active_queries(), 4);

        // It restarted: epoch 1 is replaced, 2 answers now.
        let replaced = |epoch| epoch == 1;
        assert_eq!(tm.release_abandoned(replaced), 1);
        assert!(tm.flight_state.get_buffer(&old_done_key).is_none());
        assert_eq!(tm.active_queries(), 3);
        assert!(!r.is_finished(), "a running task is left alone");

        r.abort();
        let _ = r.await;
        assert_eq!(tm.release_abandoned(replaced), 1);
        assert_eq!(tm.active_queries(), 2);
    }

    /// admission-control D4: `cancel_query` aborts every tracked task body
    /// and pumper of the query, marks and removes its buffers, and leaves
    /// other queries alone. A repeat is a no-op.
    #[tokio::test]
    async fn cancel_query_aborts_tasks_and_removes_buffers() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let (q, other) = (QueryId::new(), QueryId::new());
        let sleeper = || tokio::spawn(tokio::time::sleep(std::time::Duration::from_secs(600)));

        let (body, pumper, survivor) = (sleeper(), sleeper(), sleeper());
        let key = format!("{q}.1.0");
        let buf = OutputBuffer::single(4, schema());
        let failure = buf.failure_handle();
        tm.flight_state
            .register_partitioned_buffer(key.clone(), buf);
        tm.task_statuses
            .write()
            .unwrap()
            .insert(key.clone(), TaskStatus::Running);
        tm.track(q, &key, body.abort_handle());
        tm.track(q, &key, pumper.abort_handle());
        tm.track(other, &format!("{other}.1.0"), survivor.abort_handle());

        assert_eq!(tm.cancel_query(q), 1);
        assert!(body.await.unwrap_err().is_cancelled());
        assert!(pumper.await.unwrap_err().is_cancelled());
        assert!(tm.flight_state.get_buffer(&key).is_none());
        assert!(tm.task_status(&key).is_none());
        assert_eq!(
            failure.lock().unwrap().as_ref().map(|f| f.message()),
            Some("query cancelled")
        );

        assert_eq!(tm.cancel_query(q), 0);
        assert!(!survivor.is_finished());
        assert_eq!(tm.cancel_query(other), 1);
    }

    /// #150 review: a cancel that lands after a task registered its output
    /// buffer but before its pumpers are tracked finds nothing to fail (the
    /// buffer was not there yet). Tracking the pumpers then fails and
    /// unregisters the buffer, so a consumer that already took a receiver
    /// reads an error, and a later `do_get` finds no buffer: never a clean
    /// EOF.
    #[tokio::test]
    async fn cancel_between_buffer_registration_and_pumper_tracking_fails_the_buffer() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let q = QueryId::new();
        let key = format!("{q}.1.0");

        // Cancel wins the race: it finds no tracked task and no buffer, and
        // only leaves a tombstone.
        assert_eq!(tm.cancel_query(q), 0);

        // The task body then registers its buffer and spawns a pumper.
        let mut buf = OutputBuffer::single(4, schema());
        let senders = buf.take_senders();
        let failure = buf.failure_handle();
        let mut receiver = buf.take_receiver(0).unwrap();
        tm.flight_state
            .register_partitioned_buffer(key.clone(), buf);
        let pumper = tokio::spawn(async move {
            let _senders = senders;
            tokio::time::sleep(std::time::Duration::from_secs(600)).await;
        });

        let err = tm
            .track_pumpers(q, &key, &[pumper.abort_handle()], &failure)
            .unwrap_err();
        assert_eq!(err.message(), "query cancelled");
        assert!(pumper.await.unwrap_err().is_cancelled());
        assert!(tm.flight_state.get_buffer(&key).is_none());
        // The consumer sees end of data, then the recorded failure.
        assert!(receiver.recv().await.is_none());
        assert_eq!(
            failure.lock().unwrap().as_ref().map(|f| f.message()),
            Some("query cancelled")
        );

        // A query that was not cancelled tracks its pumpers normally.
        let other = QueryId::new();
        let live = tokio::spawn(tokio::time::sleep(std::time::Duration::from_secs(600)));
        let other_failure = Mutex::new(None);
        tm.track_pumpers(
            other,
            &format!("{other}.1.0"),
            &[live.abort_handle()],
            &other_failure,
        )
        .unwrap();
        assert!(other_failure.lock().unwrap().is_none());
        assert_eq!(tm.cancel_query(other), 1);
        assert!(live.await.unwrap_err().is_cancelled());
    }

    fn descriptor(query_id: QueryId) -> TaskDescriptor {
        TaskDescriptor {
            task_id: TaskId {
                stage_id: arneb_common::StageId(1),
                partition_id: 0,
            },
            stage_id: arneb_common::StageId(1),
            query_id,
            // Never deserialized when the task is refused; a task that does
            // run fails on it and leaves a `Failed` status behind.
            plan_json: "not a plan".into(),
            output_partitions: 1,
            pending_dynamic_filters: Vec::new(),
            output_hash_columns: Vec::new(),
            broadcast: false,
            broadcast_consumers: 0,
            output_readers: 1,
            source_exchanges: Vec::new(),
            scan_task_count: 1,
            must_drain: false,
            write: None,
            catalog_version: None,
            dynamic_filtering: None,
        }
    }

    /// #534: the coordinator's per-query value wins over the worker's own
    /// setting either way, so workers with different environments cannot
    /// disagree on whether a filter is waited for and published.
    #[test]
    fn task_dynamic_filtering_follows_the_coordinator() {
        let mut d = descriptor(QueryId::new());
        d.dynamic_filtering = Some(true);
        assert!(task_dynamic_filtering(&d, || false));
        d.dynamic_filtering = Some(false);
        assert!(!task_dynamic_filtering(&d, || true));
        d.dynamic_filtering = None;
        assert!(task_dynamic_filtering(&d, || true));
        assert!(!task_dynamic_filtering(&d, || false));
    }

    /// A worker serving Flight on a free port, running a broadcast task that
    /// scans `rows` ids for `consumers` consumer tasks. Returns the worker,
    /// its address and the key of the task's buffer.
    async fn broadcast_worker(rows: i32, consumers: u32) -> (TaskManager, String, String) {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let pool = Arc::new(UnboundedMemoryPool::new());
        worker_running("SELECT id FROM t", rows, pool, |task| {
            task.broadcast = true;
            task.broadcast_consumers = consumers;
        })
        .await
    }

    /// A worker serving Flight on a free port whose `memory.default.t`
    /// holds the ids `0..rows` in batches of 1,000, running `sql` as a task
    /// that `set` completes, with a 50 ms cleanup poll and a 300 ms resume
    /// grace. Returns the worker, its address and the key of the task's
    /// buffer.
    async fn worker_running(
        sql: &str,
        rows: i32,
        pool: Arc<dyn MemoryPool>,
        set: impl FnOnce(&mut TaskDescriptor),
    ) -> (TaskManager, String, String) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };

        let batches = (0..rows)
            .step_by(1_000)
            .map(|from| {
                let ids = Int32Array::from_iter_values(from..rows.min(from + 1_000));
                RecordBatch::try_new(schema(), vec![Arc::new(ids)]).unwrap()
            })
            .collect();
        let table = Arc::new(MemoryTable::new(
            vec![arneb_common::types::ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            batches,
        ));
        let mem_schema = Arc::new(MemorySchema::new());
        mem_schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", mem_schema);
        let cm = Arc::new(CatalogManager::new("memory", "default"));
        cm.register_catalog("memory", catalog.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        let statement = arneb_sql_parser::parse(sql).unwrap();
        let plan = arneb_planner::QueryPlanner::new(&cm)
            .plan_statement(&statement)
            .await
            .unwrap();

        let mut state = FlightState::new();
        let tm = TaskManager::new(state.clone(), cm, Arc::new(registry), pool).with_cleanup_timing(
            std::time::Duration::from_millis(50),
            std::time::Duration::from_millis(300),
        );
        let for_status = tm.clone();
        state.set_task_status_callback(Arc::new(move |id| for_status.task_status_as_response(id)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));

        let q = QueryId::new();
        let mut task = descriptor(q);
        task.plan_json = serde_json::to_string(&plan).unwrap();
        set(&mut task);
        tm.handle_task(task);
        (tm, addr, format!("{q}.1.0"))
    }

    /// Read consumer `consumer`'s ticket of broadcast `key` to the end.
    async fn read_broadcast(addr: &str, key: &str, consumer: usize) -> usize {
        let mut stream = arneb_rpc::ExchangeClient::new(addr)
            .fetch_partition(key, consumer)
            .await
            .unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        rows
    }

    /// Poll `done` every 20 ms for up to `within`.
    async fn eventually(within: std::time::Duration, done: impl Fn() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        while tokio::time::Instant::now() < deadline {
            if done() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        done()
    }

    /// #181: once every expected consumer has read a broadcast buffer to
    /// the end, the cleanup frees it and the query leaves this worker,
    /// without a `release_query`. Until the last consumer has, it stays,
    /// and the consumers that are done can still resume a read.
    #[tokio::test]
    async fn broadcast_buffer_is_freed_once_every_consumer_read_it() {
        let (tm, addr, key) = broadcast_worker(10_000, 2).await;
        assert_eq!(read_broadcast(&addr, &key, 0).await, 10_000);
        assert_eq!(read_broadcast(&addr, &key, 0).await, 10_000, "re-read");

        // Well past the poll and the grace: consumer 1 has not read it.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(tm.flight_state.get_buffer(&key).is_some());
        assert_eq!(tm.active_queries(), 1);

        assert_eq!(read_broadcast(&addr, &key, 1).await, 10_000);
        assert!(
            eventually(std::time::Duration::from_secs(10), || tm
                .flight_state
                .get_buffer(&key)
                .is_none())
            .await,
            "the buffer was not freed"
        );
        assert_eq!(tm.active_queries(), 0);
        assert!(tm.task_status(&key).is_none());
    }

    /// #181: a draining worker whose only query is a broadcast its
    /// consumers have read ends the drain without a `release_query`, long
    /// before the drain timeout.
    #[tokio::test]
    async fn draining_worker_exits_once_its_broadcast_is_consumed() {
        let (tm, addr, key) = broadcast_worker(1_000, 1).await;
        assert!(
            eventually(std::time::Duration::from_secs(10), || tm.active_queries()
                == 1)
            .await
        );
        let timeout = std::time::Duration::from_secs(60);
        let started = tokio::time::Instant::now();
        let drained = tokio::spawn({
            let tm = tm.clone();
            async move {
                crate::drain::wait_until_idle(
                    || tm.active_queries(),
                    || false,
                    std::time::Duration::ZERO,
                    timeout,
                    std::time::Duration::from_millis(20),
                )
                .await
            }
        });
        assert_eq!(read_broadcast(&addr, &key, 0).await, 1_000);
        assert!(matches!(
            drained.await.unwrap(),
            crate::drain::DrainOutcome::Idle
        ));
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        assert!(tm.flight_state.get_buffer(&key).is_none());
    }

    /// The ids that reader `reader` of a shared output gets for `partition`
    /// of `partitions`, in order, or the error of its stream.
    async fn read_shared(
        addr: &str,
        key: &str,
        (reader, partition, partitions): (usize, usize, usize),
    ) -> Result<Vec<i32>, String> {
        let ticket = reader * partitions + partition;
        let mut stream = arneb_rpc::ExchangeClient::new(addr)
            .fetch_partition(key, ticket)
            .await
            .map_err(|e| e.to_string())?;
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| e.to_string())?;
            let column = batch.column(0).as_any().downcast_ref::<Int32Array>();
            ids.extend_from_slice(column.unwrap().values());
        }
        Ok(ids)
    }

    /// The ids of every partition, which must be all of `0..rows` once.
    async fn read_all_shared(
        addr: &str,
        key: &str,
        reader: usize,
        partitions: usize,
        rows: i32,
    ) -> Vec<Vec<i32>> {
        let mut parts = Vec::new();
        for partition in 0..partitions {
            let ids = read_shared(addr, key, (reader, partition, partitions)).await;
            parts.push(ids.unwrap());
        }
        let mut all = parts.concat();
        all.sort_unstable();
        assert!(all.into_iter().eq(0..rows), "reader {reader}");
        parts
    }

    /// Wait until the task has written all of its output.
    async fn completed(tm: &TaskManager, key: &str) {
        let done = || matches!(tm.task_status(key), Some(TaskStatus::Finished));
        let within = std::time::Duration::from_secs(20);
        assert!(eventually(within, done).await, "{:?}", tm.task_status(key));
    }

    /// shared-stages: every reader of an output that several stages read gets
    /// every partition from the first row. The task ends before anybody has
    /// read a row, so no reader waits for another one.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_reader_of_a_shared_output_gets_all_of_it() {
        use arneb_execution::memory_pool::GreedyMemoryPool;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let (tm, addr, key) =
            worker_running("SELECT id FROM t", 200_000, Arc::clone(&pool), |task| {
                task.output_partitions = 3;
                task.output_hash_columns = vec![0];
                task.output_readers = 2;
            })
            .await;
        completed(&tm, &key).await;
        assert!(pool.reserved() >= 800_000, "{} bytes", pool.reserved());

        let first = read_all_shared(&addr, &key, 0, 3, 200_000).await;
        assert!(first.iter().all(|part| !part.is_empty()));
        // The second reader is slow: the output is still there, unchanged.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(tm.active_queries(), 1);
        assert_eq!(read_all_shared(&addr, &key, 1, 3, 200_000).await, first);

        // Nothing is left once both have read it.
        let within = std::time::Duration::from_secs(10);
        assert!(eventually(within, || tm.active_queries() == 0).await);
        assert!(tm.flight_state.get_buffer(&key).is_none());
        assert!(eventually(within, || pool.reserved() == 0).await);
    }

    /// An output with one partition is shared as well.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shared_output_of_one_partition_is_read_by_all() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let pool = Arc::new(UnboundedMemoryPool::new());
        let (tm, addr, key) = worker_running("SELECT id FROM t", 5_000, pool, |task| {
            task.output_readers = 3;
        })
        .await;
        for reader in [2, 0] {
            read_all_shared(&addr, &key, reader, 1, 5_000).await;
        }
        // One of the three has read nothing yet.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(tm.flight_state.get_buffer(&key).is_some());
        read_all_shared(&addr, &key, 1, 1, 5_000).await;
        let within = std::time::Duration::from_secs(10);
        assert!(eventually(within, || tm.active_queries() == 0).await);
    }

    /// An output that does not fit in the pool goes to disk. The task still
    /// ends without a reader, readers at the same time and one after the
    /// other get all rows, and the files are gone at the end.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shared_output_without_room_goes_to_disk() {
        use arneb_execution::memory_pool::GreedyMemoryPool;
        use arneb_execution::spill::live_spill_bytes;
        const ROWS: i32 = 2_000_000;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let (tm, addr, key) = worker_running("SELECT id FROM t", ROWS, Arc::clone(&pool), |task| {
            task.output_partitions = 2;
            task.output_hash_columns = vec![0];
            task.output_readers = 3;
        })
        .await;
        completed(&tm, &key).await;
        assert!(live_spill_bytes() > 0, "8 MB of ids in a pool of 1 MiB");

        let (a, b) = tokio::join!(
            read_all_shared(&addr, &key, 0, 2, ROWS),
            read_all_shared(&addr, &key, 1, 2, ROWS)
        );
        assert_eq!(a, b);
        assert_eq!(read_all_shared(&addr, &key, 2, 2, ROWS).await, a);

        let within = std::time::Duration::from_secs(10);
        assert!(eventually(within, || tm.active_queries() == 0).await);
        assert!(eventually(within, || pool.reserved() == 0).await);
        assert!(eventually(within, || live_spill_bytes() == 0).await);
    }

    /// A query that ends early frees what is kept, in memory and on disk.
    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_query_frees_its_shared_output() {
        use arneb_execution::memory_pool::GreedyMemoryPool;
        use arneb_execution::spill::live_spill_bytes;
        for bytes in [1 << 20, 1 << 30] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
            let mut query = None;
            let (tm, addr, key) =
                worker_running("SELECT id FROM t", 1_000_000, Arc::clone(&pool), |task| {
                    task.output_readers = 2;
                    query = Some(task.query_id);
                })
                .await;
            completed(&tm, &key).await;
            read_all_shared(&addr, &key, 0, 1, 1_000_000).await;
            assert!(pool.reserved() > 0);
            tm.cancel_query(query.unwrap());
            let within = std::time::Duration::from_secs(10);
            assert!(eventually(within, || pool.reserved() == 0).await);
            assert!(eventually(within, || live_spill_bytes() == 0).await);
            assert!(tm.flight_state.get_buffer(&key).is_none());
        }
    }

    /// A task that fails near its end fails every reader of every partition,
    /// also one that comes later: nobody takes the rows before the failure
    /// for the whole output.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failure_reaches_every_reader_of_a_shared_output() {
        use arneb_execution::memory_pool::GreedyMemoryPool;
        for bytes in [1 << 20, 1 << 30] {
            let pool = Arc::new(GreedyMemoryPool::new(bytes));
            let sql = "SELECT CAST(id + 0 / (999000 - id) AS INTEGER) FROM t";
            let (_tm, addr, key) = worker_running(sql, 1_000_000, pool, |task| {
                task.output_partitions = 2;
                task.output_hash_columns = vec![0];
                task.output_readers = 2;
            })
            .await;
            let first = tokio::join!(
                read_shared(&addr, &key, (0, 0, 2)),
                read_shared(&addr, &key, (0, 1, 2))
            );
            let later = tokio::join!(
                read_shared(&addr, &key, (1, 0, 2)),
                read_shared(&addr, &key, (1, 1, 2))
            );
            for read in [first.0, first.1, later.0, later.1] {
                let error = read.map(|ids| ids.len()).unwrap_err();
                assert!(error.contains("ivision by zero"), "{error}");
            }
        }
    }

    /// Several consumers can read a broadcast output already; readers in
    /// several stages are only more of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shared_broadcast_waits_for_the_consumers_of_every_reader() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let pool = Arc::new(UnboundedMemoryPool::new());
        let (tm, addr, key) = worker_running("SELECT id FROM t", 10_000, pool, |task| {
            task.broadcast = true;
            task.broadcast_consumers = 4;
            task.output_readers = 2;
        })
        .await;
        for consumer in [3, 0, 1] {
            assert_eq!(read_broadcast(&addr, &key, consumer).await, 10_000);
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(tm.flight_state.get_buffer(&key).is_some());
        assert_eq!(read_broadcast(&addr, &key, 2).await, 10_000);
        let within = std::time::Duration::from_secs(10);
        assert!(eventually(within, || tm.active_queries() == 0).await);
    }

    /// #145: a cancel that reaches the worker before the query's task is
    /// submitted leaves a tombstone, so the late `submit_task` does not run
    /// the task (which would otherwise hold its pool until the 600 s
    /// cleanup ceiling).
    #[tokio::test]
    async fn cancel_before_submit_refuses_the_late_task() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let (q, other) = (QueryId::new(), QueryId::new());

        assert_eq!(tm.cancel_query(q), 0);
        tm.handle_task(descriptor(q));
        tm.handle_task(descriptor(other));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let key = format!("{q}.1.0");
        assert!(tm.task_status(&key).is_none(), "cancelled task ran");
        assert!(tm.flight_state.get_buffer(&key).is_none());
        assert!(tm.df_collector(q, descriptor(q).task_id).is_none());
        assert!(!tm.query_tasks.lock().unwrap().running.contains_key(&q));
        // Another query is unaffected: it ran (and failed on its plan).
        assert!(matches!(
            tm.task_status(&format!("{other}.1.0")),
            Some(TaskStatus::Failed(_))
        ));
    }

    /// A submission sent again because its answer was lost does not start the
    /// task a second time, whether the first is still running or has ended.
    #[tokio::test]
    async fn a_task_submitted_twice_runs_once() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let tm = manager_with_limit(Arc::new(UnboundedMemoryPool::new()), None);
        let q = QueryId::new();
        let started = |tm: &TaskManager| {
            let tasks = tm.query_tasks.lock().unwrap();
            tasks.running[&q].values().map(Vec::len).sum::<usize>()
        };
        tm.handle_task(descriptor(q));
        tm.handle_task(descriptor(q));
        assert_eq!(started(&tm), 1);

        let key = format!("{q}.1.0");
        let failed = || matches!(tm.task_status(&key), Some(TaskStatus::Failed(_)));
        assert!(eventually(std::time::Duration::from_secs(10), failed).await);
        tm.handle_task(descriptor(q));
        assert_eq!(started(&tm), 1);
        assert!(failed());
    }

    /// Tombstones expire, and their number is bounded.
    #[test]
    fn tombstones_are_bounded() {
        let mut tasks = QueryTasks::default();
        let t0 = std::time::Instant::now();
        let at = |i: usize| t0 + std::time::Duration::from_micros(i as u64);
        let first = QueryId::new();
        tasks.tombstone(first, at(0));
        for i in 1..MAX_TOMBSTONES {
            tasks.tombstone(QueryId::new(), at(i));
        }
        let now = at(MAX_TOMBSTONES);
        assert!(tasks.is_cancelled(first, now));
        tasks.tombstone(QueryId::new(), now);
        assert_eq!(tasks.cancelled.len(), MAX_TOMBSTONES);
        assert!(!tasks.is_cancelled(first, now), "oldest tombstone evicted");

        let later = now + TOMBSTONE_TTL + std::time::Duration::from_secs(1);
        let q = QueryId::new();
        tasks.tombstone(q, later);
        assert_eq!(tasks.cancelled.len(), 1, "expired tombstones pruned");
        assert!(tasks.is_cancelled(q, later));
        assert!(!tasks.is_cancelled(q, later + TOMBSTONE_TTL));
    }

    /// #145 / admission-control D3 through a real worker: a task over its
    /// per-query limit fails, and a consumer reading its output over Flight
    /// gets `ResourceExhausted` from the status code (not from the text).
    #[tokio::test]
    async fn worker_memory_limit_failure_reaches_the_consumer_typed() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arneb_execution::memory_pool::GreedyMemoryPool;

        let ids = Int32Array::from((0..10_000).collect::<Vec<_>>());
        let rows = RecordBatch::try_new(schema(), vec![Arc::new(ids)]).unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![arneb_common::types::ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            vec![rows],
        ));
        let mem_schema = Arc::new(MemorySchema::new());
        mem_schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", mem_schema);
        let cm = Arc::new(CatalogManager::new("memory", "default"));
        cm.register_catalog("memory", catalog.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );

        // A global aggregate cannot spill, so it has to fail past the limit
        // (a spilled GROUP BY forces small partitions through and succeeds).
        let statement = arneb_sql_parser::parse("SELECT array_agg(id) FROM t").unwrap();
        let plan = arneb_planner::QueryPlanner::new(&cm)
            .plan_statement(&statement)
            .await
            .unwrap();

        let mut state = FlightState::new();
        let tm = TaskManager::new(
            state.clone(),
            cm,
            Arc::new(registry),
            Arc::new(GreedyMemoryPool::new(1 << 30)),
        )
        .with_query_memory_limit(Some(1024));
        let for_status = tm.clone();
        state.set_task_status_callback(Arc::new(move |id| for_status.task_status_as_response(id)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));

        let q = QueryId::new();
        let mut task = descriptor(q);
        task.plan_json = serde_json::to_string(&plan).unwrap();
        tm.handle_task(task);

        let err = match arneb_rpc::ExchangeClient::new(&addr)
            .fetch_partition(&format!("{q}.1.0"), 0)
            .await
        {
            Err(e) => e,
            Ok(mut stream) => loop {
                match stream.next().await {
                    Some(Ok(_)) => continue,
                    Some(Err(arneb_common::error::ArnebError::Execution(e))) => break e,
                    other => panic!("expected an execution error, got {other:?}"),
                }
            },
        };
        assert!(
            matches!(
                err,
                arneb_common::error::ExecutionError::ResourceExhausted(_)
            ),
            "expected ResourceExhausted, got {err:?}"
        );
        assert!(err.to_string().contains("memory limit"), "{err}");
    }

    /// #279: a failed task reports itself to the coordinator right away,
    /// with its class, without waiting for a consumer to read its output.
    #[tokio::test]
    async fn a_failed_task_reports_to_the_coordinator_with_its_class() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arneb_execution::memory_pool::GreedyMemoryPool;

        let ids = Int32Array::from((0..10_000).collect::<Vec<_>>());
        let rows = RecordBatch::try_new(schema(), vec![Arc::new(ids)]).unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![arneb_common::types::ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            vec![rows],
        ));
        let mem_schema = Arc::new(MemorySchema::new());
        mem_schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", mem_schema);
        let cm = Arc::new(CatalogManager::new("memory", "default"));
        cm.register_catalog("memory", catalog.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        // A global aggregate cannot spill, so it has to fail past the limit
        // (a spilled GROUP BY forces small partitions through and succeeds).
        let statement = arneb_sql_parser::parse("SELECT array_agg(id) FROM t").unwrap();
        let plan = arneb_planner::QueryPlanner::new(&cm)
            .plan_statement(&statement)
            .await
            .unwrap();

        // The coordinator: a Flight server that records failure reports.
        let (tx, mut reports) = tokio::sync::mpsc::unbounded_channel();
        let mut coord = FlightState::new();
        coord.set_task_failure_callback(Arc::new(move |report| {
            let _ = tx.send(report);
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coord_addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, coord));

        let tm = TaskManager::with_admission_gate(
            FlightState::new(),
            cm,
            Arc::new(registry),
            Arc::new(GreedyMemoryPool::new(1 << 30)),
            None,
            Some(coord_addr),
        )
        .with_query_memory_limit(Some(1024));
        let q = QueryId::new();
        let mut task = descriptor(q);
        task.plan_json = serde_json::to_string(&plan).unwrap();
        tm.handle_task(task);

        // No consumer ever reads the task's output.
        let report = tokio::time::timeout(std::time::Duration::from_secs(10), reports.recv())
            .await
            .expect("the failure is reported without a consumer")
            .unwrap();
        assert_eq!(report.query_id, q);
        assert!(
            report.task_id.starts_with(&q.to_string()),
            "{}",
            report.task_id
        );
        assert!(report.resource_exhausted, "{report:?}");
        assert!(
            report.message.contains("memory limit"),
            "{}",
            report.message
        );
    }

    /// A table whose scan has a bug.
    #[derive(Debug)]
    struct Buggy;

    #[async_trait::async_trait]
    impl arneb_connectors::ConnectorFactory for Buggy {
        fn name(&self) -> &str {
            "buggy"
        }

        async fn create_data_source(
            &self,
            _: &TableReference,
            _: &[arneb_common::types::ColumnInfo],
            _: &HashMap<String, String>,
        ) -> Result<Arc<dyn arneb_execution::DataSource>, arneb_common::error::ConnectorError>
        {
            Ok(Arc::new(Self))
        }
    }

    #[async_trait::async_trait]
    impl arneb_execution::DataSource for Buggy {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            vec![arneb_common::types::ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }]
        }

        async fn scan(
            &self,
            _: &arneb_execution::ScanContext,
            _: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            panic!("a bug in the scan")
        }
    }

    /// A task that panics fails, and whoever reads its output gets the error
    /// rather than an end of the rows.
    #[tokio::test]
    async fn a_panic_is_the_failure_of_the_output() {
        use arneb_connectors::memory::{MemoryCatalog, MemorySchema, MemoryTable};
        let mem_schema = Arc::new(MemorySchema::new());
        let columns = arneb_execution::DataSource::schema(&Buggy);
        mem_schema.register_table("t", Arc::new(MemoryTable::new(columns, vec![])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", mem_schema);
        let cm = Arc::new(CatalogManager::new("memory", "default"));
        cm.register_catalog("memory", catalog);
        let registry = Arc::new(ConnectorRegistry::new());
        registry.register("memory", Arc::new(Buggy));
        let statement = arneb_sql_parser::parse("SELECT id FROM t").unwrap();
        let plan = arneb_planner::QueryPlanner::new(&cm)
            .plan_statement(&statement)
            .await
            .unwrap();
        for (broadcast_consumers, output_readers) in [(0, 1), (2, 1), (0, 2)] {
            let pool = Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
            let state = FlightState::new();
            let (cm, registry) = (Arc::clone(&cm), Arc::clone(&registry));
            let tm = TaskManager::with_admission_gate(state, cm, registry, pool, None, None);
            let mut task = descriptor(QueryId::new());
            task.plan_json = serde_json::to_string(&plan).unwrap();
            task.broadcast = broadcast_consumers > 0;
            task.broadcast_consumers = broadcast_consumers;
            task.output_readers = output_readers;
            let failure = tm.execute_task(task).await.unwrap_err().to_string();
            // Not "pumper panicked", which the output does not know of.
            let expected = "query execution panicked: a bug in the scan";
            assert!(failure.contains(expected), "{failure}");
        }
    }

    #[test]
    fn no_limit_uses_the_node_pool() {
        use arneb_execution::memory_pool::UnboundedMemoryPool;
        let node: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let tm = manager_with_limit(Arc::clone(&node), None);
        assert!(Arc::ptr_eq(&tm.query_pool(QueryId::new()), &node));
        assert_eq!(tm.live_query_pools(), 0);
    }

    /// exec-memory-accounting D2 (3.4a): the spill-overflow drain delivers every
    /// spilled batch through the tracked sender in FIFO order — no loss, no
    /// duplication — which is the correctness property the SF30 q21/q09 e2e run
    /// exercises but does not isolate.
    #[tokio::test]
    async fn drain_spill_preserves_all_batches_in_fifo_order() {
        let s = schema();
        let mut sw =
            arneb_execution::spill::SpillWriter::new(s.clone(), "test_drain_fifo").unwrap();
        for v in 0..5 {
            sw.write(&batch(&s, v)).unwrap();
        }

        let mut buf = OutputBuffer::new(1, 64, s.clone());
        let mut rx = buf.take_receiver(0).unwrap();
        let sender = buf.take_senders().pop().unwrap();

        let (n, _bytes) = drain_spill_to_sender(sw, &sender, false).await.unwrap();
        assert_eq!(n, 5);
        drop(sender); // close the channel so the receiver ends after draining

        let mut got = Vec::new();
        while let Some(b) = rx.recv().await {
            got.push(
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
            );
        }
        assert_eq!(
            got,
            vec![0, 1, 2, 3, 4],
            "spill drained FIFO through the tracked sender — no loss/dup"
        );
    }

    /// q21 SF30 silent-truncation Layer-1 hole (2026-06-12): if the consumer
    /// closes its receiver DURING the spill-drain phase (not the main send
    /// loop, where the guard already lived), a `must_drain` producer must fail
    /// loud — not silently lose the unsent spilled tail.
    #[tokio::test]
    async fn drain_spill_must_drain_fails_loud_when_consumer_closes() {
        let s = schema();

        // must_drain=false: a closed consumer is a clean stop (LIMIT early-stop
        // / teardown).
        {
            let mut sw =
                arneb_execution::spill::SpillWriter::new(s.clone(), "test_drain_close_ok").unwrap();
            for v in 0..5 {
                sw.write(&batch(&s, v)).unwrap();
            }
            // OutputBuffer capacity 1; drop the receiver so the FIRST send past
            // the buffered slot finds the channel closed.
            let mut buf = OutputBuffer::new(1, 1, s.clone());
            let rx = buf.take_receiver(0).unwrap();
            let sender = buf.take_senders().pop().unwrap();
            drop(rx); // consumer gone
            let res = drain_spill_to_sender(sw, &sender, false).await;
            assert!(
                res.is_ok(),
                "must_drain=false tolerates a closed consumer mid-drain"
            );
        }

        // must_drain=true: the SAME close must surface as an error.
        {
            let mut sw =
                arneb_execution::spill::SpillWriter::new(s.clone(), "test_drain_close_err")
                    .unwrap();
            for v in 0..5 {
                sw.write(&batch(&s, v)).unwrap();
            }
            let mut buf = OutputBuffer::new(1, 1, s.clone());
            let rx = buf.take_receiver(0).unwrap();
            let sender = buf.take_senders().pop().unwrap();
            drop(rx); // consumer gone
            let res = drain_spill_to_sender(sw, &sender, true).await;
            let err = res.expect_err("must_drain=true must fail loud on a closed consumer");
            assert!(
                err.contains("silent-truncation guard"),
                "error should name the silent-truncation guard, got: {err}"
            );
        }
    }
}
