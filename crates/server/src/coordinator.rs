//! QueryCoordinator: orchestrates distributed multi-stage query execution.
//!
//! Lives in the server crate because it depends on both trino-rpc and trino-execution,
//! which can't depend on each other.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::identifiers::{QueryId, StageId, TaskId};
use arneb_common::stack::{step_with_room, with_planning_stack};
use arneb_common::stream::collect_stream;
use arneb_common::DynamicFilterId;
use arneb_engine::RemoteWrite;
use arneb_planner::LogicalPlan;
use arneb_protocol::{BatchSink, DistributedExecutor};
use arneb_rpc::TaskFailureReport;
use arneb_scheduler::{DynamicFilterService, DynamicFilterServiceRegistry, NodeRegistry};
use arrow::array::RecordBatch;
use async_trait::async_trait;
use tokio::sync::oneshot;

use arneb_execution::ExecutionContext;

use crate::fragment_pruning::prune_fragment_tree;
use crate::plan_json;
use crate::shared_stages::SharedStages;

/// Task failures of each running distributed query, as its workers
/// report them (`report_task_failure`). Without this the coordinator
/// learns of a failure only when a consumer reads the failed task's
/// output, which can be much later (a `UNION ALL` drains its inputs in
/// order) and then as a downstream fragment's knock-on error (#279).
#[derive(Clone, Default)]
pub struct TaskFailures {
    waiting: Arc<std::sync::Mutex<HashMap<QueryId, TaskFailureSenders>>>,
}

struct TaskFailureSenders {
    cause: oneshot::Sender<TaskFailureReport>,
    consumer_gone: Option<oneshot::Sender<TaskFailureReport>>,
}

// The two must-drain guards in task_manager report an untyped failure.
// The reader's own task or worker may still be reporting why it stopped.
fn consumer_gone_message(message: &str) -> bool {
    message.contains("consumer dropped receiver mid-stream on a must-drain exchange")
        || message.contains("consumer dropped receiver during spill drain on a must-drain exchange")
}

fn is_consumer_gone(error: &ExecutionError) -> bool {
    matches!(error, ExecutionError::InvalidOperation(message) if consumer_gone_message(message))
}

impl TaskFailures {
    /// Keep the first dropped reader as a fallback without using up the
    /// query's one slot for the first failure that explains it.
    pub fn report(&self, report: TaskFailureReport) {
        let consumer_gone = !report.resource_exhausted
            && report.data_kind.is_none()
            && consumer_gone_message(&report.message);
        let mut waiting = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        let tx = if consumer_gone {
            waiting
                .get_mut(&report.query_id)
                .and_then(|w| w.consumer_gone.take())
        } else {
            waiting.remove(&report.query_id).map(|w| w.cause)
        };
        drop(waiting);
        if let Some(tx) = tx {
            let _ = tx.send(report);
        }
    }

    /// Wait for `query_id`'s first task failure until the guard drops.
    fn watch(&self, query_id: QueryId) -> (oneshot::Receiver<TaskFailureReport>, TaskFailureWatch) {
        let (cause, rx) = oneshot::channel();
        let (tx, consumer_gone) = oneshot::channel();
        let senders = TaskFailureSenders {
            cause,
            consumer_gone: Some(tx),
        };
        self.waiting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(query_id, senders);
        (
            rx,
            TaskFailureWatch {
                failures: self.clone(),
                query_id,
                consumer_gone,
            },
        )
    }

    #[cfg(test)]
    fn watching(&self) -> usize {
        self.waiting.lock().unwrap().len()
    }
}

/// Stops watching a query's task failures when its attempt ends.
struct TaskFailureWatch {
    failures: TaskFailures,
    query_id: QueryId,
    consumer_gone: oneshot::Receiver<TaskFailureReport>,
}

impl Drop for TaskFailureWatch {
    fn drop(&mut self) {
        self.failures
            .waiting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.query_id);
    }
}

/// Resolves with the first cause, staying pending if the watch ended without one.
async fn first_task_failure(rx: oneshot::Receiver<TaskFailureReport>) -> TaskFailureReport {
    match rx.await {
        Ok(report) => report,
        Err(_) => std::future::pending().await,
    }
}

/// Orchestrates distributed query execution across multiple workers.
pub struct QueryCoordinator {
    node_registry: NodeRegistry,
    /// A1.3 (2026-05-27): per-query dynamic-filter merge services live
    /// here. `execute()` registers an empty service at query start and
    /// drops it at end; A1.5 will start populating it from the plan's
    /// `dynamic_filter_ids` annotations so producers can actually
    /// report Domains and consumers can subscribe. Shared with the
    /// FlightState `df_report_callback` registered in `main.rs`.
    df_registry: DynamicFilterServiceRegistry,
    /// P4 stage 2: re-run settings, `None` when retry is off.
    retry: Option<QueryRetry>,
    /// Workers' task-failure reports, shared with the FlightState
    /// `task_failure_callback` registered in `main.rs`.
    task_failures: TaskFailures,
    /// `[cluster] include_coordinator`: run the root fragment's work here
    /// instead of on a worker. Off by default.
    include_coordinator: bool,
}

impl QueryCoordinator {
    pub fn new(node_registry: NodeRegistry, df_registry: DynamicFilterServiceRegistry) -> Self {
        Self {
            node_registry,
            df_registry,
            retry: None,
            task_failures: TaskFailures::default(),
            include_coordinator: false,
        }
    }

    /// Run the root fragment's joins, aggregations, sorts and windows on
    /// the coordinator (`[cluster] include_coordinator = true`) instead of
    /// in a single-task worker stage.
    pub fn with_include_coordinator(mut self, include: bool) -> Self {
        self.include_coordinator = include;
        self
    }

    /// Share worker failure reports with the coordinator's Flight `task_failure_callback`.
    pub fn with_task_failures(mut self, failures: TaskFailures) -> Self {
        self.task_failures = failures;
        self
    }

    /// Re-run read-only queries that fail because a worker was lost
    /// (`[cluster] retry_policy = "query"`); `None` keeps retry off.
    pub fn with_retry(mut self, retry: Option<QueryRetry>) -> Self {
        self.retry = retry;
        self
    }

    /// Returns the per-query dynamic-filter service registry shared
    /// with the FlightState `df_report_callback`. Tests use this to
    /// inject reports without spinning up a Flight server.
    pub fn df_registry(&self) -> &DynamicFilterServiceRegistry {
        &self.df_registry
    }

    /// Plain `EXPLAIN` on the cluster: the stages `plan` would run as on
    /// the schedulable workers, fragmented and pruned as
    /// [`Self::execute`] does, each with its output partitioning and plan.
    /// Nothing is dispatched.
    pub fn explain_stages(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<String, ExecutionError> {
        let (workers, _in_flight, mut fragmenter) = self.schedule_attempt(exec_ctx)?;
        Ok(with_planning_stack(|| {
            let mut root = fragmenter.fragment(plan);
            prune_fragment_tree(&mut root);
            let mut out = format!(
                "Distributed plan: {} stage(s) on {} worker(s)\n",
                count_fragments(&root),
                workers.len()
            );
            write_stage(&root, &mut out);
            out
        }))
    }

    /// Check if distributed execution is available (workers registered).
    pub fn has_workers(&self) -> bool {
        self.node_registry.alive_count() > 0
    }

    /// Execute a query distributedly: fragment → schedule → dispatch → collect.
    /// With retry on, a read-only query that fails because one of its
    /// workers was lost re-runs on the remaining workers. Results are
    /// collected in full before they are returned, so a re-run never sends
    /// a client the same rows twice.
    pub async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let retry = self.retry.filter(|_| !plan.writes_data());
        with_query_retry(retry, &self.node_registry, || {
            self.execute_once(&plan, exec_ctx, None)
        })
        .await
    }

    /// The workers of one attempt, counted in flight until the guard drops,
    /// and a fragmenter whose fan-out is sized to exactly them (so neither a
    /// cordoned nor a SIGTERM-draining worker is counted). No schedulable
    /// worker is the "no workers available" error.
    fn schedule_attempt(
        &self,
        exec_ctx: &ExecutionContext,
    ) -> Result<
        (
            Vec<arneb_scheduler::WorkerInfo>,
            arneb_scheduler::InFlightGuard,
            arneb_planner::PlanFragmenter,
        ),
        ExecutionError,
    > {
        let (workers, in_flight) = self.node_registry.schedule_workers();
        if workers.is_empty() {
            return Err(ExecutionError::InvalidOperation(no_workers_message(
                &self.node_registry,
            )));
        }
        // dist-adaptive-partition: feed the scheduled worker count + the
        // resolved partition policy so the fragmenter sizes hash fan-out to
        // the cluster and the intermediate's estimated cardinality instead
        // of a fixed 2.
        let worker_count = workers.len();
        let (target_rows, max_partitions) = crate::config::resolve_hash_partition_policy();
        tracing::info!(
            worker_count,
            hash_partition_target_rows = target_rows,
            max_hash_partitions = max_partitions,
            "adaptive hash-partition policy resolved"
        );
        let fragmenter = arneb_planner::PlanFragmenter::new()
            .with_broadcast_threshold(exec_ctx.broadcast_max_build_bytes())
            .with_stats(exec_ctx.catalog_stats().cloned())
            .with_worker_count(worker_count)
            .with_partition_policy(target_rows, max_partitions)
            .with_coordinator_offload(!self.include_coordinator);
        Ok((workers, in_flight, fragmenter))
    }

    /// [`Self::execute`] that pushes the root stage's batches into `sink` as
    /// they arrive. Wait for sink capacity after each batch. Only replayable
    /// reads can retry after worker loss, and each retry resets the sink.
    pub async fn execute_into(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
        sink: &mut dyn BatchSink,
    ) -> Result<(), ExecutionError> {
        let retry = self
            .retry
            .filter(|_: &QueryRetry| sink.can_replay() && !plan.writes_data());

        // Shared by the attempts, which run one after the other: the lock is
        // never contended. A run dropped while it waits for the sink lets
        // go of it.
        let sink = tokio::sync::Mutex::new(sink);
        with_query_retry(retry, &self.node_registry, || {
            self.execute_once(&plan, exec_ctx, Some(&sink))
        })
        .await
        .map(|_| ())
    }

    /// One run of [`Self::execute`] (or of [`Self::execute_into`], when
    /// `sink` is given: the root batches go there, starting from a reset
    /// sink, and none are returned). A run that failed because one of its
    /// workers was lost fails with [`ExecutionError::WorkerLost`].
    async fn execute_once(
        &self,
        plan: &LogicalPlan,
        exec_ctx: &ExecutionContext,
        sink: Option<&tokio::sync::Mutex<&mut dyn BatchSink>>,
    ) -> Result<Vec<RecordBatch>, ExecutionError> {
        let write = match sink {
            Some(sink) => {
                let mut sink = sink.lock().await;
                sink.reset();
                sink.remote_write()
            }
            None => None,
        };
        // The protocol layer records the statement in the query tracker;
        // this id only keys the distributed tasks.
        let query_id = QueryId::new();
        // Registered before any task is dispatched, so no report is missed.
        let (task_failed, mut task_failure_watch) = self.task_failures.watch(query_id);

        // The DF service is built shortly after fragmentation, once we
        // know which DF ids exist + how many partitions each producer
        // stage runs with. RAII guard unregisters on return so per-
        // query state never leaks even on error paths.
        let _df_guard = DfRegistrationGuard {
            registry: self.df_registry.clone(),
            query_id,
        };

        // Fragment the plan.
        //
        // A2.2 (2026-05-28): thread the broadcast threshold + per-query
        // `CatalogStats` snapshot from the execution context into the
        // fragmenter so its Join arm can decide build-side broadcast
        // eligibility. Both default to `None`; broadcast detection is
        // inert until `ExecutionContext::with_broadcast_max_build_bytes`
        // is set (A2.4 measurement flips it on).
        // Draining and cordoned workers finish what they run but get no new
        // query. `_in_flight` counts this attempt on its workers until it
        // ends, so a drain sees when they are done (manage-api D8); a retry
        // is a new attempt and schedules again.
        let (workers, _in_flight, mut fragmenter) = self.schedule_attempt(exec_ctx)?;
        let mut root_fragment = with_planning_stack(|| fragmenter.fragment(plan.clone()));

        // Cross-fragment column pruning (2026-05-26): for each
        // ExchangeNode in the parent plan, push a Projection into the
        // matching child fragment so the worker produces (and ships)
        // only the columns the parent actually references. Cuts Q09's
        // worker-side peak by 30-40% and inter-stage Flight bytes by
        // 80% (49 columns -> 5 at the coord boundary). See
        // `fragment_pruning.rs` for the algorithm; based on Trino's
        // `PruneExchangeColumns` rule.
        prune_fragment_tree(&mut root_fragment);
        let writing = match write {
            Some(write) => WriteStages::of(&write, &mut root_fragment)?,
            None => None,
        };

        // dist-mxn-nested-joins T2 (2026-06-05): env-gated fragment-tree dump.
        if fragments_traced() {
            eprintln!("[FRAGTRACE] === query {query_id} fragment tree (post-prune) ===");
            with_planning_stack(|| trace_fragment_tree(&root_fragment));
            eprintln!("[FRAGTRACE] === end fragment tree ===");
        }

        // admission-control D4: from here on, any exit other than success
        // (an error, a panic, or this future being dropped by a cancel,
        // timeout or client disconnect) cancels the query on every worker.
        // #181: the cancel/release channels of workers that left the
        // cluster or moved to another address go away here.
        retain_live_worker_channels(arneb_rpc::query_channels(), &self.node_registry);
        let mut cancel_guard = CancelGuard::new(
            query_id,
            workers.iter().map(|w| flight_address(&w.address)).collect(),
        );

        let num_fragments = with_planning_stack(|| count_fragments(&root_fragment));
        tracing::info!(
            query_id = %query_id,
            workers = workers.len(),
            fragments = num_fragments,
            "starting distributed execution"
        );

        // Equal stages run once: a copy is neither submitted nor known to
        // the dynamic filters, and its reader reads the stage that runs.
        let shared = SharedStages::find(
            &root_fragment,
            workers.len(),
            &writing
                .as_ref()
                .map(|w| w.stages.clone())
                .unwrap_or_default(),
        );
        if shared.any() {
            tracing::debug!(
                target: "arneb::cluster",
                query_id = %query_id,
                stages = %shared,
                "equal stages run once"
            );
        }

        // A1.5 (2026-05-27): collect every cross-fragment dynamic
        // filter id this query touches, with its producing stage id +
        // expected partition count. The DF service must be registered
        // BEFORE any worker task starts (otherwise early build-side
        // reports race ahead of registration and get dropped). The
        // walker uses the same stage-task-count formula as
        // `execute_child_on_worker` below.
        let mut producers = collect_df_producers(&root_fragment, workers.len());
        producers.retain(|p| shared.runs(p.stage_id));
        let mut consumers = collect_df_consumers(&root_fragment);
        consumers.retain(|c| shared.runs(c.stage_id));
        let register_entries: Vec<(DynamicFilterId, StageId, u32)> = producers
            .iter()
            .map(|p| (p.df_id, p.stage_id, p.task_count))
            .collect();
        for (df_id, stage_id, task_count) in &register_entries {
            tracing::debug!(
                target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                "coord register_entry query_id={} df_id={} producer_stage_id={} expected_task_count={}",
                query_id, df_id, stage_id, task_count
            );
        }
        let mut svc = DynamicFilterService::new();
        svc.register_query(&register_entries);
        // A1.5: take per-DF receivers BEFORE registering the service in
        // the shared registry. Subscribing here avoids the race where
        // a worker report arrives, the service fires, and our spawned
        // pushers (registered below) miss the broadcast. Pre-firing
        // happens correctly on `subscribe()` if the DF resolves before
        // the receiver is awaited.
        let mut pre_receivers: Vec<(
            DynamicFilterId,
            tokio::sync::oneshot::Receiver<arneb_common::Domain>,
        )> = Vec::with_capacity(register_entries.len());
        for (df_id, _, _) in &register_entries {
            if let Ok(rx) = svc.subscribe(*df_id) {
                pre_receivers.push((*df_id, rx));
            }
        }
        self.df_registry.register(query_id, svc);

        // Execute stages bottom-up: dispatch child fragments to workers.
        // Each entry: (flight_addr, buffer_key, consumer_partition_id).
        // The third tuple element is the partition_id the future consumer
        // of this entry will pull from the upstream task — pre-resolved
        // here (per consumer task k) so the planner doesn't need to know
        // upstream's output cardinality. Coord-side stage_results is only
        // consumed by coord's own root plan (single-task, k=0), so coord
        // always pushes 0; workers receive per-consumer SourceExchange
        // lists with the correct partition_id set by `execute_child_on_worker`.
        let mut stage_results: std::collections::HashMap<u32, Vec<(String, String, u32)>> =
            std::collections::HashMap::new();

        // P4 stage 1: race the query against its workers' liveness, so a
        // hung or dead worker fails the query (and the CancelGuard cancels
        // its tasks everywhere) instead of leaving it waiting forever.
        let worker_ids: Vec<String> = workers.iter().map(|w| w.worker_id.clone()).collect();
        let run = async {
            // q21 SF30 fix: the root fragment is consumed by the coordinator's own
            // root plan, whose own output is read to its end. The producers of a
            // child must_drain unless that plan may stop the child's exchange
            // early (a LIMIT short-circuit); otherwise a mid-stream consumer drop
            // is a silent truncation and must fail loud.
            for child in &root_fragment.source_fragments {
                let root_must_drain = !root_fragment.root.may_stop_exchange_early(child.id, false);
                execute_child_on_worker(
                    child,
                    &workers,
                    &self.node_registry,
                    &shared,
                    &mut stage_results,
                    &query_id,
                    root_must_drain,
                    // The coordinator's root plan is the one consumer.
                    1,
                    exec_ctx.catalog_version(),
                    writing.as_ref(),
                )
                .await?;
            }

            // A1.5 (2026-05-27): for each consumer DF, spawn an async
            // pusher that waits on the pre-subscribed receiver and pushes
            // the resolved Domain to every worker task of the consumer
            // stage via the `notify_dynamic_filter` Flight action. The
            // pushers detach so coord's root-plan execution proceeds in
            // parallel; soundness fallback at the scan side (timeout →
            // no filter) preserves correctness if a pusher fails.
            for (df_id, rx) in pre_receivers {
                // Resolve every consumer stage's tasks to (worker_addr, task_id).
                // A DF can have several consumer stages (a probe-side filter
                // shared by a semi join's and an anti join's build scans). The
                // dispatch loop pushed one entry per `consumer_k` in ascending
                // order, so `index == partition_id`. A producer-only DF (no
                // scan annotation reachable from this fragment tree) gets no
                // targets: the service still merges reports, nobody waits.
                let consumer_stages: std::collections::BTreeSet<u32> = consumers
                    .iter()
                    .filter(|c| c.df_id == df_id)
                    .map(|c| c.stage_id.0)
                    .collect();
                let targets: Vec<(String, TaskId)> = consumer_stages
                    .into_iter()
                    .filter_map(|stage| {
                        let consumer_stage_id = StageId(stage);
                        let entries = stage_results.get(&stage)?;
                        Some(entries.iter().enumerate().map(move |(k, (addr, _, _))| {
                            (
                                addr.clone(),
                                TaskId {
                                    stage_id: consumer_stage_id,
                                    partition_id: k as u32,
                                },
                            )
                        }))
                    })
                    .flatten()
                    .collect();
                if targets.is_empty() {
                    continue;
                }
                let query_id_for_push = query_id;
                tokio::spawn(async move {
                    let domain = match rx.await {
                        Ok(d) => d,
                        Err(_) => {
                            // Service dropped before resolution (query ended
                            // early). Consumer-side timeouts handle this.
                            tracing::debug!(
                                target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                                "coord pusher receiver_closed query_id={} df_id={}",
                                query_id_for_push, df_id
                            );
                            return;
                        }
                    };
                    tracing::debug!(
                        target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                        "coord pusher resolved query_id={} df_id={} domain={} targets={}",
                        query_id_for_push,
                        df_id,
                        domain.summary(),
                        targets.len()
                    );
                    for (addr, task_id) in targets {
                        let req = arneb_rpc::NotifyDynamicFilterRequest {
                            query_id: query_id_for_push,
                            task_id,
                            df_id,
                            domain: domain.clone(),
                        };
                        tracing::debug!(
                            target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                            "coord notify_send query_id={} task_id={} df_id={} addr={} domain={}",
                            query_id_for_push,
                            task_id,
                            df_id,
                            addr,
                            domain.summary()
                        );
                        if let Err(e) = arneb_rpc::notify_dynamic_filter(&addr, &req).await {
                            tracing::warn!(
                                query_id = %query_id_for_push,
                                task_id = %task_id,
                                df_id = %df_id,
                                error = %e,
                                "dynamic filter notify push failed"
                            );
                        } else {
                            tracing::debug!(
                                target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                                "coord notify_ok query_id={} task_id={} df_id={}",
                                query_id_for_push, task_id, df_id
                            );
                        }
                    }
                });
            }

            // Build the root fragment's physical plan. `ExchangeNode` placeholders
            // resolve through `stage_results` to `ExchangeExec` operators that
            // pull from the worker `OutputBuffer`s registered above. The coord no
            // longer re-executes the entire original plan locally — that was the
            // 2026-05-20 placeholder we just removed.
            let mut coord_stage_results = expand_stage_results_for_single_consumer(
                &root_fragment.source_fragments,
                &stage_results,
            );
            for child in &root_fragment.source_fragments {
                for output in coord_stage_results
                    .get_mut(&child.id.0)
                    .into_iter()
                    .flatten()
                {
                    output.2 += shared.first_ticket(child.id);
                }
            }
            let coord_ctx = exec_ctx.with_stage_results(coord_stage_results);
            let physical_plan = coord_ctx.create_physical_plan(&root_fragment.root)?;
            // Same coalesce wrap the pgwire handler applies in single-node mode:
            // `ExchangeExec` + `CoalescePartitionsExec` siblings produce N
            // output partitions; pgwire only drains partition 0. Without this
            // we'd silently lose N-1 partitions of the final result.
            let physical_plan: Arc<dyn arneb_execution::ExecutionPlan> =
                if physical_plan.output_partitioning().partition_count() > 1 {
                    Arc::new(
                        arneb_execution::CoalescePartitionsExec::new(physical_plan)
                            .with_memory_pool(Arc::clone(coord_ctx.memory_pool())),
                    )
                } else {
                    physical_plan
                };
            let mut stream = physical_plan.execute(0).await?;
            // A worker's memory-limit failure stays typed (pgwire 53200, Trino
            // EXCEEDED_LOCAL_MEMORY_LIMIT): the exchange restores it from the
            // status code and operators keep it when they re-raise it.
            let collected = |e| ExecutionError::upstream("root stage collection failed", e);
            let Some(sink) = sink else {
                let batches = collect_stream(stream).await.map_err(collected)?;
                let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
                return Ok::<_, ExecutionError>((batches, rows));
            };
            let mut rows = 0;
            while let Some(batch) = futures::StreamExt::next(&mut stream).await {
                let batch = batch.map_err(collected)?;
                let mut sink = sink.lock().await;
                if writing.is_some() {
                    let files = RemoteWrite::files(&batch)?;
                    rows += files.iter().map(|f| f.rows as usize).sum::<usize>();
                    sink.push_files(files);
                } else {
                    rows += batch.num_rows();
                    sink.push(batch);
                }
                // Not read from the workers until the sink has room, so
                // their output buffers fill and hold the stages back.
                sink.ready().await;
            }
            Ok((Vec::new(), rows))
        };
        let task_error = |report: TaskFailureReport| {
            tracing::warn!(
                target: "arneb::cluster",
                query_id = %query_id,
                task_id = %report.task_id,
                error = %report.message,
                "task failed on a worker; failing the query"
            );
            report
                .failure()
                .into_execution_error(format_args!("task {} failed", report.task_id))
        };
        let attempt = async {
            let loss = watch_workers(&self.node_registry, &worker_ids, WORKER_WATCH_INTERVAL);
            let cause = first_task_failure(task_failed);
            tokio::pin!(run, loss, cause);
            let (fallback, root_pending) = tokio::select! {
                biased;
                // Prefer a known loss to the stream error it caused.
                lost = &mut loss => return Err(lost_worker_error(&lost)),
                result = &mut run => match result {
                    // Even a completed root cannot make a truncated partition safe.
                    Ok(output) => match task_failure_watch.consumer_gone.try_recv() {
                        Ok(report) => (task_error(report), false),
                        Err(_) => return Ok(output),
                    },
                    Err(e) if is_consumer_gone(&e) => (e, false),
                    Err(e) => return Err(e),
                },
                report = &mut cause => return Err(task_error(report)),
                Ok(report) = &mut task_failure_watch.consumer_gone => (task_error(report), true),
            };

            // Either the stream or a report can carry the same dropped reader.
            // Keep one grace period for the reader's own failure and worker loss,
            // even if the root finishes or repeats the symptom in the meantime.
            tokio::select! {
                biased;
                lost = loss => Err(lost_worker_error(&lost)),
                report = cause => Err(task_error(report)),
                Some(e) = async {
                    run.await.err().filter(|e| !is_consumer_gone(e))
                }, if root_pending => Err(e),
                Some(e) = probe_after_consumer_gone(&workers, &self.node_registry) => Err(e),
                _ = tokio::time::sleep(CONSUMER_GONE_GRACE) => Err(fallback),
            }
        };
        let (batches, rows) = attempt
            .await
            .map_err(|e| attribute_worker_failure(e, &workers, &self.node_registry))?;

        tracing::info!(
            query_id = %query_id,
            rows,
            "distributed query complete"
        );

        cancel_guard.finish(
            stage_results
                .into_values()
                .flatten()
                .map(|(addr, _, _)| addr),
        );
        Ok(batches)
    }
}

/// P4 stage 2 (`retry_policy = "query"`, Trino's `retry_policy=QUERY`):
/// how a read-only query that failed because one of its workers was lost
/// is re-run on the remaining workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryRetry {
    /// Most re-runs of one query.
    pub max_retries: u32,
    /// Wait before the first re-run. It doubles for each later one, up to
    /// 10 s.
    pub initial_delay: std::time::Duration,
}

/// Default [`QueryRetry::initial_delay`].
const DEFAULT_RETRY_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
/// Longest wait between two runs of a query.
const MAX_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(10);

impl QueryRetry {
    /// Up to `max_retries` re-runs with the default delays.
    pub fn new(max_retries: u32) -> Self {
        Self {
            max_retries,
            initial_delay: DEFAULT_RETRY_INITIAL_DELAY,
        }
    }

    /// The wait before re-run number `done + 1`.
    fn delay(&self, done: u32) -> std::time::Duration {
        self.initial_delay
            .saturating_mul(1 << done.min(16))
            .min(MAX_RETRY_DELAY)
    }
}

/// Run `attempt` until it succeeds, or fails for a reason other than a
/// lost worker ([`ExecutionError::WorkerLost`]), or `retry` allows no
/// further re-run, or no worker is left. The error returned is the last
/// run's.
async fn with_query_retry<T, F, Fut>(
    retry: Option<QueryRetry>,
    registry: &NodeRegistry,
    mut attempt: F,
) -> Result<T, ExecutionError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ExecutionError>>,
{
    let mut done = 0;
    loop {
        let error = match attempt().await {
            Ok(value) => {
                if done > 0 {
                    tracing::info!(target: "arneb::cluster", retries = done, "query succeeded after retry");
                }
                return Ok(value);
            }
            Err(error) => error,
        };
        // Retry only a run that failed because one of its own workers was
        // lost, as the run's own error says: not a SQL error that ran into
        // a loss elsewhere, and still a loss whose worker has since
        // heartbeated back. The re-run schedules on the active workers.
        let ExecutionError::WorkerLost {
            worker_id, reason, ..
        } = &error
        else {
            return Err(error);
        };
        let retry = retry.filter(|r| done < r.max_retries && registry.has_active_workers());
        let Some(retry) = retry else {
            // Logged here, once, rather than where the loss is detected: a
            // loss that is retried logs only the retry below.
            tracing::warn!(
                target: "arneb::cluster",
                worker_id = %worker_id,
                reason = %reason,
                retries = done,
                "failing query: worker lost"
            );
            return Err(error);
        };
        let delay = retry.delay(done);
        done += 1;
        arneb_common::metrics::query_retried();
        tracing::warn!(
            target: "arneb::cluster",
            retry = done,
            max_retries = retry.max_retries,
            worker_id = %worker_id,
            delay_ms = delay.as_millis() as u64,
            error = %error,
            "retrying query after worker loss"
        );
        tokio::time::sleep(delay).await;
    }
}

/// The "no workers available" error, naming the alive workers an operator
/// cordoned and how to undo it (manage-api D8).
fn no_workers_message(registry: &NodeRegistry) -> String {
    let alive: std::collections::HashSet<String> = registry
        .alive_workers()
        .into_iter()
        .map(|w| w.worker_id)
        .collect();
    let cordoned = registry
        .cordoned_ids()
        .iter()
        .filter(|id| alive.contains(*id))
        .count();
    let mut message = "no workers available for distributed execution".to_string();
    if cordoned > 0 {
        message.push_str(&format!(
            " ({cordoned} cordoned; uncordon one with POST /api/v2/workers/{{id}}/uncordon)"
        ));
    }
    message
}

/// How often a running distributed query checks its workers' liveness.
const WORKER_WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

/// Allow for exchange reopens (100 + 200 + 400 ms) and a liveness poll.
///
/// Windows reports a refused connection only after it tried again for about
/// 2 seconds. A probe that gives up before that cannot tell a worker that is
/// gone from a busy one, so it gets more time there.
const CONSUMER_GONE_GRACE: std::time::Duration =
    std::time::Duration::from_secs(if cfg!(windows) { 6 } else { 2 });

/// The worker reporting a dropped reader can be healthy. Check this attempt's
/// workers on fresh connections, leaving time for a slow peer within the grace.
async fn probe_after_consumer_gone(
    workers: &[arneb_scheduler::WorkerInfo],
    registry: &NodeRegistry,
) -> Option<ExecutionError> {
    let probes = workers.iter().map(|worker| async move {
        let address = flight_address(&worker.address);
        let error = arneb_rpc::ping(&address, CONSUMER_GONE_GRACE / 2)
            .await
            .err()?;
        // A timeout can mean a busy worker, and an RPC error is an answer.
        error
            .starts_with("failed to connect to ")
            .then_some((worker, address, error))
    });
    // Exclude every failed peer before a retry can schedule the next attempt.
    let results = futures::future::join_all(probes).await;
    let mut lost = None;
    for (worker, address, error) in results.into_iter().flatten() {
        registry.mark_dead(&worker.worker_id, &error);
        lost.get_or_insert_with(|| ExecutionError::WorkerLost {
            worker_id: worker.worker_id.clone(),
            address,
            reason: format!("unreachable: {error}"),
        });
    }
    lost
}

/// Resolves once one of `worker_ids` is lost (marked dead or past its
/// heartbeat deadline); pending forever otherwise.
async fn watch_workers(
    registry: &arneb_scheduler::NodeRegistry,
    worker_ids: &[String],
    interval: std::time::Duration,
) -> arneb_scheduler::LostWorker {
    loop {
        if let Some(lost) = registry.lost_worker(worker_ids) {
            return lost;
        }
        tokio::time::sleep(interval).await;
    }
}

fn lost_worker_error(lost: &arneb_scheduler::LostWorker) -> ExecutionError {
    ExecutionError::WorkerLost {
        worker_id: lost.worker_id.clone(),
        address: lost.address.clone(),
        reason: format!("lost: {}", lost.reason),
    }
}

/// Whether an RPC error means the peer could not be reached or the
/// connection broke, as opposed to the peer answering with an error.
fn is_transport_failure(message: &str) -> bool {
    let m = message.to_ascii_lowercase();
    [
        "failed to connect",
        "transport error",
        "connection refused",
        "connection reset",
        "broken pipe",
        "brokenpipe",
        "h2 protocol error",
        "error trying to connect",
        "dns error",
    ]
    .iter()
    .any(|needle| m.contains(needle))
}

/// A transport failure from one of the query's workers marks that worker
/// dead (until its next heartbeat) and becomes
/// [`ExecutionError::WorkerLost`] naming it. Any other error, including
/// typed ones such as a memory limit or an already attributed loss, is
/// returned as is.
fn attribute_worker_failure(
    err: ExecutionError,
    workers: &[arneb_scheduler::WorkerInfo],
    registry: &arneb_scheduler::NodeRegistry,
) -> ExecutionError {
    let ExecutionError::InvalidOperation(message) = &err else {
        return err;
    };
    if consumer_gone_message(message) || !is_transport_failure(message) {
        return err;
    }
    // Errors nest outermost first ("stream from worker-1 failed: … stream
    // from worker-2: broken pipe"), so the worker named last is the one
    // whose connection broke.
    let Some((worker, address, _)) = workers
        .iter()
        .map(|w| {
            let address = flight_address(&w.address);
            let position = message.rfind(&address);
            (w, address, position)
        })
        .filter(|(_, _, position)| position.is_some())
        .max_by_key(|(_, _, position)| *position)
    else {
        return err;
    };
    registry.mark_dead(&worker.worker_id, "transport failure during query");
    ExecutionError::WorkerLost {
        worker_id: worker.worker_id.clone(),
        address,
        reason: format!("failed: {err}"),
    }
}

/// The stages whose tasks write the rows of a statement to files.
struct WriteStages {
    stages: std::collections::HashSet<StageId>,
    /// The [`RemoteWrite`], as the tasks get it.
    write: serde_json::Value,
    /// The catalog of the table.
    catalog: String,
}

impl WriteStages {
    /// Has stages of `root` write, if they can.
    fn of(
        write: &RemoteWrite,
        root: &mut arneb_planner::PlanFragment,
    ) -> Result<Option<Self>, ExecutionError> {
        let stages = with_planning_stack(|| {
            arneb_planner::write_in_stages(root, &RemoteWrite::file_columns())
        });
        if stages.is_empty() {
            return Ok(None);
        }
        tracing::info!(stages = stages.len(), "workers write the rows");
        Ok(Some(Self {
            stages,
            write: serde_json::to_value(write).map_err(|e| {
                ExecutionError::InvalidOperation(format!("write serialization failed: {e}"))
            })?,
            catalog: write.catalog().to_owned(),
        }))
    }
}

/// `version` with only the catalogs `plan` (a serialized fragment) scans:
/// every `TableScan`'s catalog, or the default catalog for one that names
/// none, as the worker qualifies it. A scan inside a subquery expression
/// counts too, since the whole tree is searched. And `written`.
fn scanned_catalog_version(
    version: &arneb_common::CatalogVersion,
    plan: &serde_json::Value,
    written: Option<&str>,
) -> arneb_common::CatalogVersion {
    fn scanned(value: &serde_json::Value, default: &str, out: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    if key == "TableScan" {
                        let catalog = child
                            .get("table")
                            .and_then(|t| t.get("catalog"))
                            .and_then(|c| c.as_str())
                            .unwrap_or(default);
                        out.insert(catalog.to_owned());
                    }
                    scanned(child, default, out);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    scanned(item, default, out);
                }
            }
            _ => {}
        }
    }
    use std::collections::BTreeSet;
    let mut names: BTreeSet<_> = written.map(str::to_owned).into_iter().collect();
    scanned(plan, &version.default_catalog, &mut names);
    let mut filtered = version.clone();
    filtered.catalogs.retain(|name, _| names.contains(name));
    filtered
}

/// A fragment's plan as the JSON its tasks carry, with `version` cut down
/// to the catalogs the fragment scans, and `written`, the one it writes: the worker checks no others, and
/// the rest (secret-derived) need not go to every task. The plan goes
/// through `to_string`, which writes any `i128` (a large `Decimal128`
/// literal); `to_value` refuses one outside the i64/u64 range. The scans
/// are then read from that string parsed back (an out-of-range number
/// parses as a float there, which the scan search never looks at).
fn serialize_fragment_plan(
    root: &LogicalPlan,
    version: Option<&arneb_common::CatalogVersion>,
    written: Option<&str>,
) -> Result<(String, Option<arneb_common::CatalogVersion>), ExecutionError> {
    let failed = |e: serde_json::Error| {
        ExecutionError::InvalidOperation(format!("plan serialization failed: {e}"))
    };
    with_planning_stack(|| {
        let plan_json = plan_json::to_json(root).map_err(failed)?;
        let version = match version {
            Some(v) => {
                let plan: serde_json::Value = plan_json::from_json(&plan_json).map_err(failed)?;
                Some(scanned_catalog_version(v, &plan, written))
            }
            None => None,
        };
        Ok((plan_json, version))
    })
}

/// A worker's Flight address with its scheme.
pub(crate) fn flight_address(address: &str) -> String {
    if address.starts_with("http") {
        address.to_owned()
    } else {
        format!("http://{address}")
    }
}

/// Keep only `channels`' entries for live workers' current addresses, so
/// a worker that left the registry, died or moved does not keep one.
fn retain_live_worker_channels(channels: &arneb_rpc::QueryChannels, registry: &NodeRegistry) {
    let live: std::collections::HashSet<String> = registry
        .alive_workers()
        .iter()
        .map(|w| flight_address(&w.address))
        .collect();
    channels.retain(|address| live.contains(address));
}

/// Ends a distributed query on its workers (admission-control D4). From
/// the moment tasks may be dispatched, `Drop` sends `cancel_query` to every
/// worker, covering error returns, panics and the future being dropped.
/// Once [`CancelGuard::finish`] records the result, it sends `release_query`
/// to the workers that ran a task instead, so they drop the query's tasks
/// at once (worker-graceful-drain). Both go from a detached task so `Drop`
/// never blocks. Delivery is best-effort: a failure is logged, and the
/// worker's own buffer cleanup still frees the tasks later.
pub(crate) struct CancelGuard {
    query_id: QueryId,
    workers: Vec<String>,
    action: EndAction,
}

#[derive(Clone, Copy)]
enum EndAction {
    Cancel,
    Release,
}

impl CancelGuard {
    pub(crate) fn new(query_id: QueryId, workers: Vec<String>) -> Self {
        Self {
            query_id,
            workers,
            action: EndAction::Cancel,
        }
    }

    /// The query finished normally: release it on the workers at
    /// `dispatched` (deduplicated) instead of cancelling it everywhere.
    pub(crate) fn finish(&mut self, dispatched: impl IntoIterator<Item = String>) {
        let dispatched: std::collections::BTreeSet<String> = dispatched.into_iter().collect();
        self.workers = dispatched.into_iter().collect();
        self.action = EndAction::Release;
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if self.workers.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let query_id = self.query_id;
        let workers = std::mem::take(&mut self.workers);
        let action = self.action;
        if let EndAction::Cancel = action {
            tracing::info!(
                target: "arneb::cluster",
                query_id = %query_id,
                workers = workers.len(),
                "cancelling query on workers"
            );
        }
        // All workers at once: one unreachable worker (waiting out its
        // connect timeout) must not delay the others.
        runtime.spawn(async move {
            futures::future::join_all(workers.into_iter().map(|addr| async move {
                let (result, kind) = match action {
                    EndAction::Cancel => (
                        arneb_rpc::cancel_query(&addr, query_id).await,
                        "cancel_query",
                    ),
                    EndAction::Release => (
                        arneb_rpc::release_query(&addr, query_id).await,
                        "release_query",
                    ),
                };
                if let Err(e) = result {
                    tracing::warn!(
                        target: "arneb::cluster",
                        query_id = %query_id,
                        worker = %addr,
                        error = %e,
                        "{kind} delivery failed"
                    );
                }
            }))
            .await;
        });
    }
}

/// Dispatch a child fragment to a worker, or point its reader to the output
/// of the equal stage that runs for it.
#[allow(clippy::too_many_arguments)]
async fn execute_child_on_worker(
    fragment: &arneb_planner::PlanFragment,
    workers: &[arneb_scheduler::WorkerInfo],
    registry: &arneb_scheduler::NodeRegistry,
    shared: &SharedStages,
    stage_results: &mut std::collections::HashMap<u32, Vec<(String, String, u32)>>,
    query_id: &QueryId,
    // q21 SF30 fix: true when THIS fragment's own consumer must drain it fully
    // (so a mid-stream consumer drop = silent truncation → fail loud). Set on
    // this fragment's task descriptors; computed by the caller from the
    // consumer's root via `may_stop_exchange_early`. When false, this fragment
    // may be stopped, and then stops what it streams from its own children.
    consumer_must_drain: bool,
    // How many tasks consume this fragment's output: a broadcast producer
    // frees its buffer once all of them have read it (#181).
    consumer_tasks: u32,
    // The catalog set the query was planned against, for every task.
    catalog_version: Option<Arc<arneb_common::CatalogVersion>>,
    writing: Option<&WriteStages>,
) -> Result<(), ExecutionError> {
    if !shared.runs(fragment.id) {
        let outputs = stage_results
            .get(&shared.source_of(fragment.id).0)
            .cloned()
            .unwrap_or_default();
        stage_results.insert(fragment.id.0, outputs);
        return Ok(());
    }

    // Multi-worker scan (2026-06-10): a SOURCE fragment whose root is a
    // PartialAggregate is an A1-fused scan-direct aggregate. Run it as one
    // task per worker; each task strides 1/M of the scan's DataSource
    // partitions (ScanExec reads its stride from the worker's
    // `scan_task_count`) and emits O(groups) partials that the parent
    // FinalAggregate gathers and combines. Bare-scan SOURCE fragments can
    // use the same striding path when explicitly enabled.
    let (task_count, scan_task_count) =
        fragment_task_counts(fragment, workers.len(), data_parallel_scan_enabled());

    // A task whose reader is gone stops, except one with a broadcast output
    // or one that several stages read: that runs to its end, whoever still
    // reads it.
    let output_readers = shared.readers(fragment.id);
    let output_may_stop = !consumer_must_drain
        && output_readers == 1
        && !matches!(
            fragment.output_partitioning,
            arneb_planner::PartitioningScheme::Broadcast
        );

    // Recursively execute children first. A child's consumer is THIS fragment,
    // so its producers must_drain unless this fragment may legitimately stop
    // that child's exchange early: a LIMIT reads from it, here or, when this
    // fragment's output may stop, in a fragment above. What a join builds from,
    // a sort or an aggregate reads is drained fully in either case.
    for child in &fragment.source_fragments {
        let child_must_drain = !fragment
            .root
            .may_stop_exchange_early(child.id, output_may_stop);
        step_with_room(Box::pin(execute_child_on_worker(
            child,
            workers,
            registry,
            shared,
            stage_results,
            query_id,
            child_must_drain,
            task_count,
            catalog_version.clone(),
            writing,
        )))
        .await?;
    }

    let stage_id = fragment.id;

    let write = writing.filter(|w| w.stages.contains(&stage_id));
    let (plan_json, catalog_version) = serialize_fragment_plan(
        &fragment.root,
        catalog_version.as_deref(),
        write.map(|w| w.catalog.as_str()),
    )?;

    // W3-Hash.6 (2026-05-20): distinguish β producer from α consumer.
    // Trino uses α: N parallel tasks each emitting 1 output partition.
    // arneb's hash producer (a Source fragment with Hash output) acts
    // as β: 1 task with N output buckets (RepartitionExec inside the
    // task hashes rows into N buffers). The consumer of that — a
    // HashPartitioned join fragment — is α: N parallel tasks each
    // fetching its own bucket from the 1 producer task and emitting
    // its own slice of the join result. Mismatch between these two
    // (e.g. task_count == output_partitions == N → N² buffers) was the
    // 2026-05-20 first-attempt regression.
    //
    // M×N (2026-05-20, step 2): when a HashPartitioned fragment's own
    // output_partitioning carries non-empty hash columns, some downstream
    // stage demands partitioning on those keys — the α task itself must
    // also re-hash its slice into N output partitions (becoming an
    // α-producer too). Downstream task k pulls partition k from every
    // upstream α task → full M×N exchange. Inert until the fragmenter
    // gate (step 4) populates non-empty columns on a HashPartitioned
    // fragment's output_partitioning; today only Source fragments get
    // non-empty hash columns on their output.
    let output_partitions = output_partition_count(fragment);

    let task_count = task_count as usize;

    // dist-mxn-nested-joins T2 (2026-06-05): log how each fragment is
    // classified so the trace shows which join fragments land on the
    // `(N,N)` vs `(N,1)` path. Gated by `ARNEB_TRACE_FRAGMENTS`.
    if fragments_traced() {
        eprintln!(
            "[FRAGTRACE] SCHEDULE stage={} type={} output={:?} -> task_count={task_count} output_partitions={output_partitions} root={}",
            fragment.id.0,
            fragment.fragment_type,
            fragment.output_partitioning,
            plan_node_label(&fragment.root),
        );
    }

    // W3-Hash.4 (2026-05-20): tell the worker which columns to hash
    // on when it has to fan out into multiple output partitions.
    // Derived from `fragment.output_partitioning`; empty when the
    // fragment is single-partition. Hoisted out of the per-task loop
    // since it depends on `fragment`, not on `consumer_k`.
    let output_hash_columns: Vec<u32> = match &fragment.output_partitioning {
        arneb_planner::PartitioningScheme::Hash { columns, .. } => {
            columns.iter().map(|c| *c as u32).collect()
        }
        _ => Vec::new(),
    };

    for consumer_k in 0..task_count as u32 {
        let task_id = TaskId {
            stage_id,
            partition_id: consumer_k,
        };
        let worker_idx = ((stage_id.0 as usize)
            .wrapping_mul(31)
            .wrapping_add(consumer_k as usize))
            % workers.len();
        let worker = &workers[worker_idx];

        // M×N (2026-05-20, step 3a): build this consumer's source_exchanges.
        // For each child upstream:
        //   - if the child's output_partitioning has non-empty hash columns,
        //     the child is a multi-partition producer (β: 1 task × N parts,
        //     or α-producer-and-consumer: M tasks × N parts each). Parallel
        //     consumers pull partition_id = consumer_k from every upstream
        //     task; single-task gather consumers pull every bucket.
        //   - else the child is a single-partition producer per task; this
        //     consumer task pulls partition_id = 0 from each.
        // Pre-M×N behaviour was hardcoded partition_id = 0 for all consumers,
        // which silently fragmented data across α-producer outputs.
        let source_exchanges: Vec<arneb_rpc::SourceExchange> = fragment
            .source_fragments
            .iter()
            .flat_map(|child| {
                let first_ticket = shared.first_ticket(child.id);
                let partition_ids: Vec<u32> =
                    exchange_partition_ids_for_consumer(child, consumer_k, task_count as u32)
                        .into_iter()
                        .map(|partition_id| first_ticket + partition_id)
                        .collect();
                stage_results
                    .get(&child.id.0)
                    .into_iter()
                    .flat_map(move |entries| {
                        let partition_ids = partition_ids.clone();
                        entries
                            .iter()
                            .flat_map(move |(addr, task_id, _upstream_pid)| {
                                let partition_ids = partition_ids.clone();
                                partition_ids.into_iter().map(move |partition_id| {
                                    arneb_rpc::SourceExchange {
                                        source_stage_id: child.id.0,
                                        source_task_id: task_id.clone(),
                                        flight_address: addr.clone(),
                                        partition_id,
                                        // A2.2 (2026-05-28): propagate broadcast
                                        // flag from the child fragment's output
                                        // partitioning. Consumer side is purely
                                        // informational at this point — the
                                        // server's `do_get` dispatches on the
                                        // producer-side BufferKind. (A2.3 will
                                        // consume this flag to skip probe-side
                                        // RepartitionExec wrap.)
                                        broadcast: matches!(
                                            &child.output_partitioning,
                                            arneb_planner::PartitioningScheme::Broadcast
                                        ),
                                    }
                                })
                            })
                    })
            })
            .collect();

        let descriptor = arneb_rpc::TaskDescriptor {
            task_id,
            stage_id,
            query_id: *query_id,
            plan_json: plan_json.clone(),
            output_partitions,
            output_hash_columns: output_hash_columns.clone(),
            // A2.2 (2026-05-28): broadcast flag from this fragment's
            // output partitioning. When true, `task_manager` allocates
            // a `BroadcastOutputBuffer` instead of a partitioned one
            // and runs a single pumper per task. A SOURCE broadcast
            // fragment runs as 1 task (or M striped scan tasks); a
            // HashPartitioned broadcast fragment runs one task per
            // upstream hash bucket (per `task_count_for_fragment`), and
            // consumers union every task's broadcast output.
            broadcast: matches!(
                fragment.output_partitioning,
                arneb_planner::PartitioningScheme::Broadcast
            ),
            broadcast_consumers: shared.broadcast_consumers(stage_id, consumer_tasks),
            output_readers,
            source_exchanges,
            // q21 SF30 fix: fail loud on a mid-stream consumer drop when the
            // consumer must drain this output fully (silent truncation guard).
            must_drain: consumer_must_drain,
            // A1.3 (2026-05-27): empty until A1.5 lets producers
            // populate the coord-side `DynamicFilterService` with
            // resolved Domains. Until then the worker collector
            // starts empty and the scan side has nothing to consume.
            pending_dynamic_filters: Vec::new(),
            write: write.map(|w| w.write.clone()),
            // Multi-worker scan parallelism: M (one task per worker) for an
            // A1-fused scan SOURCE fragment, else 1. The worker strides the
            // scan by (task_id.partition_id, scan_task_count).
            scan_task_count,
            catalog_version: catalog_version.clone(),
            // One value for every task of the query, whatever each worker's
            // own environment says (#534).
            dynamic_filtering: Some(crate::dynamic_filter::distributed_df_enabled()),
        };

        let flight_addr = flight_address(&worker.address);
        tracing::info!(
            stage_id = %stage_id,
            partition = consumer_k,
            worker = %worker.worker_id,
            "submitting task"
        );

        if let Err(e) = arneb_rpc::submit_task(&flight_addr, &descriptor).await {
            if is_transport_failure(&e) {
                registry.mark_dead(&worker.worker_id, &e);
                return Err(ExecutionError::WorkerLost {
                    worker_id: worker.worker_id.clone(),
                    address: flight_addr,
                    reason: format!("unreachable: task submission failed: {e}"),
                });
            }
            return Err(ExecutionError::InvalidOperation(format!(
                "task submission failed: {e}"
            )));
        }

        let buffer_key = format!("{query_id}.{task_id}");
        // Keep this directory as one entry per scheduled task. The third tuple
        // field is only the default single-partition ticket; coord-side root
        // execution expands hash-output tasks into all bucket tickets before
        // physical planning. Dynamic-filter notification code also relies on
        // this map staying one-entry-per-task.
        stage_results
            .entry(stage_id.0)
            .or_default()
            .push((flight_addr, buffer_key, 0));
    }

    // No sleep here — `ExchangeClient::fetch_partition` retries on `NotFound`
    // until the worker registers its `OutputBuffer` (at the end of
    // `task_manager::execute_task`). That lets coord proceed immediately
    // and naturally back-pressures on actual task duration instead of a
    // hardcoded 500ms guess. The buffer-key format
    // `format!("{query_id}.{task_id}")` matches what the worker uses to
    // index `flight_state.buffers`, so do_get from a peer worker (W2.2
    // path) finds the right buffer even if stage numbering collides
    // across queries.

    Ok(())
}

/// How many partitions each task of `fragment` writes.
pub(crate) fn output_partition_count(fragment: &arneb_planner::PlanFragment) -> usize {
    match (&fragment.fragment_type, &fragment.output_partitioning) {
        (
            arneb_planner::FragmentType::Source | arneb_planner::FragmentType::Fixed,
            arneb_planner::PartitioningScheme::Hash {
                partition_count, ..
            },
        ) => *partition_count, // β producer
        (
            arneb_planner::FragmentType::HashPartitioned,
            arneb_planner::PartitioningScheme::Hash {
                partition_count,
                columns,
            },
        ) if !columns.is_empty() => *partition_count, // M×N α producer-AND-consumer
        _ => 1,
    }
}

pub(crate) fn hash_output_bucket_count(fragment: &arneb_planner::PlanFragment) -> Option<usize> {
    match &fragment.output_partitioning {
        arneb_planner::PartitioningScheme::Hash {
            columns,
            partition_count,
        } if !columns.is_empty() => Some(*partition_count),
        _ => None,
    }
}

fn exchange_partition_ids_for_consumer(
    producer: &arneb_planner::PlanFragment,
    consumer_k: u32,
    consumer_task_count: u32,
) -> Vec<u32> {
    // Every consumer reads all of a broadcast output; the ticket's partition
    // names the consumer, so the producer sees when all are done (#181).
    if matches!(
        producer.output_partitioning,
        arneb_planner::PartitioningScheme::Broadcast
    ) {
        return vec![consumer_k];
    }
    match hash_output_bucket_count(producer) {
        Some(partition_count) if consumer_task_count <= 1 => (0..partition_count as u32).collect(),
        Some(_) => vec![consumer_k],
        None => vec![0],
    }
}

fn expand_stage_results_for_single_consumer(
    producers: &[arneb_planner::PlanFragment],
    stage_results: &std::collections::HashMap<u32, Vec<(String, String, u32)>>,
) -> std::collections::HashMap<u32, Vec<(String, String, u32)>> {
    let mut expanded = stage_results.clone();
    for producer in producers {
        let Some(partition_count) = hash_output_bucket_count(producer) else {
            continue;
        };
        let Some(entries) = stage_results.get(&producer.id.0) else {
            continue;
        };
        expanded.insert(
            producer.id.0,
            entries
                .iter()
                .flat_map(|(addr, task_id, _)| {
                    (0..partition_count as u32)
                        .map(move |partition_id| (addr.clone(), task_id.clone(), partition_id))
                })
                .collect(),
        );
    }
    expanded
}

/// A1.5 (2026-05-27): one producer entry from a fragment walk —
/// declares that the `stage_id`-th fragment (running `task_count`
/// parallel tasks) emits a Domain for `df_id` from its HJ/SJ build.
struct DfProducer {
    df_id: DynamicFilterId,
    stage_id: StageId,
    task_count: u32,
}

/// A1.5: one consumer entry — declares that the `stage_id`-th
/// fragment's TableScan awaits a Domain for `df_id`.
struct DfConsumer {
    df_id: DynamicFilterId,
    stage_id: StageId,
}

/// Walk a fragment tree (root + every child) and enumerate every
/// `dynamic_filter_ids` entry on a `Join` / `SemiJoin`. The producing
/// stage is the fragment containing the join.
fn collect_df_producers(
    root: &arneb_planner::PlanFragment,
    worker_count: usize,
) -> Vec<DfProducer> {
    let mut out = Vec::new();
    with_planning_stack(|| {
        visit_fragments(root, &mut |f| {
            let tc =
                effective_task_count_for_fragment(f, worker_count, data_parallel_scan_enabled());
            let join_tc = join_df_task_count_for_fragment(f, tc);
            collect_producers_from_plan(&f.root, f.id, tc, join_tc, &mut out);
        })
    });
    out
}

fn join_df_task_count_for_fragment(fragment: &arneb_planner::PlanFragment, task_count: u32) -> u32 {
    match &fragment.output_partitioning {
        arneb_planner::PartitioningScheme::Hash {
            partition_count, ..
        } => (*partition_count as u32).max(task_count),
        _ => task_count,
    }
}

/// Walk a fragment tree and enumerate every TableScan's
/// `dynamic_filters_consumed`. The consumer stage is the fragment
/// containing the scan.
fn collect_df_consumers(root: &arneb_planner::PlanFragment) -> Vec<DfConsumer> {
    let mut out = Vec::new();
    with_planning_stack(|| {
        visit_fragments(root, &mut |f| {
            collect_consumers_from_plan(&f.root, f.id, &mut out);
        })
    });
    out
}

fn visit_fragments<F: FnMut(&arneb_planner::PlanFragment)>(
    fragment: &arneb_planner::PlanFragment,
    visitor: &mut F,
) {
    visitor(fragment);
    for child in &fragment.source_fragments {
        visit_fragments(child, visitor);
    }
}

fn collect_producers_from_plan(
    plan: &LogicalPlan,
    stage_id: StageId,
    task_count: u32,
    join_task_count: u32,
    out: &mut Vec<DfProducer>,
) {
    use LogicalPlan as L;
    match plan {
        L::Join {
            dynamic_filter_ids,
            left,
            right,
            ..
        } => {
            for p in dynamic_filter_ids {
                out.push(DfProducer {
                    df_id: p.id,
                    stage_id,
                    task_count,
                });
            }
            collect_producers_from_plan(left, stage_id, task_count, join_task_count, out);
            collect_producers_from_plan(right, stage_id, task_count, join_task_count, out);
        }
        L::SemiJoin {
            dynamic_filter_ids,
            probe_side_filter_ids,
            left,
            right,
            ..
        } => {
            for p in dynamic_filter_ids {
                out.push(DfProducer {
                    df_id: p.id,
                    stage_id,
                    task_count,
                });
            }
            // Probe-side filters are published once per join task, after
            // that task drains its slice of the left input, so the
            // coordinator expects one report per hash partition.
            for p in probe_side_filter_ids {
                out.push(DfProducer {
                    df_id: p.id,
                    stage_id,
                    task_count: join_task_count,
                });
            }
            collect_producers_from_plan(left, stage_id, task_count, join_task_count, out);
            collect_producers_from_plan(right, stage_id, task_count, join_task_count, out);
        }
        L::AntiJoin {
            probe_side_filter_ids,
            left,
            right,
            ..
        } => {
            for p in probe_side_filter_ids {
                out.push(DfProducer {
                    df_id: p.id,
                    stage_id,
                    task_count: join_task_count,
                });
            }
            collect_producers_from_plan(left, stage_id, task_count, join_task_count, out);
            collect_producers_from_plan(right, stage_id, task_count, join_task_count, out);
        }
        L::Filter { input, .. }
        | L::Projection { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Distinct { input, .. }
        | L::Explain { input, .. }
        | L::Window { input, .. }
        | L::ProjectSet { input, .. }
        | L::AssignUniqueId { input, .. } => {
            collect_producers_from_plan(input, stage_id, task_count, join_task_count, out);
        }
        L::Intersect { left, right, .. } | L::Except { left, right, .. } => {
            collect_producers_from_plan(left, stage_id, task_count, join_task_count, out);
            collect_producers_from_plan(right, stage_id, task_count, join_task_count, out);
        }
        L::UnionAll { inputs } => {
            for i in inputs {
                collect_producers_from_plan(i, stage_id, task_count, join_task_count, out);
            }
        }
        _ => {}
    }
}

fn collect_consumers_from_plan(plan: &LogicalPlan, stage_id: StageId, out: &mut Vec<DfConsumer>) {
    use LogicalPlan as L;
    match plan {
        L::TableScan {
            dynamic_filters_consumed,
            ..
        } => {
            for c in dynamic_filters_consumed {
                out.push(DfConsumer {
                    df_id: c.id,
                    stage_id,
                });
            }
        }
        L::Filter { input, .. }
        | L::Projection { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Distinct { input, .. }
        | L::Explain { input, .. }
        | L::Window { input, .. }
        | L::ProjectSet { input, .. }
        | L::AssignUniqueId { input, .. } => {
            collect_consumers_from_plan(input, stage_id, out);
        }
        L::Join { left, right, .. }
        | L::SemiJoin { left, right, .. }
        | L::AntiJoin { left, right, .. }
        | L::Intersect { left, right, .. }
        | L::Except { left, right, .. } => {
            collect_consumers_from_plan(left, stage_id, out);
            collect_consumers_from_plan(right, stage_id, out);
        }
        L::UnionAll { inputs } => {
            for i in inputs {
                collect_consumers_from_plan(i, stage_id, out);
            }
        }
        _ => {}
    }
}

/// Base task-count derivation used before data-parallel scan overrides.
fn task_count_for_fragment(fragment: &arneb_planner::PlanFragment) -> u32 {
    match (&fragment.fragment_type, &fragment.output_partitioning) {
        (arneb_planner::FragmentType::Source, arneb_planner::PartitioningScheme::Hash { .. }) => 1, // β producer: 1 task, N output partitions
        (
            arneb_planner::FragmentType::HashPartitioned,
            arneb_planner::PartitioningScheme::Hash {
                partition_count, ..
            },
        ) => *partition_count as u32, // α consumer (or α producer-and-consumer)
        (
            arneb_planner::FragmentType::HashPartitioned,
            arneb_planner::PartitioningScheme::Broadcast,
        ) => {
            let Some(bucket_count) = fragment
                .source_fragments
                .first()
                .and_then(hash_output_bucket_count)
            else {
                return 1;
            };
            // Every source must expose the same buckets for task k to read only bucket k.
            if fragment
                .source_fragments
                .iter()
                .all(|source| hash_output_bucket_count(source) == Some(bucket_count))
            {
                bucket_count as u32
            } else {
                1
            }
        }
        _ => 1,
    }
}

/// Effective task count for DF registration, using the scheduling calculation.
fn effective_task_count_for_fragment(
    fragment: &arneb_planner::PlanFragment,
    worker_count: usize,
    data_parallel_scan_enabled: bool,
) -> u32 {
    fragment_task_counts(fragment, worker_count, data_parallel_scan_enabled).0
}

/// Return the scheduled task count and scan parallelism.
pub(crate) fn fragment_task_counts(
    fragment: &arneb_planner::PlanFragment,
    worker_count: usize,
    data_parallel_scan_enabled: bool,
) -> (u32, usize) {
    let scan_task_count = scan_task_count_for_fragment(
        &fragment.fragment_type,
        &fragment.root,
        worker_count,
        data_parallel_scan_enabled,
    );
    let task_count = if scan_task_count > 1 {
        scan_task_count as u32
    } else {
        task_count_for_fragment(fragment)
    };
    (task_count, scan_task_count)
}

/// RAII guard that drops a query's `DynamicFilterService` entry when
/// the executor returns, including the error paths inside `execute`.
/// A1.3 — keeps the registry from leaking per-query state.
struct DfRegistrationGuard {
    registry: DynamicFilterServiceRegistry,
    query_id: QueryId,
}

impl Drop for DfRegistrationGuard {
    fn drop(&mut self) {
        self.registry.unregister(&self.query_id);
    }
}

fn count_fragments(fragment: &arneb_planner::PlanFragment) -> usize {
    1 + fragment
        .source_fragments
        .iter()
        .map(count_fragments)
        .sum::<usize>()
}

fn scan_task_count_for_fragment(
    fragment_type: &arneb_planner::FragmentType,
    root: &LogicalPlan,
    worker_count: usize,
    data_parallel_scan_enabled: bool,
) -> usize {
    if !matches!(fragment_type, arneb_planner::FragmentType::Source) || worker_count <= 1 {
        return 1;
    }
    if let Some(topn) = arneb_planner::topn::scan_topn(root) {
        return if topn.primary_key { 1 } else { worker_count };
    }
    if matches!(root, LogicalPlan::PartialAggregate { .. }) || data_parallel_scan_enabled {
        worker_count
    } else {
        1
    }
}

// ---------------------------------------------------------------------------
// dist-mxn-nested-joins T2 (2026-06-05): env-gated fragment-tree trace.
//
// Set `ARNEB_TRACE_FRAGMENTS=1` on the coordinator to print, per fragment:
// id, type, output_partitioning (hash columns + count), and a within-fragment
// plan outline (descending children, stopping at the ExchangeNode boundary).
//
// This is the decisive task-2.1 artifact: it shows whether an INTERMEDIATE
// join fragment carries NON-EMPTY hash columns (→ coordinator's `(N,N)`
// α-producer-and-consumer path) or stays EMPTY (→ `(N,1)` α-consumer-only,
// the suspected row-drop / double-consume mechanism). `eprintln!` (not
// `tracing`) so it is unconditionally visible in `docker logs` regardless of
// the subscriber config. Debug diagnostic only — remove before ship.
// ---------------------------------------------------------------------------
fn fragments_traced() -> bool {
    std::env::var("ARNEB_TRACE_FRAGMENTS")
        .map(|v| v != "0" && !v.is_empty())
        .unwrap_or(false)
}

/// Whether bare-scan SOURCE fragments run data-parallel (one task per worker,
/// each striding 1/M of the DataSource partitions) like the q01 fused
/// scan+partial-agg path already does. This is a strict execution improvement —
/// validated at SF30 as cell-identical to Trino (22/22) with lower per-worker
/// peak memory and faster fact-table scans (flips q19, improves the deep joins
/// on both axes) — so it is ON BY DEFAULT. `ARNEB_DATA_PARALLEL_SCAN=0` is a
/// disable escape-hatch (e.g. if a very large worker count makes the M×N
/// fan-out connection count a concern); any other value (or unset) keeps it on.
pub(crate) fn data_parallel_scan_enabled() -> bool {
    static DATA_PARALLEL_SCAN_ENABLED: OnceLock<bool> = OnceLock::new();

    *DATA_PARALLEL_SCAN_ENABLED.get_or_init(|| {
        let v = std::env::var("ARNEB_DATA_PARALLEL_SCAN")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(true);
        tracing::info!(
            target: "arneb::config",
            data_parallel_scan = v,
            "ARNEB_DATA_PARALLEL_SCAN effective value (default on; =0 to disable)"
        );
        v
    })
}

/// Compact label for a single logical-plan node (no recursion).
fn plan_node_label(plan: &LogicalPlan) -> String {
    let base = match plan {
        LogicalPlan::Join {
            join_type,
            condition,
            ..
        } => format!("Join({join_type:?}, {condition:?})"),
        LogicalPlan::SemiJoin {
            left_key,
            right_key,
            ..
        } => format!("SemiJoin({left_key:?} = {right_key:?})"),
        LogicalPlan::AntiJoin {
            left_key,
            right_key,
            ..
        } => format!("AntiJoin({left_key:?} = {right_key:?})"),
        // Diagnostic (2026-06-09, q08 column-pruning): show the scan's
        // full schema width and the Projection's emitted column names so
        // the FRAGTRACE dump reveals exactly which columns each build /
        // intermediate carries (e.g. is `orders` pruned to its 3 join
        // columns, or does it still ship o_comment/o_clerk?).
        LogicalPlan::TableScan { table, schema, .. } => {
            format!("TableScan({table}, full={})", schema.len())
        }
        LogicalPlan::ExchangeNode { stage_id, .. } => format!("ExchangeNode(stage={})", stage_id.0),
        LogicalPlan::Projection { schema, .. } => {
            let cols: Vec<&str> = schema.iter().map(|c| c.name.as_str()).collect();
            format!("Projection[{}]", cols.join(", "))
        }
        LogicalPlan::Filter { .. } => "Filter".to_string(),
        LogicalPlan::Aggregate { .. } => "Aggregate".to_string(),
        LogicalPlan::PartialAggregate { .. } => "PartialAggregate".to_string(),
        LogicalPlan::FinalAggregate { .. } => "FinalAggregate".to_string(),
        LogicalPlan::Sort { .. } => "Sort".to_string(),
        LogicalPlan::Limit { .. } => "Limit".to_string(),
        other => {
            // Fallback: first token of the Debug repr (variant name).
            let dbg = format!("{other:?}");
            dbg.split([' ', '{', '(']).next().unwrap_or("?").to_string()
        }
    };
    // Append the node's output width so build / probe / exchange column
    // counts are visible at a glance.
    format!("{base} «w={}»", plan.schema().len())
}

fn write_plan_outline(plan: &LogicalPlan, depth: usize, out: &mut String) {
    out.push_str(&format!(
        "\n[FRAGTRACE]      {}{}",
        "  ".repeat(depth),
        plan_node_label(plan)
    ));

    for child in arneb_planner::plan_children(plan) {
        write_plan_outline(child, depth + 1, out);
    }
}

/// One stage and, below it, the stages it reads, for plain `EXPLAIN`.
fn write_stage(frag: &arneb_planner::PlanFragment, out: &mut String) {
    use arneb_planner::PartitioningScheme;
    let part = match &frag.output_partitioning {
        PartitioningScheme::Hash {
            columns,
            partition_count,
        } => format!("Hash(columns={columns:?}, partitions={partition_count})"),
        other => format!("{other:?}"),
    };
    out.push_str(&format!(
        "\nStage {} [{}, output {part}]\n",
        frag.id.0, frag.fragment_type
    ));
    for line in frag.root.to_string().lines() {
        out.push_str("  ");
        out.push_str(line);
        out.push('\n');
    }
    for child in &frag.source_fragments {
        write_stage(child, out);
    }
}

fn trace_fragment_tree(frag: &arneb_planner::PlanFragment) {
    use arneb_planner::PartitioningScheme;
    let part = match &frag.output_partitioning {
        PartitioningScheme::Hash {
            columns,
            partition_count,
        } => format!("Hash{{cols={columns:?}, n={partition_count}}}"),
        other => format!("{other:?}"),
    };
    let srcs: Vec<u32> = frag.source_fragments.iter().map(|c| c.id.0).collect();
    let mut outline = String::new();
    write_plan_outline(&frag.root, 0, &mut outline);
    eprintln!(
        "[FRAGTRACE] id={} type={} output={part} sources={srcs:?}{outline}",
        frag.id.0, frag.fragment_type,
    );
    for child in &frag.source_fragments {
        trace_fragment_tree(child);
    }
}

#[async_trait]
impl DistributedExecutor for QueryCoordinator {
    async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        self.execute(plan, exec_ctx)
            .await
            .map_err(ArnebError::Execution)
    }

    async fn execute_into(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
        sink: &mut dyn BatchSink,
    ) -> Result<(), ArnebError> {
        self.execute_into(plan, exec_ctx, sink)
            .await
            .map_err(ArnebError::Execution)
    }

    fn has_workers(&self) -> bool {
        self.has_workers()
    }

    fn dynamic_filtering(&self) -> bool {
        crate::dynamic_filter::distributed_df_enabled()
    }

    fn explain(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Option<String>, ArnebError> {
        self.explain_stages(plan, exec_ctx)
            .map(Some)
            .map_err(ArnebError::Execution)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(id: &str, address: &str) -> arneb_scheduler::WorkerInfo {
        arneb_scheduler::WorkerInfo {
            worker_id: id.to_string(),
            address: address.to_string(),
            last_heartbeat: std::time::Instant::now(),
            max_splits: 256,
            alive: true,
            version: env!("CARGO_PKG_VERSION").to_string(),
            draining: false,
            suspect: false,
        }
    }

    /// Round 5: a task carries only the fingerprints of the catalogs its
    /// fragment scans (an unqualified scan's default catalog included),
    /// with the epoch, generation and defaults unchanged.
    #[test]
    fn a_task_carries_only_its_scanned_catalogs() {
        let version = arneb_common::CatalogVersion {
            epoch: 9,
            generation: 4,
            catalogs: [("lake", 1), ("pg", 2), ("other", 3)]
                .into_iter()
                .map(|(n, f)| (n.to_owned(), f))
                .collect(),
            default_catalog: "lake".into(),
            default_schema: "default".into(),
        };
        let scan = |catalog: Option<&str>| {
            serde_json::json!({"TableScan": {
                "table": {"catalog": catalog, "schema": "s", "table": "t"},
                "schema": [], "alias": null
            }})
        };
        let plan = serde_json::json!({"Join": {
            "left": scan(Some("pg")),
            "right": {"Filter": {"input": scan(None)}}
        }});
        let filtered = scanned_catalog_version(&version, &plan, None);
        assert_eq!(filtered.catalogs.keys().collect::<Vec<_>>(), ["lake", "pg"]);
        assert_eq!(
            (
                filtered.epoch,
                filtered.generation,
                filtered.default_catalog.as_str()
            ),
            (9, 4, "lake")
        );
        // A real fragment plan serializes its scan the same way.
        let real = arneb_planner::LogicalPlan::TableScan {
            table: arneb_common::types::TableReference {
                catalog: Some("other".into()),
                schema: Some("s".into()),
                table: "t".into(),
            },
            schema: vec![],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Default::default(),
        };
        let filtered =
            scanned_catalog_version(&version, &serde_json::to_value(&real).unwrap(), Some("pg"));
        assert_eq!(
            filtered.catalogs.keys().collect::<Vec<_>>(),
            ["other", "pg"]
        );
    }

    /// Round 6: a fragment holding a `Decimal128` literal outside the
    /// i64/u64 range still serializes (`to_value` refused it), and its
    /// scanned catalogs are still found.
    #[tokio::test]
    async fn a_fragment_with_a_large_decimal_literal_serializes() {
        use arneb_catalog::CatalogManager;
        use arneb_connectors::memory::{MemoryCatalog, MemorySchema, MemoryTable};

        let table = Arc::new(MemoryTable::new(
            vec![arneb_common::types::ColumnInfo {
                name: "id".into(),
                data_type: arneb_common::types::DataType::Int32,
                nullable: false,
            }],
            vec![],
        ));
        let mem_schema = Arc::new(MemorySchema::new());
        mem_schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", mem_schema);
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let statement = arneb_sql_parser::parse(
            "SELECT id, CAST('123456789012345678901' AS DECIMAL(38,0)) FROM t",
        )
        .unwrap();
        let plan = arneb_planner::QueryPlanner::new(&cm)
            .plan_statement(&statement)
            .await
            .unwrap();
        // As the protocol layer runs it: the optimizer folds the cast into
        // a `Decimal128` literal.
        let plan = arneb_planner::LogicalOptimizer::default_rules()
            .optimize(plan)
            .unwrap();
        let root = arneb_planner::PlanFragmenter::new().fragment(plan);
        let version = arneb_common::CatalogVersion {
            epoch: 1,
            generation: 2,
            catalogs: [("memory", 1), ("other", 2)]
                .into_iter()
                .map(|(n, f)| (n.to_owned(), f))
                .collect(),
            default_catalog: "memory".into(),
            default_schema: "default".into(),
        };
        let mut fragments = vec![&root];
        let mut scanned = Vec::new();
        while let Some(fragment) = fragments.pop() {
            fragments.extend(&fragment.source_fragments);
            let (json, filtered) = serialize_fragment_plan(&fragment.root, Some(&version), None)
                .unwrap_or_else(|e| panic!("{e}"));
            assert!(serde_json::from_str::<LogicalPlan>(&json).is_ok(), "{json}");
            scanned.extend(filtered.unwrap().catalogs.into_keys());
        }
        assert!(
            scanned.iter().any(|c| c == "memory") && !scanned.iter().any(|c| c == "other"),
            "{scanned:?}"
        );
        // The literal itself survives the round trip.
        let json = serde_json::to_string(&root.root).unwrap();
        let all = std::iter::once(json)
            .chain(
                root.source_fragments
                    .iter()
                    .map(|f| serde_json::to_string(&f.root).unwrap()),
            )
            .collect::<String>();
        assert!(
            all.contains(r#""Decimal128":{"value":123456789012345678901"#),
            "{all}"
        );
    }

    #[tokio::test]
    async fn watch_resolves_when_a_query_worker_is_lost() {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("w1".into(), "http://w1:9090".into(), 256);
        registry.mark_dead("w1", "test");
        let lost = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            watch_workers(
                &registry,
                &["w1".to_string()],
                std::time::Duration::from_millis(20),
            ),
        )
        .await
        .expect("a lost worker is detected");
        assert_eq!(lost.worker_id, "w1");
        let message = lost_worker_error(&lost).to_string();
        assert!(
            message.contains("worker 'w1' (http://w1:9090) lost"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn watch_stays_pending_while_workers_heartbeat() {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("w1".into(), "http://w1:9090".into(), 256);
        let watched = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            watch_workers(
                &registry,
                &["w1".to_string()],
                std::time::Duration::from_millis(20),
            ),
        )
        .await;
        assert!(watched.is_err(), "no worker is lost");
    }

    #[test]
    fn transport_failures_are_told_apart_from_remote_errors() {
        assert!(is_transport_failure(
            "failed to connect to http://w2:9090: transport error"
        ));
        assert!(is_transport_failure(
            "h2 protocol error: error reading a body from connection: BrokenPipe"
        ));
        assert!(!is_transport_failure(
            "remote task q.1.0 on http://w2:9090 failed: query exceeded memory limit"
        ));
    }

    #[test]
    fn a_broken_stream_is_blamed_on_the_innermost_worker_and_marks_it_dead() {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("worker-1".into(), "http://w1:9090".into(), 256);
        registry.heartbeat("worker-2".into(), "http://w2:9090".into(), 256);
        let workers = [
            worker("worker-1", "http://w1:9090"),
            worker("worker-2", "http://w2:9090"),
        ];
        let err = ExecutionError::InvalidOperation(
            "Flight stream error from http://w1:9090: remote task failed: \
             Flight stream error from http://w2:9090: h2 protocol error: broken pipe"
                .to_string(),
        );
        let message = attribute_worker_failure(err, &workers, &registry).to_string();
        assert!(
            message.starts_with("invalid operation: worker 'worker-2' (http://w2:9090) failed"),
            "{message}"
        );
        let alive: Vec<_> = registry
            .alive_workers()
            .into_iter()
            .map(|w| w.worker_id)
            .collect();
        assert_eq!(alive, vec!["worker-1".to_string()]);
    }

    /// #187: the loss is typed where it is detected, and an already
    /// attributed loss is kept as it is, even when wrapped by operators.
    #[test]
    fn a_broken_stream_becomes_a_typed_worker_loss() {
        let registry = two_worker_registry();
        let workers = [
            worker("worker-1", "http://w1:9090"),
            worker("worker-2", "http://w2:9090"),
        ];
        let err = ExecutionError::InvalidOperation(
            "Flight stream error from http://w2:9090: broken pipe".to_string(),
        );
        let lost = attribute_worker_failure(err, &workers, &registry);
        assert!(
            matches!(&lost, ExecutionError::WorkerLost { worker_id, address, .. }
                if worker_id == "worker-2" && address == "http://w2:9090"),
            "{lost:?}"
        );

        // A loss raised earlier (the task submission found worker-1
        // unreachable) is not re-attributed to the worker named last.
        let earlier = ExecutionError::upstream(
            "root stage collection failed",
            ExecutionError::WorkerLost {
                worker_id: "worker-1".into(),
                address: "http://w1:9090".into(),
                reason: "unreachable: task submission failed: \
                         transport error from http://w2:9090"
                    .into(),
            },
        );
        let kept = attribute_worker_failure(earlier, &workers, &registry);
        assert!(
            matches!(&kept, ExecutionError::WorkerLost { worker_id, .. } if worker_id == "worker-1"),
            "{kept:?}"
        );
    }

    #[test]
    fn a_remote_error_is_not_blamed_on_a_worker() {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("worker-1".into(), "http://w1:9090".into(), 256);
        let workers = [worker("worker-1", "http://w1:9090")];
        let err = ExecutionError::InvalidOperation(
            "remote task q.1.0 on http://w1:9090 failed: division by zero".to_string(),
        );
        let message = attribute_worker_failure(err, &workers, &registry).to_string();
        assert!(!message.contains("worker 'worker-1'"), "{message}");
        assert_eq!(registry.alive_count(), 1);
    }

    fn quick_retry(max_retries: u32) -> Option<QueryRetry> {
        Some(QueryRetry {
            max_retries,
            initial_delay: std::time::Duration::from_millis(1),
        })
    }

    fn two_worker_registry() -> arneb_scheduler::NodeRegistry {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("worker-1".into(), "http://w1:9090".into(), 256);
        registry.heartbeat("worker-2".into(), "http://w2:9090".into(), 256);
        registry
    }

    fn failure(message: &str) -> ExecutionError {
        ExecutionError::InvalidOperation(message.to_string())
    }

    /// `worker-2` lost to a broken connection, as `attribute_worker_failure`
    /// reports it.
    fn worker_2_lost() -> ExecutionError {
        ExecutionError::WorkerLost {
            worker_id: "worker-2".to_string(),
            address: "http://w2:9090".to_string(),
            reason: "failed: broken pipe".to_string(),
        }
    }

    /// What one attempt of a scripted query does.
    #[derive(Clone, Copy)]
    enum Step {
        /// Loses `worker-2` and fails with a transport error.
        Lose,
        /// Fails with a SQL error.
        Error,
        /// Fails with a SQL error while `worker-2` is lost at the same moment.
        ErrorWhileLosing,
        /// Loses `worker-2`, which heartbeats back before the run's failure
        /// reaches the retry loop.
        LoseAndRecover,
        /// Succeeds.
        Ok,
    }

    /// Runs `with_query_retry` over scripted attempts, one [`Step`] per
    /// run (the last step repeats). Returns the result and the number of runs.
    async fn run_script(
        retry: Option<QueryRetry>,
        registry: &arneb_scheduler::NodeRegistry,
        script: &[Step],
    ) -> (Result<u32, String>, usize) {
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let result = with_query_retry(retry, registry, || {
            let n = runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let step = script[n.min(script.len() - 1)];
            async move {
                match step {
                    Step::Lose => {
                        registry.mark_dead("worker-2", "transport failure during query");
                        Err(worker_2_lost())
                    }
                    Step::Error => Err(failure("division by zero")),
                    Step::ErrorWhileLosing => {
                        registry.mark_dead("worker-2", "transport failure during query");
                        Err(failure("division by zero"))
                    }
                    Step::LoseAndRecover => {
                        registry.mark_dead("worker-2", "transport failure during query");
                        registry.heartbeat("worker-2".into(), "http://w2:9090".into(), 256);
                        Err(worker_2_lost())
                    }
                    Step::Ok => Ok(n as u32),
                }
            }
        })
        .await
        .map_err(|e| e.to_string());
        (result, runs.load(std::sync::atomic::Ordering::SeqCst))
    }

    #[tokio::test]
    async fn retry_off_returns_the_first_failure() {
        let registry = two_worker_registry();
        let (result, runs) = run_script(None, &registry, &[Step::Lose, Step::Ok]).await;
        assert!(result.unwrap_err().contains("worker 'worker-2'"));
        assert_eq!(runs, 1);
    }

    #[tokio::test]
    async fn a_lost_worker_reruns_the_query_on_the_rest() {
        let registry = two_worker_registry();
        let (result, runs) = run_script(quick_retry(4), &registry, &[Step::Lose, Step::Ok]).await;
        assert_eq!(result, Ok(1));
        assert_eq!(runs, 2);
        let active: Vec<_> = registry
            .active_workers()
            .into_iter()
            .map(|w| w.worker_id)
            .collect();
        assert_eq!(active, vec!["worker-1".to_string()]);
    }

    #[tokio::test]
    async fn a_failure_without_a_lost_worker_is_not_retried() {
        let registry = two_worker_registry();
        let (result, runs) = run_script(quick_retry(4), &registry, &[Step::Error, Step::Ok]).await;
        assert_eq!(result.unwrap_err(), "invalid operation: division by zero");
        assert_eq!(runs, 1);
    }

    /// #187: the cause is the run's own error, so a SQL error is not
    /// re-run because a worker happened to be lost at the same moment.
    #[tokio::test]
    async fn a_sql_error_is_not_retried_when_a_worker_is_lost_at_the_same_moment() {
        let registry = two_worker_registry();
        let (result, runs) = run_script(
            quick_retry(4),
            &registry,
            &[Step::ErrorWhileLosing, Step::Ok],
        )
        .await;
        assert_eq!(result.unwrap_err(), "invalid operation: division by zero");
        assert_eq!(runs, 1);
    }

    /// #187: a run that failed because a worker was lost is re-run even if
    /// that worker heartbeats back before the retry loop sees the failure.
    #[tokio::test]
    async fn a_lost_worker_that_heartbeats_back_is_still_retried() {
        let registry = two_worker_registry();
        let (result, runs) =
            run_script(quick_retry(4), &registry, &[Step::LoseAndRecover, Step::Ok]).await;
        assert_eq!(result, Ok(1));
        assert_eq!(runs, 2);
    }

    #[tokio::test]
    async fn retries_stop_at_the_limit_with_the_last_error() {
        let registry = two_worker_registry();
        // Each run loses worker-2 again (it heartbeats back in between).
        let registry_ref = &registry;
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let result: Result<(), _> = with_query_retry(quick_retry(2), registry_ref, || {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            registry_ref.heartbeat("worker-2".into(), "http://w2:9090".into(), 256);
            async move {
                registry_ref.mark_dead("worker-2", "transport failure during query");
                Err(worker_2_lost())
            }
        })
        .await;
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("worker 'worker-2'"));
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn no_retry_when_no_worker_is_left() {
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("worker-2".into(), "http://w2:9090".into(), 256);
        let (result, runs) = run_script(quick_retry(4), &registry, &[Step::Lose, Step::Ok]).await;
        assert!(result.is_err());
        assert_eq!(runs, 1);
    }

    #[test]
    fn writes_are_never_retried_and_delays_double_up_to_the_cap() {
        let insert = LogicalPlan::InsertInto {
            table: TableReference::table("t"),
            planned: Default::default(),
            source: Box::new(scan()),
        };
        assert!(insert.writes_data());
        assert!(LogicalPlan::Explain {
            input: Box::new(insert),
            analyze: true,
        }
        .writes_data());
        assert!(!partial_aggregate().writes_data());

        let retry = QueryRetry::new(10);
        let secs: Vec<u64> = (0..6).map(|n| retry.delay(n).as_secs()).collect();
        assert_eq!(secs, vec![1, 2, 4, 8, 10, 10]);
    }

    /// A Flight server whose `cancel_query` callback records query ids,
    /// and whose `release_query` callback records them as `released`.
    /// Waits until `done` holds, up to 5 s, so a test does not depend on how
    /// fast a cancel or release RPC reaches a recording worker.
    async fn eventually(done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !done() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    async fn recording_worker() -> (String, Arc<std::sync::Mutex<Vec<QueryId>>>) {
        let (addr, seen, _) = recording_worker_with_releases().await;
        (addr, seen)
    }

    async fn recording_worker_with_releases() -> (
        String,
        Arc<std::sync::Mutex<Vec<QueryId>>>,
        Arc<std::sync::Mutex<Vec<QueryId>>>,
    ) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let released = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut state = arneb_rpc::FlightState::new();
        let s = seen.clone();
        state.set_cancel_query_callback(Arc::new(move |q| {
            s.lock().unwrap().push(q);
            0
        }));
        let r = released.clone();
        state.set_release_query_callback(Arc::new(move |q| {
            r.lock().unwrap().push(q);
            0
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        (addr, seen, released)
    }

    /// admission-control D4: a guard dropped before `finish` (error, panic,
    /// or the query future dropped) cancels the query on every worker; a
    /// finished one (success) releases it on the workers that ran a task,
    /// once each (worker-graceful-drain).
    #[tokio::test]
    async fn cancel_guard_cancels_on_drop_and_releases_once_finished() {
        let (a, seen_a, released_a) = recording_worker_with_releases().await;
        let (b, seen_b, released_b) = recording_worker_with_releases().await;
        let q = QueryId::new();
        drop(CancelGuard::new(q, vec![a.clone(), b.clone()]));
        eventually(|| seen_a.lock().unwrap().len() == 1 && seen_b.lock().unwrap().len() == 1).await;
        assert_eq!(*seen_a.lock().unwrap(), vec![q]);
        assert_eq!(*seen_b.lock().unwrap(), vec![q]);
        assert!(released_a.lock().unwrap().is_empty());

        let done = QueryId::new();
        let mut ok = CancelGuard::new(done, vec![a.clone(), b]);
        ok.finish([a.clone(), a]);
        drop(ok);
        eventually(|| !released_a.lock().unwrap().is_empty()).await;
        assert_eq!(seen_a.lock().unwrap().len(), 1);
        assert_eq!(seen_b.lock().unwrap().len(), 1);
        assert_eq!(*released_a.lock().unwrap(), vec![done]);
        assert!(released_b.lock().unwrap().is_empty(), "b ran no task");
    }

    /// #181: a query's start drops the cancel/release channels of workers
    /// that are no longer live at that address.
    #[tokio::test]
    async fn channels_of_departed_workers_are_dropped() {
        let (a, _, released_a) = recording_worker_with_releases().await;
        let (b, _, _) = recording_worker_with_releases().await;
        let channels = arneb_rpc::QueryChannels::new(Default::default());
        for addr in [&a, &b] {
            channels.release_query(addr, QueryId::new()).await.unwrap();
        }
        assert_eq!(channels.len(), 2);

        let registry = NodeRegistry::new(30);
        registry.heartbeat("w-a".into(), a.trim_start_matches("http://").into(), 8);
        retain_live_worker_channels(&channels, &registry);
        assert_eq!(channels.len(), 1, "b is not registered");
        channels.release_query(&a, QueryId::new()).await.unwrap();
        assert_eq!(released_a.lock().unwrap().len(), 2);

        // a moves to another address: its old channel goes too.
        registry.heartbeat("w-a".into(), "127.0.0.1:1".into(), 8);
        retain_live_worker_channels(&channels, &registry);
        assert!(channels.is_empty());
    }

    /// #145: workers are cancelled concurrently, so a worker that never
    /// answers does not hold up the cancel on the others.
    #[tokio::test]
    async fn cancel_guard_does_not_wait_on_a_hung_worker() {
        // Accepts connections and never speaks: a call to it hangs.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hung = format!("http://127.0.0.1:{}", silent.local_addr().unwrap().port());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = silent.accept().await {
                held.push(sock);
            }
        });
        let (a, seen) = recording_worker().await;
        let q = QueryId::new();
        drop(CancelGuard::new(q, vec![hung, a]));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(*seen.lock().unwrap(), vec![q]);
    }

    /// manage-api D8: a cordoned worker gets no task of a new query (the
    /// query's guard cancels on exactly the workers it was given); with
    /// every worker cordoned the query says why and how to undo it.
    #[tokio::test]
    async fn cordoned_workers_get_no_tasks() {
        let (a, seen_a) = recording_worker().await;
        let (b, seen_b) = recording_worker().await;
        let registry = arneb_scheduler::NodeRegistry::new(30);
        registry.heartbeat("w1".into(), a, 256);
        registry.heartbeat("w2".into(), b, 256);
        registry.set_cordon("w1", Some(arneb_scheduler::CordonMode::Cordon));
        let coordinator =
            QueryCoordinator::new(registry.clone(), DynamicFilterServiceRegistry::new());
        let ctx = ExecutionContext::new();
        // The recording workers run nothing, so the query fails; its guard
        // then cancels it on the workers it was scheduled onto.
        let _ = coordinator.execute(scan(), &ctx).await;
        eventually(|| !seen_b.lock().unwrap().is_empty()).await;
        assert!(seen_a.lock().unwrap().is_empty(), "w1 is cordoned");
        assert_eq!(seen_b.lock().unwrap().len(), 1);
        assert_eq!(
            registry.in_flight("w2"),
            0,
            "the attempt released its guard"
        );

        registry.set_cordon("w2", Some(arneb_scheduler::CordonMode::Drain));
        let err = coordinator
            .execute(scan(), &ctx)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("no workers available for distributed execution"),
            "{err}"
        );
        assert!(err.contains("2 cordoned"), "{err}");
        assert!(err.contains("POST /api/v2/workers/{id}/uncordon"), "{err}");
    }

    /// The fan-out is sized for the scheduled workers only: a cordoned or
    /// SIGTERM-draining worker is alive but not counted.
    #[test]
    fn the_fragmenter_is_sized_for_the_scheduled_workers() {
        let registry = two_worker_registry();
        registry.set_cordon("worker-1", Some(arneb_scheduler::CordonMode::Cordon));
        let coordinator =
            QueryCoordinator::new(registry.clone(), DynamicFilterServiceRegistry::new());
        let ctx = ExecutionContext::new();
        let (workers, guard, fragmenter) = coordinator.schedule_attempt(&ctx).ok().unwrap();
        assert_eq!(registry.alive_count(), 2);
        assert_eq!(workers.len(), 1);
        assert_eq!(fragmenter.worker_count(), 1);
        assert_eq!(
            registry.in_flight("worker-2"),
            1,
            "the guard counts the attempt"
        );
        drop(guard);
        assert_eq!(registry.in_flight("worker-2"), 0);

        let own = env!("CARGO_PKG_VERSION");
        registry.set_cordon("worker-1", None);
        registry
            .admit("worker-2".into(), "http://w2:9090".into(), 256, own, true)
            .unwrap();
        let (_, _guard, fragmenter) = coordinator.schedule_attempt(&ctx).ok().unwrap();
        assert_eq!(
            fragmenter.worker_count(),
            1,
            "a draining worker is not counted"
        );
    }

    /// Dropping the future of a query whose tasks are dispatched (here: a
    /// future parked on a guard, like `execute` awaiting the root stage)
    fn failure_report(query_id: QueryId, task: &str) -> arneb_rpc::TaskFailureReport {
        arneb_rpc::TaskFailureReport::new(
            query_id,
            task,
            &arneb_rpc::TaskFailure::resource_exhausted(format!("{task} over its limit")),
        )
    }

    /// #279: a watched query gets its first task failure; later reports,
    /// reports for other queries and reports after the attempt ended are
    /// dropped.
    #[tokio::test]
    async fn a_query_gets_only_its_own_first_task_failure() {
        let failures = TaskFailures::default();
        let (q, other) = (QueryId::new(), QueryId::new());
        let (rx, watch) = failures.watch(q);
        failures.report(failure_report(other, "other.0.0"));
        failures.report(failure_report(q, "q.2.1"));
        failures.report(failure_report(q, "q.0.0"));
        let first = tokio::time::timeout(std::time::Duration::from_secs(1), first_task_failure(rx))
            .await
            .unwrap();
        assert_eq!(first.task_id, "q.2.1");
        assert!(matches!(
            first.failure().into_execution_error("task q.2.1 failed"),
            ExecutionError::ResourceExhausted(_)
        ));
        drop(watch);
        assert_eq!(failures.watching(), 0);

        // An attempt that ends without a failure stops watching, and never
        // resolves on its own.
        let (rx, watch) = failures.watch(q);
        drop(watch);
        assert_eq!(failures.watching(), 0);
        failures.report(failure_report(q, "late.0.0"));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), first_task_failure(rx))
                .await
                .is_err()
        );
    }

    /// cancels it on the workers.
    #[tokio::test]
    async fn dropping_the_query_future_cancels_on_workers() {
        let (a, seen) = recording_worker().await;
        let q = QueryId::new();
        let fut = async move {
            let _guard = CancelGuard::new(q, vec![a]);
            futures::future::pending::<()>().await;
        };
        let handle = tokio::spawn(fut);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        handle.abort();
        let _ = handle.await;
        eventually(|| !seen.lock().unwrap().is_empty()).await;
        assert_eq!(*seen.lock().unwrap(), vec![q]);
    }
    use arneb_common::types::{ColumnInfo, DataType, TableReference};
    use arneb_planner::{FragmentType, JoinCondition, PartitioningScheme, PlanExpr, PlanFragment};

    fn schema() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "c0".to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }]
    }

    fn scan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: schema(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn partial_aggregate() -> LogicalPlan {
        LogicalPlan::PartialAggregate {
            input: Box::new(scan()),
            group_by: Vec::new(),
            aggr_exprs: Vec::new(),
            schema: schema(),
        }
    }

    #[test]
    fn scan_task_count_gates_bare_scan_on_data_parallel_knob() {
        let root = scan();

        assert_eq!(
            scan_task_count_for_fragment(&FragmentType::Source, &root, 2, true),
            2
        );
        assert_eq!(
            scan_task_count_for_fragment(&FragmentType::Source, &root, 2, false),
            1
        );
    }

    #[test]
    fn scan_task_count_for_topn_uses_one_reader_for_primary_key_order() {
        for (key, expected_tasks) in [("c0", 1), ("", 3)] {
            let mut input = scan();
            let LogicalPlan::TableScan { properties, .. } = &mut input else {
                unreachable!()
            };
            properties.insert(arneb_planner::topn::TOPN_KEY.into(), key.into());
            let root = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(input),
                    order_by: vec![arneb_planner::SortExpr {
                        expr: PlanExpr::Column {
                            index: 0,
                            name: "c0".into(),
                            span: None,
                        },
                        asc: true,
                        nulls_first: false,
                    }],
                }),
                limit: Some(5),
                offset: None,
            };
            let fragment = arneb_planner::PlanFragment {
                id: StageId(1),
                fragment_type: FragmentType::Source,
                root: root.clone(),
                output_partitioning: arneb_planner::PartitioningScheme::Single,
                source_fragments: vec![],
            };
            for data_parallel in [false, true] {
                assert_eq!(
                    fragment_task_counts(&fragment, 3, data_parallel),
                    (expected_tasks as u32, expected_tasks)
                );
                assert_eq!(
                    scan_task_count_for_fragment(&FragmentType::Source, &root, 3, data_parallel),
                    expected_tasks
                );
                assert_eq!(
                    scan_task_count_for_fragment(&FragmentType::Source, &root, 1, data_parallel),
                    1
                );
            }
        }
    }

    #[test]
    fn scan_task_count_keeps_partial_aggregate_always_on() {
        let root = partial_aggregate();

        assert_eq!(
            scan_task_count_for_fragment(&FragmentType::Source, &root, 2, true),
            2
        );
        assert_eq!(
            scan_task_count_for_fragment(&FragmentType::Source, &root, 2, false),
            2
        );
    }

    // ---- #205 cause D: dynamic filters under a ROLLUP must be registered ----

    fn df_join(df_id: DynamicFilterId) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("t"),
                schema: schema(),
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: vec![arneb_planner::DynamicFilterConsumer {
                    id: df_id,
                    column_index: 0,
                    column_name: "c0".to_string(),
                    probe_side: false,
                }],
            }),
            right: Box::new(scan()),
            join_type: arneb_sql_parser::ast::JoinType::Inner,
            condition: JoinCondition::None,
            dynamic_filter_ids: vec![arneb_planner::DynamicFilterProducer {
                id: df_id,
                build_index: 0,
                probe_index: 0,
                column_name: "c0".to_string(),
            }],
        }
    }

    fn rollup_over(input: LogicalPlan) -> LogicalPlan {
        LogicalPlan::RollupAggregate {
            input: Box::new(input),
            group_by: Vec::new(),
            grouping_sets: vec![vec![]],
            aggr_exprs: Vec::new(),
            schema: schema(),
        }
    }

    fn fixed_fragment(root: LogicalPlan) -> PlanFragment {
        PlanFragment {
            id: StageId(7),
            fragment_type: FragmentType::Fixed,
            root,
            output_partitioning: PartitioningScheme::Single,
            source_fragments: Vec::new(),
        }
    }

    #[test]
    fn a_join_under_a_rollup_registers_its_dynamic_filter() {
        let df_id = DynamicFilterId(70);
        let fragment = fixed_fragment(rollup_over(df_join(df_id)));

        let producers = collect_df_producers(&fragment, 2);

        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].df_id, df_id);
        assert_eq!(producers[0].stage_id, StageId(7));
    }

    #[test]
    fn a_scan_under_a_rollup_registers_as_a_consumer() {
        let df_id = DynamicFilterId(71);
        let fragment = fixed_fragment(rollup_over(df_join(df_id)));

        let consumers = collect_df_consumers(&fragment);

        assert_eq!(consumers.len(), 1);
        assert_eq!(consumers[0].df_id, df_id);
        assert_eq!(consumers[0].stage_id, StageId(7));
    }

    #[test]
    fn rollup_and_plain_union_branches_each_register_once() {
        let rolled = DynamicFilterId(72);
        let plain = DynamicFilterId(73);
        let fragment = fixed_fragment(LogicalPlan::UnionAll {
            inputs: vec![rollup_over(df_join(rolled)), df_join(plain)],
        });

        let mut producers: Vec<_> = collect_df_producers(&fragment, 2)
            .into_iter()
            .map(|p| p.df_id)
            .collect();
        producers.sort_by_key(|id| id.0);
        let mut consumers: Vec<_> = collect_df_consumers(&fragment)
            .into_iter()
            .map(|c| c.df_id)
            .collect();
        consumers.sort_by_key(|id| id.0);

        assert_eq!(producers, vec![rolled, plain]);
        assert_eq!(consumers, vec![rolled, plain]);
    }

    #[test]
    fn collect_df_producers_uses_effective_scan_task_count() {
        let df_id = DynamicFilterId(123);
        let root = LogicalPlan::SemiJoin {
            left: Box::new(scan()),
            right: Box::new(scan()),
            left_key: PlanExpr::Column {
                index: 0,
                name: "c0".to_string(),
                span: None,
            },
            right_key: PlanExpr::Column {
                index: 0,
                name: "c0".to_string(),
                span: None,
            },
            residual: None,
            dynamic_filter_ids: vec![arneb_planner::DynamicFilterProducer {
                id: df_id,
                build_index: 0,
                probe_index: 0,
                column_name: "c0".to_string(),
            }],
            probe_side_filter_ids: Vec::new(),
        };
        let fragment = PlanFragment {
            id: StageId(42),
            fragment_type: FragmentType::Source,
            root,
            output_partitioning: PartitioningScheme::RoundRobin,
            source_fragments: Vec::new(),
        };

        let producers = collect_df_producers(&fragment, 2);

        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].df_id, df_id);
        assert_eq!(producers[0].stage_id, StageId(42));
        assert_eq!(producers[0].task_count, 2);
    }

    #[test]
    fn collect_df_producers_uses_join_probe_partition_count() {
        let df_id = DynamicFilterId(456);
        let root = LogicalPlan::Join {
            left: Box::new(scan()),
            right: Box::new(scan()),
            join_type: arneb_sql_parser::ast::JoinType::Inner,
            condition: JoinCondition::None,
            dynamic_filter_ids: vec![arneb_planner::DynamicFilterProducer {
                id: df_id,
                build_index: 0,
                probe_index: 0,
                column_name: "c0".to_string(),
            }],
        };
        let fragment = PlanFragment {
            id: StageId(43),
            fragment_type: FragmentType::Source,
            root,
            output_partitioning: PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 8,
            },
            source_fragments: Vec::new(),
        };

        let producers = collect_df_producers(&fragment, 2);

        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].df_id, df_id);
        assert_eq!(producers[0].stage_id, StageId(43));
        // #205: a join reports once per task, under the task's partition
        // index, so the coordinator can never collect more reports than the
        // stage has tasks. Expecting the 8 output partitions left the filter
        // waiting out the scan timeout.
        assert_eq!(
            producers[0].task_count,
            effective_task_count_for_fragment(&fragment, 2, data_parallel_scan_enabled())
        );
    }

    fn join_producer_fragment(
        df_id: DynamicFilterId,
        fragment_type: FragmentType,
        partition_count: usize,
    ) -> PlanFragment {
        PlanFragment {
            id: StageId(44),
            fragment_type,
            root: LogicalPlan::Join {
                left: Box::new(scan()),
                right: Box::new(scan()),
                join_type: arneb_sql_parser::ast::JoinType::Inner,
                condition: JoinCondition::None,
                dynamic_filter_ids: vec![arneb_planner::DynamicFilterProducer {
                    id: df_id,
                    build_index: 0,
                    probe_index: 0,
                    column_name: "c0".to_string(),
                }],
            },
            output_partitioning: PartitioningScheme::Hash {
                columns: vec![0],
                partition_count,
            },
            source_fragments: Vec::new(),
        }
    }

    // #205 (TPC-DS q45): a single-task FIXED stage that hash-partitions its
    // output gets exactly one report per join filter.
    #[test]
    fn join_filter_in_single_task_stage_expects_one_report() {
        let df_id = DynamicFilterId(457);
        let fragment = join_producer_fragment(df_id, FragmentType::Fixed, 2);
        let scheduled =
            effective_task_count_for_fragment(&fragment, 2, data_parallel_scan_enabled());
        assert_eq!(scheduled, 1, "precondition: the stage runs one task");

        let producers = collect_df_producers(&fragment, 2);

        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].df_id, df_id);
        assert_eq!(producers[0].task_count, 1);
    }

    // Guard: a hash-partitioned stage really runs one task per partition, and
    // each of them reports.
    #[test]
    fn join_filter_in_hash_partitioned_stage_expects_one_report_per_task() {
        let df_id = DynamicFilterId(458);
        let fragment = join_producer_fragment(df_id, FragmentType::HashPartitioned, 2);
        let scheduled =
            effective_task_count_for_fragment(&fragment, 2, data_parallel_scan_enabled());
        assert_eq!(scheduled, 2, "precondition: one task per partition");

        let producers = collect_df_producers(&fragment, 2);

        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].task_count, 2);
    }

    #[test]
    fn collect_df_producers_registers_probe_side_filters_per_join_partition() {
        let df_id = DynamicFilterId(789);
        let producer = arneb_planner::DynamicFilterProducer {
            id: df_id,
            build_index: 0,
            probe_index: 0,
            column_name: "c0".to_string(),
        };
        let key = PlanExpr::Column {
            index: 0,
            name: "c0".to_string(),
            span: None,
        };
        let roots = [
            LogicalPlan::SemiJoin {
                left: Box::new(scan()),
                right: Box::new(scan()),
                left_key: key.clone(),
                right_key: key.clone(),
                residual: None,
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids: vec![producer.clone()],
            },
            LogicalPlan::AntiJoin {
                left: Box::new(scan()),
                right: Box::new(scan()),
                left_key: key.clone(),
                right_key: key,
                residual: None,
                probe_side_filter_ids: vec![producer],
            },
        ];
        for root in roots {
            let fragment = PlanFragment {
                id: StageId(44),
                fragment_type: FragmentType::HashPartitioned,
                root,
                output_partitioning: PartitioningScheme::Hash {
                    columns: Vec::new(),
                    partition_count: 4,
                },
                source_fragments: Vec::new(),
            };

            let producers = collect_df_producers(&fragment, 2);

            // Every join task publishes once after draining its left slice.
            assert_eq!(producers.len(), 1);
            assert_eq!(producers[0].df_id, df_id);
            assert_eq!(producers[0].stage_id, StageId(44));
            assert_eq!(producers[0].task_count, 4);
        }
    }

    #[test]
    fn single_consumer_gathers_every_hash_output_bucket() {
        let producer = PlanFragment {
            id: StageId(7),
            fragment_type: FragmentType::Fixed,
            root: partial_aggregate(),
            output_partitioning: PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 4,
            },
            source_fragments: Vec::new(),
        };
        let mut stage_results = std::collections::HashMap::new();
        stage_results.insert(
            7,
            vec![("http://worker:9090".to_string(), "q.7.0".to_string(), 0)],
        );

        let expanded = expand_stage_results_for_single_consumer(
            std::slice::from_ref(&producer),
            &stage_results,
        );
        let partition_ids: Vec<u32> = expanded[&7].iter().map(|(_, _, p)| *p).collect();

        assert_eq!(partition_ids, vec![0, 1, 2, 3]);

        let bucket_groups = [
            vec![1_i64, 5],
            vec![2_i64, 6],
            vec![3_i64, 7],
            vec![4_i64, 8],
        ];
        let gathered: std::collections::BTreeSet<i64> = partition_ids
            .iter()
            .flat_map(|p| bucket_groups[*p as usize].iter().copied())
            .collect();
        let single_gather: std::collections::BTreeSet<i64> =
            bucket_groups.iter().flatten().copied().collect();

        assert_eq!(gathered, single_gather);
    }

    #[test]
    fn hash_partitioned_consumer_reads_only_its_bucket() {
        let producer = PlanFragment {
            id: StageId(8),
            fragment_type: FragmentType::Source,
            root: partial_aggregate(),
            output_partitioning: PartitioningScheme::Hash {
                columns: vec![0],
                partition_count: 4,
            },
            source_fragments: Vec::new(),
        };

        assert_eq!(
            exchange_partition_ids_for_consumer(&producer, 2, 4),
            vec![2]
        );
    }

    // L2 fixtures: mirror q18's `stage=3 type=HASH_PARTITIONED
    // output=Broadcast sources=[2]` (Tier-2 FRAGTRACE, 2026-10-10) where the
    // source stage=2 is a PartialAggregate with `Hash { columns: [0],
    // partition_count: 2 }`.
    fn hash_source(id: u32, columns: Vec<usize>, partition_count: usize) -> PlanFragment {
        PlanFragment {
            id: StageId(id),
            fragment_type: FragmentType::Source,
            root: partial_aggregate(),
            output_partitioning: PartitioningScheme::Hash {
                columns,
                partition_count,
            },
            source_fragments: Vec::new(),
        }
    }

    fn broadcast_final_aggregate_over(sources: Vec<PlanFragment>) -> PlanFragment {
        let input = match sources.first() {
            Some(src) => LogicalPlan::ExchangeNode {
                stage_id: src.id,
                schema: schema(),
            },
            None => scan(),
        };
        PlanFragment {
            id: StageId(3),
            fragment_type: FragmentType::HashPartitioned,
            root: LogicalPlan::FinalAggregate {
                input: Box::new(input),
                group_by: vec![PlanExpr::Column {
                    index: 0,
                    name: "c0".to_string(),
                    span: None,
                }],
                aggr_exprs: Vec::new(),
                schema: schema(),
            },
            output_partitioning: PartitioningScheme::Broadcast,
            source_fragments: sources,
        }
    }

    #[test]
    fn hash_partitioned_broadcast_fragment_runs_one_task_per_source_bucket() {
        let source = hash_source(2, vec![0], 2);
        let fragment = broadcast_final_aggregate_over(vec![source]);

        // One task per upstream hash bucket, so each task finalises a
        // disjoint slice of the groups instead of one task gathering all.
        assert_eq!(task_count_for_fragment(&fragment), 2);
        assert_eq!(effective_task_count_for_fragment(&fragment, 2, false), 2);

        // Wiring that already holds and makes the split correct: task k pulls
        // only bucket k from every upstream task, and every downstream
        // consumer pulls the whole broadcast output of EVERY task, naming
        // itself by the ticket's partition (#181).
        let source = &fragment.source_fragments[0];
        assert_eq!(exchange_partition_ids_for_consumer(source, 0, 2), vec![0]);
        assert_eq!(exchange_partition_ids_for_consumer(source, 1, 2), vec![1]);
        assert_eq!(
            exchange_partition_ids_for_consumer(&fragment, 0, 2),
            vec![0]
        );
        assert_eq!(
            exchange_partition_ids_for_consumer(&fragment, 1, 2),
            vec![1]
        );
    }

    #[test]
    fn hash_partitioned_broadcast_fragment_follows_wider_source_bucket_count() {
        let fragment = broadcast_final_aggregate_over(vec![hash_source(2, vec![0], 4)]);

        assert_eq!(task_count_for_fragment(&fragment), 4);
    }

    #[test]
    fn hash_partitioned_broadcast_fragment_stays_single_task_without_source_hash_columns() {
        // Failure path: a source with NO hash columns exposes a single
        // partition per task (`exchange_partition_ids_for_consumer` → [0]),
        // so N tasks would each re-read the whole input and the broadcast
        // union downstream would carry N copies of every row.
        let fragment = broadcast_final_aggregate_over(vec![hash_source(2, Vec::new(), 2)]);

        assert_eq!(task_count_for_fragment(&fragment), 1);
        assert_eq!(
            exchange_partition_ids_for_consumer(&fragment.source_fragments[0], 1, 2),
            vec![0]
        );
    }

    #[test]
    fn hash_partitioned_broadcast_fragment_stays_single_task_without_sources() {
        let fragment = broadcast_final_aggregate_over(Vec::new());

        assert_eq!(task_count_for_fragment(&fragment), 1);
    }

    #[test]
    fn hash_partitioned_broadcast_fragment_stays_single_task_on_mismatched_source_buckets() {
        // Failure path: two sources that disagree on bucket count have no
        // common task index → bucket mapping; fall back to one gather task.
        let fragment = broadcast_final_aggregate_over(vec![
            hash_source(2, vec![0], 2),
            hash_source(9, vec![0], 4),
        ]);

        assert_eq!(task_count_for_fragment(&fragment), 1);
    }

    #[test]
    fn source_broadcast_fragment_task_count_is_unchanged() {
        // A SOURCE broadcast fragment (q18 stage=4, customer scan) keeps its
        // existing derivation: base 1, scan striding supplies the M tasks.
        let fragment = PlanFragment {
            id: StageId(4),
            fragment_type: FragmentType::Source,
            root: scan(),
            output_partitioning: PartitioningScheme::Broadcast,
            source_fragments: Vec::new(),
        };

        assert_eq!(task_count_for_fragment(&fragment), 1);
        assert_eq!(effective_task_count_for_fragment(&fragment, 2, false), 1);
        assert_eq!(effective_task_count_for_fragment(&fragment, 2, true), 2);
    }
}

/// EXPLAIN through a real coordinator and two in-process workers (#446).
#[cfg(test)]
mod explain_on_a_cluster {
    use super::*;
    use arneb_catalog::CatalogManager;
    use arneb_connectors::memory::{
        MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
    };
    use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
    use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
    use arneb_execution::{DataSource, InMemoryDataSource, ScanContext};
    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// `t(k, v)`: `k = v % 10`, in a memory catalog every node
    /// shares.
    fn catalogs(rows: i64) -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowType::Int64, false),
            Field::new("v", ArrowType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    (0..rows).map(|i: i64| i % 10).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let column = |name: &str| arneb_common::types::ColumnInfo {
            name: name.into(),
            data_type: arneb_common::types::DataType::Int64,
            nullable: false,
        };
        let table = Arc::new(MemoryTable::new(
            vec![column("k"), column("v")],
            (0..batch.num_rows())
                .step_by(8192)
                .map(|i: usize| batch.slice(i, 8192.min(batch.num_rows() - i)))
                .collect(),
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
        (cm, Arc::new(registry))
    }

    /// A worker: a task manager behind its own Flight server, counting the
    /// tasks it is sent. Returns its address.
    async fn worker(
        cm: Arc<CatalogManager>,
        registry: Arc<ConnectorRegistry>,
        tasks: Arc<AtomicUsize>,
    ) -> String {
        let mut state = arneb_rpc::FlightState::new();
        let tm = crate::task_manager::TaskManager::new(
            state.clone(),
            cm,
            registry,
            Arc::new(UnboundedMemoryPool::new()),
        );
        let for_task = tm.clone();
        state.set_task_callback(Arc::new(move |descriptor| {
            tasks.fetch_add(1, Ordering::SeqCst);
            for_task.handle_task(descriptor);
        }));
        let for_status = tm.clone();
        state.set_task_status_callback(Arc::new(move |id| for_status.task_status_as_response(id)));
        let for_cancel = tm.clone();
        state.set_cancel_query_callback(Arc::new(move |q| for_cancel.cancel_query(q)));
        state.set_release_query_callback(Arc::new(move |q| tm.release_query(q)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(arneb_rpc::__serve_flight_for_test(listener, state));
        addr
    }

    struct Cluster {
        cm: Arc<CatalogManager>,
        registry: Arc<ConnectorRegistry>,
        coordinator: QueryCoordinator,
        tasks: Arc<AtomicUsize>,
    }

    impl Cluster {
        async fn start() -> Self {
            Self::with_rows(1000).await
        }

        async fn with_rows(rows: i64) -> Self {
            let (cm, registry) = catalogs(rows);
            let tasks = Arc::new(AtomicUsize::new(0));
            let nodes = NodeRegistry::new(30);
            for id in ["worker-1", "worker-2"] {
                let addr = worker(cm.clone(), registry.clone(), tasks.clone()).await;
                nodes.heartbeat(id.into(), addr, 256);
            }
            let coordinator = QueryCoordinator::new(nodes, DynamicFilterServiceRegistry::new());
            Self {
                cm,
                registry,
                coordinator,
                tasks,
            }
        }

        /// Two workers, the first one on a runtime of its own, so that it can
        /// be killed: dropping the runtime closes its connections, as the end
        /// of its process does. `second` is the memory connector of the other.
        async fn with_a_mortal_worker(
            second: impl FnOnce(Arc<dyn ConnectorFactory>) -> Arc<dyn ConnectorFactory>,
        ) -> (Self, Mortal) {
            let (cm, registry) = catalogs(1000);
            let tasks = Arc::new(AtomicUsize::new(0));
            let nodes = NodeRegistry::new(30);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let address = runtime
                .spawn(worker(cm.clone(), registry.clone(), tasks.clone()))
                .await
                .unwrap();
            nodes.heartbeat("worker-1".into(), address.clone(), 256);
            let theirs = ConnectorRegistry::new();
            theirs.register("memory", second(registry.get("memory").unwrap()));
            let other = worker(cm.clone(), Arc::new(theirs), tasks.clone()).await;
            nodes.heartbeat("worker-2".into(), other, 256);
            let cluster = Self {
                cm,
                registry,
                coordinator: QueryCoordinator::new(nodes, DynamicFilterServiceRegistry::new()),
                tasks,
            };
            (cluster, Mortal { runtime, address })
        }

        async fn run(&self, sql: &str) -> Result<Vec<RecordBatch>, ArnebError> {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
            arneb_engine::execute_query(
                sql,
                &self.cm,
                &self.registry,
                Some(&self.coordinator),
                &pool,
            )
            .await
            .map(|(_, batches)| batches)
        }

        async fn run_into(&self, sql: &str, sink: &mut dyn BatchSink) -> Result<(), ArnebError> {
            let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
            arneb_engine::execute_query_capped(
                sql,
                &self.cm,
                &self.registry,
                Some(&self.coordinator),
                &pool,
                None,
                Some(arneb_engine::RowCap {
                    rows: usize::MAX,
                    sink,
                }),
                Default::default(),
            )
            .await
            .map(|_| ())
        }

        fn tasks(&self) -> usize {
            self.tasks.load(Ordering::SeqCst)
        }
    }

    struct Mortal {
        runtime: tokio::runtime::Runtime,
        address: String,
    }

    impl Mortal {
        /// Returns once the worker refuses connections.
        async fn kill(self) {
            self.runtime.shutdown_background();
            let address = self.address.strip_prefix("http://").unwrap();
            while tokio::net::TcpStream::connect(address).await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }

    /// A connector for the second worker whose first scan fails with `message`,
    /// once it is told to.
    #[derive(Debug)]
    struct FailsOnce {
        tables: Arc<dyn ConnectorFactory>,
        message: &'static str,
        fail: Arc<tokio::sync::Notify>,
        failed: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl ConnectorFactory for FailsOnce {
        fn name(&self) -> &str {
            "memory"
        }

        async fn create_data_source(
            &self,
            table: &arneb_common::types::TableReference,
            schema: &[arneb_common::types::ColumnInfo],
            properties: &HashMap<String, String>,
        ) -> Result<Arc<dyn DataSource>, arneb_common::error::ConnectorError> {
            let rows = self
                .tables
                .create_data_source(table, schema, properties)
                .await?;
            Ok(Arc::new(FailingRows {
                rows,
                message: self.message,
                fail: self.fail.clone(),
                failed: self.failed.clone(),
            }))
        }
    }

    #[derive(Debug)]
    struct FailingRows {
        rows: Arc<dyn DataSource>,
        message: &'static str,
        fail: Arc<tokio::sync::Notify>,
        failed: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl DataSource for FailingRows {
        fn schema(&self) -> Vec<arneb_common::types::ColumnInfo> {
            self.rows.schema()
        }

        /// Two splits, so that each worker reads one, whichever it is. The
        /// second one has no rows.
        fn partition_count(&self) -> usize {
            2
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError> {
            if !self.failed.swap(true, Ordering::SeqCst) {
                self.fail.notified().await;
                return Err(ExecutionError::InvalidOperation(self.message.into()));
            }
            if partition == 0 {
                self.rows.scan(ctx, 0).await
            } else {
                InMemoryDataSource::empty(self.schema()).scan(ctx, 0).await
            }
        }
    }

    /// A sink that needs a moment for each batch.
    #[derive(Default)]
    struct SlowSink {
        rows: usize,
        pushes: usize,
        /// Batches taken since the query last waited.
        waiting: usize,
        most_waiting: usize,
        /// While set, the sink never becomes ready; cleared by a reset
        /// after the first push.
        stuck: bool,
        /// Told about the first push.
        pushed: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl BatchSink for SlowSink {
        fn push(&mut self, batch: RecordBatch) {
            self.rows += batch.num_rows();
            self.pushes += 1;
            self.waiting += 1;
            self.most_waiting = self.most_waiting.max(self.waiting);
            if let Some(pushed) = self.pushed.take() {
                let _ = pushed.send(());
            }
        }

        fn reset(&mut self) {
            if self.pushes > 0 {
                self.stuck = false;
            }
            self.rows = 0;
            self.waiting = 0;
        }

        fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
            Box::pin(async {
                if self.stuck {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                self.waiting = 0;
            })
        }
    }

    /// A distributed query waits for its sink after every batch, as a local
    /// one does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_sink_holds_a_distributed_query_back() {
        let cluster = Cluster::start().await;
        let mut sink = SlowSink::default();
        cluster
            .run_into("SELECT a.v FROM t a JOIN t b ON a.k = b.k", &mut sink)
            .await
            .unwrap();
        assert!(cluster.tasks() > 0, "the query did not reach the workers");
        assert_eq!(sink.rows, 100_000);
        assert!(sink.pushes > 1, "one batch shows nothing");
        assert_eq!(sink.most_waiting, 1);
    }

    /// Runs a query into a sink that gets stuck on its first batch, and
    /// loses a worker while the query waits for it.
    async fn lose_a_worker_while_the_sink_is_stuck(
        retry: Option<QueryRetry>,
    ) -> (Result<(), ArnebError>, SlowSink) {
        let mut cluster = Cluster::start().await;
        cluster.coordinator.retry = retry;
        let (pushed, first_push) = tokio::sync::oneshot::channel();
        let mut sink = SlowSink {
            stuck: true,
            pushed: Some(pushed),
            ..Default::default()
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let lose = async {
                first_push.await.unwrap();
                cluster
                    .coordinator
                    .node_registry
                    .mark_dead("worker-1", "test");
            };
            let run = cluster.run_into("SELECT k, v FROM t", &mut sink);
            tokio::join!(run, lose).0
        })
        .await
        .expect("the wait for the sink hid the lost worker");
        (result, sink)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lost_worker_ends_a_query_that_waits_for_its_sink() {
        let (result, _) = lose_a_worker_while_the_sink_is_stuck(None).await;
        assert!(
            matches!(
                &result,
                Err(ArnebError::Execution(ExecutionError::WorkerLost { worker_id, .. }))
                    if worker_id == "worker-1"
            ),
            "{result:?}"
        );
    }

    /// The run that ended while it waited gives the sink back, so the
    /// re-run can reset it and use it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_that_waited_for_its_sink_is_retried() {
        let retry = QueryRetry {
            max_retries: 1,
            initial_delay: std::time::Duration::from_millis(10),
        };
        let (result, sink) = lose_a_worker_while_the_sink_is_stuck(Some(retry)).await;
        result.unwrap();
        assert_eq!(sink.rows, 1000);
    }

    /// What a surviving worker reports when the reader of its output was on
    /// the lost worker (`task_manager.rs`): a consequence, not the cause.
    const CONSUMER_GONE: [&str; 2] = [
        "consumer dropped receiver during spill drain on a must-drain exchange — an upstream \
         stall/reset truncated the partition (q21 SF30 silent-truncation guard)",
        "partition 0 consumer dropped receiver mid-stream on a must-drain exchange — an upstream \
         stall/reset truncated the partition (q21 SF30 silent-truncation guard)",
    ];

    /// What happens to a running query, in this order.
    enum Event {
        Report(arneb_rpc::TaskFailure),
        Wait(u64),
        Lose(&'static str),
    }

    /// Runs a query whose sink is stuck, so that only `events` can end it.
    async fn run_through(
        retry: Option<QueryRetry>,
        events: Vec<Event>,
    ) -> (Result<(), ArnebError>, SlowSink, std::time::Duration) {
        let mut cluster = Cluster::start().await;
        cluster.coordinator.retry = retry;
        let (pushed, first_push) = tokio::sync::oneshot::channel();
        let mut sink = SlowSink {
            stuck: true,
            pushed: Some(pushed),
            ..Default::default()
        };
        let mut started = std::time::Instant::now();
        let result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let happen = async {
                first_push.await.unwrap();
                started = std::time::Instant::now();
                let failures = &cluster.coordinator.task_failures;
                let query = *failures.waiting.lock().unwrap().keys().next().unwrap();
                for (n, event) in events.into_iter().enumerate() {
                    match event {
                        Event::Report(failure) => failures.report(
                            arneb_rpc::TaskFailureReport::new(query, format!("q.{n}.0"), &failure),
                        ),
                        Event::Wait(ms) => {
                            tokio::time::sleep(std::time::Duration::from_millis(ms)).await
                        }
                        Event::Lose(id) => {
                            cluster.coordinator.node_registry.mark_dead(id, "test");
                        }
                    }
                }
            };
            let run = cluster.run_into("SELECT k, v FROM t", &mut sink);
            tokio::join!(run, happen).0
        })
        .await
        .expect("the query did not end");
        (result, sink, started.elapsed())
    }

    /// A worker is lost, and a surviving one reports that the reader of its
    /// output is gone before the coordinator knows why. The query failed
    /// because of the lost worker, and is re-run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_is_gone_does_not_hide_the_lost_worker() {
        for message in CONSUMER_GONE {
            let events = || {
                vec![
                    Event::Report(message.into()),
                    Event::Wait(700),
                    Event::Lose("worker-1"),
                ]
            };
            let (result, ..) = run_through(None, events()).await;
            assert!(
                matches!(
                    &result,
                    Err(ArnebError::Execution(ExecutionError::WorkerLost { worker_id, .. }))
                        if worker_id == "worker-1"
                ),
                "{result:?}"
            );

            let retry = QueryRetry {
                max_retries: 1,
                initial_delay: std::time::Duration::from_millis(10),
            };
            let (result, sink, _) = run_through(Some(retry), events()).await;
            result.unwrap();
            assert_eq!(sink.rows, 1000);
        }
    }

    /// The task that read the output can have failed by itself: its report,
    /// which comes second, says why the query failed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_is_gone_does_not_hide_the_failure_of_its_task() {
        let limit = arneb_rpc::TaskFailure::resource_exhausted("over the memory limit");
        for wait in [0, 300] {
            let events = vec![
                Event::Report(CONSUMER_GONE[0].into()),
                Event::Report(CONSUMER_GONE[1].into()),
                Event::Wait(wait),
                Event::Report(limit.clone()),
            ];
            let (result, ..) = run_through(None, events).await;
            assert!(
                matches!(
                    &result,
                    Err(ArnebError::Execution(ExecutionError::ResourceExhausted(m)))
                        if m.contains("over the memory limit")
                ),
                "{result:?}"
            );
        }
    }

    /// With no other cause in sight the query still fails, with that report
    /// and soon; and a failure that is a cause itself does not wait for one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_is_gone_without_a_reason_still_fails_the_query() {
        let events = vec![Event::Report(CONSUMER_GONE[0].into())];
        let (result, _, took) = run_through(None, events).await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("consumer dropped receiver"), "{message}");
        assert!(took < std::time::Duration::from_secs(10), "{took:?}");

        let events = vec![
            Event::Report("division by zero".into()),
            Event::Wait(5000),
            Event::Lose("worker-1"),
        ];
        let (result, ..) = run_through(None, events).await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("division by zero"), "{message}");
    }

    fn lost(result: &Result<(), ArnebError>) -> Option<&str> {
        match result {
            Err(ArnebError::Execution(ExecutionError::WorkerLost { worker_id, .. })) => {
                Some(worker_id)
            }
            _ => None,
        }
    }

    /// Nothing tells the coordinator that the reader was on a worker that is
    /// gone: its last heartbeat is recent, and no other task was connected to
    /// it. The coordinator finds out by itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_is_gone_leads_to_the_lost_worker_without_another_sign() {
        for message in CONSUMER_GONE {
            for retry in [None, Some(QueryRetry::new(1))] {
                let (mut cluster, mortal) = Cluster::with_a_mortal_worker(|tables| tables).await;
                cluster.coordinator.retry = retry;
                let (pushed, first_push) = tokio::sync::oneshot::channel();
                let mut sink = SlowSink {
                    stuck: true,
                    pushed: Some(pushed),
                    ..Default::default()
                };
                let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
                    let happen = async {
                        first_push.await.unwrap();
                        mortal.kill().await;
                        let failures = &cluster.coordinator.task_failures;
                        let query = *failures.waiting.lock().unwrap().keys().next().unwrap();
                        failures.report(arneb_rpc::TaskFailureReport::new(
                            query,
                            "q.0.0",
                            &message.into(),
                        ));
                    };
                    let run = cluster.run_into("SELECT k, v FROM t", &mut sink);
                    tokio::join!(run, happen).0
                })
                .await
                .expect("the query did not end");
                if retry.is_some() {
                    result.unwrap();
                    assert_eq!(sink.rows, 1000);
                } else {
                    assert_eq!(lost(&result), Some("worker-1"), "{result:?}");
                }
                let alive = cluster.coordinator.node_registry.alive_workers();
                assert_eq!(alive.len(), 1, "{alive:?}");
            }
        }
    }

    /// Runs a query whose rows from worker-1 have all arrived when a task on
    /// worker-2 fails with `message`, which ends the query's own stream.
    async fn fail_the_stream(
        message: &'static str,
        kill: bool,
        retry: Option<QueryRetry>,
    ) -> (Result<(), ArnebError>, usize, usize, std::time::Duration) {
        let fail = Arc::new(tokio::sync::Notify::new());
        let (mut cluster, mortal) = Cluster::with_a_mortal_worker(|tables| {
            Arc::new(FailsOnce {
                tables,
                message,
                fail: fail.clone(),
                failed: Default::default(),
            })
        })
        .await;
        cluster.coordinator.retry = retry;
        let mut sink = SlowSink::default();
        let mut mortal = Some(mortal);
        let mut failed = std::time::Instant::now();
        let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            let happen = async {
                while cluster.tasks() < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                if kill {
                    mortal.take().unwrap().kill().await;
                }
                failed = std::time::Instant::now();
                fail.notify_one();
            };
            let run = cluster.run_into("SELECT k, v FROM t", &mut sink);
            tokio::join!(run, happen).0
        })
        .await
        .expect("the query did not end");
        let took = failed.elapsed();
        if let Some(mortal) = mortal {
            mortal.kill().await;
        }
        let alive = cluster.coordinator.node_registry.alive_workers().len();
        (result, sink.rows, alive, took)
    }

    /// The dropped reader also fails the task that read from the task which
    /// noticed it, and so on up to the query's own stream.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_that_is_gone_in_the_stream_leads_to_the_lost_worker() {
        let (result, _, alive, _) = fail_the_stream(CONSUMER_GONE[1], true, None).await;
        assert_eq!(lost(&result), Some("worker-1"), "{result:?}");
        assert_eq!(alive, 1);

        let retry = Some(QueryRetry::new(1));
        let (result, rows, ..) = fail_the_stream(CONSUMER_GONE[0], true, retry).await;
        result.unwrap();
        assert_eq!(rows, 1000);
    }

    /// Without a lost worker the error stays what it was, and a worker that
    /// answers stays in the cluster. An error that has its own reason does
    /// not become a lost worker because one happens to be gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_error_of_the_stream_without_a_lost_worker_stays() {
        let retry = Some(QueryRetry::new(1));
        let (result, _, alive, took) = fail_the_stream(CONSUMER_GONE[1], false, retry).await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("consumer dropped receiver"), "{message}");
        assert_eq!(alive, 2);
        assert!(took < std::time::Duration::from_secs(10), "{took:?}");

        let (result, ..) = fail_the_stream("the file is damaged", true, retry).await;
        let message = result.unwrap_err().to_string();
        assert!(message.contains("the file is damaged"), "{message}");
    }

    fn text(batches: &[RecordBatch]) -> String {
        let mut out = String::new();
        for batch in batches {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("a text column");
            for i in 0..column.len() {
                out.push_str(column.value(i));
                out.push('\n');
            }
        }
        out
    }

    /// The shape of TPC-DS q06/q14b/q58: an uncorrelated scalar subquery
    /// below an aggregate, so it sits in a fragment the workers run.
    const QUERY: &str = "SELECT k, count(*) AS c FROM t \
                         WHERE v > (SELECT avg(v) FROM t) GROUP BY k ORDER BY k";

    #[tokio::test]
    async fn worker_loss_before_first_batch_only_retries_replayable_output() {
        use futures::TryStreamExt;
        for replayable in [false, true] {
            let cluster = Cluster::start().await;
            let nodes = cluster.coordinator.node_registry.clone();
            let coordinator = Arc::new(cluster.coordinator.with_retry(Some(QueryRetry {
                max_retries: 1,
                initial_delay: std::time::Duration::ZERO,
            })));

            let engine = arneb_engine::Engine::builder(cluster.cm, cluster.registry)
                .distributed_executor(Some(coordinator.clone()))
                .build();
            let sql = "SELECT v FROM t";

            let read = async {
                if replayable {
                    let mut rows = Vec::new();
                    arneb_engine::execute_query_capped(
                        sql,
                        engine.catalog_manager(),
                        engine.connector_registry(),
                        Some(coordinator.as_ref()),
                        engine.memory_pool(),
                        None,
                        Some(arneb_engine::RowCap {
                            rows: 1000,
                            sink: &mut rows,
                        }),
                        arneb_engine::SqlDialect::Trino,
                    )
                    .await?;

                    Ok(rows)
                } else {
                    let query = engine
                        .plan_read_query(&arneb_engine::Session::new("reader"), sql)
                        .await?;
                    query.execute().await?.try_collect::<Vec<_>>().await
                }
            };

            // The single-threaded runtime cannot service the worker RPC
            // until the first poll yields. Both workers are scheduled by then.
            tokio::pin!(read);
            assert!(futures::poll!(&mut read).is_pending());
            assert_eq!(nodes.in_flight("worker-1"), 1);

            nodes.mark_dead("worker-1", "lost before the first batch");
            tokio::time::sleep(WORKER_WATCH_INTERVAL + std::time::Duration::from_millis(50)).await;
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), read)
                .await
                .unwrap();

            if replayable {
                assert_eq!(
                    result
                        .unwrap()
                        .iter()
                        .map(RecordBatch::num_rows)
                        .sum::<usize>(),
                    1000
                );
            } else {
                assert!(matches!(
                    result,
                    Err(ArnebError::Execution(ExecutionError::WorkerLost { .. }))
                ));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn streaming_worker_loss_after_first_batch_does_not_replay() {
        use futures::TryStreamExt;
        let cluster = Cluster::with_rows(131072).await;
        let nodes = cluster.coordinator.node_registry.clone();
        let engine = arneb_engine::Engine::builder(cluster.cm, cluster.registry)
            .distributed_executor(Some(Arc::new(
                cluster.coordinator.with_retry(Some(QueryRetry::new(2))),
            )))
            .build();

        let query = engine
            .plan_read_query(&arneb_engine::Session::new("reader"), "SELECT v FROM t")
            .await
            .unwrap();
        let mut stream = query.execute().await.unwrap();
        let first = stream.try_next().await.unwrap().unwrap();

        assert!((1..131072).contains(&first.num_rows()));

        // The root is paused at the sink. Let its worker watch become due
        // while another healthy worker remains available for a retry.
        nodes.mark_dead("worker-1", "lost during result delivery");
        tokio::time::sleep(WORKER_WATCH_INTERVAL + std::time::Duration::from_millis(50)).await;
        let err = stream.try_next().await.unwrap_err();

        assert!(
            matches!(
                err,
                ArnebError::Execution(ExecutionError::WorkerLost { .. })
            ),
            "{err}"
        );
        assert!(stream.try_next().await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn streaming_scalar_subquery_preserves_cardinality_and_explicit_limit() {
        use futures::TryStreamExt;
        let cluster = Cluster::start().await;
        let engine = arneb_engine::Engine::builder(cluster.cm, cluster.registry)
            .distributed_executor(Some(Arc::new(cluster.coordinator)))
            .build();
        let session = arneb_engine::Session::new("reader");

        let query = engine
            .plan_read_query(&session, "SELECT (SELECT v FROM t) AS n")
            .await
            .unwrap();
        let err = query.execute().await.err().unwrap();

        assert!(err.to_string().contains("at most one row"), "{err}");
        assert!(cluster.tasks.load(Ordering::SeqCst) > 0);

        let query = engine
            .plan_read_query(&session, "SELECT (SELECT v FROM t ORDER BY v LIMIT 1) AS n")
            .await
            .unwrap();
        let mut rows = query.execute().await.unwrap();
        let first = rows.try_next().await.unwrap().unwrap();

        assert_eq!(first.column(0).as_ref(), &Int64Array::from(vec![0]));
        assert!(rows.try_next().await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn read_stream_resumes_after_a_slow_client_on_two_workers() {
        use futures::TryStreamExt;
        let cluster = Cluster::with_rows(131072).await;
        let engine = arneb_engine::Engine::builder(cluster.cm, cluster.registry)
            .distributed_executor(Some(Arc::new(
                cluster.coordinator.with_retry(Some(QueryRetry::new(2))),
            )))
            .build();

        let plan = engine
            .plan_read_query(&arneb_engine::Session::new("reader"), "SELECT v FROM t")
            .await
            .unwrap();
        let mut stream = plan.execute().await.unwrap();

        let mut values = vec![];
        let mut batches = 0;

        while let Some(batch) = stream.try_next().await.unwrap() {
            batches += 1;
            let v = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            values.extend_from_slice(v.values());

            if batches == 1 {
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            }
        }

        assert!(cluster.tasks.load(Ordering::SeqCst) > 0);
        assert!(batches > 1);
        values.sort_unstable();
        assert!(values.into_iter().eq(0..131072));
    }

    /// #446: plain EXPLAIN shows the plan without running any of it, on
    /// the workers or anywhere else.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn plain_explain_runs_no_task() {
        let cluster = Cluster::start().await;
        let plan = text(&cluster.run(&format!("EXPLAIN {QUERY}")).await.unwrap());
        assert_eq!(
            cluster.tasks(),
            0,
            "plain EXPLAIN dispatched tasks:\n{plan}"
        );
        // Every stage the query would run as, not just the root one: the
        // worker stages read through an Exchange, and the subquery shows.
        assert!(plan.starts_with("Distributed plan:"), "{plan}");
        assert!(plan.matches("\nStage ").count() >= 2, "{plan}");
        assert!(plan.contains("Exchange"), "{plan}");
        assert!(plan.contains("Aggregate"), "{plan}");
        assert!(plan.contains("(scalar_subquery)"), "{plan}");
    }

    /// The explained query itself still runs on the workers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_explained_query_runs_on_the_workers() {
        let cluster = Cluster::start().await;
        let batches = cluster.run(QUERY).await.unwrap();
        assert!(cluster.tasks() > 0, "the query did not reach the workers");
        let mut rows = Vec::new();
        for batch in &batches {
            let k = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let c = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            rows.extend((0..k.len()).map(|i| (k.value(i), c.value(i))));
        }
        // v > 499.5: 50 rows for each k.
        assert_eq!(rows, (0..10).map(|k| (k, 50)).collect::<Vec<_>>());
    }

    /// EXPLAIN ANALYZE runs the query, so its scalar subqueries are
    /// resolved before the workers get their fragments.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn explain_analyze_runs_with_a_scalar_subquery() {
        let cluster = Cluster::start().await;
        let plan = text(
            &cluster
                .run(&format!("EXPLAIN ANALYZE {QUERY}"))
                .await
                .unwrap(),
        );
        assert!(cluster.tasks() > 0, "EXPLAIN ANALYZE ran no task");
        assert!(plan.contains("Actual: rows=10,"), "{plan}");
    }

    /// Reads an aggregation of `t` twice (shared-stages).
    const SHARED: &str = "WITH s AS (SELECT k, count(*) AS c FROM t GROUP BY k) \
                          SELECT a.k, b.c FROM s a JOIN s b ON a.k = b.k";

    /// The whole table for each value of `k`.
    fn assert_counts(batches: &[RecordBatch]) {
        let values = |column: usize| {
            batches.iter().flat_map(move |b| {
                let column = b.column(column).as_any().downcast_ref::<Int64Array>();
                column.unwrap().values().to_vec()
            })
        };
        let mut rows: Vec<_> = values(0).zip(values(1)).collect();
        rows.sort_unstable();
        assert_eq!(rows, (0..10).map(|k| (k, 100)).collect::<Vec<_>>());
    }

    /// EXPLAIN ANALYZE counts a shared stage once, as the query itself runs
    /// it once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn explain_analyze_runs_a_shared_stage_once() {
        let cluster = Cluster::start().await;
        let apart = SHARED.replace("s b ON", "(SELECT k, count(v) AS c FROM t GROUP BY k) b ON");
        assert_counts(&cluster.run(&apart).await.unwrap());
        let twice = cluster.tasks();

        assert_counts(&cluster.run(SHARED).await.unwrap());
        let once = cluster.tasks() - twice;
        assert!(once > 0 && once < twice, "{once} tasks, {twice} apart");

        let explained = format!("EXPLAIN ANALYZE {SHARED}");
        let plan = text(&cluster.run(&explained).await.unwrap());
        assert_eq!(cluster.tasks() - twice - once, once, "{plan}");
        assert!(plan.contains("Actual: rows=10,"), "{plan}");

        // The plan shows both, as each has a place of its own in it.
        let before = cluster.tasks();
        let plan = text(&cluster.run(&format!("EXPLAIN {SHARED}")).await.unwrap());
        assert_eq!(cluster.tasks(), before);
        assert_eq!(plan.matches("TableScan").count(), 2, "{plan}");
    }

    /// The re-run after a lost worker shares its stages again, and reads
    /// nothing of the first run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_query_with_shared_stages_is_retried() {
        /// Keeps the rows, and is stuck from the first batch to the re-run.
        struct Rows {
            rows: Vec<RecordBatch>,
            sink: SlowSink,
        }
        impl BatchSink for Rows {
            fn push(&mut self, batch: RecordBatch) {
                self.rows.push(batch.clone());
                self.sink.push(batch);
            }
            fn reset(&mut self) {
                self.rows.clear();
                self.sink.reset();
            }
            fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
                self.sink.ready()
            }
        }

        let mut cluster = Cluster::start().await;
        cluster.coordinator.retry = Some(QueryRetry {
            max_retries: 1,
            initial_delay: std::time::Duration::from_millis(10),
        });
        let (pushed, first_push) = tokio::sync::oneshot::channel();
        let mut sink = Rows {
            rows: Vec::new(),
            sink: SlowSink {
                stuck: true,
                pushed: Some(pushed),
                ..Default::default()
            },
        };
        let first_run = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let lose = async {
                first_push.await.unwrap();
                let nodes = &cluster.coordinator.node_registry;
                nodes.mark_dead("worker-1", "test");
                cluster.tasks()
            };
            let (result, first_run) = tokio::join!(cluster.run_into(SHARED, &mut sink), lose);
            result.unwrap();
            first_run
        })
        .await
        .expect("the query ends");
        assert!(cluster.tasks() > first_run, "it ran once");
        assert_counts(&sink.rows);
    }

    /// One reader of a shared stage is done after its first row. The other
    /// one still gets all of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reader_with_a_limit_does_not_end_a_shared_stage() {
        let cluster = Cluster::with_rows(100_000).await;
        let run = async |copy: &str| {
            let sql = format!(
                "WITH s AS (SELECT v, count(*) AS c FROM t GROUP BY v) \
                 SELECT count(*) FROM (SELECT v FROM s LIMIT 1) l \
                 UNION ALL SELECT count(*) FROM {copy}"
            );
            let before = cluster.tasks();
            let batches = cluster.run(&sql).await.unwrap();
            let counts = batches.iter().flat_map(|b| {
                let counts = b.column(0).as_any().downcast_ref::<Int64Array>();
                counts.unwrap().values().to_vec()
            });
            assert_eq!(counts.collect::<Vec<_>>(), [1, 100_000], "{copy}");
            cluster.tasks() - before
        };
        let apart = run("(SELECT v, count(*) AS c FROM t WHERE v >= 0 GROUP BY v) s").await;
        let shared = run("s").await;
        assert!(shared < apart, "{shared} tasks, {apart} apart");
    }
}
