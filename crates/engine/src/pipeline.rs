//! The query pipeline every entry point shares: parse, plan, optimize,
//! resolve scalar subqueries, and execute locally or through a
//! [`DistributedExecutor`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arneb_catalog::{CatalogManager, TablePrivilege};
use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::BatchMemorySizer;
use arneb_common::memory_profile::{mem_profile_enabled, LiveBytesGuard};
use arneb_common::stack::{planning_step, step_with_room, with_planning_stack};
use arneb_common::stream::collect_stream;
use arneb_common::types::{char_padded_value, ColumnInfo, DataType, ScalarValue, TableReference};
use arneb_connectors::{ConnectorRegistry, WrittenFile};
use arneb_execution::{
    scalar_subquery_expr, scalar_subquery_value, ExecutionContext, ExecutionPlan,
};
use arneb_planner::{
    plan_children, JoinCondition, LogicalOptimizer, LogicalPlan, PlanExpr, QueryPlanner, SqlDialect,
};
use arrow::array::{AsArray, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::future::BoxFuture;

use crate::remote_write::RemoteWrite;

/// Trait for distributed query execution. Implemented by QueryCoordinator
/// in the server crate and injected into the protocol handler.
#[async_trait]
pub trait DistributedExecutor: Send + Sync {
    /// Execute a query plan distributedly across workers.
    async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError>;

    /// [`execute`](Self::execute) that hands the root stage's batches to
    /// `sink` as they arrive instead of collecting them. An implementation
    /// that re-runs a query (retry after a lost worker) calls
    /// [`BatchSink::reset`] before each re-run. The default collects with
    /// `execute` and then pushes.
    async fn execute_into(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
        sink: &mut dyn BatchSink,
    ) -> Result<(), ArnebError> {
        for batch in self.execute(plan, exec_ctx).await? {
            sink.push(batch);
            sink.ready().await;
        }
        Ok(())
    }

    /// Check if workers are available for distributed execution.
    fn has_workers(&self) -> bool;

    /// Whether this cluster's tasks run with distributed dynamic filtering
    /// (`ARNEB_DISTRIBUTED_DF` on the coordinator), so a join's dynamic
    /// filter reaches every scan the planner tags. Defaults to `false`.
    fn dynamic_filtering(&self) -> bool {
        false
    }

    /// The text plain `EXPLAIN` shows for `plan` on this cluster: the plan
    /// as it would be split into stages, without running any of them.
    /// `None` (the default) prints the local plan instead.
    fn explain(
        &self,
        _plan: LogicalPlan,
        _exec_ctx: &ExecutionContext,
    ) -> Result<Option<String>, ArnebError> {
        Ok(None)
    }
}

fn distribute_scalar_subquery_enabled() -> bool {
    // Default ON: run uncorrelated scalar subqueries through the distributed
    // executor instead of pre-evaluating them single-node on the coordinator.
    // q11's HAVING subquery materialized its 24M partsupp join on the
    // coordinator (3.2 GB peak); distributing it drops the coordinator to
    // ~144 MB and flips q11 both axes. `ARNEB_DISTRIBUTE_SCALAR_SUBQUERY=0`
    // disables. Test builds read the env fresh so per-test overrides don't
    // collide on the cached OnceLock.
    #[cfg(test)]
    {
        std::env::var("ARNEB_DISTRIBUTE_SCALAR_SUBQUERY")
            .map(|v| v != "0")
            .unwrap_or(true)
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ENABLED.get_or_init(|| {
            let enabled = std::env::var("ARNEB_DISTRIBUTE_SCALAR_SUBQUERY")
                .map(|v| v != "0")
                .unwrap_or(true);
            tracing::info!(
                target: "arneb::config",
                distribute_scalar_subquery = enabled,
                "ARNEB_DISTRIBUTE_SCALAR_SUBQUERY effective value (default on; =0 to disable)"
            );
            enabled
        })
    }
}

/// Whether `sql` executes a plan and so takes an admission slot
/// (admission-control D5): queries, `INSERT`, `DELETE`, CTAS and
/// `EXPLAIN ANALYZE`. Catalog-only DDL and plain `EXPLAIN` never queue.
/// SQL the arneb parser rejects is admitted (fail closed): the caller must
/// resolve statements it handles itself (session, metadata, Trino
/// `EXECUTE`) before asking.
pub fn needs_admission(sql: &str) -> bool {
    use arneb_sql_parser::ast::Statement;
    match arneb_sql_parser::parse(sql) {
        Ok(Statement::Explain { analyze, .. }) => analyze,
        Ok(
            Statement::CreateTable { .. }
            | Statement::DropTable { .. }
            | Statement::CreateView { .. }
            | Statement::DropView { .. },
        ) => false,
        Ok(_) | Err(_) => true,
    }
}

/// A short, single-line form of `sql` for admission logs.
/// Built in one allocation, and only for a query that has to queue.
pub fn admission_label(sql: &str) -> String {
    const MAX_CHARS: usize = 80;
    let mut label = String::with_capacity(sql.len().min(MAX_CHARS * 4) + 3);
    let flat = sql
        .split_whitespace()
        .enumerate()
        .flat_map(|(i, word)| (i > 0).then_some(' ').into_iter().chain(word.chars()));
    for (i, c) in flat.enumerate() {
        if i == MAX_CHARS {
            label.push('…');
            break;
        }
        label.push(c);
    }
    label
}

/// Configure the planner for the workers available when planning starts.
pub fn query_planner<'a>(
    catalogs: &'a CatalogManager,
    executor: Option<&dyn DistributedExecutor>,
) -> QueryPlanner<'a> {
    let distributed = executor.is_some_and(|e| e.has_workers());
    QueryPlanner::new(catalogs)
        .with_constant_evaluator(arneb_execution::evaluate_constant)
        .with_distributed_execution(distributed)
        .with_distributed_dynamic_filters(
            distributed && executor.is_some_and(|e| e.dynamic_filtering()),
        )
}

/// Execute the full query pipeline asynchronously, with no per-query memory
/// limit beyond `memory_pool` itself.
pub async fn execute_query(
    sql: &str,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
) -> Result<
    (
        Arc<dyn ExecutionPlan>,
        Vec<arrow::record_batch::RecordBatch>,
    ),
    ArnebError,
> {
    execute_query_with_limit(
        sql,
        catalog_manager,
        connector_registry,
        distributed_executor,
        memory_pool,
        None,
    )
    .await
}

/// [`execute_query`] under a per-query memory limit: the statement's local
/// execution (a standalone plan, or the coordinator's own fragments) reserves
/// from a `QueryMemoryPool` of `query_memory_limit` bytes over
/// `memory_pool`, dropped when the statement ends.
pub async fn execute_query_with_limit(
    sql: &str,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    query_memory_limit: Option<usize>,
) -> Result<
    (
        Arc<dyn ExecutionPlan>,
        Vec<arrow::record_batch::RecordBatch>,
    ),
    ArnebError,
> {
    execute_query_capped(
        sql,
        catalog_manager,
        connector_registry,
        distributed_executor,
        memory_pool,
        query_memory_limit,
        None,
        SqlDialect::PostgreSql,
    )
    .await
}

/// Caps the rows a query plan produces at `row_cap`: an existing root
/// `LIMIT` keeps the smaller of the two, anything else gets a `LIMIT` on top.
/// The cap goes below root projections (which keep the row count), so the
/// physical planner can turn it into a Top-K over a sort or a limit hint over
/// a bare scan.
pub(crate) fn cap_plan_rows(plan: LogicalPlan, row_cap: usize) -> LogicalPlan {
    // Callers pass usize::MAX to stream without adding a LIMIT. Remove this
    // guard when callers stop using usize::MAX as the default row cap.
    if row_cap == usize::MAX {
        return plan;
    }
    match plan {
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => LogicalPlan::Projection {
            input: Box::new(cap_plan_rows(*input, row_cap)),
            exprs,
            schema,
        },
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => LogicalPlan::Limit {
            input,
            limit: Some(limit.map_or(row_cap, |l| l.min(row_cap))),
            offset,
        },
        plan => LogicalPlan::Limit {
            input: Box::new(plan),
            limit: Some(row_cap),
            offset: None,
        },
    }
}

/// Checks the write privilege a DDL/DML plan needs on its target table
/// (`INSERT`, `DELETE`, or `OWNERSHIP` for create/drop), recursing through
/// `EXPLAIN` because analysis is where access is checked. Reads need
/// nothing here: planning already checked every `SELECT` source.
pub fn check_write_privileges(
    plan: &LogicalPlan,
    catalogs: &CatalogManager,
) -> Result<(), ArnebError> {
    use TablePrivilege::{Delete, Insert, Ownership};
    let (name, privilege, verb) = match plan {
        LogicalPlan::Explain { input, .. } => return check_write_privileges(input, catalogs),
        LogicalPlan::InsertInto { table, .. } => (table, Insert, "insert into table"),
        LogicalPlan::DeleteFrom { table, .. } => (table, Delete, "delete from table"),
        LogicalPlan::CreateTable { name, .. } | LogicalPlan::CreateTableAsSelect { name, .. } => {
            (name, Ownership, "create table")
        }
        LogicalPlan::DropTable { name, .. } => (name, Ownership, "drop table"),
        LogicalPlan::CreateView { name, .. } => (name, Ownership, "create view"),
        LogicalPlan::DropView { name, .. } => (name, Ownership, "drop view"),
        _ => return Ok(()),
    };
    catalogs.check_table_privilege(name, privilege, verb)?;
    Ok(())
}

/// Takes a query's batches one at a time as they are produced, so the caller
/// keeps only what it needs instead of a fully collected result.
pub trait BatchSink: Send {
    /// Whether an attempt can discard every delivered row before a retry.
    fn can_replay(&self) -> bool {
        true
    }

    /// Takes the next batch.
    fn push(&mut self, batch: arrow::record_batch::RecordBatch);

    /// Forgets every batch taken so far: the query is being re-run from
    /// the start (retry after a lost worker), so its rows will come again.
    fn reset(&mut self);

    /// How a cluster can write the rows on its workers, if they go to files.
    /// An executor that does so calls [`push_files`](Self::push_files)
    /// instead of [`push`](Self::push), and asks again after a
    /// [`reset`](Self::reset).
    fn remote_write(&mut self) -> Option<RemoteWrite> {
        None
    }

    /// Takes the files that the tasks of a [`RemoteWrite`] have written.
    fn push_files(&mut self, files: Vec<WrittenFile>) {
        let _ = files;
    }

    /// Resolves once the sink can take another batch. The query waits on it
    /// after each [`push`](Self::push), so a sink that hands batches to a
    /// slower consumer holds the query back instead of buffering. Ready at
    /// once by default.
    fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

impl BatchSink for Vec<arrow::record_batch::RecordBatch> {
    fn push(&mut self, batch: arrow::record_batch::RecordBatch) {
        Vec::push(self, batch);
    }

    fn reset(&mut self) {
        self.clear();
    }
}

struct CharPaddingSink<'a> {
    columns: Vec<(usize, u32)>,
    sink: &'a mut dyn BatchSink,
    error: Option<ArnebError>,
}

impl BatchSink for CharPaddingSink<'_> {
    fn can_replay(&self) -> bool {
        self.sink.can_replay()
    }

    fn push(&mut self, batch: RecordBatch) {
        if self.error.is_none() {
            match pad_char_batch(&self.columns, batch) {
                Ok(batch) => self.sink.push(batch),
                Err(error) => self.error = Some(error),
            }
        }
    }

    fn reset(&mut self) {
        self.error = None;
        self.sink.reset();
    }

    fn remote_write(&mut self) -> Option<RemoteWrite> {
        let write = self.sink.remote_write()?;
        Some(write.with_char_columns(self.columns.clone()))
    }

    fn push_files(&mut self, files: Vec<WrittenFile>) {
        self.sink.push_files(files);
    }

    fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
        self.sink.ready()
    }
}

/// A capped query: a `SELECT` produces at most `rows` rows, and every batch
/// goes to `sink` as it arrives.
pub struct RowCap<'a> {
    /// The most rows a `SELECT` returns.
    pub rows: usize,
    /// Takes every batch as it arrives.
    pub sink: &'a mut dyn BatchSink,
}

/// [`execute_query_with_limit`] that, given a [`RowCap`], stops a `SELECT`
/// after `row_cap.rows` rows (the plan's root gets a `LIMIT`, so the query
/// reads no more than it needs to return that many) and hands every batch
/// to `row_cap.sink` as it is produced instead of returning it (the
/// returned batches are then empty): from the local plan's stream, or from
/// the distributed root stage through [`DistributedExecutor::execute_into`].
/// Other statements ignore the row limit.
///
/// `dialect` is the client dialect the statement is analyzed in (see
/// [`SqlDialect`]): PostgreSQL for pgwire and the embedded engine, Trino
/// for the Trino client protocol.
#[allow(clippy::too_many_arguments)]
pub async fn execute_query_capped(
    sql: &str,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    query_memory_limit: Option<usize>,
    row_cap: Option<RowCap<'_>>,
    dialect: SqlDialect,
) -> Result<
    (
        Arc<dyn ExecutionPlan>,
        Vec<arrow::record_batch::RecordBatch>,
    ),
    ArnebError,
> {
    let memory_pool = statement_memory_pool(memory_pool, query_memory_limit);
    let memory_pool = &memory_pool;
    // Pin the catalogs and connectors now (never half-swapped), so a
    // runtime catalog change while this statement plans or runs does not
    // give it another connector than the provider it was planned with.
    let (pinned_connectors, pinned_catalogs) =
        connector_registry.pinned(|| catalog_manager.pinned());
    let (catalog_manager, connector_registry) = (&pinned_catalogs, &pinned_connectors);
    // Step 1: Parse SQL
    let statement = arneb_sql_parser::parse(sql)?;

    // COPY ... TO plans its query and streams the rows to a file.
    if let arneb_sql_parser::ast::Statement::CopyTo {
        query,
        path,
        options,
        span,
    } = statement
    {
        return Box::pin(crate::copy::execute(
            *query,
            span,
            path,
            options,
            catalog_manager,
            connector_registry,
            distributed_executor,
            memory_pool,
            dialect,
        ))
        .await;
    }

    // Step 2: Plan
    //
    // A2.2 (2026-05-28): use `plan_statement_with_context` so the
    // analyzer's `AnalyzerContext.catalog_stats` snapshot survives
    // into the execution context. The fragmenter's broadcast-join
    // decision reads it via `ExecutionContext::catalog_stats()`.
    // `plan_statement(&statement)` discards stats; keeping them
    // costs only an `Arc` clone.
    let planner = query_planner(catalog_manager, distributed_executor).with_dialect(dialect);
    let (logical_plan, analyzer_ctx) = planner.plan_statement_with_context(&statement).await?;
    let logical_plan = match (&row_cap, &statement) {
        (Some(cap), arneb_sql_parser::ast::Statement::Query { .. }) => {
            with_planning_stack(|| cap_plan_rows(logical_plan, cap.rows))
        }
        _ => logical_plan,
    };

    check_write_privileges(&logical_plan, catalog_manager)?;

    // DDL and DML run their statement against the target's connector; a
    // source query (INSERT ... SELECT, CTAS) runs through
    // `execute_logical_plan` below.
    if crate::command::is_command(&logical_plan) {
        // Boxed, as is the query below: inlined, both futures would sit in
        // this one's frame and push its callers past the 2 MiB test-thread
        // stack.
        return Box::pin(crate::command::execute(
            logical_plan,
            &analyzer_ctx,
            catalog_manager,
            connector_registry,
            distributed_executor,
            memory_pool,
        ))
        .await;
    }

    Box::pin(execute_logical_plan(
        logical_plan,
        &analyzer_ctx,
        catalog_manager,
        connector_registry,
        distributed_executor,
        memory_pool,
        row_cap,
    ))
    .await
}

/// Optimize, plan physically and run a planned statement: locally, or on
/// workers when available at both planning and dispatch. `memory_pool` is the
/// statement's (already capped) pool, and the catalogs and connectors are
/// the ones the statement was pinned to.
pub(crate) async fn execute_logical_plan(
    logical_plan: LogicalPlan,
    analyzer_ctx: &arneb_planner::AnalyzerContext,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    row_cap: Option<RowCap<'_>>,
) -> Result<
    (
        Arc<dyn ExecutionPlan>,
        Vec<arrow::record_batch::RecordBatch>,
    ),
    ArnebError,
> {
    // Step 2.5: Optimize logical plan
    let logical_plan = optimize_for_execution(logical_plan, catalog_manager, connector_registry)?;

    let exec_ctx = execution_context(
        &logical_plan,
        analyzer_ctx,
        catalog_manager,
        connector_registry,
        memory_pool,
    )
    .await?;

    // Workers joining during planning cannot turn a local plan into a
    // distributed one. Keep the live checks below for workers leaving.
    let distributed_executor =
        distributed_executor.filter(|_| analyzer_ctx.catalog_stats.is_distributed());

    // Plain EXPLAIN only renders the plan: it runs nothing. It must not
    // resolve the scalar subqueries (that runs them) nor go to the workers
    // as a query (the coordinator would run every stage below its root,
    // with those subqueries unresolved: #446). On a cluster the coordinator
    // renders the stages instead (`DistributedExecutor::explain`).
    let runs_nothing = matches!(logical_plan, LogicalPlan::Explain { analyze: false, .. });

    // The plan before its scalar subqueries are resolved: on the distributed
    // path, a local physical plan of it gives the result's schema.
    let schema_plan = with_planning_stack(|| logical_plan.clone());

    // Step 3.5: Resolve scalar subqueries in expressions (pre-evaluate them)
    let logical_plan = if runs_nothing {
        logical_plan
    } else {
        resolve_plan_subqueries(&exec_ctx, distributed_executor, logical_plan).await?
    };

    // Plain EXPLAIN on a cluster shows the stages the query would run as,
    // rendered by the coordinator without dispatching any task.
    if let (true, Some(executor), LogicalPlan::Explain { input, .. }) =
        (runs_nothing, distributed_executor, &logical_plan)
    {
        if executor.has_workers() {
            let input = with_planning_stack(|| (**input).clone());
            if let Some(text) = executor.explain(input, &exec_ctx)? {
                let local_plan = exec_ctx.create_physical_plan(&schema_plan)?;
                let schema = Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("plan", arrow::datatypes::DataType::Utf8, false),
                ]));
                let batch = arrow::record_batch::RecordBatch::try_new(
                    schema,
                    vec![Arc::new(arrow::array::StringArray::from(vec![text]))],
                )
                .map_err(|e| ArnebError::Execution(e.into()))?;
                return Ok((local_plan, vec![batch]));
            }
        }
    }

    // Step 3.6: Check for distributed execution
    if let Some(executor) = distributed_executor.filter(|_| !runs_nothing) {
        if executor.has_workers() {
            tracing::info!("routing query to distributed executor");
            let batches = match row_cap {
                Some(cap) => {
                    let mut sink = CharPaddingSink {
                        columns: char_columns(&logical_plan.schema()),
                        sink: cap.sink,
                        error: None,
                    };
                    executor
                        .execute_into(logical_plan, &exec_ctx, &mut sink)
                        .await?;
                    if let Some(error) = sink.error {
                        return Err(error);
                    }
                    Vec::new()
                }
                None => executor.execute(logical_plan, &exec_ctx).await?,
            };
            // Create local physical plan just for schema (not executed)
            // Fall through to local if distributed fails
            let local_plan = exec_ctx.create_physical_plan(&schema_plan)?;
            let batches = pad_char_columns(&local_plan.schema(), batches)?;
            return Ok((local_plan, batches));
        }
    }

    let physical_plan = local_physical_plan(&exec_ctx, &logical_plan)?;

    // Step 6: Execute (async). After the wrap above, top-level output
    // is always single-partition.
    let mut stream = physical_plan.execute(0).await?;
    let batches = match row_cap {
        Some(cap) => {
            use futures::StreamExt;
            let columns = char_columns(&physical_plan.schema());
            while let Some(batch) = stream.next().await {
                cap.sink.push(pad_char_batch(&columns, batch?)?);
                cap.sink.ready().await;
            }
            Vec::new()
        }
        None => collect_stream(stream).await?,
    };
    let batches = pad_char_columns(&physical_plan.schema(), batches)?;

    Ok((physical_plan, batches))
}

pub(crate) fn query_memory_pool(
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    limit: usize,
) -> Arc<arneb_execution::memory_pool::QueryMemoryPool> {
    Arc::new(arneb_execution::memory_pool::QueryMemoryPool::new(
        Arc::clone(memory_pool),
        limit,
    ))
}

pub(crate) fn statement_memory_pool(
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    query_memory_limit: Option<usize>,
) -> Arc<dyn arneb_execution::memory_pool::MemoryPool> {
    match query_memory_limit {
        Some(limit) => query_memory_pool(memory_pool, limit),
        None => Arc::clone(memory_pool),
    }
}

pub(crate) async fn execution_context(
    logical_plan: &LogicalPlan,
    analyzer_ctx: &arneb_planner::AnalyzerContext,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
) -> Result<ExecutionContext, ArnebError> {
    // Operators share the statement pool. The fragmenter uses the analyzer's
    // catalog statistics to decide which join builds it can broadcast.
    let mut exec_ctx = ExecutionContext::new()
        .with_memory_pool(memory_pool.clone())
        .with_catalog_stats(Some(analyzer_ctx.catalog_stats.clone()))
        // The catalog set this statement is pinned to: its distributed
        // tasks carry it, so a worker never runs one on another set.
        .with_catalog_version(connector_registry.version())
        // The default build limit is 1 GB. Zero or an invalid byte count
        // disables broadcast. The probe side stays partitioned.
        .with_broadcast_max_build_bytes(match std::env::var("ARNEB_BROADCAST_MAX_BUILD_BYTES") {
            Ok(value) => value
                .parse::<usize>()
                .ok()
                .filter(|&bytes: &usize| bytes > 0),
            Err(_) => Some(1_000_000_000),
        });

    planning_step(register_data_sources(
        logical_plan,
        catalog_manager,
        connector_registry,
        &mut exec_ctx,
    ))
    .await?;

    Ok(exec_ctx)
}

pub(crate) fn local_physical_plan(
    exec_ctx: &ExecutionContext,
    logical_plan: &LogicalPlan,
) -> Result<Arc<dyn ExecutionPlan>, ArnebError> {
    // Step 4: Create physical plan (local execution)
    let physical_plan = exec_ctx.create_physical_plan(logical_plan)?;

    Ok(single_output_partition(physical_plan))
}

// Local clients drain partition zero. A bare scan can expose multiple partitions.
fn single_output_partition(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    if plan.output_partitioning().partition_count() > 1 {
        Arc::new(arneb_execution::CoalescePartitionsExec::new(plan))
    } else {
        plan
    }
}

/// Blank-pad every CHAR(n) column of `batches` (per `schema`) to its
/// length. CHAR values travel through execution without trailing blanks;
/// clients see them padded, as in Trino.
fn pad_char_columns(
    schema: &[ColumnInfo],
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ArnebError> {
    let columns = char_columns(schema);

    if columns.is_empty() {
        return Ok(batches);
    }
    batches
        .into_iter()
        .map(|batch: RecordBatch| pad_char_batch(&columns, batch))
        .collect()
}

pub(crate) fn char_columns(schema: &[ColumnInfo]) -> Vec<(usize, u32)> {
    schema
        .iter()
        .enumerate()
        .filter_map(|(i, col)| match col.data_type {
            DataType::Char(length) => Some((i, length)),
            _ => None,
        })
        .collect()
}

/// Track conversion scratch space until the batch is handed back to the caller.
/// Source buffers and zero-copy views have already been counted.
pub(crate) struct ConversionProfile {
    seen: BatchMemorySizer,
    guards: Vec<LiveBytesGuard>,
    label: &'static str,
}

impl ConversionProfile {
    pub(crate) fn start(label: &'static str, source: &RecordBatch) -> Option<Self> {
        mem_profile_enabled().then(|| {
            let mut seen = BatchMemorySizer::default();
            seen.add(source);
            Self {
                seen,
                guards: Vec::new(),
                label,
            }
        })
    }

    pub(crate) fn track(&mut self, array: &dyn arrow::array::Array) {
        let bytes = self.seen.add_array(array);

        if bytes > 0 {
            self.guards
                .push(LiveBytesGuard::new(self.label, bytes as u64));
        }
    }
}

pub(crate) fn pad_char_batch(
    char_columns: &[(usize, u32)],
    batch: RecordBatch,
) -> Result<RecordBatch, ArnebError> {
    if char_columns.is_empty() {
        return Ok(batch);
    }

    let mut profile = ConversionProfile::start("result-char-padding", &batch);
    let arrow_error = |e| ArnebError::Execution(ExecutionError::ArrowError(e));
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f: &Arc<Field>| f.as_ref().clone())
        .collect();

    let mut columns = batch.columns().to_vec();

    for &(i, length) in char_columns {
        if i >= columns.len() {
            continue;
        }

        let strings =
            arrow::compute::cast(&columns[i], &ArrowDataType::Utf8).map_err(arrow_error)?;

        if let Some(profile) = &mut profile {
            profile.track(strings.as_ref());
        }

        let padded: StringArray = strings
            .as_string::<i32>()
            .iter()
            .map(|v: Option<&str>| v.map(|s: &str| char_padded_value(s, length)))
            .collect();

        if let Some(profile) = &mut profile {
            profile.track(&padded);
        }
        columns[i] = Arc::new(padded);
        fields[i] = fields[i].clone().with_data_type(ArrowDataType::Utf8);
    }

    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, columns).map_err(arrow_error)
}

/// Resolves the scalar subqueries in the expressions `plan` itself
/// evaluates, whatever the operator. Not those of its inputs.
fn resolve_own_subqueries<'a>(
    ctx: &'a ExecutionContext,
    distributed_executor: Option<&'a dyn DistributedExecutor>,
    mut plan: LogicalPlan,
) -> BoxFuture<'a, Result<LogicalPlan, ArnebError>> {
    Box::pin(async move {
        for slot in plan.own_exprs_mut() {
            if with_planning_stack(|| expr_subplans(slot).is_empty()) {
                continue;
            }
            let expr = std::mem::replace(slot, PlanExpr::Wildcard);
            *slot = resolve_expr_subqueries_distributed(ctx, distributed_executor, expr).await?;
        }
        Ok(plan)
    })
}

tokio::task_local! {
    static SCALAR_RESULTS: std::cell::RefCell<std::collections::HashMap<Vec<u8>, ScalarValue>>;
}

/// Walk a logical plan and resolve any scalar subqueries in expressions.
pub(crate) async fn resolve_plan_subqueries(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    plan: LogicalPlan,
) -> Result<LogicalPlan, ArnebError> {
    // EXPLAIN ANALYZE runs its input, so that input's scalar subqueries
    // are resolved as the query's own would be. Plain EXPLAIN never gets
    // here (`execute_logical_plan` renders it without running). An EXPLAIN
    // is only ever the plan's root, so it is unwrapped here rather than in
    // `walk_plan_subqueries`: an arm there grows the stack frame of every
    // level of that recursion, enough to overflow a 2 MiB test thread in
    // debug builds.
    if let LogicalPlan::Explain {
        input,
        analyze: true,
    } = plan
    {
        let input = Box::pin(resolve_plan_subqueries(ctx, distributed_executor, *input)).await?;
        return Ok(LogicalPlan::Explain {
            input: Box::new(input),
            analyze: true,
        });
    }
    SCALAR_RESULTS
        .scope(
            Default::default(),
            walk_plan_subqueries(ctx, distributed_executor, plan),
        )
        .await
}

/// Walks one level of `plan` and those below it, with room on the stack for
/// each: this runs the subqueries it finds, so it is no [`planning_step`].
fn walk_plan_subqueries<'a>(
    ctx: &'a ExecutionContext,
    distributed_executor: Option<&'a dyn DistributedExecutor>,
    plan: LogicalPlan,
) -> BoxFuture<'a, Result<LogicalPlan, ArnebError>> {
    let level = walk_plan_level(ctx, distributed_executor, plan);
    Box::pin(step_with_room(Box::pin(level)))
}

async fn walk_plan_level(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    plan: LogicalPlan,
) -> Result<LogicalPlan, ArnebError> {
    let plan = resolve_own_subqueries(ctx, distributed_executor, plan).await?;
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            })
        }
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Projection {
                input: Box::new(input),
                exprs,
                schema,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Aggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::RollupAggregate {
                input: Box::new(input),
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::Sort { input, order_by } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Sort {
                input: Box::new(input),
                order_by,
            })
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Limit {
                input: Box::new(input),
                limit,
                offset,
            })
        }
        LogicalPlan::Window { input, functions } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Window {
                input: Box::new(input),
                functions,
            })
        }
        LogicalPlan::ProjectSet {
            input,
            srfs,
            schema,
        } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::rebuild_project_set(
                Box::new(input),
                srfs,
                schema,
            ))
        }
        LogicalPlan::UnionAll { inputs } => {
            let mut resolved = Vec::with_capacity(inputs.len());
            for input in inputs {
                resolved.push(walk_plan_subqueries(ctx, distributed_executor, input).await?);
            }
            Ok(LogicalPlan::UnionAll { inputs: resolved })
        }
        LogicalPlan::Distinct { input } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::Distinct {
                input: Box::new(input),
            })
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => {
            let left = walk_plan_subqueries(ctx, distributed_executor, *left).await?;
            let right = walk_plan_subqueries(ctx, distributed_executor, *right).await?;
            // A1.5 (2026-05-27): preserve cross-fragment DF
            // annotations. Stripping them here (previous behaviour)
            // silently broke A1.5 producers — the worker's
            // HashJoinExec.dynamic_filter_producers came out empty,
            // build phase published nothing, probe-side scans timed
            // out for 10 s before falling back to static filters.
            Ok(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type,
                condition,
                dynamic_filter_ids,
            })
        }
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            ..
        } => {
            // Recurse into BOTH children — without this, scalar
            // subqueries pushed into SemiJoin.left by PredicatePushdown
            // (TPC-H Q22) never reach `resolve_scalar_subqueries`,
            // and FilterExec then panics with "scalar subquery requires
            // pre-evaluation at operator level".
            let left = walk_plan_subqueries(ctx, distributed_executor, *left).await?;
            let right = walk_plan_subqueries(ctx, distributed_executor, *right).await?;
            Ok(LogicalPlan::SemiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                // A1.5 (2026-05-27): preserve (see Join arm above).
                dynamic_filter_ids,
                probe_side_filter_ids: Vec::new(),
            })
        }
        LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let left = walk_plan_subqueries(ctx, distributed_executor, *left).await?;
            let right = walk_plan_subqueries(ctx, distributed_executor, *right).await?;
            Ok(LogicalPlan::AntiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                probe_side_filter_ids: Vec::new(),
            })
        }
        LogicalPlan::Intersect { left, right } => {
            let left = walk_plan_subqueries(ctx, distributed_executor, *left).await?;
            let right = walk_plan_subqueries(ctx, distributed_executor, *right).await?;
            Ok(LogicalPlan::Intersect {
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        LogicalPlan::Except { left, right } => {
            let left = walk_plan_subqueries(ctx, distributed_executor, *left).await?;
            let right = walk_plan_subqueries(ctx, distributed_executor, *right).await?;
            Ok(LogicalPlan::Except {
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        LogicalPlan::AssignUniqueId { input, id_column } => {
            let input = walk_plan_subqueries(ctx, distributed_executor, *input).await?;
            Ok(LogicalPlan::AssignUniqueId {
                input: Box::new(input),
                id_column,
            })
        }
        // For other plan types, return as-is
        other => Ok(other),
    }
}

async fn resolve_expr_subqueries_distributed(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    expr: PlanExpr,
) -> Result<PlanExpr, ArnebError> {
    let executor = distributed_executor
        .filter(|executor| distribute_scalar_subquery_enabled() && executor.has_workers());
    let resolved = resolve_expr_subqueries_distributed_inner(ctx, executor, expr).await?;
    ctx.resolve_scalar_subqueries(&resolved)
        .await
        .map_err(ArnebError::Execution)
}

/// Resolve the scalar subqueries in `expr`. With an `executor`, uncorrelated
/// ones run on the workers and become literals. Without one, only the
/// subqueries nested *inside* each subquery's plan are resolved (TPC-H Q11's
/// `SUM(..) / (SELECT COUNT(*) ..)`), leaving the outer one for
/// `ExecutionContext::resolve_scalar_subqueries`.
async fn resolve_order_by_subqueries_distributed(
    ctx: &ExecutionContext,
    executor: Option<&dyn DistributedExecutor>,
    order_by: Vec<arneb_planner::SortExpr>,
) -> Result<Vec<arneb_planner::SortExpr>, ArnebError> {
    let mut resolved = Vec::with_capacity(order_by.len());
    for s in order_by {
        resolved.push(arneb_planner::SortExpr {
            expr: Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, s.expr,
            ))
            .await?,
            ..s
        });
    }
    Ok(resolved)
}

/// The `ArrayContains`, `ArrayElement` and `GetField` arms of
/// [`resolve_expr_subqueries_distributed_inner`], out of line. A plain function returning a boxed future, so the caller's
/// future (which recurses once per plan level) holds a pointer rather than
/// the helper's state.
fn resolve_array_contains_subqueries<'a>(
    ctx: &'a ExecutionContext,
    executor: Option<&'a dyn DistributedExecutor>,
    node: PlanExpr,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<PlanExpr, ArnebError>> + Send + 'a>>
{
    Box::pin(async move {
        let resolve =
            |e: PlanExpr| Box::pin(resolve_expr_subqueries_distributed_inner(ctx, executor, e));
        let (expr, array, negated, span) = match node {
            PlanExpr::ArrayContains {
                expr,
                array,
                negated,
                span,
            } => (expr, array, negated, span),
            PlanExpr::ArrayElement(pair) => {
                let (array, index) = *pair;
                let array = resolve(array).await?;
                let index = resolve(index).await?;
                return Ok(PlanExpr::ArrayElement(Box::new((array, index))));
            }
            PlanExpr::GetField(pair) => {
                let (expr, field) = *pair;
                let expr = resolve(expr).await?;
                return Ok(PlanExpr::GetField(Box::new((expr, field))));
            }
            other => return Ok(other),
        };
        let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
            ctx, executor, *expr,
        ))
        .await?;
        let array = Box::pin(resolve_expr_subqueries_distributed_inner(
            ctx, executor, *array,
        ))
        .await?;
        Ok(PlanExpr::ArrayContains {
            expr: Box::new(expr),
            array: Box::new(array),
            negated,
            span,
        })
    })
}

/// Resolves the subqueries in `expr`. A plain function dispatching to the
/// body below (or to the `ArrayContains` helper), so the body's future, which
/// recurses once per plan level, carries no arm for the new variant.
fn resolve_expr_subqueries_distributed_inner<'a>(
    ctx: &'a ExecutionContext,
    executor: Option<&'a dyn DistributedExecutor>,
    expr: PlanExpr,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<PlanExpr, ArnebError>> + Send + 'a>>
{
    if matches!(
        expr,
        PlanExpr::ArrayContains { .. } | PlanExpr::ArrayElement(_) | PlanExpr::GetField(_)
    ) {
        return resolve_array_contains_subqueries(ctx, executor, expr);
    }
    let level = resolve_expr_subqueries_distributed_body(ctx, executor, expr);
    Box::pin(step_with_room(Box::pin(level)))
}

async fn resolve_expr_subqueries_distributed_body(
    ctx: &ExecutionContext,
    executor: Option<&dyn DistributedExecutor>,
    expr: PlanExpr,
) -> Result<PlanExpr, ArnebError> {
    match expr {
        PlanExpr::ScalarSubquery { subplan, span } => {
            let key = executor
                .filter(|_| is_uncorrelated(&subplan))
                .and_then(|_| scalar_cache_key(&subplan));
            if let Some(value) = key.as_ref().and_then(|key| {
                SCALAR_RESULTS.try_with(|cache| cache.borrow().get(key).cloned()).ok().flatten()
            }) {
                return Ok(scalar_subquery_expr(value, &subplan, span));
            }
            let subplan = walk_plan_subqueries(ctx, executor, *subplan).await?;
            let Some(executor) = executor.filter(|_| is_uncorrelated(&subplan)) else {
                return Ok(PlanExpr::ScalarSubquery {
                    subplan: Box::new(subplan),
                    span,
                });
            };
            let batches = executor
                .execute(with_planning_stack(|| subplan.clone()), ctx)
                .await?;
            let value = scalar_subquery_value(&batches)?;
            if let Some(key) = key {
                let _ = SCALAR_RESULTS.try_with(|cache| cache.borrow_mut().insert(key, value.clone()));
            }
            Ok(scalar_subquery_expr(value, &subplan, span))
        }
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => {
            let left = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *left,
            ))
            .await?;
            let right = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *right,
            ))
            .await?;
            Ok(PlanExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                span,
            })
        }
        PlanExpr::UnaryOp { op, expr, span } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            Ok(PlanExpr::UnaryOp {
                op,
                expr: Box::new(expr),
                span,
            })
        }
        PlanExpr::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => {
            let mut resolved_args = Vec::with_capacity(args.len());
            for arg in args {
                resolved_args.push(
                    Box::pin(resolve_expr_subqueries_distributed_inner(
                        ctx, executor, arg,
                    ))
                    .await?,
                );
            }
            let resolved_order_by = match order_by {
                None => None,
                Some(keys) => Some(Box::new(
                    Box::pin(resolve_order_by_subqueries_distributed(
                        ctx, executor, *keys,
                    ))
                    .await?,
                )),
            };
            Ok(PlanExpr::Function {
                order_by: resolved_order_by,
                name,
                args: resolved_args,
                distinct,
                span,
            })
        }
        PlanExpr::IsNull { expr, span } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            Ok(PlanExpr::IsNull {
                expr: Box::new(expr),
                span,
            })
        }
        PlanExpr::IsNotNull { expr, span } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            Ok(PlanExpr::IsNotNull {
                expr: Box::new(expr),
                span,
            })
        }
        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            let low = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *low,
            ))
            .await?;
            let high = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *high,
            ))
            .await?;
            Ok(PlanExpr::Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(low),
                high: Box::new(high),
                span,
            })
        }
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            let mut resolved_list = Vec::with_capacity(list.len());
            for item in list {
                resolved_list.push(
                    Box::pin(resolve_expr_subqueries_distributed_inner(
                        ctx, executor, item,
                    ))
                    .await?,
                );
            }
            Ok(PlanExpr::InList {
                expr: Box::new(expr),
                list: resolved_list,
                negated,
                span,
            })
        }
        PlanExpr::Array {
            elements,
            element_type,
            span,
        } => {
            let mut resolved = Vec::with_capacity(elements.len());
            for item in elements {
                resolved.push(
                    Box::pin(resolve_expr_subqueries_distributed_inner(
                        ctx, executor, item,
                    ))
                    .await?,
                );
            }
            Ok(PlanExpr::Array {
                elements: resolved,
                element_type,
                span,
            })
        }
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => {
            let expr = Box::pin(resolve_expr_subqueries_distributed_inner(
                ctx, executor, *expr,
            ))
            .await?;
            Ok(PlanExpr::Cast {
                expr: Box::new(expr),
                data_type,
                span,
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
                    Box::pin(resolve_expr_subqueries_distributed_inner(
                        ctx, executor, *expr,
                    ))
                    .await?,
                )),
                None => None,
            };
            let mut resolved_when_clauses = Vec::with_capacity(when_clauses.len());
            for (condition, result) in when_clauses {
                let condition = Box::pin(resolve_expr_subqueries_distributed_inner(
                    ctx, executor, condition,
                ))
                .await?;
                let result = Box::pin(resolve_expr_subqueries_distributed_inner(
                    ctx, executor, result,
                ))
                .await?;
                resolved_when_clauses.push((condition, result));
            }
            let else_result = match else_result {
                Some(expr) => Some(Box::new(
                    Box::pin(resolve_expr_subqueries_distributed_inner(
                        ctx, executor, *expr,
                    ))
                    .await?,
                )),
                None => None,
            };
            Ok(PlanExpr::CaseExpr {
                operand,
                when_clauses: resolved_when_clauses,
                else_result,
                span,
            })
        }
        PlanExpr::Column { .. }
        | PlanExpr::Literal { .. }
        | PlanExpr::Wildcard
        | PlanExpr::Parameter { .. }
        // Dispatched by `resolve_expr_subqueries_distributed_inner`.
        | PlanExpr::ArrayContains { .. }
        | PlanExpr::ArrayElement(_)
        | PlanExpr::GetField(_) => Ok(expr),
    }
}

// Plan serialization omits source spans. Inspect the original plan before
// resolving children so nested volatile calls still prevent reuse.
fn scalar_cache_key(plan: &LogicalPlan) -> Option<Vec<u8>> {
    fn reusable(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(fields) => {
                // JSON encodes all non-finite floating point values as null.
                !["Float32", "Float64"]
                    .iter()
                    .any(|name| fields.get(*name).is_some_and(serde_json::Value::is_null))
                    && !fields
                        .get("Function")
                        .and_then(|f| f.get("name"))
                        .and_then(|n| n.as_str())
                        .is_some_and(arneb_planner::analyzer::is_volatile_function)
                    && fields.values().all(reusable)
            }
            serde_json::Value::Array(items) => items.iter().all(reusable),
            _ => true,
        }
    }
    with_planning_stack(|| {
        let value = serde_json::to_value(plan).ok()?;
        if !reusable(&value) {
            return None;
        }
        serde_json::to_vec(&value).ok()
    })
}

fn is_uncorrelated(plan: &LogicalPlan) -> bool {
    with_planning_stack(|| plan_columns_in_range(plan))
}

fn plan_columns_in_range(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan { .. }
        | LogicalPlan::ExchangeNode { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::OneRow => true,
        LogicalPlan::Projection { input, exprs, .. } => {
            let width = input.schema().len();
            plan_columns_in_range(input)
                && exprs.iter().all(|expr| expr_columns_in_range(expr, width))
        }
        LogicalPlan::Filter { input, predicate } => {
            let width = input.schema().len();
            plan_columns_in_range(input) && expr_columns_in_range(predicate, width)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | LogicalPlan::RollupAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | LogicalPlan::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | LogicalPlan::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => {
            let width = input.schema().len();
            plan_columns_in_range(input)
                && group_by
                    .iter()
                    .all(|expr| expr_columns_in_range(expr, width))
                && aggr_exprs
                    .iter()
                    .all(|expr| expr_columns_in_range(expr, width))
        }
        LogicalPlan::Sort { input, order_by } => {
            let width = input.schema().len();
            plan_columns_in_range(input)
                && order_by
                    .iter()
                    .all(|sort_expr| expr_columns_in_range(&sort_expr.expr, width))
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::AssignUniqueId { input, .. } => plan_columns_in_range(input),
        LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } => {
            let width = left.schema().len() + right.schema().len();
            plan_columns_in_range(left)
                && plan_columns_in_range(right)
                && match condition {
                    JoinCondition::On(expr) => expr_columns_in_range(expr, width),
                    JoinCondition::None => true,
                }
        }
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        }
        | LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let left_width = left.schema().len();
            let right_width = right.schema().len();
            plan_columns_in_range(left)
                && plan_columns_in_range(right)
                && expr_columns_in_range(left_key, left_width)
                && expr_columns_in_range(right_key, right_width)
                && residual
                    .as_ref()
                    .map(|expr| expr_columns_in_range(expr, left_width + right_width))
                    .unwrap_or(true)
        }
        LogicalPlan::ScalarSubquery { subplan } => plan_columns_in_range(subplan),
        LogicalPlan::UnionAll { inputs } => inputs.iter().all(plan_columns_in_range),
        LogicalPlan::Intersect { left, right } | LogicalPlan::Except { left, right } => {
            plan_columns_in_range(left) && plan_columns_in_range(right)
        }
        LogicalPlan::CreateTableAsSelect { source, .. }
        | LogicalPlan::InsertInto { source, .. } => plan_columns_in_range(source),
        LogicalPlan::CreateView { plan, .. } => plan_columns_in_range(plan),
        LogicalPlan::ProjectSet { input, srfs, .. } => {
            let width = input.schema().len();
            plan_columns_in_range(input)
                && srfs
                    .iter()
                    .all(|(_, expr)| expr_columns_in_range(expr, width))
        }
        LogicalPlan::Window { input, functions } => {
            let width = input.schema().len();
            plan_columns_in_range(input)
                && functions.iter().all(|func| {
                    func.args
                        .iter()
                        .all(|expr| expr_columns_in_range(expr, width))
                        && func
                            .partition_by
                            .iter()
                            .all(|expr| expr_columns_in_range(expr, width))
                        && func
                            .order_by
                            .iter()
                            .all(|sort_expr| expr_columns_in_range(&sort_expr.expr, width))
                })
        }
        LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DeleteFrom { .. }
        | LogicalPlan::DropView { .. } => true,
    }
}

fn expr_columns_in_range(expr: &PlanExpr, input_width: usize) -> bool {
    match expr {
        PlanExpr::Column { index, .. } => *index < input_width,
        PlanExpr::Literal { .. } | PlanExpr::Wildcard | PlanExpr::Parameter { .. } => true,
        PlanExpr::BinaryOp { left, right, .. } => {
            expr_columns_in_range(left, input_width) && expr_columns_in_range(right, input_width)
        }
        PlanExpr::UnaryOp { expr, .. }
        | PlanExpr::IsNull { expr, .. }
        | PlanExpr::IsNotNull { expr, .. }
        | PlanExpr::Cast { expr, .. } => expr_columns_in_range(expr, input_width),
        PlanExpr::Function { args, order_by, .. } => {
            args.iter()
                .all(|expr| expr_columns_in_range(expr, input_width))
                && order_by
                    .iter()
                    .flat_map(|v| v.iter())
                    .all(|s| expr_columns_in_range(&s.expr, input_width))
        }
        PlanExpr::Between {
            expr, low, high, ..
        } => {
            expr_columns_in_range(expr, input_width)
                && expr_columns_in_range(low, input_width)
                && expr_columns_in_range(high, input_width)
        }
        PlanExpr::InList { expr, list, .. } => {
            expr_columns_in_range(expr, input_width)
                && list
                    .iter()
                    .all(|item| expr_columns_in_range(item, input_width))
        }
        PlanExpr::Array { elements, .. } => elements
            .iter()
            .all(|item| expr_columns_in_range(item, input_width)),
        PlanExpr::ArrayContains { expr, array, .. } => {
            expr_columns_in_range(expr, input_width) && expr_columns_in_range(array, input_width)
        }
        PlanExpr::ArrayElement(pair) => {
            expr_columns_in_range(&pair.0, input_width)
                && expr_columns_in_range(&pair.1, input_width)
        }
        PlanExpr::GetField(pair) => expr_columns_in_range(&pair.0, input_width),
        PlanExpr::ScalarSubquery { subplan, .. } => plan_columns_in_range(subplan),
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            operand
                .as_ref()
                .map(|expr| expr_columns_in_range(expr, input_width))
                .unwrap_or(true)
                && when_clauses.iter().all(|(condition, result)| {
                    expr_columns_in_range(condition, input_width)
                        && expr_columns_in_range(result, input_width)
                })
                && else_result
                    .as_ref()
                    .map(|expr| expr_columns_in_range(expr, input_width))
                    .unwrap_or(true)
        }
    }
}

/// The subplans of the scalar subqueries in `expr`, outermost first.
fn expr_subplans(expr: &PlanExpr) -> Vec<&LogicalPlan> {
    fn walk<'a>(expr: &'a PlanExpr, out: &mut Vec<&'a LogicalPlan>) {
        match expr {
            PlanExpr::ScalarSubquery { subplan, .. } => out.push(subplan),
            PlanExpr::Column { .. }
            | PlanExpr::Literal { .. }
            | PlanExpr::Wildcard
            | PlanExpr::Parameter { .. } => {}
            PlanExpr::BinaryOp { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            PlanExpr::UnaryOp { expr, .. }
            | PlanExpr::IsNull { expr, .. }
            | PlanExpr::IsNotNull { expr, .. }
            | PlanExpr::Cast { expr, .. } => walk(expr, out),
            PlanExpr::Function { args, order_by, .. } => {
                args.iter().for_each(|a| walk(a, out));
                for s in order_by.iter().flat_map(|v| v.iter()) {
                    walk(&s.expr, out);
                }
            }
            PlanExpr::Between {
                expr, low, high, ..
            } => {
                walk(expr, out);
                walk(low, out);
                walk(high, out);
            }
            PlanExpr::InList { expr, list, .. } => {
                walk(expr, out);
                list.iter().for_each(|item| walk(item, out));
            }
            PlanExpr::Array { elements, .. } => {
                elements.iter().for_each(|item| walk(item, out));
            }
            PlanExpr::ArrayContains { expr, array, .. } => {
                walk(expr, out);
                walk(array, out);
            }
            PlanExpr::ArrayElement(pair) => {
                walk(&pair.0, out);
                walk(&pair.1, out);
            }
            PlanExpr::GetField(pair) => walk(&pair.0, out),
            PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                ..
            } => {
                if let Some(operand) = operand {
                    walk(operand, out);
                }
                for (condition, result) in when_clauses {
                    walk(condition, out);
                    walk(result, out);
                }
                if let Some(else_result) = else_result {
                    walk(else_result, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(expr, &mut out);
    out
}

/// The table of each scan that running `plan` does: the scans of the plan
/// first, in plan order, then those of the scalar subqueries in its
/// expressions, at every depth. A table scanned twice is listed twice, but the
/// scans of equal subqueries are listed once: a cluster runs them once
/// ([`SCALAR_RESULTS`]), while a single node runs each.
///
/// A `DELETE ... WHERE` scans what the query for the rows it keeps does; that
/// query is walked as planned, before the analysis it gets when it runs. A
/// `DELETE` without `WHERE` scans nothing.
///
/// The flag is true for the scan of a past version of the table.
pub fn scanned_tables(plan: &LogicalPlan) -> Vec<(&TableReference, bool)> {
    with_planning_stack(|| {
        let mut tables = Vec::new();
        let mut evaluated = HashSet::new();
        let mut plans = VecDeque::from([plan]);
        while let Some(plan) = plans.pop_front() {
            let mut nodes = vec![plan];
            while let Some(node) = nodes.pop() {
                if let LogicalPlan::TableScan {
                    table, properties, ..
                } = node
                {
                    let past = properties.contains_key(arneb_planner::TABLE_VERSION_PROPERTY);
                    tables.push((table, past));
                }
                for subplan in node.own_exprs().into_iter().flat_map(expr_subplans) {
                    let key = is_uncorrelated(subplan)
                        .then(|| scalar_cache_key(subplan))
                        .flatten();
                    if key.is_none_or(|key| evaluated.insert(key)) {
                        plans.push_back(subplan);
                    }
                }
                nodes.extend(plan_children(node).into_iter().rev());
                // The query a DELETE runs is not among its children.
                if let LogicalPlan::DeleteFrom { keep, .. } = node {
                    nodes.extend(keep.as_deref());
                }
            }
        }
        tables
    })
}

struct SourceScan<'a> {
    table: &'a TableReference,
    schema: &'a [ColumnInfo],
    properties: &'a HashMap<String, String>,
}

/// Collect scans in registration order, including tables read only by scalar
/// subqueries. Counting and registering must agree on which scans share a key.
fn table_scans(plan: &LogicalPlan) -> Vec<SourceScan<'_>> {
    let mut scans = Vec::new();
    let mut pending = vec![plan];

    while let Some(node) = pending.pop() {
        if let LogicalPlan::TableScan {
            table,
            schema,
            properties,
            ..
        } = node
        {
            scans.push(SourceScan {
                table,
                schema,
                properties,
            });
            continue;
        }

        pending.extend(
            arneb_planner::explain::plan_children(node)
                .into_iter()
                .rev(),
        );
        pending.extend(node.own_exprs().into_iter().flat_map(expr_subplans).rev());
    }

    scans
}

fn prune_scans(plan: &mut LogicalPlan, default_catalog: &str, registry: &ConnectorRegistry) {
    use arneb_planner::pushdown::pruning_scan_path;
    use LogicalPlan as L;

    let mut counts = HashMap::<String, usize>::new();
    for scan in table_scans(plan) {
        let key = arneb_planner::scan_name(scan.table, scan.properties);
        *counts.entry(key).or_default() += 1;
    }

    // Expression subplans count towards sharing but retain scan-time filtering.
    let mut pending = vec![plan];
    while let Some(mut node) = pending.pop() {
        if let L::Filter { .. } = node {
            if let Some(scan) = pruning_scan_path(node) {
                // The last source registered under a key serves all occurrences.
                let key = arneb_planner::scan_name(scan.table, scan.properties);
                if counts.get(&key) != Some(&1) {
                    continue;
                }

                let catalog = scan.table.catalog.as_deref().unwrap_or(default_catalog);
                let Some(factory) = registry.get(catalog) else {
                    continue;
                };

                let Some(changes) = factory.prune_scan(&scan) else {
                    continue;
                };

                while let L::Filter { input, .. } | L::Projection { input, .. } = node {
                    node = input;
                }

                if let L::TableScan { properties, .. } = node {
                    properties.extend(changes);
                }

                continue;
            }
        }

        match node {
            L::Filter { input, .. }
            | L::Projection { input, .. }
            | L::Sort { input, .. }
            | L::Limit { input, .. }
            | L::Explain { input, .. }
            | L::Distinct { input }
            | L::Aggregate { input, .. }
            | L::RollupAggregate { input, .. }
            | L::PartialAggregate { input, .. }
            | L::FinalAggregate { input, .. }
            | L::Window { input, .. }
            | L::ProjectSet { input, .. }
            | L::AssignUniqueId { input, .. } => pending.push(input),
            L::Join { left, right, .. }
            | L::SemiJoin { left, right, .. }
            | L::AntiJoin { left, right, .. }
            | L::Intersect { left, right }
            | L::Except { left, right } => {
                pending.push(right);
                pending.push(left);
            }
            L::UnionAll { inputs } => pending.extend(inputs.iter_mut()),
            L::ScalarSubquery { subplan } => pending.push(subplan),
            L::CreateTableAsSelect { source, .. } | L::InsertInto { source, .. } => {
                pending.push(source)
            }
            _ => {}
        }
    }
}

/// Optimize before pruning so connectors can use the resulting predicates.
/// Validate every scan's final properties before registering any sources.
pub(crate) fn optimize_for_execution(
    plan: LogicalPlan,
    catalog_manager: &CatalogManager,
    registry: &ConnectorRegistry,
) -> Result<LogicalPlan, ArnebError> {
    let mut plan = LogicalOptimizer::default_rules().optimize(plan)?;
    let default_catalog = catalog_manager.default_catalog();
    prune_scans(&mut plan, default_catalog, registry);

    for scan in table_scans(&plan) {
        let catalog = scan.table.catalog.as_deref().unwrap_or(default_catalog);

        if let Some(factory) = registry.get(catalog) {
            factory.validate_scan(scan.table, scan.properties)?;
        }
    }

    Ok(plan)
}

async fn register_data_sources(
    plan: &LogicalPlan,
    catalog_manager: &CatalogManager,
    registry: &ConnectorRegistry,
    ctx: &mut ExecutionContext,
) -> Result<(), ArnebError> {
    let default_catalog = catalog_manager.default_catalog();
    let mut registrations = arneb_connectors::ScanRegistrations::default();

    for scan in table_scans(plan) {
        let Some(key) = registrations.record_scan(scan.table, scan.schema, scan.properties) else {
            continue;
        };

        let catalog = scan.table.catalog.as_deref().unwrap_or(default_catalog);
        if let Some(factory) = registry.get(catalog) {
            let source = factory
                .create_data_source(scan.table, scan.schema, scan.properties)
                .await?;
            ctx.register_data_source(key, source);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn local_output_includes_every_partition_once() {
        use super::*;
        use arneb_execution::Partitioning;

        #[derive(Debug)]
        struct TwoPartitions;

        #[async_trait]
        impl ExecutionPlan for TwoPartitions {
            fn display_name(&self) -> &str {
                "TwoPartitions"
            }

            fn schema(&self) -> Vec<ColumnInfo> {
                vec![ColumnInfo {
                    name: "n".into(),
                    data_type: DataType::Int32,
                    nullable: false,
                }]
            }

            fn output_partitioning(&self) -> Partitioning {
                Partitioning::UnknownPartitioning(2)
            }

            async fn execute(
                &self,
                partition: usize,
            ) -> Result<arneb_common::stream::SendableRecordBatchStream, ExecutionError>
            {
                let schema = arneb_execution::column_info_to_arrow_schema(&self.schema());
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int32Array::from(vec![partition as i32]))],
                )?;

                Ok(arneb_common::stream::stream_from_batches(
                    schema,
                    vec![batch],
                ))
            }
        }

        let root = single_output_partition(Arc::new(TwoPartitions));

        assert_eq!(root.output_partitioning().partition_count(), 1);

        let batches = collect_stream(root.execute(0).await.unwrap())
            .await
            .unwrap();

        let mut values: Vec<_> = batches
            .iter()
            .flat_map(|batch: &RecordBatch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        values.sort_unstable();
        assert_eq!(values, [0, 1]);
    }

    use super::*;
    use arneb_sql_parser::ast;
    use arrow::array::{
        BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array,
        Int32Array, Int64Array, Int8Array, ListArray, TimestampMillisecondArray,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn admission_label_flattens_and_truncates() {
        assert_eq!(admission_label("  SELECT\n  1\t, 2 "), "SELECT 1 , 2");
        let eighty = "x".repeat(80);
        assert_eq!(admission_label(&eighty), eighty);
        assert_eq!(
            admission_label(&format!("{eighty} y")),
            format!("{eighty}…")
        );
        assert_eq!(
            admission_label(&format!("{} é", "x".repeat(79))),
            format!("{} …", "x".repeat(79))
        );
    }

    struct MockDistributedExecutor {
        has_workers: bool,
        batches: Vec<arrow::record_batch::RecordBatch>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl DistributedExecutor for MockDistributedExecutor {
        async fn execute(
            &self,
            _plan: LogicalPlan,
            _exec_ctx: &ExecutionContext,
        ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.batches.clone())
        }

        fn has_workers(&self) -> bool {
            self.has_workers
        }
    }

    #[tokio::test]
    async fn planning_uses_worker_availability_for_costing() {
        let catalogs = CatalogManager::new("memory", "default");
        let statement = arneb_sql_parser::parse("SELECT 1").unwrap();
        for workers in [None, Some(false), Some(true)] {
            let executor = workers.map(|has_workers| MockDistributedExecutor {
                has_workers,
                batches: vec![],
                calls: AtomicUsize::new(0),
            });
            let planner = query_planner(
                &catalogs,
                executor.as_ref().map(|e| e as &dyn DistributedExecutor),
            );
            let (_, ctx) = planner
                .plan_statement_with_context(&statement)
                .await
                .unwrap();
            assert_eq!(ctx.catalog_stats.is_distributed(), workers == Some(true));
        }
    }

    #[tokio::test]
    async fn dispatch_requires_workers_at_both_planning_and_execution() {
        use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};

        let catalogs = CatalogManager::new("memory", "default");
        let registry = ConnectorRegistry::new();
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let statement = arneb_sql_parser::parse("SELECT 1").unwrap();
        for (planning, dispatch, expected_calls) in
            [(false, true, 0), (true, false, 0), (true, true, 1)]
        {
            let mut executor = MockDistributedExecutor {
                has_workers: planning,
                batches: vec![],
                calls: AtomicUsize::new(0),
            };
            let (plan, ctx) = query_planner(&catalogs, Some(&executor))
                .plan_statement_with_context(&statement)
                .await
                .unwrap();
            executor.has_workers = dispatch;
            let (_, batches) = execute_logical_plan(
                plan,
                &ctx,
                &catalogs,
                &registry,
                Some(&executor),
                &pool,
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                executor.calls.load(Ordering::SeqCst),
                expected_calls,
                "workers at planning={planning}, dispatch={dispatch}"
            );
            if expected_calls == 0 {
                assert_eq!(batches[0].num_rows(), 1);
            }
        }
    }

    fn col(name: &str, data_type: DataType) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
        }
    }

    fn one_col_plan() -> LogicalPlan {
        LogicalPlan::Projection {
            input: Box::new(LogicalPlan::OneRow),
            exprs: vec![PlanExpr::Literal {
                value: ScalarValue::Int64(1),
                span: None,
            }],
            schema: vec![col("v", DataType::Int64)],
        }
    }

    fn scalar_subquery(subplan: LogicalPlan) -> PlanExpr {
        PlanExpr::ScalarSubquery {
            subplan: Box::new(subplan),
            span: None,
        }
    }

    #[test]
    fn is_uncorrelated_accepts_self_contained_and_rejects_out_of_range_column() {
        let self_contained = LogicalPlan::Filter {
            input: Box::new(one_col_plan()),
            predicate: PlanExpr::Column {
                index: 0,
                name: "v".to_string(),
                span: None,
            },
        };
        assert!(is_uncorrelated(&self_contained));

        let out_of_range = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::OneRow),
            exprs: vec![PlanExpr::Column {
                index: 0,
                name: "outer_ref".to_string(),
                span: None,
            }],
            schema: vec![col("outer_ref", DataType::Int64)],
        };
        assert!(!is_uncorrelated(&out_of_range));
    }

    #[tokio::test]
    async fn distributed_prepass_replaces_filter_scalar_subquery_with_literal() {
        std::env::set_var("ARNEB_DISTRIBUTE_SCALAR_SUBQUERY", "1");

        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            arrow::datatypes::DataType::Int64,
            true,
        )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![42]))],
        )
        .unwrap();
        let executor = MockDistributedExecutor {
            has_workers: true,
            batches: vec![batch],
            calls: AtomicUsize::new(0),
        };
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::OneRow),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(scalar_subquery(LogicalPlan::OneRow)),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int64(42),
                    span: None,
                }),
                span: None,
            },
        };

        let resolved = resolve_plan_subqueries(&ExecutionContext::new(), Some(&executor), plan)
            .await
            .unwrap();

        assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
        let LogicalPlan::Filter { predicate, .. } = resolved else {
            panic!("expected filter");
        };
        let PlanExpr::BinaryOp { left, .. } = predicate else {
            panic!("expected binary predicate");
        };
        assert_eq!(
            *left,
            PlanExpr::Literal {
                value: ScalarValue::Int64(42),
                span: None,
            }
        );
    }

    /// Subqueries in the expressions of other operators go to the workers as
    /// those of a filter do, so no worker is sent an unresolved one (#601).
    #[tokio::test]
    async fn distributed_prepass_resolves_the_expressions_of_every_operator() {
        let subquery = || scalar_subquery(one_col_plan());
        let schema = || vec![col("v", DataType::Int64)];
        let input = || Box::new(one_col_plan());
        let sort_key = || arneb_planner::SortExpr {
            expr: subquery(),
            asc: true,
            nulls_first: false,
        };
        let plans = [
            LogicalPlan::Aggregate {
                input: input(),
                group_by: vec![subquery()],
                aggr_exprs: vec![subquery()],
                schema: schema(),
            },
            LogicalPlan::Sort {
                input: input(),
                order_by: vec![sort_key()],
            },
            LogicalPlan::Join {
                left: input(),
                right: input(),
                join_type: ast::JoinType::Inner,
                condition: JoinCondition::On(subquery()),
                dynamic_filter_ids: Vec::new(),
            },
            LogicalPlan::Intersect {
                left: input(),
                right: Box::new(LogicalPlan::Filter {
                    input: input(),
                    predicate: subquery(),
                }),
            },
        ];
        for plan in plans {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "v",
                    arrow::datatypes::DataType::Int64,
                    true,
                )])),
                vec![Arc::new(Int64Array::from(vec![42]))],
            )
            .unwrap();
            let executor = MockDistributedExecutor {
                has_workers: true,
                batches: vec![batch],
                calls: AtomicUsize::new(0),
            };
            let resolved = resolve_plan_subqueries(&ExecutionContext::new(), Some(&executor), plan)
                .await
                .unwrap();
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1, "{resolved:?}");
            assert!(
                !format!("{resolved:?}").contains("ScalarSubquery"),
                "{resolved:?}"
            );
        }
    }

    /// Asserts that `expr` is a NULL of type `data_type`: a NULL literal,
    /// under the casts that give it the type.
    fn assert_null_of(expr: &PlanExpr, data_type: &DataType) {
        assert_eq!(
            arneb_planner::analyzer::plan_expr_type(expr, &[]).as_ref(),
            Some(data_type),
            "{expr:?}"
        );
        let mut inner = expr;
        while let PlanExpr::Cast { expr, .. } = inner {
            inner = expr;
        }
        assert!(
            matches!(
                inner,
                PlanExpr::Literal {
                    value: ScalarValue::Null,
                    ..
                }
            ),
            "{expr:?}"
        );
    }

    /// A subquery without a value is a NULL of the subquery's type (#594):
    /// the expression around it was planned with that type.
    #[tokio::test]
    async fn distributed_prepass_keeps_the_type_of_a_null_scalar_subquery() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            arrow::datatypes::DataType::Int64,
            true,
        )]));
        let null_row = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![None::<i64>]))],
        )
        .unwrap();
        for batches in [vec![], vec![RecordBatch::new_empty(schema)], vec![null_row]] {
            let executor = MockDistributedExecutor {
                has_workers: true,
                batches,
                calls: AtomicUsize::new(0),
            };
            let resolved = resolve_expr_subqueries_distributed_inner(
                &ExecutionContext::new(),
                Some(&executor),
                scalar_subquery(one_col_plan()),
            )
            .await
            .unwrap();
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
            assert_null_of(&resolved, &DataType::Int64);
        }
    }

    /// A subquery with a value keeps its type too. `ScalarValue` has no
    /// variant for some types, and those values became text, which the
    /// expression around the subquery was not planned with.
    #[tokio::test]
    async fn distributed_prepass_keeps_the_type_of_a_scalar_subquery_value() {
        use arrow::datatypes::Int64Type;
        let values: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![-3])),
            Arc::new(Int16Array::from(vec![300])),
            Arc::new(Int32Array::from(vec![70_000])),
            Arc::new(Int64Array::from(vec![5_000_000_000])),
            Arc::new(Float32Array::from(vec![1.5])),
            Arc::new(Float64Array::from(vec![2.5])),
            Arc::new(BooleanArray::from(vec![true])),
            Arc::new(StringArray::from(vec!["x"])),
            Arc::new(Date32Array::from(vec![19_000])),
            Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_123])),
            Arc::new(
                Decimal128Array::from(vec![1_234])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
                Some(vec![Some(1), None, Some(3)]),
            ])),
        ];
        for value in values {
            let data_type = DataType::try_from(value.data_type().clone()).unwrap();
            let schema = Schema::new(vec![Field::new("v", value.data_type().clone(), true)]);
            let executor = MockDistributedExecutor {
                has_workers: true,
                batches: vec![RecordBatch::try_new(Arc::new(schema), vec![value.clone()]).unwrap()],
                calls: AtomicUsize::new(0),
            };
            let subplan = LogicalPlan::Projection {
                input: Box::new(LogicalPlan::OneRow),
                exprs: vec![PlanExpr::Literal {
                    value: ScalarValue::Int64(1),
                    span: None,
                }],
                schema: vec![col("v", data_type.clone())],
            };
            let resolved = resolve_expr_subqueries_distributed_inner(
                &ExecutionContext::new(),
                Some(&executor),
                scalar_subquery(subplan),
            )
            .await
            .unwrap();
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                arneb_planner::analyzer::plan_expr_type(&resolved, &[]).as_ref(),
                Some(&data_type),
                "{resolved:?}"
            );
            let select = LogicalPlan::Projection {
                input: Box::new(LogicalPlan::OneRow),
                exprs: vec![resolved.clone()],
                schema: vec![col("v", data_type)],
            };
            let exec = ExecutionContext::new()
                .create_physical_plan(&select)
                .unwrap();
            let rows = collect_stream(exec.execute(0).await.unwrap())
                .await
                .unwrap();
            assert_eq!(rows[0].column(0).as_ref(), value.as_ref(), "{resolved:?}");
        }
    }

    #[tokio::test]
    async fn correlated_scalar_subquery_is_left_for_local_resolution() {
        let executor = MockDistributedExecutor {
            has_workers: true,
            batches: vec![],
            calls: AtomicUsize::new(0),
        };
        let correlated_subplan = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::OneRow),
            exprs: vec![PlanExpr::Column {
                index: 0,
                name: "outer_ref".to_string(),
                span: None,
            }],
            schema: vec![col("outer_ref", DataType::Int64)],
        };

        let resolved = resolve_expr_subqueries_distributed_inner(
            &ExecutionContext::new(),
            Some(&executor),
            scalar_subquery(correlated_subplan),
        )
        .await
        .unwrap();

        assert_eq!(executor.calls.load(Ordering::SeqCst), 0);
        assert!(matches!(resolved, PlanExpr::ScalarSubquery { .. }));
    }

    mod scanned_tables {
        use super::*;

        fn scan(table: &str) -> LogicalPlan {
            LogicalPlan::TableScan {
                table: TableReference::table(table),
                schema: vec![col("v", DataType::Int64)],
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: vec![],
            }
        }

        fn random() -> PlanExpr {
            PlanExpr::Function {
                order_by: None,
                name: "RANDOM".to_string(),
                args: vec![],
                distinct: false,
                span: None,
            }
        }

        fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }
        }

        fn names(plan: &LogicalPlan) -> Vec<&str> {
            super::scanned_tables(plan)
                .into_iter()
                .map(|(table, _)| table.table.as_str())
                .collect()
        }

        #[test]
        fn tells_a_past_version_from_the_current_one() {
            let mut old = scan("a");
            if let LogicalPlan::TableScan { properties, .. } = &mut old {
                properties.insert(
                    arneb_planner::TABLE_VERSION_PROPERTY.to_string(),
                    "1".to_string(),
                );
            }
            let plan = filter(scan("a"), scalar_subquery(old));
            let past: Vec<_> = super::scanned_tables(&plan)
                .into_iter()
                .map(|(table, past)| (table.table.as_str(), past))
                .collect();
            assert_eq!(past, [("a", false), ("a", true)]);
        }

        #[test]
        fn lists_the_plan_then_its_subqueries_at_every_depth() {
            let inner = filter(scan("c"), scalar_subquery(scan("d")));
            let plan = LogicalPlan::UnionAll {
                inputs: vec![
                    filter(scan("a"), scalar_subquery(inner)),
                    scan("b"),
                    scan("a"),
                ],
            };
            assert_eq!(names(&plan), ["a", "b", "a", "c", "d"]);
        }

        #[test]
        fn lists_what_a_delete_reads() {
            let delete = |keep: Option<LogicalPlan>| LogicalPlan::DeleteFrom {
                table: TableReference::table("a"),
                predicate: None,
                keep: keep.map(Box::new),
            };
            let inner = filter(scan("c"), scalar_subquery(scan("d")));
            let plan = delete(Some(filter(scan("a"), scalar_subquery(inner))));
            assert_eq!(names(&plan), ["a", "c", "d"]);
            // Without WHERE it drops the rows unread.
            assert!(names(&delete(None)).is_empty());
        }

        #[test]
        fn lists_a_subquery_once_for_all_its_copies() {
            let both = |first, second| LogicalPlan::UnionAll {
                inputs: vec![filter(scan("a"), first), filter(scan("b"), second)],
            };
            let plan = both(scalar_subquery(scan("c")), scalar_subquery(scan("c")));
            assert_eq!(names(&plan), ["a", "b", "c"]);
            let other = filter(scan("c"), scalar_subquery(scan("d")));
            let plan = both(scalar_subquery(scan("c")), scalar_subquery(other));
            assert_eq!(names(&plan), ["a", "b", "c", "c", "d"]);
            // A volatile one runs for each of its copies.
            let volatile = || filter(scan("c"), random());
            let plan = both(scalar_subquery(volatile()), scalar_subquery(volatile()));
            assert_eq!(names(&plan), ["a", "b", "c", "c"]);
        }
    }

    /// An uncorrelated scalar subquery that a statement references several
    /// times (a CTE read in each branch of a UNION ALL, as TPC-DS q14a does)
    /// runs once, and every reference gets its value.
    mod repeated_scalar_subquery {
        use super::*;
        use arneb_sql_parser::{Location, Span};
        use std::sync::Mutex;

        fn at(line: u64) -> Option<Span> {
            Some(Span::new(Location::new(line, 1), Location::new(line, 9)))
        }

        fn int(value: i64, span: Option<Span>) -> PlanExpr {
            PlanExpr::Literal {
                value: ScalarValue::Int64(value),
                span,
            }
        }

        /// `SELECT <expr> AS v`.
        fn select(expr: PlanExpr) -> LogicalPlan {
            LogicalPlan::Projection {
                input: Box::new(LogicalPlan::OneRow),
                exprs: vec![expr],
                schema: vec![col("v", DataType::Int64)],
            }
        }

        /// `(SELECT <value>)`, written at source line `line`.
        fn sub_at(value: i64, line: u64) -> PlanExpr {
            PlanExpr::ScalarSubquery {
                subplan: Box::new(select(int(value, at(line)))),
                span: at(line),
            }
        }

        fn sub(value: i64) -> PlanExpr {
            scalar_subquery(select(int(value, None)))
        }

        fn random_sub() -> PlanExpr {
            scalar_subquery(select(PlanExpr::Function {
                order_by: None,
                name: "RANDOM".to_string(),
                args: vec![],
                distinct: false,
                span: None,
            }))
        }

        fn binary(left: PlanExpr, op: ast::BinaryOp, right: PlanExpr) -> PlanExpr {
            PlanExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                span: None,
            }
        }

        /// `SELECT 1 AS v WHERE <predicate>`.
        fn filtered(predicate: PlanExpr) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(one_col_plan()),
                predicate,
            }
        }

        fn v() -> PlanExpr {
            PlanExpr::Column {
                index: 0,
                name: "v".to_string(),
                span: None,
            }
        }

        /// Two branches of a UNION ALL, each filtered on `v < <rhs>`.
        fn union_of(first: PlanExpr, second: PlanExpr) -> LogicalPlan {
            LogicalPlan::UnionAll {
                inputs: vec![
                    filtered(binary(v(), ast::BinaryOp::Lt, first)),
                    filtered(binary(v(), ast::BinaryOp::Lt, second)),
                ],
            }
        }

        /// The right-hand side of each branch's `v < <rhs>` filter.
        fn branch_values(plan: &LogicalPlan) -> Vec<PlanExpr> {
            let LogicalPlan::UnionAll { inputs } = plan else {
                panic!("expected a UNION ALL, got {plan:?}");
            };
            inputs
                .iter()
                .map(|input| {
                    let LogicalPlan::Filter {
                        predicate: PlanExpr::BinaryOp { right, .. },
                        ..
                    } = input
                    else {
                        panic!("expected a filter, got {input:?}");
                    };
                    (**right).clone()
                })
                .collect()
        }

        /// What a subquery's run returns.
        enum Answer {
            /// The literal the subquery selects; a `RANDOM()` call answers
            /// with the number of runs so far.
            Selected,
            /// No row.
            Empty,
            Fail,
        }

        /// Records every plan it is asked to run.
        struct Recording {
            answer: Answer,
            runs: Mutex<Vec<LogicalPlan>>,
        }

        impl Recording {
            fn new(answer: Answer) -> Self {
                Self {
                    answer,
                    runs: Mutex::new(Vec::new()),
                }
            }

            fn runs(&self) -> usize {
                self.runs.lock().unwrap().len()
            }
        }

        #[async_trait]
        impl DistributedExecutor for Recording {
            async fn execute(
                &self,
                plan: LogicalPlan,
                _exec_ctx: &ExecutionContext,
            ) -> Result<Vec<RecordBatch>, ArnebError> {
                let run = {
                    let mut runs = self.runs.lock().unwrap();
                    runs.push(plan.clone());
                    runs.len() as i64
                };
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "v",
                    arrow::datatypes::DataType::Int64,
                    true,
                )]));
                let value = match self.answer {
                    Answer::Fail => {
                        return Err(ArnebError::Execution(ExecutionError::InvalidOperation(
                            "the subquery failed".to_string(),
                        )))
                    }
                    Answer::Empty => return Ok(vec![RecordBatch::new_empty(schema)]),
                    Answer::Selected => match &plan {
                        LogicalPlan::Projection { exprs, .. } => match &exprs[0] {
                            PlanExpr::Literal {
                                value: ScalarValue::Int64(value),
                                ..
                            } => *value,
                            PlanExpr::Function { .. } => run,
                            other => panic!("unexpected select item {other:?}"),
                        },
                        // `SELECT <value> WHERE ...`: answer with the literal.
                        LogicalPlan::Filter { input, .. } => match input.as_ref() {
                            LogicalPlan::Projection { exprs, .. } => match &exprs[0] {
                                PlanExpr::Literal {
                                    value: ScalarValue::Int64(value),
                                    ..
                                } => *value,
                                other => panic!("unexpected select item {other:?}"),
                            },
                            other => panic!("unexpected filter input {other:?}"),
                        },
                        other => panic!("unexpected subquery plan {other:?}"),
                    },
                };
                Ok(vec![RecordBatch::try_new(
                    schema,
                    vec![Arc::new(Int64Array::from(vec![value]))],
                )
                .unwrap()])
            }

            fn has_workers(&self) -> bool {
                true
            }
        }

        async fn resolve(
            executor: &Recording,
            plan: LogicalPlan,
        ) -> Result<LogicalPlan, ArnebError> {
            resolve_plan_subqueries(&ExecutionContext::new(), Some(executor), plan).await
        }

        #[tokio::test]
        async fn the_same_subquery_in_two_branches_runs_once() {
            let executor = Recording::new(Answer::Selected);
            let resolved = resolve(&executor, union_of(sub(7), sub(7))).await.unwrap();
            assert_eq!(executor.runs(), 1);
            assert_eq!(branch_values(&resolved), [int(7, None), int(7, None)]);
        }

        #[tokio::test]
        async fn references_written_at_different_places_run_once() {
            let executor = Recording::new(Answer::Selected);
            let resolved = resolve(&executor, union_of(sub_at(7, 106), sub_at(7, 132)))
                .await
                .unwrap();
            assert_eq!(executor.runs(), 1);
            assert_eq!(branch_values(&resolved), [int(7, None), int(7, None)]);
        }

        #[tokio::test]
        async fn two_references_in_one_expression_run_once() {
            let executor = Recording::new(Answer::Selected);
            let sum = binary(sub(7), ast::BinaryOp::Plus, sub(7));
            let resolved = resolve(&executor, filtered(binary(v(), ast::BinaryOp::Lt, sum)))
                .await
                .unwrap();
            assert_eq!(executor.runs(), 1);
            let LogicalPlan::Filter {
                predicate: PlanExpr::BinaryOp { right, .. },
                ..
            } = resolved
            else {
                panic!("expected a filter");
            };
            assert_eq!(
                *right,
                binary(int(7, None), ast::BinaryOp::Plus, int(7, None))
            );
        }

        #[tokio::test]
        async fn a_repeated_subquery_without_a_row_is_null_everywhere() {
            let executor = Recording::new(Answer::Empty);
            let resolved = resolve(&executor, union_of(sub(7), sub(7))).await.unwrap();
            assert_eq!(executor.runs(), 1);
            let values = branch_values(&resolved);
            assert_eq!(values.len(), 2);
            for value in &values {
                assert_null_of(value, &DataType::Int64);
            }
        }

        #[tokio::test]
        async fn a_repeated_subquery_runs_the_subquery_inside_it_once() {
            let executor = Recording::new(Answer::Selected);
            // (SELECT 7 WHERE 1 < (SELECT 3)), referenced in both branches.
            let outer = || {
                scalar_subquery(LogicalPlan::Filter {
                    input: Box::new(select(int(7, None))),
                    predicate: binary(int(1, None), ast::BinaryOp::Lt, sub(3)),
                })
            };
            let resolved = resolve(&executor, union_of(outer(), outer()))
                .await
                .unwrap();
            assert_eq!(executor.runs(), 2, "the inner subquery, then the outer one");
            assert_eq!(branch_values(&resolved), [int(7, None), int(7, None)]);
        }

        #[tokio::test]
        async fn different_subqueries_each_run_and_keep_their_own_value() {
            let executor = Recording::new(Answer::Selected);
            let resolved = resolve(&executor, union_of(sub(7), sub(8))).await.unwrap();
            assert_eq!(executor.runs(), 2);
            assert_eq!(branch_values(&resolved), [int(7, None), int(8, None)]);
        }

        #[tokio::test]
        async fn a_subquery_that_calls_random_runs_for_every_reference() {
            let executor = Recording::new(Answer::Selected);
            let resolved = resolve(&executor, union_of(random_sub(), random_sub()))
                .await
                .unwrap();
            assert_eq!(executor.runs(), 2);
            assert_eq!(branch_values(&resolved), [int(1, None), int(2, None)]);
        }

        #[tokio::test]
        async fn a_failing_repeated_subquery_fails_the_statement_on_its_first_run() {
            let executor = Recording::new(Answer::Fail);
            let err = resolve(&executor, union_of(sub(7), sub(7)))
                .await
                .expect_err("the subquery fails");
            assert!(err.to_string().contains("the subquery failed"), "{err}");
            assert_eq!(executor.runs(), 1);
        }
    }
}
