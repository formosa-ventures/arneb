use std::fmt::Debug;
use std::sync::Arc;

use arneb_catalog::{CatalogManager, TablePrivilege};
use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::collect_stream;
use arneb_common::types::{char_padded_value, ColumnInfo, DataType, ScalarValue};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::{ExecutionContext, ExecutionPlan};
use arneb_planner::{
    JoinCondition, LogicalOptimizer, LogicalPlan, PlanExpr, QueryPlanner, SrfKind,
};
use arrow::array::AsArray;
use arrow::array::{
    Array, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_recursion::async_recursion;
use async_trait::async_trait;
use futures::stream;
use futures::Sink;
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DescribePortalResponse, DescribeResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response,
};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::{ClientInfo, ClientPortalStore, NoopHandler, PgWireServerHandlers, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;

use crate::auth::{AuthMethod, AuthStartupHandler};
use crate::encoding::{
    column_info_to_field_info, encode_record_batches, with_described_types, with_result_formats,
};
use crate::session::{handle_search_path, SearchPath};
use pgwire::api::portal::Format;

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
        }
        Ok(())
    }

    /// Check if workers are available for distributed execution.
    fn has_workers(&self) -> bool;
}
use crate::error::{arneb_error_to_pg_error, arneb_error_to_pg_error_with_source};
use arneb_common::diagnostic::SourceFile;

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

fn arrow_type_to_pg(dt: &arrow::datatypes::DataType) -> Type {
    use arrow::datatypes::DataType as ADT;
    match dt {
        ADT::Boolean => Type::BOOL,
        ADT::Int64 => Type::INT8,
        ADT::Int32 => Type::INT4,
        ADT::Float64 => Type::FLOAT8,
        ADT::Utf8 => Type::VARCHAR,
        ADT::List(field) | ADT::LargeList(field) => {
            // An element type Arneb cannot name falls back to text[].
            match arneb_common::types::DataType::try_from(field.data_type().clone()) {
                Ok(element) => crate::encoding::array_pg_type(&element),
                Err(_) => Type::TEXT_ARRAY,
            }
        }
        _ => Type::TEXT,
    }
}

/// Factory that creates per-connection handlers with shared state.
pub struct HandlerFactory {
    pub catalog_manager: Arc<CatalogManager>,
    pub connector_registry: Arc<ConnectorRegistry>,
    pub distributed_executor: Option<Arc<dyn DistributedExecutor>>,
    pub memory_pool: Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    /// Per-query memory limit on this node (`query_max_memory_per_node`);
    /// each statement runs under its own `QueryMemoryPool` over
    /// `memory_pool`. `None`: limited only by the node pool.
    pub query_memory_limit: Option<usize>,
    /// Admission control shared with the Trino listener; `None` admits
    /// every statement at once.
    pub admission: Option<arneb_scheduler::AdmissionController>,
    /// Server default `statement_timeout` for sessions that set none.
    pub statement_timeout: Option<std::time::Duration>,
    /// Client authentication mode enforced during connection startup. Covers
    /// both the Simple and Extended Query paths, which share one startup
    /// handler.
    pub auth: AuthMethod,
    /// Reject StartupMessages on connections that did not negotiate TLS
    /// (`[tls] pgwire = "required"`).
    pub tls_required: bool,
    /// Records each statement (Web UI, `system.runtime.queries`, `/metrics`).
    pub query_tracker: Arc<arneb_scheduler::QueryTracker>,
    /// Access rules checked for the connection's user; empty allows all
    /// (file-based-access-control). Live: each statement checks against the
    /// rules current when it is planned (runtime-config D3).
    pub access_rules: arneb_catalog::RulesHandle,
    /// Backend keys of this server's connections, for pgwire CancelRequest.
    pub backend_keys: Arc<crate::cancel::BackendKeys>,
}

impl PgWireServerHandlers for HandlerFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(ConnectionHandler {
            distributed_executor: self.distributed_executor.clone(),
            catalog_manager: Arc::clone(&self.catalog_manager),
            connector_registry: Arc::clone(&self.connector_registry),
            memory_pool: Arc::clone(&self.memory_pool),
            query_memory_limit: self.query_memory_limit,
            admission: self.admission.clone(),
            statement_timeout: self.statement_timeout,
            query_tracker: self.query_tracker.clone(),
            access_rules: self.access_rules.clone(),
        })
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::new(ConnectionHandler {
            distributed_executor: self.distributed_executor.clone(),
            catalog_manager: Arc::clone(&self.catalog_manager),
            connector_registry: Arc::clone(&self.connector_registry),
            memory_pool: Arc::clone(&self.memory_pool),
            query_memory_limit: self.query_memory_limit,
            admission: self.admission.clone(),
            statement_timeout: self.statement_timeout,
            query_tracker: self.query_tracker.clone(),
            access_rules: self.access_rules.clone(),
        })
    }

    fn startup_handler(&self) -> Arc<impl pgwire::api::auth::StartupHandler> {
        // pgwire calls this once per connection, so the SCRAM exchange state
        // inside the handler is never shared between clients.
        Arc::new(AuthStartupHandler::new(
            self.auth.clone(),
            self.tls_required,
            Arc::clone(&self.backend_keys),
        ))
    }

    fn cancel_handler(&self) -> Arc<impl pgwire::api::cancel::CancelHandler> {
        Arc::new(self.backend_keys.cancel_handler())
    }

    fn copy_handler(&self) -> Arc<impl pgwire::api::copy::CopyHandler> {
        Arc::new(NoopHandler)
    }
}

/// One pgwire statement's entry in the query tracker: `Queued` at receipt,
/// `Running` once admitted, then finished or failed. Dropped before either
/// (the client went away mid-statement) it is recorded as cancelled.
///
/// A kill through the tracker (manage-api D7) goes through the statement's
/// [`arneb_scheduler::KillSwitch`], registered at receipt, before any work:
/// it stops the work if it has not completed, and is otherwise not applied,
/// so a statement whose work completed (a committed write included) always
/// reports its real result.
struct TrackedStatement(Option<Tracked>, arneb_scheduler::KillSwitch);

type Tracked = (
    Arc<arneb_scheduler::QueryTracker>,
    arneb_common::identifiers::QueryId,
);

impl TrackedStatement {
    fn start(
        tracker: &Arc<arneb_scheduler::QueryTracker>,
        sql: &str,
        user: Option<String>,
    ) -> Self {
        let id = tracker.create_query_from(sql.to_string(), "pgwire", user);
        let switch = arneb_scheduler::KillSwitch::new();
        // Nothing else to stop: the guard drops the work on the kill.
        tracker.set_canceller(&id, switch.canceller(|_by| {}));
        Self(Some((Arc::clone(tracker), id)), switch)
    }

    /// Run the statement's work under its kill switch: `None` when a kill
    /// stopped it before it completed.
    async fn guard<F: std::future::Future>(&self, work: F) -> Option<F::Output> {
        self.1.guard(work).await
    }

    fn running(&self) {
        if let Some((t, id)) = &self.0 {
            let _ = t.advance_to(id, arneb_scheduler::QueryState::Running);
        }
    }

    /// Records `rows` and marks the query finished.
    fn finish(&mut self, rows: u64) {
        if let Some((t, id)) = self.0.take() {
            let _ = t.finish_query(&id, rows);
        }
    }

    fn fail(&mut self, error: String) {
        if let Some((t, id)) = self.0.take() {
            let _ = t.fail_query(&id, error);
        }
    }

    /// Killed through the tracker: record it as cancelled (a no-op when the
    /// kill already did).
    fn cancel(&mut self) {
        if let Some((t, id)) = self.0.take() {
            let _ = t.cancel_query(&id);
        }
    }
}

impl Drop for TrackedStatement {
    fn drop(&mut self) {
        if let Some((t, id)) = self.0.take() {
            let _ = t.cancel_query(&id);
        }
    }
}

/// SQLSTATE `57014`, as PostgreSQL answers a cancelled statement.
fn user_cancelled() -> PgWireError {
    PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".to_owned(),
        "57014".to_owned(),
        "canceling statement due to user request".to_owned(),
    )))
}

/// Per-connection handler that processes queries through the full pipeline.
pub struct ConnectionHandler {
    pub catalog_manager: Arc<CatalogManager>,
    pub connector_registry: Arc<ConnectorRegistry>,
    pub distributed_executor: Option<Arc<dyn DistributedExecutor>>,
    /// Memory pool installed by [`crate::ProtocolServer::with_memory_pool`].
    /// Threaded into every `ExecutionContext` created by this handler so
    /// spillable operators (SemiJoinExec build) honour the configured
    /// per-task budget instead of growing unbounded.
    pub memory_pool: Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    /// Per-query memory limit; see [`HandlerFactory::query_memory_limit`].
    pub query_memory_limit: Option<usize>,
    /// Admission control; see [`HandlerFactory::admission`].
    pub admission: Option<arneb_scheduler::AdmissionController>,
    /// Server default timeout; see [`HandlerFactory::statement_timeout`].
    pub statement_timeout: Option<std::time::Duration>,
    /// See [`HandlerFactory::query_tracker`].
    pub query_tracker: Arc<arneb_scheduler::QueryTracker>,
    /// See [`HandlerFactory::access_rules`].
    pub access_rules: arneb_catalog::RulesHandle,
}

impl ConnectionHandler {
    /// The connection's effective `statement_timeout`.
    fn effective_timeout<C: ClientInfo>(&self, client: &C) -> Option<std::time::Duration> {
        client
            .session_extensions()
            .get::<crate::timeout::SessionTimeout>()
            .map_or(self.statement_timeout, |t| {
                t.effective(self.statement_timeout)
            })
    }

    /// Handle `SET` / `SHOW` / `RESET statement_timeout`, and reset it on
    /// `RESET ALL` (which then falls through to `search_path`). An invalid
    /// value is `ERROR 22023`.
    fn timeout_command<C: ClientInfo>(
        &self,
        client: &C,
        sql: &str,
        format: &Format,
    ) -> Option<PgWireResult<Response>> {
        use crate::timeout::{Command, SessionTimeout};
        if crate::timeout::is_reset_all(sql) {
            client
                .session_extensions()
                .insert(SessionTimeout::default());
            return None;
        }
        let command = match crate::timeout::parse(sql)? {
            Ok(c) => c,
            Err(msg) => {
                return Some(Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new("ERROR".to_owned(), "22023".to_owned(), msg),
                ))))
            }
        };
        let response = match command.tag() {
            None => crate::timeout::show_result(self.effective_timeout(client)),
            Some(tag) => {
                let explicit = match command {
                    Command::Set(value) => Some(value),
                    _ => None,
                };
                client
                    .session_extensions()
                    .insert(SessionTimeout { explicit });
                Ok(crate::metadata::MetadataResponse::Command(tag.to_owned()))
            }
        };
        Some(
            response
                .map_err(|e| {
                    arneb_error_to_pg_error(&ArnebError::Execution(
                        ExecutionError::InvalidOperation(e),
                    ))
                })
                .and_then(|resp| metadata_to_response(resp, format)),
        )
    }

    /// Run `work` (admission wait plus execution) under the connection's
    /// `statement_timeout`, timed from statement receipt. On expiry the
    /// work future is dropped, which cancels the query on its workers, and
    /// the client gets `ERROR 57014`. (A pgwire CancelRequest drops it the
    /// same way, one level up, in pgwire; see `crate::cancel`.)
    async fn with_timeout<C: ClientInfo, T>(
        &self,
        client: &C,
        work: impl std::future::Future<Output = PgWireResult<T>>,
    ) -> PgWireResult<T> {
        match self.effective_timeout(client) {
            None => work.await,
            Some(limit) => match tokio::time::timeout(limit, work).await {
                Ok(result) => result,
                Err(_) => Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new(
                        "ERROR".to_owned(),
                        "57014".to_owned(),
                        "canceling statement due to statement timeout".to_owned(),
                    ),
                ))),
            },
        }
    }

    /// Wait for an admission slot when `sql` executes a plan. The permit is
    /// held until the statement's results are produced; a full queue is
    /// `ERROR 53000`.
    async fn admit(&self, sql: &str) -> PgWireResult<Option<arneb_scheduler::AdmissionPermit>> {
        let Some(controller) = &self.admission else {
            return Ok(None);
        };
        if !needs_admission(sql) {
            return Ok(None);
        }
        match controller.admit_with(|| admission_label(sql)) {
            Ok(pending) => Ok(Some(pending.wait().await)),
            Err(e) => Err(PgWireError::UserError(Box::new(
                pgwire::error::ErrorInfo::new(
                    "ERROR".to_owned(),
                    "53000".to_owned(),
                    e.to_string(),
                ),
            ))),
        }
    }

    /// Admit and execute one statement under the session's timeout,
    /// recording it in the query tracker. `system.runtime.queries` reads
    /// run over a snapshot of the tracker instead of the real catalogs.
    async fn run_statement<C: ClientInfo>(
        &self,
        client: &C,
        sql: &str,
        catalog_manager: &Arc<CatalogManager>,
    ) -> PgWireResult<
        Result<
            (
                Arc<dyn ExecutionPlan>,
                Vec<arrow::record_batch::RecordBatch>,
            ),
            ArnebError,
        >,
    > {
        let user = client.metadata().get(pgwire::api::METADATA_USER).cloned();
        let mut tracked = TrackedStatement::start(&self.query_tracker, sql, user);
        let work = self.with_timeout(client, async {
            let _admission = self.admit(sql).await?;
            tracked.running();
            // Snapshot after admission, so the reading statement shows
            // itself as RUNNING.
            let runtime = crate::runtime_queries::references_runtime_queries(sql).then(|| {
                crate::runtime_queries::runtime_catalog(&self.query_tracker, catalog_manager)
            });
            let (cm, registry, executor) = match &runtime {
                Some((cm, registry)) => (cm, registry, None),
                None => (
                    catalog_manager.as_ref(),
                    self.connector_registry.as_ref(),
                    self.distributed_executor.as_deref(),
                ),
            };
            Ok(execute_query_with_limit(
                sql,
                cm,
                registry,
                executor,
                &self.memory_pool,
                self.query_memory_limit,
            )
            .await)
        });
        let Some(result) = tracked.guard(work).await else {
            tracked.cancel();
            return Err(user_cancelled());
        };
        // The work completed: a kill from here on is not applied, so the
        // statement reports this result, rows or committed write alike.
        match &result {
            Ok(Ok((_, batches))) => {
                tracked.finish(batches.iter().map(|b| b.num_rows() as u64).sum());
            }
            Ok(Err(e)) => tracked.fail(e.to_string()),
            // Admission refusal or statement timeout.
            Err(e) => tracked.fail(e.to_string()),
        }
        result
    }

    /// The catalog manager resolving unqualified names for this connection:
    /// a session view when `SET search_path` chose a non-default schema,
    /// checked against the access rules for the connection's user. Fails
    /// when the rules do not let the user run statements.
    fn session_catalog<C: ClientInfo>(&self, client: &C) -> PgWireResult<Arc<CatalogManager>> {
        let base = client.session_extensions().get::<SearchPath>().map_or_else(
            || Arc::clone(&self.catalog_manager),
            |p| Arc::clone(&p.catalog_manager),
        );
        let user = client
            .metadata()
            .get(pgwire::api::METADATA_USER)
            .cloned()
            .unwrap_or_default();
        // The connection's user, for `current_user` and `has_*_privilege`.
        let base = base.with_session_user(user.as_str());
        // One snapshot per statement: planning and the privilege checks
        // all see the rules current when the statement started.
        let Some(rules) = self.access_rules.current() else {
            return Ok(Arc::new(base));
        };
        let view = base.with_access(user, rules);
        view.check_execute()
            .map_err(|e| arneb_error_to_pg_error(&e.into()))?;
        Ok(Arc::new(view))
    }

    /// Answer a metadata statement: a `pg_catalog` or `information_schema`
    /// read runs in the engine over the session's catalog tables
    /// (pg-catalog-tables), falling back to the fixed result when the engine
    /// cannot run it; everything else goes to the fixed handlers.
    async fn metadata(
        &self,
        sql: &str,
        catalog_manager: &CatalogManager,
    ) -> Option<crate::metadata::MetadataResult> {
        if crate::pg_catalog::references_catalog_tables(sql) {
            let error = match crate::pg_catalog::run(sql, catalog_manager, &self.memory_pool).await
            {
                Ok(response) => return Some(Ok(response)),
                Err(error) => error,
            };
            let mut fixed = None;
            if crate::pg_catalog::references_pg_catalog(sql) {
                fixed = crate::metadata::fixed_pg_catalog(sql, catalog_manager).await;
            }
            if fixed.is_none() && crate::pg_catalog::references_information_schema(sql) {
                fixed = crate::metadata::try_handle_metadata(sql, catalog_manager).await;
            }
            let Some(fixed) = fixed else {
                return Some(Err(error.to_string()));
            };
            arneb_common::metrics::pg_catalog_fallback();
            tracing::warn!(
                target: "arneb::protocol",
                %error,
                sql,
                "pg_catalog statement answered with the fixed result"
            );
            return Some(fixed);
        }
        crate::metadata::try_handle_metadata(sql, catalog_manager).await
    }

    /// Handle `SET`/`SHOW`/`RESET search_path` (updating the connection's
    /// state), then fall back to metadata interception.
    async fn intercept<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
        catalog_manager: &CatalogManager,
    ) -> Option<crate::metadata::MetadataResult> {
        let current = client.session_extensions().get::<SearchPath>();
        if let Some((result, new_path)) = handle_search_path(
            sql,
            &self.catalog_manager,
            catalog_manager,
            current.as_deref(),
        )
        .await
        {
            if let Some(path) = new_path {
                client.session_extensions().insert(path);
            }
            return Some(result);
        }
        self.metadata(sql, catalog_manager).await
    }

    /// The parameter and result types Describe Statement reports for `sql`
    /// (placeholders unbound).
    async fn describe_statement<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
    ) -> PgWireResult<DescribeStatementResponse> {
        if sql.trim().is_empty() {
            return Ok(DescribeStatementResponse::no_data());
        }
        let catalog_manager = self.session_catalog(client)?;
        let param_count = count_placeholders(sql);
        let describe = |fields, param_type_map: std::collections::HashMap<_, _>| {
            let param_types: Vec<Type> = (1..=param_count)
                .map(|i| {
                    param_type_map
                        .get(&i)
                        .map(arneb_type_to_pg_param_type)
                        .unwrap_or(Type::TEXT)
                })
                .collect();
            DescribeStatementResponse::new(param_types, fields)
        };

        // A pg_catalog or information_schema statement is planned over its
        // catalog tables, so its parameters get types (pg-catalog-tables).
        if crate::pg_catalog::references_catalog_tables(sql) {
            let (pg_catalog, _) = crate::pg_catalog::catalog_for(sql, &catalog_manager).await;
            if let Ok((fields, param_type_map)) = plan_for_describe(sql, &pg_catalog).await {
                return Ok(describe(fields, param_type_map));
            }
        }

        // Intercept metadata queries for Describe too
        if let Some(Ok(crate::metadata::MetadataResponse::Query(fields, _))) = self
            .describe_intercept(client, sql.trim(), &catalog_manager)
            .await
        {
            let field_info: Vec<FieldInfo> = fields
                .iter()
                .map(|f| {
                    let pg_type = arrow_type_to_pg(f.data_type());
                    FieldInfo::new(f.name().clone(), None, None, pg_type, FieldFormat::Text)
                })
                .collect();
            return Ok(DescribeStatementResponse::new(vec![], field_info));
        }
        if let Some(Ok(crate::metadata::MetadataResponse::Command(_))) = self
            .describe_intercept(client, sql.trim(), &catalog_manager)
            .await
        {
            return Ok(DescribeStatementResponse::no_data());
        }

        // Count parameter placeholders. The analyzer infers types
        // during planning and returns them in `ctx.param_types` —
        // we translate them to PG OIDs here. Any indices the
        // analyzer didn't see (e.g., because planning failed)
        // fall back to `Type::TEXT` to preserve the legacy behavior
        // for clients that don't care about precise types.
        let (fields, param_type_map) = plan_for_describe(sql, &catalog_manager)
            .await
            .unwrap_or_else(|_| (Vec::new(), std::collections::HashMap::new()));
        Ok(describe(fields, param_type_map))
    }

    /// `fields` (the executed or bound-portal columns) with the binary ones
    /// typed as Describe Statement reported them, for a statement with
    /// placeholders: see [`with_described_types`].
    async fn binary_as_described<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
        fields: Vec<FieldInfo>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        if count_placeholders(sql) == 0 || fields.iter().all(|f| f.format() != FieldFormat::Binary)
        {
            return Ok(fields);
        }
        let described = self.describe_statement(client, sql).await?;
        Ok(with_described_types(fields, &described.fields))
    }

    /// Like [`Self::intercept`] but without updating the connection's state,
    /// for Describe: it must report the same columns Execute will return.
    async fn describe_intercept<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
        catalog_manager: &CatalogManager,
    ) -> Option<crate::metadata::MetadataResult> {
        match crate::timeout::parse(sql) {
            Some(Ok(command)) => {
                return Some(match command.tag() {
                    Some(tag) => Ok(crate::metadata::MetadataResponse::Command(tag.to_owned())),
                    None => crate::timeout::show_result(self.effective_timeout(client)),
                });
            }
            // Execute reports the invalid value; Describe answers `SET`.
            Some(Err(_)) => {
                return Some(Ok(crate::metadata::MetadataResponse::Command(
                    "SET".to_owned(),
                )))
            }
            None => {}
        }
        let current = client.session_extensions().get::<SearchPath>();
        if let Some((result, _)) = handle_search_path(
            sql,
            &self.catalog_manager,
            catalog_manager,
            current.as_deref(),
        )
        .await
        {
            return Some(result);
        }
        self.metadata(sql, catalog_manager).await
    }
}

#[async_trait]
impl SimpleQueryHandler for ConnectionHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        tracing::debug!(query = trimmed, "processing simple query");
        if let Some(response) = self.timeout_command(client, trimmed, &Format::UnifiedText) {
            return response.map(|r| vec![r]);
        }

        // Intercept session commands and metadata queries (pg_catalog,
        // information_schema, version()).
        let catalog_manager = self.session_catalog(client)?;
        if let Some(meta_result) = self.intercept(client, trimmed, &catalog_manager).await {
            return match meta_result {
                Ok(resp) => metadata_to_response(resp, &Format::UnifiedText).map(|r| vec![r]),
                Err(e) => Err(arneb_error_to_pg_error(&ArnebError::Execution(
                    arneb_common::error::ExecutionError::InvalidOperation(e),
                ))),
            };
        }

        // Capture the submitted SQL as a `SourceFile` so diagnostic
        // rendering can point at the exact token that failed. pgwire
        // error responses carry the rendered text in the message body;
        // SQLSTATE codes are unaffected.
        let source = SourceFile::new("<query>", trimmed);

        let result = self
            .run_statement(client, trimmed, &catalog_manager)
            .await?;

        match result {
            Ok((plan, batches)) => {
                let columns = plan.schema();
                let field_info = column_info_to_field_info(&columns);
                let schema = Arc::new(field_info);

                let (rows, _row_count) = encode_record_batches(&schema, &batches)?;

                let data_row_stream = stream::iter(rows);
                let response = Response::Query(QueryResponse::new(schema, data_row_stream));

                Ok(vec![response])
            }
            Err(err) => Err(arneb_error_to_pg_error_with_source(&err, Some(&source))),
        }
    }
}

// ---------------------------------------------------------------------------
// Extended Query protocol (Parse → Bind → Describe → Execute → Sync)
// ---------------------------------------------------------------------------

/// Substitute `$1`, `$2`, ... placeholders with parameter values, each
/// already a SQL literal (see [`extract_params`]).
///
/// One pass over the placeholders the SQL tokenizer finds, so a `$N` inside
/// a string literal, a quoted identifier or a comment stays as written, and
/// a parameter value is never scanned again (a value containing `$1` cannot
/// pull another parameter into the statement). A `$N` with no matching
/// parameter is left for the parser to reject. SQL that does not tokenize is
/// returned unchanged so the parser reports the syntax error.
fn bind_parameters(sql: &str, params: &[String]) -> String {
    let Ok(placeholders) = arneb_sql_parser::dollar_placeholders(sql) else {
        return sql.to_string();
    };
    let mut bound = String::with_capacity(sql.len());
    let mut copied = 0;
    for placeholder in placeholders {
        let Some(literal) = placeholder
            .number
            .checked_sub(1)
            .and_then(|i| params.get(i))
        else {
            continue;
        };
        bound.push_str(&sql[copied..placeholder.range.start]);
        bound.push_str(literal);
        copied = placeholder.range.end;
    }
    bound.push_str(&sql[copied..]);
    bound
}

/// A portal's parameters as SQL literals. A parameter is decoded by the type
/// the client declared and the format it chose: psycopg 3 sends integers,
/// floats and booleans in binary, JDBC and tokio-postgres mostly in text.
///
/// A parameter the client did not declare takes its type from `inferred`
/// (see [`infer_binary_param_types`]), keyed by 1-based index.
fn extract_params(
    portal: &Portal<String>,
    inferred: &std::collections::HashMap<usize, Type>,
) -> PgWireResult<Vec<String>> {
    (0..portal.parameter_len())
        .map(|i| {
            let declared = portal
                .statement
                .parameter_types
                .get(i)
                .cloned()
                .flatten()
                .or_else(|| inferred.get(&(i + 1)).cloned())
                .unwrap_or(Type::UNKNOWN);
            Ok(param_literal(portal, i, &declared)?.unwrap_or_else(|| "NULL".to_string()))
        })
        .collect()
}

/// The types the analyzer infers for the parameters of `portal` that arrive
/// in binary without a declared type. tokio-postgres declares nothing in
/// Parse and encodes each parameter as the type Describe reported, so those
/// types have to be recomputed here. Empty when no parameter needs it.
async fn infer_binary_param_types(
    portal: &Portal<String>,
    catalog_manager: &CatalogManager,
) -> std::collections::HashMap<usize, Type> {
    // 1-based indexes of the binary, non-NULL parameters with no declared type.
    // Only these take an inferred type; every other parameter keeps the
    // decoding it had before.
    let undeclared_binary: Vec<usize> = (0..portal.parameter_len())
        .filter(|&i| {
            portal.parameter_format.is_binary(i)
                && matches!(portal.parameters.get(i), Some(Some(_)))
                && portal
                    .statement
                    .parameter_types
                    .get(i)
                    .cloned()
                    .flatten()
                    .is_none_or(|t| t == Type::UNKNOWN)
        })
        .map(|i| i + 1)
        .collect();
    if undeclared_binary.is_empty() {
        return std::collections::HashMap::new();
    }
    // Boxed: the planner future is large, and an unboxed one would sit in
    // the stack frame of every Bind/Execute that awaits this function.
    // A pg_catalog or information_schema statement is planned over its
    // catalog tables, exactly as Describe does, so its parameters infer the
    // same types.
    let sql = &portal.statement.statement;
    let planned = if crate::pg_catalog::references_catalog_tables(sql) {
        let (pg_catalog, _) = crate::pg_catalog::catalog_for(sql, catalog_manager).await;
        Box::pin(plan_for_describe(sql, &pg_catalog)).await
    } else {
        Box::pin(plan_for_describe(sql, catalog_manager)).await
    };
    match planned {
        Ok((_, types)) => types
            .iter()
            .filter(|(index, _)| undeclared_binary.contains(index))
            .map(|(index, t)| (*index, arneb_type_to_pg_param_type(t)))
            .collect(),
        Err(error) => {
            tracing::debug!(
                target: "arneb::protocol",
                %error,
                "could not infer binary parameter types; decoding them as undeclared"
            );
            std::collections::HashMap::new()
        }
    }
}

/// One parameter as a SQL literal, `None` for NULL. A binary value of a type
/// Arneb does not decode is an error, never a silent NULL.
fn param_literal(
    portal: &Portal<String>,
    i: usize,
    declared: &Type,
) -> PgWireResult<Option<String>> {
    macro_rules! get {
        ($t:ty, $ty:expr) => {
            portal.parameter::<$t>(i, $ty)?
        };
    }
    let quoted = |v: String| format!("'{}'", v.replace('\'', "''"));
    if let Some(element) = array_param_element(declared) {
        return array_param_literal(portal, i, &element);
    }
    if portal.parameter_format.is_binary(i) {
        return Ok(match *declared {
            Type::INT2 => get!(i16, declared).map(|v| signed_literal(v.to_string())),
            Type::INT4 => get!(i32, declared).map(|v| signed_literal(v.to_string())),
            Type::INT8 => get!(i64, declared).map(|v| signed_literal(v.to_string())),
            Type::FLOAT4 => get!(f32, declared).map(|v| float_literal(v as f64)),
            Type::FLOAT8 => get!(f64, declared).map(float_literal),
            Type::BOOL => get!(bool, declared).map(bool_literal),
            Type::DATE => get!(chrono::NaiveDate, declared).map(|d| format!("DATE '{d}'")),
            Type::TIMESTAMP => get!(chrono::NaiveDateTime, declared).map(timestamp_literal),
            Type::TIMESTAMPTZ => get!(chrono::DateTime<chrono::FixedOffset>, declared)
                .map(|t| timestamp_literal(t.naive_utc())),
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
                get!(String, &Type::TEXT).map(quoted)
            }
            ref other => {
                return Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new(
                        "ERROR".to_owned(),
                        "0A000".to_owned(),
                        format!(
                            "parameter ${} has binary type {}, which is not supported; \
                             send it in text format",
                            i + 1,
                            other.name()
                        ),
                    ),
                )))
            }
        });
    }
    let Some(value) = get!(String, &Type::TEXT) else {
        return Ok(None);
    };
    Ok(Some(match *declared {
        Type::BOOL => match value.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => bool_literal(true),
            "f" | "false" | "n" | "no" | "off" | "0" => bool_literal(false),
            _ => quoted(value),
        },
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => quoted(value),
        // A declared float may be NaN or ±Infinity, which have no literal.
        Type::FLOAT4 | Type::FLOAT8 => match value.parse::<f64>() {
            Ok(v) if !v.is_finite() => float_literal(v),
            _ => numeric_literal(&value).unwrap_or_else(|| quoted(value)),
        },
        // Declared numeric, or untyped: a number stays a number.
        _ => numeric_literal(&value).unwrap_or_else(|| quoted(value)),
    }))
}

/// Element type of the array parameter types Arneb decodes.
fn array_param_element(declared: &Type) -> Option<Type> {
    Some(match *declared {
        Type::INT2_ARRAY => Type::INT2,
        Type::INT4_ARRAY => Type::INT4,
        Type::INT8_ARRAY => Type::INT8,
        Type::FLOAT4_ARRAY => Type::FLOAT4,
        Type::FLOAT8_ARRAY => Type::FLOAT8,
        Type::BOOL_ARRAY => Type::BOOL,
        Type::TEXT_ARRAY => Type::TEXT,
        Type::VARCHAR_ARRAY => Type::VARCHAR,
        Type::BPCHAR_ARRAY => Type::BPCHAR,
        Type::DATE_ARRAY => Type::DATE,
        Type::TIMESTAMP_ARRAY => Type::TIMESTAMP,
        Type::TIMESTAMPTZ_ARRAY => Type::TIMESTAMPTZ,
        _ => return None,
    })
}

/// SQL type of an array parameter's elements, `None` for an element type
/// Arneb does not decode.
fn array_element_sql_type(element: &Type) -> Option<&'static str> {
    Some(match *element {
        Type::INT2 => "SMALLINT",
        Type::INT4 => "INTEGER",
        Type::INT8 => "BIGINT",
        Type::FLOAT4 => "REAL",
        Type::FLOAT8 => "DOUBLE PRECISION",
        Type::BOOL => "BOOLEAN",
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => "TEXT",
        Type::DATE => "DATE",
        Type::TIMESTAMP => "TIMESTAMP",
        Type::TIMESTAMPTZ => "TIMESTAMP WITH TIME ZONE",
        _ => return None,
    })
}

/// An array parameter (text `{1,NULL,"a b"}` or binary) as
/// `CAST('<array text>' AS <element>[])`. Both formats end up as PostgreSQL
/// array text that the engine's one array-text parser reads when the cast is
/// planned, so a malformed array or element is an error, never a NULL.
fn array_param_literal(
    portal: &Portal<String>,
    i: usize,
    element: &Type,
) -> PgWireResult<Option<String>> {
    let unsupported = |why: String| {
        PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
            "ERROR".to_owned(),
            "0A000".to_owned(),
            format!("parameter ${}: {why}", i + 1),
        )))
    };
    let Some(Some(raw)) = portal.parameters.get(i) else {
        return Ok(None);
    };
    let Some(sql_type) = array_element_sql_type(element) else {
        return Err(unsupported(format!(
            "arrays of {} are not supported",
            element.name()
        )));
    };
    let text = if portal.parameter_format.is_binary(i) {
        let elements = decode_binary_array(raw, element).map_err(&unsupported)?;
        let mut text = String::from("{");
        for (n, item) in elements.iter().enumerate() {
            if n > 0 {
                text.push(',');
            }
            match item {
                Some(item) => {
                    text.push('"');
                    for c in item.chars() {
                        if matches!(c, '"' | '\\') {
                            text.push('\\');
                        }
                        text.push(c);
                    }
                    text.push('"');
                }
                None => text.push_str("NULL"),
            }
        }
        text.push('}');
        text
    } else {
        String::from_utf8(raw.to_vec())
            .map_err(|_| unsupported("array text is not valid UTF-8".to_owned()))?
    };
    Ok(Some(format!(
        "CAST('{}' AS {sql_type}[])",
        text.replace('\'', "''")
    )))
}

/// Elements of a one-dimensional binary array, each in its PostgreSQL text
/// form, `None` for NULL.
fn decode_binary_array(raw: &[u8], element: &Type) -> Result<Vec<Option<String>>, String> {
    fn take<'a>(raw: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
        if raw.len() < n {
            return Err("truncated binary array".to_owned());
        }
        let (head, tail) = raw.split_at(n);
        *raw = tail;
        Ok(head)
    }
    fn int(raw: &mut &[u8]) -> Result<i32, String> {
        Ok(i32::from_be_bytes(take(raw, 4)?.try_into().unwrap()))
    }
    let mut rest = raw;
    let ndim = int(&mut rest)?;
    let _has_nulls = int(&mut rest)?;
    let element_oid = int(&mut rest)?;
    if u32::try_from(element_oid).ok() != Some(element.oid()) {
        return Err(format!(
            "binary array holds element type {element_oid}, declared {}",
            element.name()
        ));
    }
    match ndim {
        0 => return Ok(Vec::new()),
        1 => {}
        _ => return Err("multidimensional arrays are not supported".to_owned()),
    }
    let len = int(&mut rest)?;
    let _lower_bound = int(&mut rest)?;
    let len = usize::try_from(len).map_err(|_| "negative array length".to_owned())?;
    let pg_epoch = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .ok_or("internal: epoch")?;
    let mut out = Vec::with_capacity(len.min(raw.len()));
    for _ in 0..len {
        let n = int(&mut rest)?;
        if n < 0 {
            out.push(None);
            continue;
        }
        let bytes = take(&mut rest, n as usize)?;
        let bad = || format!("bad binary {} element", element.name());
        let text = match *element {
            Type::INT2 => i16::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::INT4 => i32::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::INT8 => i64::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::FLOAT4 => float_text(f64::from(f32::from_be_bytes(
                bytes.try_into().map_err(|_| bad())?,
            ))),
            Type::FLOAT8 => float_text(f64::from_be_bytes(bytes.try_into().map_err(|_| bad())?)),
            Type::BOOL => match bytes {
                [0] => "false".to_owned(),
                [1] => "true".to_owned(),
                _ => return Err(bad()),
            },
            Type::TEXT | Type::VARCHAR | Type::BPCHAR => {
                String::from_utf8(bytes.to_vec()).map_err(|_| bad())?
            }
            Type::DATE => {
                let days = i32::from_be_bytes(bytes.try_into().map_err(|_| bad())?);
                pg_epoch
                    .date()
                    .checked_add_signed(chrono::Duration::days(i64::from(days)))
                    .ok_or_else(bad)?
                    .to_string()
            }
            Type::TIMESTAMP | Type::TIMESTAMPTZ => {
                let micros = i64::from_be_bytes(bytes.try_into().map_err(|_| bad())?);
                pg_epoch
                    .checked_add_signed(chrono::Duration::microseconds(micros))
                    .ok_or_else(bad)?
                    .format("%Y-%m-%d %H:%M:%S%.f")
                    .to_string()
            }
            _ => return Err(bad()),
        };
        out.push(Some(text));
    }
    Ok(out)
}

/// A float in PostgreSQL's text form (`NaN`, `Infinity`, `-Infinity`).
fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v.is_infinite() {
        if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else {
        v.to_string()
    }
}

/// `text` as an inlined numeric literal, when it is a plain finite decimal
/// number; `None` otherwise (`inf`, `nan` and anything else that Rust's
/// float parser accepts but SQL would read as an identifier).
fn numeric_literal(text: &str) -> Option<String> {
    let plain = text
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'));
    match text.parse::<f64>() {
        Ok(v) if plain && v.is_finite() => Some(signed_literal(text.to_string())),
        _ => None,
    }
}

/// A negative number goes in parentheses: inlined after a minus sign
/// (`5-$1` with `$1 = -1`) it would otherwise start a `--` comment and
/// drop the rest of the statement.
fn signed_literal(text: String) -> String {
    if text.starts_with('-') {
        format!("({text})")
    } else {
        text
    }
}

/// A float as SQL: NaN and ±Infinity become `nan()` / `infinity()` calls.
fn float_literal(value: f64) -> String {
    if value.is_nan() {
        "nan()".to_string()
    } else if value.is_infinite() {
        if value > 0.0 {
            "infinity()"
        } else {
            "(-infinity())"
        }
        .to_string()
    } else {
        signed_literal(value.to_string())
    }
}

fn bool_literal(value: bool) -> String {
    if value { "TRUE" } else { "FALSE" }.to_string()
}

fn timestamp_literal(value: chrono::NaiveDateTime) -> String {
    format!("TIMESTAMP '{}'", value.format("%Y-%m-%d %H:%M:%S%.f"))
}

/// Plan a SQL string (without executing) to obtain output column schema.
async fn plan_for_schema(
    sql: &str,
    catalog_manager: &CatalogManager,
) -> Result<Vec<pgwire::api::results::FieldInfo>, PgWireError> {
    let statement = arneb_sql_parser::parse(sql).map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    let planner = QueryPlanner::new(catalog_manager);
    let plan = planner
        .plan_statement(&statement)
        .await
        .map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    Ok(column_info_to_field_info(&plan.schema()))
}

/// Plan a placeholder-bearing SQL string for the describe path and
/// return both the output schema and the parameter-type map inferred
/// by the analyzer. Called by `do_describe_statement` to report
/// concrete `ParameterDescription` OIDs instead of the legacy TEXT
/// fallback.
async fn plan_for_describe(
    sql: &str,
    catalog_manager: &CatalogManager,
) -> Result<
    (
        Vec<pgwire::api::results::FieldInfo>,
        std::collections::HashMap<usize, arneb_common::types::DataType>,
    ),
    PgWireError,
> {
    let statement = arneb_sql_parser::parse(sql).map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    let planner = QueryPlanner::new(catalog_manager);
    let (plan, ctx) = planner
        .plan_statement_with_context(&statement)
        .await
        .map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    Ok((column_info_to_field_info(&plan.schema()), ctx.param_types))
}

/// Map an Arneb `DataType` to a PostgreSQL [`Type`] OID for
/// `ParameterDescription`. Covers the types the analyzer infers
/// today; anything unknown falls back to `Type::TEXT` (matching
/// Postgres' `unknown` → `text` convention).
fn arneb_type_to_pg_param_type(t: &arneb_common::types::DataType) -> Type {
    use arneb_common::types::DataType as DT;
    match t {
        DT::Boolean => Type::BOOL,
        DT::Int32 => Type::INT4,
        DT::Int64 => Type::INT8,
        DT::Float32 => Type::FLOAT4,
        DT::Float64 => Type::FLOAT8,
        DT::Utf8 | DT::LargeUtf8 => Type::VARCHAR,
        DT::Date32 => Type::DATE,
        DT::Timestamp { timezone, .. } => {
            if timezone.is_some() {
                Type::TIMESTAMPTZ
            } else {
                Type::TIMESTAMP
            }
        }
        DT::Binary => Type::BYTEA,
        DT::Decimal128 { .. } => Type::NUMERIC,
        DT::List(element) => crate::encoding::array_pg_type(element),
        _ => Type::TEXT,
    }
}

#[async_trait]
impl ExtendedQueryHandler for ConnectionHandler {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(NoopQueryParser)
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = &&portal.statement.statement;
        let catalog_manager = self.session_catalog(client)?;
        let inferred = infer_binary_param_types(portal, &catalog_manager).await;
        let params = extract_params(portal, &inferred)?;
        let bound_sql = bind_parameters(sql, &params);
        let trimmed = bound_sql.trim();

        if trimmed.is_empty() {
            return Ok(Response::EmptyQuery);
        }

        tracing::debug!(query = trimmed, "processing extended query");
        let format = &portal.result_column_format;
        if let Some(response) = self.timeout_command(client, trimmed, format) {
            return response;
        }

        // Intercept session commands and metadata queries
        if let Some(meta_result) = self.intercept(client, trimmed, &catalog_manager).await {
            return match meta_result {
                Ok(resp) => metadata_to_response(resp, format),
                Err(e) => Err(arneb_error_to_pg_error(&ArnebError::Execution(
                    arneb_common::error::ExecutionError::InvalidOperation(e),
                ))),
            };
        }

        let source = SourceFile::new("<query>", trimmed);
        let result = self
            .run_statement(client, trimmed, &catalog_manager)
            .await?;

        match result {
            Ok((plan, batches)) => {
                let columns = plan.schema();
                let field_info = with_result_formats(column_info_to_field_info(&columns), format)?;
                let field_info = self.binary_as_described(&*client, sql, field_info).await?;
                let schema = Arc::new(field_info);
                let (rows, _row_count) = encode_record_batches(&schema, &batches)?;
                let data_row_stream = stream::iter(rows);
                Ok(Response::Query(QueryResponse::new(schema, data_row_stream)))
            }
            Err(err) => Err(arneb_error_to_pg_error_with_source(&err, Some(&source))),
        }
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.describe_statement(client, &target.statement).await
    }

    async fn do_describe_portal<C>(
        &self,
        client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = &target.statement.statement;
        let catalog_manager = self.session_catalog(client)?;
        let inferred = infer_binary_param_types(target, &catalog_manager).await;
        let params = extract_params(target, &inferred)?;
        let bound_sql = bind_parameters(sql, &params);
        let trimmed = bound_sql.trim();

        if trimmed.is_empty() {
            return Ok(DescribePortalResponse::no_data());
        }

        // Intercept metadata queries
        if let Some(Ok(crate::metadata::MetadataResponse::Query(fields, _))) = self
            .describe_intercept(client, trimmed, &catalog_manager)
            .await
        {
            let field_info: Vec<FieldInfo> = fields
                .iter()
                .map(|f| {
                    let pg_type = arrow_type_to_pg(f.data_type());
                    FieldInfo::new(f.name().clone(), None, None, pg_type, FieldFormat::Text)
                })
                .collect();
            return Ok(DescribePortalResponse::new(describe_formats(
                field_info,
                &target.result_column_format,
            )));
        }
        if let Some(Ok(crate::metadata::MetadataResponse::Command(_))) = self
            .describe_intercept(client, trimmed, &catalog_manager)
            .await
        {
            return Ok(DescribePortalResponse::no_data());
        }

        let fields = plan_for_schema(trimmed, &catalog_manager)
            .await
            .unwrap_or_default();
        let fields = describe_formats(fields, &target.result_column_format);
        let fields = self.binary_as_described(&*client, sql, fields).await?;
        Ok(DescribePortalResponse::new(fields))
    }
}

/// Count `$N` placeholders in SQL.
fn count_placeholders(sql: &str) -> usize {
    let mut max_idx = 0usize;
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            i += 1;
            let mut num = 0usize;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                num = num * 10 + (bytes[i] - b'0') as usize;
                i += 1;
            }
            if num > max_idx {
                max_idx = num;
            }
        } else {
            i += 1;
        }
    }
    max_idx
}

/// A portal's columns with the result formats its Bind asked for, as
/// Describe Portal reports them. A format count that does not match is
/// left for Execute to refuse, so a planning error is not masked here.
fn describe_formats(fields: Vec<FieldInfo>, format: &Format) -> Vec<FieldInfo> {
    match with_result_formats(fields.clone(), format) {
        Ok(formatted) => formatted,
        Err(_) => fields,
    }
}

/// A session command's result as a pgwire response, in the result
/// `format` the client asked for (text for the simple protocol).
fn metadata_to_response(
    resp: crate::metadata::MetadataResponse,
    format: &Format,
) -> PgWireResult<Response> {
    match resp {
        crate::metadata::MetadataResponse::Query(fields, batches) => {
            let field_info: Vec<FieldInfo> = fields
                .iter()
                .map(|f| {
                    FieldInfo::new(
                        f.name().clone(),
                        None,
                        None,
                        arrow_type_to_pg(f.data_type()),
                        FieldFormat::Text,
                    )
                })
                .collect();
            let schema = Arc::new(with_result_formats(field_info, format)?);
            let (rows, _) = encode_record_batches(&schema, &batches)?;
            Ok(Response::Query(QueryResponse::new(
                schema,
                stream::iter(rows),
            )))
        }
        crate::metadata::MetadataResponse::Command(tag) => {
            Ok(Response::Execution(pgwire::api::results::Tag::new(&tag)))
        }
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
pub(crate) fn admission_label(sql: &str) -> String {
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
    )
    .await
}

/// Caps the rows a query plan produces at `row_cap`: an existing root
/// `LIMIT` keeps the smaller of the two, anything else gets a `LIMIT` on top.
/// The cap goes below root projections (which keep the row count), so the
/// physical planner can turn it into a Top-K over a sort or a limit hint over
/// a bare scan.
fn cap_plan_rows(plan: LogicalPlan, row_cap: usize) -> LogicalPlan {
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
pub(crate) fn check_write_privileges(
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
    /// Takes the next batch.
    fn push(&mut self, batch: arrow::record_batch::RecordBatch);

    /// Forgets every batch taken so far: the query is being re-run from
    /// the start (retry after a lost worker), so its rows will come again.
    fn reset(&mut self);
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
    schema: Vec<ColumnInfo>,
    sink: &'a mut dyn BatchSink,
    error: Option<ArnebError>,
}

impl BatchSink for CharPaddingSink<'_> {
    fn push(&mut self, batch: RecordBatch) {
        if self.error.is_none() {
            match pad_char_columns(&self.schema, vec![batch]) {
                Ok(batches) => {
                    for batch in batches {
                        self.sink.push(batch);
                    }
                }
                Err(error) => self.error = Some(error),
            }
        }
    }

    fn reset(&mut self) {
        self.error = None;
        self.sink.reset();
    }
}

/// A capped query: a `SELECT` produces at most `rows` rows, and every batch
/// goes to `sink` as it arrives.
pub(crate) struct RowCap<'a> {
    pub(crate) rows: usize,
    pub(crate) sink: &'a mut dyn BatchSink,
}

/// [`execute_query_with_limit`] that, given a [`RowCap`], stops a `SELECT`
/// after `row_cap.rows` rows (the plan's root gets a `LIMIT`, so the query
/// reads no more than it needs to return that many) and hands every batch
/// to `row_cap.sink` as it is produced instead of returning it (the
/// returned batches are then empty): from the local plan's stream, or from
/// the distributed root stage through [`DistributedExecutor::execute_into`].
/// Other statements ignore the row limit.
pub(crate) async fn execute_query_capped(
    sql: &str,
    catalog_manager: &CatalogManager,
    connector_registry: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    query_memory_limit: Option<usize>,
    row_cap: Option<RowCap<'_>>,
) -> Result<
    (
        Arc<dyn ExecutionPlan>,
        Vec<arrow::record_batch::RecordBatch>,
    ),
    ArnebError,
> {
    let memory_pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> = match query_memory_limit {
        Some(limit) => Arc::new(arneb_execution::memory_pool::QueryMemoryPool::new(
            Arc::clone(memory_pool),
            limit,
        )),
        None => Arc::clone(memory_pool),
    };
    let memory_pool = &memory_pool;
    // Pin the catalogs and connectors now (never half-swapped), so a
    // runtime catalog change while this statement plans or runs does not
    // give it another connector than the provider it was planned with.
    let (pinned_connectors, pinned_catalogs) =
        connector_registry.pinned(|| catalog_manager.pinned());
    let (catalog_manager, connector_registry) = (&pinned_catalogs, &pinned_connectors);
    // Step 1: Parse SQL
    let statement = arneb_sql_parser::parse(sql)?;

    // Step 2: Plan
    //
    // A2.2 (2026-05-28): use `plan_statement_with_context` so the
    // analyzer's `AnalyzerContext.catalog_stats` snapshot survives
    // into the execution context. The fragmenter's broadcast-join
    // decision reads it via `ExecutionContext::catalog_stats()`.
    // `plan_statement(&statement)` discards stats; keeping them
    // costs only an `Arc` clone.
    let planner = QueryPlanner::new(catalog_manager);
    let (logical_plan, analyzer_ctx) = planner.plan_statement_with_context(&statement).await?;
    let logical_plan = match (&row_cap, &statement) {
        (Some(cap), arneb_sql_parser::ast::Statement::Query { .. }) => {
            cap_plan_rows(logical_plan, cap.rows)
        }
        _ => logical_plan,
    };

    check_write_privileges(&logical_plan, catalog_manager)?;

    // Step 2.5: Optimize logical plan
    let optimizer = LogicalOptimizer::default_rules();
    let logical_plan = optimizer.optimize(logical_plan)?;

    // Step 3: Create execution context with the active memory pool
    // (Phase 2c: server-side budget wiring). The pool flows through to
    // every spillable operator built off this context — currently the
    // SemiJoinExec build phase. If the pool is `UnboundedMemoryPool`,
    // operators see no budget; if it's `GreedyMemoryPool(N)`, builds
    // will spill to disk when they would exceed N bytes.
    //
    // A2.2: attach the analyzer's `CatalogStats` snapshot so the
    // distributed fragmenter has stats for broadcast eligibility.
    // `broadcast_max_build_bytes` stays `None` (the A2.2-landed
    // default); A2.4 measurement plumbs it through here.
    let mut exec_ctx = ExecutionContext::new()
        .with_memory_pool(memory_pool.clone())
        .with_catalog_stats(Some(analyzer_ctx.catalog_stats.clone()))
        // The catalog set this statement is pinned to: its distributed
        // tasks carry it, so a worker never runs one on another set.
        .with_catalog_version(connector_registry.version())
        // A2.x broadcast threshold (2026-05-28). Default OFF.
        //
        // A2.1+A2.2+A2.3 v1 infra ships in this commit but is dormant
        // until A2.3 v2 (parallel probe) lands. A2.4 SF10 17q bench at
        // 100 MiB threshold delivered Q09 18% win vs OFF but regressed
        // Q14/Q19 17-40% — A2.3 v1's `FragmentType::Fixed` collapse on
        // every broadcast-eligible join trades probe-stage parallelism
        // for RepartitionExec channel savings. A2.4b re-bench at 5 MiB
        // (only tiny dims qualify) lost most of the Q09 win without
        // recovering Q14/Q19 — confirming the trade-off is structural,
        // not a threshold-tuning problem.
        //
        // Broadcast v2 (2026-06-03): the fragmenter no longer collapses a
        // broadcast-eligible join to Fixed/Single — it keeps the probe
        // N-way and only broadcasts the build, so enabling this is now
        // correct + parallel. Runtime override `ARNEB_BROADCAST_MAX_BUILD_BYTES`
        // (bytes) drives the A/B; defaults to the validated 1 GB cap, with
        // an explicit zero disabling broadcast.
        .with_broadcast_max_build_bytes(match std::env::var("ARNEB_BROADCAST_MAX_BUILD_BYTES") {
            Ok(value) => value.parse::<usize>().ok().filter(|&bytes| bytes > 0),
            Err(_) => Some(1_000_000_000),
        });
    register_data_sources(
        &logical_plan,
        catalog_manager,
        connector_registry,
        &mut exec_ctx,
    )
    .await?;

    // Step 3.5: Resolve scalar subqueries in expressions (pre-evaluate them)
    let logical_plan =
        resolve_plan_subqueries(&exec_ctx, distributed_executor, logical_plan).await?;

    // Step 3.6: Check for distributed execution
    if let Some(executor) = distributed_executor {
        if executor.has_workers() {
            tracing::info!("routing query to distributed executor");
            let batches = match row_cap {
                Some(cap) => {
                    let mut sink = CharPaddingSink {
                        schema: logical_plan.schema(),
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
            let local_plan = exec_ctx.create_physical_plan(
                &optimizer.optimize(planner.plan_statement(&statement).await?)?,
            )?;
            let batches = pad_char_columns(&local_plan.schema(), batches)?;
            return Ok((local_plan, batches));
        }
    }

    // Step 4: Create physical plan (local execution)
    let physical_plan = exec_ctx.create_physical_plan(&logical_plan)?;

    // Step 5: Wrap the root in CoalescePartitionsExec when it would
    // otherwise expose multiple output partitions. Most operators
    // already coalesce their inputs; raw `SELECT * FROM scan_table`
    // does not because the planner leaves the ScanExec exposed for
    // downstream Repartition. The pgwire path drains a single stream
    // — without the coalesce we'd silently drop N-1 partitions.
    let physical_plan: Arc<dyn arneb_execution::ExecutionPlan> =
        if physical_plan.output_partitioning().partition_count() > 1 {
            Arc::new(arneb_execution::CoalescePartitionsExec::new(physical_plan))
        } else {
            physical_plan
        };

    // Step 6: Execute (async). After the wrap above, top-level output
    // is always single-partition.
    let mut stream = physical_plan.execute(0).await?;
    let batches = match row_cap {
        Some(cap) => {
            use futures::StreamExt;
            while let Some(batch) = stream.next().await {
                for batch in pad_char_columns(&physical_plan.schema(), vec![batch?])? {
                    cap.sink.push(batch);
                }
            }
            Vec::new()
        }
        None => collect_stream(stream).await?,
    };
    let batches = pad_char_columns(&physical_plan.schema(), batches)?;

    Ok((physical_plan, batches))
}

/// Blank-pad every CHAR(n) column of `batches` (per `schema`) to its
/// length. CHAR values travel through execution without trailing blanks;
/// clients see them padded, as in Trino.
fn pad_char_columns(
    schema: &[ColumnInfo],
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ArnebError> {
    let char_columns: Vec<(usize, u32)> = schema
        .iter()
        .enumerate()
        .filter_map(|(i, col)| match col.data_type {
            DataType::Char(length) => Some((i, length)),
            _ => None,
        })
        .collect();
    if char_columns.is_empty() {
        return Ok(batches);
    }
    let arrow_error = |e| ArnebError::Execution(ExecutionError::ArrowError(e));
    batches
        .into_iter()
        .map(|batch| {
            let mut fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            let mut columns = batch.columns().to_vec();
            for &(i, length) in &char_columns {
                if i >= columns.len() {
                    continue;
                }
                let strings =
                    arrow::compute::cast(&columns[i], &ArrowDataType::Utf8).map_err(arrow_error)?;
                let padded: StringArray = strings
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.map(|s| char_padded_value(s, length)))
                    .collect();
                columns[i] = Arc::new(padded);
                fields[i] = fields[i].clone().with_data_type(ArrowDataType::Utf8);
            }
            let schema = Arc::new(Schema::new_with_metadata(
                fields,
                batch.schema().metadata().clone(),
            ));
            RecordBatch::try_new(schema, columns).map_err(arrow_error)
        })
        .collect()
}

/// `resolve_plan_subqueries` for a `ProjectSet`. Out of line so the
/// recursive future stays small.
async fn resolve_project_set_subqueries(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    input: LogicalPlan,
    srfs: Vec<(SrfKind, PlanExpr)>,
    schema: Vec<arneb_common::types::ColumnInfo>,
) -> Result<LogicalPlan, ArnebError> {
    let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, input)).await?;
    let mut resolved = Vec::with_capacity(srfs.len());
    for (kind, expr) in srfs {
        let expr = resolve_expr_subqueries_distributed(ctx, distributed_executor, expr).await?;
        resolved.push((kind, expr));
    }
    Ok(LogicalPlan::rebuild_project_set(
        Box::new(input),
        resolved,
        schema,
    ))
}

tokio::task_local! {
    static SCALAR_RESULTS: std::cell::RefCell<std::collections::HashMap<Vec<u8>, ScalarValue>>;
}

/// Walk a logical plan and resolve any scalar subqueries in expressions.
async fn resolve_plan_subqueries(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    plan: LogicalPlan,
) -> Result<LogicalPlan, ArnebError> {
    SCALAR_RESULTS
        .scope(
            Default::default(),
            walk_plan_subqueries(ctx, distributed_executor, plan),
        )
        .await
}

async fn walk_plan_subqueries(
    ctx: &ExecutionContext,
    distributed_executor: Option<&dyn DistributedExecutor>,
    plan: LogicalPlan,
) -> Result<LogicalPlan, ArnebError> {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
            let predicate =
                resolve_expr_subqueries_distributed(ctx, distributed_executor, predicate).await?;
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
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
            let mut resolved = Vec::with_capacity(exprs.len());
            for expr in exprs {
                let r =
                    resolve_expr_subqueries_distributed(ctx, distributed_executor, expr).await?;
                resolved.push(r);
            }
            Ok(LogicalPlan::Projection {
                input: Box::new(input),
                exprs: resolved,
                schema,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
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
            aggr_exprs,
            schema,
        } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
            Ok(LogicalPlan::RollupAggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::Sort { input, order_by } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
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
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
            Ok(LogicalPlan::Limit {
                input: Box::new(input),
                limit,
                offset,
            })
        }
        LogicalPlan::Window { input, functions } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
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
            Box::pin(resolve_project_set_subqueries(
                ctx,
                distributed_executor,
                *input,
                srfs,
                schema,
            ))
            .await
        }
        LogicalPlan::UnionAll { inputs } => {
            let mut resolved = Vec::with_capacity(inputs.len());
            for input in inputs {
                resolved
                    .push(Box::pin(walk_plan_subqueries(ctx, distributed_executor, input)).await?);
            }
            Ok(LogicalPlan::UnionAll { inputs: resolved })
        }
        LogicalPlan::Distinct { input } => {
            let input = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *input)).await?;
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
            let left = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *left)).await?;
            let right = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *right)).await?;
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
            let left = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *left)).await?;
            let right = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *right)).await?;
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
            let left = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *left)).await?;
            let right = Box::pin(walk_plan_subqueries(ctx, distributed_executor, *right)).await?;
            Ok(LogicalPlan::AntiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                probe_side_filter_ids: Vec::new(),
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
    Box::pin(resolve_expr_subqueries_distributed_body(
        ctx, executor, expr,
    ))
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
                return Ok(PlanExpr::Literal { value, span });
            }
            let subplan = Box::pin(walk_plan_subqueries(ctx, executor, *subplan)).await?;
            let Some(executor) = executor.filter(|_| is_uncorrelated(&subplan)) else {
                return Ok(PlanExpr::ScalarSubquery {
                    subplan: Box::new(subplan),
                    span,
                });
            };
            let batches = executor.execute(subplan.clone(), ctx).await?;
            let value = scalar_value_from_batches(&batches)?;
            if let Some(key) = key {
                let _ = SCALAR_RESULTS.try_with(|cache| cache.borrow_mut().insert(key, value.clone()));
            }
            Ok(PlanExpr::Literal { value, span })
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
    let value = serde_json::to_value(plan).ok()?;
    if !reusable(&value) {
        return None;
    }
    serde_json::to_vec(&value).ok()
}

fn is_uncorrelated(plan: &LogicalPlan) -> bool {
    plan_columns_in_range(plan)
}

fn plan_columns_in_range(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan { .. } | LogicalPlan::ExchangeNode { .. } | LogicalPlan::OneRow => {
            true
        }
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

fn scalar_value_from_batches(
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<ScalarValue, ArnebError> {
    let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    if total_rows > 1 {
        return Err(ArnebError::Execution(ExecutionError::InvalidOperation(
            "scalar subquery must return at most one row".to_string(),
        )));
    }
    if total_rows == 0 || batches.is_empty() {
        return Ok(ScalarValue::Null);
    }
    let column = batches[0].column(0);
    if column.is_null(0) {
        return Ok(ScalarValue::Null);
    }
    Ok(arrow_to_scalar_value(column, 0))
}

fn arrow_to_scalar_value(array: &arrow::array::ArrayRef, row: usize) -> ScalarValue {
    match array.data_type() {
        ArrowDataType::Boolean => ScalarValue::Boolean(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("BooleanArray")
                .value(row),
        ),
        ArrowDataType::Int32 => ScalarValue::Int32(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32Array")
                .value(row),
        ),
        ArrowDataType::Int64 => ScalarValue::Int64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64Array")
                .value(row),
        ),
        ArrowDataType::Float32 => ScalarValue::Float32(
            array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32Array")
                .value(row),
        ),
        ArrowDataType::Float64 => ScalarValue::Float64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64Array")
                .value(row),
        ),
        ArrowDataType::Utf8 => ScalarValue::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("StringArray")
                .value(row)
                .to_string(),
        ),
        ArrowDataType::Binary => ScalarValue::Binary(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("BinaryArray")
                .value(row)
                .to_vec(),
        ),
        ArrowDataType::Decimal128(precision, scale) => ScalarValue::Decimal128 {
            value: array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("Decimal128Array")
                .value(row),
            precision: *precision,
            scale: *scale,
        },
        ArrowDataType::Date32 => ScalarValue::Date32(
            array
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("Date32Array")
                .value(row),
        ),
        ArrowDataType::Timestamp(unit, timezone) => {
            let value = match unit {
                arrow::datatypes::TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .expect("TimestampSecondArray")
                    .value(row),
                arrow::datatypes::TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .expect("TimestampMillisecondArray")
                    .value(row),
                arrow::datatypes::TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("TimestampMicrosecondArray")
                    .value(row),
                arrow::datatypes::TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("TimestampNanosecondArray")
                    .value(row),
            };
            ScalarValue::Timestamp {
                value,
                unit: (*unit).into(),
                timezone: timezone.as_ref().map(|tz| tz.to_string()),
            }
        }
        _ => {
            let value = arrow::util::display::array_value_to_string(array, row).unwrap_or_default();
            ScalarValue::Utf8(value)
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

/// Walk the logical plan to find all TableScan nodes and register data sources.
#[allow(clippy::double_must_use)] // async_recursion emits a bare #[must_use]
#[async_recursion]
async fn register_data_sources(
    plan: &LogicalPlan,
    catalog_manager: &CatalogManager,
    registry: &ConnectorRegistry,
    ctx: &mut ExecutionContext,
) -> Result<(), ArnebError> {
    match plan {
        LogicalPlan::TableScan {
            table,
            schema,
            properties,
            ..
        } => {
            let key = table.to_string();
            let connector_name = table
                .catalog
                .as_deref()
                .unwrap_or(catalog_manager.default_catalog());

            if let Some(factory) = registry.get(connector_name) {
                // Surface connector errors (e.g. an Iceberg table with
                // unsupported delete files) instead of degrading them to a
                // generic "data source not found" later.
                let ds = factory
                    .create_data_source(table, schema, properties)
                    .await?;
                ctx.register_data_source(key, ds);
            }
        }
        // A scalar subquery inside an expression may read a table nothing
        // else in the plan scans; without workers it runs locally and needs
        // that table's data source too.
        LogicalPlan::Filter { input, predicate } => {
            for subplan in expr_subplans(predicate) {
                register_data_sources(subplan, catalog_manager, registry, ctx).await?;
            }
            register_data_sources(input, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::Projection { input, exprs, .. } => {
            for subplan in exprs.iter().flat_map(expr_subplans) {
                register_data_sources(subplan, catalog_manager, registry, ctx).await?;
            }
            register_data_sources(input, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Explain { input, .. } => {
            register_data_sources(input, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::RollupAggregate { input, .. }
        | LogicalPlan::PartialAggregate { input, .. }
        | LogicalPlan::FinalAggregate { input, .. } => {
            register_data_sources(input, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::Join { left, right, .. } => {
            register_data_sources(left, catalog_manager, registry, ctx).await?;
            register_data_sources(right, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::ExchangeNode { .. } => {
            // Exchange nodes don't have table scans — they read from other stages.
        }
        LogicalPlan::SemiJoin { left, right, .. } | LogicalPlan::AntiJoin { left, right, .. } => {
            register_data_sources(left, catalog_manager, registry, ctx).await?;
            register_data_sources(right, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::ScalarSubquery { subplan } => {
            register_data_sources(subplan, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::UnionAll { inputs } => {
            for input in inputs {
                register_data_sources(input, catalog_manager, registry, ctx).await?;
            }
        }
        LogicalPlan::Distinct { input }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::ProjectSet { input, .. }
        | LogicalPlan::AssignUniqueId { input, .. } => {
            register_data_sources(input, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::Intersect { left, right } | LogicalPlan::Except { left, right } => {
            register_data_sources(left, catalog_manager, registry, ctx).await?;
            register_data_sources(right, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::CreateTableAsSelect { source, .. }
        | LogicalPlan::InsertInto { source, .. } => {
            register_data_sources(source, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::CreateView { plan, .. } => {
            register_data_sources(plan, catalog_manager, registry, ctx).await?;
        }
        LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DeleteFrom { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::OneRow => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    fn binary_array(oid: i32, elements: &[Option<&[u8]>]) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [1i32, 1, oid, elements.len() as i32, 1] {
            out.extend_from_slice(&v.to_be_bytes());
        }
        for e in elements {
            match e {
                Some(b) => {
                    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    out.extend_from_slice(b);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out
    }

    #[test]
    fn binary_arrays_decode_to_postgres_text() {
        let ints = binary_array(
            20,
            &[
                Some(&1i64.to_be_bytes()),
                None,
                Some(&(-3i64).to_be_bytes()),
            ],
        );
        assert_eq!(
            decode_binary_array(&ints, &Type::INT8).unwrap(),
            [Some("1".to_string()), None, Some("-3".to_string())]
        );
        let text = binary_array(25, &[Some(b"a b"), Some(b"")]);
        assert_eq!(
            decode_binary_array(&text, &Type::TEXT).unwrap(),
            [Some("a b".to_string()), Some(String::new())]
        );
        // 2000-01-02 and 2000-01-01 00:00:01.5.
        let dates = binary_array(1082, &[Some(&1i32.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&dates, &Type::DATE).unwrap(),
            [Some("2000-01-02".to_string())]
        );
        let stamps = binary_array(1114, &[Some(&1_500_000i64.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&stamps, &Type::TIMESTAMP).unwrap(),
            [Some("2000-01-01 00:00:01.500".to_string())]
        );
        let floats = binary_array(701, &[Some(&f64::NAN.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&floats, &Type::FLOAT8).unwrap(),
            [Some("NaN".to_string())]
        );
        // Empty array: ndim 0.
        let mut empty = Vec::new();
        for v in [0i32, 0, 20] {
            empty.extend_from_slice(&v.to_be_bytes());
        }
        assert!(decode_binary_array(&empty, &Type::INT8).unwrap().is_empty());
    }

    #[test]
    fn binary_arrays_reject_mismatches_and_truncation() {
        let ints = binary_array(20, &[Some(&1i64.to_be_bytes())]);
        assert!(decode_binary_array(&ints, &Type::INT4).is_err());
        assert!(decode_binary_array(&ints[..ints.len() - 3], &Type::INT8).is_err());
        let two_dims = {
            let mut a = binary_array(20, &[]);
            a[..4].copy_from_slice(&2i32.to_be_bytes());
            a
        };
        assert!(decode_binary_array(&two_dims, &Type::INT8).is_err());
    }

    /// A kill that lands after an INSERT's work completed but before
    /// `finish`: the kill is not applied and the statement reports its
    /// real result (PostgreSQL never reports a cancel after commit).
    #[tokio::test]
    async fn a_kill_after_a_write_completed_is_not_applied() {
        use arneb_scheduler::{KillOutcome, QueryState};
        let tracker = Arc::new(arneb_scheduler::QueryTracker::new());
        let mut tracked =
            TrackedStatement::start(&tracker, "INSERT INTO t SELECT 1", Some("bob".into()));
        tracked.running();
        let id = tracked.0.as_ref().unwrap().1;
        assert_eq!(
            tracked.guard(async { "committed" }).await,
            Some("committed")
        );
        // The window between the completed work and `finish`.
        assert_eq!(
            tracker.kill_query(&id, "root").await.unwrap(),
            KillOutcome::NotApplied {
                state: QueryState::Running
            }
        );
        tracked.finish(1);
        let info = tracker.get_query(&id).unwrap();
        assert_eq!(info.state, QueryState::Finished);
        assert_eq!(info.rows, Some(1));
    }

    /// A kill before the statement's work starts (the canceller is
    /// registered at receipt) stops all of it: the work never runs.
    #[tokio::test]
    async fn a_kill_before_the_work_starts_stops_it() {
        use arneb_scheduler::{KillOutcome, QueryState};
        let tracker = Arc::new(arneb_scheduler::QueryTracker::new());
        let mut tracked =
            TrackedStatement::start(&tracker, "INSERT INTO t SELECT 1", Some("bob".into()));
        let id = tracked.0.as_ref().unwrap().1;
        assert_eq!(
            tracker.kill_query(&id, "root").await.unwrap(),
            KillOutcome::Killed {
                was: QueryState::Queued
            }
        );
        let ran = std::sync::atomic::AtomicBool::new(false);
        let out = tracked
            .guard(async { ran.store(true, std::sync::atomic::Ordering::SeqCst) })
            .await;
        assert_eq!(out, None);
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the work ran"
        );
        tracked.cancel();
        assert_eq!(tracker.get_query(&id).unwrap().state, QueryState::Cancelled);
        match user_cancelled() {
            PgWireError::UserError(e) => assert_eq!(e.code, "57014"),
            other => panic!("{other:?}"),
        }
    }

    use super::*;

    #[test]
    fn an_inlined_number_cannot_start_a_comment_or_become_an_identifier() {
        assert_eq!(numeric_literal("5").as_deref(), Some("5"));
        assert_eq!(numeric_literal("1.5e3").as_deref(), Some("1.5e3"));
        assert_eq!(numeric_literal("-1").as_deref(), Some("(-1)"));
        for text in ["inf", "-inf", "nan", "NaN", "Infinity", "1 --", "0x10"] {
            assert_eq!(numeric_literal(text), None, "{text}");
        }
        assert_eq!(signed_literal("-7".to_string()), "(-7)");
        assert_eq!(float_literal(-2.5), "(-2.5)");
        assert_eq!(float_literal(f64::NAN), "nan()");
        assert_eq!(float_literal(f64::INFINITY), "infinity()");
        assert_eq!(float_literal(f64::NEG_INFINITY), "(-infinity())");
    }
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_sql_parser::ast;
    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};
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
            true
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

    #[tokio::test]
    async fn correlated_scalar_subquery_is_left_for_local_resolution() {
        let executor = MockDistributedExecutor {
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

    /// A statement executes with the connector that matches the provider it
    /// was planned with: a catalog swapped while it plans (here, while the
    /// planner awaits the catalog's schema lookup) does not hand it the new
    /// connector.
    #[tokio::test]
    async fn a_catalog_swapped_while_planning_keeps_the_planned_connector() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };

        /// `inner`, whose first schema lookup reports `entered` and then
        /// waits for `release`.
        #[derive(Debug)]
        struct Gated {
            inner: Arc<MemoryCatalog>,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            gated: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl arneb_catalog::CatalogProvider for Gated {
            async fn schema_names(&self) -> Vec<String> {
                self.inner.schema_names().await
            }
            async fn schema(&self, name: &str) -> Option<Arc<dyn arneb_catalog::SchemaProvider>> {
                if !self.gated.swap(true, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.inner.schema(name).await
            }
        }

        let catalog_of = |rows: Vec<i64>| {
            let batch = arrow::record_batch::RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "k",
                    ArrowDataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(rows))],
            )
            .unwrap();
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "t",
                Arc::new(MemoryTable::new(
                    vec![col("k", DataType::Int64)],
                    vec![batch],
                )),
            );
            let catalog = Arc::new(MemoryCatalog::new());
            catalog.register_schema("default", schema);
            catalog
        };
        let old = catalog_of(vec![1, 2, 3]);
        let (entered, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let manager = Arc::new(CatalogManager::new("memory", "default"));
        manager.register_catalog(
            "c",
            Arc::new(Gated {
                inner: Arc::clone(&old),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                gated: std::sync::atomic::AtomicBool::new(false),
            }),
        );
        let registry = Arc::new(ConnectorRegistry::new());
        registry.register("c", Arc::new(MemoryConnectorFactory::new(old, "default")));
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());

        let running = tokio::spawn({
            let (manager, registry) = (Arc::clone(&manager), Arc::clone(&registry));
            async move {
                execute_query(
                    "SELECT count(*) FROM c.default.t",
                    &manager,
                    &registry,
                    None,
                    &pool,
                )
                .await
                .map(|(_, batches)| batches)
            }
        });
        entered.notified().await;
        // The runtime change: a new provider and connector, swapped together.
        let new = catalog_of((1..=10).collect());
        registry.swap(|| {
            registry.register(
                "c",
                Arc::new(MemoryConnectorFactory::new(Arc::clone(&new), "default")),
            );
            manager.register_catalog("c", new);
        });
        release.notify_one();
        let batches = running.await.unwrap().unwrap();
        let count = batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 3, "the planned (old) catalog's connector was used");
    }

    /// A distributed statement hands its executor the version tag of the
    /// registry it pinned at the start, so its tasks name the catalog set
    /// it was planned with even if the set changes meanwhile.
    #[tokio::test]
    async fn a_distributed_statement_carries_its_pinned_catalog_version() {
        struct Recording(std::sync::Mutex<Vec<Option<(u64, u64)>>>);
        #[async_trait]
        impl DistributedExecutor for Recording {
            async fn execute(
                &self,
                _plan: LogicalPlan,
                exec_ctx: &ExecutionContext,
            ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
                self.0
                    .lock()
                    .unwrap()
                    .push(exec_ctx.catalog_version().map(|v| (v.epoch, v.generation)));
                Ok(Vec::new())
            }
            fn has_workers(&self) -> bool {
                true
            }
        }
        let manager = CatalogManager::new("memory", "default");
        let registry = ConnectorRegistry::new();
        registry.set_version(Some(arneb_common::CatalogVersion {
            epoch: 3,
            generation: 7,
            ..Default::default()
        }));
        let executor = Recording(Default::default());
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        execute_query("SELECT 1", &manager, &registry, Some(&executor), &pool)
            .await
            .unwrap();
        assert_eq!(*executor.0.lock().unwrap(), vec![Some((3, 7))]);
    }

    /// Regression: COUNT / MIN / MAX over a filter that matches nothing used
    /// to fail with "expected Int64 but found Null".
    #[tokio::test]
    async fn global_aggregate_over_filter_matching_nothing_returns_typed_nulls() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };

        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "o_orderkey",
                ArrowDataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let table = MemoryTable::new(vec![col("o_orderkey", DataType::Int64)], vec![batch]);
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("orders", Arc::new(table));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let catalog_manager = CatalogManager::new("memory", "default");
        catalog_manager.register_catalog("memory", catalog.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());

        let (_, batches) = execute_query(
            "SELECT count(*), min(o_orderkey), max(o_orderkey) FROM orders \
             WHERE o_orderkey > 99999999",
            &catalog_manager,
            &registry,
            None,
            &pool,
        )
        .await
        .unwrap();

        let rows: Vec<_> = batches.iter().filter(|b| b.num_rows() > 0).collect();
        assert_eq!(rows.len(), 1);
        let b = rows[0];
        assert_eq!(b.num_rows(), 1);
        let count = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(count.value(0), 0);
        for i in [1, 2] {
            assert_eq!(b.column(i).data_type(), &ArrowDataType::Int64);
            assert!(b.column(i).is_null(0));
        }
    }

    // -- End-to-end three-valued (Kleene) boolean logic -------------------

    /// Runs `sql` against a memory table `t(a INT NULL, b BOOLEAN NULL)` with
    /// rows (1, TRUE), (NULL, FALSE), (3, NULL), (NULL, NULL), (5, FALSE) and
    /// returns the first non-empty batch.
    async fn kleene_query(sql: &str) -> arrow::record_batch::RecordBatch {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::{BooleanArray, Int32Array};
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("a", arrow::datatypes::DataType::Int32, true),
            Field::new("b", arrow::datatypes::DataType::Boolean, true),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    None,
                    Some(3),
                    None,
                    Some(5),
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    None,
                    Some(false),
                ])),
            ],
        )
        .unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![col("a", DataType::Int32), col("b", DataType::Boolean)],
            vec![batch],
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));

        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .unwrap_or_else(|| panic!("no rows: {sql}"))
    }

    #[tokio::test]
    async fn where_is_null_or_uses_kleene_logic() {
        // Rows 1, 2, 4 qualify. Row 4 is `TRUE OR NULL` = TRUE (non-Kleene
        // OR returned NULL and dropped it). Row 3 is `FALSE OR NULL` = NULL.
        let batch = kleene_query("SELECT count(*) FROM t WHERE a IS NULL OR b").await;
        let n = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) should be Int64")
            .value(0);
        assert_eq!(n, 3);
    }

    #[tokio::test]
    async fn select_null_boolean_literals_use_kleene_logic() {
        use arrow::array::{Array, BooleanArray};
        let batch =
            kleene_query("SELECT NULL OR TRUE, NULL AND FALSE, NULL AND TRUE, NULL OR FALSE").await;
        let cell = |i: usize| -> Option<bool> {
            let c = batch.column(i);
            if c.is_null(0) {
                return None;
            }
            Some(
                c.as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap_or_else(|| panic!("column {i} is {:?}", c.data_type()))
                    .value(0),
            )
        };
        assert_eq!(cell(0), Some(true), "NULL OR TRUE");
        assert_eq!(cell(1), Some(false), "NULL AND FALSE");
        assert_eq!(cell(2), None, "NULL AND TRUE");
        assert_eq!(cell(3), None, "NULL OR FALSE");
    }

    #[tokio::test]
    async fn nested_loop_join_null_condition_does_not_match() {
        // a = (1, NULL, 3, NULL, 5): only (1,3), (1,5), (3,5) satisfy a < a.
        let count = |b: arrow::record_batch::RecordBatch| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };
        let inner = kleene_query("SELECT count(*) FROM t t1 JOIN t t2 ON t1.a < t2.a").await;
        assert_eq!(count(inner), 3);
        // Plus one NULL-extended row each for 5 and the two NULLs.
        let left = kleene_query("SELECT count(*) FROM t t1 LEFT JOIN t t2 ON t1.a < t2.a").await;
        assert_eq!(count(left), 6);
    }

    // -- End-to-end: comparisons with a NULL literal ----------------------

    /// Memory table `t(a INT NULL)` with rows 1, NULL, 3.
    fn null_cmp_memory_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            arrow::datatypes::DataType::Int32,
            true,
        )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(arrow::array::Int32Array::from(vec![
                Some(1),
                None,
                Some(3),
            ]))],
        )
        .unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![col("a", DataType::Int32)],
            vec![batch],
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let catalog_manager = CatalogManager::new("memory", "default");
        catalog_manager.register_catalog("memory", catalog);
        let registry = ConnectorRegistry::new();
        registry.register("memory", Arc::new(factory));
        (catalog_manager, registry)
    }

    async fn run_sql(
        sql: &str,
        cm: &CatalogManager,
        reg: &ConnectorRegistry,
    ) -> arrow::record_batch::RecordBatch {
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, cm, reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .unwrap_or_else(|| panic!("no rows: {sql}"))
    }

    #[tokio::test]
    async fn comparison_with_null_literal_is_unknown_not_folded() {
        use arrow::array::Array;
        let (cm, reg) = null_cmp_memory_env();
        // A comparison with NULL is NULL, so it never passes a WHERE clause.
        for pred in ["NULL = NULL", "NULL <> NULL", "NULL < NULL", "NULL >= NULL"] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            let batch = run_sql(&sql, &cm, &reg).await;
            let n = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count(*) should be Int64")
                .value(0);
            assert_eq!(n, 0, "{pred}");
        }
        let batch = run_sql("SELECT NULL = NULL, NULL <> NULL, 1 = 1", &cm, &reg).await;
        assert!(batch.column(0).is_null(0), "NULL = NULL");
        assert!(batch.column(1).is_null(0), "NULL <> NULL");
        assert!(!batch.column(2).is_null(0), "1 = 1");
    }

    fn count_of(batch: &arrow::record_batch::RecordBatch) -> i64 {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) should be Int64")
            .value(0)
    }

    #[tokio::test]
    async fn untyped_null_operand_coerces_end_to_end() {
        use arrow::array::Array;
        let (cm, reg) = null_cmp_memory_env();
        let batch = run_sql("SELECT 1 = NULL, NULL < 2, 1 + NULL", &cm, &reg).await;
        for i in 0..3 {
            assert!(batch.column(i).is_null(0), "column {i}");
        }
        // t.a is (1, NULL, 3).
        for (pred, expected) in [
            ("a = NULL", 0),
            ("NULL <> a", 0),
            ("a + NULL > 1", 0),
            ("a IN (1, NULL)", 1),
            ("a BETWEEN 0 AND NULL", 0),
            ("a IS NULL", 1),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            assert_eq!(
                count_of(&run_sql(&sql, &cm, &reg).await),
                expected,
                "{pred}"
            );
        }
        let batch = run_sql(
            "SELECT CASE WHEN a = 1 THEN a ELSE NULL END, COALESCE(NULL, a) FROM t",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(batch.column(0).null_count(), 2);
        assert_eq!(batch.column(1).null_count(), 1);
    }

    /// `count(*)` reads no column, so column pruning drops every column a
    /// branch carries. Each branch must still report its row count, also
    /// when it starts from a constant `SELECT` (an empty-schema `OneRow`).
    #[tokio::test]
    async fn count_star_keeps_row_count_when_no_column_is_read() {
        let (cm, reg) = null_cmp_memory_env();
        // t.a is (1, NULL, 3).
        for (sql, expected) in [
            ("SELECT count(*) FROM t", 3),
            ("SELECT count(*) FROM (SELECT a + 1 AS b FROM t) s", 3),
            ("SELECT count(*)", 1),
            ("SELECT count(*) FROM (SELECT 1 AS x) s", 1),
            ("SELECT count(*) FROM (SELECT 1 AS x) s WHERE 1 = 1", 1),
            (
                "SELECT count(*) FROM (SELECT 1 AS x) a CROSS JOIN (SELECT 2 AS y) b",
                1,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 3) a \
                 CROSS JOIN (SELECT 2 AS y) b",
                2,
            ),
            ("SELECT count(*) FROM t CROSS JOIN (SELECT 1 AS x) s", 3),
            ("SELECT count(*) FROM (SELECT 1 AS x) s CROSS JOIN t", 3),
            (
                "SELECT count(*) FROM t JOIN (SELECT 1 AS x) s ON t.a = s.x",
                1,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) s",
                3,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 2) a \
                 CROSS JOIN (SELECT 1 AS y UNION ALL SELECT 2 UNION ALL SELECT 3) b",
                6,
            ),
            // Unmatched left rows are NULL-extended: 1 matches, NULL and 3 do not.
            (
                "SELECT count(*) FROM t LEFT JOIN (SELECT 1 AS x) s ON t.a = s.x",
                3,
            ),
            ("SELECT count(*) FROM t t1 LEFT JOIN t t2 ON t1.a > t2.a", 3),
        ] {
            assert_eq!(count_of(&run_sql(sql, &cm, &reg).await), expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn overflowing_constant_expression_errors_instead_of_panicking() {
        let (cm, reg) = null_cmp_memory_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        use arneb_common::error::DataErrorKind;
        for (sql, expected) in [
            (
                "SELECT 9223372036854775807 + 1",
                DataErrorKind::NumericValueOutOfRange,
            ),
            (
                "SELECT 9223372036854775807 * 2",
                DataErrorKind::NumericValueOutOfRange,
            ),
            ("SELECT 1 / 0", DataErrorKind::DivisionByZero),
        ] {
            let err = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected an error: {sql}"));
            match err {
                ArnebError::Execution(ExecutionError::Data { kind, .. }) => {
                    assert_eq!(kind, expected, "{sql}")
                }
                other => panic!("{sql}: expected a data error, got {other:?}"),
            }
        }
    }

    // -- End-to-end: aggregate result types (Trino semantics) -------------

    /// Memory table `t(i BIGINT, d DECIMAL(15,2), f DOUBLE, dt DATE,
    /// ts TIMESTAMP)` with three rows over two `dt` / `ts` / `d` groups.
    fn agg_types_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_common::types::TimeUnit;
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::{Date32Array, Decimal128Array, Float64Array, TimestampMicrosecondArray};
        let cols = vec![
            col("i", DataType::Int64),
            col(
                "d",
                DataType::Decimal128 {
                    precision: 15,
                    scale: 2,
                },
            ),
            col("f", DataType::Float64),
            col("dt", DataType::Date32),
            col(
                "ts",
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                },
            ),
        ];
        let arrow_schema = Arc::new(Schema::new(
            cols.iter().cloned().map(Field::from).collect::<Vec<_>>(),
        ));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 4])),
                Arc::new(
                    Decimal128Array::from(vec![100, 100, 450])
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
                Arc::new(Float64Array::from(vec![1.5, 2.5, 4.0])),
                Arc::new(Date32Array::from(vec![10, 10, 20])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000, 1_000, 2_000])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    fn decimal_cell(batch: &arrow::record_batch::RecordBatch, i: usize) -> (i128, u8, i8) {
        let a = batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap_or_else(|| panic!("column {i} is {:?}", batch.column(i).data_type()));
        (a.value(0), a.precision(), a.scale())
    }

    fn f64_cell(batch: &arrow::record_batch::RecordBatch, i: usize) -> f64 {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap_or_else(|| panic!("column {i} is {:?}", batch.column(i).data_type()))
            .value(0)
    }

    /// AVG(integer) / AVG(double) are DOUBLE; AVG(DECIMAL(p,s)) is an exact
    /// DECIMAL(p,s). Used to fail: planner said Int64 / executor gave Float64.
    #[tokio::test]
    async fn avg_result_types_match_trino() {
        let (cm, reg) = agg_types_env();
        let b = run_sql("SELECT avg(i), avg(d), avg(f) FROM t", &cm, &reg).await;
        assert!((f64_cell(&b, 0) - 7.0 / 3.0).abs() < 1e-12);
        // (1.00 + 1.00 + 4.50) / 3 = 2.1666.. -> 2.17
        assert_eq!(decimal_cell(&b, 1), (217, 15, 2));
        assert!((f64_cell(&b, 2) - 8.0 / 3.0).abs() < 1e-12);
    }

    /// SUM(DECIMAL(p,s)) is DECIMAL(38,s) on both the planner and executor.
    #[tokio::test]
    async fn sum_decimal_is_decimal_38() {
        let (cm, reg) = agg_types_env();
        let b = run_sql(
            "SELECT sum(i), sum(d), sum(CAST(i AS DECIMAL(15,2))), sum(f) FROM t",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.value(0), 7);
        assert_eq!(decimal_cell(&b, 1), (650, 38, 2));
        assert_eq!(decimal_cell(&b, 2), (700, 38, 2));
        assert_eq!(f64_cell(&b, 3), 8.0);
    }

    /// DISTINCT aggregates grouped by DECIMAL and TIMESTAMP keys.
    #[tokio::test]
    async fn distinct_aggregate_groups_by_decimal_and_timestamp() {
        let (cm, reg) = agg_types_env();
        let b = run_sql(
            "SELECT d, ts, count(DISTINCT i) FROM t GROUP BY d, ts ORDER BY d",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(b.num_rows(), 2);
        let counts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(counts.values(), &[2, 1]);
    }

    // -- End-to-end: decimal arithmetic result types (Trino semantics) ----

    /// Memory table `t(p, disc, tax, qty DECIMAL(15,2), i BIGINT)`, the
    /// TPC-H lineitem types, with rows (1000.00, 0.05, 0.08, 17.00, 1) and
    /// (2500.50, 0.10, 0.02, 36.00, 2).
    fn decimal_arith_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::Decimal128Array;
        let dec = DataType::Decimal128 {
            precision: 15,
            scale: 2,
        };
        let cols = vec![
            col("p", dec.clone()),
            col("disc", dec.clone()),
            col("tax", dec.clone()),
            col("qty", dec),
            col("i", DataType::Int64),
        ];
        let arrow_schema = Arc::new(Schema::new(
            cols.iter().cloned().map(Field::from).collect::<Vec<_>>(),
        ));
        let d = |v: Vec<i128>| -> arrow::array::ArrayRef {
            Arc::new(
                Decimal128Array::from(v)
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            )
        };
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                d(vec![100_000, 250_050]),
                d(vec![5, 10]),
                d(vec![8, 2]),
                d(vec![1_700, 3_600]),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        // `u` is read only from subqueries in the scalar-subquery tests.
        let u_cols = vec![col("k", DataType::Int64)];
        let u_batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::from(u_cols[0].clone())])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        schema.register_table("u", Arc::new(MemoryTable::new(u_cols, vec![u_batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// TPC-H Q1 expressions on DECIMAL(15,2). Used to fail with
    /// "arithmetic_op received mismatched types Decimal128(21, 2) vs
    /// Decimal128(22, 2)".
    #[tokio::test]
    async fn decimal_q1_expressions_have_trino_types() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT p * (1 - disc), p * (1 - disc) * (1 + tax) FROM t WHERE i = 1",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (9_500_000, 31, 4)); // 950.0000
        assert_eq!(decimal_cell(&b, 1), (1_026_000_000, 38, 6)); // 1026.000000

        let b = run_sql(
            "SELECT sum(p * (1 - disc)), avg(p * (1 - disc)), \
             sum(p * (1 - disc) * (1 + tax)) FROM t",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (32_004_500, 38, 4)); // 950 + 2250.45
        assert_eq!(decimal_cell(&b, 1), (16_002_250, 31, 4));
        assert_eq!(decimal_cell(&b, 2), (3_321_459_000, 38, 6)); // 1026 + 2295.459
    }

    #[tokio::test]
    async fn decimal_with_integer_and_division() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT qty + i, qty + 1, qty * 2, p / qty, disc / 3, p % 7 FROM t WHERE i = 1",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (1_800, 22, 2)); // BIGINT -> DECIMAL(19,0)
        assert_eq!(decimal_cell(&b, 1), (1_800, 16, 2)); // literal -> DECIMAL(10,0)
        assert_eq!(decimal_cell(&b, 2), (3_400, 25, 2));
        // 58.823529411764705882|35 (Trino: DECIMAL(33,18))
        assert_eq!(decimal_cell(&b, 3), (58_823_529_411_764_705_882, 33, 18));
        // 0.0166666666666|66 rounds half up (Trino: DECIMAL(26,13))
        assert_eq!(decimal_cell(&b, 4), (166_666_666_667, 26, 13));
        assert_eq!(decimal_cell(&b, 5), (600, 12, 2)); // 1000.00 % 7
    }

    /// TPC-H Q22 shape: a DECIMAL scalar subquery used to come back as a
    /// Utf8 literal ("compare_op received mismatched types Decimal128 vs Utf8").
    #[tokio::test]
    async fn decimal_scalar_subquery_stays_decimal() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t WHERE p > (SELECT avg(p) FROM t)",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// Standalone (no workers): a scalar subquery over a table the outer
    /// query does not scan still gets that table's data source.
    #[tokio::test]
    async fn scalar_subquery_over_a_table_only_it_reads() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t WHERE i < (SELECT count(*) FROM u) - 2",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// TPC-H Q11 shape: a scalar subquery nested inside another one's
    /// expression, resolved without workers.
    #[tokio::test]
    async fn nested_scalar_subquery_is_resolved_locally() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t \
             WHERE i >= (SELECT max(k) / (SELECT count(*) FROM u) FROM u) + 1",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// The full TPC-H Q11 shape: the nested subquery sits under a HAVING
    /// threshold built from an aggregate.
    #[tokio::test]
    async fn q11_shaped_having_with_nested_scalar_subquery() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT i, sum(p * qty) AS v FROM t GROUP BY i \
             HAVING sum(p * qty) > (SELECT sum(p * qty) / (SELECT count(*) FROM u) FROM t) \
             ORDER BY v DESC",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.values(), &[2]);
    }

    /// TPC-H Q15 shape: the CTE self-MAX is rewritten to a window MAX, which
    /// used to read every DECIMAL as 0.0 and so kept every row.
    #[tokio::test]
    async fn decimal_cte_max_rewrite_keeps_only_the_max_row() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "WITH r AS (SELECT i, p FROM t) \
             SELECT i FROM r WHERE p >= (SELECT MAX(p) - 0.01 FROM r)",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.values(), &[2]);
    }

    // -- End-to-end: decimal literals are DECIMAL(p,s) (Trino) -----------

    #[tokio::test]
    async fn decimal_literal_is_decimal() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql("SELECT 1.5, 0.05, 1e3, -0.05", &cm, &reg).await;
        assert_eq!(decimal_cell(&b, 0), (15, 2, 1));
        assert_eq!(decimal_cell(&b, 1), (5, 2, 2));
        assert_eq!(f64_cell(&b, 2), 1000.0);
        assert_eq!(decimal_cell(&b, 3), (-5, 2, 2));
    }

    /// TPC-H Q14 (`100.00 * sum(..)`) and Q17 (`sum(..) / 7.0`) shapes are
    /// exact on DECIMAL data, with Trino's result types.
    #[tokio::test]
    async fn decimal_literal_q14_q17_shapes_are_exact() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT 100.00 * sum(p * (1 - disc)), sum(p) / 7.0, \
             100.00 * sum(p * (1 - disc)) / sum(p) FROM t",
            &cm,
            &reg,
        )
        .await;
        // 100.00 * 3200.4500 = 320045.000000
        assert_eq!(decimal_cell(&b, 0), (320_045_000_000, 38, 6));
        // 3500.50 / 7.0 = 500.07142857.. (Trino: DECIMAL(38,6))
        assert_eq!(decimal_cell(&b, 1), (500_071_429, 38, 6));
        // 320045.000000 / 3500.50 = 91.428367376...
        let (v, _, s) = decimal_cell(&b, 2);
        assert_eq!((v, s), (91_428_367, 6));
    }

    /// DECIMAL op DOUBLE is DOUBLE (Trino), so a decimal literal against a
    /// DOUBLE column keeps DOUBLE semantics; comparisons work on both types.
    #[tokio::test]
    async fn decimal_literal_with_double_and_decimal_columns() {
        let (cm, reg) = agg_types_env();
        let b = run_sql("SELECT f * 0.5, f + 0.25 FROM t WHERE i = 1", &cm, &reg).await;
        assert_eq!(f64_cell(&b, 0), 0.75);
        assert_eq!(f64_cell(&b, 1), 1.75);
        for (pred, want) in [
            ("f BETWEEN 1.5 AND 2.5", 2),
            ("f > 2.49", 2),
            ("d BETWEEN 1.00 AND 1.0", 2),
            ("d BETWEEN 0.5 AND 4.495", 2),
            ("d = 4.5", 1),
            ("d > 1", 1),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            assert_eq!(count_of(&run_sql(&sql, &cm, &reg).await), want, "{pred}");
        }
        let b = run_sql(
            "SELECT CAST('1.5' AS DECIMAL(3,1)), CAST('1.5' AS DOUBLE)",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (15, 3, 1));
        assert_eq!(f64_cell(&b, 1), 1.5);
    }

    #[tokio::test]
    async fn decimal_overflow_is_an_error() {
        let (cm, reg) = decimal_arith_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let sql =
            "SELECT CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2)) + p FROM t";
        let err = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("too large"), "{err}");
    }

    // -- End-to-end: SQL window functions (issue #104) --------------------

    /// Memory table `w(id BIGINT, grp VARCHAR NULL, v BIGINT NULL)`:
    /// (1,a,10) (2,a,20) (3,a,20) (4,b,5) (5,b,NULL) (6,NULL,7) — ties on
    /// `v` within `a`, a NULL `v`, and a NULL partition key.
    fn window_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::StringArray;
        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", ArrowDataType::Int64, false),
                Field::new("grp", ArrowDataType::Utf8, true),
                Field::new("v", ArrowDataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("b"),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(20),
                    Some(5),
                    None,
                    Some(7),
                ])),
            ],
        )
        .unwrap();
        let table = MemoryTable::new(
            vec![
                col("id", DataType::Int64),
                col("grp", DataType::Utf8),
                col("v", DataType::Int64),
            ],
            vec![batch],
        );
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("w", Arc::new(table));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog.clone());
        let reg = ConnectorRegistry::new();
        reg.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        (cm, reg)
    }

    /// Runs `sql` against [`window_env`] and renders every cell as a string
    /// (`NULL` for nulls), checking the declared plan schema agrees with the
    /// produced batch types.
    async fn window_rows(sql: &str) -> Vec<Vec<String>> {
        use arrow::array::Array;
        use arrow::util::display::array_value_to_string;
        let (cm, reg) = window_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (plan, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        let declared: Vec<ArrowDataType> = plan
            .schema()
            .iter()
            .map(|c| c.data_type.clone().into())
            .collect();
        let mut rows = Vec::new();
        for b in batches.iter().filter(|b| b.num_rows() > 0) {
            let produced: Vec<ArrowDataType> =
                b.columns().iter().map(|c| c.data_type().clone()).collect();
            assert_eq!(declared, produced, "declared vs produced types: {sql}");
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| {
                            if c.is_null(r) {
                                "NULL".to_string()
                            } else {
                                array_value_to_string(c, r).unwrap()
                            }
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    fn rows(expected: &[&[&str]]) -> Vec<Vec<String>> {
        expected
            .iter()
            .map(|r| r.iter().map(|c| c.to_string()).collect())
            .collect()
    }

    #[tokio::test]
    async fn window_ranking_functions_without_partition() {
        // v ascending, NULLS LAST: 5(id4) 7(id6) 10(id1) 20(id2) 20(id3) NULL(id5).
        let got = window_rows(
            "SELECT id, row_number() OVER (ORDER BY v, id), rank() OVER (ORDER BY v), \
             dense_rank() OVER (ORDER BY v) FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "3", "3", "3"],
                &["2", "4", "4", "4"],
                &["3", "5", "4", "4"],
                &["4", "1", "1", "1"],
                &["5", "6", "6", "5"],
                &["6", "2", "2", "2"],
            ])
        );
    }

    #[tokio::test]
    async fn window_ranking_functions_with_partition() {
        let got = window_rows(
            "SELECT id, row_number() OVER (PARTITION BY grp ORDER BY v, id) AS rn, \
             rank() OVER (PARTITION BY grp ORDER BY v) AS r, \
             dense_rank() OVER (PARTITION BY grp ORDER BY v DESC) AS dr \
             FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "1", "1", "2"],
                &["2", "2", "2", "1"],
                &["3", "3", "2", "1"],
                &["4", "1", "1", "1"],
                &["5", "2", "2", "2"],
                &["6", "1", "1", "1"],
            ])
        );
    }

    #[tokio::test]
    async fn window_running_aggregates_include_peers() {
        // Default frame with ORDER BY is RANGE UNBOUNDED PRECEDING .. CURRENT
        // ROW: the tied v=20 rows (and the NULL peer group) share one value.
        // sum(bigint) is BIGINT, as in Trino and the GROUP BY form.
        let got = window_rows(
            "SELECT id, sum(v) OVER (ORDER BY v), count(v) OVER (ORDER BY v), \
             count(*) OVER (ORDER BY v) FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "22", "3", "3"],
                &["2", "62", "5", "5"],
                &["3", "62", "5", "5"],
                &["4", "5", "1", "1"],
                &["5", "62", "5", "6"],
                &["6", "12", "2", "2"],
            ])
        );
    }

    #[tokio::test]
    async fn window_aggregates_without_order_cover_whole_partition() {
        let got = window_rows(
            "SELECT id, sum(v) OVER (PARTITION BY grp), max(v) OVER (PARTITION BY grp), \
             count(*) OVER () FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "50", "20", "6"],
                &["2", "50", "20", "6"],
                &["3", "50", "20", "6"],
                &["4", "5", "5", "6"],
                &["5", "5", "5", "6"],
                &["6", "7", "7", "6"],
            ])
        );
    }

    #[tokio::test]
    async fn window_two_specs_and_expression_over_window() {
        let got = window_rows(
            "SELECT id, row_number() OVER (ORDER BY id DESC) * 10 AS x, \
             sum(v) OVER (PARTITION BY grp) AS s FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "60", "50"],
                &["2", "50", "50"],
                &["3", "40", "50"],
                &["4", "30", "5"],
                &["5", "20", "5"],
                &["6", "10", "7"],
            ])
        );
    }

    #[tokio::test]
    async fn window_with_where_order_by_and_limit() {
        // WHERE runs before the window: ids 1..5, v DESC NULLS LAST =
        // 20(id2) 20(id3) 10(id1) 5(id4) NULL(id5).
        let got = window_rows(
            "SELECT id, rank() OVER (ORDER BY v DESC) AS r FROM w WHERE id <= 5 \
             ORDER BY r, id LIMIT 3",
        )
        .await;
        assert_eq!(got, rows(&[&["2", "1"], &["3", "1"], &["1", "3"]]));

        // ORDER BY the window call itself (unaliased in the select list).
        let got = window_rows(
            "SELECT id, rank() OVER (ORDER BY v DESC) FROM w WHERE id <= 5 \
             ORDER BY rank() OVER (ORDER BY v DESC) DESC, id LIMIT 2",
        )
        .await;
        assert_eq!(got, rows(&[&["5", "5"], &["4", "4"]]));
    }

    #[tokio::test]
    async fn window_over_aggregate_with_group_by() {
        // Group sums: a=50, b=5, NULL=7.
        let got = window_rows(
            "SELECT grp, sum(v) AS s, rank() OVER (ORDER BY sum(v) DESC) AS r \
             FROM w GROUP BY grp ORDER BY grp",
        )
        .await;
        assert_eq!(
            got,
            rows(&[&["a", "50", "1"], &["b", "5", "3"], &["NULL", "7", "2"]])
        );
    }

    #[tokio::test]
    async fn window_filtered_in_outer_query() {
        let got = window_rows(
            "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id DESC) \
             AS rn FROM w) t WHERE rn = 1 ORDER BY id",
        )
        .await;
        assert_eq!(got, rows(&[&["3"], &["5"], &["6"]]));
    }

    #[tokio::test]
    async fn window_with_wildcard_expands_only_table_columns() {
        let got = window_rows(
            "SELECT *, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn FROM w \
             WHERE id >= 4 ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["4", "b", "5", "1"],
                &["5", "b", "NULL", "2"],
                &["6", "NULL", "7", "1"],
            ])
        );
    }

    #[tokio::test]
    async fn window_unsupported_shapes_error_clearly() {
        let (cm, reg) = window_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        for (sql, needle) in [
            (
                "SELECT sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w",
                "window frame",
            ),
            ("SELECT lag(v) OVER (ORDER BY id) FROM w", "not supported"),
            ("SELECT id FROM w WHERE row_number() OVER () > 1", "window"),
        ] {
            let err = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected an error: {sql}"));
            let msg = err.to_string();
            assert!(msg.contains(needle), "{sql}: {msg}");
        }
    }

    // -- End-to-end: SELECT DISTINCT and ORDER BY / GROUP BY ordinals -----

    /// `nation(n_nationkey, n_name, n_regionkey)`: 10 rows split over two
    /// batches in non-sorted order. Rows per region: 0→2, 1→3, 2→2, 3→2, 4→1.
    fn nation_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::StringArray;
        let rows: [(i64, &str, i64); 10] = [
            (9, "INDONESIA", 2),
            (3, "CANADA", 1),
            (0, "ALGERIA", 0),
            (6, "FRANCE", 3),
            (1, "ARGENTINA", 1),
            (8, "INDIA", 2),
            (4, "EGYPT", 4),
            (2, "BRAZIL", 1),
            (7, "GERMANY", 3),
            (5, "ETHIOPIA", 0),
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("n_nationkey", ArrowDataType::Int64, false),
            Field::new("n_name", ArrowDataType::Utf8, false),
            Field::new("n_regionkey", ArrowDataType::Int64, false),
        ]));
        let batches = rows
            .chunks(5)
            .map(|chunk| {
                arrow::record_batch::RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.0))),
                        Arc::new(StringArray::from_iter_values(chunk.iter().map(|r| r.1))),
                        Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.2))),
                    ],
                )
                .unwrap()
            })
            .collect();
        let table = Arc::new(MemoryTable::new(
            vec![
                col("n_nationkey", DataType::Int64),
                col("n_name", DataType::Utf8),
                col("n_regionkey", DataType::Int64),
            ],
            batches,
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("nation", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// Runs `sql` against [`nation_env`]; each row is its cells joined by `|`.
    async fn nation_rows(sql: &str) -> Result<Vec<String>, String> {
        use arrow::util::display::ArrayFormatter;
        let (cm, reg) = nation_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .map_err(|e| e.to_string())?;
        let opts = arrow::util::display::FormatOptions::default().with_null("NULL");
        let mut out = Vec::new();
        for b in &batches {
            let fmts: Vec<_> = b
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
                .collect();
            for r in 0..b.num_rows() {
                let cells: Vec<String> = fmts.iter().map(|f| f.value(r).to_string()).collect();
                out.push(cells.join("|"));
            }
        }
        Ok(out)
    }

    async fn assert_rows(sql: &str, expected: &[&str]) {
        let rows = nation_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        assert_eq!(rows, expected, "{sql}");
    }

    async fn assert_query_error(sql: &str, needle: &str) {
        let err = nation_rows(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected an error: {sql}"));
        assert!(err.contains(needle), "{sql}: {err}");
    }

    #[tokio::test]
    async fn select_distinct_removes_duplicates() {
        let mut rows = nation_rows("SELECT DISTINCT n_regionkey FROM nation")
            .await
            .unwrap();
        rows.sort();
        assert_eq!(rows, ["0", "1", "2", "3", "4"]);
        assert_rows(
            "SELECT count(*) FROM (SELECT DISTINCT n_regionkey FROM nation) t",
            &["5"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT n_regionkey, n_regionkey * 10 AS r10 FROM nation ORDER BY r10",
            &["0|0", "1|10", "2|20", "3|30", "4|40"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT n_regionkey FROM nation ORDER BY n_regionkey DESC LIMIT 2",
            &["4", "3"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT NULLIF(n_regionkey, 0) AS r FROM nation ORDER BY 1 DESC NULLS FIRST",
            &["NULL", "4", "3", "2", "1"],
        )
        .await;
        // DISTINCT over a GROUP BY result.
        assert_rows(
            "SELECT DISTINCT count(*) FROM nation GROUP BY n_regionkey ORDER BY 1",
            &["1", "2", "3"],
        )
        .await;
    }

    #[tokio::test]
    async fn select_distinct_rejects_order_by_outside_select_list_and_distinct_on() {
        assert_query_error(
            "SELECT DISTINCT n_regionkey FROM nation ORDER BY n_name",
            "ORDER BY expressions must appear in select list",
        )
        .await;
        assert_query_error(
            "SELECT DISTINCT ON (n_regionkey) n_name FROM nation",
            "DISTINCT ON",
        )
        .await;
    }

    #[tokio::test]
    async fn union_distinct_dedups_and_sorts_by_ordinal() {
        assert_rows(
            "SELECT n_regionkey FROM nation UNION SELECT n_regionkey FROM nation ORDER BY 1",
            &["0", "1", "2", "3", "4"],
        )
        .await;
        assert_rows(
            "SELECT n_name FROM nation WHERE n_regionkey = 1 \
             UNION ALL SELECT n_name FROM nation WHERE n_regionkey = 0 ORDER BY 1 DESC",
            &["ETHIOPIA", "CANADA", "BRAZIL", "ARGENTINA", "ALGERIA"],
        )
        .await;
    }

    #[tokio::test]
    async fn order_by_ordinal_sorts_by_select_list_position() {
        assert_rows(
            "SELECT n_name FROM nation ORDER BY 1 LIMIT 3",
            &["ALGERIA", "ARGENTINA", "BRAZIL"],
        )
        .await;
        assert_rows(
            "SELECT n_name, n_regionkey FROM nation ORDER BY 2 DESC, n_name LIMIT 4",
            &["EGYPT|4", "FRANCE|3", "GERMANY|3", "INDIA|2"],
        )
        .await;
        assert_rows(
            "SELECT n_regionkey, count(*) AS c FROM nation GROUP BY n_regionkey \
             ORDER BY 2 DESC, 1 LIMIT 3",
            &["1|3", "0|2", "2|2"],
        )
        .await;
        for sql in [
            "SELECT n_name FROM nation ORDER BY 0",
            "SELECT n_name FROM nation ORDER BY 2",
        ] {
            assert_query_error(sql, "ORDER BY position").await;
        }
    }

    #[tokio::test]
    async fn group_by_ordinal_groups_by_select_list_position() {
        assert_rows(
            "SELECT n_regionkey, count(*) FROM nation GROUP BY 1 ORDER BY 1",
            &["0|2", "1|3", "2|2", "3|2", "4|1"],
        )
        .await;
        assert_rows(
            "SELECT n_regionkey * 10 AS r, count(*) FROM nation GROUP BY 1 ORDER BY r DESC LIMIT 2",
            &["40|1", "30|2"],
        )
        .await;
        assert_query_error(
            "SELECT n_regionkey FROM nation GROUP BY 2",
            "GROUP BY position",
        )
        .await;
    }

    // ---- CHAR(n) padding on the streamed (row_cap) paths ----
    //
    // The agent API and MCP tools take a capped query's batches through a
    // `BatchSink`. Those batches must be blank-padded like the collected
    // ones, or clients get unpadded values labeled char(n).

    fn char_catalog() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        let cols = vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "cat".to_string(),
                data_type: DataType::Char(10),
                nullable: true,
            },
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", arrow::datatypes::DataType::Int64, false),
            Field::new("cat", arrow::datatypes::DataType::Utf8, true),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec![Some("Books"), None])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// An unpadded one-column `cat` batch, as a worker's root stage sends it.
    fn unpadded_cat_batch(value: &str) -> arrow::record_batch::RecordBatch {
        arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "cat",
                arrow::datatypes::DataType::Utf8,
                true,
            )])),
            vec![Arc::new(arrow::array::StringArray::from(vec![Some(value)]))],
        )
        .unwrap()
    }

    /// Every non-null `cat` value the sink received, in order.
    fn sink_cats(sink: &[arrow::record_batch::RecordBatch]) -> Vec<String> {
        use arrow::array::AsArray;
        sink.iter()
            .flat_map(|b| {
                let col =
                    arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
                col.as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn run_capped(
        sql: &str,
        executor: Option<&dyn DistributedExecutor>,
    ) -> Vec<arrow::record_batch::RecordBatch> {
        let (cm, reg) = char_catalog();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let mut sink: Vec<arrow::record_batch::RecordBatch> = Vec::new();
        let (_plan, batches) = execute_query_capped(
            sql,
            &cm,
            &reg,
            executor,
            &pool,
            None,
            Some(RowCap {
                rows: 10,
                sink: &mut sink,
            }),
        )
        .await
        .unwrap();
        assert!(
            batches.is_empty(),
            "a capped query returns its rows through the sink"
        );
        sink
    }

    #[tokio::test]
    async fn capped_local_query_pads_the_char_values_it_streams() {
        let sink = run_capped("SELECT cat FROM t ORDER BY id", None).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    #[tokio::test]
    async fn capped_distributed_query_pads_the_char_values_it_streams() {
        let executor = MockDistributedExecutor {
            batches: vec![unpadded_cat_batch("Books")],
            calls: AtomicUsize::new(0),
        };
        let sink = run_capped("SELECT cat FROM t", Some(&executor)).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    /// A distributed run retried after a lost worker resets the sink; the
    /// reset must reach the caller's sink through any padding in between,
    /// so the first run's rows are dropped and the re-run's are padded.
    #[tokio::test]
    async fn capped_distributed_retry_drops_the_first_run_and_pads_the_rerun() {
        struct Retrying;
        #[async_trait]
        impl DistributedExecutor for Retrying {
            async fn execute(
                &self,
                _plan: LogicalPlan,
                _exec_ctx: &ExecutionContext,
            ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
                unreachable!("a capped query streams through execute_into")
            }
            async fn execute_into(
                &self,
                _plan: LogicalPlan,
                _exec_ctx: &ExecutionContext,
                sink: &mut dyn BatchSink,
            ) -> Result<(), ArnebError> {
                sink.push(unpadded_cat_batch("Music"));
                sink.reset();
                sink.push(unpadded_cat_batch("Books"));
                Ok(())
            }
            fn has_workers(&self) -> bool {
                true
            }
        }
        let sink = run_capped("SELECT cat FROM t", Some(&Retrying)).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    // -- `$N` parameter binding --

    #[test]
    fn bind_parameters_substitutes_each_placeholder_once() {
        let params = ["'x'".to_string(), "2".to_string()];
        assert_eq!(
            bind_parameters("SELECT $1, $2, $1", &params),
            "SELECT 'x', 2, 'x'"
        );
    }

    /// A parameter value is never rescanned: a value that contains `$1`
    /// stays inside its literal, so a quote in another parameter cannot
    /// close that literal and inject SQL.
    #[test]
    fn a_parameter_value_containing_a_placeholder_is_not_rebound() {
        let params = ["'''); DROP TABLE t; --'".to_string(), "'$1'".to_string()];
        let bound = bind_parameters("SELECT * FROM t WHERE a = $1 AND b = $2", &params);
        assert_eq!(
            bound,
            "SELECT * FROM t WHERE a = '''); DROP TABLE t; --' AND b = '$1'"
        );
        let Ok(ast::Statement::Query { .. }) = arneb_sql_parser::parse(&bound) else {
            panic!("bound SQL must stay a single query: {bound}");
        };
    }

    #[test]
    fn placeholders_inside_quotes_and_comments_are_left_alone() {
        let params = ["1".to_string()];
        assert_eq!(
            bind_parameters("SELECT '$1' AS \"$1\" -- $1\n , $1", &params),
            "SELECT '$1' AS \"$1\" -- $1\n , 1"
        );
    }

    #[test]
    fn a_placeholder_beyond_the_parameters_is_left_for_the_parser() {
        let params = ["1".to_string()];
        assert_eq!(bind_parameters("SELECT $1, $2", &params), "SELECT 1, $2");
        assert_eq!(bind_parameters("SELECT $0", &params), "SELECT $0");
        assert_eq!(bind_parameters("SELECT $10", &params), "SELECT $10");
    }

    #[test]
    fn sql_that_does_not_tokenize_is_returned_unchanged() {
        let params = ["1".to_string()];
        assert_eq!(bind_parameters("SELECT '$1", &params), "SELECT '$1");
    }

    /// Inner joins after a LEFT JOIN, over keys with duplicates and NULLs,
    /// answer as the SQL says wherever the planner places them.
    mod inner_joins_after_a_left_join {
        use super::*;

        /// `fact(k, x)` LEFT JOIN `ret(k, v)` on `k`, then `dim(x, t)` on `x`.
        /// `ret` has two rows for key 1, none for 2 and 4, and a NULL key;
        /// `dim` has two rows for x = 100 and none for 200.
        fn env() -> (CatalogManager, ConnectorRegistry) {
            use arneb_connectors::memory::{
                MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
            };
            fn table(names: &[&str], columns: Vec<Vec<Option<i32>>>) -> Arc<MemoryTable> {
                let fields: Vec<_> = names
                    .iter()
                    .map(|n| Field::new(*n, arrow::datatypes::DataType::Int32, true))
                    .collect();
                let arrays: Vec<arrow::array::ArrayRef> = columns
                    .into_iter()
                    .map(|c| Arc::new(arrow::array::Int32Array::from(c)) as _)
                    .collect();
                let batch = arrow::record_batch::RecordBatch::try_new(
                    Arc::new(Schema::new(fields)),
                    arrays,
                )
                .unwrap();
                Arc::new(MemoryTable::new(
                    names.iter().map(|n| col(n, DataType::Int32)).collect(),
                    vec![batch],
                ))
            }
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "fact",
                table(
                    &["k", "x"],
                    vec![
                        vec![Some(1), Some(2), Some(3), None, Some(4)],
                        vec![Some(100), Some(200), Some(300), Some(400), Some(500)],
                    ],
                ),
            );
            schema.register_table(
                "ret",
                table(
                    &["k", "v"],
                    vec![
                        vec![Some(1), Some(1), Some(3), None, Some(5)],
                        vec![Some(10), Some(11), Some(30), Some(99), Some(50)],
                    ],
                ),
            );
            schema.register_table(
                "dim",
                table(
                    &["x", "t"],
                    vec![
                        vec![
                            Some(100),
                            Some(100),
                            Some(300),
                            Some(400),
                            Some(500),
                            Some(999),
                        ],
                        vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(9)],
                    ],
                ),
            );
            let catalog = Arc::new(MemoryCatalog::new());
            catalog.register_schema("default", schema);
            let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
            let catalog_manager = CatalogManager::new("memory", "default");
            catalog_manager.register_catalog("memory", catalog);
            let registry = ConnectorRegistry::new();
            registry.register("memory", Arc::new(factory));
            (catalog_manager, registry)
        }

        const LEFT: &str = "fact LEFT JOIN ret ON fact.k = ret.k";

        /// Every cell of the result as a string, `NULL` for nulls.
        async fn cells(sql: &str) -> Vec<Vec<String>> {
            use arrow::array::Array;
            use arrow::util::display::array_value_to_string;
            let (cm, reg) = env();
            let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
                Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
            let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
            let mut rows = Vec::new();
            for b in batches.iter().filter(|b| b.num_rows() > 0) {
                for r in 0..b.num_rows() {
                    rows.push(
                        b.columns()
                            .iter()
                            .map(|c| {
                                if c.is_null(r) {
                                    "NULL".to_string()
                                } else {
                                    array_value_to_string(c, r).unwrap()
                                }
                            })
                            .collect(),
                    );
                }
            }
            rows
        }

        fn expect(rows: &[&[&str]]) -> Vec<Vec<String>> {
            rows.iter()
                .map(|r| r.iter().map(|c| c.to_string()).collect())
                .collect()
        }

        /// Key 1 has two `ret` rows and x = 100 two `dim` rows: four rows.
        /// x = 200 has no `dim` row; 300, 400 (NULL key) and 500 one each.
        #[tokio::test]
        async fn a_join_on_the_preserved_side_keeps_every_combination() {
            let sql =
                format!("SELECT count(*), count(ret.k) FROM {LEFT} JOIN dim ON fact.x = dim.x");
            assert_eq!(cells(&sql).await, expect(&[&["7", "5"]]));
        }

        /// `SELECT *` lists `fact`, `ret`, then `dim` columns, with the same
        /// names on both sides of each join.
        #[tokio::test]
        async fn select_star_keeps_the_written_column_order() {
            let sql = format!(
                "SELECT * FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 ORDER BY fact.x, ret.v, dim.t"
            );
            assert_eq!(
                cells(&sql).await,
                expect(&[
                    &["1", "100", "1", "10", "100", "1"],
                    &["1", "100", "1", "10", "100", "2"],
                    &["1", "100", "1", "11", "100", "1"],
                    &["1", "100", "1", "11", "100", "2"],
                    &["3", "300", "3", "30", "300", "3"],
                    &["NULL", "400", "NULL", "NULL", "400", "4"],
                    &["4", "500", "NULL", "NULL", "500", "5"],
                ])
            );
        }

        /// The fact rows without a return that survive the `dim` join: the
        /// NULL key (x = 400) and key 4 (x = 500).
        #[tokio::test]
        async fn a_filter_on_the_missing_return_applies_after_the_joins() {
            let sql = format!(
                "SELECT fact.x FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 WHERE ret.k IS NULL ORDER BY fact.x"
            );
            assert_eq!(cells(&sql).await, expect(&[&["400"], &["500"]]));
        }

        /// A join on a `ret` column drops the rows the LEFT JOIN filled with
        /// NULLs: key 1 (two `ret` rows, t = 1) and key 3 (t = 3).
        #[tokio::test]
        async fn a_join_on_the_returns_side_sees_the_filled_nulls() {
            let sql = format!(
                "SELECT fact.k, ret.v, dim.t FROM {LEFT} JOIN dim ON ret.k = dim.t \
                 ORDER BY ret.v"
            );
            assert_eq!(
                cells(&sql).await,
                expect(&[&["1", "10", "1"], &["1", "11", "1"], &["3", "30", "3"]])
            );
        }

        /// The dimension written before the parenthesized LEFT JOIN.
        #[tokio::test]
        async fn a_dimension_written_first_gives_the_same_rows() {
            let sql =
                format!("SELECT count(*), count(ret.k) FROM dim JOIN ({LEFT}) ON dim.x = fact.x");
            assert_eq!(cells(&sql).await, expect(&[&["7", "5"]]));
        }

        /// One join on the preserved side and one on the returns side.
        #[tokio::test]
        async fn joins_on_both_sides_each_keep_their_meaning() {
            let sql = format!(
                "SELECT count(*) FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 JOIN dim d2 ON ret.k = d2.t"
            );
            assert_eq!(cells(&sql).await, expect(&[&["5"]]));
        }

        /// A second condition on the `dim` side (t > 1) keeps one of the two
        /// x = 100 rows.
        #[tokio::test]
        async fn a_join_with_a_second_condition_on_the_preserved_side() {
            let sql = format!(
                "SELECT count(*), count(ret.k) FROM {LEFT} \
                 JOIN dim ON fact.x = dim.x AND dim.t > 1"
            );
            assert_eq!(cells(&sql).await, expect(&[&["5", "3"]]));
        }

        /// The joins run in the rewritten order: the LEFT JOIN above the
        /// join to `dim`.
        #[tokio::test]
        async fn explain_shows_the_dimension_joined_below_the_left_join() {
            let (cm, reg) = env();
            let sql = format!("EXPLAIN SELECT count(*) FROM {LEFT} JOIN dim ON fact.x = dim.x");
            let batch = run_sql(&sql, &cm, &reg).await;
            let plan = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("EXPLAIN returns text")
                .value(0)
                .to_string();
            let left = plan.find("Join: Left").unwrap_or_else(|| panic!("{plan}"));
            let inner = plan.find("Join: Inner").unwrap_or_else(|| panic!("{plan}"));
            assert!(left < inner, "{plan}");
        }

        /// A derived table over the LEFT JOIN that drops `k` and lists `v`
        /// before `x`.
        #[tokio::test]
        async fn a_projection_that_drops_and_reorders_columns_keeps_its_rows() {
            let sql = "SELECT s.v, s.x, dim.t FROM \
                       (SELECT ret.v, fact.x FROM fact LEFT JOIN ret ON fact.k = ret.k) s \
                       JOIN dim ON s.x = dim.x ORDER BY s.x, s.v, dim.t";
            assert_eq!(
                cells(sql).await,
                expect(&[
                    &["10", "100", "1"],
                    &["10", "100", "2"],
                    &["11", "100", "1"],
                    &["11", "100", "2"],
                    &["30", "300", "3"],
                    &["NULL", "400", "4"],
                    &["NULL", "500", "5"],
                ])
            );
        }

        /// Two LEFT JOINs to `ret`: key 1 matches two rows in each (four
        /// rows), and x = 100 has two `dim` rows: eight, plus one each for
        /// x = 300, 400 and 500.
        #[tokio::test]
        async fn nested_left_joins_keep_every_combination() {
            let sql = "SELECT count(*), count(r1.k), count(r2.v) FROM fact \
                       LEFT JOIN ret r1 ON fact.k = r1.k \
                       LEFT JOIN ret r2 ON fact.k = r2.k \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["11", "9", "9"]]));
        }

        /// A condition on `fact` inside the LEFT JOIN's ON (x > 150) only
        /// decides which fact rows look for returns: key 1 (x = 100) keeps
        /// its row with no return, key 3 (x = 300) matches.
        #[tokio::test]
        async fn a_fact_condition_inside_the_on_clause_keeps_the_unmatched_rows() {
            let sql = "SELECT count(*), count(ret.k) FROM fact \
                       LEFT JOIN ret ON fact.k = ret.k AND fact.x > 150 \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["5", "1"]]));
        }

        /// A condition on `ret` inside the LEFT JOIN's ON only decides which
        /// returns match: key 1 keeps v = 11, key 3 keeps v = 30.
        #[tokio::test]
        async fn a_return_filter_inside_the_on_clause_keeps_the_unmatched_rows() {
            let sql = "SELECT count(*), count(ret.k) FROM fact \
                       LEFT JOIN ret ON fact.k = ret.k AND ret.v > 10 \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["5", "3"]]));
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
            let null = PlanExpr::Literal {
                value: ScalarValue::Null,
                span: None,
            };
            assert_eq!(branch_values(&resolved), [null.clone(), null]);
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
