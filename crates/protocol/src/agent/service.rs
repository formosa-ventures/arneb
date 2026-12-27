//! The agent statement service: submit, poll and cancel statements that run
//! through the Trino-protocol engine, with an idle-timeout reaper.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;

use arneb_catalog::CatalogManager;
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::MemoryPool;
use arneb_scheduler::{
    AdmissionController, AdmissionPermit, KillSwitch, QueryState, QueryTags, QueryTracker,
};

use super::audit::{AuditSlot, AuditedStatement, StatementAudit};
use super::error::{AgentError, AgentErrorCode};
use super::limits::AgentLimits;
use super::results::{Collector, Evict, ResultPage, RetainedBudget, Shortfall};
use super::statement::{
    validate_tags, Column, FinishedOutput, Phase, Statement, StatementStatus, SubmitRequest,
};
use crate::handler::DistributedExecutor;
use crate::trino::{
    needs_admission, only_reads, parse_control, with_deadline, ClientSession, ControlStatement,
    Engine, QueryOutput, TimeLimits, TrinoError,
};

/// Statements (running or finished) one user may hold; at the cap the least
/// recently used finished one is evicted.
const MAX_STATEMENTS_PER_USER: usize = 32;
/// Statements across all users, evicted the same way.
const MAX_STATEMENTS_TOTAL: usize = 1024;
/// Longest interval between reaper passes.
const MAX_REAPER_TICK: Duration = Duration::from_secs(30);

/// Hint for a refused session statement.
const SESSION_STATEMENT_HINT: &str = "pass \"catalog\" and \"schema\" in the request body";

/// Runs agent statements asynchronously: [`submit`](Self::submit) returns at
/// once (or within the requested wait), [`status`](Self::status) polls,
/// [`cancel`](Self::cancel) stops one. Statements belong to the user who
/// submitted them; any other user is told they do not exist.
#[derive(Clone)]
pub struct AgentQueryService {
    pub(super) engine: Arc<Engine>,
    pub(super) limits: Arc<AgentLimits>,
    statements: Arc<Mutex<HashMap<String, Arc<Statement>>>>,
    /// Recently evicted statements, so a poll for one says why it is gone.
    evicted: Arc<Mutex<Evicted>>,
    /// `max_total_retained_bytes` (and `max_user_retained_bytes` per
    /// user), shared by every statement's results.
    retained_budget: Arc<RetainedBudget>,
    /// Where this handle's statements are audited; see [`Self::with_audit`].
    audit: Option<Arc<dyn StatementAudit>>,
}

impl AgentQueryService {
    /// A service over `engine`'s shared state (see
    /// [`ProtocolServer::from_engine`](crate::ProtocolServer::from_engine)).
    pub fn from_engine(engine: &arneb_engine::Engine, limits: AgentLimits) -> Self {
        Self {
            engine: Arc::new(Engine {
                core: engine.clone(),
            }),
            retained_budget: RetainedBudget::new(
                limits.max_total_retained_bytes,
                limits.max_user_retained_bytes,
            ),
            limits: Arc::new(limits),
            statements: Arc::new(Mutex::new(HashMap::new())),
            evicted: Arc::default(),
            audit: None,
        }
    }

    /// A service over the same catalog, connector and tracker state the
    /// other protocols use.
    pub fn new(
        catalog_manager: Arc<CatalogManager>,
        connector_registry: Arc<ConnectorRegistry>,
        query_tracker: Arc<QueryTracker>,
        limits: AgentLimits,
    ) -> Self {
        let engine = arneb_engine::Engine::builder(catalog_manager, connector_registry)
            .query_tracker(query_tracker)
            .build();
        Self::from_engine(&engine, limits)
    }

    /// The limits every request is validated against.
    pub fn limits(&self) -> &AgentLimits {
        &self.limits
    }

    /// The access-scoped catalog root `user` sees (same visibility as
    /// `SHOW`), or the error that user is refused with.
    pub(super) fn scoped_root(&self, user: &str) -> Result<Arc<CatalogManager>, AgentError> {
        self.engine
            .session_root(&ClientSession::for_agent(user, None, None))
            .map_err(|e| AgentError::from_trino(&e))
    }

    /// Replace the engine with a copy changed by `change`.
    fn with_engine(
        mut self,
        change: impl FnOnce(arneb_engine::EngineBuilder) -> arneb_engine::EngineBuilder,
    ) -> Self {
        let core = change(self.engine.core.to_builder()).build();
        self.engine = Arc::new(Engine { core });
        self
    }

    /// Routes queries through the coordinator's distributed executor.
    pub fn with_distributed_executor(self, executor: Arc<dyn DistributedExecutor>) -> Self {
        self.with_engine(|e| e.distributed_executor(Some(executor)))
    }

    /// Memory pool threaded into every statement's execution context.
    pub fn with_memory_pool(self, pool: Arc<dyn MemoryPool>) -> Self {
        self.with_engine(|e| e.memory_pool(pool))
    }

    /// Limit each statement to `limit` bytes of the memory pool on this node
    /// (`query_max_memory_per_node`; default: no per-query limit).
    pub fn with_query_memory_limit(self, limit: Option<usize>) -> Self {
        self.with_engine(|e| e.query_memory_limit(limit))
    }

    /// Queue statements through this admission controller (shared with the
    /// other protocols). Default: none, every statement runs at once.
    pub fn with_admission(self, admission: Option<AdmissionController>) -> Self {
        self.with_engine(|e| e.admission(admission))
    }

    /// Server time limit for every statement (`[admission]
    /// statement_timeout`), counted from submission so it covers queue time.
    /// Default: off.
    pub fn with_statement_timeout(self, timeout: Option<Duration>) -> Self {
        self.with_engine(|e| e.statement_timeout(timeout))
    }

    /// Check every statement against `rules` for the submitting user
    /// (file-based-access-control). Pass a [`arneb_catalog::RulesHandle`]
    /// to share live rules: each statement uses the rules current when it
    /// starts. Default: none, every user reads all.
    pub fn with_access_rules(self, rules: impl Into<arneb_catalog::RulesHandle>) -> Self {
        let rules = rules.into();
        self.with_engine(|e| e.access_rules(rules))
    }

    /// This service for one caller, whose statements are recorded in `audit`
    /// when [`AgentLimits::audit_statements`] covers them. The statements
    /// themselves are shared with every other handle.
    pub fn with_audit(mut self, audit: Option<Arc<dyn StatementAudit>>) -> Self {
        self.audit = audit;
        self
    }

    /// Spawn the reaper: every `min(idle_timeout / 4, 30 s)` it drops
    /// terminal statements and cancels running ones (as abandoned) that no
    /// request has touched for `idle_timeout`.
    pub fn spawn_reaper(&self) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            let tick = (service.limits.idle_timeout / 4)
                .min(MAX_REAPER_TICK)
                .max(Duration::from_millis(1));
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                service.reap();
            }
        })
    }

    /// Submit a statement for `user`, waiting up to `wait` (capped at
    /// `max_wait`) for it to finish. A finished status carries a first page
    /// of at most `page_bytes` (default `default_page_bytes`) of rows.
    ///
    /// Guardrails: the statement runs read-only when the server's
    /// `read_only` or the request's is set; one whose planned scans are
    /// estimated to read more than its scan-byte budget (the request's
    /// `max_scan_bytes`, else the server's) fails with
    /// `exceeded_scan_budget` before it is admitted; its `tags` are kept
    /// with the query in the tracker.
    pub async fn submit(
        &self,
        user: &str,
        req: SubmitRequest,
        wait: Duration,
        page_bytes: Option<usize>,
    ) -> Result<StatementStatus, AgentError> {
        self.submit_with(user, req, wait, page_bytes, true).await
    }

    /// [`submit`](Self::submit); `scan_budget: false` skips the scan-byte
    /// budget, for the service's own row-capped statements (sampling and
    /// profiling a table read a bounded number of rows, whatever the
    /// table's size).
    pub(super) async fn submit_with(
        &self,
        user: &str,
        req: SubmitRequest,
        wait: Duration,
        page_bytes: Option<usize>,
        scan_budget: bool,
    ) -> Result<StatementStatus, AgentError> {
        let page_bytes = self.page_budget("page_bytes", page_bytes)?;
        let sql = req.sql.trim();
        if sql.trim_end_matches(';').trim().is_empty() {
            return Err(AgentError::new(
                AgentErrorCode::InvalidArgument,
                "sql is empty",
            ));
        }
        refuse_session_statement(sql)?;
        let max_rows = match req.max_rows {
            None => self.limits.default_max_rows,
            Some(n) if (1..=self.limits.max_rows).contains(&n) => n,
            Some(n) => {
                return Err(AgentError::new(
                    AgentErrorCode::InvalidArgument,
                    format!("max_rows {n} is out of range"),
                )
                .with_hint(format!("max_rows must be in 1..={}", self.limits.max_rows)))
            }
        };
        let budget = self.scan_budget(req.max_scan_bytes)?;
        let mut tags = req.tags;
        validate_tags(&mut tags)?;
        let read_only = self.limits.read_only || req.read_only;
        let session =
            ClientSession::for_agent(user, req.catalog, req.schema).with_read_only(read_only);
        let statement = self.register(
            &session,
            sql.to_string(),
            max_rows,
            budget.filter(|_| scan_budget),
            tags,
        )?;
        tracing::debug!(
            statement_id = %statement.id,
            user,
            read_only,
            scan_budget = ?statement.scan_budget,
            "agent statement submitted"
        );
        let switch = self.kill_switch(&statement);
        let handle = tokio::spawn(self.clone().run(Arc::clone(&statement), session, switch));
        *lock(&statement.abort) = Some(handle.abort_handle());
        // Cancelled before the handle was stored: stop the task now.
        if statement.is_terminal() {
            if let Some(handle) = lock(&statement.abort).take() {
                handle.abort();
            }
        }
        self.wait_for_end(&statement, wait).await;
        Ok(statement.status(&self.limits, page_bytes))
    }

    /// Registers the tracker canceller for a kill (manage-api D7) of
    /// `statement`, before its task starts: the returned switch stops the
    /// work unless it completed, in which case the kill is not applied and
    /// the statement keeps its real outcome. Weak references, so the
    /// tracker never keeps the statement or itself alive.
    fn kill_switch(&self, statement: &Arc<Statement>) -> KillSwitch {
        let switch = statement.switch.clone();
        let (weak_statement, weak_tracker) = (
            Arc::downgrade(statement),
            Arc::downgrade(self.engine.core.query_tracker()),
        );
        self.engine.core.query_tracker().set_canceller(
            &statement.tracker_id,
            switch.canceller(move |by| {
                if let (Some(statement), Some(tracker)) =
                    (weak_statement.upgrade(), weak_tracker.upgrade())
                {
                    stop_statement(&tracker, &statement, killed_error(by), "killed");
                }
            }),
        );
        switch
    }

    /// The status of `user`'s statement `id`, waiting up to `wait` (capped
    /// at `max_wait`) for it to finish. A finished status carries a first
    /// page of at most `page_bytes` (default `default_page_bytes`) of rows.
    pub async fn status(
        &self,
        user: &str,
        id: &str,
        wait: Duration,
        page_bytes: Option<usize>,
    ) -> Result<StatementStatus, AgentError> {
        let page_bytes = self.page_budget("page_bytes", page_bytes)?;
        let statement = self.lookup(user, id)?;
        self.wait_for_end(&statement, wait).await;
        Ok(statement.status(&self.limits, page_bytes))
    }

    /// A page of `user`'s finished statement `id`, starting at row `cursor`,
    /// at most `max_bytes` (default `default_page_bytes`) of serialized rows.
    pub fn results(
        &self,
        user: &str,
        id: &str,
        cursor: u64,
        max_bytes: Option<usize>,
    ) -> Result<ResultPage, AgentError> {
        let statement = self.lookup(user, id)?;
        let max_bytes = self.page_budget("max_bytes", max_bytes)?;
        statement.page(cursor, max_bytes, self.limits.max_cell_bytes)
    }

    /// The scan-byte budget of a statement asking for `requested`: that, or
    /// the server's `max_scan_bytes` when none; `None` when neither is set.
    /// A request above the server's budget, or of 0, is `invalid_argument`.
    fn scan_budget(&self, requested: Option<u64>) -> Result<Option<u64>, AgentError> {
        let server = self.limits.max_scan_bytes;
        match requested {
            None => Ok(server),
            Some(n) if n > 0 && server.is_none_or(|max| n <= max) => Ok(Some(n)),
            Some(n) => Err(AgentError::new(
                AgentErrorCode::InvalidArgument,
                format!("max_scan_bytes {n} is out of range"),
            )
            .with_hint(match server {
                Some(max) => format!("max_scan_bytes must be in 1..={max}"),
                None => "max_scan_bytes must be greater than 0".to_string(),
            })),
        }
    }

    /// A page byte budget: `requested`, or `default_page_bytes` when none;
    /// a value outside `1..=max_page_bytes` is `invalid_argument` naming
    /// the `field`.
    pub(crate) fn page_budget(
        &self,
        field: &str,
        requested: Option<usize>,
    ) -> Result<usize, AgentError> {
        match requested {
            None => Ok(self.limits.default_page_bytes),
            Some(n) if (1..=self.limits.max_page_bytes).contains(&n) => Ok(n),
            Some(n) => Err(AgentError::new(
                AgentErrorCode::InvalidArgument,
                format!("{field} {n} is out of range"),
            )
            .with_hint(format!(
                "{field} must be in 1..={}",
                self.limits.max_page_bytes
            ))),
        }
    }

    /// Cancel `user`'s statement `id`, or release it once it has ended.
    /// A queued or running statement is cancelled and kept, so a later poll
    /// learns why it stopped. A terminal one is removed with its retained
    /// rows, which gives their bytes back to the budget; its final status is
    /// returned and the id answers `not_found` from then on. A statement
    /// that ends on its own while being cancelled counts as ended: it is
    /// released too.
    ///
    /// A cancel that lands during a poll of the statement's work waits for
    /// that poll to end (without blocking a thread) to learn whether it
    /// stopped the work.
    pub async fn cancel(&self, user: &str, id: &str) -> Result<StatementStatus, AgentError> {
        let statement = self.lookup(user, id)?;
        if statement.is_terminal() {
            return Ok(self.release(user, &statement));
        }
        Ok(self.cancel_live(user, &statement).await)
    }

    /// Cancels `statement`, last seen queued or running, and keeps it; or,
    /// when the cancel came too late (it finished, the reaper cancelled
    /// it, or its work returned first, whose outcome the kill switch keeps),
    /// releases it as [`cancel`](Self::cancel) does an ended one, so its
    /// retained bytes never outlive a release-looking response. In the last
    /// case the outcome may not be recorded yet, so the status can still
    /// read running; the rows go with the statement either way. A cancel
    /// whose task failed (it panicked, or the runtime is shutting down) has
    /// no outcome: the statement may still run, so it is kept, not released.
    async fn cancel_live(&self, user: &str, statement: &Arc<Statement>) -> StatementStatus {
        let cancelled = self
            .cancel_statement(
                statement,
                AgentError::new(AgentErrorCode::Cancelled, "Statement was cancelled"),
                "client",
            )
            .await;
        match cancelled {
            Some(false) => self.release(user, statement),
            // Cancelled (there is no first page to encode), or unknown.
            Some(true) | None => statement.status_with(&self.limits, None),
        }
    }

    /// The final status of ended `statement`, which is then forgotten.
    fn release(&self, user: &str, statement: &Statement) -> StatementStatus {
        // No first page: the rows are being released, not read.
        let status = statement.status_with(&self.limits, None);
        self.forget(user, &statement.id);
        status
    }

    /// Drops `user`'s statement `id` from the registry (a no-op for another
    /// user's or a missing one). Its retained rows are released once no
    /// request is still encoding a page from them.
    pub(super) fn forget(&self, user: &str, id: &str) {
        let removed = {
            let mut statements = lock(&self.statements);
            match statements.get(id) {
                Some(s) if s.user == user => statements.remove(id),
                _ => None,
            }
        };
        if removed.is_some() {
            tracing::debug!(statement_id = %id, "agent statement released");
        }
    }

    /// Checks the caps and registers a new statement with the tracker and
    /// the statement map, atomically.
    fn register(
        &self,
        session: &ClientSession,
        sql: String,
        max_rows: usize,
        scan_budget: Option<u64>,
        tags: QueryTags,
    ) -> Result<Arc<Statement>, AgentError> {
        let user = session.user.as_str();
        let audit = self
            .audit
            .as_ref()
            .filter(|_| {
                let policy = self.limits.audit_statements;
                policy.covers(|| only_reads(session, &sql))
            })
            .cloned();
        let mut statements = lock(&self.statements);
        let mine = statements.values().filter(|s| s.user == user).count();
        // At a cap, make room by evicting the least-recently-accessed
        // terminal statement (the user's own for the per-user cap); refuse
        // only when every counted statement is still queued or running.
        let victim = if mine >= MAX_STATEMENTS_PER_USER {
            let victim = lru_terminal(statements.values().filter(|s| s.user == user));
            Some(victim.ok_or_else(|| {
                AgentError::overloaded(format!(
                    "user {user} already has {MAX_STATEMENTS_PER_USER} statements running or queued"
                ))
            })?)
        } else if statements.len() >= MAX_STATEMENTS_TOTAL {
            let victim = lru_terminal(statements.values());
            Some(victim.ok_or_else(|| {
                AgentError::overloaded(format!(
                    "the server already has {MAX_STATEMENTS_TOTAL} statements running or queued"
                ))
            })?)
        } else {
            None
        };
        if let Some(id) = victim {
            if let Some(s) = statements.remove(&id) {
                lock(&self.evicted).record(&s, false);
            }
            tracing::debug!(statement_id = %id, "agent statement evicted at the cap");
        }
        let tracker_id = self.engine.core.query_tracker().create_query_tagged(
            sql.clone(),
            "api",
            Some(user.to_string()),
            tags.clone(),
        );
        let mut statement = Statement::new(tracker_id, user, sql, max_rows);
        statement.scan_budget = scan_budget;
        statement.audit = audit.map(|audit| {
            let about = AuditedStatement {
                id: statement.id.clone(),
                sql: statement.sql.clone(),
                catalog: session.catalog.clone(),
                schema: session.schema.clone(),
                tags,
            };
            AuditSlot::new(audit, about)
        });
        let statement = Arc::new(statement);
        statements.insert(statement.id.clone(), Arc::clone(&statement));
        Ok(statement)
    }

    /// `user`'s statement `id`, touched; any other user's is not found.
    fn lookup(&self, user: &str, id: &str) -> Result<Arc<Statement>, AgentError> {
        let found = lock(&self.statements)
            .get(id)
            .filter(|s| s.user == user)
            .cloned();
        let Some(statement) = found else {
            return Err(match lock(&self.evicted).reason(user, id) {
                Some(for_budget) => AgentError::statement_evicted(id, for_budget),
                None => AgentError::statement_not_found(id),
            });
        };
        statement.touch();
        Ok(statement)
    }

    /// Waits up to `wait` (capped at `max_wait`) for `statement` to end.
    /// The statement counts as in use (not idle) for the whole wait, and is
    /// touched when the wait ends.
    async fn wait_for_end(&self, statement: &Statement, wait: Duration) {
        let wait = wait.min(self.limits.max_wait);
        if wait.is_zero() || statement.is_terminal() {
            return;
        }
        let _waiting = statement.attach_waiter();
        let mut done = statement.done.subscribe();
        let _ = tokio::time::timeout(wait, done.wait_for(|d| *d)).await;
    }

    /// The statement task, in the order of the Trino submit path: (already
    /// registered with the tracker) admit, run under the time limit, record
    /// the outcome. The work runs under `switch`, so a kill stops it unless
    /// it completed first.
    async fn run(self, statement: Arc<Statement>, session: ClientSession, switch: KillSwitch) {
        if statement.is_terminal() {
            return; // cancelled before the task started
        }
        let work = async {
            self.begin_audit(&statement).await?;
            self.execute(&statement, &session).await
        };
        // `None`: killed first, and the kill already ended the statement.
        let Some(result) = switch.guard(work).await else {
            return;
        };
        match result {
            Ok((output, collector)) => self.complete(&statement, output, collector),
            Err(err) => self.fail(&statement, err),
        }
    }

    /// Writes the record of an audited statement, or refuses to run it. A
    /// kill meanwhile drops this wait but not the write, which then finds
    /// the statement ended and records that.
    async fn begin_audit(&self, statement: &Arc<Statement>) -> Result<(), TrinoError> {
        if statement.audit.is_none() {
            return Ok(());
        }
        let writing = Arc::clone(statement);
        let begun = tokio::task::spawn_blocking(move || {
            let audit = writing.audit.as_ref().expect("checked above");
            audit.begin()?;
            writing.finish_audit();
            Ok(())
        });
        begun
            .await
            .unwrap_or_else(|e| Err(format!("the audit task failed: {e}")))
            .map_err(TrinoError::audit_unavailable)
    }

    /// The statement's work: admission, then execution under its time
    /// limits, with its rows retained in the returned collector.
    async fn execute(
        &self,
        statement: &Statement,
        session: &ClientSession,
    ) -> Result<(QueryOutput, Collector), TrinoError> {
        let limits = TimeLimits::from_session(session, self.engine.core.statement_timeout())?;
        // The run limit counts from submission and covers the queue wait.
        let run_deadline = limits.run.and_then(|d| statement.created.checked_add(d));
        // Before admission, so a refused statement never takes a slot.
        with_deadline(run_deadline, self.check_scan_budget(statement, session))
            .await
            .ok_or_else(|| limits.exceeded("query_max_run_time"))??;
        let _permit = with_deadline(run_deadline, self.admit(statement, session))
            .await
            .ok_or_else(|| limits.exceeded("query_max_run_time"))??;
        let exec_deadline = match (
            run_deadline,
            limits
                .execution
                .and_then(|d| tokio::time::Instant::now().checked_add(d)),
        ) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        {
            let mut inner = statement.lock();
            if matches!(inner.phase, Phase::Queued(_)) {
                inner.phase = Phase::Running;
            }
        }
        let _ = self
            .engine
            .core
            .query_tracker()
            .advance_to(&statement.tracker_id, QueryState::Running);
        // Rows are retained (and charged to the budget) as they are
        // produced; a failed or cancelled statement drops them with the
        // collector.
        let mut collector = self.collector(statement);
        let run = std::panic::AssertUnwindSafe(arneb_engine::with_query_id(
            statement.tracker_id,
            self.engine.run_statement_capped(
                session,
                &statement.sql,
                statement.max_rows + 1,
                &mut collector,
            ),
        ))
        .catch_unwind();
        let output = match with_deadline(exec_deadline, run).await {
            Some(outcome) => outcome
                .unwrap_or_else(|_| Err(TrinoError::internal("statement execution panicked")))?,
            None => return Err(limits.exceeded_during_execution(run_deadline, exec_deadline)),
        };
        Ok((output, collector))
    }

    /// The collector for `statement`'s rows. When a budget is short it
    /// evicts ended statements that retain rows, least recently used and
    /// fully read ones first: the user's own for the user's share, anyone's
    /// for the server budget.
    fn collector(&self, statement: &Statement) -> Collector {
        let statements = Arc::clone(&self.statements);
        let evicted = Arc::clone(&self.evicted);
        let user = statement.user.clone();
        let evict: Evict = Box::new(move |short, missing| {
            evict_retained(&statements, &evicted, &user, short, missing)
        });
        Collector::new(
            &statement.user,
            statement.max_rows,
            self.limits.max_retained_bytes,
            self.limits.max_cell_bytes,
            &self.retained_budget,
            evict,
        )
    }

    /// Refuses `statement` when it has a scan-byte budget and its planned
    /// scans, by the table statistics `explain` reports, add up to more.
    /// Scans of unknown size count as 0 (so only a known overrun is
    /// refused). Only statements that execute a plan are checked
    /// (`COPY ... TO` by its query); catalog-only DDL, plain `EXPLAIN` and
    /// `SHOW` read no table and pass. One that cannot be planned for the
    /// estimate is refused with its planning error rather than run
    /// unchecked: the estimate plans what the run would, so it could not
    /// have run either.
    async fn check_scan_budget(
        &self,
        statement: &Statement,
        session: &ClientSession,
    ) -> Result<(), TrinoError> {
        let Some(budget) = statement.scan_budget else {
            return Ok(());
        };
        if !needs_admission(session, &statement.sql) {
            return Ok(());
        }
        let (_, scans) = self
            .engine
            .plan_for_explain(session, &statement.sql)
            .await
            .inspect_err(|e| {
                tracing::debug!(
                    statement_id = %statement.id,
                    error = %e.message,
                    "agent statement refused: not planned for its scan budget"
                );
            })?;
        let estimated = scans
            .iter()
            .filter_map(|s| s.size_bytes)
            .fold(0u64, u64::saturating_add);
        if estimated <= budget {
            return Ok(());
        }
        let largest = scans
            .iter()
            .filter(|s| s.size_bytes.is_some())
            .max_by_key(|s| s.size_bytes)
            .map(|s| {
                format!(
                    " (largest: {}, {} bytes)",
                    s.table,
                    s.size_bytes.unwrap_or(0)
                )
            })
            .unwrap_or_default();
        tracing::debug!(
            statement_id = %statement.id,
            estimated,
            budget,
            "agent statement refused: over its scan budget"
        );
        Err(TrinoError::exceeded_scan_limit(format!(
            "Query would scan an estimated {estimated} bytes, over its scan budget of \
             {budget} bytes{largest}; it was not run"
        )))
    }

    /// Takes an admission slot for a statement that executes a plan,
    /// reporting it as queued (with its live position) while it waits.
    async fn admit(
        &self,
        statement: &Statement,
        session: &ClientSession,
    ) -> Result<Option<AdmissionPermit>, TrinoError> {
        let Some(controller) = self.engine.core.admission() else {
            return Ok(None);
        };
        if !needs_admission(session, &statement.sql) {
            return Ok(None);
        }
        let pending = controller
            .admit_with(|| crate::handler::admission_label(&statement.sql))
            .map_err(|e| TrinoError::queue_full(e.to_string()))?;
        if let Some(ticket) = pending.ticket() {
            if let Phase::Queued(t) = &mut statement.lock().phase {
                *t = Some(ticket);
            }
        }
        Ok(Some(pending.wait().await))
    }

    /// The phase for a statement the tracker already marked cancelled (a
    /// kill that landed before its canceller was registered), if it was.
    fn killed(&self, statement: &Statement) -> Option<Phase> {
        self.engine
            .core
            .query_tracker()
            .cancelled_by(&statement.tracker_id)
            .map(|by| Phase::Cancelled(killed_error(&by)))
    }

    /// Records a successful outcome, unless the statement was cancelled
    /// meanwhile. Work that completed keeps its result: a kill never lands
    /// after completion (the kill switch reports it as not applied).
    fn complete(&self, statement: &Statement, output: QueryOutput, collector: Collector) {
        let retained = collector.finish();
        // What the query produced, not what was kept: a truncated result
        // records max_rows + 1, so it reads as more than the retained rows
        // in the Web UI and system.runtime.queries.
        let rows = retained.produced;
        if let Some(by) = retained.truncated_by {
            tracing::debug!(
                statement_id = %statement.id,
                produced = rows,
                kept = retained.kept_rows(),
                retained_bytes = retained.bytes,
                truncated_by = ?by,
                "agent statement result truncated"
            );
        }
        let finished = FinishedOutput {
            columns: output.columns.map(|cols| {
                cols.iter()
                    .map(|c| Column {
                        name: c.name.clone(),
                        type_name: c.ty.display(),
                    })
                    .collect()
            }),
            update_type: output.update_type,
            retained,
        };
        let tracker = self.engine.core.query_tracker();
        statement.end_with(|| {
            let _ = tracker.finish_query(&statement.tracker_id, rows);
            Phase::Finished(finished)
        });
    }

    /// Records a failure, unless the statement was cancelled meanwhile (a
    /// statement the tracker already marked cancelled turns cancelled).
    fn fail(&self, statement: &Statement, err: TrinoError) {
        statement.end_with(|| {
            let failed = self
                .engine
                .core
                .query_tracker()
                .fail_query(&statement.tracker_id, err.message.clone());
            failed
                .err()
                .and_then(|_| self.killed(statement))
                .unwrap_or_else(|| Phase::Failed(AgentError::from_trino(&err)))
        });
    }

    /// Cancels a statement that is still queued or running: aborts its task
    /// (dropping its admission slot) and marks it cancelled in the tracker.
    /// Returns `Some(false)`, doing nothing, when it had already ended or
    /// its work had already returned, and `None` when the cancel's task
    /// failed (see [`cancel_statement`]).
    async fn cancel_statement(
        &self,
        statement: &Arc<Statement>,
        error: AgentError,
        reason: &'static str,
    ) -> Option<bool> {
        cancel_statement(self.engine.core.query_tracker(), statement, error, reason).await
    }

    /// One reaper pass over statements idle for longer than `idle_timeout`.
    fn reap(&self) {
        let idle_timeout = self.limits.idle_timeout;
        for statement in self.reap_ended() {
            let error = AgentError::new(
                AgentErrorCode::Cancelled,
                format!(
                    "Statement was abandoned: no request within the idle timeout of {}s",
                    idle_timeout.as_secs()
                ),
            );
            // One reaper cancel at a time per statement: a kill may wait for
            // a poll of the work for longer than the idle timeout. Touched
            // only by the pass that wins, so one that skips it leaves the
            // winner's touch for its `untouch` to undo.
            if statement.reaping.swap(true, Ordering::SeqCst) {
                continue;
            }
            let (before, touched) = statement.touch_from();
            // In its own task (one): a kill may wait for one poll of the
            // work, which must not hold up the rest of the pass.
            let tracker = Arc::clone(self.engine.core.query_tracker());
            tokio::spawn(async move {
                let reaping = Reaping(&statement);
                if cancel_now(&tracker, &statement, error, "abandoned").await {
                    // Keep it for another idle period so a returning client
                    // learns why it was cancelled.
                    statement.touch();
                } else {
                    // It ended on its own first: undo this pass's touch
                    // (unless a client came back meanwhile), so the next
                    // pass releases it like any ended, idle statement, as
                    // a DELETE racing completion releases it.
                    statement.untouch(before, touched);
                }
                drop(reaping);
            });
        }
    }

    /// Under the registry lock, removes the ended statements idle for
    /// longer than `idle_timeout`, and returns the queued or running ones
    /// that are (to be cancelled). Only those are cloned, so an ended
    /// statement's sole holder stays the registry during a pass and a
    /// concurrent eviction still sees it as a candidate.
    fn reap_ended(&self) -> Vec<Arc<Statement>> {
        let idle_timeout = self.limits.idle_timeout;
        let (removed, abandoned): (Vec<_>, Vec<_>) = {
            let mut map = lock(&self.statements);
            let (ended, abandoned): (Vec<_>, Vec<_>) = map
                .values()
                .filter(|s| s.idle() > idle_timeout)
                .partition(|s| s.is_terminal());
            let ended: Vec<String> = ended.into_iter().map(|s| s.id.clone()).collect();
            let abandoned: Vec<_> = abandoned.into_iter().cloned().collect();
            let removed: Vec<_> = ended.iter().filter_map(|id| map.remove(id)).collect();
            (removed, abandoned)
        };
        // Dropped outside the registry lock: their reservations give the
        // bytes back here.
        drop(removed);
        abandoned
    }
}

/// The error of a statement killed through the tracker by `by`.
fn killed_error(by: &str) -> AgentError {
    AgentError::new(
        AgentErrorCode::Cancelled,
        format!("Statement was cancelled by {by}"),
    )
}

/// Marks a reaper cancel of a statement as in flight until dropped (the
/// cancel ended, or its task was dropped).
struct Reaping<'a>(&'a Statement);

impl Drop for Reaping<'_> {
    fn drop(&mut self) {
        self.0.reaping.store(false, Ordering::SeqCst);
    }
}

/// [`AgentQueryService::cancel_statement`] over `tracker`: [`cancel_now`]
/// in a task of its own, so a dropped request does not leave it half done.
///
/// `None` when that task failed (it panicked, or the runtime is shutting
/// down): whether the statement was cancelled is unknown, and it may still
/// be running, so the caller must not treat it as ended.
async fn cancel_statement(
    tracker: &Arc<QueryTracker>,
    statement: &Arc<Statement>,
    error: AgentError,
    reason: &'static str,
) -> Option<bool> {
    let (tracker, statement) = (Arc::clone(tracker), Arc::clone(statement));
    let id = statement.id.clone();
    tokio::spawn(async move { cancel_now(&tracker, &statement, error, reason).await })
        .await
        .inspect_err(|e| tracing::warn!(statement_id = %id, error = %e, "agent cancel failed"))
        .ok()
}

/// Kill the statement's work through its kill switch, then stop it.
///
/// Returns whether this call cancelled it: `false` when it had already
/// ended, or when its work had already returned or returned in the poll in
/// flight (that outcome is kept, and `complete` / `fail` record it right
/// after). Waits, without blocking a thread, for at most that one poll.
async fn cancel_now(
    tracker: &QueryTracker,
    statement: &Statement,
    error: AgentError,
    reason: &'static str,
) -> bool {
    if !statement.switch.kill().await && !statement.is_terminal() {
        tracing::debug!(statement_id = %statement.id, reason, "agent cancel after the work returned");
        return false;
    }
    stop_statement(tracker, statement, error, reason)
}

/// Ends a statement whose work a kill stopped: marks it cancelled with
/// `error`, aborts its task (dropping its admission slot) and marks it
/// cancelled in the tracker. `false` when it had already ended.
fn stop_statement(
    tracker: &QueryTracker,
    statement: &Statement,
    error: AgentError,
    reason: &str,
) -> bool {
    if !statement.end(Phase::Cancelled(error)) {
        return false;
    }
    if let Some(handle) = lock(&statement.abort).take() {
        handle.abort();
    }
    let _ = tracker.cancel_query(&statement.tracker_id);
    tracing::debug!(statement_id = %statement.id, reason, "agent statement cancelled");
    true
}

/// Ids of recently evicted statements (at most [`MAX_STATEMENTS_TOTAL`]),
/// with their user and whether the retained-result budget evicted them.
#[derive(Default)]
struct Evicted(VecDeque<(String, String, bool)>);

impl Evicted {
    fn record(&mut self, statement: &Statement, for_budget: bool) {
        if self.0.len() >= MAX_STATEMENTS_TOTAL {
            self.0.pop_front();
        }
        self.0
            .push_back((statement.id.clone(), statement.user.clone(), for_budget));
    }

    /// Whether `user`'s statement `id` was evicted for the budget, if it was
    /// evicted at all.
    fn reason(&self, user: &str, id: &str) -> Option<bool> {
        self.0
            .iter()
            .find(|(i, u, _)| i == id && u == user)
            .map(|(_, _, for_budget)| *for_budget)
    }
}

/// Frees room in the `short` budget for `user` by dropping ended
/// statements that retain rows, one at a time, until `missing` (the bytes
/// still lacking, read from the budget before each eviction) reaches 0.
/// Drops nothing when the candidates cannot cover what is missing, and
/// nothing at all when the shortfall has already gone (another statement
/// was released meanwhile): the caller just retries. Candidates are
/// `user`'s own (for the user's share), or anyone's (for the server budget,
/// the user's own first), fully read ones first, then least recently
/// accessed. A statement some request still holds (a poll, a page being
/// encoded) is skipped, since dropping it from the registry would free
/// nothing yet; and should an eviction still free nothing (its reservation
/// survives), it stops rather than evict the next candidate for nothing.
/// Returns whether a retry may now succeed.
fn evict_retained(
    statements: &Mutex<HashMap<String, Arc<Statement>>>,
    evicted: &Mutex<Evicted>,
    user: &str,
    short: Shortfall,
    missing: &dyn Fn() -> usize,
) -> bool {
    let mut needed = missing();
    while needed > 0 {
        let (statement, bytes, reservation) = {
            let mut map = lock(statements);
            let candidates: Vec<_> = map
                .values()
                .filter(|s| short == Shortfall::Server || s.user == user)
                // Only the registry holds it (checked under the registry
                // lock, which every new holder clones it under), so
                // removing it drops it.
                .filter(|s| Arc::strong_count(s) == 1)
                .filter_map(|s| {
                    let inner = s.lock();
                    let Phase::Finished(output) = &inner.phase else {
                        return None;
                    };
                    let r = &output.retained;
                    (r.bytes > 0 && !r.pinned()).then(|| {
                        let key = (s.user != user, !inner.read_to_end, inner.last_access);
                        (key, s.id.clone(), r.bytes, r.reservation())
                    })
                })
                .collect();
            if candidates.iter().map(|c| c.2).sum::<usize>() < needed {
                return false;
            }
            let Some((_, id, bytes, reservation)) = candidates
                .into_iter()
                .min_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)))
            else {
                return false;
            };
            let Some(statement) = map.remove(&id) else {
                return false;
            };
            (statement, bytes, reservation)
        };
        lock(evicted).record(&statement, true);
        tracing::debug!(
            statement_id = %statement.id,
            user = %statement.user,
            bytes,
            "agent statement evicted for retained-result budget"
        );
        // Dropped outside the registry lock: its reservation gives the
        // bytes back here.
        drop(statement);
        // Judged by the victim's own reservation, not the budget, which a
        // concurrent collector may have taken from meanwhile.
        if reservation.is_some_and(|r| r.upgrade().is_some()) {
            return false; // freed nothing after all: stop here
        }
        needed = missing();
    }
    true
}

/// Id of the least-recently-accessed terminal statement among `statements`.
fn lru_terminal<'a>(statements: impl Iterator<Item = &'a Arc<Statement>>) -> Option<String> {
    statements
        .filter_map(|s| {
            let inner = s.lock();
            inner
                .phase
                .state()
                .is_terminal()
                .then(|| (inner.last_access, s.id.clone()))
        })
        .min()
        .map(|(_, id)| id)
}

/// Session statements (`USE`, `SET SESSION`, `PREPARE`, …) have no effect in
/// a stateless API; `SHOW` and `DESCRIBE` are ordinary queries.
fn refuse_session_statement(sql: &str) -> Result<(), AgentError> {
    let sql = sql.trim_end_matches(';').trim();
    match parse_control(sql) {
        None
        | Some(
            ControlStatement::ShowCatalogs { .. }
            | ControlStatement::ShowSchemas { .. }
            | ControlStatement::ShowTables { .. }
            | ControlStatement::ShowColumns { .. }
            | ControlStatement::ShowSession,
        ) => Ok(()),
        Some(_) => Err(AgentError::new(
            AgentErrorCode::InvalidArgument,
            "session statements are not supported: each statement runs in its own session",
        )
        .with_hint(SESSION_STATEMENT_HINT)),
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow::array::{ArrayRef, Int64Array};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use async_trait::async_trait;

    use arneb_common::error::ArnebError;
    use arneb_common::identifiers::QueryId;
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_connectors::memory::{
        MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
    };
    use arneb_execution::ExecutionContext;
    use arneb_planner::LogicalPlan;

    use crate::agent::results::TruncatedBy;
    use crate::agent::statement::StatementState;
    use serde_json::{json, Value};

    /// `memory.default.lineitem(l_orderkey, l_quantity)`, two rows.
    fn engine_state() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
        engine_state_with(Vec::new())
    }

    /// `engine_state` plus extra `memory.default` tables.
    fn engine_state_with(
        extra: Vec<(&str, RecordBatch)>,
    ) -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", ArrowDataType::Int64, false),
            Field::new("l_quantity", ArrowDataType::Int64, false),
        ]));
        let infos = schema
            .fields()
            .iter()
            .map(|f| ColumnInfo {
                name: f.name().clone(),
                data_type: DataType::try_from(f.data_type().clone()).unwrap(),
                nullable: f.is_nullable(),
            })
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![17, 36])),
        ];
        let batch = RecordBatch::try_new(schema, columns).unwrap();
        let default_schema = Arc::new(MemorySchema::new());
        default_schema.register_table("lineitem", Arc::new(MemoryTable::new(infos, vec![batch])));
        for (name, batch) in extra {
            let infos = batch
                .schema()
                .fields()
                .iter()
                .map(|f| ColumnInfo {
                    name: f.name().clone(),
                    data_type: DataType::try_from(f.data_type().clone()).unwrap(),
                    nullable: f.is_nullable(),
                })
                .collect();
            default_schema.register_table(name, Arc::new(MemoryTable::new(infos, vec![batch])));
        }
        let memory = Arc::new(MemoryCatalog::new());
        memory.register_schema("default", default_schema);
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", memory.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(memory, "default")),
        );
        (Arc::new(cm), Arc::new(registry))
    }

    fn service_with(limits: AgentLimits) -> (AgentQueryService, Arc<QueryTracker>) {
        let (cm, registry) = engine_state();
        let tracker = Arc::new(QueryTracker::new());
        let svc = AgentQueryService::new(cm, registry, Arc::clone(&tracker), limits);
        (svc, tracker)
    }

    fn service_over(extra: Vec<(&str, RecordBatch)>, limits: AgentLimits) -> AgentQueryService {
        let (cm, registry) = engine_state_with(extra);
        AgentQueryService::new(cm, registry, Arc::new(QueryTracker::new()), limits)
    }

    /// `big(n)`: `n` rows 0..50_000.
    fn big_table() -> (&'static str, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            false,
        )]));
        let col: ArrayRef = Arc::new(Int64Array::from_iter_values(0..50_000));
        ("big", RecordBatch::try_new(schema, vec![col]).unwrap())
    }

    async fn run_to_end(
        svc: &AgentQueryService,
        sql: &str,
        max_rows: Option<usize>,
    ) -> StatementStatus {
        let mut r = req(sql);
        r.max_rows = max_rows;
        svc.submit("alice", r, Duration::from_secs(30), None)
            .await
            .unwrap()
    }

    fn assert_invalid(err: AgentError, hint: &str) {
        assert_eq!(err.code, AgentErrorCode::InvalidArgument);
        assert!(err.hint.as_deref().unwrap_or("").contains(hint), "{err:?}");
    }

    #[tokio::test]
    async fn large_result_is_truncated_without_total() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT n FROM big", Some(1000)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert_eq!(s.total_rows, None);
        assert!(s.truncated);
        assert_eq!(s.max_rows, 1000);
        let mut rows = s.first_page.as_ref().unwrap().rows.len();
        let mut cursor = s.first_page.unwrap().next_cursor;
        while let Some(c) = cursor {
            let p = svc.results("alice", &s.id, c, None).unwrap();
            rows += p.rows.len();
            cursor = p.next_cursor;
        }
        assert_eq!(rows, 1000);
    }

    /// #217 review: the caller's page budget shapes the inline first page
    /// of submit, status, cancel and sample, matching `results` at cursor 0,
    /// so a client never has to build the page twice.
    #[tokio::test]
    async fn page_bytes_sets_the_first_page() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let mut r = req("SELECT n FROM big");
        r.max_rows = Some(1000);
        let s = svc
            .submit("alice", r, Duration::from_secs(30), Some(64))
            .await
            .unwrap();
        let small = s.first_page.unwrap();
        assert_eq!(small, svc.results("alice", &s.id, 0, Some(64)).unwrap());
        let full = svc.results("alice", &s.id, 0, None).unwrap();
        assert!(small.rows.len() < full.rows.len(), "{}", small.rows.len());
        let st = svc
            .status("alice", &s.id, Duration::ZERO, Some(64))
            .await
            .unwrap();
        assert_eq!(st.first_page.unwrap(), small);
        let st = svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(st.first_page.unwrap(), full);
        let sample = svc
            .sample("alice", "memory", "default", "big", Some(100), Some(64))
            .await
            .unwrap();
        assert_eq!(sample.first_page.unwrap().rows.len(), small.rows.len());
        // Out-of-range budgets are refused before anything runs.
        let before = lock(&svc.statements).len();
        for bad in [0, AgentLimits::default().max_page_bytes + 1] {
            let err = svc
                .submit("alice", req("SELECT 1"), Duration::ZERO, Some(bad))
                .await
                .unwrap_err();
            assert_invalid(err, "page_bytes must be in 1..=");
            let err = svc
                .status("alice", &s.id, Duration::ZERO, Some(bad))
                .await
                .unwrap_err();
            assert_invalid(err, "page_bytes");
        }
        assert_eq!(lock(&svc.statements).len(), before);
    }

    async fn all_rows(svc: &AgentQueryService, s: StatementStatus) -> Vec<Vec<Value>> {
        let first = s.first_page.unwrap();
        let mut rows = first.rows;
        let mut cursor = first.next_cursor;
        while let Some(c) = cursor {
            let p = svc.results("alice", &s.id, c, None).unwrap();
            rows.extend(p.rows);
            cursor = p.next_cursor;
        }
        rows
    }

    #[tokio::test]
    async fn execution_stops_after_max_rows_plus_one() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let session = ClientSession::for_agent("alice", None, None);
        for sql in [
            "SELECT n FROM big",
            "SELECT n + 1 AS m FROM big",
            "SELECT n FROM big ORDER BY n DESC",
            "SELECT n FROM big LIMIT 20000",
        ] {
            let mut batches: Vec<RecordBatch> = Vec::new();
            let out = svc
                .engine
                .run_statement_capped(&session, sql, 101, &mut batches)
                .await
                .unwrap();
            assert!(out.batches.is_empty(), "{sql}: batches go to the sink");
            let produced: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(produced, 101, "{sql}");
        }
    }

    #[tokio::test]
    async fn truncated_order_by_keeps_the_top_rows() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT n FROM big ORDER BY n DESC", Some(3)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert!(s.truncated);
        assert_eq!(s.total_rows, None);
        let rows = all_rows(&svc, s).await;
        assert_eq!(
            rows,
            vec![
                vec![json!(49_999)],
                vec![json!(49_998)],
                vec![json!(49_997)]
            ]
        );
    }

    #[tokio::test]
    async fn result_of_exactly_max_rows_is_not_truncated() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT n FROM big LIMIT 100", Some(100)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert!(!s.truncated);
        assert_eq!(s.total_rows, Some(100));
        let s = run_to_end(&svc, "SELECT n FROM big LIMIT 101", Some(100)).await;
        assert!(s.truncated);
        assert_eq!(s.total_rows, None);
    }

    #[tokio::test]
    async fn sql_limit_and_offset_compose_with_max_rows() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let s = run_to_end(
            &svc,
            "SELECT n FROM big ORDER BY n LIMIT 10 OFFSET 5",
            Some(3),
        )
        .await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert!(s.truncated);
        let rows = all_rows(&svc, s).await;
        assert_eq!(rows, vec![vec![json!(5)], vec![json!(6)], vec![json!(7)]]);
        let s = run_to_end(
            &svc,
            "SELECT n FROM big ORDER BY n LIMIT 2 OFFSET 5",
            Some(3),
        )
        .await;
        assert!(!s.truncated);
        assert_eq!(s.total_rows, Some(2));
        let s = run_to_end(&svc, "SELECT count(*) AS c FROM big", Some(1)).await;
        assert!(!s.truncated);
        assert_eq!(all_rows(&svc, s).await, vec![vec![json!(50_000)]]);
    }

    #[tokio::test]
    async fn pages_respect_max_bytes_and_cursor_walks_all_rows() {
        let svc = service_over(vec![big_table()], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT n FROM big", Some(2000)).await;
        let mut seen = Vec::new();
        let mut cursor = Some(0);
        while let Some(c) = cursor {
            let p = svc.results("alice", &s.id, c, Some(1024)).unwrap();
            let bytes: usize = p
                .rows
                .iter()
                .map(|r| serde_json::to_string(r).unwrap().len() + 1)
                .sum();
            assert!(bytes <= 1024 + 16, "{bytes}");
            seen.extend(p.rows.iter().map(|r| r[0].as_i64().unwrap()));
            cursor = p.next_cursor;
        }
        assert_eq!(seen, (0..2000).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn oversized_cell_is_cut_and_counted() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Utf8,
            false,
        )]));
        let col: ArrayRef = Arc::new(arrow::array::StringArray::from(vec!["x".repeat(100_000)]));
        let wide = ("wide", RecordBatch::try_new(schema, vec![col]).unwrap());
        let svc = service_over(vec![wide], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT s FROM wide", None).await;
        let page = s.first_page.unwrap();
        let cell = page.rows[0][0].as_str().unwrap();
        assert_eq!(cell.len(), 8192 + "…".len());
        assert!(cell.ends_with('…'));
        assert_eq!(page.truncated_cells, 1);
    }

    /// `wide(s)`: `rows` rows of a `width`-byte string.
    fn wide_table(rows: usize, width: usize) -> (&'static str, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Utf8,
            false,
        )]));
        let col: ArrayRef = Arc::new(arrow::array::StringArray::from(vec![
            "w".repeat(width);
            rows
        ]));
        ("wide", RecordBatch::try_new(schema, vec![col]).unwrap())
    }

    #[tokio::test]
    async fn retained_byte_cap_truncates_a_wide_result() {
        let limits = AgentLimits {
            max_retained_bytes: 100_000,
            ..AgentLimits::default()
        };
        let svc = service_over(vec![wide_table(200, 10_000)], limits);
        let s = run_to_end(&svc, "SELECT s FROM wide", Some(1000)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert!(s.truncated);
        assert_eq!(s.truncated_by, Some(TruncatedBy::MaxRetainedBytes));
        // Execution was not capped, so the count is exact.
        assert_eq!(s.total_rows, Some(200));
        // Cells are cut to max_cell_bytes as they are kept, so about 8 KB
        // of each 10 KB row counts.
        let rows = all_rows(&svc, s).await.len();
        assert!(rows > 0 && rows < 20, "{rows}");
        assert!(svc.retained_budget.used() <= 100_000);
        // A result under both caps reports no truncation.
        let s = run_to_end(&svc, "SELECT s FROM wide LIMIT 2", Some(1000)).await;
        assert_eq!(
            (s.truncated, s.truncated_by, s.total_rows),
            (false, None, Some(2))
        );
        let s = run_to_end(&svc, "SELECT s FROM wide", Some(3)).await;
        assert_eq!(s.truncated_by, Some(TruncatedBy::MaxRows));
    }

    /// What one full `SELECT s FROM wide` over `wide_table(10, 1000)`
    /// retains.
    async fn one_wide_result() -> usize {
        let probe = service_over(vec![wide_table(10, 1000)], AgentLimits::default());
        let s = run_to_end(&probe, "SELECT s FROM wide", None).await;
        assert_eq!(s.truncated_by, None);
        let one = probe.retained_budget.used();
        assert!(one > 0);
        one
    }

    async fn run_as(svc: &AgentQueryService, user: &str, sql: &str) -> StatementStatus {
        svc.submit(user, req(sql), Duration::from_secs(30), None)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn one_user_cannot_starve_another() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: 2 * one + one / 2,
                max_total_retained_bytes: 3 * one,
                ..AgentLimits::default()
            },
        );
        // alice keeps submitting wide statements and never releases them:
        // past her share she evicts her own oldest, never anyone else's.
        let mut alice = Vec::new();
        for _ in 0..6 {
            let s = run_as(&svc, "alice", sql).await;
            assert_eq!(s.truncated_by, None, "alice's own are evicted for room");
            alice.push(s.id);
            assert!(svc.retained_budget.used_by("alice") <= 2 * one + one / 2);
        }
        let live: Vec<_> = alice
            .iter()
            .filter(|id| svc.results("alice", id, 0, None).is_ok())
            .collect();
        assert_eq!(live.len(), 2, "her two most recent results stay");
        assert_eq!(live, [&alice[4], &alice[5]]);
        // bob still gets his full result.
        let b = run_as(&svc, "bob", sql).await;
        assert_eq!((b.truncated_by, b.total_rows), (None, Some(10)));
        assert_eq!(svc.retained_budget.used_by("bob"), one);
    }

    #[tokio::test]
    async fn server_budget_evicts_own_then_fully_read_then_least_recently_used() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: 2 * one + one / 2,
                max_total_retained_bytes: 2 * one + one / 2,
                // Two rows per page, so the inline first page is not all.
                default_page_bytes: 2100,
                ..AgentLimits::default()
            },
        );
        let a = run_as(&svc, "alice", sql).await;
        let b = run_as(&svc, "alice", sql).await;
        assert!(a.first_page.as_ref().unwrap().next_cursor.is_some());
        // b is read to the end; a, older, is not.
        assert_eq!(all_rows(&svc, b.clone()).await.len(), 10);
        // Checked without a request, which would touch the statement.
        let alive = |id: &str| lock(&svc.statements).contains_key(id);

        // bob needs room: the fully read b goes first, although a is older.
        let c = run_as(&svc, "bob", sql).await;
        assert_eq!(c.truncated_by, None);
        assert!(alive(&a.id) && !alive(&b.id));
        // bob needs room again: his own c goes before alice's older a.
        let d = run_as(&svc, "bob", sql).await;
        assert_eq!(d.truncated_by, None);
        assert!(alive(&a.id) && !alive(&c.id) && alive(&d.id));
        assert!(svc.retained_budget.used() <= 2 * one + one / 2);
        // Among other users' statements, the least recently used goes: a
        // (alice's, older) before e (carol's).
        let e = run_as(&svc, "carol", sql).await;
        assert_eq!(e.truncated_by, None);
        assert!(!alive(&a.id) && alive(&d.id) && alive(&e.id));
        // Evicted statements say why they are gone.
        let err = svc.results("alice", &a.id, 0, None).unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        assert!(err.message.contains("evicted"), "{}", err.message);
        assert!(err.hint.is_some());
        let err = svc.results("alice", "no-such-id", 0, None).unwrap_err();
        assert!(!err.message.contains("evicted"));
    }

    #[tokio::test]
    async fn eviction_that_cannot_cover_the_shortfall_evicts_nothing() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: one + one / 2,
                ..AgentLimits::default()
            },
        );
        let big = run_as(&svc, "alice", sql).await;
        let small = run_as(&svc, "alice", "SELECT s FROM wide LIMIT 1").await;
        assert_eq!((big.truncated_by, small.truncated_by), (None, None));
        // A page request still holds big's rows, so evicting it frees nothing.
        let pin = {
            let statement = lock(&svc.statements).get(&big.id).cloned().unwrap();
            let inner = statement.lock();
            match &inner.phase {
                Phase::Finished(output) => output.retained.clone(),
                _ => unreachable!(),
            }
        };
        // small alone cannot cover what the next statement lacks: keep it.
        let next = run_as(&svc, "alice", sql).await;
        assert_eq!(next.truncated_by, Some(TruncatedBy::UserBudget));
        let alive = |id: &str| lock(&svc.statements).contains_key(id);
        assert!(
            alive(&big.id) && alive(&small.id),
            "nothing was evicted for nothing"
        );
        // Once the pin is gone, big covers it and is evicted.
        drop(pin);
        let last = run_as(&svc, "alice", sql).await;
        assert_eq!(last.truncated_by, None);
        assert!(!alive(&big.id) && alive(&small.id));
    }

    #[tokio::test]
    async fn a_held_statement_is_not_evicted_for_nothing() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: 2 * one + one / 2,
                ..AgentLimits::default()
            },
        );
        // The current-thread test runtime finishes each run task (dropping
        // its Arc) before run_as returns, so only the registry holds a and b.
        let a = run_as(&svc, "alice", sql).await;
        let b = run_as(&svc, "alice", sql).await;
        // A request (a poll, a page) holds a, the least recently used:
        // dropping it from the registry would free nothing.
        let held = lock(&svc.statements).get(&a.id).cloned().unwrap();
        let c = run_as(&svc, "alice", sql).await;
        assert_eq!(c.truncated_by, None);
        let alive = |id: &str| lock(&svc.statements).contains_key(id);
        assert!(alive(&a.id), "the held statement is skipped, not evicted");
        assert!(!alive(&b.id) && alive(&c.id), "b alone covers it");
        assert!(svc.retained_budget.used_by("alice") <= 2 * one + one / 2);
        drop(held);
    }

    #[tokio::test]
    async fn a_shortfall_gone_by_eviction_time_evicts_nothing() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: 2 * one + one / 2,
                ..AgentLimits::default()
            },
        );
        let a = run_as(&svc, "alice", sql).await;
        let b = run_as(&svc, "alice", sql).await;
        let budget = Arc::clone(&svc.retained_budget);
        let missing = || budget.missing("alice", one, Shortfall::User);
        // A collector's try_grow of `one` fails here ...
        assert!(missing() > 0);
        // ... then a concurrent DELETE frees enough before it evicts.
        svc.cancel("alice", &a.id).await.unwrap();
        assert_eq!(missing(), 0);
        let retry = evict_retained(
            &svc.statements,
            &svc.evicted,
            "alice",
            Shortfall::User,
            &missing,
        );
        assert!(retry, "the collector just retries");
        assert!(lock(&svc.statements).contains_key(&b.id), "b is kept");
    }

    #[tokio::test]
    async fn a_concurrent_take_does_not_stop_eviction_early() {
        let sql = "SELECT s FROM wide";
        let one = one_wide_result().await;
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                max_retained_bytes: one,
                max_user_retained_bytes: 3 * one,
                ..AgentLimits::default()
            },
        );
        let a = run_as(&svc, "alice", sql).await;
        let b = run_as(&svc, "alice", sql).await;
        // What is missing reads `one` before the first eviction and, as if
        // another collector took the freed bytes at once, `one` again after
        // it; then nothing.
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let missing = || match reads.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => one,
            _ => 0,
        };
        let retry = evict_retained(
            &svc.statements,
            &svc.evicted,
            "alice",
            Shortfall::User,
            &missing,
        );
        assert!(retry, "the first eviction did free its bytes");
        let alive = |id: &str| lock(&svc.statements).contains_key(id);
        assert!(!alive(&a.id) && !alive(&b.id));
        assert_eq!(svc.retained_budget.used(), 0);
    }

    #[tokio::test]
    async fn a_reaper_pass_leaves_ended_statements_evictable() {
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                idle_timeout: Duration::from_secs(1),
                max_wait: Duration::from_secs(1),
                ..AgentLimits::default()
            },
        );
        let done = run_to_end(&svc, "SELECT s FROM wide", None).await;
        assert_eq!(done.state, StatementState::Finished);
        let (svc, _dropped) = hanging(svc);
        let live = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        // Both are idle; one more request keeps `done` from being reaped.
        svc.status("alice", &done.id, Duration::ZERO, None)
            .await
            .unwrap();
        // Mid-pass, the reaper holds only what it is about to cancel: the
        // ended statement's sole holder is still the registry.
        let abandoned = svc.reap_ended();
        assert_eq!(abandoned.len(), 1);
        assert_eq!(abandoned[0].id, live.id);
        let map = lock(&svc.statements);
        assert_eq!(Arc::strong_count(&map[&done.id]), 1);
    }

    /// A reaper pass touches an abandoned statement before its cancel task
    /// runs, so the next pass does not spawn a second cancel while the
    /// first may still wait for a poll.
    #[tokio::test]
    async fn a_reaper_pass_does_not_repeat_a_pending_cancel() {
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                idle_timeout: Duration::from_secs(1),
                max_wait: Duration::from_secs(1),
                ..AgentLimits::default()
            },
        );
        let (svc, _dropped) = hanging(svc);
        let live = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        // Single-threaded: the spawned cancel has not run yet.
        svc.reap();
        let statement = lock(&svc.statements).get(&live.id).cloned().unwrap();
        assert!(!statement.is_terminal(), "the cancel ran inline");
        drop(statement);
        assert!(svc.reap_ended().is_empty(), "picked up again");
    }

    /// A client cancel whose task fails (here the runtime is shutting
    /// down, so the task is dropped as it is spawned) has no outcome: the
    /// statement may still be running, so it is kept, not released as if
    /// it had ended.
    #[test]
    fn a_failed_cancel_task_does_not_release_the_statement() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (svc, tracker) = runtime.block_on(async { service() });
        let statement = svc
            .register(
                &ClientSession::for_agent("alice", None, None),
                "SELECT 1".into(),
                10,
                None,
                QueryTags::new(),
            )
            .unwrap();
        let _switch = svc.kill_switch(&statement);
        let handle = runtime.handle().clone();
        drop(runtime);
        let status = handle.block_on(svc.cancel("alice", &statement.id)).unwrap();
        assert_ne!(status.state, StatementState::Cancelled);
        assert!(
            lock(&svc.statements).contains_key(&statement.id),
            "released as if it had ended"
        );
        assert!(!tracker
            .get_query(&statement.tracker_id)
            .unwrap()
            .state
            .is_terminal());
    }

    /// A reaper cancel still waiting (here: not yet run) is not repeated by
    /// a later pass that finds the statement idle again: one cancel task
    /// per abandoned statement, however long its kill waits.
    #[tokio::test]
    async fn a_reaper_cancel_in_flight_is_not_started_again() {
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                idle_timeout: Duration::from_secs(1),
                max_wait: Duration::from_secs(1),
                ..AgentLimits::default()
            },
        );
        let (svc, _dropped) = hanging(svc);
        let live = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        let statement = lock(&svc.statements).get(&live.id).cloned().unwrap();
        let idle =
            || statement.lock().last_access = tokio::time::Instant::now() - Duration::from_secs(2);
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };
        idle();
        let before = tasks();
        // Single-threaded: the spawned cancel has not run yet.
        svc.reap();
        assert_eq!(tasks(), before + 1, "one cancel task");
        idle();
        svc.reap();
        assert_eq!(tasks(), before + 1, "a second cancel task was spawned");
        // Once it ran, the statement is cancelled.
        for _ in 0..100 {
            if statement.is_terminal() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(statement.is_terminal());
        assert!(!statement.reaping.load(Ordering::SeqCst));
    }

    /// A statement that ends on its own while the reaper's cancel is on its
    /// way is not kept for another idle period: the next pass releases it
    /// like any ended, idle statement (as a DELETE racing completion does).
    #[tokio::test]
    async fn a_statement_that_ends_during_a_reaper_cancel_is_not_kept() {
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                idle_timeout: Duration::from_secs(1),
                max_wait: Duration::from_secs(1),
                ..AgentLimits::default()
            },
        );
        let (svc, _dropped) = hanging(svc);
        let live = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        let statement = lock(&svc.statements).get(&live.id).cloned().unwrap();
        statement.lock().last_access = tokio::time::Instant::now() - Duration::from_secs(2);
        // Single-threaded: the spawned cancel has not run yet, so the
        // statement ends first.
        svc.reap();
        let ended = AgentError::new(AgentErrorCode::Cancelled, "ended meanwhile");
        assert!(stop_statement(
            svc.engine.core.query_tracker(),
            &statement,
            ended,
            "test"
        ));
        for _ in 0..100 {
            if !statement.reaping.load(Ordering::SeqCst) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!statement.reaping.load(Ordering::SeqCst));
        assert!(
            statement.idle() > Duration::from_secs(1),
            "a cancel that applied nothing must not reset the idle clock"
        );
        drop(statement);
        svc.reap();
        assert!(!lock(&svc.statements).contains_key(&live.id));
    }

    /// A distributed executor that streams `batches` wide batches into the
    /// sink, checking after each that the statement holds no more than
    /// `cap` bytes, and simulates one retry (reset) halfway.
    struct StreamingExecutor {
        budget: Arc<RetainedBudget>,
        cap: usize,
        batches: usize,
        peak: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl DistributedExecutor for StreamingExecutor {
        async fn execute(
            &self,
            _plan: LogicalPlan,
            _exec_ctx: &ExecutionContext,
        ) -> Result<Vec<RecordBatch>, ArnebError> {
            unreachable!("the agent path streams through execute_into")
        }

        async fn execute_into(
            &self,
            _plan: LogicalPlan,
            _exec_ctx: &ExecutionContext,
            sink: &mut dyn crate::handler::BatchSink,
        ) -> Result<(), ArnebError> {
            let (_, wide) = wide_table(10, 5_000);
            for attempt in 0..2 {
                sink.reset();
                let n = if attempt == 0 { 3 } else { self.batches };
                for _ in 0..n {
                    sink.push(wide.clone());
                    let used = self.budget.used();
                    self.peak.fetch_max(used, Ordering::SeqCst);
                    assert!(used <= self.cap, "{used} > {}", self.cap);
                }
            }
            Ok(())
        }

        fn has_workers(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn distributed_root_stage_streams_into_the_collector() {
        let cap = 200_000;
        let svc = service_over(
            vec![wide_table(10, 5_000)],
            AgentLimits {
                max_retained_bytes: cap,
                ..AgentLimits::default()
            },
        );
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let budget = Arc::clone(&svc.retained_budget);
        let svc = svc.with_distributed_executor(Arc::new(StreamingExecutor {
            budget,
            cap,
            batches: 100,
            peak: Arc::clone(&peak),
        }));
        let s = run_to_end(&svc, "SELECT s FROM wide", Some(5000)).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        // Only the retried attempt counts: 100 batches of 10 rows.
        assert_eq!(s.total_rows, Some(1000));
        assert_eq!(s.truncated_by, Some(TruncatedBy::MaxRetainedBytes));
        assert!(peak.load(Ordering::SeqCst) > 0);
        assert!(svc.retained_budget.used() <= cap);
    }

    #[tokio::test(start_paused = true)]
    async fn reaping_releases_retained_bytes() {
        let sql = "SELECT s FROM wide";
        let svc = service_over(
            vec![wide_table(10, 1000)],
            AgentLimits {
                idle_timeout: Duration::from_secs(1),
                ..AgentLimits::default()
            },
        );
        run_to_end(&svc, sql, None).await;
        run_as(&svc, "bob", sql).await;
        assert!(svc.retained_budget.used() > 0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        svc.reap();
        assert_eq!(svc.retained_budget.used(), 0);
    }

    #[tokio::test]
    async fn results_before_finish_is_invalid_argument() {
        let (svc, _) = service();
        let (svc, _dropped) = hanging(svc);
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        let err = svc.results("alice", &s.id, 0, None).unwrap_err();
        assert_invalid(err, "finished");
    }

    #[tokio::test]
    async fn cursor_past_end_is_invalid_argument() {
        let (svc, _) = service();
        let s = run_to_end(&svc, "SELECT l_quantity FROM lineitem", None).await;
        assert!(svc
            .results("alice", &s.id, 2, None)
            .unwrap()
            .rows
            .is_empty());
        let err = svc.results("alice", &s.id, 3, None).unwrap_err();
        assert_invalid(err, "0..=2");
    }

    #[tokio::test]
    async fn max_rows_above_ceiling_is_refused() {
        let (svc, _) = service();
        for n in [0, 10_001] {
            let mut r = req("SELECT 1");
            r.max_rows = Some(n);
            let err = svc
                .submit("alice", r, Duration::ZERO, None)
                .await
                .unwrap_err();
            assert_invalid(err, "1..=10000");
        }
        let (svc, _) = service();
        let s = run_to_end(&svc, "SELECT 1", None).await;
        for n in [0, 4_194_305] {
            let err = svc.results("alice", &s.id, 0, Some(n)).unwrap_err();
            assert_invalid(err, "1..=4194304");
        }
    }

    /// DDL runs like on pgwire and finishes with Trino's `update_type`;
    /// CTAS also returns the `rows` it wrote.
    #[tokio::test]
    async fn ddl_statement_finishes_with_its_update_type() {
        let (svc, _) = service();
        let s = run_to_end(&svc, "CREATE TABLE memory.default.t AS SELECT 1 AS x", None).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert_eq!(s.update_type.as_deref(), Some("CREATE TABLE AS"));
        let s = run_to_end(&svc, "DROP TABLE memory.default.t", None).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        assert_eq!(s.update_type.as_deref(), Some("DROP TABLE"));
    }

    /// A user without OWNERSHIP on the target is refused with `forbidden`.
    #[tokio::test]
    async fn write_without_privilege_fails_forbidden() {
        let (svc, _) = service();
        let rules = arneb_catalog::AccessRules::from_json(
            r#"{"tables": [{"user": "alice", "privileges": ["SELECT"]}]}"#,
        )
        .unwrap();
        let svc = svc.with_access_rules(Some(Arc::new(rules)));
        let s = run_to_end(&svc, "CREATE TABLE memory.default.t AS SELECT 1 AS x", None).await;
        assert_eq!(s.state, StatementState::Failed);
        let error = s.error.expect("an error body");
        assert_eq!(error.code, AgentErrorCode::Forbidden, "{error:?}");
        assert!(error.message.contains("requires OWNERSHIP"), "{error:?}");
    }

    /// A read-only server, or a read-only request, refuses writes with
    /// `forbidden`; reads still run.
    #[tokio::test]
    async fn read_only_refuses_writes() {
        let ctas = "CREATE TABLE memory.default.t AS SELECT 1 AS x";
        for (server, request) in [(true, false), (false, true)] {
            let (svc, _) = service_with(AgentLimits {
                read_only: server,
                ..AgentLimits::default()
            });
            let mut r = req(ctas);
            r.read_only = request;
            let s = svc
                .submit("alice", r, Duration::from_secs(30), None)
                .await
                .unwrap();
            assert_eq!(s.state, StatementState::Failed, "{server} {request}");
            let error = s.error.expect("an error body");
            assert_eq!(error.code, AgentErrorCode::Forbidden, "{error:?}");
            assert!(error.message.contains("read-only"), "{error:?}");
            for sql in ["DELETE FROM memory.default.lineitem", "DROP TABLE lineitem"] {
                let mut r = req(sql);
                r.read_only = request;
                let s = svc
                    .submit("alice", r, Duration::from_secs(30), None)
                    .await
                    .unwrap();
                assert_eq!(s.state, StatementState::Failed, "{sql}");
                assert_eq!(s.error.unwrap().code, AgentErrorCode::Forbidden, "{sql}");
            }
            let mut r = req("SELECT count(*) FROM lineitem");
            r.read_only = request;
            let s = svc
                .submit("alice", r, Duration::from_secs(30), None)
                .await
                .unwrap();
            assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
        }
        // SQL naming a virtual schema plans against virtual catalogs, which
        // are read-only for a read-only statement too: the guard refuses.
        let (svc, _) = service_with(AgentLimits {
            read_only: true,
            ..AgentLimits::default()
        });
        for sql in [
            "DROP TABLE memory.default.mem /* system.runtime.queries */",
            "DROP TABLE memory.default.mem /* information_schema */",
        ] {
            let s = run_to_end(&svc, sql, None).await;
            assert_eq!(s.state, StatementState::Failed, "{sql}");
            let error = s.error.expect("an error body");
            assert_eq!(error.code, AgentErrorCode::Forbidden, "{sql}: {error:?}");
            assert!(error.message.contains("read-only"), "{error:?}");
        }
        // Without either, the same write runs: read-only is per statement.
        let (svc, _) = service();
        let s = run_to_end(&svc, ctas, None).await;
        assert_eq!(s.state, StatementState::Finished, "{:?}", s.error);
    }

    /// Tags reach the tracker (`system.runtime.queries`, the queries API);
    /// invalid ones are refused before anything is registered.
    #[tokio::test]
    async fn tags_are_recorded_and_validated() {
        let (svc, tracker) = service();
        let mut r = req("SELECT 1");
        r.tags = BTreeMap::from([("agent".to_string(), "claude-code".to_string())]);
        let s = svc
            .submit("alice", r, Duration::from_secs(30), None)
            .await
            .unwrap();
        let info = tracker
            .list_queries(None)
            .into_iter()
            .find(|q| q.query_id.to_string() == s.id)
            .unwrap();
        assert_eq!(info.tags["agent"], "claude-code");
        let s = run_as(&svc, "alice", "SELECT tags FROM system.runtime.queries").await;
        let rows = all_rows(&svc, s).await;
        assert!(
            rows.iter().any(|r| r[0] == json!("agent=claude-code")),
            "{rows:?}"
        );
        let before = tracker.list_queries(None).len();
        for bad in [
            BTreeMap::from([("bad key".to_string(), "v".to_string())]),
            BTreeMap::from([("k".to_string(), "a,b".to_string())]),
            BTreeMap::from([("k".to_string(), String::new())]),
            (0..=crate::agent::MAX_TAGS)
                .map(|i| (format!("k{i}"), "v".to_string()))
                .collect(),
        ] {
            let mut r = req("SELECT 1");
            r.tags = bad;
            let err = svc
                .submit("alice", r, Duration::from_secs(30), None)
                .await
                .unwrap_err();
            assert_invalid(err, "tags");
        }
        assert_eq!(tracker.list_queries(None).len(), before);
    }

    /// A finished statement without a result set reports its update type and
    /// an empty first page.
    #[test]
    fn update_statement_reports_update_type_without_rows() {
        let statement = Statement::new(QueryId::new(), "alice", "USE x".into(), 10);
        statement.end(Phase::Finished(FinishedOutput {
            columns: None,
            update_type: Some("USE".into()),
            retained: crate::agent::results::retain(
                Vec::new(),
                10,
                1 << 20,
                &RetainedBudget::new(1 << 20, 1 << 20),
            ),
        }));
        let s = statement.status(
            &AgentLimits::default(),
            AgentLimits::default().default_page_bytes,
        );
        assert_eq!(s.state, StatementState::Finished);
        assert_eq!(s.update_type.as_deref(), Some("USE"));
        assert_eq!(s.total_rows, Some(0));
        let page = s.first_page.unwrap();
        assert!(page.rows.is_empty() && page.next_cursor.is_none());
    }

    fn service() -> (AgentQueryService, Arc<QueryTracker>) {
        service_with(AgentLimits::default())
    }

    fn req(sql: &str) -> SubmitRequest {
        SubmitRequest {
            sql: sql.to_string(),
            catalog: None,
            schema: None,
            max_rows: None,
            ..Default::default()
        }
    }

    /// Executes every plan by never returning.
    struct HangingExecutor {
        dropped: Arc<AtomicBool>,
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl DistributedExecutor for HangingExecutor {
        async fn execute(
            &self,
            _plan: LogicalPlan,
            _exec_ctx: &ExecutionContext,
        ) -> Result<Vec<RecordBatch>, ArnebError> {
            let _guard = DropFlag(Arc::clone(&self.dropped));
            std::future::pending::<()>().await;
            Ok(Vec::new())
        }

        fn has_workers(&self) -> bool {
            true
        }
    }

    const HANGING_SQL: &str = "SELECT l_quantity FROM lineitem";

    fn hanging(svc: AgentQueryService) -> (AgentQueryService, Arc<AtomicBool>) {
        let dropped = Arc::new(AtomicBool::new(false));
        let svc = svc.with_distributed_executor(Arc::new(HangingExecutor {
            dropped: Arc::clone(&dropped),
        }));
        (svc, dropped)
    }

    /// Polls until `id` reaches `state`.
    async fn wait_for_state(svc: &AgentQueryService, id: &str, state: StatementState) {
        for _ in 0..100 {
            let s = svc
                .status("alice", id, Duration::from_millis(50), None)
                .await
                .unwrap();
            if s.state == state {
                return;
            }
        }
        panic!("statement {id} never reached {state:?}");
    }

    async fn yield_many() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn submit_then_poll_reaches_finished() {
        let (svc, _) = service();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        assert!(matches!(
            s.state,
            StatementState::Queued | StatementState::Running | StatementState::Finished
        ));
        let s = svc
            .status("alice", &s.id, Duration::from_secs(2), None)
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
        assert_eq!(s.total_rows, Some(1));
        assert!(!s.truncated);
        assert_eq!(s.columns.as_ref().map(Vec::len), Some(1));
        assert!(s.error.is_none());
    }

    #[tokio::test]
    async fn submit_with_wait_returns_finished_inline() {
        let (svc, _) = service();
        let s = svc
            .submit(
                "alice",
                req("SELECT l_quantity FROM lineitem"),
                Duration::from_secs(5),
                None,
            )
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
        assert_eq!(s.total_rows, Some(2));
        let columns = s.columns.unwrap();
        assert_eq!(columns[0].name, "l_quantity");
        assert_eq!(columns[0].type_name, "bigint");
    }

    #[tokio::test]
    async fn poll_returns_within_wait_while_queued() {
        let admission = AdmissionController::new(1, 10);
        let (svc, _) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        let start = std::time::Instant::now();
        let s = svc
            .status("alice", &s.id, Duration::from_millis(200), None)
            .await
            .unwrap();
        let took = start.elapsed();
        assert!(took >= Duration::from_millis(150), "{took:?}");
        assert!(took < Duration::from_millis(200 + 500), "{took:?}");
        assert_eq!(s.state, StatementState::Queued);
        assert_eq!(s.queue_position, Some(1));
    }

    #[tokio::test]
    async fn queue_position_is_live() {
        let admission = AdmissionController::new(1, 10);
        let (svc, _) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let held = admission.admit("held").unwrap().wait().await;
        let ahead = admission.admit("ahead").unwrap();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        let mut position = None;
        for _ in 0..100 {
            position = svc
                .status("alice", &s.id, Duration::ZERO, None)
                .await
                .unwrap()
                .queue_position;
            if position.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(position, Some(2));
        drop(ahead); // leaves the queue: the statement moves up
        let st = svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(
            (st.state, st.queue_position),
            (StatementState::Queued, Some(1))
        );
        drop(held); // the slot goes to the statement
        let st = svc
            .status("alice", &s.id, Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(
            (st.state, st.queue_position),
            (StatementState::Finished, None)
        );
    }

    #[tokio::test]
    async fn wait_is_capped_at_max_wait() {
        let admission = AdmissionController::new(1, 10);
        let (svc, _) = service_with(AgentLimits {
            max_wait: Duration::from_millis(100),
            ..AgentLimits::default()
        });
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        let start = std::time::Instant::now();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(s.state, StatementState::Queued);
    }

    #[tokio::test]
    async fn cancel_running_statement_marks_cancelled_and_tracker_cancelled() {
        let (svc, tracker) = service();
        let (svc, dropped) = hanging(svc);
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        wait_for_state(&svc, &s.id, StatementState::Running).await;
        let c = svc.cancel("alice", &s.id).await.unwrap();
        assert_eq!(c.state, StatementState::Cancelled);
        assert_eq!(c.error.unwrap().code, AgentErrorCode::Cancelled);
        let info = tracker
            .list_queries(None)
            .into_iter()
            .find(|q| q.query_id.to_string() == s.id)
            .unwrap();
        assert_eq!(info.state, QueryState::Cancelled);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.load(Ordering::SeqCst), "execution was not aborted");
    }

    #[tokio::test]
    async fn tracker_kill_cancels_an_agent_statement() {
        let (svc, tracker) = service();
        let (svc, dropped) = hanging(svc);
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        wait_for_state(&svc, &s.id, StatementState::Running).await;
        let id = tracker
            .list_queries(None)
            .into_iter()
            .find(|q| q.query_id.to_string() == s.id)
            .unwrap()
            .query_id;
        assert!(matches!(
            tracker.kill_query(&id, "root").await.unwrap(),
            arneb_scheduler::KillOutcome::Killed { .. }
        ));
        let status = svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(status.state, StatementState::Cancelled);
        let error = status.error.unwrap();
        assert_eq!(error.code, AgentErrorCode::Cancelled);
        assert!(
            error.message.contains("cancelled by root"),
            "{}",
            error.message
        );
        assert_eq!(tracker.get_query(&id).unwrap().state, QueryState::Cancelled);
        for _ in 0..100 {
            if dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(dropped.load(Ordering::SeqCst), "execution was not aborted");
    }

    /// One row of `n`, pushed into `statement`'s collector.
    fn one_row(svc: &AgentQueryService, statement: &Statement) -> Collector {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            false,
        )]));
        let column: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let mut collector = svc.collector(statement);
        crate::handler::BatchSink::push(
            &mut collector,
            RecordBatch::try_new(schema, vec![column]).unwrap(),
        );
        collector
    }

    fn no_output() -> QueryOutput {
        QueryOutput {
            columns: None,
            batches: Vec::new(),
            update_type: None,
            headers: Vec::new(),
        }
    }

    /// A kill that lands after the work completed, before `complete`
    /// recorded it: the kill is not applied and the statement keeps its
    /// real result.
    #[tokio::test]
    async fn a_kill_after_the_work_completed_keeps_the_result() {
        let (svc, tracker) = service();
        let statement = svc
            .register(
                &ClientSession::for_agent("alice", None, None),
                "SELECT 1".into(),
                10,
                None,
                QueryTags::new(),
            )
            .unwrap();
        let id = statement.tracker_id;
        let switch = svc.kill_switch(&statement);
        assert_eq!(switch.guard(async { "done" }).await, Some("done"));
        assert_eq!(
            tracker.kill_query(&id, "root").await.unwrap(),
            arneb_scheduler::KillOutcome::NotApplied {
                state: QueryState::Queued
            }
        );
        let collector = one_row(&svc, &statement);
        svc.complete(&statement, no_output(), collector);
        let status = svc
            .status("alice", &statement.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(status.state, StatementState::Finished);
        assert_eq!(status.total_rows, Some(1));
        let info = tracker.get_query(&id).unwrap();
        assert_eq!(info.state, QueryState::Finished);
        assert_eq!(info.rows, Some(1));
    }

    /// A client cancel that lands after the work returned, before
    /// `complete` ran, leaves the outcome to `complete` (the kill switch
    /// keeps it) and still releases the statement, as a DELETE racing
    /// completion does: its id answers not_found, and its rows go with it.
    #[tokio::test]
    async fn a_client_cancel_after_the_work_returned_keeps_the_result() {
        let (svc, tracker) = service();
        let statement = svc
            .register(
                &ClientSession::for_agent("alice", None, None),
                "SELECT 1".into(),
                10,
                None,
                QueryTags::new(),
            )
            .unwrap();
        let switch = svc.kill_switch(&statement);
        assert_eq!(switch.guard(async { "done" }).await, Some("done"));
        let c = svc.cancel("alice", &statement.id).await.unwrap();
        assert_ne!(c.state, StatementState::Cancelled);
        assert!(!statement.is_terminal(), "the cancel relabelled the result");
        let err = svc
            .status("alice", &statement.id, Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound, "the cancel released it");
        let collector = one_row(&svc, &statement);
        svc.complete(&statement, no_output(), collector);
        assert_eq!(
            statement.status_with(&svc.limits, None).state,
            StatementState::Finished
        );
        assert_eq!(
            tracker.get_query(&statement.tracker_id).unwrap().state,
            QueryState::Finished
        );
        drop(statement);
        assert_eq!(svc.retained_budget.used(), 0, "the rows went with it");
    }

    /// A client cancel (or the reaper) that lands while the poll completing
    /// the work is in flight waits for that poll and is not applied: the
    /// statement keeps its real outcome. (The poll blocks briefly so the
    /// cancel, on another worker, arrives inside it.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_cancel_during_the_completing_poll_keeps_the_result() {
        let (svc, tracker) = service();
        let statement = svc
            .register(
                &ClientSession::for_agent("alice", None, None),
                "INSERT INTO t".into(),
                10,
                None,
                QueryTags::new(),
            )
            .unwrap();
        let switch = svc.kill_switch(&statement);
        let (t, s) = (Arc::clone(&tracker), Arc::clone(&statement));
        let cancel = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&cancel);
        let out = switch
            .guard(async move {
                let handle = tokio::spawn(async move {
                    let error = AgentError::new(AgentErrorCode::Cancelled, "cancelled");
                    cancel_statement(&t, &s, error, "client").await
                });
                std::thread::sleep(Duration::from_millis(200));
                assert!(!handle.is_finished(), "the cancel waits for the poll");
                *slot.lock().unwrap() = Some(handle);
                "inserted"
            })
            .await;
        assert_eq!(out, Some("inserted"));
        let handle = cancel.lock().unwrap().take().unwrap();
        assert_eq!(
            handle.await.unwrap(),
            Some(false),
            "the cancel must not apply"
        );
        assert!(!statement.is_terminal(), "the cancel relabelled the result");
        let collector = one_row(&svc, &statement);
        svc.complete(&statement, no_output(), collector);
        assert_eq!(
            statement.status_with(&svc.limits, None).state,
            StatementState::Finished
        );
        assert_eq!(
            tracker.get_query(&statement.tracker_id).unwrap().state,
            QueryState::Finished
        );
    }

    /// A kill before the task starts (the canceller is registered before
    /// the spawn) stops all of the work: the statement turns cancelled and
    /// its task does nothing.
    #[tokio::test]
    async fn a_kill_before_the_task_starts_stops_the_work() {
        let (svc, tracker) = service();
        let statement = svc
            .register(
                &ClientSession::for_agent("alice", None, None),
                "SELECT 1".into(),
                10,
                None,
                QueryTags::new(),
            )
            .unwrap();
        let id = statement.tracker_id;
        let switch = svc.kill_switch(&statement);
        assert!(matches!(
            tracker.kill_query(&id, "root").await.unwrap(),
            arneb_scheduler::KillOutcome::Killed { .. }
        ));
        assert!(switch.kill().await, "already killed");
        let session = ClientSession::for_agent("alice", None, None);
        svc.clone()
            .run(Arc::clone(&statement), session, switch)
            .await;
        let status = svc
            .status("alice", &statement.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(status.state, StatementState::Cancelled);
        let error = status.error.unwrap();
        assert_eq!(error.code, AgentErrorCode::Cancelled);
        assert_eq!(error.message, "Statement was cancelled by root");
        let info = tracker.get_query(&id).unwrap();
        assert_eq!(info.state, QueryState::Cancelled);
        assert_eq!(info.rows, None);
    }

    #[tokio::test]
    async fn delete_releases_a_terminal_statement() {
        let (svc, tracker) = service();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
        // Deleting a finished statement returns its final status, keeps it
        // finished in the tracker and releases it.
        let c = svc.cancel("alice", &s.id).await.unwrap();
        assert_eq!(c.state, StatementState::Finished);
        assert_eq!(c.total_rows, Some(1));
        assert!(c.first_page.is_none(), "a release does not encode rows");
        let err = svc.cancel("alice", &s.id).await.unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        let info = tracker.list_queries(None).pop().unwrap();
        assert_eq!(info.state, QueryState::Finished);

        // A cancelled statement stays cancelled: the second delete returns
        // the same status and releases it.
        let (svc, _) = hanging(svc);
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        let first = svc.cancel("alice", &s.id).await.unwrap();
        let second = svc.cancel("alice", &s.id).await.unwrap();
        assert_eq!(first.state, StatementState::Cancelled);
        assert_eq!(second.state, StatementState::Cancelled);
        assert_eq!(first.elapsed_ms, second.elapsed_ms);
        assert!(svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn delete_racing_completion_still_releases() {
        let svc = service_over(vec![wide_table(10, 1000)], AgentLimits::default());
        let s = run_to_end(&svc, "SELECT s FROM wide", None).await;
        assert!(svc.retained_budget.used() > 0);
        // DELETE saw the statement running, then it finished before the
        // cancel: the cancel finds it ended, and releases it.
        let statement = lock(&svc.statements).get(&s.id).cloned().unwrap();
        let c = svc.cancel_live("alice", &statement).await;
        drop(statement);
        assert_eq!(c.state, StatementState::Finished);
        assert!(c.first_page.is_none(), "a release does not encode rows");
        assert_eq!(svc.retained_budget.used(), 0);
        let err = svc.cancel("alice", &s.id).await.unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
    }

    #[tokio::test]
    async fn deleting_a_finished_statement_releases_its_bytes() {
        let svc = service_over(vec![wide_table(10, 1000)], AgentLimits::default());
        let a = run_to_end(&svc, "SELECT s FROM wide", None).await;
        let one = svc.retained_budget.used();
        assert!(one > 0);
        let b = run_to_end(&svc, "SELECT s FROM wide", None).await;
        assert_eq!(svc.retained_budget.used(), 2 * one);
        svc.cancel("alice", &a.id).await.unwrap();
        assert_eq!(svc.retained_budget.used(), one);
        // Another user cannot release it.
        assert!(svc.cancel("bob", &b.id).await.is_err());
        assert_eq!(svc.retained_budget.used(), one);
        svc.cancel("alice", &b.id).await.unwrap();
        assert_eq!(svc.retained_budget.used(), 0);
    }

    #[tokio::test]
    async fn other_users_statement_is_not_found() {
        let (svc, _) = service();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        let random = QueryId::new().to_string();
        let err = svc
            .status("bob", &s.id, Duration::ZERO, None)
            .await
            .unwrap_err();
        let missing = svc
            .status("bob", &random, Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        assert_eq!(
            err.message,
            missing.message.replace(&random, &s.id),
            "same message shape as for a random id"
        );
        let err = svc.cancel("bob", &s.id).await.unwrap_err();
        let missing = svc.cancel("bob", &random).await.unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        assert_eq!(err.message, missing.message.replace(&random, &s.id));
        // Alice still sees it, and bob's cancel did nothing.
        let s = svc
            .status("alice", &s.id, Duration::from_secs(2), None)
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
    }

    #[tokio::test]
    async fn session_statements_are_refused_with_hint() {
        let (svc, tracker) = service();
        for sql in [
            "USE tpch.tiny",
            "SET SESSION query_max_run_time = '1h'",
            "PREPARE q FROM SELECT 1",
            "COMMIT",
        ] {
            let err = svc
                .submit("alice", req(sql), Duration::ZERO, None)
                .await
                .unwrap_err();
            assert_eq!(err.code, AgentErrorCode::InvalidArgument, "{sql}");
            assert!(err.hint.as_deref().unwrap().contains("catalog"), "{sql}");
        }
        assert!(tracker.list_queries(None).is_empty());
        // SHOW is not a session statement.
        let s = svc
            .submit("alice", req("SHOW CATALOGS"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
    }

    #[tokio::test]
    async fn empty_sql_is_invalid_argument() {
        let (svc, tracker) = service();
        let err = svc
            .submit("alice", req("  ; "), Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::InvalidArgument);
        assert!(tracker.list_queries(None).is_empty());
    }

    #[tokio::test]
    async fn failed_statement_reports_structured_error() {
        let (svc, tracker) = service();
        let s = svc
            .submit(
                "alice",
                req("SELECT l_quantiy FROM lineitem"),
                Duration::from_secs(5),
                None,
            )
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Failed);
        let err = s.error.unwrap();
        assert_eq!(err.code, AgentErrorCode::ColumnNotFound);
        assert_eq!(
            err.location,
            Some(crate::agent::error::SqlLocation { line: 1, column: 8 })
        );
        assert_eq!(err.candidates[0], "l_quantity");
        assert!(err.hint.unwrap().starts_with("did you mean"));
        let info = tracker.list_queries(None).pop().unwrap();
        assert_eq!(info.state, QueryState::Failed);
    }

    #[tokio::test]
    async fn per_user_cap_returns_overloaded() {
        let admission = AdmissionController::new(1, 2000);
        let (svc, tracker) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        for _ in 0..MAX_STATEMENTS_PER_USER {
            svc.submit("alice", req("SELECT 1"), Duration::ZERO, None)
                .await
                .unwrap();
        }
        let err = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::Overloaded);
        assert_eq!(
            err.hint.as_deref(),
            Some("retry after a running statement finishes")
        );
        assert_eq!(tracker.list_queries(None).len(), MAX_STATEMENTS_PER_USER);
        // Another user is not affected.
        svc.submit("bob", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn total_cap_returns_overloaded() {
        let admission = AdmissionController::new(1, 2000);
        let (svc, tracker) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        for i in 0..MAX_STATEMENTS_TOTAL {
            let user = format!("user{}", i / MAX_STATEMENTS_PER_USER);
            svc.submit(&user, req("SELECT 1"), Duration::ZERO, None)
                .await
                .unwrap();
        }
        let err = svc
            .submit("newcomer", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::Overloaded);
        assert_eq!(tracker.list_queries(None).len(), MAX_STATEMENTS_TOTAL);
    }

    #[tokio::test]
    async fn terminal_statements_are_evicted_lru_when_user_cap_is_full() {
        let (svc, tracker) = service();
        let mut ids = Vec::new();
        for _ in 0..MAX_STATEMENTS_PER_USER {
            let s = svc
                .submit("alice", req("SELECT 1"), Duration::from_secs(5), None)
                .await
                .unwrap();
            assert_eq!(s.state, StatementState::Finished);
            ids.push(s.id);
        }
        // Touch all but the first, so the first is least recently accessed.
        for id in &ids[1..] {
            svc.status("alice", id, Duration::ZERO, None).await.unwrap();
        }
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(s.state, StatementState::Finished);
        let err = svc
            .status("alice", &ids[0], Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        for id in &ids[1..] {
            svc.status("alice", id, Duration::ZERO, None).await.unwrap();
        }
        // Eviction only forgets the statement; the tracker keeps its history.
        assert_eq!(
            tracker.list_queries(None).len(),
            MAX_STATEMENTS_PER_USER + 1
        );
    }

    #[tokio::test]
    async fn user_cap_overloaded_only_when_all_live() {
        let admission = AdmissionController::new(1, 2000);
        let (svc, _) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        // One terminal statement (SHOW takes no admission slot) ...
        let shown = svc
            .submit("alice", req("SHOW CATALOGS"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(shown.state, StatementState::Finished);
        // ... and the rest live (queued behind the held slot).
        for _ in 1..MAX_STATEMENTS_PER_USER {
            let s = svc
                .submit("alice", req("SELECT 1"), Duration::ZERO, None)
                .await
                .unwrap();
            assert!(!s.state.is_terminal());
        }
        // At the cap with one terminal statement: it is evicted.
        svc.submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        let err = svc
            .status("alice", &shown.id, Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        // Now all 32 are live: overloaded.
        let err = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::Overloaded);
    }

    #[tokio::test]
    async fn total_cap_evicts_any_users_terminal_statement() {
        let admission = AdmissionController::new(1, 2000);
        let (svc, _) = service();
        let svc = svc.with_admission(Some(admission.clone()));
        let _held = admission.admit("held").unwrap().wait().await;
        let shown = svc
            .submit("user0", req("SHOW CATALOGS"), Duration::from_secs(5), None)
            .await
            .unwrap();
        assert_eq!(shown.state, StatementState::Finished);
        for i in 1..MAX_STATEMENTS_TOTAL {
            let user = format!("user{}", i / MAX_STATEMENTS_PER_USER);
            svc.submit(&user, req("SELECT 1"), Duration::ZERO, None)
                .await
                .unwrap();
        }
        svc.submit("newcomer", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        let err = svc
            .status("user0", &shown.id, Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
        let err = svc
            .submit("other", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::Overloaded);
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_running_statement_is_cancelled_and_releases_permit() {
        let admission = AdmissionController::new(1, 10);
        let (svc, tracker) = service_with(AgentLimits {
            idle_timeout: Duration::from_secs(1),
            ..AgentLimits::default()
        });
        let (svc, dropped) = hanging(svc);
        let svc = svc.with_admission(Some(admission.clone()));
        let _reaper = svc.spawn_reaper();
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        wait_for_state(&svc, &s.id, StatementState::Running).await;
        assert_eq!(admission.snapshot().running, 1);

        tokio::time::sleep(Duration::from_secs(2)).await;
        yield_many().await;

        assert_eq!(admission.snapshot().running, 0);
        assert!(dropped.load(Ordering::SeqCst));
        let info = tracker.list_queries(None).pop().unwrap();
        assert_eq!(info.state, QueryState::Cancelled);
        // Kept for another idle period so the agent can learn why.
        let st = svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .unwrap();
        assert_eq!(st.state, StatementState::Cancelled);
        let err = st.error.unwrap();
        assert_eq!(err.code, AgentErrorCode::Cancelled);
        assert!(err.message.contains("abandoned"), "{}", err.message);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_finished_statement_is_dropped() {
        let (svc, _) = service_with(AgentLimits {
            idle_timeout: Duration::from_secs(1),
            ..AgentLimits::default()
        });
        let _reaper = svc.spawn_reaper();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::ZERO, None)
            .await
            .unwrap();
        wait_for_state(&svc, &s.id, StatementState::Finished).await;

        tokio::time::sleep(Duration::from_secs(2)).await;
        yield_many().await;

        let err = svc
            .status("alice", &s.id, Duration::ZERO, None)
            .await
            .unwrap_err();
        assert_eq!(err.code, AgentErrorCode::NotFound);
    }

    #[tokio::test(start_paused = true)]
    async fn polled_statement_is_not_reaped() {
        let (svc, _) = service_with(AgentLimits {
            idle_timeout: Duration::from_secs(1),
            ..AgentLimits::default()
        });
        let (svc, _) = hanging(svc);
        let _reaper = svc.spawn_reaper();
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let st = svc
                .status("alice", &s.id, Duration::ZERO, None)
                .await
                .unwrap();
            assert!(!st.state.is_terminal(), "{:?}", st.state);
        }
    }

    /// A long-poll longer than the idle timeout does not get the statement
    /// reaped under it (the limits bypass validation on purpose).
    #[tokio::test(start_paused = true)]
    async fn long_polled_statement_is_not_reaped() {
        let (svc, _) = service_with(AgentLimits {
            idle_timeout: Duration::from_secs(1),
            max_wait: Duration::from_secs(5),
            ..AgentLimits::default()
        });
        let (svc, dropped) = hanging(svc);
        let _reaper = svc.spawn_reaper();
        let s = svc
            .submit("alice", req(HANGING_SQL), Duration::ZERO, None)
            .await
            .unwrap();
        for _ in 0..3 {
            let st = svc
                .status("alice", &s.id, Duration::from_secs(5), None)
                .await
                .unwrap();
            assert!(!st.state.is_terminal(), "{:?}", st.state);
            yield_many().await;
        }
        assert!(!dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn tracker_records_produced_rows_of_a_truncated_result() {
        let (cm, registry) = engine_state_with(vec![big_table()]);
        let tracker = Arc::new(QueryTracker::new());
        let svc =
            AgentQueryService::new(cm, registry, Arc::clone(&tracker), AgentLimits::default());
        let s = run_to_end(&svc, "SELECT n FROM big", Some(100)).await;
        assert!(s.truncated);
        let info = tracker
            .list_queries(None)
            .into_iter()
            .find(|q| q.query_id.to_string() == s.id)
            .unwrap();
        assert_eq!(info.rows, Some(101));
    }

    #[tokio::test]
    async fn statement_id_is_the_tracker_query_id() {
        let (svc, tracker) = service();
        let s = svc
            .submit("alice", req("SELECT 1"), Duration::from_secs(5), None)
            .await
            .unwrap();
        let queries = tracker.list_queries(None);
        assert_eq!(queries.len(), 1);
        assert_eq!(queries[0].query_id.to_string(), s.id);
        assert_eq!(queries[0].source, "api");
        assert_eq!(queries[0].user.as_deref(), Some("alice"));
        assert_eq!(queries[0].rows, Some(1));
    }

    /// An audit whose write waits for `release` and reports the outcome.
    struct SlowAudit {
        begun: std::sync::mpsc::Sender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
        ended: std::sync::mpsc::Sender<crate::agent::AuditedOutcome>,
    }

    impl StatementAudit for SlowAudit {
        fn begin(&self, _: &AuditedStatement) -> Result<crate::agent::AuditEnd, String> {
            self.begun.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
            let ended = self.ended.clone();
            Ok(Box::new(move |outcome| ended.send(outcome).unwrap()))
        }
    }

    /// Cancelled while its audit record is being written: the statement
    /// never runs, and the record still gets its outcome, once.
    #[tokio::test]
    async fn a_cancel_during_the_audit_write_is_recorded() {
        let (svc, _) = service_with(AgentLimits {
            audit_statements: crate::agent::AuditStatements::All,
            ..AgentLimits::default()
        });
        let (begun_tx, begun) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let (ended_tx, ended) = std::sync::mpsc::channel();
        let svc = svc.with_audit(Some(Arc::new(SlowAudit {
            begun: begun_tx,
            release: Mutex::new(release_rx),
            ended: ended_tx,
        })));
        let request = SubmitRequest {
            sql: "SELECT 1".into(),
            ..Default::default()
        };
        let status = svc
            .submit("alice", request, Duration::ZERO, None)
            .await
            .unwrap();
        let wait = Duration::from_secs(10);
        let begun = tokio::task::spawn_blocking(move || begun.recv_timeout(wait));
        begun.await.unwrap().unwrap();
        let cancelled = svc.cancel("alice", &status.id).await.unwrap();
        assert_eq!(cancelled.state, super::super::StatementState::Cancelled);
        assert!(ended.try_recv().is_err(), "nothing to complete yet");
        release.send(()).unwrap();
        let (outcome, again) = tokio::task::spawn_blocking(move || {
            let first = ended.recv_timeout(wait);
            (first, ended.recv_timeout(Duration::from_millis(100)))
        })
        .await
        .unwrap();
        assert_eq!(
            outcome.unwrap(),
            crate::agent::AuditedOutcome::Error(AgentErrorCode::Cancelled)
        );
        assert!(again.is_err(), "recorded once");
    }
}
