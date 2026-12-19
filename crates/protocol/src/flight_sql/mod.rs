//! Flight SQL read statements. The caller supplies an authenticated engine session.
mod metadata;
mod output;
mod parameters;
mod planning;
mod service;
mod sessions;
pub use output::encode;
pub use service::FlightSqlServer;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::identifiers::QueryId;
use arneb_common::memory_pool::QueryMemoryPool;
use arneb_common::metrics::{FlightPhase, FLIGHT_SQL};
use arneb_engine::{Engine, ReadQuery, Session};
use arneb_scheduler::{QueryState, QueryTracker};
use arrow_flight::sql::{Any, ProstMessageExt, TicketStatementQuery};
use arrow_flight::{
    CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, FlightData, FlightDescriptor,
    FlightEndpoint, FlightInfo, Ticket,
};
use futures::{stream, StreamExt, TryStreamExt};
use prost::Message;
use sessions::{FlightSqlSession, SessionId};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{timeout, timeout_at, Instant};
use tonic::{Code, Status};
use tracing::Instrument;
use uuid::Uuid;

/// Limits for one Flight SQL service. Active streams count toward both quotas.
#[derive(Clone, Copy)]
pub struct Limits {
    /// Maximum outstanding queries across all users.
    pub max_queries: usize,
    /// Maximum outstanding queries for one user.
    pub per_user: usize,
    /// How long a client has to start DoGet.
    pub claim_timeout: Duration,
    /// Maximum wait for the next client poll after a stream is claimed.
    pub idle_timeout: Duration,
    /// Maximum encoded size of one FlightData message.
    pub frame_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_queries: 128,
            per_user: 16,
            claim_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
            frame_bytes: 2 * 1024 * 1024,
        }
    }
}

/// Map engine failures at planning, execution startup and stream delivery.
pub fn execution_status(error: ArnebError) -> Status {
    let state = error.sqlstate();
    let code = match (&error, state) {
        (ArnebError::Execution(ExecutionError::WorkerLost { .. }), _) | (_, "58030") => {
            Code::Unavailable
        }
        (_, "53200") => Code::ResourceExhausted,
        (_, "42501") => Code::PermissionDenied,
        (_, "42P01" | "42703" | "42883" | "3D000") => Code::NotFound,
        (_, "42P07") => Code::AlreadyExists,
        (_, "25006") => Code::FailedPrecondition,
        (_, s) if s.starts_with("22") || s.starts_with("23") => Code::InvalidArgument,
        (ArnebError::Parse(_) | ArnebError::Plan(_), _) => Code::InvalidArgument,
        _ => Code::Internal,
    };

    let mut status = Status::new(code, format!("[{state}] {error}"));
    status.metadata_mut().insert(
        "x-arneb-sqlstate",
        tonic::metadata::MetadataValue::from_static(state),
    );
    status
}

type Requests = mpsc::Receiver<oneshot::Sender<FlightData>>;
type Completion = watch::Receiver<Option<Result<(), Status>>>;

async fn demand(
    requests: &mut Requests,
    idle: Duration,
) -> Result<oneshot::Sender<FlightData>, Status> {
    let _timer = FlightPhase::Demand.timer();
    timeout(idle, requests.recv())
        .await
        .map_err(|_| Status::deadline_exceeded("result stream idle"))?
        .ok_or_else(|| Status::cancelled("client disconnected"))
}

struct Entry {
    owner: String,
    scope: Option<SessionId>,
    expires: Option<Instant>,
    claim: Option<oneshot::Sender<Requests>>,
    stop: watch::Sender<bool>,
    done: Completion,
}

impl Drop for Entry {
    fn drop(&mut self) {
        if self.expires.is_none() {
            return;
        }

        let gauge = if self.claim.is_some() {
            &FLIGHT_SQL.pending
        } else {
            &FLIGHT_SQL.active
        };
        gauge.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct Registry {
    entries: HashMap<Uuid, Entry>,
    closed: bool,
}

impl Drop for Registry {
    fn drop(&mut self) {
        for entry in self.entries.values() {
            entry.stop.send_replace(true);
        }
    }
}

/// Per-listener statement service shared by every Flight SQL connection.
#[derive(Clone)]
pub struct FlightQueries {
    engine: Engine,
    limits: Limits,
    registry: Arc<Mutex<Registry>>,
    scope: Option<SessionId>,
    revoked: Option<watch::Receiver<()>>,
    timeout: Option<Duration>,
}

fn user(session: &Session) -> Result<&str, Status> {
    if session.user.is_empty() {
        return Err(Status::unauthenticated("missing session identity"));
    }

    Ok(&session.user)
}

fn lookup<'a>(
    registry: &'a mut Registry,
    session: &Session,
    ticket: &TicketStatementQuery,
    scope: Option<SessionId>,
) -> Result<&'a mut Entry, Status> {
    let caller = user(session)?;
    let unknown = || Status::not_found("unknown or expired result");
    let key = Uuid::from_slice(&ticket.statement_handle).map_err(|_| unknown())?;
    let entry = registry.entries.get_mut(&key).ok_or_else(unknown)?;

    if caller != entry.owner || scope != entry.scope {
        return Err(Status::permission_denied(
            "result belongs to another session",
        ));
    }

    Ok(entry)
}

async fn completion(mut done: Completion) -> Result<(), Status> {
    let result = done
        .wait_for(Option::is_some)
        .await
        .map_err(|_| Status::internal("query task stopped"))?;
    result.as_ref().unwrap().clone()
}

impl FlightQueries {
    /// Start with an empty registry and the server's shared engine.
    pub fn new(engine: &Engine, limits: Limits) -> Self {
        Self {
            engine: engine.clone(),
            limits,
            registry: Default::default(),
            scope: None,
            revoked: None,
            timeout: engine.statement_timeout(),
        }
    }

    fn scoped(&self, caller: &FlightSqlSession) -> Self {
        Self {
            scope: Some(caller.owner),
            revoked: Some(caller.revoked.clone()),
            timeout: match (caller.timeout, self.timeout) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            },
            ..self.clone()
        }
    }

    /// Register and admit a read before planning it. The ticket becomes
    /// claimable only once the result schema is available.
    pub async fn submit(
        &self,
        session: &Session,
        sql: &str,
        descriptor: FlightDescriptor,
    ) -> Result<FlightInfo, Status> {
        self.submit_query(session, sql.into(), None, descriptor)
            .await
    }

    async fn submit_query(
        &self,
        session: &Session,
        template: Arc<str>,
        binding: Option<Arc<sessions::BoundStatement>>,
        descriptor: FlightDescriptor,
    ) -> Result<FlightInfo, Status> {
        let owner = user(session)?;
        let submitted = Instant::now();
        let key = Uuid::new_v4();
        let (claim, claimed) = oneshot::channel();
        let (stop, mut cancelled) = watch::channel(false);
        let (finished, done) = watch::channel(None);
        let tracker = self.engine.query_tracker().clone();

        let id = {
            let mut registry = self.registry.lock().unwrap();
            if registry.closed {
                return Err(Status::unavailable("Flight SQL is shutting down"));
            }
            if registry.entries.len() >= self.limits.max_queries
                || registry
                    .entries
                    .values()
                    .filter(|e| e.owner == owner)
                    .count()
                    >= self.limits.per_user
            {
                return Err(Status::resource_exhausted(
                    "too many outstanding Flight SQL queries",
                ));
            }

            let id = tracker.create_query_from(
                template.to_string(),
                "flight_sql",
                Some(owner.to_owned()),
            );

            registry.entries.insert(
                key,
                Entry {
                    owner: owner.to_owned(),
                    scope: self.scope,
                    expires: None,
                    claim: Some(claim),
                    stop: stop.clone(),
                    done: done.clone(),
                },
            );
            id
        };

        let abort = stop.clone();
        tracker.set_canceller(
            &id,
            Box::new(move |_| {
                stop.send_replace(true);
                Box::pin(async move {
                    completion(done)
                        .await
                        .is_err_and(|s| s.code() == Code::Cancelled)
                })
            }),
        );

        let task = Running {
            submitted,
            key,
            id,
            tracker,
            registry: Arc::downgrade(&self.registry),
            finished,
            label: arneb_engine::admission_label(&template),
            bound: binding.is_some(),
            pool: Arc::new(QueryMemoryPool::new(
                self.engine.memory_pool().clone(),
                self.engine.query_memory_limit().unwrap_or(usize::MAX),
            )),
        };

        let (response, info) = oneshot::channel();
        let engine = self.engine.clone();
        let limits = self.limits;
        let mut revoked = self.revoked.clone();
        let deadline = self
            .timeout
            .and_then(|duration| submitted.checked_add(duration));
        let session = session.clone();
        let span = tracing::info_span!("flight_sql", query_id = %id);

        let work = async move {
            let mut response = Some(response);
            let work = async {
                let sql = binding
                    .as_ref()
                    .map_or(template.as_ref(), |b| b.sql.as_str());
                let read = Self::plan(&engine, &session, sql, Some(&task)).await?;

                let ticket = TicketStatementQuery {
                    statement_handle: key.as_bytes().to_vec().into(),
                };
                let info = FlightInfo::new()
                    .try_with_schema(read.query.schema())
                    .map_err(|_| Status::internal("could not encode result schema"))?
                    .with_descriptor(descriptor)
                    .with_endpoint(
                        FlightEndpoint::new()
                            .with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
                    );

                let expires = Instant::now() + limits.claim_timeout;
                {
                    let registry = task
                        .registry
                        .upgrade()
                        .ok_or_else(|| Status::cancelled("service closed"))?;
                    let mut registry = registry.lock().unwrap();
                    let entry = registry.entries.get_mut(&key).expect("registered query");
                    entry.expires = Some(expires);
                    FLIGHT_SQL.pending.fetch_add(1, Ordering::Relaxed);
                }

                response
                    .take()
                    .unwrap()
                    .send(Ok(info))
                    .map_err(|_| Status::cancelled("client disconnected"))?;

                task.tracker
                    .advance_to(&id, QueryState::Running)
                    .map_err(|_| Status::cancelled("query cancelled"))?;
                task.deliver(read.query, claimed, expires, limits).await
            };

            let result = tokio::select! {
                biased;
                _ = cancelled.changed() => Err(Status::cancelled("query cancelled")),
                _ = session_ended(&mut revoked) => Err(Status::cancelled("session ended")),
                _ = deadline_elapsed(deadline) => Err(Status::deadline_exceeded("statement timed out")),
                result = work => result,
            };

            let failure = result.as_ref().err().cloned();
            task.finish(result);
            if let (Some(sender), Some(error)) = (response, failure) {
                let _ = sender.send(Err(error));
            }
        };

        tokio::spawn(work.instrument(span));

        let mut guard = SubmissionGuard(Some(abort));
        let result = info
            .await
            .map_err(|_| Status::internal("query task stopped"))?;
        guard.0.take();
        result
    }

    /// Claim a ticket once. A failed ownership check leaves it available.
    pub fn claim(
        &self,
        session: &Session,
        ticket: &TicketStatementQuery,
    ) -> Result<stream::BoxStream<'static, Result<FlightData, Status>>, Status> {
        let mut registry = self.registry.lock().unwrap();
        let entry = lookup(&mut registry, session, ticket, self.scope)?;
        if entry
            .expires
            .is_none_or(|expires| Instant::now() >= expires)
        {
            return Err(Status::not_found("expired result"));
        }

        let claim = entry
            .claim
            .take()
            .ok_or_else(|| Status::not_found("result already claimed"))?;

        FLIGHT_SQL.pending.fetch_sub(1, Ordering::Relaxed);
        FLIGHT_SQL.active.fetch_add(1, Ordering::Relaxed);

        let (sender, requests) = mpsc::channel(1);
        claim
            .send(requests)
            .map_err(|_| Status::not_found("result no longer available"))?;
        let reader = Reader {
            sender,
            stop: entry.stop.clone(),
            done: entry.done.clone(),
        };

        // A single request per poll keeps the encoder and coordinator backpressured.
        Ok(stream::try_unfold(reader, |reader| async move {
            let (reply, frame) = oneshot::channel();
            if reader.sender.send(reply).await.is_ok() {
                if let Ok(data) = frame.await {
                    return Ok(Some((data, reader)));
                }
            }
            completion(reader.done.clone()).await?;
            Ok(None)
        })
        .boxed())
    }

    /// Cancel an issued ticket or active stream owned by this session.
    pub async fn cancel(
        &self,
        session: &Session,
        request: CancelFlightInfoRequest,
    ) -> Result<CancelFlightInfoResult, Status> {
        let bad = || Status::invalid_argument("expected one statement ticket");
        let info = request.info.ok_or_else(bad)?;
        let [endpoint] = info.endpoint.as_slice() else {
            return Err(bad());
        };
        let ticket = endpoint.ticket.as_ref().ok_or_else(bad)?;
        let ticket = Any::decode(ticket.ticket.clone())
            .map_err(|_| bad())?
            .unpack::<TicketStatementQuery>()
            .map_err(|_| bad())?
            .ok_or_else(bad)?;

        let done = {
            let mut registry = self.registry.lock().unwrap();
            let entry = lookup(&mut registry, session, &ticket, self.scope)?;
            entry.stop.send_replace(true);
            entry.done.clone()
        };

        let status = match completion(done).await {
            Err(s) if s.code() == Code::Cancelled => CancelStatus::Cancelled,
            _ => CancelStatus::NotCancellable,
        };
        Ok(CancelFlightInfoResult::new(status))
    }

    /// Stop accepting submissions, cancel outstanding work and wait for cleanup.
    pub async fn shutdown(&self) {
        self.stop_queries(None).await;
    }

    async fn stop_queries(&self, owner: Option<SessionId>) {
        let pending = {
            let mut registry = self.registry.lock().unwrap();
            if owner.is_none() {
                registry.closed = true;
            }
            registry
                .entries
                .values()
                .filter(|entry| owner.is_none() || entry.scope == owner)
                .map(|entry| {
                    entry.stop.send_replace(true);
                    entry.done.clone()
                })
                .collect::<Vec<_>>()
        };

        for done in pending {
            let _ = completion(done).await;
        }
    }
}

async fn deadline_elapsed(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn session_ended(rx: &mut Option<watch::Receiver<()>>) {
    match rx {
        Some(rx) => {
            let _ = rx.changed().await;
        }
        None => std::future::pending().await,
    }
}

struct SubmissionGuard(Option<watch::Sender<bool>>);
impl Drop for SubmissionGuard {
    fn drop(&mut self) {
        if let Some(stop) = self.0.take() {
            stop.send_replace(true);
        }
    }
}

struct Reader {
    sender: mpsc::Sender<oneshot::Sender<FlightData>>,
    stop: watch::Sender<bool>,
    done: Completion,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

struct Running {
    label: String,
    bound: bool,
    pool: Arc<QueryMemoryPool>,
    submitted: Instant,
    key: Uuid,
    id: QueryId,
    tracker: Arc<QueryTracker>,
    registry: Weak<Mutex<Registry>>,
    finished: watch::Sender<Option<Result<(), Status>>>,
}

impl Running {
    async fn deliver(
        &self,
        query: ReadQuery,
        claimed: oneshot::Receiver<Requests>,
        expires: Instant,
        limits: Limits,
    ) -> Result<u64, Status> {
        let schema = query.schema().clone();
        let pool = query.memory_pool();

        let claim = async {
            let mut requests = timeout_at(expires, claimed)
                .await
                .map_err(|_| Status::deadline_exceeded("unclaimed ticket expired"))?
                .map_err(|_| Status::cancelled("service closed"))?;
            // A stream can be claimed without the client polling it.
            let first = demand(&mut requests, limits.idle_timeout).await?;
            Ok::<_, Status>((requests, first))
        };

        // Preserve a startup error for DoGet even when execution fails before
        // the client receives FlightInfo. Never wait past the claim deadline.
        let start = async {
            let _timer = FlightPhase::Start.timer();
            let rows = query.execute().await.map_err(execution_status)?;

            Ok::<_, Status>(rows)
        };

        tokio::pin!(claim, start);
        let ((mut requests, mut reply), batches) = tokio::select! {
            result = &mut start => (claim.await?, result?),
            requests = &mut claim => (requests?, start.await?),
        };

        let count = Arc::new(AtomicU64::new(0));
        let rows = count.clone();
        let batches = batches
            .inspect_ok(move |batch| {
                rows.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            })
            .map_err(execution_status);

        let mut frames = encode(schema, batches, pool, limits.frame_bytes);
        let mut frame_number = 0;

        loop {
            let Some(frame) = frames.try_next().await? else {
                return Ok(count.load(Ordering::Relaxed));
            };

            let bytes = frame.encoded_len();
            reply
                .send(frame)
                .map_err(|_| Status::cancelled("client disconnected"))?;

            FLIGHT_SQL.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
            frame_number += 1;
            if frame_number == 2 {
                FLIGHT_SQL.first_batch(self.submitted.elapsed());
            }
            reply = demand(&mut requests, limits.idle_timeout).await?;
        }
    }

    fn finish(&self, result: Result<u64, Status>) {
        match &result {
            Ok(rows) => {
                FLIGHT_SQL.rows.fetch_add(*rows, Ordering::Relaxed);
            }
            Err(s) if s.code() == Code::Cancelled => {
                FLIGHT_SQL.cancelled.fetch_add(1, Ordering::Relaxed);
            }
            Err(s) if s.code() == Code::DeadlineExceeded => {
                FLIGHT_SQL.timeouts.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }

        let outcome = result.as_ref().err().map_or(Code::Ok, Status::code);
        tracing::info!(target: "arneb::profile", op = "FlightSqlQuery", query_id = %self.id,
            elapsed_ms = self.submitted.elapsed().as_millis() as u64,
            query_peak_bytes = self.pool.query_peak(), ?outcome, "Flight SQL query finished");

        let transition = match &result {
            Ok(rows) => self.tracker.finish_query(&self.id, *rows),
            Err(s) if s.code() == Code::Cancelled => self.tracker.cancel_query(&self.id),
            Err(s) => self.tracker.fail_query(
                &self.id,
                if self.bound {
                    format!("bound query failed ({})", s.code())
                } else {
                    s.message().to_owned()
                },
            ),
        };
        if let Err(e) = transition {
            tracing::debug!(error = %e, query_id = %self.id, "Flight SQL query already ended");
        }

        // Publish completion and free the quota together. Shutdown must see
        // the entry until the tracker has recorded its terminal state.
        let registry = self.registry.upgrade();
        let mut entries = registry.as_ref().map(|r| r.lock().unwrap());
        if let Some(registry) = &mut entries {
            registry.entries.remove(&self.key);
        }
        self.finished.send_replace(Some(result.map(|_| ())));
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.finished.borrow().is_none() {
            self.finish(Err(Status::cancelled("query task dropped")));
        }
    }
}
