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

use crate::statement::{AdvanceError, Outcome, Protocol, TrackedStatement};
use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::metrics::{FlightPhase, FLIGHT_SQL};
use arneb_engine::{Engine, ReadQuery, Session};
use arneb_scheduler::QueryState;
use arrow_flight::sql::{ProstMessageExt, TicketStatementQuery};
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
    /// Maximum outstanding queries per authenticated user or anonymous connection.
    pub per_user: usize,
    /// How long a client has to start DoGet.
    pub claim_timeout: Duration,
    /// Maximum wait for the next client poll after a stream is claimed.
    pub idle_timeout: Duration,
    /// Maximum encoded size of one FlightData message with several rows.
    pub frame_bytes: usize,
    /// Maximum encoded size of a message with a single row, when that row
    /// does not fit into `frame_bytes`.
    pub row_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_queries: 128,
            per_user: 16,
            claim_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
            frame_bytes: 2 * 1024 * 1024,
            // The largest message ADBC drivers accept by default.
            row_bytes: 16 * 1024 * 1024,
        }
    }
}

/// Map engine failures at planning, execution startup and stream delivery.
fn execution_status(error: ArnebError) -> Status {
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
        (_, "40001") => Code::Aborted,
        (_, s) if s.starts_with("22") || s.starts_with("23") => Code::InvalidArgument,
        (ArnebError::Parse(_) | ArnebError::Plan(_), _) => Code::InvalidArgument,
        _ => Code::Internal,
    };

    let mut status = Status::new(code, format!("[{state}] {error}"));
    status.metadata_mut().insert(
        "x-arneb-sqlstate",
        tonic::metadata::MetadataValue::from_static(state),
    );
    // Stays on the server: gRPC does not send a status's source.
    status.set_source(Arc::new(WithoutValues(error.without_values())));
    status
}

/// An engine error's text for the history of a bound statement.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct WithoutValues(String);

/// The text to record when a bound statement fails, free of its values.
fn bound_failure(status: &Status) -> String {
    let recorded = std::error::Error::source(status)
        .and_then(|e: &(dyn std::error::Error + 'static)| e.downcast_ref::<WithoutValues>());

    match (recorded, status.code()) {
        (Some(error), _) => error.to_string(),
        // The service's own limits and timeouts quote no value.
        (None, Code::ResourceExhausted | Code::DeadlineExceeded) => status.message().to_owned(),
        (None, code) => format!("bound query failed ({code})"),
    }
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
        .map_err(|_: tokio::time::error::Elapsed| Status::deadline_exceeded("result stream idle"))?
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
    anonymous: bool,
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
    let key = Uuid::from_slice(&ticket.statement_handle).map_err(|_: uuid::Error| unknown())?;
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
        .map_err(|_: watch::error::RecvError| Status::internal("query task stopped"))?;
    result.as_ref().unwrap().clone()
}

impl FlightQueries {
    /// Start with an empty registry and the server's shared engine.
    pub fn new(engine: &Engine, limits: Limits) -> Self {
        Self {
            engine: engine.clone(),
            limits,
            registry: Default::default(),
            anonymous: false,
            scope: None,
            revoked: None,
            timeout: engine.statement_timeout(),
        }
    }

    fn scoped(&self, caller: &FlightSqlSession) -> Self {
        Self {
            anonymous: caller.anonymous,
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

        let abort = stop.clone();

        let statement = {
            let mut registry = self.registry.lock().unwrap();

            if registry.closed {
                return Err(Status::unavailable("Flight SQL is shutting down"));
            }

            if registry.entries.len() >= self.limits.max_queries
                || registry
                    .entries
                    .values()
                    .filter(|e: &&Entry| {
                        if self.anonymous {
                            e.scope == self.scope
                        } else {
                            e.owner == owner
                        }
                    })
                    .count()
                    >= self.limits.per_user
            {
                return Err(Status::resource_exhausted(
                    "too many outstanding Flight SQL queries",
                ));
            }

            let claim_stop = stop.clone();
            let claim_done = done.clone();

            let statement = TrackedStatement::start(
                &self.engine,
                Protocol::FlightSql,
                submitted,
                &template,
                Some(owner.to_owned()),
                Default::default(),
                Box::new(move |_: &str| {
                    stop.send_replace(true);
                    Box::pin(async move {
                        completion(done)
                            .await
                            .is_err_and(|s: Status| s.code() == Code::Cancelled)
                    })
                }),
            );

            registry.entries.insert(
                key,
                Entry {
                    owner: owner.to_owned(),
                    scope: self.scope,
                    expires: None,
                    claim: Some(claim),
                    stop: claim_stop,
                    done: claim_done,
                },
            );

            statement
        };

        let mut task = Running {
            key,
            statement,
            registry: Arc::downgrade(&self.registry),
            finished,
            binding,
        };

        let (response, info) = oneshot::channel();
        let engine = self.engine.clone();
        let limits = self.limits;
        let mut revoked = self.revoked.clone();
        let deadline = self
            .timeout
            .and_then(|duration: Duration| task.statement.submitted.checked_add(duration));
        let session = session.clone();

        let span = task.statement.span();

        let work = async move {
            let mut response = Some(response);
            let work = async {
                let read = Self::plan(&engine, &session, &template, Some(&mut task)).await?;

                let ticket = TicketStatementQuery {
                    statement_handle: key.as_bytes().to_vec().into(),
                };
                let info = FlightInfo::new()
                    .try_with_schema(read.query.schema())
                    .map_err(|_: arrow::error::ArrowError| {
                        Status::internal("could not encode result schema")
                    })?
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

                response.take().unwrap().send(Ok(info)).map_err(
                    |_: Result<FlightInfo, Status>| Status::cancelled("client disconnected"),
                )?;

                task.advance_to(QueryState::Running)?;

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
            .map_err(|_: oneshot::error::RecvError| Status::internal("query task stopped"))?;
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
            .is_none_or(|expires: Instant| Instant::now() >= expires)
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
            .map_err(|_: Requests| Status::not_found("result no longer available"))?;
        let reader = Reader {
            sender,
            stop: entry.stop.clone(),
            done: entry.done.clone(),
        };

        // A single request per poll keeps the encoder and coordinator backpressured.
        Ok(stream::try_unfold(reader, |reader: Reader| async move {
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
        let ticket =
            service::unpack::<TicketStatementQuery>(&ticket.ticket).map_err(|_: Status| bad())?;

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
                .filter(|entry: &&Entry| owner.is_none() || entry.scope == owner)
                .map(|entry: &Entry| {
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
    binding: Option<Arc<sessions::BoundStatement>>,
    key: Uuid,
    statement: TrackedStatement,
    registry: Weak<Mutex<Registry>>,
    finished: watch::Sender<Option<Result<(), Status>>>,
}

impl Running {
    fn advance_to(&mut self, state: QueryState) -> Result<Duration, Status> {
        self.statement
            .advance_to(state)
            .map_err(|error: AdvanceError| match error {
                AdvanceError::Cancelled => Status::cancelled("query cancelled"),
                AdvanceError::Execution(error) => execution_status(error.into()),
            })
    }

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
                .map_err(|_: tokio::time::error::Elapsed| {
                    Status::deadline_exceeded("unclaimed ticket expired")
                })?
                .map_err(|_: oneshot::error::RecvError| Status::cancelled("service closed"))?;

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
            .inspect_ok(move |batch: &arrow::record_batch::RecordBatch| {
                rows.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            })
            .map_err(execution_status);

        let mut frames = encode(schema, batches, pool, limits.frame_bytes, limits.row_bytes);
        let mut frame_number = 0;

        loop {
            let Some(frame) = frames.try_next().await? else {
                return Ok(count.load(Ordering::Relaxed));
            };

            let bytes = frame.encoded_len();
            reply
                .send(frame)
                .map_err(|_: FlightData| Status::cancelled("client disconnected"))?;

            FLIGHT_SQL.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
            frame_number += 1;

            if frame_number == 2 {
                FLIGHT_SQL.first_batch(self.statement.submitted.elapsed());
            }
            reply = demand(&mut requests, limits.idle_timeout).await?;
        }
    }

    fn finish(&mut self, result: Result<u64, Status>) {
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

        let code = result.as_ref().err().map_or(Code::Ok, Status::code);
        let sqlstate = result
            .as_ref()
            .err()
            .and_then(|s: &Status| s.metadata().get("x-arneb-sqlstate"))
            .and_then(
                |value: &tonic::metadata::MetadataValue<tonic::metadata::Ascii>| {
                    value.to_str().ok()
                },
            );

        let bound = self.binding.take().is_some();
        let outcome = match &result {
            Ok(rows) => Outcome::Finished(*rows),
            Err(s) if s.code() == Code::Cancelled => Outcome::Cancelled,
            Err(s) if bound => Outcome::Failed(bound_failure(s)),
            Err(s) => Outcome::Failed(s.message().to_owned()),
        };

        self.statement
            .complete_with_status(outcome, sqlstate, Some(&code));

        // Publish completion and free the quota together. Shutdown must see
        // the entry until the tracker has recorded its terminal state.
        let registry = self.registry.upgrade();
        let mut entries = registry
            .as_ref()
            .map(|r: &Arc<Mutex<Registry>>| r.lock().unwrap());

        if let Some(registry) = &mut entries {
            registry.entries.remove(&self.key);
        }

        self.finished.send_replace(Some(result.map(|_: u64| ())));
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.finished.borrow().is_none() {
            self.finish(Err(Status::cancelled("query task dropped")));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_failures_are_recorded_without_values() {
        let bad = ExecutionError::Data {
            kind: arneb_common::error::DataErrorKind::InvalidTextRepresentation,
            message: "Cannot cast 'secret' to INTEGER".into(),
        };
        let status = execution_status(bad.into());

        assert!(status.message().contains("secret"), "the client sees it");
        assert!(bound_failure(&status).starts_with("invalid text for the target type"));
        assert_eq!(
            bound_failure(&Status::resource_exhausted("single row exceeds limit")),
            "single row exceeds limit"
        );
        assert!(!bound_failure(&Status::internal("secret")).contains("secret"));
    }

    #[test]
    fn execution_status_preserves_worker_and_memory_failures() {
        let lost = ExecutionError::WorkerLost {
            worker_id: "w1".into(),
            address: "loopback".into(),
            reason: "lost".into(),
        };

        assert_eq!(execution_status(lost.into()).code(), Code::Unavailable);

        let full = ExecutionError::ResourceExhausted("query memory limit".into());

        assert_eq!(
            execution_status(full.into()).code(),
            Code::ResourceExhausted
        );
    }
}
