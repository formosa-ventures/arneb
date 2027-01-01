//! Exchange client for fetching RecordBatches from remote Flight servers.
//!
//! Each read owns its connection until clean EOF. An unread join input
//! can fill the h2 connection window and block every other stream on it.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_profile::{record_live_alloc, record_live_free, LiveBytesGuard};
use arneb_common::stream::{stream_from_batches, RecordBatchStream, SendableRecordBatchStream};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::Ticket;
use futures::stream::Stream;
use futures::TryStreamExt;

use crate::security::{
    cluster_security, connection_runtime, ClusterSecurity, FlightClient, FlightPeer,
};

/// Decoded batches of an exchange read, including any resumes.
type FlightBatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch, FlightError>> + Send>>;

/// Dropping a response before EOF also drops its only channel handle.
struct ExchangeRead {
    client: FlightClient,
    stream: FlightRecordBatchStream,
}

/// How many times a stream that broke on a transport error is reopened
/// before the error is surfaced (#139).
const MAX_RESUME_ATTEMPTS: usize = 3;

/// First wait before asking again for a task output that is not ready yet;
/// it doubles on each miss up to 2 s.
const FIRST_FETCH_BACKOFF: std::time::Duration = std::time::Duration::from_millis(5);

/// Client that fetches RecordBatches from a remote Arrow Flight server.
#[derive(Debug, Clone)]
pub struct ExchangeClient {
    /// Address of the remote Flight server (e.g., "http://host:9090").
    address: String,
    /// The process pool is selected on first use.
    pool: Option<Arc<ExchangePool>>,
    /// Explicit credentials override the pool's and disable reuse.
    security: Option<Arc<ClusterSecurity>>,
    /// h2 keep-alive `(interval, timeout)` overriding the Flight default,
    /// so a test can detect a dead connection in milliseconds.
    keep_alive: Option<(std::time::Duration, std::time::Duration)>,
}

/// Idle connections to other nodes, for exchange reads.
#[derive(Debug)]
pub struct ExchangePool {
    security: ClusterSecurity,
    idle_limit: Duration,
    idle: Mutex<HashMap<String, IdleConnections>>,
}

#[derive(Debug)]
struct IdleConnections {
    // Oldest first, so one timer per node can expire them in order.
    clients: VecDeque<(Instant, FlightClient)>,
    timer: tokio::task::JoinHandle<()>,
}

impl Drop for IdleConnections {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

impl ExchangePool {
    /// An empty pool whose connections use `security` and are closed after
    /// being idle for `idle_limit`.
    pub fn new(security: ClusterSecurity, idle_limit: Duration) -> Self {
        Self {
            security,
            idle_limit,
            idle: Mutex::new(HashMap::new()),
        }
    }

    fn take(&self, address: &str) -> Option<FlightClient> {
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        let node = idle.get_mut(address)?;
        let (deadline, client) = node.clients.pop_back()?;
        // If the newest has expired, so have all the others.
        let fresh = deadline > Instant::now();
        if !fresh || node.clients.is_empty() {
            idle.remove(address);
        }
        fresh.then_some(client)
    }

    fn put(self: &Arc<Self>, address: String, client: FlightClient) {
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + self.idle_limit;
        let node = idle.entry(address).or_insert_with_key(|address| {
            // Both the timer and the socket must outlive the caller's runtime.
            let runtime = connection_runtime()
                .cloned()
                .unwrap_or_else(tokio::runtime::Handle::current);
            IdleConnections {
                clients: VecDeque::new(),
                timer: runtime.spawn(Self::expire(
                    Arc::downgrade(self),
                    address.clone(),
                    deadline,
                )),
            }
        });
        node.clients.push_back((deadline, client));
    }

    async fn expire(pool: Weak<Self>, address: String, mut deadline: Instant) {
        loop {
            tokio::time::sleep_until(deadline.into()).await;
            let Some(pool) = pool.upgrade() else { return };
            let mut idle = pool.idle.lock().unwrap_or_else(|e| e.into_inner());
            let Some(node) = idle.get_mut(&address) else {
                return;
            };
            let now = Instant::now();
            while node.clients.front().is_some_and(|(at, _)| *at <= now) {
                node.clients.pop_front();
            }
            let Some((next, _)) = node.clients.front() else {
                idle.remove(&address);
                return;
            };
            deadline = *next;
        }
    }
}

impl ExchangeClient {
    /// Creates a new exchange client targeting the given address.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            pool: None,
            security: None,
            keep_alive: None,
        }
    }

    /// Use explicit cluster security and a fresh connection for each read.
    pub fn with_security(mut self, security: ClusterSecurity) -> Self {
        self.security = Some(Arc::new(security));
        self
    }

    /// Take connections from `pool` instead of the process's.
    pub fn with_pool(mut self, pool: Arc<ExchangePool>) -> Self {
        self.pool = Some(pool);
        self
    }

    fn pool(&self) -> &Arc<ExchangePool> {
        if let Some(pool) = &self.pool {
            return pool;
        }
        static POOL: OnceLock<Arc<ExchangePool>> = OnceLock::new();
        POOL.get_or_init(|| {
            Arc::new(ExchangePool::new(
                cluster_security().clone(),
                Duration::from_secs(60),
            ))
        })
    }

    fn reusable_pool(&self) -> Option<&Arc<ExchangePool>> {
        (self.security.is_none() && self.keep_alive.is_none()).then(|| self.pool())
    }

    /// Use this h2 keep-alive instead of the Flight default (10 s ping,
    /// 20 s timeout).
    #[cfg(test)]
    pub(crate) fn with_keep_alive(
        mut self,
        interval: std::time::Duration,
        timeout: std::time::Duration,
    ) -> Self {
        self.keep_alive = Some((interval, timeout));
        self
    }

    /// Fetch a partition from a remote task as a stream of RecordBatches.
    ///
    /// Retries with exponential backoff (5 ms → 2 s cap). The worker's
    /// `do_get` returns one of three statuses when the OutputBuffer is
    /// not yet registered:
    ///
    /// - **Unavailable** — task running, buffer not ready. Keep retrying
    ///   with no fixed deadline (a slow stage at SF100 legitimately takes
    ///   a long time). A configurable safety ceiling (default 1 hour)
    ///   catches genuinely hung tasks.
    /// - **NotFound** — task ID unknown on this worker (never submitted
    ///   or already cleaned up). Retry for a short grace period (60 s)
    ///   to cover dispatch-to-start latency, then fail.
    /// - **Internal** — task failed before producing output. Fail
    ///   immediately with the worker's error message.
    ///
    /// A transport break before the response arrives (`Unknown`, #139)
    /// reconnects and asks again, up to `MAX_RESUME_ATTEMPTS` (3) times
    /// (`classify` has the whole policy). A
    /// partitioned buffer the lost response already took answers the
    /// retry with `AlreadyExists`; the transport error is reported then.
    pub async fn fetch_partition(
        &self,
        task_id: &str,
        partition_id: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let ticket_text = format!("{task_id}:{partition_id}");
        // A task registers its output buffer as soon as its physical plan
        // is built, a few ms after submission, and the consumer of the
        // last-submitted stage (the coordinator) asks right away. Start
        // small so that first miss costs ms, not a 50 ms sleep per stage.
        let mut backoff = FIRST_FETCH_BACKOFF;
        let backoff_max = std::time::Duration::from_secs(2);

        // Grace period for the NotFound case (task not yet started on
        // the worker). Covers task submission → handle_task latency.
        let not_found_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);

        // Safety ceiling for the Unavailable case (task alive but
        // slow). Default 1 hour — much larger than any legitimate stage
        // but catches a genuinely hung process. Override via
        // ARNEB_EXCHANGE_TIMEOUT_SECS for experiments.
        let safety_secs: u64 = std::env::var("ARNEB_EXCHANGE_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(3600);
        let safety_deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(safety_secs);

        let idle = self
            .reusable_pool()
            .and_then(|pool| pool.take(&self.address));
        let mut reused = idle.is_some();
        let mut client = match idle {
            Some(client) => client,
            None => self.connect().await?,
        };
        let mut transport_attempts = 0usize;
        let mut transport_error: Option<tonic::Status> = None;

        loop {
            let ticket = Ticket::new(ticket_text.clone());

            let status = match client.do_get(ticket).await {
                Ok(response) => {
                    return self
                        .collect_response(decode(client, response), ticket_text)
                        .await;
                }
                Err(status) => status,
            };
            let class = classify(&status);
            // Only the first request can discover a stale idle connection.
            // A worker's Unavailable has no local transport error attached.
            let stale = reused
                && (class == StatusClass::Transport
                    || (class == StatusClass::Wait
                        && std::error::Error::source(&status).is_some()));
            reused = false;
            if stale {
                drop(client);
                client = self.connect().await?;
                transport_error = Some(status);
                continue;
            }
            match class {
                StatusClass::Wait => {
                    if tokio::time::Instant::now() >= safety_deadline {
                        return Err(ExecutionError::InvalidOperation(format!(
                            "Flight do_get safety ceiling ({safety_secs}s) exceeded \
                             waiting for task {ticket_text} on {} \
                             (task alive but never produced output)",
                            self.address
                        )));
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, backoff_max);
                }
                StatusClass::Grace => {
                    if tokio::time::Instant::now() >= not_found_deadline {
                        return Err(ExecutionError::InvalidOperation(format!(
                            "Flight do_get: task {ticket_text} unknown on {} \
                             after 60s (task never started or already cleaned up)",
                            self.address
                        )));
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = std::cmp::min(backoff * 2, backoff_max);
                }
                // Propagate the worker's error immediately, keeping a
                // memory-limit failure's class.
                StatusClass::Failed => {
                    return Err(crate::task_error::remote_error(
                        format!("remote task {ticket_text} on {} failed", self.address),
                        &status,
                    ));
                }
                StatusClass::Transport if transport_attempts < MAX_RESUME_ATTEMPTS => {
                    transport_attempts += 1;
                    tracing::warn!(
                        target: "arneb::exchange",
                        ticket = %ticket_text,
                        address = %self.address,
                        attempt = transport_attempts,
                        error = %status,
                        "exchange do_get broke before the response, reconnecting"
                    );
                    tokio::time::sleep(resume_backoff(transport_attempts)).await;
                    if let Ok(reconnected) = self.connect().await {
                        client = reconnected;
                    }
                    transport_error.get_or_insert(status);
                }
                StatusClass::Transport | StatusClass::Fatal => {
                    let e = transport_error.unwrap_or(status);
                    return Err(ExecutionError::InvalidOperation(format!(
                        "Flight do_get failed: {e}"
                    )));
                }
            }
        }
    }

    /// Prepare TLS only when opening a new connection.
    async fn connect(&self) -> Result<FlightClient, ExecutionError> {
        let security = self
            .security
            .as_deref()
            .unwrap_or_else(|| &self.pool().security);
        let peer = FlightPeer::new(&self.address, security)
            .map_err(|e| ExecutionError::InvalidOperation(format!("Flight server: {e}")))?;
        let peer = match self.keep_alive {
            Some((interval, timeout)) => peer.with_keep_alive(interval, timeout),
            None => peer,
        };
        peer.connect()
            .await
            .map_err(|e| ExecutionError::InvalidOperation(format!("Flight server: {e}")))
    }

    /// Open `ticket` from row `delivered` after its stream broke with
    /// `err`, spending `attempts` from the [`MAX_RESUME_ATTEMPTS`] budget.
    /// `None` once the budget is spent or the output can't be read again
    /// (a partitioned buffer is consumed once and refuses a resume, or the
    /// output is gone).
    async fn reopen(
        &self,
        ticket: &str,
        delivered: usize,
        attempts: &mut usize,
        err: &FlightError,
    ) -> Option<ExchangeRead> {
        let resume_ticket = format!("{ticket}:{delivered}");
        while *attempts < MAX_RESUME_ATTEMPTS {
            *attempts += 1;
            tracing::warn!(
                target: "arneb::exchange",
                ticket = %ticket,
                address = %self.address,
                delivered_rows = delivered,
                attempt = *attempts,
                error = %err,
                "exchange stream broke, reopening"
            );
            tokio::time::sleep(resume_backoff(*attempts)).await;
            let Ok(mut client) = self.connect().await else {
                continue;
            };
            match client.do_get(Ticket::new(resume_ticket.clone())).await {
                Ok(response) => return Some(decode(client, response)),
                Err(status) if classify(&status).resumes() => continue,
                Err(_) => return None,
            }
        }
        None
    }

    /// Wrap a response so a transport break mid-stream (#139) reopens the
    /// ticket from the first row not yet delivered (`ticket:from_row`), so
    /// the producer sends only the remainder. Only broadcast output and
    /// output that several stages read can be read again, and the resume
    /// rests on two producer-side contracts:
    ///
    /// - every `subscribe` of a `BroadcastOutputBuffer` or a
    ///   `SharedOutputBuffer` replays the same rows in the same order, and
    ///   one from a row skips exactly the rows already delivered;
    /// - the task manager keeps such a buffer registered while a stream is
    ///   open on it, and for a grace period after the last one closed
    ///   (#181), so the reopened ticket still finds it.
    ///
    /// The ticket of an output with one reader refuses the reopen, and the
    /// original error is surfaced as before.
    fn resumable(self, ticket: String, first: ExchangeRead) -> FlightBatchStream {
        Box::pin(async_stream::stream! {
            use futures::StreamExt;
            let mut read = first;
            let mut delivered = 0usize;
            let mut attempts = 0usize;
            while let Some(item) = read.stream.next().await {
                match item {
                    Ok(batch) => {
                        delivered += batch.num_rows();
                        yield Ok(batch);
                    }
                    Err(err) => {
                        drop(read);
                        if is_transport_error(&err) {
                            let reopened = self.reopen(&ticket, delivered, &mut attempts, &err).await;
                            arneb_common::metrics::exchange_stream_broke(reopened.is_some());
                            if let Some(reopened) = reopened {
                                read = reopened;
                                continue;
                            }
                        }
                        yield Err(err);
                        return;
                    }
                }
            }
            // The first poll reaches here too for an empty partition.
            if let Some(pool) = self.reusable_pool().cloned() {
                pool.put(self.address, read.client);
            }
        })
    }

    async fn collect_response(
        &self,
        read: ExchangeRead,
        ticket_text: String,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        // [EXCHTRACE] (2026-06-12): consumer-side RECV counterpart to
        // async_stream's SERVE — gated by ARNEB_TRACE_FRAGMENTS. SERVE!=RECV
        // for a ticket = transport drop; RECV varying run-to-run = that
        // exchange is the q21 drop-point. See blast_radius memory.
        let traced = std::env::var("ARNEB_TRACE_FRAGMENTS")
            .map(|v| v != "0" && !v.is_empty())
            .unwrap_or(false);
        let mut flight_stream = self.clone().resumable(ticket_text.clone(), read);

        // Phase 3b.7a (2026-05-21): true streaming. Peek the first batch
        // only (so we have a schema before returning a typed stream), then
        // wrap the rest as a passthrough. Previously this collected the
        // entire remote partition into a `Vec<RecordBatch>` before
        // yielding, accumulating 50-100 MB per (task, upstream worker)
        // pair on the consumer side — defeating Phase 3b.4's producer-
        // side streaming and contributing ~1 GB of intermediate buffer
        // on Q09 workers.
        use futures::StreamExt;
        let first = match flight_stream.next().await {
            Some(Ok(batch)) => Some(batch),
            Some(Err(e)) => {
                return Err(crate::task_error::remote_error(
                    stream_error_context(&self.address, &e),
                    &e,
                ));
            }
            None => None,
        };

        let Some(first_batch) = first else {
            // Empty remote partition. Return an empty typed stream.
            if traced {
                eprintln!("[EXCHTRACE] RECV ticket={ticket_text} rows=0 batches=0 empty");
            }
            let schema = Arc::new(arrow::datatypes::Schema::empty());
            return Ok(stream_from_batches(schema, vec![]));
        };

        let schema = first_batch.schema();
        let first_live = Some(LiveBytesGuard::new(
            "ExchangeReceive.live",
            arneb_common::memory_pool::batch_memory_size(&first_batch) as u64,
        ));
        Ok(Box::pin(FlightPassthroughStream {
            schema,
            first: Some(first_batch),
            first_live,
            inner: flight_stream,
            address: self.address.clone(),
            ticket: ticket_text,
            traced,
            rows: 0,
            batches: 0,
            logged: false,
        }))
    }
}

/// `RecordBatchStream` adapter that yields one peeked batch followed
/// by passthrough of the underlying Arrow Flight stream. Used so the
/// consumer-side `ExchangeClient` doesn't accumulate the full remote
/// partition into a `Vec<RecordBatch>` before returning.
struct FlightPassthroughStream {
    schema: SchemaRef,
    first: Option<RecordBatch>,
    first_live: Option<LiveBytesGuard>,
    inner: FlightBatchStream,
    /// The remote Flight address, named in errors.
    address: String,
    // [EXCHTRACE] per-ticket consumer-side row tally (gated by ARNEB_TRACE_FRAGMENTS).
    ticket: String,
    traced: bool,
    rows: usize,
    batches: usize,
    logged: bool,
}

impl Stream for FlightPassthroughStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Drain the peeked first batch before polling the underlying stream.
        if let Some(b) = self.first.take() {
            self.rows += b.num_rows();
            self.batches += 1;
            self.first_live.take();
            return Poll::Ready(Some(Ok(b)));
        }
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(b))) => {
                let bytes = arneb_common::memory_pool::batch_memory_size(&b) as u64;
                record_live_alloc("ExchangeReceive.live", bytes);
                self.rows += b.num_rows();
                self.batches += 1;
                record_live_free("ExchangeReceive.live", bytes);
                Poll::Ready(Some(Ok(b)))
            }
            Poll::Ready(Some(Err(e))) => {
                // [EXCHTRACE] §1 measure-first: the inner Flight stream yielded an
                // ERROR mid-stream = a connection reset/abort (drop-trigger case
                // a/b: h2 idle-timeout / flow-control / tonic error), NOT a clean
                // lazy-drop. Distinguishes the trigger from the Drop-before-EOF case.
                if self.traced && !self.logged {
                    self.logged = true;
                    eprintln!(
                        "[EXCHTRACE] RECV_ERR ticket={} rows={} batches={} err={e}",
                        self.ticket, self.rows, self.batches
                    );
                }
                Poll::Ready(Some(Err(ArnebError::Execution(
                    crate::task_error::remote_error(stream_error_context(&self.address, &e), &e),
                ))))
            }
            Poll::Ready(None) => {
                if self.traced && !self.logged {
                    self.logged = true;
                    eprintln!(
                        "[EXCHTRACE] RECV ticket={} rows={} batches={}",
                        self.ticket, self.rows, self.batches
                    );
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

fn decode(
    client: FlightClient,
    response: tonic::Response<tonic::Streaming<arrow_flight::FlightData>>,
) -> ExchangeRead {
    let stream = FlightRecordBatchStream::new_from_flight_data(
        response
            .into_inner()
            .map_err(|e| FlightError::Tonic(Box::new(e))),
    );
    ExchangeRead { client, stream }
}

/// Backoff before resume attempt `attempt` (1-based): 100, 200, 400 ms.
fn resume_backoff(attempt: usize) -> std::time::Duration {
    std::time::Duration::from_millis(50 << attempt)
}

/// How the exchange client treats a status from a `do_get` call or a
/// stream, in one place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusClass {
    /// `Unavailable`: the producer's task is running but its buffer is not
    /// registered yet. tonic also reports a refused or dropped connection
    /// with this code, so on a stream (or a reopen, whose buffer was
    /// registered) it means transport trouble.
    Wait,
    /// `NotFound`: the task is unknown on the worker, which covers
    /// dispatch latency on a first call and a cleaned-up output on a
    /// reopen.
    Grace,
    /// The producer's task failed: `Internal`, or `ResourceExhausted`
    /// marked as a memory-limit failure.
    Failed,
    /// The transport broke: `Unknown` (connection closed or reset, h2
    /// error), or a `ResourceExhausted` the producer did not send, such as
    /// an h2 `ENHANCE_YOUR_CALM` GOAWAY. Two other unmarked
    /// `ResourceExhausted`s land here too, and cost at most
    /// [`MAX_RESUME_ATTEMPTS`] reopens before the error surfaces: a
    /// memory-limit failure from a worker older than the class marker
    /// (mixed versions; it then surfaces as a generic error, not `53200`),
    /// and tonic's message-too-large encode error, which the encoder's
    /// 2 MiB message split keeps far below the 64 MiB limit.
    Transport,
    /// Anything else (`AlreadyExists`: a partitioned buffer already taken;
    /// `FailedPrecondition`: a resume it refuses; auth failures).
    Fatal,
}

impl StatusClass {
    /// Whether a broken stream or a failed reopen is worth reopening.
    fn resumes(self) -> bool {
        matches!(self, Self::Wait | Self::Transport)
    }
}

fn classify(status: &tonic::Status) -> StatusClass {
    match status.code() {
        tonic::Code::Unavailable => StatusClass::Wait,
        tonic::Code::NotFound => StatusClass::Grace,
        tonic::Code::Internal => StatusClass::Failed,
        tonic::Code::ResourceExhausted if crate::task_error::is_memory_limit(status) => {
            StatusClass::Failed
        }
        tonic::Code::Unknown | tonic::Code::ResourceExhausted => StatusClass::Transport,
        _ => StatusClass::Fatal,
    }
}

/// The context of an error from the stream read from `address`. h2 fails
/// every stream on a connection that went away with an io `BrokenPipe`
/// ("stream closed because of a broken pipe"), whether the peer closed it
/// or the client dropped it after a keep-alive PING went unanswered, so
/// the context says that, rather than leave a bare broken pipe that reads
/// like a failed write.
fn stream_error_context(address: &str, err: &FlightError) -> String {
    if is_lost_connection(err) {
        format!(
            "Flight stream error from {address} (connection lost: the peer closed it, \
             or it missed the h2 keep-alive)"
        )
    } else {
        format!("Flight stream error from {address}")
    }
}

/// Whether `err` failed its stream because the h2 connection under it went
/// away (see [`stream_error_context`]).
fn is_lost_connection(err: &FlightError) -> bool {
    let mut next: Option<&(dyn std::error::Error + 'static)> = match err {
        FlightError::Tonic(status) => Some(status.as_ref()),
        _ => None,
    };
    while let Some(e) = next {
        let io = match e.downcast_ref::<h2::Error>() {
            Some(h2) => h2.get_io(),
            None => e.downcast_ref::<std::io::Error>(),
        };
        if io.is_some_and(|io| io.kind() == std::io::ErrorKind::BrokenPipe) {
            return true;
        }
        next = e.source();
    }
    false
}

fn is_transport_error(err: &FlightError) -> bool {
    matches!(err, FlightError::Tonic(status) if classify(status).resumes())
}

impl RecordBatchStream for FlightPassthroughStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Drop for FlightPassthroughStream {
    fn drop(&mut self) {
        // [EXCHTRACE] §1 measure-first: if this consumer-side stream is dropped
        // BEFORE reaching EOF or an error (`logged` still false), the consumer
        // stopped pulling and abandoned the stream — drop-trigger case c/d
        // (resource/admission cancellation, or a lazy `try_stream!` dropped by a
        // higher consumer). This is the silent path (no Err frame) that lets the
        // producer's receiver drop. Contrast with RECV (clean EOF) / RECV_ERR
        // (reset). Pinpoints whether the q21 stall ends in a reset or a lazy-drop.
        if self.traced && !self.logged {
            eprintln!(
                "[EXCHTRACE] RECV_DROP_MIDSTREAM ticket={} rows={} batches={} (consumer abandoned stream before EOF)",
                self.ticket, self.rows, self.batches
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TaskFailure;

    #[test]
    fn classify_separates_producer_failures_from_transport() {
        use tonic::Status;
        assert_eq!(
            classify(&Status::unavailable("not ready")),
            StatusClass::Wait
        );
        assert_eq!(classify(&Status::not_found("unknown")), StatusClass::Grace);
        assert_eq!(classify(&Status::internal("boom")), StatusClass::Failed);
        let memory = TaskFailure::resource_exhausted("query memory limit exceeded")
            .to_status("producer task failed");
        assert_eq!(classify(&memory), StatusClass::Failed);
        // tonic's code for an h2 ENHANCE_YOUR_CALM GOAWAY, no producer marker.
        let goaway = Status::resource_exhausted("h2 protocol error: ENHANCE_YOUR_CALM");
        assert_eq!(classify(&goaway), StatusClass::Transport);
        assert_eq!(
            classify(&Status::unknown("broken pipe")),
            StatusClass::Transport
        );
        assert_eq!(
            classify(&Status::already_exists("taken")),
            StatusClass::Fatal
        );
        assert_eq!(
            classify(&Status::failed_precondition("no resume")),
            StatusClass::Fatal
        );
        assert!(StatusClass::Wait.resumes() && StatusClass::Transport.resumes());
        assert!(!StatusClass::Grace.resumes() && !StatusClass::Fatal.resumes());
    }
}
