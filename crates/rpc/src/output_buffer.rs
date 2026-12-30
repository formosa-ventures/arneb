//! Bounded, partition-aware output buffer for task results.
//!
//! Each task writes its output to an [`OutputBuffer`] with one or more
//! partitions. Remote consumers (via Flight or ExchangeClient) read from
//! specific partitions.
//!
//! For broadcast joins (B.1, 2026-05-20) we expose a separate
//! [`BroadcastOutputBuffer`] whose producer writes once but whose batches
//! can be replayed independently to N consumers.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use arneb_common::error::ExecutionError;
use arneb_common::inflight_budget::InflightBudget;
use arneb_common::memory_pool::{
    batch_memory_size, MemoryConsumer, MemoryPool, UnboundedMemoryPool,
};
use arrow::array::RecordBatch;
use tokio::sync::{mpsc, Notify};

/// Releases an OutputBuffer reservation when the batch it accompanies
/// leaves the bounded channel — whether the consumer pulls it
/// ([`TrackedReceiver::recv`]) or the channel drops with the batch still
/// buffered (this `Drop`). Keeps the global pool's reserved total balanced
/// with no leak on either path. `bytes` is what `try_grow` granted (0 if
/// the pool declined — exec-memory-accounting D1 tracks best-effort and
/// never gates; gating/spill is D2).
struct OutputReservationGuard {
    pool: Arc<dyn MemoryPool>,
    consumer: MemoryConsumer,
    bytes: usize,
    inflight_budget: Arc<InflightBudget>,
    budget_bytes: u64,
}

impl Drop for OutputReservationGuard {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.shrink(&self.consumer, self.bytes);
            self.bytes = 0;
        }
        if self.budget_bytes > 0 {
            self.inflight_budget.release(self.budget_bytes);
            self.budget_bytes = 0;
        }
    }
}

/// A batch plus its in-flight reservation guard, as carried through the
/// OutputBuffer channel.
struct TrackedBatch {
    batch: RecordBatch,
    _guard: OutputReservationGuard,
}

/// Outcome of [`TrackedSender::try_send_pooled`] (exec-memory-accounting D2).
/// Distinguishes the two spill triggers — global pool pressure vs the fixed
/// channel cap — so the producer can route the overflow batch to disk in
/// either case. The rejected batch is handed back with NO reservation held.
#[derive(Debug)]
pub enum TrackedSendOutcome {
    /// Reserved against the pool and enqueued.
    Sent,
    /// `try_grow` would exceed the global pool — spill this batch (no reservation made).
    PoolFull(RecordBatch),
    /// Channel is at capacity — spill this batch (its reservation was released).
    ChannelFull(RecordBatch),
    /// Consumer dropped the receiver — cancel.
    Closed(RecordBatch),
}

/// Sender half that accounts each batch against the global [`MemoryPool`]
/// before enqueuing it. The public `send` API is identical to a raw
/// `mpsc::Sender<RecordBatch>` so producer call sites are unchanged.
pub struct TrackedSender {
    inner: mpsc::Sender<TrackedBatch>,
    pool: Arc<dyn MemoryPool>,
    consumer: MemoryConsumer,
    inflight_budget: Arc<InflightBudget>,
}

impl TrackedSender {
    /// Reserve the batch's bytes (best-effort) and wrap it with a release
    /// guard. D1: `try_grow` failure → granted 0, no gating.
    fn make_item(&self, batch: RecordBatch) -> TrackedBatch {
        let bytes = batch_memory_size(&batch);
        let granted = if self.pool.try_grow(&self.consumer, bytes).is_ok() {
            bytes
        } else {
            0
        };
        TrackedBatch {
            batch,
            _guard: OutputReservationGuard {
                pool: Arc::clone(&self.pool),
                consumer: self.consumer.clone(),
                bytes: granted,
                inflight_budget: Arc::clone(&self.inflight_budget),
                budget_bytes: 0,
            },
        }
    }

    /// Wait for the shared byte budget, then reserve the batch's bytes
    /// (best-effort) and wrap it with a release guard.
    async fn make_item_budgeted(&self, batch: RecordBatch) -> TrackedBatch {
        let bytes = batch_memory_size(&batch);
        self.inflight_budget.acquire(bytes as u64).await;
        let granted = if self.pool.try_grow(&self.consumer, bytes).is_ok() {
            bytes
        } else {
            0
        };
        TrackedBatch {
            batch,
            _guard: OutputReservationGuard {
                pool: Arc::clone(&self.pool),
                consumer: self.consumer.clone(),
                bytes: granted,
                inflight_budget: Arc::clone(&self.inflight_budget),
                budget_bytes: bytes as u64,
            },
        }
    }

    /// Reserve the batch's bytes (best-effort) and enqueue it. On channel
    /// failure the batch is returned (its reservation released on drop),
    /// mirroring `mpsc::Sender::send`'s `SendError<RecordBatch>`.
    pub async fn send(
        &self,
        batch: RecordBatch,
    ) -> Result<(), mpsc::error::SendError<RecordBatch>> {
        self.inner
            .send(self.make_item_budgeted(batch).await)
            .await
            .map_err(|e| mpsc::error::SendError(e.0.batch))
    }

    /// Non-blocking send, mirroring `mpsc::Sender::try_send`. On `Full` or
    /// `Closed` the batch is handed back (reservation released on drop) so
    /// the caller can spill or discard it.
    pub fn try_send(
        &self,
        batch: RecordBatch,
    ) -> Result<(), mpsc::error::TrySendError<RecordBatch>> {
        use mpsc::error::TrySendError;
        self.inner
            .try_send(self.make_item(batch))
            .map_err(|e| match e {
                TrySendError::Full(t) => TrySendError::Full(t.batch),
                TrySendError::Closed(t) => TrySendError::Closed(t.batch),
            })
    }

    /// exec-memory-accounting D2: non-blocking send that GATES on the global
    /// pool. Reserves the batch's bytes first; if `try_grow` would exceed the
    /// pool ([`TrackedSendOutcome::PoolFull`]) the batch is handed back with no
    /// reservation so the producer can spill it to disk — making pool pressure,
    /// not just the fixed channel cap, a spill trigger. A full channel still
    /// yields [`TrackedSendOutcome::ChannelFull`] (its reservation released on
    /// the returned guard's drop). With the default `UnboundedMemoryPool`
    /// (single-node / tests) `try_grow` never fails, so `PoolFull` never fires
    /// and the fast path is unchanged.
    pub fn try_send_pooled(&self, batch: RecordBatch) -> TrackedSendOutcome {
        let bytes = batch_memory_size(&batch);
        if self.pool.try_grow(&self.consumer, bytes).is_err() {
            // No reservation made — hand the batch back to be spilled.
            return TrackedSendOutcome::PoolFull(batch);
        }
        let item = TrackedBatch {
            batch,
            _guard: OutputReservationGuard {
                pool: Arc::clone(&self.pool),
                consumer: self.consumer.clone(),
                bytes,
                inflight_budget: Arc::clone(&self.inflight_budget),
                budget_bytes: 0,
            },
        };
        use mpsc::error::TrySendError;
        match self.inner.try_send(item) {
            Ok(()) => TrackedSendOutcome::Sent,
            // Dropping the returned `TrackedBatch`'s guard releases the reservation.
            Err(TrySendError::Full(t)) => TrackedSendOutcome::ChannelFull(t.batch),
            Err(TrySendError::Closed(t)) => TrackedSendOutcome::Closed(t.batch),
        }
    }

    /// Async pooled send that blocks on the shared byte budget before trying
    /// to enqueue. The existing count cap and memory-pool spill outcomes are
    /// preserved.
    pub async fn send_pooled(&self, batch: RecordBatch) -> TrackedSendOutcome {
        let bytes = batch_memory_size(&batch);
        self.inflight_budget.acquire(bytes as u64).await;
        if self.pool.try_grow(&self.consumer, bytes).is_err() {
            self.inflight_budget.release(bytes as u64);
            return TrackedSendOutcome::PoolFull(batch);
        }
        let item = TrackedBatch {
            batch,
            _guard: OutputReservationGuard {
                pool: Arc::clone(&self.pool),
                consumer: self.consumer.clone(),
                bytes,
                inflight_budget: Arc::clone(&self.inflight_budget),
                budget_bytes: bytes as u64,
            },
        };
        use mpsc::error::TrySendError;
        match self.inner.try_send(item) {
            Ok(()) => TrackedSendOutcome::Sent,
            Err(TrySendError::Full(t)) => TrackedSendOutcome::ChannelFull(t.batch),
            Err(TrySendError::Closed(t)) => TrackedSendOutcome::Closed(t.batch),
        }
    }
}

/// Receiver half that releases each batch's reservation as it is pulled
/// (the guard drops here). Yields bare `RecordBatch`, so consumer call
/// sites are unchanged.
pub struct TrackedReceiver {
    inner: mpsc::Receiver<TrackedBatch>,
}

impl TrackedReceiver {
    /// Receive the next batch, releasing its in-flight reservation.
    pub async fn recv(&mut self) -> Option<RecordBatch> {
        // Dropping the `TrackedBatch`'s guard (the field not moved out)
        // releases the reservation as the batch leaves the channel.
        self.inner.recv().await.map(|t| t.batch)
    }
}

/// A bounded buffer where a task writes output RecordBatches partitioned
/// by index, and remote consumers read from specific partitions.
///
/// **B-fix-3 (2026-05-22)**: carries a shared `failure` flag so a pumper
/// that errors mid-stream can record the cause BEFORE dropping its
/// sender. The Flight `do_get` handler in `flight_service::async_stream`
/// checks this flag after the receiver yields `None`; if set, the
/// stream emits a `tonic::Status::internal` error instead of clean EOF.
/// Without this, a worker task that crashed silently became a partial-
/// result query (Q05 returned 3/5 rows, Q09 0/25, see commit eea9b11
/// post-mortem).
pub struct OutputBuffer {
    senders: Vec<mpsc::Sender<TrackedBatch>>,
    receivers: Vec<Option<mpsc::Receiver<TrackedBatch>>>,
    schema: Arc<arrow::datatypes::Schema>,
    failure: Arc<Mutex<Option<crate::TaskFailure>>>,
    /// Global pool the in-flight buffered batches are accounted against.
    /// Defaults to [`UnboundedMemoryPool`] (tests / single-node); the
    /// distributed worker installs the cgroup-derived pool via
    /// [`Self::with_memory_pool`]. exec-memory-accounting D1 (2026-06-04).
    memory_pool: Arc<dyn MemoryPool>,
    inflight_budget: Arc<InflightBudget>,
}

impl OutputBuffer {
    /// Creates a new output buffer with the given number of partitions
    /// and per-partition channel capacity.
    pub fn new(
        num_partitions: usize,
        capacity: usize,
        schema: Arc<arrow::datatypes::Schema>,
    ) -> Self {
        let mut senders = Vec::with_capacity(num_partitions);
        let mut receivers = Vec::with_capacity(num_partitions);

        for _ in 0..num_partitions {
            let (tx, rx) = mpsc::channel(capacity);
            senders.push(tx);
            receivers.push(Some(rx));
        }

        Self {
            senders,
            receivers,
            schema,
            failure: Arc::new(Mutex::new(None)),
            memory_pool: Arc::new(UnboundedMemoryPool::new()),
            inflight_budget: Arc::new(InflightBudget::new(0)),
        }
    }

    /// Creates a single-partition buffer.
    pub fn single(capacity: usize, schema: Arc<arrow::datatypes::Schema>) -> Self {
        Self::new(1, capacity, schema)
    }

    /// Install the global [`MemoryPool`] the in-flight buffered batches are
    /// reserved against, so the exchange's staged bytes are visible to the
    /// worker memory limit. Builder; call right after construction (before
    /// any batch is written). exec-memory-accounting D1.
    pub fn with_memory_pool(mut self, memory_pool: Arc<dyn MemoryPool>) -> Self {
        self.memory_pool = memory_pool;
        self
    }

    /// Install the shared per-stage in-flight byte budget used to block
    /// producers before batches enter this output buffer.
    pub fn with_inflight_budget(mut self, inflight_budget: Arc<InflightBudget>) -> Self {
        self.inflight_budget = inflight_budget;
        self
    }

    /// Returns the output schema.
    pub fn schema(&self) -> Arc<arrow::datatypes::Schema> {
        self.schema.clone()
    }

    /// Returns the number of partitions.
    pub fn num_partitions(&self) -> usize {
        self.senders.len()
    }

    /// Write a batch to the specified partition.
    /// Returns error if the partition is invalid or the receiver has been dropped.
    pub async fn write_batch(
        &self,
        partition_id: usize,
        batch: RecordBatch,
    ) -> Result<(), ExecutionError> {
        let sender = self.senders.get(partition_id).ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "partition {partition_id} out of range (max {})",
                self.senders.len()
            ))
        })?;
        let num_rows = batch.num_rows();
        let num_bytes = batch_memory_size(&batch);
        // Reserve + send via a TrackedSender so the in-flight batch is
        // accounted against the pool (released when the consumer pulls it).
        let tracked = TrackedSender {
            inner: sender.clone(),
            pool: Arc::clone(&self.memory_pool),
            consumer: MemoryConsumer::new("OutputBuffer.channel"),
            inflight_budget: Arc::clone(&self.inflight_budget),
        };
        let t_send = Instant::now();
        let res = tracked.send(batch).await.map_err(|_| {
            ExecutionError::InvalidOperation(format!(
                "output buffer partition {partition_id} receiver dropped"
            ))
        });
        let send_ms = t_send.elapsed().as_millis() as u64;
        // Only log slow sends — the cap=64 channel back-pressure is the
        // signal we care about for Q09 profiling.
        if send_ms >= 5 {
            tracing::info!(
                target: "arneb::profile",
                op = "OutputBuffer.write_batch",
                partition_id,
                num_rows,
                num_bytes,
                send_ms,
                "OutputBuffer back-pressure (>=5ms send)"
            );
        }
        res
    }

    /// Take the receiver for a partition. Can only be called once per partition.
    /// The receiver yields RecordBatches as they are written.
    pub fn take_receiver(&mut self, partition_id: usize) -> Option<TrackedReceiver> {
        let inner = self.receivers.get_mut(partition_id)?.take()?;
        Some(TrackedReceiver { inner })
    }

    /// True when every partition's receiver has been taken by a consumer.
    pub fn all_receivers_taken(&self) -> bool {
        self.receivers.iter().all(|r| r.is_none())
    }

    /// Take the senders out of this buffer so a producer can pump batches
    /// into the channels without holding the buffer's lock. The buffer is
    /// then safe to register with `FlightState::register_partitioned_buffer` — the
    /// remote consumer's `do_get` only needs `take_receiver`, which still
    /// works since the receivers stay inside.
    ///
    /// EOF semantics: when the returned senders are all dropped, every
    /// receiver yields `None` on its next `recv()`. That's how a streaming
    /// worker signals "task complete" without needing a separate close
    /// RPC.
    pub fn take_senders(&mut self) -> Vec<TrackedSender> {
        std::mem::take(&mut self.senders)
            .into_iter()
            .map(|inner| TrackedSender {
                inner,
                pool: Arc::clone(&self.memory_pool),
                consumer: MemoryConsumer::new("OutputBuffer.channel"),
                inflight_budget: Arc::clone(&self.inflight_budget),
            })
            .collect()
    }

    /// Clone the shared failure flag. Producers (worker pumper tasks)
    /// call `set_failure` on the returned handle when they error;
    /// consumers (Flight `do_get`) call `take_failure` after the EOF
    /// to detect that the stream is truncated because of a producer
    /// error rather than a normal end of input. B-fix-3 (2026-05-22).
    pub fn failure_handle(&self) -> Arc<Mutex<Option<crate::TaskFailure>>> {
        Arc::clone(&self.failure)
    }

    /// Returns and clears the recorded failure, if any.
    pub fn take_failure(&self) -> Option<crate::TaskFailure> {
        self.failure.lock().ok()?.take()
    }

    /// Signal that no more data will be written. Drops all senders.
    pub fn finish(self) {
        // Dropping senders closes the channels, signaling EOF to receivers.
        drop(self.senders);
    }

    /// Close all senders without consuming self. Signals EOF to all receivers.
    pub fn close(&mut self) {
        self.senders.clear();
    }
}

impl std::fmt::Debug for OutputBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputBuffer")
            .field("num_partitions", &self.senders.len())
            .finish()
    }
}

// ===========================================================================
// BroadcastOutputBuffer
// ===========================================================================
//
// B.1 (2026-05-20): the producer side of a broadcast exchange. All batches
// are accumulated in memory; every subscribed consumer streams the full set
// independently. Ports the "broadcast: bool" pattern from Ballista's
// `shuffle_reader.rs` (Apache-2.0) but adapted to arneb's streaming Flight
// model — Ballista materialises the shuffle output to disk and lets multiple
// readers open the same file; arneb keeps batches in memory because
// broadcast is only used when the build side is known to be small.
//
// Producer contract: write batches via `write_batch`, then call `finish()`
// when the source is exhausted. Subscribers can join at any time; late
// subscribers replay the historical batches before tailing new ones.

struct BroadcastInner {
    state: Mutex<BroadcastState>,
    notify: Notify,
    /// B-fix-3 parity (A2.1.2, 2026-05-28): shared failure flag so a
    /// producer pumper that errors mid-stream can record the cause
    /// BEFORE calling `finish()`. The Flight `do_get` handler in
    /// `async_stream_broadcast` checks this after the `BroadcastStream`
    /// drains; if set, the stream emits a `tonic::Status::internal`
    /// error instead of clean EOF. Mirrors the `OutputBuffer::failure`
    /// field so partitioned + broadcast share the same propagation
    /// model.
    failure: Arc<Mutex<Option<crate::TaskFailure>>>,
    /// Who reads the buffer, so the worker can free it once every expected
    /// consumer has read it to the end (#181).
    readers: Mutex<ReaderState>,
}

/// The readers of a buffer whose batches are read more than once.
pub(crate) struct ReaderState {
    /// Consumer tasks that will read the buffer, identified `0..n` by the
    /// ticket's partition id. `None`: unknown, never [`fully consumed`].
    ///
    /// [`fully consumed`]: BroadcastOutputBuffer::fully_consumed
    expected: Option<usize>,
    /// Streams subscribed and not yet dropped.
    open: usize,
    /// Consumers whose stream reached the end of the finished buffer with
    /// no failure.
    done: std::collections::BTreeSet<usize>,
    /// When a stream last opened or closed.
    last_change: tokio::time::Instant,
}

impl ReaderState {
    pub(crate) fn new(expected: Option<usize>) -> Self {
        Self {
            expected,
            open: 0,
            done: std::collections::BTreeSet::new(),
            last_change: tokio::time::Instant::now(),
        }
    }

    /// Whether `consumer` is one of the expected consumers.
    pub(crate) fn expects(&self, consumer: usize) -> bool {
        self.expected.is_some_and(|expected| consumer < expected)
    }

    /// A stream was subscribed.
    pub(crate) fn opened(&mut self) {
        self.open += 1;
        self.last_change = tokio::time::Instant::now();
    }

    /// A stream was dropped.
    pub(crate) fn closed(&mut self) {
        self.open -= 1;
        self.last_change = tokio::time::Instant::now();
    }

    /// `consumer` read the finished buffer to its end.
    pub(crate) fn finished(&mut self, consumer: usize) {
        self.done.insert(consumer);
    }

    /// Whether a stream is open.
    pub(crate) fn any_open(&self) -> bool {
        self.open > 0
    }

    /// Whether every expected consumer is done, no stream is open, and none
    /// opened or closed for `grace`.
    pub(crate) fn all_finished(&self, grace: std::time::Duration) -> bool {
        self.expected.is_some_and(|expected| {
            self.open == 0
                && (0..expected).all(|c| self.done.contains(&c))
                && self.last_change.elapsed() >= grace
        })
    }
}

struct BroadcastState {
    batches: Vec<RecordBatch>,
    closed: bool,
}

/// Output buffer where the producer writes a sequence of `RecordBatch`es
/// once and an arbitrary number of consumers each stream the full set
/// independently. Used for broadcast joins / replicated exchanges where
/// every downstream task needs the full upstream output.
pub struct BroadcastOutputBuffer {
    schema: Arc<arrow::datatypes::Schema>,
    inner: Arc<BroadcastInner>,
}

impl BroadcastOutputBuffer {
    /// Creates an empty broadcast buffer with the given output schema.
    pub fn new(schema: Arc<arrow::datatypes::Schema>) -> Self {
        Self {
            schema,
            inner: Arc::new(BroadcastInner {
                state: Mutex::new(BroadcastState {
                    batches: Vec::new(),
                    closed: false,
                }),
                notify: Notify::new(),
                failure: Arc::new(Mutex::new(None)),
                readers: Mutex::new(ReaderState::new(None)),
            }),
        }
    }

    /// Declare that `consumers` tasks read this buffer, as consumers
    /// `0..consumers` (the ticket's partition id), so
    /// [`fully_consumed`](Self::fully_consumed) can tell when all of them
    /// are done. `0` means unknown, as when never called.
    pub fn with_expected_consumers(self, consumers: usize) -> Self {
        self.inner.readers.lock().unwrap().expected = (consumers > 0).then_some(consumers);
        self
    }

    /// Whether the buffer can be freed without waiting for `release_query`
    /// (#181): the producer finished without a failure, every expected
    /// consumer read it to the end, no stream is open, and none opened or
    /// closed for `grace`. The grace leaves room for a consumer whose
    /// connection broke after the last frame left this worker to resume
    /// (#139) before the buffer goes away. A producer still running (one
    /// under a satisfied `LIMIT`) never qualifies, nor does a buffer whose
    /// consumer count is unknown.
    pub fn fully_consumed(&self, grace: std::time::Duration) -> bool {
        if !self.inner.state.lock().unwrap().closed {
            return false;
        }
        if self
            .inner
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
        {
            return false;
        }
        self.inner.readers.lock().unwrap().all_finished(grace)
    }

    /// Whether a consumer has a stream open.
    pub fn is_being_read(&self) -> bool {
        self.inner.readers.lock().unwrap().any_open()
    }

    /// Output schema (shared with subscribers).
    pub fn schema(&self) -> Arc<arrow::datatypes::Schema> {
        self.schema.clone()
    }

    /// Append a batch and notify all currently waiting subscribers.
    pub fn write_batch(&self, batch: RecordBatch) {
        self.inner.state.lock().unwrap().batches.push(batch);
        self.inner.notify.notify_waiters();
    }

    /// Signal that no more batches will arrive. Subscribers that have
    /// drained the in-memory buffer will receive `None` on their next
    /// `next()` call.
    pub fn finish(&self) {
        self.inner.state.lock().unwrap().closed = true;
        self.inner.notify.notify_waiters();
    }

    /// Create a new consumer stream. Each call returns an independent
    /// `BroadcastStream` that replays the historical batches from the
    /// first row before tailing new ones (a resumed read relies on it,
    /// see `broadcast_late_subscriber_replays_history`). Multiple consumers can be subscribed
    /// concurrently; they do not interfere.
    pub fn subscribe(&self) -> BroadcastStream {
        self.subscribe_from_row(0)
    }

    /// Like [`subscribe`](Self::subscribe), but starting after the first
    /// `skip_rows` rows: a consumer resuming a broken read (#139) gets only
    /// the remainder, with the batch it stopped in sliced.
    pub fn subscribe_from_row(&self, skip_rows: usize) -> BroadcastStream {
        self.open_stream(None, skip_rows)
    }

    /// Like [`subscribe_from_row`](Self::subscribe_from_row), for consumer
    /// `consumer` (the ticket's partition id): reaching the end of the
    /// finished buffer marks that consumer done.
    pub fn subscribe_consumer(&self, consumer: usize, skip_rows: usize) -> BroadcastStream {
        self.open_stream(Some(consumer), skip_rows)
    }

    fn open_stream(&self, consumer: Option<usize>, skip_rows: usize) -> BroadcastStream {
        self.inner.readers.lock().unwrap().opened();
        BroadcastStream {
            inner: Arc::clone(&self.inner),
            next_idx: 0,
            skip_rows,
            consumer,
        }
    }

    /// Clone the shared failure flag. B-fix-3 parity (A2.1.2, 2026-05-28):
    /// the producer pumper task calls `set` on the returned handle when
    /// it errors; the Flight `do_get` handler reads it after the
    /// consumer's `BroadcastStream` returns `None` to detect that the
    /// stream is truncated because of a producer error rather than a
    /// normal end of input. Unlike `OutputBuffer`'s, it is never cleared:
    /// a broadcast has many readers and each must see the failure.
    pub fn failure_handle(&self) -> Arc<Mutex<Option<crate::TaskFailure>>> {
        Arc::clone(&self.inner.failure)
    }
}

impl std::fmt::Debug for BroadcastOutputBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.state.lock().unwrap();
        f.debug_struct("BroadcastOutputBuffer")
            .field("batches", &state.batches.len())
            .field("closed", &state.closed)
            .finish()
    }
}

/// Independent consumer stream over a [`BroadcastOutputBuffer`].
pub struct BroadcastStream {
    inner: Arc<BroadcastInner>,
    next_idx: usize,
    /// Rows still to skip before the first batch is returned.
    skip_rows: usize,
    /// The consumer this stream reads for, if known.
    consumer: Option<usize>,
}

impl Drop for BroadcastStream {
    fn drop(&mut self) {
        let mut readers = self.inner.readers.lock().unwrap_or_else(|e| e.into_inner());
        readers.closed();
    }
}

impl BroadcastStream {
    /// Returns the next batch, replaying historical ones first. Returns
    /// `None` when the producer has called `finish()` and the consumer
    /// has drained all batches.
    pub async fn next(&mut self) -> Option<RecordBatch> {
        loop {
            // Register interest in the next notification BEFORE inspecting
            // state, so a `notify_waiters()` that races with our lock
            // release is still captured.
            let notified = self.inner.notify.notified();
            {
                let state = self.inner.state.lock().unwrap();
                while let Some(batch) = state.batches.get(self.next_idx) {
                    self.next_idx += 1;
                    let rows = batch.num_rows();
                    if self.skip_rows > 0 && self.skip_rows >= rows {
                        self.skip_rows -= rows;
                        continue;
                    }
                    let skip = std::mem::take(&mut self.skip_rows);
                    return Some(if skip > 0 {
                        batch.slice(skip, rows - skip)
                    } else {
                        batch.clone()
                    });
                }
                if state.closed {
                    drop(state);
                    self.mark_done();
                    return None;
                }
            }
            notified.await;
        }
    }

    /// The end of the finished buffer was reached: the consumer is done
    /// unless the producer failed or a resume asked for rows it never had.
    fn mark_done(&self) {
        let Some(consumer) = self.consumer else {
            return;
        };
        let failed = self
            .inner
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        if !failed && self.skip_rows == 0 {
            let mut readers = self.inner.readers.lock().unwrap_or_else(|e| e.into_inner());
            readers.finished(consumer);
        }
    }

    /// After `next` returned `None`: how many of the rows a resume asked
    /// to skip the finished buffer never had. Non-zero means the replay
    /// is shorter than what the consumer already received.
    pub fn rows_short(&self) -> usize {
        self.skip_rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
    }

    fn test_batch(schema: &Arc<Schema>, values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(values))]).unwrap()
    }

    /// Spy pool recording the high-water mark of reserved bytes.
    #[derive(Debug, Default)]
    struct PeakPool {
        used: Mutex<usize>,
        peak: Mutex<usize>,
    }
    impl MemoryPool for PeakPool {
        fn register(&self, _c: &MemoryConsumer) {}
        fn unregister(&self, _c: &MemoryConsumer) {}
        fn try_grow(&self, _c: &MemoryConsumer, additional: usize) -> Result<(), ExecutionError> {
            let mut u = self.used.lock().unwrap();
            *u += additional;
            let mut p = self.peak.lock().unwrap();
            *p = (*p).max(*u);
            Ok(())
        }
        fn grow(&self, c: &MemoryConsumer, additional: usize) {
            self.try_grow(c, additional).unwrap();
        }
        fn shrink(&self, _c: &MemoryConsumer, bytes: usize) {
            let mut u = self.used.lock().unwrap();
            *u = u.saturating_sub(bytes);
        }
        fn reserved(&self) -> usize {
            *self.used.lock().unwrap()
        }
    }

    /// Pool that fails `try_grow` once `used + additional` would exceed `limit`.
    #[derive(Debug)]
    struct LimitPool {
        used: Mutex<usize>,
        limit: usize,
    }
    impl LimitPool {
        fn new(limit: usize) -> Self {
            Self {
                used: Mutex::new(0),
                limit,
            }
        }
    }
    impl MemoryPool for LimitPool {
        fn register(&self, _c: &MemoryConsumer) {}
        fn unregister(&self, _c: &MemoryConsumer) {}
        fn try_grow(&self, _c: &MemoryConsumer, additional: usize) -> Result<(), ExecutionError> {
            let mut u = self.used.lock().unwrap();
            if *u + additional > self.limit {
                return Err(ExecutionError::ResourceExhausted("limit".into()));
            }
            *u += additional;
            Ok(())
        }
        fn grow(&self, _c: &MemoryConsumer, additional: usize) {
            *self.used.lock().unwrap() += additional;
        }
        fn shrink(&self, _c: &MemoryConsumer, bytes: usize) {
            let mut u = self.used.lock().unwrap();
            *u = u.saturating_sub(bytes);
        }
        fn reserved(&self) -> usize {
            *self.used.lock().unwrap()
        }
    }

    #[tokio::test]
    async fn try_send_pooled_spills_on_pool_pressure() {
        // exec-memory-accounting D2: when the global pool would be exceeded,
        // `try_send_pooled` returns `PoolFull` (caller spills) instead of
        // enqueuing an un-reserved batch — the spill trigger is pool pressure,
        // not the fixed channel cap. The channel here is large (1000) so a
        // `ChannelFull` cannot fire first and confound the test.
        let schema = test_schema();
        let one = batch_memory_size(&test_batch(&schema, vec![1, 2, 3]));
        // Limit fits exactly one batch.
        let pool: Arc<dyn MemoryPool> = Arc::new(LimitPool::new(one));
        let mut buf = OutputBuffer::new(1, 1000, schema.clone()).with_memory_pool(pool.clone());
        let _rx = buf.take_receiver(0); // keep the channel open (not closed)
        let sender = buf.take_senders().pop().unwrap();

        // First batch fits the pool → Sent.
        assert!(matches!(
            sender.try_send_pooled(test_batch(&schema, vec![1, 2, 3])),
            TrackedSendOutcome::Sent
        ));
        // Second batch would exceed the pool → PoolFull (spill), batch handed
        // back, NO reservation made (pool still at exactly one batch).
        match sender.try_send_pooled(test_batch(&schema, vec![4, 5, 6])) {
            TrackedSendOutcome::PoolFull(b) => assert_eq!(b.num_rows(), 3),
            other => panic!("expected PoolFull, got {other:?}"),
        }
        assert_eq!(
            pool.reserved(),
            one,
            "PoolFull must not reserve the rejected batch"
        );
    }

    #[tokio::test]
    async fn try_send_pooled_fast_path_unbounded_never_pool_full() {
        // Default Unbounded pool (single-node / tests): try_grow always
        // succeeds → never PoolFull, so the fast path is unchanged.
        let schema = test_schema();
        let mut buf = OutputBuffer::new(1, 1000, schema.clone()); // default Unbounded
        let _rx = buf.take_receiver(0);
        let sender = buf.take_senders().pop().unwrap();
        for v in 0..50 {
            assert!(matches!(
                sender.try_send_pooled(test_batch(&schema, vec![v])),
                TrackedSendOutcome::Sent
            ));
        }
    }

    #[tokio::test]
    async fn output_buffer_bytes_are_pool_tracked_and_released() {
        let schema = test_schema();
        let peak_pool = Arc::new(PeakPool::default());
        let pool: Arc<dyn MemoryPool> = peak_pool.clone();
        let mut buf = OutputBuffer::single(32, schema.clone()).with_memory_pool(pool);
        let mut rx = buf.take_receiver(0).unwrap();

        buf.write_batch(0, test_batch(&schema, vec![1, 2, 3]))
            .await
            .unwrap();
        // While buffered, the reservation is held.
        assert!(
            peak_pool.reserved() > 0,
            "batch buffered in channel should hold a reservation"
        );
        let peak_while_buffered = *peak_pool.peak.lock().unwrap();
        assert!(peak_while_buffered > 0);

        // Consuming releases it.
        let batch = rx.recv().await.unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            peak_pool.reserved(),
            0,
            "reservation released once the consumer pulls the batch (no leak)"
        );
    }

    #[tokio::test]
    async fn single_partition_write_read() {
        let schema = test_schema();
        let mut buf = OutputBuffer::single(32, schema.clone());
        let mut rx = buf.take_receiver(0).unwrap();

        buf.write_batch(0, test_batch(&schema, vec![1, 2, 3]))
            .await
            .unwrap();

        // Read from receiver.
        let batch = rx.recv().await.unwrap();
        assert_eq!(batch.num_rows(), 3);
    }

    #[tokio::test]
    async fn multi_partition_write_read() {
        let schema = test_schema();
        let mut buf = OutputBuffer::new(3, 32, schema.clone());
        let mut rx0 = buf.take_receiver(0).unwrap();
        let mut rx1 = buf.take_receiver(1).unwrap();
        let mut rx2 = buf.take_receiver(2).unwrap();

        buf.write_batch(0, test_batch(&schema, vec![1]))
            .await
            .unwrap();
        buf.write_batch(1, test_batch(&schema, vec![2]))
            .await
            .unwrap();
        buf.write_batch(2, test_batch(&schema, vec![3]))
            .await
            .unwrap();

        assert_eq!(rx0.recv().await.unwrap().num_rows(), 1);
        assert_eq!(rx1.recv().await.unwrap().num_rows(), 1);
        assert_eq!(rx2.recv().await.unwrap().num_rows(), 1);
    }

    #[tokio::test]
    async fn finish_closes_channels() {
        let schema = test_schema();
        let mut buf = OutputBuffer::single(32, schema.clone());
        let mut rx = buf.take_receiver(0).unwrap();

        buf.write_batch(0, test_batch(&schema, vec![1]))
            .await
            .unwrap();
        buf.finish();

        // Should get the batch, then None (EOF).
        let batch = rx.recv().await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn invalid_partition_returns_error() {
        let schema = test_schema();
        let buf = OutputBuffer::single(32, schema.clone());
        let result = buf.write_batch(5, test_batch(&schema, vec![1])).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn take_receiver_only_once() {
        let schema = test_schema();
        let mut buf = OutputBuffer::single(32, schema);
        assert!(buf.take_receiver(0).is_some());
        assert!(buf.take_receiver(0).is_none()); // second call returns None
    }

    // ----- BroadcastOutputBuffer -----

    #[tokio::test]
    async fn broadcast_single_consumer_reads_all() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone());
        let mut sub = buf.subscribe();

        buf.write_batch(test_batch(&schema, vec![1, 2]));
        buf.write_batch(test_batch(&schema, vec![3]));
        buf.finish();

        assert_eq!(sub.next().await.unwrap().num_rows(), 2);
        assert_eq!(sub.next().await.unwrap().num_rows(), 1);
        assert!(sub.next().await.is_none(), "EOF after finish + drain");
    }

    #[tokio::test]
    async fn broadcast_two_consumers_each_get_full_set() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone());
        buf.write_batch(test_batch(&schema, vec![10]));
        buf.write_batch(test_batch(&schema, vec![20, 30]));
        buf.finish();

        let mut a = buf.subscribe();
        let mut b = buf.subscribe();

        assert_eq!(a.next().await.unwrap().num_rows(), 1);
        assert_eq!(a.next().await.unwrap().num_rows(), 2);
        assert!(a.next().await.is_none());

        assert_eq!(b.next().await.unwrap().num_rows(), 1);
        assert_eq!(b.next().await.unwrap().num_rows(), 2);
        assert!(b.next().await.is_none());
    }

    #[tokio::test]
    async fn broadcast_subscribe_from_row_skips_and_slices() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone());
        buf.write_batch(test_batch(&schema, vec![0, 1, 2]));
        buf.write_batch(test_batch(&schema, vec![]));
        buf.write_batch(test_batch(&schema, vec![3, 4, 5]));
        buf.write_batch(test_batch(&schema, vec![6]));
        buf.finish();
        for (skip, expected) in [
            (0, vec![0, 1, 2, 3, 4, 5, 6]),
            (3, vec![3, 4, 5, 6]),
            (4, vec![4, 5, 6]),
            (7, vec![]),
            (9, vec![]),
        ] {
            let mut stream = buf.subscribe_from_row(skip);
            let mut values = Vec::new();
            while let Some(b) = stream.next().await {
                let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                values.extend(col.values().iter().copied());
            }
            assert_eq!(values, expected, "skip={skip}");
            assert_eq!(stream.rows_short(), skip.saturating_sub(7), "skip={skip}");
        }
    }

    #[tokio::test]
    async fn broadcast_late_subscriber_replays_history() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone());
        buf.write_batch(test_batch(&schema, vec![1]));
        buf.write_batch(test_batch(&schema, vec![2, 3]));

        let mut late = buf.subscribe();
        buf.finish();
        assert_eq!(late.next().await.unwrap().num_rows(), 1);
        assert_eq!(late.next().await.unwrap().num_rows(), 2);
        assert!(late.next().await.is_none());
    }

    #[tokio::test]
    async fn broadcast_consumer_wakes_on_new_batch() {
        let schema = test_schema();
        let buf = Arc::new(BroadcastOutputBuffer::new(schema.clone()));
        let mut sub = buf.subscribe();

        // Spawn a task that writes after a short delay.
        let buf2 = buf.clone();
        let schema2 = schema.clone();
        let producer = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            buf2.write_batch(test_batch(&schema2, vec![42]));
            buf2.finish();
        });

        // Consumer blocks until producer writes.
        let batch = sub
            .next()
            .await
            .expect("should receive after producer wakes us");
        assert_eq!(batch.num_rows(), 1);
        assert!(sub.next().await.is_none());
        producer.await.unwrap();
    }

    #[tokio::test]
    async fn broadcast_empty_finish_eofs_immediately() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema);
        let mut sub = buf.subscribe();
        buf.finish();
        assert!(sub.next().await.is_none());
    }

    #[test]
    fn broadcast_schema_round_trip() {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone());
        assert!(Arc::ptr_eq(&buf.schema(), &schema));
    }

    /// Read `stream` to its end; returns the rows read.
    async fn drain(mut stream: BroadcastStream) -> usize {
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.num_rows();
        }
        rows
    }

    /// A finished buffer of 3 rows read by `consumers` consumers.
    fn finished_broadcast(consumers: usize) -> BroadcastOutputBuffer {
        let schema = test_schema();
        let buf = BroadcastOutputBuffer::new(schema.clone()).with_expected_consumers(consumers);
        buf.write_batch(test_batch(&schema, vec![1, 2]));
        buf.write_batch(test_batch(&schema, vec![3]));
        buf.finish();
        buf
    }

    const GRACE: std::time::Duration = std::time::Duration::from_secs(60);

    /// #181: a broadcast buffer is consumed once every expected consumer
    /// has read it to the end, no stream is open, and the grace has passed.
    #[tokio::test(start_paused = true)]
    async fn broadcast_fully_consumed_needs_every_consumer_to_finish() {
        let buf = finished_broadcast(2);
        assert_eq!(drain(buf.subscribe_consumer(0, 0)).await, 3);
        tokio::time::advance(GRACE).await;
        assert!(!buf.fully_consumed(GRACE), "consumer 1 has not read it");

        // Consumer 0 reading again does not stand in for consumer 1.
        assert_eq!(drain(buf.subscribe_consumer(0, 0)).await, 3);
        tokio::time::advance(GRACE).await;
        assert!(!buf.fully_consumed(GRACE));

        // Consumer 1 part-way: not done, and its stream is open.
        let mut reading = buf.subscribe_consumer(1, 0);
        assert_eq!(reading.next().await.unwrap().num_rows(), 2);
        tokio::time::advance(GRACE).await;
        assert!(!buf.fully_consumed(GRACE), "consumer 1 still reading");

        // At its end but still open: a stream being sent is not done.
        assert_eq!(reading.next().await.unwrap().num_rows(), 1);
        assert!(reading.next().await.is_none());
        tokio::time::advance(GRACE).await;
        assert!(!buf.fully_consumed(GRACE), "a stream is still open");

        drop(reading);
        assert!(!buf.fully_consumed(GRACE), "within the grace");
        tokio::time::advance(GRACE).await;
        assert!(buf.fully_consumed(GRACE));
    }

    /// #181 / #139: within the grace a consumer whose connection broke
    /// after the last frame left can resume, and its read restarts the
    /// grace. A resume past the end does not count as done.
    #[tokio::test(start_paused = true)]
    async fn broadcast_resume_within_the_grace_still_reads_and_restarts_it() {
        let buf = finished_broadcast(1);
        assert_eq!(drain(buf.subscribe_consumer(0, 0)).await, 3);
        tokio::time::advance(GRACE / 2).await;
        assert_eq!(drain(buf.subscribe_consumer(0, 2)).await, 1, "resumed");
        tokio::time::advance(GRACE / 2).await;
        assert!(!buf.fully_consumed(GRACE), "the resume restarted the grace");
        tokio::time::advance(GRACE / 2).await;
        assert!(buf.fully_consumed(GRACE));

        let short = finished_broadcast(1);
        let mut past_end = short.subscribe_consumer(0, 5);
        assert!(past_end.next().await.is_none());
        assert_eq!(past_end.rows_short(), 2);
        drop(past_end);
        tokio::time::advance(GRACE).await;
        assert!(!short.fully_consumed(GRACE), "a short resume is not done");
    }

    /// #181: a producer still running (a consumer under a satisfied
    /// `LIMIT` stopped early), a failed producer, or an unknown consumer
    /// count never makes a buffer consumed: those wait for `release_query`.
    #[tokio::test(start_paused = true)]
    async fn broadcast_never_consumed_while_running_failed_or_unknown() {
        let schema = test_schema();
        let running = BroadcastOutputBuffer::new(schema.clone()).with_expected_consumers(1);
        running.write_batch(test_batch(&schema, vec![1]));
        let mut early = running.subscribe_consumer(0, 0);
        assert_eq!(early.next().await.unwrap().num_rows(), 1);
        drop(early);
        tokio::time::advance(GRACE).await;
        assert!(!running.fully_consumed(GRACE), "producer still running");

        let failed = BroadcastOutputBuffer::new(schema.clone()).with_expected_consumers(1);
        failed.write_batch(test_batch(&schema, vec![1]));
        *failed.failure_handle().lock().unwrap() = Some("boom".into());
        failed.finish();
        assert_eq!(drain(failed.subscribe_consumer(0, 0)).await, 1);
        tokio::time::advance(GRACE).await;
        assert!(!failed.fully_consumed(GRACE), "producer failed");

        for unknown in [
            finished_broadcast(0),
            BroadcastOutputBuffer::new(schema.clone()),
        ] {
            unknown.finish();
            drain(unknown.subscribe_consumer(0, 0)).await;
            tokio::time::advance(GRACE).await;
            assert!(!unknown.fully_consumed(GRACE), "consumer count unknown");
        }

        // A stream without a consumer id (`subscribe`) never marks one done.
        let anonymous = finished_broadcast(1);
        assert_eq!(drain(anonymous.subscribe()).await, 3);
        tokio::time::advance(GRACE).await;
        assert!(!anonymous.fully_consumed(GRACE));
    }
}
