//! Physical execution operators.
//!
//! Each operator implements [`ExecutionPlan`] and produces a
//! [`SendableRecordBatchStream`] from its children. Operators are assembled
//! into a tree by the physical planner in [`super::planner`].

use std::any::Any;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
#[cfg(not(test))]
use std::sync::OnceLock;
use std::task::{Context, Poll};
use std::time::Instant;

use arneb_common::error::ExecutionError;
use arneb_common::memory_profile::LiveBytesGuard;
use arneb_common::stream::{stream_from_batches, RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, ScalarValue};
use arneb_planner::{LogicalPlan, PlanExpr, SortExpr};
use arneb_sql_parser::ast;
use arrow::array::AsArray as _;
use arrow::array::{
    self, Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use arrow::compute;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, UInt32Type};
use async_trait::async_trait;
use futures::stream::Stream;
use futures::StreamExt;

use crate::agg_output::{
    AggregateOutputStream, GroupedOutput, OutputShape, OutputSource, ProfileInfo, ReadyOutput,
    OUTPUT_BATCH_ROWS,
};
use crate::agg_resident_spill::{Finish, ResidentGroups};
use crate::aggregate::{self, Accumulator, GroupedAccumulator};
use crate::datasource::DataSource;
use crate::dynamic_filter_collector::{domain_to_filter_expr, DynamicFilterCollector};
use crate::expression;
use crate::fast_hash::FastHashMap;
use crate::group_by_hash::{
    agg_presize_adaptive_enabled, group_partition_assignments, GroupByHash,
};
use crate::group_key::GroupKey;
use crate::scan_context::{DynamicFilterDomain, ScanContext};
use crate::sort_comparator::{evaluate_sort_key, sort_options};
use crate::spill::PartitionedSpillWriter;
use crate::task_guard::AbortOnDrop;

/// A physical execution operator that produces a stream of record batches.
#[async_trait]
pub trait ExecutionPlan: Any + Send + Sync + Debug {
    /// The output schema of this operator.
    fn schema(&self) -> Vec<ColumnInfo>;

    /// How many columns [`Self::schema`] has.
    fn width(&self) -> usize {
        self.schema().len()
    }

    /// Executes the operator and returns a stream of result batches.
    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError>;

    /// A short display name for EXPLAIN output.
    fn display_name(&self) -> &str;

    /// Describes how this operator's output is partitioned across `n`
    /// independent streams. Phase 3.1 defaults to a single sequential
    /// partition — matching the pre-3.1 execution model. Operators that
    /// want intra-query parallelism override this in later phases.
    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        crate::partitioning::Partitioning::UnknownPartitioning(1)
    }

    /// Per-child partitioning requirement, one entry per child input.
    /// The physical planner inserts `RepartitionExec` /
    /// `CoalescePartitionsExec` whenever a child's
    /// [`output_partitioning`](Self::output_partitioning) does not
    /// [`satisfy`](crate::partitioning::Partitioning::satisfies) the
    /// declared requirement. Defaults to an empty vector — Phase 3.1
    /// is structural only, so no operator yet asserts a requirement.
    fn required_input_partitioning(&self) -> Vec<crate::partitioning::Partitioning> {
        Vec::new()
    }

    /// Inject a runtime-derived filter into this operator's deepest
    /// `ScanExec`(s). Used by `HashJoinExec` after its build phase
    /// completes to push a min/max (or future: sorted-range-set)
    /// filter derived from the build keys down into the probe-side
    /// scan — Trino-style dynamic filters.
    ///
    /// `target_index` is the column the filter applies to, expressed as an
    /// index in THIS operator's OUTPUT schema (provenance routing, not by
    /// name). Composite operators (Filter, Projection, Limit, HashJoin, …)
    /// override to remap `target_index` into the owning child and recurse;
    /// `ScanExec` overrides to apply the filter at that local index.
    ///
    /// Default impl: no-op (drop). Best-effort: if the index cannot be traced
    /// to a scan (e.g. through a computed projection or an unhandled operator)
    /// the filter is silently dropped — correctness is unaffected, only a
    /// pruning opportunity is missed.
    ///
    /// Must only be called BEFORE the first `execute()`. Calling it
    /// after a partition has been opened may or may not affect that
    /// partition's behavior depending on the data source's filter
    /// application timing.
    fn inject_dynamic_filter(&self, _filter: PlanExpr, _target_index: usize) {}

    /// Whether this subtree is "leaf-scan-shaped" — a single scan with
    /// optional filtering/projection/repartition wrapping, no joins or
    /// aggregates. Used by `HashJoinExec` to decide whether it's safe
    /// to overlap its build phase with collecting the left input
    /// (parallel-build, Step PB-v2): when both sides are leaf scans,
    /// the overlap saves one full scan's worth of wall-time without
    /// the task-count blow-up that universal PB caused. Joins,
    /// aggregates, and other compound operators return `false` so we
    /// don't multiply concurrent tasks at every join level.
    fn is_leaf_scan_subtree(&self) -> bool {
        false
    }

    /// Whether `execute(partition)` may be called again for a partition it
    /// has already produced, and returns the same rows. A scan re-reads its
    /// source. An exchange read cannot be repeated (a remote partition is
    /// served once), so the default is `false`; an operator that falls back
    /// to a second pass over its input must check this first.
    ///
    /// An operator that builds its state afresh on every `execute` answers
    /// with its inputs' answer. Operators that keep state across calls stay
    /// `false`: `RepartitionExec` hands each output channel out once, and
    /// `AssignUniqueIdExec` keeps counting, so a second run returns other ids.
    fn can_reexecute(&self) -> bool {
        false
    }

    /// Peak bytes the operator has reserved for its build/hash/group
    /// state during execution. Trino-aligned with `LocalMemoryContext.
    /// setBytes()` — see `HashBuilderOperator.java:329` for the build
    /// hash-table accounting, `JoinHash.getInMemorySizeInBytes` for
    /// what it counts.
    ///
    /// Returns 0 for operators that haven't executed yet or that don't
    /// retain significant memory (the default for streaming operators).
    /// Operators that hold a large per-execute structure (right-side
    /// hash table, group-by state, sort buffer) override this to
    /// expose their peak.
    ///
    /// Used by `EXPLAIN ANALYZE` (future) and by the bench harness to
    /// compare arneb-vs-Trino memory profiles when chasing OOMs.
    fn peak_bytes_reserved(&self) -> usize {
        0
    }
}

#[cfg(test)]
impl dyn ExecutionPlan {
    pub(crate) fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Retained bytes of a [`RecordBatch`] — Trino-equivalent to
/// `Page.getRetainedSizeInBytes()`: every allocation the batch keeps alive,
/// counted once even when columns share it (see
/// [`arneb_common::memory_pool::batch_memory_size`]).
pub(crate) fn record_batch_bytes(batch: &RecordBatch) -> usize {
    arneb_common::memory_pool::batch_memory_size(batch)
}

/// Pass-through stream that times the entire produce-to-drain lifetime
/// of an operator and emits a single `target: "arneb::profile"` log on
/// completion. Used by Step 1 of the Q09 profile session to map
/// per-operator wall-time, row count, and retained-bytes.
///
/// Enable with the server binary's `--profile` flag (or set
/// `RUST_LOG=arneb::profile=info` manually).
pub(crate) struct ProfileStream {
    inner: SendableRecordBatchStream,
    schema: arrow::datatypes::SchemaRef,
    op: &'static str,
    partition: usize,
    start: Instant,
    first_batch_ms: Option<u64>,
    total_rows: u64,
    total_bytes: u64,
    batches: u64,
    completed: bool,
}

impl ProfileStream {
    fn new(op: &'static str, partition: usize, inner: SendableRecordBatchStream) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            op,
            partition,
            start: Instant::now(),
            first_batch_ms: None,
            total_rows: 0,
            total_bytes: 0,
            batches: 0,
            completed: false,
        }
    }
}

impl Stream for ProfileStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if self.first_batch_ms.is_none() {
                    self.first_batch_ms = Some(self.start.elapsed().as_millis() as u64);
                }
                self.total_rows = self.total_rows.saturating_add(batch.num_rows() as u64);
                self.total_bytes = self
                    .total_bytes
                    .saturating_add(record_batch_bytes(&batch) as u64);
                self.batches = self.batches.saturating_add(1);
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => {
                if !self.completed {
                    self.completed = true;
                    let elapsed_ms = self.start.elapsed().as_millis() as u64;
                    tracing::info!(
                        target: "arneb::profile",
                        op = self.op,
                        partition = self.partition,
                        elapsed_ms,
                        first_batch_ms = self.first_batch_ms.unwrap_or(elapsed_ms),
                        rows = self.total_rows,
                        bytes = self.total_bytes,
                        batches = self.batches,
                        "operator finished"
                    );
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for ProfileStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

/// Wrap `inner` with a [`ProfileStream`] that emits one `arneb::profile`
/// log when the stream terminates (clean end or after the consumer drops
/// it). Cheap: just a pin + atomic-free counters on the producer thread.
pub(crate) fn profile_stream(
    op: &'static str,
    partition: usize,
    inner: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    Box::pin(ProfileStream::new(op, partition, inner))
}

struct LiveBatchStream {
    inner: SendableRecordBatchStream,
    schema: arrow::datatypes::SchemaRef,
    label: &'static str,
    current: Option<LiveBytesGuard>,
}

impl LiveBatchStream {
    fn new(label: &'static str, inner: SendableRecordBatchStream) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            label,
            current: None,
        }
    }
}

impl Stream for LiveBatchStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.current.take();
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                let bytes = record_batch_bytes(&batch) as u64;
                self.current = Some(LiveBytesGuard::new(self.label, bytes));
                Poll::Ready(Some(Ok(batch)))
            }
            other => other,
        }
    }
}

impl RecordBatchStream for LiveBatchStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

fn live_batch_stream(
    label: &'static str,
    inner: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    Box::pin(LiveBatchStream::new(label, inner))
}

/// Default coalescing target — typical Arrow batch size. Small batches
/// (e.g. the ~850-row fragments that survive a join→filter→exchange
/// pipeline) carry fixed per-batch overhead (serialization, array
/// allocation, operator dispatch); coalescing them up to this many rows
/// before handing off to the next operator amortizes that overhead.
/// N2-Q18 (2026-05-29): Q18 SF10's 30M-row ExchangeExec→ProjectionExec
/// path ran 35257 batches @ ~850 rows; ProjectionExec spent 7.2 s mostly
/// on per-batch overhead. Coalescing to 8192 cuts the batch count ~10×.
// Only ExchangeExec uses the coalescing stream (and its tests).
#[cfg_attr(not(feature = "distributed"), allow(dead_code))]
pub(crate) const COALESCE_TARGET_ROWS: usize = 8192;

/// Buffers consecutive small `RecordBatch`es from `inner` and emits them
/// concatenated once at least `target_rows` rows have accumulated (or at
/// end-of-stream). Preserves row order and content — purely a batching
/// transform, so it never changes query results. Empty batches are
/// dropped. On `Pending` it yields `Pending` (keeping the buffer) rather
/// than emitting a partial batch — safe for pull-based upstreams like
/// `ExchangeExec`'s Flight stream where batches arrive back-to-back.
///
/// **Memory accounting (#247).** The batches it holds are reserved on
/// `reservation`: each decoded input batch while it waits in the buffer,
/// the concatenated output while `concat_batches` builds it, and the
/// emitted batch until the consumer polls again (by then a streaming
/// consumer has processed it; a buffering consumer has reserved it
/// itself). The reservation grows infallibly
/// ([`crate::memory_pool::MemoryReservation::grow`]):
/// at most `target_rows` rows plus one output batch are held, the rows
/// were already sent, and failing here would fail the query instead of
/// letting the spillable operators that read the pool spill first.
// Only ExchangeExec uses the coalescing stream (and its tests).
#[cfg_attr(not(feature = "distributed"), allow(dead_code))]
pub(crate) struct CoalescingStream {
    inner: SendableRecordBatchStream,
    schema: arrow::datatypes::SchemaRef,
    target_rows: usize,
    buffer: Vec<RecordBatch>,
    buffered_rows: usize,
    /// Reserved bytes of the batches in `buffer`.
    buffered_bytes: usize,
    /// Reserved bytes of the batch last emitted, released on the next poll.
    emitted_bytes: usize,
    reservation: crate::memory_pool::MemoryReservation,
    /// High-water mark of `reservation`, shared with the plan node.
    peak: Arc<std::sync::atomic::AtomicUsize>,
    done: bool,
}

// Only ExchangeExec uses the coalescing stream (and its tests).
#[cfg_attr(not(feature = "distributed"), allow(dead_code))]
impl CoalescingStream {
    /// An untracked coalescing stream (reserves on an unbounded pool).
    #[cfg(test)]
    fn new(inner: SendableRecordBatchStream, target_rows: usize) -> Self {
        let reservation = crate::memory_pool::MemoryConsumer::new("CoalescingStream")
            .register(Arc::new(crate::memory_pool::UnboundedMemoryPool::new()));
        Self::with_reservation(inner, target_rows, reservation, Arc::default())
    }

    fn with_reservation(
        inner: SendableRecordBatchStream,
        target_rows: usize,
        reservation: crate::memory_pool::MemoryReservation,
        peak: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            target_rows,
            buffer: Vec::new(),
            buffered_rows: 0,
            buffered_bytes: 0,
            emitted_bytes: 0,
            reservation,
            peak,
            done: false,
        }
    }

    fn grow(&mut self, bytes: usize) {
        self.reservation.grow(bytes);
        self.peak.fetch_max(
            self.reservation.size(),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Concatenate and clear the buffer. Returns `None` when empty; for a
    /// single buffered batch, returns it directly (no concat cost). The
    /// returned batch's bytes stay reserved as `emitted_bytes`.
    fn flush(&mut self) -> Option<Result<RecordBatch, arneb_common::error::ArnebError>> {
        self.buffered_rows = 0;
        let buffered_bytes = std::mem::take(&mut self.buffered_bytes);
        if self.buffer.is_empty() {
            return None;
        }
        if self.buffer.len() == 1 {
            self.emitted_bytes = buffered_bytes;
            return Some(Ok(self.buffer.drain(..).next().unwrap()));
        }
        let res = compute::concat_batches(&self.schema, self.buffer.iter())
            .map_err(|e| arneb_common::error::ArnebError::from(ExecutionError::from(e)));
        if let Ok(out) = &res {
            // The output and its inputs are both alive until the buffer
            // clears below.
            let out_bytes = record_batch_bytes(out);
            self.grow(out_bytes);
            self.emitted_bytes = out_bytes;
        }
        self.buffer.clear();
        self.reservation.shrink(buffered_bytes);
        Some(res)
    }
}

impl Stream for CoalescingStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // The consumer is asking for the next batch: it is done with the
        // one emitted last.
        let emitted = std::mem::take(&mut self.emitted_bytes);
        self.reservation.shrink(emitted);
        loop {
            if self.done {
                return Poll::Ready(self.flush());
            }
            match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let bytes = record_batch_bytes(&batch);
                    self.grow(bytes);
                    self.buffered_bytes += bytes;
                    self.buffered_rows += batch.num_rows();
                    self.buffer.push(batch);
                    if self.buffered_rows >= self.target_rows {
                        if let Some(out) = self.flush() {
                            return Poll::Ready(Some(out));
                        }
                    }
                    // otherwise keep pulling to fill the buffer
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                Poll::Ready(None) => {
                    self.done = true;
                    return match self.flush() {
                        Some(out) => Poll::Ready(Some(out)),
                        None => Poll::Ready(None),
                    };
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl RecordBatchStream for CoalescingStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

/// Wrap `inner` so consecutive small batches are merged up to
/// `COALESCE_TARGET_ROWS` rows before being emitted, with the batches it
/// holds reserved on `reservation` and its high-water mark kept in `peak`.
/// See [`CoalescingStream`].
// Only ExchangeExec uses the coalescing stream (and its tests).
#[cfg_attr(not(feature = "distributed"), allow(dead_code))]
pub(crate) fn coalesce_stream(
    inner: SendableRecordBatchStream,
    reservation: crate::memory_pool::MemoryReservation,
    peak: Arc<std::sync::atomic::AtomicUsize>,
) -> SendableRecordBatchStream {
    Box::pin(CoalescingStream::with_reservation(
        inner,
        COALESCE_TARGET_ROWS,
        reservation,
        peak,
    ))
}

/// Pool-tracked counterpart to [`collect_stream`]: pulls batches one
/// at a time, calls [`MemoryReservation::try_grow`] for each batch's
/// retained bytes, and accumulates them into a `Vec`. Returns a
/// `ResourceExhausted` error (cleanly propagated) the moment the
/// configured [`MemoryPool`] refuses growth — instead of letting the
/// kernel OOM-kill the worker.
///
/// The reservation is dropped (and bytes returned to the pool) when
/// the returned `Vec<RecordBatch>` is itself dropped — keep it alive
/// for as long as the batches are in use downstream by binding the
/// `_reservation` to a wider scope.
///
/// Phase M.3 (2026-05-21): used by `SortExec`, `TopKExec`, and
/// `StreamingHashAggregateExec` — each of which must materialise the
/// full input before producing output, but should fail fast rather
/// than OOM the worker.
pub(crate) async fn collect_stream_pool_tracked(
    mut stream: SendableRecordBatchStream,
    pool: Arc<dyn crate::memory_pool::MemoryPool>,
    consumer_name: &'static str,
) -> Result<(Vec<RecordBatch>, crate::memory_pool::MemoryReservation), ExecutionError> {
    let consumer = crate::memory_pool::MemoryConsumer::new(consumer_name).with_can_spill(false);
    let mut reservation = consumer.register(pool);
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| {
            ExecutionError::upstream(format_args!("{consumer_name}: stream error"), e)
        })?;
        let bytes = record_batch_bytes(&batch);
        reservation.try_grow(bytes)?;
        batches.push(batch);
    }
    Ok((batches, reservation))
}

/// Outcome of [`collect_probe_within_budget`].
pub(crate) enum ProbeCollect {
    /// The whole probe fit within the pool budget — fully materialised with
    /// a live reservation. Safe for the fast parallel/in-memory probe.
    Fits {
        batches: Vec<RecordBatch>,
        reservation: crate::memory_pool::MemoryReservation,
    },
    /// The probe exceeded the budget mid-collect. Returns the already-pulled
    /// prefix (reservation released) plus the un-consumed remainder so the
    /// caller can switch to a bounded STREAMING probe without losing rows.
    Overflow {
        prefix: Vec<RecordBatch>,
        rest: SendableRecordBatchStream,
    },
}

/// Like [`collect_stream_pool_tracked`], but on the first `try_grow` refusal
/// it returns the collected prefix + the remaining stream (releasing the
/// reservation) instead of erroring. Lets a cache-fit hash join take the fast
/// in-memory/parallel probe when the probe fits the budget, and fall back to a
/// bounded streaming probe when it doesn't (e.g. q18's ~10 GB lineitem⋈orders
/// probe intermediate, which otherwise OOM-kills the worker — see the
/// 2026-06-08 heap-profile attribution).
///
/// `max_bytes` is an OPTIONAL dedicated cap on the collected prefix,
/// independent of the (typically large) pool budget. When `Some(m)`, a
/// probe whose collected size would exceed `m` overflows to the streaming
/// path even if the pool still has room. This bounds the no-spill probe
/// PEAK without shrinking the build's spill headroom — TPC-H Q08 otherwise
/// collected its whole ~3.4 GB lineitem-derived probe under a 5 GB pool
/// (heap-profile attribution 2026-06-09). `None` preserves the prior
/// pool-only behaviour.
pub(crate) async fn collect_probe_within_budget(
    mut stream: SendableRecordBatchStream,
    pool: Arc<dyn crate::memory_pool::MemoryPool>,
    consumer_name: &'static str,
    max_bytes: Option<usize>,
) -> Result<ProbeCollect, ExecutionError> {
    let consumer = crate::memory_pool::MemoryConsumer::new(consumer_name).with_can_spill(false);
    let mut reservation = consumer.register(pool);
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut collected: usize = 0;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| {
            ExecutionError::upstream(format_args!("{consumer_name}: stream error"), e)
        })?;
        let bytes = record_batch_bytes(&batch);
        // Overflow when EITHER the dedicated `max_bytes` cap would be
        // exceeded OR the pool refuses the growth. Either way: keep the
        // batch we just pulled, release the prefix's reservation (the
        // streaming probe consumes + drops the prefix incrementally), and
        // hand back prefix + remainder.
        let cap_exceeded = max_bytes.is_some_and(|m| collected.saturating_add(bytes) > m);
        if cap_exceeded || reservation.try_grow(bytes).is_err() {
            batches.push(batch);
            drop(reservation);
            return Ok(ProbeCollect::Overflow {
                prefix: batches,
                rest: stream,
            });
        }
        collected = collected.saturating_add(bytes);
        batches.push(batch);
    }
    Ok(ProbeCollect::Fits {
        batches,
        reservation,
    })
}

/// Build a [`SendableRecordBatchStream`] that yields `prefix` batches first,
/// then the batches from `rest`. Used to feed a streaming probe the
/// already-collected prefix in front of the un-consumed remainder (see
/// [`collect_probe_within_budget`]).
pub(crate) fn prepend_batches(
    schema: Arc<Schema>,
    prefix: Vec<RecordBatch>,
    mut rest: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let inner = async_stream::try_stream! {
        for batch in prefix {
            yield batch;
        }
        while let Some(batch_res) = futures::StreamExt::next(&mut rest).await {
            let batch = batch_res.map_err(|e| {
                ExecutionError::upstream("prepend_batches rest stream", e)
            })?;
            yield batch;
        }
    };
    Box::pin(LimitOutputStream {
        schema,
        inner: Box::pin(inner),
    })
}

// ===========================================================================
// EmptyExec and OneRowExec
// ===========================================================================

/// An empty stream with the eliminated input's schema.
#[derive(Debug)]
pub(crate) struct EmptyExec {
    pub(crate) schema: Vec<ColumnInfo>,
}

#[async_trait]
impl ExecutionPlan for EmptyExec {
    fn can_reexecute(&self) -> bool {
        true
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let schema = crate::datasource::column_info_to_arrow_schema(&self.schema);

        Ok(stream_from_batches(schema, vec![]))
    }

    fn display_name(&self) -> &str {
        "EmptyExec"
    }
}

/// Emits exactly one empty (zero-column) row. Backs the synthetic FROM
/// source planner builds for `SELECT <expr>, ...` queries without a
/// FROM clause — e.g. `SELECT 1`, `pg_isready`-style health probes.
/// The surrounding `ProjectionExec` evaluates literal expressions
/// against this single-row batch to produce the actual output.
#[derive(Debug)]
pub(crate) struct OneRowExec;

#[async_trait]
impl ExecutionPlan for OneRowExec {
    fn can_reexecute(&self) -> bool {
        true
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        Vec::new()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        // Arrow's RecordBatch::try_new rejects zero-column batches
        // because it can't infer row count. Use try_new_with_options
        // to set row_count explicitly.
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::empty());
        let options = arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1));
        let batch = RecordBatch::try_new_with_options(schema.clone(), vec![], &options)?;
        Ok(stream_from_batches(schema, vec![batch]))
    }

    fn display_name(&self) -> &str {
        "OneRowExec"
    }
}

// ===========================================================================
// ScanExec
// ===========================================================================

/// Reads all data from a [`DataSource`].
#[derive(Debug)]
pub(crate) struct ScanExec {
    pub(crate) source: Arc<dyn DataSource>,
    pub(crate) _table_name: String,
    pub(crate) scan_context: ScanContext,
    /// Runtime-injected filters from upstream HashJoinExec build phases
    /// (Trino-style dynamic filters). Accumulated via
    /// `ExecutionPlan::inject_dynamic_filter` AFTER the planner has
    /// constructed the tree but BEFORE the first `execute()` call.
    /// Merged with `scan_context.filters` at scan time so the
    /// connector sees a single combined filter list.
    ///
    /// Shared with the copies [`ScanExec::clone_for_stream`] makes, so a
    /// lazily opened partition does not copy key lists that can hold a
    /// million values.
    pub(crate) dynamic_filters: Arc<std::sync::Mutex<Vec<PlanExpr>>>,
    /// A1.4 (2026-05-27): cross-fragment dynamic filters this scan
    /// should await before reading. Each entry is one DF id that an
    /// upstream join's build phase populates on the coordinator
    /// (which then pushes the resolved Domain to this worker via the
    /// `notify_dynamic_filter` Flight action). Populated from
    /// `LogicalPlan::TableScan::dynamic_filters_consumed` at plan
    /// time. The wait is gated by `dynamic_filtering_enabled`; when
    /// off (default through A1.4–A1.5) the scan starts immediately
    /// and behaves exactly as pre-A1.
    pub(crate) dynamic_filters_consumed: Vec<arneb_planner::DynamicFilterConsumer>,
    /// A1.4: handle to the per-task DF storage. The scan calls
    /// `take_receiver(df_id)` for each consumed id and awaits with a
    /// timeout. `None` on coord / standalone / tests — scan skips the
    /// cross-fragment path regardless of the feature flag.
    pub(crate) dynamic_filter_collector: Option<DynamicFilterCollector>,
    /// A1.4: feature flag mirroring `ExecutionContext::dynamic_filtering_enabled`.
    /// `false` keeps the runtime identical to pre-A1.
    pub(crate) dynamic_filtering_enabled: bool,
    /// A1.4: per-DF wait timeout. Fallback on timeout is "no filter",
    /// so this is purely a performance cap.
    pub(crate) dynamic_filtering_wait_timeout: std::time::Duration,
    /// Multi-worker scan stride: this task is `scan_task_index` of
    /// `scan_task_count`. The task reads only the DataSource partitions
    /// `{index, index+count, index+2*count, …}` so M parallel scan tasks
    /// (one per worker) each read a disjoint 1/M of the table — no
    /// partition read twice or dropped. The default `(0, 1)` reads every
    /// partition (single-task scan, pre-multi-worker behavior).
    pub(crate) scan_task_index: usize,
    pub(crate) scan_task_count: usize,
}

/// A source that emits aggregate rows. Join filters on output columns do
/// not get injected into the underlying table scan.
#[derive(Debug)]
pub(crate) struct RemoteAggregateExec {
    pub(crate) scan: ScanExec,
    pub(crate) partial: bool,
}

#[async_trait]
impl ExecutionPlan for RemoteAggregateExec {
    fn can_reexecute(&self) -> bool {
        self.scan.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.scan.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        self.scan.execute(partition).await
    }

    fn display_name(&self) -> &str {
        if self.partial {
            "RemotePartialAggregateExec"
        } else {
            "RemoteAggregateExec"
        }
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        self.scan.output_partitioning()
    }
}

/// Number of DataSource partitions assigned to scan task `task_index` of
/// `task_count` under the round-robin stride `{index, index+count, …}`.
/// `(0, 1)` (the default) yields all `n`. Local partition `p` maps to the
/// global DataSource partition `task_index + p * task_count`. The strides
/// partition `0..n` into `task_count` disjoint covers (the sum over all
/// task indices equals `n`), so no partition is read twice or dropped.
fn strided_partition_count(n: usize, task_index: usize, task_count: usize) -> usize {
    if task_count <= 1 {
        return n;
    }
    if task_index >= n {
        return 0;
    }
    (n - task_index).div_ceil(task_count)
}

/// True when `local`, the in-process dynamic filters a join of this task
/// injected, already holds `df` as `column IN (…)` with the same key set.
///
/// A hash join publishes the Domain of the same build it injects from, so a
/// scan in the join's own task receives the same keys twice: once injected,
/// once from its collector. Sets are compared by column, size and an
/// order-independent fingerprint, because both sides list the keys in hash
/// set order. Skipping a filter only ever reads more rows, so a fingerprint
/// collision could cost pruning but never a wrong result.
fn local_filter_matches(local: &[PlanExpr], df: &DynamicFilterDomain) -> bool {
    let arneb_common::Domain::DistinctValues(values) = &df.domain else {
        return false;
    };
    if values.is_empty() {
        return false;
    }
    let Some(want) = key_set_fingerprint(values.iter()) else {
        return false;
    };
    local.iter().any(|filter| match filter {
        PlanExpr::InList {
            expr,
            list,
            negated: false,
            ..
        } => {
            matches!(expr.as_ref(), PlanExpr::Column { index, .. } if *index == df.column_index)
                && list.len() == values.len()
                && key_set_fingerprint(list.iter().map_while(|item| match item {
                    PlanExpr::Literal { value, .. } => Some(value),
                    _ => None,
                }))
                .is_some_and(|got| got == want)
        }
        _ => false,
    })
}

/// Order-independent fingerprint of an integer or date key set: the count
/// and the wrapping sum of a 64-bit mix of each key. `None` for any other
/// value type.
fn key_set_fingerprint<'a>(values: impl Iterator<Item = &'a ScalarValue>) -> Option<(usize, u64)> {
    let mut count = 0usize;
    let mut sum = 0u64;
    for value in values {
        let (tag, key) = match value {
            ScalarValue::Int32(v) => (1u64, *v as i64),
            ScalarValue::Int64(v) => (2, *v),
            ScalarValue::Date32(v) => (3, *v as i64),
            _ => return None,
        };
        // splitmix64 finaliser, so sums of different sets rarely collide.
        let mut z = (key as u64) ^ tag.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        sum = sum.wrapping_add(z ^ (z >> 31));
        count += 1;
    }
    Some((count, sum))
}

/// Cross-fragment dynamic filters a scan collected before it started.
#[derive(Debug, Default)]
pub(crate) struct CrossFragmentFilters {
    /// Domains that arrived in time; pushed down into the connector.
    pub(crate) resolved: Vec<DynamicFilterDomain>,
    /// Probe-side domains still pending when the wait ran out.
    pub(crate) late: Vec<LateFilter>,
}

/// A probe-side dynamic filter that arrived after the scan started.
#[derive(Debug)]
pub(crate) struct LateFilter {
    /// Source-schema column the filter applies to.
    pub(crate) source_index: usize,
    pub(crate) domain: Arc<LateDomain>,
}

/// A dynamic-filter domain that may resolve after the scan has started.
///
/// [`LateDomain::get`] never blocks: it polls the producer's channel and
/// returns `None` until the domain arrives (or forever, if the producer
/// goes away).
#[derive(Debug)]
pub(crate) struct LateDomain {
    df_id: arneb_common::DynamicFilterId,
    rx: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<arneb_common::Domain>>>,
    resolved: std::sync::OnceLock<Option<arneb_common::Domain>>,
}

impl LateDomain {
    pub(crate) fn new(
        df_id: arneb_common::DynamicFilterId,
        rx: tokio::sync::oneshot::Receiver<arneb_common::Domain>,
    ) -> Self {
        Self {
            df_id,
            rx: std::sync::Mutex::new(Some(rx)),
            resolved: std::sync::OnceLock::new(),
        }
    }

    /// The domain once it has arrived; `None` while pending, after the
    /// producer went away, or when it resolved to `Domain::All`.
    pub(crate) fn get(&self) -> Option<&arneb_common::Domain> {
        use tokio::sync::oneshot::error::TryRecvError;
        if let Some(resolved) = self.resolved.get() {
            return resolved.as_ref();
        }
        let mut guard = self.rx.lock().ok()?;
        let outcome = match guard.as_mut()?.try_recv() {
            Ok(arneb_common::Domain::All) | Err(TryRecvError::Closed) => None,
            Ok(domain) => Some(domain),
            Err(TryRecvError::Empty) => return None,
        };
        *guard = None;
        tracing::debug!(
            target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
            "scan late_resolved subscribed_df_id={} applied={}",
            self.df_id,
            outcome.is_some()
        );
        self.resolved.get_or_init(|| outcome).as_ref()
    }
}

/// Drops output rows whose key is outside a late dynamic filter, from the
/// first batch after the filter arrives. Earlier batches pass unfiltered.
struct LateFilterStream {
    inner: SendableRecordBatchStream,
    /// (output column position, filter).
    filters: Vec<(usize, Arc<LateDomain>)>,
}

impl LateFilterStream {
    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch, arneb_common::ArnebError> {
        let mut keep: Option<arrow::array::BooleanArray> = None;
        for (position, late) in &self.filters {
            let Some(domain) = late.get() else {
                continue;
            };
            let Some(mask) = domain_mask(domain, batch.column(*position)) else {
                continue;
            };
            keep = Some(match keep {
                None => mask,
                Some(prev) => arrow::compute::and(&prev, &mask).map_err(arrow_to_arneb)?,
            });
        }
        match keep {
            Some(mask) => {
                arrow::compute::filter_record_batch(&batch, &mask).map_err(arrow_to_arneb)
            }
            None => Ok(batch),
        }
    }
}

fn arrow_to_arneb(e: arrow::error::ArrowError) -> arneb_common::ArnebError {
    arneb_common::ArnebError::Execution(ExecutionError::from(e))
}

impl futures::Stream for LateFilterStream {
    type Item = Result<RecordBatch, arneb_common::ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.inner.as_mut().poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(batch))) => {
                std::task::Poll::Ready(Some(self.apply(batch)))
            }
            other => other,
        }
    }
}

impl arneb_common::stream::RecordBatchStream for LateFilterStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.inner.schema()
    }
}

/// Rows of `column` that may match `domain` (NULL never matches), or `None`
/// for a key type the filter cannot check — the caller then keeps every row.
fn domain_mask(
    domain: &arneb_common::Domain,
    column: &ArrayRef,
) -> Option<arrow::array::BooleanArray> {
    use arrow::array::AsArray;
    use arrow::datatypes::DataType as A;
    if let arneb_common::Domain::Bloom(bloom) = domain {
        let mask = match column.data_type() {
            A::Int32 => column
                .as_primitive::<arrow::datatypes::Int32Type>()
                .iter()
                .map(|v| Some(v.is_some_and(|x| bloom.contains_int32(x))))
                .collect(),
            A::Int64 => column
                .as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .map(|v| Some(v.is_some_and(|x| bloom.contains_int64(x))))
                .collect(),
            A::Date32 => column
                .as_primitive::<arrow::datatypes::Date32Type>()
                .iter()
                .map(|v| Some(v.is_some_and(|x| bloom.contains_date32(x))))
                .collect(),
            _ => return None,
        };
        return Some(mask);
    }
    (0..column.len())
        .map(|i| {
            if column.is_null(i) {
                return Some(Some(false));
            }
            let value = crate::aggregate::scalar_from_array(column, i).ok()?;
            Some(Some(domain.contains(&value)))
        })
        .collect::<Option<arrow::array::BooleanArray>>()
}

impl ScanExec {
    fn clone_for_stream(&self) -> Self {
        Self {
            source: self.source.clone(),
            _table_name: self._table_name.clone(),
            scan_context: self.scan_context.clone(),
            dynamic_filters: Arc::clone(&self.dynamic_filters),
            dynamic_filters_consumed: self.dynamic_filters_consumed.clone(),
            dynamic_filter_collector: self.dynamic_filter_collector.clone(),
            dynamic_filtering_enabled: self.dynamic_filtering_enabled,
            dynamic_filtering_wait_timeout: self.dynamic_filtering_wait_timeout,
            scan_task_index: self.scan_task_index,
            scan_task_count: self.scan_task_count,
        }
    }

    /// Gather cross-fragment DF domains for pushdown into `scan_context`.
    /// All awaited filters share one deadline based on the configured timeout.
    ///
    /// Returns nothing when:
    /// - the feature flag is off and no probe-side DFs are declared,
    /// - no consumed DFs are declared on this scan,
    /// - or the collector is absent (coord / tests).
    ///
    /// On `recv` error or timeout for an individual DF, that DF is
    /// skipped — the scan proceeds with the static filters plus any
    /// other DFs that did arrive. This matches the soundness contract
    /// spelled out in design.md D4. A probe-side DF that times out is
    /// kept as a [`LateFilter`] instead: the scan starts unfiltered and
    /// drops non-matching rows from its output once the DF arrives.
    pub(crate) async fn collect_cross_fragment_filters(&self) -> CrossFragmentFilters {
        let mut out = CrossFragmentFilters::default();
        // Probe-side (reverse-direction) filters are awaited even with the
        // general runtime flag off: their semi/anti join producers always
        // publish, so the wait cannot strand on a producer that never runs.
        let awaited: Vec<_> = self
            .dynamic_filters_consumed
            .iter()
            .filter(|c| self.dynamic_filtering_enabled || c.probe_side)
            .collect();
        if awaited.is_empty() {
            return out;
        }
        let Some(collector) = &self.dynamic_filter_collector else {
            return out;
        };
        let timeout = self.dynamic_filtering_wait_timeout;
        let deadline = tokio::time::Instant::now() + timeout;
        for consumer in awaited {
            tracing::debug!(
                target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                "scan subscribe df_id={} column_index={} column_name={}",
                consumer.id, consumer.column_index, consumer.column_name
            );
            let Some(column_name) = self.consumer_source_column(consumer) else {
                continue;
            };
            if !consumer.probe_side
                && collector.is_local(consumer.id).await
                && self.has_local_in_list(consumer.column_index)
            {
                // A join build in this task produced the filter and also
                // injected its keys into this scan as `column IN (…)`, so the
                // Domain adds nothing. Skipping it here also skips copying a
                // key set that can hold a million values for every partition.
                tracing::debug!(
                    target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                    "scan skip_local subscribed_df_id={} column_index={}",
                    consumer.id,
                    consumer.column_index
                );
                continue;
            }
            let mut recv = collector.take_receiver(consumer.id).await;
            match tokio::time::timeout_at(deadline, &mut recv).await {
                Ok(Ok(domain)) => {
                    tracing::debug!(
                        target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                        "scan resolved subscribed_df_id={} domain={}",
                        consumer.id,
                        domain.summary()
                    );
                    if consumer.probe_side {
                        out.late.push(LateFilter {
                            source_index: consumer.column_index,
                            domain: Arc::new(LateDomain {
                                df_id: consumer.id,
                                rx: std::sync::Mutex::new(None),
                                resolved: std::sync::OnceLock::from(Some(domain.clone())),
                            }),
                        });
                    }
                    out.resolved.push(DynamicFilterDomain {
                        column_index: consumer.column_index,
                        column_name,
                        domain,
                    });
                }
                Ok(Err(_)) => {
                    // Sender dropped before resolution because the
                    // query/worker-side collector went away. Fall
                    // through to static-filter-only behaviour.
                    tracing::debug!(
                        target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                        df_id = %consumer.id,
                        "scan recv_closed: dynamic filter sender dropped before resolution"
                    );
                }
                Err(_) => {
                    tracing::debug!(
                        target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                        "scan timeout subscribed_df_id={} timeout_ms={} deferred={}",
                        consumer.id,
                        timeout.as_millis(),
                        consumer.probe_side
                    );
                    // Timeout. Treat as "no filter" — the scan reads
                    // every row that passes static filters, which is
                    // a correct (just slower) result.
                    tracing::debug!(
                        df_id = %consumer.id,
                        timeout_ms = timeout.as_millis() as u64,
                        "dynamic filter wait timed out"
                    );
                    if consumer.probe_side {
                        out.late.push(LateFilter {
                            source_index: consumer.column_index,
                            domain: Arc::new(LateDomain::new(consumer.id, recv)),
                        });
                    }
                }
            }
        }
        out
    }

    /// True when a join of this task injected a `column IN (…)` filter on
    /// source column `column_index` into this scan.
    fn has_local_in_list(&self, column_index: usize) -> bool {
        self.dynamic_filters.lock().is_ok_and(|filters| {
            filters.iter().any(|filter| {
                matches!(
                    filter,
                    PlanExpr::InList { expr, negated: false, .. }
                        if matches!(expr.as_ref(), PlanExpr::Column { index, .. } if *index == column_index)
                )
            })
        })
    }

    /// Source-schema name of the column `consumer` filters on.
    ///
    /// The planner tags consumers in `TableScan` column space (it remaps
    /// the key through any `Projection` above the scan), which is the
    /// source schema — not this scan's pushed-down projection. Logs and
    /// returns `None` for an index outside the source schema, so a bad
    /// mapping is visible instead of silently dropping the filter.
    fn consumer_source_column(
        &self,
        consumer: &arneb_planner::DynamicFilterConsumer,
    ) -> Option<String> {
        let schema = self.source.schema();
        match schema.get(consumer.column_index) {
            Some(column) => Some(column.name.clone()),
            None => {
                tracing::warn!(
                    df_id = %consumer.id,
                    column_index = consumer.column_index,
                    column_name = %consumer.column_name,
                    source_columns = schema.len(),
                    "dynamic filter consumer column is outside the scan's source schema; filter dropped"
                );
                None
            }
        }
    }
}

impl ScanExec {
    async fn open_partition(
        &self,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        // A scan task past the end of a source with fewer partitions than
        // scan tasks (e.g. a 1-partition table on 2 workers) owns nothing:
        // `strided_partition_count` reports 0 partitions, but the task still
        // drives partition 0. Answer with an empty stream rather than asking
        // the source for a partition it does not have.
        if self.scan_task_count > 1
            && self.scan_task_index + partition * self.scan_task_count
                >= self.source.partition_count()
        {
            let columns = self.source.schema();
            let out: Vec<ColumnInfo> = match &self.scan_context.projection {
                Some(proj) => proj
                    .iter()
                    .filter_map(|&i| columns.get(i).cloned())
                    .collect(),
                None => columns,
            };
            return Ok(stream_from_batches(
                crate::datasource::column_info_to_arrow_schema(&out),
                vec![],
            ));
        }
        // A1.4: gather cross-fragment Domains first (potentially
        // awaiting on `oneshot::Receiver<Domain>`s with timeout).
        // No-op when the feature flag is off or no annotations exist,
        // so the pre-A1 fast path stays a single mutex lock + clone.
        let CrossFragmentFilters {
            resolved: cross_fragment,
            late,
        } = self.collect_cross_fragment_filters().await;

        let ctx = {
            // Copy the injected filters and let go of the lock (shared by
            // every partition of the scan) before comparing key sets.
            let dynamic = self.dynamic_filters.lock().unwrap().clone();
            if dynamic.is_empty() && cross_fragment.is_empty() {
                self.scan_context.clone()
            } else {
                let mut merged = self.scan_context.clone();
                let start = merged.filters.len();
                merged.dynamic_filters_start = Some(start);
                merged.filters.extend(dynamic);
                for df in cross_fragment {
                    if local_filter_matches(&merged.filters[start..], &df) {
                        // The task's own join build injected this exact
                        // key set already; a second copy only doubles the
                        // per-row lookups.
                        tracing::debug!(
                            target: arneb_common::DYNAMIC_FILTER_LOG_TARGET,
                            "scan skip_duplicate column_index={} domain={}",
                            df.column_index,
                            df.domain.summary()
                        );
                        continue;
                    }
                    if let Some(expr) =
                        domain_to_filter_expr(&df.domain, df.column_index, &df.column_name)
                    {
                        merged.filters.push(expr);
                    }
                    merged.dynamic_filter_domains.push(df);
                }
                merged
            }
        };
        // Multi-worker scan stride: this task owns DataSource partitions
        // {index, index+count, …}; local output partition `p` maps to the
        // global partition `index + p*count`. Default (0, 1) → identity.
        let global_partition = self.scan_task_index + partition * self.scan_task_count;
        let mut stream = self.source.scan(&ctx, global_partition).await?;
        // Late filters apply to the scan's output columns: map each source
        // index through the pushed-down projection. One whose column is not
        // projected cannot be applied here and is dropped (it only prunes).
        let late: Vec<(usize, Arc<LateDomain>)> = late
            .into_iter()
            .filter_map(|f| {
                let position = match &self.scan_context.projection {
                    Some(proj) => proj.iter().position(|&s| s == f.source_index)?,
                    None => f.source_index,
                };
                Some((position, f.domain))
            })
            .collect();
        if !late.is_empty() {
            stream = Box::pin(LateFilterStream {
                inner: stream,
                filters: late,
            });
        }
        Ok(profile_stream(
            "ScanExec",
            partition,
            live_batch_stream("ScanExec.live", stream),
        ))
    }
}

#[async_trait]
impl ExecutionPlan for ScanExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.source.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        if self.dynamic_filter_collector.is_some()
            && self
                .dynamic_filters_consumed
                .iter()
                .any(|c| self.dynamic_filtering_enabled || c.probe_side)
        {
            let scan = self.clone_for_stream();
            let columns = self.source.schema();
            let output: Vec<_> = match &self.scan_context.projection {
                Some(proj) => proj
                    .iter()
                    .filter_map(|&i| columns.get(i).cloned())
                    .collect(),
                None => columns,
            };
            let schema = crate::datasource::column_info_to_arrow_schema(&output);
            let inner = async_stream::try_stream! {
                let mut stream = scan.open_partition(partition).await?;
                while let Some(batch) = stream.next().await {
                    yield batch.map_err(|e| ExecutionError::upstream("scan source stream", e))?;
                }
            };
            return Ok(Box::pin(LimitOutputStream {
                schema,
                inner: Box::pin(inner),
            }));
        }
        self.open_partition(partition).await
    }

    fn display_name(&self) -> &str {
        self.source.scan_name()
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        true
    }

    fn can_reexecute(&self) -> bool {
        true
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        // One output partition per source partition this task owns. With the
        // multi-worker stride (scan_task_count > 1) the task owns only its
        // strided 1/M of the source partitions; default (0, 1) owns all.
        // Downstream operators that need a single stream pull through
        // `CoalescePartitionsExec`, inserted by the physical planner.
        crate::partitioning::Partitioning::UnknownPartitioning(strided_partition_count(
            self.source.partition_count(),
            self.scan_task_index,
            self.scan_task_count,
        ))
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        // `target_index` is in this scan's OUTPUT (post-projection) space —
        // the schema the parent operators saw and the provenance descent
        // routed against. Map it back to the SOURCE-schema index via the
        // pushdown projection (identity when none), because the filter is
        // evaluated against the full source schema. Drop on out-of-bounds.
        let src_index = match &self.scan_context.projection {
            Some(proj) => match proj.get(target_index) {
                Some(&s) => s,
                None => return,
            },
            None => target_index,
        };
        let our_schema = self.source.schema();
        if src_index >= our_schema.len() {
            return;
        }
        let Some(rewritten) = rewrite_filter_at_index(&filter, src_index, &our_schema) else {
            return;
        };
        if let Ok(mut filters) = self.dynamic_filters.lock() {
            filters.push(rewritten);
        }
    }
}

/// Set the dynamic-filter column's index to `target_index` — the local scan
/// column the provenance descent resolved it to (NOT a name lookup). The list
/// elements are literals, so only the single `Column` is retargeted. A
/// `debug_assert` checks the resolved column's name matches the filter's name:
/// a mismatch means the descent misrouted (a real bug), and it fires loudly in
/// debug rather than silently pruning the wrong column. Returns `None` on an
/// unexpected filter shape (drop).
fn rewrite_filter_at_index(
    expr: &PlanExpr,
    target_index: usize,
    local_schema: &[ColumnInfo],
) -> Option<PlanExpr> {
    use PlanExpr as E;
    Some(match expr {
        E::Column { name, span, .. } => {
            debug_assert_eq!(
                local_schema.get(target_index).map(|c| c.name.as_str()),
                Some(name.as_str()),
                "dynamic-filter provenance descent misrouted: target index {target_index} \
                 resolves to {:?}, expected column {:?}",
                local_schema.get(target_index).map(|c| c.name.clone()),
                name
            );
            E::Column {
                index: target_index,
                name: name.clone(),
                span: *span,
            }
        }
        E::Literal { value, span } => E::Literal {
            value: value.clone(),
            span: *span,
        },
        E::InList {
            expr,
            list,
            negated,
            span,
        } => E::InList {
            expr: Box::new(rewrite_filter_at_index(expr, target_index, local_schema)?),
            list: list
                .iter()
                .map(|e| rewrite_filter_at_index(e, target_index, local_schema))
                .collect::<Option<Vec<_>>>()?,
            negated: *negated,
            span: *span,
        },
        // Other variants shouldn't appear in dynamic filters; drop.
        _ => return None,
    })
}

/// Walk a `PlanExpr` collecting every `Column { name }` it references.
/// Used to decide whether a dynamic filter applies to a given scan's
/// schema. Returns a fresh Vec per call (the filter trees are small
/// — typically `col >= literal AND col <= literal` with one column).
///
/// Currently unused — paired with the dynamic-filter infrastructure
/// dormant pending the SortedRangeSet revisit.
#[allow(dead_code)]
fn filter_column_names(expr: &PlanExpr) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(e: &PlanExpr, out: &mut Vec<String>) {
        match e {
            PlanExpr::Column { name, .. } => out.push(name.clone()),
            PlanExpr::BinaryOp { left, right, .. } => {
                walk(left, out);
                walk(right, out);
            }
            PlanExpr::UnaryOp { expr, .. } => walk(expr, out),
            PlanExpr::Cast { expr, .. } => walk(expr, out),
            PlanExpr::Between {
                expr, low, high, ..
            } => {
                walk(expr, out);
                walk(low, out);
                walk(high, out);
            }
            PlanExpr::InList { expr, list, .. } => {
                walk(expr, out);
                for e in list {
                    walk(e, out);
                }
            }
            PlanExpr::IsNull { expr, .. } | PlanExpr::IsNotNull { expr, .. } => walk(expr, out),
            _ => {}
        }
    }
    walk(expr, &mut out);
    out
}

// ===========================================================================
// ProjectionExec
// ===========================================================================

/// Evaluates expressions to produce new columns.
#[derive(Debug)]
pub(crate) struct ProjectionExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) exprs: Vec<PlanExpr>,
    pub(crate) output_schema: Vec<ColumnInfo>,
}

#[async_trait]
impl ExecutionPlan for ProjectionExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        // Stateless per-row pass-through: inherit the input's partitioning.
        self.input.output_partitioning()
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        // Map the output-column index back to the input column it projects.
        // A direct column may have a new output name. Use the expression's
        // source name, whose index is in this projection's input space.
        if let Some(PlanExpr::Column {
            index,
            name: source_name,
            ..
        }) = self.exprs.get(target_index)
        {
            let mut filter = filter;
            if let PlanExpr::InList { expr, .. } = &mut filter {
                if let PlanExpr::Column { name, .. } = expr.as_mut() {
                    debug_assert_eq!(
                        self.output_schema
                            .get(target_index)
                            .map(|c| c.name.as_str()),
                        Some(name.as_str()),
                        "dynamic-filter provenance descent misrouted at projection"
                    );
                    *name = source_name.clone();
                }
            }
            self.input.inject_dynamic_filter(filter, *index);
        }
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        self.input.is_leaf_scan_subtree()
    }

    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let input_stream = self.input.execute(partition).await?;
        let exprs = self.exprs.clone();
        let output_schema = self.output_schema.clone();
        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&output_schema);

        let stream: SendableRecordBatchStream = Box::pin(MapStream::new(
            input_stream,
            arrow_schema.clone(),
            move |batch| {
                let columns: Vec<ArrayRef> = exprs
                    .iter()
                    .map(|e| expression::evaluate(e, &batch, None))
                    .collect::<Result<_, _>>()?;

                let columns = columns
                    .into_iter()
                    .zip(arrow_schema.fields())
                    .map(|(col, field)| {
                        if col.data_type() != field.data_type() {
                            compute::cast(&col, field.data_type()).map_err(ExecutionError::from)
                        } else {
                            Ok(col)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                Ok(RecordBatch::try_new(arrow_schema.clone(), columns)?)
            },
        ));
        Ok(profile_stream("ProjectionExec", partition, stream))
    }

    fn display_name(&self) -> &str {
        "ProjectionExec"
    }
}

// ===========================================================================
// FilterExec
// ===========================================================================

/// Filters rows by a boolean predicate.
#[derive(Debug)]
pub(crate) struct FilterExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) predicate: PlanExpr,
}

#[async_trait]
impl ExecutionPlan for FilterExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        // Stateless per-row pass-through: inherit input partitioning.
        self.input.output_partitioning()
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        // FilterExec is schema-preserving: same column layout, pass through.
        self.input.inject_dynamic_filter(filter, target_index);
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        self.input.is_leaf_scan_subtree()
    }

    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let input_stream = self.input.execute(partition).await?;
        let predicate = self.predicate.clone();
        let schema = input_stream.schema();

        let stream: SendableRecordBatchStream =
            Box::pin(FilterMapStream::new(input_stream, schema, move |batch| {
                let mask_arr = expression::evaluate(&predicate, &batch, None)?;
                // An untyped all-NULL predicate (e.g. `WHERE NULL`) is
                // unknown for every row; `filter_record_batch` treats
                // NULL mask slots as "drop", matching SQL.
                let mask = expression::as_boolean_operand(&mask_arr, "filter predicate")?;

                let filtered = compute::filter_record_batch(&batch, &mask)?;
                if filtered.num_rows() > 0 {
                    Ok(Some(filtered))
                } else {
                    Ok(None)
                }
            }));
        Ok(profile_stream("FilterExec", partition, stream))
    }

    fn display_name(&self) -> &str {
        "FilterExec"
    }
}

// ===========================================================================
// NestedLoopJoinExec
// ===========================================================================

/// Nested-loop join for all join types.
#[derive(Debug)]
pub(crate) struct NestedLoopJoinExec {
    pub(crate) left: Arc<dyn ExecutionPlan>,
    pub(crate) right: Arc<dyn ExecutionPlan>,
    pub(crate) join_type: ast::JoinType,
    pub(crate) condition: arneb_planner::JoinCondition,
    /// Pool charged for the collected right side and its match flags;
    /// the output is streamed, never held whole. Exhaustion fails the
    /// query with `ResourceExhausted` instead of growing without bound.
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

/// Output stream that owns the join's reservation: the bytes stay charged
/// while the output batches are held and are returned when it is dropped.
struct ReservedStream {
    inner: SendableRecordBatchStream,
    _reservation: crate::memory_pool::MemoryReservation,
}

impl Stream for ReservedStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl RecordBatchStream for ReservedStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.inner.schema()
    }
}

#[async_trait]
impl ExecutionPlan for NestedLoopJoinExec {
    fn can_reexecute(&self) -> bool {
        self.left.can_reexecute() && self.right.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        let mut schema = self.left.schema();
        let mut right_schema = self.right.schema();
        arneb_planner::null_extend(self.join_type, &mut schema, &mut right_schema);
        schema.extend(right_schema);
        schema
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let reservation = crate::memory_pool::MemoryConsumer::new("NestedLoopJoinExec")
            .with_can_spill(false)
            .register(Arc::clone(&self.memory_pool));
        if self.join_type == ast::JoinType::Cross
            && matches!(self.condition, arneb_planner::JoinCondition::None)
        {
            return self.stream_cross_join(reservation).await;
        }
        self.stream_join(reservation).await
    }

    fn display_name(&self) -> &str {
        "NestedLoopJoinExec"
    }
}

/// Rows per output batch of a nested-loop join. A plain cross join
/// emits one left row per batch when the right side is larger than this;
/// any other join evaluates its condition on windows of this many pairs.
const CROSS_JOIN_BATCH_ROWS: usize = 8192;

impl NestedLoopJoinExec {
    /// A cross join with no condition: collect the right side once, then
    /// stream the left side, pairing each left batch with every right row
    /// in output batches of about [`CROSS_JOIN_BATCH_ROWS`] rows. The
    /// product is never held whole, so its first rows reach the consumer
    /// at once and memory stays at the right side plus one output batch.
    async fn stream_cross_join(
        &self,
        mut reservation: crate::memory_pool::MemoryReservation,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let schema = crate::datasource::column_info_to_arrow_schema(&self.schema());
        let Some(right) = self.collect_input(&self.right, &mut reservation).await? else {
            return Ok(Box::pin(ReservedStream {
                inner: stream_from_batches(schema, vec![]),
                _reservation: reservation,
            }));
        };
        let mut left_stream = self.left.execute(0).await?;
        let inner = async_stream::try_stream! {
            let _reservation = reservation;
            let right_rows = right.num_rows();
            let left_per_batch = (CROSS_JOIN_BATCH_ROWS / right_rows).max(1);
            let right_idx: Vec<u32> = (0..right_rows as u32).collect();
            let mut output_schema = None;
            // Yields between output batches: a consumer that polls again
            // at once (a count) would otherwise run the whole product in
            // one poll, and a cancel could not drop the stream (#545).
            let mut slice = crate::coop::TimeSlice::new();
            while let Some(left) = left_stream.next().await {
                let left = left
                    .map_err(|e| ExecutionError::upstream("cross join left input", e))?;
                let output_schema = output_schema
                    .get_or_insert_with(|| cross_join_schema(&left, &right))
                    .clone();
                let mut start = 0;
                while start < left.num_rows() {
                    let end = (start + left_per_batch).min(left.num_rows());
                    let rows = (end - start) * right_rows;
                    let left_take = UInt32Array::from_iter_values(
                        (start as u32..end as u32)
                            .flat_map(|l| std::iter::repeat_n(l, right_rows)),
                    );
                    let right_take = UInt32Array::from_iter_values(
                        right_idx.iter().copied().cycle().take(rows),
                    );
                    let mut columns = Vec::with_capacity(left.num_columns() + right.num_columns());
                    for column in left.columns() {
                        columns.push(compute::take(column, &left_take, None)?);
                    }
                    for column in right.columns() {
                        columns.push(compute::take(column, &right_take, None)?);
                    }
                    yield batch_with_row_count(output_schema.clone(), columns, rows)?;
                    start = end;
                    slice.tick().await;
                }
            }
        };
        Ok(Box::pin(LimitOutputStream {
            schema,
            inner: Box::pin(inner),
        }))
    }

    /// Collect all input batches into a single concatenated batch,
    /// charging `reservation` for every batch pulled and for the
    /// concatenated copy. Nested-loop join materializes its right side;
    /// v1 always reads partition 0 of each child. (Parallel nested-loop is
    /// out of scope.)
    async fn collect_input(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        reservation: &mut crate::memory_pool::MemoryReservation,
    ) -> Result<Option<RecordBatch>, ExecutionError> {
        let mut stream = plan.execute(0).await?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut collected_bytes = 0usize;
        while let Some(batch) = stream.next().await {
            let batch =
                batch.map_err(|e| ExecutionError::upstream("failed to collect input", e))?;
            let bytes = record_batch_bytes(&batch);
            reservation.try_grow(bytes)?;
            collected_bytes += bytes;
            batches.push(batch);
        }
        if batches.is_empty() {
            return Ok(None);
        }
        let batch = if batches.len() == 1 {
            batches.into_iter().next().unwrap()
        } else {
            let merged_bytes = batches
                .iter()
                .map(|b| b.get_array_memory_size())
                .sum::<usize>();
            reservation.try_grow(merged_bytes)?;
            let merged = arrow::compute::concat_batches(&batches[0].schema(), batches.iter())?;
            drop(batches);
            reservation.shrink(collected_bytes + merged_bytes);
            reservation.try_grow(record_batch_bytes(&merged))?;
            merged
        };
        if batch.num_rows() == 0 {
            Ok(None)
        } else {
            Ok(Some(batch))
        }
    }

    /// Every nested-loop join other than a plain cross join: a condition,
    /// an outer join, or both. Collects the right side once, then streams
    /// the left side. Each left batch is paired with every right row in
    /// windows of at most [`CROSS_JOIN_BATCH_ROWS`] pairs, in left-row
    /// order; the condition is evaluated on each window as one batch, and
    /// the pairs that pass are emitted in batches of about
    /// [`CROSS_JOIN_BATCH_ROWS`] rows. Unmatched left rows of a LEFT or
    /// FULL join follow their left batch; unmatched right rows of a RIGHT
    /// or FULL join come last. The product is never held whole: memory is
    /// the right side, one flag per right row and one output batch, and
    /// the stream yields to the runtime between windows so that a cancel
    /// (which drops it) takes effect at once (#545).
    async fn stream_join(
        &self,
        mut reservation: crate::memory_pool::MemoryReservation,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let schema = crate::datasource::column_info_to_arrow_schema(&self.schema());
        let join_type = self.join_type;
        let keeps_left = matches!(join_type, ast::JoinType::Left | ast::JoinType::Full);
        let keeps_right = matches!(join_type, ast::JoinType::Right | ast::JoinType::Full);
        let right = self.collect_input(&self.right, &mut reservation).await?;
        if right.is_none() && !keeps_left {
            return Ok(Box::pin(ReservedStream {
                inner: stream_from_batches(schema, vec![]),
                _reservation: reservation,
            }));
        }
        let right_rows = right.as_ref().map_or(0, |r| r.num_rows());
        // One flag per right row, for the null-extended rows at the end.
        let mut right_matched = Vec::new();
        if keeps_right {
            reservation.try_grow(right_rows)?;
            right_matched = vec![false; right_rows];
        }
        let condition = match &self.condition {
            arneb_planner::JoinCondition::On(expr) => Some(expr.clone()),
            arneb_planner::JoinCondition::None => None,
        };
        let declared_left_types: Vec<ArrowDataType> = self
            .left
            .schema()
            .into_iter()
            .map(|c| c.data_type.into())
            .collect();
        let declared_right_types: Vec<ArrowDataType> = self
            .right
            .schema()
            .into_iter()
            .map(|c| c.data_type.into())
            .collect();
        let mut left_stream = self.left.execute(0).await?;
        let declared_schema = schema.clone();
        let inner = async_stream::try_stream! {
            let _reservation = reservation;
            let mut slice = crate::coop::TimeSlice::new();
            let mut output_schema: Option<Arc<Schema>> = None;
            let mut left_types: Option<Vec<ArrowDataType>> = None;
            let mut pending = NljPending::default();
            while let Some(left) = left_stream.next().await {
                let left = left
                    .map_err(|e| ExecutionError::upstream("nested loop join left input", e))?;
                if left.num_rows() == 0 {
                    continue;
                }
                left_types.get_or_insert_with(|| {
                    left.columns().iter().map(|c| c.data_type().clone()).collect()
                });
                let output_schema = output_schema
                    .get_or_insert_with(|| match &right {
                        Some(right) => {
                            nested_loop_output_schema(join_type, &left.schema(), &right.schema())
                        }
                        None => declared_schema.clone(),
                    })
                    .clone();
                let mut left_matched = vec![false; if keeps_left { left.num_rows() } else { 0 }];
                if let Some(right) = &right {
                    let candidate_schema = cross_join_schema(&left, right);
                    let pairs = left.num_rows() * right_rows;
                    let mut start = 0;
                    while start < pairs {
                        let end = (start + CROSS_JOIN_BATCH_ROWS).min(pairs);
                        let left_take = UInt32Array::from_iter_values(
                            (start..end).map(|p| (p / right_rows) as u32),
                        );
                        let right_take = UInt32Array::from_iter_values(
                            (start..end).map(|p| (p % right_rows) as u32),
                        );
                        let mut columns = Vec::with_capacity(left.num_columns() + right.num_columns());
                        for column in left.columns() {
                            columns.push(compute::take(column, &left_take, None)?);
                        }
                        for column in right.columns() {
                            columns.push(compute::take(column, &right_take, None)?);
                        }
                        let (columns, left_take, right_take) = match &condition {
                            None => (columns, left_take, right_take),
                            Some(expr) => {
                                let candidates = batch_with_row_count(
                                    candidate_schema.clone(),
                                    columns,
                                    end - start,
                                )?;
                                let result = expression::evaluate(expr, &candidates, None)?;
                                let mask = expression::as_boolean_operand(&result, "join condition")?;
                                // A NULL (unknown) condition does not match.
                                let mask = if mask.null_count() > 0 {
                                    compute::prep_null_mask_filter(&mask)
                                } else {
                                    mask
                                };
                                let columns = candidates
                                    .columns()
                                    .iter()
                                    .map(|c| compute::filter(c, &mask))
                                    .collect::<Result<Vec<_>, _>>()?;
                                let left_take = compute::filter(&left_take, &mask)?;
                                let right_take = compute::filter(&right_take, &mask)?;
                                (
                                    columns,
                                    left_take.as_primitive::<UInt32Type>().clone(),
                                    right_take.as_primitive::<UInt32Type>().clone(),
                                )
                            }
                        };
                        let rows = left_take.len();
                        if rows > 0 {
                            if keeps_left {
                                for &l in left_take.values() {
                                    left_matched[l as usize] = true;
                                }
                            }
                            if keeps_right {
                                for &r in right_take.values() {
                                    right_matched[r as usize] = true;
                                }
                            }
                            let batch = batch_with_row_count(output_schema.clone(), columns, rows)?;
                            for ready in pending.push(batch)? {
                                yield ready;
                            }
                        }
                        start = end;
                        slice.tick().await;
                    }
                }
                if keeps_left {
                    let unmatched = UInt32Array::from_iter_values(
                        left_matched
                            .iter()
                            .enumerate()
                            .filter(|(_, m)| !**m)
                            .map(|(i, _)| i as u32),
                    );
                    if !unmatched.is_empty() {
                        if let Some(rest) = pending.flush()? {
                            yield rest;
                        }
                        let rows = unmatched.len();
                        let mut columns = Vec::with_capacity(output_schema.fields().len());
                        for column in left.columns() {
                            columns.push(compute::take(column, &unmatched, None)?);
                        }
                        let right_types = match &right {
                            Some(right) => {
                                right.columns().iter().map(|c| c.data_type().clone()).collect()
                            }
                            None => declared_right_types.clone(),
                        };
                        for data_type in &right_types {
                            columns.push(arrow::array::new_null_array(data_type, rows));
                        }
                        yield batch_with_row_count(output_schema.clone(), columns, rows)?;
                    }
                }
                slice.tick().await;
            }
            if let Some(rest) = pending.flush()? {
                yield rest;
            }
            if let Some(right) = right.as_ref().filter(|_| keeps_right) {
                let unmatched = UInt32Array::from_iter_values(
                    right_matched
                        .iter()
                        .enumerate()
                        .filter(|(_, m)| !**m)
                        .map(|(i, _)| i as u32),
                );
                if !unmatched.is_empty() {
                    let rows = unmatched.len();
                    let output_schema = output_schema.unwrap_or_else(|| declared_schema.clone());
                    let left_types = left_types.unwrap_or_else(|| declared_left_types.clone());
                    let mut columns = Vec::with_capacity(output_schema.fields().len());
                    for data_type in &left_types {
                        columns.push(arrow::array::new_null_array(data_type, rows));
                    }
                    for column in right.columns() {
                        columns.push(compute::take(column, &unmatched, None)?);
                    }
                    yield batch_with_row_count(output_schema, columns, rows)?;
                }
            }
        };
        Ok(Box::pin(LimitOutputStream {
            schema,
            inner: Box::pin(inner),
        }))
    }
}

/// Output batches of a nested-loop join held back until they add up to
/// about [`CROSS_JOIN_BATCH_ROWS`] rows, so that a selective condition
/// (a few matches per window) does not emit thousands of tiny batches.
#[derive(Default)]
struct NljPending {
    batches: Vec<RecordBatch>,
    rows: usize,
}

impl NljPending {
    /// Adds `batch`; returns the batches ready to emit. Held rows are
    /// emitted once they reach half a window, or before a batch that
    /// would take them past a whole one, so no batch exceeds
    /// [`CROSS_JOIN_BATCH_ROWS`] rows.
    fn push(&mut self, batch: RecordBatch) -> Result<Vec<RecordBatch>, ExecutionError> {
        let mut ready = Vec::new();
        if self.rows + batch.num_rows() > CROSS_JOIN_BATCH_ROWS {
            ready.extend(self.flush()?);
        }
        self.rows += batch.num_rows();
        self.batches.push(batch);
        if self.rows >= CROSS_JOIN_BATCH_ROWS / 2 {
            ready.extend(self.flush()?);
        }
        Ok(ready)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        let rows = std::mem::take(&mut self.rows);
        let mut batches = std::mem::take(&mut self.batches);
        match batches.len() {
            0 => Ok(None),
            1 => Ok(batches.pop()),
            _ => {
                let schema = batches[0].schema();
                if schema.fields().is_empty() {
                    return Ok(Some(batch_with_row_count(schema, vec![], rows)?));
                }
                Ok(Some(arrow::compute::concat_batches(&schema, &batches)?))
            }
        }
    }
}

/// The output schema of a nested-loop join: the side an outer join fills
/// with NULL becomes nullable.
fn nested_loop_output_schema(
    join_type: ast::JoinType,
    left: &Schema,
    right: &Schema,
) -> Arc<Schema> {
    let nullable = |f: &Arc<Field>, null_extended: bool| {
        if null_extended {
            Field::new(f.name(), f.data_type().clone(), true)
        } else {
            f.as_ref().clone()
        }
    };
    let fields: Vec<Field> = left
        .fields()
        .iter()
        .map(|f| nullable(f, join_type.null_extends_left()))
        .chain(
            right
                .fields()
                .iter()
                .map(|f| nullable(f, join_type.null_extends_right())),
        )
        .collect();
    Arc::new(Schema::new(fields))
}

/// The output schema of a cross join of `left` and `right` batches: no
/// side is null-extended, so every field keeps its nullability.
fn cross_join_schema(left: &RecordBatch, right: &RecordBatch) -> Arc<Schema> {
    let fields: Vec<Field> = left
        .schema()
        .fields()
        .iter()
        .chain(right.schema().fields().iter())
        .map(|f| f.as_ref().clone())
        .collect();
    Arc::new(Schema::new(fields))
}

/// Builds a batch that keeps `rows` even when it has no column, which
/// `RecordBatch::try_new` cannot: a join over a branch that carries no
/// column (a pruned constant `SELECT`) still produces rows.
fn batch_with_row_count(
    schema: arrow::datatypes::SchemaRef,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> Result<RecordBatch, ExecutionError> {
    let options = arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

// ===========================================================================
// HashAggregateExec
// ===========================================================================

/// Hash-based grouping and aggregation.
#[derive(Debug)]
pub(crate) struct HashAggregateExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) group_by: Vec<PlanExpr>,
    pub(crate) aggr_exprs: Vec<PlanExpr>,
    pub(crate) output_schema: Vec<ColumnInfo>,
    pub(crate) output_order: Option<Vec<AggregateOutputColumn>>,
    /// Best-effort estimate of output groups. Used only by the
    /// default-off `ARNEB_AGG_PRESIZE` path to reserve hash/key storage.
    pub(crate) estimated_groups: Option<usize>,
    /// exec-memory-accounting D3: pool the GROUP BY group state is reserved
    /// against, so a large aggregate is visible to the global pool (and the
    /// D2 exchange spill can balance) rather than growing untracked into an
    /// OOM-kill. Defaults to `UnboundedMemoryPool` (single-node / tests = no
    /// tracking); the distributed worker installs the cgroup-derived pool via
    /// the physical planner's `ExecutionContext`.
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

/// Runs every ROLLUP level over the same input stream. The channels hold at
/// most one batch per level, so only aggregate group state grows with input.
/// The output is built one batch at a time, level by level: together the
/// levels' outputs grow with the square of the number of keys (#603).
#[derive(Debug)]
pub(crate) struct RollupAggregateExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) group_by: Vec<PlanExpr>,
    pub(crate) aggr_exprs: Vec<PlanExpr>,
    pub(crate) output_schema: Vec<ColumnInfo>,
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

#[async_trait]
impl ExecutionPlan for RollupAggregateExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let started = Instant::now();
        let key_count = self.group_by.len();
        let input_schema = self.input.schema();
        let mut senders = Vec::with_capacity(key_count + 1);
        let mut levels = Vec::with_capacity(key_count + 1);
        // With no aggregates the grand total level has nothing to compute:
        // it is one row, whatever the input (added below).
        let grand_total_only_row = self.aggr_exprs.is_empty();
        for keep in (0..=key_count).rev() {
            if keep == 0 && grand_total_only_row {
                continue;
            }
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            senders.push(sender);
            let mut level_schema = self.output_schema[..keep].to_vec();
            level_schema.extend_from_slice(
                &self.output_schema[key_count..key_count + self.aggr_exprs.len()],
            );
            let aggregate = HashAggregateExec {
                input: self.input.clone(),
                group_by: self.group_by[..keep].to_vec(),
                aggr_exprs: self.aggr_exprs.clone(),
                output_schema: level_schema,
                output_order: None,
                estimated_groups: None,
                memory_pool: self.memory_pool.clone(),
            };
            let stream: SendableRecordBatchStream = Box::pin(RollupInputStream {
                schema: crate::datasource::column_info_to_arrow_schema(&input_schema),
                receiver,
            });
            levels.push(async move {
                let source = if aggregate.has_distinct() {
                    aggregate.execute_streaming(stream).await
                } else {
                    aggregate.execute_streaming_batch_aware(stream).await
                }?;
                Ok::<_, ExecutionError>((keep, source))
            });
        }

        let mut input = self.input.execute(0).await?;
        let producer = async move {
            while let Some(batch) = input.next().await {
                let batch = batch.map_err(|e| ExecutionError::upstream("rollup input", e))?;
                for sender in &senders {
                    sender.send(batch.clone()).await.map_err(|_| {
                        ExecutionError::InvalidOperation("rollup level stopped early".to_string())
                    })?;
                }
            }
            Ok::<_, ExecutionError>(())
        };
        let (produced, levels) =
            futures::future::join(producer, futures::future::join_all(levels)).await;
        // A level's own error comes first: it is why the producer stopped.
        let mut levels = levels.into_iter().collect::<Result<VecDeque<_>, _>>()?;
        produced?;
        if grand_total_only_row {
            let one_row = RecordBatch::try_new_with_options(
                Arc::new(arrow::datatypes::Schema::empty()),
                Vec::new(),
                &arrow::array::RecordBatchOptions::new().with_row_count(Some(1)),
            )?;
            levels.push_back((0, ReadyOutput::boxed(vec![one_row])));
        }
        let schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
        Ok(AggregateOutputStream::boxed(
            schema.clone(),
            Box::new(RollupOutput {
                schema,
                key_count,
                levels,
            }),
            self.memory_pool.clone(),
            ProfileInfo {
                op: "RollupAggregateExec",
                started,
                partition: 0,
                n_input_partitions: 1,
            },
        ))
    }

    fn display_name(&self) -> &str {
        "RollupAggregateExec"
    }
}

/// The outputs of a ROLLUP's levels, finest first, each with the number of
/// keys it groups by. A level's state is dropped with its last batch.
struct RollupOutput {
    schema: arrow::datatypes::SchemaRef,
    key_count: usize,
    levels: VecDeque<(usize, Box<dyn OutputSource>)>,
}

impl OutputSource for RollupOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        while let Some((keep, source)) = self.levels.front_mut() {
            let keep = *keep;
            let Some(batch) = source.next_batch()? else {
                self.levels.pop_front();
                continue;
            };
            let rows = batch.num_rows();
            let mut columns = Vec::with_capacity(self.schema.fields().len());
            columns.extend_from_slice(&batch.columns()[..keep]);
            // The rolled-up keys are NULL.
            for field in &self.schema.fields()[keep..self.key_count] {
                columns.push(arrow::array::new_null_array(field.data_type(), rows));
            }
            columns.extend_from_slice(&batch.columns()[keep..]);
            // The GROUPING marker of each key.
            for index in 0..self.key_count {
                let marker = Int64Array::from_value(i64::from(index >= keep), rows);
                columns.push(Arc::new(marker) as ArrayRef);
            }
            return Ok(Some(RecordBatch::try_new(self.schema.clone(), columns)?));
        }
        Ok(None)
    }
}

struct RollupInputStream {
    schema: arrow::datatypes::SchemaRef,
    receiver: tokio::sync::mpsc::Receiver<RecordBatch>,
}

impl Stream for RollupInputStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(cx).map(|item| item.map(Ok))
    }
}

impl RecordBatchStream for RollupInputStream {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AggregateOutputColumn {
    Group(usize),
    Aggregate(usize),
}

#[async_trait]
impl ExecutionPlan for HashAggregateExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        // HashAggregateExec is BLOCKING: it consumes its whole input before
        // the first output batch. The output is then built batch by batch as
        // the consumer pulls (#247), and `AggregateOutputStream` emits the
        // `arneb::profile` event (time to first batch = the build) at the end.
        let started = Instant::now();
        let input_partitioning = self.input.output_partitioning();
        let n = input_partitioning.partition_count();
        // DISTINCT aggregates stay on the legacy per-row `Accumulator`
        // path; non-DISTINCT use the batch-aware `GroupedAccumulator`
        // path that removes the per-row dyn dispatch and slice alloc.
        let use_batch = !self.has_distinct();
        let source = if n <= 1 {
            // Single-partition path: drain the input stream batch-by-batch
            // into the group hash table without collecting the full input
            // into RAM first. Phase 3b.5 (2026-05-21) fix for TPC-H Q09:
            // previously this collected the join's 3 M-row output into a
            // single Vec<RecordBatch> before aggregating, contributing the
            // 1.8 GB peak from audit Hotspot 4.
            let stream = self.input.execute(0).await?;
            if use_batch {
                self.execute_streaming_batch_aware(stream).await?
            } else {
                self.execute_streaming(stream).await?
            }
        } else if use_batch && self.input_hash_partitioned_on_group_by(&input_partitioning) {
            self.execute_hash_partitioned_batch_aware(n).await?
        } else if use_batch {
            self.execute_parallel_batch_aware(n).await?
        } else {
            self.execute_parallel(n).await?
        };
        Ok(AggregateOutputStream::boxed(
            crate::datasource::column_info_to_arrow_schema(&self.output_schema),
            source,
            self.memory_pool.clone(),
            ProfileInfo {
                op: "HashAggregateExec",
                started,
                partition: _partition,
                n_input_partitions: n,
            },
        ))
    }

    fn display_name(&self) -> &str {
        "HashAggregateExec"
    }
}

/// Only the distributed partial can emit a key more than once. The final
/// aggregate merges its rows across flushes as well as across workers.
#[derive(Debug)]
struct PartialAggregateExec(Arc<HashAggregateExec>);

const PARTIAL_HLL_REGISTERS: usize = 1024;

/// A HyperLogLog over the worker's group keys, kept across table flushes.
/// Count each key once per table for comparison, since repeats within one
/// table already collapse even if we flush it.
struct PartialReduction {
    registers: [u8; PARTIAL_HLL_REGISTERS],
    total_groups: usize,
    checked_in_table: usize,
    /// Refused keys and aggregate inputs, evaluated once and retried on a fresh table.
    pending: Option<(Vec<ArrayRef>, Vec<ArrayRef>)>,
}

impl PartialReduction {
    fn should_flush(&mut self, table: &GroupByHash, state_bytes: usize) -> bool {
        // Soft limit checked after each batch, including keys and accumulators.
        const PARTIAL_STATE_BYTES: usize = 16 * 1024 * 1024;
        if state_bytes < PARTIAL_STATE_BYTES {
            return false;
        }

        let n = table.num_groups();
        let added = n - self.checked_in_table;
        // Once we keep a table, amortize rescanning the registers over new groups.
        if self.checked_in_table != 0 && added < self.registers.len() {
            return false;
        }
        // Low bits select the register. Count leading zeros in the remaining bits.
        let rank_bits = u64::BITS - PARTIAL_HLL_REGISTERS.ilog2();
        for id in self.checked_in_table..n {
            let Some(hash) = table.group_hash(id) else {
                // No cheap stable hash for the fallback key store.
                return true;
            };
            let index = hash as usize % self.registers.len();
            let rank = hash.leading_zeros().min(rank_bits) + 1;
            self.registers[index] = self.registers[index].max(rank as u8);
        }
        self.total_groups += added;

        let m = self.registers.len() as f64;
        let sum: f64 = self
            .registers
            .iter()
            .map(|&r| 1.0 / (1u64 << r) as f64)
            .sum();
        let distinct = (0.7213 / (1.0 + 1.079 / m)) * m * m / sum;
        // Require a saving well above the sketch's ~3% error before
        // growing past the soft limit. Resume flushing if overlap fades.
        let flush = distinct >= 0.8 * self.total_groups as f64;
        self.checked_in_table = if flush { 0 } else { n };
        flush
    }
}

#[async_trait]
impl ExecutionPlan for PartialAggregateExec {
    fn can_reexecute(&self) -> bool {
        self.0.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.0.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let aggregate = self.0.clone();
        let aggr_info = aggregate.batch_aggr_info()?;
        let schema = crate::datasource::column_info_to_arrow_schema(&aggregate.output_schema);
        // Read all partitions concurrently but keep only one group table per task.
        let input = crate::CoalescePartitionsExec::new(aggregate.input.clone())
            .execute(partition)
            .await?;
        let inner = async_stream::try_stream! {
            let mut in_flight = crate::memory_pool::MemoryConsumer::new("HashAggregateExec.output")
                .register(aggregate.memory_pool.clone());
            let mut reduction = PartialReduction {
                registers: [0; PARTIAL_HLL_REGISTERS],
                total_groups: 0,
                checked_in_table: 0,
                pending: None,
            };
            let mut remaining = Some(input);
            while let Some(stream) = remaining {
                let (mut output, rest) = aggregate
                    .build_grouped(stream, &aggr_info, Some(&mut reduction))
                    .await?;
                while let Some(batch) = output.next_batch()? {
                    in_flight.grow(record_batch_bytes(&batch));
                    yield batch;
                    in_flight.free();
                }
                remaining = rest;
            }
        };
        let stream = Box::pin(LimitOutputStream {
            schema,
            inner: Box::pin(inner),
        });
        Ok(profile_stream("PartialAggregateExec", partition, stream))
    }

    fn display_name(&self) -> &str {
        "PartialAggregateExec"
    }
}

#[derive(Debug)]
struct AggrInfo {
    name: String,
    args: Vec<PlanExpr>,
    is_count_star: bool,
    distinct: bool,
    /// `ARRAY_AGG`: the ORDER BY keys (possibly none); percentiles: the
    /// WITHIN GROUP key.
    order: Vec<(PlanExpr, bool, bool)>,
}

impl AggrInfo {
    fn new(
        name: &str,
        args: &[PlanExpr],
        order_by: Option<&[arneb_planner::SortExpr]>,
        is_count_star: bool,
        distinct: bool,
    ) -> Self {
        Self {
            name: name.to_string(),
            args: args.to_vec(),
            is_count_star,
            distinct,
            order: order_by
                .unwrap_or_default()
                .iter()
                .map(|k| (k.expr.clone(), k.asc, k.nulls_first))
                .collect(),
        }
    }

    /// Evaluates the aggregate's input column for `batch`. `ARRAY_AGG`
    /// receives its value and ORDER BY keys packed into one struct (see
    /// [`aggregate::pack_array_agg_input`]); every other aggregate gets its
    /// first argument.
    fn eval_arg(&self, batch: &RecordBatch) -> Result<ArrayRef, ExecutionError> {
        if self.name.eq_ignore_ascii_case("ARRAY_AGG") {
            let value = expression::evaluate(&self.args[0], batch, None)?;
            let keys = self
                .order
                .iter()
                .map(|(e, asc, nulls_first)| {
                    expression::evaluate(e, batch, None).map(|a| (a, *asc, *nulls_first))
                })
                .collect::<Result<Vec<_>, _>>()?;
            return aggregate::pack_array_agg_input(value, keys);
        }
        if self.name.eq_ignore_ascii_case("PERCENTILE_CONT")
            || self.name.eq_ignore_ascii_case("PERCENTILE_DISC")
        {
            // `percentile_*(f, x)`: the fraction and the WITHIN GROUP key.
            let (key, asc, _) = self.order.first().ok_or_else(|| {
                ExecutionError::InvalidOperation(format!(
                    "{} requires WITHIN GROUP (ORDER BY ...)",
                    self.name
                ))
            })?;
            let fraction = expression::evaluate(&self.args[0], batch, None)?;
            let value = expression::evaluate(key, batch, None)?;
            return aggregate::pack_percentile_input(fraction, value, *asc);
        }
        expression::evaluate(&self.args[0], batch, None)
    }
}

fn parse_agg_spill(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "" | "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) fn agg_spill_from_env(value: Option<&str>) -> bool {
    value.and_then(parse_agg_spill).unwrap_or(true)
}

fn read_agg_spill_env(value: Option<&str>) -> bool {
    let enabled = value.is_none_or(|raw| {
        parse_agg_spill(raw).unwrap_or_else(|| {
            tracing::warn!(
                target: "arneb::config",
                "Unrecognized ARNEB_AGG_SPILL value '{raw}', keeping spill enabled"
            );
            true
        })
    });
    tracing::info!(target: "arneb::config", enabled, "ARNEB_AGG_SPILL");
    enabled
}

fn agg_spill_enabled() -> bool {
    let read_env = || read_agg_spill_env(std::env::var("ARNEB_AGG_SPILL").ok().as_deref());

    #[cfg(test)]
    {
        AGG_SPILL_TEST_OVERRIDE
            .with(|c| c.get())
            .unwrap_or_else(read_env)
    }

    #[cfg(not(test))]
    {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(read_env)
    }
}

fn dict_probe_build_enabled() -> bool {
    #[cfg(test)]
    {
        if let Some(forced) = DICT_PROBE_BUILD_TEST_OVERRIDE.with(|c| c.get()) {
            return forced;
        }
        std::env::var("ARNEB_DICT_PROBE_BUILD")
            .ok()
            .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes" | "on" | "ON"))
    }

    #[cfg(not(test))]
    {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(|| {
            let enabled = std::env::var("ARNEB_DICT_PROBE_BUILD")
                .ok()
                .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes" | "on" | "ON"));
            tracing::info!(
                target: "arneb::profile",
                knob = "ARNEB_DICT_PROBE_BUILD",
                enabled,
                "HashAggregateExec dict probe-build gate"
            );
            enabled
        })
    }
}

#[cfg(test)]
thread_local! {
    static DICT_PROBE_BUILD_TEST_OVERRIDE: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn set_dict_probe_build_for_test(enabled: Option<bool>) {
    DICT_PROBE_BUILD_TEST_OVERRIDE.with(|c| c.set(enabled));
}

#[cfg(test)]
thread_local! {
    static AGG_SPILL_TEST_OVERRIDE: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn set_agg_spill_for_test(enabled: Option<bool>) {
    AGG_SPILL_TEST_OVERRIDE.with(|c| c.set(enabled));
}

// Counts `extract_scalar` calls on this thread, so a test can prove a path
// builds no per-row `ScalarValue` keys.
#[cfg(test)]
thread_local! {
    static EXTRACT_SCALAR_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// The group's accumulator vector. The group's `Vec<ScalarValue>` lives
// inside the `GroupKey` that maps to this state, so we don't duplicate
// it here.
type GroupState = Vec<Box<dyn Accumulator>>;

/// Approximate bytes one legacy aggregate group adds to its map: the key
/// entry and one boxed accumulator slot (with a small fixed state) per
/// aggregate. Accumulator state that grows with the input is counted
/// separately through [`Accumulator::heap_bytes`].
fn legacy_group_bytes(key: &GroupKey, n_accs: usize) -> usize {
    key.entry_bytes()
        + std::mem::size_of::<GroupState>()
        + n_accs * (std::mem::size_of::<Box<dyn Accumulator>>() + 16)
}

/// Total [`Accumulator::heap_bytes`] of one group's accumulators.
fn group_state_heap_bytes(accs: &[Box<dyn Accumulator>]) -> usize {
    accs.iter().map(|acc| acc.heap_bytes()).sum()
}

/// Total [`GroupedAccumulator::heap_bytes`] of an operator's accumulators.
fn grouped_heap_bytes(accs: &[Box<dyn GroupedAccumulator>]) -> usize {
    accs.iter().map(|acc| acc.heap_bytes(0)).sum()
}

/// Reserves the state of an aggregate without `GROUP BY`. A state of a few
/// numbers is recorded even when the pool is full: the spilling operator
/// below it may hold the whole limit for a moment, and a query must not fail
/// for the 8 bytes of a `count(*)`.
fn reserve_single_group(
    reservation: &mut crate::memory_pool::MemoryReservation,
    bytes: usize,
) -> Result<(), ExecutionError> {
    const ALWAYS_GRANTED: usize = 4 << 10;
    match reservation.try_resize(bytes) {
        Err(ExecutionError::ResourceExhausted(_)) if bytes <= ALWAYS_GRANTED => {
            reservation.grow(bytes.saturating_sub(reservation.size()));
            Ok(())
        }
        other => other,
    }
}

/// Assigns the group ids of one batch while checking the pool: every 1024
/// rows as the key table grows, so a large batch cannot allocate its whole
/// table before the limit is noticed, then for the batch's projected
/// accumulator state. On `ResourceExhausted` the table may hold keys of this
/// batch past the groups admitted before it; [`retain_admitted`] drops them.
fn admit_batch(
    gbh: &mut GroupByHash,
    accs: &[Box<dyn GroupedAccumulator>],
    reservation: &mut crate::memory_pool::MemoryReservation,
    group_cols: &[ArrayRef],
    aggr_input_cols: &[ArrayRef],
    rows_seen: usize,
) -> Result<Vec<u32>, ExecutionError> {
    let n_rows = group_cols.first().map_or(0, |c| c.len());
    let mut ids = Vec::new();
    for start in (0..n_rows).step_by(1024) {
        let len = (n_rows - start).min(1024);
        let keys = group_cols
            .iter()
            .map(|c| c.slice(start, len))
            .collect::<Vec<_>>();
        ids.extend(gbh.get_group_ids(&keys)?);
        reservation.try_resize(
            gbh.heap_bytes()
                + accs
                    .iter()
                    .map(|a| a.heap_bytes(gbh.num_groups()))
                    .sum::<usize>(),
        )?;
    }
    if n_rows == 0 {
        gbh.get_group_ids(group_cols)?;
    }
    gbh.adaptive_reserve_after_batch(rows_seen);
    let mut bytes = gbh.heap_bytes();
    for (acc, col) in accs.iter().zip(aggr_input_cols) {
        bytes += acc.batch_heap_bytes(gbh.num_groups(), &ids, col)?;
    }
    reservation.try_resize(bytes)?;
    Ok(ids)
}

/// Reserves the state after an admitted batch has been folded. With spill,
/// [`admit_batch`] already reserved the projected state, so a refusal here
/// is the projection falling short of bytes that are allocated anyway: they
/// are forced, and the next batch's admission spills.
fn settle_admitted(
    reservation: &mut crate::memory_pool::MemoryReservation,
    bytes: usize,
    spill: bool,
) -> Result<(), ExecutionError> {
    match reservation.try_resize(bytes) {
        Err(ExecutionError::ResourceExhausted(_)) if spill => {
            reservation.grow(bytes - reservation.size());
            Ok(())
        }
        other => other,
    }
}

/// A table of the first `admitted` groups of `gbh`, with the same ids
/// (`None` when there are none). Used after [`admit_batch`] is refused.
fn retain_admitted(
    gbh: GroupByHash,
    admitted: usize,
) -> Result<Option<GroupByHash>, ExecutionError> {
    if admitted == 0 {
        return Ok(None);
    }
    let keys = gbh.build_group_range(0..admitted)?;
    drop(gbh);
    // Sized for exactly these groups: a resident table does not grow.
    let mut table = GroupByHash::with_estimated_groups(Some(admitted));
    table.get_group_ids(&keys)?;
    Ok(Some(table))
}

fn new_group_state(aggr_info: &[AggrInfo]) -> Result<GroupState, ExecutionError> {
    aggr_info
        .iter()
        .map(|info| aggregate::create_accumulator(&info.name, info.is_count_star, info.distinct))
        .collect()
}

/// Folds row `row` into the legacy group `key`, creating the group when it
/// is new. Returns how many bytes the group map grew by (see
/// [`legacy_group_bytes`] and [`Accumulator::heap_bytes`]).
fn fold_row_into_group(
    groups: &mut FastHashMap<GroupKey, GroupState>,
    key: GroupKey,
    aggr_info: &[AggrInfo],
    aggr_input_cols: &[ArrayRef],
    row: usize,
) -> Result<usize, ExecutionError> {
    let mut grown = 0;
    let accumulators = match groups.entry(key) {
        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::hash_map::Entry::Vacant(entry) => {
            grown += legacy_group_bytes(entry.key(), aggr_info.len());
            entry.insert(new_group_state(aggr_info)?)
        }
    };
    for (acc_i, acc) in accumulators.iter_mut().enumerate() {
        let before = acc.heap_bytes();
        acc.update_batch(&aggr_input_cols[acc_i].slice(row, 1))?;
        grown += acc.heap_bytes().saturating_sub(before);
    }
    Ok(grown)
}

/// Merges one partial group map into `merged` and returns how many bytes
/// `merged` grew by.
fn merge_partial_groups(
    merged: &mut FastHashMap<GroupKey, GroupState>,
    partial: FastHashMap<GroupKey, GroupState>,
    n_accs: usize,
) -> Result<usize, ExecutionError> {
    let mut grown = 0;
    for (key, local_accs) in partial {
        if let Some(existing) = merged.get_mut(&key) {
            for (i, acc) in local_accs.iter().enumerate() {
                let before = existing[i].heap_bytes();
                existing[i].merge(acc.as_ref())?;
                grown += existing[i].heap_bytes().saturating_sub(before);
            }
        } else {
            grown += legacy_group_bytes(&key, n_accs) + group_state_heap_bytes(&local_accs);
            merged.insert(key, local_accs);
        }
    }
    Ok(grown)
}

impl HashAggregateExec {
    fn input_hash_partitioned_on_group_by(
        &self,
        partitioning: &crate::partitioning::Partitioning,
    ) -> bool {
        matches!(
            partitioning,
            crate::partitioning::Partitioning::Hash(exprs, n)
                if *n > 1 && !self.group_by.is_empty() && exprs == &self.group_by
        )
    }

    /// Stream the input batch-by-batch into the group hash table.
    /// Replaces the pre-3b.5 collect-then-iterate path. Per-batch
    /// peak RAM = one input batch + groups state, instead of the
    /// full input × wide-columns retained for the duration of the
    /// aggregate.
    async fn execute_streaming(
        &self,
        mut stream: SendableRecordBatchStream,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let aggr_info: Vec<AggrInfo> = self
            .aggr_exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Function {
                    name,
                    args,
                    distinct,
                    order_by,
                    ..
                } => {
                    let is_count_star =
                        args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                    Ok(AggrInfo::new(
                        name,
                        args,
                        order_by.as_deref().map(Vec::as_slice),
                        is_count_star,
                        *distinct,
                    ))
                }
                other => Err(ExecutionError::InvalidOperation(format!(
                    "expected aggregate function, got {other:?}"
                ))),
            })
            .collect::<Result<_, _>>()?;

        if self.group_by.is_empty() {
            return self.execute_no_grouping_streaming(stream, &aggr_info).await;
        }

        let mut groups: FastHashMap<GroupKey, GroupState> = FastHashMap::default();
        // The group map and every DISTINCT set reserve against the pool,
        // so a large DISTINCT aggregate fails with a memory-limit error
        // instead of growing past the node's memory.
        let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec")
            .with_can_spill(false)
            .register(self.memory_pool.clone());
        let mut state_bytes = 0usize;

        while let Some(batch_res) = stream.next().await {
            let batch =
                batch_res.map_err(|e| ExecutionError::upstream("aggregate input stream", e))?;
            let group_cols: Vec<ArrayRef> = self
                .group_by
                .iter()
                .map(|e| expression::evaluate(e, &batch, None).and_then(|c| group_key_array(&c)))
                .collect::<Result<_, _>>()?;

            let aggr_input_cols: Vec<ArrayRef> = aggr_info
                .iter()
                .map(|info| {
                    if info.is_count_star {
                        count_star_input_array(&count_star_column(&batch))
                    } else {
                        info.eval_arg(&batch)
                            .and_then(|c| materialize_dictionary_array(&c))
                    }
                })
                .collect::<Result<_, _>>()?;

            for row in 0..batch.num_rows() {
                let group_values: Vec<ScalarValue> = group_cols
                    .iter()
                    .map(|col| extract_scalar(col, row))
                    .collect::<Result<_, _>>()?;
                state_bytes += fold_row_into_group(
                    &mut groups,
                    GroupKey(group_values),
                    &aggr_info,
                    &aggr_input_cols,
                    row,
                )?;
            }
            reservation.try_resize(state_bytes)?;
        }

        Ok(self.legacy_output(groups, reservation))
    }

    /// Streaming no-grouping fold: drain the stream into per-aggregate
    /// accumulators without holding any prior batch in memory.
    async fn execute_no_grouping_streaming(
        &self,
        mut stream: SendableRecordBatchStream,
        aggr_info: &[AggrInfo],
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let mut accumulators: Vec<Box<dyn Accumulator>> = aggr_info
            .iter()
            .map(|info| {
                aggregate::create_accumulator(&info.name, info.is_count_star, info.distinct)
            })
            .collect::<Result<_, _>>()?;
        let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec")
            .with_can_spill(false)
            .register(self.memory_pool.clone());

        while let Some(batch_res) = stream.next().await {
            let batch =
                batch_res.map_err(|e| ExecutionError::upstream("aggregate input stream", e))?;
            for (i, info) in aggr_info.iter().enumerate() {
                let col = if info.is_count_star {
                    count_star_column(&batch)
                } else {
                    info.eval_arg(&batch)?
                };
                accumulators[i].update_batch(&col)?;
            }
            reservation.try_resize(group_state_heap_bytes(&accumulators))?;
        }

        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
        let values = accumulators
            .iter()
            .map(|acc| acc.evaluate())
            .collect::<Result<Vec<_>, _>>()?;
        let columns = self.global_aggr_columns(&values)?;

        Ok(ReadyOutput::boxed(vec![RecordBatch::try_new(
            arrow_schema,
            columns,
        )?]))
    }

    /// Multi-partition aggregate: spawn one tokio task per input partition,
    /// each builds its own partial `GroupKey → accumulators` map; then
    /// the calling task merges all partials sequentially via the
    /// [`Accumulator::merge`] hook and emits the result batch.
    async fn execute_parallel(&self, n: usize) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let aggr_info: Arc<Vec<AggrInfo>> = Arc::new(
            self.aggr_exprs
                .iter()
                .map(|e| match e {
                    PlanExpr::Function {
                        name,
                        args,
                        distinct,
                        order_by,
                        ..
                    } => {
                        let is_count_star =
                            args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                        Ok(AggrInfo::new(
                            name,
                            args,
                            order_by.as_deref().map(Vec::as_slice),
                            is_count_star,
                            *distinct,
                        ))
                    }
                    other => Err(ExecutionError::InvalidOperation(format!(
                        "expected aggregate function, got {other:?}"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        );

        let mut handles = Vec::with_capacity(n);
        for p in 0..n {
            let input = Arc::clone(&self.input);
            let group_by = self.group_by.clone();
            let aggr_info = Arc::clone(&aggr_info);
            let pool = self.memory_pool.clone();
            handles.push(AbortOnDrop::spawn(async move {
                build_partial_groups(input, p, group_by, aggr_info, pool).await
            }));
        }

        // Wait for all partials and merge sequentially. Each partial keeps
        // its own reservation until it has been merged; the merged state
        // reserves as it grows.
        let mut merged: FastHashMap<GroupKey, GroupState> = FastHashMap::default();
        let mut global_no_group: Option<GroupState> = None;
        let no_grouping = self.group_by.is_empty();
        let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec.merge")
            .with_can_spill(false)
            .register(self.memory_pool.clone());
        let mut state_bytes = 0usize;

        for handle in handles {
            let (partial, partial_reservation) = handle.await.map_err(|e| {
                ExecutionError::InvalidOperation(format!("aggregate partial task: {e}"))
            })??;
            if no_grouping {
                // Each partial returns a single GroupState under an empty key.
                let local_accs = partial.into_iter().next().map(|(_, v)| v);
                if let Some(local_accs) = local_accs {
                    if let Some(existing) = global_no_group.as_mut() {
                        for (i, acc) in local_accs.iter().enumerate() {
                            existing[i].merge(acc.as_ref())?;
                        }
                    } else {
                        global_no_group = Some(local_accs);
                    }
                }
                state_bytes = global_no_group
                    .as_deref()
                    .map(group_state_heap_bytes)
                    .unwrap_or(0);
            } else {
                state_bytes += merge_partial_groups(&mut merged, partial, aggr_info.len())?;
            }
            // The partial was consumed by the merge (its groups moved or
            // folded into `merged`), so its bytes are released before the
            // merged state is counted: the same state is never counted twice.
            drop(partial_reservation);
            reservation.try_resize(state_bytes)?;
        }

        if no_grouping {
            // Build the single-row output from `global_no_group`.
            let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
            let accumulators = global_no_group.unwrap_or_else(|| {
                aggr_info
                    .iter()
                    .map(|info| {
                        aggregate::create_accumulator(&info.name, info.is_count_star, info.distinct)
                            .unwrap()
                    })
                    .collect()
            });
            let values = accumulators
                .iter()
                .map(|acc| acc.evaluate())
                .collect::<Result<Vec<_>, _>>()?;
            let columns = self.global_aggr_columns(&values)?;
            return Ok(ReadyOutput::boxed(vec![RecordBatch::try_new(
                arrow_schema,
                columns,
            )?]));
        }

        Ok(self.legacy_output(merged, reservation))
    }

    /// True if any aggregate in this operator has DISTINCT semantics.
    /// Used to dispatch between the legacy per-row `Accumulator` path
    /// (DISTINCT) and the batch-aware `GroupedAccumulator` path.
    fn has_distinct(&self) -> bool {
        self.aggr_exprs
            .iter()
            .any(|e| matches!(e, PlanExpr::Function { distinct: true, .. }))
    }

    pub(crate) fn into_partial(mut self) -> Arc<dyn ExecutionPlan> {
        if self.group_by.is_empty() || self.has_distinct() {
            return Arc::new(self);
        }
        // A whole-input estimate would preallocate every fresh table at scan size.
        self.estimated_groups = None;
        Arc::new(PartialAggregateExec(Arc::new(self)))
    }

    fn batch_aggr_info(&self) -> Result<Vec<AggrInfo>, ExecutionError> {
        self.aggr_exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Function {
                    name,
                    args,
                    distinct,
                    order_by,
                    ..
                } => {
                    let is_count_star =
                        args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                    Ok(AggrInfo::new(
                        name,
                        args,
                        order_by.as_deref().map(Vec::as_slice),
                        is_count_star,
                        *distinct,
                    ))
                }
                other => Err(ExecutionError::InvalidOperation(format!(
                    "expected aggregate function, got {other:?}"
                ))),
            })
            .collect()
    }

    /// Batch-aware single-partition aggregate. Counterpart to
    /// [`Self::execute_streaming`], but does one
    /// `GroupByHash::get_group_ids` + one `add_input` per aggregate per
    /// batch instead of per-row dispatch. Streams the input.
    async fn execute_streaming_batch_aware(
        &self,
        stream: SendableRecordBatchStream,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let aggr_info = self.batch_aggr_info()?;
        if self.group_by.is_empty() {
            return self
                .execute_no_grouping_batch_aware_streaming(stream, &aggr_info)
                .await;
        }

        let (output, _) = self.build_grouped(stream, &aggr_info, None).await?;
        Ok(output)
    }

    /// Build one table, returning the unread input only on a partial flush.
    async fn build_grouped(
        &self,
        mut stream: SendableRecordBatchStream,
        aggr_info: &[AggrInfo],
        mut partial: Option<&mut PartialReduction>,
    ) -> Result<(Box<dyn OutputSource>, Option<SendableRecordBatchStream>), ExecutionError> {
        let spill_enabled = agg_spill_enabled();
        let mut gbh = GroupByHash::with_estimated_groups(self.estimated_groups);
        let mut accs: Vec<Box<dyn GroupedAccumulator>> = aggr_info
            .iter()
            .map(|info| {
                aggregate::create_grouped_accumulator(&info.name, info.is_count_star, info.distinct)
            })
            .collect::<Result<_, _>>()?;

        let consumer = crate::memory_pool::MemoryConsumer::new("HashAggregateExec")
            .with_can_spill(spill_enabled);
        let mut reservation = consumer.register(self.memory_pool.clone());

        let mut pending = partial.as_deref_mut().and_then(|p| p.pending.take());
        let mut remaining = None;
        let mut output_pool = Some(self.memory_pool.clone());
        let mut rows_seen = 0usize;
        loop {
            let (group_cols, aggr_input_cols) = if let Some(columns) = pending.take() {
                columns
            } else if let Some(batch) = stream.next().await {
                let batch =
                    batch.map_err(|e| ExecutionError::upstream("aggregate input stream", e))?;
                self.grouped_input_columns(&batch, aggr_info)?
            } else {
                break;
            };
            let admitted_groups = gbh.num_groups();
            rows_seen = rows_seen.saturating_add(group_cols[0].len());
            let group_ids = if spill_enabled {
                match admit_batch(
                    &mut gbh,
                    &accs,
                    &mut reservation,
                    &group_cols,
                    &aggr_input_cols,
                    rows_seen,
                ) {
                    Ok(ids) => ids,
                    Err(ExecutionError::ResourceExhausted(_)) => {
                        let resident = retain_admitted(gbh, admitted_groups)?;
                        // Admission may have inserted keys, but no rows of this
                        // batch have been folded. Retry only if flushing frees
                        // a table, otherwise spill to guarantee progress.
                        if let Some(p) = partial.as_deref_mut() {
                            if let Some(table) = resident {
                                gbh = table;
                                settle_admitted(
                                    &mut reservation,
                                    gbh.heap_bytes() + grouped_heap_bytes(&accs),
                                    spill_enabled,
                                )?;
                                p.checked_in_table = 0;
                                p.pending = Some((group_cols, aggr_input_cols));
                                output_pool = None; // No room to build output up front.
                                remaining = Some(stream);
                                break;
                            }
                        }
                        let output = self
                            .execute_partitioned_spill_batch_aware(
                                stream,
                                aggr_info,
                                resident,
                                accs,
                                reservation,
                                (group_cols, aggr_input_cols),
                            )
                            .await?;
                        return Ok((output, None));
                    }
                    Err(err) => return Err(err),
                }
            } else {
                let ids = gbh.get_group_ids(&group_cols)?;
                gbh.adaptive_reserve_after_batch(rows_seen);
                ids
            };
            let n_groups = gbh.num_groups();
            for (i, acc) in accs.iter_mut().enumerate() {
                acc.ensure_capacity(n_groups);
                acc.add_input(&group_ids, &aggr_input_cols[i])?;
            }
            settle_admitted(
                &mut reservation,
                gbh.heap_bytes() + grouped_heap_bytes(&accs),
                spill_enabled,
            )?;
            if partial
                .as_deref_mut()
                .is_some_and(|p| p.should_flush(&gbh, reservation.size()))
            {
                remaining = Some(stream);
                break;
            }
        }

        let output = GroupedOutput::new(
            self.output_shape(),
            gbh,
            accs,
            Some(reservation),
            output_pool,
        );
        Ok((Box::new(output), remaining))
    }

    fn grouped_input_columns(
        &self,
        batch: &RecordBatch,
        aggr_info: &[AggrInfo],
    ) -> Result<(Vec<ArrayRef>, Vec<ArrayRef>), ExecutionError> {
        let group_cols: Vec<ArrayRef> = self
            .group_by
            .iter()
            .map(|e| expression::evaluate(e, batch, None).and_then(|c| group_key_array(&c)))
            .collect::<Result<_, _>>()?;
        let aggr_input_cols: Vec<ArrayRef> = aggr_info
            .iter()
            .map(|info| {
                if info.is_count_star {
                    count_star_input_array(&count_star_column(batch))
                } else {
                    info.eval_arg(batch)
                        .and_then(|c| materialize_dictionary_array(&c))
                }
            })
            .collect::<Result<_, _>>()?;

        Ok((group_cols, aggr_input_cols))
    }

    async fn execute_partitioned_spill_batch_aware(
        &self,
        mut stream: SendableRecordBatchStream,
        aggr_info: &[AggrInfo],
        resident: Option<GroupByHash>,
        resident_accs: Vec<Box<dyn GroupedAccumulator>>,
        reservation: crate::memory_pool::MemoryReservation,
        first: (Vec<ArrayRef>, Vec<ArrayRef>),
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        // Spill evaluated columns so each input expression runs once.
        let schema = spilled_columns_schema(&first.0, &first.1);
        let resident = match resident {
            Some(table) => Some(crate::agg_state_grace::StateTable {
                gbh: table,
                accs: resident_accs,
                reservation,
            }),
            None => {
                drop(resident_accs);
                drop(reservation);
                None
            }
        };
        let mut grace = GraceSpill::new(schema, resident, self.group_by.len())?;
        grace.route(first.0, first.1)?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| ExecutionError::upstream("aggregate input stream", e))?;
            let (group_cols, inputs) = self.grouped_input_columns(&batch, aggr_info)?;
            grace.route(group_cols, inputs)?;
        }
        grace.finish(self, aggr_info)
    }

    /// Streaming batch-aware no-grouping aggregate. All rows fold into group 0.
    async fn execute_no_grouping_batch_aware_streaming(
        &self,
        mut stream: SendableRecordBatchStream,
        aggr_info: &[AggrInfo],
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let mut accs: Vec<Box<dyn GroupedAccumulator>> = aggr_info
            .iter()
            .map(|info| {
                aggregate::create_grouped_accumulator(&info.name, info.is_count_star, info.distinct)
            })
            .collect::<Result<_, _>>()?;
        for acc in accs.iter_mut() {
            acc.ensure_capacity(1);
        }
        let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec")
            .with_can_spill(false)
            .register(self.memory_pool.clone());

        while let Some(batch_res) = stream.next().await {
            let batch =
                batch_res.map_err(|e| ExecutionError::upstream("aggregate input stream", e))?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            let group_ids: Vec<u32> = vec![0u32; n];
            for (i, info) in aggr_info.iter().enumerate() {
                let col = if info.is_count_star {
                    count_star_column(&batch)
                } else {
                    info.eval_arg(&batch)?
                };
                accs[i].add_input(&group_ids, &col)?;
            }
            reserve_single_group(&mut reservation, grouped_heap_bytes(&accs))?;
        }

        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
        let values = accs
            .iter()
            .map(|acc| acc.evaluate(0))
            .collect::<Result<Vec<_>, _>>()?;
        let columns = self.global_aggr_columns(&values)?;
        Ok(ReadyOutput::boxed(vec![RecordBatch::try_new(
            arrow_schema,
            columns,
        )?]))
    }

    /// Batch-aware multi-partition aggregate. Spawns per-partition
    /// partial builders, then merges via `GroupedAccumulator::merge_from`
    /// with a per-partial `group_remap`.
    async fn execute_parallel_batch_aware(
        &self,
        n: usize,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let aggr_info: Arc<Vec<AggrInfo>> = Arc::new(
            self.aggr_exprs
                .iter()
                .map(|e| match e {
                    PlanExpr::Function {
                        name,
                        args,
                        distinct,
                        order_by,
                        ..
                    } => {
                        let is_count_star =
                            args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                        Ok(AggrInfo::new(
                            name,
                            args,
                            order_by.as_deref().map(Vec::as_slice),
                            is_count_star,
                            *distinct,
                        ))
                    }
                    other => Err(ExecutionError::InvalidOperation(format!(
                        "expected aggregate function, got {other:?}"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        );

        let no_grouping = self.group_by.is_empty();
        let spill = !no_grouping && agg_spill_enabled();

        let mut handles = Vec::with_capacity(n);
        for p in 0..n {
            let input = Arc::clone(&self.input);
            let group_by = self.group_by.clone();
            let aggr_info = Arc::clone(&aggr_info);
            let estimated_groups = partition_estimated_groups(self.estimated_groups, n);
            let pool = self.memory_pool.clone();
            handles.push(AbortOnDrop::spawn(async move {
                build_partial_groups_batch_aware(
                    input,
                    p,
                    group_by,
                    aggr_info,
                    estimated_groups,
                    pool,
                    spill,
                )
                .await
            }));
        }

        if no_grouping {
            // Each partial returns an empty GroupByHash + accs sized 1.
            // Merge by collapsing each partial's group 0 into final's group 0.
            let mut final_accs: Vec<Box<dyn GroupedAccumulator>> = aggr_info
                .iter()
                .map(|info| {
                    aggregate::create_grouped_accumulator(
                        &info.name,
                        info.is_count_star,
                        info.distinct,
                    )
                })
                .collect::<Result<_, _>>()?;
            for acc in final_accs.iter_mut() {
                acc.ensure_capacity(1);
            }
            for h in handles {
                let partial = h.await.map_err(|e| {
                    ExecutionError::InvalidOperation(format!("aggregate partial task: {e}"))
                })??;
                let remap = vec![0u32; 1];
                for (i, pa) in partial.accs.iter().enumerate() {
                    final_accs[i].merge_from(pa.as_ref(), &remap)?;
                }
            }
            let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
            let values = final_accs
                .iter()
                .map(|acc| acc.evaluate(0))
                .collect::<Result<Vec<_>, _>>()?;
            let columns = self.global_aggr_columns(&values)?;
            return Ok(ReadyOutput::boxed(vec![RecordBatch::try_new(
                arrow_schema,
                columns,
            )?]));
        }

        // Grouped case: build global GroupByHash by inserting each
        // partial's keys, computing a per-partial remap, then call
        // merge_from once per partial per aggregate.
        let mut partials = Vec::with_capacity(handles.len());
        for h in handles {
            partials.push(h.await.map_err(|e| {
                ExecutionError::InvalidOperation(format!("aggregate partial task: {e}"))
            })??);
        }
        // exec-memory-accounting D3: reserve the merged global group state
        // against the pool (the parallel path's 45 M-group accumulator is the
        // q18 SF30 OOM site).
        self.merge_partials(partials, &aggr_info, spill, MergeReservation::Reserved)
            .await
    }

    /// Hash-partitioned grouped input should colocate every equal group key in
    /// one input partition. Still merge the per-partition states by key before
    /// emitting: the partitioning metadata can be stale or optimistic at a
    /// fragment boundary, and finalizing partitions independently would produce
    /// duplicate group rows with partial aggregate values.
    async fn execute_hash_partitioned_batch_aware(
        &self,
        n: usize,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let aggr_info: Arc<Vec<AggrInfo>> = Arc::new(
            self.aggr_exprs
                .iter()
                .map(|e| match e {
                    PlanExpr::Function {
                        name,
                        args,
                        distinct,
                        order_by,
                        ..
                    } => {
                        let is_count_star =
                            args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                        Ok(AggrInfo::new(
                            name,
                            args,
                            order_by.as_deref().map(Vec::as_slice),
                            is_count_star,
                            *distinct,
                        ))
                    }
                    other => Err(ExecutionError::InvalidOperation(format!(
                        "expected aggregate function, got {other:?}"
                    ))),
                })
                .collect::<Result<_, _>>()?,
        );

        let spill = agg_spill_enabled();
        let mut handles = Vec::with_capacity(n);
        for p in 0..n {
            let input = Arc::clone(&self.input);
            let group_by = self.group_by.clone();
            let aggr_info = Arc::clone(&aggr_info);
            let estimated_groups = partition_estimated_groups(self.estimated_groups, n);
            let pool = self.memory_pool.clone();
            handles.push(AbortOnDrop::spawn(async move {
                build_partial_groups_batch_aware(
                    input,
                    p,
                    group_by,
                    aggr_info,
                    estimated_groups,
                    pool,
                    spill,
                )
                .await
            }));
        }

        let mut partials = Vec::with_capacity(handles.len());
        for h in handles {
            partials.push(h.await.map_err(|e| {
                ExecutionError::InvalidOperation(format!("aggregate partition task: {e}"))
            })??);
        }
        // Without spill the merged state has no reservation of its own on
        // this path (the partials' reservations are released as they
        // merge), as before. With spill it is reserved like the parallel
        // path's.
        let reservation = if spill {
            MergeReservation::Reserved
        } else {
            MergeReservation::None
        };
        self.merge_partials(partials, &aggr_info, spill, reservation)
            .await
    }

    /// Merges the partial aggregates of a multi-partition grouped aggregate
    /// into one group table, in partition order. The merged state reserves
    /// as it grows (`HashAggregateExec.merge`) as `reservation` says.
    ///
    /// With `spill` (#513), the merge never asks the pool for the whole
    /// table at once, and never allocates what the pool has not granted:
    ///
    /// - The table is presized to the partials' total groups only when the
    ///   pool first grants what their tables hold. Otherwise the first
    ///   partial becomes the merged state as it is.
    /// - Before each partial merges, the merged state reserves what it
    ///   grows to. If the pool refuses, the states stay as they are (the
    ///   merged one and the partials left) and the output is built one
    ///   grace partition at a time from them (`agg_state_grace`).
    /// - Partials that overflowed replay their rows: once every partial has
    ///   merged, rows of merged groups fold into them in memory (the merged
    ///   groups are resident, as in `agg_resident_spill`) and every other
    ///   row goes to a grace partition; in the state-grace output, every
    ///   row goes to its partition.
    async fn merge_partials(
        &self,
        partials: Vec<PartialGroups>,
        aggr_info: &[AggrInfo],
        spill: bool,
        reservation: MergeReservation,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let mut global_gbh = GroupByHash::with_estimated_groups(self.estimated_groups);
        let mut final_accs: Vec<Box<dyn GroupedAccumulator>> = aggr_info
            .iter()
            .map(|info| {
                aggregate::create_grouped_accumulator(&info.name, info.is_count_star, info.distinct)
            })
            .collect::<Result<_, _>>()?;
        // Fail-fast on pool exhaustion without spill; Unbounded default never
        // fails. The reservation goes with the output.
        let mut reservation = (reservation != MergeReservation::None).then(|| {
            crate::memory_pool::MemoryConsumer::new("HashAggregateExec.merge")
                .with_can_spill(spill)
                .register(self.memory_pool.clone())
        });
        let columns = partials.iter().find_map(|p| p.columns.clone());

        // Ask before allocating: the presized table takes about what the
        // partials' tables hold, while they still hold it.
        let mut pressure = false;
        if let (Some(reservation), true) = (reservation.as_mut(), spill) {
            let tables = partials.iter().map(|p| p.gbh.heap_bytes()).sum();
            match reservation.try_resize(tables) {
                Ok(()) => {}
                Err(ExecutionError::ResourceExhausted(_)) => pressure = true,
                Err(err) => return Err(err),
            }
        }
        if agg_presize_adaptive_enabled() && !pressure {
            let final_groups_upper_bound = partials.iter().map(|p| p.gbh.num_groups()).sum();
            global_gbh.reserve_groups(final_groups_upper_bound);
        }

        let mut overflow = Vec::new();
        let mut slice = crate::coop::TimeSlice::new();
        let mut partials = partials.into_iter();
        while let Some(partial) = partials.next() {
            if spill {
                slice.tick().await;
            }
            // An input partition with zero rows never initialised its key
            // storage, so it yields zero key columns; feeding that to the
            // global hash errors (FlatRow expects one array per key).
            if partial.gbh.num_groups() == 0 {
                overflow.extend(partial.overflow);
                continue;
            }
            if let (Some(merged), true) = (reservation.as_mut(), spill) {
                if pressure && global_gbh.num_groups() == 0 {
                    // The first partial becomes the merged state as it is
                    // (the same group ids as merging it into an empty table).
                    let PartialGroups {
                        gbh,
                        accs,
                        reservation: partial_reservation,
                        overflow: partial_overflow,
                        ..
                    } = partial;
                    overflow.extend(partial_overflow);
                    global_gbh = gbh;
                    final_accs = accs;
                    merged.grow(partial_reservation.size());
                    continue;
                }
                let groups = global_gbh.num_groups() + partial.gbh.num_groups();
                let projected = global_gbh
                    .projected_heap_bytes(groups)
                    .unwrap_or_else(|| partial.gbh.heap_bytes())
                    + final_accs
                        .iter()
                        .map(|a| a.heap_bytes(groups))
                        .sum::<usize>();
                match merged.try_resize(projected.max(merged.size())) {
                    Ok(()) => {}
                    Err(ExecutionError::ResourceExhausted(_)) => {
                        let Some(merged) = reservation.take() else {
                            unreachable!("checked above");
                        };
                        let mut states = Vec::new();
                        if global_gbh.num_groups() > 0 {
                            states.push(crate::agg_state_grace::StateTable {
                                gbh: global_gbh,
                                accs: final_accs,
                                reservation: merged,
                            });
                        }
                        for partial in std::iter::once(partial).chain(partials) {
                            overflow.extend(partial.overflow);
                            states.push(crate::agg_state_grace::StateTable {
                                gbh: partial.gbh,
                                accs: partial.accs,
                                reservation: partial.reservation,
                            });
                        }
                        let columns = columns.ok_or_else(|| {
                            ExecutionError::InvalidOperation(
                                "aggregate state grace without input columns".into(),
                            )
                        })?;
                        return self
                            .state_grace(&columns, states, overflow, aggr_info, slice)
                            .await;
                    }
                    Err(err) => return Err(err),
                }
            }
            let PartialGroups {
                gbh: partial_gbh,
                accs: partial_accs,
                reservation: partial_reservation,
                overflow: partial_overflow,
                ..
            } = partial;
            overflow.extend(partial_overflow);
            // Re-hash the partial's keys (typed Array columns) into the
            // global GroupByHash. This goes through the same Bigint
            // fast path the partial used, with zero `ScalarValue`
            // round-trip — replacing the old `insert_or_get(clone)`
            // loop that allocated a `GroupKey` per partial group.
            let partial_arrays = partial_gbh.build_group_arrays()?;
            let remap = global_gbh.get_group_ids(&partial_arrays)?;
            drop(partial_arrays);
            let n_global = global_gbh.num_groups();
            for (i, pa) in partial_accs.into_iter().enumerate() {
                final_accs[i].ensure_capacity(n_global);
                final_accs[i].merge_from(pa.as_ref(), &remap)?;
            }
            drop(partial_reservation);
            drop(partial_gbh);
            if let Some(reservation) = reservation.as_mut() {
                let state_bytes = global_gbh.heap_bytes()
                    + final_accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>();
                match reservation.try_resize(state_bytes) {
                    Ok(()) => {}
                    // Past what was granted before the merge: those bytes
                    // are allocated either way.
                    Err(ExecutionError::ResourceExhausted(_)) if spill => {
                        reservation.grow(state_bytes - reservation.size());
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        if overflow.is_empty() {
            return Ok(Box::new(GroupedOutput::new(
                self.output_shape(),
                global_gbh,
                final_accs,
                reservation,
                Some(self.memory_pool.clone()),
            )));
        }

        let reservation = reservation.ok_or_else(|| {
            ExecutionError::InvalidOperation(
                "aggregate overflow without a merge reservation".into(),
            )
        })?;
        let merged_groups = global_gbh.num_groups();
        tracing::info!(
            target: "arneb::mem",
            operator = "HashAggregateExec",
            overflowed_partitions = overflow.len(),
            overflow_bytes = overflow.iter().map(|f| f.bytes_written()).sum::<usize>(),
            merged_groups,
            "parallel-agg-spill: replaying overflowed partitions"
        );
        let resident = (merged_groups > 0).then_some(crate::agg_state_grace::StateTable {
            gbh: global_gbh,
            accs: final_accs,
            reservation,
        });
        let n_keys = self.group_by.len();
        let mut grace = GraceSpill::new(overflow[0].schema(), resident, n_keys)?;
        for file in overflow {
            for batch in file.open_reader()? {
                let batch = batch?;
                let (keys, inputs) = batch.columns().split_at(n_keys);
                grace.route(keys.to_vec(), inputs.to_vec())?;
                slice.tick().await;
            }
        }
        grace.finish(self, aggr_info)
    }

    /// The state-grace output of [`Self::merge_partials`]: `states` stay in
    /// memory and the output is built one grace partition at a time; the
    /// `overflow` rows go to their partitions.
    async fn state_grace(
        &self,
        columns: &Schema,
        states: Vec<crate::agg_state_grace::StateTable>,
        overflow: Vec<crate::spill::SpillFile>,
        aggr_info: &[AggrInfo],
        mut slice: crate::coop::TimeSlice,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let fields = columns
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        let names = aggr_info.iter().map(|i| i.name.clone()).collect::<Vec<_>>();
        let mut grace = crate::agg_state_grace::StateGrace::new(
            &fields,
            self.group_by.len(),
            &names,
            N_PARTITIONS,
            states,
        )?;
        for file in overflow {
            for batch in file.open_reader()? {
                grace.add_rows(batch?.columns())?;
                slice.tick().await;
            }
        }
        grace.finish(
            self.output_shape(),
            aggr_info
                .iter()
                .map(|info| (info.name.clone(), info.is_count_star, info.distinct))
                .collect(),
            self.memory_pool.clone(),
        )
    }

    /// How this aggregate lays out its output.
    fn output_shape(&self) -> Arc<OutputShape> {
        Arc::new(OutputShape::new(
            &self.output_schema,
            self.output_order.as_deref(),
            self.group_by.len(),
            self.aggr_exprs.len(),
        ))
    }

    /// Emits a legacy (DISTINCT) group map [`OUTPUT_BATCH_ROWS`] groups at
    /// a time in its iteration order, freeing each group as it is emitted.
    fn legacy_output(
        &self,
        groups: FastHashMap<GroupKey, GroupState>,
        reservation: crate::memory_pool::MemoryReservation,
    ) -> Box<dyn OutputSource> {
        Box::new(LegacyOutput {
            shape: self.output_shape(),
            groups: groups.into_iter(),
            reservation,
        })
    }

    /// One-row output columns for a global (no GROUP BY) aggregate, from
    /// each accumulator's final value. Over empty input every non-COUNT
    /// accumulator evaluates to NULL; it becomes a NULL of the declared
    /// type, not an untyped `NullArray`.
    fn global_aggr_columns(&self, values: &[ScalarValue]) -> Result<Vec<ArrayRef>, ExecutionError> {
        self.output_shape().assemble_columns(
            |i, _| {
                Err(ExecutionError::InvalidOperation(format!(
                    "global aggregate has no group key {i}"
                )))
            },
            |i, data_type| scalars_to_array(std::slice::from_ref(&values[i]), data_type),
        )
    }
}

/// The schema of the rows a spilling aggregate writes: its evaluated group
/// keys, then its evaluated aggregate inputs, all nullable.
fn spilled_columns_schema(
    group_cols: &[ArrayRef],
    inputs: &[ArrayRef],
) -> arrow::datatypes::SchemaRef {
    Arc::new(Schema::new(
        group_cols
            .iter()
            .chain(inputs)
            .enumerate()
            .map(|(i, c)| Field::new(i.to_string(), c.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ))
}

/// Routes the rows of a spilling aggregate: rows of the resident (admitted)
/// groups fold into their state in memory (see `agg_resident_spill` for
/// what happens when that state cannot grow), every other row goes to one
/// of [`N_PARTITIONS`] grace partitions by its key hash.
struct GraceSpill {
    schema: arrow::datatypes::SchemaRef,
    resident: Option<(ResidentGroups, crate::agg_resident_spill::Level)>,
    writer: PartitionedSpillWriter,
    input_rows: usize,
    input_bytes: usize,
}

impl GraceSpill {
    fn new(
        schema: arrow::datatypes::SchemaRef,
        resident: Option<crate::agg_state_grace::StateTable>,
        n_keys: usize,
    ) -> Result<Self, ExecutionError> {
        let resident = match resident {
            Some(crate::agg_state_grace::StateTable {
                gbh: table,
                accs,
                mut reservation,
            }) => {
                // The state is allocated either way (a rebuilt resident table
                // need not match what was reserved for the one it replaces).
                let state =
                    table.heap_bytes() + accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>();
                if state > reservation.size() {
                    reservation.grow(state - reservation.size());
                }
                let fields = schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect::<Vec<_>>();
                let resident = ResidentGroups::new(table, accs, reservation, &fields, n_keys)?;
                let level = resident.top_level();
                Some((resident, level))
            }
            None => None,
        };
        let writer = PartitionedSpillWriter::new(schema.clone(), N_PARTITIONS, "agg_grace_input");
        Ok(Self {
            schema,
            resident,
            writer,
            input_rows: 0,
            input_bytes: 0,
        })
    }

    /// Routes one batch of evaluated keys and aggregate inputs.
    fn route(
        &mut self,
        group_cols: Vec<ArrayRef>,
        inputs: Vec<ArrayRef>,
    ) -> Result<(), ExecutionError> {
        let assignments = group_partition_assignments(&group_cols, N_PARTITIONS)?;
        let mut buckets: Vec<Vec<u32>> = (0..N_PARTITIONS).map(|_| Vec::new()).collect();
        let matches = self
            .resident
            .as_ref()
            .map(|(r, _)| r.lookup(&group_cols))
            .transpose()?;
        let mut resident_rows = Vec::new();
        let mut resident_ids = Vec::new();
        for (row, &partition) in assignments.iter().enumerate() {
            match matches.as_ref().and_then(|ids| ids[row]) {
                Some(id) => {
                    resident_rows.push(row as u32);
                    resident_ids.push(id);
                }
                None => buckets[partition as usize].push(row as u32),
            }
        }
        let batch = RecordBatch::try_new(
            self.schema.clone(),
            group_cols.into_iter().chain(inputs).collect(),
        )?;
        self.input_rows += batch.num_rows();
        self.input_bytes += record_batch_bytes(&batch);
        if let Some((resident, level)) = self.resident.as_mut() {
            if resident_rows.len() == batch.num_rows() {
                resident.fold(level, &resident_ids, batch.columns(), None)?;
            } else if !resident_rows.is_empty() {
                let rows = compute::take_record_batch(&batch, &UInt32Array::from(resident_rows))?;
                resident.fold(level, &resident_ids, rows.columns(), None)?;
            }
        }
        for (partition, indices) in buckets.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let partition_batch = compute::take_record_batch(&batch, &UInt32Array::from(indices))?;
            self.writer.write_partition(partition, &partition_batch)?;
        }
        Ok(())
    }

    /// Ends the input: the output emits the resident groups, then each
    /// grace partition re-aggregated from disk.
    fn finish(
        self,
        agg: &HashAggregateExec,
        aggr_info: &[AggrInfo],
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let spill_file = self.writer.finish()?;
        let resident_stats = self
            .resident
            .as_ref()
            .map(|(r, _)| r.stats())
            .unwrap_or_default();
        tracing::info!(
            target: "arneb::mem",
            operator = "HashAggregateExec",
            n_partitions = N_PARTITIONS,
            input_rows = self.input_rows,
            input_bytes = self.input_bytes,
            spilled_bytes = spill_file.total_bytes(),
            resident_groups = self.resident.as_ref().map_or(0, |(r, _)| r.num_groups()),
            resident_evicted_ranges = resident_stats.evicted_ranges,
            resident_spilled_bytes = resident_stats.bytes,
            "partitioned-agg-spill: starting partition reload"
        );

        let partition_share = spill_file.total_bytes() / N_PARTITIONS;
        Ok(Box::new(SpillOutput {
            shape: agg.output_shape(),
            resident: self.resident.map(|(r, l)| (r, Finish::new(l))),
            resident_range: 0..0,
            current: None,
            reload: crate::agg_state_grace::Reloader::new(
                agg.output_shape(),
                aggr_info
                    .iter()
                    .map(|info| (info.name.clone(), info.is_count_star, info.distinct))
                    .collect(),
                agg.group_by.len(),
                false,
                agg.memory_pool.clone(),
                partition_share,
                agg.estimated_groups
                    .map(|groups| groups.div_ceil(N_PARTITIONS)),
                spill_file,
            ),
        }))
    }
}

/// Grace partitions a spilling aggregate writes the rows of non-resident
/// groups to.
const N_PARTITIONS: usize = 64;

/// Output of a legacy (DISTINCT) group map: [`OUTPUT_BATCH_ROWS`] groups per
/// batch in the map's iteration order, each group (and its reserved bytes)
/// freed as it is emitted.
struct LegacyOutput {
    shape: Arc<OutputShape>,
    groups: <FastHashMap<GroupKey, GroupState> as IntoIterator>::IntoIter,
    reservation: crate::memory_pool::MemoryReservation,
}

impl OutputSource for LegacyOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        let mut group_values: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.shape.n_keys()];
        let mut aggr_values: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.shape.n_aggrs()];
        let mut emitted = 0usize;
        let mut freed = 0usize;
        for (key, accumulators) in self.groups.by_ref().take(OUTPUT_BATCH_ROWS) {
            emitted += 1;
            freed += legacy_group_bytes(&key, accumulators.len())
                + group_state_heap_bytes(&accumulators);
            for (i, v) in key.0.into_iter().enumerate() {
                group_values[i].push(v);
            }
            for (i, acc) in accumulators.iter().enumerate() {
                aggr_values[i].push(acc.evaluate()?);
            }
        }
        if emitted == 0 {
            return Ok(None);
        }
        self.reservation.shrink(freed);
        let columns = self.shape.assemble_columns(
            |i, data_type| scalars_to_array(&group_values[i], data_type),
            |i, data_type| scalars_to_array(&aggr_values[i], data_type),
        )?;
        Ok(Some(RecordBatch::try_new(
            self.shape.schema.clone(),
            columns,
        )?))
    }
}

/// Output of a spilling aggregate: the resident groups first (in the order
/// [`ResidentGroups::next_range`] gives them, replaying evicted ranges),
/// then each grace partition, re-aggregated from disk one at a time. Only
/// one partition's state exists at a time, and only while it is emitted.
struct SpillOutput {
    shape: Arc<OutputShape>,
    resident: Option<(ResidentGroups, Finish)>,
    /// What is left to emit of the resident range being emitted.
    resident_range: std::ops::Range<usize>,
    current: Option<GroupedOutput>,
    /// Re-aggregates the grace partitions, splitting those that do not fit.
    reload: crate::agg_state_grace::Reloader,
}

impl SpillOutput {
    fn next_resident_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        while let Some((resident, finish)) = self.resident.as_mut() {
            if self.resident_range.is_empty() {
                match resident.next_range(finish)? {
                    Some(range) => self.resident_range = range,
                    None => {
                        let stats = resident.stats();
                        tracing::info!(
                            target: "arneb::mem",
                            operator = "HashAggregateExec",
                            evicted_ranges = stats.evicted_ranges,
                            state_rows = stats.state_rows,
                            spilled_input_rows = stats.input_rows,
                            spilled_bytes = stats.bytes,
                            "partitioned-agg-spill: resident groups done"
                        );
                        #[cfg(test)]
                        crate::agg_resident_spill::record_for_test(stats);
                        // Frees the resident state and its reservation.
                        self.resident = None;
                    }
                }
                continue;
            }
            let start = self.resident_range.start;
            let chunk = start..self.resident_range.end.min(start + OUTPUT_BATCH_ROWS);
            self.resident_range.start = chunk.end;
            let shape = &self.shape;
            return resident
                .emit(chunk, |table, groups, accs| {
                    shape.grouped_batch(table, groups, accs)
                })
                .map(Some);
        }
        Ok(None)
    }
}

impl OutputSource for SpillOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        if let Some(batch) = self.next_resident_batch()? {
            return Ok(Some(batch));
        }
        loop {
            if let Some(current) = self.current.as_mut() {
                if let Some(batch) = current.next_batch()? {
                    return Ok(Some(batch));
                }
                // Frees the partition's state before the next one loads.
                self.current = None;
            }
            match self.reload.next_partition(&mut [])? {
                Some(next) => self.current = Some(next),
                None => return Ok(None),
            }
        }
    }
}

fn partition_estimated_groups(estimated_groups: Option<usize>, partitions: usize) -> Option<usize> {
    estimated_groups
        .map(|groups| groups.saturating_add(partitions.saturating_sub(1)) / partitions.max(1))
}

/// Build a partial `GroupKey → accumulators` map by consuming a single
/// input partition. Free function (not a method) so it can be moved into
/// a spawned task without borrowing `&self`.
async fn build_partial_groups(
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    group_by: Vec<PlanExpr>,
    aggr_info: Arc<Vec<AggrInfo>>,
    memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
) -> Result<
    (
        FastHashMap<GroupKey, GroupState>,
        crate::memory_pool::MemoryReservation,
    ),
    ExecutionError,
> {
    let mut stream = input.execute(partition).await?;

    let mut groups: FastHashMap<GroupKey, GroupState> = FastHashMap::default();
    let no_grouping = group_by.is_empty();
    let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec.partial")
        .with_can_spill(false)
        .register(memory_pool);

    if no_grouping {
        // Use an empty `GroupKey` as the single bucket.
        let bucket = match groups.entry(GroupKey(Vec::new())) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(new_group_state(&aggr_info)?)
            }
        };
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res.map_err(|e| {
                ExecutionError::upstream(
                    format_args!("partial aggregate input stream (p={partition})"),
                    e,
                )
            })?;
            for (i, info) in aggr_info.iter().enumerate() {
                let col = if info.is_count_star {
                    count_star_column(&batch)
                } else {
                    info.eval_arg(&batch)?
                };
                bucket[i].update_batch(&col)?;
            }
            reservation.try_resize(group_state_heap_bytes(bucket))?;
        }
        return Ok((groups, reservation));
    }

    let mut state_bytes = 0usize;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| {
            ExecutionError::upstream(
                format_args!("partial aggregate input stream (p={partition})"),
                e,
            )
        })?;
        let group_cols: Vec<ArrayRef> = group_by
            .iter()
            .map(|e| expression::evaluate(e, &batch, None).and_then(|c| group_key_array(&c)))
            .collect::<Result<_, _>>()?;

        let aggr_input_cols: Vec<ArrayRef> = aggr_info
            .iter()
            .map(|info| {
                if info.is_count_star {
                    count_star_input_array(&count_star_column(&batch))
                } else {
                    info.eval_arg(&batch)
                        .and_then(|c| materialize_dictionary_array(&c))
                }
            })
            .collect::<Result<_, _>>()?;

        for row in 0..batch.num_rows() {
            let group_values: Vec<ScalarValue> = group_cols
                .iter()
                .map(|col| extract_scalar(col, row))
                .collect::<Result<_, _>>()?;
            state_bytes += fold_row_into_group(
                &mut groups,
                GroupKey(group_values),
                &aggr_info,
                &aggr_input_cols,
                row,
            )?;
        }
        reservation.try_resize(state_bytes)?;
    }

    Ok((groups, reservation))
}

/// Whether the merged state of a multi-partition aggregate reserves (see
/// [`HashAggregateExec::merge_partials`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MergeReservation {
    /// Not reserved.
    None,
    /// Reserved. Without spill a refusal fails the query.
    Reserved,
}

/// One input partition's partial aggregate (see
/// [`build_partial_groups_batch_aware`]).
struct PartialGroups {
    gbh: GroupByHash,
    accs: Vec<Box<dyn GroupedAccumulator>>,
    reservation: crate::memory_pool::MemoryReservation,
    /// With spill enabled: the partition's rows from the batch the pool
    /// refused onwards, as evaluated keys and aggregate inputs. Their groups
    /// are aggregated once the partials are merged.
    overflow: Option<crate::spill::SpillFile>,
    /// The fields of those evaluated columns (see [`spilled_columns_schema`]),
    /// once the partition has seen a batch.
    columns: Option<arrow::datatypes::SchemaRef>,
}

/// Batch-aware counterpart to [`build_partial_groups`]. Returns a
/// per-partition [`PartialGroups`] that the merge step
/// ([`HashAggregateExec::merge_partials`]) collapses via
/// `get_group_ids` + `merge_from`.
///
/// With `spill`, the group table is reserved with the accumulators and
/// checked as it grows, as on the single-partition path. When the pool
/// refuses a batch, the partial keeps the groups it has (dropping the keys
/// the refused batch added) and writes that batch and every later one to
/// its `overflow` file instead of failing. It keeps draining its input, so
/// a producer feeding several partitions is never blocked by this one.
async fn build_partial_groups_batch_aware(
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    group_by: Vec<PlanExpr>,
    aggr_info: Arc<Vec<AggrInfo>>,
    estimated_groups: Option<usize>,
    memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
    spill: bool,
) -> Result<PartialGroups, ExecutionError> {
    let mut stream = input.execute(partition).await?;
    // Without spill only the accumulators' growing state reserves here (see
    // `GroupedAccumulator::heap_bytes`); the group table is reserved once
    // merged, as before.
    let mut reservation = crate::memory_pool::MemoryConsumer::new("HashAggregateExec.partial")
        .with_can_spill(spill)
        .register(memory_pool);

    let mut gbh = GroupByHash::with_estimated_groups(estimated_groups);
    let mut accs: Vec<Box<dyn GroupedAccumulator>> = aggr_info
        .iter()
        .map(|info| {
            aggregate::create_grouped_accumulator(&info.name, info.is_count_star, info.distinct)
        })
        .collect::<Result<_, _>>()?;

    let no_grouping = group_by.is_empty();

    if no_grouping {
        for acc in accs.iter_mut() {
            acc.ensure_capacity(1);
        }
        while let Some(batch_res) = stream.next().await {
            let batch = batch_res.map_err(|e| {
                ExecutionError::upstream(
                    format_args!("partial aggregate input stream (p={partition})"),
                    e,
                )
            })?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            let group_ids: Vec<u32> = vec![0u32; n];
            for (i, info) in aggr_info.iter().enumerate() {
                let col = if info.is_count_star {
                    count_star_column(&batch)
                } else {
                    info.eval_arg(&batch)?
                };
                accs[i].add_input(&group_ids, &col)?;
            }
            reserve_single_group(&mut reservation, grouped_heap_bytes(&accs))?;
        }
        return Ok(PartialGroups {
            gbh,
            accs,
            reservation,
            overflow: None,
            columns: None,
        });
    }

    let mut rows_seen = 0usize;
    let mut overflow: Option<crate::spill::SpillWriter> = None;
    let mut columns = None;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res.map_err(|e| {
            ExecutionError::upstream(
                format_args!("partial aggregate input stream (p={partition})"),
                e,
            )
        })?;
        let group_cols: Vec<ArrayRef> = group_by
            .iter()
            .map(|e| expression::evaluate(e, &batch, None).and_then(|c| group_key_array(&c)))
            .collect::<Result<_, _>>()?;
        let aggr_input_cols: Vec<ArrayRef> = aggr_info
            .iter()
            .map(|info| {
                if info.is_count_star {
                    count_star_input_array(&count_star_column(&batch))
                } else {
                    info.eval_arg(&batch)
                        .and_then(|c| materialize_dictionary_array(&c))
                }
            })
            .collect::<Result<_, _>>()?;
        rows_seen = rows_seen.saturating_add(batch.num_rows());
        if columns.is_none() {
            columns = Some(spilled_columns_schema(&group_cols, &aggr_input_cols));
        }
        if let Some(writer) = overflow.as_mut() {
            write_overflow(writer, group_cols, aggr_input_cols)?;
            continue;
        }
        let group_ids = if spill {
            let admitted = gbh.num_groups();
            match admit_batch(
                &mut gbh,
                &accs,
                &mut reservation,
                &group_cols,
                &aggr_input_cols,
                rows_seen,
            ) {
                Ok(ids) => ids,
                Err(ExecutionError::ResourceExhausted(_)) => {
                    gbh = retain_admitted(gbh, admitted)?.unwrap_or_default();
                    // Usually a shrink (the refused keys are gone); if the
                    // rebuilt table is larger the old reservation stays.
                    match reservation.try_resize(gbh.heap_bytes() + grouped_heap_bytes(&accs)) {
                        Ok(()) | Err(ExecutionError::ResourceExhausted(_)) => {}
                        Err(err) => return Err(err),
                    }
                    let schema = spilled_columns_schema(&group_cols, &aggr_input_cols);
                    let writer = overflow.insert(crate::spill::SpillWriter::new(
                        schema,
                        "agg_partial_overflow",
                    )?);
                    write_overflow(writer, group_cols, aggr_input_cols)?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        } else {
            let ids = gbh.get_group_ids(&group_cols)?;
            gbh.adaptive_reserve_after_batch(rows_seen);
            ids
        };
        let n_groups = gbh.num_groups();
        for (i, acc) in accs.iter_mut().enumerate() {
            acc.ensure_capacity(n_groups);
            acc.add_input(&group_ids, &aggr_input_cols[i])?;
        }
        let table_bytes = if spill { gbh.heap_bytes() } else { 0 };
        settle_admitted(
            &mut reservation,
            table_bytes + grouped_heap_bytes(&accs),
            spill,
        )?;
    }

    let overflow = overflow
        .map(crate::spill::SpillWriter::finish)
        .transpose()?;
    Ok(PartialGroups {
        gbh,
        accs,
        reservation,
        overflow,
        columns,
    })
}

/// Writes evaluated keys and aggregate inputs to a partial's overflow file.
fn write_overflow(
    writer: &mut crate::spill::SpillWriter,
    group_cols: Vec<ArrayRef>,
    inputs: Vec<ArrayRef>,
) -> Result<(), ExecutionError> {
    if group_cols.first().is_none_or(|c| c.is_empty()) {
        return Ok(());
    }
    let batch = RecordBatch::try_new(
        writer.schema(),
        group_cols.into_iter().chain(inputs).collect(),
    )?;
    writer.write(&batch)?;
    Ok(())
}

// ===========================================================================
// SortExec
// ===========================================================================

/// In-memory sort operator.
#[derive(Debug)]
pub(crate) struct SortExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) order_by: Vec<SortExpr>,
    /// Pool the input collection reserves against. Phase M.3
    /// (2026-05-21): SortExec must collect-then-sort by nature
    /// (O(n log n) lexsort), but should fail fast on
    /// `ResourceExhausted` instead of OOM-killing the worker.
    /// Defaults to `UnboundedMemoryPool` so unit-test construction
    /// via struct literal stays a no-op.
    #[allow(dead_code)]
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

#[async_trait]
impl ExecutionPlan for SortExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let t_total = Instant::now();
        let stream = self.input.execute(partition).await?;
        let t_collect = Instant::now();
        // Under a memory cap the input may not fit: a pool refusal spills
        // sorted runs, merged here (#513). An input that fits takes the
        // in-memory sort below, as before.
        let (batches, reservation) = match crate::sort_spill::collect_or_spill(
            stream,
            Arc::clone(&self.memory_pool),
            "SortExec.input",
            &self.order_by,
        )
        .await?
        {
            crate::sort_spill::SortInput::InMemory {
                batches,
                reservation,
            } => (batches, reservation),
            crate::sort_spill::SortInput::Spilled { runs, schema } => {
                let merged = crate::sort_spill::merge_runs(
                    runs,
                    schema,
                    self.input.schema(),
                    self.order_by.clone(),
                    Arc::clone(&self.memory_pool),
                )
                .await?;
                return Ok(profile_stream("SortExec", partition, merged));
            }
        };
        let collect_ms = t_collect.elapsed().as_millis() as u64;
        let n_batches = batches.len();

        let Some(schema) = batches.first().map(RecordBatch::schema) else {
            let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.input.schema());
            tracing::info!(
                target: "arneb::profile",
                op = "SortExec.phases",
                partition,
                collect_ms,
                concat_ms = 0u64,
                sort_ms = 0u64,
                take_ms = 0u64,
                rows = 0u64,
                batches = 0u64,
                "SortExec phases (empty)"
            );
            return Ok(profile_stream(
                "SortExec",
                partition,
                stream_from_batches(arrow_schema, vec![]),
            ));
        };

        // The reservation covers the input plus the sort's workspace
        // (see `collect_or_spill`); the sorted batch keeps its share
        // until the output stream drops.
        let sorted =
            crate::sort_spill::sort_in_memory(&schema, batches, &self.order_by, reservation)?;
        tracing::info!(
            target: "arneb::profile",
            op = "SortExec.phases",
            partition,
            total_ms = t_total.elapsed().as_millis() as u64,
            collect_ms,
            concat_ms = sorted.concat_ms,
            sort_ms = sorted.sort_ms,
            take_ms = sorted.take_ms,
            rows = sorted.batch.num_rows() as u64,
            batches = n_batches as u64,
            pool_peak_bytes = self.memory_pool.reserved_peak(),
            "SortExec phases"
        );
        Ok(profile_stream(
            "SortExec",
            partition,
            crate::sort_spill::hold_reservation(
                stream_from_batches(schema, vec![sorted.batch]),
                sorted.reservation,
            ),
        ))
    }

    fn display_name(&self) -> &str {
        "SortExec"
    }
}

pub(crate) fn sort_indices(
    batch: &RecordBatch,
    order_by: &[SortExpr],
) -> Result<UInt32Array, ExecutionError> {
    let sort_columns = order_by
        .iter()
        .map(|sort| {
            Ok(arrow::compute::SortColumn {
                values: evaluate_sort_key(sort, batch)?,
                options: Some(sort_options(sort)),
            })
        })
        .collect::<Result<Vec<_>, ExecutionError>>()?;
    Ok(compute::lexsort_to_indices(&sort_columns, None)?)
}

// ===========================================================================
// LimitExec
// ===========================================================================

/// Applies LIMIT and OFFSET to the input.
#[derive(Debug)]
pub(crate) struct LimitExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) limit: Option<usize>,
    pub(crate) offset: Option<usize>,
}

#[async_trait]
impl ExecutionPlan for LimitExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        // Phase 3b.7c (2026-05-21): short-circuit streaming. Walk input
        // batches incrementally, advance past OFFSET rows, emit slices
        // covering up to LIMIT rows, then stop pulling. Previously this
        // collected the entire input + concat'd into one batch before
        // slicing — wasting ~640 MB for SF1-scale inputs on a 10-row
        // LIMIT query.
        let offset = self.offset.unwrap_or(0);
        let limit = self.limit;
        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.input.schema());
        let mut input = self.input.execute(partition).await?;

        let stream = async_stream::try_stream! {
            let mut skipped: usize = 0;
            let mut emitted: usize = 0;
            while let Some(batch_res) = futures::StreamExt::next(&mut input).await {
                let batch = batch_res.map_err(|e| {
                    ExecutionError::upstream("limit input stream", e)
                })?;
                let rows = batch.num_rows();
                if rows == 0 {
                    continue;
                }
                // Skip whole batches that fall entirely before OFFSET.
                if skipped + rows <= offset {
                    skipped += rows;
                    continue;
                }
                // Partial-skip within this batch if OFFSET lands mid-batch.
                let local_start = offset.saturating_sub(skipped);
                skipped += local_start;
                let available = rows - local_start;
                let take = match limit {
                    Some(lim) => available.min(lim - emitted),
                    None => available,
                };
                if take > 0 {
                    let sliced = batch.slice(local_start, take);
                    emitted += take;
                    yield sliced;
                }
                if let Some(lim) = limit {
                    if emitted >= lim {
                        break;
                    }
                }
            }
        };

        let out: SendableRecordBatchStream = Box::pin(LimitOutputStream {
            schema: arrow_schema,
            inner: Box::pin(stream),
        });
        Ok(profile_stream("LimitExec", partition, out))
    }

    fn display_name(&self) -> &str {
        "LimitExec"
    }
}

/// `RecordBatchStream` wrapper for `LimitExec`'s short-circuit stream.
struct LimitOutputStream {
    schema: Arc<Schema>,
    inner: Pin<Box<dyn futures::Stream<Item = Result<RecordBatch, ExecutionError>> + Send>>,
}

impl futures::Stream for LimitOutputStream {
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner
            .as_mut()
            .poll_next(cx)
            .map(|opt| opt.map(|res| res.map_err(arneb_common::error::ArnebError::Execution)))
    }
}

impl RecordBatchStream for LimitOutputStream {
    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

// ===========================================================================
// TopKExec
// ===========================================================================

/// ORDER BY ... LIMIT k without sorting, or holding, the whole input: only
/// the best k rows so far and the candidates since are kept (see
/// [`crate::topk::TopK`]). Comparison goes through Arrow's `RowConverter`,
/// which honours per-column asc/desc and nulls-first/last.
///
/// Planner emits this in place of `LimitExec(SortExec)` whenever
/// `limit.is_some()` and `offset.is_none()`.
#[derive(Debug)]
pub(crate) struct TopKExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) order_by: Vec<SortExpr>,
    /// Number of rows to keep. Zero skips the input entirely.
    pub(crate) fetch: usize,
    /// The held rows are reserved here.
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

#[async_trait]
impl ExecutionPlan for TopKExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.input.schema()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let empty = || {
            let schema = crate::datasource::column_info_to_arrow_schema(&self.schema());

            profile_stream("TopKExec", partition, stream_from_batches(schema, vec![]))
        };

        if self.fetch == 0 {
            return Ok(empty());
        }

        let started = Instant::now();
        let mut stream = self.input.execute(partition).await?;
        let reservation = crate::memory_pool::MemoryConsumer::new("TopKExec")
            .with_can_spill(false)
            .register(Arc::clone(&self.memory_pool));
        let mut topk = crate::topk::TopK::new(self.fetch, self.order_by.clone(), reservation);
        let mut n_rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| ExecutionError::upstream("TopKExec: stream error", e))?;
            n_rows += batch.num_rows();
            topk.push(batch)?;
        }
        let collect_ms = started.elapsed().as_millis() as u64;
        let Some(result) = topk.finish()? else {
            return Ok(empty());
        };
        tracing::info!(
            target: "arneb::profile",
            op = "TopKExec.phases",
            partition,
            total_ms = started.elapsed().as_millis() as u64,
            collect_ms,
            n_rows = n_rows as u64,
            k = result.num_rows() as u64,
            "TopKExec phases"
        );
        Ok(profile_stream(
            "TopKExec",
            partition,
            stream_from_batches(result.schema(), vec![result]),
        ))
    }

    fn display_name(&self) -> &str {
        "TopKExec"
    }
}

// ===========================================================================
// ExplainExec
// ===========================================================================

/// Produces the textual plan description as a single-column Utf8 batch.
///
/// In the default `EXPLAIN` form, only the static logical plan is
/// rendered. In `EXPLAIN ANALYZE` form (`analyze_inner = Some(_)`),
/// the inner physical plan is executed, the root output stream is
/// drained to count actual rows + measure wall time, and the plan
/// text is prefixed with an `Actual rows / wall-ms` summary line.
/// Inner per-operator stats can be enabled with the `--profile` CLI
/// flag (or `RUST_LOG=arneb::profile=info`) for now — embedding them
/// in the EXPLAIN output is a follow-up.
#[derive(Debug)]
pub(crate) struct ExplainExec {
    pub(crate) plan: LogicalPlan,
    /// `Some(physical)` when this came from `EXPLAIN ANALYZE`. The
    /// inner plan is executed once at `execute()` time and the root
    /// stream's row count is folded into the rendered output.
    pub(crate) analyze_inner: Option<Arc<dyn ExecutionPlan>>,
}

#[async_trait]
impl ExecutionPlan for ExplainExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "plan".to_string(),
            data_type: arneb_common::types::DataType::Utf8,
            nullable: false,
        }]
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let mut output = String::new();
        if let Some(inner) = &self.analyze_inner {
            let started = Instant::now();
            let mut stream = inner.execute(0).await?;
            let mut rows: u64 = 0;
            let mut batches: u64 = 0;
            while let Some(b) = stream.next().await {
                let batch = b.map_err(|e| {
                    ExecutionError::upstream("EXPLAIN ANALYZE: inner stream error", e)
                })?;
                rows = rows.saturating_add(batch.num_rows() as u64);
                batches = batches.saturating_add(1);
            }
            let elapsed_ms = started.elapsed().as_millis();
            output.push_str(&format!(
                "Actual: rows={rows}, batches={batches}, wall_ms={elapsed_ms}\n"
            ));
            output.push_str("---\n");
        }
        output.push_str(&format!("{}", self.plan));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "plan",
            ArrowDataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![output.as_str()]))],
        )?;
        Ok(stream_from_batches(schema, vec![batch]))
    }

    fn display_name(&self) -> &str {
        "ExplainExec"
    }
}

// ===========================================================================
// StreamingHashAggregateExec
// ===========================================================================

/// Fold-style aggregate for plans whose input is already partitioned by
/// one of the group-by columns. Runs of equal-key rows are contiguous
/// in the input stream, so we maintain ONE active group at a time and
/// flush it whenever the key changes — no hash table, no row-hashing,
/// O(group_by × aggregate_count) memory.
///
/// Mirrors Trino's `StreamingAggregationOperator`. Activated by the
/// physical planner when an `Aggregate` node's `group_by` contains a
/// column produced by an `AssignUniqueIdExec` somewhere in its input
/// subtree — the unique-id column is monotone non-decreasing within
/// each input partition (and equal-key rows are always contiguous,
/// even after hash-repartition), so streaming aggregation is sound.
///
/// Trade-off vs `HashAggregateExec`: zero hash overhead for the common
/// case where one group-by column is provably unique per source row
/// (LeftJoin × AssignUniqueId pattern from F-Perf11c). Used by Q21
/// after `CorrelatedExistsToLeftJoin` rewrites the SemiJoin{residual}
/// into a LEFT JOIN + Aggregate(BOOL_OR) form.
#[derive(Debug)]
pub(crate) struct StreamingHashAggregateExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) group_by: Vec<PlanExpr>,
    pub(crate) aggr_exprs: Vec<PlanExpr>,
    pub(crate) output_schema: Vec<ColumnInfo>,
    /// Index into `group_by` of the column that's provably unique per
    /// source row (typically the `__semi_rowid_N` column from
    /// `AssignUniqueIdExec`).
    pub(crate) unique_key_idx: usize,
    /// See [`SortExec::memory_pool`]. Phase M.3 (2026-05-21).
    #[allow(dead_code)]
    pub(crate) memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
}

#[async_trait]
impl ExecutionPlan for StreamingHashAggregateExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        crate::partitioning::Partitioning::UnknownPartitioning(1)
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        use arrow::array::Int64Array;
        use arrow::compute::take;

        let t_total = Instant::now();
        let stream = self.input.execute(0).await?;
        let t_collect = Instant::now();
        let (batches, _reservation) = collect_stream_pool_tracked(
            stream,
            Arc::clone(&self.memory_pool),
            "StreamingHashAggregateExec.input",
        )
        .await?;
        let collect_ms = t_collect.elapsed().as_millis() as u64;
        let n_input_batches = batches.len() as u64;
        let n_input_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

        let aggr_info: Vec<AggrInfo> = self
            .aggr_exprs
            .iter()
            .map(|e| match e {
                PlanExpr::Function {
                    name,
                    args,
                    distinct,
                    order_by,
                    ..
                } => {
                    let is_count_star =
                        args.is_empty() || args.iter().any(|a| matches!(a, PlanExpr::Wildcard));
                    Ok(AggrInfo::new(
                        name,
                        args,
                        order_by.as_deref().map(Vec::as_slice),
                        is_count_star,
                        *distinct,
                    ))
                }
                other => Err(ExecutionError::InvalidOperation(format!(
                    "expected aggregate function, got {other:?}"
                ))),
            })
            .collect::<Result<_, _>>()?;

        let num_group_cols = self.group_by.len();
        let num_aggr_cols = self.aggr_exprs.len();

        let mut accs: Vec<Box<dyn Accumulator>> = aggr_info
            .iter()
            .map(|info| {
                aggregate::create_accumulator(&info.name, info.is_count_star, info.distinct)
            })
            .collect::<Result<_, _>>()?;

        // For each completed group we record the (batch_idx, row_idx) of
        // its FIRST row — at the end, we use Arrow's `take` kernel to
        // materialise group_by output columns in bulk. This is the
        // critical perf win vs per-cell `extract_scalar`: 35 Utf8
        // `to_string()` allocations per group → 0.
        let mut group_first_rows_per_batch: Vec<Vec<u32>> = vec![Vec::new(); batches.len()];
        // Per-batch evaluated group_by + aggr-input columns, indexed by
        // batch_idx. We keep the group_by ArrayRefs so the final `take`
        // can run against them (the `Aggregate`'s `group_by` may be
        // computed expressions, not just direct Column refs).
        let mut group_cols_per_batch: Vec<Vec<ArrayRef>> = Vec::with_capacity(batches.len());

        // Per-aggregate output scalars (one per completed group). Aggr
        // outputs are typically tiny (Int64 / Float64 / Boolean) so the
        // ScalarValue path is fine here.
        let mut aggr_out: Vec<Vec<ScalarValue>> = vec![Vec::new(); num_aggr_cols];

        // Open-group state — (batch_idx, row_idx) of the open group's
        // first row, plus the key value for run detection.
        let mut open_group: Option<(usize, u32)> = None;
        let mut open_key: Option<i64> = None;

        for (batch_idx, batch) in batches.iter().enumerate() {
            if batch.num_rows() == 0 {
                group_cols_per_batch.push(Vec::new());
                continue;
            }
            let group_cols: Vec<ArrayRef> = self
                .group_by
                .iter()
                .map(|e| expression::evaluate(e, batch, None).and_then(|c| group_key_array(&c)))
                .collect::<Result<_, _>>()?;

            let aggr_input_cols: Vec<ArrayRef> = aggr_info
                .iter()
                .map(|info| {
                    if info.is_count_star {
                        count_star_input_array(&count_star_column(batch))
                    } else {
                        info.eval_arg(batch)
                            .and_then(|c| materialize_dictionary_array(&c))
                    }
                })
                .collect::<Result<_, _>>()?;

            // Typed access to the unique-key column. We require it to
            // be Int64 — `AssignUniqueIdExec` always emits Int64.
            let key_arr = group_cols[self.unique_key_idx]
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    ExecutionError::InvalidOperation(
                        "StreamingHashAggregateExec: unique key must be Int64".to_string(),
                    )
                })?;

            let n = batch.num_rows();
            let mut run_start = 0usize;
            while run_start < n {
                let key_at_start = key_arr.value(run_start);

                let new_group = match open_key {
                    Some(k) => k != key_at_start,
                    None => true,
                };

                if new_group && open_group.is_some() {
                    // Flush previous group's accumulators.
                    for (i, acc) in accs.iter_mut().enumerate() {
                        aggr_out[i].push(acc.evaluate()?);
                        acc.reset();
                    }
                }

                if new_group {
                    open_group = Some((batch_idx, run_start as u32));
                    open_key = Some(key_at_start);
                    group_first_rows_per_batch[batch_idx].push(run_start as u32);
                }

                // Find the run end (where the key changes within this batch).
                let mut run_end = run_start + 1;
                while run_end < n && key_arr.value(run_end) == key_at_start {
                    run_end += 1;
                }

                // Feed accumulators with the run's slice.
                let run_len = run_end - run_start;
                for (i, acc) in accs.iter_mut().enumerate() {
                    let slice = aggr_input_cols[i].slice(run_start, run_len);
                    acc.update_batch(&slice)?;
                }

                run_start = run_end;
            }

            group_cols_per_batch.push(group_cols);
        }

        // Flush the final open group, if any.
        if open_group.is_some() {
            for (i, acc) in accs.iter_mut().enumerate() {
                aggr_out[i].push(acc.evaluate()?);
            }
        }

        // Materialise group_by output columns using Arrow's `take`
        // kernel: for each input batch, take the rows we recorded as
        // group boundaries; then concat across batches.
        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.output_schema);
        let num_groups: usize = group_first_rows_per_batch.iter().map(|v| v.len()).sum();

        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_group_cols + num_aggr_cols);

        // `gc_idx` indexes both the per-batch column slice and the output schema;
        // `enumerate` on either side doesn't simplify, so we drive by index here.
        #[allow(clippy::needless_range_loop)]
        for gc_idx in 0..num_group_cols {
            let mut per_batch_taken: Vec<ArrayRef> = Vec::with_capacity(batches.len());
            for (batch_idx, indices) in group_first_rows_per_batch.iter().enumerate() {
                if indices.is_empty() {
                    continue;
                }
                let idx_arr = arrow::array::UInt32Array::from(indices.clone());
                let col = &group_cols_per_batch[batch_idx][gc_idx];
                let taken = take(col.as_ref(), &idx_arr, None)?;
                per_batch_taken.push(taken);
            }
            // concat all per-batch taken arrays into one.
            let col = if per_batch_taken.is_empty() {
                arrow::array::new_empty_array(arrow_schema.field(gc_idx).data_type())
            } else if per_batch_taken.len() == 1 {
                per_batch_taken.into_iter().next().unwrap()
            } else {
                let refs: Vec<&dyn arrow::array::Array> =
                    per_batch_taken.iter().map(|a| a.as_ref()).collect();
                arrow::compute::concat(&refs)?
            };
            columns.push(col);
        }

        // Aggregate outputs are small per-group ScalarValues — convert
        // via `scalars_to_array`, typed by the declared output column so an
        // all-NULL aggregate column stays typed.
        for (i, col_vals) in aggr_out.iter().enumerate() {
            let data_type = arrow_schema.field(num_group_cols + i).data_type();
            columns.push(scalars_to_array(col_vals, data_type)?);
        }

        let out_batch = if num_groups == 0 {
            let empty_cols: Vec<ArrayRef> = arrow_schema
                .fields()
                .iter()
                .map(|f| arrow::array::new_empty_array(f.data_type()))
                .collect();
            RecordBatch::try_new(arrow_schema.clone(), empty_cols)?
        } else {
            RecordBatch::try_new(arrow_schema.clone(), columns)?
        };

        tracing::info!(
            target: "arneb::profile",
            op = "StreamingHashAggregateExec.phases",
            total_ms = t_total.elapsed().as_millis() as u64,
            collect_ms,
            input_batches = n_input_batches,
            input_rows = n_input_rows,
            n_groups = num_groups as u64,
            "StreamingHashAggregateExec phases"
        );
        Ok(profile_stream(
            "StreamingHashAggregateExec",
            0,
            stream_from_batches(arrow_schema, vec![out_batch]),
        ))
    }

    fn display_name(&self) -> &str {
        "StreamingHashAggregateExec"
    }
}

// ===========================================================================
// AssignUniqueIdExec
// ===========================================================================

/// Appends a monotonically increasing Int64 column to each batch. The
/// counter is shared across all partitions via `Arc<AtomicI64>`, so even
/// when the input is multi-partitioned every emitted row gets a globally
/// unique id (starting at 0, monotonically per call to `execute`).
///
/// Trino's `AssignUniqueIdOperator` encodes `(stageId<<54 |
/// partitionId<<40 | rowId)` to avoid contention across drivers. For a
/// single-coordinator arneb we use a plain `AtomicI64` — Relaxed loads
/// on the hot path keep the per-batch overhead negligible (the alloc of
/// the new Int64 array dominates).
#[derive(Debug)]
pub(crate) struct AssignUniqueIdExec {
    pub(crate) input: Arc<dyn ExecutionPlan>,
    pub(crate) id_column: String,
    pub(crate) counter: Arc<std::sync::atomic::AtomicI64>,
}

impl AssignUniqueIdExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, id_column: String) -> Self {
        Self {
            input,
            id_column,
            counter: Arc::new(std::sync::atomic::AtomicI64::new(0)),
        }
    }
}

#[async_trait]
impl ExecutionPlan for AssignUniqueIdExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        let mut s = self.input.schema();
        s.push(ColumnInfo {
            name: self.id_column.clone(),
            data_type: arneb_common::types::DataType::Int64,
            nullable: false,
        });
        s
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        // Stateless append; inherit partitioning.
        self.input.output_partitioning()
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        // Output = input columns followed by the appended unique-id column.
        // A dynamic-filter target is always an input column; pass it through
        // unchanged (the appended id column at `input.width` is never targeted).
        if target_index < self.input.schema().len() {
            self.input.inject_dynamic_filter(filter, target_index);
        }
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        false
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        use arrow::array::Int64Array;
        use std::sync::atomic::Ordering;

        let input_stream = self.input.execute(partition).await?;
        let input_schema = input_stream.schema();
        let id_name = self.id_column.clone();
        let counter = self.counter.clone();

        // Build the output Arrow schema once (input cols + id col).
        let mut fields: Vec<Field> = input_schema
            .fields()
            .iter()
            .map(|f| (**f).clone())
            .collect();
        fields.push(Field::new(&id_name, ArrowDataType::Int64, false));
        let out_schema = Arc::new(Schema::new(fields));
        let out_schema_for_stream = out_schema.clone();

        Ok(Box::pin(FilterMapStream::new(
            input_stream,
            out_schema_for_stream,
            move |batch| {
                let n = batch.num_rows();
                if n == 0 {
                    // Preserve empty batch but with the appended column.
                    let empty_ids = Int64Array::from(Vec::<i64>::new());
                    let mut cols: Vec<ArrayRef> = (0..batch.num_columns())
                        .map(|i| batch.column(i).clone())
                        .collect();
                    cols.push(Arc::new(empty_ids));
                    let out = RecordBatch::try_new(out_schema.clone(), cols)?;
                    return Ok(Some(out));
                }
                // Reserve a contiguous [start, start+n) range. Relaxed
                // is fine here — we don't synchronize with anything
                // beyond "different batches get different ranges".
                let start = counter.fetch_add(n as i64, Ordering::Relaxed);
                let ids: Vec<i64> = (start..start + n as i64).collect();
                let id_arr = Int64Array::from(ids);
                let mut cols: Vec<ArrayRef> = (0..batch.num_columns())
                    .map(|i| batch.column(i).clone())
                    .collect();
                cols.push(Arc::new(id_arr));
                let out = RecordBatch::try_new(out_schema.clone(), cols)?;
                Ok(Some(out))
            },
        )))
    }

    fn display_name(&self) -> &str {
        "AssignUniqueIdExec"
    }
}

// ===========================================================================
// Stream adapters
// ===========================================================================

/// A stream that applies a mapping function to each batch from an input stream.
pub(crate) struct MapStream<F> {
    input: SendableRecordBatchStream,
    schema: arrow::datatypes::SchemaRef,
    map_fn: F,
}

impl<F> MapStream<F>
where
    F: FnMut(RecordBatch) -> Result<RecordBatch, ExecutionError> + Send + Unpin,
{
    pub(crate) fn new(
        input: SendableRecordBatchStream,
        schema: arrow::datatypes::SchemaRef,
        map_fn: F,
    ) -> Self {
        Self {
            input,
            schema,
            map_fn,
        }
    }
}

impl<F> Stream for MapStream<F>
where
    F: FnMut(RecordBatch) -> Result<RecordBatch, ExecutionError> + Send + Unpin,
{
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.input).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                let result = (self.map_fn)(batch).map_err(arneb_common::error::ArnebError::from);
                Poll::Ready(Some(result))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F> RecordBatchStream for MapStream<F>
where
    F: FnMut(RecordBatch) -> Result<RecordBatch, ExecutionError> + Send + Unpin,
{
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

/// A stream that applies a filter-map function (returning `Option<RecordBatch>`)
/// to each input batch, skipping `None` results.
struct FilterMapStream<F> {
    input: SendableRecordBatchStream,
    schema: arrow::datatypes::SchemaRef,
    map_fn: F,
}

impl<F> FilterMapStream<F>
where
    F: FnMut(RecordBatch) -> Result<Option<RecordBatch>, ExecutionError> + Send + Unpin,
{
    fn new(
        input: SendableRecordBatchStream,
        schema: arrow::datatypes::SchemaRef,
        map_fn: F,
    ) -> Self {
        Self {
            input,
            schema,
            map_fn,
        }
    }
}

impl<F> Stream for FilterMapStream<F>
where
    F: FnMut(RecordBatch) -> Result<Option<RecordBatch>, ExecutionError> + Send + Unpin,
{
    type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match Pin::new(&mut self.input).poll_next(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    match (self.map_fn)(batch) {
                        Ok(Some(result)) => {
                            return Poll::Ready(Some(Ok(result)));
                        }
                        Ok(None) => {
                            // Skip this batch, try next
                            continue;
                        }
                        Err(e) => {
                            return Poll::Ready(Some(Err(arneb_common::error::ArnebError::from(
                                e,
                            ))));
                        }
                    }
                }
                Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<F> RecordBatchStream for FilterMapStream<F>
where
    F: FnMut(RecordBatch) -> Result<Option<RecordBatch>, ExecutionError> + Send + Unpin,
{
    fn schema(&self) -> arrow::datatypes::SchemaRef {
        self.schema.clone()
    }
}

// ===========================================================================
// Helpers
// ===========================================================================

pub(crate) fn extract_scalar(arr: &ArrayRef, index: usize) -> Result<ScalarValue, ExecutionError> {
    #[cfg(test)]
    EXTRACT_SCALAR_CALLS.with(|c| c.set(c.get() + 1));
    if matches!(arr.data_type(), ArrowDataType::Dictionary(_, _)) {
        let materialized = materialize_dictionary_array(arr)?;
        return extract_scalar(&materialized, index);
    }

    // A `NullArray` has no validity buffer, so `is_null` is false for it.
    if arr.data_type().is_null() || arr.is_null(index) {
        return Ok(ScalarValue::Null);
    }
    crate::aggregate::scalar_from_array(arr, index)
}

pub(crate) fn materialize_dictionary_array(arr: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    match arr.data_type() {
        ArrowDataType::Dictionary(_, value_type) => {
            compute::cast(arr, value_type.as_ref()).map_err(ExecutionError::from)
        }
        _ => Ok(arr.clone()),
    }
}

fn group_key_array(arr: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    if !dict_probe_build_enabled() {
        return materialize_dictionary_array(arr);
    }
    dictionary_values_for_group_key(arr)
}

/// The array `count(*)` counts the rows of: any column works, since a
/// `count(*)` accumulator counts length, not values. A zero-column batch
/// (the input of `SELECT count(*)`, a bare `OneRow`) still has a row
/// count, so it gets a null array of that length.
fn count_star_column(batch: &RecordBatch) -> ArrayRef {
    if batch.num_columns() == 0 {
        arrow::array::new_null_array(&ArrowDataType::Null, batch.num_rows())
    } else {
        batch.column(0).clone()
    }
}

fn count_star_input_array(arr: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    if dict_probe_build_enabled() {
        Ok(arr.clone())
    } else {
        materialize_dictionary_array(arr)
    }
}

fn dictionary_values_for_group_key(arr: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    match arr.data_type() {
        ArrowDataType::Dictionary(key_type, _) if key_type.as_ref() == &ArrowDataType::UInt32 => {
            let dict = arr
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .ok_or_else(|| {
                    ExecutionError::InvalidOperation(
                        "dictionary group key had UInt32 type but failed downcast".to_string(),
                    )
                })?;
            compute::take(dict.values().as_ref(), dict.keys(), None).map_err(ExecutionError::from)
        }
        ArrowDataType::Dictionary(_, _) => materialize_dictionary_array(arr),
        _ => Ok(arr.clone()),
    }
}

/// Materialize a column of [`ScalarValue`]s as an Arrow array of
/// `data_type` — the column's *declared* output type.
///
/// `data_type` matters when the column carries no non-NULL value (an
/// aggregate over empty input, a group whose inputs are all NULL, an
/// all-NULL group key): the result is a typed all-NULL array rather than
/// an untyped `NullArray`, which `RecordBatch::try_new` would reject
/// against the declared schema ("expected Int64 but found Null").
/// Non-NULL values keep the type they carry; hot types take a direct
/// builder path, everything else goes through [`expression::scalar_to_array`].
pub(crate) fn scalars_to_array(
    values: &[ScalarValue],
    data_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    // `ScalarValue` has no 8- or 16-bit integer: TINYINT and SMALLINT
    // values travel as Int32 and narrow back to the declared type here. A
    // value out of the type's range is an error, never a silent NULL.
    if matches!(data_type, ArrowDataType::Int8 | ArrowDataType::Int16) {
        let wide = scalars_to_array(values, &ArrowDataType::Int32)?;
        let options = arrow::compute::CastOptions {
            safe: false,
            ..Default::default()
        };
        return Ok(arrow::compute::cast_with_options(
            &wide, data_type, &options,
        )?);
    }
    let first_type = values.iter().find(|v| !matches!(v, ScalarValue::Null));
    match first_type {
        None => Ok(array::new_null_array(data_type, values.len())),
        Some(ScalarValue::Int32(_)) => {
            let arr: Int32Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Int32(n) => Some(*n),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Int64(_)) => {
            let arr: Int64Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Int64(n) => Some(*n),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Float32(_)) => {
            let arr: Float32Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Float32(n) => Some(*n),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Float64(_)) => {
            let arr: Float64Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Float64(n) => Some(*n),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Utf8(_)) => {
            let arr: StringArray = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Utf8(s) => Some(s.as_str()),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Boolean(_)) => {
            let arr: BooleanArray = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Boolean(b) => Some(*b),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Date32(_)) => {
            let arr: Date32Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Date32(n) => Some(*n),
                    ScalarValue::Null => None,
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr))
        }
        Some(ScalarValue::Decimal128 {
            precision, scale, ..
        }) => {
            let arr: array::Decimal128Array = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Decimal128 { value, .. } => Some(*value),
                    _ => None,
                })
                .collect();
            Ok(Arc::new(arr.with_precision_and_scale(*precision, *scale)?))
        }
        // Timestamp / Binary / ...: build per value and concatenate. Only
        // small per-group aggregate outputs (MIN / MAX results) and rare
        // generic group keys reach this arm.
        // There is no ScalarValue -> array builder for these types, so each
        // value becomes a 1-row array; NULL slots take the declared type.
        Some(_) => {
            let parts: Vec<ArrayRef> = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Null => Ok(array::new_null_array(data_type, 1)),
                    v => expression::scalar_to_array(v, 1),
                })
                .collect::<Result<_, _>>()?;
            let refs: Vec<&dyn Array> = parts.iter().map(|a| a.as_ref()).collect();
            compute::concat(&refs).map_err(ExecutionError::from)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasource::InMemoryDataSource;
    use arneb_common::stream::collect_stream;
    use arneb_common::types::DataType;
    use arrow::array::AsArray;
    use arrow::datatypes;

    #[test]
    fn strided_partition_count_covers_without_overlap() {
        // Default (0, 1) reads every partition.
        assert_eq!(strided_partition_count(4, 0, 1), 4);
        // 2 tasks over 4 partitions: each owns 2, disjoint {0,2} / {1,3}.
        assert_eq!(strided_partition_count(4, 0, 2), 2);
        assert_eq!(strided_partition_count(4, 1, 2), 2);
        // 2 tasks over 5: 3 ({0,2,4}) + 2 ({1,3}).
        assert_eq!(strided_partition_count(5, 0, 2), 3);
        assert_eq!(strided_partition_count(5, 1, 2), 2);
        // A task index past the partition count owns nothing.
        assert_eq!(strided_partition_count(2, 3, 4), 0);
        // Coverage invariant: across all task indices, every partition is
        // owned exactly once (sum == n) — no row dropped or double-read.
        for (n, m) in [(10usize, 3usize), (7, 4), (8, 8), (3, 5), (0, 2)] {
            let total: usize = (0..m).map(|t| strided_partition_count(n, t, m)).sum();
            assert_eq!(total, n, "stride coverage failed for n={n} m={m}");
        }
    }

    fn make_test_source() -> Arc<dyn DataSource> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("name", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["alice", "bob", "carol"])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .unwrap();
        Arc::new(InMemoryDataSource::new(
            vec![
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
            ],
            vec![batch],
        ))
    }

    #[test]
    fn extract_scalar_reads_a_null_array() {
        let arr = arrow::array::new_null_array(&ArrowDataType::Null, 2);
        assert_eq!(extract_scalar(&arr, 1).unwrap(), ScalarValue::Null);
    }

    #[test]
    fn extract_scalar_supports_date32() {
        // TPC-H Q3 groups by a date column; before this fix the aggregate
        // operator failed with "cannot extract scalar from type Date32".
        let arr: ArrayRef = Arc::new(Date32Array::from(vec![Some(19000), None, Some(19500)]));
        assert_eq!(extract_scalar(&arr, 0).unwrap(), ScalarValue::Date32(19000));
        assert_eq!(extract_scalar(&arr, 1).unwrap(), ScalarValue::Null);
        assert_eq!(extract_scalar(&arr, 2).unwrap(), ScalarValue::Date32(19500));
    }

    #[test]
    fn scalars_to_array_supports_decimal128() {
        let dec = |value| ScalarValue::Decimal128 {
            value,
            precision: 38,
            scale: 2,
        };
        let arr = scalars_to_array(
            &[dec(150), ScalarValue::Null, dec(-5)],
            &ArrowDataType::Decimal128(38, 2),
        )
        .unwrap();
        assert_eq!(arr.data_type(), &ArrowDataType::Decimal128(38, 2));
        let arr = arr.as_primitive::<datatypes::Decimal128Type>();
        assert_eq!(arr.value(0), 150);
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2), -5);
    }

    #[test]
    fn extract_scalar_supports_decimal_and_timestamp() {
        let dec: ArrayRef = Arc::new(
            arrow::array::Decimal128Array::from(vec![Some(150), None])
                .with_precision_and_scale(15, 2)
                .unwrap(),
        );
        assert_eq!(
            extract_scalar(&dec, 0).unwrap(),
            ScalarValue::Decimal128 {
                value: 150,
                precision: 15,
                scale: 2,
            }
        );
        assert_eq!(extract_scalar(&dec, 1).unwrap(), ScalarValue::Null);
        let ts: ArrayRef = Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![7]));
        assert_eq!(
            extract_scalar(&ts, 0).unwrap(),
            ScalarValue::Timestamp {
                value: 7,
                unit: arneb_common::types::TimeUnit::Microsecond,
                timezone: None,
            }
        );
    }

    #[test]
    fn scalars_to_array_supports_date32() {
        let values = vec![
            ScalarValue::Date32(19000),
            ScalarValue::Null,
            ScalarValue::Date32(19500),
        ];
        let arr = scalars_to_array(&values, &ArrowDataType::Date32).unwrap();
        let date_arr = arr.as_primitive::<datatypes::Date32Type>();
        assert_eq!(date_arr.value(0), 19000);
        assert!(date_arr.is_null(1));
        assert_eq!(date_arr.value(2), 19500);
    }

    /// INTEGER scalars narrow to a requested TINYINT/SMALLINT column (the
    /// scalars carry small integers as INTEGER); out of range is an error.
    #[test]
    fn scalars_to_array_narrows_to_small_integers() {
        let values = vec![ScalarValue::Int32(-7), ScalarValue::Null];
        let arr = scalars_to_array(&values, &ArrowDataType::Int16).unwrap();
        assert_eq!(arr.data_type(), &ArrowDataType::Int16);
        assert_eq!(arr.as_primitive::<datatypes::Int16Type>().value(0), -7);
        assert!(arr.is_null(1));
        let arr = scalars_to_array(&values, &ArrowDataType::Int8).unwrap();
        assert_eq!(arr.data_type(), &ArrowDataType::Int8);
        assert!(scalars_to_array(&[ScalarValue::Int32(1 << 20)], &ArrowDataType::Int16).is_err());
    }

    /// exec-memory-accounting 4.5: a batch decoded from one IPC message body
    /// is sized at the body, not at the body once per column.
    #[test]
    fn record_batch_bytes_counts_an_ipc_body_once() {
        use arrow::ipc::reader::StreamReader;
        use arrow::ipc::writer::StreamWriter;
        let n = 100_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("b", ArrowDataType::Int64, false),
            Field::new("c", ArrowDataType::Int64, false),
            Field::new("d", ArrowDataType::Int64, false),
        ]));
        let col = || Arc::new(Int64Array::from_iter_values(0..n)) as arrow::array::ArrayRef;
        let batch = RecordBatch::try_new(schema.clone(), vec![col(), col(), col(), col()]).unwrap();
        let mut buf = Vec::new();
        {
            let mut w = StreamWriter::try_new(&mut buf, &schema).unwrap();
            w.write(&batch).unwrap();
            w.finish().unwrap();
        }
        let decoded = StreamReader::try_new(std::io::Cursor::new(buf), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        // Every decoded column is a slice of one message body: counting
        // capacity per column used to report ~4x the body here (13.0 MB for
        // 3.2 MB of data), the SemiJoinExec.probe_left over-count on q20.
        let original = record_batch_bytes(&batch);
        let decoded = record_batch_bytes(&decoded);
        assert!(
            decoded <= original + original / 10,
            "decoded {decoded} B vs original {original} B"
        );
    }

    #[tokio::test]
    async fn scan_exec() {
        let source = make_test_source();
        let scan = ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        };
        let stream = scan.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    /// Records the `ScanContext` each `scan` call receives.
    #[derive(Debug)]
    struct ContextRecordingSource {
        inner: Arc<dyn DataSource>,
        seen: std::sync::Mutex<Vec<ScanContext>>,
    }

    #[async_trait]
    impl DataSource for ContextRecordingSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.inner.schema()
        }

        async fn scan(
            &self,
            ctx: &ScanContext,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            self.seen.lock().unwrap().push(ctx.clone());
            self.inner.scan(ctx, partition).await
        }
    }

    #[tokio::test]
    async fn scan_marks_where_dynamic_filters_start() {
        let source = Arc::new(ContextRecordingSource {
            inner: make_test_source(),
            seen: Default::default(),
        });
        let static_filter = PlanExpr::IsNotNull {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "id".to_string(),
                span: None,
            }),
            span: None,
        };
        let scan = ScanExec {
            source: source.clone(),
            _table_name: "test".to_string(),
            scan_context: ScanContext::default().with_filters(vec![static_filter]),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        };
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();
        scan.inject_dynamic_filter(
            PlanExpr::InList {
                expr: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                }),
                list: vec![PlanExpr::Literal {
                    value: ScalarValue::Int32(2),
                    span: None,
                }],
                negated: false,
                span: None,
            },
            0,
        );
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();

        let seen = source.seen.lock().unwrap();
        assert_eq!(seen[0].filters.len(), 1);
        assert_eq!(seen[0].dynamic_filters_start, None, "no dynamic filter yet");
        assert_eq!(seen[1].filters.len(), 2);
        assert_eq!(
            seen[1].dynamic_filters_start,
            Some(1),
            "boundary points at the first dynamic conjunct"
        );
    }

    #[tokio::test]
    async fn scan_task_owning_no_partition_yields_nothing() {
        // 1-partition source, 2 scan tasks: task 0 reads it, task 1 owns
        // nothing but is still executed.
        let scan = |index| ScanExec {
            source: make_test_source(),
            _table_name: "test".to_string(),
            scan_context: ScanContext::default().with_projection(vec![1]),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: index,
            scan_task_count: 2,
        };
        let owner = collect_stream(scan(0).execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(owner.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        let idle = scan(1);
        assert_eq!(idle.output_partitioning().partition_count(), 0);
        let stream = idle.execute(0).await.unwrap();
        assert_eq!(stream.schema().fields().len(), 1);
        assert!(collect_stream(stream).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn filter_exec() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let filter = FilterExec {
            input: scan,
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                }),
                op: ast::BinaryOp::Gt,
                right: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int32(1),
                    span: None,
                }),
                span: None,
            },
        };
        let stream = filter.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[tokio::test]
    async fn projection_exec() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let proj = ProjectionExec {
            input: scan,
            exprs: vec![PlanExpr::Column {
                index: 1,
                name: "name".to_string(),
                span: None,
            }],
            output_schema: vec![ColumnInfo {
                name: "name".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            }],
        };
        let stream = proj.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_columns(), 1);
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "alice");
    }

    #[tokio::test]
    async fn assign_unique_id_appends_int64_column() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let assign = AssignUniqueIdExec::new(scan, "__rowid".to_string());

        // Schema appends one column.
        let schema = assign.schema();
        assert_eq!(schema.len(), 4);
        assert_eq!(schema[3].name, "__rowid");
        assert_eq!(schema[3].data_type, DataType::Int64);
        assert!(!schema[3].nullable);

        let stream = assign.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 4);
        assert_eq!(batches[0].num_rows(), 3);

        let ids = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 0);
        assert_eq!(ids.value(1), 1);
        assert_eq!(ids.value(2), 2);
    }

    #[tokio::test]
    async fn assign_unique_id_counter_unique_across_executes() {
        // Two consecutive execute() calls must yield disjoint id ranges
        // since the counter is shared across partitions/calls.
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let assign = AssignUniqueIdExec::new(scan, "id".to_string());

        let s1 = assign.execute(0).await.unwrap();
        let b1 = collect_stream(s1).await.unwrap();
        let s2 = assign.execute(0).await.unwrap();
        let b2 = collect_stream(s2).await.unwrap();

        let ids1 = b1[0]
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ids2 = b2[0]
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids1.value(0), 0);
        assert_eq!(ids2.value(0), 3);
        assert_eq!(ids2.value(2), 5);
    }

    #[tokio::test]
    async fn topk_opens_input_only_for_positive_fetch() {
        use crate::test_support::CountingSource;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let mut topk = TopKExec {
            input: Arc::new(CountingSource {
                batches: vec![],
                execute_count: calls.clone(),
            }),
            order_by: vec![],
            fetch: 0,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let stream = topk.execute(0).await.unwrap();
        assert!(collect_stream(stream).await.unwrap().is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        topk.fetch = 1;
        let stream = topk.execute(0).await.unwrap();
        assert!(collect_stream(stream).await.unwrap().is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn limit_exec() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let limit = LimitExec {
            input: scan,
            limit: Some(2),
            offset: None,
        };
        let stream = limit.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 2);
    }

    #[tokio::test]
    async fn limit_with_offset() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let limit = LimitExec {
            input: scan,
            limit: Some(1),
            offset: Some(1),
        };
        let stream = limit.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 2);
    }

    #[tokio::test]
    async fn sort_exec() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let sort = SortExec {
            input: scan,
            order_by: vec![SortExpr {
                expr: PlanExpr::Column {
                    index: 0,
                    name: "id".to_string(),
                    span: None,
                },
                asc: false,
                nulls_first: false,
            }],
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };
        let stream = sort.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.value(0), 3);
        assert_eq!(ids.value(1), 2);
        assert_eq!(ids.value(2), 1);
    }

    #[tokio::test]
    async fn aggregate_no_grouping() {
        let source = make_test_source();
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "test".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let agg = HashAggregateExec {
            input: scan,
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
            output_schema: vec![
                ColumnInfo {
                    name: "count".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
                ColumnInfo {
                    name: "sum".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: std::sync::Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };
        let stream = agg.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(count.value(0), 3);
        let sum = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(sum.value(0), 600);
    }

    #[tokio::test]
    async fn partial_sum_sum_final_matches_single_phase_sum_sum() {
        let input_columns = vec![
            ColumnInfo {
                name: "o_year".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "case_volume".to_string(),
                data_type: DataType::Float64,
                nullable: false,
            },
            ColumnInfo {
                name: "volume".to_string(),
                data_type: DataType::Float64,
                nullable: false,
            },
        ];
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("o_year", ArrowDataType::Int32, false),
            Field::new("case_volume", ArrowDataType::Float64, false),
            Field::new("volume", ArrowDataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int32Array::from(vec![
                    1993, 1994, 1993, 1995, 1994, 1993, 1995, 1994,
                ])),
                Arc::new(Float64Array::from(vec![
                    10.0, 0.0, 2.5, 7.0, 1.0, 0.0, 3.0, 4.0,
                ])),
                Arc::new(Float64Array::from(vec![
                    10.0, 20.0, 5.0, 7.0, 2.0, 8.0, 3.0, 4.0,
                ])),
            ],
        )
        .unwrap();
        let partial_schema = vec![
            input_columns[0].clone(),
            ColumnInfo {
                name: "partial_num".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            },
            ColumnInfo {
                name: "partial_den".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            },
        ];
        let group_by = vec![PlanExpr::Column {
            index: 0,
            name: "o_year".to_string(),
            span: None,
        }];
        let partial_aggr_exprs = vec![
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "case_volume".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![PlanExpr::Column {
                    index: 2,
                    name: "volume".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            },
        ];
        let final_aggr_exprs = vec![
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "partial_num".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![PlanExpr::Column {
                    index: 2,
                    name: "partial_den".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            },
        ];

        fn scan_for(columns: Vec<ColumnInfo>, batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
            Arc::new(ScanExec {
                source: Arc::new(InMemoryDataSource::new(columns, batches)),
                _table_name: "q08_agg_test".to_string(),
                scan_context: ScanContext::default(),
                dynamic_filters: Default::default(),
                dynamic_filters_consumed: Vec::new(),
                dynamic_filter_collector: None,
                dynamic_filtering_enabled: false,
                dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
                scan_task_index: 0,
                scan_task_count: 1,
            })
        }

        let make_agg = |input: Arc<dyn ExecutionPlan>,
                        aggr_exprs: Vec<PlanExpr>,
                        output_schema: Vec<ColumnInfo>| {
            HashAggregateExec {
                input,
                group_by: group_by.clone(),
                aggr_exprs,
                output_schema,
                output_order: None,
                estimated_groups: None,
                memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
            }
        };

        let single_stream = make_agg(
            scan_for(input_columns.clone(), vec![batch.clone()]),
            partial_aggr_exprs.clone(),
            partial_schema.clone(),
        )
        .execute(0)
        .await
        .unwrap();
        let single = collect_stream(single_stream).await.unwrap();

        let left_partial_stream = make_agg(
            scan_for(input_columns.clone(), vec![batch.slice(0, 4)]),
            partial_aggr_exprs.clone(),
            partial_schema.clone(),
        )
        .execute(0)
        .await
        .unwrap();
        let mut partials = collect_stream(left_partial_stream).await.unwrap();
        let right_partial_stream = make_agg(
            scan_for(input_columns, vec![batch.slice(4, 4)]),
            partial_aggr_exprs,
            partial_schema.clone(),
        )
        .execute(0)
        .await
        .unwrap();
        partials.extend(collect_stream(right_partial_stream).await.unwrap());

        let final_stream = make_agg(
            scan_for(partial_schema.clone(), partials),
            final_aggr_exprs,
            partial_schema,
        )
        .execute(0)
        .await
        .unwrap();
        let final_batches = collect_stream(final_stream).await.unwrap();

        fn to_map(batches: &[RecordBatch]) -> std::collections::BTreeMap<i32, (f64, f64)> {
            let mut out = std::collections::BTreeMap::new();
            for batch in batches {
                let years = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let nums = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                let dens = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    out.insert(years.value(row), (nums.value(row), dens.value(row)));
                }
            }
            out
        }

        let single = to_map(&single);
        let final_map = to_map(&final_batches);
        assert_eq!(single.len(), final_map.len());
        for (year, (single_num, single_den)) in single {
            let (final_num, final_den) = final_map.get(&year).copied().unwrap();
            assert!((single_num - final_num).abs() <= 1e-9);
            assert!((single_den - final_den).abs() <= 1e-9);
        }
    }

    #[tokio::test]
    async fn aggregate_dictionary_group_key_canonicalizes_values_across_batches() {
        fn scan_for(batches: Vec<RecordBatch>) -> Arc<dyn ExecutionPlan> {
            Arc::new(ScanExec {
                source: Arc::new(InMemoryDataSource::new(
                    vec![ColumnInfo {
                        name: "s_name".to_string(),
                        data_type: DataType::Utf8,
                        nullable: false,
                    }],
                    batches,
                )),
                _table_name: "supplier_names".to_string(),
                scan_context: ScanContext::default(),
                dynamic_filters: Default::default(),
                dynamic_filters_consumed: Vec::new(),
                dynamic_filter_collector: None,
                dynamic_filtering_enabled: false,
                dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
                scan_task_index: 0,
                scan_task_count: 1,
            })
        }

        fn make_agg(input: Arc<dyn ExecutionPlan>) -> HashAggregateExec {
            HashAggregateExec {
                input,
                group_by: vec![PlanExpr::Column {
                    index: 0,
                    name: "s_name".to_string(),
                    span: None,
                }],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "COUNT".to_string(),
                    args: vec![],
                    distinct: false,
                    span: None,
                }],
                output_schema: vec![
                    ColumnInfo {
                        name: "s_name".to_string(),
                        data_type: DataType::Utf8,
                        nullable: false,
                    },
                    ColumnInfo {
                        name: "cnt".to_string(),
                        data_type: DataType::Int64,
                        nullable: false,
                    },
                ],
                output_order: None,
                estimated_groups: None,
                memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
            }
        }

        fn result_map(batches: &[RecordBatch]) -> std::collections::BTreeMap<String, i64> {
            let mut out = std::collections::BTreeMap::new();
            for batch in batches {
                let names = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let counts = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    out.insert(names.value(row).to_string(), counts.value(row));
                }
            }
            out
        }

        let dict_schema = Arc::new(Schema::new(vec![Field::new(
            "s_name",
            ArrowDataType::Dictionary(
                Box::new(ArrowDataType::UInt32),
                Box::new(ArrowDataType::Utf8),
            ),
            false,
        )]));
        let dict_batch_1 = RecordBatch::try_new(
            dict_schema.clone(),
            vec![Arc::new(
                DictionaryArray::<UInt32Type>::try_new(
                    UInt32Array::from(vec![0, 1, 0]),
                    Arc::new(StringArray::from(vec!["Alice", "Bob"])) as ArrayRef,
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let dict_batch_2 = RecordBatch::try_new(
            dict_schema,
            vec![Arc::new(
                DictionaryArray::<UInt32Type>::try_new(
                    UInt32Array::from(vec![0, 1, 0]),
                    Arc::new(StringArray::from(vec!["Bob", "Carol"])) as ArrayRef,
                )
                .unwrap(),
            )],
        )
        .unwrap();

        let plain_schema = Arc::new(Schema::new(vec![Field::new(
            "s_name",
            ArrowDataType::Utf8,
            false,
        )]));
        let plain_batch_1 = RecordBatch::try_new(
            plain_schema.clone(),
            vec![Arc::new(StringArray::from(vec!["Alice", "Bob", "Alice"]))],
        )
        .unwrap();
        let plain_batch_2 = RecordBatch::try_new(
            plain_schema,
            vec![Arc::new(StringArray::from(vec!["Bob", "Carol", "Bob"]))],
        )
        .unwrap();

        set_dict_probe_build_for_test(Some(true));
        let dict_stream = make_agg(scan_for(vec![dict_batch_1, dict_batch_2]))
            .execute(0)
            .await
            .unwrap();
        let dict_result = collect_stream(dict_stream).await.unwrap();
        set_dict_probe_build_for_test(None);

        let plain_stream = make_agg(scan_for(vec![plain_batch_1, plain_batch_2]))
            .execute(0)
            .await
            .unwrap();
        let plain_result = collect_stream(plain_stream).await.unwrap();

        assert_eq!(result_map(&dict_result), result_map(&plain_result));
        assert_eq!(
            result_map(&dict_result),
            std::collections::BTreeMap::from([
                ("Alice".to_string(), 2),
                ("Bob".to_string(), 3),
                ("Carol".to_string(), 1),
            ])
        );
    }

    #[tokio::test]
    async fn hash_partitioned_grouped_final_matches_single_gather() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int32, false),
            Field::new("partial_v", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![
                    0, 1, 2, 3, 4, 5, 0, 1, 2, 3, 4, 5, 100, 101, 102, 103,
                ])),
                Arc::new(Int64Array::from(vec![
                    1, 10, 100, 1000, 7, 8, 2, 20, 200, 2000, 70, 80, 5, 6, 7, 8,
                ])),
            ],
        )
        .unwrap();
        let columns = vec![
            ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "partial_v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let group_by = vec![PlanExpr::Column {
            index: 0,
            name: "k".to_string(),
            span: None,
        }];
        let aggr_exprs = vec![PlanExpr::Function {
            order_by: None,
            name: "SUM".to_string(),
            args: vec![PlanExpr::Column {
                index: 1,
                name: "partial_v".to_string(),
                span: None,
            }],
            distinct: false,
            span: None,
        }];
        let output_schema = vec![
            ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "sum_v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let make_scan = || -> Arc<dyn ExecutionPlan> {
            Arc::new(ScanExec {
                source: Arc::new(InMemoryDataSource::new(
                    columns.clone(),
                    vec![batch.clone()],
                )),
                _table_name: "partials".to_string(),
                scan_context: ScanContext::default(),
                dynamic_filters: Default::default(),
                dynamic_filters_consumed: Vec::new(),
                dynamic_filter_collector: None,
                dynamic_filtering_enabled: false,
                dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
                scan_task_index: 0,
                scan_task_count: 1,
            })
        };
        let make_agg = |input: Arc<dyn ExecutionPlan>| HashAggregateExec {
            input,
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            output_schema: output_schema.clone(),
            output_order: None,
            estimated_groups: None,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let single_stream = make_agg(make_scan()).execute(0).await.unwrap();
        let single = collect_stream(single_stream).await.unwrap();

        let repartitioned: Arc<dyn ExecutionPlan> = Arc::new(crate::RepartitionExec::new(
            make_scan(),
            crate::partitioning::Partitioning::Hash(group_by.clone(), 4),
        ));
        let hash_stream = make_agg(repartitioned).execute(0).await.unwrap();
        let hash_partitioned = collect_stream(hash_stream).await.unwrap();

        fn to_map(batches: &[RecordBatch]) -> std::collections::BTreeMap<i32, i64> {
            let mut out = std::collections::BTreeMap::new();
            for batch in batches {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let vals = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    out.insert(keys.value(row), vals.value(row));
                }
            }
            out
        }

        assert_eq!(to_map(&hash_partitioned), to_map(&single));
    }

    #[derive(Debug)]
    struct PartitionedBatchInput {
        columns: Vec<ColumnInfo>,
        batches: Vec<Vec<RecordBatch>>,
        partitioning: crate::partitioning::Partitioning,
    }

    #[async_trait]
    impl ExecutionPlan for PartitionedBatchInput {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.columns.clone()
        }

        fn output_partitioning(&self) -> crate::partitioning::Partitioning {
            self.partitioning.clone()
        }

        async fn execute(
            &self,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            let batches = self.batches.get(partition).cloned().ok_or_else(|| {
                ExecutionError::InvalidOperation(format!("partition {partition} out of range"))
            })?;
            let arrow_schema = crate::datasource::column_info_to_arrow_schema(&self.columns);
            Ok(stream_from_batches(arrow_schema, batches))
        }

        fn display_name(&self) -> &str {
            "PartitionedBatchInput"
        }
    }

    #[tokio::test]
    async fn hash_partitioned_batch_aware_merges_duplicate_groups_across_partitions() {
        let columns = vec![
            ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int32, false),
            Field::new("v", ArrowDataType::Int64, false),
        ]));
        let batch = |keys: Vec<i32>, vals: Vec<i64>| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(keys)),
                    Arc::new(Int64Array::from(vals)),
                ],
            )
            .unwrap()
        };
        let partitioned_batches = vec![
            vec![
                batch(vec![1, 2, 1], vec![10, 20, 30]),
                batch(vec![3, 1], vec![300, 40]),
            ],
            vec![
                batch(vec![1, 2], vec![50, 25]),
                batch(vec![3, 2], vec![350, 35]),
            ],
            vec![
                batch(vec![4, 1], vec![400, 60]),
                batch(vec![4, 3], vec![450, 375]),
            ],
        ];
        let single_batches = partitioned_batches
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        let group_by = vec![PlanExpr::Column {
            index: 0,
            name: "k".to_string(),
            span: None,
        }];
        let value_col = || PlanExpr::Column {
            index: 1,
            name: "v".to_string(),
            span: None,
        };
        let aggr_exprs = vec![
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![value_col()],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "COUNT".to_string(),
                args: vec![value_col()],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "AVG".to_string(),
                args: vec![value_col()],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "MIN".to_string(),
                args: vec![value_col()],
                distinct: false,
                span: None,
            },
            PlanExpr::Function {
                order_by: None,
                name: "MAX".to_string(),
                args: vec![value_col()],
                distinct: false,
                span: None,
            },
        ];
        let output_schema = vec![
            ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "sum_v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "count_v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "avg_v".to_string(),
                data_type: DataType::Float64,
                nullable: true,
            },
            ColumnInfo {
                name: "min_v".to_string(),
                data_type: DataType::Int64,
                nullable: true,
            },
            ColumnInfo {
                name: "max_v".to_string(),
                data_type: DataType::Int64,
                nullable: true,
            },
        ];
        let make_agg = |input: Arc<dyn ExecutionPlan>| HashAggregateExec {
            input,
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            output_schema: output_schema.clone(),
            output_order: None,
            estimated_groups: None,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let pfa_input: Arc<dyn ExecutionPlan> = Arc::new(PartitionedBatchInput {
            columns: columns.clone(),
            batches: partitioned_batches,
            partitioning: crate::partitioning::Partitioning::Hash(group_by.clone(), 3),
        });
        let single_input: Arc<dyn ExecutionPlan> = Arc::new(PartitionedBatchInput {
            columns,
            batches: vec![single_batches],
            partitioning: crate::partitioning::Partitioning::UnknownPartitioning(1),
        });

        let pfa = collect_stream(make_agg(pfa_input).execute(0).await.unwrap())
            .await
            .unwrap();
        let single = collect_stream(make_agg(single_input).execute(0).await.unwrap())
            .await
            .unwrap();

        fn results(
            batches: &[RecordBatch],
        ) -> std::collections::BTreeMap<i32, (i64, i64, u64, i64, i64)> {
            let mut out = std::collections::BTreeMap::new();
            for batch in batches {
                let keys = batch.column(0).as_primitive::<datatypes::Int32Type>();
                let sums = batch.column(1).as_primitive::<datatypes::Int64Type>();
                let counts = batch.column(2).as_primitive::<datatypes::Int64Type>();
                let avgs = batch.column(3).as_primitive::<datatypes::Float64Type>();
                let mins = batch.column(4).as_primitive::<datatypes::Int64Type>();
                let maxes = batch.column(5).as_primitive::<datatypes::Int64Type>();
                for row in 0..batch.num_rows() {
                    let prior = out.insert(
                        keys.value(row),
                        (
                            sums.value(row),
                            counts.value(row),
                            avgs.value(row).to_bits(),
                            mins.value(row),
                            maxes.value(row),
                        ),
                    );
                    assert!(
                        prior.is_none(),
                        "duplicate group key {} in aggregate output",
                        keys.value(row)
                    );
                }
            }
            out
        }

        assert_eq!(results(&pfa), results(&single));
    }

    #[tokio::test]
    async fn hash_partitioned_batch_aware_preserves_interleaved_arithmetic_aggregate_order() {
        let columns = vec![
            ColumnInfo {
                name: "k1".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "k2".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "a".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "b".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("k1", ArrowDataType::Int32, false),
            Field::new("k2", ArrowDataType::Int32, false),
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("b", ArrowDataType::Int64, false),
        ]));
        let batch = |k1: Vec<i32>, k2: Vec<i32>, a: Vec<i64>, b: Vec<i64>| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(k1)),
                    Arc::new(Int32Array::from(k2)),
                    Arc::new(Int64Array::from(a)),
                    Arc::new(Int64Array::from(b)),
                ],
            )
            .unwrap()
        };
        let partitioned_batches = vec![
            vec![batch(
                vec![1, 1, 2],
                vec![10, 10, 20],
                vec![2, 3, 4],
                vec![5, 7, 11],
            )],
            vec![batch(vec![1, 3], vec![10, 30], vec![5, 6], vec![13, 17])],
            vec![batch(vec![2, 3], vec![20, 30], vec![7, 8], vec![19, 23])],
        ];
        let single_batches = partitioned_batches
            .iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        let group_by = vec![
            PlanExpr::Column {
                index: 0,
                name: "k1".to_string(),
                span: None,
            },
            PlanExpr::Column {
                index: 1,
                name: "k2".to_string(),
                span: None,
            },
        ];
        let aggr_exprs = vec![PlanExpr::Function {
            order_by: None,
            name: "SUM".to_string(),
            args: vec![PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 2,
                    name: "a".to_string(),
                    span: None,
                }),
                op: arneb_sql_parser::ast::BinaryOp::Multiply,
                right: Box::new(PlanExpr::Column {
                    index: 3,
                    name: "b".to_string(),
                    span: None,
                }),
                span: None,
            }],
            distinct: false,
            span: None,
        }];
        let output_schema = vec![
            ColumnInfo {
                name: "k1".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "revenue".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "k2".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ];
        let make_agg = |input: Arc<dyn ExecutionPlan>| HashAggregateExec {
            input,
            group_by: group_by.clone(),
            aggr_exprs: aggr_exprs.clone(),
            output_schema: output_schema.clone(),
            output_order: Some(vec![
                AggregateOutputColumn::Group(0),
                AggregateOutputColumn::Aggregate(0),
                AggregateOutputColumn::Group(1),
            ]),
            estimated_groups: None,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let pfa_input: Arc<dyn ExecutionPlan> = Arc::new(PartitionedBatchInput {
            columns: columns.clone(),
            batches: partitioned_batches,
            partitioning: crate::partitioning::Partitioning::Hash(group_by.clone(), 3),
        });
        let single_input: Arc<dyn ExecutionPlan> = Arc::new(PartitionedBatchInput {
            columns,
            batches: vec![single_batches],
            partitioning: crate::partitioning::Partitioning::UnknownPartitioning(1),
        });

        let pfa = collect_stream(make_agg(pfa_input).execute(0).await.unwrap())
            .await
            .unwrap();
        let single = collect_stream(make_agg(single_input).execute(0).await.unwrap())
            .await
            .unwrap();

        fn schema_names(batch: &RecordBatch) -> Vec<String> {
            batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        }

        fn results(batches: &[RecordBatch]) -> std::collections::BTreeMap<(i32, i32), i64> {
            let mut out = std::collections::BTreeMap::new();
            for batch in batches {
                assert_eq!(schema_names(batch), vec!["k1", "revenue", "k2"]);
                let k1 = batch.column(0).as_primitive::<datatypes::Int32Type>();
                let sums = batch.column(1).as_primitive::<datatypes::Int64Type>();
                let k2 = batch.column(2).as_primitive::<datatypes::Int32Type>();
                for row in 0..batch.num_rows() {
                    let prior = out.insert((k1.value(row), k2.value(row)), sums.value(row));
                    assert!(
                        prior.is_none(),
                        "duplicate group key ({}, {}) in aggregate output",
                        k1.value(row),
                        k2.value(row)
                    );
                }
            }
            out
        }

        assert_eq!(results(&pfa), results(&single));
        assert_eq!(
            results(&pfa),
            std::collections::BTreeMap::from([((1, 10), 96), ((2, 20), 177), ((3, 30), 286)])
        );
    }

    /// Regression for PB-003: `COUNT(DISTINCT ...)` must deduplicate
    /// before counting. Historically the `distinct` flag was dropped
    /// on the way from `PlanExpr::Function` into the accumulator, so
    /// this test counted 6 (total rows) instead of 3 (distinct keys).
    #[tokio::test]
    async fn count_distinct_groups_deduplicates() {
        // Two groups (k=0 / k=1), each with six rows where the
        // distinct cardinality of `v` is 3 (values 10, 20, 30 appear
        // twice each). COUNT(v) would return 6 for each group;
        // COUNT(DISTINCT v) must return 3.
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", ArrowDataType::Int32, false),
            Field::new("v", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1])),
                Arc::new(Int64Array::from(vec![
                    10, 20, 10, 30, 20, 30, 10, 20, 10, 30, 20, 30,
                ])),
            ],
        )
        .unwrap();
        let source: Arc<dyn DataSource> = Arc::new(InMemoryDataSource::new(
            vec![
                ColumnInfo {
                    name: "k".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "v".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            vec![batch],
        ));

        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let agg = HashAggregateExec {
            input: scan,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "k".to_string(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".to_string(),
                    span: None,
                }],
                distinct: true,
                span: None,
            }],
            output_schema: vec![
                ColumnInfo {
                    name: "k".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "cnt".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: std::sync::Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let stream = agg.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
        let counts = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        // Both groups must produce 3 distinct values.
        for i in 0..counts.len() {
            assert_eq!(counts.value(i), 3, "row {i} should see 3 distinct values");
        }
    }

    /// exec-memory-accounting D3: the batch-aware grouping path reserves its
    /// growing group state against the pool and, without spill, fails fast
    /// (ResourceExhausted) under a tight pool — instead of growing untracked
    /// into the worker OOM-kill observed on q18 SF30. (With the default
    /// Unbounded pool the reservation never fails, so the existing aggregate
    /// tests are unaffected.) With spill the same aggregate degrades
    /// instead: its grace partitions are split until each fits its bound
    /// (#513), and every group comes back.
    #[tokio::test]
    async fn hash_aggregate_group_state_fails_fast_under_tight_pool() {
        let _reset = AggSpillGuard;
        set_agg_spill_for_test(Some(false));
        match hash_aggregate_under_a_256_byte_pool().await {
            Err(ExecutionError::ResourceExhausted(_)) => {}
            Err(other) => panic!("expected ResourceExhausted, got {other:?}"),
            Ok(_) => panic!("expected ResourceExhausted under a tight pool, got Ok (no fail-fast)"),
        }
        set_agg_spill_for_test(Some(true));
        let batches = hash_aggregate_under_a_256_byte_pool()
            .await
            .unwrap_or_else(|e| panic!("with spill: {e:?}"));
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 2000);
    }

    /// `SELECT k, COUNT(v) FROM t GROUP BY k` over 2000 keys with a 256 B pool.
    async fn hash_aggregate_under_a_256_byte_pool() -> Result<Vec<RecordBatch>, ExecutionError> {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        let k: Vec<i32> = (0..2000).collect();
        let v: Vec<i64> = vec![1; 2000];
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow::array::Int32Array::from(k)),
                Arc::new(arrow::array::Int64Array::from(v)),
            ],
        )
        .unwrap();
        let source: Arc<dyn DataSource> = Arc::new(InMemoryDataSource::new(
            vec![
                ColumnInfo {
                    name: "k".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "v".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            vec![batch],
        ));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        // 256 B limit ≪ 2000 groups' state → try_resize fails on the first batch.
        let tiny_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256));
        let agg = HashAggregateExec {
            input: scan,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "k".to_string(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            output_schema: vec![
                ColumnInfo {
                    name: "k".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                },
                ColumnInfo {
                    name: "cnt".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: tiny_pool,
        };
        match agg.execute(0).await {
            Ok(stream) => collect_stream(stream).await.map_err(|e| match e {
                arneb_common::error::ArnebError::Execution(e) => e,
                other => ExecutionError::InvalidOperation(other.to_string()),
            }),
            Err(e) => Err(e),
        }
    }

    /// Builds `SELECT k, COUNT(v), SUM(v) FROM t GROUP BY k` over `batches`
    /// of (k INT, v BIGINT) with the given pool.
    fn count_sum_by_key(
        batches: Vec<Vec<i32>>,
        pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ) -> HashAggregateExec {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        let batches = batches
            .into_iter()
            .map(|keys| {
                let v: Vec<i64> = keys.iter().map(|&k| i64::from(k)).collect();
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::Int32Array::from(keys)),
                        Arc::new(arrow::array::Int64Array::from(v)),
                    ],
                )
                .unwrap()
            })
            .collect();
        let col = |name: &str, data_type| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: false,
        };
        let source: Arc<dyn DataSource> = Arc::new(InMemoryDataSource::new(
            vec![col("k", DataType::Int32), col("v", DataType::Int64)],
            batches,
        ));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let v = || PlanExpr::Column {
            index: 1,
            name: "v".to_string(),
            span: None,
        };
        let agg = |name: &str| PlanExpr::Function {
            order_by: None,
            name: name.to_string(),
            args: vec![v()],
            distinct: false,
            span: None,
        };
        HashAggregateExec {
            input: scan,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "k".to_string(),
                span: None,
            }],
            aggr_exprs: vec![agg("COUNT"), agg("SUM")],
            output_schema: vec![
                col("k", DataType::Int32),
                col("cnt", DataType::Int64),
                col("sum", DataType::Int64),
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: pool,
        }
    }

    /// (k, count, sum) per group, sorted by k.
    async fn count_sum_rows(
        agg: &HashAggregateExec,
    ) -> Result<Vec<(i32, i64, i64)>, ExecutionError> {
        let batches = collect_stream(agg.execute(0).await?)
            .await
            .map_err(|e| match e {
                arneb_common::error::ArnebError::Execution(e) => e,
                other => ExecutionError::InvalidOperation(other.to_string()),
            })?;
        let mut rows = Vec::new();
        for b in &batches {
            let k = b.column(0).as_primitive::<datatypes::Int32Type>();
            let c = b.column(1).as_primitive::<datatypes::Int64Type>();
            let s = b.column(2).as_primitive::<datatypes::Int64Type>();
            for i in 0..b.num_rows() {
                rows.push((k.value(i), c.value(i), s.value(i)));
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }

    /// Clears the thread's aggregation-spill override on drop.
    struct AggSpillGuard;
    impl Drop for AggSpillGuard {
        fn drop(&mut self) {
            set_agg_spill_for_test(None);
        }
    }

    /// Aggregate spill is on unless `ARNEB_AGG_SPILL` turns it off. At TPC-DS
    /// SF30 it is what lets q78 finish, and an aggregate that fits in the pool
    /// never spills, so leaving it on costs nothing elsewhere.
    #[test]
    fn agg_spill_is_on_when_the_variable_is_unset() {
        assert!(agg_spill_from_env(None));
    }

    #[test]
    fn agg_spill_stays_on_for_every_on_spelling() {
        for v in ["1", "true", "TRUE", "yes", "YES", "on", "ON"] {
            assert!(agg_spill_from_env(Some(v)), "{v}");
        }
    }

    /// The opt-out: every spelling of "off" turns it off, not only `0`, so a
    /// deployment that set `ARNEB_AGG_SPILL=false` keeps spill off.
    #[test]
    fn agg_spill_turns_off_for_every_off_spelling() {
        for v in ["0", "false", "FALSE", "no", "NO", "off", "OFF"] {
            assert!(!agg_spill_from_env(Some(v)), "{v}");
        }
    }

    /// The spellings are read the way the server reads its other switches:
    /// trimmed and in any case, so `True` or ` 0` mean what they say.
    #[test]
    fn agg_spill_reads_spellings_trimmed_and_in_any_case() {
        for v in ["True", "On", "Yes", " 1", "yes ", "\ton"] {
            assert!(agg_spill_from_env(Some(v)), "{v:?}");
        }
        for v in ["False", "Off", "No", " 0", "no ", "\tOFF"] {
            assert!(!agg_spill_from_env(Some(v)), "{v:?}");
        }
    }

    /// A value that is no spelling at all (a typo) keeps the default
    /// instead of silently turning spill off; reading it warns (below).
    #[test]
    fn agg_spill_keeps_the_default_for_an_unrecognized_value() {
        for v in ["flase", "2", "enable", "disabled", "n"] {
            assert!(agg_spill_from_env(Some(v)), "{v:?}");
        }
    }

    /// An empty value turns spill off, as it did before spellings were
    /// widened and as the other execution switches read it
    /// (`ARNEB_COMPACT_SEMI_NE`, `ARNEB_PARTITIONED_SEMI_JOIN`), so a
    /// deployment with `ARNEB_AGG_SPILL: ""` keeps spill off on upgrade.
    #[test]
    fn agg_spill_turns_off_for_an_empty_value() {
        for v in ["", " ", "\t"] {
            assert!(!agg_spill_from_env(Some(v)), "{v:?}");
        }
    }

    /// Captures this thread's `arneb::config` log lines.
    #[derive(Clone, Default)]
    struct ConfigLog(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for ConfigLog {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl ConfigLog {
        fn install(&self) -> tracing::subscriber::DefaultGuard {
            let writer = self.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::new("arneb::config=info"))
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish();
            tracing::subscriber::set_default(subscriber)
        }

        fn warnings(&self) -> Vec<String> {
            let buf = self.0.lock().unwrap();
            String::from_utf8_lossy(&buf)
                .lines()
                .filter(|line| line.contains("WARN"))
                .map(str::to_string)
                .collect()
        }
    }

    /// Reading a value that is neither an on nor an off spelling warns on
    /// `arneb::config`, naming the value, so a typo such as `flase` is not
    /// silent; spill keeps its default.
    #[test]
    fn agg_spill_warns_naming_an_unrecognized_value() {
        for v in ["flase", "disabled", "2"] {
            let log = ConfigLog::default();
            let _guard = log.install();
            assert!(read_agg_spill_env(Some(v)), "{v:?}");
            let warnings = log.warnings();
            assert_eq!(warnings.len(), 1, "{v:?}: {warnings:?}");
            assert!(warnings[0].contains("ARNEB_AGG_SPILL"), "{warnings:?}");
            assert!(warnings[0].contains(v), "{v:?}: {warnings:?}");
        }
    }

    /// Unset, empty, or any on or off spelling reads without a warning.
    #[test]
    fn agg_spill_reads_spellings_and_unset_without_a_warning() {
        let cases = [
            (None, true),
            (Some(""), false),
            (Some(" TRUE "), true),
            (Some("off"), false),
            (Some("0"), false),
            (Some("Yes"), true),
        ];
        for (v, expected) in cases {
            let log = ConfigLog::default();
            let _guard = log.install();
            assert_eq!(read_agg_spill_env(v), expected, "{v:?}");
            assert_eq!(log.warnings(), Vec::<String>::new(), "{v:?}");
        }
    }

    /// The gate the operator consults has the same default: with no override
    /// and the variable unset, aggregate spill is on.
    #[test]
    fn agg_spill_gate_defaults_on_without_the_variable() {
        if std::env::var_os("ARNEB_AGG_SPILL").is_some() {
            return; // a value was chosen; the spelling tests cover it
        }
        set_agg_spill_for_test(None);
        assert!(agg_spill_enabled());
    }

    /// With nothing set, an aggregate whose state outgrows a small pool spills
    /// and returns every group once with the right totals, instead of failing
    /// with out-of-memory.
    #[tokio::test]
    async fn aggregate_over_a_small_pool_spills_by_default() {
        if std::env::var_os("ARNEB_AGG_SPILL").is_some() {
            return; // a value was chosen; the default is not under test
        }
        set_agg_spill_for_test(None);
        let _reset = AggSpillGuard;
        let n = 20_000;
        let batches = vec![(0..n).rev().collect::<Vec<i32>>(), (0..n).collect()];
        let expected: Vec<(i32, i64, i64)> = (0..n).map(|k| (k, 2, 2 * i64::from(k))).collect();
        // Far below the ~0.5 MB the 20 000 groups need in memory.
        let tight = count_sum_by_key(
            batches,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024)),
        );
        assert_eq!(count_sum_rows(&tight).await.unwrap(), expected);
    }

    /// With aggregation spill enabled, a GROUP BY whose state fits in the
    /// pool must aggregate in memory: on TPC-DS SF30 the always-spill path
    /// made q22/q67/q97 3-4x slower although none of them needed to spill.
    /// Spill writes are refused on this thread, so any spill fails the query.
    #[tokio::test]
    async fn agg_spill_on_does_not_spill_when_the_state_fits() {
        set_agg_spill_for_test(Some(true));
        let _reset = AggSpillGuard;
        let _no_spill = crate::spill::forbid_spill_writes_for_test();
        let keys: Vec<i32> = (0..2000).collect();
        let agg = count_sum_by_key(
            vec![keys.clone(), keys],
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        );
        let rows = count_sum_rows(&agg)
            .await
            .expect("an aggregate that fits in memory must not need to spill");
        assert_eq!(rows.len(), 2000);
        assert!(rows
            .iter()
            .all(|&(k, c, s)| c == 2 && s == 2 * i64::from(k)));
    }

    /// With aggregation spill enabled and a pool too small for the whole
    /// group state, the aggregate spills and still returns every group
    /// once with the right totals. Keys recur across the point where the
    /// pool runs out, arrive in reverse order, and one batch is repeated.
    #[tokio::test]
    async fn agg_spill_on_spills_under_pressure_with_correct_totals() {
        set_agg_spill_for_test(Some(true));
        let _reset = AggSpillGuard;
        let n = 20_000;
        let first: Vec<i32> = (0..n / 2).collect();
        let reversed: Vec<i32> = (0..n).rev().collect();
        let all: Vec<i32> = (0..n).collect();
        let batches = vec![first, reversed, all.clone(), all];
        let expected: Vec<(i32, i64, i64)> = (0..n)
            .map(|k| {
                let c = if k < n / 2 { 4 } else { 3 };
                (k, c, c * i64::from(k))
            })
            .collect();

        let unbounded = count_sum_by_key(
            batches.clone(),
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        );
        assert_eq!(count_sum_rows(&unbounded).await.unwrap(), expected);

        // Far below the ~0.5 MB the 20 000 groups need in memory.
        let tight = count_sum_by_key(
            batches,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024)),
        );
        assert_eq!(count_sum_rows(&tight).await.unwrap(), expected);
    }

    /// Under pressure the groups admitted before it stay resident and are found
    /// through the group table, not through per-row `ScalarValue` keys (on q78
    /// SF30 those keys and their map held ~9 GiB outside the memory pool).
    #[tokio::test]
    async fn agg_spill_under_pressure_builds_no_per_row_scalar_keys() {
        set_agg_spill_for_test(Some(true));
        let _reset = AggSpillGuard;
        let n = 20_000;
        // 100 groups fit in the pool; the next batch does not.
        let batches = vec![
            (0..100).collect::<Vec<i32>>(),
            (0..n).rev().collect(),
            (0..n).collect(),
        ];
        let unbounded = count_sum_by_key(
            batches.clone(),
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        );
        let expected = count_sum_rows(&unbounded).await.unwrap();

        let tight = count_sum_by_key(
            batches,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024)),
        );
        EXTRACT_SCALAR_CALLS.with(|c| c.set(0));
        assert_eq!(count_sum_rows(&tight).await.unwrap(), expected);
        assert_eq!(EXTRACT_SCALAR_CALLS.with(|c| c.get()), 0);
    }

    /// Counts heap bytes allocated and freed on the current thread, so a test can
    /// compare an operator's real heap high-water mark with what it reserved.
    struct ThreadHeapCounter;
    thread_local! {
        static THREAD_HEAP: std::cell::Cell<(isize, isize)> = const { std::cell::Cell::new((0, 0)) };
    }
    fn thread_heap_add(delta: isize) {
        let _ = THREAD_HEAP.try_with(|c| {
            let (cur, peak) = c.get();
            let cur = cur + delta;
            c.set((cur, peak.max(cur)));
        });
    }
    #[allow(unsafe_code)]
    unsafe impl std::alloc::GlobalAlloc for ThreadHeapCounter {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            thread_heap_add(layout.size() as isize);
            unsafe { std::alloc::System.alloc(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            thread_heap_add(-(layout.size() as isize));
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(
            &self,
            ptr: *mut u8,
            layout: std::alloc::Layout,
            new_size: usize,
        ) -> *mut u8 {
            thread_heap_add(new_size as isize - layout.size() as isize);
            unsafe { std::alloc::System.realloc(ptr, layout, new_size) }
        }
    }
    #[global_allocator]
    static THREAD_HEAP_COUNTER: ThreadHeapCounter = ThreadHeapCounter;

    /// The aggregate's real heap high-water mark stays within its memory
    /// reservation plus the output it returns: group state is accounted at its
    /// real size, and output is not built through an untracked full copy of every
    /// group (q78 SF30: state ~2-4x its estimate, plus ~5.6 GiB of output scalars).
    #[tokio::test]
    async fn aggregate_heap_stays_within_its_reservation() {
        set_agg_spill_for_test(Some(false));
        let _reset = AggSpillGuard;
        let n = 200_000;
        let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(1 << 40));
        let agg = count_sum_by_key(vec![(0..n).collect(), (0..n).rev().collect()], pool.clone());

        let base = THREAD_HEAP.with(|c| {
            let (cur, _) = c.get();
            c.set((cur, cur));
            cur
        });
        let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
        let heap_peak = (THREAD_HEAP.with(|c| c.get().1) - base) as usize;
        let output: usize = batches
            .iter()
            .map(crate::memory_pool::batch_memory_size)
            .sum();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            n as usize
        );

        let reserved = crate::memory_pool::MemoryPool::reserved_peak(&*pool);
        assert!(
            heap_peak <= reserved * 3 / 2 + output + (1 << 20),
            "heap peak {heap_peak} B vs reserved peak {reserved} B + output {output} B"
        );
    }

    /// Aggregate output comes in batches of at most 8192 rows.
    #[tokio::test]
    async fn aggregate_output_is_batched() {
        set_agg_spill_for_test(Some(false));
        let _reset = AggSpillGuard;
        let n = 20_000;
        let agg = count_sum_by_key(
            vec![(0..n).collect()],
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        );
        let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            n as usize
        );
        assert!(
            batches.iter().all(|b| b.num_rows() <= 8192),
            "{:?}",
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>()
        );
    }

    /// Builds `SELECT k, MAX(s) FROM t GROUP BY k` over `batches` of
    /// (k INT, s VARCHAR) with the given pool. A group's MAX keeps a copy of
    /// its longest-sorting string, so its state grows with the strings it
    /// sees, not only with the number of groups.
    fn max_string_by_key(
        batches: Vec<(Vec<i32>, Vec<String>)>,
        pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ) -> HashAggregateExec {
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
            arrow::datatypes::Field::new("s", arrow::datatypes::DataType::Utf8, false),
        ]));
        let batches = batches
            .into_iter()
            .map(|(keys, strings)| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::Int32Array::from(keys)),
                        Arc::new(arrow::array::StringArray::from(strings)),
                    ],
                )
                .unwrap()
            })
            .collect();
        let col = |name: &str, data_type, nullable| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable,
        };
        let source: Arc<dyn DataSource> = Arc::new(InMemoryDataSource::new(
            vec![
                col("k", DataType::Int32, false),
                col("s", DataType::Utf8, false),
            ],
            batches,
        ));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        HashAggregateExec {
            input: scan,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "k".to_string(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "MAX".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "s".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            output_schema: vec![
                col("k", DataType::Int32, false),
                col("mx", DataType::Utf8, true),
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: pool,
        }
    }

    /// (k, MAX(s)) per group, sorted by k.
    async fn max_string_rows(
        agg: &HashAggregateExec,
    ) -> Result<Vec<(i32, String)>, ExecutionError> {
        let batches = collect_stream(agg.execute(0).await?)
            .await
            .map_err(|e| match e {
                arneb_common::error::ArnebError::Execution(e) => e,
                other => ExecutionError::InvalidOperation(other.to_string()),
            })?;
        let mut rows = Vec::new();
        for b in &batches {
            let k = b.column(0).as_primitive::<datatypes::Int32Type>();
            let s = b.column(1).as_string::<i32>();
            for i in 0..b.num_rows() {
                rows.push((k.value(i), s.value(i).to_string()));
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }

    /// Resets this thread's heap high-water mark and returns the current
    /// heap level, the base for [`heap_peak_since`].
    fn heap_mark() -> isize {
        THREAD_HEAP.with(|c| {
            let (cur, _) = c.get();
            c.set((cur, cur));
            cur
        })
    }

    fn heap_peak_since(base: isize) -> usize {
        (THREAD_HEAP.with(|c| c.get().1) - base).max(0) as usize
    }

    /// With spill on, a batch whose rows grow group state by more than its
    /// new groups suggest (here 200 new groups, each with a 1000-byte MAX
    /// string, against a 64 KiB pool) must spill, not fail the query.
    #[tokio::test]
    async fn agg_spill_spills_a_batch_that_grows_state_beyond_its_new_groups() {
        set_agg_spill_for_test(Some(true));
        let _reset = AggSpillGuard;
        let long = |k: i32| format!("{k:05}{}", "x".repeat(995));
        let batches = vec![
            ((0..100).collect::<Vec<i32>>(), vec!["a".to_string(); 100]),
            ((100..300).collect(), (100..300).map(long).collect()),
        ];
        let expected = max_string_rows(&max_string_by_key(
            batches.clone(),
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        ))
        .await
        .unwrap();
        let tight = max_string_by_key(
            batches,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024)),
        );
        assert_eq!(max_string_rows(&tight).await.unwrap(), expected);
    }

    /// Heap peak, reserved peak and output bytes of `GROUP BY k` over
    /// `n` distinct keys (1 000, then all `n` twice) with spill on and a
    /// 1 MiB pool.
    async fn spilling_count_sum_heap(n: i32) -> (usize, usize, usize) {
        let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(1 << 20));
        let agg = count_sum_by_key(
            vec![
                (0..1000).collect(),
                (0..n).collect(),
                (0..n).rev().collect(),
            ],
            pool.clone(),
        );
        let base = heap_mark();
        let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
        let heap_peak = heap_peak_since(base);
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            n as usize
        );
        let output = batches
            .iter()
            .map(crate::memory_pool::batch_memory_size)
            .sum();
        let reserved = crate::memory_pool::MemoryPool::reserved_peak(&*pool);
        (heap_peak, reserved, output)
    }

    /// While spilling, the aggregate's heap grows with its input only by what
    /// it reserved and the output it returns: the batch that runs the pool out
    /// does not leave its new groups in the resident table outside the pool.
    /// Compared across two input sizes (100 000 and 400 000 groups against a
    /// 1 MiB pool), so the spill writers' fixed buffers cancel out.
    #[tokio::test]
    async fn spilling_aggregate_heap_grows_only_with_reserved_state_and_output() {
        set_agg_spill_for_test(Some(true));
        let _reset = AggSpillGuard;
        let (small_heap, small_reserved, small_output) = spilling_count_sum_heap(100_000).await;
        let (large_heap, large_reserved, large_output) = spilling_count_sum_heap(400_000).await;
        let allowed = small_heap
            + large_output.saturating_sub(small_output) * 3 / 2
            + large_reserved.saturating_sub(small_reserved) * 3 / 2
            + (1 << 20);
        assert!(
            large_heap <= allowed,
            "heap peak {small_heap} -> {large_heap} B; reserved {small_reserved} -> \
             {large_reserved} B; output {small_output} -> {large_output} B"
        );
    }

    /// #316: groups admitted before the pool ran out stay in memory while the
    /// rest of the input spills, and later rows keep growing their state. A
    /// query must not fail for that growth alone: it finishes with the rows an
    /// unbounded pool returns, without holding that state outside the pool.
    mod resident_state_spill {
        use super::*;

        const RESIDENT: i32 = 1000;

        /// `SELECT k, <each of aggs>(s) FROM t GROUP BY k`.
        fn aggregate_strings(
            batches: Vec<(Vec<i32>, Vec<String>)>,
            pool: Arc<dyn crate::memory_pool::MemoryPool>,
            aggs: &[(&str, DataType)],
        ) -> HashAggregateExec {
            let mut agg = max_string_by_key(batches, pool);
            agg.aggr_exprs = aggs
                .iter()
                .map(|(name, _)| PlanExpr::Function {
                    order_by: None,
                    name: name.to_string(),
                    args: vec![PlanExpr::Column {
                        index: 1,
                        name: "s".to_string(),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                })
                .collect();
            agg.output_schema = std::iter::once(ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            })
            .chain(aggs.iter().map(|(name, data_type)| ColumnInfo {
                name: name.to_lowercase(),
                data_type: data_type.clone(),
                nullable: true,
            }))
            .collect();
            agg
        }

        fn max_and_count() -> Vec<(&'static str, DataType)> {
            vec![("MAX", DataType::Utf8), ("COUNT", DataType::Int64)]
        }

        async fn batches_of(agg: &HashAggregateExec) -> Result<Vec<RecordBatch>, ExecutionError> {
            collect_stream(agg.execute(0).await?)
                .await
                .map_err(|e| match e {
                    arneb_common::error::ArnebError::Execution(e) => e,
                    other => ExecutionError::InvalidOperation(other.to_string()),
                })
        }

        /// One `(k, aggregate values as text)` per output row, sorted by k.
        async fn rows(agg: &HashAggregateExec) -> Result<Vec<(i32, Vec<String>)>, ExecutionError> {
            let mut rows = Vec::new();
            for b in &batches_of(agg).await? {
                let k = b.column(0).as_primitive::<datatypes::Int32Type>();
                for i in 0..b.num_rows() {
                    let values = (1..b.num_columns())
                        .map(|c| {
                            arrow::util::display::array_value_to_string(b.column(c), i).unwrap()
                        })
                        .collect();
                    rows.push((k.value(i), values));
                }
            }
            rows.sort_unstable();
            Ok(rows)
        }

        /// 1000 groups that fit, then 199 000 more that make a 4 MiB pool
        /// spill. The first 1000 are the resident groups.
        fn resident_then_spill() -> Vec<(Vec<i32>, Vec<String>)> {
            vec![
                ((0..RESIDENT).collect(), vec!["m".to_string(); 1000]),
                (
                    (RESIDENT..200_000).collect(),
                    vec!["b".to_string(); 199_000],
                ),
            ]
        }

        fn tight() -> Arc<crate::memory_pool::GreedyMemoryPool> {
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(4 << 20))
        }

        fn unbounded() -> Arc<dyn crate::memory_pool::MemoryPool> {
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new())
        }

        /// The issue's case: 20 later batches each lengthen every resident
        /// group's MAX string by 1000 bytes, to 20 MB of state in all against
        /// a 4 MiB pool. Every group comes back, with the longest string and
        /// a count of all 21 of its rows.
        #[tokio::test]
        async fn resident_groups_that_outgrow_the_pool_still_finish() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let mut batches = resident_then_spill();
            for j in 1..=20 {
                batches.push(((0..RESIDENT).collect(), vec!["z".repeat(1000 * j); 1000]));
            }
            let expected = rows(&aggregate_strings(
                batches.clone(),
                unbounded(),
                &max_and_count(),
            ))
            .await
            .unwrap();
            assert_eq!(expected.len(), 200_000);
            assert_eq!(expected[0].1, vec!["z".repeat(20_000), "21".to_string()]);
            assert_eq!(expected[1000].1, vec!["b".to_string(), "1".to_string()]);

            crate::agg_resident_spill::take_stats_for_test();
            let got = rows(&aggregate_strings(batches, tight(), &max_and_count()))
                .await
                .expect("resident state growth alone must not fail the query");
            assert!(got == expected, "rows differ from the unbounded run");
            let stats = crate::agg_resident_spill::take_stats_for_test().unwrap();
            assert!(
                stats.evicted_ranges > 0 && stats.state_rows > 0,
                "{stats:?}"
            );
        }

        /// Later rows of resident groups whose state cannot grow (#384):
        /// SUM, COUNT, AVG and integer MIN/MAX fold in memory and nothing
        /// of the resident groups goes to disk.
        #[tokio::test]
        async fn fixed_size_resident_state_folds_in_memory() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let mut batches = resident_then_spill();
            for _ in 0..20 {
                batches.push(((0..RESIDENT).collect(), vec!["z".repeat(1000); 1000]));
            }
            let fixed = |batches, pool| {
                let mut agg = aggregate_strings(batches, pool, &[]);
                let arg = |index, name: &str| PlanExpr::Column {
                    index,
                    name: name.to_string(),
                    span: None,
                };
                let call = |name: &str, args| PlanExpr::Function {
                    order_by: None,
                    name: name.to_string(),
                    args,
                    distinct: false,
                    span: None,
                };
                agg.aggr_exprs = vec![
                    call("COUNT", vec![PlanExpr::Wildcard]),
                    call("COUNT", vec![arg(1, "s")]),
                    call("SUM", vec![arg(0, "k")]),
                    call("AVG", vec![arg(0, "k")]),
                    call("MIN", vec![arg(0, "k")]),
                    call("MAX", vec![arg(0, "k")]),
                ];
                for (name, data_type) in [
                    ("c", DataType::Int64),
                    ("cs", DataType::Int64),
                    ("sum", DataType::Int64),
                    ("avg", DataType::Float64),
                    ("min", DataType::Int32),
                    ("max", DataType::Int32),
                ] {
                    agg.output_schema.push(ColumnInfo {
                        name: name.to_string(),
                        data_type,
                        nullable: true,
                    });
                }
                agg
            };
            let expected = rows(&fixed(batches.clone(), unbounded())).await.unwrap();
            assert_eq!(
                expected[5].1,
                ["21", "21", "105", "5.0", "5", "5"]
                    .map(String::from)
                    .to_vec()
            );
            crate::agg_resident_spill::take_stats_for_test();
            let got = rows(&fixed(batches, tight())).await.unwrap();
            assert!(got == expected, "rows differ from the unbounded run");
            let stats = crate::agg_resident_spill::take_stats_for_test()
                .expect("the aggregate spilled with resident groups");
            assert_eq!(stats.bytes, 0, "{stats:?}");
            assert_eq!(stats.evicted_ranges, 0, "{stats:?}");
        }

        /// One id range of resident groups outgrows the pool while each of
        /// its groups fits: 16 neighbouring groups each collect 1 MB of
        /// ARRAY_AGG rows against a 4 MiB pool. The replay splits the
        /// range further instead of failing.
        #[tokio::test]
        async fn a_resident_range_larger_than_the_pool_is_split_on_replay() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let aggs = [
                ("ARRAY_AGG", DataType::List(Box::new(DataType::Utf8))),
                ("MAX", DataType::Utf8),
                ("COUNT", DataType::Int64),
            ];
            let mut batches = resident_then_spill();
            for j in 0..10 {
                batches.push((
                    (0..16).collect(),
                    (0..16)
                        .map(|k| format!("{j}{k}{}", "y".repeat(100_000)))
                        .collect(),
                ));
            }
            let expected = rows(&aggregate_strings(batches.clone(), unbounded(), &aggs))
                .await
                .unwrap();
            assert_eq!(expected[3].1[2], "11");
            crate::agg_resident_spill::take_stats_for_test();
            let got = rows(&aggregate_strings(batches, tight(), &aggs))
                .await
                .expect("each group fits the pool");
            assert!(got == expected, "rows differ from the unbounded run");
            let stats = crate::agg_resident_spill::take_stats_for_test().unwrap();
            assert!(stats.evicted_ranges > 1, "{stats:?}");
        }

        /// Heap peak and output bytes when `rounds` later batches each give
        /// 50 resident groups a 20 000-byte MAX string (1 MB of new resident
        /// state per batch), with a 4 MiB pool.
        async fn growing_resident_heap(rounds: i32) -> (usize, usize) {
            let mut batches = resident_then_spill();
            for j in 0..rounds {
                batches.push((
                    (50 * j..50 * (j + 1)).collect(),
                    vec!["z".repeat(20_000); 50],
                ));
            }
            let agg = aggregate_strings(batches, tight(), &[("MAX", DataType::Utf8)]);
            let base = heap_mark();
            let out = batches_of(&agg)
                .await
                .expect("resident state growth alone must not fail the query");
            let heap_peak = heap_peak_since(base);
            assert_eq!(
                out.iter().map(RecordBatch::num_rows).sum::<usize>(),
                200_000
            );
            let output = out.iter().map(crate::memory_pool::batch_memory_size).sum();
            (heap_peak, output)
        }

        /// Finishing must not mean holding the grown state outside the pool:
        /// between 5 MB and 20 MB of resident growth, the heap peak rises by
        /// about what the output rises, not by the state on top of it.
        #[tokio::test]
        async fn grown_resident_state_is_not_held_beside_the_output() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let (small_heap, small_output) = growing_resident_heap(5).await;
            let (large_heap, large_output) = growing_resident_heap(20).await;
            let allowed = small_heap + (large_output - small_output) * 3 / 2 + (1 << 20);
            assert!(
                large_heap <= allowed,
                "heap peak {small_heap} -> {large_heap} B; output {small_output} -> \
                 {large_output} B"
            );
        }

        /// A single group whose state cannot fit is still refused: one
        /// resident group later receives an 8 MB string, twice the pool.
        #[tokio::test]
        async fn a_resident_group_larger_than_the_pool_is_resource_exhausted() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let mut batches = resident_then_spill();
            batches.push((vec![0], vec!["z".repeat(8 << 20)]));
            match rows(&aggregate_strings(batches, tight(), &max_and_count())).await {
                Err(ExecutionError::ResourceExhausted(_)) => {}
                Ok(rows) => panic!(
                    "8 MB of state for one group finished inside a 4 MiB pool ({} rows)",
                    rows.len()
                ),
                Err(other) => panic!("expected ResourceExhausted, got {other:?}"),
            }
        }

        /// Later rows that do not grow the state: half the resident groups
        /// get one more, smaller string, the other half are never seen
        /// again, and some groups are new. Each group comes back once, with
        /// the earlier string still the MAX and both rows counted.
        #[tokio::test]
        async fn resident_groups_seen_again_and_never_again_come_back_once() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let mut batches = resident_then_spill();
            batches.push(((0..500).collect(), vec!["a".to_string(); 500]));
            batches.push(((200_000..200_100).collect(), vec!["n".to_string(); 100]));
            let expected = rows(&aggregate_strings(
                batches.clone(),
                unbounded(),
                &max_and_count(),
            ))
            .await
            .unwrap();
            assert_eq!(expected.len(), 200_100);
            assert_eq!(expected[0].1, vec!["m".to_string(), "2".to_string()]);
            assert_eq!(expected[999].1, vec!["m".to_string(), "1".to_string()]);

            let got = rows(&aggregate_strings(batches, tight(), &max_and_count()))
                .await
                .unwrap();
            assert!(got == expected, "rows differ from the unbounded run");
        }

        /// ARRAY_AGG keeps every row of a group: resident groups that get
        /// five more rows after the spill starts return all six elements in
        /// the order the rows arrived, as the unbounded run does.
        #[tokio::test]
        async fn array_agg_of_a_resident_group_keeps_arrival_order() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let aggs = [
                ("ARRAY_AGG", DataType::List(Box::new(DataType::Utf8))),
                ("COUNT", DataType::Int64),
            ];
            let mut batches = resident_then_spill();
            for j in 0..5 {
                batches.push((
                    (0..RESIDENT).rev().collect(),
                    (0..RESIDENT).rev().map(|k| format!("r{j}k{k}")).collect(),
                ));
            }
            let expected = rows(&aggregate_strings(batches.clone(), unbounded(), &aggs))
                .await
                .unwrap();
            assert_eq!(
                expected[7].1,
                vec![
                    "[m, r0k7, r1k7, r2k7, r3k7, r4k7]".to_string(),
                    "6".to_string()
                ]
            );
            let got = rows(&aggregate_strings(batches, tight(), &aggs))
                .await
                .unwrap();
            assert!(got == expected, "rows differ from the unbounded run");
        }

        /// A percentile keeps every value of a group: resident groups that
        /// get five more rows after the spill starts take their median over
        /// all six, as the unbounded run does.
        #[tokio::test]
        async fn percentile_of_a_resident_group_sees_its_later_rows() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let median = |batches, pool| {
                let mut agg = max_string_by_key(batches, pool);
                agg.aggr_exprs = vec![PlanExpr::Function {
                    order_by: Some(Box::new(vec![arneb_planner::SortExpr {
                        expr: PlanExpr::Column {
                            index: 1,
                            name: "s".to_string(),
                            span: None,
                        },
                        asc: true,
                        nulls_first: false,
                    }])),
                    name: "PERCENTILE_DISC".to_string(),
                    args: vec![PlanExpr::Literal {
                        value: ScalarValue::Float64(0.5),
                        span: None,
                    }],
                    distinct: false,
                    span: None,
                }];
                agg
            };
            let mut batches = resident_then_spill();
            for j in 0..5 {
                batches.push((
                    (0..RESIDENT).rev().collect(),
                    (0..RESIDENT).rev().map(|k| format!("r{j}k{k}")).collect(),
                ));
            }
            let expected = rows(&median(batches.clone(), unbounded())).await.unwrap();
            assert_eq!(expected.len(), 200_000);
            assert_eq!(expected[7].1, vec!["r1k7".to_string()]);
            assert_eq!(expected[1000].1, vec!["b".to_string()]);
            let got = rows(&median(batches, tight())).await.unwrap();
            assert!(got == expected, "rows differ from the unbounded run");
        }

        /// Spill files of this process now in the temp directory.
        fn spill_files_on_disk() -> usize {
            let marker = format!("-{}-", std::process::id());
            std::fs::read_dir(std::env::temp_dir())
                .map(|dir| {
                    dir.filter_map(Result::ok)
                        .filter(|e| {
                            let name = e.file_name();
                            let name = name.to_string_lossy();
                            name.starts_with("arneb-")
                                && name.ends_with(".arrow")
                                && name.contains(&marker)
                        })
                        .count()
                })
                .unwrap_or(0)
        }

        /// A long input must not turn into a spill file per batch: 3000
        /// later batches each touch resident groups spread over the whole
        /// resident range, and the files on disk at any moment stay far
        /// below one per batch (other tests' spill files share the count).
        #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
        async fn spill_files_do_not_grow_with_the_number_of_batches() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let mut batches = resident_then_spill();
            let spread: Vec<i32> = (0..RESIDENT).step_by(8).collect();
            for _ in 0..3000 {
                batches.push((spread.clone(), vec!["a".to_string(); spread.len()]));
            }
            let agg = aggregate_strings(batches, tight(), &max_and_count());
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sampler = {
                let done = done.clone();
                std::thread::spawn(move || {
                    let mut most = 0;
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        most = most.max(spill_files_on_disk());
                        std::thread::sleep(std::time::Duration::from_millis(2));
                    }
                    most
                })
            };
            let got = rows(&agg).await;
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            let most = sampler.join().unwrap();
            let got = got.unwrap();
            assert_eq!(got.len(), 200_000);
            assert_eq!(got[0].1, vec!["m".to_string(), "3001".to_string()]);
            assert!(most < 2000, "{most} spill files on disk at once");
        }
    }

    /// Without aggregation spill the same tight pool still fails fast.
    #[tokio::test]
    async fn agg_spill_off_fails_fast_under_pressure() {
        set_agg_spill_for_test(Some(false));
        let _reset = AggSpillGuard;
        let all: Vec<i32> = (0..20_000).collect();
        let agg = count_sum_by_key(
            vec![all],
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024)),
        );
        match count_sum_rows(&agg).await {
            Err(ExecutionError::ResourceExhausted(_)) => {}
            other => panic!("expected ResourceExhausted, got {other:?}"),
        }
    }

    /// A ROLLUP level that runs out of memory stops reading its input. The
    /// client must see that memory error (SQLSTATE 53200), not the
    /// producer's failure to hand the next batch to the stopped level.
    #[tokio::test]
    async fn rollup_reports_a_failing_levels_own_error() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        // Without spill, so the level fails (with spill it degrades).
        let _reset = AggSpillGuard;
        set_agg_spill_for_test(Some(false));
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("k", arrow::datatypes::DataType::Int32, false),
            arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
        ]));
        // Several batches, so the producer still has batches to send after
        // the finest level has failed on the first one.
        let batches: Vec<RecordBatch> = (0..5)
            .map(|b| {
                let k: Vec<i32> = (b * 2000..(b + 1) * 2000).collect();
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::Int32Array::from(k)),
                        Arc::new(arrow::array::Int64Array::from(vec![1i64; 2000])),
                    ],
                )
                .unwrap()
            })
            .collect();
        let column = |name: &str, data_type| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: false,
        };
        let source: Arc<dyn DataSource> = Arc::new(InMemoryDataSource::new(
            vec![column("k", DataType::Int32), column("v", DataType::Int64)],
            batches,
        ));
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source,
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let tiny_pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256));
        let rollup = RollupAggregateExec {
            input: scan,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "k".to_string(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".to_string(),
                args: vec![PlanExpr::Column {
                    index: 1,
                    name: "v".to_string(),
                    span: None,
                }],
                distinct: false,
                span: None,
            }],
            output_schema: vec![
                ColumnInfo {
                    nullable: true,
                    ..column("k", DataType::Int32)
                },
                column("cnt", DataType::Int64),
                column("grouping_k", DataType::Int64),
            ],
            memory_pool: tiny_pool,
        };
        match rollup.execute(0).await {
            Err(ExecutionError::ResourceExhausted(_)) => {}
            Err(other) => panic!("expected ResourceExhausted, got {other:?}"),
            Ok(_) => panic!("expected ResourceExhausted under a tight pool, got Ok"),
        }
    }

    /// The levels keep their state until their output, so together they can
    /// fill the pool. The grand total cannot spill and still gets its few
    /// bytes; one that is not small fails.
    #[tokio::test]
    async fn rollup_grand_total_fits_in_a_full_pool() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
        let run = |value: String| async move {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "a",
                ArrowDataType::Utf8,
                false,
            )]));
            let values: ArrayRef = Arc::new(StringArray::from(vec![value]));
            let column = PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            };
            let info = |name: &str, data_type| ColumnInfo {
                name: name.to_string(),
                data_type,
                nullable: true,
            };
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
            let mut others = MemoryConsumer::new("others").register(pool.clone());
            others.grow(1 << 20);
            let rollup = RollupAggregateExec {
                input: Arc::new(crate::test_support::CountingSource {
                    batches: vec![RecordBatch::try_new(schema, vec![values]).unwrap()],
                    execute_count: Default::default(),
                }),
                group_by: vec![PlanExpr::Literal {
                    value: ScalarValue::Int64(1),
                    span: None,
                }],
                aggr_exprs: vec![PlanExpr::Function {
                    order_by: None,
                    name: "MAX".to_string(),
                    args: vec![column],
                    distinct: false,
                    span: None,
                }],
                output_schema: vec![
                    info("k", DataType::Int64),
                    info("m", DataType::Utf8),
                    info("g", DataType::Int64),
                ],
                memory_pool: pool,
            };
            let batches = collect_stream(rollup.execute(0).await?).await;
            Ok::<_, ExecutionError>(batches.unwrap().iter().map(|b| b.num_rows()).sum::<usize>())
        };
        assert_eq!(run("x".to_string()).await.unwrap(), 2);
        assert!(matches!(
            run("x".repeat(1 << 20)).await,
            Err(ExecutionError::ResourceExhausted(_))
        ));
    }

    /// The output is built as the consumer pulls: before its first batch the
    /// pool holds the levels' state only, each level's state is released
    /// with its last batch, and every level has its rows (#603).
    #[tokio::test]
    async fn rollup_streams_its_output_level_by_level() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        const ROWS: i64 = 20_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowDataType::Int64, false),
            Field::new("b", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values((0..ROWS).map(|i| i % 10))) as ArrayRef,
                Arc::new(Int64Array::from_iter_values(0..ROWS)),
            ],
        )
        .unwrap();
        let input: Arc<dyn ExecutionPlan> = Arc::new(crate::test_support::CountingSource {
            batches: vec![batch],
            execute_count: Default::default(),
        });
        let column = |index: usize| PlanExpr::Column {
            index,
            name: String::new(),
            span: None,
        };
        let info = |name: &str| ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: true,
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(usize::MAX));
        let rollup = RollupAggregateExec {
            input,
            group_by: vec![column(0), column(1)],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![column(1)],
                distinct: false,
                span: None,
            }],
            output_schema: ["a", "b", "s", "ga", "gb"].map(info).to_vec(),
            memory_pool: pool.clone(),
        };
        let mut stream = rollup.execute(0).await.unwrap();
        let state = pool.reserved();
        assert!(state > 0);
        // (level's grouping markers, rows, sum of the sums)
        let mut levels: Vec<((i64, i64), usize, i64)> = Vec::new();
        let mut finest_done = None;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let col = |i: usize| {
                batch
                    .column(i)
                    .as_primitive::<arrow::datatypes::Int64Type>()
            };
            let level = (col(3).value(0), col(4).value(0));
            assert!(col(3).values().iter().all(|&g| g == level.0));
            assert!(col(4).values().iter().all(|&g| g == level.1));
            assert_eq!(col(0).null_count() > 0, level.0 == 1);
            assert_eq!(col(1).null_count() > 0, level.1 == 1);
            let sum: i64 = col(2).values().iter().sum();
            match levels.last_mut() {
                Some(last) if last.0 == level => {
                    last.1 += batch.num_rows();
                    last.2 += sum;
                }
                _ => levels.push((level, batch.num_rows(), sum)),
            }
            if level.0 + level.1 == 1 {
                finest_done.get_or_insert(pool.reserved());
            }
        }
        let total = ROWS * (ROWS - 1) / 2;
        assert_eq!(
            levels,
            [
                ((0, 0), ROWS as usize, total),
                ((0, 1), 10, total),
                ((1, 1), 1, total)
            ]
        );
        // The finest level holds nearly all of the state.
        assert!(finest_done.unwrap() < state / 10);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn cross_join() {
        let schema1 = Arc::new(Schema::new(vec![Field::new(
            "a",
            ArrowDataType::Int32,
            false,
        )]));
        let batch1 =
            RecordBatch::try_new(schema1, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
        let src1 = Arc::new(InMemoryDataSource::from_batch(batch1).unwrap()) as Arc<dyn DataSource>;

        let schema2 = Arc::new(Schema::new(vec![Field::new(
            "b",
            ArrowDataType::Int32,
            false,
        )]));
        let batch2 =
            RecordBatch::try_new(schema2, vec![Arc::new(Int32Array::from(vec![10, 20, 30]))])
                .unwrap();
        let src2 = Arc::new(InMemoryDataSource::from_batch(batch2).unwrap()) as Arc<dyn DataSource>;

        let left: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source: src1,
            _table_name: "t1".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });
        let right: Arc<dyn ExecutionPlan> = Arc::new(ScanExec {
            source: src2,
            _table_name: "t2".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        });

        let join = NestedLoopJoinExec {
            left,
            right,
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };

        let stream = join.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 6);
    }

    /// A single-column Int32 scan over `values`.
    fn nlj_int_scan(name: &str, values: Vec<i32>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            ArrowDataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values))]).unwrap();
        let source =
            Arc::new(InMemoryDataSource::from_batch(batch).unwrap()) as Arc<dyn DataSource>;
        Arc::new(ScanExec {
            source,
            _table_name: name.to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        })
    }

    /// Runs the join to completion; the error, if any, may surface from
    /// `execute` or from the stream.
    async fn run_nlj(join: NestedLoopJoinExec) -> Result<usize, ExecutionError> {
        let stream = join.execute(0).await?;
        let batches = collect_stream(stream)
            .await
            .map_err(|e| ExecutionError::upstream("nested loop join output", e))?;
        Ok(batches.iter().map(|b| b.num_rows()).sum())
    }

    /// An INNER join with no condition streams like a CROSS join: a
    /// product far larger than the pool runs in bounded batches, and the
    /// pool is empty once the stream is dropped. Before #545 it was built
    /// whole and failed with `ResourceExhausted`.
    #[tokio::test]
    async fn inner_nested_loop_join_streams_a_product_larger_than_the_pool() {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(256 * 1024));
        for condition in [
            arneb_planner::JoinCondition::None,
            nlj_cond(ast::BinaryOp::NotEq),
        ] {
            let join = NestedLoopJoinExec {
                left: nlj_int_scan("a", (0..1000).collect()),
                right: nlj_int_scan("b", (0..1000).collect()),
                join_type: ast::JoinType::Inner,
                condition: condition.clone(),
                memory_pool: Arc::clone(&pool),
            };
            let batches = collect_stream(join.execute(0).await.unwrap())
                .await
                .unwrap();
            assert!(batches
                .iter()
                .all(|b| b.num_rows() <= CROSS_JOIN_BATCH_ROWS));
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let expected = match condition {
                arneb_planner::JoinCondition::None => 1_000_000,
                _ => 1_000_000 - 1000,
            };
            assert_eq!(rows, expected);
            drop(batches);
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// `a <op> b` over columns 0 and 1.
    fn nlj_cond(op: ast::BinaryOp) -> arneb_planner::JoinCondition {
        arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op,
            right: Box::new(PlanExpr::Column {
                index: 1,
                name: "b".to_string(),
                span: None,
            }),
            span: None,
        })
    }

    /// A nullable Int32 scan that yields `batches` as separate batches.
    fn nlj_batched_scan(name: &str, batches: &[Vec<Option<i32>>]) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            ArrowDataType::Int32,
            true,
        )]));
        let batches = batches
            .iter()
            .map(|values| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int32Array::from(values.clone()))],
                )
                .unwrap()
            })
            .collect();
        let columns = vec![ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        Arc::new(ScanExec {
            source: Arc::new(InMemoryDataSource::new(columns, batches)),
            _table_name: name.to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: Vec::new(),
            dynamic_filter_collector: None,
            dynamic_filtering_enabled: false,
            dynamic_filtering_wait_timeout: std::time::Duration::from_secs(10),
            scan_task_index: 0,
            scan_task_count: 1,
        })
    }

    /// The rows of a two-column Int32 join output, sorted.
    fn nlj_rows(batches: &[RecordBatch]) -> Vec<(Option<i32>, Option<i32>)> {
        let mut rows = Vec::new();
        for batch in batches {
            let a = batch
                .column(0)
                .as_primitive::<arrow::datatypes::Int32Type>();
            let b = batch
                .column(1)
                .as_primitive::<arrow::datatypes::Int32Type>();
            for i in 0..batch.num_rows() {
                rows.push((
                    a.is_valid(i).then(|| a.value(i)),
                    b.is_valid(i).then(|| b.value(i)),
                ));
            }
        }
        rows.sort();
        rows
    }

    /// The SQL result of `left <join> right ON a <op> b`, pair by pair.
    fn nlj_reference(
        join_type: ast::JoinType,
        op: Option<ast::BinaryOp>,
        left: &[Option<i32>],
        right: &[Option<i32>],
    ) -> Vec<(Option<i32>, Option<i32>)> {
        let pass = |a: Option<i32>, b: Option<i32>| match (op, a, b) {
            (None, _, _) => true,
            (Some(_), None, _) | (Some(_), _, None) => false,
            (Some(ast::BinaryOp::Lt), Some(a), Some(b)) => a < b,
            (Some(ast::BinaryOp::Eq), Some(a), Some(b)) => a == b,
            (Some(ast::BinaryOp::NotEq), Some(a), Some(b)) => a != b,
            (Some(op), _, _) => unreachable!("{op:?}"),
        };
        let mut rows = Vec::new();
        let mut right_matched = vec![false; right.len()];
        for &a in left {
            let mut matched = false;
            for (r, &b) in right.iter().enumerate() {
                if pass(a, b) {
                    rows.push((a, b));
                    matched = true;
                    right_matched[r] = true;
                }
            }
            if !matched && matches!(join_type, ast::JoinType::Left | ast::JoinType::Full) {
                rows.push((a, None));
            }
        }
        if matches!(join_type, ast::JoinType::Right | ast::JoinType::Full) {
            for (r, &b) in right.iter().enumerate() {
                if !right_matched[r] {
                    rows.push((None, b));
                }
            }
        }
        rows.sort();
        rows
    }

    /// Every join type, with and without a condition (NULLs included,
    /// which never match), over inputs split into several batches and
    /// empty sides, equals the pair-by-pair SQL result. Covers the RIGHT
    /// and FULL joins over an empty left side, which returned no row
    /// before #545 instead of every right row null-extended.
    #[tokio::test]
    async fn nested_loop_join_matches_the_pair_by_pair_result() {
        let left: Vec<Option<i32>> = (0..300).map(|i| (i % 7 != 0).then_some(i % 50)).collect();
        let right: Vec<Option<i32>> = (0..40).map(|i| (i % 9 != 0).then_some(i * 2)).collect();
        let wide_right: Vec<Option<i32>> = (0..9000).map(|i| Some(i % 60)).collect();
        type Batches = Vec<Vec<Option<i32>>>;
        let sides: Vec<(Batches, Batches)> = vec![
            (
                left.chunks(64).map(|c| c.to_vec()).collect(),
                right.chunks(15).map(|c| c.to_vec()).collect(),
            ),
            (vec![left[..30].to_vec()], vec![wide_right.clone()]),
            (vec![], right.chunks(15).map(|c| c.to_vec()).collect()),
            (vec![vec![]], vec![right.clone()]),
            (left.chunks(64).map(|c| c.to_vec()).collect(), vec![]),
        ];
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024 * 1024));
        for (left_batches, right_batches) in &sides {
            let left_rows: Vec<Option<i32>> = left_batches.concat();
            let right_rows: Vec<Option<i32>> = right_batches.concat();
            for join_type in [
                ast::JoinType::Inner,
                ast::JoinType::Left,
                ast::JoinType::Right,
                ast::JoinType::Full,
                ast::JoinType::Cross,
            ] {
                for op in [
                    None,
                    Some(ast::BinaryOp::Lt),
                    Some(ast::BinaryOp::Eq),
                    Some(ast::BinaryOp::NotEq),
                ] {
                    let join = NestedLoopJoinExec {
                        left: nlj_batched_scan("a", left_batches),
                        right: nlj_batched_scan("b", right_batches),
                        join_type,
                        condition: op
                            .map(nlj_cond)
                            .unwrap_or(arneb_planner::JoinCondition::None),
                        memory_pool: Arc::clone(&pool),
                    };
                    let batches = collect_stream(join.execute(0).await.unwrap())
                        .await
                        .unwrap();
                    assert!(batches
                        .iter()
                        .all(|b| b.num_rows() <= CROSS_JOIN_BATCH_ROWS.max(right_rows.len())));
                    assert_eq!(
                        nlj_rows(&batches),
                        nlj_reference(join_type, op, &left_rows, &right_rows),
                        "{join_type:?} {op:?}, {} x {} rows",
                        left_rows.len(),
                        right_rows.len()
                    );
                    drop(batches);
                    assert_eq!(pool.reserved(), 0, "{join_type:?} {op:?}");
                }
            }
        }
    }

    /// `count(*)` of `a x b x c` (two nested-loop joins) with each side
    /// in memory, the shape of #545's query; `condition` on the outer one.
    fn nlj_three_way(n: i32, condition: arneb_planner::JoinCondition) -> NestedLoopJoinExec {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new());
        let inner = NestedLoopJoinExec {
            left: nlj_int_scan("a", (0..n).collect()),
            right: nlj_int_scan("b", (0..n).collect()),
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::clone(&pool),
        };
        let join_type = match condition {
            arneb_planner::JoinCondition::None => ast::JoinType::Cross,
            _ => ast::JoinType::Left,
        };
        NestedLoopJoinExec {
            left: Arc::new(inner),
            right: nlj_int_scan("c", (0..n).collect()),
            join_type,
            condition,
            memory_pool: pool,
        }
    }

    async fn nlj_count(join: NestedLoopJoinExec) -> usize {
        let mut stream = join.execute(0).await.unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        rows
    }

    /// #545: a nested-loop join over in-memory inputs never returned
    /// `Pending`, so a query aborted mid-join on a current-thread runtime
    /// (where a cancel lands only when the task yields) ran the whole
    /// product first: here 8 billion rows. With yields between output
    /// batches the abort ends it at once, for a plain cross join and for
    /// one with a condition. The runtime runs on its own thread so that a
    /// regression fails the test instead of hanging it.
    #[test]
    fn cancelling_a_nested_loop_join_stops_it_at_once() {
        for condition in [
            arneb_planner::JoinCondition::None,
            nlj_cond(ast::BinaryOp::NotEq),
        ] {
            let (tx, rx) = std::sync::mpsc::channel();
            let runner = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let join = tokio::spawn(nlj_count(nlj_three_way(2000, condition)));
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    let cancelled_at = Instant::now();
                    join.abort();
                    let result = join.await;
                    tx.send((result.map_err(|e| e.is_cancelled()), cancelled_at.elapsed()))
                        .unwrap();
                });
            });
            let (result, took) = rx
                .recv_timeout(std::time::Duration::from_secs(20))
                .expect("the join was not cancelled within 20 s");
            runner.join().unwrap();
            assert_eq!(
                result,
                Err(true),
                "the join finished instead of being cancelled"
            );
            assert!(
                took < std::time::Duration::from_secs(1),
                "the cancel took {took:?}"
            );
        }
    }

    /// While a nested-loop join runs, a 10 ms timer on the same
    /// current-thread runtime keeps firing on time (as in #548): the join
    /// hands the thread back between output batches. Before #545 the timer
    /// fired once, about as late as the whole join.
    #[tokio::test(flavor = "current_thread")]
    async fn nested_loop_join_yields_to_the_runtime() {
        for (n, condition, expected) in [
            (300, arneb_planner::JoinCondition::None, 300 * 300 * 300),
            // (a x b) LEFT JOIN c ON a < b: the pairs with a < b match
            // every c, the others are null-extended once.
            (
                150,
                nlj_cond(ast::BinaryOp::Lt),
                (150 * 149 / 2) * 150 + 150 * 151 / 2,
            ),
        ] {
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let timer = tokio::spawn({
                let done = Arc::clone(&done);
                async move {
                    let tick = std::time::Duration::from_millis(10);
                    let (mut ticks, mut max_late) = (0u32, std::time::Duration::ZERO);
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        let t = Instant::now();
                        tokio::time::sleep(tick).await;
                        max_late = max_late.max(t.elapsed().saturating_sub(tick));
                        ticks += 1;
                    }
                    (ticks, max_late)
                }
            });
            // Let the timer start before the join takes the thread.
            tokio::task::yield_now().await;
            let t_join = Instant::now();
            let rows = nlj_count(nlj_three_way(n, condition)).await;
            let join_elapsed = t_join.elapsed();
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            let (ticks, max_late) = timer.await.unwrap();
            assert_eq!(rows, expected);
            // Relative to the join, so the check holds in a slow debug
            // build and stays meaningful in a fast one.
            let bound = (join_elapsed / 4).max(std::time::Duration::from_millis(50));
            assert!(
                max_late < bound,
                "a 10 ms timer fired {max_late:?} late during a {join_elapsed:?} join ({ticks} ticks)"
            );
        }
    }

    /// A CROSS join streams its product: only the right side is held, so a
    /// product far larger than the pool runs, in batches of bounded size,
    /// with every pair once.
    #[tokio::test]
    async fn cross_join_streams_a_product_larger_than_the_pool() {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(256 * 1024));
        let join = NestedLoopJoinExec {
            left: nlj_int_scan("a", (0..1000).collect()),
            right: nlj_int_scan("b", (0..1000).collect()),
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::clone(&pool),
        };
        let stream = join.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert!(batches
            .iter()
            .all(|b| b.num_rows() <= CROSS_JOIN_BATCH_ROWS));
        let mut pairs = std::collections::HashSet::new();
        for batch in &batches {
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let b = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                assert!(pairs.insert((a.value(i), b.value(i))));
            }
        }
        assert_eq!(pairs.len(), 1_000_000);
        drop(batches);
        assert_eq!(
            pool.reserved(),
            0,
            "the right side is released with the stream"
        );
    }

    /// A right side larger than one output batch gives one left row per
    /// batch; an empty side gives no rows.
    #[tokio::test]
    async fn cross_join_with_a_wide_right_side_or_an_empty_side() {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new());
        let cross = |left: Vec<i32>, right: Vec<i32>| NestedLoopJoinExec {
            left: nlj_int_scan("a", left),
            right: nlj_int_scan("b", right),
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::clone(&pool),
        };
        let stream = cross(vec![1, 2, 3], (0..10_000).collect())
            .execute(0)
            .await
            .unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).collect::<Vec<_>>(),
            [10_000, 10_000, 10_000]
        );
        assert_eq!(run_nlj(cross(vec![], vec![1, 2])).await.unwrap(), 0);
        assert_eq!(run_nlj(cross(vec![1, 2], vec![])).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn nested_loop_join_fails_fast_when_an_input_exceeds_the_pool() {
        // The right input alone (100k Int32 ≈ 400 KB) is over a 16 KB pool.
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(16 * 1024));
        let join = NestedLoopJoinExec {
            left: nlj_int_scan("a", vec![1, 2]),
            right: nlj_int_scan("b", (0..100_000).collect()),
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::clone(&pool),
        };
        match run_nlj(join).await {
            Err(ExecutionError::ResourceExhausted(_)) => {}
            Err(other) => panic!("expected ResourceExhausted, got {other:?}"),
            Ok(rows) => panic!("expected ResourceExhausted, got {rows} rows (no accounting)"),
        }
    }

    #[tokio::test]
    async fn nested_loop_join_keeps_rows_of_zero_column_inputs() {
        // `OneRowExec` emits one row and no column; the join output then
        // has no column either but must still carry its row count.
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new());
        let cross =
            |left: Arc<dyn ExecutionPlan>, right: Arc<dyn ExecutionPlan>| NestedLoopJoinExec {
                left,
                right,
                join_type: ast::JoinType::Cross,
                condition: arneb_planner::JoinCondition::None,
                memory_pool: Arc::clone(&pool),
            };
        assert_eq!(
            run_nlj(cross(Arc::new(OneRowExec), Arc::new(OneRowExec)))
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            run_nlj(cross(
                Arc::new(OneRowExec),
                nlj_int_scan("b", vec![1, 2, 3])
            ))
            .await
            .unwrap(),
            3
        );
        assert_eq!(
            run_nlj(cross(nlj_int_scan("a", vec![1, 2]), Arc::new(OneRowExec)))
                .await
                .unwrap(),
            2
        );
    }

    #[test]
    fn count_star_column_counts_a_zero_column_batch() {
        let schema = Arc::new(Schema::empty());
        let batch = batch_with_row_count(schema, vec![], 4).unwrap();
        assert_eq!(count_star_column(&batch).len(), 4);
    }

    #[tokio::test]
    async fn nested_loop_join_accounts_and_releases_its_memory() {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024 * 1024));
        let join = NestedLoopJoinExec {
            left: nlj_int_scan("a", vec![1, 2]),
            right: nlj_int_scan("b", vec![10, 20, 30]),
            join_type: ast::JoinType::Cross,
            condition: arneb_planner::JoinCondition::None,
            memory_pool: Arc::clone(&pool),
        };
        assert_eq!(run_nlj(join).await.unwrap(), 6);
        assert!(pool.reserved_peak() > 0, "the join reserved nothing");
        assert_eq!(
            pool.reserved(),
            0,
            "the join's reservation outlived its output"
        );
    }

    #[tokio::test]
    async fn nested_loop_join_under_the_limit_matches_the_unbounded_result() {
        // Same rows with and without a (generous) limit; a filtered join
        // (a < b) so the condition path is exercised too.
        let cond = arneb_planner::JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Lt,
            right: Box::new(PlanExpr::Column {
                index: 1,
                name: "b".to_string(),
                span: None,
            }),
            span: None,
        });
        let mut counts = Vec::new();
        for pool in [
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new())
                as Arc<dyn crate::memory_pool::MemoryPool>,
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(64 * 1024 * 1024)),
        ] {
            let join = NestedLoopJoinExec {
                left: nlj_int_scan("a", (0..50).collect()),
                right: nlj_int_scan("b", (0..50).collect()),
                join_type: ast::JoinType::Inner,
                condition: cond.clone(),
                memory_pool: pool,
            };
            counts.push(run_nlj(join).await.unwrap());
        }
        assert_eq!(counts, vec![50 * 49 / 2, 50 * 49 / 2]);
    }

    #[tokio::test]
    async fn explain_exec() {
        let plan = LogicalPlan::TableScan {
            table: arneb_common::types::TableReference::table("test"),
            schema: vec![ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let explain = ExplainExec {
            plan,
            analyze_inner: None,
        };
        let stream = explain.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        let text = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(text.value(0).contains("TableScan"));
        // Plain EXPLAIN must not emit the runtime header.
        assert!(!text.value(0).contains("Actual:"));
    }

    #[tokio::test]
    async fn explain_analyze_emits_actual_rows() {
        // Use a OneRowExec inner — it deterministically produces one
        // empty row — so the analyze path can be exercised without
        // pulling in a real DataSource.
        let plan = LogicalPlan::TableScan {
            table: arneb_common::types::TableReference::table("test"),
            schema: vec![ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let analyze_inner: Arc<dyn ExecutionPlan> = Arc::new(OneRowExec);
        let explain = ExplainExec {
            plan,
            analyze_inner: Some(analyze_inner),
        };
        let stream = explain.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.len(), 1);
        let text = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let out = text.value(0);
        assert!(out.contains("Actual: rows=1"), "missing header: {out}");
        assert!(out.contains("batches=1"), "missing batches: {out}");
        assert!(out.contains("---"), "missing separator: {out}");
        // The original plan still follows.
        assert!(out.contains("TableScan"), "missing inner plan: {out}");
    }

    // -----------------------------------------------------------
    // A1.4: cross-fragment dynamic filter scan-side tests
    // -----------------------------------------------------------

    fn build_scan_with_df(
        consumed: Vec<arneb_planner::DynamicFilterConsumer>,
        collector: Option<crate::dynamic_filter_collector::DynamicFilterCollector>,
        enabled: bool,
        timeout: std::time::Duration,
    ) -> ScanExec {
        ScanExec {
            source: make_test_source(),
            _table_name: "t".to_string(),
            scan_context: ScanContext::default(),
            dynamic_filters: Default::default(),
            dynamic_filters_consumed: consumed,
            dynamic_filter_collector: collector,
            dynamic_filtering_enabled: enabled,
            dynamic_filtering_wait_timeout: timeout,
            scan_task_index: 0,
            scan_task_count: 1,
        }
    }

    fn consumer(
        df_id: u32,
        col_index: usize,
        col_name: &str,
    ) -> arneb_planner::DynamicFilterConsumer {
        arneb_planner::DynamicFilterConsumer {
            id: arneb_common::DynamicFilterId(df_id),
            column_index: col_index,
            column_name: col_name.to_string(),
            probe_side: false,
        }
    }

    #[tokio::test]
    async fn df_flag_off_skips_wait_even_with_annotations() {
        // Flag off → no wait, no filter added even if collector has Domains ready.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            arneb_common::Domain::All,
        )]);
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            Some(collector),
            false, // flag OFF
            std::time::Duration::from_millis(50),
        );
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        assert!(filters.is_empty(), "flag off must skip the wait");
        // Scan still executes successfully — feature is inert.
        let stream = scan.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    #[tokio::test]
    async fn df_flag_off_still_awaits_probe_side_consumers() {
        // A probe-side consumer is awaited with the flag off; a regular
        // consumer on the same scan is still skipped.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([
            (arneb_common::DynamicFilterId(0), arneb_common::Domain::All),
            (arneb_common::DynamicFilterId(1), arneb_common::Domain::All),
        ]);
        let mut probe_side = consumer(1, 0, "id");
        probe_side.probe_side = true;
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id"), probe_side],
            Some(collector),
            false, // flag OFF
            std::time::Duration::from_millis(50),
        );
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        assert_eq!(filters.len(), 1, "only the probe-side consumer is awaited");
        assert_eq!(filters[0].domain, arneb_common::Domain::All);
    }

    #[tokio::test]
    async fn df_probe_side_timeout_becomes_late_filter() {
        // A probe-side filter that misses the wait is kept as a late
        // filter that resolves once published, instead of being dropped.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let mut probe_side = consumer(0, 0, "id");
        probe_side.probe_side = true;
        let scan = build_scan_with_df(
            vec![probe_side],
            Some(collector.clone()),
            false,
            std::time::Duration::from_millis(20),
        );
        let filters = scan.collect_cross_fragment_filters().await;
        assert!(filters.resolved.is_empty());
        assert_eq!(filters.late.len(), 1);
        let late = filters.late[0].domain.clone();
        assert_eq!(late.get(), None);

        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]);
        collector
            .insert(arneb_common::DynamicFilterId(0), domain.clone())
            .await;
        assert_eq!(late.get(), Some(&domain));
    }

    #[tokio::test]
    async fn df_regular_timeout_is_not_kept_late() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(20),
        );
        let filters = scan.collect_cross_fragment_filters().await;
        assert!(filters.resolved.is_empty());
        assert!(filters.late.is_empty());
    }

    // A scan waits for all of its consumed filters under ONE deadline. Waiting
    // for each in turn with a fresh timeout stalls a scan whose producers are
    // all late for N x timeout (SF30 TPC-DS q65: three filters, 30 s idle).

    fn insert_after(
        collector: &crate::dynamic_filter_collector::DynamicFilterCollector,
        df_id: u32,
        delay_ms: u64,
        value: i32,
    ) {
        let collector = collector.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            collector
                .insert(
                    arneb_common::DynamicFilterId(df_id),
                    arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(value)]),
                )
                .await;
        });
    }

    #[tokio::test]
    async fn df_unresolved_filters_share_one_wait() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let scan = build_scan_with_df(
            vec![
                consumer(0, 0, "id"),
                consumer(1, 0, "id"),
                consumer(2, 0, "id"),
            ],
            Some(collector),
            true,
            std::time::Duration::from_millis(300),
        );
        let start = std::time::Instant::now();
        let filters = scan.collect_cross_fragment_filters().await;
        let elapsed = start.elapsed();
        assert!(filters.resolved.is_empty());
        assert!(
            elapsed < std::time::Duration::from_millis(600),
            "three unresolved filters waited {elapsed:?}; one 300 ms deadline expected"
        );
    }

    #[tokio::test]
    async fn df_probe_side_filters_share_one_wait_and_stay_late() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let mut a = consumer(0, 0, "id");
        a.probe_side = true;
        let mut b = consumer(1, 0, "id");
        b.probe_side = true;
        let scan = build_scan_with_df(
            vec![a, b],
            Some(collector.clone()),
            true,
            std::time::Duration::from_millis(300),
        );
        let start = std::time::Instant::now();
        let filters = scan.collect_cross_fragment_filters().await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "two unresolved probe-side filters waited {elapsed:?}"
        );
        assert!(filters.resolved.is_empty());
        assert_eq!(filters.late.len(), 2);

        // Both still resolve once published.
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]);
        collector
            .insert(arneb_common::DynamicFilterId(1), domain.clone())
            .await;
        let late_b = filters
            .late
            .iter()
            .find(|l| l.domain.df_id == arneb_common::DynamicFilterId(1))
            .expect("late filter for df 1");
        assert_eq!(late_b.domain.get(), Some(&domain));
    }

    #[tokio::test]
    async fn df_filter_published_within_the_deadline_is_applied_behind_an_unresolved_one() {
        // df 0 never resolves; df 1 arrives at 100 ms, inside the 300 ms deadline.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        insert_after(&collector, 1, 100, 7);
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id"), consumer(1, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(300),
        );
        let start = std::time::Instant::now();
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        let elapsed = start.elapsed();
        assert_eq!(filters.len(), 1, "{filters:?}");
        assert_eq!(
            filters[0].domain,
            arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(7)])
        );
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "{elapsed:?}"
        );
    }

    #[tokio::test]
    async fn df_filter_published_after_the_deadline_does_not_extend_the_wait() {
        // df 0 never resolves; df 1 arrives at 450 ms, after the 300 ms deadline.
        // The scan must start at the deadline, not wait on for df 1.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        insert_after(&collector, 1, 450, 7);
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id"), consumer(1, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(300),
        );
        let start = std::time::Instant::now();
        let _ = scan.collect_cross_fragment_filters().await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(420),
            "waited {elapsed:?}: a filter after the deadline extended the wait"
        );
    }

    #[tokio::test]
    async fn df_filters_resolving_in_reverse_order_are_all_applied() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        insert_after(&collector, 1, 30, 11);
        insert_after(&collector, 0, 80, 10);
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id"), consumer(1, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(1000),
        );
        let start = std::time::Instant::now();
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        let elapsed = start.elapsed();
        let mut values: Vec<_> = filters.iter().map(|f| f.domain.clone()).collect();
        values.sort_by_key(|d| format!("{d:?}"));
        assert_eq!(
            values,
            vec![
                arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(10)]),
                arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(11)]),
            ]
        );
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "{elapsed:?}"
        );
    }

    #[tokio::test]
    async fn df_late_filter_prunes_scan_output_after_it_arrives() {
        // Projection [2, 0] puts source column `id` at output position 1.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let mut probe_side = consumer(0, 0, "id");
        probe_side.probe_side = true;
        let mut scan = build_scan_with_df(
            vec![probe_side],
            Some(collector.clone()),
            false,
            std::time::Duration::from_millis(20),
        );
        scan.scan_context = ScanContext::default().with_projection(vec![2, 0]);
        let stream = scan.execute(0).await.unwrap();
        collector
            .insert(
                arneb_common::DynamicFilterId(0),
                arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]),
            )
            .await;
        let batches = collect_stream(stream).await.unwrap();
        let ids: Vec<i32> = batches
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
        assert_eq!(ids, vec![2]);
    }

    #[test]
    fn domain_mask_bloom_and_values_never_match_null() {
        let mut bloom = arneb_common::BloomFilter::with_fixed_params();
        bloom.insert(&ScalarValue::Int64(10));
        let column: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), Some(11), None]));
        let mask = domain_mask(&arneb_common::Domain::Bloom(bloom), &column).unwrap();
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(false)]
        );

        let values = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int64(11)]);
        let mask = domain_mask(&values, &column).unwrap();
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            vec![Some(false), Some(true), Some(false)]
        );
    }

    #[tokio::test]
    async fn df_no_collector_skips_wait() {
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            None, // no collector
            true, // flag ON, but nothing to wait on
            std::time::Duration::from_millis(50),
        );
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        assert!(filters.is_empty());
    }

    #[tokio::test]
    async fn df_resolved_domain_becomes_dynamic_filter_domain() {
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]);
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            domain.clone(),
        )]);
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(50),
        );
        let domains = scan.collect_cross_fragment_filters().await.resolved;
        assert_eq!(domains.len(), 1, "one domain expected, got {domains:?}");
        assert_eq!(domains[0].column_index, 0);
        assert_eq!(domains[0].column_name, "id");
        assert_eq!(domains[0].domain, domain);
    }

    #[tokio::test]
    async fn df_wait_times_out_and_scan_proceeds() {
        // Flag ON, collector exists, but the Domain never arrives.
        // The wait must time out within the configured timeout AND
        // the scan must still execute successfully (sound fallback).
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(50),
        );
        let started = std::time::Instant::now();
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        let elapsed = started.elapsed();
        assert!(
            filters.is_empty(),
            "timeout must drop the filter, not synthesise one"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "wait did not respect timeout (elapsed: {elapsed:?})"
        );
        // Scan still works, returning all rows since no filter was applied.
        let stream = scan.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    #[tokio::test]
    async fn df_pending_then_resolved_via_insert() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let collector_for_send = collector.clone();

        // Insert the Domain shortly after the scan starts waiting.
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            collector_for_send
                .insert(
                    arneb_common::DynamicFilterId(0),
                    arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(1)]),
                )
                .await;
        });

        let scan = build_scan_with_df(
            vec![consumer(0, 0, "id")],
            Some(collector),
            true,
            std::time::Duration::from_millis(500),
        );
        let filters = scan.collect_cross_fragment_filters().await.resolved;
        assert_eq!(filters.len(), 1);
    }

    #[tokio::test]
    async fn df_consumer_index_is_source_space_under_projection_pushdown() {
        // The planner tags a cross-fragment consumer on the logical TableScan
        // after remapping through Projection nodes (`tag_consumer`), so
        // `column_index` is a SOURCE column index. Projection pushdown then
        // narrows the physical scan to a subset of columns; a consumer on a
        // column that is not the first projected one (or whose source index
        // is not its position in the projection) must still land on that
        // source column — not be dropped because the index does not fit the
        // projection list.
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int64(2)]);
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            domain.clone(),
        )]);
        // `value` is source column 2; the scan only reads [0, 2].
        let mut scan = build_scan_with_df(
            vec![consumer(0, 2, "value")],
            Some(collector),
            true,
            std::time::Duration::from_millis(50),
        );
        scan.scan_context.projection = Some(vec![0, 2]);
        let domains = scan.collect_cross_fragment_filters().await.resolved;
        assert_eq!(domains.len(), 1, "domain must not be dropped: {domains:?}");
        assert_eq!(domains[0].column_index, 2, "source index must be preserved");
        assert_eq!(domains[0].column_name, "value");
        assert_eq!(domains[0].domain, domain);
    }

    #[tokio::test]
    async fn df_consumer_index_single_column_projection_not_first() {
        // q22 shape: orders scan projected to [o_custkey] only, consumer on
        // source column 1. `proj.get(1)` on a one-element projection is None,
        // which used to drop the domain silently.
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Utf8("b".into())]);
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            domain.clone(),
        )]);
        let mut scan = build_scan_with_df(
            vec![consumer(0, 1, "name")],
            Some(collector),
            true,
            std::time::Duration::from_millis(50),
        );
        scan.scan_context.projection = Some(vec![1]);
        let domains = scan.collect_cross_fragment_filters().await.resolved;
        assert_eq!(domains.len(), 1, "domain must not be dropped: {domains:?}");
        assert_eq!(domains[0].column_index, 1);
        assert_eq!(domains[0].column_name, "name");
    }

    #[tokio::test]
    async fn df_consumer_index_beyond_source_schema_is_dropped_and_scan_runs() {
        // Failure path: a consumer whose source index does not exist in this
        // scan's schema is dropped (never applied to the wrong column) and
        // the scan still executes with every row.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(1)]),
        )]);
        let mut scan = build_scan_with_df(
            vec![consumer(0, 7, "ghost")],
            Some(collector),
            true,
            std::time::Duration::from_millis(50),
        );
        scan.scan_context.projection = Some(vec![0]);
        let domains = scan.collect_cross_fragment_filters().await.resolved;
        assert!(
            domains.is_empty(),
            "out-of-range consumer must be dropped: {domains:?}"
        );
        let stream = scan.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    // ---- #205: the cross-fragment wait must not block `execute()` ----
    //
    // A join opens its probe input before its build input. When the probe
    // scan waits for a filter inside `execute()`, a build in the same task
    // cannot start until the wait times out, so the filter it publishes
    // always comes too late.

    fn recording_scan_with_df(
        collector: crate::dynamic_filter_collector::DynamicFilterCollector,
        timeout: std::time::Duration,
    ) -> (ScanExec, Arc<ContextRecordingSource>) {
        let source = Arc::new(ContextRecordingSource {
            inner: make_test_source(),
            seen: Default::default(),
        });
        let mut scan =
            build_scan_with_df(vec![consumer(0, 0, "id")], Some(collector), true, timeout);
        scan.source = source.clone();
        (scan, source)
    }

    #[tokio::test]
    async fn df_scan_execute_returns_before_its_filter_resolves() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let (scan, source) =
            recording_scan_with_df(collector.clone(), std::time::Duration::from_secs(5));

        let stream = tokio::time::timeout(std::time::Duration::from_millis(500), scan.execute(0))
            .await
            .expect("execute() must not wait for a cross-fragment filter")
            .unwrap();

        // Published after execute() returned, before the stream is polled:
        // the scan must still read with it.
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]);
        collector
            .insert(arneb_common::DynamicFilterId(0), domain.clone())
            .await;
        collect_stream(stream).await.unwrap();

        let seen = source.seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "the source is scanned exactly once");
        assert_eq!(seen[0].dynamic_filter_domains.len(), 1);
        assert_eq!(seen[0].dynamic_filter_domains[0].domain, domain);
    }

    // ---- #534 follow-up: a filter the scan's own task produced ----
    //
    // A hash join publishes the key set of the same build it injects into its
    // probe scan as `id IN (…)`. In the join's own task the scan should take
    // neither a second copy of that list nor a coordinator round trip.

    fn in_list(index: usize, values: &[i32]) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(PlanExpr::Column {
                index,
                name: "id".into(),
                span: None,
            }),
            list: values
                .iter()
                .map(|v| PlanExpr::Literal {
                    value: ScalarValue::Int32(*v),
                    span: None,
                })
                .collect(),
            negated: false,
            span: None,
        }
    }

    fn int32_domain(values: &[i32]) -> arneb_common::Domain {
        arneb_common::Domain::DistinctValues(
            values.iter().map(|v| ScalarValue::Int32(*v)).collect(),
        )
    }

    fn df_domain(column_index: usize, values: &[i32]) -> DynamicFilterDomain {
        DynamicFilterDomain {
            column_index,
            column_name: "id".into(),
            domain: int32_domain(values),
        }
    }

    #[test]
    fn local_filter_matches_the_same_key_set_in_any_order() {
        let local = [in_list(0, &[3, 1, 2])];
        assert!(local_filter_matches(&local, &df_domain(0, &[1, 2, 3])));
        // Another set of the same size, another column, a subset: kept.
        assert!(!local_filter_matches(&local, &df_domain(0, &[1, 2, 4])));
        assert!(!local_filter_matches(&local, &df_domain(1, &[1, 2, 3])));
        assert!(!local_filter_matches(&local, &df_domain(0, &[1, 2])));
        let range = DynamicFilterDomain {
            column_index: 0,
            column_name: "id".into(),
            domain: arneb_common::Domain::Range {
                min: ScalarValue::Int32(1),
                max: ScalarValue::Int32(3),
                nullable: false,
            },
        };
        assert!(!local_filter_matches(&local, &range));
    }

    #[tokio::test]
    async fn df_scan_drops_a_domain_its_local_in_list_already_holds() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        collector
            .insert(arneb_common::DynamicFilterId(0), int32_domain(&[2, 1]))
            .await;
        let (scan, source) = recording_scan_with_df(collector, std::time::Duration::from_secs(5));
        scan.inject_dynamic_filter(in_list(0, &[1, 2]), 0);
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();

        let seen = source.seen.lock().unwrap();
        assert!(seen[0].dynamic_filter_domains.is_empty(), "{:?}", seen[0]);
        assert_eq!(seen[0].filters, vec![in_list(0, &[1, 2])]);
    }

    #[tokio::test]
    async fn df_scan_keeps_a_domain_its_local_in_list_does_not_hold() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        collector
            .insert(arneb_common::DynamicFilterId(0), int32_domain(&[2]))
            .await;
        let (scan, source) = recording_scan_with_df(collector, std::time::Duration::from_secs(5));
        scan.inject_dynamic_filter(in_list(0, &[1, 2]), 0);
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();

        let seen = source.seen.lock().unwrap();
        assert_eq!(seen[0].dynamic_filter_domains.len(), 1);
        assert_eq!(seen[0].filters.len(), 2, "{:?}", seen[0].filters);
    }

    #[tokio::test]
    async fn df_scan_skips_a_filter_its_own_task_resolved_and_injected() {
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        collector
            .resolve_local(arneb_common::DynamicFilterId(0), int32_domain(&[1, 2]))
            .await;
        let (scan, source) =
            recording_scan_with_df(collector.clone(), std::time::Duration::from_secs(5));
        scan.inject_dynamic_filter(in_list(0, &[1, 2]), 0);

        let filters = scan.collect_cross_fragment_filters().await;
        assert!(filters.resolved.is_empty(), "{:?}", filters.resolved);
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();
        let seen = source.seen.lock().unwrap();
        assert!(seen[0].dynamic_filter_domains.is_empty());
        assert_eq!(seen[0].filters, vec![in_list(0, &[1, 2])]);
    }

    #[tokio::test]
    async fn df_scan_without_a_local_in_list_still_applies_a_local_filter() {
        // A single-partition probe join injects nothing: the Domain from
        // its own task is the scan's only filter on that column.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        collector
            .resolve_local(arneb_common::DynamicFilterId(0), int32_domain(&[2]))
            .await;
        let (scan, source) = recording_scan_with_df(collector, std::time::Duration::from_secs(5));
        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();
        let seen = source.seen.lock().unwrap();
        assert_eq!(seen[0].dynamic_filter_domains.len(), 1);
        assert_eq!(seen[0].dynamic_filter_domains[0].domain, int32_domain(&[2]));
    }

    #[tokio::test]
    async fn df_scan_with_never_published_filter_waits_on_poll_then_reads_all() {
        // Failure path: the producer never publishes. execute() still
        // returns at once; the stream waits out the timeout, then reads
        // every row without a filter.
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::new();
        let timeout = std::time::Duration::from_millis(1500);
        let (scan, source) = recording_scan_with_df(collector, timeout);

        let started = std::time::Instant::now();
        let stream = tokio::time::timeout(std::time::Duration::from_millis(500), scan.execute(0))
            .await
            .expect("execute() must not wait for a cross-fragment filter")
            .unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let elapsed = started.elapsed();

        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        assert!(
            elapsed >= timeout,
            "the stream must still wait for the filter (elapsed {elapsed:?})"
        );
        let seen = source.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].dynamic_filter_domains.is_empty());
    }

    #[tokio::test]
    async fn df_scan_uses_filter_published_before_execute() {
        // Reverse order: the filter is already there when the scan opens.
        let domain = arneb_common::Domain::DistinctValues(vec![ScalarValue::Int32(2)]);
        let collector = crate::dynamic_filter_collector::DynamicFilterCollector::with_pending([(
            arneb_common::DynamicFilterId(0),
            domain.clone(),
        )]);
        let (scan, source) = recording_scan_with_df(collector, std::time::Duration::from_secs(5));

        collect_stream(scan.execute(0).await.unwrap())
            .await
            .unwrap();

        let seen = source.seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].dynamic_filter_domains.len(), 1);
        assert_eq!(seen[0].dynamic_filter_domains[0].domain, domain);
    }

    // ---- CoalescingStream (N2-Q18) ----

    fn int_batch(schema: &arrow::datatypes::SchemaRef, vals: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vals.to_vec()))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn coalescing_merges_small_batches_preserving_order() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        // 10 single-row batches → target 4 rows.
        let batches: Vec<RecordBatch> = (0..10).map(|i| int_batch(&schema, &[i])).collect();
        let inner = stream_from_batches(schema.clone(), batches);
        let coalesced = Box::pin(CoalescingStream::new(inner, 4));
        let out = collect_stream(coalesced).await.unwrap();
        // 10 rows / target 4 → batches of 4,4,2.
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].num_rows(), 4);
        assert_eq!(out[1].num_rows(), 4);
        assert_eq!(out[2].num_rows(), 2);
        // Order + content preserved: flatten and compare to 0..10.
        let mut seen = Vec::new();
        for b in &out {
            let col = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..col.len() {
                seen.push(col.value(i));
            }
        }
        assert_eq!(seen, (0..10).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn coalescing_drops_empty_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        let batches = vec![
            int_batch(&schema, &[1, 2]),
            int_batch(&schema, &[]),
            int_batch(&schema, &[3]),
        ];
        let inner = stream_from_batches(schema.clone(), batches);
        let coalesced = Box::pin(CoalescingStream::new(inner, 8192));
        let out = collect_stream(coalesced).await.unwrap();
        // All fits under target → one coalesced batch, 3 rows, no empty.
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn coalescing_passes_through_single_large_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        let big: Vec<i32> = (0..1000).collect();
        let inner = stream_from_batches(schema.clone(), vec![int_batch(&schema, &big)]);
        let coalesced = Box::pin(CoalescingStream::new(inner, 8192));
        let out = collect_stream(coalesced).await.unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].num_rows(), 1000);
    }

    /// A coalescing stream reserving on a fresh unbounded pool, with the
    /// pool and the peak returned for inspection.
    fn tracked_coalescing(
        inner: SendableRecordBatchStream,
        target_rows: usize,
    ) -> (
        Pin<Box<CoalescingStream>>,
        Arc<dyn crate::memory_pool::MemoryPool>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new());
        let reservation =
            crate::memory_pool::MemoryConsumer::new("ExchangeExec").register(Arc::clone(&pool));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stream = Box::pin(CoalescingStream::with_reservation(
            inner,
            target_rows,
            reservation,
            Arc::clone(&peak),
        ));
        (stream, pool, peak)
    }

    #[tokio::test]
    async fn coalescing_reserves_buffered_and_emitted_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        let batches: Vec<RecordBatch> = (0..10)
            .map(|i| int_batch(&schema, &(i * 100..i * 100 + 100).collect::<Vec<_>>()))
            .collect();
        let input_bytes: Vec<usize> = batches.iter().map(record_batch_bytes).collect();
        let inner = stream_from_batches(schema.clone(), batches.clone());
        let (mut stream, pool, peak) = tracked_coalescing(inner, 400);
        assert_eq!(pool.reserved(), 0);

        let mut out = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            // The emitted batch stays reserved until the next poll.
            assert_eq!(pool.reserved(), record_batch_bytes(&batch));
            out.push(batch);
        }
        // End of stream: nothing is held any more.
        assert_eq!(pool.reserved(), 0);
        // Four inputs plus their concatenation were alive together.
        let four_inputs: usize = input_bytes[..4].iter().sum();
        assert_eq!(
            peak.load(std::sync::atomic::Ordering::Relaxed),
            four_inputs + record_batch_bytes(&out[0])
        );
        // Results are unchanged by the accounting.
        assert_eq!(
            compute::concat_batches(&schema, &out).unwrap(),
            compute::concat_batches(&schema, &batches).unwrap()
        );
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn coalescing_reservation_tracks_the_buffer_while_pending() {
        // Batches arrive through a channel, so the buffer fills across
        // `Pending` polls the way a Flight stream fills it.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        let (tx, rx) =
            tokio::sync::mpsc::channel::<Result<RecordBatch, arneb_common::error::ArnebError>>(8);
        struct ChannelStream {
            schema: arrow::datatypes::SchemaRef,
            rx: tokio::sync::mpsc::Receiver<Result<RecordBatch, arneb_common::error::ArnebError>>,
        }
        impl Stream for ChannelStream {
            type Item = Result<RecordBatch, arneb_common::error::ArnebError>;
            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.rx.poll_recv(cx)
            }
        }
        impl RecordBatchStream for ChannelStream {
            fn schema(&self) -> arrow::datatypes::SchemaRef {
                self.schema.clone()
            }
        }
        let inner: SendableRecordBatchStream = Box::pin(ChannelStream {
            schema: schema.clone(),
            rx,
        });
        let (mut stream, pool, _peak) = tracked_coalescing(inner, 300);
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        let a = int_batch(&schema, &(0..100).collect::<Vec<_>>());
        let b = int_batch(&schema, &(100..200).collect::<Vec<_>>());
        tx.send(Ok(a.clone())).await.unwrap();
        assert!(stream.as_mut().poll_next(&mut cx).is_pending());
        assert_eq!(pool.reserved(), record_batch_bytes(&a));
        tx.send(Ok(b.clone())).await.unwrap();
        assert!(stream.as_mut().poll_next(&mut cx).is_pending());
        assert_eq!(
            pool.reserved(),
            record_batch_bytes(&a) + record_batch_bytes(&b)
        );

        // Dropping the stream mid-buffer releases everything it held.
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }

    // ---- collect_probe_within_budget / prepend_batches (q18 OOM fix) ----

    fn i32_batch(vals: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vals))]).unwrap()
    }

    fn i32_stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        stream_from_batches(schema, batches)
    }

    fn total_rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(|b| b.num_rows()).sum()
    }

    #[tokio::test]
    async fn collect_probe_within_budget_fits_under_generous_pool() {
        let batches = vec![
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
        ];
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(1_000_000));
        let outcome = collect_probe_within_budget(i32_stream(batches), pool, "test.probe", None)
            .await
            .unwrap();
        match outcome {
            ProbeCollect::Fits { batches, .. } => assert_eq!(total_rows(&batches), 3000),
            ProbeCollect::Overflow { .. } => panic!("generous pool should not overflow"),
        }
    }

    #[tokio::test]
    async fn collect_probe_within_budget_overflows_and_preserves_all_rows() {
        let batches = vec![
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
        ];
        // One 1000-row Int32 batch ≈ 4 KB; a 5 KB pool admits the first and
        // refuses the second → Overflow, with no rows lost.
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(5_000));
        let outcome = collect_probe_within_budget(i32_stream(batches), pool, "test.probe", None)
            .await
            .unwrap();
        match outcome {
            ProbeCollect::Overflow { prefix, rest } => {
                let rest_batches = collect_stream(rest).await.unwrap();
                assert_eq!(
                    total_rows(&prefix) + total_rows(&rest_batches),
                    3000,
                    "prefix + rest must preserve every probe row"
                );
                assert!(
                    !prefix.is_empty(),
                    "prefix holds the batches pulled before overflow"
                );
                assert!(
                    !rest_batches.is_empty(),
                    "rest holds the un-consumed remainder"
                );
            }
            ProbeCollect::Fits { .. } => panic!("tight pool must overflow"),
        }
    }

    #[tokio::test]
    async fn collect_probe_within_budget_streams_when_cap_exceeded_despite_generous_pool() {
        // The q08 peak fix: a GENEROUS pool would collect the whole probe,
        // but a small dedicated `max_bytes` cap forces the large probe to
        // stream (Overflow) — bounding the no-spill probe peak without
        // touching the pool / build-spill headroom. All rows preserved.
        let batches = vec![
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
            i32_batch((0..1000).collect()),
        ];
        let pool: Arc<dyn crate::memory_pool::MemoryPool> =
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(1_000_000)); // generous
                                                                            // One 1000-row Int32 batch ≈ 4 KB; a 5 KB cap admits the first and
                                                                            // refuses the second → Overflow despite the roomy pool.
        let outcome =
            collect_probe_within_budget(i32_stream(batches), pool, "test.probe", Some(5_000))
                .await
                .unwrap();
        match outcome {
            ProbeCollect::Overflow { prefix, rest } => {
                let rest_batches = collect_stream(rest).await.unwrap();
                assert_eq!(
                    total_rows(&prefix) + total_rows(&rest_batches),
                    3000,
                    "cap overflow must still preserve every probe row"
                );
                assert!(!prefix.is_empty());
                assert!(!rest_batches.is_empty());
            }
            ProbeCollect::Fits { .. } => {
                panic!("a small max_bytes cap must overflow even under a generous pool")
            }
        }
    }

    #[tokio::test]
    async fn prepend_batches_yields_prefix_then_rest_in_order() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        let prefix = vec![i32_batch(vec![1, 2]), i32_batch(vec![3])];
        let rest = i32_stream(vec![i32_batch(vec![4, 5]), i32_batch(vec![6])]);
        let chained = prepend_batches(schema, prefix, rest);
        let out = collect_stream(chained).await.unwrap();
        let all: Vec<i32> = out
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
        assert_eq!(all, vec![1, 2, 3, 4, 5, 6]);
    }

    /// `COUNT(DISTINCT v)` over 20 000 distinct strings, optionally grouped
    /// by `k = i % 4`, read from `partitions` input partitions.
    fn count_distinct_strings(
        grouped: bool,
        partitions: usize,
        memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ) -> HashAggregateExec {
        let aggr = PlanExpr::Function {
            name: "COUNT".to_string(),
            args: vec![PlanExpr::Column {
                index: 1,
                name: "v".to_string(),
                span: None,
            }],
            distinct: true,
            order_by: None,
            span: None,
        };
        let count = ColumnInfo {
            name: "cnt".to_string(),
            data_type: DataType::Int64,
            nullable: false,
        };
        aggregate_strings(grouped, partitions, memory_pool, aggr, count)
    }

    /// `percentile_disc(0.5) WITHIN GROUP (ORDER BY v)` over the same input
    /// as [`count_distinct_strings`].
    fn median_of_strings(
        grouped: bool,
        partitions: usize,
        memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
    ) -> HashAggregateExec {
        let v = PlanExpr::Column {
            index: 1,
            name: "v".to_string(),
            span: None,
        };
        let aggr = PlanExpr::Function {
            name: "PERCENTILE_DISC".to_string(),
            args: vec![PlanExpr::Literal {
                value: ScalarValue::Float64(0.5),
                span: None,
            }],
            distinct: false,
            order_by: Some(Box::new(vec![arneb_planner::SortExpr {
                expr: v,
                asc: true,
                nulls_first: false,
            }])),
            span: None,
        };
        let median = ColumnInfo {
            name: "median".to_string(),
            data_type: DataType::Utf8,
            nullable: true,
        };
        aggregate_strings(grouped, partitions, memory_pool, aggr, median)
    }

    /// `aggr` (output column `out`) over 20 000 distinct strings `v`,
    /// optionally grouped by `k = i % 4`, read from `partitions` input
    /// partitions.
    fn aggregate_strings(
        grouped: bool,
        partitions: usize,
        memory_pool: Arc<dyn crate::memory_pool::MemoryPool>,
        aggr: PlanExpr,
        out: ColumnInfo,
    ) -> HashAggregateExec {
        let columns = vec![
            ColumnInfo {
                name: "k".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "v".to_string(),
                data_type: DataType::Utf8,
                nullable: false,
            },
        ];
        let arrow_schema = crate::datasource::column_info_to_arrow_schema(&columns);
        let rows_per_partition = 20_000 / partitions;
        let batches = (0..partitions)
            .map(|p| {
                let range = p * rows_per_partition..(p + 1) * rows_per_partition;
                let keys: Vec<i32> = range.clone().map(|i| (i % 4) as i32).collect();
                let values: Vec<String> = range.map(|i| format!("distinct-value-{i:08}")).collect();
                vec![RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(keys)),
                        Arc::new(arrow::array::StringArray::from(values)),
                    ],
                )
                .unwrap()]
            })
            .collect();
        let input: Arc<dyn ExecutionPlan> = Arc::new(PartitionedBatchInput {
            columns: columns.clone(),
            batches,
            partitioning: crate::partitioning::Partitioning::UnknownPartitioning(partitions),
        });
        HashAggregateExec {
            input,
            group_by: if grouped {
                vec![PlanExpr::Column {
                    index: 0,
                    name: "k".to_string(),
                    span: None,
                }]
            } else {
                Vec::new()
            },
            aggr_exprs: vec![aggr],
            output_schema: if grouped {
                vec![columns[0].clone(), out]
            } else {
                vec![out]
            },
            output_order: None,
            estimated_groups: None,
            memory_pool,
        }
    }

    /// Every DISTINCT aggregate path (single partition and parallel, with
    /// and without GROUP BY) reserves its distinct values against the pool:
    /// it fails with ResourceExhausted under a tight pool instead of growing
    /// untracked.
    #[tokio::test]
    async fn distinct_aggregates_fail_fast_under_a_tight_pool() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        for grouped in [false, true] {
            for partitions in [1, 4] {
                let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
                let agg = count_distinct_strings(grouped, partitions, pool.clone());
                match agg.execute(0).await {
                    Err(ExecutionError::ResourceExhausted(_)) => {}
                    Err(other) => panic!(
                        "grouped={grouped} partitions={partitions}: expected \
                         ResourceExhausted, got {other:?}"
                    ),
                    Ok(_) => panic!(
                        "grouped={grouped} partitions={partitions}: 20 000 distinct strings \
                         fit in a 64 KiB pool, so the distinct set is not reserved"
                    ),
                }
                assert_eq!(pool.reserved(), 0, "a failed aggregate releases its bytes");
            }
        }
    }

    /// Percentiles buffer every value of a group: under a tight pool they
    /// fail with ResourceExhausted instead of growing untracked, and with
    /// room their peak reservation covers the values.
    #[tokio::test]
    async fn percentiles_reserve_the_values_they_buffer() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        for grouped in [false, true] {
            for partitions in [1, 4] {
                let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
                let agg = median_of_strings(grouped, partitions, pool.clone());
                // The error surfaces from `execute` or while collecting.
                let tight = match agg.execute(0).await {
                    Ok(stream) => collect_stream(stream)
                        .await
                        .map(|_| ())
                        .map_err(|e| format!("{e:?}")),
                    Err(e) => Err(format!("{e:?}")),
                };
                assert!(
                    tight
                        .as_ref()
                        .is_err_and(|e| e.contains("ResourceExhausted")),
                    "grouped={grouped} partitions={partitions}: expected \
                     ResourceExhausted, got {tight:?}"
                );
                assert_eq!(pool.reserved(), 0, "a failed aggregate releases its bytes");

                let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 << 20));
                let agg = median_of_strings(grouped, partitions, pool.clone());
                let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                assert_eq!(rows, if grouped { 4 } else { 1 });
                assert!(
                    pool.reserved_peak() > 20_000 * 23,
                    "grouped={grouped} partitions={partitions}: peak {} does not cover \
                     the buffered values",
                    pool.reserved_peak()
                );
                assert_eq!(pool.reserved(), 0, "the aggregate releases its bytes");
            }
        }
    }

    /// With room in the pool, the DISTINCT aggregate returns the right
    /// counts, its peak reservation covers the distinct values, and every
    /// byte is released afterwards.
    #[tokio::test]
    async fn distinct_aggregates_reserve_their_values_and_release_them() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        for grouped in [false, true] {
            for partitions in [1, 4] {
                let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 << 20));
                let agg = count_distinct_strings(grouped, partitions, pool.clone());
                let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
                let counts: Vec<i64> = batches
                    .iter()
                    .flat_map(|b| {
                        let column = b.column(b.num_columns() - 1);
                        let counts = column.as_any().downcast_ref::<Int64Array>().unwrap();
                        counts.values().to_vec()
                    })
                    .collect();
                let expected = if grouped {
                    vec![5_000; 4]
                } else {
                    vec![20_000]
                };
                assert_eq!(
                    counts, expected,
                    "grouped={grouped} partitions={partitions}"
                );
                // 20 000 strings of 23 bytes each, plus their set entries.
                assert!(
                    pool.reserved_peak() > 20_000 * 23,
                    "grouped={grouped} partitions={partitions}: peak {} does not cover \
                     the distinct values",
                    pool.reserved_peak()
                );
                assert_eq!(pool.reserved(), 0, "the aggregate releases its bytes");
            }
        }
    }

    /// Merging parallel partials does not count the same state twice: the
    /// parallel peak stays within 10% of the single-partition peak (it was
    /// 25% over when each partial stayed reserved through its merge).
    #[tokio::test]
    async fn a_parallel_distinct_merge_counts_its_state_once() {
        use crate::memory_pool::{GreedyMemoryPool, MemoryPool};
        for grouped in [false, true] {
            let peak = |partitions| async move {
                let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 << 20));
                let agg = count_distinct_strings(grouped, partitions, pool.clone());
                collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
                pool.reserved_peak()
            };
            let (single, parallel) = (peak(1).await, peak(4).await);
            assert!(
                parallel * 10 < single * 11,
                "grouped={grouped}: parallel peak {parallel} vs single {single}"
            );
        }
    }

    #[tokio::test]
    async fn cancelling_a_parallel_aggregate_drops_its_partial_tasks() {
        use crate::task_guard::tests::{dropped_soon, StalledExec};
        use std::sync::atomic::Ordering;

        let (input, dropped) = StalledExec::new(2);
        let agg = HashAggregateExec {
            input,
            group_by: vec![PlanExpr::Column {
                index: 0,
                name: "id".to_string(),
                span: None,
            }],
            aggr_exprs: vec![PlanExpr::Function {
                order_by: None,
                name: "COUNT".to_string(),
                args: vec![],
                distinct: false,
                span: None,
            }],
            output_schema: vec![
                ColumnInfo {
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: true,
                },
                ColumnInfo {
                    name: "cnt".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                },
            ],
            output_order: None,
            estimated_groups: None,
            memory_pool: Arc::new(crate::memory_pool::UnboundedMemoryPool::new()),
        };
        let running = tokio::spawn(async move { agg.execute(0).await.map(|_| ()) });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!dropped.load(Ordering::SeqCst));
        running.abort();
        assert!(dropped_soon(&dropped).await);
    }

    /// #247: aggregate output is built batch by batch as it is pulled, and
    /// the batch in flight is reserved against the pool.
    mod streamed_output {
        use super::*;

        fn columns() -> Vec<ColumnInfo> {
            let col = |name: &str, data_type| ColumnInfo {
                name: name.to_string(),
                data_type,
                nullable: true,
            };
            vec![
                col("k", DataType::Int32),
                col("v", DataType::Int64),
                col("s", DataType::Utf8),
            ]
        }

        /// `parts` input partitions of (k INT NULL, v BIGINT NULL, s VARCHAR):
        /// `groups` keys plus a NULL key, each seen several times across
        /// batches and partitions, with NULL values mixed in.
        fn input(groups: i32, parts: usize) -> Vec<Vec<RecordBatch>> {
            let schema = crate::datasource::column_info_to_arrow_schema(&columns());
            let mut out = vec![Vec::new(); parts];
            for round in 0..3 {
                for (p, part) in out.iter_mut().enumerate() {
                    let keys: Vec<Option<i32>> = (0..groups)
                        .filter(|k| (*k as usize + round) % parts == p)
                        .map(|k| if k % 997 == 0 { None } else { Some(k) })
                        .collect();
                    let n = keys.len();
                    let vals: Vec<Option<i64>> = (0..n)
                        .map(|i| (i % 13 != 0).then_some((i * (round + 1)) as i64))
                        .collect();
                    let strs: Vec<String> =
                        (0..n).map(|i| format!("r{round}-{}", i % 17)).collect();
                    part.push(
                        RecordBatch::try_new(
                            schema.clone(),
                            vec![
                                Arc::new(Int32Array::from(keys)),
                                Arc::new(Int64Array::from(vals)),
                                Arc::new(arrow::array::StringArray::from(strs)),
                            ],
                        )
                        .unwrap(),
                    );
                }
            }
            out
        }

        fn arg(index: usize, name: &str) -> PlanExpr {
            PlanExpr::Column {
                index,
                name: name.to_string(),
                span: None,
            }
        }

        fn call(name: &str, args: Vec<PlanExpr>, distinct: bool) -> PlanExpr {
            PlanExpr::Function {
                order_by: None,
                name: name.to_string(),
                args,
                distinct,
                span: None,
            }
        }

        /// `SELECT [k,] SUM(v), COUNT(*), MAX(s), ARRAY_AGG(s)
        /// [, COUNT(DISTINCT v)] FROM input [GROUP BY k]`.
        fn aggregate(
            batches: Vec<Vec<RecordBatch>>,
            partitioning: crate::partitioning::Partitioning,
            grouped: bool,
            distinct: bool,
            pool: Arc<dyn crate::memory_pool::MemoryPool>,
        ) -> HashAggregateExec {
            let mut aggr_exprs = vec![
                call("SUM", vec![arg(1, "v")], false),
                call("COUNT", vec![PlanExpr::Wildcard], false),
                call("MAX", vec![arg(2, "s")], false),
            ];
            let mut out = vec![
                ("sum", DataType::Int64),
                ("c", DataType::Int64),
                ("mx", DataType::Utf8),
            ];
            if distinct {
                aggr_exprs.push(call("COUNT", vec![arg(1, "v")], true));
                out.push(("cd", DataType::Int64));
            } else {
                aggr_exprs.push(call("ARRAY_AGG", vec![arg(2, "s")], false));
                out.push(("arr", DataType::List(Box::new(DataType::Utf8))));
            }
            let keys = if grouped {
                vec![("k", DataType::Int32)]
            } else {
                vec![]
            };
            HashAggregateExec {
                input: Arc::new(PartitionedBatchInput {
                    columns: columns(),
                    batches,
                    partitioning,
                }),
                group_by: if grouped { vec![arg(0, "k")] } else { vec![] },
                aggr_exprs,
                output_schema: keys
                    .into_iter()
                    .chain(out)
                    .map(|(name, data_type)| ColumnInfo {
                        name: name.to_string(),
                        data_type,
                        nullable: true,
                    })
                    .collect(),
                output_order: None,
                estimated_groups: None,
                memory_pool: pool,
            }
        }

        /// Every output row rendered as text, sorted; and the batch sizes.
        async fn rendered(agg: &HashAggregateExec) -> (Vec<String>, Vec<usize>) {
            let batches = collect_stream(agg.execute(0).await.unwrap()).await.unwrap();
            (
                render_rows(&batches),
                batches.iter().map(RecordBatch::num_rows).collect(),
            )
        }

        /// Every row of `batches` rendered as text, sorted.
        fn render_rows(batches: &[RecordBatch]) -> Vec<String> {
            let mut rows = Vec::new();
            for b in batches {
                for i in 0..b.num_rows() {
                    rows.push(
                        b.columns()
                            .iter()
                            .map(|c| arrow::util::display::array_value_to_string(c, i).unwrap())
                            .collect::<Vec<_>>()
                            .join("|"),
                    );
                }
            }
            rows.sort_unstable();
            rows
        }

        fn unbounded() -> Arc<dyn crate::memory_pool::MemoryPool> {
            Arc::new(crate::memory_pool::UnboundedMemoryPool::new())
        }

        /// One partition through every aggregate path: in memory, spilling
        /// under a tiny pool, round-robin and hash-partitioned over three
        /// partitions, and the DISTINCT (legacy) paths. All return the same
        /// rows, NULL key included, in batches of at most 8192 rows.
        #[tokio::test]
        async fn every_path_returns_the_same_rows_in_bounded_batches() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let groups = 30_000;
            let single = || input(groups, 3).into_iter().flatten().collect::<Vec<_>>();
            let hash = Partitioning::Hash(vec![arg(0, "k")], 3);
            for distinct in [false, true] {
                let (expected, _) = rendered(&aggregate(
                    vec![single()],
                    Partitioning::UnknownPartitioning(1),
                    true,
                    distinct,
                    unbounded(),
                ))
                .await;
                // 29 969 non-NULL keys + the NULL key.
                assert_eq!(expected.len(), 29_970, "distinct={distinct}");
                assert!(expected.iter().any(|r| r.starts_with("|")), "NULL key row");
                let runs = [
                    (
                        "spill",
                        vec![single()],
                        Partitioning::UnknownPartitioning(1),
                        512 << 10,
                    ),
                    (
                        "parallel",
                        input(groups, 3),
                        Partitioning::UnknownPartitioning(3),
                        0,
                    ),
                    ("hash", input(groups, 3), hash.clone(), 0),
                ];
                for (name, batches, partitioning, limit) in runs {
                    let pool: Arc<dyn crate::memory_pool::MemoryPool> = if limit == 0 {
                        unbounded()
                    } else {
                        Arc::new(crate::memory_pool::GreedyMemoryPool::new(limit))
                    };
                    let agg = aggregate(batches, partitioning, true, distinct, pool);
                    if distinct && name == "spill" {
                        // DISTINCT does not spill; it fails fast instead.
                        continue;
                    }
                    if name == "spill" {
                        // The pool is tight enough that the aggregate must spill.
                        let _no_spill = crate::spill::forbid_spill_writes_for_test();
                        let spilled = match agg.execute(0).await {
                            Ok(stream) => collect_stream(stream).await.is_err(),
                            Err(_) => true,
                        };
                        assert!(spilled, "did not spill");
                    }
                    let (rows, sizes) = rendered(&agg).await;
                    assert!(rows == expected, "{name} distinct={distinct}: rows differ");
                    assert!(sizes.len() > 1, "{name}: {sizes:?}");
                    assert!(sizes.iter().all(|&n| n <= 8192), "{name}: {sizes:?}");
                }
            }
        }

        /// Empty input: a grouped aggregate returns no rows, a global one a
        /// single row (COUNT 0, NULLs elsewhere), on one and on three
        /// partitions.
        #[tokio::test]
        async fn empty_input_and_global_aggregates() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            for parts in [1, 3] {
                let empty = vec![Vec::new(); parts];
                for distinct in [false, true] {
                    let (rows, _) = rendered(&aggregate(
                        empty.clone(),
                        Partitioning::UnknownPartitioning(parts),
                        true,
                        distinct,
                        unbounded(),
                    ))
                    .await;
                    assert!(rows.is_empty(), "{parts} {distinct}: {rows:?}");
                    let (rows, _) = rendered(&aggregate(
                        empty.clone(),
                        Partitioning::UnknownPartitioning(parts),
                        false,
                        distinct,
                        unbounded(),
                    ))
                    .await;
                    let last = if distinct { "0" } else { "" };
                    assert_eq!(rows, vec![format!("|0||{last}")], "{parts} {distinct}");
                }
                // A global aggregate over rows.
                let (rows, _) = rendered(&aggregate(
                    input(100, parts),
                    Partitioning::UnknownPartitioning(parts),
                    false,
                    true,
                    unbounded(),
                ))
                .await;
                assert_eq!(rows.len(), 1);
                assert!(rows[0].contains("|300|"), "{rows:?}");
            }
        }

        /// What an aggregate costs when its output is pulled and dropped
        /// batch by batch, as by a downstream operator that does not keep it.
        struct Emitted {
            /// Most heap held beyond the pool's reservation while emitting.
            untracked: usize,
            heap_peak: usize,
            pool_peak: usize,
            output: usize,
            /// Pool reservation when the first batch arrives.
            reserved_at_first: usize,
            /// Pool reservation when the last batch arrives.
            reserved_at_last: usize,
        }

        /// `SELECT k, MAX(s) ... GROUP BY k` over `n` keys with 100-byte
        /// strings: MAX's state is mostly strings it frees as it emits.
        fn max_strings(n: i32, pool: Arc<dyn crate::memory_pool::MemoryPool>) -> HashAggregateExec {
            let keys: Vec<i32> = (0..n).collect();
            let strings = keys
                .iter()
                .map(|k| format!("{k:08}{}", "x".repeat(92)))
                .collect();
            max_string_by_key(vec![(keys, strings)], pool)
        }

        async fn emit_and_drop(
            n: i32,
            pool_limit: usize,
            build: fn(i32, Arc<dyn crate::memory_pool::MemoryPool>) -> HashAggregateExec,
        ) -> Emitted {
            let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(pool_limit));
            let agg = build(n, pool.clone());
            let held = |base: isize| (THREAD_HEAP.with(|c| c.get().0) - base).max(0) as usize;
            let base = heap_mark();
            let mut stream = agg.execute(0).await.unwrap();
            let (mut untracked, mut output, mut rows) = (0, 0, 0);
            let (mut reserved_at_first, mut reserved_at_last) = (None, 0);
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                let reserved = crate::memory_pool::MemoryPool::reserved(&*pool);
                reserved_at_first.get_or_insert(reserved);
                reserved_at_last = reserved;
                untracked = untracked.max(held(base).saturating_sub(reserved));
                output += crate::memory_pool::batch_memory_size(&batch);
                rows += batch.num_rows();
            }
            assert_eq!(rows, n as usize);
            drop(stream);
            assert_eq!(crate::memory_pool::MemoryPool::reserved(&*pool), 0);
            Emitted {
                untracked,
                heap_peak: heap_peak_since(base),
                pool_peak: crate::memory_pool::MemoryPool::reserved_peak(&*pool),
                output,
                reserved_at_first: reserved_at_first.unwrap_or(0),
                reserved_at_last,
            }
        }

        fn assert_tracked(e: &Emitted) {
            assert!(
                e.untracked < e.output / 4,
                "{} B untracked while emitting {} B of output",
                e.untracked,
                e.output
            );
            assert!(
                e.heap_peak <= e.pool_peak * 5 / 4 + (1 << 20),
                "heap peak {} B vs pool peak {} B",
                e.heap_peak,
                e.pool_peak
            );
        }

        /// MAX(string) state is mostly payloads freed as their groups are
        /// emitted, so the output is built lazily: the heap holds little the
        /// pool does not see, and the heap peak stays near the pool's. Before
        /// #247 the whole output was built up front outside the pool, beside
        /// the state: here 27 MB untracked and a 64 MB heap peak against a
        /// 36 MB pool peak; now 2 KB and 38 MB.
        #[tokio::test]
        async fn lazily_built_output_is_tracked() {
            set_agg_spill_for_test(Some(false));
            let _reset = AggSpillGuard;
            let e = emit_and_drop(200_000, 1 << 40, max_strings).await;
            assert_tracked(&e);
            // Lazy: the state shrinks as it is emitted, no output is queued.
            assert!(
                e.reserved_at_last < e.reserved_at_first / 4,
                "{} B reserved at the first batch, {} B at the last",
                e.reserved_at_first,
                e.reserved_at_last
            );
        }

        /// COUNT and SUM keep fixed-size vectors that only go when the last
        /// group is emitted, and they outweigh the output; a slow consumer
        /// would keep them alive. So the output is built at the first pull,
        /// reserved, and the state dropped.
        #[tokio::test]
        async fn output_smaller_than_fixed_state_is_built_up_front_and_tracked() {
            set_agg_spill_for_test(Some(false));
            let _reset = AggSpillGuard;
            fn count_sum(
                n: i32,
                pool: Arc<dyn crate::memory_pool::MemoryPool>,
            ) -> HashAggregateExec {
                count_sum_by_key(vec![(0..n).collect()], pool)
            }
            let e = emit_and_drop(200_000, 1 << 40, count_sum).await;
            assert_tracked(&e);
            // Built up front: after the first batch the pool holds the rest
            // of the output and no state.
            assert!(
                e.reserved_at_first >= e.output * 9 / 10 && e.reserved_at_first <= e.output * 3 / 2,
                "{} B reserved at the first batch for {} B of output",
                e.reserved_at_first,
                e.output
            );
        }

        /// The same for a spilling aggregate: the resident groups and each
        /// re-aggregated partition are emitted batch by batch, reserved.
        #[tokio::test]
        async fn spilled_output_is_tracked_while_it_is_emitted() {
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let e = emit_and_drop(200_000, 4 << 20, max_strings).await;
            eprintln!(
                "untracked {} heap {} pool {} output {}",
                e.untracked, e.heap_peak, e.pool_peak, e.output
            );
            assert!(
                e.untracked < e.output / 4,
                "{} B untracked while emitting {} B of output",
                e.untracked,
                e.output
            );
        }

        /// `parts` partitions of (k INT NULL, v BIGINT, s VARCHAR) with `keys`
        /// keys each (disjoint across partitions unless `shared`), every key
        /// seen twice, in batches of `batch_rows`. `s` is `s{k % 7}`, and
        /// every 997th key is NULL (so several groups have a NULL `k`).
        fn keyed_input(
            parts: usize,
            keys: i32,
            batch_rows: usize,
            shared: bool,
        ) -> Vec<Vec<RecordBatch>> {
            let schema = crate::datasource::column_info_to_arrow_schema(&columns());
            (0..parts)
                .map(|p| {
                    let base = if shared { 0 } else { p as i32 * keys };
                    let all: Vec<i32> = (0..2).flat_map(|_| base..base + keys).collect();
                    all.chunks(batch_rows)
                        .map(|chunk| {
                            let k: Vec<Option<i32>> =
                                chunk.iter().map(|&k| (k % 997 != 0).then_some(k)).collect();
                            let v: Vec<i64> = chunk.iter().map(|&k| i64::from(k % 1000)).collect();
                            let s: Vec<String> =
                                chunk.iter().map(|k| format!("s{}", k % 7)).collect();
                            RecordBatch::try_new(
                                schema.clone(),
                                vec![
                                    Arc::new(Int32Array::from(k)),
                                    Arc::new(Int64Array::from(v)),
                                    Arc::new(arrow::array::StringArray::from(s)),
                                ],
                            )
                            .unwrap()
                        })
                        .collect()
                })
                .collect()
        }

        /// `SELECT k, s, SUM(v), COUNT(*), MAX(s) FROM input GROUP BY k, s`:
        /// fixed-size state and a two-column key.
        fn keyed_aggregate(
            batches: Vec<Vec<RecordBatch>>,
            partitioning: crate::partitioning::Partitioning,
            pool: Arc<dyn crate::memory_pool::MemoryPool>,
        ) -> HashAggregateExec {
            let mut agg = aggregate(batches, partitioning, true, false, pool);
            agg.group_by.push(arg(2, "s"));
            agg.aggr_exprs.truncate(3);
            let s = ColumnInfo {
                name: "s".to_string(),
                data_type: DataType::Utf8,
                nullable: true,
            };
            agg.output_schema.truncate(4);
            agg.output_schema.insert(1, s);
            agg
        }

        fn capped(limit: usize) -> Arc<dyn crate::memory_pool::MemoryPool> {
            Arc::new(crate::memory_pool::GreedyMemoryPool::new(limit))
        }

        /// #513, the merge asking for the whole table: with disjoint keys
        /// across three partitions, the merged table is presized to every
        /// partial's groups and grows by doubling. Under these caps the
        /// partials fit but `main` failed with `HashAggregateExec.merge`
        /// asking for the table at once (round-robin input).
        /// Now the merge asks before it grows, and when the pool refuses, the
        /// output is built one grace partition at a time from the states as
        /// they are. The rows are those of an uncapped run, NULL keys
        /// included.
        ///
        /// The caps are fractions of an uncapped run's pool peak (about 4/5
        /// of it: the partials fit, the merge does not), not fixed sizes, so
        /// a smaller accumulator state still reaches the path; and the test
        /// fails if no cap does.
        #[tokio::test]
        async fn merge_under_a_cap_spills_instead_of_failing() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let single = || {
                keyed_input(3, 100_000, 4096, false)
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
            };
            let (expected, _) = rendered(&keyed_aggregate(
                vec![single()],
                Partitioning::UnknownPartitioning(1),
                unbounded(),
            ))
            .await;
            assert!(expected.len() > 299_000, "{}", expected.len());
            let hash = Partitioning::Hash(vec![arg(0, "k"), arg(2, "s")], 3);
            for (name, partitioning) in [
                ("parallel", Partitioning::UnknownPartitioning(3)),
                ("hash", hash),
            ] {
                let peak = {
                    let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(usize::MAX));
                    let agg = keyed_aggregate(
                        keyed_input(3, 100_000, 4096, false),
                        partitioning.clone(),
                        pool.clone(),
                    );
                    let (rows, _) = rendered(&agg).await;
                    assert!(rows == expected, "{name} uncapped: rows differ");
                    crate::memory_pool::MemoryPool::reserved_peak(&*pool)
                };
                // Nearest 4/5 of the peak first; stop at the first cap where
                // the merge was refused and no partial overflowed.
                let (mut seen, mut found) = (Vec::new(), false);
                for twentieths in [16, 15, 17, 14, 18, 13, 19] {
                    let cap = peak / 20 * twentieths;
                    crate::agg_state_grace::take_stats_for_test();
                    let agg = keyed_aggregate(
                        keyed_input(3, 100_000, 4096, false),
                        partitioning.clone(),
                        capped(cap),
                    );
                    let (rows, _) = rendered(&agg).await;
                    assert!(rows == expected, "{name} {cap} B: rows differ");
                    let stats = crate::agg_state_grace::take_stats_for_test();
                    let merge_refused = stats
                        .as_ref()
                        .is_some_and(|s| s.states > 0 && s.input_rows == 0);
                    seen.push((cap, stats));
                    if merge_refused {
                        found = true;
                        break;
                    }
                }
                assert!(
                    found,
                    "{name}: no cap built the output from the states alone \
                     (uncapped peak {peak} B): {seen:?}"
                );
            }
        }

        /// #513, the partial refused: one batch of a partition's partial
        /// aggregate does not fit (`main` failed with
        /// `HashAggregateExec.partial` at every one of these caps). The
        /// partial keeps what it has and writes the rest of its input to
        /// disk; the rows are those of an uncapped run, `ARRAY_AGG` included.
        /// With spill writes forbidden the same run fails, so it did spill.
        #[tokio::test]
        async fn refused_partial_overflows_instead_of_failing() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let groups = 30_000;
            let single = || input(groups, 3).into_iter().flatten().collect::<Vec<_>>();
            let (expected, _) = rendered(&aggregate(
                vec![single()],
                Partitioning::UnknownPartitioning(1),
                true,
                false,
                unbounded(),
            ))
            .await;
            let hash = Partitioning::Hash(vec![arg(0, "k")], 3);
            for (name, partitioning) in [
                ("parallel", Partitioning::UnknownPartitioning(3)),
                ("hash", hash),
            ] {
                for kib in [512, 1024, 4096] {
                    let agg = aggregate(
                        input(groups, 3),
                        partitioning.clone(),
                        true,
                        false,
                        capped(kib << 10),
                    );
                    {
                        let _no_spill = crate::spill::forbid_spill_writes_for_test();
                        let failed = match agg.execute(0).await {
                            Ok(stream) => collect_stream(stream).await.is_err(),
                            Err(_) => true,
                        };
                        assert!(failed, "{name} {kib} KiB: did not spill");
                    }
                    let (rows, _) = rendered(&agg).await;
                    assert!(rows == expected, "{name} {kib} KiB: rows differ");
                }
            }
        }

        /// Both at once, with keys shared by every partition: the partials
        /// overflow, the merge is refused, and the states, the `ARRAY_AGG`
        /// state written as rows and the overflowed rows all meet in their
        /// grace partitions. Then a cap under which the merge fits and the
        /// overflowed rows replay against the merged (resident) groups.
        ///
        /// Which cap takes which path depends on how large the accumulator
        /// states are, so the caps are swept in 1 MiB steps until both paths
        /// have run, rather than fixed; the test fails if either never does.
        #[tokio::test]
        async fn overflow_and_state_grace_together() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let groups = 30_000;
            let single = || input(groups, 3).into_iter().flatten().collect::<Vec<_>>();
            let (expected, _) = rendered(&aggregate(
                vec![single()],
                Partitioning::UnknownPartitioning(1),
                true,
                false,
                unbounded(),
            ))
            .await;
            let (mut state_grace, mut resident) = (None, None);
            for mib in 1..=32 {
                crate::agg_state_grace::take_stats_for_test();
                crate::agg_resident_spill::take_stats_for_test();
                let agg = aggregate(
                    input(groups, 3),
                    Partitioning::UnknownPartitioning(3),
                    true,
                    false,
                    capped(mib << 20),
                );
                let (rows, _) = rendered(&agg).await;
                assert!(rows == expected, "{mib} MiB: rows differ");
                if let Some(stats) = crate::agg_state_grace::take_stats_for_test() {
                    // Overflowed input rows and states (ARRAY_AGG's as rows)
                    // met in the grace partitions.
                    if stats.states > 0 && stats.state_rows > 0 && stats.input_rows > 0 {
                        state_grace.get_or_insert(mib);
                    }
                }
                if crate::agg_resident_spill::take_stats_for_test().is_some() {
                    resident.get_or_insert(mib);
                }
                if state_grace.is_some() && resident.is_some() {
                    break;
                }
            }
            assert!(
                state_grace.is_some(),
                "no cap up to 32 MiB met overflowed rows with states in grace partitions"
            );
            assert!(
                resident.is_some(),
                "no cap up to 32 MiB replayed overflowed rows against resident groups"
            );
        }

        /// Groups of other grace partitions are left out of a partition's
        /// merge rather than summed into a spare slot: every group here sums
        /// to 2e14, but a partial's ~100k groups together pass `i64::MAX`, so
        /// summing them anywhere failed with `bigint addition overflow` under
        /// a cap although the uncapped query succeeds.
        #[tokio::test]
        async fn state_grace_sink_does_not_overflow_bigint_sum() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let input = || {
                keyed_input(3, 100_000, 4096, false)
                    .into_iter()
                    .map(|part| {
                        part.into_iter()
                            .map(|b| {
                                let mut cols = b.columns().to_vec();
                                cols[1] = Arc::new(Int64Array::from(vec![
                                    100_000_000_000_000i64;
                                    b.num_rows()
                                ]));
                                RecordBatch::try_new(b.schema(), cols).unwrap()
                            })
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            };
            let (expected, _) = rendered(&keyed_aggregate(
                vec![input().into_iter().flatten().collect()],
                Partitioning::UnknownPartitioning(1),
                unbounded(),
            ))
            .await;
            let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(usize::MAX));
            let (rows, _) = rendered(&keyed_aggregate(
                input(),
                Partitioning::UnknownPartitioning(3),
                pool.clone(),
            ))
            .await;
            assert!(rows == expected, "uncapped: rows differ");
            let peak = crate::memory_pool::MemoryPool::reserved_peak(&*pool);
            let mut reached = false;
            for twentieths in [16, 15, 17, 14, 18, 13, 19] {
                let cap = peak / 20 * twentieths;
                crate::agg_state_grace::take_stats_for_test();
                let agg =
                    keyed_aggregate(input(), Partitioning::UnknownPartitioning(3), capped(cap));
                let result = match agg.execute(0).await {
                    Ok(stream) => collect_stream(stream).await.map_err(|e| e.to_string()),
                    Err(e) => Err(e.to_string()),
                };
                let stats = crate::agg_state_grace::take_stats_for_test();
                let batches =
                    result.unwrap_or_else(|e| panic!("{cap} B (state grace {stats:?}): {e}"));
                assert!(render_rows(&batches) == expected, "{cap} B: rows differ");
                if stats.is_some_and(|s| s.states > 0) {
                    reached = true;
                    break;
                }
            }
            assert!(reached, "state grace never ran");
        }

        /// An input that, once all its partitions are read, reserves what
        /// the pool has left: the rest of the query holding the pool
        /// while the aggregate re-aggregates what it spilled (#513).
        #[derive(Debug)]
        struct HoggingInput {
            inner: PartitionedBatchInput,
            pool: Arc<crate::memory_pool::GreedyMemoryPool>,
            limit: usize,
            hog: Arc<std::sync::Mutex<Vec<crate::memory_pool::MemoryReservation>>>,
            /// Input partitions still being read.
            open: Arc<std::sync::atomic::AtomicUsize>,
        }

        struct HogStream {
            inner: SendableRecordBatchStream,
            pool: Arc<crate::memory_pool::GreedyMemoryPool>,
            limit: usize,
            hog: Arc<std::sync::Mutex<Vec<crate::memory_pool::MemoryReservation>>>,
            open: Arc<std::sync::atomic::AtomicUsize>,
            done: bool,
        }

        impl futures::Stream for HogStream {
            type Item = Result<RecordBatch, arneb_common::error::ArnebError>;

            fn poll_next(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Self::Item>> {
                let polled = self.inner.as_mut().poll_next(cx);
                if let (std::task::Poll::Ready(None), false) = (&polled, self.done) {
                    self.done = true;
                    // The last partition to end fills the pool.
                    if self.open.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) != 1 {
                        return polled;
                    }
                    use crate::memory_pool::MemoryPool;
                    let pool: Arc<dyn crate::memory_pool::MemoryPool> = self.pool.clone();
                    let mut hog = crate::memory_pool::MemoryConsumer::new("hog").register(pool);
                    hog.grow(self.limit.saturating_sub(self.pool.reserved()));
                    self.hog.lock().unwrap().push(hog);
                }
                polled
            }
        }

        impl arneb_common::stream::RecordBatchStream for HogStream {
            fn schema(&self) -> arrow::datatypes::SchemaRef {
                self.inner.schema()
            }
        }

        #[async_trait]
        impl ExecutionPlan for HoggingInput {
            fn schema(&self) -> Vec<ColumnInfo> {
                self.inner.schema()
            }

            fn output_partitioning(&self) -> crate::partitioning::Partitioning {
                self.inner.output_partitioning()
            }

            async fn execute(
                &self,
                partition: usize,
            ) -> Result<SendableRecordBatchStream, ExecutionError> {
                Ok(Box::pin(HogStream {
                    inner: self.inner.execute(partition).await?,
                    pool: self.pool.clone(),
                    limit: self.limit,
                    hog: self.hog.clone(),
                    open: self.open.clone(),
                    done: false,
                }))
            }

            fn display_name(&self) -> &str {
                "HoggingInput"
            }
        }

        /// `n` distinct non-NULL keys, nearly all of them in top-level
        /// grace partition 0 (one in 64 elsewhere): a partition far larger
        /// than its share.
        fn skewed_keys(n: usize) -> Vec<i32> {
            let candidates: Vec<i32> = (0..(n as i32) * 80).collect();
            let column: ArrayRef = Arc::new(Int32Array::from(candidates.clone()));
            let parts = group_partition_assignments(&[column], N_PARTITIONS).unwrap();
            let mut keys: Vec<i32> = candidates
                .iter()
                .zip(&parts)
                .filter(|(k, &p)| p == 0 || **k % 64 == 1)
                .map(|(k, _)| *k)
                .take(n)
                .collect();
            keys.retain(|k| k % 997 != 0);
            keys
        }

        /// `parts` partitions of (k, v, s) rows over `keys`, each key seen
        /// twice (in different partitions when there are several).
        fn skewed_input(keys: &[i32], parts: usize) -> Vec<Vec<RecordBatch>> {
            let schema = crate::datasource::column_info_to_arrow_schema(&columns());
            let mut out = vec![Vec::new(); parts];
            for round in 0..2usize {
                for (p, part) in out.iter_mut().enumerate() {
                    let rows: Vec<i32> = keys
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| (i + round) % parts == p)
                        .map(|(_, &k)| k)
                        .collect();
                    for chunk in rows.chunks(4096) {
                        let v: Vec<Option<i64>> = chunk
                            .iter()
                            .map(|&k| (k % 13 != 0).then_some(i64::from(k) * 3))
                            .collect();
                        let s: Vec<String> =
                            chunk.iter().map(|&k| format!("s{}", k % 11)).collect();
                        part.push(
                            RecordBatch::try_new(
                                schema.clone(),
                                vec![
                                    Arc::new(Int32Array::from(chunk.to_vec())),
                                    Arc::new(Int64Array::from(v)),
                                    Arc::new(arrow::array::StringArray::from(s)),
                                ],
                            )
                            .unwrap(),
                        );
                    }
                }
            }
            out
        }

        /// The aggregate of [`aggregate`] (`GROUP BY k`, SUM, COUNT, MAX
        /// and, with `array_agg`, ARRAY_AGG) over `batches`, under a pool of `limit` bytes that
        /// the rest of the query fills once the input ends. Returns
        /// the rows (or the error) and how many partitions were split.
        async fn hogged(
            batches: Vec<Vec<RecordBatch>>,
            partitioning: crate::partitioning::Partitioning,
            limit: usize,
            array_agg: bool,
        ) -> (Result<Vec<String>, String>, usize) {
            let pool = Arc::new(crate::memory_pool::GreedyMemoryPool::new(limit));
            let hog = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut agg = aggregate(Vec::new(), partitioning.clone(), true, false, pool.clone());
            if !array_agg {
                agg.aggr_exprs.truncate(3);
                agg.output_schema.truncate(4);
            }
            let open = Arc::new(std::sync::atomic::AtomicUsize::new(batches.len()));
            agg.input = Arc::new(HoggingInput {
                open,
                inner: PartitionedBatchInput {
                    columns: columns(),
                    batches,
                    partitioning,
                },
                pool: pool.clone(),
                limit,
                hog: hog.clone(),
            });
            crate::agg_state_grace::take_splits_for_test();
            let result = match agg.execute(0).await {
                Ok(stream) => collect_stream(stream)
                    .await
                    .map(|b| render_rows(&b))
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let splits = crate::agg_state_grace::take_splits_for_test();
            hog.lock().unwrap().clear();
            drop(agg);
            use crate::memory_pool::MemoryPool;
            assert_eq!(pool.reserved(), 0, "the aggregate releases its bytes");
            (result, splits)
        }

        /// #513, `HashAggregateExec.spill.pN` (TPC-H q18, TPC-DS q49/q78
        /// under a cap): a spilled grace partition is re-aggregated after
        /// the input ends, while the rest of the query holds the pool. It
        /// was forced past the pool only up to four times its share, so a
        /// partition holding far more than its share failed. Now it is
        /// split again by a hash with other seeds and built in parts, with
        /// the rows of an uncapped run.
        #[tokio::test]
        async fn a_spilled_partition_too_large_to_reload_is_split() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let keys = skewed_keys(20_000);
            let (expected, _) = rendered(&aggregate(
                skewed_input(&keys, 1),
                Partitioning::UnknownPartitioning(1),
                true,
                false,
                unbounded(),
            ))
            .await;
            assert_eq!(expected.len(), keys.len());
            let (rows, splits) = hogged(
                skewed_input(&keys, 1),
                Partitioning::UnknownPartitioning(1),
                512 << 10,
                true,
            )
            .await;
            let rows = rows.unwrap_or_else(|e| panic!("{e}"));
            assert!(rows == expected, "rows differ");
            assert!(splits > 0, "no partition was split");
        }

        /// The same in state grace (#519): the merged and partial states
        /// stay in memory and each grace partition is built from their
        /// groups in it (`HashAggregateExec.spill.pN` in TPC-DS q23a/q67
        /// once the merge falls back to it). A partition of far more than
        /// its share is split, its states' groups divided among the parts
        /// by key, through both multi-partition paths.
        #[tokio::test]
        async fn a_state_grace_partition_too_large_to_build_is_split() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            let keys = skewed_keys(20_000);
            let mut single = aggregate(
                skewed_input(&keys, 1),
                Partitioning::UnknownPartitioning(1),
                true,
                false,
                unbounded(),
            );
            single.aggr_exprs.truncate(3);
            single.output_schema.truncate(4);
            let (expected, _) = rendered(&single).await;
            assert_eq!(expected.len(), keys.len());
            for (name, partitioning) in [
                ("parallel", Partitioning::UnknownPartitioning(3)),
                ("hash", Partitioning::Hash(vec![arg(0, "k")], 3)),
            ] {
                let mut seen = Vec::new();
                for limit in [8 << 20, 4 << 20, 2 << 20] {
                    crate::agg_state_grace::take_stats_for_test();
                    let (rows, splits) =
                        hogged(skewed_input(&keys, 3), partitioning.clone(), limit, false).await;
                    let stats = crate::agg_state_grace::take_stats_for_test();
                    let rows = rows.unwrap_or_else(|e| panic!("{name} {limit} B: {e} ({stats:?})"));
                    assert!(rows == expected, "{name} {limit} B: rows differ");
                    seen.push((limit, splits, stats));
                }
                assert!(
                    seen.iter().any(
                        |(_, splits, stats)| *splits > 0 && stats.is_some_and(|s| s.states > 0)
                    ),
                    "{name}: no state grace partition was split: {seen:?}"
                );
            }
        }

        /// A partition that cannot be split, one group whose state alone
        /// is past the bound, still fails, and says why.
        #[tokio::test]
        async fn a_single_group_past_the_bound_fails_clearly() {
            use crate::partitioning::Partitioning;
            set_agg_spill_for_test(Some(true));
            let _reset = AggSpillGuard;
            // Many small groups fill the spill (and so the share), then one
            // group takes ARRAY_AGG of far more than four shares.
            let mut keys = skewed_keys(2_000);
            keys.retain(|&k| k != 1);
            let schema = crate::datasource::column_info_to_arrow_schema(&columns());
            let mut batches = skewed_input(&keys, 1).remove(0);
            for _ in 0..40 {
                batches.push(
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(Int32Array::from(vec![1; 4096])),
                            Arc::new(Int64Array::from(vec![1; 4096])),
                            Arc::new(arrow::array::StringArray::from(vec!["x".repeat(40); 4096])),
                        ],
                    )
                    .unwrap(),
                );
            }
            let (rows, _) = hogged(
                vec![batches],
                Partitioning::UnknownPartitioning(1),
                64 << 10,
                true,
            )
            .await;
            let err = rows.expect_err("one group past the bound cannot be built");
            assert!(
                err.contains("resource exhausted") && err.contains("cannot be split"),
                "{err}"
            );
        }
    }
}

#[cfg(test)]
#[path = "operator_empty_agg_tests.rs"]
mod empty_agg_tests;

#[cfg(test)]
#[path = "operator_agg_thread_hold_tests.rs"]
mod agg_thread_hold_tests;
