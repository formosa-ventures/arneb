//! Streaming output of `HashAggregateExec` (#247).
//!
//! The aggregate used to build every output batch into a `Vec` while its
//! group state was still alive, and to release the state's reservation
//! when that `Vec` was returned: at emission it held state + output, and
//! the output (≈ 0.8–1.0 GiB per worker on TPC-DS q78 SF30) was invisible
//! to the memory pool. Now the group state is handed to an
//! [`OutputSource`] that builds batches of at most [`OUTPUT_BATCH_ROWS`]
//! groups as the consumer pulls, frees what the emitted groups no longer
//! need, and drops the state with its last batch — or, when the state that
//! cannot be freed early outweighs the output, builds the output at the
//! first pull, reserved, and drops the state at once (see
//! [`GroupedOutput`]). [`AggregateOutputStream`] reserves each batch it
//! yields until the consumer asks for the next one, so no output is
//! outside the pool.

use std::collections::VecDeque;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{DataType as ArrowDataType, SchemaRef};
use futures::stream::Stream;

use crate::aggregate::GroupedAccumulator;
use crate::group_by_hash::GroupByHash;
use crate::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use crate::operator::{scalars_to_array, AggregateOutputColumn};

/// Groups per output batch.
pub(crate) const OUTPUT_BATCH_ROWS: usize = 8192;

/// How an aggregate lays out its output columns.
#[derive(Debug)]
pub(crate) struct OutputShape {
    pub(crate) schema: SchemaRef,
    output_schema: Vec<ColumnInfo>,
    output_order: Option<Vec<AggregateOutputColumn>>,
    n_keys: usize,
    n_aggrs: usize,
}

impl OutputShape {
    pub(crate) fn new(
        output_schema: &[ColumnInfo],
        output_order: Option<&[AggregateOutputColumn]>,
        n_keys: usize,
        n_aggrs: usize,
    ) -> Self {
        Self {
            schema: crate::datasource::column_info_to_arrow_schema(output_schema),
            output_schema: output_schema.to_vec(),
            output_order: output_order.map(<[_]>::to_vec),
            n_keys,
            n_aggrs,
        }
    }

    pub(crate) fn n_keys(&self) -> usize {
        self.n_keys
    }

    pub(crate) fn n_aggrs(&self) -> usize {
        self.n_aggrs
    }

    /// Build the output columns in `output_order` (natural group-then-
    /// aggregate order when `None`). Each column is materialized by
    /// `group_col(i, ty)` / `aggr_col(i, ty)` with `ty` taken from the
    /// output slot it fills, so the declared type is always at hand (an
    /// all-NULL column becomes a typed NULL array, never `NullArray`), and
    /// sources the projection drops are never built.
    pub(crate) fn assemble_columns(
        &self,
        mut group_col: impl FnMut(usize, &ArrowDataType) -> Result<ArrayRef, ExecutionError>,
        mut aggr_col: impl FnMut(usize, &ArrowDataType) -> Result<ArrayRef, ExecutionError>,
    ) -> Result<Vec<ArrayRef>, ExecutionError> {
        let natural_order;
        let output_order = if let Some(output_order) = &self.output_order {
            output_order.as_slice()
        } else {
            natural_order = (0..self.n_keys)
                .map(AggregateOutputColumn::Group)
                .chain((0..self.n_aggrs).map(AggregateOutputColumn::Aggregate))
                .collect::<Vec<_>>();
            natural_order.as_slice()
        };
        if output_order.len() != self.output_schema.len() {
            return Err(ExecutionError::InvalidOperation(format!(
                "aggregate output order has {} columns but output schema has {}",
                output_order.len(),
                self.output_schema.len()
            )));
        }

        let mut columns = Vec::with_capacity(output_order.len());
        for (out_idx, (source, info)) in output_order.iter().zip(&self.output_schema).enumerate() {
            let expected_type: ArrowDataType = info.data_type.clone().into();
            let col = match *source {
                AggregateOutputColumn::Group(i) if i < self.n_keys => group_col(i, &expected_type)?,
                AggregateOutputColumn::Aggregate(i) if i < self.n_aggrs => {
                    aggr_col(i, &expected_type)?
                }
                _ => {
                    return Err(ExecutionError::InvalidOperation(format!(
                        "aggregate output column {out_idx} references missing source {source:?}"
                    )))
                }
            };
            if col.data_type() != &expected_type {
                return Err(ExecutionError::InvalidOperation(format!(
                    "aggregate output column {out_idx} has type {:?}, expected {:?}",
                    col.data_type(),
                    expected_type
                )));
            }
            columns.push(col);
        }
        Ok(columns)
    }

    /// The output batch of `groups` of a batch-aware group table.
    pub(crate) fn grouped_batch(
        &self,
        table: &GroupByHash,
        groups: Range<usize>,
        accs: &[Box<dyn GroupedAccumulator>],
    ) -> Result<RecordBatch, ExecutionError> {
        let keys = table.build_group_range(groups.clone())?;
        let columns = self.assemble_columns(
            |i, _| Ok(keys[i].clone()),
            |i, data_type| {
                let values = groups
                    .clone()
                    .map(|g| accs[i].evaluate(g as u32))
                    .collect::<Result<Vec<_>, _>>()?;
                scalars_to_array(&values, data_type)
            },
        )?;
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

/// Produces an aggregate's output one batch at a time.
pub(crate) trait OutputSource: Send {
    /// The next output batch, or `None` when the output is complete.
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError>;

    /// Every remaining batch (ROLLUP levels, which combine their outputs).
    fn drain(&mut self) -> Result<Vec<RecordBatch>, ExecutionError> {
        let mut out = Vec::new();
        while let Some(batch) = self.next_batch()? {
            out.push(batch);
        }
        Ok(out)
    }
}

/// Output already built (a global aggregate's single row).
pub(crate) struct ReadyOutput(std::vec::IntoIter<RecordBatch>);

impl ReadyOutput {
    pub(crate) fn boxed(batches: Vec<RecordBatch>) -> Box<dyn OutputSource> {
        Box::new(Self(batches.into_iter()))
    }
}

impl OutputSource for ReadyOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        Ok(self.0.next())
    }
}

struct GroupedState {
    table: GroupByHash,
    accs: Vec<Box<dyn GroupedAccumulator>>,
    reservation: Option<MemoryReservation>,
}

impl GroupedState {
    fn heap_bytes(&self) -> usize {
        self.table.heap_bytes() + self.accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>()
    }
}

/// Emits a batch-aware group table in id order, [`OUTPUT_BATCH_ROWS`]
/// groups at a time, freeing variable-size payloads of emitted groups as
/// it goes and the whole state (and its reservation) with the last batch.
///
/// Emitting lazily keeps the state alive until the consumer has pulled the
/// last batch. That is the cheaper choice unless the state that cannot be
/// freed early (the group table and fixed-size accumulator vectors such as
/// SUM's) is larger than the output and the consumer is slow: then the
/// state would outlive what building the output up front costs. So, when
/// allowed, the first batch measures both: if the projected output is
/// smaller than the state that would linger, the rest of the output is
/// built at once, reserved, and the state dropped.
pub(crate) struct GroupedOutput {
    shape: Arc<OutputShape>,
    state: Option<GroupedState>,
    next: usize,
    /// Where an up-front build reserves its batches; `None` never builds
    /// up front (a spilling aggregate's pool has no room for both).
    pool: Option<Arc<dyn MemoryPool>>,
    built: VecDeque<RecordBatch>,
    built_reservation: Option<MemoryReservation>,
}

impl GroupedOutput {
    /// `reservation`, if any, holds the state's bytes; it shrinks as
    /// payloads are freed. `pool`: see [`Self::pool`].
    pub(crate) fn new(
        shape: Arc<OutputShape>,
        table: GroupByHash,
        accs: Vec<Box<dyn GroupedAccumulator>>,
        reservation: Option<MemoryReservation>,
        pool: Option<Arc<dyn MemoryPool>>,
    ) -> Self {
        Self {
            shape,
            state: Some(GroupedState {
                table,
                accs,
                reservation,
            }),
            next: 0,
            pool,
            built: VecDeque::new(),
            built_reservation: None,
        }
    }

    /// Builds the next batch from the state, then frees what its groups
    /// no longer need (all of the state after the last one).
    fn build_next(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        let Some(state) = self.state.as_mut() else {
            return Ok(None);
        };
        let n = state.table.num_groups();
        if self.next >= n {
            self.state = None;
            return Ok(None);
        }
        let range = self.next..n.min(self.next + OUTPUT_BATCH_ROWS);
        self.next = range.end;
        let batch = self
            .shape
            .grouped_batch(&state.table, range.clone(), &state.accs)?;
        if self.next >= n {
            self.state = None;
        } else {
            for acc in &mut state.accs {
                acc.release_payloads(range.clone());
            }
            let bytes = state.heap_bytes();
            if let Some(reservation) = state.reservation.as_mut() {
                reservation.shrink(reservation.size().saturating_sub(bytes));
            }
        }
        Ok(Some(batch))
    }

    /// The first batch, and the choice between emitting lazily and
    /// building the rest now (see the type docs).
    fn first_batch(
        &mut self,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Option<RecordBatch>, ExecutionError> {
        let Some(state) = self.state.as_ref() else {
            return Ok(None);
        };
        let n = state.table.num_groups();
        let before = state.heap_bytes();
        let Some(first) = self.build_next()? else {
            return Ok(None);
        };
        let Some(state) = self.state.as_ref() else {
            return Ok(Some(first)); // that was the only batch
        };
        let batches = n.div_ceil(OUTPUT_BATCH_ROWS);
        let freed_per_batch = before.saturating_sub(state.heap_bytes());
        let lingering = before.saturating_sub(freed_per_batch * batches);
        let output = crate::memory_pool::batch_memory_size(&first) * batches;
        let up_front = output < lingering;
        tracing::debug!(
            target: "arneb::mem",
            operator = "HashAggregateExec",
            groups = n,
            state_bytes = before,
            lingering_state_bytes = lingering,
            projected_output_bytes = output,
            up_front,
            "aggregate output: lazy or built up front"
        );
        if up_front {
            let mut reservation = MemoryConsumer::new("HashAggregateExec.output").register(pool);
            while let Some(batch) = self.build_next()? {
                // Forced: the bytes are live either way, and recording them
                // lets spilling consumers see them.
                reservation.grow(crate::memory_pool::batch_memory_size(&batch));
                self.built.push_back(batch);
            }
            self.built_reservation = Some(reservation);
        }
        Ok(Some(first))
    }
}

impl OutputSource for GroupedOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        if let Some(pool) = self.pool.take() {
            return self.first_batch(pool);
        }
        if let Some(batch) = self.built.pop_front() {
            if let Some(reservation) = self.built_reservation.as_mut() {
                reservation.shrink(crate::memory_pool::batch_memory_size(&batch));
            }
            return Ok(Some(batch));
        }
        self.built_reservation = None;
        self.build_next()
    }
}

/// What the `arneb::profile` event of an aggregate reports.
pub(crate) struct ProfileInfo {
    pub(crate) started: Instant,
    pub(crate) partition: usize,
    pub(crate) n_input_partitions: usize,
}

/// Yields an [`OutputSource`]'s batches, keeping the one last yielded
/// reserved against the pool until the next is asked for.
pub(crate) struct AggregateOutputStream {
    schema: SchemaRef,
    source: Option<Box<dyn OutputSource>>,
    reload_time: Duration,
    pending: Option<Result<RecordBatch, ArnebError>>,
    in_flight: MemoryReservation,
    profile: ProfileInfo,
    first_batch_ms: Option<u64>,
    rows: u64,
    reported: bool,
}

impl AggregateOutputStream {
    pub(crate) fn boxed(
        schema: SchemaRef,
        source: Box<dyn OutputSource>,
        pool: Arc<dyn MemoryPool>,
        profile: ProfileInfo,
    ) -> SendableRecordBatchStream {
        Box::pin(Self {
            schema,
            source: Some(source),
            reload_time: Duration::ZERO,
            pending: None,
            in_flight: MemoryConsumer::new("HashAggregateExec.output").register(pool),
            profile,
            first_batch_ms: None,
            rows: 0,
            reported: false,
        })
    }

    /// HashAggregateExec builds its state before its first batch, so the
    /// event carries the time to the first batch (the build) and to the
    /// last (build + output).
    fn report(&mut self) {
        if self.reported {
            return;
        }
        self.reported = true;
        let elapsed_ms = self.profile.started.elapsed().as_millis() as u64;
        tracing::info!(
            target: "arneb::profile",
            op = "HashAggregateExec",
            partition = self.profile.partition,
            elapsed_ms,
            first_batch_ms = self.first_batch_ms.unwrap_or(elapsed_ms),
            rows = self.rows,
            n_input_partitions = self.profile.n_input_partitions,
            "operator finished"
        );
    }
}

impl Stream for AggregateOutputStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(item) = self.pending.take() {
            self.reload_time = Duration::ZERO;
            return Poll::Ready(Some(item));
        }
        // The consumer has taken the previous batch.
        self.in_flight.free();
        let Some(source) = self.source.as_mut() else {
            return Poll::Ready(None);
        };
        // Accumulate reloads across polls, excluding the consumer's time between them.
        let started = Instant::now();
        let result = source.next_batch();
        self.reload_time += started.elapsed();
        let item = match result {
            Ok(Some(batch)) => {
                // Forced: the batch exists either way, and recording it lets
                // spilling consumers see it.
                self.in_flight
                    .grow(crate::memory_pool::batch_memory_size(&batch));
                self.rows += batch.num_rows() as u64;
                if self.first_batch_ms.is_none() {
                    self.first_batch_ms = Some(self.profile.started.elapsed().as_millis() as u64);
                }
                Ok(batch)
            }
            Ok(None) => {
                self.source = None;
                self.report();
                return Poll::Ready(None);
            }
            Err(err) => {
                self.source = None;
                self.reported = true;
                Err(err.into())
            }
        };
        // Reloading a partition can use up the slice. Keep the result
        // (and its reservation) until the runtime polls us again.
        if crate::coop::slice_expired(self.reload_time) {
            self.pending = Some(item);
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Some(item))
        }
    }
}

impl RecordBatchStream for AggregateOutputStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Drop for AggregateOutputStream {
    fn drop(&mut self) {
        self.report();
    }
}
