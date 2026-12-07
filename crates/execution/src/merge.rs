//! Streaming merge of sorted inputs using a fixed-size loser tree.

use std::cmp::Ordering;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::SortExpr;
use arrow::array::RecordBatch;
use arrow::compute::interleave_record_batch;
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Decimal128Type, Decimal64Type, Field, Float32Type,
    Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow::record_batch::RecordBatchOptions;
use async_trait::async_trait;
use futures::future::try_join_all;
use futures::Stream;

use crate::datasource::column_info_to_arrow_schema;
use crate::loser_tree::LoserTree;
use crate::operator::{record_batch_bytes, ExecutionPlan, COALESCE_TARGET_ROWS};
use crate::sort_comparator::{
    direct_sort_key_type, BooleanComparator, MergeComparator, PrimitiveComparator, RowComparator,
    StringComparator, StringViewComparator,
};

/// Output buffering and row limit for a merge.
#[derive(Debug, Clone, Copy)]
pub struct MergeConfig {
    /// Maximum rows in an emitted batch. Must be nonzero.
    pub output_batch_rows: usize,
    /// Flush threshold for bytes retained from exhausted input batches.
    pub max_buffer_bytes: usize,
    /// Maximum number of rows to emit, or no limit.
    pub limit: Option<usize>,
}

impl Default for MergeConfig {
    fn default() -> Self {
        Self {
            output_batch_rows: COALESCE_TARGET_ROWS,
            max_buffer_bytes: 8 * 1024 * 1024,
            limit: None,
        }
    }
}

/// State of one merge execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeState {
    /// More rows may be produced.
    Running,
    /// The requested row limit has been reached.
    Finished,
    /// Every input stream has reached EOF.
    Eof,
    /// An input or merge operation failed.
    Failed,
}

/// Merge sorted, single-partition inputs into one sorted stream.
///
/// Selects a fixed-size loser tree and a comparator once per execution.
#[derive(Debug)]
pub struct MergeExec {
    inputs: Vec<Option<Arc<dyn ExecutionPlan>>>,
    order_by: Vec<SortExpr>,
    output_schema: Vec<ColumnInfo>,
    config: MergeConfig,
    memory_pool: Arc<dyn MemoryPool>,
}

impl MergeExec {
    /// Create a merge over the given sorted inputs.
    /// Pass the query memory pool; exceeding its budget fails the merge (no spill).
    pub fn new(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        order_by: Vec<SortExpr>,
        output_schema: Vec<ColumnInfo>,
        config: MergeConfig,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            inputs: inputs.into_iter().map(Some).collect(),
            order_by,
            output_schema,
            config,
            memory_pool,
        }
    }
}

#[async_trait]
impl ExecutionPlan for MergeExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    fn can_reexecute(&self) -> bool {
        self.inputs
            .iter()
            .flatten()
            .all(|input| input.can_reexecute())
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let streams = open_merge_inputs(&self.inputs, partition, self.config).await?;
        let schema = merge_schema(&streams, &self.output_schema)?;
        dispatch_comparator(
            streams,
            &self.order_by,
            schema,
            self.config,
            self.memory_pool.clone(),
        )
    }

    fn display_name(&self) -> &str {
        "MergeExec"
    }
}

async fn open_merge_inputs(
    inputs: &[Option<Arc<dyn ExecutionPlan>>],
    partition: usize,
    config: MergeConfig,
) -> Result<Vec<Option<SendableRecordBatchStream>>, ExecutionError> {
    if partition != 0 {
        return Err(ExecutionError::InvalidOperation(format!(
            "MergeExec is single-output; partition {partition} out of range"
        )));
    }
    if config.output_batch_rows == 0 {
        return Err(ExecutionError::InvalidOperation(
            "MergeExec output_batch_rows must be nonzero".into(),
        ));
    }
    if config.limit == Some(0) {
        return Ok(inputs.iter().map(|_| None).collect());
    }
    if inputs
        .iter()
        .flatten()
        .any(|input| input.output_partitioning().partition_count() != 1)
    {
        return Err(ExecutionError::InvalidOperation(
            "MergeExec inputs must expose one sorted partition each".into(),
        ));
    }
    try_join_all(inputs.iter().map(|input| async {
        match input {
            Some(input) => input.execute(0).await.map(Some),
            None => Ok(None),
        }
    }))
    .await
}

fn merge_schema(
    streams: &[Option<SendableRecordBatchStream>],
    output_schema: &[ColumnInfo],
) -> Result<SchemaRef, ExecutionError> {
    let Some(stream) = streams.iter().flatten().next() else {
        return Ok(column_info_to_arrow_schema(output_schema));
    };
    // Preserve physical types and declared names; any input may contain NULLs.
    let input_schema = stream.schema();
    if input_schema.fields().len() != output_schema.len() {
        return Err(ExecutionError::InvalidOperation(
            "MergeExec input schema width mismatch".into(),
        ));
    }
    let mut fields: Vec<_> = output_schema
        .iter()
        .zip(input_schema.fields())
        .map(|(column, field)| {
            Field::new(
                &column.name,
                field.data_type().clone(),
                column.nullable || field.is_nullable(),
            )
        })
        .collect();
    for stream in streams.iter().flatten().skip(1) {
        let schema = stream.schema();
        if schema.fields().len() != fields.len() {
            return Err(ExecutionError::InvalidOperation(
                "MergeExec input schema width mismatch".into(),
            ));
        }
        for (field, input) in fields.iter_mut().zip(schema.fields()) {
            if input.is_nullable() && !field.is_nullable() {
                *field = field.clone().with_nullable(true);
            }
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn dispatch_comparator(
    streams: Vec<Option<SendableRecordBatchStream>>,
    order_by: &[SortExpr],
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    macro_rules! native {
        ($comparator:ty) => {
            dispatch_fan_in(
                streams,
                <$comparator>::new(order_by[0].clone()),
                schema,
                config,
                pool,
            )
        };
    }
    match direct_sort_key_type(order_by, &schema) {
        Some(DataType::Int8) => native!(PrimitiveComparator<Int8Type>),
        Some(DataType::Int16) => native!(PrimitiveComparator<Int16Type>),
        Some(DataType::Int32) => native!(PrimitiveComparator<Int32Type>),
        Some(DataType::Int64) => native!(PrimitiveComparator<Int64Type>),
        Some(DataType::UInt8) => native!(PrimitiveComparator<UInt8Type>),
        Some(DataType::UInt16) => native!(PrimitiveComparator<UInt16Type>),
        Some(DataType::UInt32) => native!(PrimitiveComparator<UInt32Type>),
        Some(DataType::UInt64) => native!(PrimitiveComparator<UInt64Type>),
        Some(DataType::Float32) => native!(PrimitiveComparator<Float32Type>),
        Some(DataType::Float64) => native!(PrimitiveComparator<Float64Type>),
        Some(DataType::Decimal64(_, _)) => native!(PrimitiveComparator<Decimal64Type>),
        Some(DataType::Decimal128(_, _)) => native!(PrimitiveComparator<Decimal128Type>),
        Some(DataType::Date32) => native!(PrimitiveComparator<Date32Type>),
        Some(DataType::Date64) => native!(PrimitiveComparator<Date64Type>),
        Some(DataType::Timestamp(TimeUnit::Second, _)) => {
            native!(PrimitiveComparator<TimestampSecondType>)
        }
        Some(DataType::Timestamp(TimeUnit::Millisecond, _)) => {
            native!(PrimitiveComparator<TimestampMillisecondType>)
        }
        Some(DataType::Timestamp(TimeUnit::Microsecond, _)) => {
            native!(PrimitiveComparator<TimestampMicrosecondType>)
        }
        Some(DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
            native!(PrimitiveComparator<TimestampNanosecondType>)
        }
        Some(DataType::Boolean) => native!(BooleanComparator),
        Some(DataType::Utf8) => native!(StringComparator<i32>),
        Some(DataType::LargeUtf8) => native!(StringComparator<i64>),
        Some(DataType::Utf8View) => native!(StringViewComparator),
        _ => dispatch_fan_in(
            streams,
            RowComparator::new(order_by.to_vec()),
            schema,
            config,
            pool,
        ),
    }
}

const MAX_MERGE_WAYS: usize = 64;

fn dispatch_fan_in<C: MergeComparator>(
    mut streams: Vec<Option<SendableRecordBatchStream>>,
    comparator: C,
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    streams.retain(Option::is_some);
    // Merge groups hierarchically when the runtime fan-in exceeds one tree.
    // Each group need only emit the requested prefix for a global limit.
    while streams.len() > MAX_MERGE_WAYS {
        let mut groups = Vec::with_capacity(streams.len().div_ceil(MAX_MERGE_WAYS));
        let mut remaining = streams.into_iter();
        loop {
            let group: Vec<_> = remaining.by_ref().take(MAX_MERGE_WAYS).collect();
            if group.is_empty() {
                break;
            }
            groups.push(Some(dispatch_capacity(
                group,
                comparator.clone(),
                schema.clone(),
                config,
                pool.clone(),
            )?));
        }
        streams = groups;
    }
    dispatch_capacity(streams, comparator, schema, config, pool)
}

fn dispatch_capacity<C: MergeComparator>(
    streams: Vec<Option<SendableRecordBatchStream>>,
    comparator: C,
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    macro_rules! tree {
        ($capacity:literal) => {
            open_tree::<$capacity, C>(streams, comparator, schema, config, pool)
        };
    }
    match streams.len() {
        0 | 1 => tree!(1),
        2 => tree!(2),
        3..=4 => tree!(4),
        5..=8 => tree!(8),
        9..=16 => tree!(16),
        17..=32 => tree!(32),
        _ => tree!(64),
    }
}

fn open_tree<const K: usize, C: MergeComparator>(
    mut streams: Vec<Option<SendableRecordBatchStream>>,
    comparator: C,
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    if streams.len() > K {
        return Err(ExecutionError::InvalidOperation(
            "MergeExec input count mismatch".into(),
        ));
    }
    streams.resize_with(K, || None);
    let streams = streams
        .try_into()
        .map_err(|_| ExecutionError::InvalidOperation("MergeExec input count mismatch".into()))?;
    Ok(Box::pin(LoserTreeMergeExec::<K, C>::merge_opened_streams(
        streams, comparator, schema, config, pool,
    )?))
}

/// Merge up to K sorted, single-partition inputs into one sorted stream.
///
/// Inputs must use the same comparator and sort-key values. Materialize
/// volatile sort expressions before sorting and merging.
#[derive(Debug)]
pub struct LoserTreeMergeExec<const K: usize, C = RowComparator> {
    inputs: [Option<Arc<dyn ExecutionPlan>>; K],
    comparator: C,
    output_schema: Vec<ColumnInfo>,
    config: MergeConfig,
    memory_pool: Arc<dyn MemoryPool>,
}

impl<const K: usize, C: MergeComparator> LoserTreeMergeExec<K, C> {
    /// Create a merge using the supplied memory pool. Absent input slots are treated as EOF.
    pub fn new(
        inputs: [Option<Arc<dyn ExecutionPlan>>; K],
        comparator: C,
        output_schema: Vec<ColumnInfo>,
        config: MergeConfig,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            inputs,
            comparator,
            output_schema,
            config,
            memory_pool,
        }
    }

    /// Open the typed stream, including its per-execution merge state.
    pub async fn execute_stream(
        &self,
        partition: usize,
    ) -> Result<MergeStream<K, C>, ExecutionError> {
        let opened = open_merge_inputs(&self.inputs, partition, self.config).await?;
        let schema = merge_schema(&opened, &self.output_schema)?;
        let streams = opened.try_into().map_err(|_| {
            ExecutionError::InvalidOperation("MergeExec input count mismatch".into())
        })?;
        Self::merge_opened_streams(
            streams,
            self.comparator.clone(),
            schema,
            self.config,
            Arc::clone(&self.memory_pool),
        )
    }
    fn merge_opened_streams(
        streams: [Option<SendableRecordBatchStream>; K],
        comparator: C,
        schema: SchemaRef,
        config: MergeConfig,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<MergeStream<K, C>, ExecutionError> {
        let state = if config.limit == Some(0) {
            MergeState::Finished
        } else if streams.iter().all(Option::is_none) {
            MergeState::Eof
        } else {
            MergeState::Running
        };
        let capacity = if state == MergeState::Running {
            config
                .limit
                .unwrap_or(config.output_batch_rows)
                .min(config.output_batch_rows)
        } else {
            0
        };
        let buffer = OutputBuffer::new(capacity, config.max_buffer_bytes, &pool)?;
        Ok(MergeStream {
            inputs: streams.map(|stream| InputCursor { stream, head: None }),
            comparator,
            schema,
            pool,
            tree: None,
            pending_replay: None,
            buffer,
            limit: config.limit,
            selected_rows: 0,
            state,
        })
    }
}

#[async_trait]
impl<const K: usize, C: MergeComparator> ExecutionPlan for LoserTreeMergeExec<K, C> {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    fn can_reexecute(&self) -> bool {
        self.inputs
            .iter()
            .flatten()
            .all(|input| input.can_reexecute())
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        Ok(Box::pin(self.execute_stream(partition).await?))
    }

    fn display_name(&self) -> &str {
        "LoserTreeMergeExec"
    }
}

struct RetainedBatch {
    batch: RecordBatch,
    bytes: usize,
    _reservation: MemoryReservation,
}

struct PreparedBatch<T> {
    batch: Arc<RetainedBatch>,
    keys: T,
    row: usize,
    _key_reservation: MemoryReservation,
}

struct InputCursor<T> {
    stream: Option<SendableRecordBatchStream>,
    head: Option<PreparedBatch<T>>,
}

/// Selectors into retained Arrow batches. An exhausted input batch stays
/// alive only until the next flush if it contributes to the output.
struct OutputBuffer<const K: usize> {
    batches: Vec<Arc<RetainedBatch>>,
    indices: Vec<(usize, usize)>,
    slots: [Option<usize>; K],
    retired_bytes: usize,
    capacity: usize,
    max_buffer_bytes: usize,
    reservation: MemoryReservation,
}

impl<const K: usize> OutputBuffer<K> {
    fn new(
        capacity: usize,
        max_buffer_bytes: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, ExecutionError> {
        let mut reservation = MemoryConsumer::new("MergeExec.output").register(pool.clone());
        let bytes = capacity
            .checked_mul(
                std::mem::size_of::<(usize, usize)>() + std::mem::size_of::<Arc<RetainedBatch>>(),
            )
            .ok_or_else(|| {
                ExecutionError::ResourceExhausted("MergeExec buffer size overflow".into())
            })?;
        reservation.try_grow(bytes)?;
        let mut indices = Vec::new();
        let mut batches = Vec::new();
        indices
            .try_reserve_exact(capacity)
            .map_err(|err| ExecutionError::ResourceExhausted(err.to_string()))?;
        batches
            .try_reserve_exact(capacity)
            .map_err(|err| ExecutionError::ResourceExhausted(err.to_string()))?;
        Ok(Self {
            batches,
            indices,
            slots: [None; K],
            retired_bytes: 0,
            capacity,
            max_buffer_bytes,
            reservation,
        })
    }

    fn push(&mut self, lane: usize, batch: &Arc<RetainedBatch>, row: usize) {
        let slot = *self.slots[lane].get_or_insert_with(|| {
            let slot = self.batches.len();
            self.batches.push(Arc::clone(batch));
            slot
        });
        self.indices.push((slot, row));
    }

    fn retire(&mut self, lane: usize) {
        if let Some(slot) = self.slots[lane].take() {
            self.retired_bytes = self.retired_bytes.saturating_add(self.batches[slot].bytes);
        }
    }

    fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    // On upstream stalls, keep small prefixes buffered to avoid tiny batches.
    fn should_flush_on_pending(&self) -> bool {
        !self.is_empty() && self.indices.len() >= self.capacity.div_ceil(2)
    }

    fn should_flush(&self) -> bool {
        self.indices.len() >= self.capacity
            || (self.retired_bytes != 0 && self.retired_bytes >= self.max_buffer_bytes)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        if self.is_empty() {
            return Ok(None);
        }
        let batches: Vec<_> = self.batches.iter().map(|batch| &batch.batch).collect();
        let result = interleave_record_batch(&batches, &self.indices)?;
        self.clear();
        Ok(Some(result))
    }

    fn clear(&mut self) {
        self.batches.clear();
        self.indices.clear();
        self.slots.fill(None);
        self.retired_bytes = 0;
    }

    fn release(&mut self) {
        self.clear();
        self.batches = Vec::new();
        self.indices = Vec::new();
        self.reservation.free();
    }
}

/// Pull-based stream retaining one current batch per input and a bounded
/// output buffer.
pub struct MergeStream<const K: usize, C: MergeComparator> {
    inputs: [InputCursor<C::Keys>; K],
    comparator: C,
    schema: SchemaRef,
    pool: Arc<dyn MemoryPool>,
    tree: Option<LoserTree<K>>,
    pending_replay: Option<usize>,
    buffer: OutputBuffer<K>,
    limit: Option<usize>,
    selected_rows: usize,
    state: MergeState,
}

// The input streams are pinned independently; no field borrows this stream.
impl<const K: usize, C: MergeComparator> Unpin for MergeStream<K, C> {}

impl<const K: usize, C: MergeComparator> MergeStream<K, C> {
    /// Current state of this execution.
    pub fn state(&self) -> MergeState {
        self.state
    }

    fn poll_fill(&mut self, lane: usize, cx: &mut Context<'_>) -> Poll<Result<(), ArnebError>> {
        let cursor = &mut self.inputs[lane];
        if cursor.head.is_some() {
            return Poll::Ready(Ok(()));
        }

        // Yield after a run of empty batches rather than monopolizing a poll.
        for _ in 0..32 {
            let Some(stream) = cursor.stream.as_mut() else {
                return Poll::Ready(Ok(()));
            };
            match stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    cursor.stream = None;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Err(err))) => return Poll::Ready(Err(err)),
                Poll::Ready(Some(Ok(batch))) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = if batch.schema() == self.schema {
                        batch
                    } else {
                        let options =
                            RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                        RecordBatch::try_new_with_options(
                            self.schema.clone(),
                            batch.columns().to_vec(),
                            &options,
                        )
                        .map_err(ExecutionError::from)?
                    };
                    let bytes = record_batch_bytes(&batch);
                    let mut reservation =
                        MemoryConsumer::new("MergeExec.input").register(self.pool.clone());
                    reservation.try_grow(bytes)?;
                    let keys = self.comparator.prepare(&batch)?;
                    let mut key_reservation =
                        MemoryConsumer::new("MergeExec.keys").register(self.pool.clone());
                    key_reservation.try_grow(self.comparator.key_bytes(&keys))?;
                    cursor.head = Some(PreparedBatch {
                        batch: Arc::new(RetainedBatch {
                            batch,
                            bytes,
                            _reservation: reservation,
                        }),
                        keys,
                        row: 0,
                        _key_reservation: key_reservation,
                    });
                    return Poll::Ready(Ok(()));
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    fn compare(
        inputs: &[InputCursor<C::Keys>; K],
        comparator: &C,
        left: usize,
        right: usize,
    ) -> Ordering {
        let order = match (&inputs[left].head, &inputs[right].head) {
            (Some(left), Some(right)) => {
                comparator.compare(&left.keys, left.row, &right.keys, right.row)
            }
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        order.then_with(|| left.cmp(&right))
    }

    fn poll_initialize(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ArnebError>> {
        let mut pending = false;
        for lane in 0..K {
            match self.poll_fill(lane, cx) {
                Poll::Ready(result) => result?,
                Poll::Pending => pending = true,
            }
        }
        if pending {
            return Poll::Pending;
        }

        self.tree = Some(LoserTree::new(|left, right| {
            Self::compare(&self.inputs, &self.comparator, left, right)
        }));
        Poll::Ready(Ok(()))
    }

    fn replay(&mut self) {
        self.tree
            .as_mut()
            .expect("loser tree initialized")
            .replay(|left, right| Self::compare(&self.inputs, &self.comparator, left, right));
    }

    fn release_resources(&mut self) {
        for cursor in &mut self.inputs {
            cursor.head = None;
            cursor.stream = None;
        }
        self.buffer.release();
    }

    fn fail(&mut self, err: ArnebError) -> Poll<Option<Result<RecordBatch, ArnebError>>> {
        self.state = MergeState::Failed;
        self.release_resources();
        Poll::Ready(Some(Err(err)))
    }

    fn emit(&mut self) -> Poll<Option<Result<RecordBatch, ArnebError>>> {
        match self.buffer.flush() {
            Ok(batch) => Poll::Ready(batch.map(Ok)),
            Err(err) => self.fail(err.into()),
        }
    }

    fn finish(&mut self, state: MergeState) -> Poll<Option<Result<RecordBatch, ArnebError>>> {
        self.state = state;
        let result = self.emit();
        self.release_resources();
        result
    }
}

impl<const K: usize, C: MergeComparator> Stream for MergeStream<K, C> {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.state != MergeState::Running {
            return Poll::Ready(None);
        }
        if this.tree.is_none() {
            match this.poll_initialize(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return this.fail(err),
                Poll::Ready(Ok(())) => {}
            }
        }

        loop {
            if let Some(lane) = this.pending_replay {
                match this.poll_fill(lane, cx) {
                    Poll::Pending if this.buffer.should_flush_on_pending() => return this.emit(),
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return this.fail(err),
                    Poll::Ready(Ok(())) => {
                        this.pending_replay = None;
                        this.replay();
                    }
                }
            }
            let Some(winner) = this.tree.as_ref().and_then(LoserTree::winner) else {
                return this.finish(MergeState::Eof);
            };
            let Some(head) = this.inputs[winner].head.as_mut() else {
                return this.finish(MergeState::Eof);
            };
            this.buffer.push(winner, &head.batch, head.row);
            this.selected_rows += 1;
            if this.limit == Some(this.selected_rows) {
                // No further input poll is needed once the requested prefix is complete.
                return this.finish(MergeState::Finished);
            }
            head.row += 1;
            if head.row == head.batch.batch.num_rows() {
                this.buffer.retire(winner);
                this.inputs[winner].head = None;
                this.pending_replay = Some(winner);
            } else {
                this.replay();
            }
            if this.buffer.should_flush() {
                return this.emit();
            }
        }
    }
}

impl<const K: usize, C: MergeComparator> RecordBatchStream for MergeStream<K, C> {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

    use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use arneb_common::types::DataType;
    use arneb_planner::{PlanExpr, SortExpr};
    use arrow::array::{ArrayRef, AsArray, Int32Array, UInt32Array};
    use arrow::compute::{lexsort_to_indices, take_record_batch, SortColumn, SortOptions};
    use arrow::datatypes::Int32Type;
    use futures::StreamExt;

    #[derive(Debug, Default)]
    struct Counters {
        opens: AtomicUsize,
        polls: AtomicUsize,
        drops: AtomicUsize,
    }

    #[derive(Debug)]
    struct TestInput {
        batches: Vec<RecordBatch>,
        columns: Vec<ColumnInfo>,
        counters: Arc<Counters>,
        gate: Option<(usize, Arc<AtomicBool>)>,
        fail_at: Option<usize>,
        partitions: usize,
        reexecutable: bool,
    }

    impl TestInput {
        fn new(batches: Vec<RecordBatch>) -> Self {
            Self {
                batches,
                columns: columns(),
                counters: Arc::new(Counters::default()),
                gate: None,
                fail_at: None,
                partitions: 1,
                reexecutable: true,
            }
        }
    }

    #[async_trait]
    impl ExecutionPlan for TestInput {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.columns.clone()
        }

        async fn execute(
            &self,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            self.counters.opens.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(Box::pin(TestStream {
                batches: self.batches.clone().into(),
                schema: self
                    .batches
                    .first()
                    .map(RecordBatch::schema)
                    .unwrap_or_else(|| column_info_to_arrow_schema(&self.columns)),
                counters: self.counters.clone(),
                gate: self.gate.clone(),
                fail_at: self.fail_at,
                read: 0,
            }))
        }

        fn display_name(&self) -> &str {
            "TestInput"
        }

        fn can_reexecute(&self) -> bool {
            self.reexecutable
        }

        fn output_partitioning(&self) -> crate::Partitioning {
            crate::Partitioning::UnknownPartitioning(self.partitions)
        }
    }

    struct TestStream {
        batches: VecDeque<RecordBatch>,
        schema: SchemaRef,
        counters: Arc<Counters>,
        gate: Option<(usize, Arc<AtomicBool>)>,
        fail_at: Option<usize>,
        read: usize,
    }

    impl Stream for TestStream {
        type Item = Result<RecordBatch, ArnebError>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.counters.polls.fetch_add(1, AtomicOrdering::Relaxed);
            if self
                .gate
                .as_ref()
                .is_some_and(|(at, ready)| *at == self.read && !ready.load(AtomicOrdering::Relaxed))
            {
                return Poll::Pending;
            }
            if self.fail_at == Some(self.read) {
                return Poll::Ready(Some(Err(ExecutionError::InvalidOperation(
                    "input failed".into(),
                )
                .into())));
            }
            self.read += 1;
            Poll::Ready(self.batches.pop_front().map(Ok))
        }
    }

    impl RecordBatchStream for TestStream {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }
    }

    impl Drop for TestStream {
        fn drop(&mut self) {
            self.counters.drops.fetch_add(1, AtomicOrdering::Relaxed);
        }
    }

    fn columns() -> Vec<ColumnInfo> {
        vec![
            ColumnInfo {
                name: "key".into(),
                data_type: DataType::Int32,
                nullable: true,
            },
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
        ]
    }

    fn batch(keys: &[Option<i32>], ids: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            column_info_to_arrow_schema(&columns()),
            vec![
                Arc::new(Int32Array::from(keys.to_vec())) as ArrayRef,
                Arc::new(Int32Array::from(ids.to_vec())),
            ],
        )
        .unwrap()
    }

    fn values(keys: &[i32]) -> RecordBatch {
        batch(&keys.iter().copied().map(Some).collect::<Vec<_>>(), keys)
    }

    fn ids(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(1)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec()
    }

    fn sort(index: usize, asc: bool, nulls_first: bool) -> SortExpr {
        SortExpr {
            expr: PlanExpr::Column {
                index,
                name: columns()[index].name.clone(),
                span: None,
            },
            asc,
            nulls_first,
        }
    }

    fn merge<const K: usize>(
        inputs: [Option<Arc<TestInput>>; K],
        config: MergeConfig,
    ) -> LoserTreeMergeExec<K> {
        merge_with_pool(inputs, config, Arc::new(UnboundedMemoryPool::new()))
    }

    fn merge_with_pool<const K: usize>(
        inputs: [Option<Arc<TestInput>>; K],
        config: MergeConfig,
        pool: Arc<dyn MemoryPool>,
    ) -> LoserTreeMergeExec<K> {
        LoserTreeMergeExec::new(
            inputs.map(|input| input.map(|input| input as Arc<dyn ExecutionPlan>)),
            RowComparator::new(vec![sort(0, true, false)]),
            columns(),
            config,
            pool,
        )
    }

    fn split_sorted_inputs<const K: usize>(
        input: &RecordBatch,
        indices: &UInt32Array,
        columns: &[ColumnInfo],
    ) -> [Option<Arc<dyn ExecutionPlan>>; K] {
        std::array::from_fn(|lane| {
            let selected = UInt32Array::from(
                indices
                    .values()
                    .iter()
                    .copied()
                    .skip(lane)
                    .step_by(K)
                    .collect::<Vec<_>>(),
            );
            let sorted = take_record_batch(input, &selected).unwrap();
            let first = sorted.num_rows().min(1);
            let mut source = TestInput::new(vec![
                sorted.slice(0, first),
                sorted.slice(first, sorted.num_rows() - first),
            ]);
            source.columns = columns.to_vec();
            Some(Arc::new(source) as Arc<dyn ExecutionPlan>)
        })
    }

    async fn collect_merged<const K: usize, C: MergeComparator>(
        exec: &LoserTreeMergeExec<K, C>,
        schema: &SchemaRef,
    ) -> RecordBatch {
        let batches = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        arrow::compute::concat_batches(schema, batches.iter()).unwrap()
    }

    fn both_merge_plans(
        inputs: [Arc<TestInput>; 2],
        config: MergeConfig,
        pool: Arc<dyn MemoryPool>,
    ) -> [Box<dyn ExecutionPlan>; 2] {
        let [a, b] = inputs.map(|input| input as Arc<dyn ExecutionPlan>);
        [
            Box::new(MergeExec::new(
                vec![a.clone(), b.clone()],
                vec![sort(0, true, false)],
                columns(),
                config,
                pool.clone(),
            )),
            Box::new(LoserTreeMergeExec::new(
                [Some(a), Some(b)],
                RowComparator::new(vec![sort(0, true, false)]),
                columns(),
                config,
                pool,
            )),
        ]
    }

    #[tokio::test]
    async fn merge_public_plans_validate_execution_arguments() {
        for (partition, output_batch_rows, partitions, expected) in [
            (1, 8, 1, "partition 1 out of range"),
            (0, 0, 1, "output_batch_rows must be nonzero"),
            (0, 8, 2, "one sorted partition each"),
        ] {
            let a = Arc::new(TestInput::new(vec![values(&[1])]));
            let mut b = TestInput::new(vec![values(&[2])]);
            b.partitions = partitions;
            let b = Arc::new(b);
            for exec in both_merge_plans(
                [a.clone(), b.clone()],
                MergeConfig {
                    output_batch_rows,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            ) {
                let result = exec.execute(partition).await;
                assert!(
                    matches!(result, Err(ExecutionError::InvalidOperation(msg)) if msg.contains(expected))
                );
            }
            assert_eq!(a.counters.opens.load(AtomicOrdering::Relaxed), 0);
            assert_eq!(b.counters.opens.load(AtomicOrdering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn merge_public_plans_report_metadata_and_reexecution() {
        for reexecutable in [true, false] {
            let a = Arc::new(TestInput::new(vec![values(&[1, 3])]));
            let mut b = TestInput::new(vec![values(&[2, 4])]);
            b.reexecutable = reexecutable;
            for (exec, name) in both_merge_plans(
                [a, Arc::new(b)],
                MergeConfig::default(),
                Arc::new(UnboundedMemoryPool::new()),
            )
            .into_iter()
            .zip(["MergeExec", "LoserTreeMergeExec"])
            {
                assert_eq!(exec.display_name(), name);
                assert_eq!(exec.schema(), columns());
                assert_eq!(exec.output_partitioning().partition_count(), 1);
                assert_eq!(exec.can_reexecute(), reexecutable);
                for _ in 0..if reexecutable { 2 } else { 1 } {
                    let stream = exec.execute(0).await.unwrap();
                    assert_eq!(stream.schema(), column_info_to_arrow_schema(&columns()));
                    let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
                    assert_eq!(
                        batches.iter().flat_map(ids).collect::<Vec<_>>(),
                        [1, 2, 3, 4]
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn merge_public_plans_enforce_supplied_memory_pool() {
        for budget in [0, 64] {
            let pool = Arc::new(GreedyMemoryPool::new(budget));
            let a = Arc::new(TestInput::new(vec![values(&(0..128).collect::<Vec<_>>())]));
            let b = Arc::new(TestInput::new(vec![values(&[128])]));
            for exec in both_merge_plans(
                [a.clone(), b.clone()],
                MergeConfig {
                    output_batch_rows: 1,
                    ..Default::default()
                },
                pool.clone(),
            ) {
                match exec.execute(0).await {
                    Err(ExecutionError::ResourceExhausted(_)) if budget == 0 => {}
                    Ok(mut stream) if budget > 0 => {
                        assert!(matches!(
                            stream.next().await,
                            Some(Err(ArnebError::Execution(
                                ExecutionError::ResourceExhausted(_)
                            )))
                        ));
                        assert!(stream.next().await.is_none());
                    }
                    _ => panic!("expected memory exhaustion for budget {budget}"),
                }
                assert_eq!(pool.reserved(), 0);
            }
            for input in [a, b] {
                assert_eq!(
                    input.counters.opens.load(AtomicOrdering::Relaxed),
                    input.counters.drops.load(AtomicOrdering::Relaxed)
                );
            }
        }
    }

    #[tokio::test]
    async fn merge_public_plans_reject_schema_width_mismatch() {
        let a = Arc::new(TestInput::new(vec![values(&[1])]));
        let b = Arc::new(TestInput::new(vec![RecordBatch::try_from_iter([(
            "key",
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
        )])
        .unwrap()]));
        for inputs in [[a.clone(), b.clone()], [b.clone(), a.clone()]] {
            for exec in both_merge_plans(
                inputs,
                MergeConfig::default(),
                Arc::new(UnboundedMemoryPool::new()),
            ) {
                let result = exec.execute(0).await;
                assert!(
                    matches!(result, Err(ExecutionError::InvalidOperation(msg)) if msg.contains("schema width mismatch"))
                );
            }
        }
    }

    #[tokio::test]
    async fn merge_without_sort_keys_keeps_input_order() {
        let exec = MergeExec::new(
            vec![
                Arc::new(TestInput::new(vec![values(&[3, 1]), values(&[4])])),
                Arc::new(TestInput::new(vec![values(&[2, 0])])),
            ],
            vec![],
            columns(),
            MergeConfig {
                output_batch_rows: 2,
                ..Default::default()
            },
            Arc::new(UnboundedMemoryPool::new()),
        );
        let batches = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            batches.iter().flat_map(ids).collect::<Vec<_>>(),
            [3, 1, 4, 2, 0]
        );
    }

    #[tokio::test]
    async fn merge_exec_dispatches_runtime_fan_in_and_opens_each_input_once() {
        for ways in [1, 2, 3, 5, 17, 65, 129] {
            for limit in [None, Some(ways / 2 + 1)] {
                let inputs: Vec<_> = (0..ways)
                    .map(|lane| {
                        Arc::new(TestInput::new(vec![values(&[
                            lane as i32,
                            (lane + ways) as i32,
                        ])]))
                    })
                    .collect();
                let exec = MergeExec::new(
                    inputs
                        .iter()
                        .cloned()
                        .map(|input| input as Arc<dyn ExecutionPlan>)
                        .collect(),
                    vec![sort(0, true, false)],
                    columns(),
                    MergeConfig {
                        output_batch_rows: 3,
                        limit,
                        ..Default::default()
                    },
                    Arc::new(UnboundedMemoryPool::new()),
                );
                assert_eq!(exec.display_name(), "MergeExec");
                let batches = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap();
                let actual: Vec<_> = batches.iter().flat_map(ids).collect();
                assert_eq!(
                    actual,
                    (0..limit.unwrap_or(ways * 2) as i32).collect::<Vec<_>>(),
                    "ways={ways} limit={limit:?}"
                );
                for input in inputs {
                    assert_eq!(input.counters.opens.load(AtomicOrdering::Relaxed), 1);
                    assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn merge_exec_selects_native_comparator_for_direct_int_key() {
        let a = Arc::new(TestInput::new(vec![values(
            &(0..100).step_by(2).collect::<Vec<_>>(),
        )]));
        let b = Arc::new(TestInput::new(vec![values(
            &(1..100).step_by(2).collect::<Vec<_>>(),
        )]));
        let native_pool = Arc::new(UnboundedMemoryPool::new());
        let row_pool = Arc::new(UnboundedMemoryPool::new());
        let native = MergeExec::new(
            vec![
                a.clone() as Arc<dyn ExecutionPlan>,
                b.clone() as Arc<dyn ExecutionPlan>,
            ],
            vec![sort(0, true, false)],
            columns(),
            MergeConfig {
                output_batch_rows: 10,
                ..Default::default()
            },
            native_pool.clone(),
        );
        let row = merge_with_pool(
            [Some(a), Some(b)],
            MergeConfig {
                output_batch_rows: 10,
                ..Default::default()
            },
            row_pool.clone(),
        );
        let native_batches = arneb_common::stream::collect_stream(native.execute(0).await.unwrap())
            .await
            .unwrap();
        let row_batches = arneb_common::stream::collect_stream(row.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(native_batches, row_batches);
        assert!(native_pool.reserved_peak() < row_pool.reserved_peak());
        assert_eq!(native_pool.reserved(), 0);
        assert_eq!(row_pool.reserved(), 0);
    }

    #[tokio::test]
    async fn merge_exec_dispatches_dictionary_values_by_their_physical_schema() {
        use arrow::array::{StringArray, StringDictionaryBuilder};
        let mut output_schema = columns();
        output_schema[0].data_type = DataType::Utf8;
        let make_input = |keys: &[&str], ids: &[i32]| -> Arc<dyn ExecutionPlan> {
            let mut builder = StringDictionaryBuilder::<Int32Type>::new();
            for key in keys {
                builder.append(*key).unwrap();
            }
            let batch = RecordBatch::try_from_iter(vec![
                ("key", Arc::new(builder.finish()) as ArrayRef),
                ("id", Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef),
            ])
            .unwrap();
            let mut input = TestInput::new(vec![batch]);
            input.columns = output_schema.clone();
            Arc::new(input)
        };
        let exec = MergeExec::new(
            vec![
                make_input(&["A", "é"], &[0, 2]),
                make_input(&["a", "中"], &[1, 3]),
            ],
            vec![sort(0, true, false)],
            output_schema.clone(),
            MergeConfig {
                output_batch_rows: 2,
                ..Default::default()
            },
            Arc::new(UnboundedMemoryPool::new()),
        );
        let batches = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        let actual: Vec<_> = batches.iter().flat_map(ids).collect();
        assert_eq!(actual, [0, 1, 2, 3]);
        let keys: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let array = crate::operator::materialize_dictionary_array(batch.column(0)).unwrap();
                let strings = array.as_any().downcast_ref::<StringArray>().unwrap();
                strings
                    .iter()
                    .map(|s| s.unwrap().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(keys, ["A", "a", "é", "中"]);
    }

    #[tokio::test]
    async fn merge_exec_uses_row_comparator_for_expressions_and_multiple_keys() {
        let a = Arc::new(TestInput::new(vec![values(&[6, 4, 2])]));
        let b = Arc::new(TestInput::new(vec![values(&[5, 3, 1])]));
        let expression = SortExpr {
            expr: PlanExpr::UnaryOp {
                op: arneb_sql_parser::ast::UnaryOp::Minus,
                expr: Box::new(sort(0, true, false).expr),
                span: None,
            },
            asc: true,
            nulls_first: false,
        };
        let exec = MergeExec::new(
            vec![a as Arc<dyn ExecutionPlan>, b as Arc<dyn ExecutionPlan>],
            vec![expression],
            columns(),
            MergeConfig::default(),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let output = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            output.iter().flat_map(ids).collect::<Vec<_>>(),
            [6, 5, 4, 3, 2, 1]
        );

        let a = Arc::new(TestInput::new(vec![batch(&[Some(1), Some(2)], &[5, 3])]));
        let b = Arc::new(TestInput::new(vec![batch(&[Some(1), Some(2)], &[4, 2])]));
        let exec = MergeExec::new(
            vec![a as Arc<dyn ExecutionPlan>, b as Arc<dyn ExecutionPlan>],
            vec![sort(0, true, false), sort(1, false, false)],
            columns(),
            MergeConfig::default(),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let output = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
            .await
            .unwrap();
        assert_eq!(
            output.iter().flat_map(ids).collect::<Vec<_>>(),
            [5, 4, 3, 2]
        );
    }

    #[tokio::test]
    async fn merge_exec_zero_limit_does_not_open_inputs() {
        let input = Arc::new(TestInput::new(vec![values(&[1])]));
        let exec = MergeExec::new(
            vec![input.clone() as Arc<dyn ExecutionPlan>],
            vec![sort(0, true, false)],
            columns(),
            MergeConfig {
                limit: Some(0),
                ..Default::default()
            },
            Arc::new(UnboundedMemoryPool::new()),
        );
        let mut stream = exec.execute(0).await.unwrap();
        assert!(stream.next().await.is_none());
        assert_eq!(input.counters.opens.load(AtomicOrdering::Relaxed), 0);
    }

    #[tokio::test]
    async fn merge_streams_across_batches() {
        let a = Arc::new(TestInput::new(vec![
            values(&[1, 4]),
            values(&[]),
            values(&[7, 10]),
        ]));
        let b = Arc::new(TestInput::new(vec![values(&[2, 5]), values(&[8])]));
        let c = Arc::new(TestInput::new(vec![values(&[3, 6, 9])]));
        let exec = merge(
            [Some(a.clone()), Some(b.clone()), Some(c.clone()), None],
            MergeConfig {
                output_batch_rows: 3,
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(stream.state(), MergeState::Running);
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(ids(&first), [1, 2, 3]);
        for input in [&a, &b, &c] {
            assert_eq!(input.counters.polls.load(AtomicOrdering::Relaxed), 1);
        }

        let mut output = ids(&first);
        let mut lengths = vec![first.num_rows()];
        while let Some(result) = stream.next().await {
            let batch = result.unwrap();
            lengths.push(batch.num_rows());
            output.extend(ids(&batch));
        }
        assert_eq!(output, (1..=10).collect::<Vec<_>>());
        assert_eq!(lengths, [3, 3, 3, 1]);
        assert_eq!(stream.state(), MergeState::Eof);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn limit_finishes_without_polling_replacement() {
        let a = Arc::new(TestInput::new(vec![values(&[1]), values(&[3])]));
        let b = Arc::new(TestInput::new(vec![values(&[2]), values(&[4])]));
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let exec = merge_with_pool(
            [Some(a.clone()), Some(b.clone())],
            MergeConfig {
                limit: Some(1),
                ..Default::default()
            },
            pool.clone(),
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
        assert_eq!(stream.state(), MergeState::Finished);
        assert_eq!(pool.reserved(), 0);
        assert!(stream.next().await.is_none());
        for input in [&a, &b] {
            assert_eq!(input.counters.polls.load(AtomicOrdering::Relaxed), 1);
            assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn limit_flushes_partial_last_buffer() {
        let a = Arc::new(TestInput::new(vec![values(&[1, 3, 5])]));
        let b = Arc::new(TestInput::new(vec![values(&[2, 4, 6])]));
        let exec = merge(
            [Some(a), Some(b)],
            MergeConfig {
                output_batch_rows: 2,
                limit: Some(3),
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1, 2]);
        assert_eq!(stream.state(), MergeState::Running);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [3]);
        assert_eq!(stream.state(), MergeState::Finished);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn zero_limit_does_not_open_inputs() {
        let input = Arc::new(TestInput::new(vec![values(&[1])]));
        let exec = merge(
            [Some(input.clone())],
            MergeConfig {
                limit: Some(0),
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(stream.state(), MergeState::Finished);
        assert!(stream.next().await.is_none());
        assert_eq!(input.counters.opens.load(AtomicOrdering::Relaxed), 0);
    }

    #[tokio::test]
    async fn eof_flushes_a_short_final_batch() {
        let input = Arc::new(TestInput::new(vec![values(&[]), values(&[1, 2])]));
        let exec = merge(
            [Some(input)],
            MergeConfig {
                output_batch_rows: 4,
                limit: Some(8),
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1, 2]);
        assert_eq!(stream.state(), MergeState::Eof);
        assert!(stream.next().await.is_none());

        let empty = merge::<0>([], MergeConfig::default());
        let mut stream = empty.execute_stream(0).await.unwrap();
        assert_eq!(stream.state(), MergeState::Eof);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn pending_head_prevents_out_of_order_output() {
        let ready = Arc::new(AtomicBool::new(false));
        let mut a = TestInput::new(vec![values(&[1]), values(&[2])]);
        a.gate = Some((0, ready.clone()));
        let b = Arc::new(TestInput::new(vec![values(&[10])]));
        let exec = merge(
            [Some(Arc::new(a)), Some(b.clone())],
            MergeConfig {
                output_batch_rows: 1,
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
        assert_eq!(b.counters.polls.load(AtomicOrdering::Relaxed), 1);
        ready.store(true, AtomicOrdering::Relaxed);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [2]);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [10]);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn pending_replacement_coalesces_small_prefixes() {
        for prefix in [vec![1], vec![1, 2]] {
            let ready = Arc::new(AtomicBool::new(false));
            let mut a = TestInput::new(vec![values(&prefix), values(&[3])]);
            a.gate = Some((1, ready.clone()));
            let exec = merge(
                [
                    Some(Arc::new(a)),
                    Some(Arc::new(TestInput::new(vec![values(&[10])]))),
                ],
                MergeConfig {
                    output_batch_rows: 4,
                    ..Default::default()
                },
            );
            let mut stream = exec.execute_stream(0).await.unwrap();
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            let mut actual = Vec::new();
            if prefix.len() == 2 {
                assert_eq!(ids(&stream.next().await.unwrap().unwrap()), prefix);
                actual.extend(&prefix);
            }
            assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
            ready.store(true, AtomicOrdering::Relaxed);
            let last = stream.next().await.unwrap().unwrap();
            actual.extend(ids(&last));
            assert_eq!(
                actual,
                prefix.into_iter().chain([3, 10]).collect::<Vec<_>>()
            );
            assert_eq!(stream.state(), MergeState::Eof);
        }
    }

    #[tokio::test]
    async fn merge_preserves_nullability_from_every_input() {
        let mut declared = columns();
        declared[0].nullable = false;
        let non_nullable = RecordBatch::try_new(
            column_info_to_arrow_schema(&declared),
            values(&[2]).columns().to_vec(),
        )
        .unwrap();
        let nullable = batch(&[Some(1), None], &[1, 3]);
        for inputs in [
            vec![non_nullable.clone(), nullable.clone()],
            vec![nullable.clone(), non_nullable.clone()],
        ] {
            let exec = MergeExec::new(
                inputs
                    .into_iter()
                    .map(|batch| Arc::new(TestInput::new(vec![batch])) as Arc<dyn ExecutionPlan>)
                    .collect(),
                vec![sort(0, true, false)],
                declared.clone(),
                MergeConfig::default(),
                Arc::new(UnboundedMemoryPool::new()),
            );
            let stream = exec.execute(0).await.unwrap();
            assert!(stream.schema().field(0).is_nullable());
            let batches = arneb_common::stream::collect_stream(stream).await.unwrap();
            assert_eq!(batches.iter().flat_map(ids).collect::<Vec<_>>(), [1, 2, 3]);
            assert_eq!(batches[0].column(0).null_count(), 1);
        }
    }

    #[tokio::test]
    async fn merge_matches_arrow_ordering() {
        let input = batch(
            &[
                Some(2),
                None,
                Some(1),
                Some(2),
                None,
                Some(1),
                Some(3),
                Some(3),
                None,
            ],
            &[0, 1, 2, 3, 4, 5, 6, 7, 8],
        );
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let order_by = vec![sort(0, asc, nulls_first), sort(1, false, false)];
            let indices = lexsort_to_indices(
                &[
                    SortColumn {
                        values: input.column(0).clone(),
                        options: Some(SortOptions {
                            descending: !asc,
                            nulls_first,
                        }),
                    },
                    SortColumn {
                        values: input.column(1).clone(),
                        options: Some(SortOptions {
                            descending: true,
                            nulls_first: false,
                        }),
                    },
                ],
                None,
            )
            .unwrap();
            let expected = take_record_batch(&input, &indices).unwrap();
            let inputs = split_sorted_inputs::<3>(&input, &indices, &columns());
            let exec = LoserTreeMergeExec::<3>::new(
                inputs,
                RowComparator::new(order_by),
                columns(),
                MergeConfig {
                    output_batch_rows: 2,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            );
            let actual = collect_merged(&exec, &expected.schema()).await;
            assert_eq!(actual, expected, "asc={asc} nulls_first={nulls_first}");
        }
    }

    #[tokio::test]
    async fn merge_with_native_comparator() {
        use crate::sort_comparator::PrimitiveComparator;
        let input = batch(
            &[Some(2), None, Some(1), Some(3), None, Some(0)],
            &[0, 1, 2, 3, 4, 5],
        );
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let expr = sort(0, asc, nulls_first);
            let indices = lexsort_to_indices(
                &[SortColumn {
                    values: input.column(0).clone(),
                    options: Some(SortOptions {
                        descending: !asc,
                        nulls_first,
                    }),
                }],
                None,
            )
            .unwrap();
            let expected = take_record_batch(&input, &indices).unwrap();
            let inputs = split_sorted_inputs::<2>(&input, &indices, &columns());
            let exec = LoserTreeMergeExec::<2, _>::new(
                inputs,
                PrimitiveComparator::<Int32Type>::new(expr),
                columns(),
                MergeConfig {
                    output_batch_rows: 2,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            );
            let actual = collect_merged(&exec, &expected.schema()).await;
            // Ties may arrive in a different order across input lanes.
            assert_eq!(actual.column(0), expected.column(0));
            let mut actual_ids = ids(&actual);
            actual_ids.sort_unstable();
            assert_eq!(actual_ids, [0, 1, 2, 3, 4, 5]);
        }
    }

    #[tokio::test]
    async fn merge_with_native_string_comparator() {
        use crate::sort_comparator::StringComparator;
        use arrow::array::StringArray;

        let mut string_columns = columns();
        string_columns[0].data_type = DataType::Utf8;
        let input = RecordBatch::try_new(
            column_info_to_arrow_schema(&string_columns),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("é"),
                    None,
                    Some("a"),
                    Some("中"),
                    Some("A"),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
            ],
        )
        .unwrap();
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let expr = sort(0, asc, nulls_first);
            let indices = lexsort_to_indices(
                &[SortColumn {
                    values: input.column(0).clone(),
                    options: Some(SortOptions {
                        descending: !asc,
                        nulls_first,
                    }),
                }],
                None,
            )
            .unwrap();
            let expected = take_record_batch(&input, &indices).unwrap();
            let inputs = split_sorted_inputs::<2>(&input, &indices, &string_columns);
            let exec = LoserTreeMergeExec::<2, _>::new(
                inputs,
                StringComparator::<i32>::new(expr),
                string_columns.clone(),
                MergeConfig {
                    output_batch_rows: 2,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            );
            let actual = collect_merged(&exec, &expected.schema()).await;
            assert_eq!(actual.column(0), expected.column(0));
            let mut actual_ids = ids(&actual);
            actual_ids.sort_unstable();
            assert_eq!(actual_ids, [0, 1, 2, 3, 4, 5]);
        }
    }

    #[derive(Debug, Clone)]
    struct ReverseComparator;

    impl MergeComparator for ReverseComparator {
        type Keys = Vec<i32>;

        fn prepare(&mut self, batch: &RecordBatch) -> Result<Self::Keys, ExecutionError> {
            Ok(ids(batch))
        }

        fn compare(&self, left: &Self::Keys, li: usize, right: &Self::Keys, ri: usize) -> Ordering {
            right[ri].cmp(&left[li])
        }
    }

    #[tokio::test]
    async fn custom_comparator() {
        let a = Arc::new(TestInput::new(vec![values(&[6, 4, 2])]));
        let b = Arc::new(TestInput::new(vec![values(&[5, 3, 1])]));
        let exec = LoserTreeMergeExec::<2, _>::new(
            [
                Some(a as Arc<dyn ExecutionPlan>),
                Some(b as Arc<dyn ExecutionPlan>),
            ],
            ReverseComparator,
            columns(),
            MergeConfig::default(),
            Arc::new(UnboundedMemoryPool::new()),
        );
        let stream = exec.execute_stream(0).await.unwrap();
        let output = arneb_common::stream::collect_stream(Box::pin(stream))
            .await
            .unwrap();
        assert_eq!(
            output.iter().flat_map(ids).collect::<Vec<_>>(),
            [6, 5, 4, 3, 2, 1]
        );
    }

    #[tokio::test]
    async fn buffer_bytes_flush_and_drop_release_memory() {
        let input = Arc::new(TestInput::new(vec![
            values(&[1]),
            values(&[2]),
            values(&[3]),
        ]));
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let exec = merge_with_pool(
            [Some(input.clone())],
            MergeConfig {
                output_batch_rows: 8,
                max_buffer_bytes: 0,
                ..Default::default()
            },
            pool.clone(),
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
        assert_eq!(input.counters.polls.load(AtomicOrdering::Relaxed), 1);
        assert!(pool.reserved() > 0);
        drop(stream);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
    }

    #[tokio::test]
    async fn upstream_error_is_not_eof() {
        let mut input = TestInput::new(vec![values(&[1])]);
        input.fail_at = Some(1);
        let input = Arc::new(input);
        let exec = merge(
            [Some(input.clone())],
            MergeConfig {
                output_batch_rows: 1,
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
        assert!(stream.next().await.unwrap().is_err());
        assert_eq!(stream.state(), MergeState::Failed);
        assert!(stream.next().await.is_none());
        assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
    }
}
