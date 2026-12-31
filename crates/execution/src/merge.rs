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
use arrow::array::{Array, ArrayRef, PrimitiveArray, RecordBatch};
use arrow::buffer::Buffer;
use arrow::compute::{interleave, interleave_record_batch};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Date64Type, Decimal128Type, Decimal64Type, Field,
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Schema, SchemaRef,
    TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow::record_batch::RecordBatchOptions;
use async_trait::async_trait;
use futures::future::try_join_all;
use futures::Stream;

use crate::datasource::column_info_to_arrow_schema;
use crate::loser_tree::{LoserTree, TreeEntry};
use crate::operator::{record_batch_bytes, ExecutionPlan, COALESCE_TARGET_ROWS};
use crate::sort_comparator::{
    direct_sort_key_type, BooleanComparator, CachedKey, MergeComparator, PrimitiveComparator,
    RowComparator, StringComparator, StringViewComparator,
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
    order_by: Arc<[SortExpr]>,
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
        Self::with_shared_order(inputs, order_by.into(), output_schema, config, memory_pool)
    }

    /// Create a merge with sort expressions shared by the upstream sorters.
    pub(crate) fn with_shared_order(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        order_by: Arc<[SortExpr]>,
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
        let stream = dispatch_comparator(
            streams,
            &self.order_by,
            schema,
            self.config,
            self.memory_pool.clone(),
        )?;
        if tracing::enabled!(target: "arneb::profile", tracing::Level::INFO) {
            Ok(crate::operator::profile_stream(
                "MergeExec",
                partition,
                stream,
            ))
        } else {
            Ok(stream)
        }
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
    order_by: &Arc<[SortExpr]>,
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    macro_rules! native {
        ($comparator:ty) => {
            dispatch_fan_in(
                streams,
                <$comparator>::new(order_by[0].clone()),
                None,
                schema,
                config,
                pool,
            )
        };
    }
    macro_rules! cached {
        ($type:ty) => {
            dispatch_fan_in(
                streams,
                PrimitiveComparator::<$type>::new(order_by[0].clone()),
                Some(PrimitiveComparator::<$type>::cached_key),
                schema,
                config,
                pool,
            )
        };
    }
    match direct_sort_key_type(order_by, &schema) {
        Some(DataType::Int8) => cached!(Int8Type),
        Some(DataType::Int16) => cached!(Int16Type),
        Some(DataType::Int32) => cached!(Int32Type),
        Some(DataType::Int64) => cached!(Int64Type),
        Some(DataType::UInt8) => cached!(UInt8Type),
        Some(DataType::UInt16) => cached!(UInt16Type),
        Some(DataType::UInt32) => cached!(UInt32Type),
        Some(DataType::UInt64) => cached!(UInt64Type),
        Some(DataType::Float32) => cached!(Float32Type),
        Some(DataType::Float64) => cached!(Float64Type),
        Some(DataType::Decimal64(_, _)) => cached!(Decimal64Type),
        Some(DataType::Decimal128(_, _)) => native!(PrimitiveComparator<Decimal128Type>),
        Some(DataType::Date32) => cached!(Date32Type),
        Some(DataType::Date64) => cached!(Date64Type),
        Some(DataType::Timestamp(TimeUnit::Second, _)) => {
            cached!(TimestampSecondType)
        }
        Some(DataType::Timestamp(TimeUnit::Millisecond, _)) => {
            cached!(TimestampMillisecondType)
        }
        Some(DataType::Timestamp(TimeUnit::Microsecond, _)) => {
            cached!(TimestampMicrosecondType)
        }
        Some(DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
            cached!(TimestampNanosecondType)
        }
        Some(DataType::Boolean) => native!(BooleanComparator),
        Some(DataType::Utf8) => native!(StringComparator<i32>),
        Some(DataType::LargeUtf8) => native!(StringComparator<i64>),
        Some(DataType::Utf8View) => native!(StringViewComparator),
        _ => dispatch_fan_in(
            streams,
            RowComparator::with_shared_order(Arc::clone(order_by)),
            None,
            schema,
            config,
            pool,
        ),
    }
}

const MAX_MERGE_WAYS: usize = 64;
// Independent of tree fan-in: a flush may refer to multiple batches per lane.
const INLINE_OUTPUT_SOURCES: usize = 64;
// Common fixed-width batches can account for their buffers without allocating.
const INLINE_BUFFER_CAPACITY: usize = 32;
// A partial zero-copy output may retain at most twice its estimated
// materialized fixed-width data size.
const MAX_SLICE_RETENTION_RATIO: usize = 2;

fn dispatch_fan_in<C: MergeComparator>(
    mut streams: Vec<Option<SendableRecordBatchStream>>,
    comparator: C,
    key_reader: Option<HeadKeyReader<C>>,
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
                key_reader,
                schema.clone(),
                config,
                pool.clone(),
            )?));
        }
        streams = groups;
    }
    dispatch_capacity(streams, comparator, key_reader, schema, config, pool)
}

fn dispatch_capacity<C: MergeComparator>(
    streams: Vec<Option<SendableRecordBatchStream>>,
    comparator: C,
    key_reader: Option<HeadKeyReader<C>>,
    schema: SchemaRef,
    config: MergeConfig,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    macro_rules! tree {
        ($capacity:literal) => {
            open_tree::<$capacity, C>(streams, comparator, key_reader, schema, config, pool)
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
    key_reader: Option<HeadKeyReader<C>>,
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
        streams, comparator, key_reader, schema, config, pool,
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
            None,
            schema,
            self.config,
            Arc::clone(&self.memory_pool),
        )
    }
    fn merge_opened_streams(
        streams: [Option<SendableRecordBatchStream>; K],
        comparator: C,
        key_reader: Option<HeadKeyReader<C>>,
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
        let buffer = OutputBuffer::new(
            capacity,
            streams.iter().flatten().count(),
            config.max_buffer_bytes,
            &pool,
        )?;
        Ok(MergeStream {
            inputs: streams.map(|stream| InputCursor { stream, head: None }),
            comparator,
            schema,
            pool,
            tree: None,
            key_reader,
            pending_replay: None,
            buffer,
            scratch: BatchMemoryScratch::default(),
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
    batch: RetainedBatch,
    keys: T,
    row: usize,
    _key_reservation: Option<MemoryReservation>,
}

struct InputCursor<T> {
    stream: Option<SendableRecordBatchStream>,
    head: Option<PreparedBatch<T>>,
}

/// Selectors into retained Arrow batches. An exhausted input batch stays
/// alive only until the next flush if it contributes to the output.
struct OutputBuffer<const K: usize> {
    // A source below K is an active lane. Larger values index retired
    // batches (source - K). Selectors reference this list, not the lane.
    sources: Vec<usize>,
    retired: Vec<RetainedBatch>,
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
        fan_in: usize,
        max_buffer_bytes: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, ExecutionError> {
        let source_capacity = capacity.min(fan_in);
        let mut reservation = MemoryConsumer::new("MergeExec.output").register(pool.clone());
        let bytes = capacity
            .checked_mul(std::mem::size_of::<(usize, usize)>())
            .and_then(|bytes| {
                bytes.checked_add(source_capacity.checked_mul(std::mem::size_of::<usize>())?)
            })
            .ok_or_else(|| {
                ExecutionError::ResourceExhausted("MergeExec buffer size overflow".into())
            })?;
        reservation.try_grow(bytes)?;
        let mut indices = Vec::new();
        let mut sources = Vec::new();
        indices
            .try_reserve_exact(capacity)
            .map_err(|err| ExecutionError::ResourceExhausted(err.to_string()))?;
        sources
            .try_reserve_exact(source_capacity)
            .map_err(|err| ExecutionError::ResourceExhausted(err.to_string()))?;
        Ok(Self {
            sources,
            retired: Vec::new(),
            indices,
            slots: [None; K],
            retired_bytes: 0,
            capacity,
            max_buffer_bytes,
            reservation,
        })
    }

    fn push(&mut self, lane: usize, row: usize) -> Result<(), ExecutionError> {
        let slot = if let Some(slot) = self.slots[lane] {
            slot
        } else {
            reserve_merge_slot(&mut self.sources, self.capacity, &mut self.reservation)?;
            let slot = self.sources.len();
            self.sources.push(lane);
            self.slots[lane] = Some(slot);
            slot
        };
        self.indices.push((slot, row));
        Ok(())
    }

    // Reserve before moving the current head, so a budget failure can flush
    // the selected rows directly while the head is still available.
    fn prepare_retire(&mut self) -> Result<(), ExecutionError> {
        reserve_merge_slot(&mut self.retired, self.capacity, &mut self.reservation)
    }

    fn retire(&mut self, lane: usize, batch: RetainedBatch) {
        if let Some(slot) = self.slots[lane].take() {
            self.retired_bytes = self.retired_bytes.saturating_add(batch.bytes);
            self.sources[slot] = K + self.retired.len();
            self.retired.push(batch);
        }
    }

    fn should_flush(&self, retiring_bytes: usize) -> bool {
        let retired_bytes = self.retired_bytes.saturating_add(retiring_bytes);
        self.indices.len() >= self.capacity
            || (retired_bytes != 0 && retired_bytes >= self.max_buffer_bytes)
    }

    fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    // On upstream stalls, keep small prefixes buffered to avoid tiny batches.
    fn should_flush_on_pending(&self) -> bool {
        !self.is_empty() && self.indices.len() >= self.capacity.div_ceil(2)
    }

    fn flush<T>(
        &mut self,
        inputs: &mut [InputCursor<T>; K],
    ) -> Result<Option<RecordBatch>, ExecutionError> {
        if self.is_empty() {
            return Ok(None);
        }
        if self.sources.len() == 1 {
            let source = self.sources[0];
            let retained = if source < K {
                &inputs[source]
                    .head
                    .as_ref()
                    .expect("active merge batch")
                    .batch
            } else {
                &self.retired[source - K]
            };
            let batch = &retained.batch;
            let first_row = self.indices[0].1;
            let len = self.indices.len();
            // Merge advances each batch in order, so a single source implies
            // a contiguous range without scanning the selectors.
            debug_assert_eq!(self.indices[len - 1], (0, first_row + len - 1));
            if can_slice_output(retained, len) {
                let result = if first_row == 0 && len == batch.num_rows() {
                    if source >= K {
                        // Transfer an exhausted whole batch, including its
                        // column vector, rather than cloning even its refs.
                        debug_assert_eq!(source - K, self.retired.len() - 1);
                        self.retired.pop().expect("retired merge batch").batch
                    } else if inputs[source]
                        .head
                        .as_ref()
                        .is_some_and(|head| head.row == len)
                    {
                        // The head has been consumed and need not enter retired storage.
                        inputs[source]
                            .head
                            .take()
                            .expect("exhausted merge batch")
                            .batch
                            .batch
                    } else {
                        batch.clone()
                    }
                } else {
                    batch.slice(first_row, len)
                };
                self.clear();
                return Ok(Some(result));
            }
        }
        let source_batch = |source: usize| {
            if source < K {
                &inputs[source]
                    .head
                    .as_ref()
                    .expect("active merge batch")
                    .batch
                    .batch
            } else {
                &self.retired[source - K].batch
            }
        };
        // Keep the common small-source flush allocation-free. A flush with
        // many tiny retired batches can exceed the fan-in, so retain a fallback.
        let result = if self.sources.len() <= INLINE_OUTPUT_SOURCES {
            let mut batches = [source_batch(self.sources[0]); INLINE_OUTPUT_SOURCES];
            for (batch, &source) in batches.iter_mut().zip(&self.sources) {
                *batch = source_batch(source);
            }
            materialize_merge_batch(&batches[..self.sources.len()], &self.indices)?
        } else {
            let batches: Vec<_> = self.sources.iter().map(|&s| source_batch(s)).collect();
            interleave_record_batch(&batches, &self.indices)?
        };
        self.clear();
        Ok(Some(result))
    }

    fn clear(&mut self) {
        self.sources.clear();
        self.retired.clear();
        self.indices.clear();
        self.slots.fill(None);
        self.retired_bytes = 0;
    }

    fn release(&mut self) {
        self.clear();
        self.sources = Vec::new();
        self.retired = Vec::new();
        self.indices = Vec::new();
        self.reservation.free();
    }
}

/// Grow reusable output bookkeeping only as needed, charging its capacity
/// to the existing reservation. No data buffers are copied.
fn reserve_merge_slot<T>(
    storage: &mut Vec<T>,
    limit: usize,
    reservation: &mut MemoryReservation,
) -> Result<(), ExecutionError> {
    if storage.len() < storage.capacity() {
        return Ok(());
    }
    let old = storage.capacity();
    let next = old.saturating_mul(2).max(1).min(limit);
    let additional = next.checked_sub(old).filter(|&n| n != 0).ok_or_else(|| {
        ExecutionError::ResourceExhausted("MergeExec output bookkeeping limit exceeded".into())
    })?;
    let bytes = additional
        .checked_mul(std::mem::size_of::<T>())
        .ok_or_else(|| {
            ExecutionError::ResourceExhausted("MergeExec output bookkeeping size overflow".into())
        })?;
    reservation.try_grow(bytes)?;
    if let Err(err) = storage.try_reserve_exact(additional) {
        reservation.shrink(bytes);
        return Err(ExecutionError::ResourceExhausted(err.to_string()));
    }
    Ok(())
}

/// Whole batches transfer ownership. Partial slices use the retained
/// allocation size, not just a row-count heuristic. Variable-width and
/// nested columns have no cheap reliable output-size estimate, so copy them.
fn can_slice_output(retained: &RetainedBatch, rows: usize) -> bool {
    if rows == retained.batch.num_rows() {
        return true;
    }
    let mut materialized_bytes = 0usize;
    for column in retained.batch.columns() {
        let Some(width) = column.data_type().primitive_width() else {
            return false;
        };
        materialized_bytes = materialized_bytes.saturating_add(width.saturating_mul(rows));
        if column.nulls().is_some() {
            materialized_bytes = materialized_bytes.saturating_add(rows.div_ceil(8));
        }
    }
    retained.bytes <= materialized_bytes.saturating_mul(MAX_SLICE_RETENTION_RATIO)
}

/// Materialize a non-null fixed-width primitive column without allocating
/// Arrow's temporary typed-array reference vector. The output values must
/// still have independent ownership; previously emitted batches may be live.
fn gather_primitive<T: ArrowPrimitiveType>(
    arrays: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Option<ArrayRef> {
    let mut values = [&[][..]; INLINE_OUTPUT_SOURCES];
    let data_type = arrays.first()?.data_type();
    for (slot, array) in values.iter_mut().zip(arrays) {
        let array = array.as_any().downcast_ref::<PrimitiveArray<T>>()?;
        if array.data_type() != data_type || array.null_count() != 0 {
            return None;
        }
        *slot = array.values().as_ref();
    }
    let mut output = Vec::with_capacity(indices.len());
    // Independent loads preserve the memory-level parallelism of Arrow's
    // primitive interleave, without an extra heap allocation for typed refs.
    let (chunks, remainder) = indices.as_chunks::<8>();
    for chunk in chunks {
        output.extend([
            values[chunk[0].0][chunk[0].1],
            values[chunk[1].0][chunk[1].1],
            values[chunk[2].0][chunk[2].1],
            values[chunk[3].0][chunk[3].1],
            values[chunk[4].0][chunk[4].1],
            values[chunk[5].0][chunk[5].1],
            values[chunk[6].0][chunk[6].1],
            values[chunk[7].0][chunk[7].1],
        ]);
    }
    output.extend(remainder.iter().map(|&(source, row)| values[source][row]));
    Some(Arc::new(
        PrimitiveArray::<T>::new(output.into(), None).with_data_type(data_type.clone()),
    ))
}

/// The common <=64-source case keeps per-column reference lists on the
/// stack. Arrow remains responsible for nullable and unsupported arrays.
fn materialize_merge_batch(
    batches: &[&RecordBatch],
    indices: &[(usize, usize)],
) -> Result<RecordBatch, ExecutionError> {
    let first = batches[0];
    let schema = first.schema_ref();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for i in 0..schema.fields().len() {
        let mut arrays = [first.column(i).as_ref(); INLINE_OUTPUT_SOURCES];
        for (slot, batch) in arrays.iter_mut().zip(batches) {
            *slot = batch.column(i).as_ref();
        }
        let arrays = &arrays[..batches.len()];
        macro_rules! gather {
            ($t:ty) => {
                gather_primitive::<$t>(arrays, indices)
            };
        }
        let gathered = arrow::array::downcast_primitive! {
            arrays[0].data_type() => (gather),
            _ => None,
        };
        columns.push(match gathered {
            Some(array) => array,
            None => interleave(arrays, indices)?,
        });
    }
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(indices.len())),
    )?)
}

/// Merge-local, allocation-free scratch for common fixed-width batches.
/// The common memory sizer is still authoritative for unsupported shapes or
/// batches with more buffers than the inline scratch can hold.
#[derive(Default)]
struct BatchMemoryScratch {
    seen: [usize; INLINE_BUFFER_CAPACITY],
    len: usize,
    bytes: usize,
}

impl BatchMemoryScratch {
    fn add(&mut self, buffer: &Buffer) -> bool {
        let key = buffer.data_ptr().as_ptr() as usize;
        if self.seen[..self.len].contains(&key) {
            return true;
        }
        let Some(slot) = self.seen.get_mut(self.len) else {
            return false;
        };
        *slot = key;
        self.len += 1;
        self.bytes += buffer.capacity();
        true
    }

    fn primitive<T: ArrowPrimitiveType>(&mut self, array: &dyn Array) -> bool {
        let Some(array) = array.as_any().downcast_ref::<PrimitiveArray<T>>() else {
            return false;
        };
        self.add(array.values().inner())
            && array.nulls().is_none_or(|nulls| self.add(nulls.buffer()))
    }

    fn measure(&mut self, batch: &RecordBatch) -> usize {
        self.len = 0;
        self.bytes = 0;
        for column in batch.columns() {
            let array = column.as_ref();
            macro_rules! measure {
                ($t:ty) => {
                    self.primitive::<$t>(array)
                };
            }
            let supported = arrow::array::downcast_primitive! {
                array.data_type() => (measure),
                _ => false,
            };
            if !supported {
                return record_batch_bytes(batch);
            }
        }
        self.bytes
    }
}

type HeadKeyReader<C> = fn(&C, &<C as MergeComparator>::Keys, usize) -> CachedKey;

enum MergeTree<const K: usize> {
    // The indirect tree treats absent heads as logical MaxSource in its
    // comparator. Keep its entries index-only for custom and row comparators.
    Indexed(LoserTree<K, ()>),
    Cached(LoserTree<K, CachedKey>),
}

impl<const K: usize> MergeTree<K> {
    fn winner(&self) -> Option<usize> {
        match self {
            Self::Indexed(tree) => tree.winner().map(|entry| entry.lane),
            Self::Cached(tree) => tree
                .winner()
                .filter(|entry| entry.key != CachedKey::Max)
                .map(|entry| entry.lane),
        }
    }
}

#[inline]
fn compare_cached(left: TreeEntry<CachedKey>, right: TreeEntry<CachedKey>) -> Ordering {
    left.key
        .cmp(&right.key)
        .then_with(|| left.lane.cmp(&right.lane))
}

/// Pull-based stream retaining one current batch per input and a bounded
/// output buffer.
pub struct MergeStream<const K: usize, C: MergeComparator> {
    inputs: [InputCursor<C::Keys>; K],
    comparator: C,
    schema: SchemaRef,
    pool: Arc<dyn MemoryPool>,
    tree: Option<MergeTree<K>>,
    key_reader: Option<HeadKeyReader<C>>,
    pending_replay: Option<usize>,
    buffer: OutputBuffer<K>,
    scratch: BatchMemoryScratch,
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
                    let batch = if batch.schema_ref() == &self.schema {
                        batch
                    } else {
                        let (_, columns, rows) = batch.into_parts();
                        let options = RecordBatchOptions::new().with_row_count(Some(rows));
                        RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
                            .map_err(ExecutionError::from)?
                    };
                    let bytes = self.scratch.measure(&batch);
                    let mut reservation =
                        MemoryConsumer::new("MergeExec.input").register(self.pool.clone());
                    reservation.try_grow(bytes)?;
                    let keys = self.comparator.prepare(&batch)?;
                    let key_bytes = self.comparator.key_bytes(&keys);
                    let key_reservation = if key_bytes == 0 {
                        None
                    } else {
                        let mut r =
                            MemoryConsumer::new("MergeExec.keys").register(self.pool.clone());
                        r.try_grow(key_bytes)?;
                        Some(r)
                    };
                    cursor.head = Some(PreparedBatch {
                        batch: RetainedBatch {
                            batch,
                            bytes,
                            _reservation: reservation,
                        },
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

    fn compare_indexed(
        inputs: &[InputCursor<C::Keys>; K],
        comparator: &C,
        left: TreeEntry<()>,
        right: TreeEntry<()>,
    ) -> Ordering {
        let order = match (&inputs[left.lane].head, &inputs[right.lane].head) {
            (Some(a), Some(b)) => comparator.compare(&a.keys, a.row, &b.keys, b.row),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        order.then_with(|| left.lane.cmp(&right.lane))
    }

    fn cached_head(
        input: &InputCursor<C::Keys>,
        comparator: &C,
        read: HeadKeyReader<C>,
    ) -> CachedKey {
        input.head.as_ref().map_or(CachedKey::Max, |head| {
            read(comparator, &head.keys, head.row)
        })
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

        self.tree = Some(if let Some(read) = self.key_reader {
            MergeTree::Cached(LoserTree::new(
                std::array::from_fn(|lane| {
                    Self::cached_head(&self.inputs[lane], &self.comparator, read)
                }),
                compare_cached,
            ))
        } else {
            MergeTree::Indexed(LoserTree::new([(); K], |left, right| {
                Self::compare_indexed(&self.inputs, &self.comparator, left, right)
            }))
        });
        Poll::Ready(Ok(()))
    }

    fn replay(&mut self) {
        // The previous winner remains the leaf being updated, even if its
        // input was exhausted. Pending never reaches this path.
        match self.tree.as_mut().expect("loser tree initialized") {
            MergeTree::Cached(tree) => {
                let lane = tree.winner().expect("merge winner").lane;
                let read = self.key_reader.expect("cached key reader");
                let key = Self::cached_head(&self.inputs[lane], &self.comparator, read);
                tree.replay(key, compare_cached);
            }
            MergeTree::Indexed(tree) => {
                tree.replay((), |left, right| {
                    Self::compare_indexed(&self.inputs, &self.comparator, left, right)
                });
            }
        }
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
        match self.buffer.flush(&mut self.inputs) {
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
            let Some(winner) = this.tree.as_ref().and_then(MergeTree::winner) else {
                return this.finish(MergeState::Eof);
            };
            let Some(head) = this.inputs[winner].head.as_mut() else {
                return this.finish(MergeState::Eof);
            };
            if let Err(err) = this.buffer.push(winner, head.row) {
                // Flush before consuming this row if source bookkeeping cannot grow.
                if !this.buffer.is_empty() {
                    return this.emit();
                }
                return this.fail(err.into());
            }
            this.selected_rows += 1;
            if this.limit == Some(this.selected_rows) {
                // No further input poll is needed once the requested prefix is complete.
                return this.finish(MergeState::Finished);
            }
            head.row += 1;
            if head.row == head.batch.batch.num_rows() {
                this.pending_replay = Some(winner);
                if this.buffer.should_flush(head.batch.bytes)
                    || this.buffer.prepare_retire().is_err()
                {
                    // Flush while the exhausted head is still in its lane.
                    // No extra retired allocation is necessary, even on a tight pool.
                    let result = this.emit();
                    this.inputs[winner].head = None;
                    return result;
                }
                let head = this.inputs[winner]
                    .head
                    .take()
                    .expect("exhausted merge batch");
                this.buffer.retire(winner, head.batch);
            } else {
                this.replay();
            }
            if this.buffer.should_flush(0) {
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
        fail_open: bool,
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
                fail_open: false,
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
            if self.fail_open {
                return Err(ExecutionError::InvalidOperation("input open failed".into()));
            }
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

    #[test]
    fn merge_config_default_is_unlimited_and_buffered() {
        let config = MergeConfig::default();
        assert_eq!(config.output_batch_rows, COALESCE_TARGET_ROWS);
        assert!(config.max_buffer_bytes > 0);
        assert_eq!(config.limit, None);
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
                assert!(exec.required_input_partitioning().is_empty());
                assert!(!exec.is_leaf_scan_subtree());
                assert_eq!(exec.peak_bytes_reserved(), 0);
                // Merge currently inherits the default no-op dynamic filter.
                exec.inject_dynamic_filter(sort(0, true, false).expr, 0);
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
    async fn merge_public_plans_release_opened_inputs_on_open_failure() {
        for (a_fails, b_fails) in [(false, true), (true, false)] {
            let mut a = TestInput::new(vec![values(&[1])]);
            let mut b = TestInput::new(vec![values(&[2])]);
            a.fail_open = a_fails;
            b.fail_open = b_fails;
            let a = Arc::new(a);
            let b = Arc::new(b);
            let pool = Arc::new(UnboundedMemoryPool::new());
            for exec in
                both_merge_plans([a.clone(), b.clone()], MergeConfig::default(), pool.clone())
            {
                assert!(
                    matches!(exec.execute(0).await, Err(ExecutionError::InvalidOperation(msg)) if msg == "input open failed")
                );
                assert_eq!(pool.reserved(), 0);
            }
            for input in [&a, &b] {
                let opens = input.counters.opens.load(AtomicOrdering::Relaxed);
                let drops = input.counters.drops.load(AtomicOrdering::Relaxed);
                assert_eq!(drops, if input.fail_open { 0 } else { opens });
            }
        }
    }

    #[tokio::test]
    async fn merge_public_plans_drop_pending_and_release_all_reservations() {
        for gate_at in [0, 1] {
            let ready = Arc::new(AtomicBool::new(false));
            let mut a = TestInput::new(vec![values(&[1]), values(&[2])]);
            a.gate = Some((gate_at, ready));
            let a = Arc::new(a);
            let b = Arc::new(TestInput::new(vec![values(&[10])]));
            let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            for exec in both_merge_plans(
                [a.clone(), b.clone()],
                MergeConfig {
                    output_batch_rows: 4,
                    ..Default::default()
                },
                pool.clone(),
            ) {
                let mut stream = exec.execute(0).await.unwrap();
                let mut cx = Context::from_waker(futures::task::noop_waker_ref());
                assert!(stream.as_mut().poll_next(&mut cx).is_pending());
                assert!(pool.reserved() > 0);
                drop(stream);
                assert_eq!(pool.reserved(), 0);
            }
            for source in [&a, &b] {
                assert_eq!(
                    source.counters.opens.load(AtomicOrdering::Relaxed),
                    source.counters.drops.load(AtomicOrdering::Relaxed)
                );
            }
        }
    }

    #[tokio::test]
    async fn merge_public_plans_propagate_upstream_error_after_output() {
        let mut a = TestInput::new(vec![values(&[1])]);
        a.fail_at = Some(1);
        let a = Arc::new(a);
        let b = Arc::new(TestInput::new(vec![values(&[10])]));
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        for exec in both_merge_plans(
            [a.clone(), b.clone()],
            MergeConfig {
                output_batch_rows: 1,
                ..Default::default()
            },
            pool.clone(),
        ) {
            let mut stream = exec.execute(0).await.unwrap();
            assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
            assert!(
                matches!(stream.next().await, Some(Err(ArnebError::Execution(ExecutionError::InvalidOperation(msg)))) if msg == "input failed")
            );
            assert!(stream.next().await.is_none());
            assert_eq!(pool.reserved(), 0);
        }
        for source in [&a, &b] {
            assert_eq!(
                source.counters.opens.load(AtomicOrdering::Relaxed),
                source.counters.drops.load(AtomicOrdering::Relaxed)
            );
        }
    }

    #[tokio::test]
    async fn merge_incompatible_physical_types_release_resources() {
        let a = Arc::new(TestInput::new(vec![values(&[1])]));
        let b = Arc::new(TestInput::new(vec![RecordBatch::try_from_iter(vec![
            (
                "key",
                Arc::new(arrow::array::Int64Array::from(vec![2])) as ArrayRef,
            ),
            ("id", Arc::new(Int32Array::from(vec![2])) as ArrayRef),
        ])
        .unwrap()]));
        let pool = Arc::new(UnboundedMemoryPool::new());
        for exec in both_merge_plans([a.clone(), b.clone()], MergeConfig::default(), pool.clone()) {
            // An execution- or poll-time schema error is acceptable; silent
            // conversion, dropping input rows or leaking memory is not.
            if let Ok(mut stream) = exec.execute(0).await {
                assert!(matches!(stream.next().await, Some(Err(_))));
                assert!(stream.next().await.is_none());
            }
            assert_eq!(pool.reserved(), 0);
        }
        for source in [&a, &b] {
            assert_eq!(
                source.counters.opens.load(AtomicOrdering::Relaxed),
                source.counters.drops.load(AtomicOrdering::Relaxed)
            );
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
    async fn cached_max_source_is_distinct_from_real_extrema_and_nulls() {
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let cmp = |a: &Option<i32>, b: &Option<i32>| match (a, b) {
                (Some(a), Some(b)) => {
                    if asc {
                        a.cmp(b)
                    } else {
                        b.cmp(a)
                    }
                }
                (None, Some(_)) => {
                    if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (Some(_), None) => {
                    if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (None, None) => Ordering::Equal,
            };
            let mut a = vec![(Some(i32::MIN), 1), (Some(i32::MAX), 2), (None, 3)];
            let mut b = vec![(Some(0), 4), (Some(i32::MAX), 5), (None, 6)];
            a.sort_by(|a, b| cmp(&a.0, &b.0));
            b.sort_by(|a, b| cmp(&a.0, &b.0));
            let mut expected: Vec<_> = a.iter().chain(&b).copied().collect();
            expected.sort_by(|a, b| cmp(&a.0, &b.0));
            let input = |rows: &[(Option<i32>, i32)]| -> Arc<dyn ExecutionPlan> {
                Arc::new(TestInput::new(
                    rows.iter().map(|&(k, id)| batch(&[k], &[id])).collect(),
                ))
            };
            let exec = MergeExec::new(
                vec![input(&a), input(&[]), input(&b)],
                vec![sort(0, asc, nulls_first)],
                columns(),
                MergeConfig {
                    output_batch_rows: 2,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            );
            let result = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
                .await
                .unwrap();
            assert_eq!(
                result.iter().flat_map(ids).collect::<Vec<_>>(),
                expected.iter().map(|r| r.1).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn merge_exec_dispatches_runtime_fan_in_and_opens_each_input_once() {
        for ways in [0, 1, 2, 3, 4, 5, 8, 9, 16, 17, 32, 33, 63, 64, 65, 128, 129] {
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
                    (0..limit.unwrap_or(ways * 2).min(ways * 2) as i32).collect::<Vec<_>>(),
                    "ways={ways} limit={limit:?}"
                );
                for input in inputs {
                    assert_eq!(input.counters.opens.load(AtomicOrdering::Relaxed), 1);
                    assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
                }
            }
        }
    }

    // Test the physical dispatch, including arrays not represented separately
    // in the logical schema (unsigned integers, Date64 and string views).
    fn runtime_key_cases() -> Vec<(DataType, ArrayRef)> {
        use arrow::array::*;
        let mut cases = Vec::new();
        macro_rules! case {
            ($logical:expr, $array:expr) => {
                cases.push(($logical, Arc::new($array) as ArrayRef));
            };
        }
        macro_rules! signed {
            ($logical:expr, $array:ident, $native:ty) => {
                case!(
                    $logical,
                    $array::from(vec![
                        Some(<$native>::MAX),
                        None,
                        Some(-1),
                        Some(<$native>::MIN),
                        Some(0),
                        Some(<$native>::MAX)
                    ])
                );
            };
        }
        macro_rules! unsigned {
            ($logical:expr, $array:ident, $native:ty) => {
                case!(
                    $logical,
                    $array::from(vec![
                        Some(<$native>::MAX),
                        None,
                        Some(1),
                        Some(0),
                        Some(2),
                        Some(<$native>::MAX)
                    ])
                );
            };
        }
        signed!(DataType::Int8, Int8Array, i8);
        signed!(DataType::Int16, Int16Array, i16);
        signed!(DataType::Int32, Int32Array, i32);
        signed!(DataType::Int64, Int64Array, i64);
        unsigned!(DataType::Int8, UInt8Array, u8);
        unsigned!(DataType::Int16, UInt16Array, u16);
        unsigned!(DataType::Int32, UInt32Array, u32);
        unsigned!(DataType::Int64, UInt64Array, u64);
        case!(
            DataType::Float32,
            Float32Array::from(vec![
                Some(f32::NAN),
                None,
                Some(-0.0),
                Some(0.0),
                Some(-f32::NAN),
                Some(f32::INFINITY)
            ])
        );
        case!(
            DataType::Float64,
            Float64Array::from(vec![
                Some(f64::NAN),
                None,
                Some(-0.0),
                Some(0.0),
                Some(f64::NEG_INFINITY),
                Some(f64::NAN)
            ])
        );
        case!(
            DataType::Decimal64 {
                precision: 10,
                scale: 2
            },
            Decimal64Array::from(vec![
                Some(123),
                None,
                Some(-123),
                Some(0),
                Some(1),
                Some(123)
            ])
            .with_precision_and_scale(10, 2)
            .unwrap()
        );
        case!(
            DataType::Decimal128 {
                precision: 20,
                scale: 4
            },
            Decimal128Array::from(vec![
                Some(123),
                None,
                Some(-123),
                Some(0),
                Some(1),
                Some(123)
            ])
            .with_precision_and_scale(20, 4)
            .unwrap()
        );
        signed!(DataType::Date32, Date32Array, i32);
        case!(
            DataType::Date32,
            Date64Array::from(vec![
                Some(86400000),
                None,
                Some(-86400000),
                Some(0),
                Some(172800000),
                Some(86400000)
            ])
        );
        macro_rules! timestamp {
            ($array:ident) => {{
                let array =
                    $array::from(vec![Some(42), None, Some(-42), Some(0), Some(1), Some(42)])
                        .with_timezone("Asia/Shanghai");
                let logical = DataType::try_from(array.data_type().clone()).unwrap();
                case!(logical, array);
            }};
        }
        timestamp!(TimestampSecondArray);
        timestamp!(TimestampMillisecondArray);
        timestamp!(TimestampMicrosecondArray);
        timestamp!(TimestampNanosecondArray);
        case!(
            DataType::Boolean,
            BooleanArray::from(vec![
                Some(true),
                None,
                Some(false),
                Some(true),
                None,
                Some(false)
            ])
        );
        let strings = vec![Some("é"), None, Some(""), Some("中"), Some("a"), Some("é")];
        case!(DataType::Utf8, StringArray::from(strings.clone()));
        case!(DataType::LargeUtf8, LargeStringArray::from(strings.clone()));
        case!(DataType::Utf8, StringViewArray::from(strings));
        cases
    }

    async fn assert_runtime_dispatch_matches_arrow(logical: DataType, key: ArrayRef) {
        let mut declared = columns();
        declared[0].data_type = logical;
        let original = RecordBatch::try_from_iter(vec![
            ("key", key),
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..6)) as ArrayRef,
            ),
        ])
        .unwrap();
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let sort_columns = |batch: &RecordBatch| {
                vec![
                    SortColumn {
                        // Arrow sorts a NaN with its sign bit set below
                        // every number.
                        values: arneb_common::float_zero::unify_zeros(batch.column(0)),
                        options: Some(SortOptions {
                            descending: !asc,
                            nulls_first,
                        }),
                    },
                    // IDs encode lane order and in-lane order, independently
                    // enforcing the merge's tie rule in the reference sort.
                    SortColumn {
                        values: batch.column(1).clone(),
                        options: Some(SortOptions {
                            descending: false,
                            nulls_first: false,
                        }),
                    },
                ]
            };
            let mut plans = Vec::new();
            // Uneven, ragged sources, an empty input, and multiple batches.
            for range in [0..2, 2..2, 2..6] {
                let lane = original.slice(range.start, range.len());
                let order = lexsort_to_indices(&sort_columns(&lane), None).unwrap();
                let lane = take_record_batch(&lane, &order).unwrap();
                let first = lane.num_rows().min(1);
                let mut input = TestInput::new(vec![
                    lane.slice(0, first),
                    lane.slice(first, lane.num_rows() - first),
                ]);
                input.columns = declared.clone();
                plans.push(Arc::new(input));
            }
            let expected_order = lexsort_to_indices(&sort_columns(&original), None).unwrap();
            let expected = take_record_batch(&original, &expected_order).unwrap();
            for limit in [None, Some(3)] {
                let pool = Arc::new(UnboundedMemoryPool::new());
                let exec = MergeExec::new(
                    plans
                        .iter()
                        .cloned()
                        .map(|p| p as Arc<dyn ExecutionPlan>)
                        .collect(),
                    vec![sort(0, asc, nulls_first)],
                    declared.clone(),
                    MergeConfig {
                        output_batch_rows: 2,
                        limit,
                        ..Default::default()
                    },
                    pool.clone(),
                );
                let stream = exec.execute(0).await.unwrap();
                let schema = stream.schema();
                let result = arneb_common::stream::collect_stream(stream).await.unwrap();
                let actual = arrow::compute::concat_batches(&schema, result.iter()).unwrap();
                let expected = expected.slice(0, limit.unwrap_or(expected.num_rows()));
                assert_eq!(
                    actual.schema().field(0).data_type(),
                    expected.schema().field(0).data_type()
                );
                assert_eq!(
                    ids(&actual),
                    ids(&expected),
                    "type={}, asc={asc}, nulls_first={nulls_first}, limit={limit:?}",
                    original.column(0).data_type()
                );
                assert_eq!(actual.column(0).to_data(), expected.column(0).to_data());
                assert_eq!(pool.reserved(), 0);
            }
        }
    }

    #[tokio::test]
    async fn runtime_dispatch_all_supported_types_match_arrow() {
        for (logical, array) in runtime_key_cases() {
            assert_runtime_dispatch_matches_arrow(logical, array).await;
        }
    }

    #[tokio::test]
    async fn hierarchical_merge_preserves_equal_key_lane_order_and_limit() {
        let ways = 2 * MAX_MERGE_WAYS + 1;
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            for limit in [None, Some(MAX_MERGE_WAYS), Some(MAX_MERGE_WAYS + 1)] {
                let inputs: Vec<Arc<dyn ExecutionPlan>> = (0..ways)
                    .map(|lane| {
                        let keys = if nulls_first {
                            [None, Some(7)]
                        } else {
                            [Some(7), None]
                        };
                        Arc::new(TestInput::new(vec![batch(
                            &keys,
                            &[lane as i32, (lane + ways) as i32],
                        )])) as Arc<dyn ExecutionPlan>
                    })
                    .collect();
                let pool = Arc::new(UnboundedMemoryPool::new());
                let exec = MergeExec::new(
                    inputs,
                    vec![sort(0, asc, nulls_first)],
                    columns(),
                    MergeConfig {
                        output_batch_rows: 7,
                        limit,
                        ..Default::default()
                    },
                    pool.clone(),
                );
                let batches = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap();
                assert_eq!(
                    batches.iter().flat_map(ids).collect::<Vec<_>>(),
                    (0..limit.unwrap_or(2 * ways) as i32).collect::<Vec<_>>()
                );
                assert_eq!(pool.reserved(), 0);
            }
        }
    }

    #[tokio::test]
    async fn cached_numeric_dictionary_keys_match_decoded_values() {
        use arrow::array::PrimitiveDictionaryBuilder;
        use arrow::datatypes::Int8Type;
        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let make = |values: &[Option<i32>], ids: &[i32]| {
                let mut builder = PrimitiveDictionaryBuilder::<Int8Type, Int32Type>::new();
                for value in values {
                    builder.append_option(*value);
                }
                let batch = RecordBatch::try_from_iter(vec![
                    ("key", Arc::new(builder.finish()) as ArrayRef),
                    ("id", Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef),
                ])
                .unwrap();
                let indices = lexsort_to_indices(
                    &[
                        SortColumn {
                            values: crate::operator::materialize_dictionary_array(batch.column(0))
                                .unwrap(),
                            options: Some(SortOptions {
                                descending: !asc,
                                nulls_first,
                            }),
                        },
                        SortColumn {
                            values: batch.column(1).clone(),
                            options: None,
                        },
                    ],
                    None,
                )
                .unwrap();
                Arc::new(TestInput::new(vec![
                    take_record_batch(&batch, &indices).unwrap()
                ])) as Arc<dyn ExecutionPlan>
            };
            let a = [Some(i32::MAX), None, Some(i32::MIN)];
            let b = [Some(0), Some(i32::MAX), None];
            let reference = batch(&[a[0], a[1], a[2], b[0], b[1], b[2]], &[0, 1, 2, 3, 4, 5]);
            let order = lexsort_to_indices(
                &[
                    SortColumn {
                        values: reference.column(0).clone(),
                        options: Some(SortOptions {
                            descending: !asc,
                            nulls_first,
                        }),
                    },
                    SortColumn {
                        values: reference.column(1).clone(),
                        options: None,
                    },
                ],
                None,
            )
            .unwrap();
            let expected = take_record_batch(&reference, &order).unwrap();
            let exec = MergeExec::new(
                vec![make(&a, &[0, 1, 2]), make(&b, &[3, 4, 5])],
                vec![sort(0, asc, nulls_first)],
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
                ids(&expected)
            );
            let actual: Vec<_> = batches
                .iter()
                .flat_map(|b| {
                    crate::operator::materialize_dictionary_array(b.column(0))
                        .unwrap()
                        .as_primitive::<Int32Type>()
                        .iter()
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(
                actual,
                expected
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn deterministic_ragged_merges_match_arrow_with_and_without_cache() {
        // Fixed seed, no dependency on machine RNG or a new test dependency.
        let mut rng = 0x6a09e667f3bcc909u64;
        let mut random = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            (rng >> 32) as usize
        };
        for ways in [1, 3, 8, 33, 65] {
            for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
                for multi_key in [false, true] {
                    let sort_columns = |b: &RecordBatch| {
                        vec![
                            SortColumn {
                                values: b.column(0).clone(),
                                options: Some(SortOptions {
                                    descending: !asc,
                                    nulls_first,
                                }),
                            },
                            SortColumn {
                                values: b.column(1).clone(),
                                options: Some(SortOptions {
                                    descending: multi_key,
                                    nulls_first: false,
                                }),
                            },
                        ]
                    };
                    let mut plans = Vec::new();
                    let mut all = Vec::new();
                    let mut next_id = 0;
                    for _ in 0..ways {
                        let n = random() % 9;
                        let keys: Vec<_> = (0..n)
                            .map(|_| {
                                let k = random() % 8;
                                (k != 0).then_some(k as i32 - 4)
                            })
                            .collect();
                        let ids: Vec<_> = (next_id..next_id + n as i32).collect();
                        next_id += n as i32;
                        let raw = batch(&keys, &ids);
                        let order = lexsort_to_indices(&sort_columns(&raw), None).unwrap();
                        let ordered = take_record_batch(&raw, &order).unwrap();
                        let mut chunks = vec![ordered.slice(0, 0)];
                        let mut at = 0;
                        while at < n {
                            let len = (random() % 3 + 1).min(n - at);
                            chunks.push(ordered.slice(at, len));
                            at += len;
                        }
                        all.push(raw);
                        plans.push(Arc::new(TestInput::new(chunks)) as Arc<dyn ExecutionPlan>);
                    }
                    let schema = column_info_to_arrow_schema(&columns());
                    let combined = arrow::compute::concat_batches(&schema, all.iter()).unwrap();
                    let order = lexsort_to_indices(&sort_columns(&combined), None).unwrap();
                    let reference = take_record_batch(&combined, &order).unwrap();
                    let limit = if random() % 2 == 0 {
                        None
                    } else {
                        Some(random() % (reference.num_rows() + 1))
                    };
                    let mut order_by = vec![sort(0, asc, nulls_first)];
                    if multi_key {
                        order_by.push(sort(1, false, false));
                    }
                    let pool = Arc::new(UnboundedMemoryPool::new());
                    let exec = MergeExec::new(
                        plans,
                        order_by,
                        columns(),
                        MergeConfig {
                            output_batch_rows: random() % 5 + 1,
                            limit,
                            ..Default::default()
                        },
                        pool.clone(),
                    );
                    let results =
                        arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
                            .await
                            .unwrap();
                    let actual = arrow::compute::concat_batches(&schema, results.iter()).unwrap();
                    assert_eq!(
                        actual,
                        reference.slice(0, limit.unwrap_or(reference.num_rows()))
                    );
                    assert_eq!(pool.reserved(), 0);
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
    async fn cached_source_pending_is_not_max_at_start_or_refill() {
        for gate_at in [0, 1] {
            let ready = Arc::new(AtomicBool::new(false));
            let mut a = TestInput::new(vec![values(&[1]), values(&[2])]);
            a.gate = Some((gate_at, ready.clone()));
            let b = Arc::new(TestInput::new(vec![values(&[10])]));
            let exec = MergeExec::new(
                vec![Arc::new(a), b],
                vec![sort(0, true, false)],
                columns(),
                MergeConfig {
                    output_batch_rows: 1,
                    ..Default::default()
                },
                Arc::new(UnboundedMemoryPool::new()),
            );
            let mut stream = exec.execute(0).await.unwrap();
            if gate_at == 1 {
                assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
            }
            let mut cx = Context::from_waker(futures::task::noop_waker_ref());
            assert!(stream.as_mut().poll_next(&mut cx).is_pending());
            ready.store(true, AtomicOrdering::Relaxed);
            if gate_at == 0 {
                assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
            }
            assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [2]);
            assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [10]);
            assert!(stream.next().await.is_none());
        }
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

    #[derive(Clone, Debug)]
    struct RejectingComparator;

    impl MergeComparator for RejectingComparator {
        type Keys = ();
        fn prepare(&mut self, _: &RecordBatch) -> Result<Self::Keys, ExecutionError> {
            Err(ExecutionError::InvalidOperation(
                "key preparation failed".into(),
            ))
        }
        fn compare(&self, _: &(), _: usize, _: &(), _: usize) -> Ordering {
            panic!("failed comparator must never be called")
        }
    }

    #[tokio::test]
    async fn merge_comparator_prepare_failure_releases_input_and_output() {
        let a = Arc::new(TestInput::new(vec![values(&[1])]));
        let b = Arc::new(TestInput::new(vec![values(&[2])]));
        let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
        let exec = LoserTreeMergeExec::new(
            [
                Some(a.clone() as Arc<dyn ExecutionPlan>),
                Some(b.clone() as Arc<dyn ExecutionPlan>),
            ],
            RejectingComparator,
            columns(),
            MergeConfig::default(),
            pool.clone(),
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert!(
            matches!(stream.next().await, Some(Err(ArnebError::Execution(ExecutionError::InvalidOperation(msg)))) if msg == "key preparation failed")
        );
        assert_eq!(stream.state(), MergeState::Failed);
        assert!(stream.next().await.is_none());
        assert_eq!(pool.reserved(), 0);
        for source in [&a, &b] {
            assert_eq!(
                source.counters.opens.load(AtomicOrdering::Relaxed),
                source.counters.drops.load(AtomicOrdering::Relaxed)
            );
        }
    }

    #[tokio::test]
    async fn merge_source_growth_failure_flushes_without_losing_winner() {
        // Charge one source slot, one retired slot and two input batches,
        // but leave no room to grow the source index. The second head is
        // ready but not yet consumed when the first prefix must flush.
        let first = values(&[1]);
        let second = values(&[2]);
        let output_batch_rows = 4;
        let budget = output_batch_rows * std::mem::size_of::<(usize, usize)>()
            + std::mem::size_of::<usize>()
            + std::mem::size_of::<RetainedBatch>()
            + record_batch_bytes(&first)
            + record_batch_bytes(&second);
        let pool = Arc::new(GreedyMemoryPool::new(budget));
        let input = Arc::new(TestInput::new(vec![first, second]));
        let exec = MergeExec::new(
            vec![input.clone()],
            vec![sort(0, true, false)],
            columns(),
            MergeConfig {
                output_batch_rows,
                max_buffer_bytes: usize::MAX,
                ..Default::default()
            },
            pool.clone(),
        );
        let mut stream = exec.execute(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1]);
        assert_eq!(input.counters.polls.load(AtomicOrdering::Relaxed), 2);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [2]);
        assert!(stream.next().await.is_none());
        assert_eq!(pool.reserved(), 0);
        assert_eq!(input.counters.drops.load(AtomicOrdering::Relaxed), 1);
    }

    #[tokio::test]
    async fn merge_flushes_exhausted_head_under_exact_memory_budget() {
        for output_batch_rows in [1, 4] {
            let batch = values(&[1]);
            let bytes = record_batch_bytes(&batch);
            let budget = bytes
                + output_batch_rows * std::mem::size_of::<(usize, usize)>()
                + std::mem::size_of::<usize>();
            let pool = Arc::new(GreedyMemoryPool::new(budget));
            let input = Arc::new(TestInput::new(vec![batch.clone(), values(&[2])]));
            let exec = MergeExec::new(
                vec![input],
                vec![sort(0, true, false)],
                columns(),
                MergeConfig {
                    output_batch_rows,
                    ..Default::default()
                },
                pool.clone(),
            );
            let mut stream = exec.execute(0).await.unwrap();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(ids(&first), [1]);
            assert!(Arc::ptr_eq(first.column(1), batch.column(1)));
            assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [2]);
            assert!(stream.next().await.is_none());
            assert_eq!(pool.reserved(), 0);
        }
    }

    #[test]
    fn merge_primitive_gather_preserves_type_metadata() {
        use arrow::array::{Decimal128Array, Float64Array, TimestampMicrosecondArray};
        let a = RecordBatch::try_from_iter(vec![
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![123, 456])
                        .with_precision_and_scale(12, 3)
                        .unwrap(),
                ) as ArrayRef,
            ),
            (
                "ts",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![10, 20]).with_timezone("Asia/Shanghai"),
                ) as ArrayRef,
            ),
            (
                "float",
                Arc::new(Float64Array::from(vec![1.5, 2.5])) as ArrayRef,
            ),
        ])
        .unwrap();
        let b = a.slice(1, 1);
        let indices = [(0, 0), (1, 0), (0, 1)];
        let expected = interleave_record_batch(&[&a, &b], &indices).unwrap();
        let actual = materialize_merge_batch(&[&a, &b], &indices).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(actual.schema(), a.schema());
        let mut scratch = BatchMemoryScratch::default();
        assert_eq!(scratch.measure(&a), record_batch_bytes(&a));
        assert_eq!(scratch.measure(&b), record_batch_bytes(&b));
    }

    #[test]
    fn partial_slice_policy_checks_backing_bytes_and_variable_width() {
        use arrow::array::{Int64Array, StringArray};
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let retain = |batch: RecordBatch| RetainedBatch {
            bytes: record_batch_bytes(&batch),
            batch,
            _reservation: MemoryConsumer::new("test").register(pool.clone()),
        };
        let backing = RecordBatch::try_from_iter(vec![(
            "i",
            Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef,
        )])
        .unwrap();
        let small_view = retain(backing.slice(0, 8));
        assert!(!can_slice_output(&small_view, 4));
        assert!(can_slice_output(&small_view, 8));
        let wide = "x".repeat(4096);
        let strings = retain(
            RecordBatch::try_from_iter(vec![(
                "s",
                Arc::new(StringArray::from(vec![
                    "a",
                    "b",
                    wide.as_str(),
                    wide.as_str(),
                ])) as ArrayRef,
            )])
            .unwrap(),
        );
        assert!(!can_slice_output(&strings, 2));
        assert!(can_slice_output(&strings, 4));
    }

    #[tokio::test]
    async fn merge_slices_contiguous_batches_without_copying_values() {
        let original = values(&(0..8).collect::<Vec<_>>());
        let original_ptr = original
            .column(1)
            .as_primitive::<Int32Type>()
            .values()
            .inner()
            .data_ptr();
        for output_batch_rows in [4, 8] {
            let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let input = Arc::new(TestInput::new(vec![original.clone()]));
            let exec = merge_with_pool(
                [Some(input)],
                MergeConfig {
                    output_batch_rows,
                    ..Default::default()
                },
                pool.clone(),
            );
            let mut stream = exec.execute_stream(0).await.unwrap();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(
                ids(&first),
                (0..output_batch_rows as i32).collect::<Vec<_>>()
            );
            assert_eq!(
                first
                    .column(1)
                    .as_primitive::<Int32Type>()
                    .values()
                    .inner()
                    .data_ptr(),
                original_ptr
            );
            if output_batch_rows == 4 {
                let second = stream.next().await.unwrap().unwrap();
                assert_eq!(ids(&second), [4, 5, 6, 7]);
                assert_eq!(
                    second
                        .column(1)
                        .as_primitive::<Int32Type>()
                        .values()
                        .inner()
                        .data_ptr(),
                    original_ptr
                );
            } else {
                assert!(Arc::ptr_eq(first.column(1), original.column(1)));
            }
            assert!(stream.next().await.is_none());
            assert_eq!(pool.reserved(), 0);
            assert_eq!(
                ids(&first),
                (0..output_batch_rows as i32).collect::<Vec<_>>()
            );
        }

        // Do not pin all eight rows to return a one-row LIMIT.
        let input = Arc::new(TestInput::new(vec![original.clone()]));
        let exec = merge(
            [Some(input)],
            MergeConfig {
                limit: Some(1),
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        let prefix = stream.next().await.unwrap().unwrap();
        assert_eq!(ids(&prefix), [0]);
        assert_ne!(
            prefix
                .column(1)
                .as_primitive::<Int32Type>()
                .values()
                .inner()
                .data_ptr(),
            original_ptr
        );
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn whole_complex_payloads_transfer_and_partial_outputs_match_arrow() {
        use arrow::array::{BinaryArray, ListArray, StringArray, StringDictionaryBuilder};
        use arrow::datatypes::Int8Type;
        let mut dictionary = StringDictionaryBuilder::<Int8Type>::new();
        for value in [Some("large"), None, Some("a"), Some("large")] {
            match value {
                Some(value) => {
                    dictionary.append(value).unwrap();
                }
                None => dictionary.append_null(),
            }
        }
        let large = "x".repeat(1024);
        let payloads: Vec<(DataType, ArrayRef)> = vec![
            (
                DataType::Utf8,
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some(large.as_str()),
                    Some("b"),
                ])),
            ),
            (
                DataType::Binary,
                Arc::new(BinaryArray::from(vec![
                    Some(b"a".as_slice()),
                    None,
                    Some(large.as_bytes()),
                    Some(b"b".as_slice()),
                ])),
            ),
            (
                DataType::List(Box::new(DataType::Int32)),
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(1)]),
                    None,
                    Some(vec![Some(2), None]),
                    Some(vec![]),
                ])),
            ),
            (DataType::Utf8, Arc::new(dictionary.finish())),
        ];
        for (logical, payload) in payloads {
            let mut declared = columns();
            declared.push(ColumnInfo {
                name: "payload".into(),
                data_type: logical,
                nullable: true,
            });
            let original = RecordBatch::try_from_iter(vec![
                (
                    "key",
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                ),
                (
                    "id",
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                ),
                ("payload", payload),
            ])
            .unwrap();
            for output_batch_rows in [2, 4] {
                let mut source = TestInput::new(vec![original.clone()]);
                source.columns = declared.clone();
                let pool = Arc::new(UnboundedMemoryPool::new());
                let exec = MergeExec::new(
                    vec![Arc::new(source)],
                    vec![sort(0, true, false)],
                    declared.clone(),
                    MergeConfig {
                        output_batch_rows,
                        ..Default::default()
                    },
                    pool.clone(),
                );
                let results = arneb_common::stream::collect_stream(exec.execute(0).await.unwrap())
                    .await
                    .unwrap();
                assert_eq!(results.len(), 4 / output_batch_rows);
                for (i, result) in results.iter().enumerate() {
                    let indices: Vec<_> = (i * output_batch_rows..(i + 1) * output_batch_rows)
                        .map(|row| (0, row))
                        .collect();
                    let expected = interleave_record_batch(&[&original], &indices).unwrap();
                    let decode =
                        |a: &ArrayRef| crate::operator::materialize_dictionary_array(a).unwrap();
                    assert_eq!(
                        decode(result.column(2)).to_data(),
                        decode(expected.column(2)).to_data()
                    );
                    assert_eq!(result.column(2).data_type(), original.column(2).data_type());
                    if output_batch_rows == 4 {
                        assert!(Arc::ptr_eq(result.column(2), original.column(2)));
                    }
                }
                assert_eq!(pool.reserved(), 0);
            }
        }
    }

    #[tokio::test]
    async fn merge_zero_column_batches_preserves_row_count_and_limit() {
        let schema = Arc::new(Schema::empty());
        let make = |rows| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .unwrap()
        };
        for limit in [None, Some(3)] {
            let mut input = TestInput::new(vec![make(2), make(0), make(3)]);
            input.columns.clear();
            let pool = Arc::new(UnboundedMemoryPool::new());
            let exec = MergeExec::new(
                vec![Arc::new(input)],
                vec![],
                vec![],
                MergeConfig {
                    output_batch_rows: 2,
                    limit,
                    ..Default::default()
                },
                pool.clone(),
            );
            let stream = exec.execute(0).await.unwrap();
            assert!(stream.schema().fields().is_empty());
            let output = arneb_common::stream::collect_stream(stream).await.unwrap();
            assert!(output
                .iter()
                .all(|b| b.num_columns() == 0 && b.num_rows() <= 2));
            assert_eq!(
                output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                limit.unwrap_or(5)
            );
            assert_eq!(pool.reserved(), 0);
        }
    }

    #[tokio::test]
    async fn merge_materializes_mixed_sources_after_contiguous_prefix() {
        let a = Arc::new(TestInput::new(vec![values(&[1, 2, 3, 5])]));
        let b = Arc::new(TestInput::new(vec![values(&[4, 6])]));
        let exec = merge(
            [Some(a), Some(b)],
            MergeConfig {
                output_batch_rows: 5,
                ..Default::default()
            },
        );
        let mut stream = exec.execute_stream(0).await.unwrap();
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [1, 2, 3, 4, 5]);
        assert_eq!(ids(&stream.next().await.unwrap().unwrap()), [6]);
        assert!(stream.next().await.is_none());
    }

    #[test]
    fn merge_materialization_matches_arrow_for_slices_and_nullable_columns() {
        use arrow::array::{Int64Array, StringArray, UInt64Array};
        let a = RecordBatch::try_from_iter(vec![
            (
                "i",
                Arc::new(Int64Array::from(vec![1, 3, 5, 7])) as ArrayRef,
            ),
            (
                "u",
                Arc::new(UInt64Array::from(vec![10, 30, 50, 70])) as ArrayRef,
            ),
            (
                "n",
                Arc::new(Int32Array::from(vec![Some(1), None, Some(5), None])) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec!["a", "c", "e", "g"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let b = RecordBatch::try_from_iter(vec![
            (
                "i",
                Arc::new(Int64Array::from(vec![2, 4, 6, 8])) as ArrayRef,
            ),
            (
                "u",
                Arc::new(UInt64Array::from(vec![20, 40, 60, 80])) as ArrayRef,
            ),
            (
                "n",
                Arc::new(Int32Array::from(vec![None, Some(4), None, Some(8)])) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec!["b", "d", "f", "h"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let a = a.slice(1, 3);
        let b = b.slice(0, 3);
        let batches = [&a, &b];
        let indices = [
            (1, 0),
            (0, 0),
            (1, 1),
            (0, 1),
            (1, 2),
            (0, 2),
            (1, 0),
            (0, 0),
            (1, 1),
        ];
        assert_eq!(
            materialize_merge_batch(&batches, &indices).unwrap(),
            interleave_record_batch(&batches, &indices).unwrap(),
        );
    }

    #[test]
    fn materialization_and_scratch_cover_all_primitive_and_complex_payloads() {
        use arrow::array::{new_null_array, BinaryArray, ListArray, StringArray};
        use arrow::datatypes::{DataType as Physical, IntervalUnit, TimeUnit as Unit};
        let mut arrays: Vec<ArrayRef> = runtime_key_cases().into_iter().map(|(_, a)| a).collect();
        // Physical primitive types supported by Arrow's gather, even when
        // not used as a runtime comparator. Exercise metadata independently.
        for data_type in [
            Physical::Float16,
            Physical::Decimal32(8, 2),
            Physical::Decimal256(60, 10),
            Physical::Time32(Unit::Second),
            Physical::Time32(Unit::Millisecond),
            Physical::Time64(Unit::Microsecond),
            Physical::Time64(Unit::Nanosecond),
            Physical::Duration(Unit::Second),
            Physical::Duration(Unit::Millisecond),
            Physical::Duration(Unit::Microsecond),
            Physical::Duration(Unit::Nanosecond),
            Physical::Interval(IntervalUnit::YearMonth),
            Physical::Interval(IntervalUnit::DayTime),
            Physical::Interval(IntervalUnit::MonthDayNano),
        ] {
            macro_rules! make {
                ($t:ty) => {{
                    Arc::new(
                        PrimitiveArray::<$t>::new(
                            vec![<$t as ArrowPrimitiveType>::Native::default(); 6].into(),
                            None,
                        )
                        .with_data_type(data_type.clone()),
                    ) as ArrayRef
                }};
            }
            let array =
                arrow::array::downcast_primitive! { &data_type => (make), _ => unreachable!() };
            arrays.push(array);
            arrays.push(new_null_array(&data_type, 6));
        }
        arrays.push(Arc::new(StringArray::from(vec![
            Some("a"),
            None,
            Some(""),
            Some("long"),
            None,
            Some("z"),
        ])));
        arrays.push(Arc::new(BinaryArray::from(vec![
            Some(b"a".as_slice()),
            None,
            Some(b"".as_slice()),
            Some(b"long".as_slice()),
            None,
            Some(b"z".as_slice()),
        ])));
        arrays.push(Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), None]),
                None,
                Some(vec![]),
                Some(vec![Some(3)]),
                None,
                Some(vec![Some(4)]),
            ],
        )));
        let mut scratch = BatchMemoryScratch::default();
        for array in arrays {
            let valid: Vec<u32> = (0..array.len())
                .filter(|&i| !array.is_null(i))
                .map(|i| i as u32)
                .collect();
            let mut variants = vec![array.clone()];
            if !valid.is_empty() && valid.len() != array.len() {
                variants
                    .push(arrow::compute::take(&array, &UInt32Array::from(valid), None).unwrap());
            }
            for array in variants {
                let batch = RecordBatch::try_from_iter(vec![("payload", array)]).unwrap();
                let n = batch.num_rows();
                assert!(n > 0);
                let offset = usize::from(n > 1);
                let second = batch.slice(offset, n - offset);
                assert_eq!(scratch.measure(&batch), record_batch_bytes(&batch));
                assert_eq!(scratch.measure(&second), record_batch_bytes(&second));
                let refs = [&batch, &second];
                let indices: Vec<_> = (0..11)
                    .map(|i| {
                        if i % 2 == 0 {
                            (0, i % n)
                        } else {
                            (1, i % second.num_rows())
                        }
                    })
                    .collect();
                assert_eq!(
                    materialize_merge_batch(&refs, &indices).unwrap(),
                    interleave_record_batch(&refs, &indices).unwrap(),
                    "type {}",
                    batch.column(0).data_type()
                );
            }
        }
    }

    #[test]
    fn batch_memory_scratch_matches_common_sizer() {
        use arrow::array::{Int64Array, StringArray};

        let mut scratch = BatchMemoryScratch::default();
        let shared: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
        // Slices share both the values and validity allocations.
        let shared_batch =
            RecordBatch::try_from_iter(vec![("a", shared.slice(0, 2)), ("b", shared.slice(2, 2))])
                .unwrap();
        let distinct_batch = RecordBatch::try_from_iter(vec![
            ("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            ("b", Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef),
        ])
        .unwrap();
        let wide_batch = RecordBatch::try_from_iter((0..(INLINE_BUFFER_CAPACITY + 1)).map(|i| {
            (
                format!("c{i}"),
                Arc::new(Int64Array::from(vec![i as i64])) as ArrayRef,
            )
        }))
        .unwrap();
        let mixed = RecordBatch::try_from_iter(vec![
            ("a", shared.slice(0, 2)),
            ("b", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
        ])
        .unwrap();

        // Repeat the shared batch after fallback and a different batch:
        // the scratch must not deduplicate allocations across batches.
        for batch in [
            &shared_batch,
            &distinct_batch,
            &wide_batch,
            &mixed,
            &shared_batch,
        ] {
            assert_eq!(scratch.measure(batch), record_batch_bytes(batch));
        }
    }

    #[tokio::test]
    async fn merge_reuses_retired_storage_without_retaining_output_batches() {
        for rows in [4, INLINE_OUTPUT_SOURCES + 8] {
            let pool = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let a = Arc::new(TestInput::new(
                (0..rows * 3)
                    .step_by(2)
                    .map(|n| values(&[n as i32]))
                    .collect(),
            ));
            let b = Arc::new(TestInput::new(
                (1..rows * 3)
                    .step_by(2)
                    .map(|n| values(&[n as i32]))
                    .collect(),
            ));
            let exec = merge_with_pool(
                [Some(a), Some(b)],
                MergeConfig {
                    output_batch_rows: rows,
                    ..Default::default()
                },
                pool.clone(),
            );
            let mut stream = exec.execute_stream(0).await.unwrap();
            let first = stream.next().await.unwrap().unwrap();
            let first_ids: Vec<_> = (0..rows as i32).collect();
            assert_eq!(ids(&first), first_ids);
            assert!(stream.buffer.retired.is_empty());
            let capacity = stream.buffer.retired.capacity();
            assert!(capacity >= rows - 1);
            let second = stream.next().await.unwrap().unwrap();
            let second_ids: Vec<_> = (rows as i32..(2 * rows) as i32).collect();
            assert_eq!(ids(&second), second_ids);
            assert_eq!(stream.buffer.retired.capacity(), capacity);
            assert!(stream.buffer.retired.is_empty());
            let third = stream.next().await.unwrap().unwrap();
            assert_eq!(
                ids(&third),
                ((2 * rows) as i32..(3 * rows) as i32).collect::<Vec<_>>()
            );
            assert!(stream.next().await.is_none());
            assert_eq!(stream.buffer.retired.capacity(), 0);
            assert_eq!(pool.reserved(), 0);
            // Downstream may keep an emitted batch across later flushes.
            assert_eq!(ids(&first), first_ids);
            assert_eq!(ids(&second), second_ids);
        }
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
