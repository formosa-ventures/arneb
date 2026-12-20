//! Set operation physical operators: UNION ALL, DISTINCT, INTERSECT, EXCEPT.

use std::borrow::Cow;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use ahash::RandomState;
use arneb_common::error::ExecutionError;
#[cfg(test)]
use arneb_common::stream::{collect_stream, stream_from_batches};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::compute::CastOptions;
use arrow::datatypes::Schema;
use arrow::row::{RowConverter, Rows, SortField};
use async_trait::async_trait;
use futures::StreamExt;

use crate::coop::TimeSlice;
use crate::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use crate::operator::ExecutionPlan;

fn build_schema(cols: &[ColumnInfo]) -> Arc<Schema> {
    let fields: Vec<arrow::datatypes::Field> = cols
        .iter()
        .map(|c| arrow::datatypes::Field::new(&c.name, c.data_type.clone().into(), c.nullable))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Fixed seeds for `RowSet` hashing so table growth rehashes consistently.
const ROW_SET_SEEDS: (u64, u64, u64, u64) = (0xA571_E6F1, 0xC0FF_EE15, 0xDECA_FBAD, 0x1234_5678);

/// Compact bitset indexed by dense row IDs (`0..len`).
struct BitSet {
    words: Vec<u64>,
}

impl BitSet {
    /// Heap bytes a `BitSet::new(bits)` allocates.
    fn bytes_for(bits: usize) -> usize {
        bits.div_ceil(64) * std::mem::size_of::<u64>()
    }

    fn new(bits: usize) -> Self {
        Self {
            words: vec![0u64; bits.div_ceil(64)],
        }
    }

    /// Marks `index` as set and returns `true` iff it was previously unset.
    #[inline]
    fn test_and_set(&mut self, index: usize) -> bool {
        let word = &mut self.words[index >> 6];
        let mask = 1u64 << (index & 63);
        if *word & mask == 0 {
            *word |= mask;
            true
        } else {
            false
        }
    }
}

/// Set of distinct rows under SQL `IS NOT DISTINCT FROM` equality
/// (column-by-column equality with `NULL = NULL` and `NULL != non-NULL`).
///
/// Everything the set keeps is reserved against the query's memory pool
/// (#564): the row bytes, `offsets`, `hashes` and the hash table are
/// counted by allocated capacity, not length, and each growth is reserved
/// before it is made. While a `Vec` or the table reallocates, the old and
/// the new allocation are both live, so the reservation briefly holds both.
/// A refused growth fails with the pool's `ResourceExhausted` error
/// (SQLSTATE `53200`); the set does not spill. The reservation is released
/// when the set is dropped, i.e. when the operator's stream ends or is
/// dropped.
struct RowSet {
    storage: RowSetStorage,
    reservation: MemoryReservation,
}

/// Smallest allocation, in bytes, a reserved `Vec` growth asks for, so a
/// small set does not call the pool once per doubling from one element.
const MIN_RESERVED_GROWTH_BYTES: usize = 1024;

/// Grows `v` to hold `additional` more elements, reserving the new
/// allocation in `reservation` before making it.
///
/// Doubles like `Vec` does, but explicitly, so the reserved bytes equal the
/// capacity. During the reallocation the old and the new buffer coexist, so
/// both are reserved until the old one is gone.
fn grow_vec_reserved<T>(
    v: &mut Vec<T>,
    additional: usize,
    reservation: &mut MemoryReservation,
) -> Result<(), ExecutionError> {
    if v.capacity() - v.len() >= additional {
        return Ok(());
    }
    let elem = std::mem::size_of::<T>().max(1);
    let old_cap = v.capacity();
    let new_cap = (v.len() + additional)
        .max(old_cap.saturating_mul(2))
        .max(MIN_RESERVED_GROWTH_BYTES / elem);
    reservation.try_grow(new_cap * elem)?;
    v.reserve_exact(new_cap - v.len());
    reservation.shrink(old_cap * elem);
    // `reserve_exact` may round up; the memory already exists, so count it.
    if v.capacity() > new_cap {
        reservation.grow((v.capacity() - new_cap) * elem);
    }
    Ok(())
}

/// Makes room for one more entry in `table`, reserving its growth first.
///
/// `HashTable::entry` reserves one slot before it looks the key up, so the
/// table only ever grows here. The new size is estimated as twice the old
/// one, reserved alongside the old table while it rehashes, then corrected
/// to the real allocation.
fn grow_table_reserved(
    table: &mut hashbrown::HashTable<u32>,
    hashes: &[u64],
    reservation: &mut MemoryReservation,
) -> Result<(), ExecutionError> {
    if table.len() < table.capacity() {
        return Ok(());
    }
    let old = table.allocation_size();
    let estimate = old.saturating_mul(2).max(MIN_RESERVED_GROWTH_BYTES);
    reservation.try_grow(estimate)?;
    table.reserve(1, |&id| hashes[id as usize]);
    let new = table.allocation_size();
    reservation.shrink(old);
    if new > estimate {
        reservation.grow(new - estimate);
    } else {
        reservation.shrink(estimate - new);
    }
    Ok(())
}

// Each operator builds one set. Keeping Flat inline avoids an extra allocation.
#[allow(clippy::large_enum_variant)]
enum RowSetStorage {
    /// Zero-column schema: all rows are equal, so at most one distinct row exists.
    ZeroCol { present: bool },
    /// General Arrow-native encoding via [`RowConverter`] with a reused batch
    /// scratch buffer and flat byte storage for unique rows.
    Flat {
        converter: RowConverter,
        scratch: Rows,
        buffer: Vec<u8>,
        /// Byte offsets into `buffer`: row `id` occupies `offsets[id]..offsets[id + 1]`.
        offsets: Vec<usize>,
        /// Cached 64-bit hashes parallel to row IDs for O(1) table growth.
        hashes: Vec<u64>,
        table: hashbrown::HashTable<u32>,
        state: RandomState,
        /// Bytes of `converter` and `scratch` last counted in the reservation.
        /// `scratch` is reused across batches and keeps the capacity of the
        /// largest one, so it is part of the set's footprint.
        encoder_bytes: usize,
    },
}

/// Re-counts the encoder (`converter` + `scratch`) after `scratch` was
/// filled. The encoding is already done by then: its size is only known
/// afterwards, and it is bounded by one input batch.
fn sync_encoder_bytes(
    converter: &RowConverter,
    scratch: &Rows,
    encoder_bytes: &mut usize,
    reservation: &mut MemoryReservation,
) -> Result<(), ExecutionError> {
    let now = converter.size() + scratch.size();
    if now > *encoder_bytes {
        reservation.try_grow(now - *encoder_bytes)?;
    } else {
        reservation.shrink(*encoder_bytes - now);
    }
    *encoder_bytes = now;
    Ok(())
}

impl RowSet {
    /// Creates an empty set whose memory is reserved in `reservation`.
    fn new(schema: &Schema, reservation: MemoryReservation) -> Result<Self, ExecutionError> {
        if schema.fields().is_empty() {
            return Ok(Self {
                storage: RowSetStorage::ZeroCol { present: false },
                reservation,
            });
        }
        let state = RandomState::with_seeds(
            ROW_SET_SEEDS.0,
            ROW_SET_SEEDS.1,
            ROW_SET_SEEDS.2,
            ROW_SET_SEEDS.3,
        );
        let fields: Vec<SortField> = schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields)?;
        let scratch = converter.empty_rows(0, 0);
        let mut reservation = reservation;
        let mut encoder_bytes = 0;
        sync_encoder_bytes(&converter, &scratch, &mut encoder_bytes, &mut reservation)?;
        let mut offsets = Vec::new();
        grow_vec_reserved(&mut offsets, 1, &mut reservation)?;
        offsets.push(0);
        Ok(Self {
            storage: RowSetStorage::Flat {
                converter,
                scratch,
                buffer: Vec::new(),
                offsets,
                hashes: Vec::new(),
                table: hashbrown::HashTable::new(),
                state,
                encoder_bytes,
            },
            reservation,
        })
    }

    /// Reserves `bytes` the caller is about to allocate for state that lives
    /// as long as the set (INTERSECT's emitted bitset).
    fn try_reserve_extra(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        self.reservation.try_grow(bytes)
    }

    #[cfg(test)]
    fn reserved_bytes(&self) -> usize {
        self.reservation.size()
    }

    fn len(&self) -> usize {
        match &self.storage {
            RowSetStorage::ZeroCol { present } => usize::from(*present),
            RowSetStorage::Flat { hashes, .. } => hashes.len(),
        }
    }

    /// Inserts all rows from `cols` into the set without recording indices.
    fn insert_batch(&mut self, cols: &[ArrayRef], num_rows: usize) -> Result<(), ExecutionError> {
        self.insert_batch_with(cols, num_rows, |_| {})
    }

    /// Inserts all rows from `cols` and pushes the row index of each newly
    /// inserted row into `out_indices`.
    fn insert_batch_collecting_new(
        &mut self,
        cols: &[ArrayRef],
        num_rows: usize,
        out_indices: &mut Vec<u32>,
    ) -> Result<(), ExecutionError> {
        out_indices.clear();
        self.insert_batch_with(cols, num_rows, |row| out_indices.push(row))
    }

    fn insert_batch_with<F>(
        &mut self,
        cols: &[ArrayRef],
        num_rows: usize,
        mut on_new: F,
    ) -> Result<(), ExecutionError>
    where
        F: FnMut(u32),
    {
        if num_rows == 0 {
            return Ok(());
        }
        let reservation = &mut self.reservation;
        match &mut self.storage {
            RowSetStorage::ZeroCol { present } => {
                if !*present {
                    *present = true;
                    on_new(0);
                }
                Ok(())
            }
            RowSetStorage::Flat {
                converter,
                scratch,
                buffer,
                offsets,
                hashes,
                table,
                state,
                encoder_bytes,
            } => {
                scratch.clear();
                converter.append(scratch, cols).map_err(|e| {
                    ExecutionError::InvalidOperation(format!("RowConverter encode: {e}"))
                })?;
                sync_encoder_bytes(converter, scratch, encoder_bytes, reservation)?;
                for i in 0..num_rows {
                    let row = scratch.row(i);
                    let row_bytes: &[u8] = row.as_ref();
                    let hash = state.hash_one(row_bytes);
                    grow_table_reserved(table, hashes, reservation)?;
                    let offsets_ref = &*offsets;
                    let buffer_ref = &*buffer;
                    let hashes_ref = &*hashes;
                    if let hashbrown::hash_table::Entry::Vacant(v) = table.entry(
                        hash,
                        |&id| {
                            let idx = id as usize;
                            &buffer_ref[offsets_ref[idx]..offsets_ref[idx + 1]] == row_bytes
                        },
                        |&id| hashes_ref[id as usize],
                    ) {
                        let id = u32::try_from(hashes.len()).map_err(|_| {
                            ExecutionError::InvalidOperation(
                                "set operation distinct row count exceeded u32::MAX".to_string(),
                            )
                        })?;
                        grow_vec_reserved(buffer, row_bytes.len(), reservation)?;
                        grow_vec_reserved(offsets, 1, reservation)?;
                        grow_vec_reserved(hashes, 1, reservation)?;
                        buffer.extend_from_slice(row_bytes);
                        offsets.push(buffer.len());
                        hashes.push(hash);
                        v.insert(id);
                        on_new(i as u32);
                    }
                }
                Ok(())
            }
        }
    }

    /// Probes `cols` against this set, pushing the row index of each row that
    /// matches an entry not yet marked in `emitted` (marking it as emitted and
    /// decrementing `remaining`).
    fn probe_batch_first_matches(
        &mut self,
        cols: &[ArrayRef],
        num_rows: usize,
        emitted: &mut BitSet,
        remaining: &mut usize,
        out_indices: &mut Vec<u32>,
    ) -> Result<(), ExecutionError> {
        out_indices.clear();
        if num_rows == 0 || *remaining == 0 {
            return Ok(());
        }
        let reservation = &mut self.reservation;
        match &mut self.storage {
            RowSetStorage::ZeroCol { present } => {
                if *present && emitted.test_and_set(0) {
                    *remaining -= 1;
                    out_indices.push(0);
                }
                Ok(())
            }
            RowSetStorage::Flat {
                converter,
                scratch,
                buffer,
                offsets,
                table,
                state,
                encoder_bytes,
                ..
            } => {
                scratch.clear();
                converter.append(scratch, cols).map_err(|e| {
                    ExecutionError::InvalidOperation(format!("RowConverter encode: {e}"))
                })?;
                sync_encoder_bytes(converter, scratch, encoder_bytes, reservation)?;
                for i in 0..num_rows {
                    let row = scratch.row(i);
                    let row_bytes: &[u8] = row.as_ref();
                    let hash = state.hash_one(row_bytes);
                    if let Some(&id) = table.find(hash, |&id| {
                        let idx = id as usize;
                        &buffer[offsets[idx]..offsets[idx + 1]] == row_bytes
                    }) {
                        if emitted.test_and_set(id as usize) {
                            out_indices.push(i as u32);
                            *remaining -= 1;
                            if *remaining == 0 {
                                break;
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

/// Ensures `batch`'s columns match `target_schema`'s data types (materializing
/// dictionary arrays or casting mismatched column types when necessary).
fn normalize_columns<'a>(
    batch: &'a RecordBatch,
    target_schema: &Schema,
) -> Result<Cow<'a, [ArrayRef]>, ExecutionError> {
    if batch.num_columns() != target_schema.fields().len() {
        return Err(ExecutionError::InvalidOperation(format!(
            "set operation column count mismatch: expected {}, got {}",
            target_schema.fields().len(),
            batch.num_columns()
        )));
    }
    let all_match = batch
        .columns()
        .iter()
        .zip(target_schema.fields())
        .all(|(col, field)| col.data_type() == field.data_type());
    if all_match {
        return Ok(Cow::Borrowed(batch.columns()));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let cols = batch
        .columns()
        .iter()
        .zip(target_schema.fields())
        .map(|(col, field)| {
            if col.data_type() == field.data_type() {
                Ok(col.clone())
            } else {
                arrow::compute::cast_with_options(col, field.data_type(), &options)
                    .map_err(ExecutionError::from)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Cow::Owned(cols))
}

fn take_selected_rows(
    cols: &[ArrayRef],
    num_rows: usize,
    indices: &[u32],
    output_schema: &Arc<Schema>,
) -> Result<RecordBatch, ExecutionError> {
    if cols.is_empty() {
        return RecordBatch::try_new_with_options(
            output_schema.clone(),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(indices.len())),
        )
        .map_err(ExecutionError::from);
    }
    if indices.len() == num_rows {
        return RecordBatch::try_new(output_schema.clone(), cols.to_vec())
            .map_err(ExecutionError::from);
    }
    let idx_array = UInt32Array::from_iter_values(indices.iter().copied());
    let columns: Vec<ArrayRef> = cols
        .iter()
        .map(|col| {
            arrow::compute::take(col.as_ref(), &idx_array, None)
                .map_err(|e| ExecutionError::InvalidOperation(format!("take: {e}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(output_schema.clone(), columns).map_err(ExecutionError::from)
}

/// `RecordBatchStream` wrapper for streaming set operation outputs.
struct SetOpStream {
    schema: Arc<Schema>,
    inner: Pin<Box<dyn futures::Stream<Item = Result<RecordBatch, ExecutionError>> + Send>>,
}

impl futures::Stream for SetOpStream {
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

impl RecordBatchStream for SetOpStream {
    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

// -- UNION ALL --

#[derive(Debug)]
pub(crate) struct UnionAllExec {
    children: Vec<Arc<dyn ExecutionPlan>>,
}

impl UnionAllExec {
    pub(crate) fn new(children: Vec<Arc<dyn ExecutionPlan>>) -> Self {
        Self { children }
    }
}

impl fmt::Display for UnionAllExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UnionAllExec")
    }
}

#[async_trait]
impl ExecutionPlan for UnionAllExec {
    fn can_reexecute(&self) -> bool {
        self.children.iter().all(|c| c.can_reexecute())
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        if self.children.is_empty() {
            vec![]
        } else {
            let mut schema = self.children[0].schema();
            for child in &self.children[1..] {
                for (column, branch_column) in schema.iter_mut().zip(child.schema()) {
                    column.nullable |= branch_column.nullable;
                }
            }
            schema
        }
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let schema = build_schema(&self.schema());
        let stream_schema = schema.clone();
        let children = self.children.clone();
        // Stream the children SEQUENTIALLY — drain child[0] fully, then
        // child[1], … — yielding each batch as it arrives. UNION ALL is
        // order-independent concatenation, so this preserves every row.
        //
        // Critically it never materializes: the previous implementation
        // `collect_stream`'d every child into one `all_batches` Vec before
        // emitting a single row. As the GATHER node above the partitioned
        // exchanges in a distributed join, that buffered the ENTIRE input
        // (q18 SF30: ~90M-row, ~10 GB) untracked by the MemoryPool → the
        // worker RSS blew the cgroup (Exit 137). A jemalloc heap profile
        // pinned this at 95.7% of the peak; see
        // project_2026-06-08_q18_oom_heapprofile_rootcause. No back-pressure
        // deadlock risk: the admission semaphore is gone (Phase A) and this
        // forwards batches holding no reservation/lock across an `.await`.
        let stream = async_stream::try_stream! {
            for child in children {
                let mut s = child.execute(0).await?;
                while let Some(batch_res) = futures::StreamExt::next(&mut s).await {
                    let batch = batch_res.map_err(|e| {
                        ExecutionError::upstream("union all input", e)
                    })?;
                    yield RecordBatch::try_new(stream_schema.clone(), batch.columns().to_vec())?;
                }
            }
        };
        let out: SendableRecordBatchStream = Box::pin(UnionAllStream {
            schema,
            inner: Box::pin(stream),
        });
        Ok(out)
    }

    fn display_name(&self) -> &str {
        "UnionAllExec"
    }
}

/// `RecordBatchStream` wrapper for [`UnionAllExec`]'s lazy, sequential
/// child-chaining stream. Mirrors `LimitOutputStream` — maps the inner
/// `ExecutionError` items to `ArnebError` at the stream boundary.
struct UnionAllStream {
    schema: Arc<Schema>,
    inner: Pin<Box<dyn futures::Stream<Item = Result<RecordBatch, ExecutionError>> + Send>>,
}

impl futures::Stream for UnionAllStream {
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

impl RecordBatchStream for UnionAllStream {
    fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }
}

// -- DISTINCT --

#[derive(Debug)]
pub(crate) struct DistinctExec {
    child: Arc<dyn ExecutionPlan>,
    /// Pool the set of distinct rows is reserved against (consumer
    /// `DistinctExec`).
    memory_pool: Arc<dyn MemoryPool>,
}

impl DistinctExec {
    pub(crate) fn new(child: Arc<dyn ExecutionPlan>, memory_pool: Arc<dyn MemoryPool>) -> Self {
        Self { child, memory_pool }
    }
}

impl fmt::Display for DistinctExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DistinctExec")
    }
}

#[async_trait]
impl ExecutionPlan for DistinctExec {
    fn can_reexecute(&self) -> bool {
        self.child.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.child.schema()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let mut input = self.child.execute(0).await?;
        let output_schema = build_schema(&self.child.schema());
        let stream_schema = output_schema.clone();
        let reservation = MemoryConsumer::new("DistinctExec").register(self.memory_pool.clone());
        let stream = async_stream::try_stream! {
            let mut seen = RowSet::new(&stream_schema, reservation)?;
            let mut indices = Vec::new();
            let mut slice = TimeSlice::new();
            while let Some(batch_res) = input.next().await {
                let batch = batch_res
                    .map_err(|e| ExecutionError::upstream("distinct input", e))?;
                let num_rows = batch.num_rows();
                if num_rows == 0 {
                    continue;
                }
                let cols = normalize_columns(&batch, &stream_schema)?;
                seen.insert_batch_collecting_new(&cols, num_rows, &mut indices)?;
                if !indices.is_empty() {
                    yield take_selected_rows(&cols, num_rows, &indices, &stream_schema)?;
                }
                slice.tick().await;
            }
        };
        let out: SendableRecordBatchStream = Box::pin(SetOpStream {
            schema: output_schema,
            inner: Box::pin(stream),
        });
        Ok(out)
    }

    fn display_name(&self) -> &str {
        "DistinctExec"
    }
}

// -- INTERSECT --

#[derive(Debug)]
pub(crate) struct IntersectExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    /// Pool the row set is reserved against (consumer `IntersectExec.right`).
    memory_pool: Arc<dyn MemoryPool>,
}

impl IntersectExec {
    pub(crate) fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            left,
            right,
            memory_pool,
        }
    }
}

impl fmt::Display for IntersectExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IntersectExec")
    }
}

#[async_trait]
impl ExecutionPlan for IntersectExec {
    fn can_reexecute(&self) -> bool {
        self.left.can_reexecute() && self.right.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.left.schema()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let output_schema = build_schema(&self.left.schema());
        let mut right_stream = self.right.execute(0).await?;
        let reservation =
            MemoryConsumer::new("IntersectExec.right").register(self.memory_pool.clone());
        let mut right_set = RowSet::new(&output_schema, reservation)?;
        let mut slice = TimeSlice::new();

        while let Some(batch_res) = right_stream.next().await {
            let batch = batch_res.map_err(|e| ExecutionError::upstream("intersect right", e))?;
            let num_rows = batch.num_rows();
            if num_rows == 0 {
                continue;
            }
            let cols = normalize_columns(&batch, &output_schema)?;
            right_set.insert_batch(&cols, num_rows)?;
            slice.tick().await;
        }

        let mut left_stream = self.left.execute(0).await?;
        let stream_schema = output_schema.clone();
        // Always drain `left_stream` to EOF even when `right_set` is empty or
        // every right row has already matched: in distributed mode an un-drained
        // `ExchangeExec` triggers upstream `consumer_gone` truncation.
        let stream = async_stream::try_stream! {
            let mut remaining = right_set.len();
            right_set.try_reserve_extra(BitSet::bytes_for(remaining))?;
            let mut emitted = BitSet::new(remaining);
            let mut indices = Vec::new();
            while let Some(batch_res) = left_stream.next().await {
                let batch =
                    batch_res.map_err(|e| ExecutionError::upstream("intersect left", e))?;
                if remaining == 0 {
                    slice.tick().await;
                    continue;
                }
                let num_rows = batch.num_rows();
                if num_rows == 0 {
                    continue;
                }
                let cols = normalize_columns(&batch, &stream_schema)?;
                right_set.probe_batch_first_matches(
                    &cols,
                    num_rows,
                    &mut emitted,
                    &mut remaining,
                    &mut indices,
                )?;
                if !indices.is_empty() {
                    yield take_selected_rows(&cols, num_rows, &indices, &stream_schema)?;
                }
                slice.tick().await;
            }
        };
        let out: SendableRecordBatchStream = Box::pin(SetOpStream {
            schema: output_schema,
            inner: Box::pin(stream),
        });
        Ok(out)
    }

    fn display_name(&self) -> &str {
        "IntersectExec"
    }
}

// -- EXCEPT --

#[derive(Debug)]
pub(crate) struct ExceptExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    /// Pool the row set is reserved against (consumer `ExceptExec`).
    memory_pool: Arc<dyn MemoryPool>,
}

impl ExceptExec {
    pub(crate) fn new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Self {
        Self {
            left,
            right,
            memory_pool,
        }
    }
}

impl fmt::Display for ExceptExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ExceptExec")
    }
}

#[async_trait]
impl ExecutionPlan for ExceptExec {
    fn can_reexecute(&self) -> bool {
        self.left.can_reexecute() && self.right.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.left.schema()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let output_schema = build_schema(&self.left.schema());
        let mut right_stream = self.right.execute(0).await?;
        // One set for both sides: the right rows, then each left row emitted.
        let reservation = MemoryConsumer::new("ExceptExec").register(self.memory_pool.clone());
        let mut seen = RowSet::new(&output_schema, reservation)?;
        let mut slice = TimeSlice::new();

        while let Some(batch_res) = right_stream.next().await {
            let batch = batch_res.map_err(|e| ExecutionError::upstream("except right", e))?;
            let num_rows = batch.num_rows();
            if num_rows == 0 {
                continue;
            }
            let cols = normalize_columns(&batch, &output_schema)?;
            seen.insert_batch(&cols, num_rows)?;
            slice.tick().await;
        }

        let mut left_stream = self.left.execute(0).await?;
        let stream_schema = output_schema.clone();
        let stream = async_stream::try_stream! {
            let mut indices = Vec::new();
            while let Some(batch_res) = left_stream.next().await {
                let batch = batch_res.map_err(|e| ExecutionError::upstream("except left", e))?;
                let num_rows = batch.num_rows();
                if num_rows == 0 {
                    continue;
                }
                let cols = normalize_columns(&batch, &stream_schema)?;
                seen.insert_batch_collecting_new(&cols, num_rows, &mut indices)?;
                if !indices.is_empty() {
                    yield take_selected_rows(&cols, num_rows, &indices, &stream_schema)?;
                }
                slice.tick().await;
            }
        };
        let out: SendableRecordBatchStream = Box::pin(SetOpStream {
            schema: output_schema,
            inner: Box::pin(stream),
        });
        Ok(out)
    }

    fn display_name(&self) -> &str {
        "ExceptExec"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType as ArrowDataType, Field};
    use futures::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Mock leaf that records how many times `execute` is called, so a
    /// test can assert UnionAllExec is lazy (children executed on demand,
    /// not all up front) — the property that keeps it from materializing
    /// the whole input. See project_2026-06-08_q18_oom_heapprofile_rootcause.
    #[derive(Debug)]
    struct CountingSource {
        batches: Vec<RecordBatch>,
        execute_count: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ExecutionPlan for CountingSource {
        fn schema(&self) -> Vec<ColumnInfo> {
            vec![ColumnInfo {
                name: "v".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }]
        }

        async fn execute(
            &self,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            self.execute_count.fetch_add(1, Ordering::SeqCst);
            Ok(stream_from_batches(
                build_schema(&self.schema()),
                self.batches.clone(),
            ))
        }

        fn display_name(&self) -> &str {
            "CountingSource"
        }
    }

    fn int_batch(vals: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int32,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vals.to_vec()))]).unwrap()
    }

    fn col_values(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn union_all_streams_children_lazily_without_materializing() {
        let c0 = Arc::new(AtomicUsize::new(0));
        let c1 = Arc::new(AtomicUsize::new(0));
        let src0 = Arc::new(CountingSource {
            batches: vec![int_batch(&[1, 2]), int_batch(&[3])],
            execute_count: c0.clone(),
        });
        let src1 = Arc::new(CountingSource {
            batches: vec![int_batch(&[4, 5])],
            execute_count: c1.clone(),
        });
        let union = UnionAllExec::new(vec![
            src0 as Arc<dyn ExecutionPlan>,
            src1 as Arc<dyn ExecutionPlan>,
        ]);

        let mut stream = union.execute(0).await.unwrap();
        // Lazy: returning the stream must NOT have executed any child (the
        // old collect_stream impl executed + buffered ALL children here).
        assert_eq!(c0.load(Ordering::SeqCst), 0);
        assert_eq!(c1.load(Ordering::SeqCst), 0);

        // First pull executes only child[0].
        let b = stream.next().await.unwrap().unwrap();
        assert_eq!(col_values(&b), vec![1, 2]);
        assert_eq!(c0.load(Ordering::SeqCst), 1);
        assert_eq!(
            c1.load(Ordering::SeqCst),
            0,
            "child[1] must not execute until child[0] is fully drained"
        );

        // Drain child[0]'s remaining batch; child[1] still not executed.
        let b = stream.next().await.unwrap().unwrap();
        assert_eq!(col_values(&b), vec![3]);
        assert_eq!(c1.load(Ordering::SeqCst), 0);

        // Crossing into child[1] executes it exactly once.
        let b = stream.next().await.unwrap().unwrap();
        assert_eq!(col_values(&b), vec![4, 5]);
        assert_eq!(c1.load(Ordering::SeqCst), 1);

        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn union_all_concatenates_all_child_rows_in_order() {
        let src0 = Arc::new(CountingSource {
            batches: vec![int_batch(&[10, 20])],
            execute_count: Arc::new(AtomicUsize::new(0)),
        });
        let src1 = Arc::new(CountingSource {
            batches: vec![int_batch(&[30]), int_batch(&[40, 50])],
            execute_count: Arc::new(AtomicUsize::new(0)),
        });
        let union = UnionAllExec::new(vec![
            src0 as Arc<dyn ExecutionPlan>,
            src1 as Arc<dyn ExecutionPlan>,
        ]);

        let stream = union.execute(0).await.unwrap();
        let batches = collect_stream(stream).await.unwrap();
        let all: Vec<i32> = batches.iter().flat_map(col_values).collect();
        assert_eq!(all, vec![10, 20, 30, 40, 50]);
    }

    #[derive(Debug)]
    struct StaticPlan {
        schema: Vec<ColumnInfo>,
        batches: Vec<RecordBatch>,
    }

    #[async_trait]
    impl ExecutionPlan for StaticPlan {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.schema.clone()
        }

        async fn execute(
            &self,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            Ok(stream_from_batches(
                build_schema(&self.schema),
                self.batches.clone(),
            ))
        }

        fn display_name(&self) -> &str {
            "StaticPlan"
        }
    }

    #[tokio::test]
    async fn column_boundaries_and_null_vs_empty_in_two_text_columns() {
        use arrow::array::{Array, StringArray};

        let schema = vec![
            ColumnInfo {
                name: "a".to_string(),
                data_type: DataType::Utf8,
                nullable: true,
            },
            ColumnInfo {
                name: "b".to_string(),
                data_type: DataType::Utf8,
                nullable: true,
            },
        ];
        let arrow_schema = build_schema(&schema);
        let mk = |rows: &[(Option<&str>, Option<&str>)]| -> Arc<dyn ExecutionPlan> {
            let a: Vec<Option<&str>> = rows.iter().map(|r| r.0).collect();
            let b: Vec<Option<&str>> = rows.iter().map(|r| r.1).collect();
            let batch = RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(StringArray::from(a)),
                    Arc::new(StringArray::from(b)),
                ],
            )
            .unwrap();
            Arc::new(StaticPlan {
                schema: schema.clone(),
                batches: vec![batch],
            })
        };
        let collect_pairs = |batches: Vec<RecordBatch>| -> Vec<(Option<String>, Option<String>)> {
            let mut out = Vec::new();
            for batch in batches {
                let a = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let b = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    out.push((
                        a.is_valid(i).then(|| a.value(i).to_string()),
                        b.is_valid(i).then(|| b.value(i).to_string()),
                    ));
                }
            }
            out.sort();
            out
        };

        let all_combos = [
            (None, None),
            (None, Some("")),
            (Some(""), None),
            (Some(""), Some("")),
            (Some("a"), Some("bc")),
            (Some("ab"), Some("c")),
            (None, Some("")),
            (Some("a"), Some("bc")),
        ];
        let plan = DistinctExec::new(mk(&all_combos), unbounded_pool());
        let got = collect_pairs(
            collect_stream(plan.execute(0).await.unwrap())
                .await
                .unwrap(),
        );
        assert_eq!(
            got,
            vec![
                (None, None),
                (None, Some(String::new())),
                (Some(String::new()), None),
                (Some(String::new()), Some(String::new())),
                (Some("a".to_string()), Some("bc".to_string())),
                (Some("ab".to_string()), Some("c".to_string())),
            ]
        );
    }

    #[tokio::test]
    async fn dictionary_and_plain_utf8_sides_match_correctly() {
        use arrow::array::{Array, DictionaryArray, StringArray};
        use arrow::datatypes::Int32Type;

        let schema = vec![ColumnInfo {
            name: "s".to_string(),
            data_type: DataType::Utf8,
            nullable: true,
        }];
        let dict_arr: DictionaryArray<Int32Type> = vec![None, Some(""), Some("k"), Some("k")]
            .into_iter()
            .collect();
        let dict_schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            dict_arr.data_type().clone(),
            true,
        )]));
        let dict_batch = RecordBatch::try_new(dict_schema, vec![Arc::new(dict_arr)]).unwrap();
        let plain_batch = RecordBatch::try_new(
            build_schema(&schema),
            vec![Arc::new(StringArray::from(vec![
                Some(""),
                Some("other"),
                None,
            ]))],
        )
        .unwrap();

        let left = Arc::new(StaticPlan {
            schema: schema.clone(),
            batches: vec![dict_batch],
        }) as Arc<dyn ExecutionPlan>;
        let right = Arc::new(StaticPlan {
            schema: schema.clone(),
            batches: vec![plain_batch],
        }) as Arc<dyn ExecutionPlan>;

        let plan = IntersectExec::new(left.clone(), right.clone(), unbounded_pool());
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let mut got: Vec<Option<String>> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(move |i| col.is_valid(i).then(|| col.value(i).to_string()))
            })
            .collect();
        got.sort();
        assert_eq!(got, vec![None, Some(String::new())]);

        let plan = ExceptExec::new(left, right, unbounded_pool());
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let mut got: Vec<Option<String>> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(move |i| col.is_valid(i).then(|| col.value(i).to_string()))
            })
            .collect();
        got.sort();
        assert_eq!(got, vec![Some("k".to_string())]);
    }

    #[tokio::test]
    async fn sliced_batches_and_empty_batches_work_across_set_ops() {
        use arrow::array::{Array, StringArray};

        let schema = vec![ColumnInfo {
            name: "s".to_string(),
            data_type: DataType::Utf8,
            nullable: true,
        }];
        let arrow_schema = build_schema(&schema);
        let full = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(StringArray::from(vec![
                Some("drop0"),
                None,
                Some(""),
                Some("keep"),
                None,
                Some("drop5"),
            ]))],
        )
        .unwrap();
        let empty = RecordBatch::new_empty(arrow_schema.clone());
        let sliced = full.slice(1, 4); // [None, Some(""), Some("keep"), None]

        let plan = DistinctExec::new(
            Arc::new(StaticPlan {
                schema: schema.clone(),
                batches: vec![empty.clone(), sliced.clone(), empty.clone()],
            }),
            unbounded_pool(),
        );
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let mut got: Vec<Option<String>> = batches
            .iter()
            .flat_map(|b| {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..col.len()).map(move |i| col.is_valid(i).then(|| col.value(i).to_string()))
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![None, Some(String::new()), Some("keep".to_string())]
        );
    }

    #[tokio::test]
    async fn zero_column_batches_handle_distinct_intersect_and_except() {
        let arrow_schema = Arc::new(Schema::empty());
        let mk = |n_rows: usize| -> Arc<dyn ExecutionPlan> {
            let batches = if n_rows == 0 {
                vec![]
            } else {
                vec![RecordBatch::try_new_with_options(
                    arrow_schema.clone(),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(n_rows)),
                )
                .unwrap()]
            };
            Arc::new(StaticPlan {
                schema: vec![],
                batches,
            })
        };
        let count_rows = |batches: Vec<RecordBatch>| -> usize {
            batches.iter().map(RecordBatch::num_rows).sum()
        };

        assert_eq!(
            count_rows(
                collect_stream(
                    DistinctExec::new(mk(5), unbounded_pool())
                        .execute(0)
                        .await
                        .unwrap()
                )
                .await
                .unwrap()
            ),
            1
        );
        assert_eq!(
            count_rows(
                collect_stream(
                    IntersectExec::new(mk(3), mk(2), unbounded_pool())
                        .execute(0)
                        .await
                        .unwrap()
                )
                .await
                .unwrap()
            ),
            1
        );
        assert_eq!(
            count_rows(
                collect_stream(
                    IntersectExec::new(mk(3), mk(0), unbounded_pool())
                        .execute(0)
                        .await
                        .unwrap()
                )
                .await
                .unwrap()
            ),
            0
        );
        assert_eq!(
            count_rows(
                collect_stream(
                    ExceptExec::new(mk(3), mk(0), unbounded_pool())
                        .execute(0)
                        .await
                        .unwrap()
                )
                .await
                .unwrap()
            ),
            1
        );
        assert_eq!(
            count_rows(
                collect_stream(
                    ExceptExec::new(mk(3), mk(1), unbounded_pool())
                        .execute(0)
                        .await
                        .unwrap()
                )
                .await
                .unwrap()
            ),
            0
        );
    }

    #[tokio::test]
    async fn nested_list_and_typed_null_columns_distinguish_null_from_empty() {
        use arrow::array::{Int32Builder, ListBuilder, NullArray};

        // List(Int32): NULL list vs empty list [] vs [NULL] vs [1].
        let schema = vec![ColumnInfo {
            name: "xs".to_string(),
            data_type: DataType::List(Box::new(DataType::Int32)),
            nullable: true,
        }];
        let mut builder = ListBuilder::new(Int32Builder::new());
        builder.append_null(); // NULL list
        builder.append(true); // []
        builder.values().append_null();
        builder.append(true); // [NULL]
        builder.values().append_value(1);
        builder.append(true); // [1]
        builder.append_null(); // duplicate NULL list
        builder.append(true); // duplicate []
        let arr = Arc::new(builder.finish()) as ArrayRef;
        let batch = RecordBatch::try_new(build_schema(&schema), vec![arr]).unwrap();

        let plan = DistinctExec::new(
            Arc::new(StaticPlan {
                schema,
                batches: vec![batch],
            }),
            unbounded_pool(),
        );
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 4);

        // DataType::Null column: all NULLs collapse to 1 row.
        let null_schema = vec![ColumnInfo {
            name: "n".to_string(),
            data_type: DataType::Null,
            nullable: true,
        }];
        let null_batch = RecordBatch::try_new(
            build_schema(&null_schema),
            vec![Arc::new(NullArray::new(3)) as ArrayRef],
        )
        .unwrap();
        let plan = DistinctExec::new(
            Arc::new(StaticPlan {
                schema: null_schema,
                batches: vec![null_batch],
            }),
            unbounded_pool(),
        );
        let batches = collect_stream(plan.execute(0).await.unwrap())
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 1);
    }

    #[tokio::test]
    async fn intersect_drains_left_stream_when_right_is_empty_or_fully_matched() {
        #[derive(Debug)]
        struct TrackingSource {
            batches: Vec<RecordBatch>,
            pulled: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl ExecutionPlan for TrackingSource {
            fn schema(&self) -> Vec<ColumnInfo> {
                vec![ColumnInfo {
                    name: "v".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                }]
            }

            async fn execute(
                &self,
                _partition: usize,
            ) -> Result<SendableRecordBatchStream, ExecutionError> {
                let batches = self.batches.clone();
                let pulled = self.pulled.clone();
                let schema = build_schema(&self.schema());
                let stream = async_stream::try_stream! {
                    for b in batches {
                        pulled.fetch_add(1, Ordering::SeqCst);
                        yield b;
                    }
                };
                Ok(Box::pin(SetOpStream {
                    schema,
                    inner: Box::pin(stream),
                }))
            }

            fn display_name(&self) -> &str {
                "TrackingSource"
            }
        }

        // Case 1: empty right still drains every left batch.
        let pulled = Arc::new(AtomicUsize::new(0));
        let left = Arc::new(TrackingSource {
            batches: vec![int_batch(&[1]), int_batch(&[2]), int_batch(&[3])],
            pulled: pulled.clone(),
        }) as Arc<dyn ExecutionPlan>;
        let empty_right = Arc::new(TrackingSource {
            batches: vec![],
            pulled: Arc::new(AtomicUsize::new(0)),
        }) as Arc<dyn ExecutionPlan>;
        let out = collect_stream(
            IntersectExec::new(left, empty_right, unbounded_pool())
                .execute(0)
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        assert!(out.is_empty());
        assert_eq!(pulled.load(Ordering::SeqCst), 3);

        // Case 2: all right keys matched on batch 0 still drains remaining left batches.
        let pulled = Arc::new(AtomicUsize::new(0));
        let left = Arc::new(TrackingSource {
            batches: vec![int_batch(&[1]), int_batch(&[2]), int_batch(&[3])],
            pulled: pulled.clone(),
        }) as Arc<dyn ExecutionPlan>;
        let right = Arc::new(TrackingSource {
            batches: vec![int_batch(&[1])],
            pulled: Arc::new(AtomicUsize::new(0)),
        }) as Arc<dyn ExecutionPlan>;
        let out = collect_stream(
            IntersectExec::new(left, right, unbounded_pool())
                .execute(0)
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let all: Vec<i32> = out.iter().flat_map(col_values).collect();
        assert_eq!(all, vec![1]);
        assert_eq!(pulled.load(Ordering::SeqCst), 3);
    }
}

/// A pool with no limit, for tests that do not exercise memory accounting.
#[cfg(test)]
fn unbounded_pool() -> Arc<dyn MemoryPool> {
    Arc::new(crate::memory_pool::UnboundedMemoryPool::new())
}

#[cfg(test)]
#[path = "set_ops_row_equality_tests.rs"]
mod row_equality_tests;

#[cfg(test)]
#[path = "set_ops_memory_tests.rs"]
mod memory_tests;
