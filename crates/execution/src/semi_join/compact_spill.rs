//! Spill for the compact `<>` semi/anti build (#513).
//!
//! The compact build keeps, per key hash, at most one right value and a
//! "two or more distinct values" flag ([`CompactNe`]). A left row matches
//! when its key hash has an entry and some right value differs from the
//! left value. That is an existential over the right rows with the same
//! key hash, so the state can be split any way and the matches OR'ed:
//!
//! - the state is hash-partitioned and written out whenever the pool
//!   refuses it, as rows of `(hash, many, value)`; a partition's rows
//!   merge back into the same state they came from;
//! - left rows go to the partition of their key hash; a partition with no
//!   state, and a NULL key, never match (as in memory);
//! - a partition whose state does not fit back is probed in chunks, with
//!   one matched bit per left row OR'ed across the chunks.
//!
//! When the right input can be read again the operator still falls back
//! to the full spilling build instead; this path is for an input read
//! once (an exchange), which used to fail the query.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::stream::SendableRecordBatchStream;
use arrow::array::{
    ArrayRef, AsArray, BinaryArray, BooleanArray, PrimitiveArray, RecordBatch, StringArray,
    UInt32Array, UInt64Array,
};
use arrow::compute;
use arrow::datatypes::{
    DataType as ArrowDataType, Date32Type, Decimal128Type, Field, Float32Type, Float64Type,
    Int16Type, Int32Type, Int64Type, Int8Type, Schema, UInt64Type,
};
use futures::StreamExt;

use super::{CompactNeMap, CompactNeSpec, SemiAsyncBatchStream, SemiJoinExec, TypedKey};
use crate::expression;
use crate::memory_pool::{MemoryConsumer, MemoryReservation};
use crate::spill::PartitionedSpillWriter;

const COMPACT_SPILL_PARTITIONS: usize = 16;

/// Partition of a key hash. Uses high bits: the in-memory map hashes the
/// key hash again, so there is no correlation either way.
fn partition_of(hash: u64) -> usize {
    ((hash >> 40) as usize) % COMPACT_SPILL_PARTITIONS
}

/// Set `reservation` to `target` bytes without failing (the bytes exist).
fn set_size(reservation: &mut MemoryReservation, target: usize) {
    let size = reservation.size();
    if target > size {
        reservation.grow(target - size);
    } else {
        reservation.shrink(size - target);
    }
}

fn state_schema(value_type: &ArrowDataType) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("hash", ArrowDataType::UInt64, false),
        Field::new("many", ArrowDataType::Boolean, false),
        Field::new("value", value_type.clone(), true),
    ]))
}

impl CompactNeMap {
    /// Move every entry that can match into a `(hash, many, value)`
    /// batch, leaving the map empty. Entries that saw only NULL values
    /// never match, so they are dropped.
    fn drain_to_batch(
        &mut self,
        value_type: &ArrowDataType,
    ) -> Result<Option<RecordBatch>, ExecutionError> {
        let mut hashes: Vec<u64> = Vec::new();
        let mut many: Vec<bool> = Vec::new();
        macro_rules! drain {
            ($map:expr, |$v:ident| $conv:expr) => {{
                let mut values = Vec::new();
                for (hash, entry) in $map.drain() {
                    if entry.distinct == 0 {
                        continue;
                    }
                    hashes.push(hash);
                    many.push(entry.distinct >= 2);
                    let $v = entry.v0;
                    values.push($conv);
                }
                // `drain` keeps the table's capacity, which the pool
                // charge is computed from.
                $map.shrink_to_fit();
                values
            }};
        }
        let values: ArrayRef = match self {
            Self::Boolean(map) => Arc::new(BooleanArray::from(drain!(map, |v| v))),
            Self::Int8(map) => Arc::new(PrimitiveArray::<Int8Type>::from(drain!(map, |v| v))),
            Self::Int16(map) => Arc::new(PrimitiveArray::<Int16Type>::from(drain!(map, |v| v))),
            Self::Int32(map) => Arc::new(PrimitiveArray::<Int32Type>::from(drain!(map, |v| v))),
            Self::Int64(map) => Arc::new(PrimitiveArray::<Int64Type>::from(drain!(map, |v| v))),
            Self::Float32(map) => Arc::new(PrimitiveArray::<Float32Type>::from(drain!(map, |v| v))),
            Self::Float64(map) => Arc::new(PrimitiveArray::<Float64Type>::from(drain!(map, |v| v))),
            Self::Date32(map) => Arc::new(PrimitiveArray::<Date32Type>::from(drain!(map, |v| v))),
            Self::Decimal128(map) => Arc::new(
                PrimitiveArray::<Decimal128Type>::from(drain!(map, |v| v))
                    .with_data_type(value_type.clone()),
            ),
            Self::Utf8(map) => Arc::new(StringArray::from(drain!(map, |v| v))),
            Self::Binary(map) => Arc::new(BinaryArray::from_iter_values(drain!(map, |v| v))),
            Self::Timestamp(map) => {
                let raw = PrimitiveArray::<Int64Type>::from(drain!(map, |v| v));
                compute::cast(&raw, value_type)?
            }
        };
        if hashes.is_empty() {
            return Ok(None);
        }
        Ok(Some(RecordBatch::try_new(
            state_schema(value_type),
            vec![
                Arc::new(UInt64Array::from(hashes)),
                Arc::new(BooleanArray::from(many)),
                values,
            ],
        )?))
    }

    fn mark_many(&mut self, hash: u64) {
        macro_rules! many {
            ($map:expr) => {
                $map.entry(hash).or_default().distinct = 2
            };
        }
        match self {
            Self::Boolean(map) => many!(map),
            Self::Int8(map) => many!(map),
            Self::Int16(map) => many!(map),
            Self::Int32(map) => many!(map),
            Self::Int64(map) => many!(map),
            Self::Float32(map) => many!(map),
            Self::Float64(map) => many!(map),
            Self::Date32(map) => many!(map),
            Self::Decimal128(map) => many!(map),
            Self::Utf8(map) => many!(map),
            Self::Binary(map) => many!(map),
            Self::Timestamp(map) => many!(map),
        }
    }

    /// Fold a `(hash, many, value)` batch back into the map.
    fn merge_batch(&mut self, batch: &RecordBatch) {
        let hashes = batch.column(0).as_primitive::<UInt64Type>();
        let many = batch.column(1).as_boolean();
        let values = batch.column(2);
        for row in 0..batch.num_rows() {
            let hash = hashes.value(row);
            if many.value(row) {
                self.mark_many(hash);
            } else {
                self.insert(hash, values, row);
            }
        }
    }
}

/// Write the map's state out by partition and empty it.
fn spill_state(
    compact: &mut CompactNeMap,
    value_type: &ArrowDataType,
    writer: &mut PartitionedSpillWriter,
) -> Result<(), ExecutionError> {
    let Some(batch) = compact.drain_to_batch(value_type)? else {
        return Ok(());
    };
    let hashes = batch.column(0).as_primitive::<UInt64Type>();
    let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); COMPACT_SPILL_PARTITIONS];
    for row in 0..batch.num_rows() {
        buckets[partition_of(hashes.value(row))].push(row as u32);
    }
    for (p, rows) in buckets.into_iter().enumerate() {
        if !rows.is_empty() {
            writer.write_partition(p, &take_rows(&batch, rows)?)?;
        }
    }
    Ok(())
}

fn take_rows(batch: &RecordBatch, rows: Vec<u32>) -> Result<RecordBatch, ExecutionError> {
    if rows.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let indices = UInt32Array::from(rows);
    let columns = batch
        .columns()
        .iter()
        .map(|c| compute::take(c, &indices, None))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

impl SemiJoinExec {
    /// Finish a compact `<>` join whose state the pool refused, with an
    /// input that cannot be read again: spill the state by key-hash
    /// partition, then join partition by partition. `compact` holds the
    /// state of the input read so far; `right_stream` is the rest.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_compact_ne_spilled(
        &self,
        spec: CompactNeSpec,
        mut compact: CompactNeMap,
        mut reservation: MemoryReservation,
        mut right_stream: SendableRecordBatchStream,
        value_type: ArrowDataType,
        output_schema: Arc<Schema>,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let operator = if self.anti {
            "AntiJoinExec"
        } else {
            "SemiJoinExec"
        };
        let mut writer = PartitionedSpillWriter::new(
            state_schema(&value_type),
            COMPACT_SPILL_PARTITIONS,
            "semi_join_compact_ne_state",
        );
        let mut spills = 1usize;
        spill_state(&mut compact, &value_type, &mut writer)?;
        set_size(&mut reservation, compact.estimated_bytes());
        while let Some(batch) = right_stream.next().await {
            let batch = batch.map_err(|e| {
                ExecutionError::upstream("failed to collect compact right input", e)
            })?;
            let keys = expression::evaluate(&self.right_key, &batch, None)?;
            let typed_keys = TypedKey::from_array(&keys)?;
            let values = batch.column(spec.right_value_idx);
            for row in 0..batch.num_rows() {
                if !typed_keys.matches_nothing(row) {
                    compact.insert(typed_keys.hash_row(row), values, row);
                }
            }
            if reservation.try_resize(compact.estimated_bytes()).is_err() {
                spill_state(&mut compact, &value_type, &mut writer)?;
                spills += 1;
                set_size(&mut reservation, compact.estimated_bytes());
            }
        }
        spill_state(&mut compact, &value_type, &mut writer)?;
        drop(compact);
        reservation.free();
        let state = writer.finish()?;
        tracing::info!(
            target: "arneb::mem",
            operator,
            spills,
            spilled_bytes = state.total_bytes(),
            "compact <> build spilled by key-hash partition",
        );

        // The compact build publishes no key domain (see `execute_compact_ne`).
        if self.dynamic_filtering_enabled && !self.anti {
            if let Some(publisher) = &self.dynamic_filter_publisher {
                let publisher = publisher.clone();
                let ids: Vec<_> = self
                    .dynamic_filter_producers
                    .iter()
                    .map(|producer| producer.id)
                    .collect();
                tokio::spawn(async move {
                    for id in ids {
                        publisher.publish(id, arneb_common::Domain::All).await;
                    }
                });
            }
        }

        let left_stream = self.left.execute(0).await?;
        let left_key = self.left_key.clone();
        let anti = self.anti;
        let memory_pool = self.memory_pool.clone();
        let stream_schema = output_schema.clone();
        let inner = async_stream::try_stream! {
            let output_schema = stream_schema;
            // Pass 1: rows that cannot match are decided now; the rest
            // wait in their partition's probe file.
            let mut probe: Option<PartitionedSpillWriter> = None;
            let mut left_stream = left_stream;
            while let Some(batch) = left_stream.next().await {
                let batch = batch.map_err(|e| {
                    ExecutionError::upstream("failed to read compact left input", e)
                })?;
                if batch.num_rows() == 0 {
                    continue;
                }
                let keys = expression::evaluate(&left_key, &batch, None)?;
                let typed_keys = TypedKey::from_array(&keys)?;
                let mut unmatched: Vec<u32> = Vec::new();
                let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); COMPACT_SPILL_PARTITIONS];
                for row in 0..batch.num_rows() {
                    if typed_keys.matches_nothing(row) {
                        unmatched.push(row as u32);
                        continue;
                    }
                    let p = partition_of(typed_keys.hash_row(row));
                    if state.has_partition(p) {
                        buckets[p].push(row as u32);
                    } else {
                        unmatched.push(row as u32);
                    }
                }
                if anti && !unmatched.is_empty() {
                    yield output_batch(&batch, unmatched, &output_schema)?;
                }
                for (p, rows) in buckets.into_iter().enumerate() {
                    if rows.is_empty() {
                        continue;
                    }
                    let sub = take_rows(&batch, rows)?;
                    probe
                        .get_or_insert_with(|| {
                            PartitionedSpillWriter::new(
                                sub.schema(),
                                COMPACT_SPILL_PARTITIONS,
                                "semi_join_compact_ne_probe",
                            )
                        })
                        .write_partition(p, &sub)?;
                }
            }
            let Some(probe) = probe else {
                return;
            };
            let mut probe = probe.finish()?;

            // Pass 2.
            let mut load = MemoryConsumer::new(if anti {
                "AntiJoinExec.compact_ne_load"
            } else {
                "SemiJoinExec.compact_ne_load"
            })
            .register(memory_pool);
            for p in 0..COMPACT_SPILL_PARTITIONS {
                let (Some(state_file), Some(probe_file)) =
                    (state.partition(p), probe.take_partition(p))
                else {
                    continue;
                };
                let mut state_reader = state_file.open_reader()?.peekable();
                let mut matched: Option<Vec<Vec<bool>>> = None;
                let mut chunk = 0usize;
                while state_reader.peek().is_some() {
                    let Some(mut map) = CompactNeMap::new(&value_type) else {
                        Err(ExecutionError::InvalidOperation(
                            "compact <> spill: unsupported value type".into(),
                        ))?;
                        return;
                    };
                    // Merge state batches while the pool admits the map
                    // (at least one batch per chunk).
                    let mut merged = 0usize;
                    for next in state_reader.by_ref() {
                        map.merge_batch(&next?);
                        merged += 1;
                        if load.try_resize(map.estimated_bytes()).is_err() {
                            set_size(&mut load, map.estimated_bytes());
                            break;
                        }
                    }
                    let whole = chunk == 0 && state_reader.peek().is_none();
                    chunk += 1;
                    tracing::debug!(
                        target: "arneb::mem",
                        partition = p,
                        chunk,
                        merged,
                        whole,
                        "compact <> spill: probing a state chunk",
                    );
                    for (i, batch) in probe_file.open_reader()?.enumerate() {
                        let batch = batch?;
                        let keys = expression::evaluate(&left_key, &batch, None)?;
                        let typed_keys = TypedKey::from_array(&keys)?;
                        let values = batch.column(spec.left_value_idx);
                        if whole {
                            let keep: Vec<u32> = (0..batch.num_rows())
                                .filter(|&row| {
                                    map.matches(typed_keys.hash_row(row), values, row) != anti
                                })
                                .map(|row| row as u32)
                                .collect();
                            if !keep.is_empty() {
                                yield output_batch(&batch, keep, &output_schema)?;
                            }
                            continue;
                        }
                        let bits = matched.get_or_insert_with(Vec::new);
                        if bits.len() <= i {
                            bits.resize_with(i + 1, Vec::new);
                        }
                        if bits[i].is_empty() {
                            bits[i] = vec![false; batch.num_rows()];
                        }
                        for (row, bit) in bits[i].iter_mut().enumerate() {
                            if !*bit && map.matches(typed_keys.hash_row(row), values, row) {
                                *bit = true;
                            }
                        }
                    }
                    drop(map);
                    load.free();
                }
                if let Some(bits) = matched {
                    for (i, batch) in probe_file.open_reader()?.enumerate() {
                        let batch = batch?;
                        let keep: Vec<u32> = (0..batch.num_rows())
                            .filter(|&row| bits[i][row] != anti)
                            .map(|row| row as u32)
                            .collect();
                        if !keep.is_empty() {
                            yield output_batch(&batch, keep, &output_schema)?;
                        }
                    }
                }
            }
        };
        Ok(Box::pin(SemiAsyncBatchStream {
            schema: output_schema,
            inner: Box::pin(inner),
        }))
    }
}

fn output_batch(
    batch: &RecordBatch,
    rows: Vec<u32>,
    schema: &Arc<Schema>,
) -> Result<RecordBatch, ExecutionError> {
    let taken = take_rows(batch, rows)?;
    Ok(RecordBatch::try_new(
        schema.clone(),
        taken.columns().to_vec(),
    )?)
}
