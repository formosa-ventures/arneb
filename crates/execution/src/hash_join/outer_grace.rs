//! Spill for the hash-join shapes the INNER Grace path does not cover:
//! LEFT / RIGHT / FULL joins and joins with a residual predicate (#513).
//!
//! These builds used to be collected whole, outside the pool's control,
//! so under a per-query memory cap they could not give memory back. Now
//! the build is collected under the pool and, on the first refusal, is
//! hash-partitioned on its join keys like the INNER Grace build
//! ([`build_with_partitioned_spill_collecting_df`]), spilling partitions
//! as the pool requires. Without a refusal nothing changes: the build
//! comes back as the same batches the old collect produced.
//!
//! The join then runs partition by partition ([`HashJoinExec::execute_grace_outer`]).
//! Both sides are partitioned with the same function of the same key
//! values, so every pair of rows that can join lands in the same
//! partition. That makes the outer-join bookkeeping local:
//!
//! - a build row not matched within its partition is not matched at all
//!   (RIGHT/FULL emit it once that partition's probe rows are done);
//! - a probe row not matched within its partition is not matched at all
//!   (LEFT/FULL emit it with NULL right columns);
//! - a residual only ever sees pairs with equal keys, so it is evaluated
//!   inside the partition, on exactly the pairs the in-memory join sees.
//!
//! Rows with a NULL key go to one partition like any other value
//! ([`HashPartitioner`] hashes a NULL to a fixed sentinel). They never
//! match there ([`JoinHashMap`] does not link them and the probe skips
//! them), so they come out as unmatched rows, as in the in-memory join.
//!
//! A spilled build partition that does not fit back in the pool is
//! joined in chunks, re-reading its probe file once per chunk. A build
//! row is in exactly one chunk, so its matched flag is complete after its
//! chunk has seen the whole probe partition. A probe row can match in any
//! chunk, so LEFT/FULL keep one matched bit per probe row across chunks
//! and emit the unmatched probe rows in a last pass over the probe file.
//! This handles skew (one key larger than memory), which repartitioning
//! cannot, for one bit per probe row.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::stream::SendableRecordBatchStream;
use arneb_sql_parser::ast;
use arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use arrow::compute;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use futures::StreamExt;

use super::{
    build_unmatched_right_tail, emit_probe_output, flush_join_pending, grace_chunk_floor,
    next_grace_build_chunk, probe_match_pairs, unmatched_left_rows, AsyncBatchStream,
    BuildChunksResult, HashJoinExec, JoinHashMap, Pass2Yield, STREAMING_OUTPUT_TARGET_ROWS,
};
use crate::datasource::column_info_to_arrow_schema;
use crate::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use crate::operator::ExecutionPlan;
use crate::repartition::HashPartitioner;
use crate::spill::{PartitionedSpillFile, PartitionedSpillWriter};

/// Outcome of collecting a build side under the pool.
pub(super) enum CollectedBuild {
    /// Everything fit: the batches, held by `reservation`.
    Fit {
        batches: Vec<RecordBatch>,
        reservation: MemoryReservation,
    },
    /// The pool refused a batch. The stream replays what was collected,
    /// then the refused batch, then the rest of the input.
    Overflow(SendableRecordBatchStream),
}

/// Collect `stream` while the pool admits it. On the first refusal, hand
/// back a stream over the whole input instead, so the caller can
/// partition it. The batches already collected stay reserved until the
/// replay hands each one on.
pub(super) async fn collect_build_or_overflow(
    mut stream: SendableRecordBatchStream,
    memory_pool: Arc<dyn MemoryPool>,
    consumer_name: &'static str,
) -> Result<CollectedBuild, ExecutionError> {
    let mut reservation = MemoryConsumer::new(consumer_name)
        .with_can_spill(true)
        .register(memory_pool);
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| ExecutionError::upstream("hash join right collect", e))?;
        if batch.num_rows() == 0 {
            continue;
        }
        let bytes = crate::operator::record_batch_bytes(&batch);
        if reservation.try_grow(bytes).is_ok() {
            batches.push(batch);
            continue;
        }
        tracing::info!(
            target: "arneb::mem",
            consumer = consumer_name,
            collected_bytes = reservation.size(),
            refused_bytes = bytes,
            "hash join build refused by the pool; partitioning it for spill",
        );
        let schema = batch.schema();
        let inner = async_stream::try_stream! {
            let mut reservation = reservation;
            for collected in batches {
                reservation.shrink(crate::operator::record_batch_bytes(&collected));
                yield collected;
            }
            drop(reservation);
            yield batch;
            let mut stream = stream;
            while let Some(next) = stream.next().await {
                yield next.map_err(|e| ExecutionError::upstream("hash join right collect", e))?;
            }
        };
        return Ok(CollectedBuild::Overflow(Box::pin(AsyncBatchStream {
            schema,
            inner: Box::pin(inner),
        })));
    }
    Ok(CollectedBuild::Fit {
        batches,
        reservation,
    })
}

/// A hash-partitioned build with some partitions on disk, ready for
/// [`HashJoinExec::execute_grace_outer`].
pub(super) struct GraceOuterBuild {
    pub(super) in_mem: Arc<Vec<Option<(RecordBatch, JoinHashMap)>>>,
    pub(super) partitions: Arc<PartitionedSpillFile>,
    pub(super) right_schema: Arc<Schema>,
    pub(super) n_partitions: usize,
    /// Holds the in-memory partitions' bytes.
    pub(super) reservation: MemoryReservation,
}

/// What a partitioned build of an overflowing collect produced.
pub(super) enum OuterBuildResult {
    /// It fit after all (the pool freed up meanwhile).
    Fit {
        batches: Vec<RecordBatch>,
        reservation: MemoryReservation,
    },
    Partitioned(GraceOuterBuild),
}

impl HashJoinExec {
    /// The non-INNER / residual spill applies: the join has keys to
    /// partition on, and Grace is not switched off (`ARNEB_GRACE_HJ=0`
    /// keeps the old unspillable collect).
    pub(super) fn outer_spill_enabled(&self) -> bool {
        !self.left_keys.is_empty()
            && std::env::var("ARNEB_GRACE_HJ")
                .map(|v| v != "0" && !v.is_empty())
                .unwrap_or(true)
    }

    /// Turn a partitioned build into per-partition hash tables for the
    /// in-memory partitions, holding their bytes in the pool.
    pub(super) fn grace_outer_build(
        &self,
        result: BuildChunksResult,
    ) -> Result<OuterBuildResult, ExecutionError> {
        match result {
            BuildChunksResult::Single {
                batches,
                reservation,
                ..
            } => Ok(OuterBuildResult::Fit {
                batches,
                reservation,
            }),
            BuildChunksResult::Partitioned {
                in_mem,
                partitions,
                schema,
                total_bytes,
                ..
            } => {
                self.peak_build_bytes
                    .store(total_bytes, std::sync::atomic::Ordering::Relaxed);
                let n_partitions = in_mem.len();
                let mut maps: Vec<Option<(RecordBatch, JoinHashMap)>> =
                    Vec::with_capacity(n_partitions);
                for batches in in_mem {
                    match batches {
                        Some(batches) if !batches.is_empty() => {
                            let combined = if batches.len() == 1 {
                                batches.into_iter().next().expect("one batch")
                            } else {
                                compute::concat_batches(&schema, batches.iter())?
                            };
                            let map = JoinHashMap::build_single(&combined, &self.right_keys)?;
                            maps.push(Some((combined, map)));
                        }
                        _ => maps.push(None),
                    }
                }
                let held: usize = maps
                    .iter()
                    .flatten()
                    .map(|(batch, map)| {
                        crate::operator::record_batch_bytes(batch).saturating_add(map.heap_bytes())
                    })
                    .sum();
                tracing::info!(
                    target: "arneb::mem",
                    operator = "HashJoinExec",
                    path = "grace_outer",
                    join_type = ?self.join_type,
                    has_residual = self.residual.is_some(),
                    build_bytes = total_bytes,
                    in_memory_bytes = held,
                    spilled_partitions = (0..n_partitions)
                        .filter(|&p| partitions.has_partition(p))
                        .count(),
                    n_partitions,
                    "grace outer build complete",
                );
                let mut reservation = MemoryConsumer::new("HashJoinExec.grace_outer_build")
                    .register(Arc::clone(&self.memory_pool));
                // Infallible: the bytes are already allocated.
                reservation.grow(held);
                Ok(OuterBuildResult::Partitioned(GraceOuterBuild {
                    in_mem: Arc::new(maps),
                    partitions: Arc::new(partitions),
                    right_schema: schema,
                    n_partitions,
                    reservation,
                }))
            }
            BuildChunksResult::Multipass { .. } => Err(ExecutionError::InvalidOperation(
                "grace outer build: expected a partitioned or single build".into(),
            )),
        }
    }

    /// Join one probe stream against a partitioned build, for any join
    /// type and residual (see the module docs for why this is exact).
    ///
    /// Pass 1 routes each probe row to its partition: rows of in-memory
    /// partitions are joined at once, rows of spilled partitions go to a
    /// probe spill file. RIGHT/FULL then emit the unmatched rows of the
    /// in-memory partitions. Pass 2 joins each spilled partition from
    /// disk, in chunks when it does not fit.
    ///
    /// `hold` is released after pass 1 together with this stream's
    /// handle on the in-memory partitions.
    pub(super) fn execute_grace_outer(
        &self,
        build: GraceOuterBuildRef,
        left_stream: SendableRecordBatchStream,
        hold: Option<MemoryReservation>,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let GraceOuterBuildRef {
            in_mem,
            partitions,
            right_schema,
            n_partitions,
        } = build;
        let probe_partitioner =
            Arc::new(HashPartitioner::new(self.left_key_exprs(), n_partitions)?);
        let join_type = self.join_type;
        let tracks_right = matches!(join_type, ast::JoinType::Right | ast::JoinType::Full);
        let tracks_left = matches!(join_type, ast::JoinType::Left | ast::JoinType::Full);
        let left_keys = self.left_keys.clone();
        let right_keys = self.right_keys.clone();
        let residual = self.residual.clone();
        let memory_pool = Arc::clone(&self.memory_pool);
        let declared_schema = column_info_to_arrow_schema(&self.schema());
        let left_info_schema = column_info_to_arrow_schema(&self.left.schema());
        let right_types: Vec<ArrowDataType> = right_schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();

        let inner = async_stream::try_stream! {
            let mut hold = hold;
            let mut in_mem = Some(in_mem);
            let right_empty = RecordBatch::new_empty(Arc::clone(&right_schema));
            let empty_map = JoinHashMap::empty();
            let mut right_matched: Vec<Vec<bool>> = in_mem
                .as_ref()
                .expect("set above")
                .iter()
                .map(|slot| match slot {
                    Some((batch, _)) if tracks_right => vec![false; batch.num_rows()],
                    _ => Vec::new(),
                })
                .collect();
            let mut scratch: Vec<bool> = Vec::new();
            let mut output_schema: Option<Arc<Schema>> = None;
            let mut pending: Vec<RecordBatch> = Vec::new();
            let mut pending_rows = 0usize;
            let mut probe_spill: Option<PartitionedSpillWriter> = None;

            // Pass 1.
            let mut left_stream = left_stream;
            while let Some(batch) = left_stream.next().await {
                let left_batch = batch
                    .map_err(|e| ExecutionError::upstream("grace outer probe stream", e))?;
                if left_batch.num_rows() == 0 {
                    continue;
                }
                let schema = output_schema
                    .get_or_insert_with(|| {
                        joined_schema(join_type, &left_batch.schema(), &right_schema)
                    })
                    .clone();
                let assignments = probe_partitioner.assignments(&left_batch)?;
                let mut buckets: Vec<Vec<u32>> = (0..n_partitions).map(|_| Vec::new()).collect();
                for (row, &p) in assignments.iter().enumerate() {
                    buckets[p as usize].push(row as u32);
                }
                let maps = in_mem.as_ref().expect("in-memory partitions live through pass 1");
                for (p, rows) in buckets.into_iter().enumerate() {
                    if rows.is_empty() {
                        continue;
                    }
                    let sub = take_rows(&left_batch, rows)?;
                    let out = match maps[p].as_ref() {
                        Some((right_batch, map)) => {
                            let matched = if tracks_right {
                                &mut right_matched[p]
                            } else {
                                scratch.clear();
                                scratch.resize(right_batch.num_rows(), false);
                                &mut scratch
                            };
                            probe_and_emit(
                                &sub, right_batch, map, &left_keys, &right_keys,
                                residual.as_ref(), join_type, &schema, matched,
                            )?
                        }
                        None if partitions.has_partition(p) => {
                            probe_spill
                                .get_or_insert_with(|| {
                                    PartitionedSpillWriter::new(
                                        sub.schema(),
                                        n_partitions,
                                        "hash_join_grace_outer_probe",
                                    )
                                })
                                .write_partition(p, &sub)?;
                            Vec::new()
                        }
                        // Empty build partition: LEFT/FULL pad every row.
                        None => probe_and_emit(
                            &sub, &right_empty, &empty_map, &left_keys, &right_keys,
                            residual.as_ref(), join_type, &schema, &mut [],
                        )?,
                    };
                    for b in out {
                        pending_rows += b.num_rows();
                        pending.push(b);
                    }
                }
                if pending_rows >= STREAMING_OUTPUT_TARGET_ROWS {
                    for b in flush_join_pending(&mut pending, &schema)? {
                        yield b;
                    }
                    pending_rows = 0;
                }
            }
            let schema = output_schema
                .unwrap_or_else(|| joined_schema(join_type, &left_info_schema, &right_schema));
            let left_types: Vec<ArrowDataType> = schema
                .fields()
                .iter()
                .take(schema.fields().len() - right_schema.fields().len())
                .map(|f| f.data_type().clone())
                .collect();
            if tracks_right {
                let maps = in_mem.as_ref().expect("in-memory partitions live through pass 1");
                for (slot, matched) in maps.iter().zip(&right_matched) {
                    if let Some((right_batch, _)) = slot {
                        pending.extend(build_unmatched_right_tail(
                            right_batch, matched, &schema, &left_types,
                        )?);
                    }
                }
            }
            for b in flush_join_pending(&mut pending, &schema)? {
                yield b;
            }
            drop(right_matched);
            drop(in_mem.take());
            drop(hold.take());

            // Pass 2.
            let mut probe_files = match probe_spill {
                Some(writer) => Some(writer.finish()?),
                None => None,
            };
            let mut load_reservation = MemoryConsumer::new("HashJoinExec.grace_outer_load")
                .register(Arc::clone(&memory_pool));
            let mut bits_reservation = MemoryConsumer::new("HashJoinExec.grace_outer_matched")
                .register(Arc::clone(&memory_pool));
            let chunk_floor = grace_chunk_floor();
            let mut pass2_yield = Pass2Yield::new();
            for p in 0..n_partitions {
                let Some(build_file) = partitions.partition(p) else {
                    continue;
                };
                let probe_file = probe_files.as_mut().and_then(|files| files.take_partition(p));
                let mut build_reader = build_file.open_reader()?.peekable();
                let Some(probe_file) = probe_file else {
                    // No probe rows: every build row is unmatched.
                    if tracks_right {
                        for batch in build_reader {
                            pass2_yield.tick().await;
                            let batch = batch?;
                            let none = vec![false; batch.num_rows()];
                            for b in build_unmatched_right_tail(&batch, &none, &schema, &left_types)? {
                                yield b;
                            }
                        }
                    }
                    continue;
                };
                // matched[batch][row] over the probe file, kept only when
                // LEFT/FULL needs it across build chunks.
                let mut left_matched: Option<Vec<Vec<bool>>> = None;
                let mut chunk = 0usize;
                while let Some((right_batch, loaded)) =
                    next_grace_build_chunk(&mut build_reader, &mut load_reservation, &right_schema, chunk_floor)?
                {
                    let whole_partition = chunk == 0 && build_reader.peek().is_none();
                    tracing::info!(
                        target: "arneb::mem",
                        operator = "HashJoinExec",
                        path = "execute_grace_outer",
                        grace_partition = p,
                        chunk,
                        right_rows = right_batch.num_rows(),
                        "grace outer pass-2: loaded build partition chunk",
                    );
                    chunk += 1;
                    let map = JoinHashMap::build_single(&right_batch, &right_keys)?;
                    // Hand the runtime back between synchronous spill
                    // reads once a slice has passed (#542).
                    pass2_yield.tick().await;
                    let mut matched = vec![false; right_batch.num_rows()];
                    for (i, probe_batch) in probe_file.open_reader()?.enumerate() {
                        pass2_yield.tick().await;
                        let probe_batch = probe_batch?;
                        if probe_batch.num_rows() == 0 {
                            continue;
                        }
                        let out = if whole_partition || !tracks_left {
                            probe_and_emit(
                                &probe_batch, &right_batch, &map, &left_keys, &right_keys,
                                residual.as_ref(), join_type, &schema, &mut matched,
                            )?
                        } else {
                            // LEFT/FULL across chunks: emit the joined
                            // rows now, the unmatched ones after the
                            // last chunk.
                            let bits = left_matched.get_or_insert_with(Vec::new);
                            if bits.len() <= i {
                                bits.resize_with(i + 1, Vec::new);
                            }
                            if bits[i].is_empty() {
                                bits_reservation.grow(probe_batch.num_rows());
                                bits[i] = vec![false; probe_batch.num_rows()];
                            }
                            let (l, r) = probe_match_pairs(
                                &probe_batch, &right_batch, &map, &left_keys, &right_keys,
                                residual.as_ref(), &schema,
                            )?;
                            for &row in &l {
                                bits[i][row as usize] = true;
                            }
                            emit_probe_output(
                                &probe_batch, &right_batch, &l, &r,
                                ast::JoinType::Inner, &schema, &mut matched,
                            )?
                        };
                        for b in out {
                            pending_rows += b.num_rows();
                            pending.push(b);
                        }
                        if pending_rows >= STREAMING_OUTPUT_TARGET_ROWS {
                            for b in flush_join_pending(&mut pending, &schema)? {
                                yield b;
                            }
                            pending_rows = 0;
                        }
                    }
                    if tracks_right {
                        pending.extend(build_unmatched_right_tail(
                            &right_batch, &matched, &schema, &left_types,
                        )?);
                    }
                    for b in flush_join_pending(&mut pending, &schema)? {
                        yield b;
                    }
                    pending_rows = 0;
                    drop(map);
                    drop(right_batch);
                    load_reservation.shrink(loaded);
                }
                if let Some(bits) = left_matched.take() {
                    for (i, probe_batch) in probe_file.open_reader()?.enumerate() {
                        pass2_yield.tick().await;
                        let probe_batch = probe_batch?;
                        let unmatched: Vec<u32> = match bits.get(i) {
                            Some(row_bits) if !row_bits.is_empty() => row_bits
                                .iter()
                                .enumerate()
                                .filter(|(_, m)| !**m)
                                .map(|(row, _)| row as u32)
                                .collect(),
                            _ => (0..probe_batch.num_rows() as u32).collect(),
                        };
                        for b in unmatched_left_rows(&probe_batch, &unmatched, &right_types, &schema)? {
                            yield b;
                        }
                    }
                    bits_reservation.free();
                }
            }
        };

        Ok(Box::pin(AsyncBatchStream {
            schema: declared_schema,
            inner: Box::pin(inner),
        }))
    }
}

/// The shareable part of a partitioned build (`BuildSide::Partitioned`'s
/// fields): what each probe stream reads.
pub(super) struct GraceOuterBuildRef {
    pub(super) in_mem: Arc<Vec<Option<(RecordBatch, JoinHashMap)>>>,
    pub(super) partitions: Arc<PartitionedSpillFile>,
    pub(super) right_schema: Arc<Schema>,
    pub(super) n_partitions: usize,
}

impl GraceOuterBuild {
    /// Split into the shareable build and the reservation holding it.
    pub(super) fn into_parts(self) -> (GraceOuterBuildRef, MemoryReservation) {
        (
            GraceOuterBuildRef {
                in_mem: self.in_mem,
                partitions: self.partitions,
                right_schema: self.right_schema,
                n_partitions: self.n_partitions,
            },
            self.reservation,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn probe_and_emit(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    map: &JoinHashMap,
    left_keys: &[usize],
    right_keys: &[usize],
    residual: Option<&arneb_planner::PlanExpr>,
    join_type: ast::JoinType,
    output_schema: &Arc<Schema>,
    right_matched: &mut [bool],
) -> Result<Vec<RecordBatch>, ExecutionError> {
    let (l, r) = probe_match_pairs(
        left_batch,
        right_batch,
        map,
        left_keys,
        right_keys,
        residual,
        output_schema,
    )?;
    emit_probe_output(
        left_batch,
        right_batch,
        &l,
        &r,
        join_type,
        output_schema,
        right_matched,
    )
}

fn take_rows(batch: &RecordBatch, rows: Vec<u32>) -> Result<RecordBatch, ExecutionError> {
    if rows.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let indices = UInt32Array::from(rows);
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| compute::take(c, &indices, None))
        .collect::<Result<_, _>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Output schema for `left ++ right`, nullable on the side the join
/// pads with NULLs (as `HashJoinExec::build_output_schema`).
fn joined_schema(join_type: ast::JoinType, left: &Schema, right: &Schema) -> Arc<Schema> {
    let side = |schema: &Schema, nullable: bool| -> Vec<Field> {
        schema
            .fields()
            .iter()
            .map(|f| {
                if nullable {
                    Field::new(f.name(), f.data_type().clone(), true)
                } else {
                    f.as_ref().clone()
                }
            })
            .collect()
    };
    let mut fields = side(left, join_type.null_extends_left());
    fields.extend(side(right, join_type.null_extends_right()));
    Arc::new(Schema::new(fields))
}
