//! Grace partitioning of aggregate *state* for a multi-partition
//! `HashAggregateExec` whose partial states cannot be merged into one table
//! under the query's memory cap (#513).
//!
//! Each input partition builds its own partial state; the merge normally
//! folds them into one group table. When the pool cannot hold that table
//! next to the partials still waiting, the states (the table merged so far
//! and the partials left) stay as they are and the output is built one
//! grace partition (key hash) at a time instead:
//!
//! - Every state's groups are assigned to the partitions by key hash, the
//!   same hash the rows on disk are partitioned by. One byte per group.
//! - `ARRAY_AGG` and percentile state, which grows with the input, is
//!   written to its partition as input rows tagged with the accumulator
//!   ([`GroupedAccumulator::state_as_input`], as `agg_resident_spill` does)
//!   and freed. So is every row the partials could not hold (untagged).
//! - For each partition, a new table first takes the keys of every state's
//!   groups in that partition and of the partition's rows on disk. Its
//!   group set is then final: each state merges into it with `merge_from`,
//!   its groups of other partitions mapped to [`SKIP_GROUP`], so their
//!   state is not added anywhere (summed into a spare slot, it could
//!   overflow where no real group does). The rows on disk are folded in
//!   last, and the partition is emitted and dropped before the next one.
//!
//! The fixed-size state of the states (SUM, COUNT, AVG, ...) cannot be
//! written as rows, so it stays in memory until the last partition is
//! emitted; only one partition's table exists beside it. Building each
//! partition walks every state once, so this costs about one merge per
//! partition. It only runs when the plain merge would not fit.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arrow::array::{new_null_array, Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};

use crate::agg_output::{GroupedOutput, OutputShape, OutputSource};
use crate::aggregate::{self, GroupedAccumulator, SKIP_GROUP};
use crate::group_by_hash::{group_partition_assignments, GroupByHash};
use crate::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use crate::spill::{PartitionedSpillFile, PartitionedSpillWriter};

/// Groups whose keys or state are materialised at once.
const CHUNK: usize = 8192;

/// How far a re-aggregated grace partition may be forced past a refusing
/// pool: four times an even share of what the aggregate spilled and holds
/// (`share`, the total over the partition count). A skewed partition, far
/// larger than that (one huge group, say), still fails.
pub(crate) fn partition_bound(share: usize) -> usize {
    share.saturating_mul(4)
}

/// Reserves `bytes` for a grace partition being re-aggregated. A partition
/// cannot spill any further, so when the pool refuses, the bytes are forced
/// (as for other consumers that cannot spill) up to `bound`; past it, the
/// refusal stands. A spilling aggregate holds its state while the rest of
/// the query also holds memory, so a strict reservation here would fail
/// for want of a partition's share even though the rest of the aggregate
/// already spilled.
pub(crate) fn reserve_partition(
    reservation: &mut MemoryReservation,
    bytes: usize,
    bound: usize,
) -> Result<(), ExecutionError> {
    match reservation.try_resize(bytes) {
        Err(ExecutionError::ResourceExhausted(_)) if bytes <= bound => {
            reservation.grow(bytes - reservation.size());
            Ok(())
        }
        other => other,
    }
}

/// One aggregate state: a group table, its accumulators and the
/// reservation that holds them.
pub(crate) struct StateTable {
    pub(crate) gbh: GroupByHash,
    pub(crate) accs: Vec<Box<dyn GroupedAccumulator>>,
    pub(crate) reservation: MemoryReservation,
}

struct PartitionedState {
    gbh: GroupByHash,
    accs: Vec<Box<dyn GroupedAccumulator>>,
    /// Grace partition of each group.
    parts: Vec<u8>,
    /// Slots `merge_from` reads from `accs` (at least the group count).
    slots: usize,
    _reservation: MemoryReservation,
}

/// What a state-grace aggregate wrote, for the `arneb::mem` log.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct StateGraceStats {
    pub(crate) states: usize,
    pub(crate) state_groups: usize,
    pub(crate) state_rows: usize,
    pub(crate) input_rows: usize,
}

#[cfg(test)]
thread_local! {
    static LAST_STATS: std::cell::Cell<Option<StateGraceStats>> =
        const { std::cell::Cell::new(None) };
}

/// What the last state-grace aggregate on this thread did, clearing it.
#[cfg(test)]
pub(crate) fn take_stats_for_test() -> Option<StateGraceStats> {
    LAST_STATS.with(std::cell::Cell::take)
}

/// Collects the states and the rows of a state-grace aggregate.
pub(crate) struct StateGrace {
    /// Keys, aggregate inputs, then `acc` (`NULL`: an input row for every
    /// accumulator; `i`: a row of accumulator `i`'s state).
    schema: SchemaRef,
    n_keys: usize,
    n_partitions: usize,
    states: Vec<PartitionedState>,
    /// What the states hold.
    state_bytes: usize,
    writer: PartitionedSpillWriter,
    stats: StateGraceStats,
}

impl StateGrace {
    /// Takes over `states`. `columns` are the key and aggregate input fields
    /// of the rows; `names` the aggregate function names.
    pub(crate) fn new(
        columns: &[Field],
        n_keys: usize,
        names: &[String],
        n_partitions: usize,
        states: Vec<StateTable>,
    ) -> Result<Self, ExecutionError> {
        if n_partitions > usize::from(u8::MAX) + 1 {
            return Err(ExecutionError::InvalidOperation(format!(
                "aggregate state grace: {n_partitions} partitions do not fit a byte"
            )));
        }
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .cloned()
                .chain(std::iter::once(Field::new("acc", DataType::UInt32, true)))
                .collect::<Vec<_>>(),
        ));
        let mut grace = Self {
            writer: PartitionedSpillWriter::new(schema.clone(), n_partitions, "agg_state_grace"),
            schema,
            n_keys,
            n_partitions,
            states: Vec::with_capacity(states.len()),
            state_bytes: 0,
            stats: StateGraceStats::default(),
        };
        // State that grows with the input is written out as rows.
        let as_rows: Vec<usize> = names
            .iter()
            .enumerate()
            .filter(|(_, name)| {
                let name = name.to_ascii_uppercase();
                name == "ARRAY_AGG" || name.starts_with("PERCENTILE_")
            })
            .map(|(i, _)| i)
            .collect();
        for state in states {
            let StateTable {
                gbh,
                mut accs,
                mut reservation,
            } = state;
            let groups = gbh.num_groups();
            if groups == 0 {
                continue;
            }
            let mut parts = Vec::with_capacity(groups);
            reservation.grow(groups);
            for start in (0..groups).step_by(CHUNK) {
                let chunk = start..groups.min(start + CHUNK);
                let keys = gbh.build_group_range(chunk.clone())?;
                let assigned = group_partition_assignments(&keys, n_partitions)?;
                parts.extend(assigned.iter().map(|&p| p as u8));
                for &i in &as_rows {
                    grace.write_state_rows(&keys, &assigned, chunk.clone(), &mut accs, i)?;
                }
            }
            let bytes =
                gbh.heap_bytes() + groups + accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>();
            reservation.shrink(reservation.size().saturating_sub(bytes));
            grace.state_bytes += bytes;
            let slots = accs.iter().map(|a| a.num_groups()).fold(groups, usize::max);
            grace.stats.states += 1;
            grace.stats.state_groups += groups;
            grace.states.push(PartitionedState {
                gbh,
                accs,
                parts,
                slots,
                _reservation: reservation,
            });
        }
        Ok(grace)
    }

    /// Writes accumulator `i`'s state of `chunk` (whose keys and partitions
    /// are given) as tagged rows and frees it. State that rows cannot
    /// rebuild exactly stays in memory.
    fn write_state_rows(
        &mut self,
        keys: &[ArrayRef],
        assigned: &[u32],
        chunk: std::ops::Range<usize>,
        accs: &mut [Box<dyn GroupedAccumulator>],
        i: usize,
    ) -> Result<(), ExecutionError> {
        let n_inputs = accs.len();
        let input_type = self.schema.field(self.n_keys + i).data_type().clone();
        let Some((ids, values)) = accs[i].state_as_input(chunk.clone(), &input_type)? else {
            return Ok(());
        };
        let start = chunk.start as u32;
        let idx = UInt32Array::from_iter_values(ids.iter().map(|&g| g - start));
        let len = ids.len();
        let mut columns = keys
            .iter()
            .map(|k| compute::take(k, &idx, None).map_err(ExecutionError::from))
            .collect::<Result<Vec<_>, _>>()?;
        for j in 0..n_inputs {
            columns.push(if j == i {
                values.clone()
            } else {
                new_null_array(self.schema.field(self.n_keys + j).data_type(), len)
            });
        }
        columns.push(Arc::new(UInt32Array::from(vec![i as u32; len])));
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        let partitions: Vec<u32> = ids
            .iter()
            .map(|&g| assigned[(g - start) as usize])
            .collect();
        self.write_partitioned(&batch, &partitions)?;
        self.stats.state_rows += len;
        accs[i].release_payloads(chunk);
        Ok(())
    }

    fn write_partitioned(
        &mut self,
        batch: &RecordBatch,
        partitions: &[u32],
    ) -> Result<(), ExecutionError> {
        let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); self.n_partitions];
        for (row, &p) in partitions.iter().enumerate() {
            buckets[p as usize].push(row as u32);
        }
        for (p, rows) in buckets.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let part = if rows.len() == batch.num_rows() {
                batch.clone()
            } else {
                compute::take_record_batch(batch, &UInt32Array::from(rows))?
            };
            self.writer.write_partition(p, &part)?;
        }
        Ok(())
    }

    /// Adds input rows (evaluated keys, then aggregate inputs).
    pub(crate) fn add_rows(&mut self, columns: &[ArrayRef]) -> Result<(), ExecutionError> {
        let n = columns.first().map_or(0, |c| c.len());
        if n == 0 {
            return Ok(());
        }
        let partitions = group_partition_assignments(&columns[..self.n_keys], self.n_partitions)?;
        let batch = RecordBatch::try_new(
            self.schema.clone(),
            columns
                .iter()
                .cloned()
                .chain(std::iter::once(new_null_array(&DataType::UInt32, n)))
                .collect(),
        )?;
        self.write_partitioned(&batch, &partitions)?;
        self.stats.input_rows += n;
        Ok(())
    }

    /// Ends the input: the output builds and emits one partition at a time.
    pub(crate) fn finish(
        self,
        shape: Arc<OutputShape>,
        accumulators: Vec<(String, bool, bool)>,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn OutputSource>, ExecutionError> {
        let spill_file = self.writer.finish()?;
        tracing::info!(
            target: "arneb::mem",
            operator = "HashAggregateExec",
            n_partitions = self.n_partitions,
            states = self.stats.states,
            state_groups = self.stats.state_groups,
            state_rows = self.stats.state_rows,
            input_rows = self.stats.input_rows,
            spilled_bytes = spill_file.total_bytes(),
            "state-grace-agg: merging partial states by partition"
        );
        #[cfg(test)]
        LAST_STATS.with(|s| s.set(Some(self.stats)));
        Ok(Box::new(StateGraceOutput {
            shape,
            states: self.states,
            share: (self.state_bytes + spill_file.total_bytes()) / self.n_partitions.max(1),
            spill_file,
            n_keys: self.n_keys,
            n_partitions: self.n_partitions,
            next_partition: 0,
            current: None,
            accumulators,
            memory_pool,
        }))
    }
}

struct StateGraceOutput {
    shape: Arc<OutputShape>,
    states: Vec<PartitionedState>,
    /// A partition's even share of the states and rows: what
    /// [`partition_bound`] scales.
    share: usize,
    spill_file: PartitionedSpillFile,
    n_keys: usize,
    n_partitions: usize,
    next_partition: usize,
    current: Option<GroupedOutput>,
    /// `(name, is_count_star, distinct)` of each aggregate.
    accumulators: Vec<(String, bool, bool)>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl StateGraceOutput {
    fn state_bytes(table: &GroupByHash, accs: &[Box<dyn GroupedAccumulator>]) -> usize {
        table.heap_bytes() + accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>()
    }

    /// Builds partition `p` from every state's groups in it and its rows.
    fn build_partition(&mut self, p: usize) -> Result<GroupedOutput, ExecutionError> {
        let mut reservation = MemoryConsumer::new(format!("HashAggregateExec.spill.p{p}"))
            .with_can_spill(false)
            .register(self.memory_pool.clone());
        let bound = partition_bound(self.share);
        let mut table = GroupByHash::new();
        // The keys first, so the group set is final before any state merges.
        let mut selected: Vec<(Vec<u32>, Vec<u32>)> = Vec::with_capacity(self.states.len());
        for state in &self.states {
            let groups: Vec<u32> = state
                .parts
                .iter()
                .enumerate()
                .filter(|(_, &q)| usize::from(q) == p)
                .map(|(g, _)| g as u32)
                .collect();
            let mut ids = Vec::with_capacity(groups.len());
            for chunk in groups.chunks(CHUNK) {
                let keys = state.gbh.build_group_ids(chunk)?;
                ids.extend(table.get_group_ids(&keys)?);
                reserve_partition(&mut reservation, table.heap_bytes(), bound)?;
            }
            selected.push((groups, ids));
        }
        let file = self.spill_file.take_partition(p);
        if let Some(file) = &file {
            for batch in file.open_reader()? {
                let batch = batch?;
                table.get_group_ids(&batch.columns()[..self.n_keys])?;
                reserve_partition(&mut reservation, table.heap_bytes(), bound)?;
            }
        }

        let n = table.num_groups();
        if n >= SKIP_GROUP as usize {
            return Err(ExecutionError::InvalidOperation(format!(
                "aggregate state grace: {n} groups in one partition"
            )));
        }
        let mut accs: Vec<Box<dyn GroupedAccumulator>> = self
            .accumulators
            .iter()
            .map(|(name, is_count_star, distinct)| {
                aggregate::create_grouped_accumulator(name, *is_count_star, *distinct)
            })
            .collect::<Result<_, _>>()?;
        for acc in &mut accs {
            acc.ensure_capacity(n);
        }
        reserve_partition(&mut reservation, Self::state_bytes(&table, &accs), bound)?;
        for (state, (groups, ids)) in self.states.iter_mut().zip(&selected) {
            if groups.is_empty() {
                continue;
            }
            let mut remap = vec![SKIP_GROUP; state.slots];
            for (&g, &id) in groups.iter().zip(ids) {
                remap[g as usize] = id;
            }
            for (acc, from) in accs.iter_mut().zip(&mut state.accs) {
                acc.merge_from(from.as_ref(), &remap)?;
                // These groups are done in the state; free what can be.
                for &g in groups {
                    from.release_payloads(g as usize..g as usize + 1);
                }
            }
            reserve_partition(&mut reservation, Self::state_bytes(&table, &accs), bound)?;
        }
        drop(selected);

        if let Some(file) = file {
            for batch in file.open_reader()? {
                let batch = batch?;
                let columns = batch.columns();
                let ids = table
                    .lookup_group_ids(&columns[..self.n_keys])?
                    .into_iter()
                    .collect::<Option<Vec<u32>>>()
                    .ok_or_else(|| {
                        ExecutionError::InvalidOperation("unknown state grace key".into())
                    })?;
                let tags = columns[columns.len() - 1].as_primitive::<UInt32Type>();
                for (i, acc) in accs.iter_mut().enumerate() {
                    let values = &columns[self.n_keys + i];
                    if tags.null_count() == tags.len() {
                        acc.add_input(&ids, values)?;
                        continue;
                    }
                    let take: Vec<u32> = (0..tags.len() as u32)
                        .filter(|&r| tags.is_null(r as usize) || tags.value(r as usize) == i as u32)
                        .collect();
                    if take.is_empty() {
                        continue;
                    }
                    let rows: Vec<u32> = take.iter().map(|&r| ids[r as usize]).collect();
                    let values = compute::take(values, &UInt32Array::from(take), None)?;
                    acc.add_input(&rows, &values)?;
                }
                reserve_partition(&mut reservation, Self::state_bytes(&table, &accs), bound)?;
            }
        }
        Ok(GroupedOutput::new(
            self.shape.clone(),
            table,
            accs,
            Some(reservation),
            None,
        ))
    }
}

impl OutputSource for StateGraceOutput {
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, ExecutionError> {
        loop {
            if let Some(current) = self.current.as_mut() {
                if let Some(batch) = current.next_batch()? {
                    return Ok(Some(batch));
                }
                // Frees the partition's state before the next one builds.
                self.current = None;
            }
            if self.next_partition >= self.n_partitions {
                // Frees the partial states.
                self.states.clear();
                return Ok(None);
            }
            let p = self.next_partition;
            self.next_partition += 1;
            self.current = Some(self.build_partition(p)?);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_pool::GreedyMemoryPool;

    /// A partition is forced past a full pool up to its bound, and
    /// refused beyond it.
    #[test]
    fn partitions_are_forced_only_up_to_their_bound() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1000));
        let mut other = MemoryConsumer::new("other").register(pool.clone());
        other.try_grow(1000).unwrap();
        let mut partition = MemoryConsumer::new("partition")
            .with_can_spill(false)
            .register(pool.clone());
        let bound = partition_bound(100);
        reserve_partition(&mut partition, 300, bound).unwrap();
        assert_eq!(partition.size(), 300);
        reserve_partition(&mut partition, bound, bound).unwrap();
        assert_eq!(partition.size(), bound);
        assert!(matches!(
            reserve_partition(&mut partition, bound + 1, bound),
            Err(ExecutionError::ResourceExhausted(_))
        ));
        assert_eq!(partition.size(), bound);
        partition.free();
        other.free();
        assert_eq!(pool.reserved(), 0);
    }
}
