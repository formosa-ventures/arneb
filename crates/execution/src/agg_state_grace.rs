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
use crate::group_by_hash::{
    group_partition_assignments, group_partition_assignments_at, GroupByHash,
};
use crate::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use crate::spill::{PartitionedSpillFile, PartitionedSpillWriter, SpillFile};

/// Groups whose keys or state are materialised at once.
const CHUNK: usize = 8192;

/// Rows of a partition being split that are divided among its parts at
/// once.
const SPLIT_ROWS: usize = 16 * 1024;

/// How far a re-aggregated grace partition may be forced past a refusing
/// pool: four times an even share of what the aggregate spilled and holds
/// (`share`, the total over the partition count), and at least
/// [`MIN_PARTITION_BOUND`]. A partition larger than that is split again
/// (see [`Reloader`]); one huge group still fails.
pub(crate) fn partition_bound(share: usize) -> usize {
    share.saturating_mul(4).max(MIN_PARTITION_BOUND)
}

/// The least a partition may be forced to. The share is measured on the
/// spilled (compressed) rows, so an aggregate that spilled little has a
/// share below what even a one-group table and its accumulators take: TPC-H
/// q18 at 384 MiB spilled 20 KB (a 1.2 KB bound) and failed reloading a
/// partition of a few rows.
const MIN_PARTITION_BOUND: usize = 256 << 10;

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

pub(crate) struct PartitionedState {
    gbh: GroupByHash,
    accs: Vec<Box<dyn GroupedAccumulator>>,
    /// Grace partition of each group.
    parts: Vec<u8>,
    /// Slots `merge_from` reads from `accs` (at least the group count).
    slots: usize,
    /// What the state holds. Shrunk as a reload merges groups out of it
    /// and frees their payloads, so those bytes are counted once.
    reservation: MemoryReservation,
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
                matches!(
                    name.as_str(),
                    "ARRAY_AGG" | "MAX_N" | "MIN_N" | "MAX_BY_N" | "MIN_BY_N" | "APPROX_PERCENTILE"
                ) || name.starts_with("PERCENTILE_")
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
                reservation,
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
        write_partitioned(&mut self.writer, batch, partitions)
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
        let share = (self.state_bytes + spill_file.total_bytes()) / self.n_partitions.max(1);
        Ok(Box::new(StateGraceOutput {
            states: self.states,
            reload: Reloader::new(
                shape,
                accumulators,
                self.n_keys,
                true,
                memory_pool,
                share,
                None,
                spill_file,
            ),
            current: None,
        }))
    }
}

struct StateGraceOutput {
    states: Vec<PartitionedState>,
    reload: Reloader,
    current: Option<GroupedOutput>,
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
            match self.reload.next_partition(&mut self.states)? {
                Some(next) => self.current = Some(next),
                None => {
                    // Frees the partial states.
                    self.states.clear();
                    return Ok(None);
                }
            }
        }
    }
}

/// How many times a partition that does not fit is split again before the
/// aggregate gives up: 64 partitions per level, so a fourth level puts
/// 1/16.7M of the spilled keys in each.
pub(crate) const MAX_REPARTITION_DEPTH: u32 = 3;

/// A grace partition (or a part of one, after a split) still to be
/// re-aggregated.
struct Pending {
    /// `p12` for top-level partition 12, `p12.5` for its part 5, ...
    label: String,
    /// The hash level its rows and groups were last split at (0: top).
    level: u32,
    /// Its rows on disk.
    rows: Option<SpillFile>,
    /// Per state, the ids of its groups in this partition; `None` at the
    /// top level, where they are the groups whose `parts` entry is `top`.
    groups: Option<Vec<Vec<u32>>>,
    top: usize,
}

/// What building a partition came to.
enum Built {
    Output(Box<GroupedOutput>),
    /// The pool refused it past the bound before any state merged into it,
    /// while it held `groups` groups: it can be split and retried.
    TooLarge {
        groups: usize,
        bytes: usize,
    },
}

#[cfg(test)]
thread_local! {
    static SPLITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many partitions were split on this thread since the last call.
#[cfg(test)]
pub(crate) fn take_splits_for_test() -> usize {
    SPLITS.with(|s| s.replace(0))
}

/// Re-aggregates the grace partitions of a spilling aggregate one at a
/// time: from rows on disk ([`PartitionedSpillWriter`] output) and, in
/// state grace, from the groups the in-memory states hold in the
/// partition.
///
/// A partition is reserved as it is built, forced past a refusing pool up
/// to `bound` (see [`reserve_partition`]). One that needs more than that
/// (a partition holding more than its share, or the rest of the query
/// holding the pool) is not failed: while no state has merged into it, it
/// is dropped and split again into [`MAX_REPARTITION_DEPTH`]-bounded
/// levels of sub-partitions, by a hash with other seeds. Its rows are
/// re-read and written to the sub-partitions, its state groups divided
/// among them by key, and the sub-partitions are built in its place, each
/// under the same bound. Only a partition that cannot be split (one group,
/// or the depth limit) fails.
///
/// The check before the merge sees the group table and the accumulators
/// sized for every group, which for fixed-size state is the final size.
/// Variable-size state (`min`/`max` of strings, `array_agg` and
/// percentiles the rows could not rebuild exactly) is only known as it
/// merges, and once one state has merged the partition can no longer be
/// split: a partition that outgrows the bound then fails, however many
/// groups it holds. The merge hands what it frees in the states over from
/// their reservations, so only the growth beyond it counts against the
/// bound.
pub(crate) struct Reloader {
    shape: Arc<OutputShape>,
    /// `(name, is_count_star, distinct)` of each aggregate.
    accumulators: Vec<(String, bool, bool)>,
    n_keys: usize,
    /// Whether rows end with the `acc` tag column of state grace (see
    /// [`StateGrace`]); otherwise they are keys and aggregate inputs.
    tagged: bool,
    memory_pool: Arc<dyn MemoryPool>,
    bound: usize,
    /// Expected groups of a top-level partition built from rows alone.
    estimated_groups: Option<usize>,
    spill_file: PartitionedSpillFile,
    n_partitions: usize,
    next_top: usize,
    /// Split partitions, last to build first.
    pending: Vec<Pending>,
}

impl Reloader {
    /// `share`: a partition's even share of what the aggregate spilled and
    /// holds (see [`partition_bound`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        shape: Arc<OutputShape>,
        accumulators: Vec<(String, bool, bool)>,
        n_keys: usize,
        tagged: bool,
        memory_pool: Arc<dyn MemoryPool>,
        share: usize,
        estimated_groups: Option<usize>,
        spill_file: PartitionedSpillFile,
    ) -> Self {
        Self {
            shape,
            accumulators,
            n_keys,
            tagged,
            memory_pool,
            bound: partition_bound(share),
            estimated_groups,
            n_partitions: spill_file.n_partitions(),
            spill_file,
            next_top: 0,
            pending: Vec::new(),
        }
    }

    /// Builds the next non-empty partition (`None` when all are done).
    pub(crate) fn next_partition(
        &mut self,
        states: &mut [PartitionedState],
    ) -> Result<Option<GroupedOutput>, ExecutionError> {
        loop {
            let mut pending = match self.pending.pop() {
                Some(pending) => pending,
                None if self.next_top < self.n_partitions => {
                    let top = self.next_top;
                    self.next_top += 1;
                    let rows = self.spill_file.take_partition(top);
                    if rows.is_none() && states.is_empty() {
                        continue;
                    }
                    Pending {
                        label: format!("p{top}"),
                        level: 0,
                        rows,
                        groups: None,
                        top,
                    }
                }
                None => return Ok(None),
            };
            let groups = match pending.groups.take() {
                Some(groups) => groups,
                None => states
                    .iter()
                    .map(|state| {
                        state
                            .parts
                            .iter()
                            .enumerate()
                            .filter(|(_, &q)| usize::from(q) == pending.top)
                            .map(|(g, _)| g as u32)
                            .collect()
                    })
                    .collect(),
            };
            match self.build(&pending, &groups, states)? {
                Built::Output(output) => return Ok(Some(*output)),
                Built::TooLarge { groups: n, bytes } => {
                    self.split(pending, groups, states, n, bytes)?
                }
            }
        }
    }

    fn new_accumulators(&self) -> Result<Vec<Box<dyn GroupedAccumulator>>, ExecutionError> {
        self.accumulators
            .iter()
            .map(|(name, is_count_star, distinct)| {
                aggregate::create_grouped_accumulator(name, *is_count_star, *distinct)
            })
            .collect()
    }

    /// Builds one partition from its state groups (`groups`, per state)
    /// and its rows.
    fn build(
        &self,
        pending: &Pending,
        groups: &[Vec<u32>],
        states: &mut [PartitionedState],
    ) -> Result<Built, ExecutionError> {
        let mut reservation =
            MemoryConsumer::new(format!("HashAggregateExec.spill.{}", pending.label))
                .with_can_spill(false)
                .register(self.memory_pool.clone());
        let bound = self.bound;
        let too_large = |table: &GroupByHash, bytes: usize| {
            Ok(Built::TooLarge {
                groups: table.num_groups(),
                bytes,
            })
        };

        if groups.iter().all(Vec::is_empty) {
            // Rows only: fold them as they are read. Nothing on disk is
            // consumed, so a refusal can still split the partition.
            let estimated = (pending.level == 0)
                .then_some(self.estimated_groups)
                .flatten();
            let mut table = GroupByHash::with_estimated_groups(estimated);
            let mut accs = self.new_accumulators()?;
            if let Some(file) = &pending.rows {
                for batch in file.open_reader()? {
                    let batch = batch?;
                    let columns = batch.columns();
                    let ids = table.get_group_ids(&columns[..self.n_keys])?;
                    self.fold_rows(&mut accs, table.num_groups(), &ids, columns)?;
                    let bytes = state_bytes(&table, &accs);
                    if !fits(&mut reservation, bytes, bound)? {
                        return too_large(&table, bytes);
                    }
                }
            }
            return Ok(Built::Output(Box::new(GroupedOutput::new(
                self.shape.clone(),
                table,
                accs,
                Some(reservation),
                None,
            ))));
        }

        let mut table = GroupByHash::new();
        // The keys first, so the group set is final before any state merges.
        let mut ids_of: Vec<Vec<u32>> = Vec::with_capacity(states.len());
        for (state, groups) in states.iter().zip(groups) {
            let mut ids = Vec::with_capacity(groups.len());
            for chunk in groups.chunks(CHUNK) {
                let keys = state.gbh.build_group_ids(chunk)?;
                ids.extend(table.get_group_ids(&keys)?);
                if !fits(&mut reservation, table.heap_bytes(), bound)? {
                    return too_large(&table, table.heap_bytes());
                }
            }
            ids_of.push(ids);
        }
        if let Some(file) = &pending.rows {
            for batch in file.open_reader()? {
                let batch = batch?;
                table.get_group_ids(&batch.columns()[..self.n_keys])?;
                if !fits(&mut reservation, table.heap_bytes(), bound)? {
                    return too_large(&table, table.heap_bytes());
                }
            }
        }

        let n = table.num_groups();
        if n >= SKIP_GROUP as usize {
            return Err(ExecutionError::InvalidOperation(format!(
                "aggregate state grace: {n} groups in one partition"
            )));
        }
        let mut accs = self.new_accumulators()?;
        for acc in &mut accs {
            acc.ensure_capacity(n);
        }
        let bytes = state_bytes(&table, &accs);
        if !fits(&mut reservation, bytes, bound)? {
            return too_large(&table, bytes);
        }
        // Past this point the partition cannot be split, so a refusal
        // fails the query. What the merge moves out of the states is
        // handed over from their reservations; only what the partition
        // holds beyond that is net new, and it is forced up to `bound` as
        // everywhere else.
        let mut handed_over = 0usize;
        let cannot_split = |err: ExecutionError, limit: usize| match err {
            ExecutionError::ResourceExhausted(msg) => ExecutionError::ResourceExhausted(format!(
                "aggregate spill partition {} grew past {limit} bytes after its \
                     partial states merged, so it cannot be split further: {msg}",
                pending.label
            )),
            other => other,
        };
        for (state, (groups, ids)) in states.iter_mut().zip(groups.iter().zip(&ids_of)) {
            if groups.is_empty() {
                continue;
            }
            let mut remap = vec![SKIP_GROUP; state.slots];
            for (&g, &id) in groups.iter().zip(ids) {
                remap[g as usize] = id;
            }
            let before: usize = state.accs.iter().map(|a| a.heap_bytes(0)).sum();
            for (acc, from) in accs.iter_mut().zip(&mut state.accs) {
                acc.merge_from(from.as_ref(), &remap)?;
                // These groups are done in the state; free what can be.
                for &g in groups {
                    from.release_payloads(g as usize..g as usize + 1);
                }
            }
            let after: usize = state.accs.iter().map(|a| a.heap_bytes(0)).sum();
            let freed = before.saturating_sub(after).min(state.reservation.size());
            state.reservation.shrink(freed);
            handed_over += freed;
            let limit = bound.saturating_add(handed_over);
            reserve_partition(&mut reservation, state_bytes(&table, &accs), limit)
                .map_err(|err| cannot_split(err, limit))?;
        }
        drop(ids_of);

        if let Some(file) = &pending.rows {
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
                self.fold_rows(&mut accs, n, &ids, columns)?;
                let limit = bound.saturating_add(handed_over);
                reserve_partition(&mut reservation, state_bytes(&table, &accs), limit)
                    .map_err(|err| cannot_split(err, limit))?;
            }
        }
        Ok(Built::Output(Box::new(GroupedOutput::new(
            self.shape.clone(),
            table,
            accs,
            Some(reservation),
            None,
        ))))
    }

    /// Folds rows (keys, aggregate inputs and, when tagged, the `acc` tag)
    /// into `accs` at `ids`.
    fn fold_rows(
        &self,
        accs: &mut [Box<dyn GroupedAccumulator>],
        n_groups: usize,
        ids: &[u32],
        columns: &[ArrayRef],
    ) -> Result<(), ExecutionError> {
        let tags = self
            .tagged
            .then(|| columns[columns.len() - 1].as_primitive::<UInt32Type>())
            .filter(|tags| tags.null_count() < tags.len());
        for (i, acc) in accs.iter_mut().enumerate() {
            acc.ensure_capacity(n_groups);
            let values = &columns[self.n_keys + i];
            let Some(tags) = tags else {
                acc.add_input(ids, values)?;
                continue;
            };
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
        Ok(())
    }

    /// Splits a partition that did not fit into sub-partitions at the next
    /// hash level, to be built in its place.
    fn split(
        &mut self,
        pending: Pending,
        groups: Vec<Vec<u32>>,
        states: &[PartitionedState],
        groups_held: usize,
        bytes: usize,
    ) -> Result<(), ExecutionError> {
        let Pending {
            label, level, rows, ..
        } = pending;
        if groups_held <= 1 {
            return Err(ExecutionError::ResourceExhausted(format!(
                "aggregate spill partition {label}: a single group needs more than \
                 {} bytes ({bytes} requested past a full pool), so it cannot be split \
                 any further",
                self.bound
            )));
        }
        let level = level + 1;
        if level > MAX_REPARTITION_DEPTH {
            return Err(ExecutionError::ResourceExhausted(format!(
                "aggregate spill partition {label} still needs more than {} bytes \
                 ({bytes} requested past a full pool, {groups_held} groups) after \
                 {MAX_REPARTITION_DEPTH} repartitions",
                self.bound
            )));
        }
        let fanout = self.n_partitions;
        tracing::info!(
            target: "arneb::mem",
            operator = "HashAggregateExec",
            partition = %label,
            level,
            groups = groups_held,
            requested_bytes = bytes,
            bound_bytes = self.bound,
            rows_bytes = rows.as_ref().map_or(0, SpillFile::bytes_written),
            "agg-spill: repartitioning a partition that does not fit"
        );
        #[cfg(test)]
        SPLITS.with(|s| s.set(s.get() + 1));

        // The split's own memory is deliberately not reserved: the group
        // ids divided among the parts, and up to `SPLIT_ROWS` gathered rows,
        // their concatenation and each part's `take`. It is small next to
        // the bound and freed before any part builds.
        let mut child_groups: Vec<Vec<Vec<u32>>> = vec![vec![Vec::new(); states.len()]; fanout];
        for (s, (state, groups)) in states.iter().zip(&groups).enumerate() {
            for chunk in groups.chunks(CHUNK) {
                let keys = state.gbh.build_group_ids(chunk)?;
                let assigned = group_partition_assignments_at(&keys, fanout, level)?;
                for (&g, &q) in chunk.iter().zip(&assigned) {
                    child_groups[q as usize][s].push(g);
                }
            }
        }
        drop(groups);
        let mut child_rows = match rows {
            Some(file) => {
                let mut writer =
                    PartitionedSpillWriter::new(file.schema(), fanout, "agg_grace_split");
                // The partition's batches are already small (a 64th of the
                // input's): gather them so each part gets more than a few
                // rows per write.
                let mut gathered = Vec::new();
                let mut gathered_rows = 0;
                let mut reader = file.open_reader()?.peekable();
                while let Some(batch) = reader.next() {
                    let batch = batch?;
                    gathered_rows += batch.num_rows();
                    gathered.push(batch);
                    if gathered_rows < SPLIT_ROWS && reader.peek().is_some() {
                        continue;
                    }
                    let batch = compute::concat_batches(&file.schema(), &gathered)?;
                    gathered.clear();
                    gathered_rows = 0;
                    let assigned = group_partition_assignments_at(
                        &batch.columns()[..self.n_keys],
                        fanout,
                        level,
                    )?;
                    write_partitioned(&mut writer, &batch, &assigned)?;
                }
                // The partition's own file is removed once split.
                drop(file);
                Some(writer.finish()?)
            }
            None => None,
        };
        for (q, groups) in child_groups.into_iter().enumerate().rev() {
            let rows = child_rows.as_mut().and_then(|f| f.take_partition(q));
            if rows.is_none() && groups.iter().all(Vec::is_empty) {
                continue;
            }
            self.pending.push(Pending {
                label: format!("{label}.{q}"),
                level,
                rows,
                groups: Some(groups),
                top: 0,
            });
        }
        Ok(())
    }
}

fn state_bytes(table: &GroupByHash, accs: &[Box<dyn GroupedAccumulator>]) -> usize {
    table.heap_bytes() + accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>()
}

/// [`reserve_partition`], with a refusal past the bound as `false`.
fn fits(
    reservation: &mut MemoryReservation,
    bytes: usize,
    bound: usize,
) -> Result<bool, ExecutionError> {
    match reserve_partition(reservation, bytes, bound) {
        Ok(()) => Ok(true),
        Err(ExecutionError::ResourceExhausted(_)) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Writes the rows of `batch` to the partitions `partitions` gives.
fn write_partitioned(
    writer: &mut PartitionedSpillWriter,
    batch: &RecordBatch,
    partitions: &[u32],
) -> Result<(), ExecutionError> {
    let mut buckets: Vec<Vec<u32>> = vec![Vec::new(); writer.n_partitions()];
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
        writer.write_partition(p, &part)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_pool::GreedyMemoryPool;
    use arneb_common::types::ColumnInfo;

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
        // A small share still lets a partition hold a one-group table.
        assert_eq!(partition_bound(100), MIN_PARTITION_BOUND);
        let bound = partition_bound(1 << 20);
        assert_eq!(bound, 4 << 20);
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

    const GROUPS: usize = 256;
    /// Bytes of each group's `max` string in the state.
    const VALUE: usize = 4096;

    /// A one-partition state grace of `max(v) GROUP BY k` whose state holds
    /// `GROUPS` strings of `VALUE` bytes (1 MiB, four times the 256 KiB
    /// bound), reserved against `pool`, then `rows` more input rows of
    /// `row_value` bytes each for the same keys. The reload runs with a
    /// zero share, so the bound is the 256 KiB floor.
    fn max_state_reloader(
        pool: &Arc<dyn MemoryPool>,
        rows: usize,
        row_value: usize,
    ) -> (Reloader, Vec<PartitionedState>) {
        use arrow::array::{Int64Array, StringArray};
        let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(0..GROUPS as i64));
        let mut gbh = GroupByHash::new();
        let ids = gbh.get_group_ids(&[keys]).unwrap();
        let mut acc = aggregate::create_grouped_accumulator("MAX", false, false).unwrap();
        acc.ensure_capacity(GROUPS);
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..GROUPS).map(|g| format!("{g:0>VALUE$}")),
        ));
        acc.add_input(&ids, &values).unwrap();
        let mut reservation = MemoryConsumer::new("state").register(pool.clone());
        reservation
            .try_grow(gbh.heap_bytes() + acc.heap_bytes(0))
            .unwrap();
        let columns = [
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
        ];
        let mut grace = StateGrace::new(
            &columns,
            1,
            &["MAX".to_string()],
            1,
            vec![StateTable {
                gbh,
                accs: vec![acc],
                reservation,
            }],
        )
        .unwrap();
        if rows > 0 {
            let keys: ArrayRef = Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|r| (r % GROUPS) as i64),
            ));
            let values: ArrayRef = Arc::new(StringArray::from_iter_values(
                (0..rows).map(|r| format!("z{r:0>row_value$}")),
            ));
            grace.add_rows(&[keys, values]).unwrap();
        }
        let spill_file = grace.writer.finish().unwrap();
        let shape = Arc::new(crate::agg_output::OutputShape::new(
            &[
                ColumnInfo {
                    name: "k".into(),
                    data_type: arneb_common::types::DataType::Int64,
                    nullable: false,
                },
                ColumnInfo {
                    name: "v".into(),
                    data_type: arneb_common::types::DataType::Utf8,
                    nullable: true,
                },
            ],
            None,
            1,
            1,
        ));
        let reload = Reloader::new(
            shape,
            vec![("MAX".to_string(), false, false)],
            1,
            true,
            pool.clone(),
            0,
            None,
            spill_file,
        );
        (reload, grace.states)
    }

    /// The merge hands the string payloads over from the state's
    /// reservation instead of counting them twice, so a partition whose
    /// merged state is four times the bound reloads under a full pool, and
    /// the rows folded after it are bounded by what is net new.
    #[test]
    fn merged_state_is_handed_over_not_double_counted() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 << 20));
        let (mut reload, mut states) = max_state_reloader(&pool, 64, 64);
        let held = states[0].reservation.size();
        assert!(held > 4 * MIN_PARTITION_BOUND, "state holds {held}");
        // The rest of the query fills the pool.
        let mut other = MemoryConsumer::new("other").register(pool.clone());
        other.try_grow((8 << 20) - pool.reserved()).unwrap();
        let before = pool.reserved();

        let mut out = reload
            .next_partition(&mut states)
            .unwrap()
            .expect("the partition builds");
        // The state gave its payloads back: what it still holds is its
        // keys and slots, a small part of what it held.
        let left = states[0].reservation.size();
        assert!(left < held / 4, "state still holds {left} of {held}");
        // Net growth past the full pool stays within the bound.
        let grew = pool.reserved().saturating_sub(before);
        assert!(
            grew <= MIN_PARTITION_BOUND,
            "the reload forced {grew} bytes past a full pool"
        );
        assert_eq!(take_splits_for_test(), 0);
        let mut groups = 0;
        while let Some(batch) = out.next_batch().unwrap() {
            groups += batch.num_rows();
        }
        assert_eq!(groups, GROUPS);
        drop(out);
        assert!(reload.next_partition(&mut states).unwrap().is_none());
        drop(states);
        other.free();
        assert_eq!(pool.reserved(), 0);
    }

    /// Rows folded after the merge that grow the partition past the bound
    /// (beyond what the states handed over) fail: the forced growth is
    /// bounded even though the partition can no longer be split.
    #[test]
    fn growth_after_the_merge_is_bounded() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 << 20));
        // 512 rows of 2 KiB each replace the 4 KiB maxima... with larger
        // ("z" sorts after digits) strings: 1 MiB of net growth.
        let (mut reload, mut states) = max_state_reloader(&pool, 2 * GROUPS, 2 * VALUE);
        let mut other = MemoryConsumer::new("other").register(pool.clone());
        other.try_grow((8 << 20) - pool.reserved()).unwrap();
        let err = reload.next_partition(&mut states).err().expect("refused");
        let msg = err.to_string();
        assert!(
            matches!(err, ExecutionError::ResourceExhausted(_))
                && msg.contains("after its partial states merged"),
            "{msg}"
        );
        drop(states);
        other.free();
        assert_eq!(pool.reserved(), 0);
    }
}
