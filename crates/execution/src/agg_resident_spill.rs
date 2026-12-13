//! Resident groups of a spilling hash aggregate (#316, #384).
//!
//! When the pool refuses a batch, `HashAggregateExec` keeps the groups it
//! has admitted so far (the *resident* groups) and spills the rows of every
//! other group to hash partitions. This module handles the later rows of
//! the resident groups:
//!
//! - They are folded into the resident state in memory while the
//!   reservation can grow, so fixed-size state (SUM, COUNT, AVG, fixed-width
//!   MIN/MAX) costs no spill I/O at all (#384).
//! - When the reservation cannot grow, the resident groups are split into
//!   up to [`FANOUT`] contiguous id ranges and the range with the most rows
//!   in the refused batch is *evicted*: every accumulator that can express
//!   its state as input rows ([`GroupedAccumulator::state_as_input`]) writes
//!   them to that range's spill partition and frees the state. Later rows of
//!   an evicted range are written behind the state rows (#316).
//! - At the end, the ranges still in memory are emitted first, freeing
//!   their state; then each evicted range is replayed (state rows, then
//!   later rows, in order) into the same accumulators and emitted. The
//!   output is pulled range by range ([`ResidentGroups::next_range`]), so
//!   only the batch being built exists beside the state (#247). A replay
//!   that does not fit evicts a sub-range of that range the same way, so
//!   only a single group whose state outgrows the pool fails with `53200`.
//!
//! Fixed-size state stays in memory throughout: it cannot grow, so the
//! later rows of an evicted range fold into it at replay. Each spilled row
//! carries an `acc` column: NULL for an input row, which every accumulator
//! takes, `i` for a row holding accumulator `i`'s state, which only that
//! accumulator takes. Rows reach each accumulator in their original order,
//! so `ARRAY_AGG` keeps arrival order.

use std::ops::Range;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arrow::array::{new_null_array, Array, ArrayRef, AsArray, RecordBatch, UInt32Array};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};

use crate::aggregate::GroupedAccumulator;
use crate::group_by_hash::GroupByHash;
use crate::memory_pool::MemoryReservation;
use crate::spill::{PartitionedSpillFile, PartitionedSpillWriter};

/// Id ranges a set of resident groups is split into for eviction.
const FANOUT: usize = 64;
/// Groups whose state is converted to rows at once while evicting.
const STATE_CHUNK: usize = 1024;

/// What the resident groups wrote to disk, for the `arneb::mem` log.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct ResidentSpillStats {
    /// Id ranges evicted, at every level.
    pub(crate) evicted_ranges: usize,
    /// Rows holding accumulator state.
    pub(crate) state_rows: usize,
    /// Input rows of evicted ranges.
    pub(crate) input_rows: usize,
    /// Bytes written for both.
    pub(crate) bytes: usize,
}

#[cfg(test)]
thread_local! {
    static LAST_STATS: std::cell::Cell<Option<ResidentSpillStats>> =
        const { std::cell::Cell::new(None) };
}

/// Remembers what the last spilling aggregate on this thread wrote.
#[cfg(test)]
pub(crate) fn record_for_test(stats: ResidentSpillStats) {
    LAST_STATS.with(|s| s.set(Some(stats)));
}

/// What the last spilling aggregate on this thread wrote for its resident
/// groups, clearing it; `None` if none spilled with resident groups.
#[cfg(test)]
pub(crate) fn take_stats_for_test() -> Option<ResidentSpillStats> {
    LAST_STATS.with(std::cell::Cell::take)
}

/// Where emitting the resident groups has got to: a stack of levels, the
/// top one being replayed or emitted (see [`ResidentGroups::next_range`]).
pub(crate) struct Finish {
    stack: Vec<Frame>,
}

impl Finish {
    /// Starts emitting every group of `level`.
    pub(crate) fn new(level: Level) -> Self {
        Self {
            stack: vec![Frame::new(level)],
        }
    }
}

struct Frame {
    level: Level,
    /// The level's evicted rows, once its in-memory sub-ranges are emitted.
    file: Option<PartitionedSpillFile>,
    /// Whether the in-memory sub-ranges are done and evicted ones replay.
    replaying: bool,
    /// The next sub-range to look at.
    sub: usize,
}

impl Frame {
    fn new(level: Level) -> Self {
        Self {
            level,
            file: None,
            replaying: false,
            sub: 0,
        }
    }
}

/// One split of a resident id range into evictable sub-ranges.
pub(crate) struct Level {
    groups: Range<usize>,
    range_size: usize,
    evicted: Vec<bool>,
    writer: Option<PartitionedSpillWriter>,
}

impl Level {
    fn new(groups: Range<usize>) -> Self {
        let range_size = groups.len().div_ceil(FANOUT).max(1);
        let n = groups.len().div_ceil(range_size);
        Self {
            groups,
            range_size,
            evicted: vec![false; n],
            writer: None,
        }
    }

    fn sub(&self, id: u32) -> usize {
        (id as usize - self.groups.start) / self.range_size
    }

    fn sub_range(&self, sub: usize) -> Range<usize> {
        let start = self.groups.start + sub * self.range_size;
        start..(start + self.range_size).min(self.groups.end)
    }
}

/// The resident groups, their accumulators and their reservation.
pub(crate) struct ResidentGroups {
    table: GroupByHash,
    accs: Vec<Box<dyn GroupedAccumulator>>,
    key_bytes: usize,
    reservation: MemoryReservation,
    /// Keys, aggregate inputs, then `acc` (see the module docs).
    schema: SchemaRef,
    n_keys: usize,
    stats: ResidentSpillStats,
}

impl ResidentGroups {
    /// Takes over the resident table and accumulators. `columns` are the
    /// key and aggregate input fields of the spilled rows.
    pub(crate) fn new(
        table: GroupByHash,
        accs: Vec<Box<dyn GroupedAccumulator>>,
        mut reservation: MemoryReservation,
        columns: &[Field],
        n_keys: usize,
    ) -> Result<Self, ExecutionError> {
        let key_bytes = table.heap_bytes();
        let fields = columns
            .iter()
            .cloned()
            .chain(std::iter::once(Field::new("acc", DataType::UInt32, true)))
            .collect::<Vec<_>>();
        let state = key_bytes + accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>();
        reservation.try_resize(state)?;
        Ok(Self {
            table,
            accs,
            key_bytes,
            reservation,
            schema: Arc::new(Schema::new(fields)),
            n_keys,
            stats: ResidentSpillStats::default(),
        })
    }

    /// The top level, covering every resident group.
    pub(crate) fn top_level(&self) -> Level {
        Level::new(0..self.table.num_groups())
    }

    pub(crate) fn num_groups(&self) -> usize {
        self.table.num_groups()
    }

    pub(crate) fn stats(&self) -> ResidentSpillStats {
        self.stats
    }

    /// Resident ids of `keys` (`None` for a group that is not resident).
    pub(crate) fn lookup(&self, keys: &[ArrayRef]) -> Result<Vec<Option<u32>>, ExecutionError> {
        self.table.lookup_group_ids(keys)
    }

    fn state_bytes(&self) -> usize {
        self.key_bytes + self.accs.iter().map(|a| a.heap_bytes(0)).sum::<usize>()
    }

    /// Folds rows of resident groups (`ids` within `level`), evicting
    /// sub-ranges while they do not fit. `columns` are keys then inputs;
    /// `tags` is the `acc` column (`None`: every row is an input row).
    pub(crate) fn fold(
        &mut self,
        level: &mut Level,
        ids: &[u32],
        columns: &[ArrayRef],
        tags: Option<&UInt32Array>,
    ) -> Result<(), ExecutionError> {
        let n = ids.len();
        if n == 0 {
            return Ok(());
        }
        let subs: Vec<usize> = ids.iter().map(|&id| level.sub(id)).collect();
        loop {
            let rows: Vec<u32> = (0..n as u32)
                .filter(|&r| !level.evicted[subs[r as usize]])
                .collect();
            match self.try_fold(ids, columns, tags, &rows)? {
                None => break,
                Some(msg) => {
                    // A single group cannot be split further: its state
                    // does not fit the pool.
                    if level.groups.len() <= 1 {
                        return Err(ExecutionError::ResourceExhausted(msg));
                    }
                    let mut counts = vec![0usize; level.evicted.len()];
                    for &r in &rows {
                        counts[subs[r as usize]] += 1;
                    }
                    let victim = (0..counts.len())
                        .filter(|&s| counts[s] > 0)
                        .max_by_key(|&s| (counts[s], std::cmp::Reverse(s)))
                        .ok_or(ExecutionError::ResourceExhausted(msg))?;
                    self.evict(level, victim)?;
                }
            }
        }

        // Rows of evicted sub-ranges go behind the state rows on disk.
        let mut spilled: Vec<Vec<u32>> = vec![Vec::new(); level.evicted.len()];
        for (r, &sub) in subs.iter().enumerate() {
            if level.evicted[sub] {
                spilled[sub].push(r as u32);
            }
        }
        if spilled.iter().all(Vec::is_empty) {
            return Ok(());
        }
        let tags: ArrayRef = match tags {
            Some(t) => Arc::new(t.clone()),
            None => new_null_array(&DataType::UInt32, n),
        };
        let batch = RecordBatch::try_new(
            self.schema.clone(),
            columns
                .iter()
                .cloned()
                .chain(std::iter::once(tags))
                .collect(),
        )?;
        let writer = Self::writer(&self.schema, level);
        for (sub, rows) in spilled.into_iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            self.stats.input_rows += rows.len();
            let part = compute::take_record_batch(&batch, &UInt32Array::from(rows))?;
            self.stats.bytes += writer.write_partition(sub, &part)?;
        }
        Ok(())
    }

    fn writer<'a>(schema: &SchemaRef, level: &'a mut Level) -> &'a mut PartitionedSpillWriter {
        let n = level.evicted.len();
        level
            .writer
            .get_or_insert_with(|| PartitionedSpillWriter::new(schema.clone(), n, "agg_resident"))
    }

    /// Folds `rows` into the accumulators if their projected growth fits.
    /// When it does not, nothing is folded and the pool's refusal is
    /// returned.
    fn try_fold(
        &mut self,
        ids: &[u32],
        columns: &[ArrayRef],
        tags: Option<&UInt32Array>,
        rows: &[u32],
    ) -> Result<Option<String>, ExecutionError> {
        if rows.is_empty() {
            return Ok(None);
        }
        let groups = self.table.num_groups();
        // Per accumulator, the rows it takes: input rows and its own state rows.
        let mut inputs = Vec::with_capacity(self.accs.len());
        for i in 0..self.accs.len() {
            let take: Vec<u32> = match tags {
                Some(tags) if tags.null_count() < tags.len() => rows
                    .iter()
                    .copied()
                    .filter(|&r| tags.is_null(r as usize) || tags.value(r as usize) == i as u32)
                    .collect(),
                _ => rows.to_vec(),
            };
            let column = &columns[self.n_keys + i];
            let (ids, values) = if take.len() == ids.len() {
                (ids.to_vec(), column.clone())
            } else {
                let values = compute::take(column, &UInt32Array::from(take.clone()), None)?;
                (take.iter().map(|&r| ids[r as usize]).collect(), values)
            };
            inputs.push((ids, values));
        }
        let mut projected = self.key_bytes;
        for (acc, (ids, values)) in self.accs.iter().zip(&inputs) {
            projected += acc.batch_heap_bytes(groups, ids, values)?;
        }
        match self.reservation.try_resize(projected) {
            Ok(()) => {}
            Err(ExecutionError::ResourceExhausted(msg)) => return Ok(Some(msg)),
            Err(err) => return Err(err),
        }
        for (acc, (ids, values)) in self.accs.iter_mut().zip(&inputs) {
            if !ids.is_empty() {
                acc.add_input(ids, values)?;
            }
        }
        // The projection bounds the state, so this only shrinks.
        let state = self.state_bytes();
        self.reservation.try_resize(state)?;
        Ok(None)
    }

    /// Writes the state of sub-range `sub` to its partition, frees it and
    /// marks the sub-range evicted.
    fn evict(&mut self, level: &mut Level, sub: usize) -> Result<(), ExecutionError> {
        let range = level.sub_range(sub);
        let n_inputs = self.accs.len();
        let writer = Self::writer(&self.schema, level);
        for start in range.clone().step_by(STATE_CHUNK) {
            let chunk = start..range.end.min(start + STATE_CHUNK);
            let mut keys: Option<Vec<ArrayRef>> = None;
            for i in 0..n_inputs {
                let input_type = self.schema.field(self.n_keys + i).data_type();
                let Some((ids, values)) = self.accs[i].state_as_input(chunk.clone(), input_type)?
                else {
                    continue;
                };
                let keys = match &mut keys {
                    Some(keys) => keys,
                    None => keys.insert(self.table.build_group_range(chunk.clone())?),
                };
                let idx = UInt32Array::from_iter_values(ids.iter().map(|&g| g - start as u32));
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
                self.stats.state_rows += len;
                self.stats.bytes += writer.write_partition(sub, &batch)?;
                self.accs[i].release_payloads(chunk.clone());
            }
        }
        level.evicted[sub] = true;
        self.stats.evicted_ranges += 1;
        let state = self.state_bytes();
        self.reservation.try_resize(state)
    }

    /// The next range of groups ready to emit, or `None` once every group
    /// of the level `finish` was started with has been returned: the
    /// sub-ranges still in memory first, then each evicted one after
    /// replaying it (depth first, as the ranges were split). The caller
    /// emits each range through [`Self::emit`] before asking for the next
    /// one, so a replay never runs beside state that was already emitted.
    pub(crate) fn next_range(
        &mut self,
        finish: &mut Finish,
    ) -> Result<Option<Range<usize>>, ExecutionError> {
        loop {
            let Some(frame) = finish.stack.last_mut() else {
                return Ok(None);
            };
            let n = frame.level.evicted.len();
            if !frame.replaying {
                while frame.sub < n {
                    let sub = frame.sub;
                    frame.sub += 1;
                    if !frame.level.evicted[sub] {
                        return Ok(Some(frame.level.sub_range(sub)));
                    }
                }
                frame.file = match frame.level.writer.take() {
                    Some(writer) => Some(writer.finish()?),
                    None => None,
                };
                frame.replaying = true;
                frame.sub = 0;
                continue;
            }
            let Some(sub) = (frame.sub..n).find(|&s| frame.level.evicted[s]) else {
                finish.stack.pop();
                continue;
            };
            frame.sub = sub + 1;
            let mut child = Level::new(frame.level.sub_range(sub));
            if let Some(part) = frame.file.as_mut().and_then(|f| f.take_partition(sub)) {
                for batch in part.open_reader()? {
                    let batch = batch?;
                    let (columns, tags) = batch.columns().split_at(batch.num_columns() - 1);
                    let ids = self
                        .table
                        .lookup_group_ids(&columns[..self.n_keys])?
                        .into_iter()
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| {
                            ExecutionError::InvalidOperation("unknown resident spill key".into())
                        })?;
                    let tags = tags[0].as_primitive::<UInt32Type>();
                    self.fold(&mut child, &ids, columns, Some(tags))?;
                }
            }
            finish.stack.push(Frame::new(child));
        }
    }

    /// Builds the output of `range` (part of a range [`Self::next_range`]
    /// returned) with `build`, then frees what those groups no longer need.
    pub(crate) fn emit<T>(
        &mut self,
        range: Range<usize>,
        build: impl FnOnce(
            &GroupByHash,
            Range<usize>,
            &[Box<dyn GroupedAccumulator>],
        ) -> Result<T, ExecutionError>,
    ) -> Result<T, ExecutionError> {
        let out = build(&self.table, range.clone(), &self.accs)?;
        for acc in &mut self.accs {
            acc.release_payloads(range.clone());
        }
        let state = self.state_bytes();
        self.reservation.try_resize(state)?;
        Ok(out)
    }
}
