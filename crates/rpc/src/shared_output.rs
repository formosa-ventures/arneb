//! Partitioned task output that several stages read (shared-stages).
//!
//! An [`OutputBuffer`](crate::OutputBuffer) hands each partition to one
//! consumer, batch by batch, and holds its producer back. A
//! [`SharedOutputBuffer`] keeps every batch until each of its readers has
//! read every partition, and its producer never waits: two readers may
//! depend on each other (a join that builds from one copy of a stage and
//! probes with the other), so waiting for the slowest one could hang.
//!
//! What is kept is reserved on the query's memory pool. When the pool has no
//! room for a batch, the producer writes it and the rest of its partition to
//! disk. This crate does not know the spill files of the execution crate, so
//! the producer hands over a way to open what it wrote, and every reader
//! opens it on its own ([`OpenSpilled`]).

use std::sync::{Arc, Mutex, MutexGuard};

use arneb_common::error::ExecutionError;
use arneb_common::memory_pool::{BatchMemorySizer, MemoryConsumer, MemoryPool, MemoryReservation};
use arrow::array::RecordBatch;
use tokio::sync::Notify;

use crate::output_buffer::ReaderState;
use crate::TaskFailure;

/// The batches of the spilled part of a partition, in the order written.
pub type SpilledBatches = Box<dyn Iterator<Item = Result<RecordBatch, ExecutionError>> + Send>;

/// Opens the spilled part of a partition from its first batch; called once
/// per reader. The file lives as long as this does.
pub type OpenSpilled = Arc<dyn Fn() -> Result<SpilledBatches, ExecutionError> + Send + Sync>;

/// One partition: the batches kept in memory, then those on disk.
#[derive(Default)]
struct Partition {
    kept: Vec<RecordBatch>,
    /// Set once the spilled part is complete.
    spilled: Option<OpenSpilled>,
}

struct SharedState {
    partitions: Vec<Partition>,
    /// The task wrote all of its output, or failed: no more batches come.
    ended: bool,
    /// Counts an allocation once, however many kept batches refer to it.
    sizer: BatchMemorySizer,
    reservation: MemoryReservation,
}

struct SharedInner {
    state: Mutex<SharedState>,
    /// Per partition, wakes the streams that wait for its next batch.
    written: Vec<Notify>,
    /// Why the task failed. Read, never taken: every reader must see it.
    failure: Arc<Mutex<Option<TaskFailure>>>,
    readers: Mutex<ReaderState>,
}

impl SharedInner {
    fn state(&self) -> MutexGuard<'_, SharedState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn readers(&self) -> MutexGuard<'_, ReaderState> {
        self.readers.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn failure(&self) -> Option<TaskFailure> {
        self.failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Partitioned output that is kept until each of its readers has read all of
/// its partitions. Reader `r` reads partition `p` of `n` under the ticket
/// `r * n + p`.
pub struct SharedOutputBuffer {
    schema: Arc<arrow::datatypes::Schema>,
    pool: Arc<dyn MemoryPool>,
    inner: Arc<SharedInner>,
}

impl SharedOutputBuffer {
    /// An empty output of `partitions` partitions for `readers` readers,
    /// which reserves what it keeps on `pool`.
    pub fn new(
        partitions: usize,
        readers: usize,
        schema: Arc<arrow::datatypes::Schema>,
        pool: Arc<dyn MemoryPool>,
    ) -> Self {
        let consumer = MemoryConsumer::new("SharedOutputBuffer").with_can_spill(true);
        Self {
            schema,
            inner: Arc::new(SharedInner {
                state: Mutex::new(SharedState {
                    partitions: (0..partitions).map(|_| Partition::default()).collect(),
                    ended: false,
                    sizer: BatchMemorySizer::default(),
                    reservation: consumer.register(Arc::clone(&pool)),
                }),
                written: (0..partitions).map(|_| Notify::new()).collect(),
                failure: Arc::new(Mutex::new(None)),
                readers: Mutex::new(ReaderState::new(Some(readers * partitions))),
            }),
            pool,
        }
    }

    /// Output schema.
    pub fn schema(&self) -> Arc<arrow::datatypes::Schema> {
        Arc::clone(&self.schema)
    }

    /// Append `batch` to `partition` if the pool has room for it. Without
    /// room the batch comes back: the caller writes it and every later batch
    /// of the partition to disk, and hands that part over with
    /// [`spilled`](Self::spilled). Never waits. A failed or cancelled output
    /// has no reader any more, so it takes the batch and drops it.
    pub fn keep(&self, partition: usize, batch: RecordBatch) -> Result<(), RecordBatch> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        {
            let mut state = self.inner.state();
            if state.ended {
                return Ok(());
            }
            let bytes = state.sizer.measure(&batch);
            if !self.reserve(&mut state.reservation, bytes) {
                return Err(batch);
            }
            state.sizer.add(&batch);
            state.partitions[partition].kept.push(batch);
        }
        self.inner.written[partition].notify_waiters();
        Ok(())
    }

    /// Reserve `bytes`, leaving half of what the pool can grant. The output
    /// stays for as long as the slowest reader needs, while the stages that
    /// read it run in the same pool, and not every operator can spill.
    fn reserve(&self, reservation: &mut MemoryReservation, bytes: usize) -> bool {
        if reservation.try_grow(bytes).is_err() {
            return false;
        }
        let half = self.pool.byte_limit().map(|limit| limit / 2);
        if half.is_some_and(|half| self.pool.reserved() > half) {
            reservation.shrink(bytes);
            return false;
        }
        true
    }

    /// The rest of `partition` is on disk and complete; `open` reads it.
    pub fn spilled(&self, partition: usize, open: OpenSpilled) {
        {
            let mut state = self.inner.state();
            if state.ended {
                return;
            }
            state.partitions[partition].spilled = Some(open);
        }
        self.inner.written[partition].notify_waiters();
    }

    /// The task ended well and wrote every partition to its end. Only now do
    /// the streams end: a partition may be complete long before the task
    /// fails in another one.
    pub fn finish(&self) {
        self.inner.state().ended = true;
        self.wake_all();
    }

    /// The task failed or its query was cancelled: every stream, also one
    /// opened later, ends with the first failure recorded, and what was kept
    /// is freed now, whoever still holds a stream.
    pub fn fail(&self, failure: TaskFailure) {
        self.inner
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(failure);
        let kept = {
            let mut state = self.inner.state();
            state.ended = true;
            state.sizer = BatchMemorySizer::default();
            state
                .partitions
                .iter_mut()
                .map(std::mem::take)
                .collect::<Vec<_>>()
        };
        drop(kept);
        self.inner.state().reservation.free();
        self.wake_all();
    }

    fn wake_all(&self) {
        for written in &self.inner.written {
            written.notify_waiters();
        }
    }

    /// Clone the failure flag; see [`fail`](Self::fail).
    pub fn failure_handle(&self) -> Arc<Mutex<Option<TaskFailure>>> {
        Arc::clone(&self.inner.failure)
    }

    /// A stream over the partition of `ticket`, from its first row whenever
    /// it is opened, without the first `skip_rows` rows (a read that broke
    /// and resumes, #139). `None` when no reader has that ticket.
    pub fn subscribe(&self, ticket: usize, skip_rows: usize) -> Option<SharedStream> {
        let mut readers = self.inner.readers();
        if !readers.expects(ticket) {
            return None;
        }
        readers.opened();
        Some(SharedStream {
            inner: Arc::clone(&self.inner),
            ticket,
            partition: ticket % self.inner.written.len(),
            next_kept: 0,
            spilled: Spilled::Unopened,
            skip_rows,
        })
    }

    /// Whether a reader has a stream open.
    pub fn is_being_read(&self) -> bool {
        self.inner.readers().any_open()
    }

    /// Whether the output can be freed without waiting for `release_query`:
    /// the task ended well, every reader read every partition to its end, no
    /// stream is open, and none opened or closed for `grace` (which leaves
    /// room for a broken read to resume, as for a broadcast output).
    pub fn fully_consumed(&self, grace: std::time::Duration) -> bool {
        self.inner.state().ended
            && self.inner.failure().is_none()
            && self.inner.readers().all_finished(grace)
    }
}

impl std::fmt::Debug for SharedOutputBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.state();
        f.debug_struct("SharedOutputBuffer")
            .field("partitions", &state.partitions.len())
            .field("reserved", &state.reservation.size())
            .field("ended", &state.ended)
            .finish()
    }
}

/// How far a stream is in the spilled part of its partition.
enum Spilled {
    Unopened,
    Open(SpilledBatches),
    Read,
}

/// What a stream finds when it looks for its next batch.
enum Step {
    Batch(RecordBatch),
    /// Look again: the spilled part was opened or read to its end.
    Again,
    Wait,
    End,
    Failed(TaskFailure),
}

/// One read of one partition of a [`SharedOutputBuffer`].
pub struct SharedStream {
    inner: Arc<SharedInner>,
    ticket: usize,
    partition: usize,
    next_kept: usize,
    spilled: Spilled,
    /// Rows still to skip before the first batch is returned.
    skip_rows: usize,
}

impl Drop for SharedStream {
    fn drop(&mut self) {
        self.inner.readers().closed();
    }
}

impl SharedStream {
    /// The next batch, or the failure of the task or of reading what it
    /// spilled. `None` once the task ended well and every row was returned.
    pub async fn next(&mut self) -> Option<Result<RecordBatch, TaskFailure>> {
        let inner = Arc::clone(&self.inner);
        loop {
            // Registered before looking, so a batch written in between wakes
            // this stream.
            let written = inner.written[self.partition].notified();
            match self.step() {
                Step::Batch(batch) => {
                    let rows = batch.num_rows();
                    if self.skip_rows >= rows {
                        self.skip_rows -= rows;
                        // Skipping reads the file, so let others run.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let skip = std::mem::take(&mut self.skip_rows);
                    return Some(Ok(batch.slice(skip, rows - skip)));
                }
                Step::Again => {}
                Step::Wait => written.await,
                Step::End => {
                    if self.skip_rows == 0 {
                        inner.readers().finished(self.ticket);
                    }
                    return None;
                }
                Step::Failed(failure) => return Some(Err(failure)),
            }
        }
    }

    fn step(&mut self) -> Step {
        let open = {
            let state = self.inner.state();
            if let Some(failure) = self.inner.failure() {
                return Step::Failed(failure);
            }
            let partition = &state.partitions[self.partition];
            if let Some(batch) = partition.kept.get(self.next_kept) {
                self.next_kept += 1;
                return Step::Batch(batch.clone());
            }
            match (&self.spilled, &partition.spilled) {
                (Spilled::Unopened, Some(open)) => Some(Arc::clone(open)),
                (Spilled::Open(_), _) => None,
                (Spilled::Unopened | Spilled::Read, _) if state.ended => return Step::End,
                (Spilled::Unopened | Spilled::Read, _) => return Step::Wait,
            }
        };
        let read = match (open, &mut self.spilled) {
            (Some(open), spilled) => open().map(|batches| {
                *spilled = Spilled::Open(batches);
                Step::Again
            }),
            (None, Spilled::Open(batches)) => match batches.next() {
                Some(batch) => batch.map(Step::Batch),
                None => {
                    self.spilled = Spilled::Read;
                    Ok(Step::Again)
                }
            },
            (None, _) => Ok(Step::Again),
        };
        read.unwrap_or_else(|e| {
            Step::Failed(TaskFailure::from_execution_error(
                "reading a spilled task output failed",
                &e,
            ))
        })
    }

    /// After `next` returned `None`: how many of the rows a resume asked to
    /// skip the output never had. Non-zero means that the consumer holds rows
    /// this output does not.
    pub fn rows_short(&self) -> usize {
        self.skip_rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]))
    }

    fn batch(values: std::ops::Range<i32>) -> RecordBatch {
        let values = Int32Array::from_iter_values(values);
        RecordBatch::try_new(schema(), vec![Arc::new(values)]).unwrap()
    }

    fn buffer(partitions: usize, readers: usize) -> SharedOutputBuffer {
        let pool = Arc::new(UnboundedMemoryPool::new());
        SharedOutputBuffer::new(partitions, readers, schema(), pool)
    }

    /// `ranges` as a spilled part; `opened` counts how often it is opened.
    fn on_disk(
        ranges: impl IntoIterator<Item = std::ops::Range<i32>>,
        opened: &Arc<AtomicUsize>,
    ) -> OpenSpilled {
        let ranges: Vec<_> = ranges.into_iter().collect();
        let opened = Arc::clone(opened);
        Arc::new(move || {
            opened.fetch_add(1, Ordering::SeqCst);
            let batches: Vec<_> = ranges.iter().map(|r| Ok(batch(r.clone()))).collect();
            Ok(Box::new(batches.into_iter()))
        })
    }

    async fn read(mut stream: SharedStream) -> Result<Vec<i32>, String> {
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|failure| failure.message().to_string())?;
            let column = batch.column(0).as_any().downcast_ref::<Int32Array>();
            values.extend_from_slice(column.unwrap().values());
        }
        match stream.rows_short() {
            0 => Ok(values),
            short => Err(format!("{short} rows short")),
        }
    }

    /// A stream that starts before the first batch and one that starts after
    /// the last read the same: what is in memory, then what is on disk.
    #[tokio::test]
    async fn readers_get_the_kept_and_the_spilled_part_in_order() {
        let buffer = buffer(2, 2);
        let opened = Arc::new(AtomicUsize::new(0));
        let early = tokio::spawn(read(buffer.subscribe(0, 0).unwrap()));
        tokio::task::yield_now().await;

        buffer.keep(0, batch(0..10)).unwrap();
        buffer.keep(1, batch(100..110)).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        buffer.keep(0, batch(10..15)).unwrap();
        buffer.spilled(0, on_disk([15..20, 20..30], &opened));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!early.is_finished(), "partition 1 may still fail");
        buffer.finish();

        let expected: Vec<i32> = (0..30).collect();
        assert_eq!(early.await.unwrap().unwrap(), expected);
        // Reader 1 of partition 0 of 2.
        let late = buffer.subscribe(2, 0).unwrap();
        assert_eq!(read(late).await.unwrap(), expected);
        assert_eq!(opened.load(Ordering::SeqCst), 2, "once per reader");
    }

    /// A read that broke resumes at any row of either part, and past the end
    /// it is an error, not a clean end.
    #[tokio::test]
    async fn a_read_resumes_at_a_row_of_either_part() {
        let buffer = buffer(1, 2);
        let opened = Arc::new(AtomicUsize::new(0));
        buffer.keep(0, batch(0..10)).unwrap();
        buffer.keep(0, batch(10..20)).unwrap();
        buffer.spilled(0, on_disk([20..30, 30..40], &opened));
        buffer.finish();
        for from in [0, 4, 10, 19, 20, 27, 30, 39, 40] {
            let rest = read(buffer.subscribe(1, from).unwrap()).await.unwrap();
            assert_eq!(rest, (from as i32..40).collect::<Vec<_>>(), "from {from}");
        }
        let short = read(buffer.subscribe(0, 42).unwrap()).await;
        assert_eq!(short.unwrap_err(), "2 rows short");
        assert!(!buffer.fully_consumed(Duration::ZERO), "reader 0 has less");
    }

    /// The output is consumed once each reader has read each partition to
    /// its end; a stream that is dropped early does not count.
    #[tokio::test]
    async fn consumed_once_every_ticket_was_read() {
        let buffer = buffer(2, 2);
        buffer.keep(0, batch(0..10)).unwrap();
        buffer.keep(1, batch(0..10)).unwrap();
        buffer.finish();
        for ticket in [0, 1, 3] {
            read(buffer.subscribe(ticket, 0).unwrap()).await.unwrap();
        }
        let mut stopped = buffer.subscribe(2, 0).unwrap();
        stopped.next().await.unwrap().unwrap();
        drop(stopped);
        assert!(!buffer.fully_consumed(Duration::ZERO));

        let open = buffer.subscribe(2, 0).unwrap();
        read(buffer.subscribe(2, 0).unwrap()).await.unwrap();
        assert!(!buffer.fully_consumed(Duration::ZERO), "a stream is open");
        drop(open);
        assert!(buffer.fully_consumed(Duration::ZERO));
        assert!(!buffer.fully_consumed(Duration::from_secs(60)));
        assert!(buffer.subscribe(4, 0).is_none(), "no third reader");
    }

    /// A failure ends every stream with it, frees what was kept while the
    /// streams are still open, and nothing is kept after it.
    #[tokio::test]
    async fn a_failure_frees_the_output_and_reaches_every_stream() {
        let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
        let buffer = SharedOutputBuffer::new(2, 2, schema(), Arc::clone(&pool) as _);
        buffer.keep(0, batch(0..1000)).unwrap();
        let file = Arc::new(AtomicUsize::new(0));
        buffer.spilled(0, on_disk(Some(0..10), &file));
        assert!(pool.reserved() >= 4000);
        let mut idle = buffer.subscribe(0, 0).unwrap();
        idle.next().await.unwrap().unwrap();
        let waiting = tokio::spawn(read(buffer.subscribe(1, 0).unwrap()));
        tokio::task::yield_now().await;

        buffer.fail("first".into());
        assert_eq!(pool.reserved(), 0);
        assert_eq!(Arc::strong_count(&file), 1, "the spilled part is gone");
        assert_eq!(waiting.await.unwrap().unwrap_err(), "first");
        assert_eq!(read(idle).await.unwrap_err(), "first");
        buffer.fail("second".into());
        for ticket in 0..4 {
            let late = buffer.subscribe(ticket, 0).unwrap();
            assert_eq!(read(late).await.unwrap_err(), "first");
        }

        // The producer may notice only later.
        buffer.keep(0, batch(0..1000)).unwrap();
        buffer.spilled(1, on_disk(Some(0..10), &file));
        assert_eq!(pool.reserved(), 0);
        assert_eq!(Arc::strong_count(&file), 1);
        buffer.finish();
        assert!(read(buffer.subscribe(0, 0).unwrap()).await.is_err());
        assert!(!buffer.fully_consumed(Duration::ZERO));
    }

    /// Half of the pool stays free for the stages that read the output, and
    /// a batch that would take more comes back unreserved.
    #[test]
    fn the_output_leaves_half_of_the_pool() {
        let pool = Arc::new(GreedyMemoryPool::new(64 << 10));
        let buffer = SharedOutputBuffer::new(1, 2, schema(), Arc::clone(&pool) as _);
        let mut kept = 0;
        while buffer.keep(0, batch(0..1000)).is_ok() {
            kept += 1;
            assert!(kept < 100, "never refused");
        }
        assert!(kept >= 7, "{kept} batches of 4 kB in 32 KiB");
        assert!(pool.reserved() <= 32 << 10);
        let held = pool.reserved();

        // Another consumer holds the other half: nothing more is kept.
        let mut other = MemoryConsumer::new("other").register(Arc::clone(&pool) as _);
        other.try_grow((64 << 10) - held).unwrap();
        assert_eq!(buffer.keep(0, batch(0..10)).unwrap_err().num_rows(), 10);
        drop(other);
        assert_eq!(pool.reserved(), held);
        drop(buffer);
        assert_eq!(pool.reserved(), 0);
    }

    /// Slices of one batch hold its memory once.
    #[test]
    fn an_allocation_is_reserved_once() {
        let pool = Arc::new(GreedyMemoryPool::new(64 << 10));
        let buffer = SharedOutputBuffer::new(2, 2, schema(), Arc::clone(&pool) as _);
        let whole = batch(0..1000);
        for i in 0..100 {
            buffer.keep(i % 2, whole.slice(i * 10, 10)).unwrap();
        }
        let bytes = arneb_common::memory_pool::batch_memory_size(&whole);
        assert_eq!(pool.reserved(), bytes);
    }

    /// An error while reading the spilled part fails that read.
    #[tokio::test]
    async fn an_unreadable_file_fails_the_read() {
        let buffer = buffer(1, 2);
        buffer.keep(0, batch(0..10)).unwrap();
        let broken = || ExecutionError::InvalidOperation("broken file".into());
        buffer.spilled(
            0,
            Arc::new(move || Ok(Box::new([Ok(batch(10..20)), Err(broken())].into_iter()))),
        );
        buffer.finish();
        let error = read(buffer.subscribe(0, 0).unwrap()).await.unwrap_err();
        assert!(error.contains("broken file"), "{error}");
        assert!(!buffer.fully_consumed(Duration::ZERO));
    }
}
