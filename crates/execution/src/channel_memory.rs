//! Accounting for batches buffered in in-process channels (#247 item 4).
//!
//! `RepartitionExec` and `CoalescePartitionsExec` hand batches from producer
//! tasks to consumers through bounded `mpsc` channels. Those channels are
//! where decoded batches wait between operators: Parquet scan output, filter
//! and projection output, hash-join probe output. A batch is counted on the
//! query's pool from just before it is sent until the consumer receives it,
//! or until the channel drops it. It is not counted anywhere else on that
//! path, so there is no double count with the operators that reserve what
//! they buffer: an aggregate, join build or sort reserves a batch only after
//! it has received it, and by then the channel has released it.
//!
//! A batch is admitted when
//!
//! 1. the pool grants it with `try_grow` (counted on the pool), or
//! 2. its channel holds no bytes (the forced minimum: each channel always
//!    moves one batch, so a consumer waiting on an empty channel is never
//!    starved by the rest of the query), or
//! 3. the channel's consumer has received nothing for [`STALL_TIMEOUT`] (a
//!    liveness backstop; logged on `arneb::mem`).
//!
//! Otherwise the producer waits until that channel's consumer receives a
//! batch. A batch admitted by 2 or 3 is not counted on the pool: channels
//! never push the pool's count past its limit, so an operator that cannot
//! spill keeps the room it would have had without them. Such a batch is
//! still counted on its channel, so the channel's next batch waits. The
//! channels' memory past the cap is therefore at most one batch per channel
//! (plus any let in by the backstop), and it is uncounted, as every channel
//! batch was before this module.
//!
//! When the pool can never refuse ([`MemoryPool::is_unbounded`]: no node
//! budget and no per-query cap) nothing is done per batch: the batch is not
//! sized and the pool and the channel's counters are not touched.
//!
//! `ARNEB_CHANNEL_BACKPRESSURE=0` turns the wait off: a batch the pool
//! declines is sent at once, uncounted.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arneb_common::memory_pool::{MemoryConsumer, MemoryPool};
use tokio::sync::Notify;

pub use crate::scan_admission::STALL_TIMEOUT;

/// Whether channel producers wait for room in the pool
/// (`ARNEB_CHANNEL_BACKPRESSURE`, default on).
pub fn channel_backpressure_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let enabled = match std::env::var("ARNEB_CHANNEL_BACKPRESSURE") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => true,
        };
        tracing::info!(
            target: "arneb::config",
            enabled,
            "ARNEB_CHANNEL_BACKPRESSURE effective value (default on; 0 sends a channel batch the memory pool declines without waiting)"
        );
        enabled
    })
}

/// Bytes currently buffered in one channel, and its waiting producers.
#[derive(Debug, Default)]
pub struct ChannelBytes {
    bytes: AtomicUsize,
    /// Producers parked on `received`. A release only takes `received`'s
    /// lock (`notify_waiters`) when this is non-zero.
    waiting: AtomicUsize,
    received: Notify,
}

impl ChannelBytes {
    /// Bytes of the batches in the channel now (counted on the pool or not).
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }
}

#[derive(Debug)]
struct Shared {
    pool: Arc<dyn MemoryPool>,
    consumer: MemoryConsumer,
    gated: bool,
}

/// Accounts the batches sent through one operator's channels on a pool.
#[derive(Debug, Clone)]
pub struct ChannelMemory {
    /// `None` when the pool is unbounded: nothing to count.
    shared: Option<Arc<Shared>>,
}

impl ChannelMemory {
    /// Count batches as `name` on `pool`, waiting for room per
    /// [`channel_backpressure_enabled`].
    pub fn new(pool: Arc<dyn MemoryPool>, name: &str) -> Self {
        if pool.is_unbounded() {
            return Self { shared: None };
        }
        Self::with_gate(pool, name, channel_backpressure_enabled())
    }

    /// As [`Self::new`]; `gated = false` sends a batch the pool declines
    /// without waiting.
    pub fn with_gate(pool: Arc<dyn MemoryPool>, name: &str, gated: bool) -> Self {
        if pool.is_unbounded() {
            return Self { shared: None };
        }
        Self {
            shared: Some(Arc::new(Shared {
                pool,
                consumer: MemoryConsumer::new(name),
                gated,
            })),
        }
    }

    /// Whether batches are counted at all (`false` for an unbounded pool).
    pub fn is_counting(&self) -> bool {
        self.shared.is_some()
    }

    /// [`Self::reserve_with`] for a batch already sized.
    pub async fn reserve(&self, channel: &Arc<ChannelBytes>, bytes: usize) -> ChannelReservation {
        self.reserve_with(channel, || bytes).await
    }

    /// Count a batch for `channel`, waiting while the pool has no room and
    /// the channel already holds a batch. `size` returns the batch's
    /// `record_batch_bytes` and is only called when batches are counted.
    /// Keep the returned reservation with the batch until the consumer
    /// receives it.
    pub async fn reserve_with(
        &self,
        channel: &Arc<ChannelBytes>,
        size: impl FnOnce() -> usize,
    ) -> ChannelReservation {
        let Some(shared) = &self.shared else {
            return ChannelReservation { counted: None };
        };
        let bytes = size();
        if bytes == 0 {
            return ChannelReservation { counted: None };
        }
        let pooled = shared.admit(channel, bytes).await;
        ChannelReservation {
            counted: Some(Counted {
                shared: Arc::clone(shared),
                channel: Arc::clone(channel),
                bytes,
                pooled,
            }),
        }
    }
}

impl Shared {
    /// Admits a batch of `bytes` to `channel`; returns the bytes counted on
    /// the pool (`bytes`, or 0 when admitted without the pool's room).
    async fn admit(&self, channel: &ChannelBytes, bytes: usize) -> usize {
        // Fast path: no pressure, no waiter registration.
        if self.pool.try_grow(&self.consumer, bytes).is_ok() {
            channel.bytes.fetch_add(bytes, Ordering::SeqCst);
            return bytes;
        }
        if !self.gated {
            channel.bytes.fetch_add(bytes, Ordering::SeqCst);
            return 0;
        }
        loop {
            let received = channel.received.notified();
            tokio::pin!(received);
            received.as_mut().enable();
            // Registered before re-checking: a release that runs after the
            // check sees `waiting > 0` and wakes us; one that ran before it
            // is visible to the check (all `SeqCst`).
            channel.waiting.fetch_add(1, Ordering::SeqCst);
            if let Some(pooled) = self.try_admit(channel, bytes) {
                channel.waiting.fetch_sub(1, Ordering::SeqCst);
                return pooled;
            }
            let stalled = tokio::time::timeout(STALL_TIMEOUT, received).await.is_err();
            channel.waiting.fetch_sub(1, Ordering::SeqCst);
            if stalled {
                tracing::warn!(
                    target: "arneb::mem",
                    consumer = self.consumer.name(),
                    bytes,
                    buffered = channel.bytes(),
                    "channel batch sent past the memory cap after {}s without the consumer receiving",
                    STALL_TIMEOUT.as_secs()
                );
                let pooled = if self.pool.try_grow(&self.consumer, bytes).is_ok() {
                    bytes
                } else {
                    0
                };
                channel.bytes.fetch_add(bytes, Ordering::SeqCst);
                return pooled;
            }
        }
    }

    /// One admission attempt: the pool's room, else the forced minimum.
    fn try_admit(&self, channel: &ChannelBytes, bytes: usize) -> Option<usize> {
        // Read the channel first: it orders this attempt after the release
        // that last changed it, and the pool `shrink` that came before it.
        let held = channel.bytes.load(Ordering::SeqCst);
        if self.pool.try_grow(&self.consumer, bytes).is_ok() {
            channel.bytes.fetch_add(bytes, Ordering::SeqCst);
            return Some(bytes);
        }
        // Forced minimum: one batch per channel at a time, not on the pool.
        if held == 0
            && channel
                .bytes
                .compare_exchange(0, bytes, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return Some(0);
        }
        None
    }
}

#[derive(Debug)]
struct Counted {
    shared: Arc<Shared>,
    channel: Arc<ChannelBytes>,
    bytes: usize,
    pooled: usize,
}

/// A batch's bytes counted for the channel it sits in. Dropping it (the
/// consumer received the batch, or the channel dropped it) releases them.
#[derive(Debug)]
pub struct ChannelReservation {
    counted: Option<Counted>,
}

impl ChannelReservation {
    /// Bytes counted for the batch on its channel (0 when not counted).
    pub fn size(&self) -> usize {
        self.counted.as_ref().map_or(0, |c| c.bytes)
    }

    /// Of [`Self::size`], the bytes counted on the pool.
    pub fn pooled(&self) -> usize {
        self.counted.as_ref().map_or(0, |c| c.pooled)
    }
}

impl Drop for ChannelReservation {
    fn drop(&mut self) {
        if let Some(c) = self.counted.take() {
            if c.pooled > 0 {
                c.shared.pool.shrink(&c.shared.consumer, c.pooled);
            }
            c.channel.bytes.fetch_sub(c.bytes, Ordering::SeqCst);
            if c.channel.waiting.load(Ordering::SeqCst) > 0 {
                c.channel.received.notify_waiters();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::time::Duration;

    fn batch(rows: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )
        .unwrap()
    }

    fn size(b: &RecordBatch) -> usize {
        crate::operator::record_batch_bytes(b)
    }

    #[tokio::test]
    async fn reservation_counts_the_batch_until_dropped() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let chan = Arc::new(ChannelBytes::default());
        let b = batch(1000);
        let bytes = crate::operator::record_batch_bytes(&b);
        let r1 = mem.reserve(&chan, size(&b)).await;
        let r2 = mem.reserve_with(&chan, || size(&b)).await;
        assert_eq!((r1.size(), r1.pooled()), (bytes, bytes));
        assert_eq!(pool.reserved(), 2 * bytes);
        assert_eq!(chan.bytes(), 2 * bytes);
        drop(r1);
        assert_eq!(pool.reserved(), bytes);
        drop(r2);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(chan.bytes(), 0);
    }

    /// Counts the calls that reach the pool; reports itself unbounded or not.
    #[derive(Debug)]
    struct CallCountingPool {
        inner: UnboundedMemoryPool,
        unbounded: bool,
        calls: AtomicUsize,
    }

    impl CallCountingPool {
        fn new(unbounded: bool) -> Arc<Self> {
            Arc::new(Self {
                inner: UnboundedMemoryPool::new(),
                unbounded,
                calls: AtomicUsize::new(0),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl MemoryPool for CallCountingPool {
        fn register(&self, _: &MemoryConsumer) {}
        fn unregister(&self, _: &MemoryConsumer) {}
        fn try_grow(
            &self,
            c: &MemoryConsumer,
            n: usize,
        ) -> Result<(), arneb_common::error::ExecutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.try_grow(c, n)
        }
        fn grow(&self, c: &MemoryConsumer, n: usize) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.grow(c, n)
        }
        fn shrink(&self, c: &MemoryConsumer, n: usize) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.shrink(c, n)
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
        fn is_unbounded(&self) -> bool {
            self.unbounded
        }
    }

    #[tokio::test]
    async fn an_unbounded_pool_skips_sizing_and_the_pool() {
        let b = batch(1000);
        let chan = Arc::new(ChannelBytes::default());
        for gated in [true, false] {
            let pool = CallCountingPool::new(true);
            let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", gated);
            assert!(!mem.is_counting());
            let sized = AtomicUsize::new(0);
            let r = mem
                .reserve_with(&chan, || {
                    sized.fetch_add(1, Ordering::SeqCst);
                    size(&b)
                })
                .await;
            assert_eq!(r.size(), 0);
            drop(r);
            assert_eq!(sized.load(Ordering::SeqCst), 0, "batch was sized");
            assert_eq!(pool.calls(), 0, "pool was called");
            assert_eq!(chan.bytes(), 0);
        }
        // The same pool reporting a limit is counted: one sizing, one
        // `try_grow`, one `shrink`.
        let pool = CallCountingPool::new(false);
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let sized = AtomicUsize::new(0);
        let r = mem
            .reserve_with(&chan, || {
                sized.fetch_add(1, Ordering::SeqCst);
                size(&b)
            })
            .await;
        assert_eq!(r.size(), size(&b));
        drop(r);
        assert_eq!((sized.load(Ordering::SeqCst), pool.calls()), (1, 2));
    }

    #[tokio::test]
    async fn the_wrappers_report_an_unbounded_inner_pool() {
        use arneb_common::memory_pool::{QueryMemoryPool, TrackConsumersPool};
        let unbounded: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let tracked: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(unbounded.clone(), 5));
        assert!(tracked.is_unbounded());
        assert!(!ChannelMemory::new(tracked, "T").is_counting());
        let per_query: Arc<dyn MemoryPool> = Arc::new(QueryMemoryPool::new(unbounded, 1 << 30));
        assert!(!per_query.is_unbounded(), "a per-query cap is a limit");
        assert!(!Arc::new(GreedyMemoryPool::new(1 << 30)).is_unbounded());
    }

    #[tokio::test]
    async fn a_full_pool_admits_one_batch_per_channel_then_waits() {
        let b = batch(1000);
        let bytes = crate::operator::record_batch_bytes(&b);
        let greedy = Arc::new(GreedyMemoryPool::new(bytes / 2));
        let pool: Arc<dyn MemoryPool> = greedy.clone();
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let (a, c) = (
            Arc::new(ChannelBytes::default()),
            Arc::new(ChannelBytes::default()),
        );
        // The forced minimum: an empty channel always takes one batch. It is
        // counted on its channel, not on the pool.
        let first = mem.reserve(&a, size(&b)).await;
        let other = mem.reserve(&c, size(&b)).await;
        assert_eq!((first.size(), first.pooled()), (bytes, 0));
        assert_eq!((a.bytes(), c.bytes()), (bytes, bytes));
        assert_eq!(pool.reserved(), 0);
        // A second batch for `a` waits until `a`'s consumer receives one.
        let mem2 = mem.clone();
        let (a2, b2) = (a.clone(), b.clone());
        let waiting = tokio::spawn(async move { mem2.reserve(&a2, size(&b2)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "must wait for room");
        assert_eq!(a.waiting.load(Ordering::SeqCst), 1);
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("admitted once the channel drained")
            .unwrap();
        assert_eq!(a.bytes(), bytes);
        assert_eq!(a.waiting.load(Ordering::SeqCst), 0);
        assert_eq!(greedy.reserved_peak(), 0, "never past the limit");
        drop((second, other));
        assert_eq!((a.bytes(), c.bytes(), pool.reserved()), (0, 0, 0));
    }

    #[tokio::test]
    async fn forced_batches_leave_a_non_spillable_consumer_its_room() {
        // #575 review Q1: a non-spillable operator near the cap must still
        // get the room the channels did not take with `try_grow`.
        let b = batch(1000);
        let bytes = size(&b);
        let cap = 4 * bytes;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(cap));
        let mut build = MemoryConsumer::new("NonSpillable")
            .with_can_spill(false)
            .register(pool.clone());
        build.try_grow(cap - bytes / 2).unwrap();
        // Eight channels, each forced one batch past the cap.
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let channels: Vec<Arc<ChannelBytes>> = (0..8).map(|_| Arc::default()).collect();
        let mut held = Vec::new();
        for chan in &channels {
            held.push(mem.reserve(chan, bytes).await);
        }
        assert!(held.iter().all(|r| r.pooled() == 0));
        assert_eq!(pool.reserved(), cap - bytes / 2);
        // The rest of the cap is still there for the non-spillable consumer.
        build
            .try_grow(bytes / 2)
            .expect("room left to the operator");
        assert_eq!(pool.reserved(), cap);
        drop(held);
        assert_eq!(pool.reserved(), cap);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_channel_is_admitted_after_the_timeout() {
        let b = batch(1000);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let chan = Arc::new(ChannelBytes::default());
        let _held = mem.reserve(&chan, size(&b)).await;
        let r = mem.reserve(&chan, size(&b)).await; // paused clock auto-advances
        assert_eq!(chan.bytes(), 2 * r.size());
        assert_eq!(
            pool.reserved(),
            0,
            "the pool's count stays within its limit"
        );
    }

    #[tokio::test]
    async fn ungated_sends_past_the_limit_without_waiting_or_counting_it() {
        let b = batch(1000);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(size(&b) + 1));
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", false);
        let chan = Arc::new(ChannelBytes::default());
        let r1 = mem.reserve(&chan, size(&b)).await;
        let r2 = mem.reserve(&chan, size(&b)).await;
        assert_eq!((r1.pooled(), r2.pooled()), (size(&b), 0));
        assert_eq!(pool.reserved(), size(&b));
        assert_eq!(chan.bytes(), 2 * size(&b));
        drop((r1, r2));
        assert_eq!((pool.reserved(), chan.bytes()), (0, 0));
    }

    /// Per-batch cost of `reserve` + drop. Run with
    /// `cargo test -p arneb-execution --release channel_memory::tests::per_batch_cost -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "microbenchmark"]
    async fn per_batch_cost() {
        let b = batch(16_384);
        let chan = Arc::new(ChannelBytes::default());
        const N: u32 = 1_000_000;
        let cases: [(&str, Arc<dyn MemoryPool>); 2] = [
            ("unbounded pool", Arc::new(UnboundedMemoryPool::new())),
            (
                "bounded pool, room",
                Arc::new(GreedyMemoryPool::new(1 << 40)),
            ),
        ];
        for (name, pool) in cases {
            let mem = ChannelMemory::with_gate(pool, "Bench.channel", true);
            let t = std::time::Instant::now();
            for _ in 0..N {
                let r = mem.reserve_with(&chan, || size(&b)).await;
                std::hint::black_box(&r);
            }
            println!(
                "{name}: {:.1} ns/batch",
                t.elapsed().as_nanos() as f64 / N as f64
            );
        }
    }
}
