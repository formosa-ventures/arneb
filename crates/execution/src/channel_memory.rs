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
//! 1. the pool grants it with `try_grow`, or
//! 2. its channel holds no counted bytes (the forced minimum: each channel
//!    always moves one batch, so a consumer waiting on an empty channel is
//!    never starved by the rest of the query), or
//! 3. the channel's consumer has received nothing for [`STALL_TIMEOUT`] (a
//!    liveness backstop; logged on `arneb::mem`).
//!
//! Otherwise the producer waits until that channel's consumer receives a
//! batch. So under a cap the channels' bytes stay within the pool's headroom
//! plus one batch per channel; past that the producers stop reading their
//! inputs. Without pressure `try_grow` succeeds at once and nothing waits.
//! The work is per batch (sizing walks the batch's buffers, not its rows).
//!
//! `ARNEB_CHANNEL_BACKPRESSURE=0` turns the wait off: every batch is then
//! recorded with the infallible `grow`, still visible to the pool.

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
            "ARNEB_CHANNEL_BACKPRESSURE effective value (default on; 0 records channel batches past the memory cap instead of waiting)"
        );
        enabled
    })
}

/// Counted bytes currently buffered in one channel.
#[derive(Debug, Default)]
pub struct ChannelBytes {
    bytes: AtomicUsize,
    received: Notify,
}

impl ChannelBytes {
    /// Bytes counted for the batches in the channel now.
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }
}

/// Accounts the batches sent through one operator's channels on a pool.
#[derive(Debug, Clone)]
pub struct ChannelMemory {
    pool: Arc<dyn MemoryPool>,
    consumer: MemoryConsumer,
    gated: bool,
}

impl ChannelMemory {
    /// Count batches as `name` on `pool`, waiting for room per
    /// [`channel_backpressure_enabled`].
    pub fn new(pool: Arc<dyn MemoryPool>, name: &str) -> Self {
        Self::with_gate(pool, name, channel_backpressure_enabled())
    }

    /// As [`Self::new`]; `gated = false` records every batch with `grow`.
    pub fn with_gate(pool: Arc<dyn MemoryPool>, name: &str, gated: bool) -> Self {
        Self {
            pool,
            consumer: MemoryConsumer::new(name),
            gated,
        }
    }

    /// Count a batch of `bytes` (its `record_batch_bytes`) for `channel`,
    /// waiting while the pool has no room and the channel already holds
    /// counted bytes. Keep the returned reservation with the batch until the
    /// consumer receives it.
    pub async fn reserve(&self, channel: &Arc<ChannelBytes>, bytes: usize) -> ChannelReservation {
        if bytes > 0 {
            self.admit(channel, bytes).await;
        }
        ChannelReservation {
            pool: Arc::clone(&self.pool),
            consumer: self.consumer.clone(),
            channel: Arc::clone(channel),
            bytes,
        }
    }

    async fn admit(&self, channel: &ChannelBytes, bytes: usize) {
        if !self.gated {
            self.pool.grow(&self.consumer, bytes);
            channel.bytes.fetch_add(bytes, Ordering::AcqRel);
            return;
        }
        loop {
            let received = channel.received.notified();
            tokio::pin!(received);
            received.as_mut().enable();
            if self.pool.try_grow(&self.consumer, bytes).is_ok() {
                channel.bytes.fetch_add(bytes, Ordering::AcqRel);
                return;
            }
            // Forced minimum: one counted batch per channel at a time.
            if channel
                .bytes
                .compare_exchange(0, bytes, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.pool.grow(&self.consumer, bytes);
                return;
            }
            if tokio::time::timeout(STALL_TIMEOUT, received).await.is_err() {
                tracing::warn!(
                    target: "arneb::mem",
                    consumer = self.consumer.name(),
                    bytes,
                    buffered = channel.bytes(),
                    "channel batch admitted past the memory cap after {}s without the consumer receiving",
                    STALL_TIMEOUT.as_secs()
                );
                self.pool.grow(&self.consumer, bytes);
                channel.bytes.fetch_add(bytes, Ordering::AcqRel);
                return;
            }
        }
    }
}

/// A batch's bytes counted for the channel it sits in. Dropping it (the
/// consumer received the batch, or the channel dropped it) releases them.
#[derive(Debug)]
pub struct ChannelReservation {
    pool: Arc<dyn MemoryPool>,
    consumer: MemoryConsumer,
    channel: Arc<ChannelBytes>,
    bytes: usize,
}

impl ChannelReservation {
    /// Bytes counted for the batch.
    pub fn size(&self) -> usize {
        self.bytes
    }
}

impl Drop for ChannelReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.pool.shrink(&self.consumer, self.bytes);
            self.channel.bytes.fetch_sub(self.bytes, Ordering::AcqRel);
            self.bytes = 0;
            self.channel.received.notify_waiters();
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
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", true);
        let chan = Arc::new(ChannelBytes::default());
        let b = batch(1000);
        let bytes = crate::operator::record_batch_bytes(&b);
        let r1 = mem.reserve(&chan, size(&b)).await;
        let r2 = mem.reserve(&chan, size(&b)).await;
        assert_eq!(r1.size(), bytes);
        assert_eq!(pool.reserved(), 2 * bytes);
        assert_eq!(chan.bytes(), 2 * bytes);
        drop(r1);
        assert_eq!(pool.reserved(), bytes);
        drop(r2);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(chan.bytes(), 0);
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
        // The forced minimum: an empty channel always takes one batch.
        let first = mem.reserve(&a, size(&b)).await;
        let other = mem.reserve(&c, size(&b)).await;
        assert_eq!(pool.reserved(), 2 * bytes);
        // A second batch for `a` waits until `a`'s consumer receives one.
        let mem2 = mem.clone();
        let (a2, b2) = (a.clone(), b.clone());
        let waiting = tokio::spawn(async move { mem2.reserve(&a2, size(&b2)).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "must wait for room");
        assert_eq!(pool.reserved(), 2 * bytes);
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("admitted once the channel drained")
            .unwrap();
        assert_eq!(pool.reserved(), 2 * bytes);
        assert!(greedy.reserved_peak() <= 2 * bytes);
        drop((second, other));
        assert_eq!(pool.reserved(), 0);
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
    }

    #[tokio::test]
    async fn ungated_records_past_the_limit_without_waiting() {
        let b = batch(1000);
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1));
        let mem = ChannelMemory::with_gate(pool.clone(), "Test.channel", false);
        let chan = Arc::new(ChannelBytes::default());
        let r1 = mem.reserve(&chan, size(&b)).await;
        let r2 = mem.reserve(&chan, size(&b)).await;
        assert_eq!(pool.reserved(), r1.size() + r2.size());
        drop((r1, r2));
        assert_eq!(pool.reserved(), 0);
    }
}
