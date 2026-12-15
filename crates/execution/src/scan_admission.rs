//! Admission of scan read buffers under memory pressure (#247).
//!
//! A Parquet scan stream holds the projected column chunks of the row group
//! it is decoding from its first poll until it ends. It cannot spill that
//! buffer, so it used to record it with the infallible
//! [`MemoryReservation::grow`]: every open stream of every scan counted,
//! however far past the query's cap that took the pool.
//!
//! [`ScanAdmission`] turns that into back-pressure. It is shared by the
//! streams of one scan operator (all partitions of one `ScanExec`). A stream
//! is admitted when
//!
//! 1. the pool grants its buffer with `try_grow`, or
//! 2. no other stream of the same scan is admitted (the forced minimum: one
//!    stream per scan always runs, so the scan makes progress), or
//! 3. the admitted streams have yielded no batch for [`STALL_TIMEOUT`] (a
//!    liveness backstop; logged on `arneb::mem`).
//!
//! Otherwise it waits until a sibling yields a batch (the pool may have room
//! again) or releases its buffer. Under no pressure `try_grow` succeeds at
//! once and nothing waits.
//!
//! The forced minimum is per scan, not per query: two scans in one query
//! can depend on each other (a join's probe scan stops being read until the
//! build side, another scan, finishes), so a query-wide minimum could
//! deadlock. With it per scan, a scan's tracked buffers stay within
//! the pool's headroom plus one stream's buffer.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};

/// How long a waiting stream waits without any admitted sibling yielding a
/// batch before it is admitted anyway.
pub const STALL_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether scans wait for room in the pool (`ARNEB_SCAN_BACKPRESSURE`,
/// default on). Off restores the earlier behaviour: every stream records its
/// buffer with `grow` as soon as it is polled.
pub fn scan_backpressure_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let enabled = match std::env::var("ARNEB_SCAN_BACKPRESSURE") {
            Ok(v) => !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            Err(_) => true,
        };
        tracing::info!(
            target: "arneb::config",
            enabled,
            "ARNEB_SCAN_BACKPRESSURE effective value (default on; 0 records scan buffers past the memory cap instead of waiting)"
        );
        enabled
    })
}

/// Admission state shared by the streams of one scan operator.
#[derive(Debug, Default)]
pub struct ScanAdmission {
    state: Mutex<AdmissionState>,
    /// Batches yielded by admitted streams while a stream waits; a waiter
    /// that sees it move knows the scan is not stuck.
    progress: AtomicU64,
    /// Streams currently waiting (read without the lock on every batch).
    waiting: AtomicUsize,
    next_id: AtomicU64,
}

#[derive(Debug, Default)]
struct AdmissionState {
    admitted: usize,
    waiters: HashMap<u64, Waker>,
}

impl ScanAdmission {
    /// A new, empty admission gate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Streams currently admitted.
    pub fn admitted(&self) -> usize {
        self.lock().admitted
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, AdmissionState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wake_waiters(&self) {
        let wakers: Vec<Waker> = self.lock().waiters.drain().map(|(_, w)| w).collect();
        for w in wakers {
            w.wake();
        }
    }
}

/// One stream's read-buffer reservation, admitted through a shared
/// [`ScanAdmission`].
///
/// Poll [`Self::poll_admit`] before reading; call [`Self::on_batch`] for
/// every batch read and [`Self::release`] (or drop) when the stream ends.
#[derive(Debug)]
pub struct ScanReservation {
    gate: Arc<ScanAdmission>,
    reservation: MemoryReservation,
    bytes: usize,
    gated: bool,
    phase: Phase,
}

#[derive(Debug)]
enum Phase {
    Pending(Option<Waiting>),
    Admitted,
    Released,
}

#[derive(Debug)]
struct Waiting {
    id: u64,
    seen_progress: u64,
    deadline: Pin<Box<tokio::time::Sleep>>,
}

impl ScanReservation {
    /// Reserve `bytes` against `pool` for a stream of the scan that owns
    /// `gate`. `gated = false` records the bytes with `grow` on the first
    /// poll without waiting.
    pub fn new(
        pool: &Arc<dyn MemoryPool>,
        gate: Arc<ScanAdmission>,
        bytes: usize,
        gated: bool,
    ) -> Self {
        Self {
            gate,
            reservation: MemoryConsumer::new("ParquetScan").register(pool.clone()),
            bytes,
            gated,
            phase: Phase::Pending(None),
        }
    }

    /// Bytes currently reserved.
    pub fn size(&self) -> usize {
        self.reservation.size()
    }

    /// Ready once the stream may read; see the module docs for when that is.
    pub fn poll_admit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let waiting = match &mut self.phase {
            Phase::Pending(waiting) => waiting,
            Phase::Admitted | Phase::Released => return Poll::Ready(()),
        };
        let gate = Arc::clone(&self.gate);
        let mut state = gate.lock();
        let forced = if !self.gated || self.reservation.try_grow(self.bytes).is_ok() {
            if !self.gated {
                self.reservation.grow(self.bytes);
            }
            None
        } else if state.admitted == 0 {
            Some("forced minimum")
        } else {
            let progress = gate.progress.load(Ordering::Acquire);
            match waiting {
                None => {
                    *waiting = Some(Waiting {
                        id: gate.next_id.fetch_add(1, Ordering::Relaxed),
                        seen_progress: progress,
                        deadline: Box::pin(tokio::time::sleep(STALL_TIMEOUT)),
                    });
                    gate.waiting.fetch_add(1, Ordering::AcqRel);
                }
                Some(w) if w.seen_progress != progress => {
                    w.seen_progress = progress;
                    w.deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + STALL_TIMEOUT);
                }
                Some(_) => {}
            }
            let w = waiting.as_mut().expect("set above");
            if w.deadline.as_mut().poll(cx).is_pending() {
                state.waiters.insert(w.id, cx.waker().clone());
                return Poll::Pending;
            }
            Some("stall timeout")
        };
        if let Some(reason) = forced {
            self.reservation.grow(self.bytes);
            if reason != "forced minimum" {
                // Count it as progress, so the other waiters restart their
                // wait instead of all being let in by the same stall.
                gate.progress.fetch_add(1, Ordering::Release);
                tracing::warn!(
                    target: "arneb::mem",
                    bytes = self.bytes,
                    admitted = state.admitted,
                    "scan admitted past the memory cap after {STALL_TIMEOUT:?} without progress"
                );
            }
        }
        if let Some(w) = waiting.take() {
            state.waiters.remove(&w.id);
            gate.waiting.fetch_sub(1, Ordering::AcqRel);
        }
        state.admitted += 1;
        self.phase = Phase::Admitted;
        Poll::Ready(())
    }

    /// Record that the stream yielded a batch: waiting siblings re-check
    /// whether the pool has room.
    pub fn on_batch(&self) {
        // Only waiters read `progress`: without them this is one load.
        if self.gate.waiting.load(Ordering::Acquire) > 0 {
            self.gate.progress.fetch_add(1, Ordering::Release);
            self.gate.wake_waiters();
        }
    }

    /// Free the buffer and let a waiting sibling in. Idempotent.
    pub fn release(&mut self) {
        match std::mem::replace(&mut self.phase, Phase::Released) {
            Phase::Admitted => {
                self.reservation.free();
                self.gate.lock().admitted -= 1;
                self.gate.wake_waiters();
            }
            Phase::Pending(Some(w)) => {
                self.gate.lock().waiters.remove(&w.id);
                self.gate.waiting.fetch_sub(1, Ordering::AcqRel);
            }
            Phase::Pending(None) | Phase::Released => {}
        }
    }
}

impl Drop for ScanReservation {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
    use futures::future::poll_fn;
    use futures::FutureExt;

    fn admit_now(r: &mut ScanReservation) -> bool {
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        r.poll_admit(&mut cx).is_ready()
    }

    #[tokio::test]
    async fn admits_everything_when_the_pool_has_room() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let gate = Arc::new(ScanAdmission::new());
        let mut rs: Vec<_> = (0..8)
            .map(|_| ScanReservation::new(&pool, Arc::clone(&gate), 100, true))
            .collect();
        assert!(rs.iter_mut().all(admit_now));
        assert_eq!(pool.reserved(), 800);
        drop(rs);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(gate.admitted(), 0);
    }

    #[tokio::test]
    async fn one_stream_is_forced_in_and_the_rest_wait_for_it() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(150));
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut c = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        assert!(admit_now(&mut a), "fits");
        assert!(!admit_now(&mut b), "no room and a sibling runs");
        assert!(!admit_now(&mut c));
        assert_eq!(pool.reserved(), 100);

        // Releasing `a` wakes both; one gets the room, the other waits.
        let b_fut = poll_fn(|cx| b.poll_admit(cx));
        a.release();
        b_fut.now_or_never().expect("woken and admitted");
        assert!(!admit_now(&mut c));
        assert_eq!(pool.reserved(), 100);
        drop(b);
        assert!(admit_now(&mut c));
        drop(c);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn forced_minimum_when_other_consumers_fill_the_pool() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let mut other = MemoryConsumer::new("Other").register(pool.clone());
        other.try_grow(100).unwrap();
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 40, true);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 40, true);
        assert!(admit_now(&mut a), "the first stream always runs");
        assert!(!admit_now(&mut b));
        assert_eq!(pool.reserved(), 140);
        // A separate scan has its own minimum.
        let mut other_scan = ScanReservation::new(&pool, Arc::new(ScanAdmission::new()), 40, true);
        assert!(admit_now(&mut other_scan));
    }

    #[tokio::test]
    async fn ungated_records_past_the_limit_without_waiting() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(10));
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 40, false);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 40, false);
        assert!(admit_now(&mut a) && admit_now(&mut b));
        assert_eq!(pool.reserved(), 80);
    }

    #[tokio::test]
    async fn dropping_a_waiting_stream_unregisters_it() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        assert!(admit_now(&mut a));
        assert!(!admit_now(&mut b));
        assert_eq!(gate.waiting.load(Ordering::Acquire), 1);
        drop(b);
        assert_eq!(gate.waiting.load(Ordering::Acquire), 0);
        assert!(gate.lock().waiters.is_empty());
        assert_eq!(pool.reserved(), 100);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_scan_admits_a_waiter_after_the_timeout() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        assert!(admit_now(&mut a));
        let started = tokio::time::Instant::now();
        // Progress before the deadline pushes it back.
        let progress = {
            let a = &a;
            async move {
                tokio::time::sleep(STALL_TIMEOUT / 2).await;
                a.on_batch();
            }
        };
        let ((), ()) = tokio::join!(poll_fn(|cx| b.poll_admit(cx)), progress);
        let waited = started.elapsed();
        assert!(waited >= STALL_TIMEOUT + STALL_TIMEOUT / 2, "{waited:?}");
        assert_eq!(pool.reserved(), 200);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stall_lets_in_one_waiter_at_a_time() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let gate = Arc::new(ScanAdmission::new());
        let mut a = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut b = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        let mut c = ScanReservation::new(&pool, Arc::clone(&gate), 100, true);
        assert!(admit_now(&mut a));
        let started = tokio::time::Instant::now();
        let fb = async {
            poll_fn(|cx| b.poll_admit(cx)).await;
            started.elapsed()
        };
        let fc = async {
            poll_fn(|cx| c.poll_admit(cx)).await;
            started.elapsed()
        };
        let (tb, tc) = tokio::join!(fb, fc);
        let (first, second) = (tb.min(tc), tb.max(tc));
        assert!(
            first >= STALL_TIMEOUT && first < 2 * STALL_TIMEOUT,
            "{first:?}"
        );
        assert!(second >= 2 * STALL_TIMEOUT, "{second:?}");
        assert_eq!(gate.admitted(), 3);
    }
}
