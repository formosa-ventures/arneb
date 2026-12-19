//! Cooperative yielding for operators that do long runs of CPU work.
//!
//! A query is cancelled by dropping its future (pgwire cancel, Trino and
//! `/api/v2` `DELETE`, `statement_timeout`), and a future can only be
//! dropped while it is not being polled. An operator whose input and
//! output are both ready at once (an in-memory input, a consumer that
//! polls again as soon as it gets a batch) can run for minutes inside one
//! poll; the cancel then waits for the whole run, and every other task on
//! the same runtime thread (timers, S3 reads) waits with it (#545).

use std::time::{Duration, Instant};

/// How long an operator may run before it hands the runtime back.
const TIME_SLICE: Duration = Duration::from_millis(10);

#[cfg(test)]
thread_local! {
    static TEST_SLICE: std::cell::Cell<Duration> = const { std::cell::Cell::new(TIME_SLICE) };
}

/// Overrides the time slice on the current test thread until cleared.
#[cfg(test)]
pub(crate) fn set_time_slice_for_test(duration: Option<Duration>) {
    TEST_SLICE.set(duration.unwrap_or(TIME_SLICE));
}

/// Checks the shared time slice against the work an operator has measured.
pub(crate) fn slice_expired(elapsed: Duration) -> bool {
    #[cfg(test)]
    let duration = TEST_SLICE.get();
    #[cfg(not(test))]
    let duration = TIME_SLICE;
    elapsed >= duration
}

/// Yields to the runtime once [`TIME_SLICE`] of work has passed since the
/// last yield. A time slice rather than a yield per batch, because each
/// yield also polls the runtime's I/O and timer driver.
pub(crate) struct TimeSlice {
    since: Instant,
}

impl TimeSlice {
    pub(crate) fn new() -> Self {
        Self {
            since: Instant::now(),
        }
    }

    pub(crate) fn expired(&self) -> bool {
        slice_expired(self.since.elapsed())
    }

    /// Yields if the current slice is used up. Call between units of work
    /// (an output batch), never while holding a lock.
    pub(crate) async fn tick(&mut self) {
        if self.expired() {
            tokio::task::yield_now().await;
            *self = Self::new();
        }
    }
}
