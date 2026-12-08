//! Accepted Flight server connections, made robust to transient socket
//! buffer exhaustion (#139).
//!
//! On macOS a TCP `write` fails with `ENOBUFS` instead of blocking when
//! the kernel's network buffer pool is momentarily exhausted (`netstat -m`
//! counts these as "requests for memory denied"). The condition clears in
//! milliseconds, but hyper/h2 treats every write error as fatal for the
//! whole connection: the server drops the connection without a GOAWAY and
//! every exchange stream on it fails on the consumer with
//! `stream closed because of a broken pipe`. h2 also keeps only the
//! `io::ErrorKind` of the error, and std maps `ENOBUFS` to
//! `Uncategorized`, so the server side logged only
//! `connection error: uncategorized error`.
//!
//! [`FlightConn`] wraps each accepted socket. A write that fails with
//! `ENOBUFS` is retried after a short backoff (the caller sees `Pending`,
//! and nothing was written, so retrying the same buffer is safe), and the
//! raw OS error of any other IO error is logged before h2 discards it.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// First wait after an `ENOBUFS` write; doubles up to [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_millis(1);
const MAX_BACKOFF: Duration = Duration::from_millis(50);
/// How long consecutive `ENOBUFS` writes are retried before the error is
/// returned. Buffer exhaustion that outlasts this is not transient, and
/// the connection fails as it did before.
const RETRY_BUDGET: Duration = Duration::from_secs(5);

/// Whether `e` is the transient "no buffer space" write error.
fn is_no_buffer_space(e: &io::Error) -> bool {
    #[cfg(unix)]
    {
        e.raw_os_error() == Some(libc::ENOBUFS)
    }
    #[cfg(not(unix))]
    {
        let _ = e;
        false
    }
}

/// An accepted Flight connection; see the module docs.
pub(crate) struct FlightConn<T> {
    inner: T,
    /// Backoff before the next write attempt, while retrying `ENOBUFS`.
    backoff: Option<Pin<Box<Sleep>>>,
    /// When the current run of `ENOBUFS` writes started, and the wait
    /// before the next attempt.
    retrying_since: Option<Instant>,
    next_backoff: Duration,
    /// Writes retried on this connection, for the log.
    retried: u64,
}

impl<T> FlightConn<T> {
    pub(crate) fn new(inner: T) -> Self {
        Self {
            inner,
            backoff: None,
            retrying_since: None,
            next_backoff: FIRST_BACKOFF,
            retried: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn get_ref(&self) -> &T {
        &self.inner
    }

    /// Wait out a pending backoff. `Pending` until it has elapsed.
    fn poll_backoff(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(sleep) = self.backoff.as_mut() {
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.backoff = None;
        }
        Poll::Ready(())
    }

    /// Route the result of a write attempt: an `ENOBUFS` within budget
    /// becomes a backoff and `Pending`; anything else ends the run.
    fn on_write_result<R>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<R>>,
        op: &'static str,
    ) -> Poll<io::Result<R>> {
        match result {
            Poll::Ready(Err(e)) if is_no_buffer_space(&e) => {
                let now = Instant::now();
                let since = *self.retrying_since.get_or_insert(now);
                if now.duration_since(since) >= RETRY_BUDGET {
                    tracing::warn!(
                        target: "arneb::exchange",
                        op,
                        os_error = e.raw_os_error(),
                        retried_for_ms = now.duration_since(since).as_millis() as u64,
                        "flight connection write still out of buffer space, giving up"
                    );
                    self.retrying_since = None;
                    self.next_backoff = FIRST_BACKOFF;
                    return Poll::Ready(Err(e));
                }
                if self.retried == 0 {
                    tracing::info!(
                        target: "arneb::exchange",
                        op,
                        os_error = e.raw_os_error(),
                        "flight connection write out of buffer space, retrying"
                    );
                }
                self.retried += 1;
                let mut sleep = Box::pin(tokio::time::sleep(self.next_backoff));
                self.next_backoff = (self.next_backoff * 2).min(MAX_BACKOFF);
                // Register the waker; a zero-length wait can be ready already.
                if sleep.as_mut().poll(cx).is_ready() {
                    cx.waker().wake_by_ref();
                } else {
                    self.backoff = Some(sleep);
                }
                Poll::Pending
            }
            Poll::Ready(result) => {
                self.retrying_since = None;
                self.next_backoff = FIRST_BACKOFF;
                if let Err(e) = &result {
                    log_io_error(op, e);
                }
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// h2 keeps only the `ErrorKind` of an IO error, so log the raw OS error
/// here, where it is still known.
fn log_io_error(op: &'static str, e: &io::Error) {
    tracing::debug!(
        target: "arneb::exchange",
        op,
        kind = ?e.kind(),
        os_error = e.raw_os_error(),
        error = %e,
        "flight connection io error"
    );
}

impl<T: AsyncRead + Unpin> AsyncRead for FlightConn<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Err(e)) = &result {
            log_io_error("read", e);
        }
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for FlightConn<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.poll_backoff(cx).is_pending() {
            return Poll::Pending;
        }
        let result = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.on_write_result(cx, result, "write")
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if this.poll_backoff(cx).is_pending() {
            return Poll::Pending;
        }
        let result = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.on_write_result(cx, result, "write")
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.poll_backoff(cx).is_pending() {
            return Poll::Pending;
        }
        let result = Pin::new(&mut this.inner).poll_flush(cx);
        this.on_write_result(cx, result, "flush")
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        if let Poll::Ready(Err(e)) = &result {
            log_io_error("shutdown", e);
        }
        result
    }
}

impl<T: tonic::transport::server::Connected> tonic::transport::server::Connected for FlightConn<T> {
    type ConnectInfo = T::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// A writer whose first `failures` writes fail with `error`.
    struct Flaky {
        failures: usize,
        error: i32,
        written: Vec<u8>,
        attempts: usize,
    }

    impl AsyncWrite for Flaky {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.attempts += 1;
            if self.failures > 0 {
                self.failures -= 1;
                return Poll::Ready(Err(io::Error::from_raw_os_error(self.error)));
            }
            self.written.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn flaky(failures: usize, error: i32) -> FlightConn<Flaky> {
        FlightConn::new(Flaky {
            failures,
            error,
            written: Vec::new(),
            attempts: 0,
        })
    }

    /// `ENOBUFS` is retried and the bytes arrive intact: before #139's
    /// fix the first one failed the connection and every stream on it.
    #[tokio::test]
    async fn a_write_out_of_buffer_space_is_retried() {
        let mut conn = flaky(5, libc::ENOBUFS);
        conn.write_all(b"flight frame").await.unwrap();
        assert_eq!(conn.inner.written, b"flight frame");
        assert_eq!(conn.inner.attempts, 6);
        assert_eq!(conn.retried, 5);
    }

    /// Buffer exhaustion that outlasts the retry budget is not transient:
    /// the error reaches the caller.
    #[tokio::test(start_paused = true)]
    async fn persistent_buffer_exhaustion_fails_the_write() {
        let mut conn = flaky(usize::MAX, libc::ENOBUFS);
        let err = conn.write_all(b"flight frame").await.unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOBUFS));
        assert!(conn.inner.written.is_empty());
    }

    /// Any other write error fails at once, unchanged.
    #[tokio::test]
    async fn other_write_errors_are_not_retried() {
        let mut conn = flaky(1, libc::EPIPE);
        let err = conn.write_all(b"flight frame").await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(conn.inner.attempts, 1);
    }
}
