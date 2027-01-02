//! A limit on the reads of files and objects that run at the same time.
//!
//! A scan opens all of its partitions at once, and a partition is at least
//! one file. Without a limit, a table of thousands of small files has as many
//! files or connections open, or more, and runs the process out of file
//! descriptors.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use object_store::path::Path;
use object_store::{
    coalesce_ranges, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, Result, OBJECT_STORE_COALESCE_DEFAULT,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::Instrument;

/// Default for [`storage_max_reads`]: far more than a node needs to keep its
/// cores busy, and a quarter of the 1024 files a Linux process may usually
/// have open.
const STORAGE_MAX_READS: usize = 256;

/// Reads of files and objects this process runs at the same time:
/// `ARNEB_STORAGE_MAX_READS`, default 256; `0` is no limit. Read once and
/// logged on `arneb::config`; a value that does not parse is reported and the
/// default used.
pub fn storage_max_reads() -> usize {
    static READS: OnceLock<usize> = OnceLock::new();
    *READS.get_or_init(|| {
        let raw = std::env::var("ARNEB_STORAGE_MAX_READS").ok();
        let value = match raw.as_deref().map(|s| s.trim().parse::<usize>()) {
            Some(Ok(n)) => n.min(Semaphore::MAX_PERMITS),
            Some(Err(_)) => {
                tracing::warn!(
                    target: "arneb::config",
                    value = raw.as_deref().unwrap_or_default(),
                    "ARNEB_STORAGE_MAX_READS is not a number of reads; using the default"
                );
                STORAGE_MAX_READS
            }
            None => STORAGE_MAX_READS,
        };
        tracing::info!(
            target: "arneb::config",
            storage_max_reads = value,
            "ARNEB_STORAGE_MAX_READS effective value (default 256; 0: no limit)"
        );
        value
    })
}

/// `store` with the limit of [`storage_max_reads`], which all stores of the
/// process share, as they share its file descriptors. `local`: it is the file
/// system, which reads several ranges of a file with one open file.
pub(crate) fn limited(store: Arc<dyn ObjectStore>, local: bool) -> Arc<dyn ObjectStore> {
    static READS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    match storage_max_reads() {
        0 => store,
        max => {
            let reads = READS.get_or_init(|| Arc::new(Semaphore::new(max)));
            Arc::new(ReadLimit {
                inner: store,
                local,
                reads: Arc::clone(reads),
            })
        }
    }
}

/// A store whose reads wait for one of `reads`.
///
/// A read has it only while the request runs, never while its data waits to
/// be used: a scan that waits for another one must not keep that one from
/// reading. So the request runs in a task of its own, which goes on when the
/// scan is not polled, and the bytes of a range are all read before they are
/// handed over. The body of a whole object is streamed without it.
#[derive(Debug)]
struct ReadLimit {
    inner: Arc<dyn ObjectStore>,
    local: bool,
    reads: Arc<Semaphore>,
}

impl ReadLimit {
    /// Runs `request` on the store once there is room for it.
    async fn run<T: Send + 'static>(
        &self,
        request: impl FnOnce(Arc<dyn ObjectStore>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    ) -> Result<T> {
        let (inner, reads) = (Arc::clone(&self.inner), Arc::clone(&self.reads));
        // Dropping the set, when the caller no longer wants the answer, ends
        // the request.
        let mut task = JoinSet::new();
        task.spawn(
            async move {
                // The semaphore is never closed.
                let _read = reads.acquire().await;
                request(inner).await
            }
            .in_current_span(),
        );
        match task.join_next().await {
            Some(result) => result?,
            None => unreachable!("one task was spawned"),
        }
    }
}

impl std::fmt::Display for ReadLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ReadLimit({})", self.inner)
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for ReadLimit {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let location = location.clone();
        let is_range = !options.head
            && matches!(
                options.range,
                Some(GetRange::Bounded(_) | GetRange::Suffix(_))
            );
        let request = move |store: Arc<dyn ObjectStore>| {
            async move {
                let mut result = store.get_opts(&location, options).await?;
                if is_range {
                    let empty = GetResultPayload::Stream(futures::stream::empty().boxed());
                    let read = GetResult {
                        payload: std::mem::replace(&mut result.payload, empty),
                        meta: result.meta.clone(),
                        range: result.range.clone(),
                        attributes: Default::default(),
                        extensions: Default::default(),
                    };
                    let bytes = read.bytes().await?;
                    let body = futures::stream::once(async { Ok(bytes) });
                    result.payload = GetResultPayload::Stream(body.boxed());
                }
                Ok(result)
            }
            .boxed()
        };
        self.run(request).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        if self.local {
            let (location, ranges) = (location.clone(), ranges.to_vec());
            let request = move |store: Arc<dyn ObjectStore>| {
                async move { store.get_ranges(&location, &ranges).await }.boxed()
            };
            return self.run(request).await;
        }
        // Each request it takes waits for its own turn.
        coalesce_ranges(
            ranges,
            |range| self.get_range(location, range),
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::try_join_all;
    use object_store::memory::InMemory;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Takes a while for a read and counts those that run.
    #[derive(Debug, Default)]
    struct Slow {
        inner: InMemory,
        running: AtomicUsize,
        most: AtomicUsize,
    }

    impl std::fmt::Display for Slow {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Slow")
        }
    }

    #[async_trait]
    impl ObjectStore for Slow {
        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(running, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
            self.inner.get_opts(location, options).await
        }

        async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
            self.inner.put_opts(l, p, o).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A store with `reads` reads at once, and an object of four megabytes
    /// in it whose first bytes are `0123456789`.
    async fn store(reads: usize) -> (Arc<Slow>, ReadLimit, Path) {
        let slow = Arc::new(Slow::default());
        let limit = ReadLimit {
            inner: slow.clone(),
            local: false,
            reads: Arc::new(Semaphore::new(reads)),
        };
        let path = Path::from("o");
        let mut bytes = b"0123456789".to_vec();
        bytes.resize(4 << 20, b'x');
        limit.put(&path, bytes.into()).await.unwrap();
        (slow, limit, path)
    }

    /// Fails instead of hanging.
    async fn soon<T>(f: impl std::future::Future<Output = T>) -> T {
        let waited = tokio::time::timeout(Duration::from_secs(20), f).await;
        waited.expect("a read waits forever")
    }

    #[tokio::test]
    async fn no_more_reads_run_than_allowed() {
        let (slow, store, path) = store(3).await;
        let reads = (0..40u64).map(|i| {
            let (store, path) = (&store, &path);
            async move {
                if i % 2 == 0 {
                    return Ok(vec![store.get_range(path, i % 9..i % 9 + 1).await?]);
                }
                // Too far apart for one request.
                store.get_ranges(path, &[1..3, 4_000_000..4_000_002]).await
            }
        });
        let read = soon(try_join_all(reads)).await.unwrap();
        for (i, bytes) in read.iter().enumerate() {
            if i % 2 == 0 {
                assert_eq!(bytes[0][..], [b'0' + (i % 9) as u8]);
            } else {
                assert_eq!((&bytes[0][..], &bytes[1][..]), (&b"12"[..], &b"xx"[..]));
            }
        }
        assert_eq!(slow.most.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn data_nobody_takes_does_not_stop_other_reads() {
        let (_, store, path) = store(1).await;
        let whole = soon(store.get(&path)).await.unwrap();
        let options = GetOptions::new().with_range(Some(0..10u64));
        let range = soon(store.get_opts(&path, options)).await.unwrap();
        assert_eq!(soon(store.head(&path)).await.unwrap().size, 4 << 20);
        assert_eq!((range.range.clone(), range.meta.size), (0..10, 4 << 20));
        assert_eq!(range.bytes().await.unwrap(), "0123456789");
        assert_eq!(whole.bytes().await.unwrap().len(), 4 << 20);
    }

    #[tokio::test]
    async fn a_read_nobody_polls_does_not_stop_other_reads() {
        let (_, store, path) = store(1).await;
        let mut stalled = Box::pin(store.get_range(&path, 0..4));
        assert!(futures::poll!(&mut stalled).is_pending());
        // Gives it the time to begin.
        tokio::task::yield_now().await;
        assert_eq!(soon(store.get_range(&path, 4..6)).await.unwrap(), "45");
        assert_eq!(soon(stalled).await.unwrap(), "0123");
    }

    #[tokio::test]
    async fn a_read_that_is_dropped_makes_room() {
        let (_, store, path) = store(1).await;
        let mut dropped = Box::pin(store.get_range(&path, 0..4));
        assert!(futures::poll!(&mut dropped).is_pending());
        tokio::task::yield_now().await;
        drop(dropped);
        assert_eq!(soon(store.get_range(&path, 4..6)).await.unwrap(), "45");
        assert_eq!(store.reads.available_permits(), 1);
    }

    #[tokio::test]
    async fn errors_are_those_of_the_store() {
        let (_, store, _) = store(1).await;
        let missing = soon(store.get_range(&Path::from("none"), 0..1)).await;
        assert!(matches!(missing, Err(object_store::Error::NotFound { .. })));
    }

    #[tokio::test]
    async fn files_are_read_as_well() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("f");
        std::fs::write(&file, "0123456789").unwrap();
        let store = ReadLimit {
            inner: Arc::new(object_store::local::LocalFileSystem::new()),
            local: true,
            reads: Arc::new(Semaphore::new(1)),
        };
        let path = Path::from_absolute_path(&file).unwrap();
        let options = GetOptions::new().with_range(Some(2..4u64));
        // Nobody takes its bytes yet.
        let range = soon(store.get_opts(&path, options)).await.unwrap();
        let whole = soon(store.get(&path)).await.unwrap();
        let ranges = soon(store.get_ranges(&path, &[0..1, 8..10])).await;
        assert_eq!(ranges.unwrap(), ["0", "89"]);
        assert_eq!(range.bytes().await.unwrap(), "23");
        assert!(matches!(whole.payload, GetResultPayload::File(..)));
    }
}
