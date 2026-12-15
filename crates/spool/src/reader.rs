//! Reads a committed task attempt from the spool (D4, D6).

use std::collections::VecDeque;
use std::io::Cursor;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::task::JoinHandle;

use crate::error::SpoolError;
use crate::location::AttemptLocation;
use crate::manifest::{schema_fingerprint, segment_checksum, Manifest, SegmentManifest};
use crate::LOG_TARGET;

/// A stream of one output partition's batches.
pub type SpoolBatchStream = BoxStream<'static, Result<RecordBatch, SpoolError>>;

/// A committed attempt, opened by its manifest.
///
/// The reader never lists prefixes: it reads exactly the segments the
/// manifest names, so segments of other attempts, or stray segments of this
/// one, are never seen.
#[derive(Debug, Clone)]
pub struct SpoolReader {
    store: Arc<dyn ObjectStore>,
    location: AttemptLocation,
    manifest: Arc<Manifest>,
    schema: SchemaRef,
}

impl SpoolReader {
    /// Reads and checks the manifest of `location`, for output of `schema`.
    ///
    /// Fails with [`SpoolError::NotCommitted`] when the attempt has no
    /// manifest, [`SpoolError::CorruptManifest`] when it can't be parsed or
    /// contradicts itself, and [`SpoolError::SchemaMismatch`] when it was
    /// written for another schema.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        location: AttemptLocation,
        schema: SchemaRef,
    ) -> Result<Self, SpoolError> {
        let path = location.manifest_path();
        let bytes = match store.get(&path).await {
            Ok(result) => result
                .bytes()
                .await
                .map_err(|e| SpoolError::store(&path, e))?,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(SpoolError::NotCommitted {
                    path: path.to_string(),
                })
            }
            Err(e) => return Err(SpoolError::store(&path, e)),
        };
        let manifest = Manifest::parse(&bytes, path.as_ref(), &location)?;
        let expected = schema_fingerprint(&schema);
        if manifest.schema_fingerprint != expected {
            return Err(SpoolError::SchemaMismatch {
                expected,
                found: manifest.schema_fingerprint,
            });
        }
        Ok(Self {
            store,
            location,
            manifest: Arc::new(manifest),
            schema,
        })
    }

    /// The attempt's manifest.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// The attempt read.
    pub fn location(&self) -> &AttemptLocation {
        &self.location
    }

    /// Streams output partition `partition`, one segment at a time with the
    /// next one prefetched. Each segment's bytes, CRC-32C (when the
    /// manifest lists one) and rows are checked against the manifest; a
    /// difference (a missing, truncated or corrupt segment) ends the stream
    /// with a retryable [`SpoolError::ReadMismatch`].
    ///
    /// Must be polled inside a Tokio runtime (the prefetch is a task).
    pub fn read_partition(&self, partition: usize) -> Result<SpoolBatchStream, SpoolError> {
        let entry =
            self.manifest
                .partitions
                .get(partition)
                .ok_or(SpoolError::PartitionOutOfRange {
                    partition,
                    partitions: self.manifest.partitions.len(),
                })?;
        let segments = entry
            .segments
            .iter()
            .map(|segment| {
                (
                    self.location.segment_path(partition, segment.seq),
                    segment.clone(),
                )
            })
            .collect();
        let state = ReadState {
            store: Arc::clone(&self.store),
            fingerprint: self.manifest.schema_fingerprint.clone(),
            schema: Arc::clone(&self.schema),
            remaining: segments,
            pending: None,
            current: None,
            rows: 0,
            expected_rows: entry.rows,
            partition_path: self.location.partition_prefix(partition),
            done: false,
        };
        Ok(futures::stream::try_unfold(state, ReadState::next).boxed())
    }
}

/// Aborts the prefetch task when the stream is dropped.
struct Prefetch(JoinHandle<Result<Bytes, object_store::Error>>);

impl Drop for Prefetch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct CurrentSegment {
    reader: StreamReader<Cursor<Bytes>>,
    path: Path,
    segment: SegmentManifest,
    rows: u64,
}

struct ReadState {
    store: Arc<dyn ObjectStore>,
    fingerprint: String,
    schema: SchemaRef,
    remaining: VecDeque<(Path, SegmentManifest)>,
    pending: Option<(Path, SegmentManifest, Prefetch)>,
    current: Option<CurrentSegment>,
    rows: u64,
    expected_rows: u64,
    partition_path: Path,
    done: bool,
}

impl ReadState {
    fn prefetch_next(&mut self) {
        if let Some((path, segment)) = self.remaining.pop_front() {
            let store = Arc::clone(&self.store);
            let get_path = path.clone();
            let handle = tokio::spawn(async move { store.get(&get_path).await?.bytes().await });
            self.pending = Some((path, segment, Prefetch(handle)));
        }
    }

    async fn next(mut self) -> Result<Option<(RecordBatch, Self)>, SpoolError> {
        if self.done {
            return Ok(None);
        }
        if self.pending.is_none() && self.current.is_none() {
            // First poll: start fetching the first segment.
            self.prefetch_next();
        }
        loop {
            if let Some(current) = self.current.as_mut() {
                match current.reader.next() {
                    Some(Ok(batch)) => {
                        current.rows += batch.num_rows() as u64;
                        self.rows += batch.num_rows() as u64;
                        if current.rows > current.segment.rows {
                            let (path, expected, got) =
                                (current.path.clone(), current.segment.rows, current.rows);
                            return Err(self.mismatch(
                                &path,
                                format!("segment has more than the {expected} rows listed ({got} so far)"),
                            ));
                        }
                        return Ok(Some((batch, self)));
                    }
                    Some(Err(e)) => {
                        let path = current.path.clone();
                        return Err(self.mismatch(&path, format!("segment can't be decoded: {e}")));
                    }
                    None => {
                        if current.rows != current.segment.rows {
                            let (path, expected, got) =
                                (current.path.clone(), current.segment.rows, current.rows);
                            return Err(self.mismatch(
                                &path,
                                format!("segment has {got} rows, manifest lists {expected}"),
                            ));
                        }
                        self.current = None;
                    }
                }
            }
            let Some((path, segment, prefetch)) = self.pending.take() else {
                if self.rows != self.expected_rows {
                    let path = self.partition_path.clone();
                    let message = format!(
                        "partition has {} rows, manifest lists {}",
                        self.rows, self.expected_rows
                    );
                    return Err(self.mismatch(&path, message));
                }
                self.done = true;
                return Ok(None);
            };
            let bytes = match fetch(prefetch).await {
                Ok(bytes) => bytes,
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(self.mismatch(&path, "segment is missing".to_string()))
                }
                Err(e) => return Err(SpoolError::store(&path, e)),
            };
            // The next segment downloads while this one is decoded.
            self.prefetch_next();
            if bytes.len() as u64 != segment.bytes {
                let message = format!(
                    "segment is {} bytes, manifest lists {}",
                    bytes.len(),
                    segment.bytes
                );
                return Err(self.mismatch(&path, message));
            }
            if let Some(expected) = segment.crc32c {
                let found = segment_checksum(&bytes);
                if found != expected {
                    let message =
                        format!("segment CRC-32C is {found:08x}, manifest lists {expected:08x}");
                    return Err(self.mismatch(&path, message));
                }
            }
            let reader = match StreamReader::try_new(Cursor::new(bytes), None) {
                Ok(reader) => reader,
                Err(e) => {
                    return Err(self.mismatch(&path, format!("segment can't be decoded: {e}")))
                }
            };
            let found = schema_fingerprint(&reader.schema());
            if found != self.fingerprint {
                return Err(self.mismatch(
                    &path,
                    format!(
                        "segment schema fingerprint {found}, manifest lists {}",
                        self.fingerprint
                    ),
                ));
            }
            debug_assert_eq!(found, schema_fingerprint(&self.schema));
            self.current = Some(CurrentSegment {
                reader,
                path,
                segment,
                rows: 0,
            });
        }
    }

    fn mismatch(&mut self, path: &Path, message: String) -> SpoolError {
        self.done = true;
        self.pending = None;
        tracing::warn!(target: LOG_TARGET, path = %path, error = %message, "spool read mismatch");
        SpoolError::ReadMismatch {
            path: path.to_string(),
            message,
        }
    }
}

async fn fetch(mut prefetch: Prefetch) -> Result<Bytes, object_store::Error> {
    match (&mut prefetch.0).await {
        Ok(result) => result,
        Err(e) => Err(object_store::Error::Generic {
            store: "spool",
            source: Box::new(e),
        }),
    }
}
