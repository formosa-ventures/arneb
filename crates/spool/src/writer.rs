//! Writes one task attempt's output partitions to the spool (D4).

use std::sync::Arc;

use arneb_common::memory_pool::BatchMemorySizer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::stream::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};

use crate::error::SpoolError;
use crate::location::AttemptLocation;
use crate::manifest::{
    schema_fingerprint, segment_checksum, Manifest, PartitionManifest, SegmentManifest,
    MANIFEST_FORMAT_VERSION,
};

/// Default target size of a segment's buffered batches (8 MiB,
/// `exchange_spool_segment_bytes`).
pub const DEFAULT_SEGMENT_BYTES: usize = 8 * 1024 * 1024;

/// How many of the last segments [`SpoolWriter::finish`] uploads at once.
const FINISH_UPLOAD_CONCURRENCY: usize = 8;

/// Settings of a [`SpoolWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolWriterOptions {
    /// A partition's buffer is encoded as a segment once its batches reach
    /// this many bytes in memory. The config enforces at least 1 MiB; the
    /// writer accepts any positive size.
    pub segment_bytes: usize,
    /// The most segment bytes this attempt may write (the query's remaining
    /// spool budget at dispatch, D13). `None` for no limit.
    pub max_bytes: Option<u64>,
}

impl Default for SpoolWriterOptions {
    fn default() -> Self {
        Self {
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            max_bytes: None,
        }
    }
}

#[derive(Default)]
struct PartitionBuffer {
    batches: Vec<RecordBatch>,
    sizer: BatchMemorySizer,
    buffered_bytes: usize,
    /// One entry per segment encoded so far, indexed by `seq`: `None` until
    /// the segment's upload is committed with [`SpoolWriter::commit_segment`].
    segments: Vec<Option<SegmentManifest>>,
}

/// A segment encoded by [`SpoolWriter`] and not yet uploaded.
///
/// Upload it with [`PendingSegment::upload`] (no lock on the writer is
/// needed, so uploads of several partitions run concurrently), then record
/// it with [`SpoolWriter::commit_segment`]. Until then it holds the encoded
/// bytes ([`PendingSegment::bytes`]). A pending segment that is dropped
/// instead makes [`SpoolWriter::finish`] fail, so an attempt whose upload
/// failed can't commit.
pub struct PendingSegment {
    store: Arc<dyn ObjectStore>,
    location: AttemptLocation,
    partition: usize,
    path: Path,
    entry: SegmentManifest,
    released_bytes: usize,
    payload: Bytes,
}

impl std::fmt::Debug for PendingSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingSegment")
            .field("path", &self.path)
            .field("entry", &self.entry)
            .field("released_bytes", &self.released_bytes)
            .finish()
    }
}

impl PendingSegment {
    /// The output partition the segment belongs to.
    pub fn partition(&self) -> usize {
        self.partition
    }

    /// The object the segment is uploaded to.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Rows in the segment.
    pub fn rows(&self) -> u64 {
        self.entry.rows
    }

    /// The encoded segment's size: the bytes held until it is uploaded,
    /// and the bytes it counts against the attempt's budget.
    pub fn bytes(&self) -> u64 {
        self.entry.bytes
    }

    /// Buffered batch bytes the writer released when it encoded this
    /// segment (what [`SpoolWriter::buffered_bytes`] went down by).
    pub fn released_bytes(&self) -> usize {
        self.released_bytes
    }

    /// Uploads the segment with a single `put`. Commit the result with
    /// [`SpoolWriter::commit_segment`].
    pub async fn upload(self) -> Result<UploadedSegment, SpoolError> {
        self.store
            .put(&self.path, PutPayload::from(self.payload))
            .await
            .map_err(|e| SpoolError::store(&self.path, e))?;
        Ok(UploadedSegment {
            location: self.location,
            partition: self.partition,
            path: self.path,
            entry: self.entry,
        })
    }
}

/// A segment that is in the store, to be recorded in the manifest with
/// [`SpoolWriter::commit_segment`]. Only [`PendingSegment::upload`] makes
/// one.
#[derive(Debug)]
pub struct UploadedSegment {
    location: AttemptLocation,
    partition: usize,
    path: Path,
    entry: SegmentManifest,
}

/// Writes a task attempt's output: one buffer per output partition, encoded
/// as an LZ4-compressed Arrow IPC segment when it reaches
/// [`SpoolWriterOptions::segment_bytes`], each segment uploaded with a
/// single `put`, and a manifest written by [`SpoolWriter::finish`] as the
/// commit.
///
/// Encoding and upload are separate steps, so that one partition's upload
/// doesn't hold up the others when several producers share a writer:
///
/// 1. [`SpoolWriter::write`] buffers a batch and, when the buffer is full,
///    encodes it and returns a [`PendingSegment`]. The budget is checked
///    here, so a segment over budget is never uploaded.
/// 2. [`PendingSegment::upload`] puts it, without the writer.
/// 3. [`SpoolWriter::commit_segment`] records it for the manifest.
///
/// [`SpoolWriter::write_and_upload`] does all three inline, for callers that
/// don't need concurrent uploads. Segments of one partition may be uploaded
/// and committed in any order; the manifest lists them in the order their
/// batches were written.
///
/// [`SpoolWriter::finish`] refuses to commit while a segment is pending, and
/// dropping the writer without `finish` leaves no manifest, so the segments
/// of an attempt that failed are never read. Every `put` is atomic on S3 and
/// on `LocalFileSystem`; the writer never uses multipart uploads.
pub struct SpoolWriter {
    store: Arc<dyn ObjectStore>,
    location: AttemptLocation,
    schema: SchemaRef,
    ipc_options: IpcWriteOptions,
    options: SpoolWriterOptions,
    partitions: Vec<PartitionBuffer>,
    /// The sum of every partition's `buffered_bytes`, kept as a running
    /// total so [`SpoolWriter::buffered_bytes`] is O(1).
    buffered_bytes: usize,
    /// Bytes of every segment encoded so far, pending or committed: what
    /// the budget is checked against.
    bytes_encoded: u64,
    /// Bytes of the committed segments.
    bytes_written: u64,
    /// Segments encoded and not yet committed.
    pending_segments: usize,
}

impl std::fmt::Debug for SpoolWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpoolWriter")
            .field("location", &self.location)
            .field("partitions", &self.partitions.len())
            .field("buffered_bytes", &self.buffered_bytes)
            .field("bytes_encoded", &self.bytes_encoded)
            .field("bytes_written", &self.bytes_written)
            .field("pending_segments", &self.pending_segments)
            .finish()
    }
}

impl SpoolWriter {
    /// A writer for `output_partitions` partitions of batches with `schema`,
    /// under `location`.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        location: AttemptLocation,
        schema: SchemaRef,
        output_partitions: usize,
        options: SpoolWriterOptions,
    ) -> Result<Self, SpoolError> {
        let ipc_options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::LZ4_FRAME))
            .map_err(|e| SpoolError::Encode(e.to_string()))?;
        Ok(Self {
            store,
            location,
            schema,
            ipc_options,
            options: SpoolWriterOptions {
                segment_bytes: options.segment_bytes.max(1),
                ..options
            },
            partitions: (0..output_partitions)
                .map(|_| PartitionBuffer::default())
                .collect(),
            buffered_bytes: 0,
            bytes_encoded: 0,
            bytes_written: 0,
            pending_segments: 0,
        })
    }

    /// The attempt this writer writes.
    pub fn location(&self) -> &AttemptLocation {
        &self.location
    }

    /// Bytes of batches buffered in memory and not yet encoded, over every
    /// partition. O(1): the writer keeps a running total.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Bytes of the segments committed so far.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Segments encoded (returned as a [`PendingSegment`]) and not yet
    /// committed.
    pub fn pending_segments(&self) -> usize {
        self.pending_segments
    }

    /// Appends `batch` to output partition `partition`. If the partition's
    /// buffer reached the segment size, encodes it and returns the segment
    /// to upload and commit. Batches with no rows are skipped.
    ///
    /// Fails with [`SpoolError::BudgetExceeded`] if the segment would pass
    /// the attempt's budget; nothing is uploaded then.
    ///
    /// The batch must have the writer's column count and column data types
    /// ([`SpoolError::SchemaMismatch`] otherwise). Field names, nullability
    /// flags and metadata are deliberately not compared: operators below an
    /// exchange often produce the same columns under other names (aliases,
    /// projections), and segments are always encoded with the writer's
    /// schema, so readers see the writer's names whatever the batch carried.
    /// The one nullability rule that matters is enforced: a column the
    /// writer's schema declares non-nullable must hold no nulls
    /// ([`SpoolError::NullsInNonNullableColumn`]), because Arrow refuses to
    /// decode such a segment and every read of it would fail. Only top-level
    /// columns are checked.
    pub fn write(
        &mut self,
        partition: usize,
        batch: RecordBatch,
    ) -> Result<Option<PendingSegment>, SpoolError> {
        let partitions = self.partitions.len();
        let buffer = self
            .partitions
            .get_mut(partition)
            .ok_or(SpoolError::PartitionOutOfRange {
                partition,
                partitions,
            })?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let matches_schema = batch.num_columns() == self.schema.fields().len()
            && batch
                .schema()
                .fields()
                .iter()
                .zip(self.schema.fields())
                .all(|(a, b)| a.data_type() == b.data_type());
        if !matches_schema {
            return Err(SpoolError::SchemaMismatch {
                expected: schema_fingerprint(&self.schema),
                found: schema_fingerprint(&batch.schema()),
            });
        }
        if let Some(field) = self
            .schema
            .fields()
            .iter()
            .zip(batch.columns())
            .find(|(field, column)| !field.is_nullable() && column.null_count() > 0)
            .map(|(field, _)| field)
        {
            return Err(SpoolError::NullsInNonNullableColumn {
                column: field.name().clone(),
            });
        }
        let added = buffer.sizer.add(&batch);
        buffer.buffered_bytes += added;
        buffer.batches.push(batch);
        self.buffered_bytes += added;
        if buffer.buffered_bytes >= self.options.segment_bytes {
            return self.encode_partition(partition);
        }
        Ok(None)
    }

    /// [`SpoolWriter::write`], then uploads and commits the segment it
    /// returns, if any, before returning. One upload at a time: for callers
    /// that don't share the writer.
    pub async fn write_and_upload(
        &mut self,
        partition: usize,
        batch: RecordBatch,
    ) -> Result<(), SpoolError> {
        if let Some(segment) = self.write(partition, batch)? {
            self.commit_segment(segment.upload().await?)?;
        }
        Ok(())
    }

    /// Encodes the largest buffer as a (smaller) segment, to free memory
    /// under pressure (D12). `None` when nothing is buffered. The returned
    /// segment's [`PendingSegment::released_bytes`] is what was freed; upload
    /// and commit it as any other.
    pub fn flush_largest(&mut self) -> Result<Option<PendingSegment>, SpoolError> {
        let Some(partition) = self
            .partitions
            .iter()
            .enumerate()
            .filter(|(_, p)| p.buffered_bytes > 0)
            .max_by_key(|(_, p)| p.buffered_bytes)
            .map(|(k, _)| k)
        else {
            return Ok(None);
        };
        self.encode_partition(partition)
    }

    /// Records a segment that [`PendingSegment::upload`] put in the store,
    /// so the manifest lists it.
    ///
    /// Fails with [`SpoolError::UnknownSegment`] for a segment this writer
    /// did not encode, or one already committed.
    pub fn commit_segment(&mut self, segment: UploadedSegment) -> Result<(), SpoolError> {
        let unknown = || SpoolError::UnknownSegment {
            path: segment.path.to_string(),
        };
        if segment.location != self.location {
            return Err(unknown());
        }
        let slot = self
            .partitions
            .get_mut(segment.partition)
            .and_then(|p| p.segments.get_mut(segment.entry.seq as usize))
            .ok_or_else(unknown)?;
        if slot.is_some() {
            return Err(unknown());
        }
        self.bytes_written += segment.entry.bytes;
        self.pending_segments -= 1;
        *slot = Some(segment.entry);
        Ok(())
    }

    /// Encodes every remaining buffer, uploads those segments (a few at a
    /// time) and commits them, then writes the manifest: the commit.
    /// Returns the manifest. `source_fingerprint` is the scan's
    /// partition-list digest (D2), `None` for tasks that scan nothing.
    ///
    /// Fails with [`SpoolError::SegmentsPending`], writing nothing, if a
    /// segment returned by [`SpoolWriter::write`] or
    /// [`SpoolWriter::flush_largest`] was not committed.
    pub async fn finish(
        mut self,
        source_fingerprint: Option<String>,
    ) -> Result<Manifest, SpoolError> {
        if self.pending_segments > 0 {
            return Err(SpoolError::SegmentsPending {
                count: self.pending_segments,
            });
        }
        let mut last = Vec::new();
        for partition in 0..self.partitions.len() {
            last.extend(self.encode_partition(partition)?);
        }
        let uploaded: Vec<UploadedSegment> = futures::stream::iter(last)
            .map(PendingSegment::upload)
            .buffer_unordered(FINISH_UPLOAD_CONCURRENCY)
            .try_collect()
            .await?;
        for segment in uploaded {
            self.commit_segment(segment)?;
        }
        debug_assert_eq!(self.pending_segments, 0);
        let partitions: Vec<PartitionManifest> = self
            .partitions
            .into_iter()
            .map(|p| {
                let segments: Vec<SegmentManifest> = p.segments.into_iter().flatten().collect();
                PartitionManifest {
                    rows: segments.iter().map(|s| s.rows).sum(),
                    bytes: segments.iter().map(|s| s.bytes).sum(),
                    segments,
                }
            })
            .collect();
        let manifest = Manifest {
            format_version: MANIFEST_FORMAT_VERSION,
            query_id: self.location.query_id,
            stage_id: self.location.stage_id,
            partition_id: self.location.partition_id,
            attempt: self.location.attempt,
            schema_fingerprint: schema_fingerprint(&self.schema),
            source_fingerprint,
            total_rows: partitions.iter().map(|p| p.rows).sum(),
            total_bytes: partitions.iter().map(|p| p.bytes).sum(),
            partitions,
        };
        let path = self.location.manifest_path();
        self.store
            .put(&path, PutPayload::from(manifest.to_json()?))
            .await
            .map_err(|e| SpoolError::store(&path, e))?;
        Ok(manifest)
    }

    /// Encodes `partition`'s buffer as its next segment, checks the budget
    /// and empties the buffer. `None` when the buffer is empty.
    fn encode_partition(&mut self, partition: usize) -> Result<Option<PendingSegment>, SpoolError> {
        let buffer = &mut self.partitions[partition];
        if buffer.batches.is_empty() {
            return Ok(None);
        }
        let rows: u64 = buffer.batches.iter().map(|b| b.num_rows() as u64).sum();
        let encoded = encode_segment(&self.schema, &buffer.batches, &self.ipc_options)?;
        let bytes = encoded.len() as u64;
        let attempted = self.bytes_encoded + bytes;
        if let Some(limit) = self.options.max_bytes {
            if attempted > limit {
                return Err(SpoolError::BudgetExceeded { limit, attempted });
            }
        }
        let crc32c = Some(segment_checksum(&encoded));
        let seq = buffer.segments.len() as u32;
        buffer.segments.push(None);
        buffer.batches.clear();
        buffer.sizer = BatchMemorySizer::default();
        let released_bytes = std::mem::take(&mut buffer.buffered_bytes);
        self.buffered_bytes -= released_bytes;
        self.bytes_encoded = attempted;
        self.pending_segments += 1;
        Ok(Some(PendingSegment {
            store: Arc::clone(&self.store),
            location: self.location.clone(),
            partition,
            path: self.location.segment_path(partition, seq),
            entry: SegmentManifest {
                seq,
                rows,
                bytes,
                crc32c,
            },
            released_bytes,
            payload: Bytes::from(encoded),
        }))
    }
}

/// Encodes `batches` as one self-contained Arrow IPC stream.
fn encode_segment(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    options: &IpcWriteOptions,
) -> Result<Vec<u8>, SpoolError> {
    let encode = |e: arrow::error::ArrowError| SpoolError::Encode(e.to_string());
    let mut writer =
        StreamWriter::try_new_with_options(Vec::new(), schema, options.clone()).map_err(encode)?;
    for batch in batches {
        writer.write(batch).map_err(encode)?;
    }
    writer.finish().map_err(encode)?;
    writer.into_inner().map_err(encode)
}
