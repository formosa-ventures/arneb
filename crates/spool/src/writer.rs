//! Writes one task attempt's output partitions to the spool (D4).

use std::sync::Arc;

use arneb_common::memory_pool::BatchMemorySizer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use arrow::record_batch::RecordBatch;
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

/// Settings of a [`SpoolWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolWriterOptions {
    /// A partition's buffer is written as a segment once its batches reach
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
    manifest: PartitionManifest,
}

/// Writes a task attempt's output: one buffer per output partition, flushed
/// as an LZ4-compressed Arrow IPC segment with a single `put` when it
/// reaches [`SpoolWriterOptions::segment_bytes`], and a manifest written by
/// [`SpoolWriter::finish`] as the commit.
///
/// Dropping the writer without `finish` leaves no manifest, so whatever
/// segments it wrote are never read. Every `put` is atomic on S3 and on
/// `LocalFileSystem`; the writer never uses multipart uploads.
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
    bytes_written: u64,
}

impl std::fmt::Debug for SpoolWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpoolWriter")
            .field("location", &self.location)
            .field("partitions", &self.partitions.len())
            .field("buffered_bytes", &self.buffered_bytes())
            .field("bytes_written", &self.bytes_written)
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
            bytes_written: 0,
        })
    }

    /// The attempt this writer writes.
    pub fn location(&self) -> &AttemptLocation {
        &self.location
    }

    /// Bytes of batches buffered in memory and not yet written, over every
    /// partition. O(1): the writer keeps a running total.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Segment bytes written to the store so far.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Appends `batch` to output partition `partition`, and writes the
    /// partition's buffer as a segment if it reached the segment size.
    /// Batches with no rows are skipped.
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
    pub async fn write(&mut self, partition: usize, batch: RecordBatch) -> Result<(), SpoolError> {
        let partitions = self.partitions.len();
        let buffer = self
            .partitions
            .get_mut(partition)
            .ok_or(SpoolError::PartitionOutOfRange {
                partition,
                partitions,
            })?;
        if batch.num_rows() == 0 {
            return Ok(());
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
            self.flush_partition(partition).await?;
        }
        Ok(())
    }

    /// Writes the largest buffer as a (smaller) segment, to free memory
    /// under pressure (D12). Returns the bytes it freed (0 when nothing is
    /// buffered).
    pub async fn flush_largest(&mut self) -> Result<usize, SpoolError> {
        let Some((partition, bytes)) = self
            .partitions
            .iter()
            .enumerate()
            .map(|(k, p)| (k, p.buffered_bytes))
            .max_by_key(|(_, bytes)| *bytes)
            .filter(|(_, bytes)| *bytes > 0)
        else {
            return Ok(0);
        };
        self.flush_partition(partition).await?;
        Ok(bytes)
    }

    /// Writes every remaining buffer, then the manifest: the commit. Returns
    /// the manifest. `source_fingerprint` is the scan's partition-list
    /// digest (D2), `None` for tasks that scan nothing.
    pub async fn finish(
        mut self,
        source_fingerprint: Option<String>,
    ) -> Result<Manifest, SpoolError> {
        for partition in 0..self.partitions.len() {
            self.flush_partition(partition).await?;
        }
        let partitions: Vec<PartitionManifest> =
            self.partitions.into_iter().map(|p| p.manifest).collect();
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

    async fn flush_partition(&mut self, partition: usize) -> Result<(), SpoolError> {
        let buffer = &mut self.partitions[partition];
        if buffer.batches.is_empty() {
            return Ok(());
        }
        let rows: u64 = buffer.batches.iter().map(|b| b.num_rows() as u64).sum();
        let encoded = encode_segment(&self.schema, &buffer.batches, &self.ipc_options)?;
        let bytes = encoded.len() as u64;
        let crc32c = Some(segment_checksum(&encoded));
        let attempted = self.bytes_written + bytes;
        if let Some(limit) = self.options.max_bytes {
            if attempted > limit {
                return Err(SpoolError::BudgetExceeded { limit, attempted });
            }
        }
        let seq = buffer.manifest.segments.len() as u32;
        let path = self.location.segment_path(partition, seq);
        self.store
            .put(&path, PutPayload::from(encoded))
            .await
            .map_err(|e| SpoolError::store(&path, e))?;
        let buffer = &mut self.partitions[partition];
        buffer.batches.clear();
        buffer.sizer = BatchMemorySizer::default();
        self.buffered_bytes -= buffer.buffered_bytes;
        buffer.buffered_bytes = 0;
        buffer.manifest.rows += rows;
        buffer.manifest.bytes += bytes;
        buffer.manifest.segments.push(SegmentManifest {
            seq,
            rows,
            bytes,
            crc32c,
        });
        self.bytes_written = attempted;
        Ok(())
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
