//! Exchange spool for task-level retry (`retry_policy = "task"`, #248).
//!
//! A producer task attempt writes each of its output partitions to durable
//! storage as Arrow IPC segments (LZ4 body compression), then writes a
//! manifest. The manifest is the commit: readers trust only what it lists and
//! never list prefixes, so segments left behind by a dead attempt are
//! invisible. See `docs/superpowers/specs/2026-12-11-task-level-retry-design.md`
//! (D3, D4, D13).
//!
//! Layout under the spool root:
//!
//! ```text
//! {query_id}/{stage_id}/{partition_id}/{attempt}/
//!     part-{k}/seg-{n}.arrow     one self-contained Arrow IPC stream per segment
//!     _manifest.json             written last; its presence is the commit
//! ```
//!
//! The crate works on any `Arc<dyn ObjectStore>`; building the store (S3, a
//! shared local path) is the caller's job.
//!
//! - [`SpoolWriter`] buffers batches per output partition and encodes a
//!   segment when a buffer reaches the segment size. The caller uploads it
//!   ([`PendingSegment::upload`], a single `put`, concurrently with other
//!   partitions) and records it ([`SpoolWriter::commit_segment`]), or lets
//!   [`SpoolWriter::write_and_upload`] do both inline. The attempt commits
//!   with [`SpoolWriter::finish`].
//! - [`SpoolReader`] opens a committed attempt by its manifest and streams one
//!   output partition, one segment prefetched, checking every segment's
//!   rows, bytes and CRC-32C against the manifest.
//! - [`delete_prefix`] removes everything under a prefix (a query, a stage,
//!   an attempt).

mod cleanup;
mod error;
mod location;
mod manifest;
mod reader;
mod writer;

pub use cleanup::{delete_prefix, CleanupStats};
pub use error::SpoolError;
pub use location::{AttemptLocation, SpoolRoot, MANIFEST_FILE};
pub use manifest::{
    schema_fingerprint, segment_checksum, Manifest, PartitionManifest, SegmentManifest,
    MANIFEST_FORMAT_VERSION,
};
pub use reader::{SpoolBatchStream, SpoolReader};
pub use writer::{
    PendingSegment, SpoolWriter, SpoolWriterOptions, UploadedSegment, DEFAULT_SEGMENT_BYTES,
};

/// The `tracing` target of the spool's log events (D15).
pub const LOG_TARGET: &str = "arneb::exchange";
