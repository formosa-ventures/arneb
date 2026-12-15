//! The commit manifest of a task attempt (D4).

use arneb_common::identifiers::{QueryId, StageId};
use arrow::datatypes::Schema;
use serde::{Deserialize, Serialize};

use crate::error::SpoolError;
use crate::location::AttemptLocation;

/// Version of the manifest format this crate writes and reads.
pub const MANIFEST_FORMAT_VERSION: u32 = 1;

/// One segment of an output partition: `part-{k}/seg-{seq}.arrow`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentManifest {
    /// The segment's sequence number within its output partition.
    pub seq: u32,
    /// Rows in the segment.
    pub rows: u64,
    /// The segment object's size in bytes.
    pub bytes: u64,
    /// CRC-32C ([`segment_checksum`]) of the segment object's bytes. The
    /// writer always sets it; readers verify it when present. Optional so
    /// that the field can be left out without a format version bump.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crc32c: Option<u32>,
}

/// The checksum recorded in [`SegmentManifest::crc32c`]: CRC-32C
/// (Castagnoli) of a segment object's bytes.
pub fn segment_checksum(bytes: &[u8]) -> u32 {
    // CRC-32 checksums fit in the low 32 bits of the u64 crc-fast returns.
    crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, bytes) as u32
}

/// One output partition of an attempt: its segments, in read order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionManifest {
    /// Total rows of the partition (the sum of its segments' rows).
    pub rows: u64,
    /// Total bytes of the partition (the sum of its segments' bytes).
    pub bytes: u64,
    /// The segments, in the order they were written and must be read. Empty
    /// for an empty partition.
    pub segments: Vec<SegmentManifest>,
}

/// The commit marker of one task attempt, written last as `_manifest.json`.
///
/// Readers trust only what it lists: a segment that is not in the manifest
/// does not exist for them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// [`MANIFEST_FORMAT_VERSION`] at write time.
    pub format_version: u32,
    /// The query.
    pub query_id: QueryId,
    /// The producer stage.
    pub stage_id: StageId,
    /// The producer task's partition within its stage.
    pub partition_id: u32,
    /// The attempt that wrote this output.
    pub attempt: u32,
    /// [`schema_fingerprint`] of the output schema.
    pub schema_fingerprint: String,
    /// Digest of the data source's partition list, for scan tasks (D2; set
    /// from step 6 of the plan on). `None` for tasks that scan nothing.
    #[serde(default)]
    pub source_fingerprint: Option<String>,
    /// One entry per output partition `k`, indexed by `k`.
    pub partitions: Vec<PartitionManifest>,
    /// Total rows over every output partition.
    pub total_rows: u64,
    /// Total segment bytes over every output partition.
    pub total_bytes: u64,
}

impl Manifest {
    /// Parses a manifest read from `path` and checks it is consistent with
    /// itself and with the attempt `location` it was read for.
    pub fn parse(bytes: &[u8], path: &str, location: &AttemptLocation) -> Result<Self, SpoolError> {
        let corrupt = |message: String| SpoolError::CorruptManifest {
            path: path.to_string(),
            message,
        };
        let manifest: Manifest =
            serde_json::from_slice(bytes).map_err(|e| corrupt(e.to_string()))?;
        if manifest.format_version != MANIFEST_FORMAT_VERSION {
            return Err(corrupt(format!(
                "format version {} (this build reads {MANIFEST_FORMAT_VERSION})",
                manifest.format_version
            )));
        }
        if manifest.query_id != location.query_id
            || manifest.stage_id != location.stage_id
            || manifest.partition_id != location.partition_id
            || manifest.attempt != location.attempt
        {
            return Err(corrupt(format!(
                "written for {}/{}/{}/{}, read as {}/{}/{}/{}",
                manifest.query_id,
                manifest.stage_id,
                manifest.partition_id,
                manifest.attempt,
                location.query_id,
                location.stage_id,
                location.partition_id,
                location.attempt
            )));
        }
        let (mut total_rows, mut total_bytes) = (0u64, 0u64);
        for (k, partition) in manifest.partitions.iter().enumerate() {
            let rows: u64 = partition.segments.iter().map(|s| s.rows).sum();
            let bytes: u64 = partition.segments.iter().map(|s| s.bytes).sum();
            if rows != partition.rows || bytes != partition.bytes {
                return Err(corrupt(format!(
                    "partition {k} lists {} rows / {} bytes but its segments add up to {rows} / {bytes}",
                    partition.rows, partition.bytes
                )));
            }
            total_rows += rows;
            total_bytes += bytes;
        }
        if total_rows != manifest.total_rows || total_bytes != manifest.total_bytes {
            return Err(corrupt(format!(
                "totals {} rows / {} bytes but partitions add up to {total_rows} / {total_bytes}",
                manifest.total_rows, manifest.total_bytes
            )));
        }
        Ok(manifest)
    }

    /// Serializes the manifest as JSON.
    pub fn to_json(&self) -> Result<Vec<u8>, SpoolError> {
        serde_json::to_vec_pretty(self).map_err(|e| SpoolError::Encode(e.to_string()))
    }
}

/// A stable digest of a schema: field names, types (nested types included)
/// and nullability, FNV-1a 64 as 16 hex digits.
///
/// Producer and consumer compute it independently from the same plan, so it
/// must not depend on process state (hash map order, pointer values). Field
/// metadata is ignored at the top level; nested metadata is part of the
/// type's display form, which prints it in sorted key order. The display
/// form is not promised stable across Arrow versions, which is fine: the
/// version handshake keeps a cluster on one build.
pub fn schema_fingerprint(schema: &Schema) -> String {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
    };
    for field in schema.fields() {
        feed(field.name().as_bytes());
        feed(&[0, u8::from(field.is_nullable())]);
        feed(field.data_type().to_string().as_bytes());
        feed(&[0xff]);
    }
    format!("{hash:016x}")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field};
    use object_store::path::Path;

    use super::*;
    use crate::location::SpoolRoot;

    #[test]
    fn fingerprint_depends_on_names_types_and_nullability() {
        let base = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, true),
        ]);
        let fp = schema_fingerprint(&base);
        assert_eq!(fp.len(), 16);
        assert_eq!(fp, schema_fingerprint(&base.clone()));

        let renamed = Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, true),
        ]);
        let retyped = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]);
        let nullable = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8View, true),
        ]);
        for other in [renamed, retyped, nullable] {
            assert_ne!(fp, schema_fingerprint(&other));
        }

        // Top-level metadata doesn't change it.
        let with_metadata = Schema::new(vec![
            Field::new("a", DataType::Int64, false).with_metadata(HashMap::from([
                ("k1".to_string(), "v".to_string()),
                ("k2".to_string(), "v".to_string()),
            ])),
            Field::new("b", DataType::Utf8View, true),
        ]);
        assert_eq!(fp, schema_fingerprint(&with_metadata));

        // Nested types are part of it.
        let list = |item: DataType| {
            Schema::new(vec![Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", item, true))),
                true,
            )])
        };
        assert_ne!(
            schema_fingerprint(&list(DataType::Int32)),
            schema_fingerprint(&list(DataType::Int64))
        );
    }

    fn manifest_for(location: &AttemptLocation) -> Manifest {
        Manifest {
            format_version: MANIFEST_FORMAT_VERSION,
            query_id: location.query_id,
            stage_id: location.stage_id,
            partition_id: location.partition_id,
            attempt: location.attempt,
            schema_fingerprint: "0".repeat(16),
            source_fingerprint: None,
            partitions: vec![
                PartitionManifest {
                    rows: 5,
                    bytes: 30,
                    segments: vec![
                        SegmentManifest {
                            seq: 0,
                            rows: 2,
                            bytes: 10,
                            crc32c: Some(7),
                        },
                        SegmentManifest {
                            seq: 1,
                            rows: 3,
                            bytes: 20,
                            crc32c: None,
                        },
                    ],
                },
                PartitionManifest::default(),
            ],
            total_rows: 5,
            total_bytes: 30,
        }
    }

    #[test]
    fn round_trip_and_consistency_checks() {
        let root = SpoolRoot::new(Path::from("r"));
        let location = root.attempt(QueryId::new(), StageId(1), 2, 3);
        let manifest = manifest_for(&location);
        let json = manifest.to_json().unwrap();
        assert_eq!(Manifest::parse(&json, "m", &location).unwrap(), manifest);

        // Read for another attempt.
        let other = root.attempt(location.query_id, StageId(1), 2, 4);
        assert!(matches!(
            Manifest::parse(&json, "m", &other),
            Err(SpoolError::CorruptManifest { .. })
        ));

        // Partition rows disagree with its segments.
        let mut bad = manifest.clone();
        bad.partitions[0].rows = 6;
        bad.total_rows = 6;
        assert!(matches!(
            Manifest::parse(&bad.to_json().unwrap(), "m", &location),
            Err(SpoolError::CorruptManifest { .. })
        ));

        // Totals disagree with the partitions.
        let mut bad = manifest.clone();
        bad.total_bytes = 31;
        assert!(Manifest::parse(&bad.to_json().unwrap(), "m", &location).is_err());

        // Another format version.
        let mut bad = manifest.clone();
        bad.format_version = 2;
        assert!(Manifest::parse(&bad.to_json().unwrap(), "m", &location).is_err());

        // A truncated manifest.
        let err = Manifest::parse(&json[..json.len() / 2], "m", &location).unwrap_err();
        assert!(matches!(err, SpoolError::CorruptManifest { .. }));
        assert!(err.is_retryable());
    }

    #[test]
    fn segment_checksum_is_crc32c() {
        // The CRC-32C check value (RFC 3720, B.4).
        assert_eq!(segment_checksum(b"123456789"), 0xe306_9283);
        assert_eq!(segment_checksum(b""), 0);
    }

    #[test]
    fn segment_checksum_is_optional_in_json() {
        let root = SpoolRoot::new(Path::from("r"));
        let location = root.attempt(QueryId::new(), StageId(0), 0, 0);
        let json = manifest_for(&location).to_json().unwrap();
        let value: serde_json::Value = serde_json::from_slice(&json).unwrap();
        let segments = &value["partitions"][0]["segments"];
        assert_eq!(segments[0]["crc32c"], 7);
        // `None` is left out, and a missing field parses as `None`.
        assert!(segments[1].get("crc32c").is_none());
        let parsed = Manifest::parse(&json, "m", &location).unwrap();
        assert_eq!(parsed.partitions[0].segments[1].crc32c, None);
    }

    #[test]
    fn source_fingerprint_defaults_to_none() {
        let root = SpoolRoot::new(Path::from("r"));
        let location = root.attempt(QueryId::new(), StageId(0), 0, 0);
        let mut value: serde_json::Value =
            serde_json::from_slice(&manifest_for(&location).to_json().unwrap()).unwrap();
        value.as_object_mut().unwrap().remove("source_fingerprint");
        let parsed = Manifest::parse(&serde_json::to_vec(&value).unwrap(), "m", &location).unwrap();
        assert_eq!(parsed.source_fingerprint, None);
    }
}
