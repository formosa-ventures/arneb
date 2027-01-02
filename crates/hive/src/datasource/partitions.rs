use std::fmt;
use std::io::{self, BufReader, Read, Write};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::de::{Deserializer, SeqAccess, Visitor};

use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_execution::{ConstantColumns, ScanContext};
use arneb_planner::pushdown::rewrite_column_indices;
use arneb_planner::PlanExpr;

use super::{typed_partition_values, HivePartition};

const MAX_PARTITION_JSON_BYTES: usize = 64 * 1024 * 1024;

// Large partition lists are copied into every task. Keep small plans readable.
const COMPRESS_PARTITIONS_AT: usize = 64 * 1024;
const COMPRESSED_PARTITIONS: &str = "zstd:";

/// Encode registered partitions as JSON, optionally compressed for large scans.
pub fn encode_partitions(partitions: &[HivePartition]) -> String {
    let mut encoder = PartitionEncoder::new();

    for partition in partitions {
        encoder.push(partition).expect("Hive partition encoding");
    }

    encoder.finish().expect("Hive partition encoding")
}

/// Encode a page at a time, retaining one JSON chunk and the compressed output.
pub(crate) struct PartitionEncoder {
    chunk: Vec<u8>,
    compressed: Option<zstd::stream::write::Encoder<'static, Vec<u8>>>,
    written: usize,
}

impl PartitionEncoder {
    pub(crate) fn new() -> Self {
        Self {
            chunk: vec![b'['],
            compressed: None,
            written: 0,
        }
    }

    // Include the closing bracket that finish adds.
    fn json_bytes(&self) -> usize {
        self.written + self.chunk.len() + 1
    }

    pub(crate) fn push(&mut self, partition: &HivePartition) -> Result<(), ConnectorError> {
        if self.json_bytes() > b"[]".len() {
            self.chunk.push(b',');
        }

        serde_json::to_writer(&mut self.chunk, partition).map_err(invalid)?;

        if self.chunk.len() < COMPRESS_PARTITIONS_AT {
            return Ok(());
        }

        let encoder = match &mut self.compressed {
            Some(encoder) => encoder,
            slot @ None => {
                slot.insert(zstd::stream::write::Encoder::new(Vec::new(), 1).map_err(invalid)?)
            }
        };

        encoder.write_all(&self.chunk).map_err(invalid)?;
        self.written += self.chunk.len();
        self.chunk.clear();

        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<String, ConnectorError> {
        let size = self.json_bytes();
        self.chunk.push(b']');

        let Some(mut encoder) = self.compressed else {
            return String::from_utf8(self.chunk).map_err(invalid);
        };

        encoder.write_all(&self.chunk).map_err(invalid)?;
        let bytes = encoder.finish().map_err(invalid)?;

        if bytes.len().div_ceil(3) * 4 + COMPRESSED_PARTITIONS.len() >= size {
            let json = zstd::bulk::decompress(&bytes, size).map_err(invalid)?;

            return String::from_utf8(json).map_err(invalid);
        }

        let mut encoded = String::from(COMPRESSED_PARTITIONS);
        STANDARD.encode_string(bytes, &mut encoded);

        Ok(encoded)
    }
}

fn partition_reader(payload: &str) -> io::Result<impl Read + '_> {
    let decoded = base64::read::DecoderReader::new(payload.as_bytes(), &STANDARD);

    zstd::stream::read::Decoder::new(decoded)
}

fn invalid(error: impl fmt::Display) -> ConnectorError {
    ConnectorError::ReadError(format!("invalid Hive partitions property: {error}"))
}

// Older frames carry their length. For streamed frames stop counting at
// the first excess byte, without allocating a second JSON buffer.
pub(super) fn validate_size(table: &TableReference, encoded: &str) -> Result<(), ConnectorError> {
    let json_bytes = if let Some(payload) = encoded.strip_prefix(COMPRESSED_PARTITIONS) {
        let mut header = [0; 18];
        let n = STANDARD
            .decode_slice(&payload.as_bytes()[..payload.len().min(24)], &mut header)
            .map_err(invalid)?;

        match zstd::zstd_safe::get_frame_content_size(&header[..n])
            .map_err(|_: zstd::zstd_safe::ContentSizeError| invalid("invalid zstd header"))?
        {
            Some(size) => size,
            None => io::copy(
                &mut partition_reader(payload)
                    .map_err(invalid)?
                    .take(MAX_PARTITION_JSON_BYTES as u64 + 1),
                &mut io::sink(),
            )
            .map_err(invalid)?,
        }
    } else {
        encoded.len() as u64
    };

    if json_bytes > MAX_PARTITION_JSON_BYTES as u64 {
        return Err(ConnectorError::ReadError(format!(
            "Hive table '{table}' exceeds the 64 MiB partition metadata limit after pruning. Use a more selective partition filter"
        )));
    }

    Ok(())
}

pub(super) fn decode(encoded: &str) -> Result<Vec<HivePartition>, ConnectorError> {
    // Workers also receive plans directly. Bound the input and the actual
    // decompressed output independently of the coordinator's frame check.
    if encoded.len() > MAX_PARTITION_JSON_BYTES {
        return Err(invalid("exceeds 64 MiB"));
    }

    if let Some(payload) = encoded.strip_prefix(COMPRESSED_PARTITIONS) {
        let bytes = STANDARD.decode(payload).map_err(invalid)?;
        let json = zstd::bulk::decompress(&bytes, MAX_PARTITION_JSON_BYTES).map_err(invalid)?;

        return serde_json::from_slice(&json).map_err(invalid);
    }

    serde_json::from_str(encoded).map_err(invalid)
}

pub(super) struct PrunedPartitions {
    pub(super) total: usize,
    pub(super) kept: usize,
    // None retains the original property. An explicit [] prevents discovery.
    pub(super) replacement: Option<String>,
}

// The coordinator may prune a list larger than the per-scan limit.
struct PartitionPruner<'a> {
    columns: &'a [ColumnInfo],
    ctx: ScanContext,
}

impl PartitionPruner<'_> {
    fn read<'de, R: serde_json::de::Read<'de>>(
        self,
        mut input: serde_json::Deserializer<R>,
    ) -> Option<PrunedPartitions> {
        let result = input.deserialize_seq(self).ok()?;
        input.end().ok()?;

        Some(result)
    }
}

impl<'de> Visitor<'de> for PartitionPruner<'_> {
    type Value = PrunedPartitions;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a list of Hive partitions")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        use serde::de::Error;

        let mut total = 0;
        let mut kept = 0;
        let mut out = PartitionEncoder::new();

        while let Some(partition) = seq.next_element::<HivePartition>()? {
            total += 1;

            partition
                .validate_key_count(self.columns.len())
                .map_err(A::Error::custom)?;
            let values =
                typed_partition_values(&partition.values, self.columns, &partition.location)
                    .map_err(A::Error::custom)?;
            let constants = ConstantColumns::new(0, &values)
                .ok_or_else(|| A::Error::custom("unsupported partition value"))?;

            if constants.rule_out(&self.ctx) {
                continue;
            }

            out.push(&partition).map_err(A::Error::custom)?;

            // No later partition can make the selected list fit. Fall back to
            // the original property so the planner reports the size error.
            if out.json_bytes() > MAX_PARTITION_JSON_BYTES {
                return Err(A::Error::custom("too many partitions"));
            }

            kept += 1;
        }

        let replacement = if kept == total {
            None
        } else {
            Some(out.finish().map_err(A::Error::custom)?)
        };

        Ok(PrunedPartitions {
            total,
            kept,
            replacement,
        })
    }
}

pub(super) fn prune(
    encoded: &str,
    columns: &[ColumnInfo],
    first: usize,
    filters: &[PlanExpr],
) -> Option<PrunedPartitions> {
    // Rotate the indices once. Data columns must stay outside the constant
    // range even when a predicate mixes data and partition keys.
    let count = columns.len();
    let mapping = (first..first + count).chain(0..first).zip(0..).collect();
    let filters: Vec<_> = filters
        .iter()
        .map(|expr: &PlanExpr| rewrite_column_indices(expr, &mapping))
        .collect();

    let pruner = PartitionPruner {
        columns,
        ctx: ScanContext::default().with_skip_filters(filters),
    };

    if let Some(payload) = encoded.strip_prefix(COMPRESSED_PARTITIONS) {
        let decoder = partition_reader(payload).ok()?;

        pruner.read(serde_json::Deserializer::from_reader(BufReader::new(
            decoder,
        )))
    } else {
        pruner.read(serde_json::Deserializer::from_str(encoded))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pruning_distinguishes_unchanged_and_empty_lists() {
        use crate::scan_tests::eq;
        use arneb_common::types::{DataType, ScalarValue};

        let columns = [ColumnInfo {
            name: "p".into(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        let encoded = r#"[{"values":["1"],"location":"s3://lake/p=1"}]"#;
        let filter = |value: i32| eq(500, "p", ScalarValue::Int32(value));

        let unchanged = prune(encoded, &columns, 500, &[filter(1)]).unwrap();
        let empty = prune(encoded, &columns, 500, &[filter(2)]).unwrap();

        assert_eq!((unchanged.total, unchanged.kept), (1, 1));
        assert_eq!(unchanged.replacement, None);
        assert_eq!((empty.total, empty.kept), (1, 0));
        assert_eq!(empty.replacement.as_deref(), Some("[]"));
    }

    #[test]
    fn streaming_encoder_preserves_the_separator_after_a_flush() {
        let mut first = HivePartition {
            values: vec!["1".into()],
            location: "s3://lake/".into(),
            format: None,
        };
        let second = HivePartition {
            values: vec!["2".into()],
            location: "s3://lake/p=2".into(),
            format: None,
        };
        let overhead = encode_partitions(std::slice::from_ref(&first)).len();
        first
            .location
            .push_str(&"x".repeat(COMPRESS_PARTITIONS_AT - overhead));

        for _ in 0..2 {
            let mut encoder = PartitionEncoder::new();
            encoder.push(&first).unwrap();
            encoder.push(&second).unwrap();

            let encoded = encoder.finish().unwrap();
            validate_size(&TableReference::table("t"), &encoded).unwrap();

            assert_eq!(decode(&encoded).unwrap(), [first.clone(), second.clone()]);
            first.location.push('x');
        }
    }

    #[test]
    fn large_partition_lists_round_trip_in_task_properties() {
        let partitions: Vec<_> = (0..100_000)
            .map(|index: usize| HivePartition {
                values: vec![index.to_string()],
                location: format!("s3://warehouse/db/table/part={index}/"),
                format: None,
            })
            .collect();

        let json = serde_json::to_string(&partitions).unwrap();
        let encoded = encode_partitions(&partitions);

        assert!(encoded.starts_with(COMPRESSED_PARTITIONS));
        assert!(encoded.len() < json.len());
        assert_eq!(decode(&encoded).unwrap(), partitions);
        assert_eq!(decode(&json).unwrap(), partitions);

        assert!(decode("zstd:bad!").is_err());
        assert!(decode(&encoded[..encoded.len() / 2]).is_err());
        assert_eq!(encode_partitions(&[]), "[]");
    }

    #[test]
    fn plain_and_compressed_metadata_obey_the_same_budget() {
        let table = TableReference::table("t");
        // Whitespace keeps the JSON valid on both sides of the limit.
        let mut json = " ".repeat(MAX_PARTITION_JSON_BYTES - 2);
        json.push_str("[]");

        validate_size(&table, &json).unwrap();
        assert!(decode(&json).unwrap().is_empty());

        json.push(' ');
        assert!(validate_size(&table, &json).is_err());
        assert!(decode(&json).is_err());

        let bytes = zstd::bulk::compress(json.as_bytes(), 1).unwrap();
        let encoded = format!("{COMPRESSED_PARTITIONS}{}", STANDARD.encode(bytes));

        assert!(encoded.starts_with(COMPRESSED_PARTITIONS));
        assert!(validate_size(&table, &encoded).is_err());
        assert!(decode(&encoded).is_err());
    }

    #[test]
    fn older_partition_properties_inherit_the_table_format() {
        let json = r#"[{"values":["1"],"location":"s3://lake/p=1"}]"#;
        let partitions = decode(json).unwrap();

        assert_eq!(partitions[0].format, None);
        assert_eq!(encode_partitions(&partitions), json);
    }
}
