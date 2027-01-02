//! Iceberg manifest list and manifest (Avro) decoding.
//!
//! Values are read with Avro's *writer* schema into generic
//! [`apache_avro::types::Value`]s and fields are extracted by name, which
//! keeps the reader tolerant of v1 vs v2 layout differences and of
//! optional fields that some writers omit.

use std::collections::BTreeMap;

use apache_avro::types::Value;
use apache_avro::Reader;
use serde::{Deserialize, Serialize};

use arneb_common::error::ConnectorError;

use crate::manifest_writer::{summaries, FieldSummary};

/// Whether a manifest tracks data files or delete files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestContent {
    /// Data files (`content = 0`, and every v1 manifest).
    Data,
    /// Position / equality delete files (`content = 1`).
    Deletes,
}

/// One entry of a manifest list.
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestFile {
    /// Location of the manifest file.
    pub manifest_path: String,
    /// Data or deletes.
    pub content: ManifestContent,
    /// Partition spec its files were written with.
    pub partition_spec_id: i32,
    /// Sequence number of the snapshot that added the manifest; 0 for one
    /// written by format v1.
    pub sequence_number: i64,
    /// Number of `ADDED` entries, when recorded.
    pub added_files_count: Option<i64>,
    /// Number of `EXISTING` entries, when recorded.
    pub existing_files_count: Option<i64>,
    /// A summary per field of the partition spec; empty when there is none
    /// that can be read.
    pub partitions: Vec<FieldSummary>,
}

impl ManifestFile {
    /// `true` when the manifest provably has no live (added/existing)
    /// entries, based on the counts in the manifest list.
    pub fn provably_empty(&self) -> bool {
        matches!(
            (self.added_files_count, self.existing_files_count),
            (Some(0), Some(0))
        )
    }

    /// Number of live (added/existing) entries, when recorded.
    pub fn live_files(&self) -> Option<usize> {
        let added = usize::try_from(self.added_files_count?).ok()?;
        added.checked_add(usize::try_from(self.existing_files_count?).ok()?)
    }
}

/// `data_file.content` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataFileContent {
    /// Regular data file.
    Data,
    /// Position delete file.
    PositionDeletes,
    /// Equality delete file.
    EqualityDeletes,
}

/// A format of data and delete files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileFormat {
    /// Apache Parquet.
    Parquet,
    /// Apache ORC.
    Orc,
    /// Apache Avro.
    Avro,
}

/// Manifest entry status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryStatus {
    /// Unchanged file carried over from an earlier snapshot.
    Existing,
    /// File added by the snapshot that wrote the manifest.
    Added,
    /// File removed by the snapshot that wrote the manifest (tombstone).
    Deleted,
}

/// One partition value, in a form that compares equal whatever type the
/// manifest wrote it with (`int` before a promotion, `long` after it).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PartitionValue {
    /// NULL, or a dropped partition field.
    Null,
    /// Booleans, integers, dates, times and timestamps.
    Integer(i64),
    /// The bits of a floating point value, as `f64`.
    Float(u64),
    /// Strings.
    String(String),
    /// Binary, fixed and UUID values, and decimals without sign extension.
    Bytes(Vec<u8>),
    /// Anything else, as printed.
    Other(String),
}

impl PartitionValue {
    fn from_avro(v: &Value) -> Self {
        match unwrap_union(v) {
            Value::Null => Self::Null,
            Value::Boolean(b) => Self::Integer((*b).into()),
            Value::Int(i) | Value::Date(i) | Value::TimeMillis(i) => Self::Integer((*i).into()),
            Value::Long(i)
            | Value::TimeMicros(i)
            | Value::TimestampMillis(i)
            | Value::TimestampMicros(i)
            | Value::TimestampNanos(i)
            | Value::LocalTimestampMillis(i)
            | Value::LocalTimestampMicros(i)
            | Value::LocalTimestampNanos(i) => Self::Integer(*i),
            Value::Float(f) => Self::Float(f64::from(*f).to_bits()),
            Value::Double(f) => Self::Float(f.to_bits()),
            Value::String(s) | Value::Enum(_, s) => Self::String(s.clone()),
            Value::Bytes(b) | Value::Fixed(_, b) => Self::Bytes(b.clone()),
            Value::Uuid(u) => Self::Bytes(u.as_bytes().to_vec()),
            v @ Value::Decimal(d) => match Vec::<u8>::try_from(d) {
                Ok(bytes) => Self::Bytes(minimal_twos_complement(&bytes).to_vec()),
                Err(_) => Self::Other(format!("{v:?}")),
            },
            other => Self::Other(format!("{other:?}")),
        }
    }
}

/// What a manifest says about the values of one column of a file.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct ColumnStats {
    /// The column.
    pub field_id: i32,
    /// No value is less, in the single-value encoding of the column's type
    /// when the file was written. A string may be cut short.
    pub lower: Option<Box<[u8]>>,
    /// No value is greater. A string may be cut short and rounded up.
    pub upper: Option<Box<[u8]>>,
    /// Values, NULL and NaN included.
    pub values: Option<i64>,
    /// NULLs.
    pub nulls: Option<i64>,
    /// NaNs, which the bounds leave out.
    pub nans: Option<i64>,
}

/// `bytes` (big-endian two's complement) without the leading bytes that only
/// repeat the sign.
pub(crate) fn minimal_twos_complement(mut bytes: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = bytes {
        let repeats = match rest.first() {
            Some(next) => (*first == 0 && *next < 0x80) || (*first == 0xFF && *next >= 0x80),
            None => false,
        };
        if !repeats {
            break;
        }
        bytes = rest;
    }
    bytes
}

/// Field ID of `file_path` in a position delete file.
pub const DELETE_FILE_PATH_ID: i32 = 2_147_483_546;
/// Field ID of `pos` in a position delete file.
pub const DELETE_FILE_POS_ID: i32 = 2_147_483_545;

/// A data (or delete) file described by a manifest entry.
#[derive(Debug, Clone, PartialEq)]
pub struct DataFile {
    /// Data or delete content.
    pub content: DataFileContent,
    /// Full URI of the file.
    pub file_path: String,
    /// File format (`PARQUET`, `ORC`, `AVRO`; `PUFFIN` for a deletion
    /// vector), upper-cased.
    pub file_format: String,
    /// Size in bytes, which the format requires a writer to give.
    pub file_size_in_bytes: Option<u64>,
    /// Partition values, in the order of the partition spec's fields.
    pub partition: Vec<PartitionValue>,
    /// Statistics of a data file's columns, sorted by field ID.
    pub column_stats: Vec<ColumnStats>,
    /// Field IDs an equality delete file compares.
    pub equality_ids: Vec<i32>,
    /// First and last data file path a position delete file names, as far
    /// as the manifest tells. The bounds may be cut short (the last one is
    /// then rounded up), so they only rule files out.
    pub delete_path_bounds: (Option<Vec<u8>>, Option<Vec<u8>>),
    /// The one data file a position delete file is about, if the manifest
    /// says so. It always does for a deletion vector.
    pub referenced_data_file: Option<String>,
    /// Rows in the file, or in the deletion vector.
    pub record_count: Option<i64>,
    /// Where the deletion vector starts in its Puffin file.
    pub content_offset: Option<i64>,
    /// Length of the deletion vector.
    pub content_size_in_bytes: Option<i64>,
}

impl DataFile {
    /// The file's format, if it is one that rows are written in.
    pub fn format(&self) -> Option<FileFormat> {
        match self.file_format.as_str() {
            "PARQUET" => Some(FileFormat::Parquet),
            "ORC" => Some(FileFormat::Orc),
            "AVRO" => Some(FileFormat::Avro),
            _ => None,
        }
    }
}

/// One manifest entry.
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestEntry {
    /// Entry status.
    pub status: EntryStatus,
    /// Data sequence number, if the entry has its own; see
    /// [`Self::sequence_number_in`].
    pub sequence_number: Option<i64>,
    /// The file.
    pub data_file: DataFile,
}

impl ManifestEntry {
    /// The file's data sequence number. An added file's entry leaves it out
    /// (it is not known while the manifest is written) and takes the one of
    /// its manifest, as does every entry of a manifest from format v1.
    /// `None` for an invalid entry.
    pub fn sequence_number_in(&self, manifest: &ManifestFile) -> Option<i64> {
        let inherits = self.status == EntryStatus::Added || manifest.sequence_number == 0;
        self.sequence_number
            .or(inherits.then_some(manifest.sequence_number))
    }
}

// ---------------------------------------------------------------------------
// Decoding
// ---------------------------------------------------------------------------

pub(crate) fn bad(what: &str, msg: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::ReadError(format!("invalid Iceberg {what}: {msg}"))
}

/// Strip an Avro `union` wrapper (optional fields are `["null", T]`).
pub(crate) fn unwrap_union(v: &Value) -> &Value {
    match v {
        Value::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

pub(crate) fn field<'a>(record: &'a [(String, Value)], name: &str) -> Option<&'a Value> {
    record
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| unwrap_union(v))
        .filter(|v| !matches!(v, Value::Null))
}

pub(crate) fn as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Int(i) => Some(*i as i64),
        Value::Long(l) => Some(*l),
        _ => None,
    }
}

pub(crate) fn as_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Bytes(b) => String::from_utf8(b.clone()).ok(),
        Value::Enum(_, s) => Some(s.clone()),
        _ => None,
    }
}

/// The value of `id` in a map with integer keys, which Avro writes as an
/// array of key/value records.
fn map_bytes(record: &[(String, Value)], name: &str, id: i32) -> Option<Vec<u8>> {
    map_entries(record, name).find_map(|(key, value)| match value {
        Value::Bytes(b) if key == id => Some(b.clone()),
        _ => None,
    })
}

/// The entries of a map with integer keys.
fn map_entries<'a>(
    record: &'a [(String, Value)],
    name: &str,
) -> impl Iterator<Item = (i32, &'a Value)> {
    let entries = match field(record, name) {
        Some(Value::Array(entries)) => entries.as_slice(),
        _ => &[],
    };
    entries.iter().filter_map(|e| match unwrap_union(e) {
        Value::Record(kv) => Some((
            field(kv, "key").and_then(as_i64)? as i32,
            field(kv, "value")?,
        )),
        _ => None,
    })
}

/// The column statistics of a `data_file` record.
fn column_stats(df: &[(String, Value)]) -> Vec<ColumnStats> {
    let mut columns: BTreeMap<i32, ColumnStats> = BTreeMap::new();
    for (name, upper) in [("lower_bounds", false), ("upper_bounds", true)] {
        for (id, value) in map_entries(df, name) {
            if let Value::Bytes(bytes) = value {
                let column = columns.entry(id).or_default();
                let bound = if upper {
                    &mut column.upper
                } else {
                    &mut column.lower
                };
                *bound = Some(bytes.as_slice().into());
            }
        }
    }
    for (id, value) in map_entries(df, "value_counts") {
        columns.entry(id).or_default().values = as_i64(value);
    }
    for (id, value) in map_entries(df, "null_value_counts") {
        columns.entry(id).or_default().nulls = as_i64(value);
    }
    for (id, value) in map_entries(df, "nan_value_counts") {
        columns.entry(id).or_default().nans = as_i64(value);
    }
    columns
        .into_iter()
        .map(|(field_id, stats)| ColumnStats { field_id, ..stats })
        .collect()
}

pub(crate) fn read_records(
    bytes: &[u8],
    what: &str,
) -> Result<Vec<Vec<(String, Value)>>, ConnectorError> {
    let reader = Reader::new(bytes).map_err(|e| bad(what, e))?;
    let mut out = Vec::new();
    for value in reader {
        match value.map_err(|e| bad(what, e))? {
            Value::Record(fields) => out.push(fields),
            other => return Err(bad(what, format!("expected record, got {other:?}"))),
        }
    }
    Ok(out)
}

/// Decode a manifest list (Avro object container file).
pub fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>, ConnectorError> {
    const WHAT: &str = "manifest list";
    read_records(bytes, WHAT)?
        .into_iter()
        .map(|r| {
            let manifest_path = field(&r, "manifest_path")
                .and_then(as_string)
                .ok_or_else(|| bad(WHAT, "entry missing manifest_path"))?;
            // v1 manifest lists have no `content` column: always data.
            let content = match field(&r, "content").and_then(as_i64) {
                None | Some(0) => ManifestContent::Data,
                Some(1) => ManifestContent::Deletes,
                Some(other) => return Err(bad(WHAT, format!("unknown manifest content {other}"))),
            };
            // v2 names first, then the v1 spellings.
            let added_files_count = field(&r, "added_files_count")
                .or_else(|| field(&r, "added_data_files_count"))
                .and_then(as_i64);
            let existing_files_count = field(&r, "existing_files_count")
                .or_else(|| field(&r, "existing_data_files_count"))
                .and_then(as_i64);
            let partition_spec_id =
                field(&r, "partition_spec_id").and_then(as_i64).unwrap_or(0) as i32;
            let sequence_number = field(&r, "sequence_number").and_then(as_i64).unwrap_or(0);
            Ok(ManifestFile {
                manifest_path,
                content,
                partition_spec_id,
                sequence_number,
                added_files_count,
                existing_files_count,
                partitions: field(&r, "partitions")
                    .and_then(|v| summaries(v).ok())
                    .unwrap_or_default(),
            })
        })
        .collect()
}

/// Decode a manifest file (Avro object container file).
pub fn read_manifest(bytes: &[u8]) -> Result<Vec<ManifestEntry>, ConnectorError> {
    const WHAT: &str = "manifest";
    read_records(bytes, WHAT)?
        .into_iter()
        .map(|r| {
            let status = match field(&r, "status").and_then(as_i64) {
                Some(0) => EntryStatus::Existing,
                Some(1) => EntryStatus::Added,
                Some(2) => EntryStatus::Deleted,
                other => return Err(bad(WHAT, format!("bad entry status {other:?}"))),
            };
            let Some(Value::Record(df)) = field(&r, "data_file") else {
                return Err(bad(WHAT, "entry missing data_file"));
            };
            let content = match field(df, "content").and_then(as_i64) {
                None | Some(0) => DataFileContent::Data,
                Some(1) => DataFileContent::PositionDeletes,
                Some(2) => DataFileContent::EqualityDeletes,
                Some(other) => return Err(bad(WHAT, format!("unknown file content {other}"))),
            };
            let file_path = field(df, "file_path")
                .and_then(as_string)
                .ok_or_else(|| bad(WHAT, "data_file missing file_path"))?;
            let file_format = field(df, "file_format")
                .and_then(as_string)
                .unwrap_or_else(|| "PARQUET".to_string())
                .to_ascii_uppercase();
            let partition = match field(df, "partition") {
                Some(Value::Record(values)) => values
                    .iter()
                    .map(|(_, v)| PartitionValue::from_avro(v))
                    .collect(),
                _ => Vec::new(),
            };
            let equality_ids = match field(df, "equality_ids") {
                Some(Value::Array(ids)) => ids
                    .iter()
                    .filter_map(|id| as_i64(unwrap_union(id)))
                    .map(|id| id as i32)
                    .collect(),
                _ => Vec::new(),
            };
            let delete_path_bounds = if content == DataFileContent::PositionDeletes {
                (
                    map_bytes(df, "lower_bounds", DELETE_FILE_PATH_ID),
                    map_bytes(df, "upper_bounds", DELETE_FILE_PATH_ID),
                )
            } else {
                (None, None)
            };
            Ok(ManifestEntry {
                status,
                sequence_number: field(&r, "sequence_number").and_then(as_i64),
                data_file: DataFile {
                    content,
                    file_path,
                    file_format,
                    file_size_in_bytes: field(df, "file_size_in_bytes")
                        .and_then(as_i64)
                        .and_then(|size| u64::try_from(size).ok()),
                    partition,
                    column_stats: if content == DataFileContent::Data {
                        column_stats(df)
                    } else {
                        Vec::new()
                    },
                    equality_ids,
                    delete_path_bounds,
                    referenced_data_file: field(df, "referenced_data_file").and_then(as_string),
                    record_count: field(df, "record_count").and_then(as_i64),
                    content_offset: field(df, "content_offset").and_then(as_i64),
                    content_size_in_bytes: field(df, "content_size_in_bytes").and_then(as_i64),
                },
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Test fixtures (shared with other modules' tests)
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(crate) mod fixtures {
    use apache_avro::types::Value;
    use apache_avro::{Codec, DeflateSettings, Schema, Writer};

    /// v2 manifest list schema (trimmed to the fields Iceberg marks
    /// required plus the counts).
    pub const MANIFEST_LIST_SCHEMA: &str = r#"{
      "type": "record", "name": "manifest_file", "fields": [
        {"name": "manifest_path", "type": "string", "field-id": 500},
        {"name": "manifest_length", "type": "long", "field-id": 501},
        {"name": "partition_spec_id", "type": "int", "field-id": 502},
        {"name": "content", "type": "int", "field-id": 517},
        {"name": "sequence_number", "type": "long", "field-id": 515},
        {"name": "min_sequence_number", "type": "long", "field-id": 516},
        {"name": "added_snapshot_id", "type": "long", "field-id": 503},
        {"name": "added_files_count", "type": "int", "field-id": 504},
        {"name": "existing_files_count", "type": "int", "field-id": 505},
        {"name": "deleted_files_count", "type": "int", "field-id": 506}
      ]}"#;

    /// v2 manifest entry schema (trimmed to the fields the reader uses).
    pub const MANIFEST_SCHEMA: &str = r#"{
      "type": "record", "name": "manifest_entry", "fields": [
        {"name": "status", "type": "int", "field-id": 0},
        {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
        {"name": "data_file", "field-id": 2, "type": {
          "type": "record", "name": "r2", "fields": [
            {"name": "content", "type": "int", "field-id": 134},
            {"name": "file_path", "type": "string", "field-id": 100},
            {"name": "file_format", "type": "string", "field-id": 101},
            {"name": "record_count", "type": "long", "field-id": 103}
          ]}}
      ]}"#;

    /// A manifest-list row.
    pub fn manifest_list_row(path: &str, content: i32, added: i32, existing: i32) -> Value {
        Value::Record(vec![
            ("manifest_path".into(), Value::String(path.into())),
            ("manifest_length".into(), Value::Long(100)),
            ("partition_spec_id".into(), Value::Int(0)),
            ("content".into(), Value::Int(content)),
            ("sequence_number".into(), Value::Long(1)),
            ("min_sequence_number".into(), Value::Long(1)),
            ("added_snapshot_id".into(), Value::Long(1)),
            ("added_files_count".into(), Value::Int(added)),
            ("existing_files_count".into(), Value::Int(existing)),
            ("deleted_files_count".into(), Value::Int(0)),
        ])
    }

    /// Description of one manifest entry for [`manifest_bytes`].
    pub struct Entry<'a> {
        /// 0 existing, 1 added, 2 deleted.
        pub status: i32,
        /// 0 data, 1 position deletes, 2 equality deletes.
        pub content: i32,
        /// File URI.
        pub path: &'a str,
    }

    /// A manifest-entry row.
    pub fn manifest_row(e: &Entry<'_>) -> Value {
        Value::Record(vec![
            ("status".into(), Value::Int(e.status)),
            (
                "snapshot_id".into(),
                Value::Union(1, Box::new(Value::Long(1))),
            ),
            (
                "data_file".into(),
                Value::Record(vec![
                    ("content".into(), Value::Int(e.content)),
                    ("file_path".into(), Value::String(e.path.into())),
                    ("file_format".into(), Value::String("PARQUET".into())),
                    ("record_count".into(), Value::Long(1)),
                ]),
            ),
        ])
    }

    /// Serialize rows into an Avro object container file (deflate, as
    /// Iceberg writers do by default).
    pub fn avro_file(schema: &str, rows: Vec<Value>) -> Vec<u8> {
        let schema = Schema::parse_str(schema).unwrap();
        let mut w = Writer::builder()
            .schema(&schema)
            .writer(Vec::new())
            .codec(Codec::Deflate(DeflateSettings::default()))
            .build()
            .unwrap();
        for r in rows {
            w.append_value(r).unwrap();
        }
        w.into_inner().unwrap()
    }

    /// Convenience: a manifest file from entries.
    pub fn manifest_bytes(entries: &[Entry<'_>]) -> Vec<u8> {
        avro_file(MANIFEST_SCHEMA, entries.iter().map(manifest_row).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;

    #[test]
    fn decode_manifest_list() {
        let bytes = avro_file(
            MANIFEST_LIST_SCHEMA,
            vec![
                manifest_list_row("s3://b/t/metadata/m1.avro", 0, 2, 1),
                manifest_list_row("s3://b/t/metadata/m2.avro", 1, 1, 0),
            ],
        );
        let list = read_manifest_list(&bytes).unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].manifest_path, "s3://b/t/metadata/m1.avro");
        assert_eq!(list[0].content, ManifestContent::Data);
        assert_eq!(list[0].added_files_count, Some(2));
        assert!(!list[0].provably_empty());
        assert_eq!(list[1].content, ManifestContent::Deletes);
    }

    #[test]
    fn decode_v1_manifest_list_without_content() {
        let schema = r#"{"type": "record", "name": "manifest_file", "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"},
            {"name": "added_snapshot_id", "type": ["null", "long"], "default": null},
            {"name": "added_data_files_count", "type": ["null", "int"], "default": null},
            {"name": "existing_data_files_count", "type": ["null", "int"], "default": null}
        ]}"#;
        let row = Value::Record(vec![
            ("manifest_path".into(), Value::String("/t/m.avro".into())),
            ("manifest_length".into(), Value::Long(1)),
            ("partition_spec_id".into(), Value::Int(0)),
            (
                "added_snapshot_id".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "added_data_files_count".into(),
                Value::Union(1, Box::new(Value::Int(0))),
            ),
            (
                "existing_data_files_count".into(),
                Value::Union(1, Box::new(Value::Int(0))),
            ),
        ]);
        let list = read_manifest_list(&avro_file(schema, vec![row])).unwrap();
        assert_eq!(list[0].content, ManifestContent::Data);
        assert!(list[0].provably_empty());
    }

    #[test]
    fn column_statistics_are_joined_by_field_id() {
        let map = |entries: Vec<(i32, Value)>| {
            let entry =
                |(k, v)| Value::Record(vec![("key".into(), Value::Int(k)), ("value".into(), v)]);
            Value::Union(
                1,
                Box::new(Value::Array(entries.into_iter().map(entry).collect())),
            )
        };
        let bytes = |b: &[u8]| Value::Bytes(b.to_vec());
        let record = [
            (
                "lower_bounds",
                map(vec![(2, bytes(b"a")), (1, bytes(&[1]))]),
            ),
            ("upper_bounds", map(vec![(2, bytes(b"b"))])),
            ("value_counts", map(vec![(1, Value::Long(9))])),
            ("null_value_counts", map(vec![(1, Value::Long(4))])),
            ("nan_value_counts", Value::Union(0, Box::new(Value::Null))),
        ]
        .map(|(name, v)| (name.to_string(), v));
        assert_eq!(
            column_stats(&record),
            [
                ColumnStats {
                    field_id: 1,
                    lower: Some([1].into()),
                    values: Some(9),
                    nulls: Some(4),
                    ..Default::default()
                },
                ColumnStats {
                    field_id: 2,
                    lower: Some(b"a".as_slice().into()),
                    upper: Some(b"b".as_slice().into()),
                    ..Default::default()
                },
            ]
        );
    }

    #[test]
    fn decode_manifest_entries() {
        let bytes = manifest_bytes(&[
            Entry {
                status: 1,
                content: 0,
                path: "s3://b/t/data/a.parquet",
            },
            Entry {
                status: 2,
                content: 1,
                path: "s3://b/t/data/old.parquet",
            },
        ]);
        let entries = read_manifest(&bytes).unwrap();
        assert_eq!(entries.len(), 2);
        let e = &entries[0];
        assert_eq!(e.status, EntryStatus::Added);
        assert_eq!(e.data_file.content, DataFileContent::Data);
        assert_eq!(e.data_file.file_path, "s3://b/t/data/a.parquet");
        assert_eq!(e.data_file.file_format, "PARQUET");
        assert_eq!(entries[1].status, EntryStatus::Deleted);
        assert_eq!(
            entries[1].data_file.content,
            DataFileContent::PositionDeletes
        );
    }

    #[test]
    fn corrupt_avro_is_an_error() {
        let err = read_manifest(b"not avro").unwrap_err();
        assert!(err.to_string().contains("invalid Iceberg manifest"));
    }

    #[test]
    fn partition_values_compare_by_value() {
        use apache_avro::Decimal;
        let v = |v: Value| PartitionValue::from_avro(&v);
        assert_eq!(v(Value::Int(7)), v(Value::Long(7)));
        assert_eq!(v(Value::Date(7)), v(Value::Int(7)));
        assert_eq!(v(Value::Float(1.5)), v(Value::Double(1.5)));
        assert_eq!(v(Value::Double(f64::NAN)), v(Value::Double(f64::NAN)));
        assert_eq!(
            v(Value::Union(1, Box::new(Value::String("a".into())))),
            v(Value::String("a".into()))
        );
        assert_eq!(v(Value::Union(0, Box::new(Value::Null))), v(Value::Null));
        assert_ne!(v(Value::Null), v(Value::Int(0)));
        assert_ne!(v(Value::String("1".into())), v(Value::Int(1)));
        let decimal = |b: &[u8]| v(Value::Decimal(Decimal::new(b).unwrap()));
        assert_eq!(decimal(&[0, 0, 5]), decimal(&[5]));
        assert_eq!(decimal(&[0xFF, 0x80]), decimal(&[0x80]));
        assert_ne!(decimal(&[0, 0x80]), decimal(&[0x80]));
        assert_eq!(minimal_twos_complement(&[0, 0]), [0]);
    }

    #[test]
    fn an_added_file_takes_the_sequence_number_of_its_manifest() {
        let entries = read_manifest(&manifest_bytes(&[
            Entry {
                status: 1,
                content: 0,
                path: "a",
            },
            Entry {
                status: 0,
                content: 0,
                path: "b",
            },
        ]))
        .unwrap();
        let rows = vec![manifest_list_row("m", 0, 1, 1)];
        let mut manifest = read_manifest_list(&avro_file(MANIFEST_LIST_SCHEMA, rows))
            .unwrap()
            .remove(0);
        manifest.sequence_number = 9;
        assert_eq!(entries[0].sequence_number_in(&manifest), Some(9));
        assert_eq!(entries[1].sequence_number_in(&manifest), None);
        // From format v1.
        manifest.sequence_number = 0;
        assert_eq!(entries[1].sequence_number_in(&manifest), Some(0));
    }
}
