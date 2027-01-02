//! Iceberg v2 manifest and manifest list (Avro) encoding.
//!
//! A write adds one manifest that names its data files, one for the delete
//! files of each partition spec, and a manifest list that names those and every manifest of the snapshot before
//! it. A manifest leaves its files' sequence number to be inherited, so it
//! stays valid when the commit is retried on another base; only the list is
//! written again.
//!
//! Other readers find the fields by the `field-id` attributes in the Avro
//! schema, not by name.

use std::collections::BTreeMap;

use apache_avro::types::Value;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{Codec, DeflateSettings, Schema, Writer};
use arneb_common::error::ConnectorError;
use arneb_connectors::WrittenFile;
use serde::{Deserialize, Serialize};

use crate::manifest::{
    as_i64, as_string, bad, field, read_records, unwrap_union, ColumnStats, ManifestContent,
    PartitionValue,
};
use crate::partition::Partitioning;

const LIST: &str = "manifest list";

/// One entry of a manifest list with every field of format v2, so that it
/// can be written again without loss. [`ManifestFile`] holds what a scan
/// needs of it.
///
/// [`ManifestFile`]: crate::manifest::ManifestFile
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestListEntry {
    /// Location of the manifest.
    pub manifest_path: String,
    /// Its size in bytes.
    pub manifest_length: i64,
    /// Partition spec its files were written with.
    pub partition_spec_id: i32,
    /// Data or deletes.
    pub content: ManifestContent,
    /// Sequence number of the snapshot that added the manifest.
    pub sequence_number: i64,
    /// Least data sequence number of its live files.
    pub min_sequence_number: i64,
    /// The snapshot that added the manifest.
    pub added_snapshot_id: i64,
    /// Entries by status.
    pub files: StatusCounts<i32>,
    /// Rows in the files of the entries, by status.
    pub rows: StatusCounts<i64>,
    /// A summary per partition field.
    pub partitions: Option<Vec<FieldSummary>>,
    /// Encryption key metadata.
    pub key_metadata: Option<Vec<u8>>,
}

/// A count for each entry status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusCounts<T> {
    /// `ADDED` entries.
    pub added: T,
    /// `EXISTING` entries.
    pub existing: T,
    /// `DELETED` entries.
    pub deleted: T,
}

/// What a manifest list says about one partition field of a manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSummary {
    /// Some file's value is NULL.
    pub contains_null: bool,
    /// Some file's value is NaN, when known.
    pub contains_nan: Option<bool>,
    /// Least value, in its single-value encoding.
    pub lower_bound: Option<Vec<u8>>,
    /// Greatest value, in its single-value encoding.
    pub upper_bound: Option<Vec<u8>>,
}

/// The snapshot a manifest list belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestListInfo {
    /// The snapshot.
    pub snapshot_id: i64,
    /// The snapshot it is built on; `None` for a table's first.
    pub parent_snapshot_id: Option<i64>,
    /// The snapshot's sequence number.
    pub sequence_number: i64,
}

/// What all files of a new manifest have in common.
#[derive(Debug, Clone, Copy)]
pub struct ManifestInfo<'a> {
    /// Whether they are data or delete files.
    pub content: ManifestContent,
    /// The snapshot that adds the files.
    pub snapshot_id: i64,
    /// The table schema the files were written with, as the table metadata
    /// has it (`schema-id` included).
    pub schema: &'a serde_json::Value,
    /// The partition spec the files were written with, as the table
    /// metadata has it.
    pub partition_spec: &'a serde_json::Value,
}

impl ManifestInfo<'_> {
    fn partitioning(&self) -> Result<Partitioning, ConnectorError> {
        let fields = Vec::deserialize(&self.schema["fields"])
            .map_err(|e| failed("manifest", format!("the table's schema: {e}")))?;
        Partitioning::new(self.partition_spec, &fields).map_err(|e| failed("manifest", e))
    }
}

/// A data or delete file that a write adds.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct NewDataFile {
    /// Full URI.
    pub file_path: String,
    /// Rows.
    pub record_count: i64,
    /// Size in bytes.
    pub file_size_in_bytes: i64,
    /// Size on disk of each column, by field ID.
    pub column_sizes: BTreeMap<i32, i64>,
    /// Counts and bounds of each column. Readers skip files by the bounds,
    /// so one that is wrong loses rows; one that is absent does not.
    pub column_stats: Vec<ColumnStats>,
    /// Where the file can be split (its row group offsets), ascending.
    pub split_offsets: Vec<i64>,
    /// Partition values of all its rows, one for each field of the partition
    /// spec.
    #[serde(default)]
    pub partition: Vec<PartitionValue>,
    /// For a position delete file: what it deletes from.
    #[serde(default)]
    pub deletes: Option<DeletesFrom>,
}

/// The one data file whose rows a position delete file deletes. Both have the
/// same partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletesFrom {
    /// Its URI.
    pub data_file: String,
    /// The partition spec it was written with.
    pub spec_id: i32,
}

impl NewDataFile {
    /// The file as its writer reports it.
    pub(crate) fn to_written(&self) -> Result<WrittenFile, ConnectorError> {
        Ok(WrittenFile {
            rows: self.record_count as u64,
            bytes: self.file_size_in_bytes as u64,
            state: serde_json::to_value(self)
                .map_err(|e| failed(&format!("file '{}'", self.file_path), e))?,
        })
    }
}

// ---------------------------------------------------------------------------
// Reading every field of a manifest list
// ---------------------------------------------------------------------------

/// Decodes a manifest list, of format v1 or v2, with every field an entry of
/// format v2 has. Fails when an entry lacks a field that v2 requires and
/// that has no default: the counts are optional in v1, and a made-up count
/// would make readers skip the manifest.
pub fn read_manifest_list_entries(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, ConnectorError> {
    read_records(bytes, LIST)?
        .iter()
        .map(|record| list_entry(record))
        .collect()
}

fn list_entry(record: &[(String, Value)]) -> Result<ManifestListEntry, ConnectorError> {
    let manifest_path = field(record, "manifest_path")
        .and_then(as_string)
        .ok_or_else(|| bad(LIST, "entry missing manifest_path"))?;
    let long = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| field(record, name))
            .and_then(as_i64)
            .ok_or_else(|| {
                bad(
                    LIST,
                    format!("entry of '{manifest_path}' missing {}", names[0]),
                )
            })
    };
    let int = |names: &[&str]| {
        i32::try_from(long(names)?).map_err(|_| bad(LIST, format!("{} is out of range", names[0])))
    };
    // Absent in v1, which has only data files and no sequence numbers.
    let or_zero = |name| field(record, name).map_or(Ok(0), |_| long(&[name]));
    Ok(ManifestListEntry {
        manifest_length: long(&["manifest_length"])?,
        partition_spec_id: int(&["partition_spec_id"])?,
        content: match or_zero("content")? {
            0 => ManifestContent::Data,
            1 => ManifestContent::Deletes,
            other => return Err(bad(LIST, format!("unknown manifest content {other}"))),
        },
        sequence_number: or_zero("sequence_number")?,
        min_sequence_number: or_zero("min_sequence_number")?,
        added_snapshot_id: long(&["added_snapshot_id"])?,
        // The second name is the one of format v1.
        files: StatusCounts {
            added: int(&["added_files_count", "added_data_files_count"])?,
            existing: int(&["existing_files_count", "existing_data_files_count"])?,
            deleted: int(&["deleted_files_count", "deleted_data_files_count"])?,
        },
        rows: StatusCounts {
            added: long(&["added_rows_count"])?,
            existing: long(&["existing_rows_count"])?,
            deleted: long(&["deleted_rows_count"])?,
        },
        partitions: field(record, "partitions").map(summaries).transpose()?,
        key_metadata: field(record, "key_metadata").map(bytes_of).transpose()?,
        manifest_path,
    })
}

fn bytes_of(value: &Value) -> Result<Vec<u8>, ConnectorError> {
    match value {
        Value::Bytes(b) | Value::Fixed(_, b) => Ok(b.clone()),
        other => Err(bad(LIST, format!("expected bytes, got {other:?}"))),
    }
}

pub(crate) fn summaries(value: &Value) -> Result<Vec<FieldSummary>, ConnectorError> {
    let Value::Array(items) = value else {
        return Err(bad(LIST, "partitions is not a list"));
    };
    let boolean = |record: &[(String, Value)], name| match field(record, name) {
        None => Ok(None),
        Some(Value::Boolean(b)) => Ok(Some(*b)),
        Some(_) => Err(bad(LIST, format!("{name} is not a boolean"))),
    };
    items
        .iter()
        .map(|item| match unwrap_union(item) {
            Value::Record(record) => Ok(FieldSummary {
                contains_null: boolean(record, "contains_null")?
                    .ok_or_else(|| bad(LIST, "partition summary missing contains_null"))?,
                contains_nan: boolean(record, "contains_nan")?,
                lower_bound: field(record, "lower_bound").map(bytes_of).transpose()?,
                upper_bound: field(record, "upper_bound").map(bytes_of).transpose()?,
            }),
            _ => Err(bad(LIST, "partition summary is not a record")),
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Avro schemas
// ---------------------------------------------------------------------------

/// `manifest_file` of format v2.
const MANIFEST_LIST_SCHEMA: &str = r#"{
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
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {"name": "partitions", "default": null, "field-id": 507, "type": ["null", {
      "type": "array", "element-id": 508, "items": {
        "type": "record", "name": "r508", "fields": [
          {"name": "contains_null", "type": "boolean", "field-id": 509},
          {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
          {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
          {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
        ]}}]},
    {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519}
  ]}"#;

/// The field of a map with integer keys, which Avro has to write as an array
/// of key/value records.
fn map_field(name: &str, id: i32, key_id: i32, value_id: i32, value: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name, "field-id": id, "default": null, "type": ["null", {
            "type": "array", "logicalType": "map", "items": {
                "type": "record", "name": format!("k{key_id}_v{value_id}"), "fields": [
                    {"name": "key", "type": "int", "field-id": key_id},
                    {"name": "value", "type": value, "field-id": value_id}
                ]}}]
    })
}

/// `manifest_entry` of format v2, `partition` being the type of a file's
/// partition values.
fn manifest_schema(partition: serde_json::Value, content: ManifestContent) -> serde_json::Value {
    let optional = |name: &str, id: i32, of: &str| {
        serde_json::json!({
            "name": name, "type": ["null", of], "default": null, "field-id": id
        })
    };
    let mut schema = serde_json::json!({
        "type": "record", "name": "manifest_entry", "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            optional("snapshot_id", 1, "long"),
            optional("sequence_number", 3, "long"),
            optional("file_sequence_number", 4, "long"),
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record", "name": "r2", "fields": [
                    {"name": "content", "type": "int", "field-id": 134},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101},
                    {"name": "partition", "field-id": 102, "type": partition},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                    map_field("column_sizes", 108, 117, 118, "long"),
                    map_field("value_counts", 109, 119, 120, "long"),
                    map_field("null_value_counts", 110, 121, 122, "long"),
                    map_field("nan_value_counts", 137, 138, 139, "long"),
                    map_field("lower_bounds", 125, 126, 127, "bytes"),
                    map_field("upper_bounds", 128, 129, 130, "bytes"),
                    {"name": "split_offsets", "field-id": 132, "default": null, "type": ["null", {
                        "type": "array", "items": "long", "element-id": 133
                    }]}
                ]}}
        ]
    });
    if content == ManifestContent::Deletes {
        let fields = &mut schema["fields"][4]["type"]["fields"];
        if let Some(fields) = fields.as_array_mut() {
            fields.push(optional("referenced_data_file", 143, "string"));
        }
    }
    schema
}

// ---------------------------------------------------------------------------
// Writing
// ---------------------------------------------------------------------------

fn failed(what: &str, e: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::WriteError(format!("cannot write Iceberg {what}: {e}"))
}

fn record<'a>(fields: impl IntoIterator<Item = (&'a str, Value)>) -> Value {
    let fields = fields.into_iter();
    Value::Record(fields.map(|(name, v)| (name.to_owned(), v)).collect())
}

/// The value of an optional field: a union of null and the type.
fn optional(value: Option<Value>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(value)),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

/// An optional map with integer keys; NULL when it has no entry.
fn map(entries: impl Iterator<Item = (i32, Value)>) -> Value {
    let entries: Vec<Value> = entries
        .map(|(key, value)| record([("key", Value::Int(key)), ("value", value)]))
        .collect();
    optional((!entries.is_empty()).then_some(Value::Array(entries)))
}

/// `schema` with the types that are on disk: without the logical ones.
fn physical(schema: &serde_json::Value) -> serde_json::Value {
    match schema {
        serde_json::Value::Object(fields) => {
            let kept = fields.iter().filter(|(key, _)| *key != "logicalType");
            serde_json::Value::Object(kept.map(|(k, v)| (k.clone(), physical(v))).collect())
        }
        serde_json::Value::Array(items) => items.iter().map(physical).collect(),
        other => other.clone(),
    }
}

/// The start of an Avro object container file. `apache-avro` would write the
/// schema as it understands it: without `adjust-to-utc`, by which readers
/// tell the two kinds of timestamps apart, and with a decimal's precision
/// twice.
fn avro_header(
    schema: &serde_json::Value,
    metadata: &[(&str, String)],
    marker: [u8; 16],
) -> Result<Vec<u8>, apache_avro::Error> {
    let entries = metadata
        .iter()
        .map(|(key, value)| (*key, value.clone()))
        .chain([
            ("avro.schema", schema.to_string()),
            ("avro.codec", "deflate".to_owned()),
        ])
        .map(|(key, value)| (key.to_owned(), Value::Bytes(value.into_bytes())));
    let mut header = b"Obj\x01".to_vec();
    let schema = Schema::map(Schema::Bytes).build();
    GenericDatumWriter::builder(&schema)
        .build()?
        .write_value(&mut header, Value::Map(entries.collect()))?;
    header.extend(marker);
    Ok(header)
}

/// An Avro object container file, deflated as Iceberg writers do by default.
fn avro_file(
    what: &str,
    schema: serde_json::Value,
    metadata: &[(&str, String)],
    rows: impl IntoIterator<Item = Value>,
) -> Result<Vec<u8>, ConnectorError> {
    let failed = |e| failed(what, e);
    let marker = uuid::Uuid::new_v4().into_bytes();
    let header = avro_header(&schema, metadata, marker).map_err(failed)?;
    let schema = Schema::parse(physical(&schema)).map_err(failed)?;
    let codec = Codec::Deflate(DeflateSettings::default());
    let mut writer =
        Writer::append_to_with_codec(&schema, header, codec, marker).map_err(failed)?;
    for row in rows {
        writer.append_value(row).map_err(failed)?;
    }
    writer.into_inner().map_err(failed)
}

/// Encodes the manifest of a write: every file is `ADDED` by
/// `info.snapshot_id` and inherits its sequence number.
pub fn write_manifest(
    info: &ManifestInfo<'_>,
    files: &[NewDataFile],
) -> Result<Vec<u8>, ConnectorError> {
    const WHAT: &str = "manifest";
    let id = |of: &serde_json::Value, key: &str| {
        of[key]
            .as_i64()
            .map(|id| id.to_string())
            .ok_or_else(|| failed(WHAT, format!("the table metadata has no {key}")))
    };
    let partitioning = info.partitioning()?;
    let (content, file_content) = match info.content {
        ManifestContent::Data => ("data", 0),
        ManifestContent::Deletes => ("deletes", 1),
    };
    let metadata = [
        ("schema", info.schema.to_string()),
        ("schema-id", id(info.schema, "schema-id")?),
        ("partition-spec", info.partition_spec["fields"].to_string()),
        ("partition-spec-id", id(info.partition_spec, "spec-id")?),
        ("format-version", "2".to_owned()),
        ("content", content.to_owned()),
    ];
    let partitions = files
        .iter()
        .map(|file| {
            let value = partitioning.avro_value(&file.partition);
            value.map_err(|e| failed(WHAT, format!("{e} ('{}')", file.file_path)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rows = files.iter().zip(partitions).map(|(file, partition)| {
        let stats = &file.column_stats;
        let counts = |of: fn(&ColumnStats) -> Option<i64>| {
            map(stats
                .iter()
                .filter_map(|s| Some((s.field_id, Value::Long(of(s)?)))))
        };
        let bounds = |of: fn(&ColumnStats) -> Option<&[u8]>| {
            map(stats
                .iter()
                .filter_map(|s| Some((s.field_id, Value::Bytes(of(s)?.to_vec())))))
        };
        let splits: Vec<Value> = file.split_offsets.iter().map(|o| Value::Long(*o)).collect();
        let mut data_file = vec![
            ("content", Value::Int(file_content)),
            ("file_path", Value::String(file.file_path.clone())),
            ("file_format", Value::String("PARQUET".to_owned())),
            ("partition", partition),
            ("record_count", Value::Long(file.record_count)),
            ("file_size_in_bytes", Value::Long(file.file_size_in_bytes)),
            (
                "column_sizes",
                map(file.column_sizes.iter().map(|(k, v)| (*k, Value::Long(*v)))),
            ),
            ("value_counts", counts(|s| s.values)),
            ("null_value_counts", counts(|s| s.nulls)),
            ("nan_value_counts", counts(|s| s.nans)),
            ("lower_bounds", bounds(|s| s.lower.as_deref())),
            ("upper_bounds", bounds(|s| s.upper.as_deref())),
            (
                "split_offsets",
                optional((!splits.is_empty()).then_some(Value::Array(splits))),
            ),
        ];
        if info.content == ManifestContent::Deletes {
            let of = file.deletes.as_ref().map(|d| d.data_file.clone());
            data_file.push(("referenced_data_file", optional(of.map(Value::String))));
        }
        record([
            ("status", Value::Int(1)),
            ("snapshot_id", optional(Some(Value::Long(info.snapshot_id)))),
            ("sequence_number", optional(None)),
            ("file_sequence_number", optional(None)),
            ("data_file", record(data_file)),
        ])
    });
    avro_file(
        WHAT,
        manifest_schema(partitioning.avro_type(), info.content),
        &metadata,
        rows,
    )
}

/// Encodes the manifest list of a snapshot. `entries` are written as they
/// are: those of the snapshot it is built on
/// ([`read_manifest_list_entries`]) and the new manifest's.
pub fn write_manifest_list(
    info: &ManifestListInfo,
    entries: &[ManifestListEntry],
) -> Result<Vec<u8>, ConnectorError> {
    let schema = serde_json::from_str(MANIFEST_LIST_SCHEMA).map_err(|e| failed(LIST, e))?;
    let mut metadata = vec![
        ("snapshot-id", info.snapshot_id.to_string()),
        ("sequence-number", info.sequence_number.to_string()),
        ("format-version", "2".to_owned()),
    ];
    if let Some(parent) = info.parent_snapshot_id {
        metadata.push(("parent-snapshot-id", parent.to_string()));
    }
    let bytes = |b: &Option<Vec<u8>>| optional(b.clone().map(Value::Bytes));
    let rows = entries.iter().map(|e| {
        let partitions = e.partitions.as_ref().map(|fields| {
            Value::Array(
                fields
                    .iter()
                    .map(|f| {
                        record([
                            ("contains_null", Value::Boolean(f.contains_null)),
                            ("contains_nan", optional(f.contains_nan.map(Value::Boolean))),
                            ("lower_bound", bytes(&f.lower_bound)),
                            ("upper_bound", bytes(&f.upper_bound)),
                        ])
                    })
                    .collect(),
            )
        });
        record([
            ("manifest_path", Value::String(e.manifest_path.clone())),
            ("manifest_length", Value::Long(e.manifest_length)),
            ("partition_spec_id", Value::Int(e.partition_spec_id)),
            (
                "content",
                Value::Int(match e.content {
                    ManifestContent::Data => 0,
                    ManifestContent::Deletes => 1,
                }),
            ),
            ("sequence_number", Value::Long(e.sequence_number)),
            ("min_sequence_number", Value::Long(e.min_sequence_number)),
            ("added_snapshot_id", Value::Long(e.added_snapshot_id)),
            ("added_files_count", Value::Int(e.files.added)),
            ("existing_files_count", Value::Int(e.files.existing)),
            ("deleted_files_count", Value::Int(e.files.deleted)),
            ("added_rows_count", Value::Long(e.rows.added)),
            ("existing_rows_count", Value::Long(e.rows.existing)),
            ("deleted_rows_count", Value::Long(e.rows.deleted)),
            ("partitions", optional(partitions)),
            ("key_metadata", bytes(&e.key_metadata)),
        ])
    });
    avro_file(LIST, schema, &metadata, rows)
}

impl ManifestListEntry {
    /// The entry of a manifest [`write_manifest`] encoded into `length`
    /// bytes, in the list of the snapshot `list` describes. Its files take
    /// the snapshot's sequence number.
    pub fn of_append(
        manifest_path: String,
        length: usize,
        info: &ManifestInfo<'_>,
        files: &[NewDataFile],
        list: &ManifestListInfo,
    ) -> Result<Self, ConnectorError> {
        let added = i32::try_from(files.len()).map_err(|e| failed(LIST, e))?;
        let partition_spec_id = info.partition_spec["spec-id"]
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .ok_or_else(|| failed(LIST, "the table metadata has no usable partition spec"))?;
        Ok(Self {
            manifest_path,
            manifest_length: length as i64,
            partition_spec_id,
            content: info.content,
            sequence_number: list.sequence_number,
            min_sequence_number: list.sequence_number,
            added_snapshot_id: list.snapshot_id,
            files: StatusCounts {
                added,
                existing: 0,
                deleted: 0,
            },
            rows: StatusCounts {
                added: files.iter().map(|f| f.record_count).sum(),
                existing: 0,
                deleted: 0,
            },
            partitions: Some(info.partitioning()?.summaries(files)),
            key_metadata: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::minimal_twos_complement;
    use crate::manifest::{read_manifest, read_manifest_list, EntryStatus};
    use apache_avro::Reader;
    use serde_json::json;

    /// Written by Trino 484 (Iceberg 1.12) for a table partitioned by a
    /// `bigint` and a `varchar`, after a CTAS, an INSERT of NULLs and a
    /// DELETE.
    const TRINO_LIST: &[u8] = include_bytes!("../testdata/trino-manifest-list.avro");

    const LIST_INFO: ManifestListInfo = ManifestListInfo {
        snapshot_id: 77,
        parent_snapshot_id: Some(76),
        sequence_number: 4,
    };

    fn header(bytes: &[u8]) -> BTreeMap<String, String> {
        let reader = Reader::new(bytes).unwrap();
        let text = |v: &Vec<u8>| String::from_utf8(v.clone()).unwrap();
        reader
            .user_metadata()
            .iter()
            .map(|(k, v)| (k.clone(), text(v)))
            .collect()
    }

    /// The entry of a new manifest of an unpartitioned table.
    fn entry(path: &str, length: usize, files: &[NewDataFile]) -> ManifestListEntry {
        let info = ManifestInfo {
            content: ManifestContent::Data,
            snapshot_id: 77,
            schema: &json!({"schema-id": 0, "fields": []}),
            partition_spec: &json!({"spec-id": 3, "fields": []}),
        };
        ManifestListEntry::of_append(path.into(), length, &info, files, &LIST_INFO).unwrap()
    }

    fn files() -> Vec<NewDataFile> {
        vec![
            NewDataFile {
                file_path: "s3://b/t/data/q/0.parquet".into(),
                record_count: 10,
                file_size_in_bytes: 1234,
                column_sizes: [(1, 80), (2, 90)].into(),
                column_stats: vec![
                    ColumnStats {
                        field_id: 1,
                        lower: Some([1, 0, 0, 0].into()),
                        upper: Some([9, 0, 0, 0].into()),
                        values: Some(10),
                        nulls: Some(0),
                        nans: None,
                    },
                    // A column of floats: counts, no bounds.
                    ColumnStats {
                        field_id: 2,
                        values: Some(10),
                        nulls: Some(3),
                        ..Default::default()
                    },
                ],
                split_offsets: vec![4, 700],
                partition: Vec::new(),
                deletes: None,
            },
            NewDataFile {
                file_path: "s3://b/t/data/q/1.parquet".into(),
                record_count: 5,
                file_size_in_bytes: 99,
                ..Default::default()
            },
        ]
    }

    #[test]
    fn a_list_from_trino_is_carried_over_with_every_field() {
        let entries = read_manifest_list_entries(TRINO_LIST).unwrap();
        let [insert, ctas, delete] = entries.as_slice() else {
            panic!("{entries:?}")
        };
        assert_eq!(ctas.manifest_length, 9511);
        assert_eq!(ctas.added_snapshot_id, 8_228_917_766_812_227_596);
        assert_eq!((ctas.files.added, ctas.rows.added), (25, 25));
        assert_eq!(
            ctas.partitions.as_ref().unwrap()[1],
            FieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(b"ALGERIA".to_vec()),
                upper_bound: Some(b"VIETNAM".to_vec()),
            }
        );
        assert!(insert.partitions.as_ref().unwrap()[0].contains_null);
        assert_eq!(delete.content, ManifestContent::Deletes);
        assert_eq!((delete.sequence_number, delete.min_sequence_number), (3, 3));

        // Compared as raw records, so a field this module does not know
        // would show.
        let ours = write_manifest_list(&LIST_INFO, &entries).unwrap();
        assert_eq!(
            read_records(&ours, LIST).unwrap(),
            read_records(TRINO_LIST, LIST).unwrap()
        );
        let header = header(&ours);
        assert_eq!(header["format-version"], "2");
        assert_eq!(header["snapshot-id"], "77");
        assert_eq!(header["parent-snapshot-id"], "76");
        assert_eq!(header["sequence-number"], "4");
    }

    #[test]
    fn rare_fields_of_a_list_survive() {
        let mut entry = entry("m.avro", 10, &files());
        assert_eq!((entry.files.added, entry.rows.added), (2, 15));
        entry.key_metadata = Some(vec![0, 255]);
        entry.partitions = Some(vec![FieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: Some(Vec::new()),
            upper_bound: None,
        }]);
        entry.files.existing = 1;
        entry.files.deleted = 2;
        entry.rows.existing = i64::MAX;
        entry.rows.deleted = 5;
        let mut other = entry.clone();
        other.partitions = None;
        other.content = ManifestContent::Deletes;
        let entries = vec![entry, other];
        let first = ManifestListInfo {
            parent_snapshot_id: None,
            ..LIST_INFO
        };
        let bytes = write_manifest_list(&first, &entries).unwrap();
        assert_eq!(read_manifest_list_entries(&bytes).unwrap(), entries);
        assert!(!header(&bytes).contains_key("parent-snapshot-id"));
    }

    /// A table upgraded from format v1 keeps its old manifests.
    #[test]
    fn a_v1_list_is_read_by_its_own_names_and_needs_its_counts() {
        let count = |name: &str, of: &str| json!({"name": name, "type": ["null", of]});
        let schema = json!({"type": "record", "name": "manifest_file", "fields": [
            {"name": "manifest_path", "type": "string"},
            {"name": "manifest_length", "type": "long"},
            {"name": "partition_spec_id", "type": "int"},
            {"name": "added_snapshot_id", "type": "long"},
            count("added_data_files_count", "int"),
            count("existing_data_files_count", "int"),
            count("deleted_data_files_count", "int"),
            count("added_rows_count", "long"),
            count("existing_rows_count", "long"),
            count("deleted_rows_count", "long"),
        ]});
        let list = |deleted_rows: Option<i64>| {
            let row = record([
                ("manifest_path", Value::String("m1.avro".into())),
                ("manifest_length", Value::Long(100)),
                ("partition_spec_id", Value::Int(0)),
                ("added_snapshot_id", Value::Long(5)),
                ("added_data_files_count", optional(Some(Value::Int(1)))),
                ("existing_data_files_count", optional(Some(Value::Int(2)))),
                ("deleted_data_files_count", optional(Some(Value::Int(3)))),
                ("added_rows_count", optional(Some(Value::Long(10)))),
                ("existing_rows_count", optional(Some(Value::Long(20)))),
                (
                    "deleted_rows_count",
                    optional(deleted_rows.map(Value::Long)),
                ),
            ]);
            avro_file(LIST, schema.clone(), &[], [row]).unwrap()
        };
        let entries = read_manifest_list_entries(&list(Some(30))).unwrap();
        let entry = &entries[0];
        assert_eq!(entry.content, ManifestContent::Data);
        assert_eq!((entry.sequence_number, entry.min_sequence_number), (0, 0));
        let files = StatusCounts {
            added: 1,
            existing: 2,
            deleted: 3,
        };
        assert_eq!(entry.files, files);
        assert_eq!(entry.rows.deleted, 30);
        let rewritten = write_manifest_list(&LIST_INFO, &entries).unwrap();
        assert_eq!(read_manifest_list_entries(&rewritten).unwrap(), entries);

        let e = read_manifest_list_entries(&list(None)).unwrap_err();
        let e = e.to_string();
        assert!(
            e.contains("m1.avro") && e.contains("deleted_rows_count"),
            "{e}"
        );
    }

    #[test]
    fn a_manifest_is_read_back_and_inherits_its_sequence_number() {
        let table_schema = json!({"type": "struct", "schema-id": 6, "fields": [
            {"id": 1, "name": "k", "required": false, "type": "int"},
            {"id": 2, "name": "x", "required": false, "type": "double"},
        ]});
        let info = ManifestInfo {
            content: ManifestContent::Data,
            snapshot_id: 77,
            schema: &table_schema,
            partition_spec: &json!({"spec-id": 3, "fields": []}),
        };
        let files = files();
        let bytes = write_manifest(&info, &files).unwrap();

        let header = header(&bytes);
        assert_eq!(header["schema"], table_schema.to_string());
        for (key, value) in [
            ("schema-id", "6"),
            ("partition-spec", "[]"),
            ("partition-spec-id", "3"),
            ("format-version", "2"),
            ("content", "data"),
        ] {
            assert_eq!(header[key], value, "{key}");
        }

        let entry = entry("m", bytes.len(), &files);
        let list = write_manifest_list(&LIST_INFO, &[entry]).unwrap();
        let manifest = &read_manifest_list(&list).unwrap()[0];
        let entries = read_manifest(&bytes).unwrap();
        assert_eq!(entries.len(), files.len());
        for (entry, file) in entries.iter().zip(&files) {
            assert_eq!(entry.status, EntryStatus::Added);
            assert_eq!(entry.sequence_number, None);
            assert_eq!(entry.sequence_number_in(manifest), Some(4));
            assert_eq!(entry.data_file.file_path, file.file_path);
            assert_eq!(entry.data_file.file_format, "PARQUET");
            assert_eq!(entry.data_file.column_stats, file.column_stats);
            assert!(entry.data_file.partition.is_empty());
        }
    }

    /// Other readers go by the field IDs, which this crate's reader does
    /// not look at.
    #[test]
    fn the_schemas_in_the_files_keep_their_field_ids() {
        fn ids(schema: &serde_json::Value, out: &mut Vec<i64>) {
            match schema {
                serde_json::Value::Object(o) => {
                    out.extend(
                        ["field-id", "element-id"]
                            .iter()
                            .filter_map(|k| o.get(*k)?.as_i64()),
                    );
                    o.values().for_each(|v| ids(v, out));
                }
                serde_json::Value::Array(a) => a.iter().for_each(|v| ids(v, out)),
                _ => {}
            }
        }
        let written = |bytes: &[u8]| {
            let reader = Reader::new(bytes).unwrap();
            let mut out = Vec::new();
            ids(
                &serde_json::to_value(reader.writer_schema()).unwrap(),
                &mut out,
            );
            out.sort_unstable();
            out
        };
        let list = write_manifest_list(&LIST_INFO, &[]).unwrap();
        assert_eq!(written(&list), written(TRINO_LIST));
        assert_eq!(written(&list), (500..=519).collect::<Vec<i64>>());

        let info = ManifestInfo {
            content: ManifestContent::Data,
            snapshot_id: 1,
            schema: &json!({"schema-id": 0, "fields": []}),
            partition_spec: &json!({"spec-id": 0, "fields": []}),
        };
        let manifest = write_manifest(&info, &[]).unwrap();
        let expected: Vec<i64> = [0, 1, 2, 3, 4]
            .into_iter()
            .chain(100..=104)
            .chain(108..=110)
            .chain(117..=122)
            .chain(125..=130)
            .chain(132..=134)
            .chain(137..=139)
            .collect();
        assert_eq!(written(&manifest), expected);
    }

    /// Every type a partition value can have, the second time by the name
    /// of its Avro type.
    #[test]
    fn partition_values_are_read_back() {
        let types = [
            "boolean",
            "int",
            "long",
            "float",
            "double",
            "date",
            "timestamp",
            "timestamptz",
            "string",
            "binary",
            "fixed[3]",
            "fixed[3]",
            "decimal(9, 2)",
            "decimal(9, 2)",
            "decimal(38, 0)",
        ];
        let columns: Vec<_> = (1..)
            .zip(types)
            .map(|(id, of)| json!({"id": id, "name": format!("c{id}"), "required": false, "type": of}))
            .collect();
        let mut spec: Vec<_> = (1..=types.len())
            .map(|id| {
                let name = format!("p-{id}");
                json!({"source-id": id, "field-id": 999 + id, "name": name, "transform": "identity"})
            })
            .collect();
        spec.push(json!({"source-id": 99, "field-id": 1050, "name": "gone", "transform": "void"}));
        let info = ManifestInfo {
            content: ManifestContent::Data,
            snapshot_id: 77,
            schema: &json!({"type": "struct", "schema-id": 0, "fields": columns}),
            partition_spec: &json!({"spec-id": 4, "fields": spec}),
        };
        use PartitionValue::{Bytes, Float, Integer, Null, String};
        let float = |v: f64| Float(v.to_bits());
        let values = vec![
            Integer(1),
            Integer(-7),
            Integer(1 << 40),
            float(1.5),
            float(-2.5),
            Integer(-1),
            Integer(-5),
            Integer(5),
            String("\u{6f22}/=".into()),
            Bytes(vec![0, 1]),
            Bytes(vec![1, 2, 3]),
            Bytes(vec![255, 255, 255]),
            Bytes(vec![0xFF]),
            Bytes(vec![0x00, 0x80]),
            Bytes(minimal_twos_complement(&(-(10i128.pow(38) - 1)).to_be_bytes()).to_vec()),
            Null,
        ];
        let nulls = vec![Null; values.len()];
        let file = |partition: &Vec<PartitionValue>| NewDataFile {
            partition: partition.clone(),
            ..Default::default()
        };
        let files = [file(&values), file(&nulls)];
        let bytes = write_manifest(&info, &files).unwrap();
        let read = read_manifest(&bytes).unwrap();
        assert_eq!(read[0].data_file.partition, values);
        assert_eq!(read[1].data_file.partition, nulls);

        // The attributes that `apache-avro` would lose.
        let header = header_text(&bytes);
        assert!(header.contains(r#""adjust-to-utc":true"#), "{header}");
        assert!(header.contains(r#""adjust-to-utc":false"#));
        assert!(header.contains(r#""iceberg-field-name":"p-1""#));
        assert!(header.contains(r#""name":"p_x2D1""#));

        let entry = ManifestListEntry::of_append("m".into(), 1, &info, &files, &LIST_INFO).unwrap();
        assert_eq!(entry.partition_spec_id, 4);
        let summaries = entry.partitions.unwrap();
        assert_eq!(summaries.len(), values.len());
        assert!(summaries.iter().all(|s| s.contains_null));
        assert_eq!(
            summaries[1].lower_bound,
            Some((-7i32).to_le_bytes().to_vec())
        );
        assert_eq!(
            summaries[3].upper_bound,
            Some(1.5f32.to_le_bytes().to_vec())
        );
        assert_eq!(summaries[15].lower_bound, None);

        // As many values as fields, and of their types.
        for wrong in [Vec::new(), vec![Integer(i64::MAX); values.len()]] {
            assert!(write_manifest(&info, &[file(&wrong)]).is_err());
        }
    }

    fn header_text(bytes: &[u8]) -> String {
        let end = bytes.len().min(20_000);
        String::from_utf8_lossy(&bytes[..end]).into_owned()
    }
}
