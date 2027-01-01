//! Iceberg table metadata (`*.metadata.json`) parsing.
//!
//! Supports format versions 1 and 2. Only the subset of the spec needed
//! for current-snapshot reads is modelled: schemas, partition specs,
//! snapshots, and table properties. Unknown fields are ignored so newer
//! writers that add fields keep working.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowDataType, Field};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde::Deserialize;
use serde_json::Value;

use arneb_catalog::TableVersion;
use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};

/// Table property holding the default name mapping (JSON) used to resolve
/// columns in data files written without Parquet field IDs (e.g. tables
/// migrated from Hive).
pub const NAME_MAPPING_PROPERTY: &str = "schema.name-mapping.default";

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// An Iceberg type, reduced to what Arneb can reason about.
#[derive(Debug, Clone, PartialEq)]
pub enum IcebergType {
    /// `boolean`
    Boolean,
    /// `int` (32-bit)
    Int,
    /// `long` (64-bit)
    Long,
    /// `float`
    Float,
    /// `double`
    Double,
    /// `decimal(P,S)`
    Decimal {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// `date`
    Date,
    /// `time`
    Time,
    /// `timestamp` / `timestamp_ns` (no zone)
    Timestamp {
        /// `true` for `timestamp_ns`.
        nanos: bool,
    },
    /// `timestamptz` / `timestamptz_ns`
    TimestampTz {
        /// `true` for `timestamptz_ns`.
        nanos: bool,
    },
    /// `string`
    String,
    /// `uuid`
    Uuid,
    /// `fixed[L]`
    Fixed(usize),
    /// `binary`
    Binary,
    /// `struct`
    Struct(Vec<IcebergField>),
    /// `list`, with the type of its elements.
    List(Box<IcebergType>),
    /// `map`, with the types of its keys and values.
    Map(Box<IcebergType>, Box<IcebergType>),
    /// Any type Arneb does not model.
    Unsupported(String),
}

impl IcebergType {
    /// Parse an Iceberg JSON type (either a primitive string or a nested
    /// object).
    pub fn from_json(v: &Value) -> Self {
        match v {
            Value::String(s) => Self::parse_primitive(s),
            Value::Object(o) => {
                let kind = o.get("type").and_then(Value::as_str).unwrap_or("unknown");
                let part = |name: &str| o.get(name).map(|t| Box::new(Self::from_json(t)));
                let nested = match kind {
                    "struct" => o
                        .get("fields")
                        .and_then(|fields| Vec::deserialize(fields).ok())
                        .map(IcebergType::Struct),
                    "list" => part("element").map(IcebergType::List),
                    "map" => part("key")
                        .zip(part("value"))
                        .map(|(key, value)| IcebergType::Map(key, value)),
                    _ => None,
                };
                nested.unwrap_or_else(|| IcebergType::Unsupported(kind.to_string()))
            }
            other => IcebergType::Unsupported(other.to_string()),
        }
    }

    fn parse_primitive(s: &str) -> Self {
        let s = s.trim();
        match s {
            "boolean" => IcebergType::Boolean,
            "int" => IcebergType::Int,
            "long" => IcebergType::Long,
            "float" => IcebergType::Float,
            "double" => IcebergType::Double,
            "date" => IcebergType::Date,
            "time" => IcebergType::Time,
            "timestamp" => IcebergType::Timestamp { nanos: false },
            "timestamp_ns" => IcebergType::Timestamp { nanos: true },
            "timestamptz" => IcebergType::TimestampTz { nanos: false },
            "timestamptz_ns" => IcebergType::TimestampTz { nanos: true },
            "string" => IcebergType::String,
            "uuid" => IcebergType::Uuid,
            "binary" => IcebergType::Binary,
            _ => {
                if let Some(inner) = s.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
                    let mut parts = inner.split(',').map(str::trim);
                    let p = parts.next().and_then(|p| p.parse::<u8>().ok());
                    let sc = parts.next().and_then(|p| p.parse::<i8>().ok());
                    if let (Some(precision), Some(scale)) = (p, sc) {
                        return IcebergType::Decimal { precision, scale };
                    }
                }
                if let Some(len) = s
                    .strip_prefix("fixed[")
                    .and_then(|r| r.strip_suffix(']'))
                    .and_then(|l| l.trim().parse::<usize>().ok())
                {
                    return IcebergType::Fixed(len);
                }
                IcebergType::Unsupported(s.to_string())
            }
        }
    }

    /// Map to an Arneb [`DataType`]. The mapping is chosen to equal what
    /// the Arrow Parquet reader produces for spec-compliant files, so the
    /// common path needs no cast. Returns `None` for types Arneb cannot
    /// represent (`time`), and for a nested type with one in it.
    pub fn to_arneb(&self) -> Option<DataType> {
        Some(match self {
            IcebergType::Boolean => DataType::Boolean,
            IcebergType::Int => DataType::Int32,
            IcebergType::Long => DataType::Int64,
            IcebergType::Float => DataType::Float32,
            IcebergType::Double => DataType::Float64,
            IcebergType::Decimal { precision, scale } => DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            IcebergType::Date => DataType::Date32,
            IcebergType::Timestamp { nanos } => DataType::Timestamp {
                unit: if *nanos {
                    TimeUnit::Nanosecond
                } else {
                    TimeUnit::Microsecond
                },
                timezone: None,
            },
            IcebergType::TimestampTz { nanos } => DataType::Timestamp {
                unit: if *nanos {
                    TimeUnit::Nanosecond
                } else {
                    TimeUnit::Microsecond
                },
                // As the rest of the engine spells it.
                timezone: Some("UTC".to_string()),
            },
            IcebergType::String => DataType::Utf8,
            IcebergType::Uuid | IcebergType::Fixed(_) | IcebergType::Binary => DataType::Binary,
            IcebergType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|f| Some((f.name.clone(), f.field_type.to_arneb()?)))
                    .collect::<Option<_>>()?,
            ),
            IcebergType::List(element) => DataType::List(Box::new(element.to_arneb()?)),
            IcebergType::Map(key, value) => {
                DataType::Map(Box::new(key.to_arneb()?), Box::new(value.to_arneb()?))
            }
            IcebergType::Time | IcebergType::Unsupported(_) => return None,
        })
    }

    /// [`Self::to_arneb`] as an Arrow type whose struct fields carry their
    /// field IDs, as those of a data file do.
    pub(crate) fn with_field_ids(&self) -> Option<ArrowDataType> {
        let part = |name: &str, field_type: &IcebergType, nullable: bool| {
            Some(Field::new(name, field_type.with_field_ids()?, nullable))
        };
        Some(match self {
            IcebergType::Struct(fields) => ArrowDataType::Struct(
                fields
                    .iter()
                    .map(|f| Some(with_field_id(part(&f.name, &f.field_type, true)?, f.id)))
                    .collect::<Option<_>>()?,
            ),
            IcebergType::List(element) => {
                ArrowDataType::List(Arc::new(part("element", element, true)?))
            }
            IcebergType::Map(key, value) => {
                let entry = [part("key", key, false)?, part("value", value, true)?];
                let entry = ArrowDataType::Struct(entry.into_iter().collect());
                ArrowDataType::Map(Arc::new(Field::new("entries", entry, false)), false)
            }
            other => other.to_arneb()?.into(),
        })
    }

    /// Whether this is a struct, list or map.
    pub fn is_nested(&self) -> bool {
        matches!(
            self,
            IcebergType::Struct(_) | IcebergType::List(_) | IcebergType::Map(..)
        )
    }

    /// The names by which a file without field IDs has the parts of a value
    /// of this type, if the table has no name mapping: the current ones.
    fn current_names(&self) -> Vec<MappedField> {
        let part = |name: &str, field_type: &IcebergType| MappedField {
            field_id: None,
            names: vec![name.to_string()],
            fields: field_type.current_names(),
        };
        match self {
            IcebergType::Struct(fields) => fields.iter().map(MappedField::current).collect(),
            IcebergType::List(element) => vec![part("element", element)],
            IcebergType::Map(key, value) => vec![part("key", key), part("value", value)],
            _ => Vec::new(),
        }
    }
}

/// `field`, marked as Parquet readers mark the field with that ID.
pub(crate) fn with_field_id(field: Field, id: i32) -> Field {
    field.with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )]))
}

/// The ID [`with_field_id`] gave a field.
pub(crate) fn field_id(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)?
        .parse()
        .ok()
}

/// A field of an Iceberg schema or struct.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct IcebergField {
    /// Stable field ID — the identity of the column across renames.
    pub id: i32,
    /// Current column name.
    pub name: String,
    /// `true` when the column is `required` (non-nullable).
    #[serde(default)]
    pub required: bool,
    /// Field type.
    #[serde(rename = "type", deserialize_with = "de_type")]
    pub field_type: IcebergType,
    /// What rows have in files written before the field was added, in JSON
    /// (format v3); `None` is NULL.
    #[serde(rename = "initial-default", default)]
    pub initial_default: Option<Value>,
}

fn de_type<'de, D: serde::Deserializer<'de>>(d: D) -> Result<IcebergType, D::Error> {
    Ok(IcebergType::from_json(&Value::deserialize(d)?))
}

/// An Iceberg schema.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct IcebergSchema {
    /// Schema ID (absent in v1 metadata).
    #[serde(rename = "schema-id")]
    pub schema_id: Option<i32>,
    /// Top-level fields in declaration order.
    pub fields: Vec<IcebergField>,
}

impl IcebergSchema {
    /// The columns Arneb exposes for this schema, paired with their field
    /// IDs. Columns of unsupported types are skipped (and reported via
    /// the second return value) rather than failing the whole table —
    /// the same policy as the Hive connector.
    pub fn to_columns(&self) -> (Vec<(i32, ColumnInfo)>, Vec<String>) {
        let mut cols = Vec::with_capacity(self.fields.len());
        let mut skipped = Vec::new();
        for f in &self.fields {
            match f.field_type.to_arneb() {
                Some(data_type) => cols.push((
                    f.id,
                    ColumnInfo {
                        name: f.name.clone(),
                        data_type,
                        nullable: !f.required,
                    },
                )),
                None => skipped.push(format!("{} ({:?})", f.name, f.field_type)),
            }
        }
        (cols, skipped)
    }
}

/// A table snapshot.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Snapshot {
    /// Snapshot ID.
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    /// Manifest list location. Legacy v1 snapshots that list manifests
    /// inline instead are not supported.
    #[serde(rename = "manifest-list")]
    pub manifest_list: Option<String>,
    /// Snapshot summary (`total-records`, `total-files-size`, ...).
    #[serde(default)]
    pub summary: HashMap<String, String>,
    /// ID of the table's schema when the snapshot was made (optional in v1).
    #[serde(rename = "schema-id")]
    pub schema_id: Option<i32>,
    /// The snapshot this one was made from.
    #[serde(rename = "parent-snapshot-id")]
    pub parent_snapshot_id: Option<i64>,
    /// When it was made, in milliseconds since the epoch.
    #[serde(rename = "timestamp-ms")]
    pub timestamp_ms: Option<i64>,
}

/// An entry of the snapshot log: which snapshot was current from when on.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct LogEntry {
    pub(crate) timestamp_ms: i64,
    pub(crate) snapshot_id: i64,
}

/// A branch or tag.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SnapshotRef {
    pub(crate) snapshot_id: i64,
    /// `branch` or `tag`.
    #[serde(rename = "type", default)]
    pub(crate) kind: String,
    pub(crate) min_snapshots_to_keep: Option<i32>,
    pub(crate) max_snapshot_age_ms: Option<i64>,
    pub(crate) max_ref_age_ms: Option<i64>,
}

impl Snapshot {
    fn summary_u64(&self, key: &str) -> Option<u64> {
        self.summary.get(key).and_then(|v| v.parse().ok())
    }

    /// Total live rows, from the snapshot summary.
    pub fn total_records(&self) -> Option<u64> {
        self.summary_u64("total-records")
    }

    /// Total live data bytes, from the snapshot summary.
    pub fn total_files_size(&self) -> Option<u64> {
        self.summary_u64("total-files-size")
    }
}

/// Parsed Iceberg table metadata (format v1 or v2; v3 best-effort).
#[derive(Debug, Clone)]
pub struct TableMetadata {
    /// Identity of the table; optional in v1.
    pub table_uuid: Option<String>,
    /// The schema to read with: the current one, or that of the snapshot
    /// [`Self::with_schema`] was asked for.
    pub current_schema: IcebergSchema,
    /// Every schema the table has had, as far as the metadata lists them.
    schemas: Vec<IcebergSchema>,
    pub(crate) snapshot_log: Vec<LogEntry>,
    refs: HashMap<String, SnapshotRef>,
    /// All snapshots still referenced by the metadata.
    pub snapshots: Vec<Snapshot>,
    /// Current snapshot ID, `None` for a table with no data yet.
    pub current_snapshot_id: Option<i64>,
    /// Table properties.
    pub properties: HashMap<String, String>,
    /// Top-level fields of every schema the table has had, by field ID, as
    /// the current schema has them if it still does. An equality delete file
    /// can compare a column that was dropped since.
    pub all_fields: HashMap<i32, IcebergField>,
    /// The fields of every partition spec the table has had, by spec ID.
    pub partition_specs: HashMap<i32, Vec<PartitionField>>,
}

/// The metadata JSON as written; unknown fields are ignored.
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RawMetadata {
    format_version: Option<u64>,
    table_uuid: Option<String>,
    /// v2: all schemas plus `current-schema-id`.
    #[serde(default)]
    schemas: Vec<IcebergSchema>,
    current_schema_id: Option<i32>,
    /// v1: the single schema.
    schema: Option<IcebergSchema>,
    #[serde(default)]
    partition_specs: Vec<RawPartitionSpec>,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshot_log: Vec<LogEntry>,
    #[serde(default)]
    refs: HashMap<String, SnapshotRef>,
    #[serde(default)]
    properties: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RawPartitionSpec {
    spec_id: i32,
    #[serde(default)]
    fields: Vec<PartitionField>,
}

/// One field of a partition spec.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct PartitionField {
    /// Field ID of the column it is computed from (0 for a transform of
    /// several columns, which Arneb does not know).
    #[serde(rename = "source-id", default)]
    pub source_id: i32,
    /// Transform, as the metadata writes it (`identity`, `bucket[16]`, ...).
    #[serde(default)]
    pub transform: String,
}

/// One entry of the `schema.name-mapping.default` property: the field that a
/// name in a file without field IDs stands for.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MappedField {
    /// The field, if the names stand for one.
    #[serde(rename = "field-id")]
    pub field_id: Option<i32>,
    /// Its names in files.
    #[serde(default)]
    pub names: Vec<String>,
    /// The parts of a nested field: those of a struct, `element` of a list,
    /// `key` and `value` of a map.
    #[serde(default)]
    pub fields: Vec<MappedField>,
}

impl MappedField {
    fn current(field: &IcebergField) -> Self {
        Self {
            field_id: Some(field.id),
            names: vec![field.name.clone()],
            fields: field.field_type.current_names(),
        }
    }
}

impl TableMetadata {
    /// Parse metadata JSON bytes. Transparently gunzips
    /// `*.gz.metadata.json` files (detected by the gzip magic bytes).
    pub fn parse(bytes: &[u8]) -> Result<Self, ConnectorError> {
        let json = gunzipped(bytes)?;
        let raw: RawMetadata =
            serde_json::from_slice(&json).map_err(|e| bad(&format!("invalid JSON: {e}")))?;

        match raw.format_version {
            None => return Err(bad("missing 'format-version'")),
            Some(v @ (0 | 4..)) => {
                return Err(ConnectorError::UnsupportedOperation(format!(
                    "Iceberg format-version {v} is not supported"
                )))
            }
            Some(_) => {}
        }

        let mut all_fields: HashMap<i32, IcebergField> = raw
            .schemas
            .iter()
            .flat_map(|s| &s.fields)
            .map(|f| (f.id, f.clone()))
            .collect();

        // v2 uses `schemas` + `current-schema-id`; v1 has `schema` (and
        // optionally the v2 fields as well).
        let current_schema = match raw.current_schema_id {
            Some(cur) if !raw.schemas.is_empty() => raw
                .schemas
                .iter()
                .find(|s| s.schema_id == Some(cur))
                .cloned()
                .ok_or_else(|| bad(&format!("current-schema-id {cur} not in 'schemas'")))?,
            _ => raw
                .schema
                .ok_or_else(|| bad("missing 'schema' / 'schemas'"))?,
        };

        all_fields.extend(current_schema.fields.iter().map(|f| (f.id, f.clone())));

        Ok(Self {
            table_uuid: raw.table_uuid,
            current_schema,
            all_fields,
            partition_specs: raw
                .partition_specs
                .into_iter()
                .map(|s| (s.spec_id, s.fields))
                .collect(),
            schemas: raw.schemas,
            snapshot_log: raw.snapshot_log,
            refs: raw.refs,
            snapshots: raw.snapshots,
            // `-1` (v1 convention) and `null` both mean "no current snapshot".
            current_snapshot_id: raw.current_snapshot_id.filter(|id| *id != -1),
            properties: raw.properties,
        })
    }

    /// Whether the partition spec partitions at all, `None` for an unknown
    /// one. A dropped partition field stays in a v1 spec as `void`.
    pub fn is_partitioned(&self, spec_id: i32) -> Option<bool> {
        let fields = self.partition_specs.get(&spec_id)?;
        Some(fields.iter().any(|f| f.transform != "void"))
    }

    /// The snapshot with the given ID.
    pub fn snapshot(&self, id: i64) -> Option<&Snapshot> {
        self.snapshots.iter().find(|s| s.snapshot_id == id)
    }

    /// The current snapshot, `None` for an empty table.
    pub fn current_snapshot(&self) -> Option<&Snapshot> {
        self.current_snapshot_id.and_then(|id| self.snapshot(id))
    }

    /// This metadata, reading with the schema `id`.
    pub fn with_schema(mut self, id: i32) -> Result<Self, ConnectorError> {
        if self.current_schema.schema_id != Some(id) {
            self.current_schema = self
                .schemas
                .iter()
                .find(|s| s.schema_id == Some(id))
                .cloned()
                .ok_or_else(|| bad(&format!("schema-id {id} not in 'schemas'")))?;
            let fields = self.current_schema.fields.iter();
            self.all_fields.extend(fields.map(|f| (f.id, f.clone())));
        }
        Ok(self)
    }

    /// The branches and tags, by name.
    pub(crate) fn refs(&self) -> Vec<(String, SnapshotRef)> {
        let mut refs = self.refs.clone();
        // Older metadata has no refs. The main branch is always there.
        if let (false, Some(snapshot_id)) = (refs.contains_key("main"), self.current_snapshot_id) {
            let main = SnapshotRef {
                snapshot_id,
                kind: "branch".to_string(),
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            };
            refs.insert("main".to_string(), main);
        }
        let mut refs: Vec<_> = refs.into_iter().collect();
        refs.sort_by(|a, b| a.0.cmp(&b.0));
        refs
    }

    /// The snapshot `version` stands for; `Err` says why there is none.
    pub fn snapshot_at(&self, version: &TableVersion) -> Result<&Snapshot, String> {
        let id = match version {
            TableVersion::Id(id) => *id,
            TableVersion::Name(name) => {
                let refs = self.refs();
                let found = refs.iter().find(|(n, _)| n == name);
                found
                    .ok_or_else(|| format!("no tag or branch '{name}'"))?
                    .1
                    .snapshot_id
            }
            TableVersion::Timestamp(micros) => {
                let millis = micros.div_euclid(1000);
                let last = self
                    .snapshot_log
                    .iter()
                    .filter(|e| e.timestamp_ms <= millis)
                    // The last one of those at the same time.
                    .max_by_key(|e| e.timestamp_ms);
                last.ok_or("no snapshot from that time or earlier")?
                    .snapshot_id
            }
        };
        self.snapshot(id).ok_or_else(|| match version {
            TableVersion::Id(_) => "no such snapshot".to_string(),
            _ => format!("snapshot {id} is no longer there"),
        })
    }

    /// The names that files without field IDs have for the table's fields:
    /// its default name mapping, or the current names if none is set.
    pub fn name_mapping(&self) -> Vec<MappedField> {
        let mapping = self
            .properties
            .get(NAME_MAPPING_PROPERTY)
            .and_then(|raw| serde_json::from_str::<Vec<MappedField>>(raw).ok())
            .unwrap_or_default();
        if mapping.iter().any(|f| f.field_id.is_some()) {
            return mapping;
        }
        let fields = &self.current_schema.fields;
        fields.iter().map(MappedField::current).collect()
    }
}

fn bad(msg: &str) -> ConnectorError {
    ConnectorError::ReadError(format!("invalid Iceberg metadata: {msg}"))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The JSON in a metadata file, which may be gzipped.
pub(crate) fn gunzipped(bytes: &[u8]) -> Result<Cow<'_, [u8]>, ConnectorError> {
    if !bytes.starts_with(&[0x1f, 0x8b]) {
        return Ok(bytes.into());
    }
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(bytes)
        .read_to_end(&mut out)
        .map_err(|e| bad(&format!("gunzip metadata: {e}")))?;
    Ok(out.into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A v2 metadata document shaped like the ones Trino writes, with a
    /// renamed column (field 2 was `n_name`, now `nation_name`) and a
    /// column added after the first snapshot (field 5).
    pub(crate) const V2_METADATA: &str = r#"{
      "format-version": 2,
      "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
      "location": "s3://warehouse/tpch/nation_ice",
      "last-sequence-number": 2,
      "last-updated-ms": 1700000000000,
      "last-column-id": 5,
      "current-schema-id": 1,
      "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "n_nationkey", "required": false, "type": "long"},
          {"id": 2, "name": "n_name", "required": false, "type": "string"},
          {"id": 3, "name": "n_regionkey", "required": false, "type": "long"},
          {"id": 4, "name": "n_comment", "required": false, "type": "string"}
        ]},
        {"type": "struct", "schema-id": 1, "fields": [
          {"id": 1, "name": "n_nationkey", "required": true, "type": "long"},
          {"id": 2, "name": "nation_name", "required": false, "type": "string"},
          {"id": 3, "name": "n_regionkey", "required": false, "type": "long"},
          {"id": 4, "name": "n_comment", "required": false, "type": "string"},
          {"id": 5, "name": "added_at", "required": false, "type": "timestamptz"},
          {"id": 6, "name": "price", "required": false, "type": "decimal(12, 2)"},
          {"id": 7, "name": "tags", "required": false,
           "type": {"type": "list", "element-id": 8, "element": "string", "element-required": false}}
        ]}
      ],
      "default-spec-id": 1,
      "partition-specs": [
        {"spec-id": 0, "fields": []},
        {"spec-id": 1, "fields": [
          {"name": "n_regionkey", "transform": "identity", "source-id": 3, "field-id": 1000}
        ]}
      ],
      "last-partition-id": 1000,
      "default-sort-order-id": 0,
      "sort-orders": [{"order-id": 0, "fields": []}],
      "properties": {"write.format.default": "PARQUET"},
      "current-snapshot-id": 222,
      "snapshots": [
        {"snapshot-id": 111, "sequence-number": 1, "timestamp-ms": 1,
         "manifest-list": "s3://warehouse/tpch/nation_ice/metadata/snap-111.avro",
         "summary": {"operation": "append", "total-records": "20"}, "schema-id": 0},
        {"snapshot-id": 222, "parent-snapshot-id": 111, "sequence-number": 2, "timestamp-ms": 2,
         "manifest-list": "s3://warehouse/tpch/nation_ice/metadata/snap-222.avro",
         "summary": {"operation": "append", "total-records": "25", "total-files-size": "4096",
                     "total-delete-files": "0"}, "schema-id": 1}
      ]
    }"#;

    #[test]
    fn parse_v2_metadata() {
        let md = TableMetadata::parse(V2_METADATA.as_bytes()).unwrap();
        assert_eq!(md.current_schema.schema_id, Some(1));
        assert_eq!(md.current_schema.fields.len(), 7);
        assert_eq!(md.current_schema.fields[1].name, "nation_name");
        assert_eq!(md.current_schema.fields[1].id, 2);
        assert_eq!(
            md.current_schema.fields[5].field_type,
            IcebergType::Decimal {
                precision: 12,
                scale: 2
            }
        );
        let snap = md.current_snapshot().unwrap();
        assert_eq!(snap.snapshot_id, 222);
        assert_eq!(
            snap.manifest_list.as_deref(),
            Some("s3://warehouse/tpch/nation_ice/metadata/snap-222.avro")
        );
        assert_eq!(snap.total_records(), Some(25));
        assert_eq!(snap.total_files_size(), Some(4096));
    }

    #[test]
    fn schema_to_columns_maps_types() {
        let md = TableMetadata::parse(V2_METADATA.as_bytes()).unwrap();
        let (cols, skipped) = md.current_schema.to_columns();
        let names: Vec<_> = cols.iter().map(|(_, c)| c.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "n_nationkey",
                "nation_name",
                "n_regionkey",
                "n_comment",
                "added_at",
                "price",
                "tags"
            ]
        );
        assert_eq!(cols[0].0, 1);
        assert_eq!(cols[0].1.data_type, DataType::Int64);
        assert!(!cols[0].1.nullable, "required field is non-nullable");
        assert_eq!(cols[1].1.data_type, DataType::Utf8);
        assert_eq!(
            cols[4].1.data_type,
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: Some("UTC".into())
            }
        );
        assert_eq!(
            cols[5].1.data_type,
            DataType::Decimal128 {
                precision: 12,
                scale: 2
            }
        );
        assert_eq!(
            cols[6].1.data_type,
            DataType::List(Box::new(DataType::Utf8))
        );
        assert!(skipped.is_empty());
    }

    #[test]
    fn nested_types() {
        let parse = |json: &str| IcebergType::from_json(&serde_json::from_str(json).unwrap());
        let row = |b: &str| {
            format!(
                r#"{{"type": "struct", "fields": [
                  {{"id": 5, "name": "a", "required": true, "type": "int"}},
                  {{"id": 6, "name": "b", "required": false, "type": "{b}"}}]}}"#
            )
        };
        let map = |value: &str| {
            format!(
                r#"{{"type": "map", "key-id": 3, "key": "string", "value-id": 4,
                  "value-required": false, "value": {value}}}"#
            )
        };
        assert_eq!(
            parse(&map(&row("uuid"))).to_arneb(),
            Some(DataType::Map(
                Box::new(DataType::Utf8),
                Box::new(DataType::Struct(vec![
                    ("a".into(), DataType::Int32),
                    ("b".into(), DataType::Binary)
                ]))
            ))
        );
        // One part that cannot be represented hides the whole.
        assert_eq!(parse(&map(&row("time"))).to_arneb(), None);
        assert!(matches!(
            parse(r#"{"type": "list"}"#),
            IcebergType::Unsupported(_)
        ));
    }

    #[test]
    fn parse_v1_metadata_without_snapshot() {
        let v1 = r#"{
          "format-version": 1,
          "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
          "location": "/tmp/warehouse/t",
          "last-updated-ms": 1,
          "last-column-id": 2,
          "schema": {"type": "struct", "fields": [
            {"id": 1, "name": "id", "required": true, "type": "int"},
            {"id": 2, "name": "d", "required": false, "type": "date"}
          ]},
          "partition-spec": [{"name": "d", "transform": "identity", "source-id": 2, "field-id": 1000}],
          "properties": {},
          "current-snapshot-id": -1,
          "snapshots": []
        }"#;
        let md = TableMetadata::parse(v1.as_bytes()).unwrap();
        assert!(md.current_snapshot().is_none());
        assert_eq!(md.current_schema.fields.len(), 2);
        let (cols, _) = md.current_schema.to_columns();
        assert_eq!(cols[1].1.data_type, DataType::Date32);
    }

    #[test]
    fn parse_gzipped_metadata() {
        use std::io::Write;
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(V2_METADATA.as_bytes()).unwrap();
        let gz = enc.finish().unwrap();
        let md = TableMetadata::parse(&gz).unwrap();
        assert_eq!(md.current_snapshot_id, Some(222));
    }

    #[test]
    fn reject_unknown_format_version() {
        let err = TableMetadata::parse(br#"{"format-version": 9}"#).unwrap_err();
        assert!(err.to_string().contains("format-version 9"));
    }

    #[test]
    fn primitive_type_parsing() {
        use IcebergType as T;
        let cases = [
            ("boolean", T::Boolean),
            ("int", T::Int),
            ("long", T::Long),
            ("float", T::Float),
            ("double", T::Double),
            ("date", T::Date),
            ("time", T::Time),
            ("timestamp", T::Timestamp { nanos: false }),
            ("timestamptz_ns", T::TimestampTz { nanos: true }),
            ("string", T::String),
            ("uuid", T::Uuid),
            ("binary", T::Binary),
            ("fixed[16]", T::Fixed(16)),
            (
                "decimal(38,10)",
                T::Decimal {
                    precision: 38,
                    scale: 10,
                },
            ),
        ];
        for (s, expected) in cases {
            assert_eq!(IcebergType::from_json(&Value::String(s.into())), expected);
        }
        assert!(IcebergType::Time.to_arneb().is_none());
        assert_eq!(IcebergType::Uuid.to_arneb(), Some(DataType::Binary));
    }

    #[test]
    fn name_mapping_parsed() {
        let mut md = TableMetadata::parse(V2_METADATA.as_bytes()).unwrap();
        md.properties.insert(
            NAME_MAPPING_PROPERTY.into(),
            r#"[{"field-id": 1, "names": ["id", "ID"]}, {"field-id": 2, "names": ["name"]}]"#
                .into(),
        );
        let m = md.name_mapping();
        assert_eq!((m[0].field_id, m[0].names.len()), (Some(1), 2));
        assert_eq!((m[1].field_id, m[1].names[0].as_str()), (Some(2), "name"));
        // Without one, the current names.
        md.properties.clear();
        let m = md.name_mapping();
        assert_eq!(
            (m[1].field_id, m[1].names[0].as_str()),
            (Some(2), "nation_name")
        );
        assert_eq!(m[6].fields[0].names, ["element"]);
    }
}
