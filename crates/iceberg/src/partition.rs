//! Partition values of the rows Arneb writes: the transforms of a partition
//! spec, the split of a batch by them, and what the manifest and the
//! manifest list say about them.
//!
//! [`prune`](crate::prune) goes the other way, from a file's partition values
//! to the rows it can have.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use apache_avro::types::Value as Avro;
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Int32Array, RecordBatch, StringArray, UInt32Array,
};
use arrow::compute::take_record_batch;
use arrow::datatypes::{
    DataType as ArrowDataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow::error::ArrowError;
use arrow::row::{RowConverter, SortField};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::manifest::{minimal_twos_complement, PartitionValue};
use crate::manifest_writer::{FieldSummary, NewDataFile};
use crate::metadata::{IcebergField, IcebergType};
use crate::prune::murmur3;

const DAY_MICROS: i64 = 86_400_000_000;
const HOUR_MICROS: i64 = 3_600_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transform {
    Identity,
    Bucket(i32),
    Truncate(i32),
    Year,
    Month,
    Day,
    Hour,
    /// A dropped partition field: always NULL.
    Void,
}

impl Transform {
    fn parse(name: &str) -> Option<Self> {
        let parameter = |of: &str| {
            let inner = name
                .strip_prefix(of)?
                .strip_prefix('[')?
                .strip_suffix(']')?;
            inner.parse().ok().filter(|n| *n > 0)
        };
        Some(match name {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            "void" => Self::Void,
            _ => match parameter("bucket") {
                Some(n) => Self::Bucket(n),
                None => Self::Truncate(parameter("truncate")?),
            },
        })
    }

    /// The type of the values it makes of a column of type `source`, `None`
    /// when it does not take one.
    fn result(self, source: &IcebergType) -> Option<IcebergType> {
        use IcebergType::*;
        let date = matches!(source, Date);
        let timestamp = matches!(source, Timestamp { .. } | TimestampTz { .. });
        match self {
            // Readers disagree on the order of UUIDs, and one with the other
            // order would skip manifests that have the row it looks for.
            Self::Identity if matches!(source, Uuid) => None,
            Self::Identity | Self::Void => Some(source.clone()),
            Self::Bucket(_) => {
                let hashed = matches!(
                    source,
                    Int | Long | Decimal { .. } | String | Uuid | Fixed(_) | Binary
                );
                (hashed || date || timestamp).then_some(Int)
            }
            Self::Truncate(_) => matches!(source, Int | Long | Decimal { .. } | String | Binary)
                .then(|| source.clone()),
            Self::Year | Self::Month => (date || timestamp).then_some(Int),
            Self::Day => (date || timestamp).then_some(Date),
            Self::Hour => timestamp.then_some(Int),
        }
    }

    fn apply(self, column: &ArrayRef) -> Result<ArrayRef, ArrowError> {
        match self {
            Self::Identity | Self::Void => Ok(Arc::clone(column)),
            Self::Bucket(buckets) => bucket(column, buckets),
            Self::Truncate(width) => truncate(column, width),
            Self::Year => periods(column, |days, _| Ok(year_and_month(days).0 - 1970)),
            Self::Month => periods(column, |days, _| {
                let (year, month) = year_and_month(days);
                Ok((year - 1970) * 12 + month - 1)
            }),
            Self::Day => periods(column, |days, _| Ok(days)),
            Self::Hour => periods(column, |_, micros| Ok(micros.div_euclid(HOUR_MICROS))),
        }
    }
}

fn unexpected(column: &ArrayRef) -> ArrowError {
    ArrowError::InvalidArgumentError(format!(
        "no partition transform for values of type {}",
        column.data_type()
    ))
}

/// Applies `period` to the days and microseconds since 1970 of every date or
/// timestamp.
fn periods(
    column: &ArrayRef,
    period: impl Fn(i64, i64) -> Result<i64, ArrowError>,
) -> Result<ArrayRef, ArrowError> {
    let narrow = |v: i64| {
        i32::try_from(v)
            .map_err(|_| ArrowError::ComputeError("a timestamp is out of range".to_owned()))
    };
    let periods: Int32Array = match column.data_type() {
        ArrowDataType::Date32 => column
            .as_primitive::<Date32Type>()
            .try_unary(|days| narrow(period(days.into(), 0)?))?,
        ArrowDataType::Timestamp(..) => column
            .as_primitive_opt::<TimestampMicrosecondType>()
            .ok_or_else(|| unexpected(column))?
            .try_unary(|micros| narrow(period(micros.div_euclid(DAY_MICROS), micros)?))?,
        _ => return Err(unexpected(column)),
    };
    Ok(Arc::new(periods))
}

/// Year and month (from 1) of a day counted from 1970-01-01, in the civil
/// calendar.
fn year_and_month(days: i64) -> (i64, i64) {
    // In years that start in March, and eras of 400 of them.
    let days = days + 719_468;
    let (era, day) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day_of_year = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day_of_year + 2) / 153;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (era * 400 + year + i64::from(month <= 2), month)
}

fn bucket(column: &ArrayRef, buckets: i32) -> Result<ArrayRef, ArrowError> {
    let of = |bytes: &[u8]| (murmur3(bytes) & 0x7FFF_FFFF) as i32 % buckets;
    let long = |v: i64| of(&v.to_le_bytes());
    let buckets: Int32Array = match column.data_type() {
        ArrowDataType::Int32 => column.as_primitive::<Int32Type>().unary(|v| long(v.into())),
        ArrowDataType::Date32 => column
            .as_primitive::<Date32Type>()
            .unary(|v| long(v.into())),
        ArrowDataType::Int64 => column.as_primitive::<Int64Type>().unary(long),
        ArrowDataType::Timestamp(..) => column
            .as_primitive_opt::<TimestampMicrosecondType>()
            .ok_or_else(|| unexpected(column))?
            .unary(long),
        ArrowDataType::Decimal128(..) => column
            .as_primitive::<Decimal128Type>()
            .unary(|v| of(minimal_twos_complement(&v.to_be_bytes()))),
        ArrowDataType::Utf8 => {
            let strings = column.as_string::<i32>().iter();
            strings.map(|v| v.map(|v| of(v.as_bytes()))).collect()
        }
        ArrowDataType::Binary => {
            let values = column.as_binary::<i32>().iter();
            values.map(|v| v.map(of)).collect()
        }
        ArrowDataType::FixedSizeBinary(_) => {
            let values = column.as_fixed_size_binary().iter();
            values.map(|v| v.map(of)).collect()
        }
        _ => return Err(unexpected(column)),
    };
    Ok(Arc::new(buckets))
}

fn truncate(column: &ArrayRef, width: i32) -> Result<ArrayRef, ArrowError> {
    Ok(match column.data_type() {
        // The least values wrap around, as in Iceberg's own library.
        ArrowDataType::Int32 => Arc::new(
            column
                .as_primitive::<Int32Type>()
                .unary::<_, Int32Type>(|v| v.wrapping_sub(v.rem_euclid(width))),
        ),
        ArrowDataType::Int64 => Arc::new(
            column
                .as_primitive::<Int64Type>()
                .unary::<_, Int64Type>(|v| v.wrapping_sub(v.rem_euclid(width.into()))),
        ),
        // The type's own range has room for it.
        ArrowDataType::Decimal128(..) => Arc::new(
            column
                .as_primitive::<Decimal128Type>()
                .unary::<_, Decimal128Type>(|v| v - v.rem_euclid(width.into()))
                .with_data_type(column.data_type().clone()),
        ),
        ArrowDataType::Utf8 => {
            let cut = |s: &'_ str| match s.char_indices().nth(width as usize) {
                Some((end, _)) => end,
                None => s.len(),
            };
            let strings = column.as_string::<i32>().iter();
            let cut: StringArray = strings.map(|v| v.map(|s| &s[..cut(s)])).collect();
            Arc::new(cut)
        }
        ArrowDataType::Binary => {
            let values = column.as_binary::<i32>().iter();
            let cut: BinaryArray = values
                .map(|v| v.map(|b| &b[..b.len().min(width as usize)]))
                .collect();
            Arc::new(cut)
        }
        _ => return Err(unexpected(column)),
    })
}

/// The value in `row` of a transformed column.
fn value_at(column: &ArrayRef, row: usize) -> Result<PartitionValue, ArrowError> {
    if column.is_null(row) {
        return Ok(PartitionValue::Null);
    }
    // Every NaN is the same partition.
    let float = |v: f64| PartitionValue::Float(if v.is_nan() { f64::NAN } else { v }.to_bits());
    Ok(match column.data_type() {
        ArrowDataType::Boolean => PartitionValue::Integer(column.as_boolean().value(row).into()),
        ArrowDataType::Int32 => {
            PartitionValue::Integer(column.as_primitive::<Int32Type>().value(row).into())
        }
        ArrowDataType::Date32 => {
            PartitionValue::Integer(column.as_primitive::<Date32Type>().value(row).into())
        }
        ArrowDataType::Int64 => {
            PartitionValue::Integer(column.as_primitive::<Int64Type>().value(row))
        }
        ArrowDataType::Timestamp(..) => PartitionValue::Integer(
            column
                .as_primitive_opt::<TimestampMicrosecondType>()
                .ok_or_else(|| unexpected(column))?
                .value(row),
        ),
        ArrowDataType::Float32 => float(column.as_primitive::<Float32Type>().value(row).into()),
        ArrowDataType::Float64 => float(column.as_primitive::<Float64Type>().value(row)),
        ArrowDataType::Decimal128(..) => {
            let value = column.as_primitive::<Decimal128Type>().value(row);
            PartitionValue::Bytes(minimal_twos_complement(&value.to_be_bytes()).to_vec())
        }
        ArrowDataType::Utf8 => {
            PartitionValue::String(column.as_string::<i32>().value(row).to_owned())
        }
        ArrowDataType::Binary => {
            PartitionValue::Bytes(column.as_binary::<i32>().value(row).to_vec())
        }
        ArrowDataType::FixedSizeBinary(_) => {
            PartitionValue::Bytes(column.as_fixed_size_binary().value(row).to_vec())
        }
        _ => return Err(unexpected(column)),
    })
}

/// A field of a partition spec, as the table metadata has it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SpecField {
    /// Absent from a transform of several columns.
    source_id: Option<i32>,
    field_id: i32,
    name: String,
    transform: String,
}

#[derive(Debug, Clone)]
struct Field {
    id: i32,
    name: String,
    transform: Transform,
    /// The column it is computed from; `None` only for `void`.
    column: Option<usize>,
    result: IcebergType,
}

/// A partition spec that rows can be written with. Without fields every row
/// is in the one partition of an unpartitioned table.
#[derive(Debug, Clone)]
pub(crate) struct Partitioning {
    fields: Vec<Field>,
}

impl Partitioning {
    /// The partition spec `spec` of a table with the columns `columns`. The
    /// error says why it cannot be written with.
    pub(crate) fn new(spec: &Value, columns: &[IcebergField]) -> Result<Self, String> {
        let fields = Vec::<SpecField>::deserialize(&spec["fields"])
            .map_err(|e| format!("its partition spec is not understood: {e}"))?;
        let fields = fields.into_iter().map(|field| {
            let refuse = |why: &str| {
                format!(
                    "its partition field '{}' ({}) {why}",
                    field.name, field.transform
                )
            };
            let transform = Transform::parse(&field.transform)
                .ok_or_else(|| refuse("has a transform that is not supported"))?;
            let column = columns.iter().position(|c| Some(c.id) == field.source_id);
            let result = match column.map(|i| &columns[i].field_type) {
                Some(source) => transform
                    .result(source)
                    .ok_or_else(|| refuse(&format!("cannot be written for {source:?} columns")))?,
                None if transform == Transform::Void => IcebergType::Int,
                None => return Err(refuse("names a column that the table does not have")),
            };
            Ok(Field {
                id: field.field_id,
                name: field.name,
                transform,
                column,
                result,
            })
        });
        Ok(Self {
            fields: fields.collect::<Result<_, _>>()?,
        })
    }

    /// The rows of `batch`, which has the table's columns, by partition. The
    /// partitions come in the order of their first rows, and a partition's
    /// rows in their own.
    pub(crate) fn split(
        &self,
        batch: RecordBatch,
    ) -> Result<Vec<(Vec<PartitionValue>, RecordBatch)>, ArrowError> {
        let transformed: Vec<Option<ArrayRef>> = self
            .fields
            .iter()
            .map(|field| match field.column {
                Some(i) if field.transform != Transform::Void => {
                    field.transform.apply(batch.column(i)).map(Some)
                }
                _ => Ok(None),
            })
            .collect::<Result<_, _>>()?;
        let key = |row: usize| {
            let value = |c: &Option<ArrayRef>| match c {
                Some(column) => value_at(column, row),
                None => Ok(PartitionValue::Null),
            };
            transformed.iter().map(value).collect::<Result<_, _>>()
        };
        let columns: Vec<ArrayRef> = transformed.iter().flatten().cloned().collect();
        if columns.is_empty() {
            return Ok(vec![(key(0)?, batch)]);
        }

        let sort_fields = columns
            .iter()
            .map(|c| SortField::new(c.data_type().clone()));
        let converter = RowConverter::new(sort_fields.collect())?;
        let keys = converter.convert_columns(&columns)?;
        let mut groups: HashMap<&[u8], usize> = HashMap::new();
        let mut rows: Vec<Vec<u32>> = Vec::new();
        for (row, key) in keys.iter().enumerate() {
            let group = *groups.entry(key.data()).or_insert_with(|| {
                rows.push(Vec::new());
                rows.len() - 1
            });
            rows[group].push(row as u32);
        }
        if rows.len() == 1 {
            return Ok(vec![(key(0)?, batch)]);
        }
        rows.into_iter()
            .map(|rows| {
                let key = key(rows[0] as usize)?;
                Ok((key, take_record_batch(&batch, &UInt32Array::from(rows))?))
            })
            .collect()
    }

    /// The Avro type of the partition values of a file.
    pub(crate) fn avro_type(&self) -> Value {
        // Avro has the definition of a named type once.
        let mut named = HashSet::new();
        let fields: Vec<Value> = self
            .fields
            .iter()
            .map(|field| {
                let mut of = avro_type(&field.result);
                if let Some(name) = of["name"].as_str().map(str::to_owned) {
                    if !named.insert(name.clone()) {
                        of = name.into();
                    }
                }
                let name = avro_name(&field.name);
                let mut avro = json!({
                    "name": name, "type": ["null", of], "default": null, "field-id": field.id
                });
                if name != field.name {
                    avro["iceberg-field-name"] = field.name.as_str().into();
                }
                avro
            })
            .collect();
        json!({"type": "record", "name": "r102", "fields": fields})
    }

    /// The Avro form of a file's partition values, by the name of the field.
    pub(crate) fn avro_value(&self, partition: &[PartitionValue]) -> Result<Avro, String> {
        if partition.len() != self.fields.len() {
            return Err(format!(
                "a file has {} partition values, the partition spec has {} fields",
                partition.len(),
                self.fields.len()
            ));
        }
        let values = self.fields.iter().zip(partition).map(|(field, value)| {
            let value = match value {
                PartitionValue::Null => Avro::Union(0, Box::new(Avro::Null)),
                value => {
                    let value = avro_value(value, &field.result);
                    let value = value.ok_or_else(|| {
                        format!("partition field '{}' has an unexpected value", field.name)
                    })?;
                    Avro::Union(1, Box::new(value))
                }
            };
            Ok((avro_name(&field.name), value))
        });
        values.collect::<Result<_, String>>().map(Avro::Record)
    }

    /// What the manifest list says about a manifest of `files`.
    pub(crate) fn summaries(&self, files: &[NewDataFile]) -> Vec<FieldSummary> {
        let summary = |(i, field): (usize, &Field)| {
            let values = || files.iter().filter_map(|f| f.partition.get(i));
            // As for columns, the bounds leave NaN out.
            let ordered = || values().filter(|v| **v != PartitionValue::Null && !is_nan(v));
            let compare = |a: &&PartitionValue, b: &&PartitionValue| compare(a, b, &field.result);
            let bytes = |v: Option<&PartitionValue>| single_value(v?, &field.result);
            FieldSummary {
                contains_null: values().any(|v| *v == PartitionValue::Null),
                contains_nan: Some(values().any(is_nan)),
                lower_bound: bytes(ordered().min_by(compare)),
                upper_bound: bytes(ordered().max_by(compare)),
            }
        };
        self.fields.iter().enumerate().map(summary).collect()
    }
}

fn is_nan(value: &PartitionValue) -> bool {
    matches!(value, PartitionValue::Float(bits) if f64::from_bits(*bits).is_nan())
}

/// Order of two values of the type `of`.
fn compare(a: &PartitionValue, b: &PartitionValue, of: &IcebergType) -> Ordering {
    match (a, b) {
        (PartitionValue::Integer(a), PartitionValue::Integer(b)) => a.cmp(b),
        (PartitionValue::Float(a), PartitionValue::Float(b)) => {
            f64::from_bits(*a).total_cmp(&f64::from_bits(*b))
        }
        (PartitionValue::String(a), PartitionValue::String(b)) => a.cmp(b),
        (PartitionValue::Bytes(a), PartitionValue::Bytes(b)) => match of {
            IcebergType::Decimal { .. } => sign_extended(a).cmp(&sign_extended(b)),
            _ => a.cmp(b),
        },
        _ => Ordering::Equal,
    }
}

/// The number a decimal's bytes stand for.
fn sign_extended(bytes: &[u8]) -> i128 {
    let sign = if bytes.first().is_some_and(|b| *b >= 0x80) {
        -1
    } else {
        0
    };
    bytes.iter().fold(sign, |v, b| v << 8 | i128::from(*b))
}

/// A partition value in the specification's single-value serialization.
fn single_value(value: &PartitionValue, of: &IcebergType) -> Option<Vec<u8>> {
    Some(match (value, of) {
        (PartitionValue::Integer(v), IcebergType::Boolean) => vec![(*v != 0).into()],
        (PartitionValue::Integer(v), IcebergType::Int | IcebergType::Date) => {
            i32::try_from(*v).ok()?.to_le_bytes().to_vec()
        }
        (PartitionValue::Integer(v), _) => v.to_le_bytes().to_vec(),
        (PartitionValue::Float(bits), IcebergType::Float) => {
            (f64::from_bits(*bits) as f32).to_le_bytes().to_vec()
        }
        (PartitionValue::Float(bits), _) => bits.to_le_bytes().to_vec(),
        (PartitionValue::String(s), _) => s.as_bytes().to_vec(),
        (PartitionValue::Bytes(b), _) => b.clone(),
        (PartitionValue::Null | PartitionValue::Other(_), _) => return None,
    })
}

/// Bytes that every decimal of a precision fits in.
fn decimal_bytes(precision: u8) -> usize {
    let largest = 10i128.pow(precision.min(38).into()) - 1;
    (1..16)
        .find(|n| largest < 1i128 << (8 * n - 1))
        .unwrap_or(16)
}

/// The Avro type for values of an Iceberg type, as Iceberg's own library
/// writes it.
fn avro_type(of: &IcebergType) -> Value {
    let timestamp = |utc: bool| json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": utc});
    match of {
        IcebergType::Boolean => json!("boolean"),
        IcebergType::Int => json!("int"),
        IcebergType::Float => json!("float"),
        IcebergType::Double => json!("double"),
        IcebergType::Decimal { precision, scale } => json!({
            "type": "fixed", "name": format!("decimal_{precision}_{scale}"),
            "size": decimal_bytes(*precision),
            "logicalType": "decimal", "precision": precision, "scale": scale
        }),
        IcebergType::Date => json!({"type": "int", "logicalType": "date"}),
        IcebergType::Timestamp { .. } => timestamp(false),
        IcebergType::TimestampTz { .. } => timestamp(true),
        IcebergType::String => json!("string"),
        IcebergType::Uuid => {
            json!({"type": "fixed", "name": "uuid_fixed", "size": 16, "logicalType": "uuid"})
        }
        IcebergType::Fixed(length) => {
            json!({"type": "fixed", "name": format!("fixed_{length}"), "size": length})
        }
        IcebergType::Binary => json!("bytes"),
        _ => json!("long"),
    }
}

/// A value of [`avro_type`], without its logical type.
fn avro_value(value: &PartitionValue, of: &IcebergType) -> Option<Avro> {
    Some(match (value, of) {
        (PartitionValue::Integer(v), IcebergType::Boolean) => Avro::Boolean(*v != 0),
        (PartitionValue::Integer(v), IcebergType::Int | IcebergType::Date) => {
            Avro::Int(i32::try_from(*v).ok()?)
        }
        (PartitionValue::Integer(v), _) => Avro::Long(*v),
        (PartitionValue::Float(bits), IcebergType::Float) => {
            Avro::Float(f64::from_bits(*bits) as f32)
        }
        (PartitionValue::Float(bits), _) => Avro::Double(f64::from_bits(*bits)),
        (PartitionValue::String(s), _) => Avro::String(s.clone()),
        (PartitionValue::Bytes(b), IcebergType::Decimal { precision, .. }) => {
            let size = decimal_bytes(*precision);
            // Truncation can take a value out of its precision.
            if b.len() > size {
                return None;
            }
            let bytes = sign_extended(b).to_be_bytes();
            Avro::Fixed(size, bytes[16 - size..].to_vec())
        }
        (PartitionValue::Bytes(b), IcebergType::Binary) => Avro::Bytes(b.clone()),
        (PartitionValue::Bytes(b), _) => Avro::Fixed(b.len(), b.clone()),
        (PartitionValue::Null | PartitionValue::Other(_), _) => return None,
    })
}

/// `name` with everything escaped that an Avro name cannot have, as
/// Iceberg's own library does.
fn avro_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for (i, c) in name.chars().enumerate() {
        match c {
            '0'..='9' if i == 0 => out.extend(['_', c]),
            'a'..='z' | 'A'..='Z' | '_' | '0'..='9' => out.push(c),
            c => c
                .encode_utf16(&mut [0; 2])
                .iter()
                .for_each(|unit| out.push_str(&format!("_x{unit:X}"))),
        }
    }
    out
}

#[cfg(test)]
#[path = "partition_tests.rs"]
mod tests;
