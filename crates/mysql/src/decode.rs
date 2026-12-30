//! Binary-protocol rows (`mysql_async` [`Value`]s) → Arrow arrays.

use std::sync::Arc;

use arneb_common::types::DataType;
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, Int8Builder, RecordBatch,
    RecordBatchOptions, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::SchemaRef;
use mysql_async::Value;

use crate::time::days_from_civil;
use crate::types::{base_type, is_unsigned, unsupported_type};

/// How one column's values are decoded.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Kind {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal {
        precision: u8,
        scale: i8,
    },
    Text,
    /// `CHAR(n)`, stored without its padding as Arneb does. MySQL strips it
    /// itself; StarRocks and Doris return the spaces that were inserted.
    Char,
    Binary,
    Date,
    Timestamp {
        timezone: Option<Arc<str>>,
    },
}

impl Kind {
    /// The decoder for a column of `remote_type` read as `data_type`, or an
    /// error naming the column when its type cannot be read.
    pub(crate) fn for_column(
        name: &str,
        remote_type: &str,
        data_type: &DataType,
    ) -> Result<Self, String> {
        if let Some(desc) = unsupported_type(remote_type) {
            return Err(format!(
                "column '{name}' has unsupported MySQL type '{desc}'"
            ));
        }
        let base = base_type(remote_type);
        let integer = matches!(
            base,
            "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
        );
        let kind = match (base, data_type) {
            (_, DataType::Int8) if integer => Kind::Int8,
            (_, DataType::Int16) if integer => Kind::Int16,
            (_, DataType::Int32) if integer => Kind::Int32,
            (_, DataType::Int64) if integer => Kind::Int64,
            ("bigint", DataType::Decimal128 { precision, scale }) if is_unsigned(remote_type) => {
                Kind::Decimal {
                    precision: *precision,
                    scale: *scale,
                }
            }
            ("bit", DataType::Boolean) => Kind::Bool,
            ("float", DataType::Float32) => Kind::Float32,
            ("double" | "real", DataType::Float64) => Kind::Float64,
            ("decimal" | "numeric", DataType::Decimal128 { precision, scale }) => Kind::Decimal {
                precision: *precision,
                scale: *scale,
            },
            ("char", DataType::Char(_)) => Kind::Char,
            (
                "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum"
                | "set" | "json",
                DataType::Utf8 | DataType::Char(_),
            ) => Kind::Text,
            (
                "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob",
                DataType::Binary,
            ) => Kind::Binary,
            ("date", DataType::Date32) => Kind::Date,
            ("datetime" | "timestamp", DataType::Timestamp { timezone, .. }) => Kind::Timestamp {
                timezone: timezone.as_deref().map(Arc::from),
            },
            (_, arneb) => {
                return Err(format!(
                    "column '{name}': MySQL type '{remote_type}' cannot be read as {arneb}"
                ))
            }
        };
        Ok(kind)
    }
}

enum Builder {
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Decimal(Decimal128Builder, u8, i8),
    Text(StringBuilder),
    Char(StringBuilder),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder, Option<Arc<str>>),
}

impl Builder {
    fn new(kind: &Kind, capacity: usize) -> Self {
        match kind {
            Kind::Bool => Builder::Bool(BooleanBuilder::with_capacity(capacity)),
            Kind::Int8 => Builder::I8(Int8Builder::with_capacity(capacity)),
            Kind::Int16 => Builder::I16(Int16Builder::with_capacity(capacity)),
            Kind::Int32 => Builder::I32(Int32Builder::with_capacity(capacity)),
            Kind::Int64 => Builder::I64(Int64Builder::with_capacity(capacity)),
            Kind::Float32 => Builder::F32(Float32Builder::with_capacity(capacity)),
            Kind::Float64 => Builder::F64(Float64Builder::with_capacity(capacity)),
            Kind::Decimal { precision, scale } => Builder::Decimal(
                Decimal128Builder::with_capacity(capacity),
                *precision,
                *scale,
            ),
            Kind::Text => Builder::Text(StringBuilder::with_capacity(capacity, 0)),
            Kind::Char => Builder::Char(StringBuilder::with_capacity(capacity, 0)),
            Kind::Binary => Builder::Binary(BinaryBuilder::with_capacity(capacity, 0)),
            Kind::Date => Builder::Date(Date32Builder::with_capacity(capacity)),
            Kind::Timestamp { timezone } => Builder::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(capacity),
                timezone.clone(),
            ),
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, String> {
        Ok(match self {
            Builder::Bool(b) => Arc::new(b.finish()),
            Builder::I8(b) => Arc::new(b.finish()),
            Builder::I16(b) => Arc::new(b.finish()),
            Builder::I32(b) => Arc::new(b.finish()),
            Builder::I64(b) => Arc::new(b.finish()),
            Builder::F32(b) => Arc::new(b.finish()),
            Builder::F64(b) => Arc::new(b.finish()),
            Builder::Decimal(b, p, s) => Arc::new(
                b.finish()
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| e.to_string())?,
            ),
            Builder::Text(b) | Builder::Char(b) => Arc::new(b.finish()),
            Builder::Binary(b) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Timestamp(b, tz) => Arc::new(b.finish().with_timezone_opt(tz.clone())),
        })
    }

    fn append(&mut self, value: Value) -> Result<(), String> {
        if value == Value::NULL {
            match self {
                Builder::Bool(b) => b.append_null(),
                Builder::I8(b) => b.append_null(),
                Builder::I16(b) => b.append_null(),
                Builder::I32(b) => b.append_null(),
                Builder::I64(b) => b.append_null(),
                Builder::F32(b) => b.append_null(),
                Builder::F64(b) => b.append_null(),
                Builder::Decimal(b, ..) => b.append_null(),
                Builder::Text(b) | Builder::Char(b) => b.append_null(),
                Builder::Binary(b) => b.append_null(),
                Builder::Date(b) => b.append_null(),
                Builder::Timestamp(b, _) => b.append_null(),
            }
            return Ok(());
        }
        match self {
            Builder::Bool(b) => b.append_value(match &value {
                Value::Bytes(bytes) => bytes.iter().any(|&x| x != 0),
                _ => integer(&value)? != 0,
            }),
            Builder::I8(b) => b.append_value(narrow(integer(&value)?)?),
            Builder::I16(b) => b.append_value(narrow(integer(&value)?)?),
            Builder::I32(b) => b.append_value(narrow(integer(&value)?)?),
            Builder::I64(b) => b.append_value(narrow(integer(&value)?)?),
            Builder::F32(b) => b.append_value(match value {
                Value::Float(f) => f,
                Value::Double(f) => f as f32,
                other => return Err(unexpected("FLOAT", &other)),
            }),
            Builder::F64(b) => b.append_value(match value {
                Value::Double(f) => f,
                Value::Float(f) => f as f64,
                other => return Err(unexpected("DOUBLE", &other)),
            }),
            Builder::Decimal(b, precision, scale) => {
                let v = match &value {
                    Value::Bytes(text) => parse_decimal(text, *precision, *scale)?,
                    _ => {
                        let i = integer(&value)?;
                        i.checked_mul(10i128.pow(*scale as u32))
                            .filter(|v| v.unsigned_abs() < 10u128.pow(*precision as u32))
                            .ok_or_else(|| {
                                format!("{i} does not fit decimal({precision},{scale})")
                            })?
                    }
                };
                b.append_value(v);
            }
            Builder::Text(b) => b.append_value(string(value)?),
            Builder::Char(b) => b.append_value(string(value)?.trim_end_matches(' ')),
            Builder::Binary(b) => match value {
                Value::Bytes(bytes) => b.append_value(bytes),
                other => return Err(unexpected("binary", &other)),
            },
            Builder::Date(b) => {
                let (days, _) = date_time(&value)?;
                let days = i32::try_from(days).map_err(|_| "date out of range".to_string())?;
                b.append_value(days);
            }
            Builder::Timestamp(b, _) => {
                let (days, micros) = date_time(&value)?;
                b.append_value(days * 86_400_000_000 + micros);
            }
        }
        Ok(())
    }
}

fn string(value: Value) -> Result<String, String> {
    match value {
        Value::Bytes(bytes) => {
            String::from_utf8(bytes).map_err(|_| "string value is not valid UTF-8".to_string())
        }
        other => Err(unexpected("string", &other)),
    }
}

fn unexpected(what: &str, value: &Value) -> String {
    let got = match value {
        Value::NULL => "NULL",
        Value::Bytes(_) => "bytes",
        Value::Int(_) => "int",
        Value::UInt(_) => "uint",
        Value::Float(_) => "float",
        Value::Double(_) => "double",
        Value::Date(..) => "date",
        Value::Time(..) => "time",
    };
    format!("expected a {what} value, got {got}")
}

fn integer(value: &Value) -> Result<i128, String> {
    match value {
        Value::Int(i) => Ok(*i as i128),
        Value::UInt(u) => Ok(*u as i128),
        // A text-protocol or BIT value; MySQL sends integers in binary, but
        // be lenient with digits.
        Value::Bytes(b) => std::str::from_utf8(b)
            .ok()
            .and_then(|s| s.parse::<i128>().ok())
            .ok_or_else(|| "expected an integer value".to_string()),
        other => Err(unexpected("integer", other)),
    }
}

fn narrow<T: TryFrom<i128>>(v: i128) -> Result<T, String> {
    T::try_from(v).map_err(|_| format!("integer {v} out of range"))
}

/// (days since 1970-01-01, microseconds into the day) of a DATE /
/// DATETIME / TIMESTAMP value.
fn date_time(value: &Value) -> Result<(i64, i64), String> {
    let Value::Date(y, mo, d, h, mi, s, us) = *value else {
        return Err(unexpected("date", value));
    };
    let days = days_from_civil(y as i64, mo as u32, d as u32).ok_or_else(|| {
        format!("invalid date {y:04}-{mo:02}-{d:02} (MySQL zero or partial date)")
    })?;
    let micros = ((h as i64 * 60 + mi as i64) * 60 + s as i64) * 1_000_000 + us as i64;
    Ok((days, micros))
}

/// MySQL's decimal text (`-123.45`) as an unscaled i128 at `scale`.
fn parse_decimal(text: &[u8], precision: u8, scale: i8) -> Result<i128, String> {
    let bad = || {
        format!(
            "invalid decimal({precision},{scale}) value '{}'",
            String::from_utf8_lossy(text)
        )
    };
    let s = std::str::from_utf8(text).map_err(|_| bad())?;
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = usize::try_from(scale).map_err(|_| bad())?;
    if int.is_empty() && frac.is_empty()
        || frac.len() > scale
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return Err(bad());
    }
    let mut v: i128 = 0;
    for b in int.bytes().chain(frac.bytes()) {
        v = v
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as i128))
            .ok_or_else(bad)?;
    }
    v = v
        .checked_mul(10i128.pow((scale - frac.len()) as u32))
        .ok_or_else(bad)?;
    if v.unsigned_abs() >= 10u128.pow(precision as u32) {
        return Err(bad());
    }
    Ok(if negative { -v } else { v })
}

/// Accumulates rows into Arrow builders.
pub(crate) struct RowDecoder {
    schema: SchemaRef,
    kinds: Vec<(String, Kind)>,
    builders: Vec<Builder>,
    capacity: usize,
    rows: usize,
}

impl RowDecoder {
    /// A decoder producing batches of `schema`, one builder per kind. With
    /// no columns it only counts rows (the remote select list is a
    /// placeholder).
    pub(crate) fn new(schema: SchemaRef, kinds: Vec<(String, Kind)>, capacity: usize) -> Self {
        let builders = kinds
            .iter()
            .map(|(_, k)| Builder::new(k, capacity))
            .collect();
        Self {
            schema,
            kinds,
            builders,
            capacity,
            rows: 0,
        }
    }

    /// Rows buffered since the last batch.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Append one row's values.
    pub(crate) fn push(&mut self, values: Vec<Value>) -> Result<(), String> {
        if self.kinds.is_empty() {
            self.rows += 1;
            return Ok(());
        }
        if values.len() != self.kinds.len() {
            return Err(format!(
                "row has {} values, expected {}",
                values.len(),
                self.kinds.len()
            ));
        }
        for ((value, builder), (name, _)) in
            values.into_iter().zip(&mut self.builders).zip(&self.kinds)
        {
            builder
                .append(value)
                .map_err(|e| format!("column '{name}': {e}"))?;
        }
        self.rows += 1;
        Ok(())
    }

    /// The buffered rows as a batch; the builders restart empty.
    pub(crate) fn take_batch(&mut self) -> Result<RecordBatch, String> {
        let columns = self
            .builders
            .iter_mut()
            .map(Builder::finish)
            .collect::<Result<Vec<_>, _>>()?;
        let rows = std::mem::take(&mut self.rows);
        self.builders = self
            .kinds
            .iter()
            .map(|(_, k)| Builder::new(k, self.capacity))
            .collect();
        RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use arneb_common::types::{ColumnInfo, TimeUnit};
    use arneb_execution::column_info_to_arrow_schema;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{
        Date32Type, Decimal128Type, Float32Type, Int32Type, Int64Type, Int8Type,
        TimestampMicrosecondType,
    };

    use super::*;

    fn kind(remote: &str, t: DataType) -> Kind {
        Kind::for_column("c", remote, &t).unwrap()
    }

    fn decode(columns: &[(&str, DataType)], rows: Vec<Vec<Value>>) -> Result<RecordBatch, String> {
        let infos: Vec<ColumnInfo> = columns
            .iter()
            .enumerate()
            .map(|(i, (_, t))| ColumnInfo {
                name: format!("c{i}"),
                data_type: t.clone(),
                nullable: true,
            })
            .collect();
        let kinds = columns
            .iter()
            .enumerate()
            .map(|(i, (r, t))| (format!("c{i}"), kind(r, t.clone())))
            .collect();
        let mut d = RowDecoder::new(column_info_to_arrow_schema(&infos), kinds, 4);
        for row in rows {
            d.push(row)?;
        }
        d.take_batch()
    }

    #[test]
    fn kinds_follow_the_type_mapping() {
        assert_eq!(kind("tinyint", DataType::Int8), Kind::Int8);
        assert_eq!(kind("int unsigned", DataType::Int64), Kind::Int64);
        assert_eq!(
            kind(
                "bigint unsigned",
                DataType::Decimal128 {
                    precision: 20,
                    scale: 0
                }
            ),
            Kind::Decimal {
                precision: 20,
                scale: 0
            }
        );
        assert_eq!(kind("char bin", DataType::Char(5)), Kind::Char);
        assert_eq!(kind("json", DataType::Utf8), Kind::Text);
        assert!(Kind::for_column("c", "!time(3)", &DataType::Utf8)
            .unwrap_err()
            .contains("unsupported MySQL type 'time(3)'"));
        assert!(Kind::for_column("c", "int", &DataType::Utf8).is_err());
    }

    #[test]
    fn integers_and_floats() {
        let b = decode(
            &[
                ("tinyint", DataType::Int8),
                ("smallint unsigned", DataType::Int32),
                ("bigint", DataType::Int64),
                ("float", DataType::Float32),
                ("bit", DataType::Boolean),
            ],
            vec![
                vec![
                    Value::Int(-128),
                    Value::UInt(65535),
                    Value::Int(i64::MIN),
                    Value::Float(1.5),
                    Value::Bytes(vec![1]),
                ],
                vec![Value::NULL; 5],
            ],
        )
        .unwrap();
        assert_eq!(b.num_rows(), 2);
        assert_eq!(b.column(0).as_primitive::<Int8Type>().value(0), -128);
        assert_eq!(b.column(1).as_primitive::<Int32Type>().value(0), 65535);
        assert_eq!(b.column(2).as_primitive::<Int64Type>().value(0), i64::MIN);
        assert_eq!(b.column(3).as_primitive::<Float32Type>().value(0), 1.5);
        assert!(b.column(4).as_boolean().value(0));
        assert!((0..5).all(|c| b.column(c).is_null(1)));
        let overflow = decode(&[("int", DataType::Int16)], vec![vec![Value::Int(70_000)]]);
        assert!(overflow.unwrap_err().contains("out of range"));
    }

    #[test]
    fn decimals() {
        let d = |p, s| DataType::Decimal128 {
            precision: p,
            scale: s,
        };
        let b = decode(
            &[("decimal", d(15, 2)), ("bigint unsigned", d(20, 0))],
            vec![
                vec![Value::Bytes(b"-0.05".to_vec()), Value::UInt(u64::MAX)],
                vec![Value::Bytes(b"123".to_vec()), Value::UInt(0)],
            ],
        )
        .unwrap();
        let a = b.column(0).as_primitive::<Decimal128Type>();
        assert_eq!((a.value(0), a.value(1)), (-5, 12300));
        assert_eq!(
            b.column(1).as_primitive::<Decimal128Type>().value(0),
            u64::MAX as i128
        );
        assert_eq!(parse_decimal(b"1.5", 3, 2), Ok(150));
        assert!(parse_decimal(b"1.555", 5, 2).is_err());
        assert!(parse_decimal(b"1000", 3, 0).is_err());
        assert!(parse_decimal(b"1e5", 9, 0).is_err());
        assert!(parse_decimal(b"-", 9, 0).is_err());
    }

    #[test]
    fn text_binary_and_temporal() {
        let ts = |tz: Option<&str>| DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz.map(String::from),
        };
        let b = decode(
            &[
                ("varchar", DataType::Utf8),
                ("blob", DataType::Binary),
                ("date", DataType::Date32),
                ("datetime", ts(None)),
                ("timestamp", ts(Some("UTC"))),
            ],
            vec![vec![
                Value::Bytes("héllo".as_bytes().to_vec()),
                Value::Bytes(vec![0, 255]),
                Value::Date(1998, 9, 2, 0, 0, 0, 0),
                Value::Date(1970, 1, 1, 0, 0, 1, 500_000),
                Value::Date(1969, 12, 31, 23, 59, 59, 0),
            ]],
        )
        .unwrap();
        assert_eq!(b.column(0).as_string::<i32>().value(0), "héllo");
        assert_eq!(b.column(1).as_binary::<i32>().value(0), &[0, 255]);
        assert_eq!(b.column(2).as_primitive::<Date32Type>().value(0), 10471);
        assert_eq!(
            b.column(3)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            1_500_000
        );
        assert_eq!(
            b.column(4)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            -1_000_000
        );
        let zero = decode(
            &[("date", DataType::Date32)],
            vec![vec![Value::Date(0, 0, 0, 0, 0, 0, 0)]],
        );
        assert!(zero.unwrap_err().contains("zero"));
        let bad = decode(
            &[("varchar", DataType::Utf8)],
            vec![vec![Value::Bytes(vec![0xff])]],
        );
        assert!(bad.unwrap_err().contains("UTF-8"));
    }

    #[test]
    fn empty_projection_counts_rows() {
        let mut d = RowDecoder::new(column_info_to_arrow_schema(&[]), vec![], 4);
        d.push(vec![Value::Int(1)]).unwrap();
        d.push(vec![Value::Int(1)]).unwrap();
        let b = d.take_batch().unwrap();
        assert_eq!((b.num_rows(), b.num_columns()), (2, 0));
        assert_eq!(d.rows(), 0);
    }
}
