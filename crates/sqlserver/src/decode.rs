//! TDS rows (`tiberius` [`ColumnData`]) → Arrow arrays.

use std::sync::Arc;

use arneb_common::types::DataType;
use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, RecordBatch, RecordBatchOptions,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow::datatypes::SchemaRef;
use tiberius::time::{DateTime, DateTime2, SmallDateTime};
use tiberius::{ColumnData, Row};

use crate::types::Kind;

/// Days from 1900-01-01 (day 0 of `datetime`) to 1970-01-01.
const DAYS_1900_TO_1970: i64 = 25_567;
/// Days from 0001-01-01 (day 0 of `date`) to 1970-01-01.
const DAYS_0001_TO_1970: i64 = 719_162;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// How one column's values are decoded.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Target {
    Bool,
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
    /// `char(n)`: Arneb stores it without its padding.
    Char,
    Binary,
    Date,
    Timestamp {
        timezone: Option<Arc<str>>,
    },
}

impl Target {
    /// The decoder for a column of `remote_type` read as `data_type`, or an
    /// error naming the column when its type cannot be read.
    pub(crate) fn for_column(
        name: &str,
        remote_type: &str,
        data_type: &DataType,
    ) -> Result<Self, String> {
        let kind = Kind::from_tag(remote_type)
            .ok_or_else(|| format!("column '{name}': unknown type tag '{remote_type}'"))?;
        if let Kind::Unsupported(remote) = kind {
            return Err(format!(
                "column '{name}' has unsupported SQL Server type '{remote}'"
            ));
        }
        Ok(match data_type {
            DataType::Boolean => Target::Bool,
            DataType::Int16 => Target::Int16,
            DataType::Int32 => Target::Int32,
            DataType::Int64 => Target::Int64,
            DataType::Float32 => Target::Float32,
            DataType::Float64 => Target::Float64,
            DataType::Decimal128 { precision, scale } => Target::Decimal {
                precision: *precision,
                scale: *scale,
            },
            DataType::Utf8 => Target::Text,
            DataType::Char(_) => Target::Char,
            DataType::Binary => Target::Binary,
            DataType::Date32 => Target::Date,
            DataType::Timestamp { timezone, .. } => Target::Timestamp {
                timezone: timezone.as_deref().map(Arc::from),
            },
            other => {
                return Err(format!(
                    "column '{name}': SQL Server type '{remote_type}' cannot be read as {other}"
                ))
            }
        })
    }
}

enum Builder {
    Bool(BooleanBuilder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Decimal(Decimal128Builder, u8, i8),
    Text(StringBuilder, bool),
    Binary(BinaryBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder, Option<Arc<str>>),
}

impl Builder {
    fn new(target: &Target, capacity: usize) -> Self {
        match target {
            Target::Bool => Builder::Bool(BooleanBuilder::with_capacity(capacity)),
            Target::Int16 => Builder::I16(Int16Builder::with_capacity(capacity)),
            Target::Int32 => Builder::I32(Int32Builder::with_capacity(capacity)),
            Target::Int64 => Builder::I64(Int64Builder::with_capacity(capacity)),
            Target::Float32 => Builder::F32(Float32Builder::with_capacity(capacity)),
            Target::Float64 => Builder::F64(Float64Builder::with_capacity(capacity)),
            Target::Decimal { precision, scale } => Builder::Decimal(
                Decimal128Builder::with_capacity(capacity),
                *precision,
                *scale,
            ),
            Target::Text => Builder::Text(StringBuilder::with_capacity(capacity, 0), false),
            Target::Char => Builder::Text(StringBuilder::with_capacity(capacity, 0), true),
            Target::Binary => Builder::Binary(BinaryBuilder::with_capacity(capacity, 0)),
            Target::Date => Builder::Date(Date32Builder::with_capacity(capacity)),
            Target::Timestamp { timezone } => Builder::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(capacity),
                timezone.clone(),
            ),
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, String> {
        Ok(match self {
            Builder::Bool(b) => Arc::new(b.finish()),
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
            Builder::Text(b, _) => Arc::new(b.finish()),
            Builder::Binary(b) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Timestamp(b, tz) => Arc::new(b.finish().with_timezone_opt(tz.clone())),
        })
    }

    /// Appends a value. A `None` of any type is NULL.
    fn append(&mut self, value: &ColumnData<'_>) -> Result<(), String> {
        use ColumnData as C;
        match (self, value) {
            (Builder::Bool(b), C::Bit(v)) => b.append_option(*v),
            (Builder::I16(b), C::U8(v)) => b.append_option(v.map(i16::from)),
            (Builder::I16(b), C::I16(v)) => b.append_option(*v),
            (Builder::I32(b), C::I32(v)) => b.append_option(*v),
            (Builder::I64(b), C::I64(v)) => b.append_option(*v),
            (Builder::F32(b), C::F32(v)) => b.append_option(*v),
            (Builder::F64(b), C::F64(v)) => b.append_option(*v),
            (Builder::Decimal(b, precision, scale), C::Numeric(v)) => {
                if let Some(v) = v {
                    if i16::from(v.scale()) != i16::from(*scale)
                        || v.value().unsigned_abs() >= 10u128.pow(u32::from(*precision))
                    {
                        return Err(format!("{v} is not a decimal({precision},{scale})"));
                    }
                }
                b.append_option(v.map(|v| v.value()));
            }
            (Builder::Text(b, strip), C::String(v)) => {
                b.append_option(v.as_deref().map(
                    |s| {
                        if *strip {
                            s.trim_end_matches(' ')
                        } else {
                            s
                        }
                    },
                ))
            }
            (Builder::Text(b, _), C::Guid(v)) => match v {
                // SQL Server's own text form is upper case.
                Some(v) => b.append_value(format!("{:X}", v.hyphenated())),
                None => b.append_null(),
            },
            (Builder::Text(b, _), C::Xml(v)) => {
                b.append_option(v.as_deref().map(|v| v.as_ref()));
            }
            (Builder::Binary(b), C::Binary(v)) => b.append_option(v.as_deref()),
            (Builder::Date(b), C::Date(v)) => {
                b.append_option(v.map(|d| (i64::from(d.days()) - DAYS_0001_TO_1970) as i32));
            }
            (Builder::Timestamp(b, _), value) => {
                let micros = match value {
                    C::DateTime(v) => v.map(datetime_micros),
                    C::SmallDateTime(v) => v.map(smalldatetime_micros),
                    C::DateTime2(v) => v.map(datetime2_micros).transpose()?,
                    // On the wire the date and time are in UTC; the offset
                    // is only for display.
                    C::DateTimeOffset(v) => {
                        v.map(|v| datetime2_micros(v.datetime2())).transpose()?
                    }
                    other => return Err(unexpected(other)),
                };
                b.append_option(micros);
            }
            (_, other) => return Err(unexpected(other)),
        }
        Ok(())
    }
}

fn unexpected(value: &ColumnData<'_>) -> String {
    format!("SQL Server sent a value of another type: {value:?}")
        .chars()
        .take(120)
        .collect()
}

/// A tick is 1/300 s: 0, 3.33 and 6.67 ms, which SQL Server shows (and
/// Arneb reads) as 0, 3 and 7 ms.
fn datetime_micros(v: DateTime) -> i64 {
    let millis = (i64::from(v.seconds_fragments()) * 10 + 1) / 3;
    (i64::from(v.days()) - DAYS_1900_TO_1970) * MICROS_PER_DAY + millis * 1_000
}

/// `smalldatetime` counts minutes, whatever the driver calls them.
fn smalldatetime_micros(v: SmallDateTime) -> i64 {
    (i64::from(v.days()) - DAYS_1900_TO_1970) * MICROS_PER_DAY
        + i64::from(v.seconds_fragments()) * 60_000_000
}

fn datetime2_micros(v: DateTime2) -> Result<i64, String> {
    let time = v.time();
    let increments = time.increments() as i64;
    let micros = match time.scale() {
        scale @ 0..=6 => increments * 10i64.pow(6 - u32::from(scale)),
        // Cut, not rounded: rounding would move 9999-12-31 23:59:59.9999999,
        // the open end of a temporal table's period, into the year 10000.
        7 => increments / 10,
        scale => return Err(format!("unexpected datetime2 scale {scale}")),
    };
    Ok((i64::from(v.date().days()) - DAYS_0001_TO_1970) * MICROS_PER_DAY + micros)
}

/// Accumulates rows into Arrow builders.
pub(crate) struct RowDecoder {
    schema: SchemaRef,
    targets: Vec<(String, Target)>,
    builders: Vec<Builder>,
    capacity: usize,
    rows: usize,
}

impl RowDecoder {
    /// A decoder producing batches of `schema`, one builder per target. With
    /// no columns it only counts rows (the remote select list is a
    /// placeholder).
    pub(crate) fn new(schema: SchemaRef, targets: Vec<(String, Target)>, capacity: usize) -> Self {
        let mut decoder = Self {
            schema,
            targets,
            builders: Vec::new(),
            capacity,
            rows: 0,
        };
        decoder.restart();
        decoder
    }

    fn restart(&mut self) {
        self.builders = self
            .targets
            .iter()
            .map(|(_, t)| Builder::new(t, self.capacity))
            .collect();
        self.rows = 0;
    }

    /// Rows buffered since the last batch.
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Append one row's values.
    pub(crate) fn push(&mut self, row: &Row) -> Result<(), String> {
        if !self.targets.is_empty() {
            if row.len() != self.targets.len() {
                return Err(format!(
                    "row has {} values, expected {}",
                    row.len(),
                    self.targets.len()
                ));
            }
            for (((_, value), builder), (name, _)) in
                row.cells().zip(&mut self.builders).zip(&self.targets)
            {
                builder
                    .append(value)
                    .map_err(|e| format!("column '{name}': {e}"))?;
            }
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
        let rows = self.rows;
        self.restart();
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
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Decimal128Type, TimestampMicrosecondType};
    use tiberius::numeric::Numeric;
    use tiberius::time::{Date, Time};

    use super::*;

    fn decode(target: Target, values: Vec<ColumnData<'static>>) -> Result<ArrayRef, String> {
        let mut builder = Builder::new(&target, 4);
        for value in &values {
            builder.append(value)?;
        }
        builder.finish()
    }

    fn micros(values: Vec<ColumnData<'static>>) -> Vec<i64> {
        decode(Target::Timestamp { timezone: None }, values)
            .unwrap()
            .as_primitive::<TimestampMicrosecondType>()
            .values()
            .to_vec()
    }

    #[test]
    fn datetime_ticks_are_the_milliseconds_the_server_shows() {
        let tick = |days, n| ColumnData::DateTime(Some(DateTime::new(days, n)));
        assert_eq!(
            micros(vec![
                tick(25_567, 0),
                tick(25_567, 1),
                tick(25_567, 2),
                tick(25_567, 3),
                tick(25_566, 300 * 86_400 - 1),
            ]),
            [0, 3_000, 7_000, 10_000, -3_000]
        );
        assert_eq!(
            micros(vec![ColumnData::SmallDateTime(Some(SmallDateTime::new(
                25_567, 61
            )))]),
            [3_660_000_000]
        );
    }

    #[test]
    fn the_seventh_digit_is_cut() {
        let at = |days, increments, scale| {
            ColumnData::DateTime2(Some(DateTime2::new(
                Date::new(days),
                Time::new(increments, scale),
            )))
        };
        let last = 86_400 * 10_000_000 - 1;
        assert_eq!(
            micros(vec![
                at(719_162, 19, 7),
                at(719_162, 5, 0),
                at(719_161, last, 7),
                at(3_652_058, last, 7),
            ]),
            [1, 5_000_000, -1, 253_402_300_799_999_999]
        );
    }

    #[test]
    fn decimals_keep_their_scale() {
        let target = Target::Decimal {
            precision: 5,
            scale: 2,
        };
        let value = |v, s| ColumnData::Numeric(Some(Numeric::new_with_scale(v, s)));
        let array = decode(target.clone(), vec![value(-12_345, 2)]).unwrap();
        assert_eq!(array.as_primitive::<Decimal128Type>().value(0), -12_345);
        assert!(decode(target.clone(), vec![value(1, 3)]).is_err());
        assert!(decode(target, vec![value(100_000, 2)]).is_err());
    }

    #[test]
    fn nulls_padding_and_mismatches() {
        let text = |s: &'static str| ColumnData::String(Some(s.into()));
        let array = decode(
            Target::Char,
            vec![text("ab  "), ColumnData::String(None), text("  ")],
        )
        .unwrap();
        let array = array.as_string::<i32>();
        assert_eq!((array.value(0), array.value(2)), ("ab", ""));
        assert!(array.is_null(1));
        let array = decode(Target::Text, vec![text("ab  ")]).unwrap();
        assert_eq!(array.as_string::<i32>().value(0), "ab  ");
        assert!(decode(Target::Int32, vec![text("1")]).is_err());
    }

    #[test]
    fn unsupported_types_name_the_column() {
        let e = Target::for_column("t", "!time", &DataType::Utf8).unwrap_err();
        assert_eq!(e, "column 't' has unsupported SQL Server type 'time'");
    }
}
