//! The driver's record batches → Arneb's.
//!
//! The driver decodes every type into Arrow but times, which are selected as
//! text ([`OracleDialect::select_expression`](crate::OracleDialect)), and
//! keeps the padding of `CHAR`.

use std::sync::Arc;

use arneb_common::types::ColumnInfo;
use arneb_execution::column_info_to_arrow_schema;
use arneb_rdbms::RemoteColumn;
use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as ArrowType, Field, Schema, SchemaRef};
use chrono::{NaiveDate, NaiveDateTime};

use crate::types::Kind;

/// What is done to a column of the driver's batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Keep,
    TrimPadding,
    ParseTime,
}

/// How the statement's columns are fetched and turned into Arneb's.
pub(crate) struct Decoder {
    /// The schema asked of the driver.
    pub(crate) requested: SchemaRef,
    /// The schema of the batches returned.
    pub(crate) schema: SchemaRef,
    steps: Vec<Step>,
}

impl Decoder {
    /// A decoder for the selected `columns`, or an error naming the one that
    /// cannot be read.
    pub(crate) fn new(columns: &[(&ColumnInfo, &RemoteColumn)]) -> Result<Self, String> {
        let infos: Vec<ColumnInfo> = columns.iter().map(|(info, _)| (*info).clone()).collect();
        let schema = column_info_to_arrow_schema(&infos);
        let mut steps = Vec::with_capacity(columns.len());
        let mut fields = Vec::with_capacity(columns.len());
        for ((info, remote), field) in columns.iter().zip(schema.fields()) {
            let step = match Kind::from_tag(&remote.remote_type) {
                Some(Kind::Unsupported(name)) => {
                    return Err(format!(
                        "column '{}' has unsupported Oracle type '{name}'",
                        info.name
                    ))
                }
                None => {
                    return Err(format!(
                        "column '{}' has unknown type tag '{}'",
                        info.name, remote.remote_type
                    ))
                }
                Some(Kind::Date | Kind::Timestamp { .. } | Kind::TimestampTz { .. }) => {
                    Step::ParseTime
                }
                Some(Kind::PaddedText) => Step::TrimPadding,
                Some(_) => Step::Keep,
            };
            let data_type = match step {
                Step::Keep => field.data_type().clone(),
                Step::TrimPadding | Step::ParseTime => ArrowType::Utf8,
            };
            fields.push(Field::new(&info.name, data_type, true));
            steps.push(step);
        }
        if columns.is_empty() {
            // The one column of `SELECT 1`, only counted.
            fields.push(Field::new("1", ArrowType::Int64, true));
        }
        Ok(Self {
            requested: Arc::new(Schema::new(fields)),
            schema,
            steps,
        })
    }

    /// Turns one batch of the driver into Arneb's.
    pub(crate) fn decode(&self, batch: &RecordBatch) -> Result<RecordBatch, String> {
        let mut arrays = Vec::with_capacity(self.steps.len());
        for (i, step) in self.steps.iter().enumerate() {
            let array = batch.column(i);
            let field = self.schema.field(i);
            arrays.push(match step {
                Step::Keep => array.clone(),
                Step::TrimPadding => trim_padding(array.as_string()),
                Step::ParseTime => parse_times(array.as_string(), field.data_type())
                    .map_err(|e| format!("column '{}': {e}", field.name()))?,
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.schema.clone(), arrays, &options)
            .map_err(|e| e.to_string())
    }
}

/// `CHAR` values without their padding, as Arneb stores CHAR.
fn trim_padding(values: &StringArray) -> ArrayRef {
    let trimmed = values.iter().map(|v| v.map(|s| s.trim_end_matches(' ')));
    Arc::new(trimmed.collect::<StringArray>())
}

fn parse_times(values: &StringArray, data_type: &ArrowType) -> Result<ArrayRef, String> {
    let ArrowType::Timestamp(_, timezone) = data_type else {
        return Err(format!("a time read as {data_type}"));
    };
    let mut micros = TimestampMicrosecondArray::builder(values.len());
    for value in values {
        micros.append_option(match value {
            None => None,
            Some(text) => Some(parse_time(text).ok_or_else(|| {
                format!("'{}' is not a date of the Gregorian calendar", text.trim())
            })?),
        });
    }
    Ok(Arc::new(
        micros.finish().with_timezone_opt(timezone.clone()),
    ))
}

/// Microseconds since 1970 of `SYYYY-MM-DD HH24:MI:SS[.FF9]`, where the sign
/// is a space or `-`. Digits after the sixth are cut. `None` for a date the
/// Gregorian calendar does not have, such as 1500-02-29.
fn parse_time(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    let number = |from: usize, to: usize| -> Option<u32> {
        bytes.get(from..to)?.iter().try_fold(0, |n, b| {
            b.is_ascii_digit().then(|| n * 10 + u32::from(b - b'0'))
        })
    };
    let separators = [(5, b'-'), (8, b'-'), (11, b' '), (14, b':'), (17, b':')];
    if separators.iter().any(|&(i, b)| bytes.get(i) != Some(&b)) {
        return None;
    }
    let year = number(1, 5)? as i32;
    let year = match bytes[0] {
        b' ' => year,
        // Oracle has no year 0: -1 is the year before 1.
        b'-' => 1 - year,
        _ => return None,
    };
    let micros = match &bytes[20..] {
        [] => 0,
        [b'.', fraction @ ..] if fraction.len() == 9 => number(21, 27)?,
        _ => return None,
    };
    let time: NaiveDateTime = NaiveDate::from_ymd_opt(year, number(6, 8)?, number(9, 11)?)?
        .and_hms_micro_opt(number(12, 14)?, number(15, 17)?, number(18, 20)?, micros)?;
    Some(time.and_utc().timestamp_micros())
}

/// Whether the column's values can be long: fewer rows are then fetched at a
/// time.
pub(crate) fn is_long(remote: &RemoteColumn) -> bool {
    matches!(
        Kind::from_tag(&remote.remote_type),
        Some(Kind::Clob | Kind::Blob)
    )
}

#[cfg(test)]
mod tests {
    use arneb_common::types::{DataType, TimeUnit};
    use arrow::array::Int64Array;
    use arrow::datatypes::TimestampMicrosecondType;

    use super::*;

    #[test]
    fn times() {
        for (text, micros) in [
            (" 1970-01-01 00:00:00", 0),
            (" 1970-01-01 00:00:01.000001999", 1_000_001),
            // Cut, not rounded, before 1970 too.
            (" 1969-12-31 23:59:59.999999999", -1),
            (" 9999-12-31 23:59:59", 253_402_300_799_000_000),
            (" 0001-01-01 00:00:00", -62_135_596_800_000_000),
            ("-0001-12-31 00:00:00", -62_135_683_200_000_000),
        ] {
            assert_eq!(parse_time(text), Some(micros), "{text}");
        }
        for text in [
            "",
            "1970-01-01 00:00:00",
            " 1500-02-29 00:00:00",
            " 1970-01-01 00:00:00.5",
            " 1970-01-01T00:00:00",
            " 19x0-01-01 00:00:00",
        ] {
            assert_eq!(parse_time(text), None, "{text}");
        }
        assert!(parse_time("-4712-01-01 00:00:00").is_some());
    }

    fn column(name: &str, data_type: DataType, kind: Kind) -> (ColumnInfo, RemoteColumn) {
        let info = ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        };
        let remote = RemoteColumn {
            name: name.into(),
            remote_type: kind.tag(),
        };
        (info, remote)
    }

    #[test]
    fn batches() {
        let utc = DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        };
        let code = column("code", DataType::Char(4), Kind::PaddedText);
        let at = column("at", utc, Kind::TimestampTz { precision: 6 });
        let decoder = Decoder::new(&[(&code.0, &code.1), (&at.0, &at.1)]).unwrap();
        let strings = |v: Vec<Option<&str>>| Arc::new(StringArray::from(v)) as ArrayRef;
        let batch = |at| {
            let codes = strings(vec![Some("ab  "), Some("    "), None]);
            RecordBatch::try_new(decoder.requested.clone(), vec![codes, strings(at)]).unwrap()
        };
        let out = decoder
            .decode(&batch(vec![Some(" 1970-01-01 00:00:01"), None, None]))
            .unwrap();
        let codes = out.column(0).as_string::<i32>();
        assert_eq!((codes.value(0), codes.value(1)), ("ab", ""));
        assert!(codes.is_null(2));
        let times = out.column(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!((times.value(0), times.is_null(1)), (1_000_000, true));
        let e = decoder
            .decode(&batch(vec![Some(" 1500-02-29 00:00:00"), None, None]))
            .unwrap_err();
        assert!(e.contains("'at'") && e.contains("1500-02-29"), "{e}");
    }

    #[test]
    fn no_columns_still_count_rows() {
        let decoder = Decoder::new(&[]).unwrap();
        let ones = Arc::new(Int64Array::from(vec![1, 1, 1]));
        let batch = RecordBatch::try_new(decoder.requested.clone(), vec![ones]).unwrap();
        let out = decoder.decode(&batch).unwrap();
        assert_eq!((out.num_columns(), out.num_rows()), (0, 3));
    }

    #[test]
    fn unsupported_types_name_the_column() {
        let c = column("doc", DataType::Utf8, Kind::Unsupported("JSON".into()));
        let e = Decoder::new(&[(&c.0, &c.1)]).err().unwrap();
        assert_eq!(e, "column 'doc' has unsupported Oracle type 'JSON'");
    }
}
