//! Which data files a scan's filters rule out, from what the log says about
//! them: partition values and column statistics.

use arneb_common::types::{DataType, ScalarValue, TimeUnit};
use arneb_execution::{no_row_passes, ConstantColumns, ScanContext, ValueRange};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime};
use serde_json::Value;

use crate::schema::{partition_value, DeltaColumn, Place};
use crate::snapshot::DataFile;

/// Whether no row of `file` passes the filters and dynamic filter domains of
/// `ctx`.
pub(crate) fn rule_out(file: &DataFile, columns: &[DeltaColumn], ctx: &ScanContext) -> bool {
    if ctx.filters.is_empty()
        && ctx.skip_filters.is_empty()
        && ctx.dynamic_filter_domains.is_empty()
    {
        return false;
    }
    partition_rules_out(file, columns, ctx) || stats_rule_out(file, columns, ctx)
}

fn partition_rules_out(file: &DataFile, columns: &[DeltaColumn], ctx: &ScanContext) -> bool {
    let values = columns.iter().enumerate().filter_map(|(i, column)| {
        let Place::Partition(name, data_type) = &column.place else {
            return None;
        };
        // A bad value is an error only for a query that reads the column.
        let value = file.partition_values.get(name).map(String::as_str);
        Some((i, partition_value(value, data_type).ok()?))
    });
    ConstantColumns::at(values.collect()).is_some_and(|values| values.rule_out(ctx))
}

fn stats_rule_out(file: &DataFile, columns: &[DeltaColumn], ctx: &ScanContext) -> bool {
    let stats = file.stats.as_deref();
    let Some(stats) = stats.and_then(|s| serde_json::from_str::<Value>(s).ok()) else {
        return false;
    };
    no_row_passes(ctx, &|index| {
        let column = columns.get(index)?;
        // The log's partition value counts, whatever a file has. Statistics
        // of an array, map or struct are about the values inside.
        (!matches!(column.place, Place::Partition(..)) && column.nested.is_none())
            .then(|| range(&stats, &column.physical_name, &column.info.data_type))
    })
}

/// The values the column `name` can have in a file with the statistics
/// `stats`. They are of the file before its deletion vector, whose rows can
/// only make the range narrower.
fn range(stats: &Value, name: &str, data_type: &DataType) -> ValueRange {
    let nulls = stats["nullCount"][name].as_u64();
    ValueRange {
        all_null: nulls.is_some() && nulls == stats["numRecords"].as_u64(),
        no_nulls: nulls == Some(0),
        lower: bound(&stats["minValues"][name], data_type, false),
        upper: bound(&stats["maxValues"][name], data_type, true),
    }
}

/// A bound of a column whose type is now `data_type`; the file may have a
/// narrower one. `None` when it cannot be relied on.
fn bound(value: &Value, data_type: &DataType, upper: bool) -> Option<ScalarValue> {
    Some(match data_type {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => {
            ScalarValue::Int32(value.as_i64()?.try_into().ok()?)
        }
        DataType::Int64 => ScalarValue::Int64(value.as_i64()?),
        DataType::Decimal128 { precision, scale } => ScalarValue::Decimal128 {
            value: decimal(value, *precision, *scale)?,
            precision: *precision,
            scale: *scale,
        },
        DataType::Date32 => {
            let days = value.as_str()?.parse::<NaiveDate>().ok()? - NaiveDate::default();
            ScalarValue::Date32(days.num_days().try_into().ok()?)
        }
        DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone,
        } => {
            let micros = micros(value.as_str()?, timezone.is_some())?;
            // Writers cut them to milliseconds, which moves an upper bound
            // below the value, and before 1970 a lower one may move up.
            let margin = if upper { 1_000 } else { -1_000 };
            ScalarValue::Timestamp {
                value: micros.checked_add(margin)?,
                unit: TimeUnit::Microsecond,
                timezone: timezone.clone(),
            }
        }
        DataType::Utf8 => {
            let text = value.as_str()?;
            (!upper || is_upper_bound(text)).then(|| ScalarValue::Utf8(text.to_string()))?
        }
        // Whether a file has NaN is not recorded, and delta-rs leaves it out
        // of the bounds, while it takes part in comparisons. The other types
        // have no bounds.
        _ => return None,
    })
}

/// Whether no string in the file is greater than `text`. Spark cuts long
/// ones, to 32 characters by default, and appends a character that is
/// greatest, but was U+FFFD in versions that forgot about those above it.
fn is_upper_bound(text: &str) -> bool {
    text.chars().count() < 32 && !text.ends_with('\u{FFFD}')
}

/// A decimal as its unscaled value. Writers may put it through a double,
/// which 15 digits survive.
fn decimal(value: &Value, precision: u8, scale: i8) -> Option<i128> {
    let scale = usize::try_from(scale).ok()?;
    if precision > 15 {
        return None;
    }
    let text = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => return None,
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let fraction = fraction.trim_end_matches('0');
    if fraction.len() > scale {
        return None;
    }
    format!("{whole}{fraction:0<scale$}").parse().ok()
}

/// A timestamp in microseconds since 1970. One of a type with a zone says
/// its offset, and one of a type without does not.
fn micros(text: &str, zoned: bool) -> Option<i64> {
    if zoned {
        return Some(DateTime::parse_from_rfc3339(text).ok()?.timestamp_micros());
    }
    let date_time = match text.parse::<NaiveDateTime>() {
        Ok(date_time) => date_time,
        // Of a column that was a date when the file was written.
        Err(_) => text.parse::<NaiveDate>().ok()?.and_time(NaiveTime::MIN),
    };
    Some(date_time.and_utc().timestamp_micros())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn bounds(value: Value, data_type: DataType) -> [Option<ScalarValue>; 2] {
        [false, true].map(|upper| bound(&value, &data_type, upper))
    }

    #[test]
    fn strings_that_were_cut_are_no_upper_bound() {
        let text = |s: &str| Some(ScalarValue::Utf8(s.to_string()));
        assert_eq!(
            bounds(json!("abc"), DataType::Utf8),
            [text("abc"), text("abc")]
        );
        for cut in ["x".repeat(32), "abc\u{FFFD}".to_string()] {
            assert_eq!(bounds(json!(cut), DataType::Utf8), [text(&cut), None]);
        }
    }

    #[test]
    fn timestamps_allow_for_lost_digits() {
        let of = |text: &str, timezone: Option<&str>| {
            let data_type = DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: timezone.map(str::to_string),
            };
            bounds(json!(text), data_type).map(|b| match b {
                Some(ScalarValue::Timestamp { value, .. }) => Some(value),
                None => None,
                other => panic!("{other:?}"),
            })
        };
        let around = |v: i64| [Some(v - 1_000), Some(v + 1_000)];
        let utc = Some("UTC");
        assert_eq!(of("1970-01-01T00:00:01.123Z", utc), around(1_123_000));
        assert_eq!(of("1970-01-01T01:00:00.000+01:00", utc), around(0));
        assert_eq!(of("1969-12-31T23:59:59.999", None), around(-1_000));
        assert_eq!(of("1970-01-02", None), around(86_400_000_000));
        // The zone is not known, or not expected.
        assert_eq!(of("1970-01-01T00:00:01.123", utc), [None, None]);
        assert_eq!(of("1970-01-01T00:00:01.123Z", None), [None, None]);
    }

    #[test]
    fn decimals_are_exact_or_unknown() {
        assert_eq!(decimal(&json!(12.34), 9, 2), Some(1234));
        assert_eq!(decimal(&json!(-0.5), 9, 2), Some(-50));
        assert_eq!(decimal(&json!(7), 9, 2), Some(700));
        assert_eq!(decimal(&json!("12.340"), 9, 2), Some(1234));
        assert_eq!(decimal(&json!(12.345), 9, 2), None);
        assert_eq!(decimal(&json!(1e-7), 9, 8), None);
        assert_eq!(decimal(&json!(1234567890.0123456), 38, 10), None);
    }

    #[test]
    fn other_values_are_unknown() {
        let none = [None, None];
        assert_eq!(bounds(json!(1.5), DataType::Float64), none);
        assert_eq!(bounds(json!("NaN"), DataType::Float32), none);
        assert_eq!(bounds(json!(3_000_000_000i64), DataType::Int32), none);
        assert_eq!(bounds(json!("1"), DataType::Int64), none);
        assert_eq!(bounds(Value::Null, DataType::Utf8), none);
        assert_eq!(
            range(&json!([]), "c", &DataType::Int32),
            ValueRange::default()
        );
    }

    #[test]
    fn null_counts() {
        let of = |nulls: u64| {
            let stats = json!({"numRecords": 3, "nullCount": {"c": nulls}});
            let range = range(&stats, "c", &DataType::Int32);
            (range.all_null, range.no_nulls)
        };
        assert_eq!(
            [of(0), of(1), of(3)],
            [(false, true), (false, false), (true, false)]
        );
    }
}
