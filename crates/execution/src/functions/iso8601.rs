//! `to_iso8601` and `from_iso8601_date`.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::{Array, ArrayRef, AsArray, Date32Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Date32Type, Int64Type, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDate, Timelike, Weekday};

use super::args::{check_arity, invalid, out_of_domain, utf8};
use super::registry::ScalarFunction;

pub(super) fn iso8601_functions() -> Vec<Arc<dyn ScalarFunction>> {
    vec![Arc::new(ToIso8601), Arc::new(FromIso8601Date)]
}

/// `to_iso8601(date | timestamp) -> varchar`. A timestamp is written with
/// all digits of its type, six for `TIMESTAMP(6)`.
#[derive(Debug)]
struct ToIso8601;

impl ScalarFunction for ToIso8601 {
    fn name(&self) -> &str {
        "TO_ISO8601"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Utf8)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let out: StringArray = match args[0].data_type() {
            ArrowDataType::Null => StringArray::new_null(args[0].len()),
            ArrowDataType::Date32 => args[0]
                .as_primitive::<Date32Type>()
                .iter()
                .map(|days| days.map(|days| instant(days.into(), 86_400, 0)).transpose())
                .map(|at| Ok(at?.map(|at| date(&at))))
                .collect::<Result<_, ExecutionError>>()?,
            ArrowDataType::Timestamp(unit, zone) => {
                let (per_second, digits) = match unit {
                    TimeUnit::Second => (1, 0),
                    TimeUnit::Millisecond => (1_000, 3),
                    TimeUnit::Microsecond => (1_000_000, 6),
                    TimeUnit::Nanosecond => (1_000_000_000, 9),
                };
                // Timestamps with a zone hold UTC.
                let zone = if zone.is_some() { "Z" } else { "" };
                let ticks = arrow::compute::cast(&args[0], &ArrowDataType::Int64)?;
                ticks
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|ticks| {
                        let Some(ticks) = ticks else { return Ok(None) };
                        let nanos = ticks.rem_euclid(per_second) * (1_000_000_000 / per_second);
                        let at = instant(ticks.div_euclid(per_second), 1, nanos as u32)?;
                        Ok(Some(format!("{}T{}{zone}", date(&at), time(&at, digits))))
                    })
                    .collect::<Result<_, ExecutionError>>()?
            }
            other => {
                return Err(invalid(format!(
                    "to_iso8601 takes a date or timestamp, not {other}"
                )))
            }
        };
        Ok(Arc::new(out))
    }
}

/// `count` times `seconds` and `nanos` after 1970.
fn instant(count: i64, seconds: i64, nanos: u32) -> Result<DateTime<chrono::Utc>, ExecutionError> {
    DateTime::from_timestamp(count * seconds, nanos)
        .ok_or_else(|| out_of_domain("to_iso8601", "the year is out of range"))
}

fn date(at: &DateTime<chrono::Utc>) -> String {
    let (sign, year) = (if at.year() < 0 { "-" } else { "" }, at.year().abs());
    format!("{sign}{year:04}-{:02}-{:02}", at.month(), at.day())
}

fn time(at: &DateTime<chrono::Utc>, digits: usize) -> String {
    let seconds = format!("{:02}:{:02}:{:02}", at.hour(), at.minute(), at.second());
    if digits == 0 {
        return seconds;
    }
    let fraction = format!("{:09}", at.nanosecond());
    format!("{seconds}.{}", &fraction[..digits])
}

/// `from_iso8601_date(string) -> date`. Takes calendar dates, week dates
/// (`2020-W10-3`) and ordinal dates (`2020-123`). What is left out is 1.
#[derive(Debug)]
struct FromIso8601Date;

impl ScalarFunction for FromIso8601Date {
    fn name(&self) -> &str {
        "FROM_ISO8601_DATE"
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, ExecutionError> {
        Ok(DataType::Date32)
    }

    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
        check_arity(self.name(), args, 1, 1)?;
        let out = utf8(&args[0], self.name())?
            .iter()
            .map(|text| {
                let Some(text) = text else { return Ok(None) };
                let date = parse_date(text).ok_or_else(|| {
                    out_of_domain(self.name(), format!("not an ISO 8601 date: {text}"))
                })?;
                Ok(Some(Date32Type::from_naive_date(date)))
            })
            .collect::<Result<Date32Array, ExecutionError>>()?;
        Ok(Arc::new(out))
    }
}

fn parse_date(text: &str) -> Option<NaiveDate> {
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (year, rest) = match unsigned.split_once('-') {
        Some((year, rest)) => (year, Some(rest)),
        None => (unsigned, None),
    };
    let year = i32::try_from(number(year, 9)?).ok()?;
    let year = if text.starts_with('-') { -year } else { year };
    let Some(rest) = rest else {
        return NaiveDate::from_ymd_opt(year, 1, 1);
    };
    if let Some(week) = rest.strip_prefix(['W', 'w']) {
        let (week, day) = week.split_once('-').unwrap_or((week, "1"));
        let day = number(day, 1)?.checked_sub(1)?;
        let day = Weekday::try_from(u8::try_from(day).ok()?).ok()?;
        return NaiveDate::from_isoywd_opt(year, number(week, 2)?, day);
    }
    if rest.len() == 3 {
        if let Some(day) = number(rest, 3) {
            return NaiveDate::from_yo_opt(year, day);
        }
    }
    let (month, day) = rest.split_once('-').unwrap_or((rest, "1"));
    NaiveDate::from_ymd_opt(year, number(month, 2)?, number(day, 2)?)
}

/// A number of 1 to `digits` digits.
fn number(text: &str, digits: usize) -> Option<u32> {
    let valid = (1..=digits).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_digit());
    valid.then(|| text.parse().ok())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_are_read_as_in_trino() {
        for (text, expected) in [
            ("2020-05-11", "2020-05-11"),
            ("2020-1-2", "2020-01-02"),
            ("2020-05", "2020-05-01"),
            ("2020-12", "2020-12-01"),
            ("2020", "2020-01-01"),
            ("2020-123", "2020-05-02"),
            ("2020-366", "2020-12-31"),
            ("2020-W10", "2020-03-02"),
            ("2020-w10-3", "2020-03-04"),
            ("2020-W1", "2019-12-30"),
            ("+2020-01-01", "2020-01-01"),
            ("-0005-01-02", "-0005-01-02"),
        ] {
            let date = parse_date(text).map(|d| d.to_string());
            assert_eq!(date.as_deref(), Some(expected), "{text}");
        }
        for bad in [
            "",
            "T",
            "-",
            "20200511",
            "2020-13",
            "2020-02-30",
            "2021-366",
            "2021-W53",
            "2020-0123",
            "2020-W01-8",
            "2020-W01-0",
            "2020-W10-",
            "2020-05-",
            "2020-01-011",
            "2020-01-01 ",
            "2020-05-11T01:00",
        ] {
            assert_eq!(parse_date(bad), None, "{bad}");
        }
    }
}
