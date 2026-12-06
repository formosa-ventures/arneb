//! Arrow values as Python objects, for `fetchone` / `fetchall`: `int`,
//! `float`, `str`, `bytes`, `bool`, `decimal.Decimal`, `datetime.date`,
//! `datetime.datetime` (aware when the column has a time zone),
//! `datetime.time`, `datetime.timedelta`, `list` and `dict`. Python's
//! datetime holds microseconds, so nanoseconds are truncated.

use std::collections::HashMap;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    ArrowNativeType, DataType, Date32Type, Date64Type, DurationMicrosecondType,
    DurationMillisecondType, DurationNanosecondType, DurationSecondType, Float16Type, Float32Type,
    Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, Time32MillisecondType,
    Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use pyo3::prelude::*;
use pyo3::types::{IntoPyDict, PyBytes, PyDict, PyList, PyTuple};

/// Python classes the conversion uses, imported once per fetch.
pub(crate) struct Converter<'py> {
    py: Python<'py>,
    date: Bound<'py, PyAny>,
    datetime: Bound<'py, PyAny>,
    time: Bound<'py, PyAny>,
    timedelta: Bound<'py, PyAny>,
    timezone: Bound<'py, PyAny>,
    decimal: Bound<'py, PyAny>,
    /// Time zones by name, as `tzinfo` objects.
    zones: HashMap<String, Bound<'py, PyAny>>,
}

impl<'py> Converter<'py> {
    pub(crate) fn new(py: Python<'py>) -> PyResult<Self> {
        let datetime = py.import("datetime")?;
        Ok(Self {
            py,
            date: datetime.getattr("date")?,
            datetime: datetime.getattr("datetime")?,
            time: datetime.getattr("time")?,
            timedelta: datetime.getattr("timedelta")?,
            timezone: datetime.getattr("timezone")?,
            decimal: py.import("decimal")?.getattr("Decimal")?,
            zones: HashMap::new(),
        })
    }

    /// Row `row` of `columns`, as a tuple.
    pub(crate) fn row(
        &mut self,
        columns: &[ArrayRef],
        row: usize,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let cells = columns
            .iter()
            .map(|c| self.cell(c.as_ref(), row))
            .collect::<PyResult<Vec<_>>>()?;
        PyTuple::new(self.py, cells)
    }

    fn zone(&mut self, name: &str) -> PyResult<Bound<'py, PyAny>> {
        if let Some(zone) = self.zones.get(name) {
            return Ok(zone.clone());
        }
        let zone = if name.eq_ignore_ascii_case("utc") || name == "Z" {
            self.timezone.getattr("utc")?
        } else if let Some(minutes) = fixed_offset_minutes(name) {
            let delta = self
                .timedelta
                .call((), Some(&[("minutes", minutes)].into_py_dict(self.py)?))?;
            self.timezone.call1((delta,))?
        } else {
            self.py
                .import("zoneinfo")?
                .getattr("ZoneInfo")?
                .call1((name,))?
        };
        self.zones.insert(name.to_string(), zone.clone());
        Ok(zone)
    }

    fn date(&self, d: NaiveDate) -> PyResult<Bound<'py, PyAny>> {
        self.date.call1((d.year(), d.month(), d.day()))
    }

    fn time(&self, t: NaiveTime) -> PyResult<Bound<'py, PyAny>> {
        self.time.call1((
            t.hour(),
            t.minute(),
            t.second(),
            t.nanosecond().min(999_999_999) / 1000,
        ))
    }

    fn datetime(&mut self, dt: NaiveDateTime, tz: Option<&str>) -> PyResult<Bound<'py, PyAny>> {
        let micros = dt.nanosecond().min(999_999_999) / 1000;
        let args = (
            dt.year(),
            dt.month(),
            dt.day(),
            dt.hour(),
            dt.minute(),
            dt.second(),
            micros,
        );
        let Some(tz) = tz else {
            return self.datetime.call1(args);
        };
        // Arrow holds the UTC instant: label it UTC, then show it in the
        // column's zone.
        let utc = self.timezone.getattr("utc")?;
        let kwargs = [("tzinfo", utc)].into_py_dict(self.py)?;
        let instant = self.datetime.call(args, Some(&kwargs))?;
        let zone = self.zone(tz)?;
        instant.call_method1("astimezone", (zone,))
    }

    fn timedelta(&self, micros: i64) -> PyResult<Bound<'py, PyAny>> {
        let kwargs = [("microseconds", micros)].into_py_dict(self.py)?;
        self.timedelta.call((), Some(&kwargs))
    }

    /// The value at `row` of `array` as a Python object.
    pub(crate) fn cell(&mut self, array: &dyn Array, row: usize) -> PyResult<Bound<'py, PyAny>> {
        let py = self.py;
        if array.is_null(row) {
            return Ok(py.None().into_bound(py));
        }
        macro_rules! prim {
            ($t:ty) => {
                array
                    .as_primitive::<$t>()
                    .value(row)
                    .into_pyobject(py)?
                    .into_any()
            };
        }
        let value = match array.data_type() {
            DataType::Null => py.None().into_bound(py),
            DataType::Boolean => array
                .as_boolean()
                .value(row)
                .into_pyobject(py)?
                .to_owned()
                .into_any(),
            DataType::Int8 => prim!(Int8Type),
            DataType::Int16 => prim!(Int16Type),
            DataType::Int32 => prim!(Int32Type),
            DataType::Int64 => prim!(Int64Type),
            DataType::UInt8 => prim!(UInt8Type),
            DataType::UInt16 => prim!(UInt16Type),
            DataType::UInt32 => prim!(UInt32Type),
            DataType::UInt64 => prim!(UInt64Type),
            DataType::Float16 => f32::from(array.as_primitive::<Float16Type>().value(row))
                .into_pyobject(py)?
                .into_any(),
            DataType::Float32 => prim!(Float32Type),
            DataType::Float64 => prim!(Float64Type),
            DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..) => {
                let text = format_cell(array, row)?;
                self.decimal.call1((text,))?
            }
            DataType::Utf8 => array
                .as_string::<i32>()
                .value(row)
                .into_pyobject(py)?
                .into_any(),
            DataType::LargeUtf8 => array
                .as_string::<i64>()
                .value(row)
                .into_pyobject(py)?
                .into_any(),
            DataType::Utf8View => array
                .as_string_view()
                .value(row)
                .into_pyobject(py)?
                .into_any(),
            DataType::Binary => PyBytes::new(py, array.as_binary::<i32>().value(row)).into_any(),
            DataType::LargeBinary => {
                PyBytes::new(py, array.as_binary::<i64>().value(row)).into_any()
            }
            DataType::BinaryView => PyBytes::new(py, array.as_binary_view().value(row)).into_any(),
            DataType::FixedSizeBinary(_) => {
                PyBytes::new(py, array.as_fixed_size_binary().value(row)).into_any()
            }
            DataType::Date32 => match array.as_primitive::<Date32Type>().value_as_date(row) {
                Some(d) => self.date(d)?,
                None => format_cell(array, row)?.into_pyobject(py)?.into_any(),
            },
            DataType::Date64 => match array.as_primitive::<Date64Type>().value_as_date(row) {
                Some(d) => self.date(d)?,
                None => format_cell(array, row)?.into_pyobject(py)?.into_any(),
            },
            DataType::Time32(unit) | DataType::Time64(unit) => {
                let t = match unit {
                    TimeUnit::Second => array.as_primitive::<Time32SecondType>().value_as_time(row),
                    TimeUnit::Millisecond => array
                        .as_primitive::<Time32MillisecondType>()
                        .value_as_time(row),
                    TimeUnit::Microsecond => array
                        .as_primitive::<Time64MicrosecondType>()
                        .value_as_time(row),
                    TimeUnit::Nanosecond => array
                        .as_primitive::<Time64NanosecondType>()
                        .value_as_time(row),
                };
                match t {
                    Some(t) => self.time(t)?,
                    None => format_cell(array, row)?.into_pyobject(py)?.into_any(),
                }
            }
            DataType::Timestamp(unit, tz) => {
                let dt = match unit {
                    TimeUnit::Second => array
                        .as_primitive::<TimestampSecondType>()
                        .value_as_datetime(row),
                    TimeUnit::Millisecond => array
                        .as_primitive::<TimestampMillisecondType>()
                        .value_as_datetime(row),
                    TimeUnit::Microsecond => array
                        .as_primitive::<TimestampMicrosecondType>()
                        .value_as_datetime(row),
                    TimeUnit::Nanosecond => array
                        .as_primitive::<TimestampNanosecondType>()
                        .value_as_datetime(row),
                };
                match dt {
                    Some(dt) => self.datetime(dt, tz.as_deref())?,
                    None => format_cell(array, row)?.into_pyobject(py)?.into_any(),
                }
            }
            DataType::Duration(unit) => {
                let micros = match unit {
                    TimeUnit::Second => array
                        .as_primitive::<DurationSecondType>()
                        .value(row)
                        .saturating_mul(1_000_000),
                    TimeUnit::Millisecond => array
                        .as_primitive::<DurationMillisecondType>()
                        .value(row)
                        .saturating_mul(1000),
                    TimeUnit::Microsecond => {
                        array.as_primitive::<DurationMicrosecondType>().value(row)
                    }
                    TimeUnit::Nanosecond => {
                        array.as_primitive::<DurationNanosecondType>().value(row) / 1000
                    }
                };
                self.timedelta(micros)?
            }
            DataType::List(_) => self.list(array.as_list::<i32>().value(row).as_ref())?,
            DataType::LargeList(_) => self.list(array.as_list::<i64>().value(row).as_ref())?,
            DataType::FixedSizeList(..) => {
                self.list(array.as_fixed_size_list().value(row).as_ref())?
            }
            DataType::Struct(fields) => {
                let s = array.as_struct();
                let dict = PyDict::new(py);
                for (i, field) in fields.iter().enumerate() {
                    dict.set_item(field.name(), self.cell(s.column(i).as_ref(), row)?)?;
                }
                dict.into_any()
            }
            DataType::Map(..) => {
                let entries = array.as_map().value(row);
                let dict = PyDict::new(py);
                for i in 0..entries.len() {
                    let key = self.cell(entries.column(0).as_ref(), i)?;
                    let value = self.cell(entries.column(1).as_ref(), i)?;
                    dict.set_item(key, value)?;
                }
                dict.into_any()
            }
            DataType::Dictionary(..) => {
                let dict = array.as_any_dictionary();
                match dictionary_key(dict.keys(), row) {
                    Some(key) => self.cell(dict.values().as_ref(), key)?,
                    None => format_cell(array, row)?.into_pyobject(py)?.into_any(),
                }
            }
            // Intervals, unions, ...: the value as text.
            _ => format_cell(array, row)?.into_pyobject(py)?.into_any(),
        };
        Ok(value)
    }

    fn list(&mut self, values: &dyn Array) -> PyResult<Bound<'py, PyAny>> {
        let items = (0..values.len())
            .map(|i| self.cell(values, i))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(PyList::new(self.py, items)?.into_any())
    }
}

/// The values index of row `row` of a dictionary's `keys`, read in place
/// (`normalized_keys()` would copy every key of the array for each cell).
fn dictionary_key(keys: &dyn Array, row: usize) -> Option<usize> {
    macro_rules! key {
        ($t:ty) => {
            keys.as_primitive::<$t>().value(row).as_usize()
        };
    }
    Some(match keys.data_type() {
        DataType::Int8 => key!(Int8Type),
        DataType::Int16 => key!(Int16Type),
        DataType::Int32 => key!(Int32Type),
        DataType::Int64 => key!(Int64Type),
        DataType::UInt8 => key!(UInt8Type),
        DataType::UInt16 => key!(UInt16Type),
        DataType::UInt32 => key!(UInt32Type),
        DataType::UInt64 => key!(UInt64Type),
        _ => return None,
    })
}

/// `+08:00`, `-0530`, `+08` as minutes east of UTC.
fn fixed_offset_minutes(tz: &str) -> Option<i64> {
    let sign = match tz.chars().next()? {
        '+' => 1,
        '-' => -1,
        _ => return None,
    };
    let digits: String = tz[1..].chars().filter(|c| c.is_ascii_digit()).collect();
    let (h, m) = match digits.len() {
        2 => (digits.parse::<i64>().ok()?, 0),
        4 => (digits[..2].parse().ok()?, digits[2..].parse().ok()?),
        _ => return None,
    };
    Some(sign * (h * 60 + m))
}

fn format_cell(array: &dyn Array, row: usize) -> PyResult<String> {
    let formatter = ArrayFormatter::try_new(array, &FormatOptions::default())
        .map_err(|e| crate::errors::internal_error(e.to_string()))?;
    Ok(formatter.value(row).to_string())
}
