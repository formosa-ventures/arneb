//! Which rows of its partition each row's frame has, for the frames that
//! start or end elsewhere than the default one: `ROWS`, `GROUPS` and `RANGE
//! BETWEEN ... PRECEDING AND ... FOLLOWING`.

use std::cmp::Ordering;
use std::ops::Range;

use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_planner::WindowFunctionDef;
use arneb_sql_parser::ast::{IntervalUnit, RangeBound, RangeOffset, WindowFrame};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType as ArrowDataType, Date32Type, Decimal128Type, Float64Type, Int64Type, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};

use super::order_changes;
use crate::expression;
use crate::functions::add_months_days;

/// The rows of the frame of each row of `batch`, which holds whole
/// partitions, those at `partitions`. Both ends only move forward from one
/// row of a partition to the next. A frame without rows is an empty range
/// within the partition.
pub(super) fn frames(
    func: &WindowFunctionDef,
    batch: &RecordBatch,
    partitions: impl Iterator<Item = (usize, usize)>,
) -> Result<Vec<Range<usize>>, ExecutionError> {
    let mut frames = Vec::with_capacity(batch.num_rows());
    match func.frame {
        WindowFrame::RowsBetween { start, end } => {
            for (from, to) in partitions {
                frames.extend((from..to).map(|row| {
                    let clamp = |offset: i64| {
                        let row = (row as i64).saturating_add(offset);
                        row.clamp(from as i64, to as i64) as usize
                    };
                    start.map_or(from, clamp)..end.map_or(to, |end| clamp(end.saturating_add(1)))
                }));
            }
        }
        WindowFrame::GroupsBetween { start, end } => {
            let changed = order_changes(func, batch, &mut Vec::new())?;
            for (from, to) in partitions {
                // Where each group of peers starts, and where the last ends.
                let mut edges = vec![from];
                edges.extend((from + 1..to).filter(|&row| changed[row]));
                edges.push(to);
                let groups = edges.len() - 1;
                for group in 0..groups {
                    let edge = |offset: i64| {
                        let group = (group as i64).saturating_add(offset);
                        edges[group.clamp(0, groups as i64) as usize]
                    };
                    let frame =
                        start.map_or(from, edge)..end.map_or(to, |end| edge(end.saturating_add(1)));
                    let peers = edges[group + 1] - edges[group];
                    frames.extend(std::iter::repeat_n(frame, peers));
                }
            }
        }
        WindowFrame::RangeBetween { start, end } => {
            let [key] = func.order_by.as_slice() else {
                return Err(ExecutionError::InvalidOperation(format!(
                    "{} needs exactly one ORDER BY key",
                    func.frame
                )));
            };
            let changed = order_changes(func, batch, &mut Vec::new())?;
            let column = expression::evaluate(&key.expr, batch, None)?;
            let keys = Keys::new(&column, [start, end], key.asc)?;
            for (from, to) in partitions {
                // NULLs are together at one end, and have no distance to any
                // other key: their frames begin and end with them.
                let is_null = |row: &usize| column.is_null(*row);
                let nulls = (from..to).filter(is_null).count();
                let known = if nulls > 0 && column.is_null(from) {
                    from + nulls..to
                } else {
                    from..to - nulls
                };
                let mut peers = from;
                while peers < to {
                    let peers_end = (peers + 1..to).find(|&row| changed[row]).unwrap_or(to);
                    let first = match start {
                        RangeBound::Unbounded => from,
                        RangeBound::Offset(offset) if column.is_valid(peers) => {
                            let bound = keys.bound(peers, offset)?;
                            keys.partition_point(&known, |row| keys.compare(row, &bound).is_lt())
                        }
                        _ => peers,
                    };
                    let last = match end {
                        RangeBound::Unbounded => to,
                        RangeBound::Offset(offset) if column.is_valid(peers) => {
                            let bound = keys.bound(peers, offset)?;
                            keys.partition_point(&known, |row| keys.compare(row, &bound).is_le())
                        }
                        _ => peers_end,
                    };
                    frames.extend(std::iter::repeat_n(first..last, peers_end - peers));
                    peers = peers_end;
                }
            }
        }
        WindowFrame::Range | WindowFrame::Rows | WindowFrame::Partition => {
            return Err(ExecutionError::InvalidOperation(format!(
                "window frame {} has no rows of its own",
                func.frame
            )))
        }
    }
    Ok(frames)
}

/// The values of an ORDER BY key of a `RANGE` frame with offsets.
struct Keys {
    values: Values,
    ascending: bool,
}

enum Values {
    /// Integers, decimals, dates and timestamps, in units of `10^-scale`,
    /// days or parts of a second.
    Exact {
        values: Vec<i128>,
        unit: Unit,
    },
    Float(Vec<f64>),
}

#[derive(Clone, Copy)]
enum Unit {
    Number {
        scale: u32,
    },
    Day,
    /// So many to a second.
    Second(i128),
}

enum Key {
    Exact(i128),
    Float(f64),
}

fn out_of_range() -> ExecutionError {
    ExecutionError::Data {
        kind: DataErrorKind::NumericValueOutOfRange,
        message: "window frame: the ORDER BY key and the offset are out of range".to_string(),
    }
}

fn power_of_ten(exponent: u32) -> Result<i128, ExecutionError> {
    10i128.checked_pow(exponent).ok_or_else(out_of_range)
}

impl Keys {
    fn new(
        column: &ArrayRef,
        bounds: [RangeBound; 2],
        ascending: bool,
    ) -> Result<Self, ExecutionError> {
        use ArrowDataType as T;
        let cast = |to: &T| arrow::compute::cast(column, to);
        let wide = |values: &[i64]| values.iter().map(|&v| i128::from(v)).collect::<Vec<_>>();
        let values = match column.data_type() {
            T::Float32 | T::Float64 => {
                let column = cast(&T::Float64)?;
                let values = column.as_primitive::<Float64Type>().values();
                // As they are sorted: one zero and one NaN, above all others.
                Values::Float(
                    values
                        .iter()
                        .map(|&v| if v.is_nan() { f64::NAN } else { v + 0.0 })
                        .collect(),
                )
            }
            T::Date32 => Values::Exact {
                values: column
                    .as_primitive::<Date32Type>()
                    .values()
                    .iter()
                    .map(|&v| i128::from(v))
                    .collect(),
                unit: Unit::Day,
            },
            T::Timestamp(unit, _) => {
                let (values, second) = match unit {
                    TimeUnit::Second => (column.as_primitive::<TimestampSecondType>().values(), 1),
                    TimeUnit::Millisecond => {
                        let column = column.as_primitive::<TimestampMillisecondType>();
                        (column.values(), 1_000)
                    }
                    TimeUnit::Microsecond => {
                        let column = column.as_primitive::<TimestampMicrosecondType>();
                        (column.values(), 1_000_000)
                    }
                    TimeUnit::Nanosecond => {
                        let column = column.as_primitive::<TimestampNanosecondType>();
                        (column.values(), 1_000_000_000)
                    }
                };
                Values::Exact {
                    values: wide(values),
                    unit: Unit::Second(second),
                }
            }
            T::Decimal32(..) | T::Decimal64(..) | T::Decimal128(..) => {
                let scale = match column.data_type() {
                    T::Decimal32(_, s) | T::Decimal64(_, s) | T::Decimal128(_, s) => *s,
                    _ => 0,
                };
                let column = cast(&T::Decimal128(38, scale))?;
                let values = column.as_primitive::<Decimal128Type>().values().to_vec();
                Self::number(values, u32::try_from(scale).unwrap_or(0), bounds)?
            }
            other if other.is_integer() => {
                let column = cast(&T::Int64)?;
                let values = wide(column.as_primitive::<Int64Type>().values());
                Self::number(values, 0, bounds)?
            }
            other => {
                return Err(ExecutionError::InvalidOperation(format!(
                    "a RANGE frame with an offset needs a number, a date or a timestamp to \
                     order by, not {other}"
                )))
            }
        };
        Ok(Self { values, ascending })
    }

    /// Numbers in units small enough for the offsets too.
    fn number(
        mut values: Vec<i128>,
        scale: u32,
        bounds: [RangeBound; 2],
    ) -> Result<Values, ExecutionError> {
        let scales = bounds.iter().map(|bound| match bound {
            RangeBound::Offset(RangeOffset::Number { scale, .. }) => u32::from(*scale),
            _ => 0,
        });
        let common = scales.fold(scale, u32::max);
        if common > scale {
            let factor = power_of_ten(common - scale)?;
            for value in &mut values {
                *value = value.checked_mul(factor).ok_or_else(out_of_range)?;
            }
        }
        Ok(Values::Exact {
            values,
            unit: Unit::Number { scale: common },
        })
    }

    /// The key that is `offset` after that of `row` in the order of the
    /// partition.
    fn bound(&self, row: usize, offset: RangeOffset) -> Result<Key, ExecutionError> {
        let sign = if self.ascending { 1 } else { -1 };
        let mismatch = |what: &str| {
            Err(ExecutionError::InvalidOperation(format!(
                "a RANGE frame over {what}"
            )))
        };
        Ok(match (&self.values, offset) {
            (Values::Float(values), RangeOffset::Number { value, scale }) => {
                let offset = value as f64 / 10f64.powi(i32::from(scale));
                Key::Float(values[row] + f64::from(sign) * offset)
            }
            (Values::Exact { values, unit }, offset) => {
                let key = values[row];
                let add = |by: i128| key.checked_add(i128::from(sign) * by);
                let moved = match (*unit, offset) {
                    (Unit::Number { scale: common }, RangeOffset::Number { value, scale }) => {
                        let factor = power_of_ten(common - u32::from(scale))?;
                        i128::from(value).checked_mul(factor).and_then(add)
                    }
                    (Unit::Day | Unit::Second(_), RangeOffset::Interval { count, unit: by }) => {
                        let (day, second) = match unit {
                            Unit::Second(second) => (86_400 * second, *second),
                            _ => (1, 0),
                        };
                        let count = i128::from(count);
                        let months = match by {
                            IntervalUnit::Year => 12,
                            IntervalUnit::Quarter => 3,
                            IntervalUnit::Month => 1,
                            IntervalUnit::Week => return exact(add(count * 7 * day)),
                            IntervalUnit::Day => return exact(add(count * day)),
                            _ if second == 0 => {
                                return mismatch("dates needs an offset of whole days")
                            }
                            IntervalUnit::Hour => return exact(add(count * 3600 * second)),
                            IntervalUnit::Minute => return exact(add(count * 60 * second)),
                            IntervalUnit::Second => return exact(add(count * second)),
                        };
                        let months = i64::try_from(i128::from(sign) * count * months)
                            .map_err(|_| out_of_range())?;
                        let days =
                            i32::try_from(key.div_euclid(day)).map_err(|_| out_of_range())?;
                        let moved = add_months_days(days, months)?;
                        Some(i128::from(moved) * day + key.rem_euclid(day))
                    }
                    (Unit::Number { .. }, _) => return mismatch("numbers needs a number offset"),
                    _ => return mismatch("dates or timestamps needs an interval offset"),
                };
                exact(moved)?
            }
            _ => return mismatch("numbers needs a number offset"),
        })
    }

    /// How the key of `row` compares with `bound` in the order of the
    /// partition.
    fn compare(&self, row: usize, bound: &Key) -> Ordering {
        let order = match (&self.values, bound) {
            (Values::Exact { values, .. }, Key::Exact(bound)) => values[row].cmp(bound),
            (Values::Float(values), Key::Float(bound)) => {
                // An offset can turn an infinity into a NaN of either sign.
                let bound = if bound.is_nan() {
                    f64::NAN
                } else {
                    bound + 0.0
                };
                values[row].total_cmp(&bound)
            }
            _ => unreachable!("a bound is made from the keys"),
        };
        if self.ascending {
            order
        } else {
            order.reverse()
        }
    }

    /// The first of `rows` for which `before` does not hold, which then holds
    /// for none after it.
    fn partition_point(&self, rows: &Range<usize>, before: impl Fn(usize) -> bool) -> usize {
        let (mut low, mut high) = (rows.start, rows.end);
        while low < high {
            let middle = low + (high - low) / 2;
            if before(middle) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

fn exact(key: Option<i128>) -> Result<Key, ExecutionError> {
    key.map(Key::Exact).ok_or_else(out_of_range)
}
