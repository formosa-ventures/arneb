//! What a query's filters say about the partition, offset and time of the
//! messages it wants. Only used to read less: every filter still runs above
//! the scan, so a filter that is not understood here costs time only.

use std::collections::BTreeSet;

use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;

use crate::records::{OFFSET_COLUMN, PARTITION_COLUMN, TIMESTAMP_COLUMN};
use crate::split::OffsetRange;

/// Bounds that every wanted message is within.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Bounds {
    /// The partitions; `None` = any.
    partitions: Option<BTreeSet<i64>>,
    min_partition: i64,
    max_partition: i64,
    min_offset: i64,
    /// Inclusive.
    max_offset: i64,
    /// Milliseconds since the epoch. There is no upper bound: producers set
    /// the time, so a later message may be older.
    pub(crate) min_timestamp: Option<i64>,
}

impl Bounds {
    pub(crate) fn from_filters(filters: &[PlanExpr]) -> Self {
        let mut bounds = Self {
            partitions: None,
            min_partition: i64::MIN,
            max_partition: i64::MAX,
            min_offset: i64::MIN,
            max_offset: i64::MAX,
            min_timestamp: None,
        };
        let mut rest: Vec<&PlanExpr> = filters.iter().collect();
        while let Some(filter) = rest.pop() {
            match filter {
                PlanExpr::BinaryOp {
                    left,
                    op: BinaryOp::And,
                    right,
                    ..
                } => rest.extend([&**left, &**right]),
                PlanExpr::BinaryOp {
                    left, op, right, ..
                } => match (&**left, &**right) {
                    (PlanExpr::Column { index, .. }, PlanExpr::Literal { value, .. }) => {
                        bounds.compare(*index, *op, value)
                    }
                    (PlanExpr::Literal { value, .. }, PlanExpr::Column { index, .. }) => {
                        if let Some(op) = flip(*op) {
                            bounds.compare(*index, op, value)
                        }
                    }
                    _ => {}
                },
                PlanExpr::Between {
                    expr,
                    negated: false,
                    low,
                    high,
                    ..
                } => {
                    if let PlanExpr::Column { index, .. } = &**expr {
                        if let PlanExpr::Literal { value, .. } = &**low {
                            bounds.compare(*index, BinaryOp::GtEq, value);
                        }
                        if let PlanExpr::Literal { value, .. } = &**high {
                            bounds.compare(*index, BinaryOp::LtEq, value);
                        }
                    }
                }
                PlanExpr::InList {
                    expr,
                    list,
                    negated: false,
                    ..
                } => {
                    if let PlanExpr::Column { index, .. } = &**expr {
                        bounds.any_of(*index, list);
                    }
                }
                _ => {}
            }
        }
        bounds
    }

    fn compare(&mut self, column: usize, op: BinaryOp, value: &ScalarValue) {
        if column == TIMESTAMP_COLUMN {
            let Some((floor, exact)) = millis(value) else {
                return;
            };
            let min = match op {
                BinaryOp::Eq | BinaryOp::GtEq if exact => floor,
                BinaryOp::Eq | BinaryOp::GtEq | BinaryOp::Gt => floor.saturating_add(1),
                _ => return,
            };
            self.min_timestamp = self.min_timestamp.max(Some(min));
            return;
        }
        let Some(value) = integer(value) else { return };
        let (min, max) = match op {
            BinaryOp::Eq => (value, value),
            BinaryOp::GtEq => (value, i64::MAX),
            BinaryOp::LtEq => (i64::MIN, value),
            // Past the last integer there is none left.
            BinaryOp::Gt => (value.saturating_add(1), i64::MAX),
            BinaryOp::Lt => (i64::MIN, value.saturating_sub(1)),
            _ => return,
        };
        let (low, high) = match column {
            PARTITION_COLUMN => (&mut self.min_partition, &mut self.max_partition),
            OFFSET_COLUMN => (&mut self.min_offset, &mut self.max_offset),
            _ => return,
        };
        *low = min.max(*low);
        *high = max.min(*high);
    }

    fn any_of(&mut self, column: usize, list: &[PlanExpr]) {
        let values = list.iter().map(|item| match item {
            PlanExpr::Literal { value, .. } => Some(value),
            _ => None,
        });
        if column == TIMESTAMP_COLUMN {
            // A NULL in the list matches nothing.
            let times: Option<Vec<_>> = values
                .filter(|v| !matches!(v, Some(ScalarValue::Null)))
                .map(|v| millis(v?))
                .collect();
            if let Some(min) = times.and_then(|t| t.into_iter().map(|(floor, _)| floor).min()) {
                self.min_timestamp = self.min_timestamp.max(Some(min));
            }
            return;
        }
        let values: Option<BTreeSet<i64>> = values
            .filter(|v| !matches!(v, Some(ScalarValue::Null)))
            .map(|v| integer(v?))
            .collect();
        let Some(values) = values else { return };
        match column {
            PARTITION_COLUMN => {
                self.partitions = Some(match self.partitions.take() {
                    Some(old) => old.intersection(&values).copied().collect(),
                    None => values,
                })
            }
            OFFSET_COLUMN => {
                if let (Some(min), Some(max)) = (values.first(), values.last()) {
                    self.min_offset = self.min_offset.max(*min);
                    self.max_offset = self.max_offset.min(*max);
                }
            }
            _ => {}
        }
    }

    /// The part of `range` that can hold wanted messages, by partition and
    /// offset.
    pub(crate) fn narrow(&self, range: OffsetRange) -> Option<OffsetRange> {
        let partition = i64::from(range.partition);
        if partition < self.min_partition
            || partition > self.max_partition
            || self
                .partitions
                .as_ref()
                .is_some_and(|p| !p.contains(&partition))
        {
            return None;
        }
        let narrowed = OffsetRange {
            start: range.start.max(self.min_offset),
            end: range.end.min(self.max_offset.saturating_add(1)),
            ..range
        };
        (narrowed.start < narrowed.end).then_some(narrowed)
    }
}

fn flip(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => return None,
    })
}

fn integer(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int32(v) => Some((*v).into()),
        ScalarValue::Int64(v) => Some(*v),
        _ => None,
    }
}

/// The timestamp rounded down to milliseconds, and whether that is exact.
/// A literal with a time zone is an instant while the column is a wall clock
/// in UTC, so it is left alone.
fn millis(value: &ScalarValue) -> Option<(i64, bool)> {
    let ScalarValue::Timestamp {
        value,
        unit,
        timezone: None,
    } = value
    else {
        return None;
    };
    let per_milli = match unit {
        TimeUnit::Second => return Some((value.checked_mul(1000)?, true)),
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1_000_000,
    };
    Some((
        value.div_euclid(per_milli),
        value.rem_euclid(per_milli) == 0,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: String::new(),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn int(value: i64) -> PlanExpr {
        lit(ScalarValue::Int64(value))
    }

    fn micros(value: i64) -> PlanExpr {
        lit(ScalarValue::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: None,
        })
    }

    fn op(left: PlanExpr, op: BinaryOp, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        }
    }

    fn any_of(column: usize, list: Vec<PlanExpr>) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(col(column)),
            list,
            negated: false,
            span: None,
        }
    }

    fn narrow(filters: &[PlanExpr], partition: i32) -> Option<(i64, i64)> {
        Bounds::from_filters(filters)
            .narrow(OffsetRange {
                partition,
                start: 10,
                end: 20,
            })
            .map(|r| (r.start, r.end))
    }

    #[test]
    fn partitions_and_offsets_narrow_the_range() {
        use BinaryOp::*;
        let p = PARTITION_COLUMN;
        let o = OFFSET_COLUMN;
        assert_eq!(narrow(&[], 0), Some((10, 20)));
        assert_eq!(narrow(&[op(col(p), Eq, int(1))], 0), None);
        assert_eq!(narrow(&[op(int(1), Lt, col(p))], 1), None);
        assert_eq!(narrow(&[op(int(1), Lt, col(p))], 2), Some((10, 20)));
        assert_eq!(
            narrow(&[any_of(p, vec![int(1), int(3)])], 3),
            Some((10, 20))
        );
        assert_eq!(narrow(&[any_of(p, vec![int(1), int(3)])], 2), None);
        // An item that is not a literal says nothing about the others.
        assert_eq!(
            narrow(&[any_of(p, vec![int(1), col(4)])], 2),
            Some((10, 20))
        );

        let both = op(op(col(o), Gt, int(12)), And, op(col(o), LtEq, int(15)));
        assert_eq!(narrow(&[both], 0), Some((13, 16)));
        assert_eq!(narrow(&[op(col(o), GtEq, int(20))], 0), None);
        assert_eq!(narrow(&[op(col(o), Lt, int(10))], 0), None);
        assert_eq!(
            narrow(&[op(col(o), LtEq, int(i64::MAX))], 0),
            Some((10, 20))
        );
        assert_eq!(
            narrow(&[any_of(o, vec![int(17), int(13)])], 0),
            Some((13, 18))
        );
        // Understood by the filter above the scan only.
        for ignored in [
            op(col(o), NotEq, int(12)),
            op(op(col(o), Eq, int(1)), Or, op(col(p), Eq, int(9))),
            op(col(5), Eq, int(1)),
            op(col(o), Eq, lit(ScalarValue::Null)),
        ] {
            assert_eq!(narrow(&[ignored], 0), Some((10, 20)));
        }
    }

    #[test]
    fn only_a_lower_bound_on_the_time_is_used() {
        use BinaryOp::*;
        let min = |op_: BinaryOp, value: PlanExpr| {
            Bounds::from_filters(&[op(col(TIMESTAMP_COLUMN), op_, value)]).min_timestamp
        };
        assert_eq!(min(GtEq, micros(5_000)), Some(5));
        assert_eq!(min(GtEq, micros(5_001)), Some(6));
        assert_eq!(min(Gt, micros(5_000)), Some(6));
        assert_eq!(min(Gt, micros(5_999)), Some(6));
        assert_eq!(min(GtEq, micros(-1)), Some(0));
        assert_eq!(min(Eq, micros(5_000)), Some(5));
        assert_eq!(min(Lt, micros(5_000)), None);
        assert_eq!(min(LtEq, micros(5_000)), None);
        let list = any_of(TIMESTAMP_COLUMN, vec![micros(9_000), micros(7_500)]);
        assert_eq!(Bounds::from_filters(&[list]).min_timestamp, Some(7));
    }
}
