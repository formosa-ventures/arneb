//! Comparisons of a timestamp with a literal of another unit.
//!
//! A `TIMESTAMP` literal is in microseconds, a column in the unit it was
//! written with. The literal moves to the unit of the other side, so a
//! column stays a plain column that a scan can filter on. Nothing is
//! rounded: a literal between two values of the unit, or a date that the
//! unit cannot hold (9999-12-31 in nanoseconds), changes the operator
//! instead.
//!
//! Timestamps with a time zone are left alone.

use std::cmp::Ordering;

use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TimeUnit};
use arneb_sql_parser::ast::BinaryOp;
use arneb_sql_parser::Span;

use super::cast_scalar::cast_scalar;
use super::{is_literal_like, plan_expr_type};
use crate::plan::PlanExpr;

/// Where a literal lies among the values of a unit: at `value`, or next to
/// it with no other value in between.
struct Place {
    value: i64,
    /// The literal compared with `value`.
    side: Ordering,
}

impl Place {
    fn new(value: i64, from: TimeUnit, to: TimeUnit) -> Self {
        let nanos = i128::from(value) * nanos_per(from);
        let floor = nanos.div_euclid(nanos_per(to));
        match i64::try_from(floor) {
            Ok(value) if nanos.rem_euclid(nanos_per(to)) == 0 => Self {
                value,
                side: Ordering::Equal,
            },
            Ok(value) => Self {
                value,
                side: Ordering::Greater,
            },
            Err(_) if floor > 0 => Self {
                value: i64::MAX,
                side: Ordering::Greater,
            },
            Err(_) => Self {
                value: i64::MIN,
                side: Ordering::Less,
            },
        }
    }
}

fn nanos_per(unit: TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}

/// `left op right` for a comparison of a literal with a timestamp of another
/// unit; `None` for everything else. NULL compares as NULL.
#[inline(never)]
pub(super) fn compare_with_literal(
    left: &PlanExpr,
    op: BinaryOp,
    right: &PlanExpr,
    span: Option<Span>,
    schema: &[ColumnInfo],
) -> Option<PlanExpr> {
    let (expr, op, literal) = match (is_literal_like(left), is_literal_like(right)) {
        (false, true) => (left, op, right),
        (true, false) => (right, flip(op), left),
        _ => return None,
    };
    let (place, unit) = place_of(literal, expr, schema)?;
    let (op, value) = match (op, place.side) {
        (
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq,
            Ordering::Equal,
        ) => (op, place.value),
        // True for no value, and for every value.
        (BinaryOp::Eq, _) => (BinaryOp::Gt, i64::MAX),
        (BinaryOp::NotEq, _) => (BinaryOp::LtEq, i64::MAX),
        (BinaryOp::Lt | BinaryOp::LtEq, Ordering::Greater) => (BinaryOp::LtEq, place.value),
        (BinaryOp::Lt | BinaryOp::LtEq, Ordering::Less) => (BinaryOp::Lt, place.value),
        (BinaryOp::Gt | BinaryOp::GtEq, Ordering::Greater) => (BinaryOp::Gt, place.value),
        (BinaryOp::Gt | BinaryOp::GtEq, Ordering::Less) => (BinaryOp::GtEq, place.value),
        _ => return None,
    };
    Some(PlanExpr::BinaryOp {
        left: Box::new(expr.clone()),
        op,
        right: Box::new(timestamp_literal(value, unit, literal)),
        span,
    })
}

/// `literal` in the unit of the timestamp `expr` when that unit has its
/// exact value; otherwise `literal` as it is.
pub(super) fn literal_in_unit_of(
    expr: &PlanExpr,
    literal: PlanExpr,
    schema: &[ColumnInfo],
) -> PlanExpr {
    match place_of(&literal, expr, schema) {
        Some((place, unit)) if place.side == Ordering::Equal => {
            timestamp_literal(place.value, unit, &literal)
        }
        _ => literal,
    }
}

/// Whether `a` and `b` are timestamps of two units, or one of them a literal
/// that [`compare_with_literal`] compares with the other.
pub(super) fn differ_in_unit(a: &PlanExpr, b: &PlanExpr, schema: &[ColumnInfo]) -> bool {
    match (unit_of(a, schema), unit_of(b, schema)) {
        (Some(a), Some(b)) => a != b,
        (None, None) => false,
        _ => compare_with_literal(a, BinaryOp::Eq, b, None, schema).is_some(),
    }
}

/// The place of `literal` among the values of the timestamp `expr`, and the
/// unit of `expr`. `None` when they need no conversion or are not such a pair.
fn place_of(
    literal: &PlanExpr,
    expr: &PlanExpr,
    schema: &[ColumnInfo],
) -> Option<(Place, TimeUnit)> {
    let unit = unit_of(expr, schema)?;
    let own = match plan_expr_type(literal, schema)? {
        DataType::Timestamp {
            unit,
            timezone: None,
        } => unit,
        // A date or a string reads as a TIMESTAMP literal does.
        DataType::Date32 | DataType::Utf8 => TimeUnit::Microsecond,
        _ => return None,
    };
    if own == unit {
        return None;
    }
    let value = literal_value(literal)?;
    // A string keeps all its digits next to nanoseconds.
    if matches!(value, ScalarValue::Utf8(_))
        && unit == TimeUnit::Nanosecond
        && cast_scalar(&value, &timestamp(unit)).is_ok()
    {
        return None;
    }
    match cast_scalar(&value, &timestamp(own)) {
        Ok(ScalarValue::Timestamp { value, .. }) => Some((Place::new(value, own, unit), unit)),
        _ => None,
    }
}

/// The unit of a timestamp without time zone.
fn unit_of(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<TimeUnit> {
    match plan_expr_type(expr, schema)? {
        DataType::Timestamp {
            unit,
            timezone: None,
        } => Some(unit),
        _ => None,
    }
}

/// The value of a literal or of a cast over one; `None` for any other
/// expression and for a cast that fails.
pub(super) fn literal_value(expr: &PlanExpr) -> Option<ScalarValue> {
    match expr {
        PlanExpr::Literal { value, .. } => Some(value.clone()),
        PlanExpr::Cast {
            expr, data_type, ..
        } => cast_scalar(&literal_value(expr)?, data_type).ok(),
        _ => None,
    }
}

fn timestamp(unit: TimeUnit) -> DataType {
    DataType::Timestamp {
        unit,
        timezone: None,
    }
}

/// A timestamp literal that stands for `source`.
fn timestamp_literal(value: i64, unit: TimeUnit, source: &PlanExpr) -> PlanExpr {
    PlanExpr::Literal {
        value: ScalarValue::Timestamp {
            value,
            unit,
            timezone: None,
        },
        span: source.best_span(),
    }
}

/// The operator of `b op a` for `a op b`.
fn flip(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use BinaryOp::*;

    fn column(unit: TimeUnit) -> (PlanExpr, Vec<ColumnInfo>) {
        let expr = PlanExpr::Column {
            index: 0,
            name: "ts".into(),
            span: None,
        };
        let schema = vec![ColumnInfo {
            name: "ts".into(),
            data_type: timestamp(unit),
            nullable: true,
        }];
        (expr, schema)
    }

    fn literal(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn micros(value: i64) -> PlanExpr {
        literal(ScalarValue::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: None,
        })
    }

    /// The operator and the value that a column of `unit` is compared with.
    fn compared(unit: TimeUnit, op: BinaryOp, right: PlanExpr) -> Option<(BinaryOp, i64)> {
        let (ts, schema) = column(unit);
        match compare_with_literal(&ts, op, &right, None, &schema)? {
            PlanExpr::BinaryOp {
                left, op, right, ..
            } => {
                assert_eq!(*left, ts);
                match *right {
                    PlanExpr::Literal {
                        value: ScalarValue::Timestamp { value, unit: u, .. },
                        ..
                    } if u == unit => Some((op, value)),
                    other => panic!("{other:?}"),
                }
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_exact_literal_moves_to_the_unit_of_the_column() {
        for op in [Eq, NotEq, Lt, LtEq, Gt, GtEq] {
            assert_eq!(
                compared(TimeUnit::Nanosecond, op, micros(-7)),
                Some((op, -7_000))
            );
            assert_eq!(
                compared(TimeUnit::Millisecond, op, micros(-7_000)),
                Some((op, -7))
            );
        }
        // Nothing to do for the same unit, and nothing to compare.
        assert_eq!(compared(TimeUnit::Microsecond, Eq, micros(1)), None);
        assert_eq!(compared(TimeUnit::Nanosecond, Minus, micros(1)), None);
    }

    #[test]
    fn a_literal_between_two_values_changes_the_operator() {
        // -1.5 ms and 1.5 ms lie after -2 and after 1.
        for (at, before) in [(-1_500, -2), (1_500, 1)] {
            for (op, expected) in [
                (Eq, (Gt, i64::MAX)),
                (NotEq, (LtEq, i64::MAX)),
                (Lt, (LtEq, before)),
                (LtEq, (LtEq, before)),
                (Gt, (Gt, before)),
                (GtEq, (Gt, before)),
            ] {
                assert_eq!(
                    compared(TimeUnit::Millisecond, op, micros(at)),
                    Some(expected),
                    "ts {op} {at}"
                );
            }
        }
    }

    #[test]
    fn a_far_literal_is_beyond_every_value() {
        // The last and the first microsecond that nanoseconds can hold.
        let (last, first) = (i64::MAX / 1_000, i64::MIN / 1_000);
        assert_eq!(
            compared(TimeUnit::Nanosecond, Lt, micros(last)),
            Some((Lt, last * 1_000))
        );
        assert_eq!(
            compared(TimeUnit::Nanosecond, Gt, micros(first)),
            Some((Gt, first * 1_000))
        );
        for (op, after, before) in [
            (Eq, (Gt, i64::MAX), (Gt, i64::MAX)),
            (NotEq, (LtEq, i64::MAX), (LtEq, i64::MAX)),
            (Lt, (LtEq, i64::MAX), (Lt, i64::MIN)),
            (LtEq, (LtEq, i64::MAX), (Lt, i64::MIN)),
            (Gt, (Gt, i64::MAX), (GtEq, i64::MIN)),
            (GtEq, (Gt, i64::MAX), (GtEq, i64::MIN)),
        ] {
            let ns = TimeUnit::Nanosecond;
            assert_eq!(compared(ns, op, micros(last + 1)), Some(after), "{op}");
            assert_eq!(compared(ns, op, micros(first - 1)), Some(before), "{op}");
        }
    }

    #[test]
    fn a_date_or_a_string_reads_as_a_timestamp_literal() {
        let text = |s: &str| literal(ScalarValue::Utf8(s.into()));
        // 9999-12-31.
        let far = ScalarValue::Date32(2_932_896);
        for right in [literal(far), text("9999-12-31")] {
            assert_eq!(
                compared(TimeUnit::Nanosecond, Lt, right),
                Some((LtEq, i64::MAX))
            );
        }
        // The string keeps its last digit: it is cast to nanoseconds.
        assert_eq!(
            compared(
                TimeUnit::Nanosecond,
                Eq,
                text("1970-01-01 00:00:00.000000001")
            ),
            None
        );
        assert_eq!(
            compared(
                TimeUnit::Millisecond,
                Eq,
                text("1970-01-01 00:00:00.000001")
            ),
            Some((Gt, i64::MAX))
        );
        assert_eq!(compared(TimeUnit::Nanosecond, Eq, text("x")), None);
        assert_eq!(
            compared(TimeUnit::Nanosecond, Eq, literal(ScalarValue::Null)),
            None
        );
    }
}
