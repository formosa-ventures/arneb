//! Filters over columns whose lowest and highest values in a file are known.
//!
//! Table formats record them in their metadata, so a filter that no value in
//! the range passes rules out the file before it is opened.
//!
//! A filter is NULL or false for every row, or the file is read. Anything
//! not understood here keeps the file, and the filters still run above the
//! scan.

use std::cmp::Ordering;

use arneb_common::stack::with_room;
use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_common::Domain;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;

use crate::scan_context::ScanContext;

/// The values a column can have in a file.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ValueRange {
    /// Whether every row is NULL.
    pub all_null: bool,
    /// Whether no row is NULL.
    pub no_nulls: bool,
    /// No value is less.
    pub lower: Option<ScalarValue>,
    /// No value is greater.
    pub upper: Option<ScalarValue>,
}

/// What a table format knows of the values of a column in a file.
pub trait ColumnValues {
    /// Their range.
    fn values(&self) -> &ValueRange;

    /// Whether `value op literal` is false or NULL for every value.
    fn excludes(&self, op: BinaryOp, literal: &ScalarValue) -> bool {
        self.values().excludes(op, literal)
    }
}

impl ColumnValues for ValueRange {
    fn values(&self) -> &ValueRange {
        self
    }
}

/// Whether no row of a file passes the filters and dynamic filter domains of
/// `ctx`. `range` gives what is known of a table column in the file.
pub fn no_row_passes<R: ColumnValues>(
    ctx: &ScanContext,
    range: &dyn Fn(usize) -> Option<R>,
) -> bool {
    ctx.filters
        .iter()
        .chain(ctx.skip_filters.iter())
        .any(|f| never_true(f, range))
        || ctx
            .dynamic_filter_domains
            .iter()
            .any(|d| range(d.column_index).is_some_and(|r| r.values().outside(&d.domain)))
}

/// Whether `filter` is false or NULL for every row.
fn never_true<R: ColumnValues>(filter: &PlanExpr, range: &dyn Fn(usize) -> Option<R>) -> bool {
    let column = |e: &PlanExpr| match e {
        PlanExpr::Column { index, .. } => range(*index),
        _ => None,
    };
    with_room(|| match filter {
        PlanExpr::Literal {
            value: ScalarValue::Boolean(false) | ScalarValue::Null,
            ..
        } => true,
        PlanExpr::BinaryOp {
            left, op, right, ..
        } => match (op, &**left, &**right) {
            (BinaryOp::And, l, r) => never_true(l, range) || never_true(r, range),
            (BinaryOp::Or, l, r) => never_true(l, range) && never_true(r, range),
            (op, c, PlanExpr::Literal { value, .. }) => {
                column(c).is_some_and(|c| c.excludes(*op, value))
            }
            (op, PlanExpr::Literal { value, .. }, c) => {
                flip(*op).is_some_and(|op| column(c).is_some_and(|c| c.excludes(op, value)))
            }
            _ => false,
        },
        PlanExpr::Between {
            expr,
            negated: false,
            low,
            high,
            ..
        } => match (column(expr), &**low, &**high) {
            (
                Some(c),
                PlanExpr::Literal { value: low, .. },
                PlanExpr::Literal { value: high, .. },
            ) => c.excludes(BinaryOp::GtEq, low) || c.excludes(BinaryOp::LtEq, high),
            _ => false,
        },
        PlanExpr::InList {
            expr,
            list,
            negated: false,
            ..
        } => column(expr).is_some_and(|c| {
            list.iter().all(|e| match e {
                PlanExpr::Literal { value, .. } => c.excludes(BinaryOp::Eq, value),
                _ => false,
            })
        }),
        PlanExpr::IsNull { expr, .. } => column(expr).is_some_and(|c| c.values().no_nulls),
        PlanExpr::IsNotNull { expr, .. } => column(expr).is_some_and(|c| c.values().all_null),
        _ => false,
    })
}

/// The operator that gives `b op' a` the value of `a op b`.
fn flip(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq | BinaryOp::NotEq => op,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => return None,
    })
}

impl ValueRange {
    /// Whether `value op literal` is false or NULL for every value.
    pub fn excludes(&self, op: BinaryOp, literal: &ScalarValue) -> bool {
        use Ordering::{Equal, Greater, Less};
        let comparison = matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        );
        if !comparison {
            return false;
        }
        if self.all_null || *literal == ScalarValue::Null {
            return true;
        }
        let lower = self
            .lower
            .as_ref()
            .and_then(|l| compare_scalars(l, literal));
        let upper = self
            .upper
            .as_ref()
            .and_then(|u| compare_scalars(u, literal));
        // -0.0 and 0.0 are equal here but may not be to the filter, so an
        // equal float bound settles nothing.
        let float = matches!(literal, ScalarValue::Float32(_) | ScalarValue::Float64(_));
        let equal = |o: Option<Ordering>| o == Some(Equal) && !float;
        match op {
            BinaryOp::Eq => lower == Some(Greater) || upper == Some(Less),
            BinaryOp::NotEq => equal(lower) && equal(upper),
            BinaryOp::Lt => lower == Some(Greater) || equal(lower),
            BinaryOp::LtEq => lower == Some(Greater),
            BinaryOp::Gt => upper == Some(Less) || equal(upper),
            BinaryOp::GtEq => upper == Some(Less),
            _ => false,
        }
    }

    /// Whether no value is in a join's bloom filter. The other domains also
    /// reach the scan as filters.
    fn outside(&self, domain: &Domain) -> bool {
        let Domain::Bloom(bloom) = domain else {
            return false;
        };
        if self.all_null {
            return true; // NULL matches no join key
        }
        match (&self.lower, &self.upper) {
            (Some(lower), Some(upper)) if lower == upper => {
                matches!(
                    lower,
                    ScalarValue::Int32(_)
                        | ScalarValue::Int64(_)
                        | ScalarValue::Date32(_)
                        | ScalarValue::Decimal128 { .. }
                        | ScalarValue::Utf8(_)
                ) && !bloom.contains(lower)
            }
            _ => false,
        }
    }
}

/// Order of two values, `None` when they are not of one kind. Integers and
/// decimals compare by value; floats only within their own type, as a filter
/// may round one to the other.
pub fn compare_scalars(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    use ScalarValue::*;
    match (a, b) {
        (Utf8(a), Utf8(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (Boolean(a), Boolean(b)) => Some(a.cmp(b)),
        (Date32(a), Date32(b)) => Some(a.cmp(b)),
        (Float32(a), Float32(b)) => a.partial_cmp(b),
        (Float64(a), Float64(b)) => a.partial_cmp(b),
        (
            Timestamp {
                value: a,
                unit: ua,
                timezone: za,
            },
            Timestamp {
                value: b,
                unit: ub,
                timezone: zb,
            },
        ) => (za.is_some() == zb.is_some()).then(|| {
            let nanos = |v: i64, unit| i128::from(v) * nanos_in(unit);
            nanos(*a, ua).cmp(&nanos(*b, ub))
        }),
        _ => {
            let ((a, sa), (b, sb)) = (number(a)?, number(b)?);
            let scale = sa.max(sb);
            let to = |v: i128, s: i8| {
                let factor =
                    10i128.checked_pow(u32::try_from(i16::from(scale) - i16::from(s)).ok()?)?;
                v.checked_mul(factor)
            };
            Some(to(a, sa)?.cmp(&to(b, sb)?))
        }
    }
}

/// An integer or decimal as an unscaled value and its scale.
fn number(v: &ScalarValue) -> Option<(i128, i8)> {
    match v {
        ScalarValue::Int32(v) => Some(((*v).into(), 0)),
        ScalarValue::Int64(v) => Some(((*v).into(), 0)),
        ScalarValue::Decimal128 { value, scale, .. } => Some((*value, *scale)),
        _ => None,
    }
}

fn nanos_in(unit: &TimeUnit) -> i128 {
    match unit {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    }
}
