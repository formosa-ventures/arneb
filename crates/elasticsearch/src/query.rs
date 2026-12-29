//! `PlanExpr` filters → query DSL.
//!
//! The query only has to match *at least* the rows Arneb keeps: Arneb
//! filters them again. So each part becomes a query that is as narrow as the
//! index allows, and a part that cannot be narrowed safely is left out:
//!
//! - `text` is matched by its words. Only its `keyword` subfield, if it has
//!   one, holds the whole value, and a document from before the subfield was
//!   added has nothing there.
//! - A value longer than `ignore_above` is in the document but not in the
//!   index, so no query finds it: not even `exists`.
//! - Under a normalizer two different values can be the same term. `=` still
//!   finds every row, `<>` would lose some.
//! - `-0.0` sorts below `0.0` in the index and is equal to it in SQL.
//! - A literal the field cannot hold is an error, not an empty result.
//!
//! `NULL` needs no care: where SQL says NULL, Arneb drops the row itself.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::net::IpAddr;

use arneb_common::stack::with_room;
use arneb_common::types::{DataType, ScalarValue, TimeUnit};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::{BinaryOp, UnaryOp};
use arrow::temporal_conversions::timestamp_ns_to_datetime;
use serde_json::{json, Value};

use crate::mapping::{Column, Kind, Search};

/// Servers refuse `bool` queries nested deeper than 20 (OpenSearch) or 30.
const MAX_DEPTH: usize = 10;
/// Servers refuse more than 1024 clauses in one query.
const MAX_CLAUSES: usize = 500;
/// The default `index.max_terms_count`.
const MAX_TERMS: usize = 65_536;
/// More dates than this are searched for as one range: each is a clause.
const MAX_DATES: usize = 50;
/// The longest term an index holds, in bytes.
const MAX_TERM_BYTES: usize = 32_766;

/// A query under construction.
#[derive(Debug, Clone, PartialEq)]
enum Query {
    All(Vec<Query>),
    Any(Vec<Query>),
    Not(Box<Query>),
    Leaf(Value),
}

impl Query {
    fn not(self) -> Self {
        Query::Not(Box::new(self))
    }

    /// `(nesting, clauses)`.
    fn size(&self) -> (usize, usize) {
        match self {
            Query::Leaf(_) => (0, 1),
            Query::Not(inner) => {
                let (depth, clauses) = inner.size();
                (depth + 1, clauses + 1)
            }
            Query::All(parts) | Query::Any(parts) => parts
                .iter()
                .map(Query::size)
                .fold((1, 1), |(d, c), (pd, pc)| (d.max(pd + 1), c + pc)),
        }
    }

    fn render(self) -> Value {
        let list =
            |parts: Vec<Query>| -> Vec<Value> { parts.into_iter().map(Query::render).collect() };
        match self {
            Query::Leaf(value) => value,
            Query::Not(inner) => json!({"bool": {"must_not": [inner.render()]}}),
            Query::All(parts) => json!({"bool": {"filter": list(parts)}}),
            Query::Any(parts) => {
                json!({"bool": {"should": list(parts), "minimum_should_match": 1}})
            }
        }
    }
}

/// A query that matches every document the filters keep, and as few others
/// as the index can tell. `None`: every document.
///
/// `max_list` is the longest `IN` list sent as a list.
pub(crate) fn translate(
    filters: &[PlanExpr],
    columns: &[Column],
    max_list: usize,
) -> Option<Value> {
    let ctx = Ctx {
        columns,
        max_list: max_list.min(MAX_TERMS),
        exact: false,
        used: RefCell::default(),
    };
    let mut parts = Vec::new();
    let mut clauses = 1;
    for filter in filters {
        let Some(query) = ctx.matching(filter, true) else {
            continue;
        };
        let conjuncts = match query {
            Query::All(parts) => parts,
            other => vec![other],
        };
        for part in conjuncts {
            let (depth, size) = part.size();
            if depth < MAX_DEPTH && clauses + size <= MAX_CLAUSES {
                clauses += size;
                parts.push(part);
            }
        }
    }
    (!parts.is_empty()).then(|| Query::All(parts).render())
}

/// A query that matches the documents the filters keep and no other, for a
/// search whose rows Arneb does not filter again. `None`: no such query is known.
///
/// It takes a document with several values in a field for each of them, so
/// the caller has to rule those out in
/// [`Exact::columns`].
pub(crate) fn translate_exact(
    filters: &[PlanExpr],
    columns: &[Column],
    max_list: usize,
) -> Option<Exact> {
    if filters.is_empty() {
        return Some(Exact::default());
    }
    let ctx = Ctx {
        columns,
        max_list: max_list.min(MAX_TERMS),
        exact: true,
        used: RefCell::default(),
    };
    let parts = filters
        .iter()
        .map(|filter| ctx.matching(filter, true))
        .collect::<Option<Vec<_>>>()?;
    let query = Query::All(parts);
    let (depth, clauses) = query.size();
    (depth <= MAX_DEPTH && clauses <= MAX_CLAUSES).then(|| Exact {
        query: Some(query.render()),
        columns: ctx.used.into_inner(),
    })
}

/// See [`translate_exact`].
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Exact {
    /// `None`: every document.
    pub(crate) query: Option<Value>,
    /// The columns the query searches.
    pub(crate) columns: BTreeSet<usize>,
}

struct Ctx<'a> {
    columns: &'a [Column],
    max_list: usize,
    /// Give up instead of matching more rows than asked for.
    exact: bool,
    /// The columns looked up.
    used: RefCell<BTreeSet<usize>>,
}

impl Ctx<'_> {
    /// A query for (at least) the rows on which `expr` is `wanted`.
    fn matching(&self, expr: &PlanExpr, wanted: bool) -> Option<Query> {
        with_room(|| self.matching_node(expr, wanted))
    }

    fn matching_node(&self, expr: &PlanExpr, wanted: bool) -> Option<Query> {
        match expr {
            PlanExpr::BinaryOp {
                left,
                op: op @ (BinaryOp::And | BinaryOp::Or),
                right,
                ..
            } => {
                let l = self.matching(left, wanted);
                let r = self.matching(right, wanted);
                // `a AND b` is false when either is.
                if (*op == BinaryOp::And) == wanted {
                    if self.exact && (l.is_none() || r.is_none()) {
                        return None;
                    }
                    let mut parts = Vec::new();
                    for query in [l, r].into_iter().flatten() {
                        match query {
                            Query::All(inner) => parts.extend(inner),
                            other => parts.push(other),
                        }
                    }
                    (!parts.is_empty()).then_some(Query::All(parts))
                } else {
                    let mut parts = Vec::new();
                    for query in [l?, r?] {
                        match query {
                            Query::Any(inner) => parts.extend(inner),
                            other => parts.push(other),
                        }
                    }
                    Some(Query::Any(parts))
                }
            }
            PlanExpr::UnaryOp {
                op: UnaryOp::Not,
                expr,
                ..
            } => self.matching(expr, !wanted),
            PlanExpr::BinaryOp {
                left, op, right, ..
            } => {
                let (field, op, value) = match (self.field(left), self.field(right)) {
                    (Some(field), None) => (field, *op, literal(right)?),
                    (None, Some(field)) => (field, flip(*op)?, literal(left)?),
                    _ => return None,
                };
                field.compare(if wanted { op } else { negate(op)? }, value)
            }
            PlanExpr::IsNull { expr, .. } => self.field(expr)?.exists(!wanted),
            PlanExpr::IsNotNull { expr, .. } => self.field(expr)?.exists(wanted),
            PlanExpr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                let field = self.field(expr)?;
                let values: Vec<&ScalarValue> = list.iter().map(literal).collect::<Option<_>>()?;
                field.in_list(&values, *negated != wanted, self.max_list)
            }
            PlanExpr::Between {
                expr,
                negated,
                low,
                high,
                ..
            } => {
                let field = self.field(expr)?;
                let (low, high) = (literal(low)?, literal(high)?);
                if *negated != wanted {
                    let parts: Vec<Query> = [
                        field.compare(BinaryOp::GtEq, low),
                        field.compare(BinaryOp::LtEq, high),
                    ]
                    .into_iter()
                    .flatten()
                    .collect();
                    if self.exact && parts.len() < 2 {
                        return None;
                    }
                    (!parts.is_empty()).then_some(Query::All(parts))
                } else {
                    Some(Query::Any(vec![
                        field.compare(BinaryOp::Lt, low)?,
                        field.compare(BinaryOp::Gt, high)?,
                    ]))
                }
            }
            // A boolean column by itself.
            PlanExpr::Column { .. } => {
                let field = self.field(expr)?;
                field.compare(BinaryOp::Eq, &ScalarValue::Boolean(wanted))
            }
            _ => None,
        }
    }

    /// The searchable column `expr` stands for, also under a cast that keeps
    /// its values.
    fn field(&self, expr: &PlanExpr) -> Option<Field<'_>> {
        let (index, cast) = match expr {
            PlanExpr::Column { index, .. } => (*index, None),
            PlanExpr::Cast {
                expr, data_type, ..
            } => match expr.as_ref() {
                PlanExpr::Column { index, .. } => (*index, Some(data_type)),
                _ => return None,
            },
            _ => return None,
        };
        let column = self.columns.get(index)?;
        if column.array || !cast.is_none_or(|to| keeps_values(column.kind, to)) {
            return None;
        }
        self.used.borrow_mut().insert(index);
        Some(Field {
            kind: column.kind,
            path: &column.path,
            search: column.search.as_ref()?,
            exact: self.exact,
        })
    }
}

/// Whether casting a column of this kind to `to` changes no value.
fn keeps_values(kind: Kind, to: &DataType) -> bool {
    match (integer_range(kind), to) {
        (Some((_, max)), DataType::Decimal128 { precision, scale }) => {
            let digits = max.ilog10() + 1;
            *scale >= 0 && u32::from(*precision) >= digits + *scale as u32
        }
        (Some((_, max)), DataType::Int64) => max <= i128::from(i64::MAX),
        (Some((_, max)), DataType::Int32) => max <= i128::from(i32::MAX),
        (Some((_, max)), DataType::Int16) => max <= i128::from(i16::MAX),
        (Some(_), _) => false,
        (None, DataType::Float64) => kind == Kind::Double,
        (None, DataType::Utf8) => {
            matches!(kind, Kind::Id | Kind::Keyword | Kind::Text | Kind::Ip)
        }
        (
            None,
            DataType::Timestamp {
                unit: TimeUnit::Microsecond | TimeUnit::Nanosecond,
                timezone: None,
            },
        ) => kind == Kind::Date,
        _ => false,
    }
}

/// The values an integer field holds; asking for others is an error.
fn integer_range(kind: Kind) -> Option<(i128, i128)> {
    Some(match kind {
        Kind::Byte => (i8::MIN.into(), i8::MAX.into()),
        Kind::Short => (i16::MIN.into(), i16::MAX.into()),
        Kind::Int => (i32::MIN.into(), i32::MAX.into()),
        Kind::Long => (i64::MIN.into(), i64::MAX.into()),
        Kind::UnsignedLong => (0, u64::MAX.into()),
        _ => return None,
    })
}

fn literal(expr: &PlanExpr) -> Option<&ScalarValue> {
    match expr {
        PlanExpr::Literal { value, .. } => Some(value),
        // A NULL in a list is cast to the type of the others.
        PlanExpr::Cast { expr, .. } => {
            literal(expr).filter(|value| matches!(value, ScalarValue::Null))
        }
        _ => None,
    }
}

/// The operator with its sides swapped.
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

/// The operator that is true where `op` is false.
fn negate(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq => BinaryOp::NotEq,
        BinaryOp::NotEq => BinaryOp::Eq,
        BinaryOp::Lt => BinaryOp::GtEq,
        BinaryOp::LtEq => BinaryOp::Gt,
        BinaryOp::Gt => BinaryOp::LtEq,
        BinaryOp::GtEq => BinaryOp::Lt,
        _ => return None,
    })
}

struct Field<'a> {
    kind: Kind,
    path: &'a str,
    search: &'a Search,
    /// See [`Ctx::exact`].
    exact: bool,
}

impl Field<'_> {
    fn exists(&self, exists: bool) -> Option<Query> {
        if self.kind == Kind::Id {
            return None;
        }
        let query = has(&self.search.field);
        match exists {
            true if self.search.ignore_above.is_some() => None,
            true => Some(self.or_older(query)),
            // A value that is not in the index looks like NULL.
            false if self.exact && self.search.ignore_above.is_some() => None,
            false => Some(query.not()),
        }
    }

    /// `query` on a `text` field's subfield, or a text without that subfield:
    /// adding one to a mapping does not index the documents already there.
    fn or_older(&self, query: Query) -> Query {
        if self.kind != Kind::Text {
            return query;
        }
        let older = Query::All(vec![has(self.path), has(&self.search.field).not()]);
        Query::Any(vec![query, older])
    }

    fn compare(&self, op: BinaryOp, value: &ScalarValue) -> Option<Query> {
        match op {
            BinaryOp::Eq => self.in_list(&[value], true, 1),
            BinaryOp::NotEq => self.in_list(&[value], false, 1),
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
                let key = match op {
                    BinaryOp::Lt => "lt",
                    BinaryOp::LtEq => "lte",
                    BinaryOp::Gt => "gt",
                    _ => "gte",
                };
                match self.kind {
                    Kind::Date | Kind::DateNanos => {
                        // Rounded down to what the field holds, `< x` is
                        // `<= x` and `> x` is `>= x`: at most a few rows more.
                        let at = nanos(value)?;
                        if self.exact {
                            // Between two ticks, `< x` is `<= floor(x)` and
                            // `>= x` is `> floor(x)`.
                            let on_tick = at.rem_euclid(self.tick()) == 0;
                            let key = match (key, on_tick) {
                                ("lt", false) => "lte",
                                ("gte", false) => "gt",
                                (key, _) => key,
                            };
                            return self.instant_bounds(&[(key, at)]);
                        }
                        match op {
                            BinaryOp::Lt | BinaryOp::LtEq => self.instants(None, Some(at)),
                            _ => self.instants(Some(at), None),
                        }
                    }
                    Kind::Double => Some(self.range(json!({key: nonzero(value)?}))),
                    _ => {
                        let n = self.integer(value)?;
                        Some(self.range(json!({key: n})))
                    }
                }
            }
            _ => None,
        }
    }

    /// The rows whose value is in the list (`member`), or is not.
    fn in_list(&self, values: &[&ScalarValue], member: bool, max: usize) -> Option<Query> {
        if values.is_empty() {
            return None;
        }
        // A NULL never makes `IN` true, and keeps `NOT IN` from being so.
        let has_null = values.iter().any(|v| matches!(v, ScalarValue::Null));
        if has_null && !member {
            return None;
        }
        // The index cannot tell these apart.
        if self.exact
            && (self.search.normalized
                || self.kind == Kind::Ip
                || (!member && self.search.ignore_above.is_some()))
        {
            return None;
        }
        let values = values.iter().filter(|v| !matches!(v, ScalarValue::Null));
        let query = match self.kind {
            Kind::Date | Kind::DateNanos => {
                let at: Vec<i128> = values.map(|v| nanos(v)).collect::<Option<_>>()?;
                let (low, high) = (*at.iter().min()?, *at.iter().max()?);
                if at.len() <= MAX_DATES.min(max) {
                    // A literal finer than the field equals no value of it.
                    if (!member || self.exact) && at.iter().any(|at| at % self.tick() != 0) {
                        return None;
                    }
                    let mut each: Vec<Query> = at
                        .iter()
                        .map(|&at| self.instants(Some(at), Some(at)))
                        .collect::<Option<_>>()?;
                    match each.len() {
                        1 => each.remove(0),
                        _ => Query::Any(each),
                    }
                } else if member && !self.exact {
                    return self.instants(Some(low), Some(high));
                } else {
                    return None;
                }
            }
            Kind::Bool => {
                let values: Vec<Value> = values
                    .map(|v| match v {
                        ScalarValue::Boolean(b) => Some(json!(b)),
                        _ => None,
                    })
                    .collect::<Option<_>>()?;
                self.terms(values)
            }
            Kind::Double => {
                let values: Vec<Value> = values
                    .map(|v| nonzero(v).map(|v| json!(v)))
                    .collect::<Option<_>>()?;
                if values.len() > max {
                    return None;
                }
                self.terms(values)
            }
            Kind::Float => return None,
            Kind::Id | Kind::Keyword | Kind::Text | Kind::Ip => {
                let values: Vec<&str> = values
                    .map(|v| self.string(v, member))
                    .collect::<Option<_>>()?;
                if values.len() > max {
                    return None;
                }
                match self.kind {
                    Kind::Id => Query::Leaf(json!({"ids": {"values": values}})),
                    _ => self.terms(values.into_iter().map(Value::from).collect()),
                }
            }
            _ => {
                let exact: Vec<i128> = values.map(|v| integer(v)).collect::<Option<_>>()?;
                let (least, most) = integer_range(self.kind)?;
                // A list may well hold values the field cannot.
                let held: Vec<i128> = exact
                    .into_iter()
                    .filter(|v| (least..=most).contains(v))
                    .collect();
                let (Some(low), Some(high)) = (held.iter().min(), held.iter().max()) else {
                    return None;
                };
                if held.len() > max {
                    let range = self.range(json!({"gte": number(*low), "lte": number(*high)}));
                    return (member && !self.exact).then_some(range);
                }
                self.terms(held.into_iter().map(number).collect())
            }
        };
        Some(match (member, self.exact) {
            (true, _) => self.or_older(query),
            // Without a value, neither `=` nor `<>` is true.
            (false, true) if self.kind != Kind::Id => {
                Query::All(vec![self.exists(true)?, query.not()])
            }
            (false, _) => query.not(),
        })
    }

    fn terms(&self, mut values: Vec<Value>) -> Query {
        let field = &self.search.field;
        Query::Leaf(match values.len() {
            1 => json!({"term": {field: {"value": values.remove(0)}}}),
            _ => json!({"terms": {field: values}}),
        })
    }

    fn range(&self, bounds: Value) -> Query {
        let field = &self.search.field;
        Query::Leaf(json!({"range": {field: bounds}}))
    }

    /// Nanoseconds between two values of a date field.
    fn tick(&self) -> i128 {
        match self.kind {
            Kind::DateNanos => 1,
            _ => 1_000_000,
        }
    }

    /// The instants from `low` to `high`, rounded down to the field's tick.
    fn instants(&self, low: Option<i128>, high: Option<i128>) -> Option<Query> {
        let bounds: Vec<(&str, i128)> = [("gte", low), ("lte", high)]
            .into_iter()
            .filter_map(|(key, at)| Some((key, at?)))
            .collect();
        self.instant_bounds(&bounds)
    }

    /// A range of instants, each rounded down to the field's tick.
    fn instant_bounds(&self, limits: &[(&str, i128)]) -> Option<Query> {
        let nanos = self.kind == Kind::DateNanos;
        let text = |at: i128| {
            // Years 1970 to 2262 fit a `date_nanos`. Other fields hold more,
            // but i64 nanoseconds end in 1677 and 2262 as well.
            if nanos && at < 0 {
                return None;
            }
            let at = i64::try_from(at.div_euclid(self.tick()) * self.tick()).ok()?;
            let format = match nanos {
                true => "%Y-%m-%dT%H:%M:%S%.9fZ",
                false => "%Y-%m-%dT%H:%M:%S%.3fZ",
            };
            Some(timestamp_ns_to_datetime(at)?.format(format).to_string())
        };
        let mut bounds = json!({"format": "strict_date_optional_time_nanos"});
        for &(key, at) in limits {
            bounds[key] = text(at)?.into();
        }
        Some(self.range(bounds))
    }

    /// An integer the field can hold.
    fn integer(&self, value: &ScalarValue) -> Option<Value> {
        let n = integer(value)?;
        let (least, most) = integer_range(self.kind)?;
        (least..=most).contains(&n).then(|| number(n))
    }

    /// A string as the index would hold it.
    fn string<'v>(&self, value: &'v ScalarValue, member: bool) -> Option<&'v str> {
        let ScalarValue::Utf8(s) = value else {
            return None;
        };
        let too_long = self
            .search
            .ignore_above
            .is_some_and(|limit| s.encode_utf16().count() as u64 > limit);
        if too_long || s.len() > MAX_TERM_BYTES {
            return None;
        }
        match self.kind {
            // One address has several spellings. Something else, such as a
            // network, is not an address.
            Kind::Ip if !member || s.parse::<IpAddr>().is_err() => None,
            _ if self.search.normalized && !member => None,
            _ => Some(s),
        }
    }
}

/// The documents with something in the index for `field`.
fn has(field: &str) -> Query {
    Query::Leaf(json!({"exists": {"field": field}}))
}

fn integer(value: &ScalarValue) -> Option<i128> {
    Some(match value {
        ScalarValue::Int32(v) => i128::from(*v),
        ScalarValue::Int64(v) => i128::from(*v),
        ScalarValue::Decimal128 { value, scale, .. } => {
            let unit = 10i128.checked_pow(u32::try_from(*scale).ok()?)?;
            (value % unit == 0).then_some(value / unit)?
        }
        _ => return None,
    })
}

/// An integer that fits an `i64` or a `u64` as JSON.
fn number(n: i128) -> Value {
    match i64::try_from(n) {
        Ok(n) => n.into(),
        Err(_) => (n as u64).into(),
    }
}

fn nonzero(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Float64(v) if v.is_finite() && *v != 0.0 => Some(*v),
        _ => None,
    }
}

/// A date or a timestamp without time zone, in nanoseconds since 1970.
fn nanos(value: &ScalarValue) -> Option<i128> {
    Some(match value {
        ScalarValue::Date32(days) => i128::from(*days) * 86_400_000_000_000,
        ScalarValue::Timestamp {
            value,
            unit,
            timezone: None,
        } => {
            i128::from(*value)
                * match unit {
                    TimeUnit::Second => 1_000_000_000,
                    TimeUnit::Millisecond => 1_000_000,
                    TimeUnit::Microsecond => 1_000,
                    TimeUnit::Nanosecond => 1,
                }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::Read;

    fn columns() -> Vec<Column> {
        let search = |field: &str, ignore_above, normalized| {
            Some(Search {
                field: field.into(),
                ignore_above,
                normalized,
                doc_values: true,
            })
        };
        [
            ("n", Kind::Int, search("n", None, false)),
            ("k", Kind::Keyword, search("k", None, false)),
            ("short", Kind::Keyword, search("short", Some(4), false)),
            ("low", Kind::Keyword, search("low", None, true)),
            ("body", Kind::Text, None),
            ("title", Kind::Text, search("title.raw", None, false)),
            ("t", Kind::Date, search("t", None, false)),
            ("tn", Kind::DateNanos, search("tn", None, false)),
            ("d", Kind::Double, search("d", None, false)),
            ("ip", Kind::Ip, search("ip", None, false)),
            ("u", Kind::UnsignedLong, search("u", None, false)),
            ("b", Kind::Bool, search("b", None, false)),
            ("_id", Kind::Id, search("_id", None, false)),
        ]
        .into_iter()
        .map(|(name, kind, search)| Column {
            name: name.into(),
            path: name.into(),
            kind,
            array: false,
            read: Read::Fields,
            search,
        })
        .collect()
    }

    fn col(name: &str) -> PlanExpr {
        PlanExpr::Column {
            index: columns().iter().position(|c| c.name == name).unwrap(),
            name: name.into(),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn int(v: i64) -> PlanExpr {
        lit(ScalarValue::Int64(v))
    }

    fn text(v: &str) -> PlanExpr {
        lit(ScalarValue::Utf8(v.into()))
    }

    fn bin(l: PlanExpr, op: BinaryOp, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op,
            right: Box::new(r),
            span: None,
        }
    }

    fn not(e: PlanExpr) -> PlanExpr {
        PlanExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: Box::new(e),
            span: None,
        }
    }

    fn in_list(e: PlanExpr, negated: bool, list: Vec<PlanExpr>) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(e),
            list,
            negated,
            span: None,
        }
    }

    fn is_null(e: PlanExpr) -> PlanExpr {
        PlanExpr::IsNull {
            expr: Box::new(e),
            span: None,
        }
    }

    /// The single conjunct a filter becomes.
    fn one(filter: PlanExpr) -> Option<Value> {
        let mut query = translate(&[filter], &columns(), 3)?;
        let parts = query["bool"]["filter"].as_array_mut().unwrap();
        assert_eq!(parts.len(), 1, "{parts:?}");
        Some(parts.remove(0))
    }

    fn must_not(query: Value) -> Value {
        json!({"bool": {"must_not": [query]}})
    }

    fn at(micros: i64) -> PlanExpr {
        lit(ScalarValue::Timestamp {
            value: micros,
            unit: TimeUnit::Microsecond,
            timezone: None,
        })
    }

    #[test]
    fn comparisons() {
        use BinaryOp::*;
        let term = json!({"term": {"n": {"value": 5}}});
        assert_eq!(one(bin(col("n"), Eq, int(5))).unwrap(), term);
        assert_eq!(one(bin(col("n"), NotEq, int(5))).unwrap(), must_not(term));
        assert_eq!(
            one(bin(int(5), Lt, col("n"))).unwrap(),
            json!({"range": {"n": {"gt": 5}}})
        );
        assert_eq!(
            one(not(bin(col("n"), Lt, int(5)))).unwrap(),
            json!({"range": {"n": {"gte": 5}}})
        );
        assert_eq!(
            one(col("b")).unwrap(),
            json!({"term": {"b": {"value": true}}})
        );
        assert_eq!(
            one(not(col("b"))).unwrap(),
            json!({"term": {"b": {"value": false}}})
        );
        assert_eq!(
            one(bin(col("_id"), Eq, text("a"))).unwrap(),
            json!({"ids": {"values": ["a"]}})
        );
    }

    #[test]
    fn values_a_field_cannot_hold_stay_local() {
        use BinaryOp::*;
        assert!(one(bin(col("n"), Lt, int(1 << 40))).is_none());
        assert!(one(bin(col("u"), Gt, int(-1))).is_none());
        let half = ScalarValue::Decimal128 {
            value: 15,
            precision: 2,
            scale: 1,
        };
        assert!(one(bin(col("n"), Gt, lit(half))).is_none());
        // In a list they only match nothing.
        assert_eq!(
            one(in_list(col("n"), false, vec![int(1), int(1 << 40)])).unwrap(),
            json!({"term": {"n": {"value": 1}}})
        );
        assert!(one(in_list(col("n"), false, vec![int(1 << 40)])).is_none());
        let max = ScalarValue::Decimal128 {
            value: u64::MAX.into(),
            precision: 20,
            scale: 0,
        };
        assert_eq!(
            one(bin(col("u"), Eq, lit(max))).unwrap(),
            json!({"term": {"u": {"value": u64::MAX}}})
        );
    }

    #[test]
    fn exact_queries_match_no_other_rows() {
        let exact = |filter: PlanExpr| translate_exact(&[filter], &columns(), 10)?.query;
        assert_eq!(translate_exact(&[], &columns(), 10), Some(Exact::default()));
        let term = json!({"term": {"n": {"value": 1}}});
        let all = |parts: Vec<Value>| json!({"bool": {"filter": parts}});
        let eq = |name: &str, value| bin(col(name), BinaryOp::Eq, value);
        assert_eq!(exact(eq("n", int(1))), Some(all(vec![term.clone()])));
        // NULL is not `<> 1`.
        let exists = json!({"exists": {"field": "n"}});
        assert_eq!(
            exact(not(eq("n", int(1)))),
            Some(all(vec![all(vec![exists, must_not(term)])]))
        );
        let nine = || int(9_999_999_999);
        for inexact in [
            eq("low", text("a")),
            eq("ip", text("::1")),
            not(eq("short", text("a"))),
            is_null(col("short")),
            bin(eq("n", int(1)), BinaryOp::And, eq("body", text("a"))),
            bin(eq("n", int(1)), BinaryOp::Or, eq("body", text("a"))),
            eq("n", nine()),
            in_list(col("n"), false, (0..11).map(int).collect()),
            // Between two milliseconds.
            eq("t", at(1)),
        ] {
            assert_eq!(exact(inexact.clone()), None, "{inexact:?}");
        }
        // One filter that stays local is enough.
        assert_eq!(
            translate_exact(&[eq("n", int(1)), eq("low", text("a"))], &columns(), 10),
            None
        );
        let bound = |op, micros| exact(bin(col("t"), op, at(micros))).unwrap().to_string();
        assert!(bound(BinaryOp::Lt, 1000).contains(r#""lt":"1970-01-01T00:00:00.001Z""#));
        assert!(bound(BinaryOp::Lt, 1001).contains(r#""lte":"1970-01-01T00:00:00.001Z""#));
        assert!(bound(BinaryOp::GtEq, 1000).contains(r#""gte":"1970-01-01T00:00:00.001Z""#));
        assert!(bound(BinaryOp::GtEq, 1001).contains(r#""gt":"1970-01-01T00:00:00.001Z""#));
        assert!(bound(BinaryOp::Gt, 1001).contains(r#""gt":"1970-01-01T00:00:00.001Z""#));
    }

    #[test]
    fn strings() {
        use BinaryOp::*;
        let term = |f: &str, v: &str| json!({"term": {f: {"value": v}}});
        assert_eq!(one(bin(col("k"), Eq, text("a"))).unwrap(), term("k", "a"));
        assert!(one(bin(col("body"), Eq, text("a"))).is_none());
        assert!(one(bin(col("k"), Gt, text("a"))).is_none());
        // `ignore_above` counts UTF-16 units.
        assert_eq!(
            one(bin(col("short"), Eq, text("abcd"))).unwrap(),
            term("short", "abcd")
        );
        assert!(one(bin(col("short"), Eq, text("abcde"))).is_none());
        assert!(one(bin(col("short"), Eq, text("😀😀😀"))).is_none());
        assert!(one(bin(col("short"), NotEq, text("a"))).is_some());
        // A normalizer.
        assert!(one(bin(col("low"), Eq, text("A"))).is_some());
        assert!(one(bin(col("low"), NotEq, text("A"))).is_none());
        // Addresses.
        assert!(one(bin(col("ip"), Eq, text("::1"))).is_some());
        assert!(one(bin(col("ip"), NotEq, text("::1"))).is_none());
        assert!(one(bin(col("ip"), Eq, text("10.0.0.0/8"))).is_none());
    }

    #[test]
    fn null_tests_know_what_the_index_leaves_out() {
        let exists = |f: &str| json!({"exists": {"field": f}});
        assert_eq!(one(is_null(col("k"))).unwrap(), must_not(exists("k")));
        assert_eq!(one(not(is_null(col("k")))).unwrap(), exists("k"));
        // NULL or too long: Arneb tells them apart.
        assert!(one(is_null(col("short"))).is_some());
        assert!(one(not(is_null(col("short")))).is_none());
        assert!(one(is_null(col("body"))).is_none());
    }

    /// Documents from before `title.raw` was added.
    #[test]
    fn texts_without_the_subfield_are_found() {
        use BinaryOp::*;
        let exists = |f: &str| json!({"exists": {"field": f}});
        let or_older = |query: Value| {
            let older =
                json!({"bool": {"filter": [exists("title"), must_not(exists("title.raw"))]}});
            json!({"bool": {"should": [query, older], "minimum_should_match": 1}})
        };
        let term = json!({"term": {"title.raw": {"value": "a"}}});
        assert_eq!(
            one(bin(col("title"), Eq, text("a"))).unwrap(),
            or_older(term.clone())
        );
        assert_eq!(
            one(in_list(col("title"), false, vec![text("a"), text("b")])).unwrap(),
            or_older(json!({"terms": {"title.raw": ["a", "b"]}}))
        );
        assert_eq!(
            one(not(is_null(col("title")))).unwrap(),
            or_older(exists("title.raw"))
        );
        // These match a document without the subfield anyway.
        assert_eq!(
            one(bin(col("title"), NotEq, text("a"))).unwrap(),
            must_not(term)
        );
        assert_eq!(
            one(is_null(col("title"))).unwrap(),
            must_not(exists("title.raw"))
        );
    }

    #[test]
    fn lists() {
        let ints = |v: &[i64]| v.iter().map(|v| int(*v)).collect::<Vec<_>>();
        let terms = json!({"terms": {"n": [1, 2, 3]}});
        assert_eq!(
            one(in_list(col("n"), false, ints(&[1, 2, 3]))).unwrap(),
            terms
        );
        assert_eq!(
            one(in_list(col("n"), true, ints(&[1, 2, 3]))).unwrap(),
            must_not(terms)
        );
        // A long list is a range, which holds more.
        assert_eq!(
            one(in_list(col("n"), false, ints(&[9, 1, 2, 3]))).unwrap(),
            json!({"range": {"n": {"gte": 1, "lte": 9}}})
        );
        assert!(one(in_list(col("n"), true, ints(&[9, 1, 2, 3]))).is_none());
        let null = || lit(ScalarValue::Null);
        assert!(one(in_list(col("n"), false, vec![int(1), null()])).is_some());
        assert!(one(in_list(col("n"), true, vec![int(1), null()])).is_none());
        assert!(one(in_list(col("n"), false, vec![null()])).is_none());
    }

    #[test]
    fn dates_are_rounded_to_more_rows() {
        use BinaryOp::*;
        let range = |f: &str, bounds: Value| {
            let mut bounds = bounds;
            bounds["format"] = "strict_date_optional_time_nanos".into();
            json!({"range": {f: bounds}})
        };
        let second = "1970-01-01T00:00:01.000Z";
        assert_eq!(
            one(bin(col("t"), Gt, at(1_000_500))).unwrap(),
            range("t", json!({"gte": second}))
        );
        assert_eq!(
            one(bin(col("t"), Lt, at(1_000_500))).unwrap(),
            range("t", json!({"lte": second}))
        );
        assert_eq!(
            one(bin(col("t"), Lt, at(-1))).unwrap(),
            range("t", json!({"lte": "1969-12-31T23:59:59.999Z"}))
        );
        assert!(one(bin(col("t"), NotEq, at(1_000_000))).is_some());
        assert!(one(bin(col("t"), NotEq, at(1_000_500))).is_none());
        assert_eq!(
            one(bin(col("tn"), Eq, at(1))).unwrap(),
            range(
                "tn",
                json!({"gte": "1970-01-01T00:00:00.000001000Z", "lte": "1970-01-01T00:00:00.000001000Z"})
            )
        );
        assert!(one(bin(col("tn"), Gt, at(-1))).is_none());
        assert_eq!(
            one(bin(col("t"), GtEq, lit(ScalarValue::Date32(1)))).unwrap(),
            range("t", json!({"gte": "1970-01-02T00:00:00.000Z"}))
        );
    }

    #[test]
    fn doubles_leave_zero_to_arneb() {
        use BinaryOp::*;
        let f = |v| lit(ScalarValue::Float64(v));
        assert_eq!(
            one(bin(col("d"), GtEq, f(1.5))).unwrap(),
            json!({"range": {"d": {"gte": 1.5}}})
        );
        for v in [0.0, -0.0, f64::NAN, f64::INFINITY] {
            assert!(one(bin(col("d"), GtEq, f(v))).is_none(), "{v}");
        }
    }

    #[test]
    fn a_part_that_stays_local_widens_the_query() {
        use BinaryOp::*;
        let local = || bin(col("body"), Eq, text("a"));
        let sent = || bin(col("n"), Eq, int(1));
        assert!(one(bin(local(), And, sent())).is_some());
        assert!(one(bin(local(), Or, sent())).is_none());
        assert!(one(not(bin(local(), And, sent()))).is_none());
        assert!(one(not(bin(local(), Or, sent()))).is_some());
        assert!(one(local()).is_none());
    }

    #[test]
    fn queries_a_server_refuses_are_not_sent() {
        use BinaryOp::*;
        // A chain of ORs is one level.
        let chain = |n: i64| {
            (1..n).fold(bin(col("n"), Eq, int(0)), |all, i| {
                bin(all, Or, bin(col("n"), Eq, int(i)))
            })
        };
        let query = one(chain(100)).unwrap();
        assert_eq!(query["bool"]["should"].as_array().unwrap().len(), 100);
        assert!(one(chain(3000)).is_none(), "too many clauses");
        let nested = |n: i64| {
            (1..n).fold(bin(col("n"), Eq, int(0)), |all, i| {
                let op = if i % 2 == 0 { And } else { Or };
                bin(all, op, bin(col("n"), Eq, int(i)))
            })
        };
        assert!(one(nested(6)).is_some());
        assert!(one(nested(40)).is_none(), "nested too deep");
    }
}
