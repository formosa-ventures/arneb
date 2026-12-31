//! `PlanExpr` filters → a query document.
//!
//! The query only has to match *at least* the documents Arneb keeps: Arneb
//! filters them again. A part that cannot be translated safely is left out.
//! What needs care:
//!
//! - MongoDB compares only values of the same type (all numbers are one), so
//!   a literal must be sent in the type the documents have.
//! - `{a: {$ne: null}}` does not match an array that has a null in it.
//! - `NOT (a < 1)` is true for NaN in SQL, `{a: {$gte: 1}}` does not match it.
//! - Under a collation other strings are equal than in SQL.
//! - Binary values are ordered by length and subtype first.
//!
//! `NULL` needs no care: where SQL says NULL, Arneb drops the row itself. A
//! value of another type than the column's may be left out by the query; it is
//! an error only if it is read.

use arneb_common::stack::with_room;
use arneb_common::types::{struct_field_position, DataType, ScalarValue, TimeUnit};
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::{BinaryOp, UnaryOp};
use bson::{doc, Bson, DateTime, Decimal128, Document};

use crate::schema::{double_from_int, Field, Kind};

/// The server refuses documents nested deeper than 100.
const MAX_DEPTH: usize = 30;
/// More conditions than this are not sent.
const MAX_CLAUSES: usize = 1000;
/// Bytes of the values in one list; a query has at most 16 MB.
const MAX_LIST_BYTES: usize = 4 << 20;

/// A query under construction.
#[derive(Debug, Clone, PartialEq)]
enum Query {
    All(Vec<Query>),
    Any(Vec<Query>),
    Leaf(Document),
}

impl Query {
    /// `(nesting, clauses)`.
    fn size(&self) -> (usize, usize) {
        match self {
            Query::Leaf(_) => (0, 1),
            Query::All(parts) | Query::Any(parts) => parts
                .iter()
                .map(Query::size)
                .fold((1, 1), |(d, c), (pd, pc)| (d.max(pd + 1), c + pc)),
        }
    }

    fn render(self) -> Document {
        let list =
            |parts: Vec<Query>| -> Vec<Document> { parts.into_iter().map(Query::render).collect() };
        match self {
            Query::Leaf(document) => document,
            Query::All(parts) => doc! {"$and": list(parts)},
            Query::Any(parts) => doc! {"$or": list(parts)},
        }
    }
}

/// Conditions that every document the filters keep meets, each a query of
/// its own. `max_list` is the longest `IN` list sent as a list; `strings`
/// tells whether strings can be compared, that is, there is no collation.
pub(crate) fn translate(
    filters: &[PlanExpr],
    columns: &[Field],
    max_list: usize,
    strings: bool,
) -> Vec<Document> {
    let ctx = Ctx {
        columns,
        max_list,
        strings,
    };
    let mut parts = Vec::new();
    let mut clauses = 0;
    for filter in filters {
        let conjuncts = match ctx.matching(filter, true) {
            None => continue,
            Some(Query::All(parts)) => parts,
            Some(other) => vec![other],
        };
        for part in conjuncts {
            let (depth, size) = part.size();
            if depth < MAX_DEPTH && clauses + size <= MAX_CLAUSES {
                clauses += size;
                parts.push(part.render());
            }
        }
    }
    parts
}

/// Whether a path in a query or projection can name the field: one with a
/// dot would be taken for a field in an object.
pub(crate) fn addressable(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('$') && !name.contains('.')
}

struct Ctx<'a> {
    columns: &'a [Field],
    max_list: usize,
    strings: bool,
}

impl<'a> Ctx<'a> {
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
                let (target, op, value) = match (self.target(left), self.target(right)) {
                    (Some(target), None) => (target, *op, literal(right)?),
                    (None, Some(target)) => (target, flip(*op)?, literal(left)?),
                    _ => return None,
                };
                self.compare(&target, op, value, wanted)
            }
            PlanExpr::IsNull { expr, .. } => self.is_null(&self.field(expr)?, wanted),
            PlanExpr::IsNotNull { expr, .. } => self.is_null(&self.field(expr)?, !wanted),
            PlanExpr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                let values: Vec<&ScalarValue> = list.iter().map(literal).collect::<Option<_>>()?;
                self.in_list(&self.target(expr)?, &values, *negated != wanted)
            }
            PlanExpr::Between {
                expr,
                negated,
                low,
                high,
                ..
            } => {
                let target = self.target(expr)?;
                let within = *negated != wanted;
                let parts = [
                    self.compare(&target, BinaryOp::GtEq, literal(low)?, within),
                    self.compare(&target, BinaryOp::LtEq, literal(high)?, within),
                ];
                if within {
                    let parts: Vec<Query> = parts.into_iter().flatten().collect();
                    (!parts.is_empty()).then_some(Query::All(parts))
                } else {
                    Some(Query::Any(parts.into_iter().collect::<Option<_>>()?))
                }
            }
            // A boolean column by itself.
            PlanExpr::Column { .. } | PlanExpr::GetField(_) => {
                let target = self.target(expr)?;
                self.in_list(&target, &[&ScalarValue::Boolean(wanted)], true)
            }
            _ => None,
        }
    }

    /// The field `expr` stands for, also under a cast that keeps its values.
    fn target(&self, expr: &PlanExpr) -> Option<Target<'a>> {
        match expr {
            PlanExpr::Cast {
                expr, data_type, ..
            } => {
                let target = self.field(expr)?;
                keeps_values(target.kind, data_type).then_some(target)
            }
            _ => self.field(expr),
        }
    }

    fn field(&self, expr: &PlanExpr) -> Option<Target<'a>> {
        match expr {
            PlanExpr::Column { index, .. } => {
                let column = self.columns.get(*index)?;
                addressable(&column.name).then(|| Target {
                    path: column.name.clone(),
                    kind: &column.kind,
                })
            }
            PlanExpr::GetField(pair) => {
                let (object, name) = pair.as_ref();
                let object = with_room(|| self.field(object))?;
                let Kind::Row(fields) = object.kind else {
                    return None;
                };
                let i = struct_field_position(fields.iter().map(|f| f.name.as_str()), name)?;
                let field = &fields[i];
                addressable(&field.name).then(|| Target {
                    path: format!("{}.{}", object.path, field.name),
                    kind: &field.kind,
                })
            }
            _ => None,
        }
    }

    fn is_null(&self, target: &Target<'_>, null: bool) -> Option<Query> {
        let path = &target.path;
        Some(Query::Leaf(if null {
            // Also matches a missing field. MongoDB 8 stopped taking the old
            // type `undefined` for null.
            doc! {"$or": [{path: Bson::Null}, {path: {"$type": 6}}]}
        } else if matches!(target.kind, Kind::Array(_) | Kind::Json) {
            doc! {path: {"$exists": true}}
        } else {
            doc! {path: {"$ne": Bson::Null}}
        }))
    }

    /// The rows on which `target op value` is `wanted`.
    fn compare(
        &self,
        target: &Target<'_>,
        op: BinaryOp,
        value: &ScalarValue,
        wanted: bool,
    ) -> Option<Query> {
        let negated = match op {
            BinaryOp::Eq => return self.in_list(target, &[value], wanted),
            BinaryOp::NotEq => return self.in_list(target, &[value], !wanted),
            BinaryOp::Lt => BinaryOp::GtEq,
            BinaryOp::LtEq => BinaryOp::Gt,
            BinaryOp::Gt => BinaryOp::LtEq,
            BinaryOp::GtEq => BinaryOp::Lt,
            _ => return None,
        };
        let key = match if wanted { op } else { negated } {
            BinaryOp::Lt => "$lt",
            BinaryOp::LtEq => "$lte",
            BinaryOp::Gt => "$gt",
            _ => "$gte",
        };
        let (value, exact) = self.value(target.kind, value)?;
        // An instant between two milliseconds was rounded down.
        let key = match key {
            "$lt" if !exact => "$lte",
            key => key,
        };
        let path = &target.path;
        let range = Query::Leaf(doc! {path: {key: value}});
        Some(
            if !wanted && matches!(target.kind, Kind::Double | Kind::Real) {
                Query::Any(vec![range, Query::Leaf(doc! {path: f64::NAN})])
            } else {
                range
            },
        )
    }

    /// The rows whose value is in the list (`member`), or is not.
    fn in_list(&self, target: &Target<'_>, values: &[&ScalarValue], member: bool) -> Option<Query> {
        // A NULL never makes `IN` true, and keeps `NOT IN` from being so.
        let has_null = values.iter().any(|v| matches!(v, ScalarValue::Null));
        if has_null && !member {
            return None;
        }
        let mut list = Vec::with_capacity(values.len());
        for value in values.iter().filter(|v| !matches!(v, ScalarValue::Null)) {
            // No value of the field equals one that is not exact.
            if let (value, true) = self.value(target.kind, value)? {
                list.push(value);
            }
        }
        let path = &target.path;
        if list.is_empty() {
            return None;
        }
        let bytes: usize = list
            .iter()
            .map(|v| v.as_str().map_or(16, |s| s.len() + 8))
            .sum();
        if list.len() > self.max_list || bytes > MAX_LIST_BYTES {
            if !member {
                return None;
            }
            let (low, high) = range(list)?;
            return Some(Query::Leaf(doc! {path: {"$gte": low, "$lte": high}}));
        }
        Some(Query::Leaf(match (list.len(), member) {
            (1, true) => doc! {path: {"$eq": list.remove(0)}},
            (1, false) => doc! {path: {"$ne": list.remove(0)}},
            (_, true) => doc! {path: {"$in": list}},
            (_, false) => doc! {path: {"$nin": list}},
        }))
    }

    /// A literal as documents hold it, and whether it is that very value: an
    /// instant is rounded down to the millisecond.
    fn value(&self, kind: &Kind, value: &ScalarValue) -> Option<(Bson, bool)> {
        let exact = |value: Bson| Some((value, true));
        match (kind, value) {
            (Kind::Boolean, ScalarValue::Boolean(v)) => exact((*v).into()),
            (Kind::Varchar, ScalarValue::Utf8(v)) if self.strings => exact(v.clone().into()),
            // Any other text is not how an ObjectId is written.
            (Kind::ObjectId, ScalarValue::Utf8(v))
                if v.len() == 24
                    && v.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) =>
            {
                exact(bson::oid::ObjectId::parse_str(v).ok()?.into())
            }
            (Kind::Date | Kind::Timestamp, _) => {
                let nanos = nanos(value)?;
                let millis = i64::try_from(nanos.div_euclid(1_000_000)).ok()?;
                Some((
                    DateTime::from_millis(millis).into(),
                    nanos.rem_euclid(1_000_000) == 0,
                ))
            }
            (
                Kind::TinyInt
                | Kind::SmallInt
                | Kind::Integer
                | Kind::BigInt
                | Kind::Decimal { .. },
                ScalarValue::Int32(_) | ScalarValue::Int64(_) | ScalarValue::Decimal128 { .. },
            ) => exact(number(value)?),
            // The server compares 0.1 as a double with 0.1 as a decimal by
            // their exact values, which differ. Arneb compares two doubles.
            (
                Kind::Real | Kind::Double,
                ScalarValue::Float32(_) | ScalarValue::Float64(_) | ScalarValue::Int32(_),
            ) => exact(number(value)?),
            (Kind::Real | Kind::Double, ScalarValue::Int64(v)) => {
                exact(double_from_int(*v)?.into())
            }
            _ => None,
        }
    }
}

struct Target<'a> {
    path: String,
    kind: &'a Kind,
}

/// The least and the greatest of a list. Its values have one type, but for
/// numbers; those are not compared here if they have several.
fn range(list: Vec<Bson>) -> Option<(Bson, Bson)> {
    fn bounds<T: PartialOrd + Clone + Into<Bson>>(values: Option<Vec<T>>) -> Option<(Bson, Bson)> {
        let values = values?;
        let mut low = values.first()?;
        let mut high = low;
        for value in &values {
            if value < low {
                low = value;
            }
            if value > high {
                high = value;
            }
        }
        Some((low.clone().into(), high.clone().into()))
    }
    match list.first()? {
        Bson::Int64(_) => bounds(list.iter().map(Bson::as_i64).collect()),
        Bson::Double(_) => bounds(list.iter().map(Bson::as_f64).collect()),
        Bson::DateTime(_) => bounds(list.iter().map(|v| v.as_datetime().copied()).collect()),
        Bson::ObjectId(_) => bounds(list.iter().map(Bson::as_object_id).collect()),
        Bson::String(_) => bounds(
            list.iter()
                .map(|v| v.as_str().map(str::to_string))
                .collect(),
        ),
        _ => None,
    }
}

/// Whether a cast of this kind to `to` keeps every value it does not fail
/// on. Where it fails, no comparison with the result is true.
fn keeps_values(kind: &Kind, to: &DataType) -> bool {
    use DataType as T;
    match (kind, to) {
        (
            Kind::TinyInt | Kind::SmallInt | Kind::Integer | Kind::BigInt,
            T::Int8 | T::Int16 | T::Int32 | T::Int64,
        )
        | (Kind::Integer, T::Float64)
        | (Kind::TinyInt | Kind::SmallInt, T::Float32 | T::Float64)
        | (Kind::Real, T::Float64) => true,
        (
            Kind::TinyInt | Kind::SmallInt | Kind::Integer | Kind::BigInt,
            T::Decimal128 { scale, .. },
        ) => *scale >= 0,
        (Kind::Decimal { scale: from, .. }, T::Decimal128 { scale, .. }) => {
            i16::from(*scale) >= i16::from(*from)
        }
        (
            Kind::Date | Kind::Timestamp,
            T::Timestamp {
                unit: TimeUnit::Millisecond | TimeUnit::Microsecond | TimeUnit::Nanosecond,
                timezone: None,
            },
        ) => true,
        (kind, to) => kind.data_type() == *to,
    }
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

/// A finite number. The server compares numbers of all types by value.
fn number(value: &ScalarValue) -> Option<Bson> {
    Some(match value {
        ScalarValue::Int32(v) => i64::from(*v).into(),
        ScalarValue::Int64(v) => (*v).into(),
        ScalarValue::Float32(v) if v.is_finite() => f64::from(*v).into(),
        ScalarValue::Float64(v) if v.is_finite() => (*v).into(),
        ScalarValue::Decimal128 { value, scale, .. } => {
            let unit = 10i128.checked_pow(u32::try_from(*scale).ok()?)?;
            match i64::try_from(value / unit) {
                Ok(whole) if value % unit == 0 => whole.into(),
                // More digits than a `Decimal128` has would be rounded.
                _ if value.unsigned_abs() >= 10u128.pow(34) => return None,
                _ => format!("{value}E-{scale}")
                    .parse::<Decimal128>()
                    .ok()?
                    .into(),
            }
        }
        _ => return None,
    })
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
            let unit = match unit {
                TimeUnit::Second => 1_000_000_000,
                TimeUnit::Millisecond => 1_000_000,
                TimeUnit::Microsecond => 1000,
                TimeUnit::Nanosecond => 1,
            };
            i128::from(*value) * unit
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, kind: Kind) -> Field {
        Field {
            name: name.into(),
            kind,
        }
    }

    fn columns() -> Vec<Field> {
        vec![
            field("i", Kind::BigInt),
            field("d", Kind::Double),
            field("s", Kind::Varchar),
            field("at", Kind::Timestamp),
            field("id", Kind::ObjectId),
            field("tags", Kind::Array(Box::new(Kind::Varchar))),
            field("o", Kind::Row(vec![field("City", Kind::Varchar)])),
            field("a.b", Kind::BigInt),
            field("ok", Kind::Boolean),
            field("j", Kind::Json),
            field("bin", Kind::Varbinary),
            field(
                "dec",
                Kind::Decimal {
                    precision: 38,
                    scale: 2,
                },
            ),
        ]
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

    fn not(expr: PlanExpr) -> PlanExpr {
        PlanExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: Box::new(expr),
            span: None,
        }
    }

    fn within(expr: PlanExpr, list: Vec<PlanExpr>, negated: bool) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(expr),
            list,
            negated,
            span: None,
        }
    }

    fn sent(filter: PlanExpr) -> Vec<Document> {
        translate(&[filter], &columns(), 3, true)
    }

    #[test]
    fn comparisons() {
        use BinaryOp::*;
        assert_eq!(sent(op(col("i"), Gt, int(5))), [doc! {"i": {"$gt": 5_i64}}]);
        assert_eq!(sent(op(int(5), Gt, col("i"))), [doc! {"i": {"$lt": 5_i64}}]);
        assert_eq!(
            sent(op(col("s"), Eq, text("$x"))),
            [doc! {"s": {"$eq": "$x"}}]
        );
        assert_eq!(
            sent(op(col("s"), NotEq, text("a"))),
            [doc! {"s": {"$ne": "a"}}]
        );
        assert_eq!(sent(col("ok")), [doc! {"ok": {"$eq": true}}]);
        assert_eq!(sent(not(col("ok"))), [doc! {"ok": {"$eq": false}}]);
        // A field name with a dot is a path in a query.
        assert_eq!(sent(op(col("a.b"), Eq, int(5))), [] as [Document; 0]);
        assert_eq!(
            sent(op(col("bin"), Eq, lit(ScalarValue::Binary(vec![1])))),
            [] as [Document; 0]
        );
    }

    #[test]
    fn nan_is_kept_where_not_makes_it_true() {
        let less = || op(col("d"), BinaryOp::Lt, lit(ScalarValue::Float64(1.5)));
        assert_eq!(sent(less()), [doc! {"d": {"$lt": 1.5}}]);
        let sent = sent(not(less())).remove(0);
        let parts = sent.get_array("$or").unwrap();
        assert_eq!(parts[0], doc! {"d": {"$gte": 1.5}}.into());
        assert!(parts[1]
            .as_document()
            .unwrap()
            .get_f64("d")
            .unwrap()
            .is_nan());
    }

    #[test]
    fn decimals_are_compared_as_numbers() {
        let decimal = |value, scale| {
            lit(ScalarValue::Decimal128 {
                value,
                precision: 38,
                scale,
            })
        };
        let eq = |value, scale| sent(op(col("i"), BinaryOp::Eq, decimal(value, scale)));
        assert_eq!(eq(500, 2), [doc! {"i": {"$eq": 5_i64}}]);
        let half: Decimal128 = "-1.5".parse().unwrap();
        assert_eq!(eq(-15, 1), [doc! {"i": {"$eq": half}}]);
        assert_eq!(eq(10i128.pow(35) + 1, 1), [] as [Document; 0]);
    }

    #[test]
    fn instants_between_milliseconds() {
        use BinaryOp::*;
        let at = |millis| DateTime::from_millis(millis);
        assert_eq!(
            sent(op(col("at"), Lt, micros(5000))),
            [doc! {"at": {"$lt": at(5)}}]
        );
        assert_eq!(
            sent(op(col("at"), Lt, micros(5001))),
            [doc! {"at": {"$lte": at(5)}}]
        );
        assert_eq!(
            sent(op(col("at"), GtEq, micros(-1))),
            [doc! {"at": {"$gte": at(-1)}}]
        );
        for equal in [Eq, NotEq] {
            assert_eq!(
                sent(op(col("at"), equal, micros(5001))),
                [] as [Document; 0]
            );
        }
    }

    #[test]
    fn only_text_that_is_an_object_id_is_sent_as_one() {
        let id = "65a1b2c3d4e5f60718293a4b";
        let eq = |text_: &str| sent(op(col("id"), BinaryOp::Eq, text(text_)));
        assert_eq!(
            eq(id),
            [doc! {"id": {"$eq": bson::oid::ObjectId::parse_str(id).unwrap()}}]
        );
        assert_eq!(eq(&id.to_uppercase()), [] as [Document; 0]);
        assert_eq!(eq("65a1"), [] as [Document; 0]);
    }

    #[test]
    fn nulls() {
        let is_not_null = |name: &str| {
            sent(PlanExpr::IsNotNull {
                expr: Box::new(col(name)),
                span: None,
            })
        };
        assert_eq!(is_not_null("i"), [doc! {"i": {"$ne": Bson::Null}}]);
        assert_eq!(is_not_null("tags"), [doc! {"tags": {"$exists": true}}]);
        assert_eq!(is_not_null("j"), [doc! {"j": {"$exists": true}}]);
    }

    #[test]
    fn lists() {
        let null = || lit(ScalarValue::Null);
        let list = || vec![int(3), int(1), null()];
        assert_eq!(
            sent(within(col("i"), list(), false)),
            [doc! {"i": {"$in": [3_i64, 1_i64]}}]
        );
        assert_eq!(sent(within(col("i"), list(), true)), [] as [Document; 0]);
        let long = || (0..9).map(int).collect::<Vec<_>>();
        assert_eq!(
            sent(within(col("i"), long(), false)),
            [doc! {"i": {"$gte": 0_i64, "$lte": 8_i64}}]
        );
        assert_eq!(sent(within(col("i"), long(), true)), [] as [Document; 0]);
        assert_eq!(
            sent(within(
                col("s"),
                ["b", "a", "d", "c"].map(text).to_vec(),
                false
            )),
            [doc! {"s": {"$gte": "a", "$lte": "d"}}]
        );
    }

    #[test]
    fn fields_of_objects() {
        let city = |name: &str| PlanExpr::GetField(Box::new((col("o"), name.into())));
        assert_eq!(
            sent(op(city("city"), BinaryOp::Eq, text("Taipei"))),
            [doc! {"o.City": {"$eq": "Taipei"}}]
        );
        assert_eq!(
            sent(op(city("other"), BinaryOp::Eq, text("Taipei"))),
            [] as [Document; 0]
        );
    }

    #[test]
    fn an_or_needs_both_sides_and_an_and_one() {
        use BinaryOp::*;
        let known = || op(col("i"), Eq, int(1));
        let unknown = || op(col("a.b"), Eq, int(1));
        assert_eq!(sent(op(known(), Or, unknown())), [] as [Document; 0]);
        assert_eq!(
            sent(op(known(), And, unknown())),
            [doc! {"i": {"$eq": 1_i64}}]
        );
        assert_eq!(sent(not(op(known(), And, unknown()))), [] as [Document; 0]);
        assert_eq!(
            sent(op(known(), Or, op(col("i"), Gt, int(5)))),
            [doc! {"$or": [{"i": {"$eq": 1_i64}}, {"i": {"$gt": 5_i64}}]}]
        );
    }

    #[test]
    fn a_collation_keeps_strings_here() {
        let filters = [
            op(col("s"), BinaryOp::Eq, text("a")),
            op(col("i"), BinaryOp::Eq, int(1)),
        ];
        assert_eq!(
            translate(&filters, &columns(), 3, false),
            [doc! {"i": {"$eq": 1_i64}}]
        );
    }

    #[test]
    fn casts_that_change_values_are_not_seen_through() {
        let cast = |name: &str, data_type| {
            let cast = PlanExpr::Cast {
                expr: Box::new(col(name)),
                data_type,
                span: None,
            };
            sent(op(cast, BinaryOp::Eq, int(1)))
        };
        let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
        assert_eq!(cast("i", decimal(21, 2)).len(), 1);
        assert_eq!(cast("i", decimal(20, 2)).len(), 1);
        assert_eq!(cast("dec", decimal(38, 3)).len(), 1);
        assert_eq!(cast("dec", decimal(38, 1)).len(), 0);
        assert_eq!(cast("i", DataType::Float64).len(), 0);
        assert_eq!(cast("i", DataType::Int32).len(), 1);
        assert_eq!(cast("d", DataType::Int64).len(), 0);
    }
}
