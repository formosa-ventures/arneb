use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_rdbms::{Dialect, RemoteColumn};
use arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};

use crate::types::Kind;

/// ClickHouse SQL rendering.
///
/// ClickHouse compares the bytes of a `String`, so text filters are pushed
/// as they are. What it needs care with is mixed types:
///
/// - `1.5` is a `Float64`, so decimal literals are written as `Decimal256`,
///   which compares exactly with every column Arneb reads.
/// - `IN` converts its list to the column's type first: it refuses some
///   types and drops digits of others (`DateTime64(3) IN` a microsecond
///   literal). Only integers, strings, booleans and dates use it.
/// - Comparing two decimals, or a `DateTime64(9)` with a late date, fails
///   when their common scale does not fit. Those comparisons stay local.
#[derive(Debug, Default, Clone, Copy)]
pub struct ClickhouseDialect;

/// The range of `Date32` and `DateTime64`: 1900-01-01 to 2299-12-31, in days
/// since 1970-01-01. ClickHouse moves a literal outside it to the nearest
/// end.
const FIRST_DAY: i64 = -25_567;
const LAST_DAY: i64 = 120_529;
const DAY_MICROS: i64 = 86_400_000_000;

impl ClickhouseDialect {
    /// `sql`, a value of this kind, in the form the decoder reads.
    pub(crate) fn read_expression(kind: &Kind, sql: String) -> String {
        match kind {
            Kind::Text => format!("toString({sql})"),
            // `Date` and `DateTime` would arrive as plain numbers, `Date`
            // depending on the server's version.
            Kind::Date => format!("toDate32({sql})"),
            Kind::Instant => format!("toDateTime64({sql}, 6)"),
            // Moves the instant by the zone's offset, so that reading it as
            // UTC gives the zone's wall clock.
            Kind::Wall(zone) => format!(
                "fromUTCTimestamp(toDateTime64({sql}, 6), {})",
                quote_string(zone)
            ),
            Kind::WallNanos(zone) => {
                format!("fromUTCTimestamp({sql}, {})", quote_string(zone))
            }
            _ => sql,
        }
    }
}

impl Dialect for ClickhouseDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`"))
    }

    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        Some(match value {
            ScalarValue::Boolean(v) => v.to_string(),
            ScalarValue::Int32(v) => v.to_string(),
            ScalarValue::Int64(v) => v.to_string(),
            ScalarValue::Decimal128 { value, scale, .. } => render_decimal(*value, *scale)?,
            // Used for LIKE patterns, where `\` is an escape character:
            // those are matched in Arneb.
            ScalarValue::Utf8(s) if !s.contains('\\') => quote_string(s),
            ScalarValue::Date32(days) => {
                if !(FIRST_DAY..=LAST_DAY).contains(&i64::from(*days)) {
                    return None;
                }
                let date = date32_to_datetime(*days)?;
                format!("toDate32('{}')", date.format("%Y-%m-%d"))
            }
            ScalarValue::Timestamp { value, unit, .. } => {
                let micros = to_micros(*value, *unit)?;
                if !(FIRST_DAY * DAY_MICROS..(LAST_DAY + 1) * DAY_MICROS).contains(&micros) {
                    return None;
                }
                let at = timestamp_us_to_datetime(micros)?;
                format!(
                    "toDateTime64('{}', 6, 'UTC')",
                    at.format("%Y-%m-%d %H:%M:%S%.6f")
                )
            }
            _ => return None,
        })
    }

    fn render_literal_for(&self, column: &RemoteColumn, value: &ScalarValue) -> Option<String> {
        match (Kind::from_tag(&column.remote_type)?, value) {
            // `UInt64` is DECIMAL(20,0) in Arneb: write its literals as the
            // integers they are, which also lets ClickHouse use its indexes.
            (Kind::Int, ScalarValue::Decimal128 { value, scale, .. }) => {
                let unit = 10i128.checked_pow(u32::try_from(*scale).ok()?)?;
                let integer = (value % unit == 0).then_some(value / unit)?;
                (i128::from(i64::MIN)..=i128::from(u64::MAX))
                    .contains(&integer)
                    .then(|| integer.to_string())
            }
            (Kind::Str, ScalarValue::Utf8(s)) => Some(quote_string(s)),
            (Kind::Decimal, ScalarValue::Int32(v)) => render_decimal(i128::from(*v), 0),
            (Kind::Decimal, ScalarValue::Int64(v)) => render_decimal(i128::from(*v), 0),
            _ => self.render_literal(value),
        }
    }

    fn render_in_list(
        &self,
        column: &RemoteColumn,
        column_sql: &str,
        items: &[String],
        negated: bool,
    ) -> String {
        let not = if negated { "NOT " } else { "" };
        match Kind::from_tag(&column.remote_type) {
            Some(Kind::Bool | Kind::Int | Kind::Str | Kind::Date) => {
                format!("({column_sql} {not}IN ({}))", items.join(", "))
            }
            _ => {
                let any: Vec<String> = items
                    .iter()
                    .map(|item| format!("{column_sql} = {item}"))
                    .collect();
                format!("({not}({}))", any.join(" OR "))
            }
        }
    }

    fn comparable_columns(&self, left: &RemoteColumn, right: &RemoteColumn) -> bool {
        let decimal = |c: &RemoteColumn| Kind::from_tag(&c.remote_type) == Some(Kind::Decimal);
        !decimal(left) && !decimal(right)
    }

    fn select_expression(&self, column: &RemoteColumn) -> String {
        let name = self.quote_identifier(&column.name);
        match Kind::from_tag(&column.remote_type) {
            Some(kind) => Self::read_expression(&kind, name),
            None => name,
        }
    }

    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        matches!(
            Kind::from_tag(&column.remote_type),
            Some(Kind::Bool | Kind::Int | Kind::Decimal | Kind::Str | Kind::Date | Kind::Instant)
        )
    }

    fn empty_select_list(&self) -> &'static str {
        // ClickHouse needs at least one expression; the decoder of a
        // zero-column projection ignores it and only counts rows.
        "1"
    }
}

/// `s` as a string literal.
pub(crate) fn quote_string(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn to_micros(value: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => (value % 1_000 == 0).then_some(value / 1_000),
    }
}

/// `value × 10^-scale` as an exact `Decimal256`.
fn render_decimal(value: i128, scale: i8) -> Option<String> {
    let scale = usize::try_from(scale).ok()?;
    let sign = if value < 0 { "-" } else { "" };
    let digits = format!("{:0>width$}", value.unsigned_abs(), width = scale + 1);
    let (int, frac) = digits.split_at(digits.len() - scale);
    let point = if scale == 0 { "" } else { "." };
    Some(format!("toDecimal256('{sign}{int}{point}{frac}', {scale})"))
}

#[cfg(test)]
mod tests {
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_planner::PlanExpr;
    use arneb_rdbms::{build_select, translate_filters, RemoteTable, TranslateOptions};
    use arneb_sql_parser::ast::BinaryOp;

    use super::*;

    fn render(v: ScalarValue) -> Option<String> {
        ClickhouseDialect.render_literal(&v)
    }

    fn dec(value: i128, scale: i8) -> ScalarValue {
        ScalarValue::Decimal128 {
            value,
            precision: 38,
            scale,
        }
    }

    fn micros(value: i64, unit: TimeUnit) -> ScalarValue {
        ScalarValue::Timestamp {
            value,
            unit,
            timezone: None,
        }
    }

    #[test]
    fn names_and_strings_are_escaped() {
        assert_eq!(ClickhouseDialect.quote_identifier("select"), "`select`");
        assert_eq!(ClickhouseDialect.quote_identifier("a`b\\"), "`a\\`b\\\\`");
        assert_eq!(quote_string("O'B\\"), "'O\\'B\\\\'");
        assert_eq!(
            render(ScalarValue::Utf8("O'Brien".into())).unwrap(),
            "'O\\'Brien'"
        );
        assert!(render(ScalarValue::Utf8("50\\%".into())).is_none());
    }

    #[test]
    fn literals() {
        assert_eq!(render(ScalarValue::Boolean(true)).unwrap(), "true");
        assert_eq!(render(ScalarValue::Int64(-7)).unwrap(), "-7");
        assert_eq!(render(dec(12345, 2)).unwrap(), "toDecimal256('123.45', 2)");
        assert_eq!(render(dec(-5, 2)).unwrap(), "toDecimal256('-0.05', 2)");
        assert_eq!(render(dec(5, 0)).unwrap(), "toDecimal256('5', 0)");
        assert!(render(dec(5, -1)).is_none());
        assert!(render(ScalarValue::Float64(1.5)).is_none());
        assert_eq!(
            render(ScalarValue::Date32(10471)).unwrap(),
            "toDate32('1998-09-02')"
        );
        assert_eq!(
            render(micros(1_500, TimeUnit::Millisecond)).unwrap(),
            "toDateTime64('1970-01-01 00:00:01.500000', 6, 'UTC')"
        );
        assert!(render(micros(1_001, TimeUnit::Nanosecond)).is_none());
    }

    #[test]
    fn dates_outside_the_servers_range_are_refused() {
        let day = |d: i64| render(ScalarValue::Date32(d as i32));
        assert_eq!(day(FIRST_DAY).unwrap(), "toDate32('1900-01-01')");
        assert_eq!(day(LAST_DAY).unwrap(), "toDate32('2299-12-31')");
        assert!(day(FIRST_DAY - 1).is_none() && day(LAST_DAY + 1).is_none());
        let at = |us: i64| render(micros(us, TimeUnit::Microsecond));
        assert!(at(FIRST_DAY * DAY_MICROS).unwrap().contains("1900-01-01"));
        assert!(at((LAST_DAY + 1) * DAY_MICROS - 1)
            .unwrap()
            .contains("2299-12-31 23:59:59.999999"));
        assert!(at(FIRST_DAY * DAY_MICROS - 1).is_none());
        assert!(at((LAST_DAY + 1) * DAY_MICROS).is_none());
    }

    /// One column of each kind.
    fn table() -> (Vec<ColumnInfo>, RemoteTable) {
        let ts = |tz: Option<&str>| DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: tz.map(String::from),
        };
        let d = |precision, scale| DataType::Decimal128 { precision, scale };
        let cols = [
            ("k", DataType::Int64, Kind::Int),
            ("u", d(20, 0), Kind::Int),
            ("m", d(15, 2), Kind::Decimal),
            ("s", DataType::Utf8, Kind::Str),
            ("e", DataType::Utf8, Kind::Text),
            ("d", DataType::Date32, Kind::Date),
            ("t", ts(None), Kind::Instant),
            ("w", ts(None), Kind::Wall("Asia/Taipei".into())),
            ("f", DataType::Utf8, Kind::FixedStr),
            ("m2", d(15, 2), Kind::Decimal),
        ];
        let schema = cols
            .iter()
            .map(|(n, t, _)| ColumnInfo {
                name: n.to_string(),
                data_type: t.clone(),
                nullable: true,
            })
            .collect();
        let remote = RemoteTable {
            schema: "db".into(),
            name: "t".into(),
            columns: cols
                .iter()
                .map(|(n, _, kind)| RemoteColumn {
                    name: n.to_string(),
                    remote_type: kind.tag(),
                })
                .collect(),
        };
        (schema, remote)
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    fn bin(l: PlanExpr, op: BinaryOp, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op,
            right: Box::new(r),
            span: None,
        }
    }

    fn in_list(index: usize, negated: bool, values: Vec<ScalarValue>) -> PlanExpr {
        PlanExpr::InList {
            expr: Box::new(col(index)),
            list: values.into_iter().map(lit).collect(),
            negated,
            span: None,
        }
    }

    fn translate(filter: PlanExpr) -> Option<String> {
        let (schema, remote) = table();
        translate_filters(
            &[filter],
            &schema,
            &remote,
            &ClickhouseDialect,
            TranslateOptions::default(),
        )
        .conjuncts
        .pop()
    }

    #[test]
    fn literals_take_the_columns_type() {
        let eq = |c, v| translate(bin(col(c), BinaryOp::Eq, lit(v)));
        assert_eq!(eq(0, ScalarValue::Int32(3)).unwrap(), "(`k` = 3)");
        assert_eq!(eq(1, dec(900, 2)).unwrap(), "(`u` = 9)");
        assert_eq!(
            eq(1, dec(u64::MAX.into(), 0)).unwrap(),
            "(`u` = 18446744073709551615)"
        );
        // Not an integer a column can hold: no exact remote form.
        assert!(eq(1, dec(950, 2)).is_none());
        assert!(eq(1, dec(i128::from(u64::MAX) + 1, 0)).is_none());
        assert_eq!(
            eq(2, ScalarValue::Int64(5)).unwrap(),
            "(`m` = toDecimal256('5', 0))"
        );
        assert_eq!(
            translate(bin(lit(dec(5, 1)), BinaryOp::Lt, col(2))).unwrap(),
            "(toDecimal256('0.5', 1) < `m`)"
        );
    }

    #[test]
    fn a_backslash_is_compared_but_not_matched() {
        let with = |op| translate(bin(col(3), op, lit(ScalarValue::Utf8("a\\b".into()))));
        assert_eq!(with(BinaryOp::Eq).unwrap(), "(`s` = 'a\\\\b')");
        assert!(with(BinaryOp::Like).is_none());
    }

    #[test]
    fn in_lists() {
        assert_eq!(
            translate(in_list(1, true, vec![dec(1, 0), dec(2, 0)])).unwrap(),
            "(`u` NOT IN (1, 2))"
        );
        assert_eq!(
            translate(in_list(2, true, vec![dec(1, 1), dec(2, 1)])).unwrap(),
            "(NOT (`m` = toDecimal256('0.1', 1) OR `m` = toDecimal256('0.2', 1)))"
        );
        assert_eq!(
            translate(in_list(6, false, vec![micros(0, TimeUnit::Microsecond)])).unwrap(),
            "((`t` = toDateTime64('1970-01-01 00:00:00.000000', 6, 'UTC')))"
        );
    }

    #[test]
    fn what_stays_local() {
        let text = |c| {
            translate(bin(
                col(c),
                BinaryOp::Eq,
                lit(ScalarValue::Utf8("a".into())),
            ))
        };
        assert_eq!(text(3).unwrap(), "(`s` = 'a')");
        assert!(text(4).is_none(), "an enum");
        assert!(text(8).is_none(), "a FixedString");
        let ts = |c| {
            translate(bin(
                col(c),
                BinaryOp::Gt,
                lit(micros(0, TimeUnit::Microsecond)),
            ))
        };
        assert!(ts(6).is_some());
        assert!(ts(7).is_none(), "a wall clock that repeats an hour");
        assert!(
            translate(bin(col(2), BinaryOp::Eq, col(9))).is_none(),
            "two decimals can overflow"
        );
        assert_eq!(
            translate(bin(col(0), BinaryOp::Eq, col(1))).unwrap(),
            "(`k` = `u`)"
        );
    }

    #[test]
    fn select_list_converts_and_where_does_not() {
        let (_, remote) = table();
        let t = arneb_rdbms::Translation {
            conjuncts: vec!["(`d` = toDate32('2020-01-01'))".into()],
            complete: true,
            ..Default::default()
        };
        assert_eq!(
            build_select(
                &remote,
                Some(&[4, 5, 6, 7, 0]),
                &t,
                None,
                Some(3),
                &ClickhouseDialect
            )
            .unwrap(),
            "SELECT toString(`e`), toDate32(`d`), toDateTime64(`t`, 6), \
             fromUTCTimestamp(toDateTime64(`w`, 6), 'Asia/Taipei'), `k` \
             FROM `db`.`t` WHERE (`d` = toDate32('2020-01-01')) LIMIT 3"
        );
    }
}
