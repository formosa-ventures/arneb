use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_rdbms::{Dialect, RemoteColumn};
use arneb_sql_parser::ast::BinaryOp;
use arrow::temporal_conversions::{date32_to_datetime, timestamp_us_to_datetime};

use crate::types::Kind;

/// SQL Server SQL rendering.
///
/// A filter is sent only when SQL Server keeps exactly the rows Arneb would.
/// Where they differ, the filter stays in Arneb:
///
/// - Strings: `=` ignores trailing spaces under every collation, and case
///   under the default ones. No string comparison is sent, nor `LIKE`, whose
///   patterns also give `[` a meaning.
/// - Decimals: two decimals are compared in a type of at most 38 digits. When
///   both do not fit in one, SQL Server rounds or fails.
/// - `datetime`: its ticks of 1/300 s are read as milliseconds. A literal is
///   sent as a `datetime` if it is the millisecond of a tick.
/// - `datetime2(7)` and `datetimeoffset(7)`: Arneb cuts the seventh digit, so
///   only `>=` and `<` agree.
#[derive(Debug, Default, Clone, Copy)]
pub struct SqlServerDialect;

const MICROS_PER_DAY: i64 = 86_400_000_000;
/// Days since 1970-01-01 of 0001-01-01, 1753-01-01 (the first `datetime`)
/// and 9999-12-31.
const FIRST_DAY: i64 = -719_162;
const FIRST_DATETIME_DAY: i64 = -79_257;
const LAST_DAY: i64 = 2_932_896;

impl Dialect for SqlServerDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        format!("[{}]", ident.replace(']', "]]"))
    }

    /// Only integers: a literal of any other type depends on the column it is
    /// compared with.
    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        match value {
            ScalarValue::Int32(v) => Some(v.to_string()),
            // A longer number is a `numeric` in T-SQL, and a `bigint` column
            // compared with one is not read by a plain index range.
            ScalarValue::Int64(v) => Some(match i32::try_from(*v) {
                Ok(v) => v.to_string(),
                Err(_) => format!("CAST({v} AS bigint)"),
            }),
            _ => None,
        }
    }

    fn render_literal_for(&self, column: &RemoteColumn, value: &ScalarValue) -> Option<String> {
        let kind = Kind::from_tag(&column.remote_type)?;
        match (kind, value) {
            (Kind::Bit, ScalarValue::Boolean(v)) => Some(u8::from(*v).to_string()),
            (Kind::Int, ScalarValue::Int32(_) | ScalarValue::Int64(_)) => {
                self.render_literal(value)
            }
            (kind @ (Kind::Int | Kind::Decimal { .. } | Kind::Money { .. }), value) => {
                number_for(numeric_type(&kind)?, value)
            }
            (Kind::Date, ScalarValue::Date32(days)) => {
                if !(FIRST_DAY..=LAST_DAY).contains(&i64::from(*days)) {
                    return None;
                }
                let date = date32_to_datetime(*days)?;
                Some(format!("CAST('{}' AS date)", date.format("%Y-%m-%d")))
            }
            (
                kind @ (Kind::DateTime | Kind::DateTime2 { .. }),
                ScalarValue::Timestamp {
                    value,
                    unit,
                    timezone: None,
                },
            ) => {
                let micros = to_micros(*value, *unit)?;
                if kind == Kind::DateTime {
                    return datetime_literal(micros);
                }
                Some(format!(
                    "CAST('{}' AS datetime2(6))",
                    iso(micros, FIRST_DAY)?
                ))
            }
            (
                Kind::DateTimeOffset { .. },
                ScalarValue::Timestamp {
                    value,
                    unit,
                    timezone: Some(_),
                },
            ) => {
                let micros = to_micros(*value, *unit)?;
                Some(format!(
                    "CAST('{}+00:00' AS datetimeoffset(6))",
                    iso(micros, FIRST_DAY)?
                ))
            }
            _ => None,
        }
    }

    fn comparable_columns(&self, left: &RemoteColumn, right: &RemoteColumn) -> bool {
        let (Some(left), Some(right)) = (
            Kind::from_tag(&left.remote_type),
            Kind::from_tag(&right.remote_type),
        ) else {
            return false;
        };
        match (&left, &right) {
            // `money` outranks the integers, and a large `bigint` does not
            // fit in it.
            (Kind::Money { .. }, Kind::Int) | (Kind::Int, Kind::Money { .. }) => false,
            (
                Kind::Int | Kind::Decimal { .. } | Kind::Money { .. },
                Kind::Int | Kind::Decimal { .. } | Kind::Money { .. },
            ) => match (numeric_type(&left), numeric_type(&right)) {
                (Some(l), Some(r)) => have_common_type(l, r),
                _ => false,
            },
            (Kind::DateTime2 { precision: l }, Kind::DateTime2 { precision: r })
            | (Kind::DateTimeOffset { precision: l }, Kind::DateTimeOffset { precision: r }) => {
                *l <= 6 && *r <= 6
            }
            (Kind::Bit, Kind::Bit)
            | (Kind::Date, Kind::Date)
            | (Kind::DateTime, Kind::DateTime) => true,
            _ => false,
        }
    }

    fn pushable_comparison(&self, column: &RemoteColumn, op: BinaryOp) -> bool {
        match Kind::from_tag(&column.remote_type) {
            Some(Kind::DateTime2 { precision: 7 } | Kind::DateTimeOffset { precision: 7 }) => {
                matches!(op, BinaryOp::GtEq | BinaryOp::Lt)
            }
            _ => true,
        }
    }

    fn select_top(&self, n: usize) -> Option<String> {
        Some(format!("TOP ({n})"))
    }

    fn select_expression(&self, column: &RemoteColumn) -> String {
        let name = self.quote_identifier(&column.name);
        match Kind::from_tag(&column.remote_type) {
            Some(Kind::Money { precision }) => format!("CAST({name} AS decimal({precision}, 4))"),
            Some(Kind::ConvertedText(Some(n))) => format!("CAST({name} AS nvarchar({n}))"),
            Some(Kind::ConvertedText(None)) => format!("CAST({name} AS nvarchar(max))"),
            _ => name,
        }
    }

    /// Every readable column takes `IS [NOT] NULL`; which comparisons it
    /// takes follows from the literals and operators above.
    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        !matches!(
            Kind::from_tag(&column.remote_type),
            None | Some(Kind::Unsupported(_))
        )
    }

    fn empty_select_list(&self) -> &'static str {
        // The decoder of a zero-column projection only counts rows.
        "1"
    }
}

/// The (precision, scale) an exact number is compared in.
fn numeric_type(kind: &Kind) -> Option<(u32, u32)> {
    match kind {
        Kind::Int => Some((19, 0)),
        Kind::Decimal { precision, scale } => Some((u32::from(*precision), u32::from(*scale))),
        Kind::Money { precision } => Some((u32::from(*precision), 4)),
        _ => None,
    }
}

/// Whether one decimal type holds every value of both.
fn have_common_type((p1, s1): (u32, u32), (p2, s2): (u32, u32)) -> bool {
    (p1 - s1).max(p2 - s2) + s1.max(s2) <= 38
}

/// A number compared with a column of `column` = (precision, scale) that is
/// not an integer column, or a decimal compared with an integer one.
fn number_for(column: (u32, u32), value: &ScalarValue) -> Option<String> {
    let (value, scale) = match value {
        ScalarValue::Int32(v) => (i128::from(*v), 0),
        ScalarValue::Int64(v) => (i128::from(*v), 0),
        ScalarValue::Decimal128 { value, scale, .. } => (*value, u32::try_from(*scale).ok()?),
        _ => return None,
    };
    let digits = value.unsigned_abs().to_string();
    let precision = (digits.len() as u32).max(scale + 1);
    if !have_common_type(column, (precision, scale)) {
        return None;
    }
    let padded = format!("{digits:0>width$}", width = precision as usize);
    let (int, fraction) = padded.split_at((precision - scale) as usize);
    let sign = if value < 0 { "-" } else { "" };
    // The point keeps a whole number a `numeric`: compared with `money`, an
    // `int` would be converted to `money`, which can overflow.
    Some(format!("{sign}{int}.{fraction}"))
}

fn to_micros(value: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => (value % 1_000 == 0).then_some(value / 1_000),
    }
}

/// ISO 8601 text, which SQL Server reads alike under every language and
/// `DATEFORMAT`; `None` outside `first_day` to 9999-12-31.
fn iso(micros: i64, first_day: i64) -> Option<String> {
    if !(first_day..=LAST_DAY).contains(&micros.div_euclid(MICROS_PER_DAY)) {
        return None;
    }
    let time = timestamp_us_to_datetime(micros)?;
    Some(time.format("%Y-%m-%dT%H:%M:%S%.6f").to_string())
}

/// A `datetime` literal. Ticks are read as milliseconds that end in 0, 3 or
/// 7, one to one. With any other literal, SQL Server would round where
/// Arneb does not.
fn datetime_literal(micros: i64) -> Option<String> {
    let millis = micros.rem_euclid(1_000_000) / 1_000;
    if micros.rem_euclid(1_000) != 0 || !matches!(millis % 10, 0 | 3 | 7) {
        return None;
    }
    let text = iso(micros, FIRST_DATETIME_DAY)?;
    Some(format!("CAST('{}' AS datetime)", &text[..text.len() - 3]))
}

#[cfg(test)]
mod tests {
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_planner::PlanExpr;
    use arneb_rdbms::{build_select, translate_filters, RemoteTable, SplitPlan, TranslateOptions};

    use super::*;

    fn column(kind: Kind) -> RemoteColumn {
        RemoteColumn {
            name: "c".into(),
            remote_type: kind.tag(),
        }
    }

    fn render(kind: Kind, value: ScalarValue) -> Option<String> {
        SqlServerDialect.render_literal_for(&column(kind), &value)
    }

    fn dec(value: i128, scale: i8) -> ScalarValue {
        ScalarValue::Decimal128 {
            value,
            precision: 38,
            scale,
        }
    }

    fn ts(value: i64, timezone: Option<&str>) -> ScalarValue {
        ScalarValue::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: timezone.map(String::from),
        }
    }

    const MONEY: Kind = Kind::Money { precision: 19 };

    fn decimal(precision: u8, scale: u8) -> Kind {
        Kind::Decimal { precision, scale }
    }

    #[test]
    fn identifiers_use_brackets() {
        assert_eq!(SqlServerDialect.quote_identifier("a]b[c\""), "[a]]b[c\"]");
    }

    #[test]
    fn numbers() {
        let int = |v| render(Kind::Int, ScalarValue::Int64(v)).unwrap();
        assert_eq!(int(-7), "-7");
        assert_eq!(int(5_000_000_000), "CAST(5000000000 AS bigint)");
        assert_eq!(int(i64::MIN), "CAST(-9223372036854775808 AS bigint)");
        assert_eq!(render(Kind::Int, dec(150, 2)).unwrap(), "1.50");
        assert_eq!(render(decimal(15, 2), dec(-5, 2)).unwrap(), "-0.05");
        assert_eq!(render(decimal(15, 2), dec(7, 0)).unwrap(), "7.");
        assert_eq!(
            render(MONEY, ScalarValue::Int32(300_000)).unwrap(),
            "300000."
        );
        // Together more than 38 digits.
        assert_eq!(render(decimal(38, 0), dec(15, 1)), None);
        assert_eq!(
            render(decimal(38, 30), ScalarValue::Int32(123_456_789)),
            None
        );
        assert!(render(decimal(38, 30), ScalarValue::Int32(12_345_678)).is_some());
        assert_eq!(render(decimal(15, 2), ScalarValue::Float64(1.5)), None);
        // A literal always has a digit before the point: 39 with these.
        assert_eq!(render(decimal(38, 38), dec(1, 38)), None);
    }

    #[test]
    fn dates_and_times() {
        let date = |d| render(Kind::Date, ScalarValue::Date32(d));
        assert_eq!(date(10_471).unwrap(), "CAST('1998-09-02' AS date)");
        assert_eq!(date(-719_162).unwrap(), "CAST('0001-01-01' AS date)");
        assert_eq!(date(-719_163), None);
        assert_eq!(date(2_932_897), None);

        let dt2 = Kind::DateTime2 { precision: 6 };
        assert_eq!(
            render(dt2.clone(), ts(-1, None)).unwrap(),
            "CAST('1969-12-31T23:59:59.999999' AS datetime2(6))"
        );
        assert_eq!(render(dt2, ts(0, Some("UTC"))), None);
        assert_eq!(
            render(Kind::DateTimeOffset { precision: 7 }, ts(1, Some("UTC"))).unwrap(),
            "CAST('1970-01-01T00:00:00.000001+00:00' AS datetimeoffset(6))"
        );

        let dt = |micros| render(Kind::DateTime, ts(micros, None));
        assert_eq!(
            dt(0).unwrap(),
            "CAST('1970-01-01T00:00:00.000' AS datetime)"
        );
        assert!(dt(3_000).is_some() && dt(997_000).is_some());
        assert_eq!(dt(-3_000), dt(-3_000).filter(|s| s.contains("59.997")));
        // Not the milliseconds of a tick, or finer than one.
        assert_eq!(dt(1_000), None);
        assert_eq!(dt(3_333), None);
        // 1752 has no datetime.
        assert_eq!(dt(-79_258 * MICROS_PER_DAY), None);
        assert!(dt(-79_257 * MICROS_PER_DAY).unwrap().contains("1753-01-01"));
    }

    #[test]
    fn strings_are_never_compared() {
        for kind in [Kind::Text, Kind::ConvertedText(None), Kind::Guid, Kind::Xml] {
            assert_eq!(render(kind.clone(), ScalarValue::Utf8("a".into())), None);
            let c = column(kind);
            assert!(!SqlServerDialect.comparable_columns(&c, &c));
        }
        assert_eq!(
            SqlServerDialect.render_literal(&ScalarValue::Utf8("a%".into())),
            None
        );
    }

    #[test]
    fn column_pairs() {
        let same = |l: Kind, r: Kind| {
            let forward =
                SqlServerDialect.comparable_columns(&column(l.clone()), &column(r.clone()));
            assert_eq!(
                forward,
                SqlServerDialect.comparable_columns(&column(r), &column(l))
            );
            forward
        };
        let dt2 = |precision| Kind::DateTime2 { precision };
        assert!(same(Kind::Int, Kind::Int));
        assert!(same(Kind::Int, decimal(15, 2)));
        assert!(same(MONEY, decimal(15, 2)));
        assert!(same(dt2(0), dt2(6)));
        assert!(same(Kind::DateTime, Kind::DateTime));
        assert!(!same(Kind::Int, MONEY));
        assert!(!same(Kind::Int, decimal(38, 30)));
        assert!(!same(decimal(38, 0), decimal(38, 1)));
        assert!(!same(dt2(7), dt2(7)));
        // Ticks against microseconds.
        assert!(!same(Kind::DateTime, dt2(6)));
    }

    #[test]
    fn select_expressions() {
        let select = |kind| SqlServerDialect.select_expression(&column(kind));
        assert_eq!(select(Kind::Int), "[c]");
        assert_eq!(select(MONEY), "CAST([c] AS decimal(19, 4))");
        assert_eq!(
            select(Kind::ConvertedText(Some(20))),
            "CAST([c] AS nvarchar(20))"
        );
        assert_eq!(
            select(Kind::ConvertedText(None)),
            "CAST([c] AS nvarchar(max))"
        );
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

    /// (id bigint, name varchar, at datetime2(7))
    fn table() -> (Vec<ColumnInfo>, RemoteTable) {
        let columns = [
            ("id", DataType::Int64, Kind::Int),
            ("name", DataType::Utf8, Kind::Text),
            (
                "at",
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                },
                Kind::DateTime2 { precision: 7 },
            ),
        ];
        let schema = columns
            .iter()
            .map(|(n, t, _)| ColumnInfo {
                name: n.to_string(),
                data_type: t.clone(),
                nullable: true,
            })
            .collect();
        let remote = RemoteTable {
            schema: "dbo".into(),
            name: "t".into(),
            columns: columns
                .iter()
                .map(|(n, _, k)| RemoteColumn {
                    name: n.to_string(),
                    remote_type: k.tag(),
                })
                .collect(),
        };
        (schema, remote)
    }

    fn translate(filter: PlanExpr) -> Vec<String> {
        let (schema, remote) = table();
        translate_filters(
            &[filter],
            &schema,
            &remote,
            &SqlServerDialect,
            TranslateOptions::default(),
        )
        .conjuncts
    }

    #[test]
    fn a_cut_digit_leaves_two_operators() {
        use BinaryOp::*;
        let at = || lit(ts(0, None));
        for (op, forward, mirrored) in [
            (GtEq, true, false),
            (Lt, true, false),
            (Gt, false, true),
            (LtEq, false, true),
            (Eq, false, false),
            (NotEq, false, false),
        ] {
            assert_eq!(!translate(bin(col(2), op, at())).is_empty(), forward);
            assert_eq!(!translate(bin(at(), op, col(2))).is_empty(), mirrored);
        }
        let between = PlanExpr::Between {
            expr: Box::new(col(2)),
            negated: false,
            low: Box::new(at()),
            high: Box::new(at()),
            span: None,
        };
        assert!(translate(between).is_empty());
        let list = PlanExpr::InList {
            expr: Box::new(col(2)),
            list: vec![at()],
            negated: false,
            span: None,
        };
        assert!(translate(list).is_empty());
    }

    #[test]
    fn strings_take_null_tests_only() {
        let text = |s: &str| lit(ScalarValue::Utf8(s.into()));
        assert!(translate(bin(col(1), BinaryOp::Eq, text("a"))).is_empty());
        assert!(translate(bin(col(1), BinaryOp::Like, text("a%"))).is_empty());
        let is_null = PlanExpr::IsNull {
            expr: Box::new(col(1)),
            span: None,
        };
        assert_eq!(translate(is_null), ["([name] IS NULL)"]);
    }

    #[test]
    fn statements_use_top_and_typed_split_bounds() {
        let (_, remote) = table();
        let complete = arneb_rdbms::Translation {
            complete: true,
            ..Default::default()
        };
        let split = SplitPlan::new("id", vec![10, 5_000_000_000]);
        let sql = |projection: &[usize], partition| {
            build_select(
                &remote,
                Some(projection),
                &complete,
                split.range(partition).as_ref(),
                Some(5),
                &SqlServerDialect,
            )
            .unwrap()
        };
        assert_eq!(
            sql(&[0, 1], 1),
            "SELECT TOP (5) [id], [name] FROM [dbo].[t] \
             WHERE [id] >= 10 AND [id] < CAST(5000000000 AS bigint)"
        );
        assert_eq!(
            sql(&[], 0),
            "SELECT TOP (5) 1 FROM [dbo].[t] WHERE [id] < 10"
        );
    }
}
