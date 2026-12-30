use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_rdbms::{Dialect, RemoteColumn};

use crate::time::{civil_from_days, format_timestamp_micros};
use crate::types::{base_type, has_exact_collation, unsupported_type, wants_cast_literal};

/// MySQL SQL rendering.
///
/// MySQL's comparison semantics differ from Arneb's in ways the shared
/// translator cannot see from Arneb types alone, so this dialect refuses
/// the columns where they would (see [`pushable_column`](Self::pushable_column)):
///
/// - Default collations (`utf8mb4_0900_ai_ci`, ...) compare strings
///   case- and accent-insensitively, and `PAD SPACE` collations
///   (`utf8mb4_bin`, ...) ignore trailing spaces, so `<>` / `NOT IN` /
///   `NOT LIKE` would drop rows Arneb keeps. Only text columns with a
///   `*_bin` / `binary` collation and `NO PAD` are pushed.
/// - `ENUM` / `SET` compare by their index for ranges and `JSON` compares
///   as JSON; `BIT(1)` compares as a number. None of them are pushed.
/// - `LIKE` escapes with `\` and string literals interpret `\` unless
///   `NO_BACKSLASH_ESCAPES` is set: literals with a backslash stay local.
#[derive(Debug, Default, Clone, Copy)]
pub struct MysqlDialect;

impl Dialect for MysqlDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        format!("`{}`", ident.replace('`', "``"))
    }

    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        Some(match value {
            ScalarValue::Int32(v) => v.to_string(),
            ScalarValue::Int64(v) => v.to_string(),
            ScalarValue::Decimal128 { value, scale, .. } => render_decimal(*value, *scale)?,
            // Backslashes are refused rather than escaped: their meaning in
            // a string literal depends on `NO_BACKSLASH_ESCAPES`, and LIKE
            // treats `\` as its escape character. NUL cannot be stored in
            // most columns either.
            ScalarValue::Utf8(s) if !s.contains(['\\', '\0']) => {
                format!("'{}'", s.replace('\'', "''"))
            }
            ScalarValue::Date32(days) => {
                let (y, m, d) = civil_from_days(*days as i64);
                if !(1000..=9999).contains(&y) {
                    return None;
                }
                format!("DATE '{y:04}-{m:02}-{d:02}'")
            }
            // Only DATETIME (no time zone) is compared remotely: a
            // TIMESTAMP literal is read in the session time zone.
            ScalarValue::Timestamp {
                value,
                unit,
                timezone: None,
            } => {
                let micros = to_micros(*value, *unit)?;
                format!("TIMESTAMP '{}'", format_timestamp_micros(micros)?)
            }
            _ => return None,
        })
    }

    fn render_literal_for(&self, column: &RemoteColumn, value: &ScalarValue) -> Option<String> {
        let sql = self.render_literal(value)?;
        if !wants_cast_literal(&column.remote_type) {
            return Some(sql);
        }
        Some(match sql.strip_prefix("TIMESTAMP ") {
            Some(text) => format!("CAST({text} AS DATETIME)"),
            None => sql,
        })
    }

    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        if unsupported_type(&column.remote_type).is_some() {
            return false;
        }
        match base_type(&column.remote_type) {
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => {
                has_exact_collation(&column.remote_type)
            }
            "enum" | "set" | "json" | "bit" | "timestamp" => false,
            _ => true,
        }
    }

    fn empty_select_list(&self) -> &'static str {
        // MySQL needs at least one select expression; the decoder of a
        // zero-column projection ignores it and only counts rows.
        "1"
    }
}

fn to_micros(value: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => (value % 1_000 == 0).then_some(value / 1_000),
    }
}

/// Exact decimal text for `value × 10^-scale`.
fn render_decimal(value: i128, scale: i8) -> Option<String> {
    if scale < 0 {
        return None;
    }
    let digits = value.unsigned_abs().to_string();
    let scale = scale as usize;
    let sign = if value < 0 { "-" } else { "" };
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = padded.split_at(padded.len() - scale);
    Some(format!("{sign}{int}.{frac}"))
}

#[cfg(test)]
mod tests {
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_planner::PlanExpr;
    use arneb_rdbms::{translate_filters, RemoteTable, TranslateOptions};
    use arneb_sql_parser::ast::BinaryOp;

    use super::*;

    fn render(v: ScalarValue) -> Option<String> {
        MysqlDialect.render_literal(&v)
    }

    fn column(remote_type: &str) -> RemoteColumn {
        RemoteColumn {
            name: "c".into(),
            remote_type: remote_type.into(),
        }
    }

    #[test]
    fn identifiers_use_backticks() {
        assert_eq!(MysqlDialect.quote_identifier("select"), "`select`");
        assert_eq!(MysqlDialect.quote_identifier("a`b"), "`a``b`");
        assert_eq!(MysqlDialect.quote_identifier("a\"b"), "`a\"b`");
    }

    #[test]
    fn strings_are_escaped_or_refused() {
        assert_eq!(
            render(ScalarValue::Utf8("O'Brien".into())).unwrap(),
            "'O''Brien'"
        );
        assert!(render(ScalarValue::Utf8("a\\b".into())).is_none());
        assert!(render(ScalarValue::Utf8("50\\%".into())).is_none());
        assert!(render(ScalarValue::Utf8("a\0b".into())).is_none());
    }

    #[test]
    fn numbers_dates_and_timestamps() {
        assert_eq!(render(ScalarValue::Int32(-3)).unwrap(), "-3");
        assert_eq!(render(ScalarValue::Int64(7)).unwrap(), "7");
        let d = |value, scale| ScalarValue::Decimal128 {
            value,
            precision: 38,
            scale,
        };
        assert_eq!(render(d(12345, 2)).unwrap(), "123.45");
        assert_eq!(render(d(-5, 2)).unwrap(), "-0.05");
        assert!(render(d(5, -1)).is_none());
        assert_eq!(
            render(ScalarValue::Date32(10471)).unwrap(),
            "DATE '1998-09-02'"
        );
        // Year 1 is outside MySQL's DATE range.
        assert!(render(ScalarValue::Date32(-719_162)).is_none());
        let ts = ScalarValue::Timestamp {
            value: 1_500_000,
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        assert_eq!(
            render(ts).unwrap(),
            "TIMESTAMP '1970-01-01 00:00:01.500000'"
        );
        let tz = ScalarValue::Timestamp {
            value: 0,
            unit: TimeUnit::Second,
            timezone: Some("UTC".into()),
        };
        assert!(render(tz).is_none());
        // StarRocks does not parse TIMESTAMP '...'.
        let starrocks = |value| {
            MysqlDialect
                .render_literal_for(&column("datetime castliteral"), &value)
                .unwrap()
        };
        assert_eq!(
            starrocks(ScalarValue::Timestamp {
                value: 1_500_000,
                unit: TimeUnit::Microsecond,
                timezone: None,
            }),
            "CAST('1970-01-01 00:00:01.500000' AS DATETIME)"
        );
        assert_eq!(starrocks(ScalarValue::Date32(10471)), "DATE '1998-09-02'");
        assert!(render(ScalarValue::Boolean(true)).is_none());
        assert!(render(ScalarValue::Float64(1.5)).is_none());
    }

    #[test]
    fn only_exact_collations_and_plain_types_are_pushable() {
        for t in [
            "int",
            "bigint unsigned",
            "decimal",
            "date",
            "datetime",
            "varchar bin",
            "char bin",
        ] {
            assert!(MysqlDialect.pushable_column(&column(t)), "{t}");
        }
        for t in [
            "varchar",
            "text",
            "char",
            "enum",
            "set",
            "json",
            "bit",
            "timestamp",
            "!time(3)",
        ] {
            assert!(!MysqlDialect.pushable_column(&column(t)), "{t}");
        }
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

    /// (key int, ci varchar, exact varchar bin, d date, u bigint unsigned)
    fn table() -> (Vec<ColumnInfo>, RemoteTable) {
        let cols = [
            ("k", DataType::Int32, "int"),
            ("ci", DataType::Utf8, "varchar"),
            ("exact", DataType::Utf8, "varchar bin"),
            ("d", DataType::Date32, "date"),
            (
                "u",
                DataType::Decimal128 {
                    precision: 20,
                    scale: 0,
                },
                "bigint unsigned",
            ),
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
                .map(|(n, _, r)| RemoteColumn {
                    name: n.to_string(),
                    remote_type: r.to_string(),
                })
                .collect(),
        };
        (schema, remote)
    }

    fn translate(filters: &[PlanExpr]) -> Vec<String> {
        let (schema, remote) = table();
        translate_filters(
            filters,
            &schema,
            &remote,
            &MysqlDialect,
            TranslateOptions::default(),
        )
        .conjuncts
    }

    #[test]
    fn filter_translation() {
        let s = |v: &str| lit(ScalarValue::Utf8(v.into()));
        // Numbers and dates are pushed with backtick-quoted columns.
        assert_eq!(
            translate(&[
                bin(col(0), BinaryOp::GtEq, lit(ScalarValue::Int32(3))),
                bin(col(3), BinaryOp::Lt, lit(ScalarValue::Date32(10471))),
                bin(col(4), BinaryOp::Eq, lit(ScalarValue::Int64(9))),
            ]),
            vec![
                "(`k` >= 3)".to_string(),
                "(`d` < DATE '1998-09-02')".to_string(),
                "(`u` = 9)".to_string(),
            ]
        );
        // Text on a case-insensitive collation stays local, on an exact
        // collation it is pushed.
        assert!(translate(&[bin(col(1), BinaryOp::NotEq, s("a"))]).is_empty());
        assert!(translate(&[bin(col(1), BinaryOp::Like, s("a%"))]).is_empty());
        assert!(translate(&[PlanExpr::IsNull {
            expr: Box::new(col(1)),
            span: None
        }])
        .is_empty());
        assert_eq!(
            translate(&[
                bin(col(2), BinaryOp::NotEq, s("a")),
                bin(col(2), BinaryOp::NotLike, s("%BRASS")),
            ]),
            vec![
                "(`exact` <> 'a')".to_string(),
                "(`exact` NOT LIKE '%BRASS')".to_string()
            ]
        );
        // A pattern with a backslash stays local.
        assert!(translate(&[bin(col(2), BinaryOp::Like, s("50\\%"))]).is_empty());
    }
}
