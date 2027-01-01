use arneb_common::types::{ScalarValue, TimeUnit};
use arneb_rdbms::{Dialect, RemoteColumn};
use arneb_sql_parser::ast::BinaryOp;
use arrow::temporal_conversions::timestamp_us_to_datetime;

use crate::types::Kind;

/// Oracle SQL rendering.
///
/// A filter is sent only when Oracle keeps exactly the rows Arneb would.
/// Where they differ, the filter stays in Arneb:
///
/// - The empty string is NULL: `c <> ''` keeps no row at all.
/// - Strings are compared in binary only for `VARCHAR2` columns of a UTF-8
///   database, in a session with `NLS_COMP = BINARY`.
/// - `TIMESTAMP(7)` to `(9)`: Arneb cuts the digits after the sixth, so only
///   `>=` and `<` agree.
/// - Dates before 1583: Oracle's calendar is Julian up to October 1582.
#[derive(Debug, Default, Clone, Copy)]
pub struct OracleDialect;

/// The longest string literal Oracle takes, in bytes (ORA-01704).
const MAX_STRING_BYTES: usize = 4000;
/// The most items one `IN` list takes before Oracle 23 (ORA-01795).
const MAX_IN_ITEMS: usize = 1000;
/// 1583-01-01 and 10000-01-01 in microseconds since 1970-01-01.
const FIRST_MICROS: i64 = -12_212_553_600_000_000;
const END_MICROS: i64 = 253_402_300_800_000_000;

impl Dialect for OracleDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        // A stored name cannot contain a double quote.
        format!("\"{}\"", ident.replace('"', ""))
    }

    /// Numbers, strings and booleans. How a time is written depends on the
    /// column it is compared with.
    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        match value {
            ScalarValue::Int32(v) => Some(v.to_string()),
            ScalarValue::Int64(v) => Some(v.to_string()),
            ScalarValue::Decimal128 { value, scale, .. } => decimal(*value, *scale),
            ScalarValue::Boolean(v) => Some(if *v { "TRUE" } else { "FALSE" }.into()),
            ScalarValue::Utf8(s) => {
                let sendable = !s.is_empty() && s.len() <= MAX_STRING_BYTES && !s.contains('\0');
                sendable.then(|| format!("'{}'", s.replace('\'', "''")))
            }
            _ => None,
        }
    }

    fn render_literal_for(&self, column: &RemoteColumn, value: &ScalarValue) -> Option<String> {
        match (Kind::from_tag(&column.remote_type)?, value) {
            (
                Kind::Number,
                ScalarValue::Int32(_) | ScalarValue::Int64(_) | ScalarValue::Decimal128 { .. },
            )
            | (Kind::Text, ScalarValue::Utf8(_))
            | (Kind::Boolean, ScalarValue::Boolean(_)) => self.render_literal(value),
            (
                kind @ (Kind::Date | Kind::Timestamp { .. }),
                ScalarValue::Timestamp {
                    value,
                    unit,
                    timezone: None,
                },
            ) => {
                let micros = to_micros(*value, *unit)?;
                let text = iso(micros)?;
                // Compared with a TIMESTAMP, a DATE column is converted and
                // an index on it is not used.
                if kind == Kind::Date && micros % 1_000_000 == 0 {
                    let seconds = &text[..19];
                    return Some(format!("TO_DATE('{seconds}', 'YYYY-MM-DD HH24:MI:SS')"));
                }
                Some(format!("TIMESTAMP '{text}'"))
            }
            (
                Kind::TimestampTz { .. },
                ScalarValue::Timestamp {
                    value,
                    unit,
                    timezone: Some(_),
                },
            ) => Some(format!(
                "TIMESTAMP '{} +00:00'",
                iso(to_micros(*value, *unit)?)?
            )),
            _ => None,
        }
    }

    fn render_in_list(
        &self,
        _column: &RemoteColumn,
        column_sql: &str,
        items: &[String],
        negated: bool,
    ) -> String {
        let (not, join) = if negated {
            ("NOT ", " AND ")
        } else {
            ("", " OR ")
        };
        let lists: Vec<String> = items
            .chunks(MAX_IN_ITEMS)
            .map(|items| format!("{column_sql} {not}IN ({})", items.join(", ")))
            .collect();
        format!("({})", lists.join(join))
    }

    fn comparable_columns(&self, left: &RemoteColumn, right: &RemoteColumn) -> bool {
        let (Some(left), Some(right)) = (
            Kind::from_tag(&left.remote_type),
            Kind::from_tag(&right.remote_type),
        ) else {
            return false;
        };
        match (left, right) {
            (Kind::Number, Kind::Number)
            | (Kind::Text, Kind::Text)
            | (Kind::Boolean, Kind::Boolean)
            | (Kind::Date, Kind::Date) => true,
            (Kind::Date, Kind::Timestamp { precision })
            | (Kind::Timestamp { precision }, Kind::Date) => precision <= 6,
            (Kind::Timestamp { precision: l }, Kind::Timestamp { precision: r })
            | (Kind::TimestampTz { precision: l }, Kind::TimestampTz { precision: r }) => {
                l <= 6 && r <= 6
            }
            _ => false,
        }
    }

    fn pushable_comparison(&self, column: &RemoteColumn, op: BinaryOp) -> bool {
        match Kind::from_tag(&column.remote_type) {
            Some(Kind::Timestamp { precision } | Kind::TimestampTz { precision })
                if precision > 6 =>
            {
                matches!(op, BinaryOp::GtEq | BinaryOp::Lt)
            }
            _ => true,
        }
    }

    fn row_limit(&self, n: usize) -> String {
        format!("FETCH FIRST {n} ROWS ONLY")
    }

    /// Times are sent as text: the driver's own conversion to Arrow fails
    /// on 9999-12-31, which many databases use for "no end", and rounds
    /// times before 1970 up.
    fn select_expression(&self, column: &RemoteColumn) -> String {
        let name = self.quote_identifier(&column.name);
        match Kind::from_tag(&column.remote_type) {
            Some(Kind::Date) => format!("TO_CHAR({name}, 'SYYYY-MM-DD HH24:MI:SS')"),
            Some(Kind::Timestamp { .. }) => {
                format!("TO_CHAR({name}, 'SYYYY-MM-DD HH24:MI:SS.FF9')")
            }
            Some(Kind::TimestampTz { .. }) => format!(
                "TO_CHAR(SYS_EXTRACT_UTC(CAST({name} AS TIMESTAMP(9) WITH TIME ZONE)), \
                 'SYYYY-MM-DD HH24:MI:SS.FF9')"
            ),
            _ => name,
        }
    }

    /// Every other readable column takes `IS [NOT] NULL`, which also answers
    /// for the empty strings Oracle stores as NULL. The driver reads an empty
    /// LOB as NULL, which it is not to Oracle.
    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        !matches!(
            Kind::from_tag(&column.remote_type),
            None | Some(Kind::Unsupported(_) | Kind::Clob | Kind::Blob)
        )
    }

    fn empty_select_list(&self) -> &'static str {
        // The decoder of a zero-column projection only counts rows.
        "1"
    }
}

/// Exact text of `value × 10^-scale`.
fn decimal(value: i128, scale: i8) -> Option<String> {
    let scale = usize::try_from(scale).ok()?;
    let digits = value.unsigned_abs().to_string();
    let sign = if value < 0 { "-" } else { "" };
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, fraction) = padded.split_at(padded.len() - scale);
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

/// `YYYY-MM-DD HH:MM:SS.ffffff`, from 1583 to 9999.
fn iso(micros: i64) -> Option<String> {
    if !(FIRST_MICROS..END_MICROS).contains(&micros) {
        return None;
    }
    let time = timestamp_us_to_datetime(micros)?;
    Some(time.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
}

#[cfg(test)]
mod tests {
    use arneb_rdbms::{build_select, RemoteTable, SplitPlan, Translation};

    use super::*;

    fn column(kind: Kind) -> RemoteColumn {
        RemoteColumn {
            name: "C".into(),
            remote_type: kind.tag(),
        }
    }

    fn render(kind: Kind, value: ScalarValue) -> Option<String> {
        OracleDialect.render_literal_for(&column(kind), &value)
    }

    fn ts(value: i64, timezone: Option<&str>) -> ScalarValue {
        ScalarValue::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: timezone.map(String::from),
        }
    }

    #[test]
    fn numbers() {
        let dec = |value, scale| {
            let value = ScalarValue::Decimal128 {
                value,
                precision: 38,
                scale,
            };
            render(Kind::Number, value)
        };
        assert_eq!(dec(-5, 2).unwrap(), "-0.05");
        assert_eq!(dec(150, 2).unwrap(), "1.50");
        assert_eq!(dec(7, 0).unwrap(), "7");
        assert_eq!(dec(7, -1), None);
        assert_eq!(
            render(Kind::Number, ScalarValue::Int64(i64::MIN)).unwrap(),
            "-9223372036854775808"
        );
        assert_eq!(render(Kind::Number, ScalarValue::Float64(1.5)), None);
        assert_eq!(render(Kind::Float, ScalarValue::Int32(1)), None);
    }

    #[test]
    fn strings() {
        let text = |s: &str| render(Kind::Text, ScalarValue::Utf8(s.into()));
        assert_eq!(text("O'Brien").unwrap(), "'O''Brien'");
        assert_eq!(text("a\\b").unwrap(), "'a\\b'");
        assert_eq!(text(""), None, "NULL in Oracle");
        assert_eq!(text("a\0"), None);
        assert!(text(&"x".repeat(4000)).is_some());
        assert_eq!(text(&"中".repeat(1334)), None, "4002 bytes");
        for kind in [Kind::LocalText, Kind::PaddedText, Kind::Clob] {
            assert_eq!(render(kind, ScalarValue::Utf8("a".into())), None);
        }
    }

    #[test]
    fn times() {
        let p6 = Kind::Timestamp { precision: 6 };
        assert_eq!(
            render(Kind::Date, ts(0, None)).unwrap(),
            "TO_DATE('1970-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        );
        assert_eq!(
            render(Kind::Date, ts(-1, None)).unwrap(),
            "TIMESTAMP '1969-12-31 23:59:59.999999'"
        );
        assert_eq!(
            render(p6.clone(), ts(1, None)).unwrap(),
            "TIMESTAMP '1970-01-01 00:00:00.000001'"
        );
        assert_eq!(render(p6.clone(), ts(0, Some("UTC"))), None);
        assert_eq!(
            render(Kind::TimestampTz { precision: 6 }, ts(0, Some("UTC"))).unwrap(),
            "TIMESTAMP '1970-01-01 00:00:00.000000 +00:00'"
        );
        let text = render(p6.clone(), ts(FIRST_MICROS, None)).unwrap();
        assert!(text.contains("1583-01-01 00:00:00.000000"), "{text}");
        assert_eq!(render(p6.clone(), ts(FIRST_MICROS - 1, None)), None);
        let text = render(p6.clone(), ts(END_MICROS - 1, None)).unwrap();
        assert!(text.contains("9999-12-31 23:59:59.999999"), "{text}");
        assert_eq!(render(p6, ts(END_MICROS, None)), None);
    }

    #[test]
    fn cut_digits_leave_two_operators() {
        let push = |precision, op| {
            OracleDialect.pushable_comparison(&column(Kind::Timestamp { precision }), op)
        };
        assert!(push(6, BinaryOp::Eq) && push(9, BinaryOp::Lt) && push(9, BinaryOp::GtEq));
        assert!(!push(9, BinaryOp::Eq) && !push(7, BinaryOp::Gt) && !push(9, BinaryOp::LtEq));
    }

    #[test]
    fn long_lists_are_divided() {
        let items: Vec<String> = (0..2001).map(|i| i.to_string()).collect();
        let c = column(Kind::Number);
        let list = OracleDialect.render_in_list(&c, "\"C\"", &items, false);
        assert_eq!(list.matches("\"C\" IN (").count(), 3);
        assert_eq!(list.matches(" OR ").count(), 2);
        let list = OracleDialect.render_in_list(&c, "\"C\"", &items, true);
        assert_eq!(list.matches(" AND \"C\" NOT IN (").count(), 2);
        let short = OracleDialect.render_in_list(&c, "\"C\"", &items[..2], false);
        assert_eq!(short, "(\"C\" IN (0, 1))");
    }

    #[test]
    fn statements() {
        let remote = RemoteTable {
            schema: "HR".into(),
            name: "Mixed".into(),
            columns: vec![column(Kind::Number), column(Kind::Date)],
        };
        let complete = Translation {
            complete: true,
            ..Default::default()
        };
        let split = SplitPlan::new("C", vec![10, 20]);
        let sql = |projection: &[usize], partition| {
            build_select(
                &remote,
                Some(projection),
                &complete,
                split.range(partition).as_ref(),
                Some(5),
                &OracleDialect,
            )
            .unwrap()
        };
        assert_eq!(
            sql(&[0, 1], 1),
            "SELECT \"C\", TO_CHAR(\"C\", 'SYYYY-MM-DD HH24:MI:SS') FROM \"HR\".\"Mixed\" \
             WHERE \"C\" >= 10 AND \"C\" < 20 FETCH FIRST 5 ROWS ONLY"
        );
        assert_eq!(
            sql(&[], 0),
            "SELECT 1 FROM \"HR\".\"Mixed\" WHERE \"C\" < 10 FETCH FIRST 5 ROWS ONLY"
        );
    }
}
