use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TimeUnit};
use arneb_planner::{
    analyzer::{coercion_matrix::decimal_arithmetic_type, integral_decimal_type},
    topn::{is_integer_type, topn_binary_op, topn_function, TopNBinaryOp, TopNFunction},
    PlanExpr,
};
use arneb_rdbms::{
    translate_filters, Dialect, RemoteColumn, RemoteTable, TranslateOptions, Translation,
};
use arneb_sql_parser::ast::{BinaryOp, UnaryOp};

use crate::time::{civil_from_days, format_timestamp_micros};

/// PostgreSQL SQL rendering.
#[derive(Debug, Default, Clone, Copy)]
pub struct PostgresDialect;

pub(crate) enum ColumnOrdering {
    Native,
    CCollation,
}

impl ColumnOrdering {
    pub(crate) fn render(self, quoted_column: String) -> String {
        match self {
            Self::Native => quoted_column,
            Self::CCollation => format!(r#"({quoted_column} COLLATE pg_catalog."C")"#),
        }
    }
}

/// PostgreSQL ordering for values decoded into the given Arneb column.
pub(crate) fn column_ordering(remote: &RemoteColumn, input: &ColumnInfo) -> Option<ColumnOrdering> {
    match (remote.remote_type.as_str(), &input.data_type) {
        ("text" | "varchar", DataType::Utf8) => Some(ColumnOrdering::CCollation),
        ("int2", DataType::Int16)
        | ("int4", DataType::Int32)
        | ("int8", DataType::Int64)
        | ("bool", DataType::Boolean)
        | ("bytea", DataType::Binary)
        | ("date", DataType::Date32)
        | ("timestamp" | "timestamptz", DataType::Timestamp { .. }) => Some(ColumnOrdering::Native),
        ("numeric", DataType::Decimal128 { precision, .. }) if *precision < 38 => {
            Some(ColumnOrdering::Native)
        }
        _ => None,
    }
}

/// Resolve a base-table column and quote its remote name.
pub(crate) fn resolve_column<'a, 'b>(
    expr: &PlanExpr,
    table: &'a RemoteTable,
    schema: &'b [ColumnInfo],
) -> Option<(&'a RemoteColumn, &'b ColumnInfo, String)> {
    let PlanExpr::Column { index, .. } = expr else {
        return None;
    };
    let remote = table.columns.get(*index)?;
    Some((
        remote,
        schema.get(*index)?,
        PostgresDialect.quote_identifier(&remote.name),
    ))
}

fn integer_cast_type(t: &DataType) -> Option<&'static str> {
    match t {
        DataType::Int16 => Some("smallint"),
        DataType::Int32 => Some("integer"),
        DataType::Int64 => Some("bigint"),
        _ => None,
    }
}

fn numeric_cast_type(t: &DataType) -> Option<String> {
    if let Some(t) = integer_cast_type(t) {
        return Some(t.into());
    }
    match t {
        DataType::Decimal128 { precision, scale } if *precision < 38 && *scale >= 0 => {
            Some(format!("numeric({precision},{scale})"))
        }
        _ => None,
    }
}

/// Render an ordering expression with Arneb's analyzed types.
pub(crate) fn render_sort_expr(
    expr: &PlanExpr,
    schema: &[ColumnInfo],
    table: &RemoteTable,
) -> Option<String> {
    Some(analyze_sort_expr(expr, schema, table, true)?.sql)
}

struct SortSql {
    sql: String,
    data_type: DataType,
}

fn analyze_sort_expr(
    expr: &PlanExpr,
    schema: &[ColumnInfo],
    table: &RemoteTable,
    root: bool,
) -> Option<SortSql> {
    let analyze = |expr| analyze_sort_expr(expr, schema, table, false);
    let (sql, data_type) = match expr {
        PlanExpr::Column { .. } => {
            let (remote, input, sql) = resolve_column(expr, table, schema)?;
            (
                column_ordering(remote, input)?.render(sql),
                input.data_type.clone(),
            )
        }
        PlanExpr::Literal { value, .. } => {
            let data_type = value.data_type();
            let sql_type = if data_type == DataType::Boolean {
                "boolean".into()
            } else {
                numeric_cast_type(&data_type)?
            };
            (
                format!("(({})::{sql_type})", PostgresDialect.render_literal(value)?),
                data_type,
            )
        }
        PlanExpr::BinaryOp {
            left, right, op, ..
        } => {
            let left = analyze(left)?;
            let right = analyze(right)?;
            match topn_binary_op(*op)? {
                TopNBinaryOp::Arithmetic(operator) => {
                    let data_type = arithmetic_result_type(*op, &left.data_type, &right.data_type)?;
                    let sql_type = numeric_cast_type(&data_type)?;
                    (
                        format!("(({} {operator} {})::{sql_type})", left.sql, right.sql),
                        data_type,
                    )
                }
                TopNBinaryOp::Comparison(operator) => {
                    if left.data_type != right.data_type {
                        return None;
                    }
                    if left.data_type != DataType::Boolean {
                        numeric_cast_type(&left.data_type)?;
                    }
                    (
                        format!("({} {operator} {})", left.sql, right.sql),
                        DataType::Boolean,
                    )
                }
                TopNBinaryOp::Logical(operator) => {
                    if left.data_type != DataType::Boolean || right.data_type != DataType::Boolean {
                        return None;
                    }
                    (
                        format!("({} {operator} {})", left.sql, right.sql),
                        DataType::Boolean,
                    )
                }
            }
        }
        PlanExpr::UnaryOp { expr, op, .. } => {
            let inner = analyze(expr)?;
            match op {
                UnaryOp::Not => {
                    if inner.data_type != DataType::Boolean {
                        return None;
                    }
                    (format!("(NOT {})", inner.sql), DataType::Boolean)
                }
                UnaryOp::Plus | UnaryOp::Minus => {
                    let sql_type = integer_cast_type(&inner.data_type)?;
                    let symbol = if *op == UnaryOp::Plus { "+" } else { "-" };
                    (
                        format!("(({symbol}{})::{sql_type})", inner.sql),
                        inner.data_type,
                    )
                }
            }
        }
        PlanExpr::IsNull { expr, .. } => (
            format!("({} IS NULL)", analyze(expr)?.sql),
            DataType::Boolean,
        ),
        PlanExpr::IsNotNull { expr, .. } => (
            format!("({} IS NOT NULL)", analyze(expr)?.sql),
            DataType::Boolean,
        ),
        PlanExpr::Cast {
            expr, data_type, ..
        } => {
            let inner = analyze(expr)?;
            let sql_type = match (&inner.data_type, data_type) {
                (
                    DataType::Int16 | DataType::Int32 | DataType::Int64,
                    DataType::Decimal128 { .. },
                ) => numeric_cast_type(data_type)?,
                _ => {
                    integer_cast_type(&inner.data_type)?;
                    integer_cast_type(data_type)?.into()
                }
            };
            (format!("({}::{sql_type})", inner.sql), data_type.clone())
        }
        PlanExpr::Function {
            name,
            args,
            distinct: false,
            order_by: None,
            ..
        } => {
            let [arg] = args.as_slice() else {
                return None;
            };
            let arg = analyze(arg)?;
            let function = topn_function(name)?;
            match function {
                TopNFunction::Length if arg.data_type == DataType::Utf8 => (
                    format!("(pg_catalog.char_length({})::bigint)", arg.sql),
                    DataType::Int64,
                ),
                // Kept to the root of a sort key, where the result type
                // needs no cast. ABS of an integer keeps its type and fails
                // on the type's smallest value, in Arneb (as in Trino) and
                // in PostgreSQL alike, so it is pushed as is.
                TopNFunction::Abs if root && is_integer_type(&arg.data_type) => (
                    format!("pg_catalog.abs({})", arg.sql),
                    arg.data_type.clone(),
                ),
                // CEIL, FLOOR and ROUND of an integer are the integer in
                // Arneb; PostgreSQL would go through double precision, which
                // merges BIGINT values past 2^53, so the argument is pushed.
                TopNFunction::Ceil | TopNFunction::Floor | TopNFunction::Round
                    if root && is_integer_type(&arg.data_type) =>
                {
                    (arg.sql, arg.data_type)
                }
                // On `numeric` all four are exact in PostgreSQL, ROUND
                // half away from zero, as in Arneb, where a DECIMAL result
                // cannot overflow.
                TopNFunction::Abs
                | TopNFunction::Ceil
                | TopNFunction::Floor
                | TopNFunction::Round
                    if root =>
                {
                    let DataType::Decimal128 { precision, scale } = arg.data_type else {
                        return None;
                    };
                    let (sql_name, data_type) = match function {
                        TopNFunction::Abs => ("abs", arg.data_type.clone()),
                        TopNFunction::Ceil => ("ceil", integral_decimal_type(precision, scale)),
                        TopNFunction::Floor => ("floor", integral_decimal_type(precision, scale)),
                        _ => ("round", integral_decimal_type(precision, scale)),
                    };
                    (format!("pg_catalog.{sql_name}({})", arg.sql), data_type)
                }
                _ => return None,
            }
        }
        _ => return None,
    };
    Some(SortSql { sql, data_type })
}

fn arithmetic_result_type(op: BinaryOp, left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (
            DataType::Decimal128 {
                precision: lp,
                scale: ls,
            },
            DataType::Decimal128 {
                precision: rp,
                scale: rs,
            },
        ) => {
            numeric_cast_type(left)?;
            numeric_cast_type(right)?;
            let (precision, scale) = decimal_arithmetic_type(&op, (*lp, *ls), (*rp, *rs))?;
            // Division, modulo and clamped results may differ from Arrow.
            let exact_scale = match op {
                BinaryOp::Plus | BinaryOp::Minus => (*ls).max(*rs),
                BinaryOp::Multiply => ls.checked_add(*rs)?,
                _ => return None,
            };
            if scale != exact_scale || precision >= 38 {
                return None;
            }
            Some(DataType::Decimal128 { precision, scale })
        }
        // Preserve integer width instead of PostgreSQL's literal promotion.
        _ if left == right => {
            integer_cast_type(left)?;
            Some(left.clone())
        }
        _ => None,
    }
}

/// Whether the column may be a pushed join key: PostgreSQL's `=` on it
/// matches Arneb's equality on the decoded value. Floating point (`NaN`
/// equals itself in PostgreSQL), `char(n)` (trailing spaces ignored),
/// `uuid` (compared as uuids, not text) and unsupported types are refused,
/// and so is an unconstrained `numeric` (`typmod` < 0): Arneb reads it at
/// `unconstrained_numeric_scale`, so values that differ past that scale are
/// equal locally and not in PostgreSQL. A `numeric(p, s)` column holds no
/// digits past `s`, so both sides compare the same values.
/// Text uses the column's collation, as pushed `=` filters already do.
/// `typmod` is the column's `pg_attribute.atttypmod`.
pub(crate) fn join_key_column(remote: &RemoteColumn, input: &ColumnInfo, typmod: i32) -> bool {
    PostgresDialect.pushable_column(remote)
        && match (remote.remote_type.as_str(), &input.data_type) {
            ("numeric", DataType::Decimal128 { .. }) => typmod >= 0,
            ("int2", DataType::Int16)
            | ("int4", DataType::Int32)
            | ("int8", DataType::Int64)
            | ("text" | "varchar", DataType::Utf8)
            | ("date", DataType::Date32)
            | ("bool", DataType::Boolean)
            | ("timestamp" | "timestamptz", DataType::Timestamp { .. }) => true,
            _ => false,
        }
}

impl Dialect for PostgresDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }

    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        Some(match value {
            ScalarValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            ScalarValue::Int32(v) => v.to_string(),
            ScalarValue::Int64(v) => v.to_string(),
            ScalarValue::Decimal128 { value, scale, .. } => render_decimal(*value, *scale)?,
            // Backslashes are refused rather than escaped: their meaning
            // depends on the server's `standard_conforming_strings`, and in
            // LIKE patterns on the escape character. NUL cannot be stored.
            ScalarValue::Utf8(s) if !s.contains(['\\', '\0']) => {
                format!("'{}'", s.replace('\'', "''"))
            }
            ScalarValue::Date32(days) => {
                let (y, m, d) = civil_from_days(*days as i64);
                if !(1..=9999).contains(&y) {
                    return None;
                }
                format!("DATE '{y:04}-{m:02}-{d:02}'")
            }
            ScalarValue::Timestamp {
                value,
                unit,
                timezone,
            } => {
                let micros = to_micros(*value, *unit)?;
                let text = format_timestamp_micros(micros)?;
                match timezone {
                    None => format!("TIMESTAMP '{text}'"),
                    Some(_) => format!("TIMESTAMPTZ '{text}+00'"),
                }
            }
            _ => return None,
        })
    }

    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        // `char(n)` compares ignoring trailing spaces in PostgreSQL but not
        // in Arneb (which sees the padded value), so `<>` would drop rows.
        // `uuid` reaches Arneb as text, but PostgreSQL casts the literal to
        // uuid: it compares case-insensitively, and a literal that is not a
        // uuid (or a LIKE) is an error where Arneb's filter returns no rows.
        !matches!(column.remote_type.as_str(), "bpchar" | "uuid")
            && !column.remote_type.starts_with('!')
    }

    fn empty_select_list(&self) -> &'static str {
        // PostgreSQL accepts a zero-column SELECT list.
        ""
    }
}

/// Predicates that PostgreSQL can evaluate before a remote aggregate or TopN.
pub(crate) fn translate_exact_filters(
    filters: &[PlanExpr],
    schema: &[ColumnInfo],
    table: &RemoteTable,
) -> Option<Translation> {
    let translation = translate_filters(
        filters,
        schema,
        table,
        &ExactFilterDialect,
        TranslateOptions::default(),
    );
    translation.complete.then_some(translation)
}

#[derive(Debug)]
struct ExactFilterDialect;

impl Dialect for ExactFilterDialect {
    fn quote_identifier(&self, ident: &str) -> String {
        PostgresDialect.quote_identifier(ident)
    }

    fn render_literal(&self, value: &ScalarValue) -> Option<String> {
        PostgresDialect.render_literal(value)
    }

    fn pushable_column(&self, column: &RemoteColumn) -> bool {
        matches!(
            column.remote_type.as_str(),
            "int2" | "int4" | "int8" | "bool" | "date" | "timestamp" | "timestamptz"
        )
    }

    fn empty_select_list(&self) -> &'static str {
        PostgresDialect.empty_select_list()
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
    use super::*;

    fn render(v: ScalarValue) -> Option<String> {
        PostgresDialect.render_literal(&v)
    }

    #[test]
    fn render_sort_expr_preserves_exact_type_rules() {
        use BinaryOp::*;
        let dec = |precision, scale| DataType::Decimal128 { precision, scale };
        let columns = [
            ("i", "int4", DataType::Int32),
            ("j", "int4", DataType::Int32),
            ("wide", "int8", DataType::Int64),
            ("d", "numeric", dec(10, 2)),
            ("e", "numeric", dec(12, 3)),
            ("big", "numeric", dec(30, 10)),
            ("f", "float8", DataType::Float64),
            ("flag", "bool", DataType::Boolean),
            ("word", "text", DataType::Utf8),
            ("huge", "numeric", dec(38, 2)),
            ("small", "int2", DataType::Int16),
        ];
        let table = RemoteTable {
            schema: "public".into(),
            name: "t".into(),
            columns: columns
                .iter()
                .map(|(name, ty, _)| RemoteColumn {
                    name: (*name).into(),
                    remote_type: (*ty).into(),
                })
                .collect(),
        };
        let schema: Vec<_> = columns
            .iter()
            .map(|(name, _, ty)| ColumnInfo {
                name: (*name).into(),
                data_type: ty.clone(),
                nullable: true,
            })
            .collect();
        let col = |index: usize| PlanExpr::Column {
            index,
            name: "local alias".into(),
            span: None,
        };
        let bin = |op, left, right| PlanExpr::BinaryOp {
            op,
            left: Box::new(left),
            right: Box::new(right),
            span: None,
        };
        let literal = |value| PlanExpr::Literal { value, span: None };
        let cast = |expr, data_type| PlanExpr::Cast {
            expr: Box::new(expr),
            data_type,
            span: None,
        };
        let func = |name: &str, arg| PlanExpr::Function {
            name: name.into(),
            args: vec![arg],
            distinct: false,
            order_by: None,
            span: None,
        };
        let unary = |op, expr| PlanExpr::UnaryOp {
            op,
            expr: Box::new(expr),
            span: None,
        };
        let cases = [
            ("remote name", col(0), Some(r#""i""#)),
            (
                "int addition",
                bin(Plus, col(0), col(1)),
                Some(r#"(("i" + "j")::integer)"#),
            ),
            (
                "int subtraction",
                bin(Minus, col(0), col(1)),
                Some(r#"(("i" - "j")::integer)"#),
            ),
            (
                "int multiplication",
                bin(Multiply, col(0), col(1)),
                Some(r#"(("i" * "j")::integer)"#),
            ),
            (
                "int division",
                bin(Divide, col(0), col(1)),
                Some(r#"(("i" / "j")::integer)"#),
            ),
            (
                "int modulo",
                bin(Modulo, col(0), col(1)),
                Some(r#"(("i" % "j")::integer)"#),
            ),
            (
                "smallint width",
                bin(Plus, col(10), col(10)),
                Some(r#"(("small" + "small")::smallint)"#),
            ),
            (
                "int literal",
                bin(Plus, col(0), literal(ScalarValue::Int32(2))),
                Some(r#"(("i" + ((2)::integer))::integer)"#),
            ),
            ("int width mismatch", bin(Plus, col(0), col(2)), None),
            (
                "explicit widening",
                bin(Plus, cast(col(0), DataType::Int64), col(2)),
                Some(r#"((("i"::bigint) + "wide")::bigint)"#),
            ),
            (
                "decimal sum",
                bin(Plus, col(3), col(4)),
                Some(r#"(("d" + "e")::numeric(13,3))"#),
            ),
            (
                "decimal difference",
                bin(Minus, col(3), col(4)),
                Some(r#"(("d" - "e")::numeric(13,3))"#),
            ),
            (
                "decimal product",
                bin(Multiply, col(3), col(4)),
                Some(r#"(("d" * "e")::numeric(22,5))"#),
            ),
            ("decimal division", bin(Divide, col(3), col(4)), None),
            ("decimal modulo", bin(Modulo, col(3), col(4)), None),
            (
                "clamped decimal product",
                bin(Multiply, col(5), col(5)),
                None,
            ),
            ("precision 38", col(9), None),
            ("float column", col(6), None),
            (
                "float operand",
                bin(Plus, col(0), literal(ScalarValue::Float64(1.0))),
                None,
            ),
            (
                "integer to decimal",
                cast(col(0), dec(10, 2)),
                Some(r#"("i"::numeric(10,2))"#),
            ),
            ("decimal to integer", cast(col(3), DataType::Int32), None),
            ("precision 38 cast", cast(col(0), dec(38, 2)), None),
            ("negative scale cast", cast(col(0), dec(10, -1)), None),
            (
                "unary minus",
                unary(UnaryOp::Minus, col(0)),
                Some(r#"((-"i")::integer)"#),
            ),
            (
                "unary plus",
                unary(UnaryOp::Plus, col(2)),
                Some(r#"((+"wide")::bigint)"#),
            ),
            (
                "numeric comparison",
                bin(Gt, col(0), col(1)),
                Some(r#"("i" > "j")"#),
            ),
            (
                "boolean comparison",
                bin(Eq, col(7), literal(ScalarValue::Boolean(true))),
                Some(r#"("flag" = ((TRUE)::boolean))"#),
            ),
            ("text comparison", bin(Eq, col(8), col(8)), None),
            ("mismatched comparison", bin(Eq, col(0), col(2)), None),
            (
                "boolean AND",
                bin(And, col(7), unary(UnaryOp::Not, col(7))),
                Some(r#"("flag" AND (NOT "flag"))"#),
            ),
            (
                "boolean OR",
                bin(Or, col(7), col(7)),
                Some(r#"("flag" OR "flag")"#),
            ),
            ("nonboolean AND", bin(And, col(0), col(7)), None),
            ("nonboolean NOT", unary(UnaryOp::Not, col(0)), None),
            (
                "is null",
                PlanExpr::IsNull {
                    expr: Box::new(col(0)),
                    span: None,
                },
                Some(r#"("i" IS NULL)"#),
            ),
            (
                "is not null",
                PlanExpr::IsNotNull {
                    expr: Box::new(col(0)),
                    span: None,
                },
                Some(r#"("i" IS NOT NULL)"#),
            ),
            (
                "binary text ordering",
                col(8),
                Some(r#"("word" COLLATE pg_catalog."C")"#),
            ),
            (
                "length",
                func("LENGTH", col(8)),
                Some(r#"(pg_catalog.char_length(("word" COLLATE pg_catalog."C"))::bigint)"#),
            ),
            ("length nontext", func("length", col(0)), None),
            (
                "root abs",
                func("ABS", col(0)),
                Some(r#"pg_catalog.abs("i")"#),
            ),
            (
                "smallint abs",
                func("abs", col(10)),
                Some(r#"pg_catalog.abs("small")"#),
            ),
            (
                "bigint abs",
                func("abs", col(2)),
                Some(r#"pg_catalog.abs("wide")"#),
            ),
            (
                "decimal abs",
                func("abs", col(3)),
                Some(r#"pg_catalog.abs("d")"#),
            ),
            (
                "decimal ceil",
                func("CEILING", col(3)),
                Some(r#"pg_catalog.ceil("d")"#),
            ),
            (
                "decimal floor",
                func("floor", col(4)),
                Some(r#"pg_catalog.floor("e")"#),
            ),
            (
                "decimal round",
                func("round", col(5)),
                Some(r#"pg_catalog.round("big")"#),
            ),
            ("precision 38 abs", func("abs", col(9)), None),
            // PostgreSQL's ceil/floor/round(integer) are double precision.
            ("integer ceil", func("ceil", col(0)), Some(r#""i""#)),
            ("smallint floor", func("floor", col(10)), Some(r#""small""#)),
            ("bigint round", func("ROUND", col(2)), Some(r#""wide""#)),
            ("float abs", func("abs", col(6)), None),
            ("float round", func("round", col(6)), None),
            (
                "round below arithmetic",
                bin(Plus, func("round", col(0)), col(1)),
                None,
            ),
            (
                "decimal ceil below comparison",
                bin(Gt, func("ceil", col(3)), func("ceil", col(3))),
                None,
            ),
            ("nested floor", func("floor", func("floor", col(3))), None),
            ("nested abs", func("abs", func("abs", col(0))), None),
            (
                "abs below comparison",
                bin(Gt, func("abs", col(0)), col(1)),
                None,
            ),
            (
                "abs below is null",
                PlanExpr::IsNull {
                    expr: Box::new(func("abs", col(0))),
                    span: None,
                },
                None,
            ),
            ("unrecognized function", func("random", col(0)), None),
            ("missing column", col(99), None),
        ];
        for (label, expr, expected) in cases {
            assert_eq!(
                render_sort_expr(&expr, &schema, &table).as_deref(),
                expected,
                "{label}"
            );
        }
        assert!(render_sort_expr(&col(1), &schema[..1], &table).is_none());
    }

    #[test]
    fn identifiers_are_quoted_and_escaped() {
        assert_eq!(PostgresDialect.quote_identifier("select"), "\"select\"");
        assert_eq!(
            PostgresDialect.quote_identifier("Order \"Items\""),
            "\"Order \"\"Items\"\"\""
        );
    }

    #[test]
    fn strings_are_escaped_or_refused() {
        assert_eq!(
            render(ScalarValue::Utf8("O'Brien".into())).unwrap(),
            "'O''Brien'"
        );
        assert!(render(ScalarValue::Utf8("a\\b".into())).is_none());
        assert!(render(ScalarValue::Utf8("a\0b".into())).is_none());
    }

    #[test]
    fn decimals_render_exactly() {
        let d = |value, scale| ScalarValue::Decimal128 {
            value,
            precision: 38,
            scale,
        };
        assert_eq!(render(d(12345, 2)).unwrap(), "123.45");
        assert_eq!(render(d(-5, 2)).unwrap(), "-0.05");
        assert_eq!(render(d(-50, 0)).unwrap(), "-50");
        assert_eq!(render(d(7, 3)).unwrap(), "0.007");
        assert!(render(d(7, -1)).is_none());
    }

    #[test]
    fn dates_and_timestamps() {
        // 1998-09-02 = day 10471.
        assert_eq!(
            render(ScalarValue::Date32(10471)).unwrap(),
            "DATE '1998-09-02'"
        );
        assert_eq!(
            render(ScalarValue::Date32(-1)).unwrap(),
            "DATE '1969-12-31'"
        );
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
            value: -1,
            unit: TimeUnit::Second,
            timezone: Some("UTC".into()),
        };
        assert_eq!(
            render(tz).unwrap(),
            "TIMESTAMPTZ '1969-12-31 23:59:59.000000+00'"
        );
        let nanos = ScalarValue::Timestamp {
            value: 1,
            unit: TimeUnit::Nanosecond,
            timezone: None,
        };
        assert!(render(nanos).is_none());
    }

    #[test]
    fn other_literals() {
        assert_eq!(render(ScalarValue::Boolean(true)).unwrap(), "TRUE");
        assert_eq!(render(ScalarValue::Int64(-7)).unwrap(), "-7");
        assert!(render(ScalarValue::Float64(1.5)).is_none());
        assert!(render(ScalarValue::Binary(vec![1])).is_none());
    }

    #[test]
    fn join_keys_need_matching_equality() {
        let check_typmod = |remote: &str, data_type: DataType, typmod: i32| {
            join_key_column(
                &RemoteColumn {
                    name: "k".into(),
                    remote_type: remote.into(),
                },
                &ColumnInfo {
                    name: "k".into(),
                    data_type,
                    nullable: true,
                },
                typmod,
            )
        };
        let check = |remote: &str, data_type: DataType| check_typmod(remote, data_type, -1);
        assert!(check("int4", DataType::Int32));
        assert!(check("int8", DataType::Int64));
        assert!(check("varchar", DataType::Utf8));
        assert!(check("date", DataType::Date32));
        // numeric(15, 2): atttypmod = (15 << 16 | 2) + 4.
        assert!(check_typmod(
            "numeric",
            DataType::Decimal128 {
                precision: 15,
                scale: 2
            },
            (15 << 16 | 2) + 4
        ));
        // Unconstrained numeric, read at the default scale 10.
        assert!(!check_typmod(
            "numeric",
            DataType::Decimal128 {
                precision: 38,
                scale: 10
            },
            -1
        ));
        assert!(!check("float8", DataType::Float64));
        assert!(!check("bpchar", DataType::Utf8));
        assert!(!check("uuid", DataType::Utf8));
        assert!(!check("bytea", DataType::Binary));
        assert!(!check("!jsonb", DataType::Utf8));
    }

    #[test]
    fn bpchar_uuid_and_unsupported_columns_are_not_pushable() {
        let c = |t: &str| RemoteColumn {
            name: "c".into(),
            remote_type: t.into(),
        };
        assert!(PostgresDialect.pushable_column(&c("varchar")));
        assert!(!PostgresDialect.pushable_column(&c("bpchar")));
        assert!(!PostgresDialect.pushable_column(&c("uuid")));
        assert!(!PostgresDialect.pushable_column(&c("!jsonb")));
    }
}
