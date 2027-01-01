//! Aggregate and TopN pushdown: which aggregates, grouping keys and sort
//! keys ClickHouse evaluates exactly as Arneb does, and the SQL for them.
//!
//! All-or-nothing: a request with one operation ClickHouse could answer
//! differently is refused (`None`), and Arneb runs the whole aggregate or
//! TopN.

use std::collections::HashMap;

use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
use arneb_execution::{AggregatePushdown, TopNPushdown};
use arneb_planner::topn::{TOPN_KEY, TOPN_ORDERED_COLUMNS};
use arneb_planner::{PlanExpr, SortExpr};
use arneb_rdbms::{
    build_aggregate_select, build_select, translate_filters, Dialect, RemoteColumn, RemoteTable,
    TranslateOptions, Translation,
};

use crate::source::drop_oversized;
use crate::types::Kind;
use crate::ClickhouseDialect;

/// The largest precision of a ClickHouse `Decimal64`. The sum of such a
/// column is a `Decimal128`, which 10^20 rows cannot overflow.
const DECIMAL64_PRECISION: u8 = 18;

/// The statement for `request`, or `None` when ClickHouse would not compute
/// exactly what Arneb does.
pub(crate) fn plan_aggregate(
    table: &RemoteTable,
    schema: &[ColumnInfo],
    request: &AggregatePushdown<'_>,
) -> Option<String> {
    if (request.group_by.is_empty() && request.aggregates.is_empty())
        || request.output_schema.len() != request.group_by.len() + request.aggregates.len()
    {
        return None;
    }
    let filters = exact_filters(request.filters, schema, table)?;
    let (keys, aggregates) = request.output_schema.split_at(request.group_by.len());
    let group_by = request
        .group_by
        .iter()
        .zip(keys)
        .map(|(expr, output)| {
            let column = Column::resolve(expr, table, schema)?;
            (column.info.data_type == output.data_type)
                .then(|| column.group_key())
                .flatten()
        })
        .collect::<Option<Vec<_>>>()?;
    let mut select = group_by.clone();
    for (expr, output) in request.aggregates.iter().zip(aggregates) {
        select.push(render_aggregate(
            expr,
            table,
            schema,
            output,
            request.partial,
        )?);
    }
    Some(build_aggregate_select(
        table,
        &select,
        &group_by,
        &filters,
        None,
        &ClickhouseDialect,
    ))
}

/// The statement for `request`, or `None` when ClickHouse would not return
/// the rows Arneb does.
pub(crate) fn plan_topn(
    table: &RemoteTable,
    schema: &[ColumnInfo],
    request: &TopNPushdown<'_>,
) -> Option<String> {
    if request.order_by.is_empty() {
        return None;
    }
    let filters = exact_filters(request.filters, schema, table)?;
    let terms = request
        .order_by
        .iter()
        .map(|sort| Some(Column::resolve(&sort.expr, table, schema)?.order_terms(sort)))
        .collect::<Option<Vec<_>>>()?;
    let select = build_select(
        table,
        Some(request.projection),
        &filters,
        None,
        None,
        &ClickhouseDialect,
    )
    .ok()?;
    Some(format!(
        "{select} ORDER BY {} LIMIT {}",
        terms.join(", "),
        request.limit
    ))
}

/// Offers the planner a TopN ordered by any of the table's columns.
pub(crate) fn write_topn_properties(columns: usize, properties: &mut HashMap<String, String>) {
    let all: Vec<String> = (0..columns).map(|i| i.to_string()).collect();
    // ClickHouse has no unique keys.
    properties.insert(TOPN_KEY.into(), String::new());
    properties.insert(TOPN_ORDERED_COLUMNS.into(), all.join(","));
}

/// `filters` as ClickHouse SQL. Nothing checks the rows again above a pushed
/// aggregate or TopN, so every filter must run in ClickHouse.
fn exact_filters(
    filters: &[PlanExpr],
    schema: &[ColumnInfo],
    table: &RemoteTable,
) -> Option<Translation> {
    let mut filters = translate_filters(
        filters,
        schema,
        table,
        &ClickhouseDialect,
        TranslateOptions::default(),
    );
    drop_oversized(&mut filters);
    filters.complete.then_some(filters)
}

struct Column<'a> {
    remote: &'a RemoteColumn,
    info: &'a ColumnInfo,
    kind: Kind,
}

impl<'a> Column<'a> {
    fn resolve(expr: &PlanExpr, table: &'a RemoteTable, schema: &'a [ColumnInfo]) -> Option<Self> {
        let PlanExpr::Column { index, .. } = expr else {
            return None;
        };
        let remote = table.columns.get(*index)?;
        Some(Self {
            remote,
            info: schema.get(*index)?,
            kind: Kind::from_tag(&remote.remote_type)?,
        })
    }

    /// Groups by the expression a scan reads the column with, so two rows
    /// are in one group exactly when Arneb sees the same value in them. Two
    /// instants can be one wall clock, for example.
    ///
    /// Floats are refused: ClickHouse keeps `-0.0` and `0.0` apart.
    fn group_key(&self) -> Option<String> {
        (self.kind != Kind::Float).then(|| ClickhouseDialect.select_expression(self.remote))
    }

    /// The `ORDER BY` terms that sort the column as Arneb does.
    ///
    /// A type whose own order differs from that of the value Arneb reads
    /// (an `Enum` is ordered by its numbers, a `UUID` by its second half, a
    /// wall clock can go back an hour) is sorted by the expression a scan
    /// reads it with. The others are sorted as they are, which lets
    /// ClickHouse read a table in the order of its key.
    fn order_terms(&self, sort: &SortExpr) -> String {
        let value = match self.kind {
            Kind::Text | Kind::Wall(_) | Kind::WallNanos(_) => {
                ClickhouseDialect.select_expression(self.remote)
            }
            _ => ClickhouseDialect.quote_identifier(&self.remote.name),
        };
        let direction = match (sort.asc, sort.nulls_first) {
            (true, true) => "ASC NULLS FIRST",
            (true, false) => "ASC NULLS LAST",
            (false, true) => "DESC NULLS FIRST",
            (false, false) => "DESC NULLS LAST",
        };
        // NaN is Arneb's largest number. ClickHouse keeps it next to the
        // NULLs, which is the same place only when those are at that end.
        if self.kind == Kind::Float && sort.asc == sort.nulls_first {
            format!("isNaN({value}) {direction}, {value} {direction}")
        } else {
            format!("{value} {direction}")
        }
    }

    /// Whether `MIN` and `MAX` are the same in ClickHouse. An `Enum` is
    /// ordered by its numbers, a `UUID` by its second half, and a wall
    /// clock can go back an hour. A `Bool` would come back as a number.
    fn exact_order(&self) -> bool {
        matches!(
            self.kind,
            Kind::Int | Kind::Decimal | Kind::Str | Kind::Date | Kind::Instant
        )
    }
}

/// One aggregate call as ClickHouse SQL.
///
/// - The `OrNull` forms return NULL when there is no value to aggregate;
///   the plain ones return 0 or an empty string.
/// - ClickHouse's sums wrap around without an error, so a sum is computed in
///   a type it cannot overflow. Reading it as the type Arneb expects fails if
///   it does not fit, like Arneb's own `SUM`.
fn render_aggregate(
    expr: &PlanExpr,
    table: &RemoteTable,
    schema: &[ColumnInfo],
    output: &ColumnInfo,
    partial: bool,
) -> Option<String> {
    let PlanExpr::Function {
        name,
        args,
        distinct: false,
        order_by: None,
        ..
    } = expr
    else {
        return None;
    };
    let name = name.to_ascii_uppercase();
    if name == "COUNT" && output.data_type == DataType::Int64 {
        return match args.as_slice() {
            [] | [PlanExpr::Wildcard] => Some("count()".into()),
            [PlanExpr::Literal {
                value: ScalarValue::Null,
                ..
            }] => None,
            [PlanExpr::Literal { .. }] => Some("count()".into()),
            [expr] => {
                let column = Column::resolve(expr, table, schema)?;
                let name = ClickhouseDialect.quote_identifier(&column.remote.name);
                Some(format!("count({name})"))
            }
            _ => None,
        };
    }
    let [arg] = args.as_slice() else { return None };
    let column = Column::resolve(arg, table, schema)?;
    let sql = ClickhouseDialect.quote_identifier(&column.remote.name);
    let input = &column.info.data_type;
    match (name.as_str(), &column.kind, &output.data_type) {
        ("SUM", Kind::Int, DataType::Int64) => Some(format!("sumOrNull(toDecimal128({sql}, 0))")),
        // `UInt64` is DECIMAL(20,0) in Arneb.
        (
            "SUM",
            Kind::Int,
            DataType::Decimal128 {
                precision: 38,
                scale: 0,
            },
        ) => Some(format!("sumOrNull(toDecimal128({sql}, 0))")),
        (
            "SUM",
            Kind::Decimal,
            DataType::Decimal128 {
                precision: 38,
                scale,
            },
        ) => match input {
            DataType::Decimal128 {
                precision,
                scale: input_scale,
            } if input_scale == scale => Some(if *precision <= DECIMAL64_PRECISION {
                format!("sumOrNull({sql})")
            } else {
                format!("sumOrNull(toDecimal256({sql}, {scale}))")
            }),
            _ => None,
        },
        // Averaged as doubles, like Arneb. Integers of 64 bits are left out:
        // their sum as doubles depends on the order of the rows.
        ("AVG", Kind::Int, DataType::Float64)
            if !partial && matches!(input, DataType::Int8 | DataType::Int16 | DataType::Int32) =>
        {
            Some(format!("avgOrNull({sql})"))
        }
        ("BOOL_AND", Kind::Bool, DataType::Boolean) => Some(format!("minOrNull({sql})")),
        ("BOOL_OR", Kind::Bool, DataType::Boolean) => Some(format!("maxOrNull({sql})")),
        ("MIN" | "MAX", kind, data_type) if data_type == input && column.exact_order() => {
            let function = if name == "MIN" {
                "minOrNull"
            } else {
                "maxOrNull"
            };
            Some(ClickhouseDialect::read_expression(
                kind,
                format!("{function}({sql})"),
            ))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_sql_parser::ast::BinaryOp;

    fn table() -> (RemoteTable, Vec<ColumnInfo>) {
        let dec = |precision, scale| DataType::Decimal128 { precision, scale };
        let columns = [
            ("i", DataType::Int32, Kind::Int),
            ("u", dec(20, 0), Kind::Int),
            ("m", dec(15, 2), Kind::Decimal),
            ("w", dec(38, 2), Kind::Decimal),
            ("s", DataType::Utf8, Kind::Str),
            ("e", DataType::Utf8, Kind::Text),
            ("d", DataType::Date32, Kind::Date),
            ("f", DataType::Float64, Kind::Float),
            ("b", DataType::Boolean, Kind::Bool),
            ("big", DataType::Int64, Kind::Int),
        ];
        let remote = RemoteTable {
            schema: "db".into(),
            name: "t".into(),
            columns: columns
                .iter()
                .map(|(name, _, kind)| RemoteColumn {
                    name: name.to_string(),
                    remote_type: kind.tag(),
                })
                .collect(),
        };
        let schema = columns
            .iter()
            .map(|(name, data_type, _)| ColumnInfo {
                name: name.to_string(),
                data_type: data_type.clone(),
                nullable: true,
            })
            .collect();
        (remote, schema)
    }

    fn col(name: &str) -> PlanExpr {
        let index = table().1.iter().position(|c| c.name == name).unwrap();
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    fn call(name: &str, args: Vec<PlanExpr>) -> PlanExpr {
        PlanExpr::Function {
            name: name.into(),
            args,
            distinct: false,
            order_by: None,
            span: None,
        }
    }

    fn plan(
        keys: &[&str],
        aggregates: &[(PlanExpr, DataType)],
        filters: &[PlanExpr],
        partial: bool,
    ) -> Option<String> {
        let (remote, schema) = table();
        let group_by: Vec<_> = keys.iter().map(|k| col(k)).collect();
        let output_schema: Vec<_> = keys
            .iter()
            .map(|k| schema.iter().find(|c| c.name == *k).unwrap().clone())
            .chain(aggregates.iter().map(|(_, data_type)| ColumnInfo {
                name: "a".into(),
                data_type: data_type.clone(),
                nullable: true,
            }))
            .collect();
        let calls: Vec<_> = aggregates.iter().map(|(call, _)| call.clone()).collect();
        plan_aggregate(
            &remote,
            &schema,
            &AggregatePushdown {
                group_by: &group_by,
                aggregates: &calls,
                filters,
                output_schema: &output_schema,
                partial,
            },
        )
    }

    fn one(name: &str, column: &str, data_type: DataType) -> Option<String> {
        plan(
            &[],
            &[(call(name, vec![col(column)]), data_type)],
            &[],
            false,
        )
        .map(|sql| {
            let sql = sql.strip_prefix("SELECT ").unwrap();
            sql.strip_suffix(" FROM `db`.`t`").unwrap().to_string()
        })
    }

    #[test]
    fn aggregates() {
        let dec = |scale| DataType::Decimal128 {
            precision: 38,
            scale,
        };
        for (name, column, data_type, want) in [
            ("count", "f", DataType::Int64, "count(`f`)"),
            (
                "SUM",
                "i",
                DataType::Int64,
                "sumOrNull(toDecimal128(`i`, 0))",
            ),
            ("SUM", "u", dec(0), "sumOrNull(toDecimal128(`u`, 0))"),
            ("SUM", "m", dec(2), "sumOrNull(`m`)"),
            ("SUM", "w", dec(2), "sumOrNull(toDecimal256(`w`, 2))"),
            ("AVG", "i", DataType::Float64, "avgOrNull(`i`)"),
            ("MIN", "s", DataType::Utf8, "minOrNull(`s`)"),
            ("MAX", "d", DataType::Date32, "toDate32(maxOrNull(`d`))"),
            ("BOOL_AND", "b", DataType::Boolean, "minOrNull(`b`)"),
            ("BOOL_OR", "b", DataType::Boolean, "maxOrNull(`b`)"),
        ] {
            assert_eq!(one(name, column, data_type).as_deref(), Some(want));
        }
        for (name, column, data_type) in [
            ("SUM", "f", DataType::Float64),
            ("AVG", "big", DataType::Float64),
            ("AVG", "m", dec(2)),
            ("MIN", "f", DataType::Float64),
            ("MIN", "e", DataType::Utf8),
            ("MIN", "b", DataType::Boolean),
            ("ARRAY_AGG", "i", DataType::Int64),
        ] {
            assert!(
                one(name, column, data_type).is_none(),
                "{name}({column}) must stay local"
            );
        }
        let avg = [(call("AVG", vec![col("i")]), DataType::Float64)];
        assert!(plan(&[], &avg, &[], true).is_none(), "a partial AVG");
        let count = call("COUNT", vec![col("i")]);
        let PlanExpr::Function { name, args, .. } = count else {
            unreachable!()
        };
        let distinct = PlanExpr::Function {
            name,
            args,
            distinct: true,
            order_by: None,
            span: None,
        };
        assert!(plan(&[], &[(distinct, DataType::Int64)], &[], false).is_none());
        let null = PlanExpr::Literal {
            value: ScalarValue::Null,
            span: None,
        };
        let count_null = [(call("COUNT", vec![null]), DataType::Int64)];
        assert!(plan(&[], &count_null, &[], false).is_none());
    }

    #[test]
    fn keys_are_grouped_as_they_are_read() {
        let count = [(call("COUNT", vec![PlanExpr::Wildcard]), DataType::Int64)];
        assert_eq!(
            plan(&["s", "e", "d"], &count, &[], false).unwrap(),
            "SELECT `s`, toString(`e`), toDate32(`d`), count() FROM `db`.`t` \
             GROUP BY `s`, toString(`e`), toDate32(`d`)"
        );
        assert!(plan(&["i"], &[], &[], true).is_some(), "keys alone");
        assert!(plan(&["s", "f"], &count, &[], false).is_none(), "a float");
        assert!(plan(&[], &[], &[], false).is_none());
    }

    fn sort(column: &str, asc: bool, nulls_first: bool) -> SortExpr {
        SortExpr {
            expr: col(column),
            asc,
            nulls_first,
        }
    }

    fn topn(order_by: &[SortExpr], filters: &[PlanExpr]) -> Option<String> {
        let (remote, schema) = table();
        plan_topn(
            &remote,
            &schema,
            &TopNPushdown {
                projection: &[0, 6],
                output_schema: &[schema[0].clone(), schema[6].clone()],
                order_by,
                filters,
                limit: 7,
                partial: false,
            },
        )
    }

    #[test]
    fn sort_keys() {
        assert_eq!(
            topn(&[sort("d", false, false), sort("i", true, true)], &[]).unwrap(),
            "SELECT `i`, toDate32(`d`) FROM `db`.`t` \
             ORDER BY `d` DESC NULLS LAST, `i` ASC NULLS FIRST LIMIT 7"
        );
        let terms = |column, asc, nulls_first| {
            let sql = topn(&[sort(column, asc, nulls_first)], &[]).unwrap();
            let (_, tail) = sql.split_once(" ORDER BY ").unwrap();
            tail.strip_suffix(" LIMIT 7").unwrap().to_string()
        };
        assert_eq!(terms("e", true, false), "toString(`e`) ASC NULLS LAST");
        assert_eq!(terms("f", true, false), "`f` ASC NULLS LAST");
        assert_eq!(terms("f", false, true), "`f` DESC NULLS FIRST");
        assert_eq!(
            terms("f", false, false),
            "isNaN(`f`) DESC NULLS LAST, `f` DESC NULLS LAST"
        );
        assert_eq!(
            terms("f", true, true),
            "isNaN(`f`) ASC NULLS FIRST, `f` ASC NULLS FIRST"
        );
    }

    #[test]
    fn what_is_sorted_in_arneb() {
        let by_id = [sort("i", true, false)];
        assert!(topn(&by_id, &[]).is_some());
        assert!(topn(&[], &[]).is_none());
        let expression = SortExpr {
            expr: call("ABS", vec![col("i")]),
            asc: true,
            nulls_first: false,
        };
        assert!(topn(&[expression], &[]).is_none());
        let local = PlanExpr::BinaryOp {
            left: Box::new(col("f")),
            op: BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Float64(1.0),
                span: None,
            }),
            span: None,
        };
        assert!(topn(&by_id, &[local]).is_none(), "a filter in Arneb");
    }

    #[test]
    fn every_filter_must_run_remotely() {
        let count = [(call("COUNT", vec![]), DataType::Int64)];
        let eq = |column, value| PlanExpr::BinaryOp {
            left: Box::new(col(column)),
            op: BinaryOp::Eq,
            right: Box::new(PlanExpr::Literal { value, span: None }),
            span: None,
        };
        let exact = eq("i", ScalarValue::Int32(1));
        let local = eq("f", ScalarValue::Float64(1.0));
        let long = eq("s", ScalarValue::Utf8("x".repeat(200_000)));
        assert_eq!(
            plan(&[], &count, std::slice::from_ref(&exact), false).unwrap(),
            "SELECT count() FROM `db`.`t` WHERE (`i` = 1)"
        );
        assert!(plan(&[], &count, &[exact.clone(), local], false).is_none());
        assert!(plan(&[], &count, &[exact, long], false).is_none());
    }
}
