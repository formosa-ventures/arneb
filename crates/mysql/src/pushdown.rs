//! Aggregate and TopN pushdown: which aggregates, grouping keys and sort
//! keys MySQL evaluates exactly as Arneb does, and the SQL for them.
//!
//! Everything here is all-or-nothing: a request that contains one
//! operation MySQL could answer differently is refused (`None`), and Arneb
//! runs the whole aggregate or TopN itself.

use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
use arneb_execution::{AggregatePushdown, TopNPushdown};
use arneb_planner::PlanExpr;
use arneb_rdbms::{
    translate_filters, Dialect, RemoteColumn, RemoteTable, TranslateOptions, Translation,
};

use crate::catalog::ServerInfo;
use crate::decode::Kind;
use crate::types::{base_type, fits_sort_key, has_exact_collation, is_unsigned, unsupported_type};
use crate::MysqlDialect;

/// Whether MySQL orders and groups this column exactly as Arneb does
/// (`ORDER BY`, `GROUP BY`): [`exact_compare`], and for a string column,
/// every value must fit in MySQL's sort key.
///
/// MySQL sorts, and groups by sorting, on a sort key holding at most the
/// first `max_sort_length` bytes (1024 by default) of a string. MySQL
/// 8.0.19 groups `utf8mb4_0900_bin` `varchar` and `text` values that differ
/// only after that prefix into one group (with a sort-based `GROUP BY`) and
/// still does with a lowered `max_sort_length`; MySQL 8.4 did not, but
/// nothing documents which releases are safe. So a string column takes
/// part only when its longest value (`CHARACTER_OCTET_LENGTH`) fits in the
/// server's `max_sort_length` (tag `sortkey`, set at table load): a short
/// `varchar` or `tinytext`, never `text`, `mediumtext` or `longtext`.
pub(crate) fn exact_order(remote: &RemoteColumn, input: &ColumnInfo) -> bool {
    exact_compare(remote, input)
        && (input.data_type != DataType::Utf8 || fits_sort_key(&remote.remote_type))
}

/// Whether MySQL compares this column's values exactly as Arneb does, as
/// `MIN` / `MAX` do (they compare whole values, not sort keys): integers,
/// decimals, `date`, `datetime`, `timestamp` (read in UTC), and `varchar` /
/// `text` columns with an exact collation (`*_bin` or `binary`, `NO PAD`:
/// UTF-8 byte order is code-point order, which is Arneb's string order).
/// Floats, `char(n)`, `bit`, `enum`, `set`, `json`, binary strings and
/// other collations are refused.
pub(crate) fn exact_compare(remote: &RemoteColumn, input: &ColumnInfo) -> bool {
    let remote_type = remote.remote_type.as_str();
    if unsupported_type(remote_type).is_some() {
        return false;
    }
    match (base_type(remote_type), &input.data_type) {
        (
            "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint",
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => true,
        ("bigint", DataType::Decimal128 { .. }) => is_unsigned(remote_type),
        ("decimal" | "numeric", DataType::Decimal128 { .. })
        | ("date", DataType::Date32)
        | ("datetime" | "timestamp", DataType::Timestamp { .. }) => true,
        ("varchar" | "tinytext" | "text" | "mediumtext" | "longtext", DataType::Utf8) => {
            has_exact_collation(remote_type)
        }
        _ => false,
    }
}

/// Whether this column may be a key of a join pushed into MySQL: MySQL's
/// `=` on it must agree with Arneb's equality on the decoded value. That
/// holds for the columns MySQL also orders exactly ([`exact_order`]) except
/// `timestamp`, which is left out to be conservative (its comparison goes
/// through the session time zone). The planner only pairs keys of equal
/// Arneb type, and MySQL compares integers by value across widths and
/// signedness, so an integer pair of one Arneb type compares alike.
/// Strings that may not fit in the server's sort key are left out with
/// [`exact_order`]: `=` compares whole values, but no server version before
/// 8.4 was checked on such keys.
pub(crate) fn join_key_column(remote: &RemoteColumn, input: &ColumnInfo) -> bool {
    base_type(&remote.remote_type) != "timestamp" && exact_order(remote, input)
}

/// The pre-aggregate / pre-limit predicates as MySQL SQL, only when every
/// one translates exactly (no local re-check runs above a pushed aggregate
/// or TopN).
pub(crate) fn exact_filters(
    filters: &[PlanExpr],
    schema: &[ColumnInfo],
    table: &RemoteTable,
) -> Option<Translation> {
    let translation = translate_filters(
        filters,
        schema,
        table,
        &MysqlDialect,
        TranslateOptions::default(),
    );
    translation.complete.then_some(translation)
}

/// A validated remote aggregate.
#[derive(Debug)]
pub(crate) struct AggregateSql {
    /// Select expressions in output order.
    pub(crate) select: Vec<String>,
    /// Grouping expressions.
    pub(crate) group_by: Vec<String>,
    /// Output column names and decoders in select-list order.
    pub(crate) kinds: Vec<(String, Kind)>,
    /// Predicates applied before aggregation.
    pub(crate) filters: Translation,
}

/// Plan an aggregate MySQL computes exactly, with results that decode to
/// the requested output types.
pub(crate) fn plan_aggregate(
    table: &RemoteTable,
    schema: &[ColumnInfo],
    request: &AggregatePushdown<'_>,
    server: &ServerInfo,
) -> Option<AggregateSql> {
    if (request.group_by.is_empty() && request.aggregates.is_empty())
        || request.output_schema.len() != request.group_by.len() + request.aggregates.len()
    {
        return None;
    }
    let filters = exact_filters(request.filters, schema, table)?;

    let mut group_by = Vec::with_capacity(request.group_by.len());
    let mut kinds = Vec::with_capacity(request.output_schema.len());
    for (expr, output) in request.group_by.iter().zip(request.output_schema) {
        let (remote, input, sql) = resolve_column(expr, table, schema)?;
        if input.data_type != output.data_type || !exact_order(remote, input) {
            return None;
        }
        kinds.push((
            output.name.clone(),
            Kind::for_column(&output.name, &remote.remote_type, &output.data_type).ok()?,
        ));
        group_by.push(sql);
    }

    let mut select = group_by.clone();
    for (expr, output) in request
        .aggregates
        .iter()
        .zip(&request.output_schema[group_by.len()..])
    {
        let (sql, remote_type) =
            render_aggregate(expr, table, schema, output, request.partial, server)?;
        kinds.push((
            output.name.clone(),
            Kind::for_column(&output.name, &remote_type, &output.data_type).ok()?,
        ));
        select.push(sql);
    }
    Some(AggregateSql {
        select,
        group_by,
        kinds,
        filters,
    })
}

fn resolve_column<'a, 'b>(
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
        MysqlDialect.quote_identifier(&remote.name),
    ))
}

/// One aggregate call as MySQL SQL plus the remote type its result decodes
/// from.
///
/// MySQL's result types differ from Arneb's (Trino's): `SUM` of integers
/// is `DECIMAL`, `AVG` is `DECIMAL` with four more fractional digits, and
/// `BIT_AND` / `BIT_OR` of no rows are all-ones. So:
/// - `SUM` of a narrow integer (Arneb `BIGINT` result) decodes the
///   `DECIMAL` text as a `BIGINT`, failing like Arneb on overflow;
/// - `SUM(decimal(p,s))` keeps the server's exact decimal at scale `s`, for
///   the `p` that cannot overflow there ([`ServerInfo::max_sum_precision`]);
/// - `AVG` of a narrow integer averages it as `DOUBLE`, like Arneb;
/// - `BOOL_AND` / `BOOL_OR` of `bit(1)` are `MIN` / `MAX` of `col + 0`
///   (NULL for no non-NULL values, as in Arneb).
fn render_aggregate(
    expr: &PlanExpr,
    table: &RemoteTable,
    schema: &[ColumnInfo],
    output: &ColumnInfo,
    partial: bool,
    server: &ServerInfo,
) -> Option<(String, String)> {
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
        let arg = match args.as_slice() {
            [] | [PlanExpr::Wildcard] => "*".into(),
            [PlanExpr::Literal {
                value: ScalarValue::Null,
                ..
            }] => "NULL".into(),
            [PlanExpr::Literal { .. }] => "*".into(),
            [expr] => {
                let (remote, input, sql) = resolve_column(expr, table, schema)?;
                // Arneb would fail reading an unsupported column; so must we.
                Kind::for_column(&input.name, &remote.remote_type, &input.data_type).ok()?;
                sql
            }
            _ => return None,
        };
        return Some((format!("COUNT({arg})"), "bigint".into()));
    }
    let [arg] = args.as_slice() else { return None };
    let (remote, input, sql) = resolve_column(arg, table, schema)?;
    let remote_type = remote.remote_type.as_str();
    if unsupported_type(remote_type).is_some() {
        return None;
    }
    let base = base_type(remote_type);
    let narrow_int = matches!(
        base,
        "tinyint" | "smallint" | "mediumint" | "int" | "integer"
    ) && matches!(
        input.data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32
    );
    match (name.as_str(), &output.data_type) {
        ("BOOL_AND" | "BOOL_OR", DataType::Boolean)
            if base == "bit" && input.data_type == DataType::Boolean =>
        {
            let f = if name == "BOOL_AND" { "MIN" } else { "MAX" };
            Some((format!("{f}({sql} + 0)"), "bit".into()))
        }
        // SUM(bigint) can exceed i64 within one split before the splits'
        // sums are combined; Arneb sums it with its own overflow rules.
        ("SUM", DataType::Int64) if narrow_int => Some((format!("SUM({sql})"), "bigint".into())),
        (
            "SUM",
            DataType::Decimal128 {
                precision: 38,
                scale,
            },
        ) => match &input.data_type {
            DataType::Decimal128 {
                precision,
                scale: input_scale,
            } if matches!(base, "decimal" | "numeric")
                && *precision <= server.max_sum_precision()
                && input_scale == scale =>
            {
                Some((format!("SUM({sql})"), "decimal".into()))
            }
            _ => None,
        },
        ("AVG", DataType::Float64) if !partial && narrow_int && server.cast_as_double() => {
            Some((format!("AVG(CAST({sql} AS DOUBLE))"), "double".into()))
        }
        ("MIN" | "MAX", data_type)
            if data_type == &input.data_type && exact_compare(remote, input) =>
        {
            Some((format!("{name}({sql})"), remote.remote_type.clone()))
        }
        _ => None,
    }
}

/// How a TopN runs remotely.
#[derive(Debug)]
pub(crate) enum TopNPlan {
    /// Ordered by the single integer primary key: one statement.
    PrimaryKey(String),
    /// Any other exact ordering, standalone: one statement.
    Complete(String),
    /// Distributed: one statement per split, each returning its first
    /// `limit` rows; Arneb takes the global TopN.
    Partial(Vec<String>),
}

impl TopNPlan {
    pub(crate) fn statements(&self) -> Vec<String> {
        match self {
            Self::PrimaryKey(sql) | Self::Complete(sql) => vec![sql.clone()],
            Self::Partial(sql) => sql.clone(),
        }
    }

    pub(crate) fn scan_name(&self) -> &'static str {
        match self {
            Self::PrimaryKey(_) => "RemotePrimaryKeyTopNExec",
            Self::Complete(_) => "RemoteTopNExec",
            Self::Partial(_) => "RemotePartialTopNExec",
        }
    }
}

/// `ORDER BY` terms for one sort key. MySQL has no `NULLS FIRST/LAST` and
/// sorts NULL below every value (first ascending, last descending); when
/// the requested NULL placement differs, a leading `col IS NULL` term puts
/// it right. A column that cannot be NULL needs no such term.
pub(crate) fn order_terms(column: &str, nullable: bool, asc: bool, nulls_first: bool) -> String {
    let direction = if asc { "ASC" } else { "DESC" };
    if nullable && nulls_first != asc {
        let nulls = if nulls_first { "DESC" } else { "ASC" };
        format!("{column} IS NULL {nulls}, {column} {direction}")
    } else {
        format!("{column} {direction}")
    }
}

/// Plan a TopN whose order MySQL reproduces exactly. `select` renders the
/// `SELECT … WHERE …` for a split range (or the whole table).
pub(crate) fn plan_topn(
    table: &RemoteTable,
    schema: &[ColumnInfo],
    primary_key: Option<&str>,
    partitions: usize,
    request: &TopNPushdown<'_>,
    select: impl Fn(&Translation, Option<usize>) -> Option<String>,
) -> Option<(TopNPlan, Vec<(String, Kind)>)> {
    if request.output_schema.len() != request.projection.len()
        || i64::try_from(request.limit).is_err()
    {
        return None;
    }
    let mut terms = Vec::new();
    let mut keys = Vec::new();
    for sort in request.order_by {
        let (remote, input, sql) = resolve_column(&sort.expr, table, schema)?;
        if !exact_order(remote, input) {
            return None;
        }
        terms.push(order_terms(
            &sql,
            input.nullable,
            sort.asc,
            sort.nulls_first,
        ));
        keys.push(remote.name.as_str());
    }
    if terms.is_empty() {
        return None;
    }
    let filters = exact_filters(request.filters, schema, table)?;
    let tail = format!(" ORDER BY {} LIMIT {}", terms.join(", "), request.limit);
    let statement = |partition| Some(format!("{}{tail}", select(&filters, partition)?));
    let plan = if keys.len() == 1 && Some(keys[0]) == primary_key {
        TopNPlan::PrimaryKey(statement(None)?)
    } else if request.partial {
        TopNPlan::Partial(
            (0..partitions)
                .map(|p| statement(Some(p)))
                .collect::<Option<_>>()?,
        )
    } else {
        TopNPlan::Complete(statement(None)?)
    };
    let kinds = request
        .projection
        .iter()
        .zip(request.output_schema)
        .map(|(i, c)| {
            let remote = table.columns.get(*i)?;
            Some((
                c.name.clone(),
                Kind::for_column(&c.name, &remote.remote_type, &c.data_type).ok()?,
            ))
        })
        .collect::<Option<Vec<_>>>()?;
    Some((plan, kinds))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_planner::SortExpr;
    use arneb_sql_parser::ast::BinaryOp;

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    fn call(name: &str, arg: PlanExpr, distinct: bool) -> PlanExpr {
        PlanExpr::Function {
            name: name.into(),
            args: vec![arg],
            distinct,
            order_by: None,
            span: None,
        }
    }

    fn info(name: &str, data_type: DataType) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        }
    }

    fn table(columns: &[(&str, &str, DataType)]) -> (RemoteTable, Vec<ColumnInfo>) {
        let remote = RemoteTable {
            schema: "db".into(),
            name: "t".into(),
            columns: columns
                .iter()
                .map(|(name, remote_type, _)| RemoteColumn {
                    name: (*name).into(),
                    remote_type: (*remote_type).into(),
                })
                .collect(),
        };
        let schema = columns
            .iter()
            .map(|(name, _, data_type)| info(name, data_type.clone()))
            .collect();
        (remote, schema)
    }

    fn decimal(precision: u8, scale: i8) -> DataType {
        DataType::Decimal128 { precision, scale }
    }

    fn timestamp(timezone: Option<&str>) -> DataType {
        DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: timezone.map(String::from),
        }
    }

    #[test]
    fn exact_order_follows_collation_and_type() {
        let cases = [
            ("int", DataType::Int32, true),
            ("tinyint", DataType::Int8, true),
            ("int unsigned", DataType::Int64, true),
            ("bigint unsigned", decimal(20, 0), true),
            ("decimal", decimal(12, 2), true),
            ("date", DataType::Date32, true),
            ("datetime", timestamp(None), true),
            ("timestamp", timestamp(Some("UTC")), true),
            ("varchar bin sortkey", DataType::Utf8, true),
            ("tinytext bin sortkey", DataType::Utf8, true),
            // Longer than MySQL's sort key (`max_sort_length`).
            ("varchar bin", DataType::Utf8, false),
            ("text bin", DataType::Utf8, false),
            ("longtext bin", DataType::Utf8, false),
            ("varchar", DataType::Utf8, false),
            ("char bin", DataType::Char(3), false),
            ("double", DataType::Float64, false),
            ("float", DataType::Float32, false),
            ("bit", DataType::Boolean, false),
            ("enum", DataType::Utf8, false),
            ("json", DataType::Utf8, false),
            ("varbinary", DataType::Binary, false),
            ("!time", DataType::Utf8, false),
        ];
        for (remote_type, data_type, expected) in cases {
            let remote = RemoteColumn {
                name: "c".into(),
                remote_type: remote_type.into(),
            };
            assert_eq!(
                exact_order(&remote, &info("c", data_type)),
                expected,
                "{remote_type}"
            );
        }
    }

    #[test]
    fn aggregate_sql_and_result_decoding() {
        let (remote, schema) = table(&[
            ("i", "int", DataType::Int32),
            ("u", "smallint unsigned", DataType::Int32),
            ("b", "bigint", DataType::Int64),
            ("m", "decimal", decimal(12, 2)),
            ("w", "decimal", decimal(38, 2)),
            ("f", "bit", DataType::Boolean),
            ("s", "varchar bin sortkey", DataType::Utf8),
            ("ci", "varchar", DataType::Utf8),
            ("x", "double", DataType::Float64),
            ("t", "text bin", DataType::Utf8),
        ]);
        let server = ServerInfo::new("8.4.13", Some(1024));
        let case_on = |server: &ServerInfo, name: &str, arg: usize, output: DataType, partial| {
            render_aggregate(
                &call(name, col(arg), false),
                &remote,
                &schema,
                &info("out", output),
                partial,
                server,
            )
            .map(|(sql, remote_type)| format!("{sql} as {remote_type}"))
        };
        let case = |name: &str, arg: usize, output: DataType, partial: bool| {
            case_on(&server, name, arg, output, partial)
        };
        let both = |name, arg, output: DataType| {
            let complete = case(name, arg, output.clone(), false);
            assert_eq!(complete, case(name, arg, output, true), "{name}");
            complete
        };
        assert_eq!(
            both("SUM", 0, DataType::Int64).as_deref(),
            Some("SUM(`i`) as bigint")
        );
        assert_eq!(
            both("SUM", 1, DataType::Int64).as_deref(),
            Some("SUM(`u`) as bigint")
        );
        assert_eq!(both("SUM", 2, DataType::Int64), None);
        assert_eq!(
            both("SUM", 3, decimal(38, 2)).as_deref(),
            Some("SUM(`m`) as decimal")
        );
        assert_eq!(both("SUM", 4, decimal(38, 2)), None);
        assert_eq!(both("SUM", 8, DataType::Float64), None);
        assert_eq!(
            case("AVG", 0, DataType::Float64, false).as_deref(),
            Some("AVG(CAST(`i` AS DOUBLE)) as double")
        );
        assert_eq!(case("AVG", 0, DataType::Float64, true), None);
        // CAST(… AS DOUBLE) is a syntax error before MySQL 8.0.17.
        for version in ["8.0.16", "8.0.11-log", "5.7.44", "unknown"] {
            let old = ServerInfo::new(version, Some(1024));
            assert_eq!(
                case_on(&old, "AVG", 0, DataType::Float64, false),
                None,
                "{version}"
            );
            assert!(case_on(&old, "SUM", 0, DataType::Int64, false).is_some());
        }
        // StarRocks and Doris sum decimals in 38 digits and wrap past them.
        let doris = ServerInfo {
            product: crate::Product::Doris,
            ..ServerInfo::new("5.7.99", None)
        };
        assert_eq!(
            case_on(&doris, "SUM", 3, decimal(38, 2), false).is_some(),
            matches!(schema[3].data_type, DataType::Decimal128 { precision, .. } if precision <= 18)
        );
        let first = ServerInfo::new("8.0.17", Some(1024));
        assert!(case_on(&first, "AVG", 0, DataType::Float64, false).is_some());
        assert_eq!(case("AVG", 3, decimal(12, 2), false), None);
        assert_eq!(
            both("BOOL_AND", 5, DataType::Boolean).as_deref(),
            Some("MIN(`f` + 0) as bit")
        );
        assert_eq!(
            both("BOOL_OR", 5, DataType::Boolean).as_deref(),
            Some("MAX(`f` + 0) as bit")
        );
        assert_eq!(both("BOOL_AND", 0, DataType::Boolean), None);
        assert_eq!(
            both("MAX", 6, DataType::Utf8).as_deref(),
            Some("MAX(`s`) as varchar bin sortkey")
        );
        // MIN / MAX compare whole values, whatever their length.
        assert_eq!(
            both("MIN", 9, DataType::Utf8).as_deref(),
            Some("MIN(`t`) as text bin")
        );
        assert_eq!(both("MAX", 7, DataType::Utf8), None);
        assert_eq!(both("MIN", 8, DataType::Float64), None);
        assert_eq!(both("MIN", 5, DataType::Boolean), None);
        assert_eq!(
            both("COUNT", 7, DataType::Int64).as_deref(),
            Some("COUNT(`ci`) as bigint")
        );
        let distinct = call("COUNT", col(0), true);
        assert!(render_aggregate(
            &distinct,
            &remote,
            &schema,
            &info("n", DataType::Int64),
            false,
            &server,
        )
        .is_none());
    }

    #[test]
    fn group_keys_and_filters_must_be_exact() {
        let (remote, schema) = table(&[
            ("k", "int", DataType::Int32),
            ("s", "varchar bin sortkey", DataType::Utf8),
            ("ci", "varchar", DataType::Utf8),
            ("t", "text bin", DataType::Utf8),
            ("l", "varchar bin", DataType::Utf8),
        ]);
        let request = |group_by: &[PlanExpr], filters: &[PlanExpr], output: &[ColumnInfo]| {
            plan_aggregate(
                &remote,
                &schema,
                &AggregatePushdown {
                    group_by,
                    aggregates: &[],
                    filters,
                    output_schema: output,
                    partial: false,
                },
                &ServerInfo::new("8.4.13", Some(1024)),
            )
        };
        let plan = request(&[col(0), col(1)], &[], &schema[..2]).unwrap();
        assert_eq!(plan.select, ["`k`", "`s`"]);
        assert_eq!(plan.group_by, ["`k`", "`s`"]);
        assert!(request(&[col(2)], &[], &schema[2..3]).is_none());
        // MySQL may group values longer than its sort key by their prefix.
        assert!(request(&[col(3)], &[], &schema[3..4]).is_none());
        assert!(request(&[col(4)], &[], &schema[4..]).is_none());
        let exact = PlanExpr::BinaryOp {
            left: Box::new(col(1)),
            op: BinaryOp::Eq,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Utf8("b".into()),
                span: None,
            }),
            span: None,
        };
        let plan = request(&[col(0)], std::slice::from_ref(&exact), &schema[..1]).unwrap();
        assert_eq!(plan.filters.conjuncts, ["(`s` = 'b')"]);
        let PlanExpr::BinaryOp { op, right, .. } = &exact else {
            unreachable!()
        };
        let inexact = PlanExpr::BinaryOp {
            left: Box::new(col(2)),
            op: *op,
            right: right.clone(),
            span: None,
        };
        assert!(request(&[col(0)], &[inexact], &schema[..1]).is_none());
        assert!(request(&[], &[], &[]).is_none());
    }

    #[test]
    fn null_ordering_terms() {
        // MySQL puts NULL first ascending and last descending.
        assert_eq!(order_terms("`c`", true, true, true), "`c` ASC");
        assert_eq!(order_terms("`c`", true, false, false), "`c` DESC");
        assert_eq!(
            order_terms("`c`", true, true, false),
            "`c` IS NULL ASC, `c` ASC"
        );
        assert_eq!(
            order_terms("`c`", true, false, true),
            "`c` IS NULL DESC, `c` DESC"
        );
        assert_eq!(order_terms("`c`", false, true, false), "`c` ASC");
    }

    #[test]
    fn topn_strategies() {
        let (remote, schema) = table(&[
            ("id", "int", DataType::Int32),
            ("s", "varchar bin sortkey", DataType::Utf8),
            ("ci", "varchar", DataType::Utf8),
            ("t", "text bin", DataType::Utf8),
        ]);
        let sort = |index, asc| SortExpr {
            expr: col(index),
            asc,
            nulls_first: false,
        };
        let select = |_: &Translation, partition: Option<usize>| {
            Some(format!("SELECT * FROM t /* {partition:?} */"))
        };
        let plan = |order_by: &[SortExpr], partial| {
            plan_topn(
                &remote,
                &schema,
                Some("id"),
                3,
                &TopNPushdown {
                    projection: &[0, 1],
                    output_schema: &schema[..2],
                    order_by,
                    filters: &[],
                    limit: 7,
                    partial,
                },
                select,
            )
            .map(|(plan, _)| plan)
        };
        let Some(TopNPlan::PrimaryKey(sql)) = plan(&[sort(0, false)], true) else {
            panic!("primary key")
        };
        assert_eq!(sql, "SELECT * FROM t /* None */ ORDER BY `id` DESC LIMIT 7");
        let Some(TopNPlan::Complete(sql)) = plan(&[sort(1, true)], false) else {
            panic!("complete")
        };
        assert!(
            sql.ends_with("ORDER BY `s` IS NULL ASC, `s` ASC LIMIT 7"),
            "{sql}"
        );
        let Some(TopNPlan::Partial(sql)) = plan(&[sort(1, true), sort(0, true)], true) else {
            panic!("partial")
        };
        assert_eq!(sql.len(), 3);
        assert!(sql[2].contains("/* Some(2) */"));
        assert!(plan(&[sort(2, true)], false).is_none());
        assert!(plan(&[sort(3, true)], false).is_none());
        assert!(plan(&[], false).is_none());
    }

    #[test]
    fn join_keys_are_exact_equality_columns_only() {
        let decimal = DataType::Decimal128 {
            precision: 20,
            scale: 0,
        };
        let naive = DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: None,
        };
        let utc = DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        };
        let cases = [
            ("tinyint", DataType::Int8, true),
            ("tinyint unsigned", DataType::Int16, true),
            ("smallint", DataType::Int16, true),
            ("mediumint unsigned", DataType::Int32, true),
            ("int", DataType::Int32, true),
            ("int unsigned", DataType::Int64, true),
            ("bigint", DataType::Int64, true),
            ("bigint unsigned", decimal.clone(), true),
            // A signed bigint never decodes to a decimal.
            ("bigint", decimal.clone(), false),
            ("decimal", decimal.clone(), true),
            ("date", DataType::Date32, true),
            ("datetime", naive, true),
            ("varchar bin sortkey", DataType::Utf8, true),
            ("tinytext bin sortkey", DataType::Utf8, true),
            // May not fit in the server's sort key.
            ("varchar bin", DataType::Utf8, false),
            ("text bin", DataType::Utf8, false),
            // Case- and accent-insensitive or PAD SPACE collations.
            ("varchar", DataType::Utf8, false),
            ("text", DataType::Utf8, false),
            ("char bin", DataType::Char(4), false),
            ("timestamp", utc, false),
            ("float", DataType::Float32, false),
            ("double", DataType::Float64, false),
            ("enum", DataType::Utf8, false),
            ("set", DataType::Utf8, false),
            ("json", DataType::Utf8, false),
            ("bit", DataType::Boolean, false),
            ("varbinary", DataType::Binary, false),
            ("!geometry", DataType::Utf8, false),
        ];
        for (remote_type, data_type, expected) in cases {
            let (remote, schema) = table(&[("k", remote_type, data_type)]);
            assert_eq!(
                join_key_column(&remote.columns[0], &schema[0]),
                expected,
                "{remote_type}"
            );
        }
    }
}
