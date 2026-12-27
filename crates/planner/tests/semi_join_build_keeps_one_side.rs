//! The build of a semi or anti join only answers "is there a match", so its
//! duplicate rows are dead work. When such a build joins two large inputs and
//! reads the columns of only one of them, that inner join is a semi join.
//!
//! TPC-DS q95 shape: `ws_order_number IN (SELECT ws1.ws_order_number FROM
//! web_sales ws1, web_sales ws2 WHERE <same order, other warehouse>)`. As an
//! inner join the build expands to 104 M rows at SF30 (136 M in the second
//! one), which are reduced to distinct order numbers right after.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arneb_catalog::{CatalogManager, MemoryCatalog, MemorySchema, TableProvider, TableStatistics};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_planner::{LogicalOptimizer, LogicalPlan, QueryPlanner};
use arneb_sql_parser::ast::JoinType;

const Q95_SQL: &str = include_str!("../../../benchmarks/tpcds/queries/q95.sql");

#[derive(Debug)]
struct Table {
    schema: Vec<ColumnInfo>,
    rows: Option<u64>,
}

impl TableProvider for Table {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    /// Row counts only, as the Hive catalog reports them.
    fn statistics(&self) -> Option<TableStatistics> {
        self.rows.map(|rows| TableStatistics {
            row_count: Some(rows),
            size_bytes: None,
            columns: HashMap::new(),
        })
    }

    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

type Columns<'a> = &'a [(&'a str, DataType)];

/// TPC-DS SF30 row counts, or no statistics at all.
fn catalog(with_row_counts: bool) -> CatalogManager {
    use DataType::{Date32, Float64, Int64, Utf8};
    let tables: [(&str, u64, Columns); 5] = [
        (
            "web_sales",
            21_600_000,
            &[
                ("ws_order_number", Int64),
                ("ws_warehouse_sk", Int64),
                ("ws_item_sk", Int64),
                ("ws_ship_date_sk", Int64),
                ("ws_ship_addr_sk", Int64),
                ("ws_web_site_sk", Int64),
                ("ws_ext_ship_cost", Float64),
                ("ws_net_profit", Float64),
            ],
        ),
        (
            "web_returns",
            2_160_000,
            &[("wr_order_number", Int64), ("wr_item_sk", Int64)],
        ),
        (
            "date_dim",
            73_049,
            &[("d_date_sk", Int64), ("d_date", Date32), ("d_year", Int64)],
        ),
        (
            "customer_address",
            250_000,
            &[("ca_address_sk", Int64), ("ca_state", Utf8)],
        ),
        (
            "web_site",
            42,
            &[("web_site_sk", Int64), ("web_company_name", Utf8)],
        ),
    ];
    let schema = Arc::new(MemorySchema::new());
    for (name, rows, columns) in tables {
        schema.register_table(
            name,
            Arc::new(Table {
                schema: columns
                    .iter()
                    .map(|(name, data_type)| ColumnInfo {
                        name: name.to_string(),
                        data_type: data_type.clone(),
                        nullable: true,
                    })
                    .collect(),
                rows: with_row_counts.then_some(rows),
            }),
        );
    }
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("public", schema);
    let manager = CatalogManager::new("default", "public");
    manager.register_catalog("default", catalog);
    manager
}

async fn optimized_on(catalog: CatalogManager, sql: &str) -> LogicalPlan {
    let stmt = arneb_sql_parser::parse(sql).expect("parse");
    let (plan, _ctx) = QueryPlanner::new(&catalog)
        .plan_statement_with_context(&stmt)
        .await
        .expect("plan");
    LogicalOptimizer::default_rules()
        .optimize(plan)
        .expect("optimize")
}

async fn optimized(sql: &str) -> LogicalPlan {
    optimized_on(catalog(true), sql).await
}

fn children(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    match plan {
        LogicalPlan::TableScan { .. } => vec![],
        LogicalPlan::Projection { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => vec![input],
        LogicalPlan::Join { left, right, .. }
        | LogicalPlan::SemiJoin { left, right, .. }
        | LogicalPlan::AntiJoin { left, right, .. } => vec![left, right],
        other => panic!("unexpected node in a test plan:\n{other}"),
    }
}

fn scanned(plan: &LogicalPlan) -> BTreeSet<String> {
    match plan {
        LogicalPlan::TableScan { table, .. } => BTreeSet::from([table.table.clone()]),
        _ => children(plan).into_iter().flat_map(scanned).collect(),
    }
}

/// The tables on each side of every join `pick` accepts, top-down.
fn sides(
    plan: &LogicalPlan,
    pick: fn(&LogicalPlan) -> bool,
) -> Vec<(BTreeSet<String>, BTreeSet<String>)> {
    let mut out = Vec::new();
    if pick(plan) {
        let inputs = children(plan);
        out.push((scanned(inputs[0]), scanned(inputs[1])));
    }
    for child in children(plan) {
        out.extend(sides(child, pick));
    }
    out
}

fn is_inner(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Join {
            join_type: JoinType::Inner,
            ..
        }
    )
}

fn is_semi(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::SemiJoin { .. })
}

/// Inner joins with `web_sales` on both sides.
fn inner_self_joins(plan: &LogicalPlan) -> usize {
    sides(plan, is_inner)
        .iter()
        .filter(|(l, r)| l.contains("web_sales") && r.contains("web_sales"))
        .count()
}

/// Semi joins that test `kept` rows against `web_sales`.
fn semi_joins_keeping(plan: &LogicalPlan, kept: &str) -> usize {
    sides(plan, is_semi)
        .iter()
        .filter(|(l, r)| *l == BTreeSet::from([kept.to_string()]) && r.contains("web_sales"))
        .count()
}

#[tokio::test]
async fn q95_never_expands_the_web_sales_self_join() {
    let plan = optimized(Q95_SQL).await;
    assert_eq!(inner_self_joins(&plan), 0, "plan:\n{plan}");
    // The self-join of each build keeps web_sales rows only.
    assert_eq!(semi_joins_keeping(&plan, "web_sales"), 2, "plan:\n{plan}");
    // The second build keeps web_returns rows that have such an order.
    assert_eq!(semi_joins_keeping(&plan, "web_returns"), 1, "plan:\n{plan}");
    // The fact's own joins to its dimensions stay inner joins.
    assert_eq!(sides(&plan, is_inner).len(), 3, "plan:\n{plan}");
}

/// `NOT EXISTS`, and a correlated filter that reads another column of the
/// side the build keeps.
#[tokio::test]
async fn an_anti_join_build_with_a_residual_keeps_one_side() {
    let plan = optimized(
        "SELECT wr_order_number FROM web_returns WHERE NOT EXISTS (\
           SELECT 1 FROM web_sales a JOIN web_sales b \
             ON a.ws_order_number = b.ws_order_number \
            AND a.ws_warehouse_sk <> b.ws_warehouse_sk \
           WHERE a.ws_order_number = wr_order_number AND a.ws_item_sk <> wr_item_sk)",
    )
    .await;
    assert_eq!(inner_self_joins(&plan), 0, "plan:\n{plan}");
    assert_eq!(semi_joins_keeping(&plan, "web_sales"), 1, "plan:\n{plan}");
}

/// Shapes where the inner join has to stay. Each has exactly one inner join
/// that could be mistaken for a droppable one.
#[tokio::test]
async fn joins_whose_rows_matter_stay_inner_joins() {
    let cases = [
        (
            "duplicates are part of the result",
            "SELECT a.ws_order_number FROM web_sales a JOIN web_sales b \
               ON a.ws_order_number = b.ws_order_number",
        ),
        (
            "the probe side of a semi join keeps its duplicates",
            "SELECT count(*) FROM web_sales a JOIN web_sales b \
               ON a.ws_order_number = b.ws_order_number \
             WHERE a.ws_item_sk IN (SELECT wr_item_sk FROM web_returns)",
        ),
        (
            "an aggregate in the build counts the joined rows",
            "SELECT wr_order_number FROM web_returns WHERE wr_item_sk IN (\
               SELECT count(*) FROM web_sales a JOIN web_sales b \
                 ON a.ws_order_number = b.ws_order_number GROUP BY a.ws_item_sk)",
        ),
        (
            "a LIMIT in the build counts the joined rows",
            "SELECT wr_order_number FROM web_returns WHERE wr_order_number IN (\
               SELECT a.ws_order_number FROM web_sales a JOIN web_sales b \
                 ON a.ws_order_number = b.ws_order_number LIMIT 10)",
        ),
        (
            "both sides are read above the join",
            "SELECT wr_order_number FROM web_returns WHERE EXISTS (\
               SELECT 1 FROM web_sales a JOIN web_sales b \
                 ON a.ws_order_number = b.ws_order_number \
               WHERE a.ws_order_number = wr_order_number \
                 AND a.ws_item_sk + b.ws_item_sk <> wr_item_sk)",
        ),
        (
            // A semi join hashes one key and tests the rest row by row.
            "two key equalities",
            "SELECT wr_order_number FROM web_returns WHERE wr_order_number IN (\
               SELECT a.ws_order_number FROM web_sales a JOIN web_sales b \
                 ON a.ws_order_number = b.ws_order_number \
                AND a.ws_item_sk = b.ws_item_sk)",
        ),
    ];
    for (why, sql) in cases {
        let plan = optimized(sql).await;
        assert_eq!(inner_self_joins(&plan), 1, "{why}:\n{plan}");
    }
}

/// A filtered dimension matches each fact row at most once, so its join does
/// not expand the build and keeps its broadcast plan.
#[tokio::test]
async fn a_join_to_a_small_dimension_stays_an_inner_join() {
    let plan = optimized(
        "SELECT wr_order_number FROM web_returns WHERE wr_order_number IN (\
           SELECT ws_order_number FROM web_sales JOIN date_dim \
             ON ws_ship_date_sk = d_date_sk WHERE d_year = 2000)",
    )
    .await;
    assert_eq!(sides(&plan, is_inner).len(), 1, "plan:\n{plan}");
    assert_eq!(sides(&plan, is_semi).len(), 1, "plan:\n{plan}");
}

#[tokio::test]
async fn an_outer_join_in_the_build_stays() {
    let plan = optimized(
        "SELECT wr_order_number FROM web_returns WHERE wr_order_number IN (\
           SELECT a.ws_order_number FROM web_sales a LEFT JOIN web_sales b \
             ON a.ws_order_number = b.ws_order_number)",
    )
    .await;
    assert_eq!(semi_joins_keeping(&plan, "web_sales"), 0, "plan:\n{plan}");
}

/// Without row counts there is no way to tell a dimension from a fact.
#[tokio::test]
async fn without_row_counts_the_plan_is_unchanged() {
    let plan = optimized_on(catalog(false), Q95_SQL).await;
    assert_eq!(inner_self_joins(&plan), 2, "plan:\n{plan}");
}
