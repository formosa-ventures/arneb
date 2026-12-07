//! The join order must not depend on the machine that plans the query (#442).
//!
//! The Selinger cost divides each join's probe and output cost by the
//! parallelism the query is assumed to run on. That factor used to be
//! `std::thread::available_parallelism()` of the planning process, so the
//! same query with the same statistics got a different join order on
//! coordinators with different CPU counts, although execution parallelism
//! comes from the workers. On TPC-H at SF30, q07 planned one order with 2
//! CPUs (the benchmark coordinator's container limit) and another with 4 or
//! more, and q09 changed order between 12 and 14 CPUs.
//!
//! The factor is now part of the planning input
//! (`QueryPlanner::with_planning_parallelism`, default
//! `DEFAULT_PLANNING_PARALLELISM`), never read from the host. Before the fix
//! these tests passed only on a 2-CPU host.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{
    CatalogManager, ColumnStatistics, MemoryCatalog, MemorySchema, TableProvider, TableStatistics,
};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_planner::{LogicalOptimizer, LogicalPlan, QueryPlanner, DEFAULT_PLANNING_PARALLELISM};

const Q07_SQL: &str = include_str!("../../../benchmarks/tpch/queries/q07.sql");
const Q09_SQL: &str = include_str!("../../../benchmarks/tpch/queries/q09.sql");

/// q07's join order as a 2-CPU coordinator planned it before the fix, which
/// is the plan every remote SF30 run measured.
const Q07_ORDER: &str = "(((((customer ⋈ n2) ⋈ orders) ⋈ lineitem) ⋈ supplier) ⋈ n1)";
/// q09's join order as a 2-CPU coordinator planned it before the fix.
const Q09_ORDER: &str = "(((((lineitem ⋈ part) ⋈ supplier) ⋈ nation) ⋈ orders) ⋈ partsupp)";

#[tokio::test]
async fn tpch_q07_join_order_does_not_depend_on_the_planning_host() {
    assert_eq!(join_order(Q07_SQL, None).await, Q07_ORDER);
}

#[tokio::test]
async fn tpch_q09_join_order_does_not_depend_on_the_planning_host() {
    assert_eq!(join_order(Q09_SQL, None).await, Q09_ORDER);
}

/// The default is the documented constant, and an explicit parallelism is
/// what changes the order: the factor is an input, not the host's cores.
#[tokio::test]
async fn the_planning_parallelism_is_an_input() {
    for (sql, order) in [(Q07_SQL, Q07_ORDER), (Q09_SQL, Q09_ORDER)] {
        assert_eq!(
            join_order(sql, Some(DEFAULT_PLANNING_PARALLELISM)).await,
            order
        );
    }
    // 14 CPUs: the laptop of the issue. Planned with that parallelism on
    // purpose, q07 takes the order a 14-CPU coordinator used to pick.
    assert_eq!(
        join_order(Q07_SQL, Some(14)).await,
        "(((((orders ⋈ customer) ⋈ n2) ⋈ lineitem) ⋈ supplier) ⋈ n1)"
    );
}

/// Plans `sql` against SF30 TPC-H statistics and renders the join tree of
/// the optimized plan, leaves named by alias or table.
async fn join_order(sql: &str, parallelism: Option<u64>) -> String {
    let catalog = tpch_sf30_catalog();
    let stmt = arneb_sql_parser::parse(sql.trim().trim_end_matches(';')).expect("parse");
    let mut planner = QueryPlanner::new(&catalog);
    if let Some(parallelism) = parallelism {
        planner = planner.with_planning_parallelism(parallelism);
    }
    let (plan, _) = planner
        .plan_statement_with_context(&stmt)
        .await
        .expect("plan");
    let plan = LogicalOptimizer::default_rules()
        .optimize(plan)
        .expect("optimize");
    let join = top_join(&plan).unwrap_or_else(|| panic!("no join in:\n{plan}"));
    render(join)
}

fn top_join(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    if matches!(plan, LogicalPlan::Join { .. }) {
        return Some(plan);
    }
    arneb_planner::plan_children(plan)
        .into_iter()
        .find_map(top_join)
}

fn render(plan: &LogicalPlan) -> String {
    match plan {
        LogicalPlan::Join { left, right, .. } => {
            format!("({} ⋈ {})", render(left), render(right))
        }
        LogicalPlan::TableScan { table, alias, .. } => {
            alias.clone().unwrap_or_else(|| table.table.clone())
        }
        other => {
            let children = arneb_planner::plan_children(other);
            match children.as_slice() {
                [only] => render(only),
                _ => panic!("unexpected join input:\n{other}"),
            }
        }
    }
}

#[derive(Debug)]
struct StatsTable {
    schema: Vec<ColumnInfo>,
    stats: TableStatistics,
}

impl TableProvider for StatsTable {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }
    fn statistics(&self) -> Option<TableStatistics> {
        Some(self.stats.clone())
    }
    fn canonical_name(&self) -> Option<(String, String)> {
        None
    }
}

fn register(
    schema: &MemorySchema,
    name: &str,
    columns: &[(&str, DataType)],
    row_count: u64,
    ndvs: &[(&str, u64)],
) {
    let cols = columns
        .iter()
        .map(|(name, data_type)| ColumnInfo {
            name: (*name).to_string(),
            data_type: data_type.clone(),
            nullable: false,
        })
        .collect();
    let column_stats = ndvs
        .iter()
        .map(|(column, ndv)| {
            (
                (*column).to_string(),
                ColumnStatistics {
                    ndv: Some(*ndv),
                    null_fraction: Some(0.0),
                    min_value: None,
                    max_value: None,
                },
            )
        })
        .collect::<HashMap<_, _>>();
    schema.register_table(
        name,
        Arc::new(StatsTable {
            schema: cols,
            stats: TableStatistics {
                row_count: Some(row_count),
                size_bytes: None,
                columns: column_stats,
            },
        }),
    );
}

/// The TPC-H tables with the SF30 row counts of
/// `multi_task_fragments_plan_sound_operators.rs`.
fn tpch_sf30_catalog() -> CatalogManager {
    let manager = CatalogManager::new("default", "public");
    let catalog = Arc::new(MemoryCatalog::new());
    let schema = Arc::new(MemorySchema::new());
    register(
        &schema,
        "customer",
        &[
            ("c_custkey", DataType::Int64),
            ("c_name", DataType::Utf8),
            ("c_address", DataType::Utf8),
            ("c_nationkey", DataType::Int64),
            ("c_phone", DataType::Utf8),
            ("c_acctbal", DataType::Float64),
            ("c_mktsegment", DataType::Utf8),
            ("c_comment", DataType::Utf8),
        ],
        4500000,
        &[("c_custkey", 4500000)],
    );
    register(
        &schema,
        "lineitem",
        &[
            ("l_orderkey", DataType::Int64),
            ("l_partkey", DataType::Int64),
            ("l_suppkey", DataType::Int64),
            ("l_linenumber", DataType::Int32),
            ("l_quantity", DataType::Float64),
            ("l_extendedprice", DataType::Float64),
            ("l_discount", DataType::Float64),
            ("l_tax", DataType::Float64),
            ("l_returnflag", DataType::Utf8),
            ("l_linestatus", DataType::Utf8),
            ("l_shipdate", DataType::Date32),
            ("l_commitdate", DataType::Date32),
            ("l_receiptdate", DataType::Date32),
            ("l_shipinstruct", DataType::Utf8),
            ("l_shipmode", DataType::Utf8),
            ("l_comment", DataType::Utf8),
        ],
        179998372,
        &[],
    );
    register(
        &schema,
        "nation",
        &[
            ("n_nationkey", DataType::Int64),
            ("n_name", DataType::Utf8),
            ("n_regionkey", DataType::Int64),
            ("n_comment", DataType::Utf8),
        ],
        25,
        &[("n_nationkey", 25)],
    );
    register(
        &schema,
        "orders",
        &[
            ("o_orderkey", DataType::Int64),
            ("o_custkey", DataType::Int64),
            ("o_orderstatus", DataType::Utf8),
            ("o_totalprice", DataType::Float64),
            ("o_orderdate", DataType::Date32),
            ("o_orderpriority", DataType::Utf8),
            ("o_clerk", DataType::Utf8),
            ("o_shippriority", DataType::Int32),
            ("o_comment", DataType::Utf8),
        ],
        45000000,
        &[("o_orderkey", 45000000)],
    );
    register(
        &schema,
        "part",
        &[
            ("p_partkey", DataType::Int64),
            ("p_name", DataType::Utf8),
            ("p_mfgr", DataType::Utf8),
            ("p_brand", DataType::Utf8),
            ("p_type", DataType::Utf8),
            ("p_size", DataType::Int32),
            ("p_container", DataType::Utf8),
            ("p_retailprice", DataType::Float64),
            ("p_comment", DataType::Utf8),
        ],
        6000000,
        &[("p_partkey", 6000000)],
    );
    register(
        &schema,
        "partsupp",
        &[
            ("ps_partkey", DataType::Int64),
            ("ps_suppkey", DataType::Int64),
            ("ps_availqty", DataType::Int32),
            ("ps_supplycost", DataType::Float64),
            ("ps_comment", DataType::Utf8),
        ],
        24000000,
        &[],
    );
    register(
        &schema,
        "region",
        &[
            ("r_regionkey", DataType::Int64),
            ("r_name", DataType::Utf8),
            ("r_comment", DataType::Utf8),
        ],
        5,
        &[("r_regionkey", 5)],
    );
    register(
        &schema,
        "supplier",
        &[
            ("s_suppkey", DataType::Int64),
            ("s_name", DataType::Utf8),
            ("s_address", DataType::Utf8),
            ("s_nationkey", DataType::Int64),
            ("s_phone", DataType::Utf8),
            ("s_acctbal", DataType::Float64),
            ("s_comment", DataType::Utf8),
        ],
        300000,
        &[("s_suppkey", 300000)],
    );
    catalog.register_schema("public", schema);
    manager.register_catalog("default", catalog);
    manager
}
