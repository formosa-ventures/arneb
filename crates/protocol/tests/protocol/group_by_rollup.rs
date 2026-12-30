//! GROUP BY ROLLUP(...) and GROUPING(...), as TPC-DS q05 q14a q18 q22 q27
//! q36 q67 q70 q77 q80 q86 use them. Expected rows were taken from Trino 484,
//! but those of CUBE and GROUPING SETS at the end were worked out by hand.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::util::display::array_value_to_string;

use arneb_catalog::CatalogManager;
use arneb_common::error::ArnebError;
use arneb_common::stream::collect_stream;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_execution::{CoalescePartitionsExec, ExecutionContext, ExecutionPlan};
use arneb_planner::{LogicalPlan, PlanFragment, PlanFragmenter};
use arneb_protocol::DistributedExecutor;
use arrow::record_batch::RecordBatch;

/// | a    | b    | v |
/// |------|------|---|
/// | 1    | 10   | 5 |
/// | 1    | 20   | 7 |
/// | 2    | 10   | 3 |
/// | 2    | NULL | 4 |
/// | NULL | 30   | 1 |
///
/// `a` and `b` hold NULLs of their own, so only GROUPING() tells a rolled-up
/// row from a data NULL.
fn setup() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let cols: [(&str, Vec<Option<i32>>, bool); 3] = [
        ("a", vec![Some(1), Some(1), Some(2), Some(2), None], true),
        (
            "b",
            vec![Some(10), Some(20), Some(10), None, Some(30)],
            true,
        ),
        (
            "v",
            vec![Some(5), Some(7), Some(3), Some(4), Some(1)],
            false,
        ),
    ];
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, _, nullable)| Field::new(*n, ArrowDataType::Int32, *nullable))
        .collect();
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .map(|(_, v, _)| Arc::new(Int32Array::from(v.clone())) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let table = MemoryTable::new(
        cols.iter()
            .map(|(n, _, nullable)| ColumnInfo {
                name: n.to_string(),
                data_type: DataType::Int32,
                nullable: *nullable,
            })
            .collect(),
        vec![batch],
    );
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("s", Arc::new(table));
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", catalog);
    let registry = ConnectorRegistry::new();
    registry.register("memory", Arc::new(factory));
    (catalog_manager, Arc::new(registry))
}

/// Runs a plan the way a cluster splits it: the fragmenter cuts it into
/// stages, then every stage is put back in place of the exchange that reads
/// it and the whole plan runs in this process. Partial and final aggregates
/// run as plain aggregates here, so the rows match a cluster's.
#[derive(Default)]
pub(super) struct Fragmented {
    /// Each executed plan, after fragmenting and inlining (`{:?}`).
    plans: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl DistributedExecutor for Fragmented {
    async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        let inlined = inline(PlanFragmenter::new().fragment(plan));
        self.plans.lock().unwrap().push(format!("{inlined:?}"));
        let physical = exec_ctx.create_physical_plan(&inlined)?;
        let physical: Arc<dyn ExecutionPlan> =
            if physical.output_partitioning().partition_count() > 1 {
                Arc::new(CoalescePartitionsExec::new(physical))
            } else {
                physical
            };
        collect_stream(physical.execute(0).await?).await
    }

    fn has_workers(&self) -> bool {
        true
    }
}

/// `fragment`'s root with every exchange replaced by the plan of the stage
/// it reads, recursively. Goes through the plans' serde form, which every
/// node already has (fragments are shipped to workers that way).
fn inline(fragment: PlanFragment) -> LogicalPlan {
    fn stage_roots(fragments: &[PlanFragment], roots: &mut HashMap<u64, serde_json::Value>) {
        for fragment in fragments {
            roots.insert(
                u64::from(fragment.id.0),
                serde_json::to_value(&fragment.root).unwrap(),
            );
            stage_roots(&fragment.source_fragments, roots);
        }
    }
    fn substitute(value: &mut serde_json::Value, roots: &HashMap<u64, serde_json::Value>) {
        if let Some(stage) = value
            .get("ExchangeNode")
            .and_then(|exchange| exchange["stage_id"].as_u64())
        {
            let mut root = roots[&stage].clone();
            substitute(&mut root, roots);
            *value = root;
            return;
        }
        match value {
            serde_json::Value::Object(map) => {
                map.values_mut().for_each(|v| substitute(v, roots));
            }
            serde_json::Value::Array(items) => {
                items.iter_mut().for_each(|v| substitute(v, roots));
            }
            _ => {}
        }
    }
    let mut roots = HashMap::new();
    stage_roots(&fragment.source_fragments, &mut roots);
    let mut root = serde_json::to_value(&fragment.root).unwrap();
    substitute(&mut root, &roots);
    serde_json::from_value(root).unwrap()
}

/// Every cell as text (`NULL` for nulls).
pub(super) fn cells(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(r) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, r).unwrap()
                        }
                    })
                    .collect(),
            );
        }
    }
    out
}

/// Run `sql` through `executor`, or standalone with `None`.
async fn run(sql: &str, executor: Option<&dyn DistributedExecutor>) -> Vec<Vec<String>> {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, &cm, &cr, executor, &pool)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\n{e}"));
    cells(&batches)
}

/// The error `sql` fails with.
pub(crate) async fn plan_error(sql: &str) -> String {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    arneb_protocol::__private::execute_query(sql, &cm, &cr, None, &pool)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected an error: {sql}"))
        .to_string()
}

/// Run `sql`; return every cell as text (`NULL` for nulls). The query also
/// runs split into stages as on a cluster, and must return the same rows.
pub(crate) async fn rows(sql: &str) -> Vec<Vec<String>> {
    let standalone = run(sql, None).await;
    let fragmented = Fragmented::default();
    assert_eq!(
        run(sql, Some(&fragmented)).await,
        standalone,
        "fragmented plan: {:?}",
        fragmented.plans.lock().unwrap()
    );
    standalone
}

/// The plans `sql` ran as once fragmented and inlined.
async fn fragmented_plans(sql: &str) -> Vec<String> {
    let fragmented = Fragmented::default();
    run(sql, Some(&fragmented)).await;
    let plans = fragmented.plans.lock().unwrap().clone();
    plans
}

pub(crate) fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect()
}

const LVL: &str = "grouping(a) * 2 + grouping(b) AS lvl";
const ORDER: &str = "ORDER BY lvl, coalesce(a, -1), coalesce(b, -1)";

#[tokio::test]
async fn rollup_adds_subtotal_and_grand_total_rows() {
    assert_eq!(
        rows(&format!(
            "SELECT a, b, sum(v), count(*), {LVL} FROM s GROUP BY ROLLUP(a, b) {ORDER}"
        ))
        .await,
        table(&[
            &["NULL", "30", "1", "1", "0"],
            &["1", "10", "5", "1", "0"],
            &["1", "20", "7", "1", "0"],
            &["2", "NULL", "4", "1", "0"],
            &["2", "10", "3", "1", "0"],
            &["NULL", "NULL", "1", "1", "1"],
            &["1", "NULL", "12", "2", "1"],
            &["2", "NULL", "7", "2", "1"],
            &["NULL", "NULL", "20", "5", "3"],
        ])
    );
}

#[tokio::test]
async fn grouping_tells_rolled_up_rows_from_data_nulls() {
    assert_eq!(
        rows(&format!(
            "SELECT a, b, grouping(a), grouping(b), grouping(a) + grouping(b), sum(v), {LVL} \
             FROM s GROUP BY ROLLUP(a, b) {ORDER}"
        ))
        .await,
        table(&[
            &["NULL", "30", "0", "0", "0", "1", "0"],
            &["1", "10", "0", "0", "0", "5", "0"],
            &["1", "20", "0", "0", "0", "7", "0"],
            &["2", "NULL", "0", "0", "0", "4", "0"],
            &["2", "10", "0", "0", "0", "3", "0"],
            &["NULL", "NULL", "0", "1", "1", "1", "1"],
            &["1", "NULL", "0", "1", "1", "12", "1"],
            &["2", "NULL", "0", "1", "1", "7", "1"],
            &["NULL", "NULL", "1", "1", "2", "20", "3"],
        ])
    );
}

#[tokio::test]
async fn rank_partitioned_by_grouping_as_in_tpcds_q36() {
    assert_eq!(
        rows(
            "SELECT sum(v) AS sv, a, b, grouping(a) + grouping(b) AS lochierarchy, \
             rank() OVER (PARTITION BY grouping(a) + grouping(b), \
             CASE WHEN grouping(b) = 0 THEN a END ORDER BY sum(v) DESC) AS rk \
             FROM s GROUP BY ROLLUP(a, b) \
             ORDER BY lochierarchy DESC, CASE WHEN lochierarchy = 0 THEN coalesce(a, 9) END, \
             rk, coalesce(b, -1)"
        )
        .await,
        table(&[
            &["20", "NULL", "NULL", "2", "1"],
            &["12", "1", "NULL", "1", "1"],
            &["7", "2", "NULL", "1", "2"],
            &["1", "NULL", "NULL", "1", "3"],
            &["7", "1", "20", "0", "1"],
            &["5", "1", "10", "0", "2"],
            &["4", "2", "NULL", "0", "1"],
            &["3", "2", "10", "0", "2"],
            &["1", "NULL", "30", "0", "1"],
        ])
    );
}

#[tokio::test]
async fn rollup_over_a_union_as_in_tpcds_q05() {
    assert_eq!(
        rows(
            "SELECT channel, id, sum(x), grouping(channel) * 2 + grouping(id) AS lvl FROM \
             (SELECT 'store' AS channel, a AS id, v AS x FROM s \
              UNION ALL SELECT 'web' AS channel, b AS id, v AS x FROM s) t \
             GROUP BY ROLLUP(channel, id) ORDER BY lvl, channel, coalesce(id, -1)"
        )
        .await,
        table(&[
            &["store", "NULL", "1", "0"],
            &["store", "1", "12", "0"],
            &["store", "2", "7", "0"],
            &["web", "NULL", "4", "0"],
            &["web", "10", "8", "0"],
            &["web", "20", "7", "0"],
            &["web", "30", "1", "0"],
            &["store", "NULL", "20", "1"],
            &["web", "NULL", "20", "1"],
            &["NULL", "NULL", "40", "3"],
        ])
    );
}

#[tokio::test]
async fn rollup_over_no_rows_still_has_the_grand_total() {
    assert_eq!(
        rows("SELECT a, sum(v), count(*) FROM s WHERE v > 100 GROUP BY ROLLUP(a)").await,
        table(&[&["NULL", "NULL", "0"]])
    );
}

#[tokio::test]
async fn having_filters_every_rollup_level() {
    assert_eq!(
        rows(&format!(
            "SELECT a, b, sum(v), {LVL} FROM s GROUP BY ROLLUP(a, b) HAVING sum(v) > 6 {ORDER}"
        ))
        .await,
        table(&[
            &["1", "20", "7", "0"],
            &["1", "NULL", "12", "1"],
            &["2", "NULL", "7", "1"],
            &["NULL", "NULL", "20", "3"],
        ])
    );
}

#[tokio::test]
async fn min_max_count_per_rollup_level() {
    assert_eq!(
        rows(&format!(
            "SELECT a, b, min(v), max(v), count(v), {LVL} FROM s WHERE a IS NOT NULL \
             GROUP BY ROLLUP(a, b) {ORDER}"
        ))
        .await,
        table(&[
            &["1", "10", "5", "5", "1", "0"],
            &["1", "20", "7", "7", "1", "0"],
            &["2", "NULL", "4", "4", "1", "0"],
            &["2", "10", "3", "3", "1", "0"],
            &["1", "NULL", "5", "7", "2", "1"],
            &["2", "NULL", "3", "4", "2", "1"],
            &["NULL", "NULL", "3", "7", "4", "3"],
        ])
    );
}

// ORDER BY on qualified ROLLUP keys, as with a plain GROUP BY. Expected rows
// were taken from Trino 484, which sorts NULLs last in both directions.

#[tokio::test]
async fn order_by_a_qualified_rollup_key_that_is_not_selected() {
    assert_eq!(
        rows("SELECT sum(v) FROM s GROUP BY ROLLUP(s.a, s.b) ORDER BY s.b, s.a, sum(v)").await,
        table(&[
            &["5"],
            &["3"],
            &["7"],
            &["1"],
            &["12"],
            &["4"],
            &["7"],
            &["1"],
            &["20"],
        ])
    );
}

#[tokio::test]
async fn order_by_a_selected_qualified_rollup_key_descending() {
    assert_eq!(
        rows("SELECT s.a, sum(v) FROM s GROUP BY ROLLUP(s.a, s.b) ORDER BY s.a DESC, sum(v)").await,
        table(&[
            &["2", "3"],
            &["2", "4"],
            &["2", "7"],
            &["1", "5"],
            &["1", "7"],
            &["1", "12"],
            &["NULL", "1"],
            &["NULL", "1"],
            &["NULL", "20"],
        ])
    );
}

async fn query_error(sql: &str) -> String {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    match arneb_protocol::__private::execute_query(sql, &cm, &cr, None, &pool).await {
        Ok(_) => panic!("expected an error: {sql}"),
        Err(e) => e.to_string(),
    }
}

/// `GROUPING(a, b)` is Trino's bit set: `GROUPING(a) * 2 + GROUPING(b)`.
#[tokio::test]
async fn grouping_with_several_arguments_is_a_bit_set() {
    let lvl = "grouping(a, b) AS lvl";
    assert_eq!(
        rows(&format!(
            "SELECT a, b, sum(v), {lvl} FROM s GROUP BY ROLLUP(a, b) {ORDER}"
        ))
        .await,
        table(&[
            &["NULL", "30", "1", "0"],
            &["1", "10", "5", "0"],
            &["1", "20", "7", "0"],
            &["2", "NULL", "4", "0"],
            &["2", "10", "3", "0"],
            &["NULL", "NULL", "1", "1"],
            &["1", "NULL", "12", "1"],
            &["2", "NULL", "7", "1"],
            &["NULL", "NULL", "20", "3"],
        ])
    );
}

/// The first argument is the most significant bit, whatever the ROLLUP
/// order: `GROUPING(b, a)` is 2 on the `(a)` subtotals.
#[tokio::test]
async fn grouping_bits_follow_the_argument_order() {
    assert_eq!(
        rows(
            "SELECT DISTINCT grouping(b, a), grouping(a, a, b) FROM s GROUP BY ROLLUP(a, b) \
             ORDER BY 1"
        )
        .await,
        table(&[&["0", "0"], &["2", "1"], &["3", "7"]])
    );
}

/// Under a plain GROUP BY every key is grouped, so `GROUPING` is 0.
#[tokio::test]
async fn grouping_under_a_plain_group_by_is_zero() {
    assert_eq!(
        rows(
            "SELECT a, grouping(a), grouping(a, b), sum(v) FROM s GROUP BY a, b \
             HAVING grouping(b) = 0 AND a = 1 ORDER BY sum(v)"
        )
        .await,
        table(&[&["1", "0", "0", "5"], &["1", "0", "0", "7"]])
    );
}

#[tokio::test]
async fn grouping_of_something_that_is_not_a_grouping_key_is_an_error() {
    for sql in [
        "SELECT grouping(v) FROM s GROUP BY ROLLUP(a, b)",
        "SELECT a, grouping(a, v) FROM s GROUP BY a",
        "SELECT grouping(a) FROM s",
        "SELECT count(*), grouping(a) FROM s",
    ] {
        let err = query_error(sql).await;
        assert!(err.contains("not a grouping expression"), "{sql}: {err}");
    }
}

/// A ROLLUP with no aggregate still has every level, the grand total
/// included, even over no rows.
#[tokio::test]
async fn rollup_without_aggregates() {
    assert_eq!(
        rows("SELECT a, grouping(a) FROM s WHERE a IS NOT NULL GROUP BY ROLLUP(a) ORDER BY 2, 1")
            .await,
        table(&[&["1", "0"], &["2", "0"], &["NULL", "1"]])
    );
    assert_eq!(
        rows("SELECT a, grouping(a) FROM s WHERE v > 100 GROUP BY ROLLUP(a)").await,
        table(&[&["NULL", "1"]])
    );
}

// Split as on a cluster (#232): a ROLLUP whose aggregates all decompose is
// aggregated once at the finest level, which the workers pre-aggregate, and
// every level is rolled up from those groups. `rows` already checks each
// query above against standalone; these check which plan it took.

const PRE_AGGREGATED: &str = "PartialAggregate";

#[tokio::test]
async fn a_decomposable_rollup_is_pre_aggregated_below_the_rollup() {
    let sql = format!(
        "SELECT a, b, sum(v), count(*), min(v), max(v), {LVL} FROM s GROUP BY ROLLUP(a, b)"
    );
    let plans = fragmented_plans(&sql).await;
    assert!(plans[0].contains(PRE_AGGREGATED), "{plans:?}");
}

#[tokio::test]
async fn avg_over_a_rollup_is_summed_and_counted_per_level() {
    let sql = format!("SELECT a, b, avg(v), {LVL} FROM s GROUP BY ROLLUP(a, b) {ORDER}");
    assert!(
        fragmented_plans(&sql).await[0].contains(PRE_AGGREGATED),
        "AVG should be split into SUM and COUNT"
    );
    assert_eq!(
        rows(&sql).await,
        table(&[
            &["NULL", "30", "1.0", "0"],
            &["1", "10", "5.0", "0"],
            &["1", "20", "7.0", "0"],
            &["2", "NULL", "4.0", "0"],
            &["2", "10", "3.0", "0"],
            &["NULL", "NULL", "1.0", "1"],
            &["1", "NULL", "6.0", "1"],
            &["2", "NULL", "3.5", "1"],
            &["NULL", "NULL", "4.0", "3"],
        ])
    );
}

/// `rows` compares the split plan with the standalone one cell by cell: the
/// averages of every level are rounded once, half away from zero, from the
/// sums and counts of the finest level (3.5 is 4, -3.5 is -4, 19 / 4 is 5).
#[tokio::test]
async fn avg_of_decimals_over_a_rollup_is_exact_at_every_level() {
    let sql = format!(
        "SELECT a, b, avg(CAST(v AS DECIMAL(5, 0))), avg(CAST(-v AS DECIMAL(5, 0))), \
         avg(CAST(nullif(v, 1) AS DECIMAL(20, 0))), {LVL} FROM s GROUP BY ROLLUP(a, b) {ORDER}"
    );
    assert!(fragmented_plans(&sql).await[0].contains(PRE_AGGREGATED));
    assert_eq!(
        rows(&sql).await,
        table(&[
            &["NULL", "30", "1", "-1", "NULL", "0"],
            &["1", "10", "5", "-5", "5", "0"],
            &["1", "20", "7", "-7", "7", "0"],
            &["2", "NULL", "4", "-4", "4", "0"],
            &["2", "10", "3", "-3", "3", "0"],
            &["NULL", "NULL", "1", "-1", "NULL", "1"],
            &["1", "NULL", "6", "-6", "6", "1"],
            &["2", "NULL", "4", "-4", "4", "1"],
            &["NULL", "NULL", "4", "-4", "5", "3"],
        ])
    );
    let empty = "SELECT a, avg(CAST(v AS DECIMAL(5, 0))) FROM s WHERE v > 100 GROUP BY ROLLUP(a)";
    assert!(fragmented_plans(empty).await[0].contains(PRE_AGGREGATED));
    assert_eq!(rows(empty).await, table(&[&["NULL", "NULL"]]));
}

/// 6e37 + 6e37 has 39 digits, too many for a SUM but not for the average, so
/// such a wide AVG keeps the plan that computes it whole.
#[tokio::test]
async fn avg_of_decimals_too_wide_to_sum_is_not_split() {
    let wide = format!("CAST('6{}' AS DECIMAL(38, 0))", "0".repeat(37));
    let average = format!("6{}", "0".repeat(37));
    let global = format!("SELECT avg({wide}) FROM s WHERE a = 1");
    assert!(!fragmented_plans(&global).await[0].contains(PRE_AGGREGATED));
    assert_eq!(rows(&global).await, table(&[&[&average]]));
    let rollup = format!("SELECT a, avg({wide}) FROM s WHERE a = 1 GROUP BY ROLLUP(a) ORDER BY a");
    assert!(!fragmented_plans(&rollup).await[0].contains(PRE_AGGREGATED));
    assert_eq!(
        rows(&rollup).await,
        table(&[&["1", &average], &["NULL", &average]])
    );
}

#[tokio::test]
async fn avg_and_count_over_no_rows_keep_their_grand_total() {
    let sql = "SELECT a, avg(v), count(v), count(*) FROM s WHERE v > 100 GROUP BY ROLLUP(a)";
    assert!(fragmented_plans(sql).await[0].contains(PRE_AGGREGATED));
    assert_eq!(rows(sql).await, table(&[&["NULL", "NULL", "0", "0"]]));
}

#[tokio::test]
async fn a_distinct_aggregate_keeps_the_rollup_over_the_raw_rows() {
    let sql = format!("SELECT a, b, count(DISTINCT v), {LVL} FROM s GROUP BY ROLLUP(a, b) {ORDER}");
    assert!(!fragmented_plans(&sql).await[0].contains(PRE_AGGREGATED));
    assert_eq!(
        rows(&sql).await,
        table(&[
            &["NULL", "30", "1", "0"],
            &["1", "10", "1", "0"],
            &["1", "20", "1", "0"],
            &["2", "NULL", "1", "0"],
            &["2", "10", "1", "0"],
            &["NULL", "NULL", "1", "1"],
            &["1", "NULL", "2", "1"],
            &["2", "NULL", "2", "1"],
            &["NULL", "NULL", "5", "3"],
        ])
    );
}

// CUBE and GROUPING SETS. `rows` also checks each query split into stages.

#[tokio::test]
async fn cube_has_every_subset_of_its_keys() {
    assert_eq!(
        rows(&format!(
            "SELECT a, b, sum(v), count(*), {LVL} FROM s GROUP BY CUBE(a, b) {ORDER}"
        ))
        .await,
        table(&[
            &["NULL", "30", "1", "1", "0"],
            &["1", "10", "5", "1", "0"],
            &["1", "20", "7", "1", "0"],
            &["2", "NULL", "4", "1", "0"],
            &["2", "10", "3", "1", "0"],
            &["NULL", "NULL", "1", "1", "1"],
            &["1", "NULL", "12", "2", "1"],
            &["2", "NULL", "7", "2", "1"],
            &["NULL", "NULL", "4", "1", "2"],
            &["NULL", "10", "8", "2", "2"],
            &["NULL", "20", "7", "1", "2"],
            &["NULL", "30", "1", "1", "2"],
            &["NULL", "NULL", "20", "5", "3"],
        ])
    );
}

#[tokio::test]
async fn grouping_sets_are_those_written() {
    let expected = table(&[
        &["NULL", "NULL", "1", "1"],
        &["1", "NULL", "12", "1"],
        &["2", "NULL", "7", "1"],
        &["NULL", "NULL", "4", "2"],
        &["NULL", "10", "8", "2"],
        &["NULL", "20", "7", "2"],
        &["NULL", "30", "1", "2"],
    ]);
    for sets in ["(a), (b)", "a, b"] {
        let sql = format!("SELECT a, b, sum(v), {LVL} FROM s GROUP BY GROUPING SETS ({sets})");
        assert_eq!(rows(&format!("{sql} {ORDER}")).await, expected);
    }
}

/// A CUBE is over a set of elements, so a repeated one adds nothing, unlike in
/// a ROLLUP. Rows from Trino 484.
#[tokio::test]
async fn a_repeated_element_counts_once_in_a_cube() {
    for (group_by, levels) in [
        ("CUBE(a, a)", "0 1"),
        ("CUBE((a, b), (b, a))", "0 3"),
        ("CUBE(a, (a, b))", "0 0 1 3"),
        ("CUBE(a), CUBE(a)", "0 0 0 1"),
        ("ROLLUP(a, a)", "0 0 1"),
    ] {
        let arguments = if group_by.contains('b') { "a, b" } else { "a" };
        let found: Vec<String> = rows(&format!(
            "SELECT grouping({arguments}) FROM s WHERE v = 7 GROUP BY {group_by} ORDER BY 1"
        ))
        .await
        .into_iter()
        .flatten()
        .collect();
        assert_eq!(found.join(" "), levels, "{group_by}");
    }
}

/// A set written twice gives its rows twice, as in Trino.
#[tokio::test]
async fn a_repeated_grouping_set_repeats_its_rows() {
    assert_eq!(
        rows("SELECT sum(v) FROM s GROUP BY GROUPING SETS ((), (a), ()) ORDER BY 1").await,
        table(&[&["1"], &["7"], &["12"], &["20"], &["20"]])
    );
}

#[tokio::test]
async fn elements_combine_and_composite_keys_go_together() {
    for (group_by, levels) in [
        ("a, ROLLUP(b), v", "0 2"),
        ("a, CUBE(b), GROUPING SETS (v, ())", "0 1 2 3"),
        ("ROLLUP((a, b), v)", "0 1 7"),
        ("CUBE((a, b), v)", "0 1 6 7"),
        ("GROUPING SETS ((a, b), (b, v))", "1 4"),
        ("ROLLUP(a), a, b, v", "0"),
        ("(a, b), v", "0"),
        ("v, (), a, b", "0"),
    ] {
        let sql = format!(
            "SELECT DISTINCT grouping(a, b, v) FROM s WHERE a = 1 GROUP BY {group_by} ORDER BY 1"
        );
        let found: Vec<String> = rows(&sql).await.into_iter().flatten().collect();
        assert_eq!(found.join(" "), levels, "{group_by}");
    }
}

#[tokio::test]
async fn a_position_in_a_grouping_set_names_a_select_item() {
    assert_eq!(
        rows("SELECT a + 1, sum(v) FROM s WHERE a > 0 GROUP BY CUBE(1) ORDER BY 1").await,
        table(&[&["2", "12"], &["3", "7"], &["NULL", "19"]])
    );
}

/// `()` is one group whatever the input; the other sets need rows.
#[tokio::test]
async fn the_empty_grouping_set_over_no_rows() {
    for (sql, expected) in [
        (
            "SELECT count(*), sum(v) FROM s WHERE v > 100 GROUP BY ()",
            vec![vec!["0", "NULL"]],
        ),
        ("SELECT 1 FROM s WHERE v > 100 GROUP BY ()", vec![vec!["1"]]),
        ("SELECT 1 FROM s GROUP BY (), ()", vec![vec!["1"]]),
        (
            "SELECT a, count(*) FROM s WHERE v > 100 GROUP BY CUBE(a)",
            vec![vec!["NULL", "0"]],
        ),
        (
            "SELECT a, count(*) FROM s WHERE v > 100 GROUP BY GROUPING SETS (a, b)",
            vec![],
        ),
        (
            "SELECT a, count(*) FROM s WHERE v > 100 GROUP BY a, CUBE(b)",
            vec![],
        ),
    ] {
        assert_eq!(rows(sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn distinct_and_avg_per_grouping_set() {
    assert_eq!(
        rows(
            "SELECT b, count(DISTINCT a), avg(v), grouping(b) FROM s \
             GROUP BY GROUPING SETS ((b), ()) ORDER BY 4, 1"
        )
        .await,
        table(&[
            &["10", "2", "4.0", "0"],
            &["20", "1", "7.0", "0"],
            &["30", "0", "1.0", "0"],
            &["NULL", "1", "4.0", "0"],
            &["NULL", "2", "4.0", "1"],
        ])
    );
}

#[tokio::test]
async fn too_many_or_unsupported_grouping_sets_are_errors() {
    let keys = |n: usize| {
        (0..n)
            .map(|i| format!("v + {i}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    for (group_by, message) in [
        (format!("CUBE({})", keys(9)), "at most 256 grouping sets"),
        (format!("CUBE({})", keys(70)), "at most 256 grouping sets"),
        (
            "CUBE(a, b, v), CUBE(a, b, v), CUBE(a, b, v)".into(),
            "at most 256 grouping sets",
        ),
        ("CUBE(3)".into(), "position 3 is not in select list"),
        ("a WITH ROLLUP".into(), "WITH ROLLUP"),
    ] {
        let err = query_error(&format!("SELECT count(*) FROM s GROUP BY {group_by}")).await;
        assert!(err.contains(message), "{group_by}: {err}");
    }
    assert_eq!(
        rows(&format!(
            "SELECT count(*) FROM s GROUP BY CUBE({})",
            keys(8)
        ))
        .await
        .len(),
        1276
    );
}
