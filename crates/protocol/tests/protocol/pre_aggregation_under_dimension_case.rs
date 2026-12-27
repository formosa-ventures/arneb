//! `sum(CASE WHEN <dimension condition> THEN <fact value> END)` over a fact
//! joined to a dimension on its key, grouped by dimension columns and fact
//! columns: TPC-DS q02 and q59 (`sum(CASE WHEN d_day_name = 'Sunday' THEN
//! ss_sales_price END)` per week, over all of store_sales). The condition
//! only reads dimension columns, so it has one value per joined dimension
//! row, and the fact can be summed per join key (and per fact-side group
//! key) before the join: the join and the CASE then see one row per key
//! instead of one per fact row. These tests check that the fact is
//! aggregated before it meets the dimension, and that every result,
//! including the shapes that cannot be summed early, stays the same.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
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

enum Col {
    Int(Vec<Option<i32>>),
    Big(Vec<Option<i64>>),
    Text(Vec<Option<&'static str>>),
}

fn table(columns: Vec<(&str, Col)>) -> MemoryTable {
    let mut fields = Vec::new();
    let mut arrays: Vec<ArrayRef> = Vec::new();
    let mut infos = Vec::new();
    for (name, values) in columns {
        let (arrow_type, data_type, array): (_, _, ArrayRef) = match values {
            Col::Int(v) => (
                ArrowDataType::Int32,
                DataType::Int32,
                Arc::new(Int32Array::from(v)),
            ),
            Col::Big(v) => (
                ArrowDataType::Int64,
                DataType::Int64,
                Arc::new(Int64Array::from(v)),
            ),
            Col::Text(v) => (
                ArrowDataType::Utf8,
                DataType::Utf8,
                Arc::new(StringArray::from(v)),
            ),
        };
        fields.push(Field::new(name, arrow_type, true));
        arrays.push(array);
        infos.push(ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
        });
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    MemoryTable::new(infos, vec![batch])
}

/// - `d(dk, wk, name)`: (1, 10, 'a') (2, 10, 'b') (3, 11, 'a') (3, 11, 'b')
///   (4, 11, NULL). Key 3 is there twice, with different names.
/// - `f(k, s, x)`: (1, 100, 5) (1, 100, 7) (1, 200, 1) (2, 100, 3)
///   (2, 100, NULL) (3, 100, 4) (3, 200, 6) (4, 100, 9) (4, 300, 9)
///   (NULL, 100, 50) (5, 100, 70). Key NULL and key 5 match no dimension row.
/// - `d1(dk, wk, name)`: (1, 10, 'a'). A dimension that holds one key.
/// - `g(k, x)`: (1, 100) (3, NULL) (2, 20)
/// - `bf(k, x)`, `x` a BIGINT: (1, i64::MAX) (1, 1) (2, 5) (9, i64::MAX)
///   (9, 1). Summing `x` over key 1 or over key 9 overflows; key 9 matches
///   no dimension row.
fn setup() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let schema = Arc::new(MemorySchema::new());
    schema.register_table(
        "d",
        Arc::new(table(vec![
            (
                "dk",
                Col::Int(vec![Some(1), Some(2), Some(3), Some(3), Some(4)]),
            ),
            (
                "wk",
                Col::Int(vec![Some(10), Some(10), Some(11), Some(11), Some(11)]),
            ),
            (
                "name",
                Col::Text(vec![Some("a"), Some("b"), Some("a"), Some("b"), None]),
            ),
        ])),
    );
    schema.register_table(
        "f",
        Arc::new(table(vec![
            (
                "k",
                Col::Int(vec![
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    Some(3),
                    Some(3),
                    Some(4),
                    Some(4),
                    None,
                    Some(5),
                ]),
            ),
            (
                "s",
                Col::Int(vec![
                    Some(100),
                    Some(100),
                    Some(200),
                    Some(100),
                    Some(100),
                    Some(100),
                    Some(200),
                    Some(100),
                    Some(300),
                    Some(100),
                    Some(100),
                ]),
            ),
            (
                "x",
                Col::Int(vec![
                    Some(5),
                    Some(7),
                    Some(1),
                    Some(3),
                    None,
                    Some(4),
                    Some(6),
                    Some(9),
                    Some(9),
                    Some(50),
                    Some(70),
                ]),
            ),
        ])),
    );
    schema.register_table(
        "d1",
        Arc::new(table(vec![
            ("dk", Col::Int(vec![Some(1)])),
            ("wk", Col::Int(vec![Some(10)])),
            ("name", Col::Text(vec![Some("a")])),
        ])),
    );
    schema.register_table(
        "g",
        Arc::new(table(vec![
            ("k", Col::Int(vec![Some(1), Some(3), Some(2)])),
            ("x", Col::Int(vec![Some(100), None, Some(20)])),
        ])),
    );
    schema.register_table(
        "bf",
        Arc::new(table(vec![
            (
                "k",
                Col::Int(vec![Some(1), Some(1), Some(2), Some(9), Some(9)]),
            ),
            (
                "x",
                Col::Big(vec![
                    Some(i64::MAX),
                    Some(1),
                    Some(5),
                    Some(i64::MAX),
                    Some(1),
                ]),
            ),
        ])),
    );
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
    let catalog_manager = Arc::new(CatalogManager::new("memory", "default"));
    catalog_manager.register_catalog("memory", catalog);
    let registry = ConnectorRegistry::new();
    registry.register("memory", Arc::new(factory));
    (catalog_manager, Arc::new(registry))
}

/// Runs a plan the way a cluster splits it, as in `group_by_rollup.rs`.
struct Fragmented;

#[async_trait::async_trait]
impl DistributedExecutor for Fragmented {
    async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        let inlined = inline(PlanFragmenter::new().fragment(plan));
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

/// [`Fragmented`] on a cluster with distributed dynamic filtering on
/// (`ARNEB_DISTRIBUTED_DF`): the planner may then sum the fact before a
/// filtered dimension, since the join's filter reaches the fact scan below
/// the sum. The stages here run without the filter, so the rows show the
/// plan itself is right.
struct FragmentedWithDynamicFilters;

#[async_trait::async_trait]
impl DistributedExecutor for FragmentedWithDynamicFilters {
    async fn execute(
        &self,
        plan: LogicalPlan,
        exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        Fragmented.execute(plan, exec_ctx).await
    }

    fn has_workers(&self) -> bool {
        true
    }

    fn dynamic_filtering(&self) -> bool {
        true
    }
}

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
            serde_json::Value::Object(map) => map.values_mut().for_each(|v| substitute(v, roots)),
            serde_json::Value::Array(items) => items.iter_mut().for_each(|v| substitute(v, roots)),
            _ => {}
        }
    }
    let mut roots = HashMap::new();
    stage_roots(&fragment.source_fragments, &mut roots);
    let mut root = serde_json::to_value(&fragment.root).unwrap();
    substitute(&mut root, &roots);
    serde_json::from_value(root).unwrap()
}

fn cells(batches: &[RecordBatch]) -> Vec<Vec<String>> {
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

async fn run(sql: &str, executor: Option<&dyn DistributedExecutor>) -> Vec<Vec<String>> {
    let (cm, cr) = setup();
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
    let (_plan, batches) = arneb_protocol::__private::execute_query(sql, &cm, &cr, executor, &pool)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\n{e}"));
    cells(&batches)
}

/// Rows of `sql`, standalone and split into stages: both must be `expected`.
async fn check_rows(sql: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(run(sql, None).await, expected, "standalone: {sql}");
    assert_eq!(
        run(sql, Some(&Fragmented)).await,
        expected,
        "fragmented: {sql}"
    );
}

/// The lines of `EXPLAIN <sql>`.
async fn explain(sql: &str) -> Vec<String> {
    explain_on(sql, None).await
}

/// The lines of `EXPLAIN <sql>` planned for `executor`.
async fn explain_on(sql: &str, executor: Option<&dyn DistributedExecutor>) -> Vec<String> {
    run(&format!("EXPLAIN {sql}"), executor)
        .await
        .into_iter()
        .flatten()
        .flat_map(|cell| cell.lines().map(str::to_string).collect::<Vec<_>>())
        .collect()
}

/// Whether the rows of every scan of `table` pass through an aggregate
/// before they reach a join: walking up from the scan line, by indentation,
/// an `Aggregate` comes before any `Join`.
fn aggregated_before_join(plan: &[String], table: &str) -> bool {
    let indent = |line: &str| line.len() - line.trim_start().len();
    let scans: Vec<usize> = plan
        .iter()
        .enumerate()
        .filter(|(_, line)| {
            line.trim_start()
                .starts_with(&format!("TableScan: {table} "))
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        !scans.is_empty(),
        "no scan of {table} in\n{}",
        plan.join("\n")
    );
    scans.iter().all(|&scan| {
        let mut level = indent(&plan[scan]);
        for line in plan[..scan].iter().rev() {
            if indent(line) >= level {
                continue;
            }
            level = indent(line);
            let node = line.trim_start();
            if node.contains("Aggregate") {
                return true;
            }
            if node.starts_with("Join") {
                return false;
            }
        }
        false
    })
}

const BY_WEEK_AND_STORE: &str = "SELECT wk, s, \
     sum(CASE WHEN name = 'a' THEN x END) sa, sum(CASE WHEN name = 'b' THEN x END) sb \
     FROM f JOIN d ON dk = k GROUP BY wk, s ORDER BY wk, s";

#[tokio::test]
async fn sums_of_a_dimension_case_by_dimension_and_fact_keys_keep_their_values() {
    // Key 3 joins two dimension rows ('a' and 'b'), so its facts count in
    // both sums. Key 4's name is NULL: its groups exist, with NULL sums.
    check_rows(
        BY_WEEK_AND_STORE,
        &[
            &["10", "100", "12", "3"],
            &["10", "200", "1", "NULL"],
            &["11", "100", "4", "4"],
            &["11", "200", "6", "6"],
            &["11", "300", "NULL", "NULL"],
        ],
    )
    .await;
}

#[tokio::test]
async fn the_fact_is_summed_before_it_meets_the_dimension() {
    let plan = explain(BY_WEEK_AND_STORE).await;
    assert!(aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
}

const UNION_BY_WEEK: &str = "SELECT wk, \
     sum(CASE WHEN name = 'a' THEN x END), sum(CASE WHEN name = 'b' THEN x END) \
     FROM (SELECT k, x FROM f UNION ALL SELECT k, x FROM g) u JOIN d ON dk = k \
     GROUP BY wk ORDER BY wk";

#[tokio::test]
async fn a_union_of_facts_keeps_its_values() {
    check_rows(UNION_BY_WEEK, &[&["10", "113", "23"], &["11", "10", "10"]]).await;
}

#[tokio::test]
async fn every_fact_of_a_union_is_summed_before_it_meets_the_dimension() {
    let plan = explain(UNION_BY_WEEK).await;
    assert!(aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
    assert!(aggregated_before_join(&plan, "g"), "{}", plan.join("\n"));
}

#[tokio::test]
async fn aggregates_that_cannot_be_summed_early_keep_their_values() {
    // An ELSE that is not NULL counts rows, count and avg are not sums, and a
    // condition on the fact value differs between the rows of one key.
    check_rows(
        "SELECT wk, sum(CASE WHEN name = 'a' THEN x ELSE 1 END), \
         count(CASE WHEN name = 'a' THEN x END), avg(CASE WHEN name = 'b' THEN x END), \
         sum(CASE WHEN x > 4 THEN x END) \
         FROM f JOIN d ON dk = k GROUP BY wk ORDER BY wk",
        &[
            &["10", "15", "3", "3.0", "12"],
            &["11", "14", "2", "5.0", "30"],
        ],
    )
    .await;
}

#[tokio::test]
async fn a_bigint_sum_does_not_overflow_on_rows_the_case_discards() {
    // Key 1's name is 'a' and key 9 has no dimension row, so the query
    // never adds their values. Summing them per key first would fail with
    // a BIGINT overflow.
    check_rows(
        "SELECT sum(CASE WHEN name = 'b' THEN x END) FROM bf JOIN d ON dk = k",
        &[&["5"]],
    )
    .await;
    check_rows(
        "SELECT wk, sum(CASE WHEN name = 'b' THEN x END) FROM bf JOIN d ON dk = k \
         GROUP BY wk ORDER BY wk",
        &[&["10", "5"]],
    )
    .await;
}

const FILTERED_DIMENSION: &str = "SELECT wk, sum(CASE WHEN name = 'a' THEN x END) \
     FROM f JOIN d ON dk = k WHERE wk = 10 GROUP BY wk ORDER BY wk";

#[tokio::test]
async fn a_filtered_dimension_keeps_its_values() {
    check_rows(FILTERED_DIMENSION, &[&["10", "13"]]).await;
}

#[tokio::test]
async fn the_fact_is_not_summed_before_a_filtered_dimension() {
    // The filter makes the join selective and lets its dynamic filter
    // prune the fact scan; summing all of the fact first would lose both.
    let plan = explain(FILTERED_DIMENSION).await;
    assert!(!aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
}

const SELECTIVE_DIMENSION: &str = "SELECT wk, s, \
     sum(CASE WHEN name = 'a' THEN x END) sa, sum(CASE WHEN name = 'b' THEN x END) sb \
     FROM f JOIN d ON dk = k WHERE wk = 11 GROUP BY wk, s ORDER BY wk, s";

#[tokio::test]
async fn a_filtered_dimension_is_summed_first_when_its_dynamic_filter_reaches_the_fact() {
    // #526: with distributed dynamic filtering the join's filter reaches the
    // scan of `f` below the per-key sum, so the fold no longer needs an
    // unfiltered dimension. Without it (standalone, or the flag off) the
    // plan is kept, as `the_fact_is_not_summed_before_a_filtered_dimension`
    // checks.
    for sql in [FILTERED_DIMENSION, SELECTIVE_DIMENSION] {
        let plan = explain_on(sql, Some(&FragmentedWithDynamicFilters)).await;
        assert!(aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
        let plan = explain_on(sql, Some(&Fragmented)).await;
        assert!(!aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
    }
}

#[tokio::test]
async fn a_filtered_dimension_summed_first_keeps_its_values() {
    // Keys 1, 2 and 5 and the NULL key fail the filter or match no
    // dimension row; key 3 matches two rows, key 4 a NULL name.
    let expected: &[&[&str]] = &[
        &["11", "100", "4", "4"],
        &["11", "200", "6", "6"],
        &["11", "300", "NULL", "NULL"],
    ];
    check_rows(SELECTIVE_DIMENSION, expected).await;
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
    assert_eq!(
        run(SELECTIVE_DIMENSION, Some(&FragmentedWithDynamicFilters)).await,
        expected
    );
    assert_eq!(
        run(FILTERED_DIMENSION, Some(&FragmentedWithDynamicFilters)).await,
        vec![vec!["10".to_string(), "13".to_string()]]
    );
}

const ONE_KEY_DIMENSION: &str = "SELECT wk, s, sum(CASE WHEN name = 'a' THEN x END) \
     FROM f JOIN d1 ON dk = k GROUP BY wk, s ORDER BY wk, s";

#[tokio::test]
async fn a_dimension_holding_few_keys_keeps_its_values() {
    // The fact is summed per key before the join, and the join's dynamic
    // filter on `k`, a key of that sum, is tagged on the scan of `f` below
    // it. Dropping whole keys there must leave the same rows: only key 1
    // matches the dimension.
    check_rows(
        ONE_KEY_DIMENSION,
        &[&["10", "100", "12"], &["10", "200", "1"]],
    )
    .await;
    let plan = explain(ONE_KEY_DIMENSION).await;
    assert!(aggregated_before_join(&plan, "f"), "{}", plan.join("\n"));
}
