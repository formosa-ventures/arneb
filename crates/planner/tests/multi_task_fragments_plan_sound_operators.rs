//! A fragment that runs several tasks gives each task a slice of its rows:
//! its share of a scan, or one bucket of a hash-partitioned input. Every
//! operator in such a fragment must still produce the rows it would produce
//! over all of its input. A `LIMIT` below the fragment's top, a single-step
//! or final aggregate, a `DISTINCT` or a window whose input is not bucketed on
//! its own keys finishes each slice separately. A join of two sliced inputs
//! finds a match only when both are bucketed on the compared columns, pair by
//! pair. A `RIGHT` / `FULL` join emits the unmatched rows of its preserved side
//! once per task when that side is sent whole to every task. A fragment whose
//! every task emits the same whole input sends those rows once per task.
//!
//! Measured on TPC-DS SF30 with a coordinator and two workers (`warehouse`
//! has 6 rows, `inventory` 31,321,566, of which 5,220,261 in warehouse 1, and
//! 240,000 groups per warehouse and item):
//!
//! - `(SELECT * FROM inventory WHERE inv_warehouse_sk = 1) a RIGHT JOIN
//!   warehouse` returned 5,220,272 rows where 5,220,266 are correct; `FULL
//!   JOIN` the same. The rows per warehouse and item, `RIGHT JOIN warehouse`,
//!   returned 240,006 where 240,000 are correct. Written as `warehouse LEFT
//!   JOIN ..` both returned the correct count.
//! - A per warehouse and item aggregate with `stddev_samp` and
//!   `count(DISTINCT inv_date_sk)`, filtered by `EXISTS` on `warehouse`,
//!   returned its 240,000 groups with day counts summing to 15,520,776 where
//!   31,321,566 is correct; under `NOT EXISTS` it returned 240,000 groups where
//!   none is correct. Listed item first and filtered by `EXISTS` on another
//!   warehouse's `inventory` rows: 15,658,314; under `NOT EXISTS`, 240,000
//!   groups where none is correct.
//! - `(SELECT * FROM inventory LIMIT 1000)` filtered by `EXISTS` on
//!   `warehouse` returned 2,000 rows; left-joined to `inventory` on its three
//!   key columns, 2,000. `warehouse` filtered by `EXISTS` on that subquery
//!   returned two warehouses where the subquery holds one, and the same query
//!   run again failed with "consumer dropped receiver mid-stream on a
//!   must-drain exchange".
//! - TPC-DS q39b returned 54 rows where 21 are correct (#250).
//!
//! The same shapes written as `IN`, as an inner join to `inventory` on the
//! key columns, or with the preserved side written first, returned the
//! correct counts; so did every benchmark query other than q39b.
//!
//! The tests below fragment every combination of a subquery shape and a way
//! of joining it, and check each multi-task fragment operator by operator.
//! The TPC-H and TPC-DS queries other than q39b already plan sound fragments,
//! and keep the plans they have today.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{
    CatalogManager, ColumnStatistics, MemoryCatalog, MemorySchema, TableProvider, TableStatistics,
};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_planner::{
    FragmentType, JoinCondition, LogicalOptimizer, LogicalPlan, PartitioningScheme, PlanExpr,
    PlanFragment, PlanFragmenter, QueryPlanner,
};
use arneb_sql_parser::ast::{BinaryOp, JoinType};

const WORKERS: usize = 2;
const BROADCAST_MAX_BUILD_BYTES: usize = 100 * 1024 * 1024;

/// Subqueries over `inventory`. Each exposes `inv_item_sk` and
/// `inv_warehouse_sk`.
const SHAPES: &[(&str, &str)] = &[
    ("T", "(SELECT * FROM inventory WHERE inv_warehouse_sk = 1)"),
    ("Tr", "(SELECT inv_item_sk, inv_date_sk, inv_warehouse_sk, inv_quantity_on_hand FROM inventory WHERE inv_warehouse_sk = 1)"),
    ("Tn", "(SELECT inv_item_sk, inv_warehouse_sk FROM inventory WHERE inv_warehouse_sk = 1)"),
    ("Tc", "(SELECT inv_date_sk, CAST(inv_item_sk + 1 AS INTEGER) AS inv_item_sk, inv_warehouse_sk, inv_quantity_on_hand FROM inventory WHERE inv_warehouse_sk = 1)"),
    ("L", "(SELECT * FROM inventory LIMIT 1000)"),
    ("Lr", "(SELECT inv_item_sk, inv_date_sk, inv_warehouse_sk, inv_quantity_on_hand FROM inventory LIMIT 1000)"),
    ("Ln", "(SELECT inv_item_sk, inv_warehouse_sk FROM inventory LIMIT 1000)"),
    ("Lo", "(SELECT * FROM inventory LIMIT 1000 OFFSET 10)"),
    ("Ls", "(SELECT * FROM inventory ORDER BY inv_quantity_on_hand LIMIT 1000)"),
    ("Lf", "(SELECT * FROM (SELECT * FROM inventory LIMIT 1000) t WHERE inv_quantity_on_hand > 5)"),
    ("D", "(SELECT DISTINCT inv_item_sk, inv_warehouse_sk FROM inventory)"),
    ("Dr", "(SELECT DISTINCT inv_warehouse_sk, inv_item_sk FROM inventory)"),
    ("D4", "(SELECT DISTINCT * FROM inventory)"),
    ("G", "(SELECT inv_warehouse_sk, inv_item_sk FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A1", "(SELECT inv_warehouse_sk, inv_item_sk, count(DISTINCT inv_date_sk) d FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A1r", "(SELECT inv_item_sk, count(DISTINCT inv_date_sk) d, inv_warehouse_sk FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A1w", "(SELECT inv_warehouse_sk, inv_item_sk, stddev_samp(inv_quantity_on_hand) s, count(DISTINCT inv_date_sk) d FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A1x", "(SELECT inv_item_sk, inv_warehouse_sk, stddev_samp(inv_quantity_on_hand) s, count(DISTINCT inv_date_sk) d FROM inventory GROUP BY inv_item_sk, inv_warehouse_sk)"),
    ("A2", "(SELECT inv_warehouse_sk, inv_item_sk, count(*) c FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A2r", "(SELECT inv_item_sk, inv_warehouse_sk, count(*) c FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A2m", "(SELECT inv_item_sk, count(*) c, inv_warehouse_sk FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A2w", "(SELECT inv_warehouse_sk, inv_item_sk, count(*) c, sum(inv_quantity_on_hand) s FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A2x", "(SELECT inv_item_sk, inv_warehouse_sk, count(*) c, sum(inv_quantity_on_hand) s FROM inventory GROUP BY inv_item_sk, inv_warehouse_sk)"),
    ("A2c", "(SELECT inv_warehouse_sk, inv_item_sk, count(*) + 1 c FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk)"),
    ("A2h", "(SELECT inv_warehouse_sk, inv_item_sk, count(*) c FROM inventory GROUP BY inv_warehouse_sk, inv_item_sk HAVING count(*) > 1)"),
    ("J", "(SELECT i.inv_date_sk, i.inv_item_sk, i.inv_warehouse_sk, d_year FROM inventory i JOIN date_dim ON i.inv_date_sk = d_date_sk)"),
    ("JL", "(SELECT i.inv_date_sk, i.inv_item_sk, i.inv_warehouse_sk, d_year FROM inventory i JOIN date_dim ON i.inv_date_sk = d_date_sk LIMIT 1000)"),
    ("JA", "(SELECT i.inv_warehouse_sk, i.inv_item_sk, count(*) c FROM inventory i JOIN date_dim ON i.inv_date_sk = d_date_sk GROUP BY i.inv_warehouse_sk, i.inv_item_sk)"),
    ("JA1", "(SELECT i.inv_warehouse_sk, i.inv_item_sk, count(DISTINCT d_year) c FROM inventory i JOIN date_dim ON i.inv_date_sk = d_date_sk GROUP BY i.inv_warehouse_sk, i.inv_item_sk)"),
    ("W", "(SELECT inv_item_sk, inv_warehouse_sk, row_number() OVER (PARTITION BY inv_item_sk ORDER BY inv_date_sk) rn FROM inventory)"),
    ("U", "(SELECT inv_item_sk, inv_warehouse_sk FROM inventory WHERE inv_warehouse_sk = 1 UNION ALL SELECT inv_item_sk, inv_warehouse_sk FROM inventory WHERE inv_warehouse_sk = 2)"),
    ("UD", "(SELECT inv_item_sk, inv_warehouse_sk FROM inventory WHERE inv_warehouse_sk = 1 UNION SELECT inv_item_sk, inv_warehouse_sk FROM inventory WHERE inv_warehouse_sk = 2)"),
];

/// Ways of using a subquery `{S}`. `warehouse` (6 rows) is broadcast;
/// `item` and the other warehouse's `inventory` rows are not.
const PARTNERS: &[(&str, &str)] = &[
    ("alone", "SELECT count(*) FROM {S} a"),
    ("JOIN wh", "SELECT count(*) FROM {S} a JOIN warehouse ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("wh JOIN", "SELECT count(*) FROM warehouse JOIN {S} a ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("LEFT wh", "SELECT count(*) FROM {S} a LEFT JOIN warehouse ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("wh LEFT", "SELECT count(*) FROM warehouse LEFT JOIN {S} a ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("RIGHT wh", "SELECT count(*) FROM {S} a RIGHT JOIN warehouse ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("FULL wh", "SELECT count(*) FROM {S} a FULL JOIN warehouse ON a.inv_warehouse_sk = w_warehouse_sk"),
    ("JOIN item", "SELECT count(*) FROM {S} a JOIN item ON a.inv_item_sk = i_item_sk"),
    ("LEFT item", "SELECT count(*) FROM {S} a LEFT JOIN item ON a.inv_item_sk = i_item_sk"),
    ("JOIN inv2", "SELECT count(*) FROM {S} a JOIN (SELECT * FROM inventory WHERE inv_warehouse_sk = 2) b ON a.inv_item_sk = b.inv_item_sk"),
    ("inv2 JOIN", "SELECT count(*) FROM (SELECT * FROM inventory WHERE inv_warehouse_sk = 2) b JOIN {S} a ON a.inv_item_sk = b.inv_item_sk"),
    ("LEFT inv2", "SELECT count(*) FROM {S} a LEFT JOIN (SELECT * FROM inventory WHERE inv_warehouse_sk = 2) b ON a.inv_item_sk = b.inv_item_sk"),
    ("JOIN2 inv2", "SELECT count(*) FROM {S} a JOIN (SELECT * FROM inventory WHERE inv_warehouse_sk = 2) b ON a.inv_item_sk = b.inv_item_sk AND a.inv_warehouse_sk = b.inv_warehouse_sk"),
    ("self JOIN", "SELECT count(*) FROM {S} a JOIN {S} b ON a.inv_item_sk = b.inv_item_sk AND a.inv_warehouse_sk = b.inv_warehouse_sk"),
    ("EXISTS wh", "SELECT count(*) FROM {S} a WHERE EXISTS (SELECT 1 FROM warehouse WHERE w_warehouse_sk = a.inv_warehouse_sk)"),
    ("NOT EX wh", "SELECT count(*) FROM {S} a WHERE NOT EXISTS (SELECT 1 FROM warehouse WHERE w_warehouse_sk = a.inv_warehouse_sk)"),
    ("EXISTS inv2", "SELECT count(*) FROM {S} a WHERE EXISTS (SELECT 1 FROM inventory b WHERE b.inv_warehouse_sk = 2 AND b.inv_item_sk = a.inv_item_sk)"),
    ("NOT EX inv2", "SELECT count(*) FROM {S} a WHERE NOT EXISTS (SELECT 1 FROM inventory b WHERE b.inv_warehouse_sk = 2 AND b.inv_item_sk = a.inv_item_sk)"),
    ("IN wh", "SELECT count(*) FROM {S} a WHERE a.inv_warehouse_sk IN (SELECT w_warehouse_sk FROM warehouse)"),
    ("item IN S", "SELECT count(*) FROM item WHERE i_item_sk IN (SELECT inv_item_sk FROM {S} a)"),
    ("item NOT IN S", "SELECT count(*) FROM item WHERE i_item_sk NOT IN (SELECT inv_item_sk FROM {S} a)"),
    ("inv2 IN S", "SELECT count(*) FROM inventory b WHERE b.inv_warehouse_sk = 2 AND b.inv_item_sk IN (SELECT inv_item_sk FROM {S} a)"),
    ("inv2 EXISTS S", "SELECT count(*) FROM inventory b WHERE b.inv_warehouse_sk = 2 AND EXISTS (SELECT 1 FROM {S} a WHERE a.inv_item_sk = b.inv_item_sk)"),
    ("wh EXISTS S", "SELECT count(*) FROM warehouse WHERE EXISTS (SELECT 1 FROM {S} a WHERE a.inv_warehouse_sk = w_warehouse_sk)"),
    ("GROUP above", "SELECT count(*) FROM (SELECT a.inv_item_sk, count(*) n FROM {S} a GROUP BY a.inv_item_sk) g"),
];

#[tokio::test]
async fn subqueries_reading_a_table_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["T", "Tr", "Tn", "Tc"]).await;
}

#[tokio::test]
async fn limit_subqueries_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["L", "Lr", "Ln", "Lo", "Ls", "Lf"]).await;
}

#[tokio::test]
async fn distinct_subqueries_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["D", "Dr", "D4", "G"]).await;
}

#[tokio::test]
async fn single_step_aggregate_subqueries_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["A1", "A1r", "A1w", "A1x"]).await;
}

#[tokio::test]
async fn two_step_aggregate_subqueries_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["A2", "A2r", "A2m", "A2w", "A2x", "A2c", "A2h"]).await;
}

#[tokio::test]
async fn subqueries_over_a_join_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["J", "JL", "JA", "JA1"]).await;
}

#[tokio::test]
async fn window_and_union_subqueries_plan_sound_fragments() {
    assert_shapes_plan_sound_fragments(&["W", "U", "UD"]).await;
}

#[tokio::test]
async fn every_subquery_shape_is_checked() {
    let checked = [
        "T", "Tr", "Tn", "Tc", "L", "Lr", "Ln", "Lo", "Ls", "Lf", "D", "Dr", "D4", "G", "A1",
        "A1r", "A1w", "A1x", "A2", "A2r", "A2m", "A2w", "A2x", "A2c", "A2h", "J", "JL", "JA",
        "JA1", "W", "U", "UD",
    ];
    let names: Vec<&str> = SHAPES.iter().map(|(name, _)| *name).collect();
    assert_eq!(names, checked);
}

#[test]
fn benchmark_queries_plan_sound_fragments() {
    let mut offenders = Vec::new();
    for (key, fragment) in benchmark_plans() {
        let found = unsound(&fragment);
        if !found.is_empty() {
            offenders.push(format!(
                "{key}: {}\n{}",
                found.join("; "),
                describe(&fragment, 0)
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "{} benchmark queries plan unsound fragments:\n{}",
        offenders.len(),
        offenders.join("\n")
    );
}

/// Q23b has two sales branches. Moving the item-membership semi join below
/// the customer join must not force that previously parallel join onto one
/// task. Inspect the join in its own fragment, not its customer scan source.
#[test]
fn tpcds_q23b_customer_joins_remain_parallel() {
    let q23b = std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(|| {
            let sql = include_str!("../../../benchmarks/tpcds/queries/q23b.sql");
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(fragment_in(
                    &benchmark_catalog("tpcds"),
                    sql.trim().trim_end_matches(';'),
                ))
        })
        .expect("planning thread")
        .join()
        .expect("plan q23b");

    fn customer_join_keys(plan: &LogicalPlan, found: &mut Vec<&'static str>) {
        if let LogicalPlan::Join {
            left: left_input,
            right: right_input,
            condition:
                JoinCondition::On(PlanExpr::BinaryOp {
                    left,
                    right,
                    op: BinaryOp::Eq,
                    ..
                }),
            ..
        } = plan
        {
            if let (PlanExpr::Column { name: left, .. }, PlanExpr::Column { name: right, .. }) =
                (left.as_ref(), right.as_ref())
            {
                fn unqualified(name: &str) -> &str {
                    name.rsplit('.').next().unwrap_or(name)
                }
                let left = unqualified(left);
                let right = unqualified(right);
                let left_schema = left_input.schema();
                let right_schema = right_input.schema();
                // The best_ss_customer membership test may itself become an
                // inner join on these same keys. Distinguish the real customer
                // dimension input (which supplies names) from that key-only CTE.
                let is_dimension = |schema: &[arneb_common::types::ColumnInfo], key: &str| {
                    schema
                        .iter()
                        .any(|c| unqualified(&c.name) == "c_first_name")
                        && schema.iter().any(|c| unqualified(&c.name) == "c_last_name")
                        && !schema.iter().any(|c| unqualified(&c.name) == key)
                };
                for key in ["cs_bill_customer_sk", "ws_bill_customer_sk"] {
                    if ((left == key && right == "c_customer_sk")
                        || (right == key && left == "c_customer_sk"))
                        && (is_dimension(&left_schema, key) || is_dimension(&right_schema, key))
                    {
                        found.push(key);
                    }
                }
            }
        }
        for child in plan_inputs(plan) {
            customer_join_keys(child, found);
        }
    }

    let mut joins = Vec::new();
    for_each_fragment(&q23b, &mut |fragment| {
        let mut keys = Vec::new();
        customer_join_keys(&fragment.root, &mut keys);
        for key in keys {
            joins.push((
                key,
                fragment.id,
                fragment.fragment_type.clone(),
                fragment.output_partitioning.clone(),
            ));
        }
    });
    joins.sort_by_key(|(key, _, _, _)| *key);
    assert_eq!(
        joins.iter().map(|(key, ..)| *key).collect::<Vec<_>>(),
        ["cs_bill_customer_sk", "ws_bill_customer_sk"],
        "expected exactly one customer join in each Q23b branch:
{}",
        describe(&q23b, 0)
    );
    for join in &joins {
        eprintln!("Q23b customer join: {join:?}");
    }
    let serial: Vec<_> = joins
        .iter()
        .filter(|(_, _, kind, _)| *kind == FragmentType::Fixed)
        .collect();
    assert!(
        serial.is_empty(),
        "Q23b customer joins regressed to single-task FIXED fragments: {serial:?}"
    );
}

/// TPC-DS q97 FULL JOINs two `GROUP BY customer, item` CTEs on those keys.
/// TPC-DS q02 and q59 sum a fact per week and day of week:
/// `sum(CASE WHEN d_day_name = 'Sunday' THEN price END)` over the fact joined
/// to date_dim. The fact is summed per join key before the join, so neither
/// the join nor the CASE runs once per fact row.
#[test]
fn tpcds_q02_and_q59_sum_their_facts_before_the_date_join() {
    for (sql, facts) in [
        (
            include_str!("../../../benchmarks/tpcds/queries/q02.sql"),
            &["web_sales", "catalog_sales"][..],
        ),
        (
            include_str!("../../../benchmarks/tpcds/queries/q59.sql"),
            &["store_sales"][..],
        ),
    ] {
        let plan = optimized_tpcds_plan(sql).to_string();
        let lines: Vec<&str> = plan.lines().collect();
        let indent = |line: &str| line.len() - line.trim_start().len();
        for fact in facts {
            let scans: Vec<usize> = (0..lines.len())
                .filter(|&i| {
                    lines[i]
                        .trim_start()
                        .starts_with(&format!("TableScan: {fact} "))
                })
                .collect();
            assert!(!scans.is_empty(), "no scan of {fact}:\n{plan}");
            for scan in scans {
                let mut level = indent(lines[scan]);
                let mut summed = false;
                for line in lines[..scan].iter().rev() {
                    if indent(line) >= level {
                        continue;
                    }
                    level = indent(line);
                    let node = line.trim_start();
                    if node.contains("Aggregate") {
                        summed = true;
                        break;
                    }
                    if node.starts_with("Join") {
                        break;
                    }
                }
                assert!(summed, "{fact} reaches a join unsummed:\n{plan}");
            }
        }
    }
}

/// In q59 the date join reads store_sales through the per-key sum: its
/// dynamic filter on `ss_sold_date_sk`, a key of that sum, still reaches the
/// store_sales scan. The sum's other columns never carry it.
#[test]
fn tpcds_q59_date_join_filters_the_fact_scan_below_its_per_key_sum() {
    fn walk<'a>(
        plan: &'a LogicalPlan,
        under_partial: bool,
        scans: &mut Vec<(bool, &'a LogicalPlan)>,
        produced: &mut Vec<arneb_planner::DynamicFilterProducer>,
    ) {
        if let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = plan
        {
            produced.extend(dynamic_filter_ids.iter().cloned());
        }
        if let LogicalPlan::TableScan { table, .. } = plan {
            if table.table == "store_sales" {
                scans.push((under_partial, plan));
            }
        }
        let under = under_partial || matches!(plan, LogicalPlan::PartialAggregate { .. });
        for child in arneb_planner::plan_children(plan) {
            walk(child, under, scans, produced);
        }
    }
    let (_, q59) = benchmark_plans()
        .into_iter()
        .find(|(key, _)| key == "tpcds q59")
        .expect("tpcds q59 is a benchmark query");
    let mut scans = Vec::new();
    let mut produced = Vec::new();
    for_each_fragment(&q59, &mut |fragment| {
        walk(&fragment.root, false, &mut scans, &mut produced)
    });
    assert_eq!(scans.len(), 2, "{}", describe(&q59, 0));
    for (under_partial, scan) in scans {
        let LogicalPlan::TableScan {
            schema,
            dynamic_filters_consumed,
            ..
        } = scan
        else {
            unreachable!()
        };
        assert!(under_partial, "{}", describe(&q59, 0));
        assert_eq!(dynamic_filters_consumed.len(), 1, "{}", describe(&q59, 0));
        let consumer = &dynamic_filters_consumed[0];
        assert_eq!(schema[consumer.column_index].name, "ss_sold_date_sk");
        assert!(
            produced
                .iter()
                .any(|p| p.id == consumer.id && p.column_name == "d_date_sk"),
            "no date join produces {:?}: {produced:?}",
            consumer.id
        );
    }
}

/// The join and both de-duplications run hash-partitioned on the keys, in
/// several tasks, not in one task over every row.
#[test]
fn tpcds_q97_joins_its_group_by_ctes_hash_partitioned() {
    let (_, q97) = benchmark_plans()
        .into_iter()
        .find(|(key, _)| key == "tpcds q97")
        .expect("tpcds q97 is a benchmark query");
    let mut full_join_fragments = Vec::new();
    for_each_fragment(&q97, &mut |fragment| {
        if fragment.root.to_string().contains("Join: Full") {
            full_join_fragments.push(fragment);
        }
    });
    assert_eq!(full_join_fragments.len(), 1, "{}", describe(&q97, 0));
    assert_eq!(
        full_join_fragments[0].fragment_type,
        FragmentType::HashPartitioned,
        "{}",
        describe(&q97, 0)
    );
    let mut single_phase = Vec::new();
    for_each_fragment(&q97, &mut |fragment| {
        for line in fragment.root.to_string().lines() {
            if line.trim_start().starts_with("Aggregate:") {
                single_phase.push(line.trim().to_string());
            }
        }
    });
    assert!(
        single_phase.is_empty(),
        "single-phase aggregates: {single_phase:?}"
    );
}

/// No benchmark query reads a table below a UNION ALL outside a SOURCE
/// fragment: union branches are scanned data-parallel. TPC-DS q02 reads
/// web_sales and catalog_sales in SOURCE fragments that also join
/// date_dim and pre-aggregate, as Trino does. In q71 and q76 each branch
/// joins its fact scan to broadcast dimensions; those branches are read
/// together in a SOURCE fragment too, not gathered into one task to join.
#[test]
fn benchmark_queries_scan_union_all_branches_in_source_fragments() {
    let mut offenders = Vec::new();
    let mut q02_union_fragments = Vec::new();
    let mut broadcast_branch_unions = Vec::new();
    for (key, root) in benchmark_plans() {
        for_each_fragment(&root, &mut |fragment| {
            let text = fragment.root.to_string();
            let mut union_indent: Option<usize> = None;
            for line in text.lines() {
                let indent = line.len() - line.trim_start().len();
                if union_indent.is_some_and(|u| indent <= u) {
                    union_indent = None;
                }
                if line.trim_start().starts_with("UnionAll") {
                    union_indent.get_or_insert(indent);
                } else if union_indent.is_some()
                    && line.trim_start().starts_with("TableScan")
                    && fragment.fragment_type != FragmentType::Source
                {
                    offenders.push(format!("{key}: {}", line.trim()));
                }
            }
            if key == "tpcds q02" && text.contains("UnionAll") {
                q02_union_fragments.push((fragment.fragment_type.clone(), text.clone()));
            }
            if (key == "tpcds q71" || key == "tpcds q76") && text.contains("UnionAll") {
                broadcast_branch_unions.push((key.clone(), fragment.fragment_type.clone(), text));
            }
        });
    }
    assert!(
        offenders.is_empty(),
        "{} scans:\n{}",
        offenders.len(),
        offenders.join("\n")
    );
    // q02 reads its `wscs` union once per use of the CTE.
    assert!(!q02_union_fragments.is_empty());
    for (fragment_type, text) in &q02_union_fragments {
        assert_eq!(*fragment_type, FragmentType::Source, "{text}");
        assert!(text.contains("PartialAggregate"), "{text}");
        assert!(text.contains("Join: Inner"), "{text}");
    }
    for query in ["tpcds q71", "tpcds q76"] {
        assert!(
            broadcast_branch_unions
                .iter()
                .any(|(key, _, _)| key == query),
            "{query} has a union fragment"
        );
    }
    for (key, fragment_type, text) in &broadcast_branch_unions {
        assert_eq!(*fragment_type, FragmentType::Source, "{key}: {text}");
        assert!(text.contains("Join: Inner"), "{key}: {text}");
    }
}

/// INTERSECT and EXCEPT read their inputs where the scans run, as UNION ALL
/// branches do: a table scanned under either is scanned in a source
/// fragment, spread over the workers, not in a fragment of one task. TPC-DS
/// q14a scans store, catalog and web sales three times under INTERSECT, and
/// in one task that is most of its time at SF30 (one worker reads 10x the
/// rows of the other).
#[test]
fn benchmark_queries_scan_intersect_and_except_inputs_in_source_fragments() {
    let mut offenders = Vec::new();
    for (key, root) in benchmark_plans() {
        for_each_fragment(&root, &mut |fragment| {
            let text = fragment.root.to_string();
            let mut set_op_indent: Option<usize> = None;
            for line in text.lines() {
                let indent = line.len() - line.trim_start().len();
                if set_op_indent.is_some_and(|u| indent <= u) {
                    set_op_indent = None;
                }
                let trimmed = line.trim_start();
                if trimmed.starts_with("Intersect") || trimmed.starts_with("Except") {
                    set_op_indent.get_or_insert(indent);
                } else if set_op_indent.is_some()
                    && trimmed.starts_with("TableScan")
                    && fragment.fragment_type != FragmentType::Source
                {
                    offenders.push(format!("{key}: {}", line.trim()));
                }
            }
        });
    }
    assert!(
        offenders.is_empty(),
        "{} scans under INTERSECT/EXCEPT outside source fragments:\n{}",
        offenders.len(),
        offenders.join("\n")
    );
    // Whatever INTERSECT and EXCEPT become, every scan of the sales tables
    // in the queries that use them runs in a source fragment.
    let plans = benchmark_plans();
    for query in ["tpcds q14a", "tpcds q14b", "tpcds q38", "tpcds q87"] {
        let (_, root) = plans.iter().find(|(key, _)| key == query).expect(query);
        let mut sales_scans = 0;
        let mut single_task = Vec::new();
        for_each_fragment(root, &mut |fragment| {
            for line in fragment.root.to_string().lines() {
                let trimmed = line.trim_start();
                if ["store_sales", "catalog_sales", "web_sales"]
                    .iter()
                    .any(|t| trimmed.starts_with(&format!("TableScan: {t} ")))
                {
                    sales_scans += 1;
                    if fragment.fragment_type != FragmentType::Source {
                        single_task.push(format!(
                            "fragment {} ({:?}): {}",
                            fragment.id,
                            fragment.fragment_type,
                            trimmed.split('[').next().unwrap_or(trimmed).trim()
                        ));
                    }
                }
            }
        });
        assert!(sales_scans >= 3, "{query}: {sales_scans} sales scans");
        assert!(
            single_task.is_empty(),
            "{query}: {} of {sales_scans} sales scans outside source fragments:\n{}",
            single_task.len(),
            single_task.join("\n")
        );
    }
}

/// The fragments of `root` whose root is an INTERSECT or EXCEPT.
fn set_op_fragments(root: &PlanFragment) -> Vec<&PlanFragment> {
    let mut found = Vec::new();
    for_each_fragment(root, &mut |fragment| {
        let first = first_line(&fragment.root);
        if first.starts_with("Intersect") || first.starts_with("Except") {
            found.push(fragment);
        }
    });
    found
}

/// The inputs of a set operation end in its one task, so a join or `IN`
/// that reads the result does not shape them: an input's `GROUP BY` keeps
/// its final step in the set operation's task (no hash-partitioned stage
/// whose buckets are gathered again right after), and an input without a
/// scan adds no stage of its own. Below the set operation run only the
/// fragments that scan its inputs.
#[test]
fn a_set_operation_under_a_join_adds_no_stage_to_its_inputs() {
    let grouped = "SELECT ss_item_sk AS k FROM store_sales GROUP BY ss_item_sk \
                   INTERSECT SELECT cs_item_sk FROM catalog_sales GROUP BY cs_item_sk";
    let shapes = [
        format!("SELECT i_brand FROM item JOIN ({grouped}) s ON i_item_sk = s.k"),
        format!("SELECT i_brand FROM item WHERE i_item_sk IN ({grouped})"),
        "SELECT i_brand FROM item WHERE i_item_sk IN (SELECT ss_item_sk FROM store_sales GROUP BY ss_item_sk \
         EXCEPT SELECT cs_item_sk FROM catalog_sales GROUP BY cs_item_sk)"
            .to_string(),
        "SELECT i_brand FROM item JOIN (SELECT ss_item_sk AS k FROM store_sales \
         INTERSECT (SELECT 1 UNION ALL SELECT 2)) s ON i_item_sk = s.k"
            .to_string(),
    ];
    let catalog = benchmark_catalog("tpcds");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let mut offenders = Vec::new();
    for sql in &shapes {
        let root = runtime.block_on(fragment_in(&catalog, sql));
        let set_ops = set_op_fragments(&root);
        assert_eq!(set_ops.len(), 1, "{sql}\n{}", describe(&root, 1));
        let mut extra = Vec::new();
        for child in &set_ops[0].source_fragments {
            for_each_fragment(child, &mut |fragment| {
                if fragment.fragment_type != FragmentType::Source {
                    extra.push(fragment.to_string());
                }
            });
        }
        let found = unsound(&root);
        if !extra.is_empty() || !found.is_empty() {
            offenders.push(format!(
                "{sql}\n  {}\n{}",
                extra
                    .into_iter()
                    .chain(found)
                    .collect::<Vec<_>>()
                    .join("\n  "),
                describe(&root, 1)
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "{} of {} shapes:\n{}",
        offenders.len(),
        shapes.len(),
        offenders.join("\n")
    );
}

/// What reads a set operation's whole result in one task runs in the set
/// operation's own task: with the root's work moved off the coordinator,
/// `.. INTERSECT .. ORDER BY` sorts there (not in a second single-task stage
/// the whole result moves to first), and `count(*)` over it (TPC-DS q38,
/// q87) counts there, so only the count leaves the task.
#[test]
fn work_over_a_set_operation_runs_in_its_task() {
    let intersect = "SELECT ss_item_sk AS k FROM store_sales INTERSECT \
                     SELECT cs_item_sk FROM catalog_sales";
    let catalog = benchmark_catalog("tpcds");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    for sql in [
        format!("{intersect} ORDER BY k"),
        format!("SELECT k FROM ({intersect}) s ORDER BY k LIMIT 10"),
        "SELECT ss_item_sk FROM store_sales EXCEPT SELECT cs_item_sk FROM catalog_sales \
         ORDER BY 1 DESC"
            .to_string(),
    ] {
        let root = runtime.block_on(fragment_with_offload_in(&catalog, &sql));
        let shown = describe(&root, 1);
        assert!(
            matches!(root.root, LogicalPlan::ExchangeNode { .. }),
            "{sql}\n{shown}"
        );
        let [stage] = root.source_fragments.as_slice() else {
            panic!("{sql}: one stage under the root\n{shown}");
        };
        let text = stage.root.to_string();
        assert!(
            text.contains("Sort") && (text.contains("Intersect") || text.contains("Except")),
            "{sql}: the sort is not in the set operation's stage\n{shown}"
        );
        assert!(unsound(&root).is_empty(), "{sql}\n{shown}");
    }

    for sql in [
        format!("SELECT count(*) FROM ({intersect}) s"),
        format!("SELECT k % 10, count(*) FROM ({intersect}) s GROUP BY k % 10"),
    ] {
        for offload in [false, true] {
            let root = runtime.block_on(fragment_planned_in(&catalog, &sql, offload));
            let shown = describe(&root, 1);
            let mut set_op_tasks = Vec::new();
            for_each_fragment(&root, &mut |fragment| {
                if fragment.root.to_string().contains("Intersect") {
                    set_op_tasks.push(first_line(&fragment.root));
                }
            });
            assert_eq!(set_op_tasks.len(), 1, "{sql} (offload {offload})\n{shown}");
            assert!(
                set_op_tasks[0].starts_with("PartialAggregate"),
                "{sql} (offload {offload}): the partial aggregate is not in the set \
                 operation's stage\n{shown}"
            );
            assert!(unsound(&root).is_empty(), "{sql}\n{shown}");
        }
    }
}

/// A union branch that reads no table (`SELECT 1`) yields its rows once. In a
/// fragment that runs several tasks every task would yield them, so such a
/// branch stays out of multi-task fragments however the union is used: as a
/// join input (broadcast or bucketed), under `IN`, under an aggregate, nested
/// in another union, first or last among the branches.
#[test]
fn a_union_all_branch_without_a_scan_runs_in_one_task() {
    let sales = "SELECT ss_item_sk FROM store_sales";
    let shapes = [
        format!("SELECT k FROM (SELECT 1 AS k UNION ALL {sales}) u"),
        format!("SELECT u.k, i_brand FROM (SELECT 1 AS k UNION ALL {sales}) u JOIN item ON u.k = i_item_sk"),
        "SELECT u.k, i_brand FROM (SELECT ss_item_sk AS k FROM store_sales UNION ALL SELECT 1) u JOIN item ON u.k = i_item_sk".to_string(),
        format!("SELECT u.k, ws_quantity FROM (SELECT 1 AS k UNION ALL {sales}) u JOIN web_sales ON u.k = ws_item_sk"),
        format!("SELECT i_brand FROM item WHERE i_item_sk IN (SELECT 1 UNION ALL {sales})"),
        format!("SELECT i_brand FROM item WHERE i_item_sk NOT IN (SELECT 1 UNION ALL {sales})"),
        format!("SELECT k, count(*) FROM (SELECT 1 AS k UNION ALL {sales}) u GROUP BY k"),
        format!("SELECT u.k, i_brand FROM (SELECT 1 AS k UNION ALL {sales} UNION ALL SELECT ws_item_sk FROM web_sales) u JOIN item ON u.k = i_item_sk"),
        "SELECT u.k, i_brand FROM (SELECT 1 AS k UNION ALL SELECT ss_item_sk FROM store_sales JOIN date_dim ON ss_sold_date_sk = d_date_sk) u JOIN item ON u.k = i_item_sk".to_string(),
        "SELECT u.k, i_brand FROM (SELECT 1 AS k UNION ALL SELECT 2) u JOIN item ON u.k = i_item_sk".to_string(),
    ];
    let catalog = benchmark_catalog("tpcds");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let mut offenders = Vec::new();
    for sql in &shapes {
        let root = runtime.block_on(fragment_in(&catalog, sql));
        let found = unsound(&root);
        if !found.is_empty() {
            offenders.push(format!(
                "{sql}\n  {}\n{}",
                found.join("\n  "),
                describe(&root, 1)
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "{} of {} shapes:\n{}",
        offenders.len(),
        shapes.len(),
        offenders.join("\n")
    );
}

/// A union whose branches all read no table has nothing to scan in
/// parallel: it stays in the fragment of the operator that reads it and
/// adds no fragment of its own.
#[test]
fn a_union_all_of_branches_without_scans_adds_no_fragment() {
    let catalog = benchmark_catalog("tpcds");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    for sql in [
        "SELECT 1 AS k UNION ALL SELECT 2",
        "SELECT k + 1 FROM (SELECT 1 AS k UNION ALL SELECT 2 UNION ALL SELECT 3) u WHERE k > 1",
    ] {
        let root = runtime.block_on(fragment_in(&catalog, sql));
        assert!(
            root.source_fragments.is_empty(),
            "{sql}\n{}",
            describe(&root, 1)
        );
    }
}

/// Fragmenting moves operators between fragments but never changes what a
/// column reference points at: every column a join condition or a semi / anti
/// join key or residual reads is still at that position of its input, under
/// the name the reference carries, and every column a projection, a filter or
/// an aggregate reads is still inside its input. (An operator dropped from under a join shifts the
/// columns after it: TPC-DS q74 then compared a `sale_type` string as a
/// `year_total` and q11 returned no rows.)
#[test]
fn benchmark_queries_keep_column_references_on_their_columns() {
    let mut offenders = Vec::new();
    for (name, plan) in benchmark_plans() {
        let mut found = Vec::new();
        for_each_fragment(&plan, &mut |fragment| {
            misplaced_references(&fragment.root, fragment.id, &mut found);
        });
        if !found.is_empty() {
            offenders.push(format!("{name}: {}", found.join("; ")));
        }
    }
    assert!(
        offenders.is_empty(),
        "{} queries read a column that is not where the reference says:\n{}",
        offenders.len(),
        offenders.join("\n")
    );
}

fn misplaced_references(
    plan: &LogicalPlan,
    fragment: impl std::fmt::Display + Copy,
    found: &mut Vec<String>,
) {
    use LogicalPlan as L;
    // Join conditions and semi / anti join keys carry the input column's
    // name, so both the position and the name are checked. A projection,
    // filter or aggregate may read an aggregate result under its alias
    // (`sum_qty` for `SUM(l_quantity)`), so there only the position is
    // checked. Expressions holding a subquery are skipped: their text
    // includes the subquery's own column references.
    let mut check = |exprs: &[&PlanExpr], schema: Vec<ColumnInfo>, by_name: bool| {
        for expr in exprs {
            if holds_a_subquery(expr) {
                continue;
            }
            for (index, name) in column_references(expr) {
                let actual = schema.get(index).map(|c| c.name.as_str());
                let misplaced = match actual {
                    None => true,
                    Some(actual) => by_name && actual != name,
                };
                if misplaced {
                    found.push(format!(
                        "[{fragment}] {} reads `{name}` at {index}, which is {actual:?}",
                        first_line(plan)
                    ));
                }
            }
        }
    };
    match plan {
        L::Join {
            left,
            right,
            condition: JoinCondition::On(on),
            ..
        } => {
            let mut schema = left.schema();
            schema.extend(right.schema());
            check(&[on], schema, true);
        }
        L::Projection { input, exprs, .. } => {
            check(&exprs.iter().collect::<Vec<_>>(), input.schema(), false);
        }
        L::Filter { input, predicate } => check(&[predicate], input.schema(), false),
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => {
            check(
                &group_by.iter().chain(aggr_exprs).collect::<Vec<_>>(),
                input.schema(),
                false,
            );
        }
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        }
        | L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            check(&[left_key], left.schema(), true);
            check(&[right_key], right.schema(), true);
            if let Some(residual) = residual {
                let mut schema = left.schema();
                schema.extend(right.schema());
                check(&[residual], schema, true);
            }
        }
        _ => {}
    }
    for input in plan_inputs(plan) {
        misplaced_references(input, fragment, found);
    }
}

/// Whether `expr` holds a scalar subquery anywhere inside it.
fn holds_a_subquery(expr: &PlanExpr) -> bool {
    use PlanExpr as E;
    match expr {
        E::ScalarSubquery { .. } => true,
        E::Column { .. } | E::Literal { .. } | E::Wildcard | E::Parameter { .. } => false,
        E::BinaryOp { left, right, .. } => holds_a_subquery(left) || holds_a_subquery(right),
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => holds_a_subquery(expr),
        E::Function { args, order_by, .. } => {
            args.iter().any(holds_a_subquery)
                || order_by
                    .as_ref()
                    .is_some_and(|keys| keys.iter().any(|key| holds_a_subquery(&key.expr)))
        }
        E::Between {
            expr, low, high, ..
        } => holds_a_subquery(expr) || holds_a_subquery(low) || holds_a_subquery(high),
        E::InList { expr, list, .. } => holds_a_subquery(expr) || list.iter().any(holds_a_subquery),
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(holds_a_subquery)
                || when_clauses
                    .iter()
                    .any(|(when, then)| holds_a_subquery(when) || holds_a_subquery(then))
                || else_result.as_deref().is_some_and(holds_a_subquery)
        }
        E::Array { elements, .. } => elements.iter().any(holds_a_subquery),
        E::ArrayContains { expr, array, .. } => holds_a_subquery(expr) || holds_a_subquery(array),
        E::ArrayElement(pair) => holds_a_subquery(&pair.0) || holds_a_subquery(&pair.1),
        E::GetField(field) => holds_a_subquery(&field.0),
    }
}

/// `(index, name)` of every column reference in `expr`.
fn column_references(expr: &PlanExpr) -> Vec<(usize, String)> {
    let text = format!("{expr:?}");
    let mut found = Vec::new();
    let marker = "Column { index: ";
    let mut rest = text.as_str();
    while let Some(at) = rest.find(marker) {
        rest = &rest[at + marker.len()..];
        let digits = rest.chars().take_while(char::is_ascii_digit).count();
        let index = rest[..digits].parse().expect("column index");
        let name_marker = ", name: \"";
        assert!(
            rest[digits..].starts_with(name_marker),
            "column without a name: {text}"
        );
        let name = &rest[digits + name_marker.len()..];
        let end = name.find('"').expect("closing quote");
        found.push((index, name[..end].to_string()));
    }
    found
}

fn plan_inputs(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    use LogicalPlan as L;
    match plan {
        L::Projection { input, .. }
        | L::Filter { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Explain { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Distinct { input }
        | L::Window { input, .. }
        | L::AssignUniqueId { input, .. }
        | L::ProjectSet { input, .. } => vec![input],
        L::Join { left, right, .. }
        | L::SemiJoin { left, right, .. }
        | L::AntiJoin { left, right, .. }
        | L::Intersect { left, right, .. }
        | L::Except { left, right, .. } => vec![left, right],
        L::ScalarSubquery { subplan, .. } => vec![subplan],
        L::UnionAll { inputs } => inputs.iter().collect(),
        L::CreateTableAsSelect { source, .. } | L::InsertInto { source, .. } => vec![source],
        L::CreateView { plan, .. } => vec![plan],
        L::TableScan { .. }
        | L::ExchangeNode { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::OneRow => vec![],
    }
}

async fn assert_shapes_plan_sound_fragments(names: &[&str]) {
    let catalog = tpcds_catalog();
    let mut offenders = Vec::new();
    for name in names {
        let (_, subquery) = SHAPES
            .iter()
            .find(|(shape, _)| shape == name)
            .unwrap_or_else(|| panic!("no shape {name}"));
        for (partner, template) in PARTNERS {
            let sql = template.replace("{S}", subquery);
            let fragment = fragment_in(&catalog, &sql).await;
            let found = unsound(&fragment);
            if !found.is_empty() {
                offenders.push(format!(
                    "{name} | {partner}: {}\n{sql}\n{}",
                    found.join("; "),
                    describe(&fragment, 0)
                ));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "{} of {} queries plan unsound fragments:\n{}",
        offenders.len(),
        names.len() * PARTNERS.len(),
        offenders.join("\n")
    );
}

async fn fragment_in(catalog: &CatalogManager, sql: &str) -> PlanFragment {
    fragment_planned_in(catalog, sql, false).await
}

/// [`fragment_in`] with the root's work moved off the coordinator, as a
/// coordinator does by default.
async fn fragment_with_offload_in(catalog: &CatalogManager, sql: &str) -> PlanFragment {
    fragment_planned_in(catalog, sql, true).await
}

async fn fragment_planned_in(catalog: &CatalogManager, sql: &str, offload: bool) -> PlanFragment {
    let stmt = arneb_sql_parser::parse(sql).expect("parse");
    let planner = QueryPlanner::new(catalog);
    let (plan, ctx) = planner
        .plan_statement_with_context(&stmt)
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"));
    let plan = LogicalOptimizer::default_rules()
        .optimize(plan)
        .expect("optimize");
    PlanFragmenter::new()
        .with_broadcast_threshold(Some(BROADCAST_MAX_BUILD_BYTES))
        .with_stats(Some(ctx.catalog_stats.clone()))
        .with_worker_count(WORKERS)
        .with_coordinator_offload(offload)
        .fragment(plan)
}

/// Every TPC-H and TPC-DS query of `benchmarks/`, keyed `"tpch q01"`.
/// Planning the larger TPC-DS queries recurses deeper than a test thread's
/// default stack, so they are planned on a thread of their own.
fn benchmark_plans() -> Vec<(String, PlanFragment)> {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(plan_benchmark_queries())
        })
        .expect("planning thread")
        .join()
        .expect("planning benchmark queries")
}

async fn plan_benchmark_queries() -> Vec<(String, PlanFragment)> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks");
    let mut plans = Vec::new();
    for which in ["tpch", "tpcds"] {
        let catalog = benchmark_catalog(which);
        let mut files: Vec<_> = std::fs::read_dir(root.join(which).join("queries"))
            .expect("benchmark queries")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "sql"))
            .collect();
        files.sort();
        for path in files {
            let name = path
                .file_stem()
                .expect("stem")
                .to_string_lossy()
                .to_string();
            let text = std::fs::read_to_string(&path).expect("query file");
            let sql = text.trim().trim_end_matches(';');
            plans.push((format!("{which} {name}"), fragment_in(&catalog, sql).await));
        }
    }
    plans
}

// ---------------------------------------------------------------------------
// The check: what each task of a multi-task fragment sees.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Rows {
    /// Every task sees all of these rows.
    Whole,
    /// Each task sees a slice. `Some(columns)`: the slices are hash buckets
    /// of exactly these output columns, in this order.
    Sliced(Option<Vec<usize>>),
}

/// Offences of every fragment that runs more than one task, each prefixed
/// with the fragment id.
fn unsound(root: &PlanFragment) -> Vec<String> {
    let mut all = Vec::new();
    for_each_fragment(root, &mut |fragment| {
        let many_tasks = match (&fragment.fragment_type, &fragment.output_partitioning) {
            (FragmentType::Source, _) => true,
            (
                FragmentType::HashPartitioned,
                PartitioningScheme::Hash {
                    partition_count, ..
                },
            ) => *partition_count > 1,
            (FragmentType::HashPartitioned, PartitioningScheme::Broadcast) => true,
            _ => false,
        };
        if !many_tasks {
            return;
        }
        let mut found = Vec::new();
        if matches!(
            rows(&fragment.root, fragment, true, &mut found),
            Rows::Whole
        ) {
            found.push("every task emits the same whole input".to_string());
        }
        all.extend(found.into_iter().map(|o| format!("[{}] {o}", fragment.id)));
    });
    all
}

fn rows(plan: &LogicalPlan, fragment: &PlanFragment, top: bool, found: &mut Vec<String>) -> Rows {
    use LogicalPlan as L;
    match plan {
        L::TableScan { .. } => Rows::Sliced(None),
        L::OneRow => Rows::Whole,
        L::ExchangeNode { stage_id, .. } => {
            let source = fragment.source_fragments.iter().find(|s| s.id == *stage_id);
            match source.map(|s| &s.output_partitioning) {
                Some(PartitioningScheme::Broadcast) => Rows::Whole,
                Some(PartitioningScheme::Hash { columns, .. }) if !columns.is_empty() => {
                    Rows::Sliced(Some(columns.clone()))
                }
                Some(_) => Rows::Sliced(None),
                None => {
                    found.push("exchange without a source fragment".to_string());
                    Rows::Sliced(None)
                }
            }
        }
        L::Filter { input, .. } => rows(input, fragment, false, found),
        L::Sort { input, .. } => rows(input, fragment, top, found),
        L::Projection { input, exprs, .. } => match rows(input, fragment, top, found) {
            Rows::Sliced(Some(columns)) => Rows::Sliced(positions_in(&columns, exprs)),
            other => other,
        },
        L::Limit { input, offset, .. } => {
            let input_rows = rows(input, fragment, top, found);
            if matches!(input_rows, Rows::Sliced(_)) && (!top || offset.is_some()) {
                found.push(format!("limit over a slice: {}", first_line(plan)));
            }
            input_rows
        }
        L::PartialAggregate {
            input, group_by, ..
        } => match rows(input, fragment, false, found) {
            Rows::Sliced(Some(columns)) => Rows::Sliced(positions_in(&columns, group_by)),
            other => other,
        },
        L::Aggregate {
            input, group_by, ..
        }
        | L::FinalAggregate {
            input, group_by, ..
        } => {
            let input_rows = rows(input, fragment, false, found);
            let columns = match &input_rows {
                Rows::Whole => return Rows::Whole,
                Rows::Sliced(Some(columns)) if !columns.is_empty() => {
                    positions_in(columns, group_by)
                }
                Rows::Sliced(_) => None,
            };
            if columns.is_none() {
                found.push(format!(
                    "aggregate finishes groups over {input_rows:?}: {}",
                    first_line(plan)
                ));
            }
            Rows::Sliced(columns)
        }
        L::Distinct { input } => match rows(input, fragment, false, found) {
            Rows::Whole => Rows::Whole,
            Rows::Sliced(Some(columns)) if !columns.is_empty() => Rows::Sliced(Some(columns)),
            other => {
                found.push(format!("distinct over {other:?}"));
                Rows::Sliced(None)
            }
        },
        L::Window { input, functions } => {
            let input_rows = rows(input, fragment, false, found);
            let bucketed = match &input_rows {
                Rows::Whole => return Rows::Whole,
                Rows::Sliced(Some(columns)) if !columns.is_empty() => functions.iter().all(|w| {
                    columns
                        .iter()
                        .all(|c| w.partition_by.iter().any(|e| column(e) == Some(*c)))
                }),
                Rows::Sliced(None) => false,
                Rows::Sliced(Some(_)) => false,
            };
            if !bucketed {
                found.push(format!("window over {input_rows:?}"));
            }
            input_rows
        }
        L::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let left_rows = rows(left, fragment, false, found);
            let right_rows = rows(right, fragment, false, found);
            let left_width = left.schema().len();
            let mut pairs = Vec::new();
            if let JoinCondition::On(expr) = condition {
                key_pairs(expr, left_width, &mut pairs);
            }
            match (left_rows, right_rows) {
                (Rows::Whole, Rows::Whole) => Rows::Whole,
                (Rows::Sliced(columns), Rows::Whole)
                    if matches!(
                        join_type,
                        JoinType::Inner | JoinType::Left | JoinType::Cross
                    ) =>
                {
                    Rows::Sliced(columns)
                }
                (Rows::Whole, Rows::Sliced(columns))
                    if matches!(
                        join_type,
                        JoinType::Inner | JoinType::Right | JoinType::Cross
                    ) =>
                {
                    Rows::Sliced(columns.map(|c| c.iter().map(|i| i + left_width).collect()))
                }
                (Rows::Sliced(Some(l)), Rows::Sliced(Some(r))) if paired(&l, &r, &pairs) => {
                    Rows::Sliced(Some(l))
                }
                (l, r) => {
                    found.push(format!(
                        "{join_type:?} join of {l:?} and {r:?} comparing {pairs:?}: {}",
                        first_line(plan)
                    ));
                    Rows::Sliced(None)
                }
            }
        }
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            ..
        }
        | L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            ..
        } => {
            let left_rows = rows(left, fragment, false, found);
            let right_rows = rows(right, fragment, false, found);
            let pairs: Vec<(usize, usize)> = match (column(left_key), column(right_key)) {
                (Some(l), Some(r)) => vec![(l, r)],
                _ => vec![],
            };
            match (left_rows, right_rows) {
                (Rows::Whole, Rows::Whole) => Rows::Whole,
                (Rows::Sliced(columns), Rows::Whole) => Rows::Sliced(columns),
                (Rows::Sliced(Some(l)), Rows::Sliced(Some(r))) if paired(&l, &r, &pairs) => {
                    Rows::Sliced(Some(l))
                }
                (l, r) => {
                    found.push(format!(
                        "semi/anti join of {l:?} and {r:?} comparing {pairs:?}: {}",
                        first_line(plan)
                    ));
                    Rows::Sliced(None)
                }
            }
        }
        L::UnionAll { inputs } => {
            let all: Vec<Rows> = inputs
                .iter()
                .map(|input| rows(input, fragment, false, found))
                .collect();
            if all.iter().all(|r| matches!(r, Rows::Whole)) {
                return Rows::Whole;
            }
            if all.iter().any(|r| matches!(r, Rows::Whole)) {
                found.push("union all of whole and sliced inputs".to_string());
            }
            Rows::Sliced(None)
        }
        other => {
            found.push(format!("unchecked operator: {}", first_line(other)));
            Rows::Sliced(None)
        }
    }
}

/// Where each of `columns` appears, as a bare column, among `exprs`.
fn positions_in(columns: &[usize], exprs: &[PlanExpr]) -> Option<Vec<usize>> {
    columns
        .iter()
        .map(|c| exprs.iter().position(|e| column(e) == Some(*c)))
        .collect()
}

fn column(expr: &PlanExpr) -> Option<usize> {
    match expr {
        PlanExpr::Column { index, .. } => Some(*index),
        _ => None,
    }
}

/// Column pairs `(left, right)` an `ON` condition compares for equality,
/// right columns counted from the right input's first column.
fn key_pairs(expr: &PlanExpr, left_width: usize, pairs: &mut Vec<(usize, usize)>) {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            key_pairs(left, left_width, pairs);
            key_pairs(right, left_width, pairs);
        }
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            if let (Some(a), Some(b)) = (column(left), column(right)) {
                let (l, r) = (a.min(b), a.max(b));
                if l < left_width && r >= left_width {
                    pairs.push((l, r - left_width));
                }
            }
        }
        _ => {}
    }
}

fn paired(left: &[usize], right: &[usize], pairs: &[(usize, usize)]) -> bool {
    !left.is_empty()
        && left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| pairs.contains(&(*l, *r)))
}

fn first_line(plan: &LogicalPlan) -> String {
    plan.to_string()
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string()
}

fn describe(fragment: &PlanFragment, depth: usize) -> String {
    let pad = "  ".repeat(depth);
    let mut out = format!("{pad}{fragment}\n");
    for line in fragment.root.to_string().lines() {
        out.push_str(&format!("{pad}{line}\n"));
    }
    for child in &fragment.source_fragments {
        out.push_str(&describe(child, depth + 1));
    }
    out
}

fn for_each_fragment<'a>(fragment: &'a PlanFragment, visit: &mut impl FnMut(&'a PlanFragment)) {
    visit(fragment);
    for child in &fragment.source_fragments {
        for_each_fragment(child, visit);
    }
}

// ---------------------------------------------------------------------------
// Catalogs.
// ---------------------------------------------------------------------------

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

/// The four tables q39 reads, with the row counts and distinct counts of the
/// data set the wrong result was measured on.
fn tpcds_catalog() -> CatalogManager {
    let manager = CatalogManager::new("default", "public");
    let catalog = Arc::new(MemoryCatalog::new());
    let schema = Arc::new(MemorySchema::new());

    register(
        &schema,
        "inventory",
        &[
            ("inv_date_sk", DataType::Int64),
            ("inv_item_sk", DataType::Int64),
            ("inv_warehouse_sk", DataType::Int64),
            ("inv_quantity_on_hand", DataType::Int32),
        ],
        31_321_566,
        &[
            ("inv_date_sk", 261),
            ("inv_item_sk", 40_000),
            ("inv_warehouse_sk", 6),
        ],
    );
    register(
        &schema,
        "item",
        &[
            ("i_item_sk", DataType::Int64),
            ("i_item_id", DataType::Utf8),
        ],
        40_000,
        &[("i_item_sk", 40_000)],
    );
    register(
        &schema,
        "warehouse",
        &[
            ("w_warehouse_sk", DataType::Int64),
            ("w_warehouse_name", DataType::Utf8),
        ],
        6,
        &[("w_warehouse_sk", 6), ("w_warehouse_name", 6)],
    );
    register(
        &schema,
        "date_dim",
        &[
            ("d_date_sk", DataType::Int64),
            ("d_year", DataType::Int32),
            ("d_moy", DataType::Int32),
        ],
        73_049,
        &[("d_date_sk", 73_049), ("d_year", 201), ("d_moy", 12)],
    );

    catalog.register_schema("public", schema);
    manager.register_catalog("default", catalog);
    manager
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

/// Every TPC-H or TPC-DS table, with the row counts of the SF30 data set the
/// results above were measured on.
fn benchmark_catalog(which: &str) -> CatalogManager {
    let manager = CatalogManager::new("default", "public");
    let catalog = Arc::new(MemoryCatalog::new());
    let schema = Arc::new(MemorySchema::new());
    if which == "tpcds" {
        register(
            &schema,
            "call_center",
            &[
                ("cc_call_center_sk", DataType::Int32),
                ("cc_call_center_id", DataType::Utf8),
                ("cc_rec_start_date", DataType::Date32),
                ("cc_rec_end_date", DataType::Date32),
                ("cc_closed_date_sk", DataType::Int32),
                ("cc_open_date_sk", DataType::Int32),
                ("cc_name", DataType::Utf8),
                ("cc_class", DataType::Utf8),
                ("cc_employees", DataType::Int32),
                ("cc_sq_ft", DataType::Int32),
                ("cc_hours", DataType::Utf8),
                ("cc_manager", DataType::Utf8),
                ("cc_mkt_id", DataType::Int32),
                ("cc_mkt_class", DataType::Utf8),
                ("cc_mkt_desc", DataType::Utf8),
                ("cc_market_manager", DataType::Utf8),
                ("cc_division", DataType::Int32),
                ("cc_division_name", DataType::Utf8),
                ("cc_company", DataType::Int32),
                ("cc_company_name", DataType::Utf8),
                ("cc_street_number", DataType::Utf8),
                ("cc_street_name", DataType::Utf8),
                ("cc_street_type", DataType::Utf8),
                ("cc_suite_number", DataType::Utf8),
                ("cc_city", DataType::Utf8),
                ("cc_county", DataType::Utf8),
                ("cc_state", DataType::Utf8),
                ("cc_zip", DataType::Utf8),
                ("cc_country", DataType::Utf8),
                (
                    "cc_gmt_offset",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cc_tax_percentage",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            6,
            &[("cc_call_center_sk", 6)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "catalog_page",
            &[
                ("cp_catalog_page_sk", DataType::Int32),
                ("cp_catalog_page_id", DataType::Utf8),
                ("cp_start_date_sk", DataType::Int32),
                ("cp_end_date_sk", DataType::Int32),
                ("cp_department", DataType::Utf8),
                ("cp_catalog_number", DataType::Int32),
                ("cp_catalog_page_number", DataType::Int32),
                ("cp_description", DataType::Utf8),
                ("cp_type", DataType::Utf8),
            ],
            11718,
            &[("cp_catalog_page_sk", 11718)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "catalog_returns",
            &[
                ("cr_returned_date_sk", DataType::Int32),
                ("cr_returned_time_sk", DataType::Int32),
                ("cr_item_sk", DataType::Int32),
                ("cr_refunded_customer_sk", DataType::Int32),
                ("cr_refunded_cdemo_sk", DataType::Int32),
                ("cr_refunded_hdemo_sk", DataType::Int32),
                ("cr_refunded_addr_sk", DataType::Int32),
                ("cr_returning_customer_sk", DataType::Int32),
                ("cr_returning_cdemo_sk", DataType::Int32),
                ("cr_returning_hdemo_sk", DataType::Int32),
                ("cr_returning_addr_sk", DataType::Int32),
                ("cr_call_center_sk", DataType::Int32),
                ("cr_catalog_page_sk", DataType::Int32),
                ("cr_ship_mode_sk", DataType::Int32),
                ("cr_warehouse_sk", DataType::Int32),
                ("cr_reason_sk", DataType::Int32),
                ("cr_order_number", DataType::Int32),
                ("cr_return_quantity", DataType::Int32),
                (
                    "cr_return_amount",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_return_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_return_amt_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_fee",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_return_ship_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_refunded_cash",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_reversed_charge",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_store_credit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cr_net_loss",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            4322293,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "catalog_sales",
            &[
                ("cs_sold_date_sk", DataType::Int32),
                ("cs_sold_time_sk", DataType::Int32),
                ("cs_ship_date_sk", DataType::Int32),
                ("cs_bill_customer_sk", DataType::Int32),
                ("cs_bill_cdemo_sk", DataType::Int32),
                ("cs_bill_hdemo_sk", DataType::Int32),
                ("cs_bill_addr_sk", DataType::Int32),
                ("cs_ship_customer_sk", DataType::Int32),
                ("cs_ship_cdemo_sk", DataType::Int32),
                ("cs_ship_hdemo_sk", DataType::Int32),
                ("cs_ship_addr_sk", DataType::Int32),
                ("cs_call_center_sk", DataType::Int32),
                ("cs_catalog_page_sk", DataType::Int32),
                ("cs_ship_mode_sk", DataType::Int32),
                ("cs_warehouse_sk", DataType::Int32),
                ("cs_item_sk", DataType::Int32),
                ("cs_promo_sk", DataType::Int32),
                ("cs_order_number", DataType::Int32),
                ("cs_quantity", DataType::Int32),
                (
                    "cs_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_discount_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_coupon_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_ext_ship_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_net_paid",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_net_paid_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_net_paid_inc_ship",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_net_paid_inc_ship_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "cs_net_profit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            43204059,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "customer",
            &[
                ("c_customer_sk", DataType::Int32),
                ("c_customer_id", DataType::Utf8),
                ("c_current_cdemo_sk", DataType::Int32),
                ("c_current_hdemo_sk", DataType::Int32),
                ("c_current_addr_sk", DataType::Int32),
                ("c_first_shipto_date_sk", DataType::Int32),
                ("c_first_sales_date_sk", DataType::Int32),
                ("c_salutation", DataType::Utf8),
                ("c_first_name", DataType::Utf8),
                ("c_last_name", DataType::Utf8),
                ("c_preferred_cust_flag", DataType::Utf8),
                ("c_birth_day", DataType::Int32),
                ("c_birth_month", DataType::Int32),
                ("c_birth_year", DataType::Int32),
                ("c_birth_country", DataType::Utf8),
                ("c_login", DataType::Utf8),
                ("c_email_address", DataType::Utf8),
                ("c_last_review_date_sk", DataType::Int32),
            ],
            433000,
            &[("c_customer_sk", 433000)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "customer_address",
            &[
                ("ca_address_sk", DataType::Int32),
                ("ca_address_id", DataType::Utf8),
                ("ca_street_number", DataType::Utf8),
                ("ca_street_name", DataType::Utf8),
                ("ca_street_type", DataType::Utf8),
                ("ca_suite_number", DataType::Utf8),
                ("ca_city", DataType::Utf8),
                ("ca_county", DataType::Utf8),
                ("ca_state", DataType::Utf8),
                ("ca_zip", DataType::Utf8),
                ("ca_country", DataType::Utf8),
                (
                    "ca_gmt_offset",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                ("ca_location_type", DataType::Utf8),
            ],
            216000,
            &[("ca_address_sk", 216000)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "customer_demographics",
            &[
                ("cd_demo_sk", DataType::Int32),
                ("cd_gender", DataType::Utf8),
                ("cd_marital_status", DataType::Utf8),
                ("cd_education_status", DataType::Utf8),
                ("cd_purchase_estimate", DataType::Int32),
                ("cd_credit_rating", DataType::Utf8),
                ("cd_dep_count", DataType::Int32),
                ("cd_dep_employed_count", DataType::Int32),
                ("cd_dep_college_count", DataType::Int32),
            ],
            1920800,
            &[("cd_demo_sk", 1920800)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "date_dim",
            &[
                ("d_date_sk", DataType::Int32),
                ("d_date_id", DataType::Utf8),
                ("d_date", DataType::Date32),
                ("d_month_seq", DataType::Int32),
                ("d_week_seq", DataType::Int32),
                ("d_quarter_seq", DataType::Int32),
                ("d_year", DataType::Int32),
                ("d_dow", DataType::Int32),
                ("d_moy", DataType::Int32),
                ("d_dom", DataType::Int32),
                ("d_qoy", DataType::Int32),
                ("d_fy_year", DataType::Int32),
                ("d_fy_quarter_seq", DataType::Int32),
                ("d_fy_week_seq", DataType::Int32),
                ("d_day_name", DataType::Utf8),
                ("d_quarter_name", DataType::Utf8),
                ("d_holiday", DataType::Utf8),
                ("d_weekend", DataType::Utf8),
                ("d_following_holiday", DataType::Utf8),
                ("d_first_dom", DataType::Int32),
                ("d_last_dom", DataType::Int32),
                ("d_same_day_ly", DataType::Int32),
                ("d_same_day_lq", DataType::Int32),
                ("d_current_day", DataType::Utf8),
                ("d_current_week", DataType::Utf8),
                ("d_current_month", DataType::Utf8),
                ("d_current_quarter", DataType::Utf8),
                ("d_current_year", DataType::Utf8),
            ],
            73049,
            &[("d_date_sk", 73049)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "household_demographics",
            &[
                ("hd_demo_sk", DataType::Int32),
                ("hd_income_band_sk", DataType::Int32),
                ("hd_buy_potential", DataType::Utf8),
                ("hd_dep_count", DataType::Int32),
                ("hd_vehicle_count", DataType::Int32),
            ],
            7200,
            &[("hd_demo_sk", 7200)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "income_band",
            &[
                ("ib_income_band_sk", DataType::Int32),
                ("ib_lower_bound", DataType::Int32),
                ("ib_upper_bound", DataType::Int32),
            ],
            20,
            &[("ib_income_band_sk", 20)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "inventory",
            &[
                ("inv_date_sk", DataType::Int32),
                ("inv_item_sk", DataType::Int32),
                ("inv_warehouse_sk", DataType::Int32),
                ("inv_quantity_on_hand", DataType::Int32),
            ],
            31321566,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "item",
            &[
                ("i_item_sk", DataType::Int32),
                ("i_item_id", DataType::Utf8),
                ("i_rec_start_date", DataType::Date32),
                ("i_rec_end_date", DataType::Date32),
                ("i_item_desc", DataType::Utf8),
                (
                    "i_current_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "i_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                ("i_brand_id", DataType::Int32),
                ("i_brand", DataType::Utf8),
                ("i_class_id", DataType::Int32),
                ("i_class", DataType::Utf8),
                ("i_category_id", DataType::Int32),
                ("i_category", DataType::Utf8),
                ("i_manufact_id", DataType::Int32),
                ("i_manufact", DataType::Utf8),
                ("i_size", DataType::Utf8),
                ("i_formulation", DataType::Utf8),
                ("i_color", DataType::Utf8),
                ("i_units", DataType::Utf8),
                ("i_container", DataType::Utf8),
                ("i_manager_id", DataType::Int32),
                ("i_product_name", DataType::Utf8),
            ],
            40000,
            &[("i_item_sk", 40000)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "promotion",
            &[
                ("p_promo_sk", DataType::Int32),
                ("p_promo_id", DataType::Utf8),
                ("p_start_date_sk", DataType::Int32),
                ("p_end_date_sk", DataType::Int32),
                ("p_item_sk", DataType::Int32),
                (
                    "p_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                ("p_response_targe", DataType::Int32),
                ("p_promo_name", DataType::Utf8),
                ("p_channel_dmail", DataType::Utf8),
                ("p_channel_email", DataType::Utf8),
                ("p_channel_catalog", DataType::Utf8),
                ("p_channel_tv", DataType::Utf8),
                ("p_channel_radio", DataType::Utf8),
                ("p_channel_press", DataType::Utf8),
                ("p_channel_event", DataType::Utf8),
                ("p_channel_demo", DataType::Utf8),
                ("p_channel_details", DataType::Utf8),
                ("p_purpose", DataType::Utf8),
                ("p_discount_active", DataType::Utf8),
            ],
            411,
            &[("p_promo_sk", 411)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "reason",
            &[
                ("r_reason_sk", DataType::Int32),
                ("r_reason_id", DataType::Utf8),
                ("r_reason_desc", DataType::Utf8),
            ],
            75,
            &[("r_reason_sk", 75)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "ship_mode",
            &[
                ("sm_ship_mode_sk", DataType::Int32),
                ("sm_ship_mode_id", DataType::Utf8),
                ("sm_type", DataType::Utf8),
                ("sm_code", DataType::Utf8),
                ("sm_carrier", DataType::Utf8),
                ("sm_contract", DataType::Utf8),
            ],
            20,
            &[("sm_ship_mode_sk", 20)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "store",
            &[
                ("s_store_sk", DataType::Int32),
                ("s_store_id", DataType::Utf8),
                ("s_rec_start_date", DataType::Date32),
                ("s_rec_end_date", DataType::Date32),
                ("s_closed_date_sk", DataType::Int32),
                ("s_store_name", DataType::Utf8),
                ("s_number_employees", DataType::Int32),
                ("s_floor_space", DataType::Int32),
                ("s_hours", DataType::Utf8),
                ("s_manager", DataType::Utf8),
                ("s_market_id", DataType::Int32),
                ("s_geography_class", DataType::Utf8),
                ("s_market_desc", DataType::Utf8),
                ("s_market_manager", DataType::Utf8),
                ("s_division_id", DataType::Int32),
                ("s_division_name", DataType::Utf8),
                ("s_company_id", DataType::Int32),
                ("s_company_name", DataType::Utf8),
                ("s_street_number", DataType::Utf8),
                ("s_street_name", DataType::Utf8),
                ("s_street_type", DataType::Utf8),
                ("s_suite_number", DataType::Utf8),
                ("s_city", DataType::Utf8),
                ("s_county", DataType::Utf8),
                ("s_state", DataType::Utf8),
                ("s_zip", DataType::Utf8),
                ("s_country", DataType::Utf8),
                (
                    "s_gmt_offset",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "s_tax_precentage",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            78,
            &[("s_store_sk", 78)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "store_returns",
            &[
                ("sr_returned_date_sk", DataType::Int32),
                ("sr_return_time_sk", DataType::Int32),
                ("sr_item_sk", DataType::Int32),
                ("sr_customer_sk", DataType::Int32),
                ("sr_cdemo_sk", DataType::Int32),
                ("sr_hdemo_sk", DataType::Int32),
                ("sr_addr_sk", DataType::Int32),
                ("sr_store_sk", DataType::Int32),
                ("sr_reason_sk", DataType::Int32),
                ("sr_ticket_number", DataType::Int32),
                ("sr_return_quantity", DataType::Int32),
                (
                    "sr_return_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_return_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_return_amt_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_fee",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_return_ship_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_refunded_cash",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_reversed_charge",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_store_credit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "sr_net_loss",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            8636578,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "store_sales",
            &[
                ("ss_sold_date_sk", DataType::Int32),
                ("ss_sold_time_sk", DataType::Int32),
                ("ss_item_sk", DataType::Int32),
                ("ss_customer_sk", DataType::Int32),
                ("ss_cdemo_sk", DataType::Int32),
                ("ss_hdemo_sk", DataType::Int32),
                ("ss_addr_sk", DataType::Int32),
                ("ss_store_sk", DataType::Int32),
                ("ss_promo_sk", DataType::Int32),
                ("ss_ticket_number", DataType::Int32),
                ("ss_quantity", DataType::Int32),
                (
                    "ss_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_ext_discount_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_ext_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_ext_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_ext_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_ext_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_coupon_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_net_paid",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_net_paid_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ss_net_profit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            86406277,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "time_dim",
            &[
                ("t_time_sk", DataType::Int32),
                ("t_time_id", DataType::Utf8),
                ("t_time", DataType::Int32),
                ("t_hour", DataType::Int32),
                ("t_minute", DataType::Int32),
                ("t_second", DataType::Int32),
                ("t_am_pm", DataType::Utf8),
                ("t_shift", DataType::Utf8),
                ("t_sub_shift", DataType::Utf8),
                ("t_meal_time", DataType::Utf8),
            ],
            86400,
            &[("t_time_sk", 86400)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "warehouse",
            &[
                ("w_warehouse_sk", DataType::Int32),
                ("w_warehouse_id", DataType::Utf8),
                ("w_warehouse_name", DataType::Utf8),
                ("w_warehouse_sq_ft", DataType::Int32),
                ("w_street_number", DataType::Utf8),
                ("w_street_name", DataType::Utf8),
                ("w_street_type", DataType::Utf8),
                ("w_suite_number", DataType::Utf8),
                ("w_city", DataType::Utf8),
                ("w_county", DataType::Utf8),
                ("w_state", DataType::Utf8),
                ("w_zip", DataType::Utf8),
                ("w_country", DataType::Utf8),
                (
                    "w_gmt_offset",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            6,
            &[("w_warehouse_sk", 6)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "web_page",
            &[
                ("wp_web_page_sk", DataType::Int32),
                ("wp_web_page_id", DataType::Utf8),
                ("wp_rec_start_date", DataType::Date32),
                ("wp_rec_end_date", DataType::Date32),
                ("wp_creation_date_sk", DataType::Int32),
                ("wp_access_date_sk", DataType::Int32),
                ("wp_autogen_flag", DataType::Utf8),
                ("wp_customer_sk", DataType::Int32),
                ("wp_url", DataType::Utf8),
                ("wp_type", DataType::Utf8),
                ("wp_char_count", DataType::Int32),
                ("wp_link_count", DataType::Int32),
                ("wp_image_count", DataType::Int32),
                ("wp_max_ad_count", DataType::Int32),
            ],
            468,
            &[("wp_web_page_sk", 468)],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "web_returns",
            &[
                ("wr_returned_date_sk", DataType::Int32),
                ("wr_returned_time_sk", DataType::Int32),
                ("wr_item_sk", DataType::Int32),
                ("wr_refunded_customer_sk", DataType::Int32),
                ("wr_refunded_cdemo_sk", DataType::Int32),
                ("wr_refunded_hdemo_sk", DataType::Int32),
                ("wr_refunded_addr_sk", DataType::Int32),
                ("wr_returning_customer_sk", DataType::Int32),
                ("wr_returning_cdemo_sk", DataType::Int32),
                ("wr_returning_hdemo_sk", DataType::Int32),
                ("wr_returning_addr_sk", DataType::Int32),
                ("wr_web_page_sk", DataType::Int32),
                ("wr_reason_sk", DataType::Int32),
                ("wr_order_number", DataType::Int32),
                ("wr_return_quantity", DataType::Int32),
                (
                    "wr_return_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_return_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_return_amt_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_fee",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_return_ship_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_refunded_cash",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_reversed_charge",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_account_credit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "wr_net_loss",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            2160540,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "web_sales",
            &[
                ("ws_sold_date_sk", DataType::Int32),
                ("ws_sold_time_sk", DataType::Int32),
                ("ws_ship_date_sk", DataType::Int32),
                ("ws_item_sk", DataType::Int32),
                ("ws_bill_customer_sk", DataType::Int32),
                ("ws_bill_cdemo_sk", DataType::Int32),
                ("ws_bill_hdemo_sk", DataType::Int32),
                ("ws_bill_addr_sk", DataType::Int32),
                ("ws_ship_customer_sk", DataType::Int32),
                ("ws_ship_cdemo_sk", DataType::Int32),
                ("ws_ship_hdemo_sk", DataType::Int32),
                ("ws_ship_addr_sk", DataType::Int32),
                ("ws_web_page_sk", DataType::Int32),
                ("ws_web_site_sk", DataType::Int32),
                ("ws_ship_mode_sk", DataType::Int32),
                ("ws_warehouse_sk", DataType::Int32),
                ("ws_promo_sk", DataType::Int32),
                ("ws_order_number", DataType::Int32),
                ("ws_quantity", DataType::Int32),
                (
                    "ws_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_discount_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_sales_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_wholesale_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_list_price",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_coupon_amt",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_ext_ship_cost",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_net_paid",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_net_paid_inc_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_net_paid_inc_ship",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_net_paid_inc_ship_tax",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "ws_net_profit",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            21598604,
            &[],
        );
    }
    if which == "tpcds" {
        register(
            &schema,
            "web_site",
            &[
                ("web_site_sk", DataType::Int32),
                ("web_site_id", DataType::Utf8),
                ("web_rec_start_date", DataType::Date32),
                ("web_rec_end_date", DataType::Date32),
                ("web_name", DataType::Utf8),
                ("web_open_date_sk", DataType::Int32),
                ("web_close_date_sk", DataType::Int32),
                ("web_class", DataType::Utf8),
                ("web_manager", DataType::Utf8),
                ("web_mkt_id", DataType::Int32),
                ("web_mkt_class", DataType::Utf8),
                ("web_mkt_desc", DataType::Utf8),
                ("web_market_manager", DataType::Utf8),
                ("web_company_id", DataType::Int32),
                ("web_company_name", DataType::Utf8),
                ("web_street_number", DataType::Utf8),
                ("web_street_name", DataType::Utf8),
                ("web_street_type", DataType::Utf8),
                ("web_suite_number", DataType::Utf8),
                ("web_city", DataType::Utf8),
                ("web_county", DataType::Utf8),
                ("web_state", DataType::Utf8),
                ("web_zip", DataType::Utf8),
                ("web_country", DataType::Utf8),
                (
                    "web_gmt_offset",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
                (
                    "web_tax_percentage",
                    DataType::Decimal128 {
                        precision: 7,
                        scale: 2,
                    },
                ),
            ],
            26,
            &[("web_site_sk", 26)],
        );
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    if which == "tpch" {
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
    }
    catalog.register_schema("public", schema);
    manager.register_catalog("default", catalog);
    manager
}

// ---------------------------------------------------------------------------
// An inner join on the preserved side of a LEFT JOIN runs below it.
// ---------------------------------------------------------------------------
//
// `(sales LEFT JOIN returns) JOIN date_dim JOIN item ...` joins every sales
// row to its returns before any dimension filter applies. Measured on TPC-DS
// SF30 (coordinator and two workers) with q80's UNION ALL branches planned
// apart, each branch hash-partitioned its whole fact table for the LEFT JOIN
// (85 M `store_sales` rows, 4.4 GB, per worker): q80 took 68.7 s and 7.5 GB
// instead of 50.9 s and 1.2 GB. q40 has the same shape on its own.
// `(A LEFT JOIN B) JOIN D ON <A and D only>` returns the same rows as
// `(A JOIN D) LEFT JOIN B`, so the dimensions can filter the fact rows first.

/// Plans each named benchmark query and runs the logical optimizer on it.
fn optimized_benchmark_plans(
    which: &'static str,
    names: &'static [&'static str],
) -> Vec<(String, LogicalPlan)> {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("../../benchmarks")
                        .join(which)
                        .join("queries");
                    let catalog = benchmark_catalog(which);
                    let mut plans = Vec::new();
                    for name in names {
                        let text = std::fs::read_to_string(root.join(format!("{name}.sql")))
                            .expect("query file");
                        let sql = text.trim().trim_end_matches(';');
                        plans.push((format!("{which} {name}"), optimized_in(&catalog, sql).await));
                    }
                    plans
                })
        })
        .expect("planning thread")
        .join()
        .expect("planning benchmark queries")
}

/// Plans one statement against the TPC-DS catalog and optimizes it.
fn optimized_tpcds_plan(sql: &'static str) -> LogicalPlan {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(async move { optimized_in(&benchmark_catalog("tpcds"), sql).await })
        })
        .expect("planning thread")
        .join()
        .expect("planning")
}

async fn optimized_in(catalog: &CatalogManager, sql: &str) -> LogicalPlan {
    let stmt = arneb_sql_parser::parse(sql).expect("parse");
    let (plan, _) = QueryPlanner::new(catalog)
        .plan_statement_with_context(&stmt)
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"));
    LogicalOptimizer::default_rules()
        .optimize(plan)
        .expect("optimize")
}

/// The preserved input of every LEFT or RIGHT join in the plan: the side
/// whose rows all reach the output.
fn outer_join_preserved_sides(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    let mut sides = Vec::new();
    collect_preserved_sides(plan, &mut sides);
    sides
}

fn collect_preserved_sides<'a>(plan: &'a LogicalPlan, sides: &mut Vec<&'a LogicalPlan>) {
    if let LogicalPlan::Join {
        left,
        right,
        join_type,
        ..
    } = plan
    {
        match join_type {
            JoinType::Left => sides.push(left),
            JoinType::Right => sides.push(right),
            _ => {}
        }
    }
    for child in arneb_planner::plan_children(plan) {
        collect_preserved_sides(child, sides);
    }
}

/// The names of the tables a plan scans.
fn scanned_tables(plan: &LogicalPlan) -> Vec<String> {
    let mut tables = Vec::new();
    collect_scanned_tables(plan, &mut tables);
    tables
}

fn collect_scanned_tables(plan: &LogicalPlan, tables: &mut Vec<String>) {
    if let LogicalPlan::TableScan { table, .. } = plan {
        tables.push(table.table.clone());
    }
    for child in arneb_planner::plan_children(plan) {
        collect_scanned_tables(child, tables);
    }
}

#[test]
fn the_dimension_joins_of_a_fact_left_joined_to_its_returns_run_below_the_left_join() {
    for (name, plan) in optimized_benchmark_plans("tpcds", &["q40", "q80"]) {
        let sides = outer_join_preserved_sides(&plan);
        assert!(!sides.is_empty(), "{name}: no outer join:\n{plan}");
        for side in sides {
            let tables = scanned_tables(side);
            for dimension in ["date_dim", "item"] {
                assert!(
                    tables.iter().any(|t| t == dimension),
                    "{name}: {dimension} is joined above the LEFT JOIN:\n{plan}"
                );
            }
        }
    }
}

/// The same when the dimension is written before the parenthesized LEFT JOIN.
#[test]
fn a_dimension_written_before_the_left_join_also_runs_below_it() {
    let plan = optimized_tpcds_plan(
        "SELECT count(*), count(cr_order_number) FROM date_dim \
         JOIN (catalog_sales LEFT JOIN catalog_returns \
               ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk) \
         ON d_date_sk = cs_sold_date_sk WHERE d_year = 2000",
    );
    let sides = outer_join_preserved_sides(&plan);
    assert_eq!(sides.len(), 1, "{plan}");
    assert!(
        scanned_tables(sides[0]).iter().any(|t| t == "date_dim"),
        "date_dim is joined above the LEFT JOIN:\n{plan}"
    );
}

/// q93 joins `reason` on a column of `store_returns`, the side the LEFT JOIN
/// may fill with NULLs, so that join stays above it.
#[test]
fn a_join_that_reads_the_returns_side_stays_above_the_left_join() {
    for (name, plan) in optimized_benchmark_plans("tpcds", &["q93"]) {
        for side in outer_join_preserved_sides(&plan) {
            assert!(
                !scanned_tables(side).iter().any(|t| t == "reason"),
                "{name}: reason is joined below the LEFT JOIN:\n{plan}"
            );
        }
    }
    let plan = optimized_tpcds_plan(
        "SELECT count(*) FROM catalog_sales LEFT JOIN catalog_returns \
         ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk \
         JOIN date_dim ON cr_returned_date_sk = d_date_sk WHERE d_year = 2000",
    );
    for side in outer_join_preserved_sides(&plan) {
        assert!(
            !scanned_tables(side).iter().any(|t| t == "date_dim"),
            "date_dim, joined on a returns column, is joined below the LEFT JOIN:\n{plan}"
        );
    }
}

/// The predicates of every filter in a plan, as text.
fn filter_predicates(plan: &LogicalPlan) -> Vec<String> {
    let mut out = Vec::new();
    collect_filter_predicates(plan, &mut out);
    out
}

fn collect_filter_predicates(plan: &LogicalPlan, out: &mut Vec<String>) {
    if let LogicalPlan::Filter { predicate, .. } = plan {
        out.push(predicate.to_string());
    }
    for child in arneb_planner::plan_children(plan) {
        collect_filter_predicates(child, out);
    }
}

/// q78 keeps the sales that were never returned (`LEFT JOIN returns ...
/// WHERE r IS NULL`) and then joins `date_dim`: the filter between the two
/// joins does not keep the date join above the LEFT JOIN, so the year
/// selects the sales before they are matched to their returns.
#[test]
fn the_date_join_of_sales_never_returned_runs_below_the_left_join() {
    for (name, plan) in optimized_benchmark_plans("tpcds", &["q78"]) {
        let mut fact_sides = 0;
        for side in outer_join_preserved_sides(&plan) {
            let tables = scanned_tables(side);
            if !tables.iter().any(|t| t.ends_with("_sales")) {
                continue;
            }
            fact_sides += 1;
            assert!(
                tables.iter().any(|t| t == "date_dim"),
                "{name}: date_dim is joined above the LEFT JOIN of {tables:?}:\n{plan}"
            );
        }
        assert!(
            fact_sides >= 3,
            "{name}: {fact_sides} LEFT JOINs over sales:\n{plan}"
        );
    }
}

/// The same with the filter written in the query and with the dimension
/// before a derived table; the filter on the returns column stays above the
/// LEFT JOIN, which fills that column.
#[test]
fn a_dimension_over_a_filtered_left_join_runs_below_it() {
    for sql in [
        "SELECT count(*) FROM catalog_sales LEFT JOIN catalog_returns \
         ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk \
         JOIN date_dim ON cs_sold_date_sk = d_date_sk \
         WHERE cr_order_number IS NULL AND d_year = 2000",
        "SELECT count(*) FROM date_dim JOIN \
         (SELECT * FROM catalog_sales LEFT JOIN catalog_returns \
          ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk \
          WHERE cr_order_number IS NULL) s \
         ON d_date_sk = cs_sold_date_sk WHERE d_year = 2000",
    ] {
        let plan = optimized_tpcds_plan(sql);
        let sides = outer_join_preserved_sides(&plan);
        assert_eq!(sides.len(), 1, "{plan}");
        assert!(
            scanned_tables(sides[0]).iter().any(|t| t == "date_dim"),
            "date_dim is joined above the LEFT JOIN:\n{plan}"
        );
        assert!(
            !filter_predicates(sides[0])
                .iter()
                .any(|p| p.contains("cr_order_number")),
            "the returns filter runs below the LEFT JOIN:\n{plan}"
        );
        assert!(
            filter_predicates(&plan)
                .iter()
                .any(|p| p.contains("cr_order_number")),
            "the returns filter is gone:\n{plan}"
        );
    }
}

/// A join on a returns column stays above a filtered LEFT JOIN too.
#[test]
fn a_join_on_the_returns_side_stays_above_a_filtered_left_join() {
    let plan = optimized_tpcds_plan(
        "SELECT count(*) FROM catalog_sales LEFT JOIN catalog_returns \
         ON cs_order_number = cr_order_number AND cs_item_sk = cr_item_sk \
         JOIN date_dim ON cr_returned_date_sk = d_date_sk \
         WHERE (cr_return_quantity IS NULL OR cr_return_quantity < cs_quantity) \
         AND d_year = 2000",
    );
    for side in outer_join_preserved_sides(&plan) {
        assert!(
            !scanned_tables(side).iter().any(|t| t == "date_dim"),
            "date_dim, joined on a returns column, is joined below the LEFT JOIN:\n{plan}"
        );
    }
}

// ---------------------------------------------------------------------------
// Semi and anti join builds that read a join are reduced to distinct rows.
// ---------------------------------------------------------------------------
//
// Measured on TPC-DS SF30 (coordinator and two workers) with every semi and
// anti join build reduced to the distinct rows of the columns the join reads:
// q95, whose builds join `web_sales` to itself on the order number (103.9 M
// and 136.3 M rows), ran in 39.0 s and 4.4 GB instead of 58.5 s and 10.1 GB;
// q35 and q10, whose builds join `store_sales` to `date_dim`, peaked at 926
// and 502 MB instead of 1,497 and 701. Builds that read one table got slower:
// q16 20.2 s instead of 2.4, q94 8.6 instead of 3.4, TPC-H q04 32.1 instead
// of 13.4, and TPC-H q21 ran a worker out of memory (it peaked at 19.9 GB and
// died mid-stream, so the query failed with a body error; no planner or
// execution error). So only a build that reads a join is reduced.
//
// q95's builds no longer read a join: both of its joins keep one side only and
// are planned as semi joins (`semi_join_build_keeps_one_side.rs`).

/// The optimized logical plan of each named benchmark query.
fn benchmark_logical_plans(
    which: &'static str,
    names: &'static [&'static str],
) -> Vec<(String, LogicalPlan)> {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("../../benchmarks")
                        .join(which)
                        .join("queries");
                    let catalog = benchmark_catalog(which);
                    let mut plans = Vec::new();
                    for name in names {
                        let text = std::fs::read_to_string(root.join(format!("{name}.sql")))
                            .expect("query file");
                        let sql = text.trim().trim_end_matches(';');
                        plans.push((format!("{which} {name}"), logical_in(&catalog, sql).await));
                    }
                    plans
                })
        })
        .expect("planning thread")
        .join()
        .expect("planning benchmark queries")
}

async fn logical_in(catalog: &CatalogManager, sql: &str) -> LogicalPlan {
    let stmt = arneb_sql_parser::parse(sql).expect("parse");
    let (plan, _) = QueryPlanner::new(catalog)
        .plan_statement_with_context(&stmt)
        .await
        .unwrap_or_else(|e| panic!("plan {sql}: {e}"));
    LogicalOptimizer::default_rules()
        .optimize(plan)
        .expect("optimize")
}

/// The build (right) input of every semi and anti join in the plan.
fn semi_and_anti_builds(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    let mut builds = Vec::new();
    collect_builds(plan, &mut builds);
    builds
}

fn collect_builds<'a>(plan: &'a LogicalPlan, builds: &mut Vec<&'a LogicalPlan>) {
    if let LogicalPlan::SemiJoin { right, .. } | LogicalPlan::AntiJoin { right, .. } = plan {
        builds.push(right);
    }
    for child in arneb_planner::plan_children(plan) {
        collect_builds(child, builds);
    }
}

fn reads_a_join(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Join { .. })
        || arneb_planner::plan_children(plan)
            .into_iter()
            .any(reads_a_join)
}

/// A step that keeps one row per distinct combination of its input columns.
fn is_distinct_step(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate { aggr_exprs, .. } => aggr_exprs.is_empty(),
        LogicalPlan::Distinct { .. } => true,
        _ => false,
    }
}

/// The distinct step a build starts with, looking through projections and
/// filters above it.
fn leading_distinct_step(build: &LogicalPlan) -> Option<&LogicalPlan> {
    match build {
        plan if is_distinct_step(plan) => Some(plan),
        LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
            leading_distinct_step(input)
        }
        _ => None,
    }
}

fn distinct_steps(plan: &LogicalPlan) -> usize {
    usize::from(is_distinct_step(plan))
        + arneb_planner::plan_children(plan)
            .into_iter()
            .map(distinct_steps)
            .sum::<usize>()
}

#[test]
fn a_semi_or_anti_join_build_that_reads_a_join_starts_with_its_distinct_rows() {
    for (name, plan) in benchmark_logical_plans("tpcds", &["q10", "q35", "q69"]) {
        let builds: Vec<_> = semi_and_anti_builds(&plan)
            .into_iter()
            .filter(|build| reads_a_join(build))
            .collect();
        assert!(!builds.is_empty(), "{name}: no build reads a join:\n{plan}");
        for build in builds {
            assert!(
                leading_distinct_step(build).is_some(),
                "{name}: a build that reads a join is not reduced to distinct rows:\n{build}"
            );
        }
    }
}

#[test]
fn a_semi_or_anti_join_build_over_one_table_is_left_as_it_is() {
    let mut plans = benchmark_logical_plans("tpch", &["q04", "q21", "q22"]);
    plans.extend(benchmark_logical_plans("tpcds", &["q16", "q94"]));
    for (name, plan) in plans {
        let builds = semi_and_anti_builds(&plan);
        assert!(!builds.is_empty(), "{name}: no semi or anti join:\n{plan}");
        for build in builds {
            assert_eq!(
                distinct_steps(build),
                0,
                "{name}: a build over one table gained a distinct step:\n{build}"
            );
        }
    }
}

/// Plans a query against the TPC-DS catalog on a thread with a large stack.
fn tpcds_logical_plan(sql: &'static str) -> LogicalPlan {
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(async move { logical_in(&benchmark_catalog("tpcds"), sql).await })
        })
        .expect("planning thread")
        .join()
        .expect("planning")
}

/// A build already grouped on its key is not grouped a second time. (Under
/// `IN` such a build becomes an inner join, so this uses `NOT EXISTS`.)
#[test]
fn a_build_that_reads_a_join_and_is_already_distinct_is_not_reduced_again() {
    let plan = tpcds_logical_plan(
        "SELECT count(*) FROM item WHERE NOT EXISTS \
         (SELECT 1 FROM (SELECT ss_item_sk FROM store_sales \
                         JOIN date_dim ON ss_sold_date_sk = d_date_sk \
                         WHERE d_year = 2000 GROUP BY ss_item_sk) g \
          WHERE g.ss_item_sk = i_item_sk)",
    );
    let builds = semi_and_anti_builds(&plan);
    assert_eq!(builds.len(), 1, "{plan}");
    assert_eq!(distinct_steps(builds[0]), 1, "{}", builds[0]);
}

/// A semi join that also compares a non-key column (`<>`) keeps that column
/// in its distinct rows, and nothing else.
#[test]
fn a_build_with_a_residual_keeps_the_key_and_the_compared_column() {
    let plan = tpcds_logical_plan(
        "SELECT count(*) FROM web_sales ws1 WHERE EXISTS \
         (SELECT 1 FROM web_sales ws2 JOIN date_dim ON ws2.ws_sold_date_sk = d_date_sk \
          WHERE d_year = 2000 AND ws2.ws_order_number = ws1.ws_order_number \
          AND ws2.ws_warehouse_sk <> ws1.ws_warehouse_sk)",
    );
    let builds = semi_and_anti_builds(&plan);
    assert_eq!(builds.len(), 1, "{plan}");
    let step = leading_distinct_step(builds[0])
        .unwrap_or_else(|| panic!("not reduced to distinct rows:\n{}", builds[0]));
    let mut columns: Vec<_> = step.schema().into_iter().map(|c| c.name).collect();
    columns.sort();
    assert_eq!(columns, ["ws_order_number", "ws_warehouse_sk"], "{step}");
}

// ---------------------------------------------------------------------------
// A key constant crosses an outer join's equality to the side it fills.
// ---------------------------------------------------------------------------

/// The predicates of the filters directly over each scan of `table`
/// (through column-only projections).
fn filters_over_scans_of(plan: &LogicalPlan, table: &str) -> Vec<Vec<String>> {
    fn scan_below(plan: &LogicalPlan, table: &str, predicates: &mut Vec<String>) -> bool {
        match plan {
            LogicalPlan::Filter { input, predicate } => {
                predicates.push(predicate.to_string());
                scan_below(input, table, predicates)
            }
            LogicalPlan::Projection { input, .. } => scan_below(input, table, predicates),
            LogicalPlan::TableScan { table: t, .. } => t.table == table,
            _ => false,
        }
    }
    fn walk(plan: &LogicalPlan, table: &str, out: &mut Vec<Vec<String>>) {
        let mut predicates = Vec::new();
        if matches!(plan, LogicalPlan::Filter { .. }) && scan_below(plan, table, &mut predicates) {
            out.push(predicates);
            return;
        }
        if let LogicalPlan::TableScan { table: t, .. } = plan {
            if t.table == table {
                out.push(Vec::new());
            }
        }
        for child in arneb_planner::plan_children(plan) {
            walk(child, table, out);
        }
    }
    let mut out = Vec::new();
    walk(plan, table, &mut out);
    out
}

/// q78 LEFT JOINs the web and catalog sales of a year to the store sales
/// of 2000 (`ws_sold_year = ss_sold_year`, `cs_sold_year = ss_sold_year`):
/// every channel reads only that year's dates.
#[test]
fn every_channel_of_q78_reads_one_year() {
    for (name, plan) in optimized_benchmark_plans("tpcds", &["q78"]) {
        let dates = filters_over_scans_of(&plan, "date_dim");
        assert_eq!(dates.len(), 3, "{name}: {dates:?}\n{plan}");
        for predicates in &dates {
            assert!(
                predicates
                    .iter()
                    .any(|p| p.contains("d_year") && p.contains("2000")),
                "{name}: a date_dim scan without the year: {dates:?}\n{plan}"
            );
        }
    }
}
