//! Computes a sort or window key that calls a volatile function (`random()`)
//! once per row, as a column below the sort.
//!
//! ```text
//!                                Projection(a, b)
//! Sort(random(), a)       ──►      Sort(key, a)
//!   input(a, b)                      Projection(a, b, random() AS key)
//!                                      input(a, b)
//! ```
//!
//! A key is evaluated wherever it is compared: when a run is sorted, when the
//! runs are merged, and in the window function that reads the sorted rows. A
//! volatile one has another value each time, so the merge would put the rows
//! in an order the runs do not have, and a window would see other peers than
//! the sort did. A column has the same value everywhere, also in a spilled run
//! and on another node.
//!
//! Runs as the last pass: the keys have their final types, and no other pass
//! sees the added columns.

use std::ops::Range;

use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, DataType};

use super::semi_join_build_one_side::any_volatile;
use super::type_coercion::walk_expr;
use super::{plan_expr_type, AnalysisPass, AnalyzerContext};
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr, SortExpr, WindowFunctionDef};

/// Moves the volatile keys of every sort and window into columns below it.
#[derive(Debug, Default)]
pub struct VolatileKeys;

impl VolatileKeys {
    /// Construct the pass.
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for VolatileKeys {
    fn name(&self) -> &'static str {
        "VolatileKeys"
    }

    fn analyze(
        &self,
        mut plan: LogicalPlan,
        _ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        rewrite(&mut plan);
        Ok(plan)
    }
}

/// Rewrites `plan` in place; its output columns stay the same. Returns whether
/// a projection that drops the key columns of a sort is now on top of it.
fn rewrite(plan: &mut LogicalPlan) -> bool {
    let window_keys = match plan {
        LogicalPlan::Window { functions, .. } => sort_keys(functions),
        _ => Vec::new(),
    };
    if any_volatile(window_keys.iter().map(|key| &key.expr)) {
        rewrite_window(plan, window_keys);
        return false;
    }

    let (inputs, exprs) = parts(plan);
    exprs.into_iter().for_each(rewrite_subqueries);
    let mut drops_keys = false;
    for input in inputs {
        drops_keys = rewrite(input);
    }
    match plan {
        LogicalPlan::Sort { input, order_by } => {
            let hidden = compute_below(input, order_by);
            if hidden.is_empty() {
                return false;
            }
            drop_columns(plan, hidden);
            true
        }
        // The limit stays on the sort, where the two are a top-k.
        LogicalPlan::Limit { input, .. } if drops_keys => {
            let projection = std::mem::replace(&mut **input, LogicalPlan::OneRow);
            let LogicalPlan::Projection {
                input: sorted,
                exprs,
                schema,
            } = projection
            else {
                unreachable!("the rewrite of the input put a projection on top");
            };
            *input = sorted;
            project(plan, exprs, schema);
            true
        }
        _ => false,
    }
}

/// Rewrites a window whose rows are sorted by `keys`, some of them volatile.
/// The planner puts that sort right below the window: both get to read the
/// same columns.
fn rewrite_window(plan: &mut LogicalPlan, mut keys: Vec<SortExpr>) {
    let LogicalPlan::Window { input, functions } = plan else {
        return;
    };
    let mut rows = match std::mem::replace(&mut **input, LogicalPlan::OneRow) {
        LogicalPlan::Sort { input, order_by } if order_by == keys => *input,
        other => other,
    };
    rewrite(&mut rows);
    for key in &mut keys {
        rewrite_subqueries(&mut key.expr);
    }
    let hidden = compute_below(&mut rows, &mut keys);
    for function in functions {
        function.args.iter_mut().for_each(rewrite_subqueries);
        for (key, sorted) in window_keys_mut(function).zip(&keys) {
            if any_volatile([&*key]) {
                key.clone_from(&sorted.expr);
            } else {
                rewrite_subqueries(key);
            }
        }
    }
    **input = LogicalPlan::Sort {
        input: Box::new(rows),
        order_by: keys,
    };
    drop_columns(plan, hidden);
}

/// The keys a window needs its rows sorted by. Its functions all have the
/// same PARTITION BY and ORDER BY.
fn sort_keys(functions: &[WindowFunctionDef]) -> Vec<SortExpr> {
    let Some(function) = functions.first() else {
        return Vec::new();
    };
    let partition_keys = function.partition_by.iter().map(|expr| SortExpr {
        expr: expr.clone(),
        asc: true,
        nulls_first: false,
    });
    partition_keys
        .chain(function.order_by.iter().cloned())
        .collect()
}

/// The keys of `function` in the order of [`sort_keys`].
fn window_keys_mut(function: &mut WindowFunctionDef) -> impl Iterator<Item = &mut PlanExpr> {
    let order_keys = function.order_by.iter_mut().map(|key| &mut key.expr);
    function.partition_by.iter_mut().chain(order_keys)
}

/// Moves the volatile ones among `keys` into columns behind those of `input`.
/// Each gets its own: two calls that are written alike are still two calls.
/// Returns where the new columns are.
fn compute_below(input: &mut LogicalPlan, keys: &mut [SortExpr]) -> Range<usize> {
    let first = input.width();
    let mut columns = Vec::new();
    for key in keys.iter_mut().filter(|key| any_volatile([&key.expr])) {
        let column = ColumnInfo {
            name: format!("__volatile_key_{}", columns.len()),
            // The type an item of a SELECT list gets.
            data_type: plan_expr_type(&key.expr, &input.schema()).unwrap_or(DataType::Null),
            nullable: true,
        };
        let reference = PlanExpr::Column {
            index: first + columns.len(),
            name: column.name.clone(),
            span: None,
        };
        columns.push((std::mem::replace(&mut key.expr, reference), column));
    }
    let hidden = first..first + columns.len();
    if !hidden.is_empty() {
        append_columns(input, columns);
    }
    hidden
}

/// Rewrites the plans of the scalar subqueries in `expr`.
fn rewrite_subqueries(expr: &mut PlanExpr) {
    let original = std::mem::replace(expr, PlanExpr::Wildcard);
    *expr = walk_expr(original, &mut |mut node| {
        if let PlanExpr::ScalarSubquery { subplan, .. } = &mut node {
            rewrite(subplan);
        }
        node
    });
}

/// The inputs of `plan` and the expressions it evaluates.
fn parts(plan: &mut LogicalPlan) -> (Vec<&mut LogicalPlan>, Vec<&mut PlanExpr>) {
    use LogicalPlan as L;
    match plan {
        L::Projection { input, exprs, .. } => (vec![&mut **input], exprs.iter_mut().collect()),
        L::Filter { input, predicate } => (vec![&mut **input], vec![predicate]),
        L::Join {
            left,
            right,
            condition,
            ..
        } => {
            let on = match condition {
                JoinCondition::On(on) => vec![on],
                JoinCondition::None => Vec::new(),
            };
            (vec![&mut **left, &mut **right], on)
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
            let keys = [left_key, right_key].into_iter();
            (
                vec![&mut **left, &mut **right],
                keys.chain(residual).collect(),
            )
        }
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | L::RollupAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        }
        | L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => (
            vec![&mut **input],
            group_by.iter_mut().chain(aggr_exprs).collect(),
        ),
        L::Sort { input, order_by } => (
            vec![&mut **input],
            order_by.iter_mut().map(|key| &mut key.expr).collect(),
        ),
        L::Window { input, functions } => {
            let mut exprs = Vec::new();
            for function in functions {
                let order_keys = function.order_by.iter_mut().map(|key| &mut key.expr);
                exprs.extend(&mut function.args);
                exprs.extend(&mut function.partition_by);
                exprs.extend(order_keys);
            }
            (vec![&mut **input], exprs)
        }
        L::ProjectSet { input, srfs, .. } => (
            vec![&mut **input],
            srfs.iter_mut().map(|(_, array)| array).collect(),
        ),
        L::Limit { input, .. }
        | L::Explain { input, .. }
        | L::Distinct { input }
        | L::AssignUniqueId { input, .. }
        | L::ScalarSubquery { subplan: input }
        | L::CreateTableAsSelect { source: input, .. }
        | L::InsertInto { source: input, .. }
        | L::CreateView { plan: input, .. } => (vec![&mut **input], Vec::new()),
        L::Intersect { left, right } | L::Except { left, right } => {
            (vec![&mut **left, &mut **right], Vec::new())
        }
        L::UnionAll { inputs } => (inputs.iter_mut().collect(), Vec::new()),
        // The query for the rows that a DELETE keeps is analyzed on its own.
        L::DeleteFrom { .. }
        | L::TableScan { .. }
        | L::ExchangeNode { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DropView { .. }
        | L::OneRow
        | L::EmptyRelation { .. } => (Vec::new(), Vec::new()),
    }
}

/// Appends `columns` to those of `input`, each with the expression over
/// `input` that computes it.
pub(crate) fn append_columns(input: &mut LogicalPlan, columns: Vec<(PlanExpr, ColumnInfo)>) {
    let mut schema = input.schema();
    let mut exprs: Vec<PlanExpr> = schema.iter().enumerate().map(column).collect();
    for (expr, column) in columns {
        exprs.push(expr);
        schema.push(column);
    }
    project(input, exprs, schema);
}

/// Projects `plan` to its columns outside `hidden`.
fn drop_columns(plan: &mut LogicalPlan, hidden: Range<usize>) {
    let schema = plan.schema();
    let kept = || {
        let columns = schema.iter().enumerate();
        columns.filter(|(index, _)| !hidden.contains(index))
    };
    let exprs = kept().map(column).collect();
    let schema = kept().map(|(_, info)| info.clone()).collect();
    project(plan, exprs, schema);
}

fn column((index, info): (usize, &ColumnInfo)) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: info.name.clone(),
        span: None,
    }
}

fn project(plan: &mut LogicalPlan, exprs: Vec<PlanExpr>, schema: Vec<ColumnInfo>) {
    let input = Box::new(std::mem::replace(plan, LogicalPlan::OneRow));
    *plan = LogicalPlan::Projection {
        input,
        exprs,
        schema,
    };
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arneb_catalog::{CatalogManager, MemoryCatalog, MemorySchema, MemoryTable};

    use super::*;
    use crate::{Analyzer, LogicalOptimizer, PlanFragment, PlanFragmenter, QueryPlanner};

    #[tokio::test]
    async fn a_volatile_sort_key_becomes_a_column_that_is_dropped_above() {
        assert_plan(
            "SELECT id FROM t ORDER BY id, random() DESC, floor(random() * 3) NULLS FIRST",
            "
Projection: id
  Sort: id ASC NULLS LAST, __volatile_key_0 DESC NULLS LAST, __volatile_key_1 ASC NULLS FIRST
    Projection: id, random(), FLOOR(random() * CAST(3 AS Float64))
      Projection: id
        TableScan: t [id, v]",
        )
        .await;
        // The sort is beneath the SELECT list, for a column it lacks.
        assert_plan(
            "SELECT id FROM t ORDER BY random(), v",
            "
Projection: id
  Projection: id, v
    Sort: __volatile_key_0 ASC NULLS LAST, v ASC NULLS LAST
      Projection: id, v, random()
        TableScan: t [id, v]",
        )
        .await;
    }

    #[tokio::test]
    async fn the_limit_stays_on_the_sort() {
        for (limit, node) in [
            ("LIMIT 5", "limit=5"),
            ("LIMIT 200000 OFFSET 2", "limit=200000 offset=2"),
        ] {
            assert_plan(
                &format!("SELECT id FROM t ORDER BY random() {limit}"),
                &format!(
                    "
Projection: id
  Limit: {node}
    Sort: __volatile_key_0 ASC NULLS LAST
      Projection: id, random()
        Projection: id
          TableScan: t [id, v]"
                ),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn alike_keys_are_separate_calls_and_a_selected_one_is_read() {
        // The key names the selected column, as before.
        assert_plan(
            "SELECT id, random() AS r FROM t ORDER BY random()",
            "
Sort: r ASC NULLS LAST
  Projection: id, random()
    TableScan: t [id, v]",
        )
        .await;
        assert_plan(
            "SELECT id, random() AS r FROM t ORDER BY random(), random(), v",
            "
Projection: id, random()
  Projection: id, v
    Sort: __volatile_key_0 ASC NULLS LAST, __volatile_key_1 ASC NULLS LAST, v ASC NULLS LAST
      Projection: id, v, random(), random()
        TableScan: t [id, v]",
        )
        .await;
    }

    /// The sort needs `v`, so it is beneath the SELECT list, and what is
    /// selected is the value it sorted by.
    #[tokio::test]
    async fn a_sort_beneath_the_select_list_shares_the_selected_value() {
        for key in ["r", "2"] {
            assert_plan(
                &format!("SELECT id, random() AS r FROM t ORDER BY {key}, v"),
                "
Projection: id, r
  Sort: r ASC NULLS LAST, v ASC NULLS LAST
    Projection: id, v, random()
      TableScan: t [id, v]",
            )
            .await;
        }
        assert_plan(
            "SELECT id * 2 AS d, random() AS a, random() AS b, random() AS c FROM t \
             ORDER BY c + d, a, v",
            "
Projection: id * 2, a, random(), c
  Sort: c + CAST(id * 2 AS Float64) ASC NULLS LAST, a ASC NULLS LAST, v ASC NULLS LAST
    Projection: id, v, random(), random()
      TableScan: t [id, v]",
        )
        .await;
        assert_plan(
            "SELECT v, random() AS r FROM t GROUP BY v ORDER BY r + 1, count(*)",
            "
Projection: v, r
  Sort: r + CAST(1 AS Float64) ASC NULLS LAST, count(*) ASC NULLS LAST
    Projection: v, count(*), random()
      Aggregate: group_by=[v], aggr=[count(*)]
        TableScan: t [id, v]",
        )
        .await;
    }

    #[tokio::test]
    async fn a_window_and_its_sort_read_the_same_columns() {
        let over = "OVER (PARTITION BY v, random() ORDER BY random(), id)";
        let plan = analyzed(&format!(
            "SELECT rank() {over} AS a, sum(id) {over} AS b FROM t"
        ))
        .await;
        let LogicalPlan::Projection { input, .. } = plan else {
            panic!("{plan}");
        };
        // The key columns are between those of `t` and the results.
        let LogicalPlan::Projection { input, exprs, .. } = *input else {
            panic!("{input}");
        };
        assert_eq!(indexes(&exprs), [0, 1, 4, 5]);
        let LogicalPlan::Window { input, functions } = *input else {
            panic!("{input}");
        };
        let LogicalPlan::Sort { input, order_by } = *input else {
            panic!("{input}");
        };
        assert_eq!(functions.len(), 2);
        for function in &functions {
            assert_eq!(sort_keys(std::slice::from_ref(function)), order_by);
        }
        let keys: Vec<PlanExpr> = order_by.into_iter().map(|key| key.expr).collect();
        assert_eq!(indexes(&keys), [1, 2, 3, 0]);
        assert_eq!(
            input.to_string().trim_end(),
            "Projection: id, v, random(), random()\n  TableScan: t [id, v]"
        );
    }

    #[tokio::test]
    async fn no_nested_key_is_volatile() {
        for (sql, keys) in [
            // A sort above a window, and one below.
            (
                "SELECT id, row_number() OVER (ORDER BY random()) AS n FROM t ORDER BY random()",
                3,
            ),
            (
                "SELECT row_number() OVER (ORDER BY id, random()) AS n \
                 FROM (SELECT id FROM t ORDER BY random() LIMIT 3) x",
                5,
            ),
            // One window above another.
            (
                "SELECT rank() OVER (ORDER BY random()) AS a, \
                 rank() OVER (PARTITION BY random()) AS b FROM t",
                4,
            ),
            // Subqueries: in FROM, a scalar one, IN, one in a volatile key.
            (
                "SELECT id FROM t WHERE v = (SELECT v FROM t ORDER BY random() LIMIT 1)",
                1,
            ),
            (
                "SELECT (SELECT v FROM t ORDER BY random() LIMIT 1) AS s FROM t",
                1,
            ),
            (
                "SELECT id FROM t WHERE v IN (SELECT v FROM t ORDER BY random() LIMIT 9)",
                1,
            ),
            (
                "SELECT rank() OVER (ORDER BY random() + \
                 (SELECT v FROM t ORDER BY random() LIMIT 1)) AS n FROM t",
                3,
            ),
            (
                "SELECT id FROM t UNION ALL (SELECT v FROM t ORDER BY random() LIMIT 2) \
                 ORDER BY random()",
                2,
            ),
            ("CREATE TABLE u AS SELECT id FROM t ORDER BY random()", 1),
            ("INSERT INTO t SELECT id, v FROM t ORDER BY random()", 1),
            ("EXPLAIN SELECT id FROM t ORDER BY random()", 1),
        ] {
            let plan = analyzed(sql).await;
            let found = all_keys(&plan);
            assert_eq!(found.len(), keys, "{sql}\n{plan}");
            assert!(!any_volatile(&found), "{sql}\n{plan}");

            let optimized = LogicalOptimizer::default_rules().optimize(plan).unwrap();
            assert!(!any_volatile(&all_keys(&optimized)), "{sql}\n{optimized}");
        }
    }

    #[tokio::test]
    async fn the_result_has_the_columns_it_had() {
        for (sql, unsorted) in [
            ("SELECT * FROM t ORDER BY random()", "SELECT * FROM t"),
            (
                "SELECT v AS a, id FROM t ORDER BY random(), v + 1 LIMIT 3",
                "SELECT v AS a, id FROM t",
            ),
            (
                "SELECT random() AS r, v FROM t ORDER BY r, id",
                "SELECT random() AS r, v FROM t",
            ),
            (
                "SELECT *, rank() OVER (ORDER BY random()) AS n FROM t",
                "SELECT *, rank() OVER (ORDER BY id) AS n FROM t",
            ),
        ] {
            assert_eq!(
                analyzed(sql).await.schema(),
                analyzed(unsorted).await.schema(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn a_statement_without_a_volatile_key_keeps_its_plan() {
        for (sql, expected) in [
            (
                "SELECT id, v + 1 AS w FROM t WHERE random() < 0.5 ORDER BY w * 2, v LIMIT 3",
                "
Limit: limit=3
  Projection: id, v + 1
    Sort: v + 1 * 2 ASC NULLS LAST, v ASC NULLS LAST
      Filter: random() < 0.5
        TableScan: t [id, v]",
            ),
            (
                "SELECT id, random() AS r FROM t ORDER BY v",
                "
Projection: id, random()
  Sort: v ASC NULLS LAST
    TableScan: t [id, v]",
            ),
            (
                "SELECT id, random() AS r FROM t ORDER BY r + 1 LIMIT 3",
                "
Limit: limit=3
  Sort: r + CAST(1 AS Float64) ASC NULLS LAST
    Projection: id, random()
      TableScan: t [id, v]",
            ),
            (
                "SELECT sum(random()) OVER (PARTITION BY v ORDER BY id) AS s FROM t",
                "
Projection: sum(random()) OVER (PARTITION BY v ORDER BY id)
  Window: [sum(random()) OVER (PARTITION BY v ORDER BY id)]
    Sort: v ASC NULLS LAST, id ASC NULLS LAST
      TableScan: t [id, v]",
            ),
        ] {
            assert_plan(sql, expected).await;
            let plan = analyzed(sql).await;
            let again = VolatileKeys::new()
                .analyze(plan.clone(), &mut AnalyzerContext::new())
                .unwrap();
            assert_eq!(again, plan, "{sql}");
        }
    }

    #[test]
    fn no_pass_runs_after_this_one() {
        let passes = Analyzer::default_pipeline().passes;
        assert_eq!(passes.last().unwrap().name(), VolatileKeys::new().name());
    }

    #[tokio::test]
    async fn no_fragment_for_two_workers_has_a_volatile_key() {
        for sql in [
            "SELECT id FROM t ORDER BY random(), v",
            "SELECT id FROM t ORDER BY random() LIMIT 3",
            "SELECT id FROM t ORDER BY floor(random() * 3), id LIMIT 3",
            "SELECT id, random() AS r FROM t ORDER BY r, v LIMIT 3",
            "SELECT id, dense_rank() OVER (ORDER BY floor(random() * 3)) AS n FROM t",
            "SELECT a.id, rank() OVER (PARTITION BY random() ORDER BY random()) AS n \
             FROM t a JOIN t b ON a.id = b.v ORDER BY random()",
            "SELECT v, count(*) AS c FROM t GROUP BY v ORDER BY random() LIMIT 3",
        ] {
            // Also for a source that can take over a sort with a limit.
            for takes_topn in [false, true] {
                let mut plan = LogicalOptimizer::default_rules()
                    .optimize(analyzed(sql).await)
                    .unwrap();
                if takes_topn {
                    accept_topn(&mut plan);
                }
                let mut fragmenter = PlanFragmenter::new().with_worker_count(2);
                let root = fragmenter.fragment(plan);
                let roots = fragment_roots(&root);
                assert!(roots.len() > 1, "{sql}");

                let mut keys = Vec::new();
                for root in roots {
                    let sent = serde_json::to_string(root).unwrap();
                    keys.extend(all_keys(&serde_json::from_str(&sent).unwrap()));
                }
                assert!(!keys.is_empty() && !any_volatile(&keys), "{sql}: {keys:?}");
            }
        }
    }

    async fn assert_plan(sql: &str, expected: &str) {
        let plan = analyzed(sql).await.to_string();
        assert_eq!(plan.trim_end(), expected.trim_start(), "{sql}");
    }

    /// The plan of `sql` after all passes, over a table `t(id, v)`.
    async fn analyzed(sql: &str) -> LogicalPlan {
        let columns = ["id", "v"].map(|name| ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: true,
        });
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(columns.to_vec())));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("public", schema);
        let catalogs = CatalogManager::new("default", "public");
        catalogs.register_catalog("default", catalog);

        let statement = arneb_sql_parser::parse(sql).unwrap();
        let planner = QueryPlanner::new(&catalogs);
        let plan = planner.plan_statement(&statement).await;
        plan.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    fn indexes(exprs: &[PlanExpr]) -> Vec<usize> {
        let index = |expr: &PlanExpr| match expr {
            PlanExpr::Column { index, .. } => *index,
            other => panic!("not a column: {other}"),
        };
        exprs.iter().map(index).collect()
    }

    /// The keys of all sorts and windows in `plan`, also in its subqueries.
    fn all_keys(plan: &LogicalPlan) -> Vec<PlanExpr> {
        fn collect(plan: &mut LogicalPlan, keys: &mut Vec<PlanExpr>) {
            match plan {
                LogicalPlan::Sort { order_by, .. } => {
                    keys.extend(order_by.iter().map(|key| key.expr.clone()));
                }
                LogicalPlan::Window { functions, .. } => {
                    keys.extend(
                        functions
                            .iter_mut()
                            .flat_map(window_keys_mut)
                            .map(|k| k.clone()),
                    );
                }
                _ => {}
            }
            let (inputs, exprs) = parts(plan);
            for expr in exprs {
                walk_expr(expr.clone(), &mut |mut node| {
                    if let PlanExpr::ScalarSubquery { subplan, .. } = &mut node {
                        collect(subplan, keys);
                    }
                    node
                });
            }
            for input in inputs {
                collect(input, keys);
            }
        }
        let mut keys = Vec::new();
        collect(&mut plan.clone(), &mut keys);
        keys
    }

    fn fragment_roots(fragment: &PlanFragment) -> Vec<&LogicalPlan> {
        let sources = fragment.source_fragments.iter().flat_map(fragment_roots);
        std::iter::once(&fragment.root).chain(sources).collect()
    }

    fn accept_topn(plan: &mut LogicalPlan) {
        if let LogicalPlan::TableScan { properties, .. } = plan {
            properties.insert(crate::topn::TOPN_KEY.into(), "id".into());
        }
        let (inputs, _) = parts(plan);
        inputs.into_iter().for_each(accept_topn);
    }
}
