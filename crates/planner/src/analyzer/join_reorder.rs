//! Cost-based join-reorder analyzer pass.
//!
//! Flattens eligible inner-join chains into leaves and predicate edges.
//! Selinger dynamic programming chooses a left-deep baseline for small
//! chains, with a greedy fallback. Eligible selective dimensions take
//! precedence unless a substantially cheaper local plan avoids building
//! a hash table on the largest input.
//!
//! The rewrite remaps column references by leaf origin and column position.
//! It keeps the original subplan when it cannot place the predicates safely.
//!
//! The pass also recurses into subquery sub-plans (`ScalarSubquery`,
//! `InSubquery`, `ExistsSubquery`) so they are reordered independently.

use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_sql_parser::ast::{BinaryOp, JoinType};

use crate::analyzer::{AnalysisPass, AnalyzerContext, Hint};
use crate::cost::{
    estimate_join_with_cardinalities, estimate_partitions_for_stats, estimated_cardinality,
    selective_dim_first_enabled, selinger_cost, CatalogStats, Cost, SELECTIVE_DIM_CHAIN_SMALL_ROWS,
    SELECTIVE_DIM_TINY_FILTER_ROWS,
};
use crate::depth::MAX_SINGLE_FILTERS;
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr};
use crate::pushdown::{resolve_scan_path, ScanPath};

const SELECTIVE_DIM_PREFACT_MAX_ROWS: u64 = 1_000_000;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Selinger-style cost-based join reorderer.
///
/// Runs after `TypeCoercion` in the analyzer pipeline. The final rewrite is
/// checked for output cardinality and consistent column references.
#[derive(Debug)]
pub struct JoinReorder {
    config: ReorderConfig,
}

/// Tuning knobs for the join reorderer.
#[derive(Debug, Clone)]
pub struct ReorderConfig {
    /// Maximum number of tables for which full enumeration is attempted.
    /// Beyond this, the greedy heuristic is used.
    pub dp_max_tables: usize,
    /// Fallback row count when a `TableScan` has no statistics.
    pub default_table_size: u64,
}

impl Default for ReorderConfig {
    fn default() -> Self {
        Self {
            dp_max_tables: 8,
            default_table_size: 10_000,
        }
    }
}

/// Annotation produced by the reorderer, attached to the new plan via
/// a side-channel on `AnalyzerContext` (added in Phase 2.7 for
/// `EXPLAIN ANALYZE` rendering).
#[derive(Debug, Default, Clone)]
pub struct ReorderAnnotation {
    /// Whether reordering changed the plan.
    pub applied: bool,
    /// Tables in the order they appeared in the original SQL.
    pub original_order: Vec<TableReference>,
    /// Tables in the order chosen by the reorderer.
    pub chosen_order: Vec<TableReference>,
}

impl JoinReorder {
    /// Construct with default tuning.
    pub fn new() -> Self {
        Self {
            config: ReorderConfig::default(),
        }
    }

    /// Construct with custom tuning.
    pub fn with_config(config: ReorderConfig) -> Self {
        Self { config }
    }
}

impl Default for JoinReorder {
    fn default() -> Self {
        Self::new()
    }
}

impl AnalysisPass for JoinReorder {
    fn name(&self) -> &'static str {
        "JoinReorder"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        // Keep a pristine copy of the input plan. The reorder threads each
        // reordered chain's leaf-origin old→new column permutation up through
        // the consuming operators (see `transform_remap`), so parent
        // Projection/Filter/Sort/Aggregate refs AND the reordered join
        // conditions remap by leaf-origin — never by name (name lookup can't
        // disambiguate a self-join's duplicate columns, e.g. TPC-H Q07/Q08
        // `nation n1`/`nation n2`, which is how the F-Perf-RN attempt silently
        // misrouted `n2.n_name`). `indices_consistent` is the safety net: if
        // any column ref fails to resolve to a same-named column in its
        // operator's input schema, the rewrite produced an inconsistent tree
        // and we fall back to this pristine snapshot rather than ship it.
        let original = plan.clone();
        let reordered = if ctx.hints.contains(Hint::NoReorder) {
            recurse_subqueries_only(plan, &ctx.catalog_stats, &self.config)
        } else {
            transform_remap(plan, &ctx.catalog_stats, &self.config).0
        };
        if indices_consistent(&reordered) {
            Ok(reordered)
        } else {
            Ok(original)
        }
    }
}

// ---------------------------------------------------------------------------
// Core walker
// ---------------------------------------------------------------------------

/// [`transform_remap`] for an input whose reader does not remap its own
/// references: the output columns keep their original order.
fn transform(plan: LogicalPlan, stats: &CatalogStats, config: &ReorderConfig) -> LogicalPlan {
    let (plan, table) = transform_remap(plan, stats, config);
    restore_column_order(plan, table)
}

/// `orig_index -> new_index` lookup for a subtree whose output columns are a
/// permutation of an earlier (original) layout. `table[oi] = ni`; length ==
/// the subtree's output schema width. Built leaf-origin when a chain reorders;
/// propagated/composed upward so the operator that consumes the chain output
/// remaps its column refs by ORIGINAL index (unambiguous even for self-join
/// duplicate names) instead of by name.
type RemapTable = Vec<usize>;

/// Reorder inner-join chains and thread each chain's leaf-origin permutation
/// up to the consuming operator. Returns the rewritten plan plus an optional
/// remap table: `Some` when THIS subtree's output is a permuted reordered-chain
/// output (a parent that references these columns must remap through it),
/// `None` when no permutation escapes (e.g. a Projection/Aggregate re-emits a
/// fresh column space and seals the permutation) or the chain kept its order.
fn transform_remap(
    plan: LogicalPlan,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> (LogicalPlan, Option<RemapTable>) {
    if let Some((rewritten, table)) = try_reorder_chain(&plan, stats, config) {
        let moved = table.iter().enumerate().any(|(old, new)| old != *new);
        return (rewritten, moved.then_some(table));
    }
    recurse_remap(plan, stats, config)
}

/// Puts a reordered input's columns back in their original order with a
/// projection. An input whose columns did not move is returned as it is: a
/// projection hides the join below it from later passes.
fn restore_column_order(plan: LogicalPlan, table: Option<RemapTable>) -> LogicalPlan {
    let Some(table) = table else {
        return plan;
    };
    let moved = plan.schema();
    let (exprs, schema) = (0..moved.len())
        .map(|old| {
            let index = table.get(old).copied().unwrap_or(old);
            let column = moved[index].clone();
            let expr = PlanExpr::Column {
                index,
                name: column.name.clone(),
                span: None,
            };
            (expr, column)
        })
        .unzip();
    LogicalPlan::Projection {
        input: Box::new(plan),
        exprs,
        schema,
    }
}

/// Transforms the inputs of a set operation, which reads them by position:
/// column `n` has to stay the same column in every input. Inputs whose
/// columns all moved the same way keep the new order and the set operation
/// hands it up; otherwise every input that moved gets its old order back.
fn transform_set_inputs(
    inputs: Vec<LogicalPlan>,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> (Vec<LogicalPlan>, Option<RemapTable>) {
    let (inputs, mut tables): (Vec<LogicalPlan>, Vec<Option<RemapTable>>) = inputs
        .into_iter()
        .map(|input| transform_remap(input, stats, config))
        .unzip();
    if tables.windows(2).all(|pair| pair[0] == pair[1]) {
        return (inputs, tables.pop().flatten());
    }
    let inputs = inputs
        .into_iter()
        .zip(tables)
        .map(|(input, table)| restore_column_order(input, table))
        .collect();
    (inputs, None)
}

/// [`transform_set_inputs`] for a set operation of two inputs.
fn transform_set_pair(
    left: LogicalPlan,
    right: LogicalPlan,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> (Box<LogicalPlan>, Box<LogicalPlan>, Option<RemapTable>) {
    let (inputs, table) = transform_set_inputs(vec![left, right], stats, config);
    let mut inputs = inputs.into_iter().map(Box::new);
    let left = inputs.next().expect("two inputs");
    let right = inputs.next().expect("two inputs");
    (left, right, table)
}

/// A membership test on one input of an inner equijoin filters that input
/// without changing the multiplicity or column layout of surviving rows.
fn place_semi_join(
    mut probe: LogicalPlan,
    build: LogicalPlan,
    mut left_key: PlanExpr,
    right_key: PlanExpr,
    residual: Option<PlanExpr>,
    stats: &CatalogStats,
    partitioned: bool,
) -> LogicalPlan {
    let destination = match (&mut left_key, &right_key, &residual) {
        (PlanExpr::Column { index, name, .. }, PlanExpr::Column { .. }, None) => {
            semi_join_destination(&mut probe, &build, *index, name, stats, partitioned).map(
                |(child, local)| {
                    *index = local;
                    child
                },
            )
        }
        _ => None,
    };
    let child = match destination {
        Some(child) => child,
        None => &mut probe,
    };
    let kept = std::mem::replace(child, LogicalPlan::OneRow);
    *child = LogicalPlan::SemiJoin {
        left: Box::new(kept),
        right: Box::new(build),
        left_key,
        right_key,
        residual,
        dynamic_filter_ids: Vec::new(),
        probe_side_filter_ids: Vec::new(),
    };
    probe
}

enum JoinSide {
    Left,
    Right,
}

#[derive(Clone, Copy)]
enum SemiJoinDestinationKind {
    Leaf,
    IntermediateJoin,
}

/// A deliberately narrow proof that each subtree can produce one
/// non-FIXED fragment with an aligned schema. Blockers, projections,
/// non-inner joins and other unproven shapes are not eligible. In particular,
/// IN-subquery builds start with a projection; only the proven shapes (such
/// as EXISTS with a scan/filter build) can use the intermediate fallback.
fn partitionable_semi_join_input(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan { .. } => true,
        LogicalPlan::Filter { input, .. } => partitionable_semi_join_input(input),
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            condition:
                JoinCondition::On(PlanExpr::BinaryOp {
                    left: lhs,
                    op: BinaryOp::Eq,
                    right: rhs,
                    ..
                }),
            ..
        } => {
            let (PlanExpr::Column { index: lhs, .. }, PlanExpr::Column { index: rhs, .. }) =
                (lhs.as_ref(), rhs.as_ref())
            else {
                return false;
            };
            let left_width = left.schema().len();
            let width = left_width + right.schema().len();
            let cross_input = (*lhs < left_width && *rhs >= left_width && *rhs < width)
                || (*rhs < left_width && *lhs >= left_width && *lhs < width);
            cross_input
                && partitionable_semi_join_input(left)
                && partitionable_semi_join_input(right)
        }
        _ => false,
    }
}

/// Guard only the newly introduced intermediate-join fallback. When the
/// semi join cannot be hash-partitioned, putting it mid-pipeline forces its
/// ancestors into FIXED fragments (TPC-DS Q23b). The analyzer has no
/// complete physical distribution context, so reject unproven shapes.
fn intermediate_semi_join_safe(
    probe: &LogicalPlan,
    build: &LogicalPlan,
    partitioned: bool,
) -> bool {
    partitioned && partitionable_semi_join_input(probe) && partitionable_semi_join_input(build)
}

/// Resolve the deepest qualifying destination before changing the probe.
fn semi_join_destination<'a>(
    probe: &'a mut LogicalPlan,
    build: &LogicalPlan,
    index: usize,
    name: &str,
    stats: &CatalogStats,
    partitioned: bool,
) -> Option<(&'a mut LogicalPlan, usize)> {
    let SemiJoinSearch::Found { path, local, kind } =
        semi_join_path(probe, index, name, stats, false)
    else {
        return None;
    };
    if matches!(kind, SemiJoinDestinationKind::IntermediateJoin)
        && !intermediate_semi_join_safe(probe, build, partitioned)
    {
        return None;
    }
    let mut node = probe;
    for side in path.into_iter().rev() {
        let LogicalPlan::Join { left, right, .. } = node else {
            unreachable!("semi join destination path");
        };
        node = match side {
            JoinSide::Left => left,
            JoinSide::Right => right,
        };
    }
    Some((node, local))
}

enum SemiJoinSearch {
    Found {
        path: Vec<JoinSide>,
        local: usize,
        kind: SemiJoinDestinationKind,
    },
    /// No qualifying input; the estimated output cardinality if computed.
    NotFound(Option<Cost>),
}

/// Find the deepest qualifying input, recording the path from input to root.
fn semi_join_path(
    probe: &LogicalPlan,
    index: usize,
    name: &str,
    stats: &CatalogStats,
    estimate_on_miss: bool,
) -> SemiJoinSearch {
    let LogicalPlan::Join {
        join_type: JoinType::Inner,
        condition:
            condition @ JoinCondition::On(PlanExpr::BinaryOp {
                left: lhs,
                op: BinaryOp::Eq,
                right: rhs,
                ..
            }),
        left,
        right,
        ..
    } = probe
    else {
        return SemiJoinSearch::NotFound(None);
    };
    if !matches!(lhs.as_ref(), PlanExpr::Column { .. })
        || !matches!(rhs.as_ref(), PlanExpr::Column { .. })
    {
        return SemiJoinSearch::NotFound(None);
    }
    let left_schema = left.schema();
    let width = left_schema.len();
    let (side, child, sibling, local, child_schema) = if index < width {
        (JoinSide::Left, left, right, index, left_schema)
    } else {
        (JoinSide::Right, right, left, index - width, right.schema())
    };
    if child_schema
        .get(local)
        .is_none_or(|column| column.name != name)
    {
        return SemiJoinSearch::NotFound(None);
    }
    let child_card = match semi_join_path(child, local, name, stats, true) {
        SemiJoinSearch::Found {
            mut path,
            local,
            kind,
        } => {
            path.push(side);
            return SemiJoinSearch::Found { path, local, kind };
        }
        SemiJoinSearch::NotFound(cardinality) => {
            cardinality.unwrap_or_else(|| estimated_cardinality(child, stats))
        }
    };
    let sibling_card = estimated_cardinality(sibling, stats);
    if child_card < sibling_card {
        return SemiJoinSearch::Found {
            path: vec![side],
            local,
            kind: if matches!(child.as_ref(), LogicalPlan::Join { .. }) {
                SemiJoinDestinationKind::IntermediateJoin
            } else {
                SemiJoinDestinationKind::Leaf
            },
        };
    }

    // Reuse these input estimates if the parent considers this join.
    let cardinality = estimate_on_miss.then(|| {
        let input_cards = match side {
            JoinSide::Left => (child_card, sibling_card),
            JoinSide::Right => (sibling_card, child_card),
        };
        estimate_join_with_cardinalities(
            left,
            right,
            JoinType::Inner,
            condition,
            stats,
            input_cards,
        )
    });
    SemiJoinSearch::NotFound(cardinality)
}

/// Apply a child's remap table to one expression. Column indices present in
/// the table are remapped to their new position; indices beyond the table
/// (e.g. a Window/AssignUniqueId column appended past the permuted input,
/// whose width is preserved by the permutation) keep their value. `None`
/// table is a no-op.
fn remap_one(expr: PlanExpr, table: &Option<RemapTable>) -> PlanExpr {
    match table {
        Some(t) => rewrite_expr(&expr, &mut |_name, idx| {
            Some(t.get(idx).copied().unwrap_or(idx))
        })
        .expect("identity remap never aborts"),
        None => expr,
    }
}

fn remap_exprs(exprs: Vec<PlanExpr>, table: &Option<RemapTable>) -> Vec<PlanExpr> {
    match table {
        Some(_) => exprs.into_iter().map(|e| remap_one(e, table)).collect(),
        None => exprs,
    }
}

/// Compose left and right child remap tables into the join's combined
/// (left ++ right) output space. Original combined index `oi < lw` lives in
/// the left child (→ `left[oi]`); otherwise in the right child (→ `lw +
/// right[oi - lw]`). Reorder preserves each side's width, so `lw` is both the
/// original and new left width. Returns `None` when neither side permuted.
fn compose_join_table(
    left: &Option<RemapTable>,
    lw: usize,
    right: &Option<RemapTable>,
    rw: usize,
) -> Option<RemapTable> {
    if left.is_none() && right.is_none() {
        return None;
    }
    let mut out = Vec::with_capacity(lw + rw);
    for i in 0..lw {
        out.push(left.as_ref().and_then(|t| t.get(i).copied()).unwrap_or(i));
    }
    for j in 0..rw {
        out.push(lw + right.as_ref().and_then(|t| t.get(j).copied()).unwrap_or(j));
    }
    Some(out)
}

/// Single-step recursion that threads remap tables. Mirrors `recurse_children`
/// but, when a child returns a permutation, remaps THIS node's own column refs
/// through it and decides what to expose upward:
///   - schema-preserving (Filter/Sort/Limit/Distinct/Window/AssignUniqueId):
///     remap own refs, PROPAGATE the child's table (output columns stay
///     permuted; appended columns keep their index);
///   - schema-producing (Projection/Aggregate/*Aggregate): remap own refs,
///     SEAL with `None` (output is a fresh column space);
///   - Join: compose left/right tables, remap the condition, expose the
///     composed table;
///   - Semi/Anti join: remap keys/residual, expose the LEFT table (output is
///     the left schema);
///   - set ops: read their inputs by position, so the inputs stay in step;
///     expose the table all of them share, if any (`transform_set_inputs`);
///   - Explain/subquery/DML wrappers: hand on their input's columns as they
///     are, so the input gets its original order back (`transform`).
fn recurse_remap(
    plan: LogicalPlan,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> (LogicalPlan, Option<RemapTable>) {
    use LogicalPlan as L;
    let tr = |p: LogicalPlan| transform_remap(p, stats, config);
    match plan {
        L::TableScan { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::ExchangeNode { .. }
        | L::EmptyRelation { .. }
        | L::OneRow => (plan, None),

        L::Projection {
            input,
            exprs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let exprs = remap_exprs(exprs, &t);
            (
                L::Projection {
                    input: Box::new(input),
                    exprs,
                    schema,
                },
                None,
            )
        }

        L::Filter { input, predicate } => {
            let (input, t) = tr(*input);
            let predicate = remap_one(predicate, &t);
            (
                L::Filter {
                    input: Box::new(input),
                    predicate,
                },
                t,
            )
        }

        L::Sort { input, order_by } => {
            let (input, t) = tr(*input);
            let order_by = order_by
                .into_iter()
                .map(|s| crate::plan::SortExpr {
                    expr: remap_one(s.expr, &t),
                    ..s
                })
                .collect();
            (
                L::Sort {
                    input: Box::new(input),
                    order_by,
                },
                t,
            )
        }

        L::Limit {
            input,
            limit,
            offset,
        } => {
            let (input, t) = tr(*input);
            (
                L::Limit {
                    input: Box::new(input),
                    limit,
                    offset,
                },
                t,
            )
        }

        L::Explain { input, analyze } => (
            L::Explain {
                input: Box::new(transform(*input, stats, config)),
                analyze,
            },
            None,
        ),

        L::Distinct { input } => {
            let (input, t) = tr(*input);
            (
                L::Distinct {
                    input: Box::new(input),
                },
                t,
            )
        }

        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let group_by = remap_exprs(group_by, &t);
            let aggr_exprs = remap_exprs(aggr_exprs, &t);
            (
                L::Aggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                None,
            )
        }

        L::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let group_by = remap_exprs(group_by, &t);
            let aggr_exprs = remap_exprs(aggr_exprs, &t);
            (
                L::RollupAggregate {
                    input: Box::new(input),
                    group_by,
                    grouping_sets,
                    aggr_exprs,
                    schema,
                },
                None,
            )
        }

        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let group_by = remap_exprs(group_by, &t);
            let aggr_exprs = remap_exprs(aggr_exprs, &t);
            (
                L::PartialAggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                None,
            )
        }

        L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let group_by = remap_exprs(group_by, &t);
            let aggr_exprs = remap_exprs(aggr_exprs, &t);
            (
                L::FinalAggregate {
                    input: Box::new(input),
                    group_by,
                    aggr_exprs,
                    schema,
                },
                None,
            )
        }

        L::Window { input, functions } => {
            let (input, t) = tr(*input);
            let functions = functions
                .into_iter()
                .map(|mut f| {
                    f.args = remap_exprs(f.args, &t);
                    f.partition_by = remap_exprs(f.partition_by, &t);
                    f.order_by = f
                        .order_by
                        .into_iter()
                        .map(|s| crate::plan::SortExpr {
                            expr: remap_one(s.expr, &t),
                            ..s
                        })
                        .collect();
                    f
                })
                .collect();
            // Window APPENDS result columns to its (possibly permuted) input;
            // those columns keep their index (width preserved), so the input
            // table — read with `unwrap_or(idx)` for appended indices —
            // resolves both regions. Propagate it.
            (
                L::Window {
                    input: Box::new(input),
                    functions,
                },
                t,
            )
        }

        L::ProjectSet {
            input,
            srfs,
            schema,
        } => {
            let (input, t) = tr(*input);
            let srfs = srfs
                .into_iter()
                .map(|(kind, e)| (kind, remap_one(e, &t)))
                .collect();
            // Like Window: the SRF columns are appended after the (possibly
            // permuted) input, so the input's table carries through.
            (
                LogicalPlan::rebuild_project_set(Box::new(input), srfs, schema),
                t,
            )
        }

        L::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let (left, lt) = tr(*left);
            let (right, rt) = tr(*right);
            let lw = left.schema().len();
            let rw = right.schema().len();
            let combined = compose_join_table(&lt, lw, &rt, rw);
            let condition = match condition {
                JoinCondition::On(expr) => JoinCondition::On(remap_one(expr, &combined)),
                JoinCondition::None => JoinCondition::None,
            };
            (
                L::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    join_type,
                    condition,
                    dynamic_filter_ids: Vec::new(),
                },
                combined,
            )
        }

        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let (left, lt) = tr(*left);
            let (right, rt) = tr(*right);
            let lw = left.schema().len();
            let rw = right.schema().len();
            let left_key = remap_one(left_key, &lt);
            let right_key = remap_one(right_key, &rt);
            let residual = residual.map(|r| remap_one(r, &compose_join_table(&lt, lw, &rt, rw)));
            // Semi join emits LEFT rows → output is the left schema.
            (
                place_semi_join(
                    left,
                    right,
                    left_key,
                    right_key,
                    residual,
                    stats,
                    crate::fragment::partitioned_semi_join_config_enabled(),
                ),
                lt,
            )
        }

        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let (left, lt) = tr(*left);
            let (right, rt) = tr(*right);
            let lw = left.schema().len();
            let rw = right.schema().len();
            let left_key = remap_one(left_key, &lt);
            let right_key = remap_one(right_key, &rt);
            let residual = residual.map(|r| remap_one(r, &compose_join_table(&lt, lw, &rt, rw)));
            (
                L::AntiJoin {
                    left: Box::new(left),
                    right: Box::new(right),
                    left_key,
                    right_key,
                    residual,
                    probe_side_filter_ids: Vec::new(),
                },
                lt,
            )
        }

        L::ScalarSubquery { subplan } => (
            L::ScalarSubquery {
                subplan: Box::new(transform(*subplan, stats, config)),
            },
            None,
        ),

        L::UnionAll { inputs } => {
            let (inputs, t) = transform_set_inputs(inputs, stats, config);
            (L::UnionAll { inputs }, t)
        }

        L::Intersect { left, right } => {
            let (left, right, t) = transform_set_pair(*left, *right, stats, config);
            (L::Intersect { left, right }, t)
        }

        L::Except { left, right } => {
            let (left, right, t) = transform_set_pair(*left, *right, stats, config);
            (L::Except { left, right }, t)
        }

        L::CreateTableAsSelect { name, source } => (
            L::CreateTableAsSelect {
                name,
                source: Box::new(transform(*source, stats, config)),
            },
            None,
        ),

        L::InsertInto {
            table,
            planned,
            source,
        } => (
            L::InsertInto {
                table,
                planned,
                source: Box::new(transform(*source, stats, config)),
            },
            None,
        ),

        L::CreateView { name, view, plan } => (
            L::CreateView {
                name,
                view,
                plan: Box::new(transform(*plan, stats, config)),
            },
            None,
        ),

        L::AssignUniqueId { input, id_column } => {
            let (input, t) = tr(*input);
            // Appends an id column past the (possibly permuted) input; its
            // index is preserved, so propagating the input table is correct.
            (
                L::AssignUniqueId {
                    input: Box::new(input),
                    id_column,
                },
                t,
            )
        }
    }
}

/// Variant of `transform` that does NOT reorder the immediate inner-join
/// chain (it honors `NO_REORDER`) but still recurses into subquery
/// sub-plans so they get reordered separately.
fn recurse_subqueries_only(
    plan: LogicalPlan,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> LogicalPlan {
    map_expr_subqueries_in_plan(plan, &mut |sub| transform(sub, stats, config))
}

/// Generic single-step recursion that maps `f` over each child plan and
/// reconstructs the parent. Also recurses into subquery sub-plans inside
/// `PlanExpr::ScalarSubquery` predicates by name.
fn recurse_children<F>(plan: LogicalPlan, f: &mut F) -> LogicalPlan
where
    F: FnMut(LogicalPlan) -> LogicalPlan,
{
    use LogicalPlan as L;
    match plan {
        L::TableScan { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::ExchangeNode { .. }
        | L::EmptyRelation { .. }
        | L::OneRow => plan,

        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(f(*input)),
            exprs,
            schema,
        },
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(f(*input)),
            predicate,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(f(*input)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(f(*input)),
            limit,
            offset,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(f(*input)),
            analyze,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(f(*input)),
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(f(*input)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(Box::new(f(*input)), srfs, schema),
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(f(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => L::RollupAggregate {
            input: Box::new(f(*input)),
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        },
        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::PartialAggregate {
            input: Box::new(f(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::FinalAggregate {
            input: Box::new(f(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => L::Join {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
            join_type,
            condition,
            dynamic_filter_ids: Vec::new(),
        },
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => L::SemiJoin {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        },
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => L::AntiJoin {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids: Vec::new(),
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(f(*subplan)),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(f).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(f(*left)),
            right: Box::new(f(*right)),
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(f(*source)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(f(*source)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(f(*plan)),
        },
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(f(*input)),
            id_column,
        },
    }
}

/// Walks every `PlanExpr::ScalarSubquery { subplan }` inside the
/// expressions attached to `plan` and applies `f` to each `subplan`.
/// This is the entry-point for honoring `NO_REORDER` while still
/// reordering subqueries (which are independent statements semantically).
fn map_expr_subqueries_in_plan<F>(plan: LogicalPlan, f: &mut F) -> LogicalPlan
where
    F: FnMut(LogicalPlan) -> LogicalPlan,
{
    // For v1 we keep this simple: only the subquery field of
    // `LogicalPlan::ScalarSubquery` is descended; expression-level
    // subqueries inside Filter/Projection predicates flow through the
    // normal `recurse_children` path under `NO_REORDER` because their
    // outer container does not reorder anyway.
    match plan {
        LogicalPlan::ScalarSubquery { subplan } => LogicalPlan::ScalarSubquery {
            subplan: Box::new(f(*subplan)),
        },
        other => recurse_children(other, &mut |c| map_expr_subqueries_in_plan(c, f)),
    }
}

// ---------------------------------------------------------------------------
// Chain detection and rewrite
// ---------------------------------------------------------------------------

/// Returns the reordered plan when `plan` is the root of a contiguous
/// inner-join chain we know how to rewrite, or `None` otherwise.
fn try_reorder_chain(
    plan: &LogicalPlan,
    stats: &CatalogStats,
    config: &ReorderConfig,
) -> Option<(LogicalPlan, RemapTable)> {
    // The root of a reorderable chain is a Join whose join_type is Inner.
    if !matches!(
        plan,
        LogicalPlan::Join {
            join_type: JoinType::Inner,
            ..
        }
    ) {
        return None;
    }

    if chain_leaves(plan) > MAX_REORDERED_LEAVES {
        return None;
    }
    let mut leaves: Vec<LogicalPlan> = Vec::new();
    let mut edges: Vec<PlanExpr> = Vec::new();
    if !flatten_inner_chain(plan, 0, &mut leaves, &mut edges) {
        return None;
    }

    if leaves.len() < 2 {
        return None;
    }

    // Duplicate column names across leaves (a self-join, e.g. TPC-H Q07/Q08
    // `nation n1`/`nation n2`) used to bail here because the old name-based
    // re-resolution couldn't disambiguate them. We now resolve every column
    // by LEAF-ORIGIN (original combined index → `(leaf, pos)` → new index),
    // which is unambiguous regardless of names — so self-joins reorder, and
    // the permutation is threaded to the consuming operator via the returned
    // `RemapTable` (see `transform_remap`).

    // A leaf can contain a join chain beneath a Filter. Preserve its
    // column permutation when remapping the outer chain's edges and output.
    let (leaves, leaf_remaps): (Vec<LogicalPlan>, Vec<Option<RemapTable>>) = leaves
        .into_iter()
        .map(|leaf| transform_remap(leaf, stats, config))
        .unzip();
    let widths = leaf_widths(&leaves);
    let orig_off = cumulative_offsets(&widths);
    let edges: Vec<PlanExpr> = edges
        .into_iter()
        .map(|edge| {
            rewrite_expr(&edge, &mut |_name, idx| {
                let (leaf, pos) = leaf_of_orig_index(idx, &orig_off, &widths)?;
                let mapped = leaf_remaps[leaf]
                    .as_ref()
                    .and_then(|table| table.get(pos).copied())
                    .unwrap_or(pos);
                Some(orig_off[leaf] + mapped)
            })
        })
        .collect::<Option<_>>()?;

    let original_cost = estimated_cardinality(plan, stats);

    // Selinger DP for small chains; greedy fallback for big ones.
    let mut order = if leaves.len() <= config.dp_max_tables && edges.len() <= MAX_SINGLE_FILTERS {
        selinger_order(&leaves, &edges, stats)
            .unwrap_or_else(|| greedy_order(&leaves, &edges, stats))
    } else {
        greedy_order(&leaves, &edges, stats)
    };
    let mut rewritten = emit_left_deep(&leaves, &edges, &order);

    if selective_dim_first_enabled() {
        if let Some(candidate) = selective_dim_candidate(&leaves, &edges, &widths, &orig_off, stats)
        {
            if candidate.prefact_within_limit(stats)
                && rewritten.as_ref().is_none_or(|baseline| {
                    !candidate.prefer_local_fact_probe(&leaves, &order, baseline, stats)
                })
            {
                order = candidate.order;
                rewritten = Some(candidate.plan);
            }
        }
    }

    let rewritten = rewritten?;

    // Diagnostic (2026-06-09, q08 join-order): dump the per-leaf
    // post-filter cardinality the cost model sees and the chosen order,
    // so we can tell whether a selective dimension (e.g. q08 `part`
    // p_type=1/150) is being scored as selective or not. Gated by the
    // same env the coordinator's FRAGTRACE uses.
    if std::env::var("ARNEB_TRACE_FRAGMENTS").is_ok_and(|value| value == "1") {
        eprintln!(
            "[REORDERTRACE] chain leaves={} order={order:?}",
            leaves.len()
        );
        for (i, leaf) in leaves.iter().enumerate() {
            eprintln!(
                "[REORDERTRACE]   leaf[{i}] {} card={:.0} unfiltered={:.0}",
                leaf_table_label(leaf),
                estimated_cardinality(leaf, stats),
                estimated_cardinality(&strip_filters(leaf), stats),
            );
        }
        // Compare the chosen order against the variant that swaps the
        // 2nd/3rd leaves (for q08: lineitem,orders,part -> lineitem,part,
        // orders). Prints each order's selinger_cost and per-join output
        // card, to expose whether the NDV fallback inflates the
        // part-first intermediate.
        eprintln!(
            "[REORDERTRACE]   CHOSEN order={order:?} selinger_cost={:.0}",
            selinger_cost(&rewritten, stats)
        );
        dump_join_outputs(&rewritten, stats, "CHOSEN");
        if order.len() >= 3 {
            let mut alt = order.clone();
            alt.swap(1, 2);
            if let Some(alt_plan) = emit_left_deep(&leaves, &edges, &alt) {
                eprintln!(
                    "[REORDERTRACE]   ALT    order={alt:?} selinger_cost={:.0}",
                    selinger_cost(&alt_plan, stats)
                );
                dump_join_outputs(&alt_plan, stats, "ALT");
            }
        }
    }

    let new_cost = estimated_cardinality(&rewritten, stats);
    if new_cost > original_cost + 0.5 {
        // The chosen plan has worse OUTPUT cardinality than the
        // textual order — for inner joins this can only happen when
        // missing stats made the estimate flaky; bail out
        // conservatively.
        return None;
    }

    // Leaf-origin permutation over the chain's full combined width: original
    // combined index `oi` → `new_offsets[leaf] + pos`. The consuming operator
    // remaps its refs through this (`transform_remap`). Identity when the
    // chosen order equals the original.
    let new_off = new_offsets(&order, &widths);
    let total: usize = widths.iter().sum();
    let table: RemapTable = (0..total)
        .map(|oi| {
            let (leaf, pos) =
                leaf_of_orig_index(oi, &orig_off, &widths).expect("orig index within chain width");
            new_off[leaf]
                + leaf_remaps[leaf]
                    .as_ref()
                    .and_then(|remap| remap.get(pos).copied())
                    .unwrap_or(pos)
        })
        .collect();

    Some((rewritten, table))
}

fn scan_dynamic_filter_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = TEST_SCAN_FILTER.get() {
        return enabled;
    }

    std::env::var_os("ARNEB_DISABLE_DF").is_none()
}

#[cfg(test)]
std::thread_local! {
    static TEST_SCAN_FILTER: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn test_selective_dim_first_override() -> Option<bool> {
    // The scan-filter tests always exercise selective-dimension planning.
    TEST_SCAN_FILTER.get().map(|_| true)
}

struct SelectiveCandidate {
    order: Vec<usize>,
    plan: LogicalPlan,
    fact_position: usize,
}

impl SelectiveCandidate {
    fn prefact_within_limit(&self, stats: &CatalogStats) -> bool {
        // At step k the probe is the prefix of k leaves. Skip single scans.
        left_deep_joins(&self.plan, self.order.len())
            .filter(|join| (2..=self.fact_position).contains(&join.step))
            .all(|join| {
                estimated_cardinality(join.probe, stats) < SELECTIVE_DIM_PREFACT_MAX_ROWS as f64
            })
    }

    fn prefer_local_fact_probe(
        &self,
        leaves: &[LogicalPlan],
        base_order: &[usize],
        baseline: &LogicalPlan,
        stats: &CatalogStats,
    ) -> bool {
        // The fragmenter can swap inputs or broadcast a filtered dimension.
        if stats.is_distributed()
            || self.fact_position == 0
            || base_order[0] != self.order[self.fact_position]
        {
            return false;
        }
        if !has_clear_cost_advantage(
            selinger_cost(baseline, stats),
            selinger_cost(&self.plan, stats),
        ) {
            return false;
        }
        let builds_fact = left_deep_joins(&self.plan, self.order.len())
            .find(|join| join.step == self.fact_position)
            .is_some_and(|join| {
                crate::fragment::extract_partitioning_equi_keys(
                    join.condition,
                    join.probe.schema().len(),
                )
                .is_some()
            });
        if !builds_fact {
            return false;
        }

        // Resolve the first two inputs once for both the row-count check and
        // the early filter guard. Other leaves only need a known row count.
        let Some(first) = left_deep_joins(baseline, base_order.len()).last() else {
            return false;
        };
        let (Some((_, fact_stats)), Some((build_scan, _))) = (
            scan_with_rows(first.probe, stats),
            scan_with_rows(first.build, stats),
        ) else {
            return false;
        };
        if base_order[2..]
            .iter()
            .any(|&idx| scan_with_rows(&leaves[idx], stats).is_none())
        {
            return false;
        }

        let builds_filter_later = self.order[self.fact_position + 1..].contains(&base_order[1]);
        !(builds_filter_later
            && scan_dynamic_filter_enabled()
            && may_lose_early_filter(&first, fact_stats, &build_scan, stats))
    }
}

struct LeftDeepJoin<'a> {
    step: usize,
    probe: &'a LogicalPlan,
    build: &'a LogicalPlan,
    condition: &'a JoinCondition,
}

// Walk only the joins emitted for this chain, even if its first leaf contains a join.
fn left_deep_joins(
    mut plan: &LogicalPlan,
    leaf_count: usize,
) -> impl Iterator<Item = LeftDeepJoin<'_>> {
    (1..leaf_count).rev().map_while(move |step| {
        let LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } = plan
        else {
            return None;
        };
        plan = left;
        Some(LeftDeepJoin {
            step,
            probe: left,
            build: right,
            condition,
        })
    })
}

fn scan_with_rows<'a>(
    plan: &'a LogicalPlan,
    stats: &'a CatalogStats,
) -> Option<(ScanPath<'a>, &'a arneb_catalog::TableStatistics)> {
    let scan = resolve_scan_path(plan)?;
    let table = stats.get(scan.table)?;
    table.row_count?;
    Some((scan, table))
}

fn has_clear_cost_advantage(baseline: Cost, selective: Cost) -> bool {
    const MIN_COST_SAVINGS_RATIO: f64 = 0.20;
    baseline <= selective * (1.0 - MIN_COST_SAVINGS_RATIO)
}

// A later shared build could filter the fact scan before it is partitioned.
fn may_lose_early_filter(
    first: &LeftDeepJoin<'_>,
    fact_stats: &arneb_catalog::TableStatistics,
    build_scan: &ScanPath<'_>,
    stats: &CatalogStats,
) -> bool {
    const MIN_FACT_TO_BUILD_ROWS: f64 = 100.0;
    if estimate_partitions_for_stats(fact_stats, stats.parallelism()) <= 1
        || estimated_cardinality(first.probe, stats)
            < MIN_FACT_TO_BUILD_ROWS * estimated_cardinality(first.build, stats)
    {
        return false;
    }
    let filters = build_scan.resolve_filters();
    let [PlanExpr::BinaryOp {
        left: lhs,
        op: BinaryOp::Eq,
        right: rhs,
        ..
    }] = filters.as_slice()
    else {
        return false;
    };
    if !matches!(
        (lhs.as_ref(), rhs.as_ref()),
        (PlanExpr::Column { .. }, PlanExpr::Literal { .. })
            | (PlanExpr::Literal { .. }, PlanExpr::Column { .. })
    ) {
        return false;
    }
    let probe = first.probe.schema();
    let build = first.build.schema();
    let Some((probe_keys, build_keys)) =
        crate::fragment::extract_partitioning_equi_keys(first.condition, probe.len())
    else {
        return false;
    };
    probe_keys.into_iter().zip(build_keys).any(|(p, b)| {
        let ty = &probe[p].data_type;
        ty == &build[b].data_type
            && matches!(ty, DataType::Int32 | DataType::Int64 | DataType::Date32)
    })
}

/// Diagnostic helper (q08 join-order): short label naming the table(s)
/// under a reorder leaf, for the `[REORDERTRACE]` dump.
fn leaf_table_label(plan: &LogicalPlan) -> String {
    use LogicalPlan as L;
    match plan {
        L::TableScan { table, .. } => table.to_string(),
        L::Filter { input, .. }
        | L::Projection { input, .. }
        | L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Distinct { input }
        | L::Window { input, .. }
        | L::AssignUniqueId { input, .. } => leaf_table_label(input),
        L::Join { left, right, .. } => {
            format!(
                "({} join {})",
                leaf_table_label(left),
                leaf_table_label(right)
            )
        }
        _ => "?".to_string(),
    }
}

/// Diagnostic helper (q08 join-order): print each join level's estimated
/// output cardinality (deepest first) plus the build-side label, so the
/// running-intermediate blow-up from a mis-estimated NDV is visible.
fn dump_join_outputs(plan: &LogicalPlan, stats: &CatalogStats, tag: &str) {
    if let LogicalPlan::Join { left, right, .. } = plan {
        dump_join_outputs(left, stats, tag);
        eprintln!(
            "[REORDERTRACE]     {tag} join build={} out={:.0}",
            leaf_table_label(right),
            estimated_cardinality(plan, stats),
        );
    }
}

/// Diagnostic helper (q08 join-order): drop `Filter` wrappers (which are
/// schema-preserving, so column indices stay valid) so
/// `estimated_cardinality` reports the leaf's UNFILTERED scan size. The
/// gap between filtered and unfiltered card reveals whether the reorder
/// cost model is actually applying each leaf's filter selectivity.
fn strip_filters(plan: &LogicalPlan) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::Filter { input, .. } => strip_filters(input),
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(strip_filters(input)),
            exprs: exprs.clone(),
            schema: schema.clone(),
        },
        other => other.clone(),
    }
}

#[derive(Debug, Clone)]
struct SelectiveDimChain {
    prefix: Vec<usize>,
    output_card: f64,
}

/// Detects a multi-hop selective dimension chain and anchors it before the
/// large fact joins. This is intentionally narrower than the general Selinger
/// scorer: start at a leaf filtered to <=10 rows, walk only join-connected
/// prefixes whose intermediate output stays dimension-sized, then accept the
/// first large output as the propagated selective dimension subtree.
fn selective_dim_candidate(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    widths: &[usize],
    orig_off: &[usize],
    stats: &CatalogStats,
) -> Option<SelectiveCandidate> {
    let n = leaves.len();
    if !(3..=12).contains(&n) {
        return None;
    }

    let edge_refs: Vec<Vec<usize>> = edges
        .iter()
        .map(|edge| leaves_referenced_by_index(edge, orig_off, widths))
        .collect();

    let leaf_cards: Vec<f64> = leaves
        .iter()
        .map(|leaf| estimated_cardinality(leaf, stats))
        .collect();
    let mut chains = Vec::new();
    for root in 0..n {
        let filtered = leaf_cards[root];
        if filtered > SELECTIVE_DIM_TINY_FILTER_ROWS {
            continue;
        }
        let unfiltered = estimated_cardinality(&strip_filters(&leaves[root]), stats);
        if unfiltered <= filtered {
            continue;
        }
        find_selective_dim_chains(
            leaves,
            edges,
            stats,
            &edge_refs,
            &leaf_cards,
            vec![root],
            &mut chains,
        );
    }

    let ((order, plan), _) = chains
        .into_iter()
        .filter_map(|chain| {
            complete_selective_dim_candidate(leaves, edges, stats, &edge_refs, chain.prefix)
                .map(|candidate| (candidate, chain.output_card))
        })
        .min_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))?;
    let fact_idx = (0..n).max_by(|&a, &b| leaf_cards[a].total_cmp(&leaf_cards[b]))?;
    let fact_position = order.iter().position(|&idx| idx == fact_idx)?;
    Some(SelectiveCandidate {
        order,
        plan,
        fact_position,
    })
}

fn find_selective_dim_chains(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    stats: &CatalogStats,
    edge_refs: &[Vec<usize>],
    leaf_cards: &[f64],
    path: Vec<usize>,
    out: &mut Vec<SelectiveDimChain>,
) {
    const MAX_CHAIN_LEAVES: usize = 5; // 2-4 joins.
    for candidate in 0..leaves.len() {
        if path.contains(&candidate) || !connected_to_prefix(edge_refs, &path, candidate) {
            continue;
        }
        let mut prefix = path.clone();
        prefix.push(candidate);
        let Some(plan) = emit_left_deep(leaves, edges, &prefix) else {
            continue;
        };
        let output = estimated_cardinality(&plan, stats);
        if prefix.len() >= 3
            && output > SELECTIVE_DIM_CHAIN_SMALL_ROWS
            && leaf_cards[candidate] > SELECTIVE_DIM_CHAIN_SMALL_ROWS
        {
            out.push(SelectiveDimChain {
                prefix,
                output_card: output,
            });
            continue;
        }
        if output <= SELECTIVE_DIM_CHAIN_SMALL_ROWS && prefix.len() < MAX_CHAIN_LEAVES {
            find_selective_dim_chains(leaves, edges, stats, edge_refs, leaf_cards, prefix, out);
        }
    }
}

fn complete_selective_dim_candidate(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    stats: &CatalogStats,
    edge_refs: &[Vec<usize>],
    mut order: Vec<usize>,
) -> Option<(Vec<usize>, LogicalPlan)> {
    while order.len() < leaves.len() {
        let next = (0..leaves.len())
            .filter(|candidate| !order.contains(candidate))
            .filter(|candidate| connected_to_prefix(edge_refs, &order, *candidate))
            .min_by(|&a, &b| {
                let cost_a = candidate_cost(leaves, edges, stats, &order, a);
                let cost_b = candidate_cost(leaves, edges, stats, &order, b);
                cost_a
                    .partial_cmp(&cost_b)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })?;
        order.push(next);
    }

    let plan = emit_left_deep(leaves, edges, &order)?;
    Some((order, plan))
}

/// Whether placing `candidate` after `prefix` gives that join step a
/// predicate: some edge reads `candidate` and at least one placed table,
/// and every other table it reads is already placed. `emit_left_deep`
/// attaches an edge only once all of its tables are placed, so an edge such
/// as `a.x = b.y + c.z` connects `b` to `[a]` only once `c` is placed too.
fn connected_to_prefix(edge_refs: &[Vec<usize>], prefix: &[usize], candidate: usize) -> bool {
    edge_refs.iter().any(|refs| {
        refs.contains(&candidate)
            && refs.iter().any(|leaf| prefix.contains(leaf))
            && refs
                .iter()
                .all(|leaf| *leaf == candidate || prefix.contains(leaf))
    })
}

/// Flattens a contiguous inner-join chain rooted at `plan` into `leaves`
/// (one per non-Join leaf) and `edges` (one per AND-atom in each Join's
/// `On(expr)` condition). A CROSS join (a comma join whose first tables
/// share no predicate) is an inner join with no edge, so it is flattened
/// too: the chain's other edges may connect its leaves, and
/// `emit_left_deep` refuses any order that would leave a step without
/// one. Returns `false` if an Inner join without a condition is
/// encountered, signalling to caller that no rewrite should be attempted.
///
/// [`chain_leaves`] counts the leaves it returns.
fn flatten_inner_chain(
    plan: &LogicalPlan,
    offset: usize,
    leaves: &mut Vec<LogicalPlan>,
    edges: &mut Vec<PlanExpr>,
) -> bool {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            condition,
            ..
        } => {
            match condition {
                JoinCondition::On(expr) => {
                    let shifted = remap_join_atom(expr, offset);
                    split_and_atoms(&shifted, edges);
                }
                JoinCondition::None => return false,
            }
            if !flatten_inner_chain(left, offset, leaves, edges) {
                return false;
            }
            if !flatten_inner_chain(right, offset + left.schema().len(), leaves, edges) {
                return false;
            }
            true
        }
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Cross,
            condition: JoinCondition::None,
            ..
        } => {
            flatten_inner_chain(left, offset, leaves, edges)
                && flatten_inner_chain(right, offset + left.schema().len(), leaves, edges)
        }
        LogicalPlan::Filter { input, predicate }
            if matches!(
                **input,
                LogicalPlan::Join {
                    join_type: JoinType::Inner,
                    ..
                }
            ) =>
        {
            let shifted = remap_join_atom(predicate, offset);
            split_and_atoms(&shifted, edges);
            flatten_inner_chain(input, offset, leaves, edges)
        }
        _ => {
            leaves.push(plan.clone());
            true
        }
    }
}

/// The longest join chain that is reordered. Of a longer chain only the part
/// below, up to this many tables, is: those after it join in the order of
/// the text.
const MAX_REORDERED_LEAVES: usize = 150;

/// How many leaves [`flatten_inner_chain`] finds under `plan`.
fn chain_leaves(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => chain_leaves(left) + chain_leaves(right),
        LogicalPlan::Filter { input, .. }
            if matches!(
                **input,
                LogicalPlan::Join {
                    join_type: JoinType::Inner,
                    ..
                }
            ) =>
        {
            chain_leaves(input)
        }
        _ => 1,
    }
}

fn remap_join_atom(expr: &PlanExpr, offset: usize) -> PlanExpr {
    rewrite_expr(expr, &mut |_name, index| Some(index + offset))
        .expect("join atom offset always resolves")
}

fn split_and_atoms(expr: &PlanExpr, sink: &mut Vec<PlanExpr>) {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            split_and_atoms(left, sink);
            split_and_atoms(right, sink);
        }
        _ => sink.push(expr.clone()),
    }
}

// ---------------------------------------------------------------------------
// Selinger DP ordering
// ---------------------------------------------------------------------------

/// Selinger-style left-deep DP. Enumerates every connected left-deep
/// ordering of `leaves` and picks the one minimising the
/// **partition-aware** Selinger cost (see [`selinger_cost`] in
/// `cost.rs`): probe/output costs divided by the outermost leaf's
/// estimated partition count, build costs sequential.
///
/// Returns `None` if no left-deep ordering is build-able — caller
/// should fall back to the greedy heuristic. The bitmask
/// representation limits this to `leaves.len() <= 12` in practice
/// (caller gates via `ReorderConfig::dp_max_tables`).
fn selinger_order(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    stats: &CatalogStats,
) -> Option<Vec<usize>> {
    let n = leaves.len();
    if n == 0 || n > 12 {
        return None;
    }

    // dp[bitmask] = Some((order, total_selinger_cost_for_left_deep_prefix)).
    // We store the COST OF THE FULL PLAN built from the prefix
    // (re-computed via `selinger_cost` on every extension) rather than
    // an incrementally-accumulated cost, because Selinger cost depends
    // on the OUTERMOST leaf's partition count — different prefixes
    // expose different outermost leaves, so per-step accumulation
    // wouldn't compose.
    let mut dp: Vec<Option<(Vec<usize>, f64)>> = vec![None; 1usize << n];

    // Singletons: cost = leaf scan / its own partitions.
    for i in 0..n {
        let cost = selinger_cost(&leaves[i], stats);
        dp[1usize << i] = Some((vec![i], cost));
    }

    // Increasing subset size.
    for bitmask in 1usize..(1usize << n) {
        let size = (bitmask as u32).count_ones() as usize;
        if size < 2 {
            continue;
        }
        let mut best: Option<(Vec<usize>, f64)> = None;
        for j in 0..n {
            if bitmask & (1usize << j) == 0 {
                continue;
            }
            let prefix_mask = bitmask ^ (1usize << j);
            let Some((prefix_order, _)) = dp[prefix_mask].clone() else {
                continue;
            };
            let mut candidate_order = prefix_order;
            candidate_order.push(j);
            let Some(plan) = emit_left_deep(leaves, edges, &candidate_order) else {
                // No edge connects {j} to the prefix → Cartesian split.
                continue;
            };
            let total = selinger_cost(&plan, stats);
            match &best {
                None => best = Some((candidate_order, total)),
                Some((_, c)) if total < *c => best = Some((candidate_order, total)),
                _ => {}
            }
        }
        dp[bitmask] = best;
    }

    dp[(1usize << n) - 1]
        .as_ref()
        .map(|(order, _)| order.clone())
}

// ---------------------------------------------------------------------------
// Greedy ordering
// ---------------------------------------------------------------------------

/// Greedy left-deep ordering — fallback used when DP can't run
/// (`leaves.len() > dp_max_tables`, or `selinger_order` returns `None`
/// because no left-deep ordering connects all leaves).
///
/// Pre-2026-05-26 this minimised intermediate result size (classic
/// Selinger heuristic): pick the smallest leaf, then at each step
/// extend by the next smallest. That treats LEFT and RIGHT
/// symmetrically — and for hash joins it gets the asymmetry wrong:
/// a "smallest first" left-deep tree puts the largest leaf on the
/// outermost RIGHT, where it becomes the build side. For Q09-shape
/// queries (one fact + many dims) that's a 6M-row hash build, the
/// exact pattern Trino's broadcast-eligibility check would flag.
///
/// New behaviour: at each step, score every (prefix + candidate)
/// extension with [`selinger_cost`] — the same partition-aware
/// build/probe-asymmetric cost the DP path uses — and pick the
/// minimum. This makes greedy a faithful 1-step lookahead of the DP,
/// instead of a different scoring philosophy. The DP itself is
/// unchanged.
///
/// Cost: O(n²) `emit_left_deep` + `selinger_cost` calls (n is the
/// leaf count; greedy fires only for n > 8 in practice). Each call
/// walks the partial tree once, so total is O(n³) leaf visits.
fn greedy_order(leaves: &[LogicalPlan], edges: &[PlanExpr], stats: &CatalogStats) -> Vec<usize> {
    let n = leaves.len();
    let mut order: Vec<usize> = Vec::with_capacity(n);
    let mut chosen = vec![false; n];

    // Anchor: pick the leaf with the LARGEST cardinality. In a
    // left-deep tree the leftmost leaf is the deepest probe — it
    // never appears on a `right` (build) child. For hash join, where
    // the right side is materialised in a hash table, the biggest
    // leaf is the one we MOST want to keep off the build side. The
    // pre-2026-05-26 heuristic anchored with the SMALLEST leaf
    // (classic Selinger "minimise intermediate result size"); that
    // optimises for the row-store join cost model, not hash join,
    // and exposed Q09-shape queries (one fact + many dims) to a
    // 6M-row build at the outermost level.
    //
    // For Selinger DP (`selinger_order`) this asymmetry is captured
    // by scoring every full ordering with `selinger_cost`; greedy
    // can only see one step at a time, so the anchor heuristic
    // carries the asymmetry that 1-step lookahead misses.
    let card: Vec<f64> = leaves
        .iter()
        .map(|l| estimated_cardinality(l, stats))
        .collect();
    let first = (0..n)
        .max_by(|&a, &b| {
            card[a]
                .partial_cmp(&card[b])
                .unwrap_or(std::cmp::Ordering::Equal)
        })
        .expect("at least one leaf");
    order.push(first);
    chosen[first] = true;

    let widths = leaf_widths(leaves);
    let orig_off = cumulative_offsets(&widths);
    let edge_refs: Vec<_> = edges
        .iter()
        .map(|edge| leaves_referenced_by_index(edge, &orig_off, &widths))
        .collect();
    for _ in 1..n {
        let remaining = (0..n).filter(|i| !chosen[*i]);
        let connected = |i| connected_to_prefix(&edge_refs, &order, i);
        let has_connected = remaining.clone().any(connected);
        let candidates: Vec<usize> = remaining
            .filter(|&i| !has_connected || connected(i))
            .collect();
        let next = match candidates[..] {
            [only] => only,
            _ => {
                candidates
                    .into_iter()
                    .map(|i| (i, candidate_cost(leaves, edges, stats, &order, i)))
                    .min_by(|(_, cost_a), (_, cost_b)| {
                        cost_a
                            .partial_cmp(cost_b)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
                    .expect("at least one unchosen leaf")
                    .0
            }
        };
        order.push(next);
        chosen[next] = true;
    }

    order
}

/// Score `(prefix + [candidate])` as a left-deep plan with
/// [`selinger_cost`]. Returns `f64::INFINITY` if the plan cannot be emitted.
fn candidate_cost(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    stats: &CatalogStats,
    prefix: &[usize],
    candidate: usize,
) -> f64 {
    let mut probe_order = prefix.to_vec();
    probe_order.push(candidate);
    match emit_left_deep(leaves, edges, &probe_order) {
        Some(plan) => selinger_cost(&plan, stats),
        None => f64::INFINITY,
    }
}

// ---------------------------------------------------------------------------
// Re-emit left-deep with re-resolved column indices
// ---------------------------------------------------------------------------

/// Re-emits the chain as a left-deep tree of inner joins in `order`,
/// re-attaching edges to the deepest join where both sides of each atom
/// are in the accumulated leaves so far. Returns `None` if some edge
/// cannot be placed (signalling the caller to give up the rewrite).
fn emit_left_deep(
    leaves: &[LogicalPlan],
    edges: &[PlanExpr],
    order: &[usize],
) -> Option<LogicalPlan> {
    // Leaf-origin layout: resolve column indices by (leaf, pos) so a chain
    // containing a self-join (duplicate column names) reorders correctly,
    // instead of bailing / misrouting on name collisions.
    let widths = leaf_widths(leaves);
    let orig_off = cumulative_offsets(&widths);
    let new_off = new_offsets(order, &widths);

    // Track per-edge which leaves it references (by leaf-origin).
    let edge_leaves: Vec<Vec<usize>> = edges
        .iter()
        .map(|e| leaves_referenced_by_index(e, &orig_off, &widths))
        .collect();

    // For each edge: at what point in the new order are all its leaves
    // accumulated? That's where the edge must attach.
    //
    //   attach_at[e] = max(order.position(leaf) for leaf in edge_leaves[e])
    //
    // If `edge_leaves[e]` is empty (no recognizable column refs), we
    // cannot place the edge confidently — give up.
    //
    // Edges that reference leaves not in `order` are SKIPPED rather
    // than failing the build. This lets the Selinger DP call this
    // function with PARTIAL prefix orderings: an edge that crosses
    // the prefix boundary just won't be placed at this prefix's cost
    // computation; the future DP step that adds the missing leaf
    // will place it. The final emit_left_deep call (with the full
    // order) catches dropped edges via `edges_left.is_empty()` at
    // the bottom of this function.
    let mut attach_at: Vec<Option<usize>> = Vec::with_capacity(edges.len());
    for refs in &edge_leaves {
        if refs.is_empty() {
            return None;
        }
        let mut pos_max = 0usize;
        let mut any_outside = false;
        for &leaf_idx in refs {
            match order.iter().position(|&i| i == leaf_idx) {
                Some(pos) => pos_max = pos_max.max(pos),
                None => {
                    any_outside = true;
                    break;
                }
            }
        }
        if any_outside {
            attach_at.push(None);
            continue;
        }
        // Edges that only touch the first leaf cannot be a join atom —
        // they should have been a Filter, not a join condition. Skip
        // gracefully.
        if pos_max == 0 {
            // Anchor it at the next join (pos 1) so the predicate
            // survives evaluation.
            pos_max = 1;
        }
        attach_at.push(Some(pos_max));
    }

    // Build the tree.
    let mut current = leaves[order[0]].clone();
    let mut current_schema = current.schema();
    // Track which edges still need to be attached. Edges that
    // reference leaves outside `order` (i.e., partial-prefix case
    // for Selinger DP) start out with `attach_at == None` and are
    // never placed by this call — they're considered "deferred"
    // and the caller (DP) will handle them in a future emit_left_deep
    // call that includes those leaves.
    let mut edges_left: Vec<usize> = (0..edges.len())
        .filter(|&e| attach_at[e].is_some())
        .collect();

    for (step, &leaf_idx) in order.iter().enumerate().skip(1) {
        let right = leaves[leaf_idx].clone();
        let right_schema = right.schema();

        // Gather edges that attach at this step.
        let mut atoms = Vec::new();
        let mut still_left = Vec::new();
        for e in edges_left.iter().copied() {
            if attach_at[e] == Some(step) {
                atoms.push(rebuild_column_indices(
                    &edges[e], &orig_off, &widths, &new_off,
                )?);
            } else {
                still_left.push(e);
            }
        }
        edges_left = still_left;

        let condition = if let Some(on) = PlanExpr::conjunction(atoms) {
            JoinCondition::On(on)
        } else {
            // No atoms attach here. For partial-prefix Selinger DP
            // calls this is acceptable IFF an upstream future call
            // (with more leaves) will pick this edge up. We emit a
            // Cartesian-style Join here so cost estimation still
            // proceeds — the final full-order emit_left_deep call
            // catches genuinely-dropped edges via `edges_left`
            // remaining non-empty at the end.
            //
            // To avoid silent Cartesian explosion in the FINAL plan,
            // we still fail when `order.len() == leaves.len()` and a
            // step lacks atoms.
            if order.len() == leaves.len() {
                return None;
            }
            JoinCondition::None
        };

        let joined_schema = {
            let mut s = current_schema.clone();
            s.extend(right_schema.iter().cloned());
            s
        };
        current = LogicalPlan::Join {
            left: Box::new(current),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition,
            dynamic_filter_ids: Vec::new(),
        };
        current_schema = joined_schema;
    }

    // For the FINAL emit (full ordering), every edge must have been
    // consumed; otherwise some predicate would be silently dropped.
    // For partial prefixes (DP intermediate), only the in-prefix
    // edges were required and `edges_left` here tracks edges whose
    // `attach_at` was `Some(step)` for steps beyond `order.len()` —
    // but since we build only up to `order.len()`, those should
    // already be drained by the loop above. A non-empty residual
    // means a real bug.
    if !edges_left.is_empty() {
        return None;
    }

    Some(current)
}

// ---------------------------------------------------------------------------
// Leaf-origin column layout (self-join-robust, name-independent)
//
// Every join-condition / predicate `Column { index, .. }` carries the
// ORIGINAL combined-schema position. Because the original tree is left-deep
// and indices count from the left, a single `orig_offsets` map (leaves in
// collected order) resolves any original index to `(leaf, pos_in_leaf)` —
// unambiguously, even when two leaves share column names (self-join). After
// reordering, `new_offsets` gives each leaf's start in the new combined
// schema, so `new_index = new_offsets[leaf] + pos`. This replaces the old
// NAME-based resolution that bailed (or misrouted) on duplicate names.
// ---------------------------------------------------------------------------

/// Column count of each leaf, in original (collected) order.
fn leaf_widths(leaves: &[LogicalPlan]) -> Vec<usize> {
    leaves.iter().map(|l| l.schema().len()).collect()
}

/// Cumulative start offset of each leaf in the original combined schema.
fn cumulative_offsets(widths: &[usize]) -> Vec<usize> {
    let mut offs = Vec::with_capacity(widths.len());
    let mut acc = 0usize;
    for &w in widths {
        offs.push(acc);
        acc += w;
    }
    offs
}

/// Map an original combined-schema index to `(leaf, pos_in_leaf)`.
fn leaf_of_orig_index(
    orig_index: usize,
    orig_offsets: &[usize],
    widths: &[usize],
) -> Option<(usize, usize)> {
    for i in 0..widths.len() {
        if orig_index >= orig_offsets[i] && orig_index < orig_offsets[i] + widths[i] {
            return Some((i, orig_index - orig_offsets[i]));
        }
    }
    None
}

/// Start offset of each leaf in the NEW combined schema produced by `order`.
/// `new_offsets[leaf]` = sum of widths of leaves placed before it in `order`.
/// Leaves absent from a partial `order` keep offset 0 (their edges are
/// deferred by `emit_left_deep`'s `attach_at` logic, so this is never read).
fn new_offsets(order: &[usize], widths: &[usize]) -> Vec<usize> {
    let mut offs = vec![0usize; widths.len()];
    let mut acc = 0usize;
    for &leaf in order {
        offs[leaf] = acc;
        acc += widths[leaf];
    }
    offs
}

/// The leaves an edge references, by leaf-origin of its column indices
/// (name-independent). Replaces the name-based `leaves_referenced`.
fn leaves_referenced_by_index(
    edge: &PlanExpr,
    orig_offsets: &[usize],
    widths: &[usize],
) -> Vec<usize> {
    let mut set = std::collections::BTreeSet::new();
    visit_column_indices(edge, &mut |oi| {
        if let Some((leaf, _)) = leaf_of_orig_index(oi, orig_offsets, widths) {
            set.insert(leaf);
        }
    });
    set.into_iter().collect()
}

/// Visit every `PlanExpr::Column`'s original index in `expr`.
fn visit_column_indices<F: FnMut(usize)>(expr: &PlanExpr, f: &mut F) {
    let _ = rewrite_expr(expr, &mut |_name: &str, idx: usize| {
        f(idx);
        Some(idx)
    });
}

/// Re-resolves every `PlanExpr::Column { index, .. }` in `expr` from its
/// original combined index to its new combined index by leaf-origin.
/// A reference outside the reorderable leaves' range keeps its original
/// index (parity with the old name-miss fallback — not a chain column).
fn rebuild_column_indices(
    expr: &PlanExpr,
    orig_offsets: &[usize],
    widths: &[usize],
    new_offs: &[usize],
) -> Option<PlanExpr> {
    let mut remap = |_name: &str, old_idx: usize| -> Option<usize> {
        match leaf_of_orig_index(old_idx, orig_offsets, widths) {
            Some((leaf, pos)) => Some(new_offs[leaf] + pos),
            None => Some(old_idx),
        }
    };
    rewrite_expr(expr, &mut remap)
}

/// Structural walk that re-resolves every `PlanExpr::Column { index, name }`
/// via `remap(name, old_index) -> Option<new_index>`. Everything else is
/// cloned/recursed unchanged. `remap` returning `None` aborts the rewrite.
/// Both the name-based and the leaf-origin (index-based) resolvers share
/// this walk — only the `remap` closure differs.
pub(super) fn rewrite_expr<F>(expr: &PlanExpr, remap: &mut F) -> Option<PlanExpr>
where
    F: FnMut(&str, usize) -> Option<usize>,
{
    use PlanExpr as E;
    Some(match expr {
        E::Column { name, span, index } => {
            let new_idx = remap(name, *index)?;
            E::Column {
                index: new_idx,
                name: name.clone(),
                span: *span,
            }
        }
        E::Literal { value, span } => E::Literal {
            value: value.clone(),
            span: *span,
        },
        E::BinaryOp {
            left,
            op,
            right,
            span,
        } => E::BinaryOp {
            left: Box::new(rewrite_expr(left, remap)?),
            op: *op,
            right: Box::new(rewrite_expr(right, remap)?),
            span: *span,
        },
        E::UnaryOp { op, expr, span } => E::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_expr(expr, remap)?),
            span: *span,
        },
        E::IsNull { expr, span } => E::IsNull {
            expr: Box::new(rewrite_expr(expr, remap)?),
            span: *span,
        },
        E::IsNotNull { expr, span } => E::IsNotNull {
            expr: Box::new(rewrite_expr(expr, remap)?),
            span: *span,
        },
        E::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => E::Between {
            expr: Box::new(rewrite_expr(expr, remap)?),
            negated: *negated,
            low: Box::new(rewrite_expr(low, remap)?),
            high: Box::new(rewrite_expr(high, remap)?),
            span: *span,
        },
        E::InList {
            expr,
            list,
            negated,
            span,
        } => E::InList {
            expr: Box::new(rewrite_expr(expr, remap)?),
            list: list
                .iter()
                .map(|e| rewrite_expr(e, remap))
                .collect::<Option<Vec<_>>>()?,
            negated: *negated,
            span: *span,
        },
        E::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => crate::try_map_array_contains_ref(expr, array, *negated, *span, |e| {
            rewrite_expr(e, remap).ok_or(())
        })
        .ok()?,
        E::ArrayElement(pair) => {
            crate::try_map_array_element_ref(pair, |e| rewrite_expr(e, remap).ok_or(())).ok()?
        }
        E::GetField(pair) => {
            crate::try_map_get_field_ref(pair, |e| rewrite_expr(e, remap).ok_or(())).ok()?
        }
        E::Array {
            elements,
            element_type,
            span,
        } => E::Array {
            elements: elements
                .iter()
                .map(|e| rewrite_expr(e, remap))
                .collect::<Option<Vec<_>>>()?,
            element_type: element_type.clone(),
            span: *span,
        },
        E::Cast {
            expr,
            data_type,
            span,
        } => E::Cast {
            expr: Box::new(rewrite_expr(expr, remap)?),
            data_type: data_type.clone(),
            span: *span,
        },
        E::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => E::Function {
            order_by: crate::plan::SortExpr::try_map_exprs_ref(order_by, &mut |e| {
                rewrite_expr(e, remap)
            })?,
            name: name.clone(),
            args: args
                .iter()
                .map(|a| rewrite_expr(a, remap))
                .collect::<Option<Vec<_>>>()?,
            distinct: *distinct,
            span: *span,
        },
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => E::CaseExpr {
            operand: match operand {
                Some(op) => Some(Box::new(rewrite_expr(op, remap)?)),
                None => None,
            },
            when_clauses: when_clauses
                .iter()
                .map(|(w, t)| Some((rewrite_expr(w, remap)?, rewrite_expr(t, remap)?)))
                .collect::<Option<Vec<_>>>()?,
            else_result: match else_result {
                Some(e) => Some(Box::new(rewrite_expr(e, remap)?)),
                None => None,
            },
            span: *span,
        },
        E::ScalarSubquery { subplan, span } => E::ScalarSubquery {
            subplan: subplan.clone(),
            span: *span,
        },
        E::Parameter {
            index,
            type_hint,
            span,
        } => E::Parameter {
            index: *index,
            type_hint: type_hint.clone(),
            span: *span,
        },
        E::Wildcard => E::Wildcard,
    })
}

// ---------------------------------------------------------------------------
// Post-reorder consistency validation (safety net)
// ---------------------------------------------------------------------------

/// Returns `true` when every `PlanExpr::Column { index, name }` in `plan`
/// resolves to a same-named column at `index` in its enclosing operator's
/// input schema (for joins, the combined left ++ right schema).
///
/// This is the leaf-origin-safe counterpart to the old name-based rebuild: it
/// never *resolves* by name (which cannot disambiguate a self-join's duplicate
/// columns — the F-Perf-RN misroute), it only *checks* that the indices the
/// reorder produced still point at the correctly-named column. A `false`
/// result means `transform_remap` left a stale reference, and
/// `JoinReorder::analyze` falls back to the pristine input plan rather than
/// shipping an inconsistent tree.
///
/// The inputs of a set operation may name their columns differently, so those
/// are compared by type: `TypeCoercion` gave every input the same types.
fn indices_consistent(plan: &LogicalPlan) -> bool {
    use LogicalPlan as L;

    fn refs_ok(expr: &PlanExpr, schema: &[ColumnInfo]) -> bool {
        let mut ok = true;
        let _ = rewrite_expr(expr, &mut |name, idx| {
            if idx >= schema.len()
                || (schema[idx].name != name && schema.iter().any(|c| c.name == name))
            {
                ok = false;
            }
            Some(idx)
        });
        ok
    }
    fn all_ok(exprs: &[PlanExpr], schema: &[ColumnInfo]) -> bool {
        exprs.iter().all(|e| refs_ok(e, schema))
    }
    fn same_types(a: &LogicalPlan, b: &LogicalPlan) -> bool {
        let (a, b) = (a.schema(), b.schema());
        a.len() == b.len() && a.iter().zip(&b).all(|(a, b)| a.data_type == b.data_type)
    }

    match plan {
        L::TableScan { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::ExchangeNode { .. }
        | L::EmptyRelation { .. }
        | L::OneRow => true,

        L::Projection { input, exprs, .. } => {
            all_ok(exprs, &input.schema()) && indices_consistent(input)
        }
        L::Filter { input, predicate } => {
            refs_ok(predicate, &input.schema()) && indices_consistent(input)
        }
        L::Sort { input, order_by } => {
            let s = input.schema();
            order_by.iter().all(|o| refs_ok(&o.expr, &s)) && indices_consistent(input)
        }
        L::Limit { input, .. }
        | L::Distinct { input }
        | L::Explain { input, .. }
        | L::AssignUniqueId { input, .. } => indices_consistent(input),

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
        } => {
            let s = input.schema();
            all_ok(group_by, &s) && all_ok(aggr_exprs, &s) && indices_consistent(input)
        }
        L::Window { input, functions } => {
            let s = input.schema();
            functions.iter().all(|f| {
                all_ok(&f.args, &s)
                    && all_ok(&f.partition_by, &s)
                    && f.order_by.iter().all(|o| refs_ok(&o.expr, &s))
            }) && indices_consistent(input)
        }
        L::ProjectSet { input, srfs, .. } => {
            let s = input.schema();
            srfs.iter().all(|(_, e)| refs_ok(e, &s)) && indices_consistent(input)
        }
        L::Join {
            left,
            right,
            condition,
            ..
        } => {
            let mut s = left.schema();
            s.extend(right.schema());
            let cond_ok = match condition {
                JoinCondition::On(e) => refs_ok(e, &s),
                JoinCondition::None => true,
            };
            cond_ok && indices_consistent(left) && indices_consistent(right)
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
            let ls = left.schema();
            let rs = right.schema();
            let mut combined = ls.clone();
            combined.extend(rs.iter().cloned());
            let res_ok = residual
                .as_ref()
                .map(|r| refs_ok(r, &combined))
                .unwrap_or(true);
            refs_ok(left_key, &ls)
                && refs_ok(right_key, &rs)
                && res_ok
                && indices_consistent(left)
                && indices_consistent(right)
        }
        L::ScalarSubquery { subplan } => indices_consistent(subplan),
        L::UnionAll { inputs } => {
            inputs.iter().all(indices_consistent)
                && inputs.windows(2).all(|pair| same_types(&pair[0], &pair[1]))
        }
        L::Intersect { left, right } | L::Except { left, right } => {
            indices_consistent(left) && indices_consistent(right) && same_types(left, right)
        }
        L::CreateTableAsSelect { source, .. } | L::InsertInto { source, .. } => {
            indices_consistent(source)
        }
        L::CreateView { plan, .. } => indices_consistent(plan),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_catalog::TableStatistics;
    use arneb_common::stack::with_planning_stack;
    use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
    use std::collections::HashMap;

    fn col_info(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }
    }

    fn scan(table: &str, cols: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(table),
            schema: cols.iter().map(|c| col_info(c)).collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn col_expr(idx: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index: idx,
            name: name.to_string(),
            span: None,
        }
    }

    fn eq(left: PlanExpr, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::Eq,
            right: Box::new(right),
            span: None,
        }
    }

    fn and(left: PlanExpr, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::And,
            right: Box::new(right),
            span: None,
        }
    }

    fn lit(v: i64) -> PlanExpr {
        PlanExpr::Literal {
            value: ScalarValue::Int64(v),
            span: None,
        }
    }

    fn stats_for(table: &str, row_count: u64, column_ndvs: &[(&str, u64)]) -> TableStatistics {
        let mut columns = HashMap::new();
        for (col, ndv) in column_ndvs {
            columns.insert(
                col.to_string(),
                arneb_catalog::ColumnStatistics {
                    ndv: Some(*ndv),
                    ..arneb_catalog::ColumnStatistics::default()
                },
            );
        }
        let _ = table;
        TableStatistics {
            row_count: Some(row_count),
            size_bytes: None,
            columns,
        }
    }

    fn collect_join_leaves_left_deep(plan: &LogicalPlan) -> Vec<String> {
        let mut leaves = Vec::new();
        fn walk(plan: &LogicalPlan, sink: &mut Vec<String>) {
            match plan {
                LogicalPlan::Join {
                    left,
                    right,
                    join_type: JoinType::Inner,
                    ..
                } => {
                    walk(left, sink);
                    walk(right, sink);
                }
                LogicalPlan::TableScan { table, .. } => sink.push(table.table.clone()),
                other => sink.push(format!("{}", other)),
            }
        }
        walk(plan, &mut leaves);
        leaves
    }

    #[test]
    fn semi_join_uses_the_deepest_qualifying_input() {
        fn join(
            left: LogicalPlan,
            right: LogicalPlan,
            left_key: usize,
            right_key: usize,
        ) -> LogicalPlan {
            let left_schema = left.schema();
            let right_schema = right.schema();
            let condition = eq(
                col_expr(left_key, &left_schema[left_key].name),
                col_expr(left_schema.len() + right_key, &right_schema[right_key].name),
            );
            LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(condition),
                dynamic_filter_ids: vec![],
            }
        }

        fn semi_join_input(plan: &LogicalPlan) -> Option<(&LogicalPlan, usize)> {
            match plan {
                LogicalPlan::SemiJoin {
                    left,
                    left_key: PlanExpr::Column { index, .. },
                    ..
                } => Some((left, *index)),
                LogicalPlan::Join { left, right, .. } => {
                    semi_join_input(left).or_else(|| semi_join_input(right))
                }
                _ => None,
            }
        }

        let mut stats = CatalogStats::new();
        stats.insert(
            TableReference::table("fact"),
            stats_for("fact", 1000, &[("fk", 1000), ("fg", 2)]),
        );
        stats.insert(
            TableReference::table("dim"),
            stats_for("dim", 10, &[("dk", 10)]),
        );
        stats.insert(
            TableReference::table("other"),
            stats_for("other", 100, &[("ok", 2)]),
        );

        // The fact key moves to the ten-row inner join only when partitioned
        // semi joins are enabled. The dim key reaches the dim scan either
        // way. Exercise both settings without reading process-global config.
        for (partitioned, outer_left) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            for (key, inner_index, expected_index, expected_tables) in
                [("fg", 1, 1, vec!["fact", "dim"]), ("dk", 2, 0, vec!["dim"])]
            {
                let inner = join(scan("fact", &["fk", "fg"]), scan("dim", &["dk"]), 0, 0);
                let other = scan("other", &["ok"]);
                let (probe, input_index) = if outer_left {
                    (join(inner, other, 1, 0), inner_index)
                } else {
                    (join(other, inner, 0, 1), 1 + inner_index)
                };
                let schema = probe.schema();
                let original_rows = estimated_cardinality(&probe, &stats);
                let plan = place_semi_join(
                    probe,
                    scan("keys", &["k"]),
                    col_expr(input_index, key),
                    col_expr(0, "k"),
                    None,
                    &stats,
                    partitioned,
                );
                assert_eq!(plan.schema(), schema);
                assert!(indices_consistent(&plan), "{plan}");
                if key == "fg" && !partitioned {
                    assert!(
                        matches!(
                            plan,
                            LogicalPlan::SemiJoin { left_key: PlanExpr::Column { index, .. }, .. }
                            if index == input_index
                        ),
                        "intermediate fallback must be disabled: {plan}"
                    );
                    continue;
                }
                assert!(matches!(plan, LogicalPlan::Join { .. }), "{plan}");
                let (kept, index) = semi_join_input(&plan).expect("semi join");
                assert_eq!(index, expected_index, "{plan}");
                assert!(
                    estimated_cardinality(kept, &stats) < original_rows,
                    "{plan}"
                );
                assert_eq!(
                    collect_join_leaves_left_deep(kept),
                    expected_tables,
                    "{plan}"
                );
            }
        }

        // A blocking build must not create a single-task semi join inside
        // the parallel join pipeline. A qualifying leaf keeps the old
        // placement even when the build is not partitionable.
        let probe = join(
            join(scan("fact", &["fk", "fg"]), scan("dim", &["dk"]), 0, 0),
            scan("other", &["ok"]),
            1,
            0,
        );
        let keys = scan("keys", &["k"]);
        let key_schema = keys.schema();
        assert!(intermediate_semi_join_safe(&probe, &keys, true));
        assert!(!intermediate_semi_join_safe(&probe, &keys, false));
        let filtered_keys = LogicalPlan::Filter {
            input: Box::new(keys.clone()),
            predicate: eq(col_expr(0, "k"), lit(1)),
        };
        assert!(intermediate_semi_join_safe(&probe, &filtered_keys, true));
        for build in [
            LogicalPlan::Aggregate {
                input: Box::new(keys.clone()),
                group_by: vec![col_expr(0, "k")],
                aggr_exprs: vec![],
                schema: key_schema.clone(),
            },
            LogicalPlan::Distinct {
                input: Box::new(keys.clone()),
            },
            LogicalPlan::Limit {
                input: Box::new(keys.clone()),
                limit: Some(5),
                offset: None,
            },
            LogicalPlan::Projection {
                input: Box::new(keys.clone()),
                exprs: vec![col_expr(0, "k")],
                schema: key_schema.clone(),
            },
        ] {
            assert!(!intermediate_semi_join_safe(&probe, &build, true));
            let plan = place_semi_join(
                probe.clone(),
                build.clone(),
                col_expr(1, "fg"),
                col_expr(0, "k"),
                None,
                &stats,
                true,
            );
            let LogicalPlan::SemiJoin {
                left,
                left_key: PlanExpr::Column { index: 1, .. },
                ..
            } = &plan
            else {
                panic!("expected intermediate fallback to be rejected: {plan}");
            };
            assert_eq!(left.to_string(), probe.to_string());
            assert_eq!(plan.schema(), probe.schema());
            assert!(indices_consistent(&plan));
            let leaf = place_semi_join(
                probe.clone(),
                build,
                col_expr(2, "dk"),
                col_expr(0, "k"),
                None,
                &stats,
                true,
            );
            let (kept, index) = semi_join_input(&leaf).expect("leaf semi join");
            assert_eq!(collect_join_leaves_left_deep(kept), ["dim"]);
            assert_eq!(index, 0);
            assert_eq!(leaf.schema(), probe.schema());
            assert!(indices_consistent(&leaf));
        }

        // A rejected path carries the same estimate as the cost model.
        stats.insert(
            TableReference::table("small"),
            stats_for("small", 5, &[("sk", 2)]),
        );
        let probe = join(
            join(scan("fact", &["fk", "fg"]), scan("dim", &["dk"]), 0, 0),
            scan("small", &["sk"]),
            1,
            0,
        );
        match semi_join_path(&probe, 1, "fg", &stats, true) {
            SemiJoinSearch::NotFound(Some(cardinality)) => {
                assert_eq!(cardinality, estimated_cardinality(&probe, &stats));
            }
            _ => panic!("expected a rejected estimate"),
        }
        assert!(matches!(
            semi_join_path(&probe, 1, "fg", &stats, false),
            SemiJoinSearch::NotFound(None)
        ));
    }

    #[test]
    fn semi_join_path_preserves_probe_on_missing_or_nonqualifying_key() {
        let mut stats = CatalogStats::new();
        for (table, key) in [("a", "ak"), ("b", "bk")] {
            stats.insert(
                TableReference::table(table),
                stats_for(table, 10, &[(key, 10)]),
            );
        }
        let probe = LogicalPlan::Join {
            left: Box::new(scan("a", &["ak"])),
            right: Box::new(scan("b", &["bk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "ak"), col_expr(1, "bk"))),
            dynamic_filter_ids: vec![],
        };
        for (index, name) in [(0, "wrong"), (2, "bk")] {
            let mut plan = probe.clone();
            let before = plan.to_string();
            assert!(matches!(
                semi_join_path(&plan, index, name, &stats, true),
                SemiJoinSearch::NotFound(None)
            ));
            assert!(semi_join_destination(
                &mut plan,
                &scan("keys", &["k"]),
                index,
                name,
                &stats,
                true
            )
            .is_none());
            assert_eq!(plan.to_string(), before);
        }
        // Equal cardinalities never qualify, on either side.
        for (index, name) in [(0, "ak"), (1, "bk")] {
            assert!(matches!(semi_join_path(&probe, index, name, &stats, true),
                SemiJoinSearch::NotFound(Some(cardinality)) if cardinality == estimated_cardinality(&probe, &stats)));
            let mut plan = probe.clone();
            assert!(semi_join_destination(
                &mut plan,
                &scan("keys", &["k"]),
                index,
                name,
                &stats,
                true
            )
            .is_none());
            let placed = place_semi_join(
                plan,
                scan("keys", &["k"]),
                col_expr(index, name),
                col_expr(0, "k"),
                None,
                &stats,
                true,
            );
            assert!(
                matches!(placed, LogicalPlan::SemiJoin { left_key: PlanExpr::Column { index: i, .. }, .. } if i == index)
            );
        }
    }

    #[test]
    fn semi_join_fallback_rejects_nonpartitionable_join_subtrees() {
        use crate::analyzer::inner_join_below_left_join::InnerJoinBelowLeftJoin;
        let mut stats = CatalogStats::new();
        for (table, key, rows) in [("fact", "fk", 10), ("dim", "dk", 2), ("other", "ok", 1000)] {
            stats.insert(
                TableReference::table(table),
                stats_for(table, rows, &[(key, rows)]),
            );
        }
        for (kind, condition) in [
            (
                JoinType::Left,
                JoinCondition::On(eq(col_expr(0, "fk"), col_expr(2, "dk"))),
            ),
            (
                JoinType::Inner,
                JoinCondition::On(and(
                    eq(col_expr(0, "fk"), col_expr(2, "dk")),
                    eq(col_expr(1, "fg"), col_expr(3, "dg")),
                )),
            ),
            (
                JoinType::Inner,
                JoinCondition::On(eq(
                    PlanExpr::BinaryOp {
                        left: Box::new(col_expr(0, "fk")),
                        op: BinaryOp::Plus,
                        right: Box::new(lit(1)),
                        span: None,
                    },
                    col_expr(2, "dk"),
                )),
            ),
            (JoinType::Cross, JoinCondition::None),
        ] {
            let inner = LogicalPlan::Join {
                left: Box::new(scan("fact", &["fk", "fg"])),
                right: Box::new(scan("dim", &["dk", "dg"])),
                join_type: kind,
                condition,
                dynamic_filter_ids: vec![],
            };
            assert!(matches!(
                semi_join_path(&inner, 0, "fk", &stats, true),
                SemiJoinSearch::NotFound(None)
            ));
            for on_left in [true, false] {
                let (left, right, fact_index, other_index) = if on_left {
                    (inner.clone(), scan("other", &["ok"]), 0, 4)
                } else {
                    (scan("other", &["ok"]), inner.clone(), 1, 0)
                };
                let probe = LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    join_type: JoinType::Inner,
                    condition: JoinCondition::On(eq(
                        col_expr(fact_index, "fk"),
                        col_expr(other_index, "ok"),
                    )),
                    dynamic_filter_ids: vec![],
                };
                let schema = probe.schema();
                let plan = place_semi_join(
                    probe,
                    scan("keys", &["k"]),
                    col_expr(fact_index, "fk"),
                    col_expr(0, "k"),
                    None,
                    &stats,
                    true,
                );
                assert_eq!(plan.schema(), schema);
                assert!(indices_consistent(&plan), "{plan}");
                let LogicalPlan::SemiJoin {
                    left,
                    left_key: PlanExpr::Column { index, name, .. },
                    ..
                } = &plan
                else {
                    panic!("expected semi join above the whole probe: {plan}");
                };
                assert_eq!(*index, fact_index);
                assert_eq!(name, "fk");
                assert!(matches!(
                    left.as_ref(),
                    LogicalPlan::Join {
                        join_type: JoinType::Inner,
                        ..
                    }
                ));
                // With the SemiJoin above the pipeline, the subsequent pass
                // may still move an inner join below the preserved LEFT JOIN.
                let optimized = InnerJoinBelowLeftJoin::new()
                    .analyze(plan, &mut AnalyzerContext::new())
                    .unwrap();
                assert_eq!(optimized.schema(), schema);
                assert!(indices_consistent(&optimized), "{optimized}");
                if kind == JoinType::Left {
                    let LogicalPlan::SemiJoin { left, .. } = &optimized else {
                        panic!("expected semi join")
                    };
                    let left_join = match left.as_ref() {
                        LogicalPlan::Projection { input, .. } => input.as_ref(),
                        other => other,
                    };
                    assert!(
                        matches!(
                            left_join,
                            LogicalPlan::Join { join_type: JoinType::Left, left, .. }
                            if matches!(left.as_ref(), LogicalPlan::Join { join_type: JoinType::Inner, .. })
                        ),
                        "expected the inner join below the LEFT JOIN: {optimized}"
                    );
                }
            }
        }
    }

    // -- No-op cases ---------------------------------------------------

    #[test]
    fn noop_for_single_table_scan() {
        let plan = scan("t", &["id"]);
        let before = plan.to_string();
        let mut ctx = AnalyzerContext::new();
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        assert_eq!(after.to_string(), before);
    }

    #[test]
    fn noop_for_only_outer_joins() {
        let plan = LogicalPlan::Join {
            left: Box::new(scan("a", &["k"])),
            right: Box::new(scan("b", &["k2"])),
            join_type: JoinType::Left,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(0, "k2"))),
            dynamic_filter_ids: Vec::new(),
        };
        let before = plan.to_string();
        let mut ctx = AnalyzerContext::new();
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        assert_eq!(after.to_string(), before);
    }

    #[test]
    fn noop_when_no_reorder_hint_present() {
        // big ⋈ small with stats — if reordered, smallest would move to
        // outer. With the hint, original SQL order is preserved.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("big"),
            stats_for("big", 6_000_000, &[("k", 1_500_000)]),
        );
        catalog_stats.insert(
            TableReference::table("small"),
            stats_for("small", 25, &[("k", 25)]),
        );

        let plan = LogicalPlan::Join {
            left: Box::new(scan("big", &["k"])),
            right: Box::new(scan("small", &["k"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(1, "k"))),
            dynamic_filter_ids: Vec::new(),
        };
        let before = plan.to_string();
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        ctx.hints.insert(Hint::NoReorder);
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        assert_eq!(after.to_string(), before);
    }

    // -- Two-way reorder ---------------------------------------------

    #[test]
    fn reorders_two_way_to_put_smaller_on_build() {
        // HashJoinExec uses RIGHT as the build side, so the smaller
        // table should land on the RIGHT (build) to keep the hash
        // table small and let the larger probe side parallelise.
        // Original SQL order: big ⋈ small (big on left). That's
        // already optimal — JoinReorder should keep it (or reach the
        // same shape).
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("big"),
            stats_for("big", 6_000_000, &[("kb", 1_500_000)]),
        );
        catalog_stats.insert(
            TableReference::table("small"),
            stats_for("small", 25, &[("ks", 25)]),
        );

        let plan = LogicalPlan::Join {
            left: Box::new(scan("big", &["kb"])),
            right: Box::new(scan("small", &["ks"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "kb"), col_expr(1, "ks"))),
            dynamic_filter_ids: Vec::new(),
        };
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();

        let leaves = collect_join_leaves_left_deep(&after);
        assert_eq!(leaves, vec!["big".to_string(), "small".to_string()]);
    }

    // -- Three-way reorder (TPC-H style) ----------------------------

    #[test]
    fn reorders_three_way_puts_smaller_on_build() {
        // big ⋈ medium ⋈ small with sizes 6M / 200K / 25.
        // Build is RIGHT — smaller tables should land on RIGHT (build)
        // and the biggest on LEFT (probe-parallel). Selinger DP picks
        // [big, medium, small] (read left-to-right: big LEFT, then
        // medium RIGHT/build at inner level, then small RIGHT/build
        // at outer level).
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("big"),
            stats_for("big", 6_000_000, &[("k", 1_500_000)]),
        );
        catalog_stats.insert(
            TableReference::table("medium"),
            stats_for("medium", 200_000, &[("k", 200_000)]),
        );
        catalog_stats.insert(
            TableReference::table("small"),
            stats_for("small", 25, &[("k", 25)]),
        );

        // Original: ((big ⋈ medium) ⋈ small) with conditions:
        //   big.k = medium.k AND medium.k = small.k
        let big_med = LogicalPlan::Join {
            left: Box::new(scan("big", &["bigk"])),
            right: Box::new(scan("medium", &["medk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "bigk"), col_expr(1, "medk"))),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = LogicalPlan::Join {
            left: Box::new(big_med),
            right: Box::new(scan("small", &["smallk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(1, "medk"), col_expr(2, "smallk"))),
            dynamic_filter_ids: Vec::new(),
        };

        // The parallelism this test always ran with on CI (4-core runners):
        // before #442 it came from the host, and at 2 the model puts `big`
        // on the build side.
        let catalog_stats = catalog_stats.with_parallelism(4);
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();

        let leaves = collect_join_leaves_left_deep(&after);
        assert!(
            leaves.first().map(|s| s == "big").unwrap_or(false),
            "expected 'big' to be the leftmost leaf (probe-parallel), got {:?}",
            leaves
        );
    }

    // -- Self-join chain (q08-shape) — build-side robustness --------
    //
    // planner-build-side-selection task 1.1. Before §2, q08 built the 90M
    // lineitem side and probed 20K part because JoinReorder bailed on the
    // `nation n1 / nation n2` self-join's duplicate leaf column names and
    // kept the SQL order. Leaf-origin tracking now reorders self-joins, so
    // the big fact MUST land on the LEFT (probe) spine, not be built.

    #[test]
    fn reorders_self_join_chain_puts_fact_on_probe_spine() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("lineitem"),
            stats_for("lineitem", 6_000_000, &[("l_nk", 1_000)]),
        );
        catalog_stats.insert(
            TableReference::table("nation"),
            stats_for("nation", 25, &[("n_nk", 25), ("n_rk", 5)]),
        );

        // Original SQL order: ((nation_n1 ⋈ nation_n2) ⋈ lineitem) with
        //   n1.n_rk = n2.n_rk  AND  n2.n_nk = lineitem.l_nk
        // lineitem is the OUTER RIGHT child = BUILT (the 90M-class bug).
        // The two `nation` scans share column names; leaf-origin tracking
        // disambiguates them and reorders so lineitem lands on the probe spine.
        let n1_n2 = LogicalPlan::Join {
            left: Box::new(scan("nation", &["n_rk", "n_nk"])),
            right: Box::new(scan("nation", &["n_rk", "n_nk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "n_rk"), col_expr(2, "n_rk"))),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = LogicalPlan::Join {
            left: Box::new(n1_n2),
            right: Box::new(scan("lineitem", &["l_nk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(3, "n_nk"), col_expr(4, "l_nk"))),
            dynamic_filter_ids: Vec::new(),
        };

        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();

        let leaves = collect_join_leaves_left_deep(&after);
        assert_eq!(
            leaves.first().map(String::as_str),
            Some("lineitem"),
            "fact (lineitem, 6M) must be on the probe spine, not built; got {:?}",
            leaves
        );
    }

    // planner-build-side-selection task 1.2 — q18 RowConverter guard.
    // The F-Perf-RN revert was caused by reordered self-join column
    // indices pointing at the WRONG leaf's column (a RowConverter index
    // mismatch at runtime). This guard asserts, at unit-test time, that
    // every join-condition `Column { index, name }` in a reordered
    // self-join plan resolves to a column with the SAME name in that
    // join's combined left++right schema. Passes trivially today (the
    // chain bails, indices unchanged); MUST stay green once leaf-origin
    // tracking makes the reorder actually rebuild self-join indices.

    fn assert_join_column_indices_consistent(plan: &LogicalPlan) {
        fn visit_cols<'a>(expr: &'a PlanExpr, out: &mut Vec<(usize, &'a str)>) {
            match expr {
                PlanExpr::Column { index, name, .. } => out.push((*index, name.as_str())),
                PlanExpr::BinaryOp { left, right, .. } => {
                    visit_cols(left, out);
                    visit_cols(right, out);
                }
                PlanExpr::UnaryOp { expr, .. }
                | PlanExpr::IsNull { expr, .. }
                | PlanExpr::IsNotNull { expr, .. }
                | PlanExpr::Cast { expr, .. } => visit_cols(expr, out),
                _ => {}
            }
        }
        if let LogicalPlan::Join {
            left,
            right,
            condition: JoinCondition::On(expr),
            ..
        } = plan
        {
            let mut combined = left.schema();
            combined.extend(right.schema());
            let mut cols = Vec::new();
            visit_cols(expr, &mut cols);
            for (idx, name) in cols {
                assert!(
                    idx < combined.len(),
                    "join column index {idx} out of bounds (schema len {})",
                    combined.len()
                );
                assert_eq!(
                    combined[idx].name, name,
                    "join column index {idx} resolves to {:?}, expected {:?} (RowConverter mismatch class)",
                    combined[idx].name, name
                );
            }
            assert_join_column_indices_consistent(left);
            assert_join_column_indices_consistent(right);
        }
    }

    #[test]
    fn self_join_reorder_keeps_column_indices_consistent() {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("lineitem"),
            stats_for("lineitem", 6_000_000, &[("l_nk", 1_000)]),
        );
        catalog_stats.insert(
            TableReference::table("nation"),
            stats_for("nation", 25, &[("n_nk", 25), ("n_rk", 5)]),
        );
        let n1_n2 = LogicalPlan::Join {
            left: Box::new(scan("nation", &["n_rk", "n_nk"])),
            right: Box::new(scan("nation", &["n_rk", "n_nk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "n_rk"), col_expr(2, "n_rk"))),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = LogicalPlan::Join {
            left: Box::new(n1_n2),
            right: Box::new(scan("lineitem", &["l_nk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(3, "n_nk"), col_expr(4, "l_nk"))),
            dynamic_filter_ids: Vec::new(),
        };
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        // Whether or not the chain was reordered, every join-condition
        // column index must resolve to the correctly-named column.
        assert_join_column_indices_consistent(&after);
    }

    // -- Greedy fallback ---------------------------------------------
    //
    // greedy_order fires when leaves.len() > dp_max_tables (default 8)
    // OR when selinger_order returns None (no connected ordering). The
    // critical correctness property: for one big fact + many small
    // dims, the fact must end up on the LEFT (probe-parallel), because
    // hash join builds the RIGHT side and a 6M-row build is the
    // textbook wrong-side bug.

    #[test]
    fn greedy_puts_fact_on_left_for_fact_plus_many_dims() {
        // 9 leaves: 1 fact (6M) + 8 dims (each ≤ 1k). All dims join to
        // fact via a shared fact column `fact.fk{i}`. With >8 leaves
        // greedy fires.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("fact"),
            stats_for(
                "fact",
                6_000_000,
                &[
                    ("fk0", 1_000),
                    ("fk1", 1_000),
                    ("fk2", 1_000),
                    ("fk3", 1_000),
                    ("fk4", 1_000),
                    ("fk5", 1_000),
                    ("fk6", 1_000),
                    ("fk7", 1_000),
                ],
            ),
        );
        let dim_sizes = [25u64, 50, 100, 200, 400, 600, 800, 1000];
        let mut leaves: Vec<LogicalPlan> = Vec::new();
        leaves.push(scan(
            "fact",
            &["fk0", "fk1", "fk2", "fk3", "fk4", "fk5", "fk6", "fk7"],
        ));
        for (i, sz) in dim_sizes.iter().enumerate() {
            let name = format!("d{i}");
            let col = format!("d{i}k");
            catalog_stats.insert(
                TableReference::table(&name),
                stats_for(&name, *sz, &[(&col, *sz)]),
            );
            leaves.push(scan(&name, &[&col]));
        }

        // Edges connecting fact.fk_i = d_i.d_i_k. The leaf-owner
        // resolver inside emit_left_deep matches by column NAME
        // (e.g. "fk3", "d3k") which are globally unique here.
        let edges: Vec<PlanExpr> = (0..8)
            .map(|i| {
                eq(
                    col_expr(0, &format!("fk{i}")),
                    col_expr(i + 1, &format!("d{i}k")),
                )
            })
            .collect();

        let stats = std::sync::Arc::new(catalog_stats);
        let order = greedy_order(&leaves, &edges, &stats);

        // 'fact' is leaves[0]. The pre-fix greedy_order picked the
        // smallest leaf first (d0, 25 rows) and put 'fact' last — i.e.
        // on the outermost RIGHT (build side, 6M row hash table). The
        // selinger_cost-driven greedy must instead push 'fact' to the
        // LEFTMOST position so it ends up probing parallel-wise.
        assert_eq!(
            order[0], 0,
            "greedy_order must anchor with 'fact' (idx=0) on the LEFT; \
             got order = {order:?} (leaf names: fact, d0..d7)"
        );
    }

    /// A snowflake chain of 10 leaves (more than `dp_max_tables`, so greedy
    /// orders it): a fact joined to seven small dimensions and to a smaller
    /// hub, and a one-row table that joins only the hub. Edges carry chain-wide column
    /// indices for the leaf order given by `names`.
    fn snowflake(names: &[&str]) -> (Vec<LogicalPlan>, Vec<PlanExpr>, CatalogStats) {
        let columns = |name: &str| -> Vec<String> {
            match name {
                "fact" => (0..8).map(|i| format!("fk{i}")).collect(),
                "hub" => vec!["hk".to_string(), "tk".to_string()],
                "tiny" => vec!["tk2".to_string()],
                dim => vec![format!("{dim}k")],
            }
        };
        let mut leaves = Vec::new();
        let mut index = HashMap::new();
        let mut offset = 0;
        for name in names {
            let cols = columns(name);
            for (pos, col) in cols.iter().enumerate() {
                index.insert(col.clone(), offset + pos);
            }
            offset += cols.len();
            let refs: Vec<&str> = cols.iter().map(String::as_str).collect();
            leaves.push(scan(name, &refs));
        }
        let column = |name: &str| col_expr(index[name], name);
        let mut edges: Vec<PlanExpr> = (0..7)
            .map(|i| eq(column(&format!("fk{i}")), column(&format!("d{i}k"))))
            .collect();
        edges.push(eq(column("fk7"), column("hk")));
        edges.push(eq(column("tk"), column("tk2")));

        let mut stats = CatalogStats::new();
        let fact_ndvs: Vec<(String, u64)> = (0..8)
            .map(|i| (format!("fk{i}"), if i == 7 { 500 } else { 1_000 }))
            .collect();
        let fact_ndvs: Vec<(&str, u64)> = fact_ndvs.iter().map(|(c, n)| (c.as_str(), *n)).collect();
        stats.insert(
            TableReference::table("fact"),
            stats_for("fact", 1_000_000, &fact_ndvs),
        );
        for i in 0..7 {
            let name = format!("d{i}");
            let col = format!("d{i}k");
            stats.insert(
                TableReference::table(&name),
                stats_for(&name, 1_000, &[(&col, 1_000)]),
            );
        }
        stats.insert(
            TableReference::table("hub"),
            stats_for("hub", 500, &[("hk", 500), ("tk", 100)]),
        );
        stats.insert(
            TableReference::table("tiny"),
            stats_for("tiny", 1, &[("tk2", 1)]),
        );
        (leaves, edges, stats)
    }

    const SNOWFLAKE: [&str; 10] = [
        "fact", "d0", "d1", "d2", "d3", "d4", "d5", "d6", "hub", "tiny",
    ];

    fn assert_each_step_joins_the_prefix(
        leaves: &[LogicalPlan],
        edges: &[PlanExpr],
        order: &[usize],
    ) {
        let widths = leaf_widths(leaves);
        let orig_off = cumulative_offsets(&widths);
        let edge_refs: Vec<Vec<usize>> = edges
            .iter()
            .map(|edge| leaves_referenced_by_index(edge, &orig_off, &widths))
            .collect();
        let names: Vec<String> = order
            .iter()
            .map(|&i| leaf_table_label(&leaves[i]))
            .collect();
        for step in 1..order.len() {
            assert!(
                connected_to_prefix(&edge_refs, &order[..step], order[step]),
                "step {step} joins {} with no edge to the tables before it; order = {names:?}",
                names[step]
            );
        }
        assert!(
            emit_left_deep(leaves, edges, order).is_some(),
            "the chosen order cannot be emitted; order = {names:?}"
        );
    }

    #[test]
    fn greedy_extends_the_prefix_only_with_a_joined_table() {
        // `tiny` (1 row) joins only `hub`. Before `hub` is in the prefix,
        // putting `tiny` next would be a cross join; the order must not do
        // that while a joined table is available, or the whole chain fails
        // to emit and is left in its written order.
        let (leaves, edges, stats) = snowflake(&SNOWFLAKE);
        let order = greedy_order(&leaves, &edges, &stats);
        assert_each_step_joins_the_prefix(&leaves, &edges, &order);
    }

    #[test]
    fn greedy_extends_the_prefix_only_with_a_joined_table_in_reverse_order() {
        let reversed: Vec<&str> = SNOWFLAKE.iter().rev().copied().collect();
        let (leaves, edges, stats) = snowflake(&reversed);
        let order = greedy_order(&leaves, &edges, &stats);
        assert_each_step_joins_the_prefix(&leaves, &edges, &order);
    }

    #[test]
    fn greedy_still_orders_a_table_that_joins_nothing() {
        // A table with no edge at all (a written cross join) can only be
        // appended; greedy must still return every leaf exactly once. Such an
        // order leaves a step without a predicate, so it cannot be emitted
        // and the chain keeps its written order.
        let (mut leaves, edges, mut stats) = snowflake(&SNOWFLAKE);
        leaves.push(scan("lonely", &["lk"]));
        stats.insert(
            TableReference::table("lonely"),
            stats_for("lonely", 10, &[("lk", 10)]),
        );
        let order = greedy_order(&leaves, &edges, &stats);
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(
            sorted,
            (0..leaves.len()).collect::<Vec<_>>(),
            "order = {order:?}"
        );
        assert_eq!(order[0], 0, "the fact stays the anchor; order = {order:?}");
    }

    /// The snowflake plus a one-row `pair` whose only edge reads three
    /// tables: `fact.fk0 = hub.hk + pair.pk`.
    fn snowflake_with_three_table_edge() -> (Vec<LogicalPlan>, Vec<PlanExpr>, CatalogStats) {
        let (mut leaves, mut edges, mut stats) = snowflake(&SNOWFLAKE);
        let width: usize = leaves.iter().map(|leaf| leaf.schema().len()).sum();
        let hk = leaves[..8].iter().map(|leaf| leaf.schema().len()).sum();
        leaves.push(scan("pair", &["pk"]));
        stats.insert(
            TableReference::table("pair"),
            stats_for("pair", 1, &[("pk", 1)]),
        );
        let sum = PlanExpr::BinaryOp {
            left: Box::new(col_expr(hk, "hk")),
            op: BinaryOp::Plus,
            right: Box::new(col_expr(width, "pk")),
            span: None,
        };
        edges.push(eq(col_expr(0, "fk0"), sum));
        (leaves, edges, stats)
    }

    #[test]
    fn greedy_places_a_three_table_edge_only_once_its_other_tables_are_placed() {
        // `pair` touches the fact through `fact.fk0 = hub.hk + pair.pk`,
        // but that edge attaches only once `hub` is placed too. Placing
        // the one-row `pair` right after the fact leaves that step with
        // no predicate, so the full order cannot be emitted and the chain
        // keeps its written order.
        let (leaves, edges, stats) = snowflake_with_three_table_edge();
        let order = greedy_order(&leaves, &edges, &stats);
        let names: Vec<String> = order
            .iter()
            .map(|&i| leaf_table_label(&leaves[i]))
            .collect();
        let pair = names.iter().position(|t| t == "pair").unwrap();
        let hub = names.iter().position(|t| t == "hub").unwrap();
        assert!(pair > hub, "pair needs hub placed first; order = {names:?}");
        assert_each_step_joins_the_prefix(&leaves, &edges, &order);
    }

    #[test]
    fn a_snowflake_chain_is_reordered_as_one_chain() {
        // Written order: fact, d0..d6, hub, tiny, each joined on its edge.
        // When the whole chain cannot be emitted, the reorder falls back to
        // the children and leaves the top join (`tiny`) last, above the
        // rest; the one-row `tiny` should instead be joined right after
        // `hub`, before the remaining dimensions where possible.
        let (leaves, edges, stats) = snowflake(&SNOWFLAKE);
        let mut plan = leaves[0].clone();
        for (step, leaf) in leaves.iter().enumerate().skip(1) {
            let edge = edges[step - 1].clone();
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(leaf.clone()),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(edge),
                dynamic_filter_ids: Vec::new(),
            };
        }
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        let spine = collect_join_leaves_left_deep(&after);
        assert_eq!(spine.len(), 10, "spine = {spine:?}");
        assert_eq!(spine[0], "fact", "spine = {spine:?}");
        let hub = spine.iter().position(|t| t == "hub").unwrap();
        let tiny = spine.iter().position(|t| t == "tiny").unwrap();
        assert!(tiny > hub, "tiny joins only hub; spine = {spine:?}");
        assert_ne!(
            tiny,
            spine.len() - 1,
            "the chain was not reordered as a whole; spine = {spine:?}"
        );
        assert_join_column_indices_consistent(&after);
    }

    #[test]
    fn a_chain_past_the_limit_is_reordered_in_its_lower_part() {
        // Each table joins the one before it. The large one is inside the
        // part that is reordered, which puts it first.
        let tables = MAX_REORDERED_LEAVES + 50;
        let large = MAX_REORDERED_LEAVES - 5;
        let name = |i: usize| format!("t{i}");
        let mut stats = CatalogStats::new();
        for i in 0..tables {
            let rows = if i == large { 1_000_000 } else { 10 };
            stats.insert(
                TableReference::table(name(i)),
                stats_for(&name(i), rows, &[("k", 10)]),
            );
        }
        let mut plan = scan(&name(0), &["k"]);
        for i in 1..tables {
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(scan(&name(i), &["k"])),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(eq(col_expr(i - 1, "k"), col_expr(i, "k"))),
                dynamic_filter_ids: Vec::new(),
            };
        }
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(stats));
        with_planning_stack(|| {
            let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
            let spine = collect_join_leaves_left_deep(&after);
            assert_eq!(spine.len(), tables);
            assert_eq!(spine[0], name(large));
            let mut lower = spine[..MAX_REORDERED_LEAVES].to_vec();
            lower.sort();
            let mut expected: Vec<String> = (0..MAX_REORDERED_LEAVES).map(name).collect();
            expected.sort();
            assert_eq!(lower, expected);
            let upper: Vec<String> = (MAX_REORDERED_LEAVES..tables).map(name).collect();
            assert_eq!(spine[MAX_REORDERED_LEAVES..], upper);
            assert_join_column_indices_consistent(&after);
        });
    }

    // -- Robustness ---------------------------------------------------

    #[test]
    fn noop_when_no_stats_available() {
        // With no statistics, every leaf has the same default size and
        // the greedy algorithm could pick any permutation. Verify that
        // the rewrite either preserves the plan or produces an
        // equivalent plan that the cost model rates no worse.
        let plan = LogicalPlan::Join {
            left: Box::new(scan("a", &["k"])),
            right: Box::new(scan("b", &["k2"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "k"), col_expr(0, "k2"))),
            dynamic_filter_ids: Vec::new(),
        };
        let mut ctx = AnalyzerContext::new();
        // Should not panic, and should remain a valid plan.
        let after = JoinReorder::new().analyze(plan.clone(), &mut ctx).unwrap();
        assert!(matches!(after, LogicalPlan::Join { .. }));
    }

    #[test]
    fn pass_recurses_into_scalar_subquery() {
        // Outer plan is unreorderable (single scan), but the subplan
        // inside a ScalarSubquery is a reorderable inner-join chain. Verify
        // it gets reordered.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("big"),
            stats_for("big", 6_000_000, &[("kb", 1_500_000)]),
        );
        catalog_stats.insert(
            TableReference::table("small"),
            stats_for("small", 25, &[("ks", 25)]),
        );
        let subplan = LogicalPlan::Join {
            left: Box::new(scan("big", &["kb"])),
            right: Box::new(scan("small", &["ks"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "kb"), col_expr(1, "ks"))),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = LogicalPlan::ScalarSubquery {
            subplan: Box::new(subplan),
        };
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        if let LogicalPlan::ScalarSubquery { subplan } = after {
            let leaves = collect_join_leaves_left_deep(&subplan);
            // Bigger on LEFT (probe), smaller on RIGHT (build).
            assert_eq!(leaves, vec!["big".to_string(), "small".to_string()]);
        } else {
            panic!("expected ScalarSubquery, got {:?}", after);
        }
    }

    #[test]
    fn handles_split_and_condition() {
        // Single Join with `a.k = b.k AND a.k > 0` — the AND-atom split
        // helper should still recognize the equi-key.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("a"),
            stats_for("a", 1000, &[("ak", 1000)]),
        );
        catalog_stats.insert(
            TableReference::table("b"),
            stats_for("b", 10, &[("bk", 10)]),
        );
        let plan = LogicalPlan::Join {
            left: Box::new(scan("a", &["ak"])),
            right: Box::new(scan("b", &["bk"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(and(
                eq(col_expr(0, "ak"), col_expr(1, "bk")),
                PlanExpr::BinaryOp {
                    left: Box::new(col_expr(0, "ak")),
                    op: BinaryOp::Gt,
                    right: Box::new(lit(0)),
                    span: None,
                },
            )),
            dynamic_filter_ids: Vec::new(),
        };
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        // Build is RIGHT; smaller (b) lands on the RIGHT, bigger (a)
        // on the LEFT (probe-parallel).
        let leaves = collect_join_leaves_left_deep(&after);
        assert_eq!(leaves, vec!["a".to_string(), "b".to_string()]);
    }

    /// Repros TPC-H Q16's pattern: Filter above a swapped Join.
    /// Verifies that the Filter's predicate columns are correctly
    /// re-indexed after the join is reordered.
    #[test]
    fn filter_above_swapped_join_has_correct_column_indices() {
        // Mimic: Filter [p_brand != 'X' AND p_type NOT LIKE 'Y']
        //          Join (partsupp INNER JOIN part) ON p_partkey = ps_partkey
        // partsupp: ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment (5 cols)
        // part: p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment (9 cols)
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("partsupp"),
            stats_for(
                "partsupp",
                800_000,
                &[("ps_partkey", 200_000), ("ps_suppkey", 10_000)],
            ),
        );
        catalog_stats.insert(
            TableReference::table("part"),
            stats_for(
                "part",
                200_000,
                &[("p_partkey", 200_000), ("p_brand", 25), ("p_type", 150)],
            ),
        );

        let partsupp = LogicalPlan::TableScan {
            table: TableReference::table("partsupp"),
            schema: vec![
                col_info("ps_partkey"),
                col_info("ps_suppkey"),
                col_info("ps_availqty"),
                col_info("ps_supplycost"),
                col_info("ps_comment"),
            ],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };
        let part = LogicalPlan::TableScan {
            table: TableReference::table("part"),
            schema: vec![
                col_info("p_partkey"),
                col_info("p_name"),
                col_info("p_mfgr"),
                col_info("p_brand"),
                col_info("p_type"),
                col_info("p_size"),
                col_info("p_container"),
                col_info("p_retailprice"),
                col_info("p_comment"),
            ],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        };

        // Original schema: partsupp ++ part = 5 + 9 = 14 cols
        //   p_partkey at idx 5, p_brand at idx 8, p_type at idx 9
        //   ps_partkey at idx 0
        let join = LogicalPlan::Join {
            left: Box::new(partsupp),
            right: Box::new(part),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(5, "p_partkey"), col_expr(0, "ps_partkey"))),
            dynamic_filter_ids: Vec::new(),
        };

        // Filter has predicates referencing p_brand (idx 8) and p_type (idx 9)
        // in the ORIGINAL schema.
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(col_expr(8, "p_brand")),
                    op: BinaryOp::NotEq,
                    right: Box::new(PlanExpr::Literal {
                        value: arneb_common::types::ScalarValue::Utf8("Brand#45".to_string()),
                        span: None,
                    }),
                    span: None,
                }),
                op: BinaryOp::And,
                right: Box::new(col_expr(9, "p_type")),
                span: None,
            },
        };

        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(filter, &mut ctx).unwrap();

        // Build = RIGHT, so the smaller side (part, 200K) lands on the
        // RIGHT and the bigger side (partsupp, 800K) stays on the LEFT.
        // Schema stays the same as input: partsupp ++ part = 5 + 9 = 14 cols.
        //   ps_partkey at 0, p_partkey at 5, p_brand at 8, p_type at 9.
        match &after {
            LogicalPlan::Filter { input, predicate } => {
                // Confirm the join: partsupp on LEFT, part on RIGHT.
                if let LogicalPlan::Join { left, right, .. } = input.as_ref() {
                    if let LogicalPlan::TableScan { table, .. } = left.as_ref() {
                        assert_eq!(
                            table.table, "partsupp",
                            "expected partsupp on LEFT (build is RIGHT — smaller part goes right)"
                        );
                    } else {
                        panic!("expected TableScan on left, got {:?}", left);
                    }
                    if let LogicalPlan::TableScan { table, .. } = right.as_ref() {
                        assert_eq!(table.table, "part", "expected part on RIGHT");
                    } else {
                        panic!("expected TableScan on right, got {:?}", right);
                    }
                } else {
                    panic!("expected Join below Filter, got {:?}", input);
                }

                // Filter predicate's column indices unchanged because
                // the schema layout (partsupp ++ part) wasn't swapped.
                let mut found = std::collections::HashMap::new();
                fn walk(e: &PlanExpr, out: &mut std::collections::HashMap<String, usize>) {
                    match e {
                        PlanExpr::Column { name, index, .. } => {
                            out.insert(name.clone(), *index);
                        }
                        PlanExpr::BinaryOp { left, right, .. } => {
                            walk(left, out);
                            walk(right, out);
                        }
                        _ => {}
                    }
                }
                walk(predicate, &mut found);
                assert_eq!(
                    found.get("p_brand"),
                    Some(&8),
                    "p_brand should be at index 8 in partsupp ++ part schema, got {:?}",
                    found
                );
                assert_eq!(
                    found.get("p_type"),
                    Some(&9),
                    "p_type should be at index 9 in partsupp ++ part schema, got {:?}",
                    found
                );
            }
            _ => panic!("expected Filter, got {:?}", after),
        }
    }

    #[test]
    fn rebuild_indices_preserves_column_resolution() {
        // Build is RIGHT — Selinger keeps big on LEFT (probe-parallel)
        // and small on RIGHT (small build). Original was big.kb on
        // left (idx 0) and small.ks on right (idx 1). After reorder,
        // shape is unchanged → kb at 0, ks at 1.
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("big"),
            stats_for("big", 6_000_000, &[("kb", 1_500_000)]),
        );
        catalog_stats.insert(
            TableReference::table("small"),
            stats_for("small", 25, &[("ks", 25)]),
        );
        let plan = LogicalPlan::Join {
            left: Box::new(scan("big", &["kb"])),
            right: Box::new(scan("small", &["ks"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(eq(col_expr(0, "kb"), col_expr(1, "ks"))),
            dynamic_filter_ids: Vec::new(),
        };
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats));
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();

        if let LogicalPlan::Join { condition, .. } = after {
            if let JoinCondition::On(expr) = condition {
                let mut indices: Vec<(String, usize)> = Vec::new();
                fn collect(e: &PlanExpr, sink: &mut Vec<(String, usize)>) {
                    match e {
                        PlanExpr::Column { name, index, .. } => sink.push((name.clone(), *index)),
                        PlanExpr::BinaryOp { left, right, .. } => {
                            collect(left, sink);
                            collect(right, sink);
                        }
                        _ => {}
                    }
                }
                collect(&expr, &mut indices);
                // kb is in left side (idx 0); ks is in right side (idx 1).
                let ks = indices.iter().find(|(n, _)| n == "ks").unwrap();
                let kb = indices.iter().find(|(n, _)| n == "kb").unwrap();
                assert_eq!(kb.1, 0);
                assert_eq!(ks.1, 1);
            } else {
                panic!("expected ON condition");
            }
        } else {
            panic!("expected Join");
        }
    }

    // -- Chains cut by a Filter over an inner join (TPC-DS q72) -----------
    //
    // A pushed-down cross-table predicate (q72's `inv_quantity_on_hand <
    // cs_quantity`) leaves `Filter(fact_a ⋈ fact_b)` inside the chain. The
    // reorderer must still be able to join a selective dimension to fact_a
    // before the many-to-many fact_a ⋈ fact_b, and must keep every
    // predicate exactly once.

    fn gt(left: PlanExpr, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::Gt,
            right: Box::new(right),
            span: None,
        }
    }

    fn inner(left: LogicalPlan, right: LogicalPlan, on: PlanExpr) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(on),
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    fn analyze_join_reorder_case(
        reorder: JoinReorder,
        plan: LogicalPlan,
        stats: CatalogStats,
        scan_filter: bool,
    ) -> LogicalPlan {
        struct RestoreScanFilter(Option<bool>);

        impl Drop for RestoreScanFilter {
            fn drop(&mut self) {
                TEST_SCAN_FILTER.set(self.0);
            }
        }

        let _restore = RestoreScanFilter(TEST_SCAN_FILTER.replace(Some(scan_filter)));
        let mut ctx = AnalyzerContext::with_stats(std::sync::Arc::new(stats));
        reorder.analyze(plan, &mut ctx).unwrap()
    }

    fn q05_chain(region_count: u64) -> (LogicalPlan, CatalogStats) {
        let order_date = col_expr(2, "o_orderdate");
        let date_bound = |op, days| PlanExpr::BinaryOp {
            left: Box::new(order_date.clone()),
            op,
            right: Box::new(lit(days)),
            span: None,
        };
        let leaves = [
            scan("customer", &["c_custkey"]),
            filter(
                scan("orders", &["o_custkey", "o_orderkey", "o_orderdate"]),
                and(
                    date_bound(BinaryOp::GtEq, 8766),
                    date_bound(BinaryOp::Lt, 9131),
                ),
            ),
            scan("lineitem", &["l_orderkey", "l_suppkey"]),
            scan("supplier", &["s_suppkey", "s_nationkey"]),
            scan("nation", &["n_nationkey", "n_regionkey"]),
            filter(
                scan("region", &["r_regionkey", "r_name"]),
                eq(col_expr(1, "r_name"), lit(1)),
            ),
        ];
        let edges = [
            eq(col_expr(0, "c_custkey"), col_expr(1, "o_custkey")),
            eq(col_expr(4, "l_orderkey"), col_expr(2, "o_orderkey")),
            eq(col_expr(5, "l_suppkey"), col_expr(6, "s_suppkey")),
            eq(col_expr(7, "s_nationkey"), col_expr(8, "n_nationkey")),
            eq(col_expr(9, "n_regionkey"), col_expr(10, "r_regionkey")),
        ];
        let mut stats = CatalogStats::new();
        for (table, rows) in [
            ("customer", 1_500_000),
            ("orders", 15_000_000),
            ("lineitem", 59_986_052),
            ("supplier", 100_000),
            ("nation", 25),
        ] {
            stats.insert(TableReference::table(table), stats_for(table, rows, &[]));
        }
        stats.insert(
            TableReference::table("region"),
            stats_for("region", region_count, &[("r_name", region_count)]),
        );
        let plan = emit_left_deep(&leaves, &edges, &[0, 1, 2, 3, 4, 5]).unwrap();
        (plan, stats)
    }

    #[test]
    fn q05_keeps_fact_on_probe_when_the_selective_chain_builds_it_at_higher_cost() {
        let (plan, stats) = q05_chain(5);
        let after = analyze_join_reorder_case(JoinReorder::new(), plan, stats, true);
        let mut tables = Vec::new();
        tables_under(&after, &mut tables);
        assert_eq!(&tables[..2], &["lineitem", "orders"], "{after}");
    }

    #[test]
    fn keeps_selective_chain_when_it_costs_less_than_the_greedy_plan() {
        // One region now selects just one nation rather than five, so
        // the selective-dimension scorer can credit the pruning.
        let (plan, stats) = q05_chain(25);
        let after = analyze_join_reorder_case(
            JoinReorder::with_config(ReorderConfig {
                dp_max_tables: 0,
                ..ReorderConfig::default()
            }),
            plan,
            stats,
            false,
        );
        let mut tables = Vec::new();
        tables_under(&after, &mut tables);
        assert_eq!(
            &tables[..4],
            &["region", "nation", "supplier", "lineitem"],
            "{after}"
        );
    }

    fn point_filtered_chain() -> (Vec<LogicalPlan>, Vec<PlanExpr>, CatalogStats) {
        let leaves = [
            filter(
                scan("part", &["p_partkey", "p_type"]),
                eq(col_expr(1, "p_type"), lit(1)),
            ),
            scan("lineitem", &["l_partkey", "l_suppkey", "l_orderkey"]),
            scan("supplier", &["s_suppkey", "s_nationkey"]),
            filter(
                scan("orders", &["o_orderkey", "o_custkey", "o_orderdate"]),
                PlanExpr::Between {
                    expr: Box::new(col_expr(2, "o_orderdate")),
                    negated: false,
                    low: Box::new(lit(9131)),
                    high: Box::new(lit(9861)),
                    span: None,
                },
            ),
            scan("customer", &["c_custkey", "c_nationkey"]),
            scan("nation", &["n1_nationkey", "n_regionkey"]),
            filter(
                scan("region", &["r_regionkey", "r_name"]),
                eq(col_expr(1, "r_name"), lit(1)),
            ),
            scan("nation", &["n2_nationkey"]),
        ];
        let edges = [
            eq(col_expr(0, "p_partkey"), col_expr(2, "l_partkey")),
            eq(col_expr(3, "l_suppkey"), col_expr(5, "s_suppkey")),
            eq(col_expr(4, "l_orderkey"), col_expr(7, "o_orderkey")),
            eq(col_expr(8, "o_custkey"), col_expr(10, "c_custkey")),
            eq(col_expr(11, "c_nationkey"), col_expr(12, "n1_nationkey")),
            eq(col_expr(13, "n_regionkey"), col_expr(14, "r_regionkey")),
            eq(col_expr(6, "s_nationkey"), col_expr(16, "n2_nationkey")),
        ];
        let mut stats = CatalogStats::new();
        for (table, rows) in [
            ("part", 2_000_000),
            ("lineitem", 59_986_052),
            ("supplier", 100_000),
            ("orders", 15_000_000),
            ("customer", 1_500_000),
            ("nation", 25),
            ("region", 5),
        ] {
            let mut table_stats = stats_for(table, rows, &[]);
            if table == "lineitem" {
                table_stats.size_bytes = Some(2_100_000_000);
            }
            stats.insert(TableReference::table(table), table_stats);
        }
        (leaves.into(), edges.into(), stats)
    }

    #[test]
    fn local_override_requires_twenty_percent_savings() {
        assert!(has_clear_cost_advantage(80.0, 100.0));
        assert!(!has_clear_cost_advantage(80.01, 100.0));
        assert!(!has_clear_cost_advantage(100.0, 100.0));
    }

    #[test]
    fn distributed_planning_keeps_the_selective_chain() {
        let (plan, stats) = q05_chain(5);
        let after = analyze_join_reorder_case(
            JoinReorder::new(),
            plan,
            stats.with_distributed_execution(true),
            true,
        );
        assert_eq!(first_join_tables(&after), ["nation", "region"], "{after}");
    }

    #[test]
    fn missing_scan_row_count_preserves_the_selective_order() {
        let (plan, mut stats) = q05_chain(5);
        let mut customer = stats_for("customer", 1_500_000, &[]);
        customer.row_count = None;
        stats.insert(TableReference::table("customer"), customer);
        let after = analyze_join_reorder_case(JoinReorder::new(), plan, stats, true);
        assert_eq!(first_join_tables(&after), ["nation", "region"], "{after}");
    }

    #[test]
    fn q24a_selective_candidate_keeps_country_and_zip_predicates() {
        // Use integer country codes here. The protocol test exercises UPPER on strings.
        let leaves = [
            scan("customer", &["c_addr", "c_birth_country"]),
            scan("address", &["ca_id", "ca_country", "ca_zip"]),
            filter(
                scan("store", &["s_zip", "s_state"]),
                eq(col_expr(1, "s_state"), lit(1)),
            ),
        ];
        let edges = [
            eq(col_expr(0, "c_addr"), col_expr(2, "ca_id")),
            PlanExpr::BinaryOp {
                left: Box::new(col_expr(1, "c_birth_country")),
                op: BinaryOp::NotEq,
                right: Box::new(col_expr(3, "ca_country")),
                span: None,
            },
            eq(col_expr(4, "ca_zip"), col_expr(5, "s_zip")),
        ];
        let mut stats = CatalogStats::new();
        for (name, rows) in [("customer", 2_000_000), ("address", 10_000), ("store", 10)] {
            stats.insert(TableReference::table(name), stats_for(name, rows, &[]));
        }
        let widths = leaf_widths(&leaves);
        let candidate = selective_dim_candidate(
            &leaves,
            &edges,
            &widths,
            &cumulative_offsets(&widths),
            &stats,
        )
        .expect("the filtered store must produce a selective candidate");
        assert_eq!(candidate.order, [2, 1, 0]);
        let original = emit_left_deep(&leaves, &edges, &[0, 1, 2]).unwrap();
        let chosen = analyze_join_reorder_case(JoinReorder::new(), original, stats, true);
        for plan in [&candidate.plan, &chosen] {
            assert_eq!(count_atoms(plan, BinaryOp::NotEq), 1, "{plan}");
            // Address key, zip key and store filter.
            assert_eq!(count_atoms(plan, BinaryOp::Eq), 3, "{plan}");
        }
    }

    #[test]
    fn later_scan_filter_changes_the_order_even_without_key_statistics() {
        let (leaves, edges, stats) = point_filtered_chain();
        let original = emit_left_deep(&leaves, &edges, &[0, 1, 2, 3, 4, 5, 6, 7]).unwrap();
        for (enabled, expected) in [(true, ["nation", "region"]), (false, ["lineitem", "part"])] {
            let after = analyze_join_reorder_case(
                JoinReorder::new(),
                original.clone(),
                stats.clone(),
                enabled,
            );
            assert_eq!(
                first_join_tables(&after),
                expected,
                "scan_filter={enabled}: {after}"
            );
        }
    }

    #[test]
    fn left_deep_joins_visit_existing_prefixes_in_reverse_build_order() {
        let (leaves, edges, _) = point_filtered_chain();
        let order = [1, 0, 3, 4, 5, 6, 2, 7];
        let plan = emit_left_deep(&leaves, &edges, &order).unwrap();
        let mut joins = left_deep_joins(&plan, order.len());
        for step in (1..order.len()).rev() {
            let join = joins.next().unwrap();
            assert_eq!(join.step, step);
            assert_eq!(join.build.to_string(), leaves[order[step]].to_string());
            let prefix = emit_left_deep(&leaves, &edges, &order[..step]).unwrap();
            assert_eq!(join.probe.to_string(), prefix.to_string());
        }
        assert!(joins.next().is_none());
    }

    fn first_join_may_lose_filter(plan: &LogicalPlan, stats: &CatalogStats) -> bool {
        let first = left_deep_joins(plan, 2).next().unwrap();
        let (_, fact_stats) = scan_with_rows(first.probe, stats).unwrap();
        let (build_scan, _) = scan_with_rows(first.build, stats).unwrap();
        may_lose_early_filter(&first, fact_stats, &build_scan, stats)
    }

    #[test]
    fn early_filter_guard_requires_matching_equi_keys() {
        let (leaves, mut edges, stats) = point_filtered_chain();
        let baseline = emit_left_deep(&leaves, &edges, &[1, 0]).unwrap();
        assert!(first_join_may_lose_filter(&baseline, &stats));

        let mut mismatched_leaves = leaves.clone();
        let LogicalPlan::TableScan { schema, .. } = &mut mismatched_leaves[1] else {
            unreachable!()
        };
        schema[0].data_type = DataType::Int32;
        let mismatched = emit_left_deep(&mismatched_leaves, &edges, &[1, 0]).unwrap();
        assert!(!first_join_may_lose_filter(&mismatched, &stats));

        edges[0] = gt(col_expr(0, "p_partkey"), col_expr(2, "l_partkey"));
        let non_equi = emit_left_deep(&leaves, &edges, &[1, 0]).unwrap();
        assert!(!first_join_may_lose_filter(&non_equi, &stats));
    }

    #[test]
    fn early_filter_guard_requires_multiple_partitions_and_a_hundred_to_one_ratio() {
        let (leaves, edges, mut stats) = point_filtered_chain();
        let baseline = emit_left_deep(&leaves, &edges, &[1, 0]).unwrap();
        let fact = TableReference::table("lineitem");
        let mut fact_stats = stats.get(&fact).unwrap().clone();
        for (rows, expected) in [(19_999_999, false), (20_000_000, true)] {
            fact_stats.row_count = Some(rows);
            stats.insert(fact.clone(), fact_stats.clone());
            assert_eq!(first_join_may_lose_filter(&baseline, &stats), expected);
        }
        assert!(!first_join_may_lose_filter(
            &baseline,
            &stats.with_parallelism(1)
        ));
    }

    /// fa (1.44 M rows) and fb (11.7 M rows) share only an 18 K-value key, so
    /// fa ⋈ fb is ~1 B rows; dim `d` filtered to one year keeps 1/200 of fa.
    fn q72_stats() -> AnalyzerContext {
        let mut catalog_stats = CatalogStats::new();
        catalog_stats.insert(
            TableReference::table("fa"),
            stats_for("fa", 1_441_548, &[("a_item", 18_000), ("a_date", 1_800)]),
        );
        catalog_stats.insert(
            TableReference::table("fb"),
            stats_for("fb", 11_745_000, &[("b_item", 18_000)]),
        );
        catalog_stats.insert(
            TableReference::table("d"),
            stats_for("d", 73_049, &[("d_sk", 73_049), ("d_year", 200)]),
        );
        catalog_stats.insert(
            TableReference::table("e"),
            stats_for("e", 7_200, &[("e_sk", 7_200), ("e_flag", 6)]),
        );
        AnalyzerContext::with_stats(std::sync::Arc::new(catalog_stats))
    }

    // fa = [a_item, a_date, a_qty, a_e], fb = [b_item, b_qty], d = [d_sk, d_year]
    fn fa() -> LogicalPlan {
        scan("fa", &["a_item", "a_date", "a_qty", "a_e"])
    }
    fn fb() -> LogicalPlan {
        scan("fb", &["b_item", "b_qty"])
    }
    /// `Filter(d, d_year = 1999)`; the predicate indexes d's own columns.
    fn d_1999() -> LogicalPlan {
        filter(
            scan("d", &["d_sk", "d_year"]),
            eq(col_expr(1, "d_year"), lit(1999)),
        )
    }

    /// `Filter(fa ⋈ fb ON item, a_qty > b_qty)` in the fa||fb column space.
    fn facts_with_cross_filter() -> LogicalPlan {
        filter(
            inner(fa(), fb(), eq(col_expr(0, "a_item"), col_expr(4, "b_item"))),
            gt(col_expr(2, "a_qty"), col_expr(5, "b_qty")),
        )
    }

    fn tables_under(plan: &LogicalPlan, sink: &mut Vec<String>) {
        match plan {
            LogicalPlan::TableScan { table, .. } => sink.push(table.table.clone()),
            LogicalPlan::Join { left, right, .. } => {
                tables_under(left, sink);
                tables_under(right, sink);
            }
            LogicalPlan::Filter { input, .. } | LogicalPlan::Projection { input, .. } => {
                tables_under(input, sink)
            }
            _ => {}
        }
    }

    /// Tables under the deepest join on the left spine (the first join run).
    fn first_join_tables(plan: &LogicalPlan) -> Vec<String> {
        fn deepest(plan: &LogicalPlan) -> Option<&LogicalPlan> {
            match plan {
                LogicalPlan::Join { left, .. } => deepest(left).or(Some(plan)),
                LogicalPlan::Filter { input, .. } | LogicalPlan::Projection { input, .. } => {
                    deepest(input)
                }
                _ => None,
            }
        }
        let mut tables = Vec::new();
        if let Some(join) = deepest(plan) {
            tables_under(join, &mut tables);
        }
        tables.sort();
        tables
    }

    /// Counts predicate atoms with operator `op` across Filters and ON clauses.
    fn count_atoms(plan: &LogicalPlan, op: BinaryOp) -> usize {
        fn in_expr(e: &PlanExpr, op: BinaryOp) -> usize {
            match e {
                PlanExpr::BinaryOp {
                    left, op: o, right, ..
                } => usize::from(*o == op) + in_expr(left, op) + in_expr(right, op),
                _ => 0,
            }
        }
        match plan {
            LogicalPlan::Filter { input, predicate } => {
                in_expr(predicate, op) + count_atoms(input, op)
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
                ..
            } => {
                let here = match condition {
                    JoinCondition::On(e) => in_expr(e, op),
                    JoinCondition::None => 0,
                };
                here + count_atoms(left, op) + count_atoms(right, op)
            }
            LogicalPlan::Projection { input, .. } => count_atoms(input, op),
            _ => 0,
        }
    }

    /// Wraps `plan` in a Projection of all its columns, as the planner's
    /// SELECT list would; a reordered chain remaps through it.
    fn project_all(plan: LogicalPlan) -> LogicalPlan {
        let schema = plan.schema();
        let exprs = schema
            .iter()
            .enumerate()
            .map(|(i, c)| col_expr(i, &c.name))
            .collect();
        LogicalPlan::Projection {
            input: Box::new(plan),
            exprs,
            schema,
        }
    }

    /// Every column the top Projection reads must still point at a column of
    /// the same name in its (possibly reordered) input.
    fn assert_projection_resolves(plan: &LogicalPlan) {
        let LogicalPlan::Projection { input, exprs, .. } = plan else {
            panic!("expected the Projection to stay on top:\n{plan}");
        };
        let input_schema = input.schema();
        for e in exprs {
            let PlanExpr::Column { index, name, .. } = e else {
                panic!("projection is not a plain column: {e:?}");
            };
            assert_eq!(&input_schema[*index].name, name, "{plan}");
        }
    }

    #[test]
    fn selective_dim_joins_before_a_many_to_many_fact_join_under_a_filter() {
        // ((Filter(fa ⋈ fb) ⋈ d[1999]) ON a_date = d_sk)
        let plan = inner(
            facts_with_cross_filter(),
            d_1999(),
            eq(col_expr(1, "a_date"), col_expr(6, "d_sk")),
        );
        let mut ctx = q72_stats();
        let after = JoinReorder::new()
            .analyze(project_all(plan), &mut ctx)
            .unwrap();
        assert_eq!(
            first_join_tables(&after),
            vec!["d".to_string(), "fa".to_string()],
            "fa must meet the selective dimension before fb:\n{after}"
        );
        assert_eq!(
            count_atoms(&after, BinaryOp::Gt),
            1,
            "a_qty > b_qty kept once:\n{after}"
        );
        assert_projection_resolves(&after);
    }

    #[test]
    fn filtered_join_on_the_right_side_keeps_every_predicate_once() {
        // d[1999] ⋈ Filter(fa ⋈ fb): the filtered pair is the RIGHT child.
        let plan = inner(
            filter(
                scan("d", &["d_sk", "d_year"]),
                eq(col_expr(1, "d_year"), lit(1999)),
            ),
            filter(
                inner(fa(), fb(), eq(col_expr(0, "a_item"), col_expr(4, "b_item"))),
                gt(col_expr(2, "a_qty"), col_expr(5, "b_qty")),
            ),
            eq(col_expr(0, "d_sk"), col_expr(3, "a_date")),
        );
        let mut ctx = q72_stats();
        let after = JoinReorder::new()
            .analyze(project_all(plan), &mut ctx)
            .unwrap();
        assert_eq!(count_atoms(&after, BinaryOp::Gt), 1, "{after}");
        assert_eq!(count_atoms(&after, BinaryOp::Eq), 3, "{after}");
        assert_projection_resolves(&after);
    }

    #[test]
    fn two_filters_at_different_depths_are_each_kept_once() {
        // Filter((Filter(fa ⋈ fb) ⋈ d[1999]) ⋈ e, a_qty > 7) with e = [e_sk, e_flag]
        let lower = inner(
            facts_with_cross_filter(),
            d_1999(),
            eq(col_expr(1, "a_date"), col_expr(6, "d_sk")),
        );
        let upper = filter(
            inner(
                lower,
                scan("e", &["e_sk", "e_flag"]),
                eq(col_expr(3, "a_e"), col_expr(8, "e_sk")),
            ),
            gt(col_expr(2, "a_qty"), lit(7)),
        );
        let plan = inner(
            upper,
            scan("d", &["d_sk", "d_year"]),
            eq(col_expr(1, "a_date"), col_expr(10, "d_sk")),
        );
        let mut ctx = q72_stats();
        let after = JoinReorder::new()
            .analyze(project_all(plan), &mut ctx)
            .unwrap();
        assert_eq!(count_atoms(&after, BinaryOp::Gt), 2, "{after}");
        assert_projection_resolves(&after);
    }

    #[test]
    fn single_table_filter_over_an_inner_join_is_kept() {
        let plan = inner(
            filter(
                inner(fa(), fb(), eq(col_expr(0, "a_item"), col_expr(4, "b_item"))),
                gt(col_expr(2, "a_qty"), lit(5)),
            ),
            d_1999(),
            eq(col_expr(1, "a_date"), col_expr(6, "d_sk")),
        );
        let mut ctx = q72_stats();
        let after = JoinReorder::new()
            .analyze(project_all(plan), &mut ctx)
            .unwrap();
        assert_eq!(count_atoms(&after, BinaryOp::Gt), 1, "{after}");
        assert_projection_resolves(&after);
    }

    #[test]
    fn filter_over_an_outer_join_is_not_flattened() {
        let left_join = LogicalPlan::Join {
            left: Box::new(fa()),
            right: Box::new(fb()),
            join_type: JoinType::Left,
            condition: JoinCondition::On(eq(col_expr(0, "a_item"), col_expr(4, "b_item"))),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = inner(
            filter(left_join, gt(col_expr(2, "a_qty"), col_expr(5, "b_qty"))),
            d_1999(),
            eq(col_expr(1, "a_date"), col_expr(6, "d_sk")),
        );
        let mut ctx = q72_stats();
        let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();
        fn filter_over_left_join(plan: &LogicalPlan) -> bool {
            match plan {
                LogicalPlan::Filter { input, .. }
                    if matches!(
                        **input,
                        LogicalPlan::Join {
                            join_type: JoinType::Left,
                            ..
                        }
                    ) =>
                {
                    true
                }
                LogicalPlan::Join { left, right, .. } => {
                    filter_over_left_join(left) || filter_over_left_join(right)
                }
                LogicalPlan::Filter { input, .. } | LogicalPlan::Projection { input, .. } => {
                    filter_over_left_join(input)
                }
                _ => false,
            }
        }
        assert!(filter_over_left_join(&after), "{after}");
    }

    /// The table and column that output column `index` of `plan` reads.
    fn origin(plan: &LogicalPlan, index: usize) -> (String, String) {
        match plan {
            LogicalPlan::TableScan { table, schema, .. } => {
                (table.table.clone(), schema[index].name.clone())
            }
            LogicalPlan::Projection { input, exprs, .. } => match &exprs[index] {
                PlanExpr::Column { index, .. } => origin(input, *index),
                other => panic!("not a plain column: {other}"),
            },
            LogicalPlan::Filter { input, .. } => origin(input, index),
            LogicalPlan::Join { left, right, .. } => match index.checked_sub(left.schema().len()) {
                None => origin(left, index),
                Some(index) => origin(right, index),
            },
            other => panic!("unexpected node {other}"),
        }
    }

    /// Both inputs of a set operation join a small and a big table, one
    /// input in the order the pass prefers and the other the wrong way
    /// round. Rows of the two are read (and compared) column by column, so
    /// one input must not change its columns' order on its own.
    #[test]
    fn inputs_of_a_set_operation_keep_their_columns_in_step() {
        // (columns of the first table of each join, of the second table)
        let namings = [
            (["id", "k"], ["id", "k"]),
            (["l_id", "l_k"], ["o_id", "o_k"]),
        ];
        let set_operations: [fn(LogicalPlan, LogicalPlan) -> LogicalPlan; 3] = [
            |a, b| LogicalPlan::UnionAll { inputs: vec![a, b] },
            |a, b| LogicalPlan::Intersect {
                left: Box::new(a),
                right: Box::new(b),
            },
            |a, b| LogicalPlan::Except {
                left: Box::new(a),
                right: Box::new(b),
            },
        ];
        let mut stats = CatalogStats::new();
        for (table, rows) in [("small", 25), ("big", 6_000_000)] {
            stats.insert(
                TableReference::table(table),
                stats_for(table, rows, &[("k", 25), ("l_k", 25), ("o_k", 25)]),
            );
        }
        let stats = std::sync::Arc::new(stats);
        for (first, second) in namings {
            let join = |tables: [&str; 2]| {
                inner(
                    scan(tables[0], &first),
                    scan(tables[1], &second),
                    eq(col_expr(1, first[1]), col_expr(3, second[1])),
                )
            };
            // The first and the second table of each input's join.
            for order in [
                [["small", "big"], ["big", "small"]],
                [["big", "small"], ["small", "big"]],
                [["small", "big"], ["small", "big"]],
            ] {
                for set_operation in &set_operations {
                    let columns = [(0, first[0]), (2, second[0]), (3, second[1])];
                    let plan = LogicalPlan::Projection {
                        input: Box::new(set_operation(join(order[0]), join(order[1]))),
                        exprs: columns.iter().map(|(i, n)| col_expr(*i, n)).collect(),
                        schema: columns.iter().map(|(_, n)| col_info(n)).collect(),
                    };
                    let mut ctx = AnalyzerContext::with_stats(stats.clone());
                    let after = JoinReorder::new().analyze(plan, &mut ctx).unwrap();

                    let LogicalPlan::Projection { input, exprs, .. } = &after else {
                        panic!("the projection stays on top:\n{after}");
                    };
                    let inputs: Vec<&LogicalPlan> = match input.as_ref() {
                        LogicalPlan::UnionAll { inputs } => inputs.iter().collect(),
                        LogicalPlan::Intersect { left, right }
                        | LogicalPlan::Except { left, right } => vec![left, right],
                        other => panic!("the set operation stays below it:\n{other}"),
                    };
                    for (input, tables) in inputs.iter().zip(order) {
                        for (expr, (old_index, name)) in exprs.iter().zip(columns) {
                            let PlanExpr::Column { index, .. } = expr else {
                                panic!("not a plain column: {expr}");
                            };
                            assert_eq!(
                                origin(input, *index),
                                (tables[old_index / 2].to_string(), name.to_string()),
                                "column {old_index} of the input over {tables:?} in\n{after}"
                            );
                        }
                        // A set operation compares or appends whole rows.
                        let layout =
                            |plan: &LogicalPlan, tables: [&str; 2]| -> Vec<(usize, String)> {
                                (0..4)
                                    .map(|i| origin(plan, i))
                                    .map(|(table, column)| {
                                        (tables.iter().position(|t| *t == table).unwrap(), column)
                                    })
                                    .collect()
                            };
                        assert_eq!(
                            layout(input, tables),
                            layout(inputs[0], order[0]),
                            "columns of the inputs in\n{after}"
                        );
                    }
                }
            }
        }
    }

    /// A statement around a query (and a scalar subquery) hands the query's
    /// columns on by position, so a reordered join below it keeps them in
    /// their original order.
    #[test]
    fn a_statement_gets_the_columns_of_its_query_in_order() {
        let name = || TableReference::table("target");
        let statements: [Box<dyn Fn(LogicalPlan) -> LogicalPlan>; 5] = [
            Box::new(|query| LogicalPlan::Explain {
                input: Box::new(query),
                analyze: false,
            }),
            Box::new(|query| LogicalPlan::CreateTableAsSelect {
                name: name(),
                source: Box::new(query),
            }),
            Box::new(|query| LogicalPlan::InsertInto {
                table: name(),
                planned: Default::default(),
                source: Box::new(query),
            }),
            Box::new(|query| LogicalPlan::CreateView {
                name: name(),
                view: crate::plan::new_view_for_tests(),
                plan: Box::new(query),
            }),
            Box::new(|query| LogicalPlan::ScalarSubquery {
                subplan: Box::new(query),
            }),
        ];
        let mut stats = CatalogStats::new();
        for (table, rows) in [("small", 25), ("big", 6_000_000)] {
            stats.insert(
                TableReference::table(table),
                stats_for(table, rows, &[("k", 25)]),
            );
        }
        let stats = std::sync::Arc::new(stats);
        let mut moved = 0;
        for tables in [["small", "big"], ["big", "small"]] {
            let query = inner(
                scan(tables[0], &["id", "k"]),
                scan(tables[1], &["id", "k"]),
                eq(col_expr(1, "k"), col_expr(3, "k")),
            );
            for statement in &statements {
                let mut ctx = AnalyzerContext::with_stats(stats.clone());
                let after = JoinReorder::new()
                    .analyze(statement(query.clone()), &mut ctx)
                    .unwrap();
                let (LogicalPlan::Explain { input: query, .. }
                | LogicalPlan::CreateTableAsSelect { source: query, .. }
                | LogicalPlan::InsertInto { source: query, .. }
                | LogicalPlan::CreateView { plan: query, .. }
                | LogicalPlan::ScalarSubquery { subplan: query }) = &after
                else {
                    panic!("the statement stays on top:\n{after}");
                };
                moved += usize::from(matches!(query.as_ref(), LogicalPlan::Projection { .. }));
                for (i, (table, column)) in [(0, "id"), (0, "k"), (1, "id"), (1, "k")]
                    .into_iter()
                    .enumerate()
                {
                    assert_eq!(
                        origin(query, i),
                        (tables[table].to_string(), column.to_string()),
                        "column {i} over {tables:?} in\n{after}"
                    );
                }
            }
        }
        // One of the two orders was not the one the pass prefers.
        assert_eq!(moved, statements.len());
    }

    /// The check that keeps an inconsistent plan from being used compares
    /// the inputs of a set operation by type; their names may differ.
    #[test]
    fn inputs_of_a_set_operation_are_checked_by_type() {
        let with_type = |table: &str, column: &str, data_type: arneb_common::types::DataType| {
            let mut plan = scan(table, &["id", column]);
            let LogicalPlan::TableScan { schema, .. } = &mut plan else {
                unreachable!()
            };
            schema[1].data_type = data_type;
            plan
        };
        use arneb_common::types::DataType::{Int64, Utf8};
        for (data_type, consistent) in [(Int64, true), (Utf8, false)] {
            let (a, b) = (
                with_type("a", "k", Int64),
                with_type("b", "other_name", data_type),
            );
            for plan in [
                LogicalPlan::UnionAll {
                    inputs: vec![a.clone(), a.clone(), b.clone()],
                },
                LogicalPlan::Intersect {
                    left: Box::new(a.clone()),
                    right: Box::new(b.clone()),
                },
                LogicalPlan::Except {
                    left: Box::new(a),
                    right: Box::new(b),
                },
            ] {
                assert_eq!(indices_consistent(&plan), consistent, "{plan}");
            }
        }
    }
}
