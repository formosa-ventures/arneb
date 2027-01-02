//! Predicate pushdown analyzer pass.
//!
//! Splits each `Filter` predicate at AND boundaries and pushes each
//! conjunct down to the deepest `LogicalPlan` node whose schema covers
//! all the columns the conjunct references. Predicates that come to
//! rest at a `TableScan` get folded into a `Filter` directly above
//! that scan — connectors can then pick them up for Parquet row-group
//! pruning, predicate pushdown, etc.
//!
//! Conservative on join semantics:
//! - INNER: push to either side based on column ownership.
//! - LEFT: push left-side conjuncts to the preserved input. Copy a nonvolatile,
//!   non-failing conjunct on a single column to the right input when an ON
//!   conjunct directly equates that column with a right-side column of the
//!   same type, other than a floating-point one.
//! - RIGHT: mirror LEFT, copying eligible right-side conjuncts to the left input.
//! - CROSS: like INNER for single-side conjuncts; a conjunct spanning
//!   both sides becomes the ON condition and the join becomes INNER.
//! - FULL: leave alone.
//!
//! Conservative on other operators:
//! - `Projection`: cross safe UNION ALL view projections and plain-column projections over aggregates.
//! - `ProjectSet`: push non-failing filters that read only the input's columns,
//!   which every output row has from its input row; the projection above one,
//!   when they read plain columns of it.
//! - `Aggregate`: push non-failing filters that read only plain-column GROUP BY keys.
//! - `RollupAggregate`, `PartialAggregate`, and `FinalAggregate`: never crossed.
//! - `Sort`: safe to push through, but skipped for v1 simplicity.
//! - `Limit`: NOT safe to push through (changes which rows survive).
//! - `Filter`: recurse through (transparent, just combines with target).
//!
//! Runs BEFORE `JoinReorder` in the analyzer pipeline so the cost-based
//! reorderer sees post-pushdown cardinalities.

use std::collections::{BTreeSet, HashMap, HashSet};

use arneb_common::error::PlanError;
use arneb_common::types::ScalarValue;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_sql_parser::ast::{BinaryOp, JoinType};

use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::depth::{PlanSize, MAX_PLAN_LEVELS, MAX_SINGLE_FILTERS};
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr};

/// Splits AND conjuncts and pushes each to the deepest node whose
/// schema covers all its column references.
#[derive(Debug, Default)]
pub struct PredicatePushdown;

impl PredicatePushdown {
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        Ok(push_down_expr_subqueries(push_down(plan)))
    }
}

fn push_down_expr_subqueries(plan: LogicalPlan) -> LogicalPlan {
    super::type_coercion::walk_plan_exprs(plan, &mut |expr| match expr {
        PlanExpr::ScalarSubquery { subplan, span } => PlanExpr::ScalarSubquery {
            subplan: Box::new(push_down_expr_subqueries(push_down(*subplan))),
            span,
        },
        other => other,
    })
}

// ---------------------------------------------------------------------------
// Top-down rewrite
// ---------------------------------------------------------------------------

/// Walks `plan` bottom-up; when a `Filter` is encountered, splits its
/// predicate into conjuncts and tries to push each as deep as possible
/// into the recursively-rewritten input.
fn push_down(plan: LogicalPlan) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::Filter { input, predicate } => {
            let new_input = push_down(*input);
            let (conjuncts, kept) = conjuncts_to_push(split_and(predicate), &new_input);
            let mut current = new_input;
            let mut remaining: Vec<PlanExpr> = Vec::new();
            // Set once a spanning conjunct turned a CROSS join into an
            // INNER one in this loop; later spanning conjuncts then AND
            // into that ON.
            let mut converted = false;
            for c in conjuncts {
                let was_cross = matches!(
                    &current,
                    L::Join {
                        join_type: JoinType::Cross,
                        ..
                    }
                );
                let current_try = if converted {
                    match extend_converted_on(current, c) {
                        Ok(p) => {
                            current = p;
                            continue;
                        }
                        Err((p, c)) => (p, c),
                    }
                } else {
                    (current, c)
                };
                match try_push_into(current_try.0, current_try.1) {
                    Ok(p) => {
                        converted |= was_cross
                            && matches!(
                                &p,
                                L::Join {
                                    join_type: JoinType::Inner,
                                    ..
                                }
                            );
                        current = p;
                    }
                    Err((p, c)) => {
                        current = p;
                        remaining.push(c);
                    }
                }
            }
            remaining.extend(kept);
            if remaining.is_empty() {
                current
            } else {
                L::Filter {
                    input: Box::new(current),
                    predicate: combine_and(remaining),
                }
            }
        }
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(push_down(*input)),
            exprs,
            schema,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => L::Join {
            left: Box::new(push_down(*left)),
            right: Box::new(push_down(*right)),
            join_type,
            condition,
            dynamic_filter_ids: Vec::new(),
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(push_down(*input)),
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
            input: Box::new(push_down(*input)),
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(push_down(*input)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(push_down(*input)),
            limit,
            offset,
        },
        // SemiJoin/AntiJoin residual splitting is implemented in
        // `split_semi_residual` + unit-tested below, but DISABLED in
        // this walker after bench showed mixed results: Q04 (-8%) +
        // ~5 non-SemiJoin queries +5-15% (noise-amplified after the
        // analyzer reshuffles the join chain). The split is correct
        // and the helper stays for future cardinality-gated re-enable.
        // To re-enable, restore the `split_semi_residual` calls in
        // these match arms.
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => L::SemiJoin {
            left: Box::new(push_down(*left)),
            right: Box::new(push_down(*right)),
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
            left: Box::new(push_down(*left)),
            right: Box::new(push_down(*right)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids: Vec::new(),
        },
        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::PartialAggregate {
            input: Box::new(push_down(*input)),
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
            input: Box::new(push_down(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(push_down(*input)),
            analyze,
        },
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(push_down(*input)),
            id_column,
        },
        // The operators below only get their children rewritten: no
        // predicate is pushed through them, but a Filter beneath one
        // (e.g. a comma join under a Window or a UNION ALL branch) must
        // still be pushed down within its own subtree.
        L::Window { input, functions } => L::Window {
            input: Box::new(push_down(*input)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(Box::new(push_down(*input)), srfs, schema),
        L::Distinct { input } => L::Distinct {
            input: Box::new(push_down(*input)),
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(push_down(*subplan)),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(push_down).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(push_down(*left)),
            right: Box::new(push_down(*right)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(push_down(*left)),
            right: Box::new(push_down(*right)),
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(push_down(*source)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(push_down(*source)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(push_down(*plan)),
        },
        // Leaves pass through unchanged.
        leaf @ (L::TableScan { .. }
        | L::ExchangeNode { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { .. }
        | L::DropView { .. }
        | L::EmptyRelation { .. }
        | L::OneRow) => leaf,
    }
}

/// Splits the conjuncts of a filter over `input` into those to push down one
/// by one, and those that stay in the filter.
///
/// A list of up to [`MAX_SINGLE_FILTERS`] is pushed as it is. Every pushed
/// conjunct can stack one more filter on a scan, and is moved past all those
/// already there, so a longer list is joined first: what reads the same
/// columns moves to the same place. A conjunct that can fail on a row is
/// joined to the one before it only, and comes after all that cannot fail,
/// which is the order [`try_push_into`] gives them on a scan.
fn conjuncts_to_push(
    conjuncts: Vec<PlanExpr>,
    input: &LogicalPlan,
) -> (Vec<PlanExpr>, Vec<PlanExpr>) {
    let levels = PlanSize::of(input).levels;
    let room = MAX_SINGLE_FILTERS.min((2 * MAX_PLAN_LEVELS).saturating_sub(levels));
    if conjuncts.len() <= room {
        return (conjuncts, Vec::new());
    }
    let schema = input.schema();
    let mut cannot_fail: Vec<Vec<PlanExpr>> = Vec::new();
    let mut by_columns: HashMap<BTreeSet<usize>, usize> = HashMap::new();
    let mut can_fail: Vec<(BTreeSet<usize>, Vec<PlanExpr>)> = Vec::new();
    for conjunct in conjuncts {
        let columns = collect_column_indices(&conjunct).into_iter().collect();
        if can_fail_on_a_row(&conjunct, &schema) {
            match can_fail.last_mut() {
                Some((last, group)) if *last == columns => group.push(conjunct),
                _ => can_fail.push((columns, vec![conjunct])),
            }
        } else if equates_columns(&conjunct) {
            // The key of a join when the columns are of its two sides.
            cannot_fail.push(vec![conjunct]);
        } else {
            let group = *by_columns.entry(columns).or_insert_with(|| {
                cannot_fail.push(Vec::new());
                cannot_fail.len() - 1
            });
            cannot_fail[group].push(conjunct);
        }
    }
    let mut groups: Vec<PlanExpr> = cannot_fail
        .into_iter()
        .chain(can_fail.into_iter().map(|(_, group)| group))
        .map(combine_and)
        .collect();
    let kept = groups.split_off(room.min(groups.len()));
    (groups, kept)
}

fn equates_columns(expr: &PlanExpr) -> bool {
    matches!(
        expr,
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } if references_a_column(left) && references_a_column(right)
    )
}

/// AND a conjunct spanning both sides of an Inner join into its ON.
/// Used only for joins converted from CROSS in the current filter loop.
#[allow(clippy::result_large_err)]
fn extend_converted_on(
    plan: LogicalPlan,
    conjunct: PlanExpr,
) -> Result<LogicalPlan, (LogicalPlan, PlanExpr)> {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            condition: JoinCondition::On(existing),
            ..
        } => {
            let l_len = left.schema().len();
            let idx = collect_column_indices(&conjunct);
            if idx.iter().any(|&i| i < l_len) && idx.iter().any(|&i| i >= l_len) {
                Ok(LogicalPlan::Join {
                    left,
                    right,
                    join_type: JoinType::Inner,
                    condition: JoinCondition::On(combine_and(vec![existing, conjunct])),
                    dynamic_filter_ids: Vec::new(),
                })
            } else {
                Err((
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type: JoinType::Inner,
                        condition: JoinCondition::On(existing),
                        dynamic_filter_ids: Vec::new(),
                    },
                    conjunct,
                ))
            }
        }
        other => Err((other, conjunct)),
    }
}

/// Attempt to push `conjunct` into `plan`. On success, returns
/// `Ok(rewritten_plan)`. On failure, returns
/// `Err((unchanged_plan, conjunct))` so the caller can keep the
/// conjunct at the current level. `LogicalPlan` is a wide enum, so
/// the Err variant is large — that's expected here since this is an
/// internal control-flow type that never escapes the module.
#[allow(clippy::result_large_err)]
fn try_push_into(
    plan: LogicalPlan,
    conjunct: PlanExpr,
) -> Result<LogicalPlan, (LogicalPlan, PlanExpr)> {
    use LogicalPlan as L;
    let cols = collect_column_names(&conjunct);
    match plan {
        L::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let l_schema = left.schema();
            let r_schema = right.schema();
            let l_len = l_schema.len();
            // INDEX-based routing: PlanExpr::Column carries an index
            // resolved against THIS join's combined schema
            // (left ++ right). Indices < left.len() belong to left;
            // ≥ left.len() belong to right. Name-only routing fails
            // on self-joins where the same column name exists in both
            // sides (TPC-H Q07's nation AS n1, n2) — indices keep
            // them distinguishable. Name fallback only kicks in when
            // the conjunct references no columns (constant predicate,
            // unusual but possible).
            let col_indices = collect_column_indices(&conjunct);
            let (in_left, in_right) = if !col_indices.is_empty() {
                let l = col_indices.iter().all(|&i| i < l_len);
                let r = col_indices.iter().all(|&i| i >= l_len);
                (l, r)
            } else {
                let l_names: HashSet<&str> = l_schema.iter().map(|c| c.name.as_str()).collect();
                let r_names: HashSet<&str> = r_schema.iter().map(|c| c.name.as_str()).collect();
                let l = !cols.is_empty() && cols.iter().all(|n| l_names.contains(n.as_str()));
                let r = !cols.is_empty() && cols.iter().all(|n| r_names.contains(n.as_str()));
                (l, r)
            };

            // After index check this is only true for predicates that
            // genuinely reference both sides (e.g., `l.a + r.b = 3`).
            let ambiguous = in_left && in_right;

            match (join_type, in_left, in_right, ambiguous) {
                (JoinType::Inner | JoinType::Cross, true, _, false)
                | (JoinType::Left, true, _, false) => {
                    match rewrite_join_child(&conjunct, &l_schema, 0) {
                        Some(resolved) => {
                            let mut right = right;
                            if join_type == JoinType::Left {
                                if let Some(copy) = outer_key_filter(
                                    &condition,
                                    &col_indices,
                                    &resolved,
                                    &l_schema,
                                    &r_schema,
                                    l_len,
                                ) {
                                    right = Box::new(push_or_wrap(*right, copy));
                                }
                            }
                            let new_left = push_or_wrap(*left, resolved);
                            Ok(L::Join {
                                left: Box::new(new_left),
                                right,
                                join_type,
                                condition,
                                dynamic_filter_ids: Vec::new(),
                            })
                        }
                        None => Err((
                            L::Join {
                                left,
                                right,
                                join_type,
                                condition,
                                dynamic_filter_ids: Vec::new(),
                            },
                            conjunct,
                        )),
                    }
                }
                (JoinType::Inner | JoinType::Cross, false, true, false)
                | (JoinType::Right, _, true, false) => {
                    match rewrite_join_child(&conjunct, &r_schema, l_len) {
                        Some(resolved) => {
                            let mut left = left;
                            if join_type == JoinType::Right {
                                if let Some(copy) = outer_key_filter(
                                    &condition,
                                    &col_indices,
                                    &resolved,
                                    &r_schema,
                                    &l_schema,
                                    0,
                                ) {
                                    left = Box::new(push_or_wrap(*left, copy));
                                }
                            }
                            let new_right = push_or_wrap(*right, resolved);
                            Ok(L::Join {
                                left,
                                right: Box::new(new_right),
                                join_type,
                                condition,
                                dynamic_filter_ids: Vec::new(),
                            })
                        }
                        None => Err((
                            L::Join {
                                left,
                                right,
                                join_type,
                                condition,
                                dynamic_filter_ids: Vec::new(),
                            },
                            conjunct,
                        )),
                    }
                }
                // A conjunct spanning both sides of a CROSS join becomes
                // the join condition: CROSS + Filter(c) is INNER ON c.
                (JoinType::Cross, false, false, false) if !col_indices.is_empty() => Ok(L::Join {
                    left,
                    right,
                    join_type: JoinType::Inner,
                    condition: JoinCondition::On(conjunct),
                    dynamic_filter_ids: Vec::new(),
                }),
                (JoinType::Inner, false, false, false)
                    if is_spanning_equality(&conjunct, l_len) =>
                {
                    match condition {
                        JoinCondition::On(existing) => Ok(L::Join {
                            left,
                            right,
                            join_type: JoinType::Inner,
                            condition: JoinCondition::On(combine_and(vec![existing, conjunct])),
                            dynamic_filter_ids: Vec::new(),
                        }),
                        condition => Err((
                            L::Join {
                                left,
                                right,
                                join_type: JoinType::Inner,
                                condition,
                                dynamic_filter_ids: Vec::new(),
                            },
                            conjunct,
                        )),
                    }
                }
                _ => Err((
                    L::Join {
                        left,
                        right,
                        join_type,
                        condition,
                        dynamic_filter_ids: Vec::new(),
                    },
                    conjunct,
                )),
            }
        }
        // A stack of filters already on the scan holds earlier conjuncts (or
        // an inner query's WHERE). A new conjunct that can fail on some row
        // goes above the whole stack, not between it and the scan, so it
        // runs after every conjunct already placed there: a guard such as
        // `s <> 'n/a' AND CAST(s AS INTEGER) > 0` filters the rows before
        // the cast sees them. A conjunct that cannot fail still goes below,
        // where it was always placed. Filters do not change the schema, so
        // the conjunct resolves against the scan's.
        L::Filter { input, predicate }
            if scan_under_filters(&input).is_some_and(|schema| {
                rewrite_against(&conjunct, schema)
                    .is_some_and(|resolved| can_fail_on_a_row(&resolved, schema))
            }) =>
        {
            let schema = scan_under_filters(&input).expect("guarded by the match arm");
            let resolved = rewrite_against(&conjunct, schema).expect("guarded by the match arm");
            Ok(L::Filter {
                input: Box::new(L::Filter { input, predicate }),
                predicate: resolved,
            })
        }
        L::Filter { input, predicate } => match try_push_into(*input, conjunct) {
            Ok(p) => Ok(L::Filter {
                input: Box::new(p),
                predicate,
            }),
            Err((p, c)) => Err((
                L::Filter {
                    input: Box::new(p),
                    predicate,
                },
                c,
            )),
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } if !group_by.is_empty() && !can_fail_on_a_row(&conjunct, &schema) => {
            let mut saw_key = false;
            let mut can_push = true;
            let rewritten = super::type_coercion::walk_expr(conjunct.clone(), &mut |expr| {
                match &expr {
                    PlanExpr::Column { index, .. } => {
                        if let Some(key @ PlanExpr::Column { .. }) = group_by.get(*index) {
                            saw_key = true;
                            return key.clone();
                        }
                        can_push = false;
                    }
                    // Below the aggregate, RANDOM would sample rows within a group.
                    PlanExpr::Function { name, .. } if super::is_volatile_function(name) => {
                        can_push = false;
                    }
                    _ => {}
                }
                expr
            });
            if !saw_key || !can_push {
                return Err((
                    L::Aggregate {
                        input,
                        group_by,
                        aggr_exprs,
                        schema,
                    },
                    conjunct,
                ));
            }
            Ok(L::Aggregate {
                input: Box::new(push_or_wrap(*input, rewritten)),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        L::Projection {
            input,
            exprs,
            schema,
        } if matches!(input.as_ref(), L::UnionAll { .. })
            || (matches!(input.as_ref(), L::Aggregate { .. })
                && exprs
                    .iter()
                    .all(|expr| matches!(expr, PlanExpr::Column { .. }))) =>
        {
            push_through_projection(*input, exprs, schema, conjunct)
        }
        L::Projection {
            input,
            exprs,
            schema,
        } if matches!(input.as_ref(), L::ProjectSet { .. })
            && !can_fail_on_a_row(&conjunct, &schema)
            && collect_column_indices(&conjunct)
                .iter()
                .all(|&index| matches!(exprs.get(index), Some(PlanExpr::Column { .. }))) =>
        {
            push_through_projection(*input, exprs, schema, conjunct)
        }
        // A conjunct that can fail stays above: a row without elements is
        // gone there, and would fail the query below.
        L::ProjectSet {
            input,
            srfs,
            schema,
        } if collect_column_indices(&conjunct)
            .iter()
            .all(|&index| index < schema.len() - srfs.len())
            && !is_volatile(&conjunct)
            && !can_fail_on_a_row(&conjunct, &schema) =>
        {
            Ok(LogicalPlan::rebuild_project_set(
                Box::new(push_or_wrap(*input, conjunct)),
                srfs,
                schema,
            ))
        }
        L::UnionAll { inputs } => {
            let mut schema = inputs.first().map(LogicalPlan::schema).unwrap_or_default();
            for input in inputs.iter().skip(1) {
                for (column, branch_column) in schema.iter_mut().zip(input.schema()) {
                    column.nullable |= branch_column.nullable;
                }
            }
            let mut kept = Vec::new();
            for input in inputs {
                let branch = match input {
                    L::Projection {
                        input,
                        exprs,
                        schema,
                    } => match push_through_projection(*input, exprs, schema, conjunct.clone()) {
                        Ok(plan) => plan,
                        Err((plan, predicate)) => push_or_wrap(plan, predicate),
                    },
                    other => push_or_wrap(other, conjunct.clone()),
                };
                if !branch_is_empty(&branch) {
                    kept.push(branch);
                }
            }
            let union = if kept.is_empty() {
                L::Projection {
                    input: Box::new(L::Limit {
                        input: Box::new(L::OneRow),
                        limit: Some(0),
                        offset: None,
                    }),
                    exprs: schema
                        .iter()
                        .map(|col| PlanExpr::Cast {
                            expr: Box::new(PlanExpr::Literal {
                                value: ScalarValue::Null,
                                span: None,
                            }),
                            data_type: col.data_type.clone(),
                            span: None,
                        })
                        .collect(),
                    schema: schema.clone(),
                }
            } else {
                L::UnionAll { inputs: kept }
            };
            if union.schema() == schema {
                Ok(union)
            } else {
                Ok(L::Projection {
                    exprs: schema
                        .iter()
                        .enumerate()
                        .map(|(index, col)| PlanExpr::Column {
                            index,
                            name: col.name.clone(),
                            span: None,
                        })
                        .collect(),
                    input: Box::new(union),
                    schema,
                })
            }
        }
        // SemiJoin / AntiJoin output schema = LEFT schema only, so any
        // predicate applied AFTER one can ONLY reference left cols.
        // It is therefore unconditionally safe to push the conjunct
        // into the left child. Big TPC-H Q21 win: outer filters
        // (o_orderstatus='F' AND l_receiptdate>l_commitdate AND
        // n_name='SAUDI ARABIA') currently sit above the SemiJoin /
        // AntiJoin pair, forcing the 4-way INNER join below to
        // produce millions of rows that the SemiJoin probe then
        // discards. With this push, those filters reach the inner
        // joins / scans and prune ~6M -> ~1000s of left rows.
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => match try_push_into(*left, conjunct) {
            Ok(new_left) => Ok(L::SemiJoin {
                left: Box::new(new_left),
                right,
                left_key,
                right_key,
                residual,
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids: Vec::new(),
            }),
            Err((unchanged_left, c)) => Err((
                L::SemiJoin {
                    left: Box::new(unchanged_left),
                    right,
                    left_key,
                    right_key,
                    residual,
                    dynamic_filter_ids: Vec::new(),
                    probe_side_filter_ids: Vec::new(),
                },
                c,
            )),
        },
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => match try_push_into(*left, conjunct) {
            Ok(new_left) => Ok(L::AntiJoin {
                left: Box::new(new_left),
                right,
                left_key,
                right_key,
                residual,
                probe_side_filter_ids: Vec::new(),
            }),
            Err((unchanged_left, c)) => Err((
                L::AntiJoin {
                    left: Box::new(unchanged_left),
                    right,
                    left_key,
                    right_key,
                    residual,
                    probe_side_filter_ids: Vec::new(),
                },
                c,
            )),
        },
        L::TableScan { ref schema, .. } => match rewrite_against(&conjunct, schema) {
            Some(resolved) => Ok(L::Filter {
                input: Box::new(plan),
                predicate: resolved,
            }),
            None => Err((plan, conjunct)),
        },
        // Stop at other Projections / Sort / Limit / SemiJoin /
        // AntiJoin / etc. The push_or_wrap caller will wrap with a
        // Filter at this level.
        other => Err((other, conjunct)),
    }
}

#[allow(clippy::result_large_err)]
fn push_through_projection(
    input: LogicalPlan,
    exprs: Vec<PlanExpr>,
    schema: Vec<ColumnInfo>,
    conjunct: PlanExpr,
) -> Result<LogicalPlan, (LogicalPlan, PlanExpr)> {
    let mut valid = true;
    let rewritten = super::type_coercion::walk_expr(conjunct.clone(), &mut |expr| {
        if let PlanExpr::Column { index, .. } = &expr {
            match exprs.get(*index) {
                Some(replacement) if safe_projection_expr(replacement) => replacement.clone(),
                _ => {
                    valid = false;
                    expr
                }
            }
        } else {
            expr
        }
    });
    if valid {
        Ok(LogicalPlan::Projection {
            input: Box::new(push_or_wrap(input, rewritten)),
            exprs,
            schema,
        })
    } else {
        Err((
            LogicalPlan::Projection {
                input: Box::new(input),
                exprs,
                schema,
            },
            conjunct,
        ))
    }
}

fn safe_projection_expr(expr: &PlanExpr) -> bool {
    match expr {
        PlanExpr::Column { .. } | PlanExpr::Literal { .. } => true,
        PlanExpr::Cast { expr: inner, .. }
            if matches!(inner.as_ref(), PlanExpr::Literal { .. }) =>
        {
            crate::optimizer::fold_constants(expr.clone()).is_ok()
        }
        _ => false,
    }
}

fn branch_is_empty(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            constant_filter_truth(predicate) == Some(false) || branch_is_empty(input)
        }
        LogicalPlan::Projection { input, .. } => branch_is_empty(input),
        _ => false,
    }
}

fn constant_filter_truth(expr: &PlanExpr) -> Option<bool> {
    use PlanExpr as E;
    let folded = crate::optimizer::fold_constants(expr.clone()).ok()?;
    match folded {
        E::Literal {
            value: ScalarValue::Boolean(value),
            ..
        } => Some(value),
        E::Literal {
            value: ScalarValue::Null,
            ..
        } => Some(false),
        E::IsNull { expr, .. } => constant_nullness(&expr),
        E::IsNotNull { expr, .. } => constant_nullness(&expr).map(|value| !value),
        E::BinaryOp {
            left, op, right, ..
        } => match op {
            BinaryOp::And => Some(constant_filter_truth(&left)? && constant_filter_truth(&right)?),
            BinaryOp::Or => Some(constant_filter_truth(&left)? || constant_filter_truth(&right)?),
            BinaryOp::Eq | BinaryOp::NotEq
                if constant_nullness(&left) == Some(true)
                    || constant_nullness(&right) == Some(true) =>
            {
                Some(false)
            }
            _ => None,
        },
        _ => None,
    }
}

fn constant_nullness(expr: &PlanExpr) -> Option<bool> {
    match expr {
        PlanExpr::Literal { value, .. } => Some(matches!(value, ScalarValue::Null)),
        PlanExpr::Cast { expr, .. } if constant_nullness(expr) == Some(true) => Some(true),
        _ => None,
    }
}

/// Whether evaluating `expr` over rows of `schema` can raise an error that
/// depends on the row: a narrowing or parsing cast, a function call or
/// arithmetic over a column. Such a conjunct must not run ahead of a guard
/// written before it. A cast of a literal does not count (it fails for
/// every row or none), nor does a widening cast, nor a scalar subquery
/// (evaluated once, before the filter).
fn can_fail_on_a_row(expr: &PlanExpr, schema: &[ColumnInfo]) -> bool {
    use PlanExpr as E;
    let fails = |e: &PlanExpr| can_fail_on_a_row(e, schema);
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Wildcard
        | E::ScalarSubquery { .. } => false,
        E::Cast {
            expr: inner,
            data_type,
            ..
        } => {
            let lossless =
                static_type(inner, schema).is_some_and(|from| cast_cannot_fail(&from, data_type));
            (references_a_column(inner) && !lossless) || fails(inner)
        }
        E::Function { args, .. } => args.iter().any(references_a_column) || args.iter().any(fails),
        E::BinaryOp {
            left, op, right, ..
        } => {
            let arithmetic = matches!(
                op,
                BinaryOp::Plus
                    | BinaryOp::Minus
                    | BinaryOp::Multiply
                    | BinaryOp::Divide
                    | BinaryOp::Modulo
            );
            (arithmetic && (references_a_column(left) || references_a_column(right)))
                || fails(left)
                || fails(right)
        }
        E::UnaryOp { expr, .. } | E::IsNull { expr, .. } | E::IsNotNull { expr, .. } => fails(expr),
        E::Between {
            expr, low, high, ..
        } => fails(expr) || fails(low) || fails(high),
        E::InList { expr, list, .. } => fails(expr) || list.iter().any(fails),
        E::Array { elements, .. } => elements.iter().any(fails),
        E::ArrayContains { expr, array, .. } => fails(expr) || fails(array),
        // An index out of range is NULL and an unknown field a plan-time
        // error, so only the operands can fail on a row.
        E::ArrayElement(pair) => fails(&pair.0) || fails(&pair.1),
        E::GetField(pair) => fails(&pair.0),
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(fails)
                || when_clauses.iter().any(|(w, t)| fails(w) || fails(t))
                || else_result.as_deref().is_some_and(fails)
        }
    }
}

fn static_type(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<DataType> {
    match expr {
        PlanExpr::Column { index, .. } => schema.get(*index).map(|c| c.data_type.clone()),
        PlanExpr::Cast { data_type, .. } => Some(data_type.cast_result_type()),
        _ => None,
    }
}

/// Whether every value of `from` has a value in `to`: the widening casts
/// type coercion adds (INTEGER to BIGINT or DECIMAL, a wider DECIMAL), any
/// cast to a string without a length, and the casts to VARCHAR(n) of a
/// string (cut to `n`) or of an integer whose digits and sign fit.
pub(crate) fn cast_cannot_fail(from: &DataType, to: &DataType) -> bool {
    use DataType as T;
    let int_digits = |t: &T| match t {
        T::Int8 => Some(3),
        T::Int16 => Some(5),
        T::Int32 => Some(10),
        T::Int64 => Some(19),
        _ => None,
    };
    let decimal = |t: &T| match t {
        T::Decimal128 { precision, scale } | T::Decimal64 { precision, scale } => {
            Some((*precision as i32, *scale as i32))
        }
        _ => None,
    };
    if from == to || matches!(to, T::Utf8 | T::LargeUtf8) {
        return true;
    }
    if let T::Varchar(length) = to {
        return matches!(from, T::Utf8 | T::LargeUtf8 | T::Char(_))
            || int_digits(from).is_some_and(|digits| *length > digits as u32);
    }
    match (int_digits(from), int_digits(to)) {
        (Some(f), Some(t)) => return f <= t,
        (Some(_), None) if matches!(to, T::Float32 | T::Float64) => return true,
        _ => {}
    }
    match (int_digits(from), decimal(from), decimal(to)) {
        (Some(digits), _, Some((p, s))) => digits <= p - s,
        (_, Some((fp, fs)), Some((tp, ts))) => ts >= fs && tp - ts >= fp - fs,
        _ => false,
    }
}

fn references_a_column(expr: &PlanExpr) -> bool {
    use PlanExpr as E;
    match expr {
        E::Column { .. } => true,
        E::Literal { .. } | E::Parameter { .. } | E::Wildcard => false,
        E::ScalarSubquery { .. } => false,
        E::Cast { expr, .. }
        | E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. } => references_a_column(expr),
        E::BinaryOp { left, right, .. } => references_a_column(left) || references_a_column(right),
        E::Function { args, .. } => args.iter().any(references_a_column),
        E::Between {
            expr, low, high, ..
        } => references_a_column(expr) || references_a_column(low) || references_a_column(high),
        E::InList { expr, list, .. } => {
            references_a_column(expr) || list.iter().any(references_a_column)
        }
        E::Array { elements, .. } => elements.iter().any(references_a_column),
        E::ArrayContains { expr, array, .. } => {
            references_a_column(expr) || references_a_column(array)
        }
        E::ArrayElement(pair) => references_a_column(&pair.0) || references_a_column(&pair.1),
        E::GetField(pair) => references_a_column(&pair.0),
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(references_a_column)
                || when_clauses
                    .iter()
                    .any(|(w, t)| references_a_column(w) || references_a_column(t))
                || else_result.as_deref().is_some_and(references_a_column)
        }
    }
}

/// The schema of the `TableScan` under `plan` when `plan` is that scan or a
/// stack of `Filter`s over it.
fn scan_under_filters(plan: &LogicalPlan) -> Option<&[ColumnInfo]> {
    match plan {
        LogicalPlan::TableScan { schema, .. } => Some(schema),
        LogicalPlan::Filter { input, .. } => scan_under_filters(input),
        _ => None,
    }
}

/// Wrap `plan` with a `Filter(conjunct)` at this level — used as the
/// terminal case when `try_push_into` cannot recurse deeper.
fn push_or_wrap(plan: LogicalPlan, conjunct: PlanExpr) -> LogicalPlan {
    match try_push_into(plan, conjunct) {
        Ok(p) => p,
        Err((p, c)) => LogicalPlan::Filter {
            input: Box::new(p),
            predicate: c,
        },
    }
}

// ---------------------------------------------------------------------------
// AND splitting / combining
// ---------------------------------------------------------------------------

/// Flatten a tree of `AND`s into a flat list of conjuncts. AFTER the
/// flatten, every conjunct that is a top-level `OR` is checked for
/// common AND-conjuncts across its disjuncts; any found are hoisted
/// out as additional top-level conjuncts and the OR is simplified.
///
/// Example (Q19's `WHERE`):
/// ```text
/// (p_brand='12' AND p_container IN (...) AND l_shipmode IN ('AIR','AIR REG') AND l_shipinstruct='DELIVER IN PERSON')
///  OR
/// (p_brand='23' AND p_container IN (...) AND l_shipmode IN ('AIR','AIR REG') AND l_shipinstruct='DELIVER IN PERSON')
///  OR
/// (p_brand='34' AND p_container IN (...) AND l_shipmode IN ('AIR','AIR REG') AND l_shipinstruct='DELIVER IN PERSON')
/// ```
///
/// yields three top-level conjuncts: `l_shipmode IN ('AIR','AIR REG')`,
/// `l_shipinstruct='DELIVER IN PERSON'`, and a simplified OR keeping
/// the per-brand parts. The first two are now pushable to lineitem.
fn split_and(predicate: PlanExpr) -> Vec<PlanExpr> {
    let mut conjuncts = Vec::new();
    walk_and(predicate, &mut conjuncts);
    // Factor common AND across OR branches for any OR-shaped conjuncts.
    let mut result = Vec::new();
    for c in conjuncts {
        if matches!(
            &c,
            PlanExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        ) {
            match factor_or_common_ands(c) {
                FactorResult::None(orig) => result.push(orig),
                FactorResult::AllCommon(commons) => result.extend(commons),
                FactorResult::Partial { commons, residual } => {
                    result.extend(commons);
                    result.push(residual);
                }
            }
        } else {
            result.push(c);
        }
    }
    result
}

fn walk_and(e: PlanExpr, out: &mut Vec<PlanExpr>) {
    match e {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            walk_and(*left, out);
            walk_and(*right, out);
        }
        other => out.push(other),
    }
}

enum FactorResult {
    /// No common conjuncts found; return the OR unchanged.
    None(PlanExpr),
    /// Every disjunct's conjuncts were entirely common — the OR
    /// reduces to just the common conjuncts (each disjunct becomes
    /// `true` after removal, OR of trues is true).
    ///
    /// Conservative: we keep the OR for safety in that case unless
    /// `commons` covers all disjuncts' ALL conjuncts. See implementation.
    AllCommon(Vec<PlanExpr>),
    /// Some conjuncts were common, others stay inside a simplified OR.
    Partial {
        commons: Vec<PlanExpr>,
        residual: PlanExpr,
    },
}

/// Flatten a tree of `OR`s into a flat list of disjuncts.
fn split_or(predicate: PlanExpr) -> Vec<PlanExpr> {
    let mut out = Vec::new();
    walk_or(predicate, &mut out);
    out
}

fn walk_or(e: PlanExpr, out: &mut Vec<PlanExpr>) {
    match e {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => {
            walk_or(*left, out);
            walk_or(*right, out);
        }
        other => out.push(other),
    }
}

/// Joins `disjuncts` into `d0 OR d1 OR … OR dN`.
fn combine_or(disjuncts: Vec<PlanExpr>) -> PlanExpr {
    PlanExpr::disjunction(disjuncts).expect("combine_or: empty disjuncts")
}

/// Attempt to factor common AND-conjuncts out of an OR's disjuncts.
///
/// Two factoring paths run together:
///
/// 1. **Structural factoring** — conjuncts that appear (index-aware
///    structural-equal) in EVERY disjunct are hoisted out and stripped
///    from each branch. Example: Q19's `l_shipinstruct = 'DELIVER IN
///    PERSON'` appears in all 3 disjuncts → moved out as a top-level
///    AND. The OR shrinks.
///
/// 2. **Per-column weakening** — for each single-column signature
///    (`{name, index}`) present in the OR, take each disjunct's
///    sub-AND of conjuncts on that column and OR them. The result is
///    a necessary condition implied by every disjunct, safe to add as
///    an extra top-level AND-conjunct. Example: Q07's
///    `(n1.n_name = 'F' AND n2.n_name = 'G') OR (n1.n_name = 'G' AND
///    n2.n_name = 'F')` derives `(n1.n_name = 'F' OR n1.n_name = 'G')
///    AND (n2.n_name = 'F' OR n2.n_name = 'G')` — each pushable to
///    its respective nation alias scan. The original OR stays at the
///    join level for full correctness (the weakening doesn't replace
///    it, just adds a pre-filter).
fn factor_or_common_ands(expr: PlanExpr) -> FactorResult {
    let disjuncts = split_or(expr);
    if disjuncts.len() < 2 {
        return FactorResult::None(combine_or(disjuncts));
    }
    let per_branch: Vec<Vec<PlanExpr>> = disjuncts
        .iter()
        .map(|d| {
            let mut v = Vec::new();
            walk_and(d.clone(), &mut v);
            v
        })
        .collect();

    // ── Path 1: structural factoring ──
    let first = &per_branch[0];
    let mut commons: Vec<PlanExpr> = Vec::new();
    for candidate in first {
        if commons.iter().any(|c| expr_struct_eq(c, candidate)) {
            continue;
        }
        let in_every = per_branch[1..]
            .iter()
            .all(|branch| branch.iter().any(|c| expr_struct_eq(c, candidate)));
        if in_every {
            commons.push(candidate.clone());
        }
    }

    // ── Path 2: per-column weakening ──
    let weakenings = derive_per_column_weakenings(&per_branch);

    if commons.is_empty() && weakenings.is_empty() {
        return FactorResult::None(combine_or(disjuncts));
    }

    // Strip the EXACT structural commons from each branch (weakenings
    // are derived predicates that don't change the original OR).
    let stripped: Vec<Vec<PlanExpr>> = per_branch
        .iter()
        .map(|branch| {
            branch
                .iter()
                .filter(|c| !commons.iter().any(|cm| expr_struct_eq(c, cm)))
                .cloned()
                .collect()
        })
        .collect();

    // Merge commons + weakenings (dedupe by structural equality so we
    // never emit the same predicate twice).
    let mut merged: Vec<PlanExpr> = Vec::new();
    for c in commons.into_iter().chain(weakenings) {
        if !merged.iter().any(|m| expr_struct_eq(m, &c)) {
            merged.push(c);
        }
    }

    // If ANY branch becomes empty after structural stripping, the OR
    // collapses to `true`. Only the hoisted predicates remain.
    if stripped.iter().any(|b| b.is_empty()) {
        return FactorResult::AllCommon(merged);
    }

    // Otherwise rebuild OR from stripped branches and emit alongside
    // the hoisted predicates. Drop the residual if a hoisted weakening
    // is already structurally identical to it (avoids emitting the
    // same `b=2 OR b=3` twice when structural commons happened to
    // strip everything outside that signature).
    let residual_branches: Vec<PlanExpr> = stripped.into_iter().map(combine_and).collect();
    let residual = combine_or(residual_branches);
    if merged.iter().any(|m| expr_struct_eq(m, &residual)) {
        return FactorResult::AllCommon(merged);
    }
    FactorResult::Partial {
        commons: merged,
        residual,
    }
}

/// For each single-column signature `(name, index)` referenced by any
/// disjunct's conjunct list, gather each disjunct's matching sub-AND
/// of conjuncts and emit `(sub_and_d1) OR (sub_and_d2) OR ...` as a
/// derived weakening predicate (implied by every disjunct, hence by
/// the whole OR).
///
/// Skips signatures where any disjunct has zero conjuncts of that
/// signature — that branch puts no constraint on the column, so any
/// derived predicate would be too restrictive.
fn derive_per_column_weakenings(per_branch: &[Vec<PlanExpr>]) -> Vec<PlanExpr> {
    use std::collections::BTreeSet;

    // Collect single-column signatures referenced by any conjunct.
    let mut signatures: BTreeSet<(String, usize)> = BTreeSet::new();
    for branch in per_branch {
        for c in branch {
            let cols = collect_column_index_set(c);
            if cols.len() == 1 {
                signatures.insert(cols.into_iter().next().unwrap());
            }
        }
    }

    let mut derived = Vec::new();
    for sig in signatures {
        let mut per_branch_q: Vec<PlanExpr> = Vec::with_capacity(per_branch.len());
        let mut all_branches_constrain = true;
        for branch in per_branch {
            let matching: Vec<PlanExpr> = branch
                .iter()
                .filter(|c| {
                    let cols = collect_column_index_set(c);
                    cols.len() == 1 && cols.contains(&sig)
                })
                .cloned()
                .collect();
            if matching.is_empty() {
                all_branches_constrain = false;
                break;
            }
            per_branch_q.push(combine_and(matching));
        }
        if !all_branches_constrain {
            continue;
        }
        // Skip if all per-branch Qs are structurally identical — the
        // structural-eq path will (or already did) emit it.
        let first_q = &per_branch_q[0];
        let all_identical = per_branch_q[1..].iter().all(|q| expr_struct_eq(q, first_q));
        if all_identical {
            continue;
        }
        derived.push(combine_or(per_branch_q));
    }
    derived
}

/// Collect the set of `(column_name, column_index)` referenced by
/// `expr`. Uses the same walker as `collect_column_names` but
/// preserves indices so self-join aliases can be distinguished.
fn collect_column_index_set(expr: &PlanExpr) -> std::collections::BTreeSet<(String, usize)> {
    let mut set = std::collections::BTreeSet::new();
    visit_column_pairs(expr, &mut |name, idx| {
        set.insert((name.to_string(), idx));
    });
    set
}

fn visit_column_pairs<F: FnMut(&str, usize)>(expr: &PlanExpr, callback: &mut F) {
    use PlanExpr as E;
    match expr {
        E::Column { name, index, .. } => callback(name, *index),
        E::BinaryOp { left, right, .. } => {
            visit_column_pairs(left, callback);
            visit_column_pairs(right, callback);
        }
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => visit_column_pairs(expr, callback),
        E::Between {
            expr, low, high, ..
        } => {
            visit_column_pairs(expr, callback);
            visit_column_pairs(low, callback);
            visit_column_pairs(high, callback);
        }
        E::InList { expr, list, .. } => {
            visit_column_pairs(expr, callback);
            for item in list {
                visit_column_pairs(item, callback);
            }
        }
        E::Array { elements, .. } => {
            for item in elements {
                visit_column_pairs(item, callback);
            }
        }
        E::ArrayContains { expr, array, .. } => {
            visit_column_pairs(expr, callback);
            visit_column_pairs(array, callback);
        }
        E::ArrayElement(pair) => {
            visit_column_pairs(&pair.0, callback);
            visit_column_pairs(&pair.1, callback);
        }
        E::GetField(pair) => visit_column_pairs(&pair.0, callback),
        E::Function { args, order_by, .. } => {
            for a in args {
                visit_column_pairs(a, callback);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                visit_column_pairs(&s.expr, callback);
            }
        }
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                visit_column_pairs(o, callback);
            }
            for (cond, res) in when_clauses {
                visit_column_pairs(cond, callback);
                visit_column_pairs(res, callback);
            }
            if let Some(e) = else_result {
                visit_column_pairs(e, callback);
            }
        }
        E::ScalarSubquery { .. } | E::Literal { .. } | E::Wildcard | E::Parameter { .. } => {}
    }
}

/// Structural equality of two `PlanExpr` trees, ignoring source spans
/// but comparing column INDICES (not just names) so self-join aliases
/// stay distinguishable.
fn expr_struct_eq(a: &PlanExpr, b: &PlanExpr) -> bool {
    use PlanExpr as E;
    match (a, b) {
        (
            E::Column {
                index: i1,
                name: n1,
                ..
            },
            E::Column {
                index: i2,
                name: n2,
                ..
            },
        ) => i1 == i2 && n1 == n2,
        (E::Literal { value: v1, .. }, E::Literal { value: v2, .. }) => v1 == v2,
        (
            E::BinaryOp {
                left: l1,
                op: o1,
                right: r1,
                ..
            },
            E::BinaryOp {
                left: l2,
                op: o2,
                right: r2,
                ..
            },
        ) => o1 == o2 && expr_struct_eq(l1, l2) && expr_struct_eq(r1, r2),
        (
            E::UnaryOp {
                op: o1, expr: e1, ..
            },
            E::UnaryOp {
                op: o2, expr: e2, ..
            },
        ) => o1 == o2 && expr_struct_eq(e1, e2),
        (E::IsNull { expr: e1, .. }, E::IsNull { expr: e2, .. }) => expr_struct_eq(e1, e2),
        (E::IsNotNull { expr: e1, .. }, E::IsNotNull { expr: e2, .. }) => expr_struct_eq(e1, e2),
        (
            E::Between {
                expr: e1,
                negated: n1,
                low: l1,
                high: h1,
                ..
            },
            E::Between {
                expr: e2,
                negated: n2,
                low: l2,
                high: h2,
                ..
            },
        ) => n1 == n2 && expr_struct_eq(e1, e2) && expr_struct_eq(l1, l2) && expr_struct_eq(h1, h2),
        (
            E::InList {
                expr: e1,
                list: l1,
                negated: n1,
                ..
            },
            E::InList {
                expr: e2,
                list: l2,
                negated: n2,
                ..
            },
        ) => {
            n1 == n2
                && expr_struct_eq(e1, e2)
                && l1.len() == l2.len()
                && l1.iter().zip(l2.iter()).all(|(x, y)| expr_struct_eq(x, y))
        }
        (
            E::Cast {
                expr: e1,
                data_type: dt1,
                ..
            },
            E::Cast {
                expr: e2,
                data_type: dt2,
                ..
            },
        ) => dt1 == dt2 && expr_struct_eq(e1, e2),
        (
            E::Function {
                name: n1,
                args: a1,
                distinct: d1,
                order_by: o1,
                ..
            },
            E::Function {
                name: n2,
                args: a2,
                distinct: d2,
                order_by: o2,
                ..
            },
        ) => {
            let (o1, o2) = (
                o1.as_deref().map_or(&[][..], Vec::as_slice),
                o2.as_deref().map_or(&[][..], Vec::as_slice),
            );
            n1 == n2
                && d1 == d2
                && a1.len() == a2.len()
                && a1.iter().zip(a2.iter()).all(|(x, y)| expr_struct_eq(x, y))
                && o1.len() == o2.len()
                && o1.iter().zip(o2).all(|(x, y)| {
                    x.asc == y.asc
                        && x.nulls_first == y.nulls_first
                        && expr_struct_eq(&x.expr, &y.expr)
                })
        }
        (E::Wildcard, E::Wildcard) => true,
        (
            E::Parameter {
                index: i1,
                type_hint: t1,
                ..
            },
            E::Parameter {
                index: i2,
                type_hint: t2,
                ..
            },
        ) => i1 == i2 && t1 == t2,
        // Subqueries and CASE: conservative inequality — never factor.
        (E::ScalarSubquery { .. }, E::ScalarSubquery { .. }) => false,
        (E::CaseExpr { .. }, E::CaseExpr { .. }) => false,
        _ => false,
    }
}

/// Joins `conjuncts` into `c0 AND c1 AND … AND cN`. Panics if
/// `conjuncts` is empty (caller's invariant: only invoked when at
/// least one conjunct survived).
pub(super) fn combine_and(conjuncts: Vec<PlanExpr>) -> PlanExpr {
    PlanExpr::conjunction(conjuncts).expect("combine_and: empty conjuncts")
}

// ---------------------------------------------------------------------------
// Column-name helpers (mirror of `join_reorder.rs` helpers)
// ---------------------------------------------------------------------------

fn collect_column_names(expr: &PlanExpr) -> Vec<String> {
    let mut out = Vec::new();
    visit_column_names(expr, &mut |n| out.push(n.to_string()));
    out
}

/// Collect every column index referenced by `expr`. Used for
/// INDEX-based join routing in `try_push_into` (a column at index
/// `i` belongs to left when `i < left_schema.len()`).
fn collect_column_indices(expr: &PlanExpr) -> Vec<usize> {
    let mut out = Vec::new();
    visit_column_pairs(expr, &mut |_, idx| out.push(idx));
    out
}

pub(super) fn is_spanning_equality(expr: &PlanExpr, left_len: usize) -> bool {
    let PlanExpr::BinaryOp {
        left,
        op: BinaryOp::Eq,
        right,
        ..
    } = expr
    else {
        return false;
    };
    let left_cols = collect_column_indices(left);
    let right_cols = collect_column_indices(right);
    !left_cols.is_empty()
        && !right_cols.is_empty()
        && ((left_cols.iter().all(|&i| i < left_len) && right_cols.iter().all(|&i| i >= left_len))
            || (left_cols.iter().all(|&i| i >= left_len)
                && right_cols.iter().all(|&i| i < left_len)))
}

fn visit_column_names<F: FnMut(&str)>(expr: &PlanExpr, callback: &mut F) {
    use PlanExpr as E;
    match expr {
        E::Column { name, .. } => callback(name),
        E::BinaryOp { left, right, .. } => {
            visit_column_names(left, callback);
            visit_column_names(right, callback);
        }
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => visit_column_names(expr, callback),
        E::Between {
            expr, low, high, ..
        } => {
            visit_column_names(expr, callback);
            visit_column_names(low, callback);
            visit_column_names(high, callback);
        }
        E::InList { expr, list, .. } => {
            visit_column_names(expr, callback);
            for item in list {
                visit_column_names(item, callback);
            }
        }
        E::Array { elements, .. } => {
            for item in elements {
                visit_column_names(item, callback);
            }
        }
        E::ArrayContains { expr, array, .. } => {
            visit_column_names(expr, callback);
            visit_column_names(array, callback);
        }
        E::ArrayElement(pair) => {
            visit_column_names(&pair.0, callback);
            visit_column_names(&pair.1, callback);
        }
        E::GetField(pair) => visit_column_names(&pair.0, callback),
        E::Function { args, order_by, .. } => {
            for a in args {
                visit_column_names(a, callback);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                visit_column_names(&s.expr, callback);
            }
        }
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                visit_column_names(o, callback);
            }
            for (cond, res) in when_clauses {
                visit_column_names(cond, callback);
                visit_column_names(res, callback);
            }
            if let Some(e) = else_result {
                visit_column_names(e, callback);
            }
        }
        E::ScalarSubquery { .. } | E::Literal { .. } | E::Wildcard | E::Parameter { .. } => {}
    }
}

/// Re-resolves `Column { name, index }` against `schema` by name.
/// Returns `None` if any name is missing or `schema` has duplicate
/// names (ambiguous lookup).
fn rewrite_against(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<PlanExpr> {
    let mut seen = HashSet::new();
    for c in schema {
        if !seen.insert(c.name.as_str()) {
            return None;
        }
    }
    rewrite_expr(expr, schema)
}

/// Translate a preserved-input filter into filled-input coordinates.
fn outer_key_filter(
    condition: &JoinCondition,
    join_indices: &[usize],
    resolved: &PlanExpr,
    preserved: &[ColumnInfo],
    filled: &[ColumnInfo],
    filled_offset: usize,
) -> Option<PlanExpr> {
    let JoinCondition::On(on) = condition else {
        return None;
    };
    let key = *join_indices.first()?;
    if !join_indices.iter().all(|&i| i == key) || can_fail_on_a_row(resolved, preserved) {
        return None;
    }
    let mut terms = Vec::new();
    walk_and(on.clone(), &mut terms);
    let (target_index, target_column) = terms.iter().find_map(|term| {
        let PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = term
        else {
            return None;
        };
        let (PlanExpr::Column { index: a, .. }, PlanExpr::Column { index: b, .. }) =
            (left.as_ref(), right.as_ref())
        else {
            return None;
        };
        let peer = if *a == key {
            b
        } else if *b == key {
            a
        } else {
            return None;
        };
        let index = peer.checked_sub(filled_offset)?;
        filled.get(index).map(|column| (index, column))
    })?;
    // Equal floating-point keys may have different signs on zero.
    if matches!(
        target_column.data_type,
        DataType::Float32 | DataType::Float64
    ) {
        return None;
    }
    let mut safe = true;
    let copy = super::type_coercion::walk_expr(resolved.clone(), &mut |mut expr| {
        match &mut expr {
            PlanExpr::Column { name, index, .. } => {
                safe &= preserved[*index].data_type == target_column.data_type;
                name.clone_from(&target_column.name);
                *index = target_index;
            }
            PlanExpr::Function { name, .. } if super::is_volatile_function(name) => safe = false,
            _ => {}
        }
        expr
    });
    safe.then_some(copy)
}

/// Whether `expr` calls a function such as `random()`.
fn is_volatile(expr: &PlanExpr) -> bool {
    let mut volatile = false;
    super::type_coercion::walk_expr(expr.clone(), &mut |expr| {
        if let PlanExpr::Function { name, .. } = &expr {
            volatile |= super::is_volatile_function(name);
        }
        expr
    });
    volatile
}

fn rewrite_join_child(expr: &PlanExpr, schema: &[ColumnInfo], offset: usize) -> Option<PlanExpr> {
    crate::analyzer::join_reorder::rewrite_expr(expr, &mut |name, index| {
        let child_index = index.checked_sub(offset)?;
        if schema.get(child_index)?.name != name {
            return None;
        }
        Some(child_index)
    })
}

fn rewrite_expr(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<PlanExpr> {
    use PlanExpr as E;
    Some(match expr {
        E::Column { name, span, .. } => {
            let idx = schema.iter().position(|c| &c.name == name)?;
            E::Column {
                index: idx,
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
            left: Box::new(rewrite_expr(left, schema)?),
            op: *op,
            right: Box::new(rewrite_expr(right, schema)?),
            span: *span,
        },
        E::UnaryOp { op, expr, span } => E::UnaryOp {
            op: *op,
            expr: Box::new(rewrite_expr(expr, schema)?),
            span: *span,
        },
        E::IsNull { expr, span } => E::IsNull {
            expr: Box::new(rewrite_expr(expr, schema)?),
            span: *span,
        },
        E::IsNotNull { expr, span } => E::IsNotNull {
            expr: Box::new(rewrite_expr(expr, schema)?),
            span: *span,
        },
        E::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => E::Between {
            expr: Box::new(rewrite_expr(expr, schema)?),
            negated: *negated,
            low: Box::new(rewrite_expr(low, schema)?),
            high: Box::new(rewrite_expr(high, schema)?),
            span: *span,
        },
        E::InList {
            expr,
            list,
            negated,
            span,
        } => E::InList {
            expr: Box::new(rewrite_expr(expr, schema)?),
            list: list
                .iter()
                .map(|e| rewrite_expr(e, schema))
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
            rewrite_expr(e, schema).ok_or(())
        })
        .ok()?,
        E::ArrayElement(pair) => {
            crate::try_map_array_element_ref(pair, |e| rewrite_expr(e, schema).ok_or(())).ok()?
        }
        E::GetField(pair) => {
            crate::try_map_get_field_ref(pair, |e| rewrite_expr(e, schema).ok_or(())).ok()?
        }
        E::Array {
            elements,
            element_type,
            span,
        } => E::Array {
            elements: elements
                .iter()
                .map(|e| rewrite_expr(e, schema))
                .collect::<Option<Vec<_>>>()?,
            element_type: element_type.clone(),
            span: *span,
        },
        E::Cast {
            expr,
            data_type,
            span,
        } => E::Cast {
            expr: Box::new(rewrite_expr(expr, schema)?),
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
                rewrite_expr(e, schema)
            })?,
            name: name.clone(),
            args: args
                .iter()
                .map(|a| rewrite_expr(a, schema))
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
                Some(o) => Some(Box::new(rewrite_expr(o, schema)?)),
                None => None,
            },
            when_clauses: when_clauses
                .iter()
                .map(|(c, r)| Some((rewrite_expr(c, schema)?, rewrite_expr(r, schema)?)))
                .collect::<Option<Vec<_>>>()?,
            else_result: match else_result {
                Some(e) => Some(Box::new(rewrite_expr(e, schema)?)),
                None => None,
            },
            span: *span,
        },
        E::ScalarSubquery { subplan, span } => E::ScalarSubquery {
            subplan: subplan.clone(),
            span: *span,
        },
        E::Wildcard => E::Wildcard,
        E::Parameter {
            index,
            type_hint,
            span,
        } => E::Parameter {
            index: *index,
            type_hint: type_hint.clone(),
            span: *span,
        },
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{DataType, TableReference};

    fn col(name: &str, idx: usize) -> PlanExpr {
        PlanExpr::Column {
            index: idx,
            name: name.to_string(),
            span: None,
        }
    }

    fn lit_i32(v: i32) -> PlanExpr {
        PlanExpr::Literal {
            value: arneb_common::types::ScalarValue::Int32(v),
            span: None,
        }
    }

    fn eq(l: PlanExpr, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::Eq,
            right: Box::new(r),
            span: None,
        }
    }

    fn and(l: PlanExpr, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::And,
            right: Box::new(r),
            span: None,
        }
    }

    fn scan(table: &str, cols: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(table),
            schema: cols
                .iter()
                .map(|n| ColumnInfo {
                    name: n.to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn differs(l: PlanExpr, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::NotEq,
            right: Box::new(r),
            span: None,
        }
    }

    /// `12 / column = i`, which fails where the column is zero.
    fn divided(column: PlanExpr, i: i32) -> PlanExpr {
        let quotient = PlanExpr::BinaryOp {
            left: Box::new(lit_i32(12)),
            op: BinaryOp::Divide,
            right: Box::new(column),
            span: None,
        };
        eq(quotient, lit_i32(i))
    }

    fn texts(conjuncts: &[PlanExpr]) -> Vec<String> {
        conjuncts.iter().map(|c| c.to_string()).collect()
    }

    #[test]
    fn a_list_up_to_the_limit_is_pushed_one_by_one() {
        let table = scan("t", &["a", "b"]);
        let conjuncts: Vec<PlanExpr> = (0..MAX_SINGLE_FILTERS)
            .map(|i| match i % 2 {
                0 => differs(col("a", 0), lit_i32(i as i32)),
                _ => divided(col("b", 1), i as i32),
            })
            .collect();
        let (pushed, kept) = conjuncts_to_push(conjuncts.clone(), &table);
        assert_eq!(pushed, conjuncts);
        assert_eq!(kept, vec![]);
    }

    /// What cannot fail comes first, joined by the columns it reads. What can
    /// fail keeps the order of the text, so its guards are still before it.
    #[test]
    fn a_longer_list_is_joined_before_it_is_pushed() {
        let table = scan("t", &["a", "b"]);
        let (a, b) = (|| col("a", 0), || col("b", 1));
        let mut conjuncts = vec![
            divided(b(), 1),
            divided(b(), 2),
            divided(a(), 3),
            divided(b(), 4),
            eq(a(), b()),
        ];
        let numbers = 0..MAX_SINGLE_FILTERS as i32;
        for i in numbers.clone() {
            conjuncts.push(differs(b(), lit_i32(i)));
            conjuncts.push(differs(a(), lit_i32(i)));
        }
        let (pushed, kept) = conjuncts_to_push(conjuncts, &table);
        let list = |column: &str| {
            let terms: Vec<String> = numbers
                .clone()
                .map(|i| format!("{column} != {i}"))
                .collect();
            terms.join(" AND ")
        };
        assert_eq!(
            texts(&pushed),
            [
                "a = b".to_string(),
                list("b"),
                list("a"),
                "12 / b = 1 AND 12 / b = 2".to_string(),
                "12 / a = 3".to_string(),
                "12 / b = 4".to_string(),
            ]
        );
        assert_eq!(kept, vec![]);
    }

    #[test]
    fn what_is_still_too_many_stays_in_the_filter() {
        let names: Vec<String> = (0..500).map(|i| format!("c{i}")).collect();
        let table = scan("t", &names.iter().map(String::as_str).collect::<Vec<_>>());
        let conjuncts: Vec<PlanExpr> = (0..500)
            .map(|i| divided(col(&names[i], i), i as i32))
            .collect();
        let (pushed, kept) = conjuncts_to_push(conjuncts.clone(), &table);
        assert_eq!(pushed, conjuncts[..MAX_SINGLE_FILTERS]);
        assert_eq!(kept, conjuncts[MAX_SINGLE_FILTERS..]);
    }

    /// A conjunct that can fail on a row (a narrowing cast) runs after the
    /// guard written before it; a widening cast cannot fail and is still
    /// pushed down to the scan.
    #[test]
    fn a_conjunct_that_can_fail_runs_after_the_guard_before_it() {
        let cast = |data_type: DataType| PlanExpr::Cast {
            expr: Box::new(col("b", 1)),
            data_type,
            span: None,
        };
        let guard = eq(col("a", 0), lit_i32(1));
        let narrowing = eq(cast(DataType::Int8), lit_i32(1));
        let widening = eq(cast(DataType::Int64), lit_i32(1));
        let filter = LogicalPlan::Filter {
            input: Box::new(scan("t", &["a", "b"])),
            predicate: and(and(guard.clone(), narrowing.clone()), widening.clone()),
        };
        // Top-down: the filter that runs last comes first.
        let mut order = Vec::new();
        let mut node = push_down(filter);
        while let LogicalPlan::Filter { input, predicate } = node {
            order.push(predicate);
            node = *input;
        }
        assert!(matches!(node, LogicalPlan::TableScan { .. }));
        assert_eq!(order, vec![narrowing, guard, widening]);
    }

    /// With two guards already stacked on the scan, the failing conjunct
    /// still runs after both of them, not between them.
    #[test]
    fn a_conjunct_that_can_fail_runs_after_every_guard_before_it() {
        let narrowing = eq(
            PlanExpr::Cast {
                expr: Box::new(col("b", 1)),
                data_type: DataType::Int8,
                span: None,
            },
            lit_i32(1),
        );
        let first = eq(col("a", 0), lit_i32(1));
        let second = eq(col("a", 0), lit_i32(2));
        let filter = LogicalPlan::Filter {
            input: Box::new(scan("t", &["a", "b"])),
            predicate: and(and(first.clone(), second.clone()), narrowing.clone()),
        };
        let mut order = Vec::new();
        let mut node = push_down(filter);
        while let LogicalPlan::Filter { input, predicate } = node {
            order.push(predicate);
            node = *input;
        }
        assert!(matches!(node, LogicalPlan::TableScan { .. }));
        assert_eq!(order.first(), Some(&narrowing));
        assert_eq!(order.len(), 3);
    }

    #[test]
    fn split_and_flat() {
        let e = and(
            and(eq(col("a", 0), lit_i32(1)), eq(col("b", 1), lit_i32(2))),
            eq(col("c", 2), lit_i32(3)),
        );
        let conjuncts = split_and(e);
        assert_eq!(conjuncts.len(), 3);
    }

    #[test]
    fn pushdown_filter_above_inner_join_routes_to_left() {
        // SELECT * FROM left l JOIN right r ON l.k = r.k WHERE l.a = 1
        let left = scan("left", &["k", "a"]);
        let right = scan("right", &["k", "b"]);
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: crate::plan::JoinCondition::On(eq(col("k", 0), col("k", 2))),
            dynamic_filter_ids: Vec::new(),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: eq(col("a", 1), lit_i32(1)),
        };
        let out = push_down(filter);
        // Outer Filter should be gone; the predicate now sits below the join on left.
        match &out {
            LogicalPlan::Join { left, .. } => match left.as_ref() {
                LogicalPlan::Filter { predicate, input } => {
                    // index re-resolved against left schema [k, a]: a -> 1
                    if let PlanExpr::BinaryOp { left, .. } = predicate {
                        if let PlanExpr::Column { index, name, .. } = left.as_ref() {
                            assert_eq!(name, "a");
                            assert_eq!(*index, 1);
                        } else {
                            panic!("expected Column");
                        }
                    } else {
                        panic!("expected BinaryOp");
                    }
                    assert!(matches!(input.as_ref(), LogicalPlan::TableScan { .. }));
                }
                _ => panic!("expected Filter under Join.left"),
            },
            _ => panic!("expected Join at top, got {:?}", out),
        }
    }

    #[test]
    fn pushdown_does_not_cross_left_join_to_right() {
        // SELECT * FROM left l LEFT JOIN right r ON l.k = r.k WHERE r.b = 1
        // The predicate references the inner (right) side; do NOT push.
        let left = scan("left", &["k", "a"]);
        let right = scan("right", &["k", "b"]);
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Left,
            condition: crate::plan::JoinCondition::On(eq(col("k", 0), col("k", 2))),
            dynamic_filter_ids: Vec::new(),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: eq(col("b", 3), lit_i32(1)),
        };
        let out = push_down(filter);
        // Top should still be a Filter — we couldn't push past the LEFT join.
        assert!(matches!(out, LogicalPlan::Filter { .. }));
    }

    #[test]
    fn pushdown_splits_and_routes_each_conjunct() {
        // SELECT * FROM left l JOIN right r ON l.k = r.k
        //  WHERE l.a = 1 AND r.b = 2
        let left = scan("left", &["k", "a"]);
        let right = scan("right", &["k", "b"]);
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: crate::plan::JoinCondition::On(eq(col("k", 0), col("k", 2))),
            dynamic_filter_ids: Vec::new(),
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: and(eq(col("a", 1), lit_i32(1)), eq(col("b", 3), lit_i32(2))),
        };
        let out = push_down(filter);
        // Outer Filter gone, each side has its own Filter above the scan.
        match out {
            LogicalPlan::Join { left, right, .. } => {
                assert!(matches!(left.as_ref(), LogicalPlan::Filter { .. }));
                assert!(matches!(right.as_ref(), LogicalPlan::Filter { .. }));
            }
            _ => panic!("expected Join at top"),
        }
    }

    #[test]
    fn pushdown_leaves_unpushable_at_top() {
        // SELECT * FROM left l JOIN right r ON l.k = r.k
        //  WHERE l.a + r.b = 3   <- references both sides
        let left = scan("left", &["k", "a"]);
        let right = scan("right", &["k", "b"]);
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: crate::plan::JoinCondition::On(eq(col("k", 0), col("k", 2))),
            dynamic_filter_ids: Vec::new(),
        };
        let cross = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::BinaryOp {
                left: Box::new(col("a", 1)),
                op: BinaryOp::Plus,
                right: Box::new(col("b", 3)),
                span: None,
            }),
            op: BinaryOp::Eq,
            right: Box::new(lit_i32(3)),
            span: None,
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(join),
            predicate: cross,
        };
        let out = push_down(filter);
        assert!(matches!(out, LogicalPlan::Filter { .. }));
    }

    fn or_expr(l: PlanExpr, r: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::Or,
            right: Box::new(r),
            span: None,
        }
    }

    #[test]
    fn or_factor_extracts_common_conjunct_from_two_branches() {
        // (a=1 AND b=2) OR (a=1 AND b=3)  →  a=1 AND (b=2 OR b=3)
        let d1 = and(eq(col("a", 0), lit_i32(1)), eq(col("b", 1), lit_i32(2)));
        let d2 = and(eq(col("a", 0), lit_i32(1)), eq(col("b", 1), lit_i32(3)));
        let conjuncts = split_and(or_expr(d1, d2));
        assert_eq!(conjuncts.len(), 2);
        // First should be `a=1`, second the simplified OR.
        let has_a_eq_1 = conjuncts
            .iter()
            .any(|c| expr_struct_eq(c, &eq(col("a", 0), lit_i32(1))));
        assert!(has_a_eq_1, "expected a=1 to be factored out");
    }

    // The earlier self-join structural-eq guard test is superseded by
    // `or_factor_derives_per_column_weakenings_for_self_join` below —
    // structural-eq stays index-aware (commons=∅ for that shape), and
    // per-column weakening now adds two safe weakening predicates.

    #[test]
    fn or_factor_handles_three_branches_with_common_in_each() {
        // (a=1 AND c=9) OR (b=2 AND c=9) OR (a=1 AND b=2 AND c=9)
        // Common: c=9. Residual: (a=1) OR (b=2) OR (a=1 AND b=2)
        let d1 = and(eq(col("a", 0), lit_i32(1)), eq(col("c", 2), lit_i32(9)));
        let d2 = and(eq(col("b", 1), lit_i32(2)), eq(col("c", 2), lit_i32(9)));
        let d3 = and(
            and(eq(col("a", 0), lit_i32(1)), eq(col("b", 1), lit_i32(2))),
            eq(col("c", 2), lit_i32(9)),
        );
        let or3 = or_expr(or_expr(d1, d2), d3);
        let conjuncts = split_and(or3);
        // Expect: c=9 factored, plus a residual OR.
        assert!(conjuncts
            .iter()
            .any(|c| expr_struct_eq(c, &eq(col("c", 2), lit_i32(9)))));
        assert!(conjuncts.iter().any(|c| matches!(
            c,
            PlanExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        )));
    }

    #[test]
    fn or_factor_derives_per_column_weakenings_for_self_join() {
        // Q07 shape: (n_name[0]='F' AND n_name[1]='G') OR (n_name[0]='G' AND n_name[1]='F')
        // Structural eq finds NO common (indices differ).
        // Per-column derivation should produce TWO weakenings:
        //   (n_name[0]='F') OR (n_name[0]='G')
        //   (n_name[1]='G') OR (n_name[1]='F')
        // Plus the original OR is preserved.
        let f = PlanExpr::Literal {
            value: arneb_common::types::ScalarValue::Utf8("FRANCE".into()),
            span: None,
        };
        let g = PlanExpr::Literal {
            value: arneb_common::types::ScalarValue::Utf8("GERMANY".into()),
            span: None,
        };
        let d1 = and(
            eq(col("n_name", 0), f.clone()),
            eq(col("n_name", 1), g.clone()),
        );
        let d2 = and(
            eq(col("n_name", 0), g.clone()),
            eq(col("n_name", 1), f.clone()),
        );
        let conjuncts = split_and(or_expr(d1, d2));
        // Expect: 1 residual OR + 2 derived weakenings = 3 conjuncts.
        assert_eq!(conjuncts.len(), 3, "got {:?}", conjuncts);
        // One should be `(col[0]='F') OR (col[0]='G')` — i.e. only references col 0.
        let has_col0_only = conjuncts.iter().any(|c| {
            let cols = collect_column_index_set(c);
            cols.len() == 1 && cols.iter().any(|(n, i)| n == "n_name" && *i == 0)
        });
        let has_col1_only = conjuncts.iter().any(|c| {
            let cols = collect_column_index_set(c);
            cols.len() == 1 && cols.iter().any(|(n, i)| n == "n_name" && *i == 1)
        });
        assert!(has_col0_only, "missing col-0 weakening");
        assert!(has_col1_only, "missing col-1 weakening");
    }

    #[test]
    fn or_factor_collapses_or_when_branches_become_empty() {
        // (a=1) OR (a=1) — single shared conjunct, branches all become empty.
        // Result: just [a=1].
        let d1 = eq(col("a", 0), lit_i32(1));
        let d2 = eq(col("a", 0), lit_i32(1));
        let conjuncts = split_and(or_expr(d1, d2));
        assert_eq!(conjuncts.len(), 1);
        assert!(expr_struct_eq(&conjuncts[0], &eq(col("a", 0), lit_i32(1))));
    }

    // -----------------------------------------------------------------------

    #[test]
    fn a_filter_stays_above_a_projection_over_a_scan() {
        // Only projections over aggregates and UNION ALL views are crossed.
        let scan_plan = scan("t", &["a", "b"]);
        let projected = LogicalPlan::Projection {
            input: Box::new(scan_plan),
            exprs: vec![col("a", 0), col("b", 1)],
            schema: vec![
                ColumnInfo {
                    name: "a".to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                },
                ColumnInfo {
                    name: "b".to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                },
            ],
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(projected),
            predicate: eq(col("a", 0), lit_i32(1)),
        };
        let out = push_down(filter);
        assert!(matches!(out, LogicalPlan::Filter { .. }));
    }
    // -- comma joins: `FROM a, b WHERE a.k = b.k` plans as Cross + Filter --

    fn cross(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Cross,
            condition: crate::plan::JoinCondition::None,
            dynamic_filter_ids: Vec::new(),
        }
    }

    #[test]
    fn cross_join_spanning_equi_conjunct_becomes_inner_on() {
        // SELECT * FROM left, right WHERE left.k = right.k
        let filter = LogicalPlan::Filter {
            input: Box::new(cross(scan("left", &["k", "a"]), scan("right", &["k", "b"]))),
            predicate: eq(col("k", 0), col("k", 2)),
        };
        let out = push_down(filter);
        match &out {
            LogicalPlan::Join {
                join_type,
                condition,
                left,
                right,
                ..
            } => {
                assert_eq!(*join_type, JoinType::Inner);
                match condition {
                    crate::plan::JoinCondition::On(e) => {
                        assert_eq!(collect_column_indices(e), vec![0, 2]);
                    }
                    other => panic!("expected On(k = k), got {other:?}"),
                }
                assert!(matches!(left.as_ref(), LogicalPlan::TableScan { .. }));
                assert!(matches!(right.as_ref(), LogicalPlan::TableScan { .. }));
            }
            other => panic!("expected an Inner join at the top, got {other:?}"),
        }
    }

    #[test]
    fn cross_join_one_sided_conjunct_pushes_to_that_side() {
        // SELECT * FROM left, right WHERE right.b = 1  (no join key: stays Cross)
        let filter = LogicalPlan::Filter {
            input: Box::new(cross(scan("left", &["k", "a"]), scan("right", &["k", "b"]))),
            predicate: eq(col("b", 3), lit_i32(1)),
        };
        let out = push_down(filter);
        match &out {
            LogicalPlan::Join {
                join_type,
                condition,
                right,
                ..
            } => {
                assert_eq!(*join_type, JoinType::Cross);
                assert!(matches!(condition, crate::plan::JoinCondition::None));
                match right.as_ref() {
                    LogicalPlan::Filter { predicate, input } => {
                        // re-resolved against right's schema [k, b]: b -> 1
                        assert_eq!(collect_column_indices(predicate), vec![1]);
                        assert!(matches!(input.as_ref(), LogicalPlan::TableScan { .. }));
                    }
                    other => panic!("expected Filter under Join.right, got {other:?}"),
                }
            }
            other => panic!("expected Join at the top, got {other:?}"),
        }
    }

    #[test]
    fn cross_join_two_spanning_conjuncts_both_join_the_condition() {
        // WHERE left.k = right.k AND left.a = right.b
        let filter = LogicalPlan::Filter {
            input: Box::new(cross(scan("left", &["k", "a"]), scan("right", &["k", "b"]))),
            predicate: and(eq(col("k", 0), col("k", 2)), eq(col("a", 1), col("b", 3))),
        };
        let out = push_down(filter);
        match &out {
            LogicalPlan::Join {
                join_type,
                condition,
                ..
            } => {
                assert_eq!(*join_type, JoinType::Inner);
                match condition {
                    crate::plan::JoinCondition::On(e) => {
                        let parts = split_and(e.clone());
                        assert_eq!(parts.len(), 2, "both conjuncts in the ON: {e:?}");
                    }
                    other => panic!("expected On(...), got {other:?}"),
                }
            }
            other => panic!("expected an Inner join at the top, got {other:?}"),
        }
    }

    #[test]
    fn cross_join_conjuncts_in_reverse_order_give_the_same_plan() {
        // WHERE right.b = 1 AND left.k = right.k — the one-sided conjunct
        // arrives first, the join key second.
        let filter = LogicalPlan::Filter {
            input: Box::new(cross(scan("left", &["k", "a"]), scan("right", &["k", "b"]))),
            predicate: and(eq(col("b", 3), lit_i32(1)), eq(col("k", 0), col("k", 2))),
        };
        let out = push_down(filter);
        match &out {
            LogicalPlan::Join {
                join_type,
                condition,
                right,
                ..
            } => {
                assert_eq!(*join_type, JoinType::Inner);
                assert!(matches!(condition, crate::plan::JoinCondition::On(_)));
                assert!(
                    matches!(right.as_ref(), LogicalPlan::Filter { .. }),
                    "right.b = 1 pushed under the join: {right:?}"
                );
            }
            other => panic!("expected an Inner join at the top, got {other:?}"),
        }
    }

    #[test]
    fn cross_join_constant_conjunct_stays_above() {
        // WHERE 1 = 2 references no column: nothing to route, the Filter stays.
        let filter = LogicalPlan::Filter {
            input: Box::new(cross(scan("left", &["k", "a"]), scan("right", &["k", "b"]))),
            predicate: eq(lit_i32(1), lit_i32(2)),
        };
        let out = push_down(filter);
        match &out {
            LogicalPlan::Filter { input, .. } => assert!(matches!(
                input.as_ref(),
                LogicalPlan::Join {
                    join_type: JoinType::Cross,
                    ..
                }
            )),
            other => panic!("expected the Filter to stay above the Cross join, got {other:?}"),
        }
    }

    /// A filter that reads only GROUP BY keys selects whole groups, so it
    /// can run on the rows before they are grouped: TPC-DS q04 and q11
    /// filter the `year_total` CTE on its year, and without this every
    /// reference aggregates every year of the fact table first.
    mod group_key_filters {
        use super::*;

        /// `expr` with every column as `name@index`, so a column that kept
        /// its name but points at the wrong position does not compare equal.
        fn sig(expr: &PlanExpr) -> String {
            match expr {
                PlanExpr::Column { name, index, .. } => format!("{name}@{index}"),
                PlanExpr::Literal { value, .. } => format!("{value}"),
                PlanExpr::BinaryOp {
                    left, op, right, ..
                } => format!("({} {op} {})", sig(left), sig(right)),
                PlanExpr::Cast {
                    expr, data_type, ..
                } => format!("cast({} as {data_type:?})", sig(expr)),
                other => format!("{other:?}"),
            }
        }

        /// The plan top-down, one entry per node: a filter with its
        /// predicate, any other node by name.
        fn shape(plan: &LogicalPlan) -> Vec<String> {
            let mut out = Vec::new();
            walk(plan, &mut out);
            out
        }

        fn walk(plan: &LogicalPlan, out: &mut Vec<String>) {
            match plan {
                LogicalPlan::Filter { input, predicate } => {
                    out.push(format!("Filter {}", sig(predicate)));
                    walk(input, out);
                }
                LogicalPlan::Aggregate { input, .. } => {
                    out.push("Aggregate".to_string());
                    walk(input, out);
                }
                LogicalPlan::RollupAggregate { input, .. } => {
                    out.push("Rollup".to_string());
                    walk(input, out);
                }
                LogicalPlan::Join { left, right, .. } => {
                    out.push("Join".to_string());
                    out.push("(".to_string());
                    walk(left, out);
                    out.push(",".to_string());
                    walk(right, out);
                    out.push(")".to_string());
                }
                LogicalPlan::TableScan { table, .. } => out.push(format!("Scan {}", table.table)),
                other => out.push(format!("{other:?}")),
            }
        }

        fn int(name: &str) -> ColumnInfo {
            ColumnInfo {
                name: name.to_string(),
                data_type: DataType::Int32,
                nullable: true,
            }
        }

        fn sum(arg: PlanExpr) -> PlanExpr {
            PlanExpr::Function {
                order_by: None,
                name: "SUM".to_string(),
                args: vec![arg],
                distinct: false,
                span: None,
            }
        }

        /// `SELECT <keys>, SUM(<summed>) AS s FROM <input> GROUP BY <keys>`.
        fn grouped(input: LogicalPlan, keys: Vec<PlanExpr>, summed: PlanExpr) -> LogicalPlan {
            let mut schema: Vec<ColumnInfo> = keys.iter().map(|k| int(&k.to_string())).collect();
            schema.push(int("s"));
            LogicalPlan::Aggregate {
                input: Box::new(input),
                group_by: keys,
                aggr_exprs: vec![sum(summed)],
                schema,
            }
        }

        fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
            LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            }
        }

        /// `t(a, b, v)` grouped by `b`: the output is `(b, s)`.
        fn by_b() -> LogicalPlan {
            grouped(scan("t", &["a", "b", "v"]), vec![col("b", 1)], col("v", 2))
        }

        #[test]
        fn a_filter_on_a_group_key_runs_below_the_aggregate() {
            let plan = filter(by_b(), eq(col("b", 0), lit_i32(7)));
            assert_eq!(
                shape(&push_down(plan)),
                ["Aggregate", "Filter (b@1 = 7)", "Scan t"]
            );
        }

        #[test]
        fn a_filter_on_an_aggregate_result_stays_above() {
            let plan = filter(by_b(), eq(col("s", 1), lit_i32(7)));
            assert_eq!(
                shape(&push_down(plan)),
                ["Filter (s@1 = 7)", "Aggregate", "Scan t"]
            );
        }

        #[test]
        fn a_conjunction_is_split_between_the_two_sides() {
            let plan = filter(
                by_b(),
                and(eq(col("b", 0), lit_i32(7)), eq(col("s", 1), lit_i32(9))),
            );
            assert_eq!(
                shape(&push_down(plan)),
                [
                    "Filter (s@1 = 9)",
                    "Aggregate",
                    "Filter (b@1 = 7)",
                    "Scan t"
                ]
            );
        }

        #[test]
        fn a_conjunct_reading_a_key_and_a_result_stays_above() {
            let plan = filter(by_b(), eq(col("b", 0), col("s", 1)));
            assert_eq!(
                shape(&push_down(plan)),
                ["Filter (b@0 = s@1)", "Aggregate", "Scan t"]
            );
        }

        /// Keys listed in another order than the input's columns: each
        /// filter follows its own key to that key's input column.
        #[test]
        fn each_key_maps_to_its_own_input_column() {
            let by_c_then_a = || {
                grouped(
                    scan("t", &["a", "b", "c", "v"]),
                    vec![col("c", 2), col("a", 0)],
                    col("v", 3),
                )
            };
            let on_c = filter(by_c_then_a(), eq(col("c", 0), lit_i32(1)));
            assert_eq!(
                shape(&push_down(on_c)),
                ["Aggregate", "Filter (c@2 = 1)", "Scan t"]
            );
            let on_a = filter(by_c_then_a(), eq(col("a", 1), lit_i32(1)));
            assert_eq!(
                shape(&push_down(on_a)),
                ["Aggregate", "Filter (a@0 = 1)", "Scan t"]
            );
            let on_both = filter(by_c_then_a(), eq(col("c", 0), col("a", 1)));
            assert_eq!(
                shape(&push_down(on_both)),
                ["Aggregate", "Filter (c@2 = a@0)", "Scan t"]
            );
        }

        /// The q04 / q11 shape: the key comes from the dimension side of a
        /// join, and the filter ends on that dimension's scan.
        #[test]
        fn a_key_filter_goes_on_through_a_join_to_the_scan_that_owns_the_key() {
            let join = LogicalPlan::Join {
                left: Box::new(scan("sales", &["sold_date_sk", "amount"])),
                right: Box::new(scan("date_dim", &["d_date_sk", "d_year"])),
                join_type: JoinType::Inner,
                condition: JoinCondition::On(eq(col("sold_date_sk", 0), col("d_date_sk", 2))),
                dynamic_filter_ids: Vec::new(),
            };
            let by_year = grouped(join, vec![col("d_year", 3)], col("amount", 1));
            let plan = filter(by_year, eq(col("d_year", 0), lit_i32(1998)));
            assert_eq!(
                shape(&push_down(plan)),
                [
                    "Aggregate",
                    "Join",
                    "(",
                    "Scan sales",
                    ",",
                    "Filter (d_year@1 = 1998)",
                    "Scan date_dim",
                    ")"
                ]
            );
        }

        /// Without GROUP BY an aggregate returns one row even over no rows,
        /// so a filter above it decides whether that row exists. Below, it
        /// would only empty the input.
        #[test]
        fn an_aggregate_without_keys_keeps_its_filter_above() {
            let count_all = LogicalPlan::Aggregate {
                input: Box::new(scan("t", &["a", "b", "v"])),
                group_by: vec![],
                aggr_exprs: vec![sum(col("v", 2))],
                schema: vec![int("s")],
            };
            let never = eq(lit_i32(1), lit_i32(2));
            let out = shape(&push_down(filter(count_all, never)));
            assert_eq!(out.len(), 3, "{out:?}");
            assert!(out[0].starts_with("Filter "), "{out:?}");
            assert_eq!(&out[1..], ["Aggregate", "Scan t"]);
        }

        /// A ROLLUP also returns rows where a key is NULL because that
        /// level leaves it out. A filter on the key drops those rows only
        /// from above.
        #[test]
        fn a_rollup_keeps_filters_on_its_keys_above() {
            let rollup = LogicalPlan::RollupAggregate {
                input: Box::new(scan("t", &["a", "b", "v"])),
                group_by: vec![col("b", 1)],
                grouping_sets: vec![vec![0], vec![]],
                aggr_exprs: vec![sum(col("v", 2))],
                schema: vec![int("b"), int("s")],
            };
            let plan = filter(rollup, eq(col("b", 0), lit_i32(7)));
            assert_eq!(
                shape(&push_down(plan)),
                ["Filter (b@0 = 7)", "Rollup", "Scan t"]
            );
        }

        /// A key that is computed (`GROUP BY a + b`) is not a column of the
        /// input, so its filter stays above.
        #[test]
        fn a_filter_on_a_computed_key_stays_above() {
            let computed = PlanExpr::BinaryOp {
                left: Box::new(col("a", 0)),
                op: BinaryOp::Plus,
                right: Box::new(col("b", 1)),
                span: None,
            };
            let by_sum = LogicalPlan::Aggregate {
                input: Box::new(scan("t", &["a", "b", "v"])),
                group_by: vec![computed],
                aggr_exprs: vec![sum(col("v", 2))],
                schema: vec![int("k"), int("s")],
            };
            let plan = filter(by_sum, eq(col("k", 0), lit_i32(7)));
            assert_eq!(
                shape(&push_down(plan)),
                ["Filter (k@0 = 7)", "Aggregate", "Scan t"]
            );
        }

        /// `RANDOM()` gives a new value on every call. Above the aggregate
        /// the filter keeps or drops a whole group; below, it would drop
        /// some of the group's rows and change its sum.
        #[test]
        fn a_key_filter_that_calls_random_stays_above() {
            for name in ["RANDOM", "random", "RAND"] {
                let random = PlanExpr::Function {
                    order_by: None,
                    name: name.to_string(),
                    args: vec![],
                    distinct: false,
                    span: None,
                };
                let below_random = PlanExpr::BinaryOp {
                    left: Box::new(col("b", 0)),
                    op: BinaryOp::Lt,
                    right: Box::new(random),
                    span: None,
                };
                let out = shape(&push_down(filter(by_b(), below_random)));
                assert_eq!(out.len(), 3, "{name}: {out:?}");
                assert!(out[0].starts_with("Filter "), "{name}: {out:?}");
                assert_eq!(&out[1..], ["Aggregate", "Scan t"], "{name}");
            }
        }

        /// A key filter that can fail on a row (a narrowing cast) stays
        /// above: there it only sees the groups that the filters before it
        /// let through, and below it would see every input row.
        #[test]
        fn a_key_filter_that_can_fail_stays_above() {
            let narrowing = eq(
                PlanExpr::Cast {
                    expr: Box::new(col("b", 0)),
                    data_type: DataType::Int8,
                    span: None,
                },
                lit_i32(1),
            );
            let plan = filter(by_b(), and(eq(col("s", 1), lit_i32(9)), narrowing.clone()));
            let out = shape(&push_down(plan));
            assert_eq!(out.last().map(String::as_str), Some("Scan t"), "{out:?}");
            let aggregate = out.iter().position(|n| n == "Aggregate").unwrap();
            assert_eq!(
                aggregate,
                out.len() - 2,
                "nothing below the aggregate: {out:?}"
            );
            assert!(
                out[..aggregate].iter().any(|n| n.contains("cast(b@0")),
                "{out:?}"
            );
        }

        /// A CTE or derived table puts a projection that only picks and
        /// renames columns between its outer filter and the aggregate:
        /// TPC-DS q31 filters `ss1.d_year = 2000 AND ss1.d_qoy = 1`, q78
        /// `ss_sold_year = 2000` and q75 `d_year = 2001` that way. A filter
        /// on a renamed key still selects whole groups, so it runs below
        /// the aggregate as it does with no projection in between.
        mod through_plain_projections {
            use super::*;

            /// Like `shape`, with a projection as `Projection [names]`.
            fn layout(plan: &LogicalPlan) -> Vec<String> {
                let mut out = Vec::new();
                let mut node = plan;
                loop {
                    match node {
                        LogicalPlan::Projection { input, schema, .. } => {
                            let names: Vec<&str> = schema.iter().map(|c| c.name.as_str()).collect();
                            out.push(format!("Projection [{}]", names.join(", ")));
                            node = input;
                        }
                        LogicalPlan::Filter { input, predicate } => {
                            out.push(format!("Filter {}", sig(predicate)));
                            node = input;
                        }
                        LogicalPlan::Aggregate { input, .. } => {
                            out.push("Aggregate".to_string());
                            node = input;
                        }
                        other => {
                            out.extend(shape(other));
                            return out;
                        }
                    }
                }
            }

            /// `by_b()`'s `(b, s)` as `(k, s)`, or in another order.
            fn renamed(exprs: Vec<PlanExpr>, names: &[&str]) -> LogicalPlan {
                LogicalPlan::Projection {
                    input: Box::new(by_b()),
                    exprs,
                    schema: names.iter().map(|n| int(n)).collect(),
                }
            }

            #[test]
            fn a_filter_on_a_renamed_key_runs_below_the_aggregate() {
                let plan = filter(
                    renamed(vec![col("b", 0), col("s", 1)], &["k", "s"]),
                    eq(col("k", 0), lit_i32(7)),
                );
                assert_eq!(
                    layout(&push_down(plan)),
                    [
                        "Projection [k, s]",
                        "Aggregate",
                        "Filter (b@1 = 7)",
                        "Scan t"
                    ]
                );
            }

            /// The projection reorders and drops columns: the filter's
            /// column is found by its position in the projection.
            #[test]
            fn a_reordering_projection_maps_the_key_by_position() {
                let plan = filter(
                    renamed(vec![col("s", 1), col("b", 0)], &["total", "k"]),
                    eq(col("k", 1), lit_i32(7)),
                );
                assert_eq!(
                    layout(&push_down(plan)),
                    [
                        "Projection [total, k]",
                        "Aggregate",
                        "Filter (b@1 = 7)",
                        "Scan t"
                    ]
                );
                let only_key = filter(
                    renamed(vec![col("b", 0)], &["k"]),
                    eq(col("k", 0), lit_i32(7)),
                );
                assert_eq!(
                    layout(&push_down(only_key)),
                    ["Projection [k]", "Aggregate", "Filter (b@1 = 7)", "Scan t"]
                );
            }

            /// A filter on the aggregate's result keeps whole groups only
            /// after they are summed: it must not reach below the aggregate.
            #[test]
            fn a_filter_on_a_renamed_result_stays_above_the_aggregate() {
                let plan = filter(
                    renamed(vec![col("b", 0), col("s", 1)], &["k", "total"]),
                    eq(col("total", 1), lit_i32(9)),
                );
                let out = layout(&push_down(plan));
                let aggregate = out.iter().position(|n| n == "Aggregate").unwrap();
                assert_eq!(&out[aggregate..], ["Aggregate", "Scan t"], "{out:?}");
                assert!(
                    out[..aggregate].iter().any(|n| n.starts_with("Filter ")),
                    "{out:?}"
                );
            }

            /// Both halves of a conjunction go where each can: the key
            /// half below the aggregate, the result half above it.
            #[test]
            fn a_conjunction_through_a_projection_is_split() {
                let plan = filter(
                    renamed(vec![col("b", 0), col("s", 1)], &["k", "total"]),
                    and(eq(col("k", 0), lit_i32(7)), eq(col("total", 1), lit_i32(9))),
                );
                let out = layout(&push_down(plan));
                let aggregate = out.iter().position(|n| n == "Aggregate").unwrap();
                assert_eq!(
                    &out[aggregate..],
                    ["Aggregate", "Filter (b@1 = 7)", "Scan t"],
                    "{out:?}"
                );
                assert!(
                    out[..aggregate].iter().any(|n| n.contains("9")),
                    "the result half stays above: {out:?}"
                );
            }

            /// A projection that computes the column (`b + 1 AS k`) is not
            /// a plain rename: the filter stays above the aggregate.
            #[test]
            fn a_filter_on_a_computed_column_stays_above_the_aggregate() {
                let plus_one = PlanExpr::BinaryOp {
                    left: Box::new(col("b", 0)),
                    op: BinaryOp::Plus,
                    right: Box::new(lit_i32(1)),
                    span: None,
                };
                let plan = filter(
                    renamed(vec![plus_one, col("s", 1)], &["k", "s"]),
                    eq(col("k", 0), lit_i32(7)),
                );
                let out = layout(&push_down(plan));
                let aggregate = out.iter().position(|n| n == "Aggregate").unwrap();
                assert_eq!(&out[aggregate..], ["Aggregate", "Scan t"], "{out:?}");
            }
        }

        /// q78 keeps the store sales of one year and LEFT JOINs the web and
        /// catalog sales of the same year (`ws_sold_year = ss_sold_year`):
        /// a row of another year never matches, so the side the LEFT JOIN
        /// fills can be filtered to that year before it is aggregated.
        mod across_outer_join_keys {
            use super::*;

            /// `a(y, k, qa) <join_type> b(y2, k2, qb) ON <on>`; `b`'s columns
            /// are 3..6 in the join's output.
            fn joined(join_type: JoinType, on: PlanExpr) -> LogicalPlan {
                LogicalPlan::Join {
                    left: Box::new(scan("a", &["y", "k", "qa"])),
                    right: Box::new(scan("b", &["y2", "k2", "qb"])),
                    join_type,
                    condition: JoinCondition::On(on),
                    dynamic_filter_ids: Vec::new(),
                }
            }

            /// The predicate of the filter directly over the scan of `table`,
            /// looking through every other node.
            fn filter_over_scan(plan: &LogicalPlan, table: &str) -> Option<String> {
                if let LogicalPlan::Filter { input, predicate } = plan {
                    if matches!(input.as_ref(), LogicalPlan::TableScan { table: t, .. } if t.table == table)
                    {
                        return Some(sig(predicate));
                    }
                }
                crate::explain::plan_children(plan)
                    .into_iter()
                    .find_map(|child| filter_over_scan(child, table))
            }

            /// `y2 = y AND k2 = k`.
            fn on_year_and_key() -> PlanExpr {
                and(eq(col("y2", 3), col("y", 0)), eq(col("k2", 4), col("k", 1)))
            }

            fn year_2000() -> PlanExpr {
                eq(col("y", 0), lit_i32(2000))
            }

            #[test]
            fn a_key_constant_also_filters_the_side_the_left_join_fills() {
                let plan = filter(joined(JoinType::Left, on_year_and_key()), year_2000());
                assert_eq!(
                    shape(&push_down(plan)),
                    [
                        "Join",
                        "(",
                        "Filter (y@0 = 2000)",
                        "Scan a",
                        ",",
                        "Filter (y2@0 = 2000)",
                        "Scan b",
                        ")"
                    ]
                );
            }

            /// The same with each equality written the other way round and
            /// the keys in the other order.
            #[test]
            fn the_equality_may_be_written_either_way() {
                let on = and(eq(col("k", 1), col("k2", 4)), eq(col("y", 0), col("y2", 3)));
                let plan = filter(joined(JoinType::Left, on), year_2000());
                let out = shape(&push_down(plan));
                assert!(out.contains(&"Filter (y2@0 = 2000)".to_string()), "{out:?}");
            }

            /// RIGHT JOIN fills its left side: the mirror image.
            #[test]
            fn a_right_join_filters_its_left_side() {
                let plan = LogicalPlan::Join {
                    left: Box::new(scan("b", &["y2", "k2", "qb"])),
                    right: Box::new(scan("a", &["y", "k", "qa"])),
                    join_type: JoinType::Right,
                    condition: JoinCondition::On(eq(col("y2", 0), col("y", 3))),
                    dynamic_filter_ids: Vec::new(),
                };
                let plan = filter(plan, eq(col("y", 3), lit_i32(2000)));
                assert_eq!(
                    shape(&push_down(plan)),
                    [
                        "Join",
                        "(",
                        "Filter (y2@0 = 2000)",
                        "Scan b",
                        ",",
                        "Filter (y@0 = 2000)",
                        "Scan a",
                        ")"
                    ]
                );
            }

            /// Through the q78 shape: the filled side is a CTE that renames
            /// the keys of an aggregate, and the year ends on its scan.
            #[test]
            fn the_filled_side_filter_goes_on_below_its_aggregate() {
                let web = LogicalPlan::Projection {
                    input: Box::new(grouped(
                        scan("web", &["wy", "wk", "wq"]),
                        vec![col("wy", 0), col("wk", 1)],
                        col("wq", 2),
                    )),
                    exprs: vec![col("wy", 0), col("wk", 1), col("s", 2)],
                    schema: vec![int("ws_year"), int("ws_key"), int("ws_q")],
                };
                let plan = LogicalPlan::Join {
                    left: Box::new(scan("a", &["y", "k", "qa"])),
                    right: Box::new(web),
                    join_type: JoinType::Left,
                    condition: JoinCondition::On(and(
                        eq(col("ws_year", 3), col("y", 0)),
                        eq(col("ws_key", 4), col("k", 1)),
                    )),
                    dynamic_filter_ids: Vec::new(),
                };
                let out = push_down(filter(plan, year_2000()));
                assert_eq!(
                    filter_over_scan(&out, "web").as_deref(),
                    Some("(wy@0 = 2000)"),
                    "{out}"
                );
            }

            /// A conjunct on a column the ON condition does not equate stays
            /// on the preserved side only.
            #[test]
            fn a_column_not_in_the_join_keys_filters_the_preserved_side_only() {
                let plan = filter(
                    joined(JoinType::Left, on_year_and_key()),
                    eq(col("qa", 2), lit_i32(5)),
                );
                let out = shape(&push_down(plan));
                let filters: Vec<_> = out.iter().filter(|n| n.starts_with("Filter")).collect();
                assert_eq!(filters, ["Filter (qa@2 = 5)"], "{out:?}");
            }

            /// `y2 = y + 1` does not make `y2` equal to `y`.
            #[test]
            fn a_computed_equality_infers_nothing() {
                let plus_one = PlanExpr::BinaryOp {
                    left: Box::new(col("y", 0)),
                    op: BinaryOp::Plus,
                    right: Box::new(lit_i32(1)),
                    span: None,
                };
                let plan = filter(
                    joined(JoinType::Left, eq(col("y2", 3), plus_one)),
                    year_2000(),
                );
                let out = shape(&push_down(plan));
                let b_scan = out.iter().position(|n| n == "Scan b").unwrap();
                assert!(!out[b_scan - 1].starts_with("Filter"), "{out:?}");
            }

            /// A copy that calls `random()` would draw again on the other
            /// side, and one that can fail would fail on rows the query
            /// never filtered: neither is copied.
            #[test]
            fn a_volatile_or_failing_conjunct_is_not_copied() {
                let random = PlanExpr::Function {
                    order_by: None,
                    name: "random".to_string(),
                    args: Vec::new(),
                    distinct: false,
                    span: None,
                };
                let narrowing = PlanExpr::Cast {
                    expr: Box::new(col("y", 0)),
                    data_type: DataType::Int8,
                    span: None,
                };
                for conjunct in [
                    PlanExpr::BinaryOp {
                        left: Box::new(col("y", 0)),
                        op: BinaryOp::Lt,
                        right: Box::new(random),
                        span: None,
                    },
                    eq(narrowing, lit_i32(1)),
                ] {
                    let plan = filter(joined(JoinType::Left, on_year_and_key()), conjunct);
                    let out = shape(&push_down(plan));
                    let b_scan = out.iter().position(|n| n == "Scan b").unwrap();
                    assert!(!out[b_scan - 1].starts_with("Filter"), "{out:?}");
                }
            }

            /// The copy is sound because the join's equality leaves no value
            /// a conjunct could tell apart. Floating-point keys do not
            /// promise that (-0.0 and 0.0 are equal under IEEE comparison but
            /// not as text), so their conjuncts are not copied.
            #[test]
            fn a_floating_point_key_is_not_copied() {
                for data_type in [DataType::Float32, DataType::Float64] {
                    let typed = |table: &str, cols: &[&str]| {
                        let LogicalPlan::TableScan {
                            table,
                            mut schema,
                            alias,
                            properties,
                            dynamic_filters_consumed,
                        } = scan(table, cols)
                        else {
                            unreachable!()
                        };
                        schema[0].data_type = data_type.clone();
                        LogicalPlan::TableScan {
                            table,
                            schema,
                            alias,
                            properties,
                            dynamic_filters_consumed,
                        }
                    };
                    let plan = LogicalPlan::Join {
                        left: Box::new(typed("a", &["y", "k", "qa"])),
                        right: Box::new(typed("b", &["y2", "k2", "qb"])),
                        join_type: JoinType::Left,
                        condition: JoinCondition::On(eq(col("y2", 3), col("y", 0))),
                        dynamic_filter_ids: Vec::new(),
                    };
                    let known = PlanExpr::IsNotNull {
                        expr: Box::new(col("y", 0)),
                        span: None,
                    };
                    let out = push_down(filter(plan, known));
                    assert_eq!(filter_over_scan(&out, "b"), None, "{data_type:?}: {out}");
                    assert!(
                        filter_over_scan(&out, "a").is_some(),
                        "{data_type:?}: {out}"
                    );
                }
            }

            /// A FULL JOIN keeps both sides' rows: nothing moves.
            #[test]
            fn a_full_join_copies_nothing() {
                let plan = filter(joined(JoinType::Full, on_year_and_key()), year_2000());
                let out = shape(&push_down(plan));
                assert_eq!(out[0], "Filter (y@0 = 2000)", "{out:?}");
                assert_eq!(
                    out.iter().filter(|n| n.starts_with("Filter")).count(),
                    1,
                    "{out:?}"
                );
            }

            /// An INNER JOIN is out of scope here: its filter is not copied.
            #[test]
            fn an_inner_join_is_left_as_before() {
                let plan = filter(joined(JoinType::Inner, on_year_and_key()), year_2000());
                let out = shape(&push_down(plan));
                assert_eq!(
                    out.iter().filter(|n| n.starts_with("Filter")).count(),
                    1,
                    "{out:?}"
                );
            }
        }
    }
}
