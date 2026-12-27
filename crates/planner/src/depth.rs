//! Limits on how deep and how large a plan gets.
//!
//! Analyzing, optimizing, fragmenting and running a plan recurse once per
//! level of operators. `nesting.rs` in `arneb-sql-parser` limits how deep the
//! text of a query nests, but a plan nests deeper than its text: every join,
//! window, subquery of a `WHERE` and `WITH` query stacks operators, side by
//! side as they are written. A plan is also larger than its text, because
//! each reference to a `WITH` query plans it again. Past a limit here the
//! query fails with an error instead of overflowing a stack or using up the
//! memory, either of which ends the process.

use arneb_common::error::PlanError;

use crate::explain::plan_children;
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr, SortExpr};

/// How many levels of operators a plan may have, over the subqueries in its
/// expressions too. The passes that run on it add a few per level.
pub(crate) const MAX_PLAN_LEVELS: usize = 1000;

/// How many conditions of one `WHERE` or `ON` get a filter each when they
/// move to a scan. Every filter is a level of the plan, so in a longer list
/// the conditions on the same columns share one.
pub(crate) const MAX_SINGLE_FILTERS: usize = 284;

/// How many operators, expressions and columns the planner may copy for one
/// statement. A `WITH` query that reads another one twice doubles the plan,
/// so thirty of them would copy it a billion times.
const MAX_COPIED_NODES: usize = 2_000_000;

fn too_deep(message: String) -> PlanError {
    PlanError::UnsupportedExpression {
        message: format!("query is too deeply nested: {message}"),
        location: None,
    }
}

/// Fails when a plan of `levels` levels is past [`MAX_PLAN_LEVELS`].
pub(crate) fn check_levels(levels: usize) -> Result<(), PlanError> {
    if levels > MAX_PLAN_LEVELS {
        return Err(too_deep(format!(
            "its plan has {levels} levels of operators, the limit is {MAX_PLAN_LEVELS} (a join, \
             a window, a subquery and a WITH query take one level or more each)"
        )));
    }
    Ok(())
}

/// Fails when `nodes` copied for one statement are past [`MAX_COPIED_NODES`].
pub(crate) fn check_copied_nodes(nodes: usize) -> Result<(), PlanError> {
    if nodes > MAX_COPIED_NODES {
        return Err(too_deep(format!(
            "the limit is {MAX_COPIED_NODES} operators and expressions repeated by references to \
             WITH queries and views and by subqueries under OR and NOT"
        )));
    }
    Ok(())
}

/// How deep and how large a plan is.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct PlanSize {
    /// The operators from the root to the deepest leaf, over the subqueries
    /// in expressions too.
    pub(crate) levels: usize,
    /// The operators, the expressions and the columns of the scans.
    pub(crate) nodes: usize,
}

impl PlanSize {
    /// Measures `plan`. Walked with an explicit stack: this is what decides
    /// whether the plan is shallow enough to recurse over.
    pub(crate) fn of(plan: &LogicalPlan) -> Self {
        let mut size = Self::default();
        let mut plans = vec![(plan, 1)];
        let mut exprs = Vec::new();
        while let Some((plan, level)) = plans.pop() {
            size.levels = size.levels.max(level);
            size.nodes += 1;
            match plan {
                LogicalPlan::TableScan { schema, .. } => size.nodes += schema.len(),
                // Not a child of the operator: a `DELETE` plans it on its own.
                LogicalPlan::DeleteFrom {
                    keep: Some(keep), ..
                } => plans.push((keep, level + 1)),
                _ => {}
            }
            plans.extend(plan_children(plan).into_iter().map(|p| (p, level + 1)));
            push_exprs(plan, &mut exprs);
            while let Some(expr) = exprs.pop() {
                size.nodes += 1;
                if let PlanExpr::ScalarSubquery { subplan, .. } = expr {
                    plans.push((subplan, level + 1));
                }
                push_operands(expr, &mut exprs);
            }
        }
        size
    }
}

/// Appends the expressions `plan` itself evaluates.
fn push_exprs<'a>(plan: &'a LogicalPlan, out: &mut Vec<&'a PlanExpr>) {
    use LogicalPlan as L;
    let keys = |order_by: &'a [SortExpr]| order_by.iter().map(|key| &key.expr);
    match plan {
        L::Projection { exprs, .. } => out.extend(exprs),
        L::Filter { predicate, .. } => out.push(predicate),
        L::Join {
            condition: JoinCondition::On(on),
            ..
        } => out.push(on),
        L::SemiJoin {
            left_key,
            right_key,
            residual,
            ..
        }
        | L::AntiJoin {
            left_key,
            right_key,
            residual,
            ..
        } => {
            out.extend([left_key, right_key]);
            out.extend(residual);
        }
        L::Aggregate {
            group_by,
            aggr_exprs,
            ..
        }
        | L::RollupAggregate {
            group_by,
            aggr_exprs,
            ..
        }
        | L::PartialAggregate {
            group_by,
            aggr_exprs,
            ..
        }
        | L::FinalAggregate {
            group_by,
            aggr_exprs,
            ..
        } => out.extend(group_by.iter().chain(aggr_exprs)),
        L::Sort { order_by, .. } => out.extend(keys(order_by)),
        L::Window { functions, .. } => {
            for function in functions {
                out.extend(function.args.iter().chain(&function.partition_by));
                out.extend(keys(&function.order_by));
            }
        }
        L::ProjectSet { srfs, .. } => out.extend(srfs.iter().map(|(_, expr)| expr)),
        L::TableScan { .. }
        | L::Join { .. }
        | L::Limit { .. }
        | L::Explain { .. }
        | L::ExchangeNode { .. }
        | L::ScalarSubquery { .. }
        | L::UnionAll { .. }
        | L::Distinct { .. }
        | L::Intersect { .. }
        | L::Except { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::CreateTableAsSelect { .. }
        | L::InsertInto { .. }
        | L::DeleteFrom { .. }
        | L::CreateView { .. }
        | L::DropView { .. }
        | L::AssignUniqueId { .. }
        | L::OneRow
        | L::EmptyRelation { .. } => {}
    }
}

/// Appends the direct operands of `expr`.
fn push_operands<'a>(expr: &'a PlanExpr, out: &mut Vec<&'a PlanExpr>) {
    use PlanExpr as E;
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Wildcard
        | E::ScalarSubquery { .. } => {}
        E::BinaryOp { left, right, .. } => out.extend([left.as_ref(), right.as_ref()]),
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => out.push(expr),
        E::Function { args, order_by, .. } => {
            out.extend(args);
            out.extend(
                order_by
                    .iter()
                    .flat_map(|keys| keys.iter())
                    .map(|k| &k.expr),
            );
        }
        E::Between {
            expr, low, high, ..
        } => out.extend([expr.as_ref(), low.as_ref(), high.as_ref()]),
        E::InList { expr, list, .. } => {
            out.push(expr);
            out.extend(list);
        }
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            out.extend(operand.as_deref());
            out.extend(when_clauses.iter().flat_map(|(when, then)| [when, then]));
            out.extend(else_result.as_deref());
        }
        E::Array { elements, .. } => out.extend(elements),
        E::ArrayContains { expr, array, .. } => out.extend([expr.as_ref(), array.as_ref()]),
        E::ArrayElement(pair) => out.extend([&pair.0, &pair.1]),
        E::GetField(pair) => out.push(&pair.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::ScalarValue;

    fn one() -> PlanExpr {
        PlanExpr::Literal {
            value: ScalarValue::Int64(1),
            span: None,
        }
    }

    fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    #[test]
    fn the_levels_of_a_subquery_count_from_where_it_stands() {
        // Two operators, and under the upper one a subquery of three.
        let subquery = PlanExpr::ScalarSubquery {
            subplan: Box::new(filter(filter(LogicalPlan::OneRow, one()), one())),
            span: None,
        };
        let plan = filter(LogicalPlan::OneRow, subquery);
        let size = PlanSize::of(&plan);
        assert_eq!(size.levels, 4);
        // Five operators, two literals and the subquery itself.
        assert_eq!(size.nodes, 8);
    }

    #[test]
    fn a_deep_plan_is_measured_without_recursion() {
        let plan = (0..5000).fold(LogicalPlan::OneRow, |input, _| filter(input, one()));
        let size = PlanSize::of(&plan);
        assert_eq!((size.levels, size.nodes), (5001, 10_001));
    }

    #[test]
    fn a_plan_past_a_limit_is_an_error_that_names_it() {
        assert!(check_levels(MAX_PLAN_LEVELS).is_ok());
        assert!(check_copied_nodes(MAX_COPIED_NODES).is_ok());
        for (error, limit) in [
            (check_levels(MAX_PLAN_LEVELS + 1), "the limit is 1000"),
            (
                check_copied_nodes(MAX_COPIED_NODES + 1),
                "the limit is 2000000",
            ),
        ] {
            let error = error.unwrap_err().to_string();
            assert!(error.contains("too deeply nested"), "{error}");
            assert!(error.contains(limit), "{error}");
        }
    }
}
