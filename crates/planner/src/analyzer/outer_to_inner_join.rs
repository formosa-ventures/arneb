//! Turns an outer join into an inner join when a condition above it drops
//! every row the join fills with NULLs.
//!
//! ```text
//! Filter(r.x = d.y)                      Filter(r.x = d.y)
//!   Join(Cross)                            Join(Cross)
//!     Join(Left, f.k = r.k)      ──►         Join(Inner, f.k = r.k)
//!       f                                      f
//!       r                                      r
//!     d                                      d
//! ```
//!
//! A row of `f` without a match has NULL in every column of `r`, so `r.x = d.y`
//! is NULL and the filter drops the row. The LEFT JOIN then returns no more
//! than the inner join does, and only an inner join can be reordered, take the
//! condition into `r`, or let a dynamic filter cross it (TPC-DS q93). In the
//! same way a RIGHT JOIN becomes an inner join, and a FULL JOIN loses the kind
//! of row that is dropped: it becomes a LEFT, a RIGHT or an inner join.
//!
//! The pass walks down from the root and carries what drops a row on the way:
//! filters and the conditions of inner joins, read through projections, GROUP
//! BY keys and the other operators that keep a row or drop it whole. A join is
//! decided before its inputs, so its own condition counts for them once it is
//! an inner join. It counts for the filled side of an outer join too (a row
//! that matches nothing is never returned from there), but never for the side
//! the join keeps.
//!
//! Whether a condition can be true for a row of NULLs is answered by
//! [`outcomes`], in three-valued logic. It knows operators, casts and the SQL
//! predicates; anything else, function calls and `CASE` included, may return
//! any value, and then the outer join stays. The `CASE` that reads a
//! decorrelated scalar subquery therefore keeps its LEFT JOIN.
//!
//! Runs before every pass that treats inner joins in a way of its own, so the
//! query is planned as if the inner join had been written.

use arneb_common::error::PlanError;
use arneb_sql_parser::ast::{BinaryOp, JoinType, UnaryOp};

use crate::analyzer::pullup_semi_anti::recurse_children;
use crate::analyzer::type_coercion::walk_plan_exprs;
use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr};

/// Replaces an outer join whose NULL-filled rows are all dropped above it.
#[derive(Debug, Default)]
pub struct OuterToInnerJoin;

impl OuterToInnerJoin {
    /// Construct the pass.
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for OuterToInnerJoin {
    fn name(&self) -> &'static str {
        "OuterToInnerJoin"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        Ok(rewrite_root(plan))
    }
}

/// Rewrites a plan whose rows are all returned, and the plans of the scalar
/// subqueries in its expressions.
fn rewrite_root(plan: LogicalPlan) -> LogicalPlan {
    walk_plan_exprs(rewrite(plan, &|_| false), &mut |expr| match expr {
        PlanExpr::ScalarSubquery { subplan, span } => PlanExpr::ScalarSubquery {
            subplan: Box::new(rewrite_root(*subplan)),
            span,
        },
        other => other,
    })
}

/// Whether the operators above a node are certain to drop a row of its output,
/// given what each column of the row may be.
type Dropped<'a> = dyn Fn(&[Outcomes]) -> bool + 'a;

fn rewrite(plan: LogicalPlan, dropped: &Dropped<'_>) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::Filter { input, predicate } => {
            let input = rewrite(*input, &|row| never_true(&predicate, row) || dropped(row));
            L::Filter {
                input: Box::new(input),
                predicate,
            }
        }
        L::Projection {
            input,
            exprs,
            schema,
        } => {
            let input = rewrite(*input, &|row| {
                let output: Vec<_> = exprs.iter().map(|e| outcomes(e, row)).collect();
                dropped(&output)
            });
            L::Projection {
                input: Box::new(input),
                exprs,
                schema,
            }
        }
        // A condition that is never true for the keys of a group drops the
        // group, so none of its rows need to be there. Over an aggregate's
        // result nothing is known.
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = rewrite(*input, &|row| {
                let mut output: Vec<_> = group_by.iter().map(|e| outcomes(e, row)).collect();
                output.resize(schema.len(), Outcomes::ANY);
                dropped(&output)
            });
            L::Aggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            }
        }
        join @ L::Join { .. } => rewrite_join(join, dropped),
        // Both return rows of their left input. A semi join also drops a row
        // whose key is NULL, but that is not counted: an outer join below it
        // stays unless a condition above rules its NULLs out.
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        } => L::SemiJoin {
            left: Box::new(rewrite(*left, dropped)),
            right: Box::new(rewrite(*right, &|_| false)),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        },
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        } => L::AntiJoin {
            left: Box::new(rewrite(*left, dropped)),
            right: Box::new(rewrite(*right, &|_| false)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        },
        // Each output row is an input row, and which other rows there are
        // does not change it.
        plan @ (L::Sort { .. } | L::Distinct { .. } | L::UnionAll { .. }) => {
            recurse_children(plan, &mut |input| rewrite(input, dropped))
        }
        // The rest read rows that are dropped later (LIMIT counts them, a
        // window function or a grand total adds them up).
        other => recurse_children(other, &mut |input| rewrite(input, &|_| false)),
    }
}

/// Kept out of `rewrite`, which recurses once per plan level, for the size of
/// its stack frame.
#[inline(never)]
fn rewrite_join(plan: LogicalPlan, dropped: &Dropped<'_>) -> LogicalPlan {
    let LogicalPlan::Join {
        left,
        right,
        join_type,
        condition,
        dynamic_filter_ids,
    } = plan
    else {
        return plan;
    };
    let (left_width, right_width) = (left.schema().len(), right.schema().len());
    let with_right = |row: &[Outcomes], right: Outcomes| {
        let mut joined = row.to_vec();
        joined.resize(left_width + right_width, right);
        joined
    };
    let with_left = |left: Outcomes, row: &[Outcomes]| {
        let mut joined = vec![left; left_width];
        joined.extend_from_slice(row);
        joined
    };

    let (any_left, any_right) = (
        vec![Outcomes::ANY; left_width],
        vec![Outcomes::ANY; right_width],
    );
    let fills_left =
        join_type.null_extends_left() && !dropped(&with_left(Outcomes::NULL, &any_right));
    let fills_right =
        join_type.null_extends_right() && !dropped(&with_right(&any_left, Outcomes::NULL));
    let join_type = match (join_type, fills_left, fills_right) {
        (JoinType::Inner | JoinType::Cross, ..) => join_type,
        (_, false, false) => JoinType::Inner,
        (_, false, true) => JoinType::Left,
        (_, true, false) => JoinType::Right,
        (_, true, true) => JoinType::Full,
    };

    // Without an input row, the rows it matches are gone, and a row of the
    // other input that matched only this one is filled with NULLs if the join
    // does that. So what happens above counts only if the join does not fill
    // the row's own side, and the join's condition only if it does not return
    // the row without a match.
    let unmatched = |row: &[Outcomes]| match &condition {
        JoinCondition::On(on) => never_true(on, row),
        JoinCondition::None => false,
    };
    let left = rewrite(*left, &|row| {
        let row = with_right(row, Outcomes::ANY);
        (!fills_right && unmatched(&row)) || (!fills_left && dropped(&row))
    });
    let right = rewrite(*right, &|row| {
        let row = with_left(Outcomes::ANY, row);
        (!fills_left && unmatched(&row)) || (!fills_right && dropped(&row))
    });
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        join_type,
        condition,
        dynamic_filter_ids,
    }
}

/// What an expression may evaluate to: at least one of the three is set. A
/// value that is not a boolean is both `yes` and `no`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Outcomes {
    null: bool,
    yes: bool,
    no: bool,
}

impl Outcomes {
    const ANY: Self = Self::new(true, true, true);
    const NULL: Self = Self::new(true, false, false);
    const TRUE: Self = Self::new(false, true, false);
    const FALSE: Self = Self::new(false, false, true);

    const fn new(null: bool, yes: bool, no: bool) -> Self {
        Self { null, yes, no }
    }

    /// `NOT` of NULL is NULL.
    fn not(self) -> Self {
        Self::new(self.null, self.no, self.yes)
    }

    /// FALSE if either side is, else NULL if either side is, else TRUE.
    fn and(self, other: Self) -> Self {
        Self::new(
            (self.null && (other.null || other.yes)) || (self.yes && other.null),
            self.yes && other.yes,
            self.no || other.no,
        )
    }

    fn or(self, other: Self) -> Self {
        self.not().and(other.not()).not()
    }
}

/// Whether `condition` is FALSE or NULL for every row that `row` describes.
fn never_true(condition: &PlanExpr, row: &[Outcomes]) -> bool {
    !outcomes(condition, row).yes
}

/// What `expr` may be for a row whose columns may be what `row` says. Never
/// leaves out a value that is possible; `ANY` is always a right answer.
fn outcomes(expr: &PlanExpr, row: &[Outcomes]) -> Outcomes {
    use PlanExpr as E;
    // An operator that returns NULL when any of its operands is NULL.
    let strict = |operands: &[&PlanExpr]| {
        if operands.iter().any(|e| outcomes(e, row) == Outcomes::NULL) {
            Outcomes::NULL
        } else {
            Outcomes::ANY
        }
    };
    match expr {
        E::Column { index, .. } => row.get(*index).copied().unwrap_or(Outcomes::ANY),
        E::BinaryOp {
            left, op, right, ..
        } => match op {
            BinaryOp::And => outcomes(left, row).and(outcomes(right, row)),
            BinaryOp::Or => outcomes(left, row).or(outcomes(right, row)),
            BinaryOp::Plus
            | BinaryOp::Minus
            | BinaryOp::Multiply
            | BinaryOp::Divide
            | BinaryOp::Modulo
            | BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::Like
            | BinaryOp::NotLike => strict(&[left, right]),
        },
        E::UnaryOp { op, expr, .. } => match op {
            UnaryOp::Not => outcomes(expr, row).not(),
            UnaryOp::Minus | UnaryOp::Plus => strict(&[expr]),
        },
        E::Cast { expr, .. } => strict(&[expr]),
        E::IsNull { expr, .. } => match outcomes(expr, row) {
            Outcomes::NULL => Outcomes::TRUE,
            _ => Outcomes::ANY,
        },
        E::IsNotNull { expr, .. } => match outcomes(expr, row) {
            Outcomes::NULL => Outcomes::FALSE,
            _ => Outcomes::ANY,
        },
        // `expr >= low AND expr <= high`: FALSE, not NULL, when one bound is
        // NULL and the other rules the value out.
        E::Between {
            expr,
            negated,
            low,
            high,
            ..
        } => {
            let between = strict(&[expr, low]).and(strict(&[expr, high]));
            if *negated {
                between.not()
            } else {
                between
            }
        }
        // `expr = item OR expr = item ...`: a NULL item does not hide a match
        // with another one.
        E::InList {
            expr,
            list,
            negated,
            ..
        } => {
            let found = list
                .iter()
                .map(|item| strict(&[expr, item]))
                .reduce(Outcomes::or)
                .unwrap_or(Outcomes::ANY);
            if *negated {
                found.not()
            } else {
                found
            }
        }
        // May have a value although an operand is NULL (functions, CASE,
        // `NULL <> ALL('{}')`), or read no column of the row.
        E::Function { .. }
        | E::CaseExpr { .. }
        | E::Array { .. }
        | E::ArrayContains { .. }
        | E::ArrayElement(_)
        | E::GetField(_)
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::ScalarSubquery { .. }
        | E::Wildcard => Outcomes::ANY,
    }
}
