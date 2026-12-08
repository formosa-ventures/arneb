//! Runs an inner join below a LEFT JOIN whose preserved side it reads.
//!
//! ```text
//! Join(Inner, c)                         Projection(original column order)
//!   Join(Left, c_ab)          ──►          Join(Left, c_ab)
//!     A                                      Join(Inner, c)
//!     B                                        A
//!   Y                                          Y
//!                                            B
//! ```
//!
//! When `c` reads columns of `A` and `Y` only, `(A LEFT JOIN B) JOIN Y`
//! returns the same rows as `(A JOIN Y) LEFT JOIN B`: the LEFT JOIN keeps
//! every `A` row whatever `B` holds, and `c` never sees the columns it fills
//! with NULLs. Joining the dimensions first lets them filter the fact rows
//! before the LEFT JOIN joins (and, distributed, hash-partitions) them —
//! TPC-DS q40/q80 join a sales table to its returns this way.
//!
//! The inner join may sit on either side, and the LEFT JOIN may be wrapped
//! in a column-only projection (the shape this pass itself leaves, so a
//! chain of inner joins moves down one join at a time). The pass also crosses
//! a filter directly over the LEFT JOIN, keeping its predicate above the
//! rebuilt LEFT JOIN so it still sees the NULL-filled rows. Runs after
//! `JoinReorder`, so the inner joins keep the order it chose. A join whose
//! condition reads a column of `B` stays where it is, as do RIGHT and FULL
//! joins.
//!
//! The rewrite does not look at cost. When `Y` matches several rows per `A`
//! row, the LEFT JOIN then probes more rows than it did above `Y`, and such
//! a join may get slower. q40 and q80 join dimensions on their keys, where
//! each fact row matches at most one row.

use arneb_common::error::PlanError;
use arneb_common::types::ColumnInfo;
use arneb_sql_parser::ast::JoinType;

use crate::analyzer::pullup_semi_anti::{recurse_children, rewrite_expr};
use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::plan::{simple_column_projection_indices, JoinCondition, LogicalPlan, PlanExpr};

/// Moves an inner join whose condition reads only a LEFT JOIN's preserved
/// side (and its own other input) below that LEFT JOIN.
#[derive(Debug, Default)]
pub struct InnerJoinBelowLeftJoin;

impl InnerJoinBelowLeftJoin {
    /// Construct the pass.
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for InnerJoinBelowLeftJoin {
    fn name(&self) -> &'static str {
        "InnerJoinBelowLeftJoin"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        Ok(rewrite(plan))
    }
}

fn rewrite(plan: LogicalPlan) -> LogicalPlan {
    sink(recurse_children(plan, &mut rewrite))
}

fn sink(plan: LogicalPlan) -> LogicalPlan {
    try_sink(&plan).unwrap_or(plan)
}

/// A LEFT JOIN, possibly under a filter and a column-only projection, as one input of an
/// inner join.
struct LeftJoinInput<'a> {
    preserved: &'a LogicalPlan,
    filled: &'a LogicalPlan,
    condition: &'a JoinCondition,
    predicate: Option<&'a PlanExpr>,
    preserved_width: usize,
    /// For each output column of the input, its index in the LEFT JOIN's
    /// output (preserved ++ filled).
    columns: Vec<usize>,
}

fn left_join_input(plan: &LogicalPlan) -> Option<LeftJoinInput<'_>> {
    let (join, columns) = match plan {
        LogicalPlan::Projection { input, exprs, .. } => (
            input.as_ref(),
            Some(simple_column_projection_indices(exprs)?),
        ),
        other => (other, None),
    };
    let (join, predicate) = match join {
        LogicalPlan::Filter { input, predicate } => (input.as_ref(), Some(predicate)),
        other => (other, None),
    };
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Left,
        condition,
        dynamic_filter_ids,
    } = join
    else {
        return None;
    };
    // Dynamic filters are assigned after this pass, so this is a guard
    // against a reordered pipeline rather than a case that occurs today.
    if !dynamic_filter_ids.is_empty() {
        return None;
    }
    if let Some(predicate) = predicate {
        // The inner join can duplicate a row, so crossing a volatile predicate
        // could change how many times it is evaluated.
        let mut volatile = false;
        super::type_coercion::walk_expr(predicate.clone(), &mut |expr| {
            if let PlanExpr::Function { name, .. } = &expr {
                volatile |= super::is_volatile_function(name);
            }
            expr
        });
        if volatile {
            return None;
        }
    }
    let preserved_width = left.schema().len();
    let width = preserved_width + right.schema().len();
    let columns = columns.unwrap_or_else(|| (0..width).collect());
    if columns.iter().any(|&c| c >= width) {
        return None;
    }
    Some(LeftJoinInput {
        preserved: left,
        filled: right,
        condition,
        predicate,
        preserved_width,
        columns,
    })
}

fn try_sink(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        condition: JoinCondition::On(condition),
        dynamic_filter_ids,
    } = plan
    else {
        return None;
    };
    // See `left_join_input`: a guard against a reordered pipeline.
    if !dynamic_filter_ids.is_empty() {
        return None;
    }
    let output = plan.schema();
    if let Some(input) = left_join_input(left) {
        if let Some(sunk) = sink_from_left(input, right, condition, &output) {
            return Some(sunk);
        }
    }
    sink_from_right(left, left_join_input(right)?, condition, &output)
}

/// `Inner(L, Y)` with `L` the LEFT JOIN of `A` and `B`: becomes
/// `Left(Inner(A, Y), B)`, whose output `A ++ Y ++ B` is projected back to
/// `L ++ Y`.
fn sink_from_left(
    input: LeftJoinInput<'_>,
    other: &LogicalPlan,
    condition: &PlanExpr,
    output: &[ColumnInfo],
) -> Option<LogicalPlan> {
    let a = input.preserved_width;
    let l_width = input.columns.len();
    let y_width = other.schema().len();
    let mut reads_preserved = false;
    let inner_condition = remap(condition.clone(), &mut |idx| {
        if idx < l_width {
            let m = input.columns[idx];
            reads_preserved = true;
            (m < a).then_some(m)
        } else {
            Some(a + idx - l_width)
        }
    })?;
    if !reads_preserved {
        return None;
    }
    let inner = sink(LogicalPlan::Join {
        left: Box::new(input.preserved.clone()),
        right: Box::new(other.clone()),
        join_type: JoinType::Inner,
        condition: JoinCondition::On(inner_condition),
        dynamic_filter_ids: Vec::new(),
    });
    let join = left_join(inner, &input, &mut |idx| {
        if idx < a {
            idx
        } else {
            idx + y_width
        }
    })?;
    let order = input
        .columns
        .iter()
        .map(|&m| if m < a { m } else { m + y_width })
        .chain(a..a + y_width)
        .collect();
    Some(project(join, order, output))
}

/// `Inner(Y, L)` with `L` the LEFT JOIN of `A` and `B`: becomes
/// `Left(Inner(Y, A), B)`, whose output `Y ++ A ++ B` is projected back to
/// `Y ++ L`.
fn sink_from_right(
    other: &LogicalPlan,
    input: LeftJoinInput<'_>,
    condition: &PlanExpr,
    output: &[ColumnInfo],
) -> Option<LogicalPlan> {
    let a = input.preserved_width;
    let y_width = other.schema().len();
    let mut reads_preserved = false;
    let inner_condition = remap(condition.clone(), &mut |idx| {
        if idx < y_width {
            Some(idx)
        } else {
            let m = *input.columns.get(idx - y_width)?;
            reads_preserved = true;
            (m < a).then_some(y_width + m)
        }
    })?;
    if !reads_preserved {
        return None;
    }
    let inner = sink(LogicalPlan::Join {
        left: Box::new(other.clone()),
        right: Box::new(input.preserved.clone()),
        join_type: JoinType::Inner,
        condition: JoinCondition::On(inner_condition),
        dynamic_filter_ids: Vec::new(),
    });
    let join = left_join(inner, &input, &mut |idx| idx + y_width)?;
    let order = (0..y_width)
        .chain(input.columns.iter().map(|&m| y_width + m))
        .collect();
    Some(project(join, order, output))
}

/// The LEFT JOIN of `input` rebuilt over `preserved`, its condition's column
/// indices mapped by `shift`.
fn left_join(
    preserved: LogicalPlan,
    input: &LeftJoinInput<'_>,
    shift: &mut dyn FnMut(usize) -> usize,
) -> Option<LogicalPlan> {
    let condition = match input.condition {
        JoinCondition::On(expr) => JoinCondition::On(remap(expr.clone(), &mut |i| Some(shift(i)))?),
        JoinCondition::None => JoinCondition::None,
    };
    let join = LogicalPlan::Join {
        left: Box::new(preserved),
        right: Box::new(input.filled.clone()),
        join_type: JoinType::Left,
        condition,
        dynamic_filter_ids: Vec::new(),
    };
    let Some(predicate) = input.predicate else {
        return Some(join);
    };
    Some(LogicalPlan::Filter {
        input: Box::new(join),
        predicate: remap(predicate.clone(), &mut |i| Some(shift(i)))?,
    })
}

fn remap(expr: PlanExpr, f: &mut dyn FnMut(usize) -> Option<usize>) -> Option<PlanExpr> {
    rewrite_expr(expr, &mut |index, name, span| {
        Some(PlanExpr::Column {
            index: f(index)?,
            name,
            span,
        })
    })
}

/// Projects `input` to the columns at `order`, named and typed as `output`.
/// Skips the projection when `order` is the identity and the input schema equals `output`.
fn project(input: LogicalPlan, order: Vec<usize>, output: &[ColumnInfo]) -> LogicalPlan {
    if order.iter().copied().eq(0..input.schema().len()) && input.schema() == output {
        return input;
    }
    let exprs = order
        .into_iter()
        .zip(output)
        .map(|(index, column)| PlanExpr::Column {
            index,
            name: column.name.clone(),
            span: None,
        })
        .collect();
    LogicalPlan::Projection {
        input: Box::new(input),
        exprs,
        schema: output.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{DataType, TableReference};
    use arneb_sql_parser::ast::BinaryOp;

    fn scan(name: &str, columns: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: columns
                .iter()
                .map(|c| ColumnInfo {
                    name: c.to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn col(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }
    }

    fn eq(left: PlanExpr, right: PlanExpr) -> JoinCondition {
        JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::Eq,
            right: Box::new(right),
            span: None,
        })
    }

    fn join(
        join_type: JoinType,
        left: LogicalPlan,
        right: LogicalPlan,
        c: JoinCondition,
    ) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            condition: c,
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn fact_left_join_returns() -> LogicalPlan {
        join(
            JoinType::Left,
            scan("fact", &["k", "x"]),
            scan("ret", &["rk", "v"]),
            eq(col(0, "k"), col(2, "rk")),
        )
    }

    fn names(plan: &LogicalPlan) -> Vec<String> {
        plan.schema().into_iter().map(|c| c.name).collect()
    }

    #[test]
    fn a_join_on_the_preserved_side_runs_below_and_keeps_the_column_order() {
        let plan = join(
            JoinType::Inner,
            fact_left_join_returns(),
            scan("dim", &["dx", "t"]),
            eq(col(1, "x"), col(4, "dx")),
        );
        let before = names(&plan);
        let after = rewrite(plan);
        assert_eq!(names(&after), before);
        let LogicalPlan::Projection { input, exprs, .. } = &after else {
            panic!("{after}");
        };
        let indices = simple_column_projection_indices(exprs).unwrap();
        assert_eq!(indices, vec![0, 1, 4, 5, 2, 3]);
        let LogicalPlan::Join {
            left,
            join_type: JoinType::Left,
            condition: JoinCondition::On(on),
            ..
        } = input.as_ref()
        else {
            panic!("{after}");
        };
        assert_eq!(on.to_string(), "k = rk");
        let mut referenced = Vec::new();
        remap(on.clone(), &mut |i| {
            referenced.push(i);
            Some(i)
        });
        assert_eq!(referenced, vec![0, 4]);
        assert!(matches!(
            left.as_ref(),
            LogicalPlan::Join {
                join_type: JoinType::Inner,
                ..
            }
        ));
    }

    #[test]
    fn a_dimension_on_the_left_needs_no_projection() {
        let plan = join(
            JoinType::Inner,
            scan("dim", &["dx", "t"]),
            fact_left_join_returns(),
            eq(col(0, "dx"), col(3, "x")),
        );
        let before = names(&plan);
        let after = rewrite(plan);
        assert_eq!(names(&after), before);
        assert!(
            matches!(
                &after,
                LogicalPlan::Join {
                    join_type: JoinType::Left,
                    ..
                }
            ),
            "{after}"
        );
    }

    /// A derived table that renames the LEFT JOIN's columns keeps its names
    /// after the dimension moves below: the column order is unchanged, but
    /// the plan under it names the columns after the tables. The types match
    /// the scans', so only the names differ.
    #[test]
    fn a_renaming_projection_over_the_left_join_keeps_its_names() {
        let renamed = LogicalPlan::Projection {
            input: Box::new(fact_left_join_returns()),
            exprs: vec![col(0, "k"), col(1, "x"), col(2, "rk"), col(3, "v")],
            schema: ["fk", "fx", "rk2", "rv"]
                .iter()
                .map(|n| ColumnInfo {
                    name: n.to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                })
                .collect(),
        };
        let plan = join(
            JoinType::Inner,
            scan("dim", &["dx", "t"]),
            renamed,
            eq(col(0, "dx"), col(3, "fx")),
        );
        let before = names(&plan);
        let after = rewrite(plan);
        assert_eq!(names(&after), before, "{after}");
    }

    #[test]
    fn a_join_on_the_filled_side_stays_above() {
        let plan = join(
            JoinType::Inner,
            fact_left_join_returns(),
            scan("dim", &["dx", "t"]),
            eq(col(2, "rk"), col(5, "t")),
        );
        let after = rewrite(plan.clone());
        assert_eq!(after.to_string(), plan.to_string());
    }

    /// `fact LEFT JOIN ret` under the filter `rk IS NULL`, which reads the
    /// side the LEFT JOIN fills.
    fn sales_never_returned() -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(fact_left_join_returns()),
            predicate: PlanExpr::IsNull {
                expr: Box::new(col(2, "rk")),
                span: None,
            },
        }
    }

    /// The LEFT JOIN in `plan` and the filters above it (not inside it).
    fn left_join_and_filters_above(plan: &LogicalPlan) -> (Option<&LogicalPlan>, Vec<String>) {
        let mut filters = Vec::new();
        let mut node = plan;
        loop {
            match node {
                LogicalPlan::Join {
                    join_type: JoinType::Left,
                    ..
                } => return (Some(node), filters),
                LogicalPlan::Filter { input, predicate } => {
                    filters.push(predicate.to_string());
                    node = input;
                }
                LogicalPlan::Projection { input, .. } => node = input,
                _ => return (None, filters),
            }
        }
    }

    #[test]
    fn a_filter_over_the_left_join_does_not_keep_the_join_above() {
        for (plan, dim_first) in [
            (
                join(
                    JoinType::Inner,
                    sales_never_returned(),
                    scan("dim", &["dx", "t"]),
                    eq(col(1, "x"), col(4, "dx")),
                ),
                false,
            ),
            (
                join(
                    JoinType::Inner,
                    scan("dim", &["dx", "t"]),
                    sales_never_returned(),
                    eq(col(0, "dx"), col(3, "x")),
                ),
                true,
            ),
        ] {
            let before = names(&plan);
            let after = rewrite(plan);
            assert_eq!(names(&after), before, "dim first {dim_first}: {after}");
            let (left_join, filters) = left_join_and_filters_above(&after);
            let Some(LogicalPlan::Join { left, .. }) = left_join else {
                panic!("dim first {dim_first}: no LEFT JOIN on top: {after}");
            };
            assert!(
                matches!(
                    left.as_ref(),
                    LogicalPlan::Join {
                        join_type: JoinType::Inner,
                        ..
                    }
                ),
                "dim first {dim_first}: {after}"
            );
            assert_eq!(filters, ["rk IS NULL"], "dim first {dim_first}: {after}");
        }
    }

    #[test]
    fn a_join_on_the_filled_side_stays_above_a_filter() {
        let plan = join(
            JoinType::Inner,
            sales_never_returned(),
            scan("dim", &["dx", "t"]),
            eq(col(3, "v"), col(5, "t")),
        );
        let after = rewrite(plan.clone());
        assert_eq!(after.to_string(), plan.to_string());
    }

    /// A dimension can match a row more than once: below a filter that calls
    /// `random()` it would draw once per match instead of once per row.
    #[test]
    fn a_volatile_filter_keeps_the_join_above() {
        let random_filter = LogicalPlan::Filter {
            input: Box::new(fact_left_join_returns()),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Function {
                    order_by: None,
                    name: "random".to_string(),
                    args: Vec::new(),
                    distinct: false,
                    span: None,
                }),
                op: BinaryOp::Lt,
                right: Box::new(col(1, "x")),
                span: None,
            },
        };
        let plan = join(
            JoinType::Inner,
            random_filter,
            scan("dim", &["dx", "t"]),
            eq(col(1, "x"), col(4, "dx")),
        );
        let after = rewrite(plan.clone());
        assert_eq!(after.to_string(), plan.to_string());
    }
}
