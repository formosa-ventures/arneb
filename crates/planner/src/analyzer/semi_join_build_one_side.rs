//! `SemiJoinBuildOneSide`: an inner join in the build of a semi or anti join
//! becomes a semi join when nothing above it reads one of its two sides.
//!
//! ```text
//! SemiJoin(k = o)                        SemiJoin(k = o)
//!   P                                      P
//!   Projection(o)                          Projection(o)
//!     Join(Inner, o = o2 AND w <> w2)        SemiJoin(o = o2, w <> w2)
//!       A(o, w)                                A(o, w)
//!       B(o2, w2)                              B(o2, w2)
//! ```
//!
//! A semi or anti join only asks whether its build has a match, so it reads
//! the build as a set of rows. An inner join whose `B` columns nobody reads
//! repeats each `A` row once per match, and as a set that is the `A` rows with
//! a match. TPC-DS q95 joins `web_sales` to itself in both of its builds: at
//! SF30 the inner joins produce 103.9 M and 136.3 M rows, of which only the
//! distinct order numbers matter.
//!
//! The pass walks down from each build through the operators whose output, as
//! a set, depends on their input as a set only: filters, projections, sorts,
//! joins, `DISTINCT`, set operations and a `GROUP BY` without aggregate
//! functions. Below anything else (an aggregate with functions, a `LIMIT`, a
//! window, a volatile expression) every row counts again, and only the semi
//! and anti joins further down start over with their own builds.
//!
//! A join to a smaller table is left alone: it is typically a join to a
//! dimension's key, which matches each row at most once, and the inner join
//! can build on the small side. The sizes compared are the catalog's row
//! counts, without filters: a filtered dimension still has one row per key.
//! Runs after `JoinReorder`, so the joins keep the order it chose, and before
//! `SemiJoinDedupBuild`, which reduces the builds that still read a join.

use std::collections::{BTreeSet, HashMap};

use arneb_common::error::PlanError;
use arneb_common::types::DataType;
use arneb_sql_parser::ast::JoinType;

use crate::analyzer::predicate_pushdown::{combine_and, is_spanning_equality};
use crate::analyzer::pullup_semi_anti::{recurse_children, split_and_atoms};
use crate::analyzer::semi_join_dedup::{collect_indices, walk_remap};
use crate::analyzer::{plan_expr_type, AnalysisPass, AnalyzerContext};
use crate::cost::CatalogStats;
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr};

/// Analysis pass that turns inner joins in semi and anti join builds into
/// semi joins; see the module documentation.
#[derive(Debug, Default)]
pub struct SemiJoinBuildOneSide;

impl SemiJoinBuildOneSide {
    /// Construct the pass.
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for SemiJoinBuildOneSide {
    fn name(&self) -> &'static str {
        "SemiJoinBuildOneSide"
    }

    fn analyze(
        &self,
        mut plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        if !ctx.catalog_stats.is_empty() {
            rewrite(&mut plan, None, &ctx.catalog_stats);
        }
        Ok(plan)
    }
}

/// Output columns of a plan, by index.
type Columns = BTreeSet<usize>;

/// Where the rewrite moved the output columns of a plan: old index to new
/// index, for at least every column that is read. `None` when the output
/// columns are the same as before.
type Moved = Option<HashMap<usize, usize>>;

/// Rewrites `plan` in place. `reads` is `None` when every row of `plan`
/// matters; otherwise its rows matter as a set only, and only the columns in
/// `reads` are read.
fn rewrite(plan: &mut LogicalPlan, reads: Option<&Columns>, stats: &CatalogStats) -> Moved {
    use LogicalPlan as L;

    if let Some(reads) = reads {
        if let Some((semi_join, first)) = keep_one_side(plan, reads, stats) {
            *plan = semi_join;
            let kept_reads = reads.iter().map(|i| i - first).collect();
            let moved = rewrite(plan, Some(&kept_reads), stats);
            return Some(reads.iter().map(|&i| (i, at(&moved, i - first))).collect());
        }
    }

    match (plan, reads) {
        (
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
            },
            reads,
        ) if !any_volatile([&*left_key, &*right_key].into_iter().chain(&*residual)) => {
            let width = left.schema().len();
            let on = columns_of(&*residual);
            let (mut left_reads, mut right_reads) = split_at(&on, width);
            left_reads.extend(columns_of([&*left_key]));
            right_reads.extend(columns_of([&*right_key]));
            let left_moved = match reads {
                Some(reads) => {
                    left_reads.extend(reads);
                    rewrite(left, Some(&left_reads), stats)
                }
                None => rewrite(left, None, stats),
            };
            let right_moved = rewrite(right, Some(&right_reads), stats);
            move_columns(left_key, &left_moved);
            move_columns(right_key, &right_moved);
            if let Some(residual) = residual {
                let moved = joined(&on, width, &left_moved, left.schema().len(), &right_moved);
                move_columns(residual, &moved);
            }
            left_moved
        }
        // An outer join stays, and so does an inner join with both sides
        // read; the rows of either input matter as a set only.
        (
            L::Join {
                left,
                right,
                condition,
                ..
            },
            Some(reads),
        ) if !any_volatile(on_expr(condition)) => {
            let width = left.schema().len();
            let mut reads = reads.clone();
            reads.extend(columns_of(on_expr(condition)));
            let (left_reads, right_reads) = split_at(&reads, width);
            let left_moved = rewrite(left, Some(&left_reads), stats);
            let right_moved = rewrite(right, Some(&right_reads), stats);
            let moved = joined(
                &reads,
                width,
                &left_moved,
                left.schema().len(),
                &right_moved,
            );
            if let JoinCondition::On(on) = condition {
                move_columns(on, &moved);
            }
            moved
        }
        (L::Filter { input, predicate }, Some(reads)) if !any_volatile([&*predicate]) => {
            let mut reads = reads.clone();
            reads.extend(columns_of([&*predicate]));
            let moved = rewrite(input, Some(&reads), stats);
            move_columns(predicate, &moved);
            moved
        }
        (L::Sort { input, order_by }, Some(reads)) => {
            let mut reads = reads.clone();
            reads.extend(columns_of(order_by.iter().map(|sort| &sort.expr)));
            let moved = rewrite(input, Some(&reads), stats);
            for sort in order_by {
                move_columns(&mut sort.expr, &moved);
            }
            moved
        }
        (
            L::Projection {
                input,
                exprs,
                schema,
            },
            Some(reads),
        ) if !any_volatile(&*exprs) => {
            let mut reads = reads.clone();
            if reads.is_empty() {
                // One column stays to carry the number of rows.
                reads.extend(0..exprs.len().min(1));
            }
            let input_reads = columns_of(reads.iter().map(|&i| &exprs[i]));
            let moved = rewrite(input, Some(&input_reads), stats);
            // An expression nobody reads may read a column that is gone.
            moved.as_ref()?;
            *exprs = reads.iter().map(|&i| exprs[i].clone()).collect();
            *schema = reads.iter().map(|&i| schema[i].clone()).collect();
            for expr in exprs {
                move_columns(expr, &moved);
            }
            Some(reads.iter().enumerate().map(|(new, &i)| (i, new)).collect())
        }
        (L::Distinct { input }, Some(reads)) => rewrite(input, Some(reads), stats),
        (
            L::Aggregate {
                input,
                group_by,
                aggr_exprs,
                ..
            },
            Some(_),
        ) if aggr_exprs.is_empty() && !group_by.is_empty() && !any_volatile(&*group_by) => {
            let moved = rewrite(input, Some(&columns_of(&*group_by)), stats);
            for key in group_by {
                move_columns(key, &moved);
            }
            None
        }
        // The inputs line up by position. With every column read, a rewrite
        // leaves the columns where they are.
        (L::UnionAll { inputs }, Some(_)) => {
            for input in inputs {
                rewrite_reading_all(input, stats);
            }
            None
        }
        (L::Intersect { left, right } | L::Except { left, right }, Some(_)) => {
            rewrite_reading_all(left, stats);
            rewrite_reading_all(right, stats);
            None
        }
        (plan, _) => {
            let owned = std::mem::replace(plan, L::OneRow);
            *plan = recurse_children(owned, &mut |mut child| {
                rewrite(&mut child, None, stats);
                child
            });
            None
        }
    }
}

fn rewrite_reading_all(plan: &mut LogicalPlan, stats: &CatalogStats) {
    let all = (0..plan.schema().len()).collect();
    rewrite(plan, Some(&all), stats);
}

/// The semi join `plan` becomes when it is an inner join and `reads` leaves
/// one side out, and the index in `plan` of the first column of the side kept.
fn keep_one_side(
    plan: &LogicalPlan,
    reads: &Columns,
    stats: &CatalogStats,
) -> Option<(LogicalPlan, usize)> {
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        condition: JoinCondition::On(on),
        ..
    } = plan
    else {
        return None;
    };
    if any_volatile([on]) {
        return None;
    }
    let width = left.schema().len();
    let (kept, dropped, first) =
        if reads.iter().all(|&i| i < width) && is_as_large(right, left, stats) {
            (left, right, 0)
        } else if reads.iter().all(|&i| i >= width) && is_as_large(left, right, stats) {
            (right, left, width)
        } else {
            return None;
        };

    // The condition over [kept ++ dropped].
    let kept_width = kept.schema().len();
    let on = if first == 0 {
        on.clone()
    } else {
        walk_remap(on.clone(), &|i| {
            Some(if i < width { kept_width + i } else { i - width })
        })
    };
    let (keys, residual): (Vec<_>, Vec<_>) = split_and_atoms(&on)
        .into_iter()
        .partition(|atom| is_spanning_equality(atom, kept_width));
    // A semi join hashes one key and tests the rest of the condition pair by
    // pair, so a second key equality is better off in a hash join.
    let [PlanExpr::BinaryOp { left, right, .. }] = keys.as_slice() else {
        return None;
    };
    let (left_key, right_key) = if columns_of([&**left]).iter().all(|&i| i < kept_width) {
        (left, right)
    } else {
        (right, left)
    };
    let left_key = left_key.as_ref().clone();
    let right_key = walk_remap(right_key.as_ref().clone(), &|i| Some(i - kept_width));
    let key_type = plan_expr_type(&left_key, &kept.schema())?;
    if !is_semi_join_key_type(&key_type)
        || plan_expr_type(&right_key, &dropped.schema())? != key_type
    {
        return None;
    }

    let semi_join = LogicalPlan::SemiJoin {
        left: kept.clone(),
        right: dropped.clone(),
        left_key,
        right_key,
        residual: (!residual.is_empty()).then(|| combine_and(residual)),
        dynamic_filter_ids: Vec::new(),
        probe_side_filter_ids: Vec::new(),
    };
    Some((semi_join, first))
}

/// Whether the catalog's row counts say `dropped` has at least as many rows
/// as `kept`.
fn is_as_large(dropped: &LogicalPlan, kept: &LogicalPlan, stats: &CatalogStats) -> bool {
    match (
        table_rows(dropped, true, stats),
        table_rows(kept, false, stats),
    ) {
        (Some(dropped), Some(kept)) => dropped >= kept,
        _ => false,
    }
}

/// The rows of the largest table `plan` returns rows of, by the catalog's row
/// counts; filters are ignored. `None` when a table has no row count. An
/// operator that groups or cuts rows returns at most its input's rows, which
/// is the answer for a side to keep; for a side to drop it counts as none.
fn table_rows(plan: &LogicalPlan, dropped: bool, stats: &CatalogStats) -> Option<u64> {
    use LogicalPlan as L;
    match plan {
        L::TableScan { table, .. } => stats.get(table)?.row_count,
        L::SemiJoin { left, .. } | L::AntiJoin { left, .. } => table_rows(left, dropped, stats),
        L::UnionAll { inputs } => inputs
            .iter()
            .map(|input| table_rows(input, dropped, stats))
            .sum(),
        L::Aggregate { .. }
        | L::RollupAggregate { .. }
        | L::Distinct { .. }
        | L::Intersect { .. }
        | L::Except { .. }
        | L::Limit { .. }
        | L::ScalarSubquery { .. }
            if dropped =>
        {
            Some(0)
        }
        _ => crate::plan_children(plan)
            .into_iter()
            .try_fold(0, |rows, child| {
                Some(table_rows(child, dropped, stats)?.max(rows))
            }),
    }
}

/// Key types a semi join can hash (`TypedKey` in the execution crate). An
/// inner join compares any other type row by row.
fn is_semi_join_key_type(data_type: &DataType) -> bool {
    super::is_integer_type(data_type)
        || matches!(
            data_type,
            DataType::Float32
                | DataType::Float64
                | DataType::Decimal128 { .. }
                | DataType::Utf8
                | DataType::Char(_)
                | DataType::Boolean
                | DataType::Date32
                | DataType::Timestamp { .. }
        )
}

fn on_expr(condition: &JoinCondition) -> Option<&PlanExpr> {
    match condition {
        JoinCondition::On(on) => Some(on),
        JoinCondition::None => None,
    }
}

/// How often a volatile expression is evaluated depends on the number of
/// rows, duplicates included.
pub(crate) fn any_volatile<'a>(exprs: impl IntoIterator<Item = &'a PlanExpr>) -> bool {
    let mut volatile = false;
    for expr in exprs {
        super::type_coercion::walk_expr(expr.clone(), &mut |e| {
            if let PlanExpr::Function { name, .. } = &e {
                volatile |= super::is_volatile_function(name);
            }
            e
        });
    }
    volatile
}

fn columns_of<'a>(exprs: impl IntoIterator<Item = &'a PlanExpr>) -> Columns {
    let mut columns = Columns::new();
    for expr in exprs {
        collect_indices(expr, &mut |i| {
            columns.insert(i);
        });
    }
    columns
}

/// Splits columns of [left ++ right] into those of each side.
fn split_at(columns: &Columns, left_width: usize) -> (Columns, Columns) {
    let (left, right): (Columns, Columns) = columns.iter().partition(|&&i| i < left_width);
    (left, right.into_iter().map(|i| i - left_width).collect())
}

/// Where the columns `reads` of [left ++ right] are after both sides moved.
fn joined(
    reads: &Columns,
    old_left_width: usize,
    left: &Moved,
    new_left_width: usize,
    right: &Moved,
) -> Moved {
    if left.is_none() && right.is_none() {
        return None;
    }
    Some(
        reads
            .iter()
            .map(|&i| {
                let new = if i < old_left_width {
                    at(left, i)
                } else {
                    new_left_width + at(right, i - old_left_width)
                };
                (i, new)
            })
            .collect(),
    )
}

fn at(moved: &Moved, column: usize) -> usize {
    moved.as_ref().map_or(column, |moved| moved[&column])
}

fn move_columns(expr: &mut PlanExpr, moved: &Moved) {
    if moved.is_some() {
        *expr = walk_remap(expr.clone(), &|i| Some(at(moved, i)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_catalog::TableStatistics;
    use arneb_common::types::{ColumnInfo, ScalarValue, TableReference};
    use arneb_sql_parser::ast::BinaryOp;

    /// A table `name(k, x)`.
    fn scan(name: &str, key_type: DataType) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: [("k", key_type), ("x", DataType::Int64)]
                .into_iter()
                .map(|(name, data_type)| ColumnInfo {
                    name: name.to_string(),
                    data_type,
                    nullable: true,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    /// `left JOIN right ON left.k = right.k`, two columns on each side.
    fn inner_join(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(col(0)),
                op: BinaryOp::Eq,
                right: Box::new(col(2)),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        }
    }

    /// The build of a semi join on `key` after the pass; `a` and `b` have as
    /// many rows.
    fn rewritten_build(build: LogicalPlan, key: PlanExpr) -> LogicalPlan {
        let mut stats = CatalogStats::new();
        for name in ["a", "b"] {
            stats.insert(
                TableReference::table(name),
                TableStatistics {
                    row_count: Some(100),
                    size_bytes: None,
                    columns: HashMap::new(),
                },
            );
        }
        let mut plan = LogicalPlan::SemiJoin {
            left: Box::new(scan("p", DataType::Int64)),
            right: Box::new(build),
            left_key: key.clone(),
            right_key: key,
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        };
        rewrite(&mut plan, None, &stats);
        match plan {
            LogicalPlan::SemiJoin { right, .. } => *right,
            other => panic!("the semi join is gone:\n{other}"),
        }
    }

    fn is_inner_join(plan: &LogicalPlan) -> bool {
        matches!(plan, LogicalPlan::Join { .. })
    }

    /// The inner join compares such keys row by row; a semi join fails on
    /// them.
    #[test]
    fn a_key_type_a_semi_join_cannot_hash_keeps_the_inner_join() {
        for (key_type, stays) in [(DataType::Int64, false), (DataType::Binary, true)] {
            let join = inner_join(scan("a", key_type.clone()), scan("b", key_type.clone()));
            let build = rewritten_build(join, col(0));
            assert_eq!(is_inner_join(&build), stays, "{key_type:?}:\n{build}");
        }
    }

    /// The catalog's row count says nothing about the number of groups.
    #[test]
    fn a_grouped_side_is_not_dropped() {
        let b = scan("b", DataType::Int64);
        let grouped = LogicalPlan::Aggregate {
            schema: b.schema(),
            input: Box::new(b),
            group_by: vec![col(0), col(1)],
            aggr_exprs: Vec::new(),
        };
        let build = rewritten_build(inner_join(scan("a", DataType::Int64), grouped), col(0));
        assert!(is_inner_join(&build), "{build}");
    }

    /// Each joined row draws its own random number.
    #[test]
    fn a_volatile_filter_above_the_join_counts_its_rows() {
        let filter = |right| LogicalPlan::Filter {
            input: Box::new(inner_join(
                scan("a", DataType::Int64),
                scan("b", DataType::Int64),
            )),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(col(1)),
                op: BinaryOp::Lt,
                right: Box::new(right),
                span: None,
            },
        };
        let random = PlanExpr::Function {
            name: "random".to_string(),
            args: Vec::new(),
            distinct: false,
            order_by: None,
            span: None,
        };
        for (right, stays) in [(col(0), false), (random, true)] {
            let build = rewritten_build(filter(right), col(0));
            let LogicalPlan::Filter { input, .. } = &build else {
                panic!("the filter is gone:\n{build}");
            };
            assert_eq!(is_inner_join(input), stays, "{build}");
        }
    }

    /// `EXISTS` without a correlation reads no column of its build, only
    /// whether it has a row.
    #[test]
    fn a_projection_nobody_reads_keeps_a_column() {
        let join = inner_join(scan("a", DataType::Int64), scan("b", DataType::Int64));
        let projection = LogicalPlan::Projection {
            exprs: vec![col(1), col(3)],
            schema: vec![join.schema()[1].clone(), join.schema()[3].clone()],
            input: Box::new(join),
        };
        let one = PlanExpr::Literal {
            value: ScalarValue::Int32(1),
            span: None,
        };
        let build = rewritten_build(projection, one);
        let LogicalPlan::Projection { input, exprs, .. } = &build else {
            panic!("the projection is gone:\n{build}");
        };
        assert_eq!(exprs.len(), 1, "{build}");
        assert!(matches!(**input, LogicalPlan::SemiJoin { .. }), "\n{build}");
    }
}
