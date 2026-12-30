//! `SemiJoinDedupBuild`: reduce a semi or anti join build that reads a join
//! to the distinct rows of the columns the join reads.
//!
//! The build is wrapped in an aggregate that groups on the build columns the
//! join key and the residual read, with no aggregate expressions, and
//! `right_key` and the residual are rewritten to the new layout. A build that
//! joins tables can repeat each key many times (TPC-DS q95's builds join
//! `web_sales` to itself on the order number: 103.9 M and 136.3 M rows), so
//! the hash table is built over far fewer rows. With a residual, the build
//! keeps the residual's columns next to the key, so the reduction groups on
//! both.
//!
//! Only builds that read a join are reduced. On a build over one table the
//! extra aggregate cost more than it saved: TPC-DS q16 went from 2.4 s to
//! 20.2 s, q94 and TPC-H q04 slowed down, and TPC-H q21 ran a worker out of
//! memory at SF30. A build that is already distinct on those columns is left
//! alone, and so is one the join reads no column of (an empty GROUP BY would
//! return one row for an empty build).

use std::collections::{HashMap, HashSet};

use arneb_common::error::PlanError;
use arneb_common::types::ColumnInfo;

use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::plan::{LogicalPlan, PlanExpr};

/// Analysis pass that reduces semi and anti join builds that read a join to
/// distinct rows; see the module documentation.
pub struct SemiJoinDedupBuild;

impl SemiJoinDedupBuild {
    pub fn new() -> Self {
        Self
    }
}

impl Default for SemiJoinDedupBuild {
    fn default() -> Self {
        Self::new()
    }
}

impl AnalysisPass for SemiJoinDedupBuild {
    fn name(&self) -> &'static str {
        "SemiJoinDedupBuild"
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
    use LogicalPlan as L;

    match plan {
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        } => {
            let left = Box::new(rewrite(*left));
            let (right, right_key, residual) =
                dedup_build_side(rewrite(*right), right_key, residual, left.schema().len());
            L::SemiJoin {
                left,
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                dynamic_filter_ids,
                probe_side_filter_ids,
            }
        }
        L::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        } => {
            let left = Box::new(rewrite(*left));
            let (right, right_key, residual) =
                dedup_build_side(rewrite(*right), right_key, residual, left.schema().len());
            L::AntiJoin {
                left,
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                probe_side_filter_ids,
            }
        }
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(rewrite(*input)),
            predicate,
        },
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(rewrite(*input)),
            exprs,
            schema,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(rewrite(*input)),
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
            input: Box::new(rewrite(*input)),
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
            input: Box::new(rewrite(*input)),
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
            input: Box::new(rewrite(*input)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(rewrite(*input)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(rewrite(*input)),
            limit,
            offset,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(rewrite(*input)),
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => L::Join {
            left: Box::new(rewrite(*left)),
            right: Box::new(rewrite(*right)),
            join_type,
            condition,
            dynamic_filter_ids,
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(rewrite).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(rewrite(*left)),
            right: Box::new(rewrite(*right)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(rewrite(*left)),
            right: Box::new(rewrite(*right)),
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(rewrite(*subplan)),
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(rewrite(*input)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(Box::new(rewrite(*input)), srfs, schema),
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(rewrite(*input)),
            analyze,
        },
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(rewrite(*input)),
            id_column,
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(rewrite(*source)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(rewrite(*source)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(rewrite(*plan)),
        },
        // Leaves and non-recursive variants.
        other => other,
    }
}

fn reads_join(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Join { .. })
        || crate::plan_children(plan).into_iter().any(reads_join)
}

fn distinct_on(plan: &LogicalPlan, columns: &HashSet<usize>) -> bool {
    match plan {
        LogicalPlan::Aggregate { group_by, .. } => {
            (0..group_by.len()).all(|i| columns.contains(&i))
        }
        LogicalPlan::Distinct { input } => (0..input.schema().len()).all(|i| columns.contains(&i)),
        LogicalPlan::Filter { input, .. } => distinct_on(input, columns),
        LogicalPlan::Projection { input, exprs, .. } => {
            let source_columns = columns
                .iter()
                .filter_map(|i| match exprs.get(*i) {
                    Some(PlanExpr::Column { index, .. }) => Some(*index),
                    _ => None,
                })
                .collect();
            distinct_on(input, &source_columns)
        }
        _ => false,
    }
}

fn dedup_build_side(
    right: LogicalPlan,
    right_key: PlanExpr,
    residual: Option<PlanExpr>,
    left_width: usize,
) -> (LogicalPlan, PlanExpr, Option<PlanExpr>) {
    if !reads_join(&right) {
        return (right, right_key, residual);
    }
    let right_schema = right.schema();
    let right_width = right_schema.len();

    // Indices in `right` that the right_key and the residual reference.
    let mut needed_right: Vec<usize> = Vec::new();
    let mut seen: HashSet<usize> = HashSet::new();
    let mut push = |idx: usize| {
        if seen.insert(idx) {
            needed_right.push(idx);
        }
    };
    collect_indices(&right_key, &mut push);

    // Indices the residual references (in the joined layout). Keep
    // only the right-side portion; left-side indices are unchanged.
    if let Some(expr) = &residual {
        collect_indices(expr, &mut |idx| {
            if idx >= left_width {
                let r = idx - left_width;
                if r < right_width {
                    push(r);
                }
            }
        });
    }
    needed_right.sort_unstable();
    // An empty GROUP BY would produce one row even for an empty build.
    if needed_right.is_empty() || distinct_on(&right, &seen) {
        return (right, right_key, residual);
    }

    // Group-by expressions: one Column per needed_right index, in
    // needed_right order.
    let mut proj_exprs: Vec<PlanExpr> = Vec::with_capacity(needed_right.len());
    let mut proj_schema: Vec<ColumnInfo> = Vec::with_capacity(needed_right.len());
    let mut old_to_new: HashMap<usize, usize> = HashMap::new();
    for (new_pos, &old_idx) in needed_right.iter().enumerate() {
        proj_exprs.push(PlanExpr::Column {
            index: old_idx,
            name: right_schema[old_idx].name.clone(),
            span: None,
        });
        proj_schema.push(right_schema[old_idx].clone());
        old_to_new.insert(old_idx, new_pos);
    }

    let aggregated = LogicalPlan::Aggregate {
        input: Box::new(right),
        group_by: proj_exprs,
        aggr_exprs: Vec::new(),
        schema: proj_schema,
    };

    // Rewrite right_key indices: in the new aggregated schema,
    // column N appears at position `old_to_new[old_idx]`.
    let new_right_key = remap_right_indices(right_key, &old_to_new);

    // Rewrite residual: split into left part (indices < left_width,
    // unchanged) and right part (indices >= left_width, remapped to
    // left_width + new_pos).
    let new_residual = residual.map(|expr| remap_residual(expr, left_width, &old_to_new));

    (aggregated, new_right_key, new_residual)
}

/// Walk a [`PlanExpr`] and invoke `cb` once per `Column` leaf with
/// its `index`.
pub(super) fn collect_indices<F: FnMut(usize)>(expr: &PlanExpr, cb: &mut F) {
    match expr {
        PlanExpr::Column { index, .. } => cb(*index),
        PlanExpr::Literal { .. } | PlanExpr::Parameter { .. } | PlanExpr::Wildcard => {}
        PlanExpr::BinaryOp { left, right, .. } => {
            collect_indices(left, cb);
            collect_indices(right, cb);
        }
        PlanExpr::UnaryOp { expr, .. } => collect_indices(expr, cb),
        PlanExpr::Function { args, order_by, .. } => {
            for a in args {
                collect_indices(a, cb);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                collect_indices(&s.expr, cb);
            }
        }
        PlanExpr::IsNull { expr, .. } | PlanExpr::IsNotNull { expr, .. } => {
            collect_indices(expr, cb);
        }
        PlanExpr::InList { expr, list, .. } => {
            collect_indices(expr, cb);
            for e in list {
                collect_indices(e, cb);
            }
        }
        PlanExpr::Array { elements, .. } => {
            for e in elements {
                collect_indices(e, cb);
            }
        }
        PlanExpr::ArrayContains { expr, array, .. } => {
            collect_indices(expr, cb);
            collect_indices(array, cb);
        }
        PlanExpr::ArrayElement(pair) => {
            collect_indices(&pair.0, cb);
            collect_indices(&pair.1, cb);
        }
        PlanExpr::GetField(pair) => collect_indices(&pair.0, cb),
        PlanExpr::Between {
            expr, low, high, ..
        } => {
            collect_indices(expr, cb);
            collect_indices(low, cb);
            collect_indices(high, cb);
        }
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_indices(op, cb);
            }
            for (w, t) in when_clauses {
                collect_indices(w, cb);
                collect_indices(t, cb);
            }
            if let Some(e) = else_result {
                collect_indices(e, cb);
            }
        }
        PlanExpr::Cast { expr, .. } => collect_indices(expr, cb),
        PlanExpr::ScalarSubquery { .. } => {}
    }
}

/// Rewrite every `Column { index }` reference whose index appears in
/// `remap` to its mapped position. Used for the right_key — indices
/// reference the right schema directly (not the joined layout).
fn remap_right_indices(expr: PlanExpr, remap: &HashMap<usize, usize>) -> PlanExpr {
    walk_remap(expr, &|i| remap.get(&i).copied())
}

/// Rewrite a residual planned against `[left ++ right]` so its
/// right-side references land at `[left ++ projected_right]`. Left
/// indices (< left_width) are unchanged.
fn remap_residual(
    expr: PlanExpr,
    left_width: usize,
    right_old_to_new: &HashMap<usize, usize>,
) -> PlanExpr {
    walk_remap(expr, &|i| {
        if i < left_width {
            None
        } else {
            let r = i - left_width;
            right_old_to_new.get(&r).map(|&new_r| left_width + new_r)
        }
    })
}

pub(super) fn walk_remap(expr: PlanExpr, f: &dyn Fn(usize) -> Option<usize>) -> PlanExpr {
    match expr {
        PlanExpr::Column { index, name, span } => PlanExpr::Column {
            index: f(index).unwrap_or(index),
            name,
            span,
        },
        PlanExpr::Literal { .. } | PlanExpr::Parameter { .. } | PlanExpr::Wildcard => expr,
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => PlanExpr::BinaryOp {
            left: Box::new(walk_remap(*left, f)),
            op,
            right: Box::new(walk_remap(*right, f)),
            span,
        },
        PlanExpr::UnaryOp { op, expr, span } => PlanExpr::UnaryOp {
            op,
            expr: Box::new(walk_remap(*expr, f)),
            span,
        },
        PlanExpr::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => PlanExpr::Function {
            order_by: crate::plan::SortExpr::map_exprs(order_by, &mut |e| walk_remap(e, f)),
            name,
            args: args.into_iter().map(|a| walk_remap(a, f)).collect(),
            distinct,
            span,
        },
        PlanExpr::IsNull { expr, span } => PlanExpr::IsNull {
            expr: Box::new(walk_remap(*expr, f)),
            span,
        },
        PlanExpr::IsNotNull { expr, span } => PlanExpr::IsNotNull {
            expr: Box::new(walk_remap(*expr, f)),
            span,
        },
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => PlanExpr::InList {
            expr: Box::new(walk_remap(*expr, f)),
            list: list.into_iter().map(|e| walk_remap(e, f)).collect(),
            negated,
            span,
        },
        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => crate::map_array_contains(expr, array, negated, span, |e| walk_remap(e, f)),
        PlanExpr::ArrayElement(pair) => crate::map_array_element(pair, |e| walk_remap(e, f)),
        PlanExpr::GetField(pair) => crate::map_get_field(pair, |e| walk_remap(e, f)),
        PlanExpr::Array {
            elements,
            element_type,
            span,
        } => PlanExpr::Array {
            elements: elements.into_iter().map(|e| walk_remap(e, f)).collect(),
            element_type,
            span,
        },
        PlanExpr::Between {
            expr,
            low,
            high,
            negated,
            span,
        } => PlanExpr::Between {
            expr: Box::new(walk_remap(*expr, f)),
            low: Box::new(walk_remap(*low, f)),
            high: Box::new(walk_remap(*high, f)),
            negated,
            span,
        },
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => PlanExpr::CaseExpr {
            operand: operand.map(|o| Box::new(walk_remap(*o, f))),
            when_clauses: when_clauses
                .into_iter()
                .map(|(w, t)| (walk_remap(w, f), walk_remap(t, f)))
                .collect(),
            else_result: else_result.map(|e| Box::new(walk_remap(*e, f))),
            span,
        },
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => PlanExpr::Cast {
            expr: Box::new(walk_remap(*expr, f)),
            data_type,
            span,
        },
        PlanExpr::ScalarSubquery { .. } => expr,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::JoinCondition;
    use arneb_common::types::{DataType, TableReference};
    use arneb_sql_parser::ast::{BinaryOp, JoinType};

    fn scan(name: &str, columns: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: columns
                .iter()
                .map(|c| ColumnInfo {
                    name: c.to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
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

    /// `ws1.o1 IN (SELECT ws2.o2 FROM ws2 JOIN ws3 ON ws2.o2 = ws3.o3)`: a
    /// semi join whose build reads a join, as in TPC-DS q95.
    fn semi_join_over_a_joined_build() -> LogicalPlan {
        let build = LogicalPlan::Join {
            left: Box::new(scan("ws2", &["o2", "w2"])),
            right: Box::new(scan("ws3", &["o3", "w3"])),
            join_type: JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(col(0, "o2")),
                op: BinaryOp::Eq,
                right: Box::new(col(2, "o3")),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };
        LogicalPlan::SemiJoin {
            left: Box::new(scan("ws1", &["o1"])),
            right: Box::new(build),
            left_key: col(0, "o1"),
            right_key: col(0, "o2"),
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        }
    }

    /// Semi joins in `plan` whose build starts with the reducing aggregate.
    fn reduced_builds(plan: &LogicalPlan) -> usize {
        let here = match plan {
            LogicalPlan::SemiJoin { right, .. } => matches!(
                right.as_ref(),
                LogicalPlan::Aggregate { aggr_exprs, .. } if aggr_exprs.is_empty()
            ) as usize,
            _ => 0,
        };
        here + crate::plan_children(plan)
            .into_iter()
            .map(reduced_builds)
            .sum::<usize>()
    }

    /// A q95-shaped body is reduced wherever it sits: under `INSERT INTO ...
    /// SELECT`, a CTAS, a view definition, or the unique-id column a
    /// decorrelated subquery adds.
    #[test]
    fn a_joined_build_is_reduced_under_statements_and_unique_ids() {
        let table = || TableReference::table("t");
        let cases = [
            ("bare", semi_join_over_a_joined_build()),
            (
                "INSERT INTO ... SELECT",
                LogicalPlan::InsertInto {
                    table: table(),
                    planned: Default::default(),
                    source: Box::new(semi_join_over_a_joined_build()),
                },
            ),
            (
                "CREATE TABLE ... AS SELECT",
                LogicalPlan::CreateTableAsSelect {
                    name: table(),
                    source: Box::new(semi_join_over_a_joined_build()),
                },
            ),
            (
                "CREATE VIEW",
                LogicalPlan::CreateView {
                    name: table(),
                    view: crate::plan::new_view_for_tests(),
                    plan: Box::new(semi_join_over_a_joined_build()),
                },
            ),
            (
                "AssignUniqueId",
                LogicalPlan::AssignUniqueId {
                    input: Box::new(semi_join_over_a_joined_build()),
                    id_column: "uid".to_string(),
                },
            ),
        ];
        for (label, plan) in cases {
            let out = rewrite(plan);
            assert_eq!(reduced_builds(&out), 1, "{label}: {out:?}");
        }
    }
}
