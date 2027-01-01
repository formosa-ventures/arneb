//! `AssignDynamicFilterIds` analyzer pass.
//!
//! Walks the plan tree after `JoinReorder` and tags eligible joins with
//! [`DynamicFilterProducer`] annotations, plus matching probe-side
//! [`TableScan`]s with [`DynamicFilterConsumer`] annotations. This pass
//! does NOT change runtime behavior on its own — it only populates the
//! `dynamic_filter_ids` and `dynamic_filters_consumed` fields. Downstream
//! phases (A1.3 RPC, A1.4 scan-side wait, A1.5 build-side emit) consume
//! these annotations to drive the cross-fragment dynamic filter flow.
//!
//! ## Eligibility
//!
//! A join's equi-key produces a DF id when:
//! - `join_type == Inner` (LEFT/RIGHT/FULL OUTER and AntiJoin produce
//!   incompatible build-side semantics)
//! - the equi-key is `Column(L) = Column(R)`, where either side may be cast
//!   to another integer or decimal type that holds all its values
//!   ([`join_key_column`]); no other expressions. The join writes the keys in
//!   the probe column's type before it publishes them
//! - the LEFT (probe) child's column at index `L` traces back through
//!   pass-through operators (Filter / Sort / Limit / no-op Projection)
//!   to a `TableScan` — required because the consumer annotation lives
//!   on the scan node itself
//! - a `PartialAggregate` passes the trace on when the column is one of its
//!   plain-column group keys: a filter on a group key keeps or drops whole
//!   groups, so it may run on the aggregate's input. Aggregate output
//!   columns, computed keys and `RollupAggregate` (whose keys are NULLed
//!   per grouping set) stop it. This is the pre-join per-key sum
//!   `EagerAggregation` builds for a dimension CASE (TPC-DS q59)
//!
//! SemiJoins follow the same rules using `left_key` / `right_key`.
//!
//! ## What's intentionally NOT here yet
//!
//! - Build-cardinality cap (`partitioned_max_distinct_values`, default
//!   20K). Adding the annotation has no runtime cost when the feature
//!   flag is off; the cap kicks in when A1.5 actually builds Domains.
//! - Multi-DF coalescing (same probe column from multiple joins).
//! - Tracing through ExchangeNode boundaries — handled later by the
//!   fragmenter / column-pruning pass when it preserves annotations.

use arneb_common::error::PlanError;
use arneb_common::types::ColumnInfo;
use arneb_sql_parser::ast::BinaryOp;
use std::sync::OnceLock;

use crate::analyzer::{AnalysisPass, AnalyzerContext};
use crate::dynamic_filter::{join_key_column, DynamicFilterIdAllocator};
use crate::plan::{
    DynamicFilterConsumer, DynamicFilterProducer, JoinCondition, LogicalPlan, PlanExpr,
};

#[cfg(test)]
static DF_THROUGH_JOINS_TEST_OVERRIDE: OnceLock<std::sync::Mutex<Option<bool>>> = OnceLock::new();
#[cfg(test)]
static DF_THROUGH_JOINS_TEST_LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();

#[cfg(test)]
pub(crate) struct DfThroughJoinsOverride {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for DfThroughJoinsOverride {
    fn drop(&mut self) {
        *DF_THROUGH_JOINS_TEST_OVERRIDE
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("DF_THROUGH_JOINS_TEST_OVERRIDE mutex poisoned") = None;
    }
}

#[cfg(test)]
pub(crate) fn set_df_through_joins_for_test(enabled: bool) -> DfThroughJoinsOverride {
    let guard = DF_THROUGH_JOINS_TEST_LOCK
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .expect("DF_THROUGH_JOINS_TEST_LOCK mutex poisoned");
    *DF_THROUGH_JOINS_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("DF_THROUGH_JOINS_TEST_OVERRIDE mutex poisoned") = Some(enabled);
    DfThroughJoinsOverride { _guard: guard }
}

/// Pass that allocates [`DynamicFilterId`](arneb_common::DynamicFilterId)
/// values for eligible joins and tags both producer (join) and consumer
/// (scan) nodes.
#[derive(Debug, Default)]
pub struct AssignDynamicFilterIds;

impl AssignDynamicFilterIds {
    /// Returns a new instance of the pass.
    pub fn new() -> Self {
        Self
    }
}

impl AnalysisPass for AssignDynamicFilterIds {
    fn name(&self) -> &'static str {
        "AssignDynamicFilterIds"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        let allocator = DynamicFilterIdAllocator::new();
        Ok(rewrite(plan, &allocator))
    }
}

// ---------------------------------------------------------------------------
// Walker
// ---------------------------------------------------------------------------

fn rewrite(plan: LogicalPlan, alloc: &DynamicFilterIdAllocator) -> LogicalPlan {
    // Recurse bottom-up so nested joins are tagged first; the LEFT child
    // we tag for each parent join is already post-rewrite.
    let plan = recurse_children(plan, alloc);
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } if matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && dynamic_filter_ids.is_empty() =>
        {
            assign_for_join(*left, *right, join_type, condition, alloc)
        }
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            ..
        } if dynamic_filter_ids.is_empty() && residual.is_none() => {
            assign_for_semi_join(*left, *right, left_key, right_key, alloc)
        }
        other => other,
    }
}

fn recurse_children(plan: LogicalPlan, alloc: &DynamicFilterIdAllocator) -> LogicalPlan {
    use LogicalPlan as L;
    match plan {
        L::TableScan { .. } | L::ExchangeNode { .. } | L::EmptyRelation { .. } | L::OneRow => plan,
        L::Projection {
            input,
            exprs,
            schema,
        } => L::Projection {
            input: Box::new(rewrite(*input, alloc)),
            exprs,
            schema,
        },
        L::Filter { input, predicate } => L::Filter {
            input: Box::new(rewrite(*input, alloc)),
            predicate,
        },
        L::Sort { input, order_by } => L::Sort {
            input: Box::new(rewrite(*input, alloc)),
            order_by,
        },
        L::Limit {
            input,
            limit,
            offset,
        } => L::Limit {
            input: Box::new(rewrite(*input, alloc)),
            limit,
            offset,
        },
        L::Explain { input, analyze } => L::Explain {
            input: Box::new(rewrite(*input, alloc)),
            analyze,
        },
        L::Distinct { input } => L::Distinct {
            input: Box::new(rewrite(*input, alloc)),
        },
        L::Window { input, functions } => L::Window {
            input: Box::new(rewrite(*input, alloc)),
            functions,
        },
        L::ProjectSet {
            input,
            srfs,
            schema,
        } => LogicalPlan::rebuild_project_set(Box::new(rewrite(*input, alloc)), srfs, schema),
        L::AssignUniqueId { input, id_column } => L::AssignUniqueId {
            input: Box::new(rewrite(*input, alloc)),
            id_column,
        },
        L::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => L::Aggregate {
            input: Box::new(rewrite(*input, alloc)),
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
            input: Box::new(rewrite(*input, alloc)),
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
            input: Box::new(rewrite(*input, alloc)),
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
            input: Box::new(rewrite(*input, alloc)),
            group_by,
            aggr_exprs,
            schema,
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } => L::Join {
            left: Box::new(rewrite(*left, alloc)),
            right: Box::new(rewrite(*right, alloc)),
            join_type,
            condition,
            dynamic_filter_ids,
        },
        L::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            ..
        } => L::SemiJoin {
            left: Box::new(rewrite(*left, alloc)),
            right: Box::new(rewrite(*right, alloc)),
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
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
            left: Box::new(rewrite(*left, alloc)),
            right: Box::new(rewrite(*right, alloc)),
            left_key,
            right_key,
            residual,
            probe_side_filter_ids: Vec::new(),
        },
        L::ScalarSubquery { subplan } => L::ScalarSubquery {
            subplan: Box::new(rewrite(*subplan, alloc)),
        },
        L::UnionAll { inputs } => L::UnionAll {
            inputs: inputs.into_iter().map(|p| rewrite(p, alloc)).collect(),
        },
        L::Intersect { left, right } => L::Intersect {
            left: Box::new(rewrite(*left, alloc)),
            right: Box::new(rewrite(*right, alloc)),
        },
        L::Except { left, right } => L::Except {
            left: Box::new(rewrite(*left, alloc)),
            right: Box::new(rewrite(*right, alloc)),
        },
        L::CreateTableAsSelect { name, source } => L::CreateTableAsSelect {
            name,
            source: Box::new(rewrite(*source, alloc)),
        },
        L::InsertInto {
            table,
            planned,
            source,
        } => L::InsertInto {
            table,
            planned,
            source: Box::new(rewrite(*source, alloc)),
        },
        L::CreateView { name, view, plan } => L::CreateView {
            name,
            view,
            plan: Box::new(rewrite(*plan, alloc)),
        },
        L::CreateTable { .. } | L::DropTable { .. } | L::DeleteFrom { .. } | L::DropView { .. } => {
            plan
        }
    }
}

// ---------------------------------------------------------------------------
// Per-join assignment
// ---------------------------------------------------------------------------

pub(crate) fn assign_for_join(
    left: LogicalPlan,
    right: LogicalPlan,
    join_type: arneb_sql_parser::ast::JoinType,
    condition: JoinCondition,
    alloc: &DynamicFilterIdAllocator,
) -> LogicalPlan {
    let left_schema = left.schema();
    let right_schema = right.schema();
    let equi_pairs = extract_key_column_pairs(&condition, &left_schema, &right_schema);

    let mut producers = Vec::new();
    let mut new_left = left;
    for (left_idx, right_idx) in equi_pairs {
        let id = alloc.allocate();
        let column_name = right_schema
            .get(right_idx)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| format!("col_{right_idx}"));
        // Try to tag the probe-side TableScan with the consumer
        // annotation. If we can't trace the column down to a single
        // scan (e.g. it traces through an aggregate or set op), drop
        // the annotation on the producer side too — without a matching
        // consumer there's no point producing the DF.
        match tag_consumer(new_left, left_idx, id, column_name.clone()) {
            Ok(tagged) => {
                new_left = tagged;
                producers.push(DynamicFilterProducer {
                    id,
                    build_index: right_idx,
                    probe_index: left_idx,
                    column_name,
                });
            }
            Err(untagged) => {
                new_left = untagged;
            }
        }
    }

    LogicalPlan::Join {
        left: Box::new(new_left),
        right: Box::new(right),
        join_type,
        condition,
        dynamic_filter_ids: producers,
    }
}

fn assign_for_semi_join(
    left: LogicalPlan,
    right: LogicalPlan,
    left_key: PlanExpr,
    right_key: PlanExpr,
    alloc: &DynamicFilterIdAllocator,
) -> LogicalPlan {
    let right_schema = right.schema();
    let (Some(left_idx), Some(right_idx)) = (
        join_key_column(&left_key, &left.schema()),
        join_key_column(&right_key, &right_schema),
    ) else {
        return LogicalPlan::SemiJoin {
            left: Box::new(left),
            right: Box::new(right),
            left_key,
            right_key,
            residual: None,
            dynamic_filter_ids: Vec::new(),
            probe_side_filter_ids: Vec::new(),
        };
    };
    let name = right_schema
        .get(right_idx)
        .map(|c| c.name.clone())
        .unwrap_or_else(|| format!("col_{right_idx}"));

    let id = alloc.allocate();
    let (new_left, producers) = match tag_consumer(left, left_idx, id, name.clone()) {
        Ok(tagged) => (
            tagged,
            vec![DynamicFilterProducer {
                id,
                build_index: right_idx,
                probe_index: left_idx,
                column_name: name,
            }],
        ),
        Err(untagged) => (untagged, Vec::new()),
    };

    LogicalPlan::SemiJoin {
        left: Box::new(new_left),
        right: Box::new(right),
        left_key,
        right_key,
        residual: None,
        dynamic_filter_ids: producers,
        probe_side_filter_ids: Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Column → TableScan tracing
// ---------------------------------------------------------------------------

fn df_through_joins_enabled() -> bool {
    #[cfg(test)]
    if let Some(override_value) = DF_THROUGH_JOINS_TEST_OVERRIDE
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("DF_THROUGH_JOINS_TEST_OVERRIDE mutex poisoned")
        .as_ref()
    {
        return *override_value;
    }

    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        let enabled = std::env::var("ARNEB_DF_THROUGH_JOINS").is_ok_and(|v| v == "1");
        tracing::info!(
            target: "arneb::config",
            ARNEB_DF_THROUGH_JOINS = enabled,
            "dynamic-filter tracing through joins configured"
        );
        enabled
    })
}

/// Whether [`tag_consumer`] finds the `TableScan` that produces the column
/// at `idx` in `plan`'s output, i.e. whether a join on that column gets a
/// consumer on the scan.
pub(crate) fn column_traces_to_scan(plan: &LogicalPlan, idx: usize) -> bool {
    tag_consumer(
        plan.clone(),
        idx,
        arneb_common::DynamicFilterId(0),
        String::new(),
    )
    .is_ok()
}

/// Tries to attach a [`DynamicFilterConsumer`] annotation to the
/// `TableScan` that produces the column at `idx` in `plan`'s output
/// schema. Returns `Ok(modified_plan)` on success, `Err(original_plan)`
/// when the column traces through a node we don't yet know how to
/// remap (Aggregate, UnionAll, Join, ExchangeNode, etc.).
#[allow(clippy::result_large_err)]
pub(crate) fn tag_consumer(
    plan: LogicalPlan,
    idx: usize,
    id: arneb_common::DynamicFilterId,
    column_name: String,
) -> Result<LogicalPlan, LogicalPlan> {
    use LogicalPlan as L;
    match plan {
        L::TableScan {
            table,
            schema,
            alias,
            properties,
            mut dynamic_filters_consumed,
        } => {
            dynamic_filters_consumed.push(DynamicFilterConsumer {
                id,
                column_index: idx,
                column_name,
                probe_side: false,
            });
            Ok(L::TableScan {
                table,
                schema,
                alias,
                properties,
                dynamic_filters_consumed,
            })
        }
        L::Filter { input, predicate } => match tag_consumer(*input, idx, id, column_name) {
            Ok(tagged) => Ok(L::Filter {
                input: Box::new(tagged),
                predicate,
            }),
            Err(untagged) => Err(L::Filter {
                input: Box::new(untagged),
                predicate,
            }),
        },
        L::Sort { input, order_by } => match tag_consumer(*input, idx, id, column_name) {
            Ok(tagged) => Ok(L::Sort {
                input: Box::new(tagged),
                order_by,
            }),
            Err(untagged) => Err(L::Sort {
                input: Box::new(untagged),
                order_by,
            }),
        },
        L::Projection {
            input,
            exprs,
            schema,
        } => match exprs.get(idx) {
            Some(PlanExpr::Column {
                index: child_idx, ..
            }) => {
                let ci = *child_idx;
                match tag_consumer(*input, ci, id, column_name) {
                    Ok(tagged) => Ok(L::Projection {
                        input: Box::new(tagged),
                        exprs,
                        schema,
                    }),
                    Err(untagged) => Err(L::Projection {
                        input: Box::new(untagged),
                        exprs,
                        schema,
                    }),
                }
            }
            _ => Err(L::Projection {
                input,
                exprs,
                schema,
            }),
        },
        L::Join {
            left,
            right,
            join_type,
            condition,
            dynamic_filter_ids,
        } if matches!(join_type, arneb_sql_parser::ast::JoinType::Inner)
            && df_through_joins_enabled() =>
        {
            let left_width = left.schema().len();
            if idx < left_width {
                match tag_consumer(*left, idx, id, column_name) {
                    Ok(tagged_left) => Ok(L::Join {
                        left: Box::new(tagged_left),
                        right,
                        join_type,
                        condition,
                        dynamic_filter_ids,
                    }),
                    Err(untagged_left) => Err(L::Join {
                        left: Box::new(untagged_left),
                        right,
                        join_type,
                        condition,
                        dynamic_filter_ids,
                    }),
                }
            } else {
                match tag_consumer(*right, idx - left_width, id, column_name) {
                    Ok(tagged_right) => Ok(L::Join {
                        left,
                        right: Box::new(tagged_right),
                        join_type,
                        condition,
                        dynamic_filter_ids,
                    }),
                    Err(untagged_right) => Err(L::Join {
                        left,
                        right: Box::new(untagged_right),
                        join_type,
                        condition,
                        dynamic_filter_ids,
                    }),
                }
            }
        }
        // A filter on a group key keeps or drops whole groups, so it can run
        // on the aggregate's input instead. Only plain-column group keys are
        // traced; an aggregate output column never is. ROLLUP, whose keys
        // are NULLed per grouping set, is a separate node and stops here.
        L::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => match group_by.get(idx) {
            Some(PlanExpr::Column {
                index: child_idx, ..
            }) => {
                let ci = *child_idx;
                match tag_consumer(*input, ci, id, column_name) {
                    Ok(tagged) => Ok(L::PartialAggregate {
                        input: Box::new(tagged),
                        group_by,
                        aggr_exprs,
                        schema,
                    }),
                    Err(untagged) => Err(L::PartialAggregate {
                        input: Box::new(untagged),
                        group_by,
                        aggr_exprs,
                        schema,
                    }),
                }
            }
            _ => Err(L::PartialAggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            }),
        },
        // Operators we can't trace through cleanly — give up and
        // return the unmodified plan.
        other => Err(other),
    }
}

/// [`tag_consumer`] for a probe-side (reverse-direction) filter: the tagged
/// scan's consumer is marked `probe_side` so it waits even with the general
/// distributed dynamic-filter runtime off.
#[allow(clippy::result_large_err)]
pub(crate) fn tag_probe_side_consumer(
    plan: LogicalPlan,
    idx: usize,
    id: arneb_common::DynamicFilterId,
    column_name: String,
) -> Result<LogicalPlan, LogicalPlan> {
    let mut tagged = tag_consumer(plan, idx, id, column_name)?;
    mark_probe_side(&mut tagged, id);
    Ok(tagged)
}

/// Marks the consumer `id` as probe-side on every scan reachable through the
/// nodes [`tag_consumer`] traces through.
fn mark_probe_side(plan: &mut LogicalPlan, id: arneb_common::DynamicFilterId) {
    use LogicalPlan as L;
    match plan {
        L::TableScan {
            dynamic_filters_consumed,
            ..
        } => {
            for consumer in dynamic_filters_consumed.iter_mut().filter(|c| c.id == id) {
                consumer.probe_side = true;
            }
        }
        L::Filter { input, .. }
        | L::Sort { input, .. }
        | L::Projection { input, .. }
        | L::PartialAggregate { input, .. } => mark_probe_side(input, id),
        L::Join { left, right, .. } => {
            mark_probe_side(left, id);
            mark_probe_side(right, id);
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Equi-key extraction
// ---------------------------------------------------------------------------

/// Returns `(left_idx, right_idx_in_right_schema)` pairs for every
/// conjunct of the join condition that compares two columns, each possibly
/// behind a cast that keeps its values ([`join_key_column`]).
fn extract_key_column_pairs(
    condition: &JoinCondition,
    left_schema: &[ColumnInfo],
    right_schema: &[ColumnInfo],
) -> Vec<(usize, usize)> {
    let JoinCondition::On(expr) = condition else {
        return Vec::new();
    };
    let joined = [left_schema, right_schema].concat();
    let mut out = Vec::new();
    collect(expr, &joined, left_schema.len(), &mut out);
    out
}

fn collect(
    expr: &PlanExpr,
    joined: &[ColumnInfo],
    left_col_count: usize,
    out: &mut Vec<(usize, usize)>,
) {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            collect(left, joined, left_col_count, out);
            collect(right, joined, left_col_count, out);
        }
        PlanExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } => {
            if let (Some(l), Some(r)) = (
                join_key_column(left, joined),
                join_key_column(right, joined),
            ) {
                if l < left_col_count && r >= left_col_count {
                    out.push((l, r - left_col_count));
                } else if r < left_col_count && l >= left_col_count {
                    out.push((r, l - left_col_count));
                }
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{DataType, TableReference};
    use arneb_sql_parser::ast;

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }
    }

    fn scan(name: &str, columns: Vec<&str>) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table(name),
            schema: columns.into_iter().map(col).collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn col_expr(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }
    }

    fn eq_expr(left_idx: usize, left_name: &str, right_idx: usize, right_name: &str) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(col_expr(left_idx, left_name)),
            op: BinaryOp::Eq,
            right: Box::new(col_expr(right_idx, right_name)),
            span: None,
        }
    }

    fn join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: ast::JoinType,
        condition: JoinCondition,
    ) -> LogicalPlan {
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            condition,
            dynamic_filter_ids: Vec::new(),
        }
    }

    fn scan_consumers(plan: &LogicalPlan, table_name: &str) -> Vec<DynamicFilterConsumer> {
        match plan {
            LogicalPlan::TableScan {
                table,
                dynamic_filters_consumed,
                ..
            } if table.table == table_name => dynamic_filters_consumed.clone(),
            LogicalPlan::TableScan { .. } => Vec::new(),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Projection { input, .. }
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. } => scan_consumers(input, table_name),
            LogicalPlan::Join { left, right, .. } => {
                let mut consumers = scan_consumers(left, table_name);
                consumers.extend(scan_consumers(right, table_name));
                consumers
            }
            other => panic!("unexpected plan in scan_consumers: {other:?}"),
        }
    }

    /// Keys cast to a common type still filter the scan of the column under
    /// the cast, unless the cast can change a value.
    #[test]
    fn keys_cast_to_a_type_that_holds_them_get_a_filter() {
        let cast = |index, name: &str, data_type| PlanExpr::Cast {
            expr: Box::new(col_expr(index, name)),
            data_type,
            span: None,
        };
        let decimal = DataType::Decimal128 {
            precision: 21,
            scale: 2,
        };
        for (data_type, filters) in [(decimal, 1), (DataType::Float64, 0)] {
            let on = PlanExpr::BinaryOp {
                left: Box::new(cast(3, "id", data_type.clone())),
                op: BinaryOp::Eq,
                right: Box::new(cast(1, "fk", data_type.clone())),
                span: None,
            };
            let plan = rewrite(
                join(
                    scan("fact", vec!["a", "fk"]),
                    scan("dim", vec!["x", "id"]),
                    ast::JoinType::Inner,
                    JoinCondition::On(on),
                ),
                &DynamicFilterIdAllocator::new(),
            );
            assert_eq!(producers(&plan).len(), filters, "{data_type}");
            assert_eq!(scan_consumers(&plan, "dim").len(), 0);
            let consumers = scan_consumers(&plan, "fact");
            assert_eq!(consumers.len(), filters, "{data_type}");
            for (producer, consumer) in producers(&plan).iter().zip(consumers) {
                assert_eq!((producer.build_index, producer.probe_index), (1, 1));
                assert_eq!((consumer.id, consumer.column_index), (producer.id, 1));
            }

            let semi = rewrite(
                LogicalPlan::SemiJoin {
                    left: Box::new(scan("fact", vec!["a", "fk"])),
                    right: Box::new(scan("dim", vec!["id"])),
                    left_key: cast(1, "fk", data_type.clone()),
                    right_key: cast(0, "id", data_type),
                    residual: None,
                    dynamic_filter_ids: Vec::new(),
                    probe_side_filter_ids: Vec::new(),
                },
                &DynamicFilterIdAllocator::new(),
            );
            let LogicalPlan::SemiJoin {
                left,
                dynamic_filter_ids,
                ..
            } = semi
            else {
                panic!("still a semi join");
            };
            assert_eq!(dynamic_filter_ids.len(), filters);
            assert_eq!(scan_consumers(&left, "fact").len(), filters);
        }
    }

    /// Builds an aggregate node from its input, keys, aggregates and schema.
    type MakeAggregate =
        fn(Box<LogicalPlan>, Vec<PlanExpr>, Vec<PlanExpr>, Vec<ColumnInfo>) -> LogicalPlan;

    /// `fact(fk, payload, amount)` summed per `(fk, payload)`: output
    /// `[fk, payload, sum(amount)]`.
    fn fact_by_keys(aggregate: MakeAggregate) -> LogicalPlan {
        let sum = PlanExpr::Function {
            name: "SUM".into(),
            args: vec![col_expr(2, "amount")],
            distinct: false,
            order_by: None,
            span: None,
        };
        aggregate(
            Box::new(scan("fact", vec!["fk", "payload", "amount"])),
            vec![col_expr(0, "fk"), col_expr(1, "payload")],
            vec![sum],
            vec![col("fk"), col("payload"), col("total")],
        )
    }

    fn partial(
        input: Box<LogicalPlan>,
        group_by: Vec<PlanExpr>,
        aggr_exprs: Vec<PlanExpr>,
        schema: Vec<ColumnInfo>,
    ) -> LogicalPlan {
        LogicalPlan::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        }
    }

    fn rollup(
        input: Box<LogicalPlan>,
        group_by: Vec<PlanExpr>,
        aggr_exprs: Vec<PlanExpr>,
        schema: Vec<ColumnInfo>,
    ) -> LogicalPlan {
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets: vec![vec![0], vec![]],
            aggr_exprs,
            schema,
        }
    }

    fn analyze_join_on(
        left: LogicalPlan,
        left_idx: usize,
        join_type: ast::JoinType,
    ) -> LogicalPlan {
        let width = left.schema().len();
        let plan = join(
            left,
            scan("dim", vec!["dk"]),
            join_type,
            JoinCondition::On(eq_expr(left_idx, "k", width, "dk")),
        );
        AssignDynamicFilterIds::new()
            .analyze(plan, &mut AnalyzerContext::default())
            .unwrap()
    }

    fn producers(plan: &LogicalPlan) -> &[DynamicFilterProducer] {
        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = plan
        else {
            panic!("expected Join at root");
        };
        dynamic_filter_ids
    }

    #[test]
    fn df_reaches_scan_below_partial_aggregate_on_a_group_key() {
        for (key, scan_index) in [(0, 0), (1, 1)] {
            let plan = analyze_join_on(fact_by_keys(partial), key, ast::JoinType::Inner);
            assert_eq!(producers(&plan).len(), 1);
            assert_eq!(producers(&plan)[0].probe_index, key);
            let consumers = scan_consumers(&plan, "fact");
            assert_eq!(consumers.len(), 1);
            assert_eq!(consumers[0].id, producers(&plan)[0].id);
            assert_eq!(consumers[0].column_index, scan_index);
        }
    }

    #[test]
    fn df_reaches_scan_below_partial_aggregate_through_a_reordered_key() {
        // Group keys listed out of input order: output 0 reads input 1.
        let plan = partial(
            Box::new(scan("fact", vec!["fk", "payload", "amount"])),
            vec![col_expr(1, "payload"), col_expr(0, "fk")],
            vec![],
            vec![col("payload"), col("fk")],
        );
        let plan = analyze_join_on(plan, 1, ast::JoinType::Inner);
        let consumers = scan_consumers(&plan, "fact");
        assert_eq!(consumers.len(), 1);
        assert_eq!(consumers[0].column_index, 0);
    }

    #[test]
    fn df_does_not_pass_partial_aggregate_on_an_aggregate_column() {
        let plan = analyze_join_on(fact_by_keys(partial), 2, ast::JoinType::Inner);
        assert!(producers(&plan).is_empty());
        assert!(scan_consumers(&plan, "fact").is_empty());
    }

    #[test]
    fn df_does_not_pass_partial_aggregate_on_a_computed_group_key() {
        let plan = partial(
            Box::new(scan("fact", vec!["fk", "payload", "amount"])),
            vec![PlanExpr::BinaryOp {
                left: Box::new(col_expr(0, "fk")),
                op: BinaryOp::Plus,
                right: Box::new(PlanExpr::Literal {
                    value: arneb_common::types::ScalarValue::Int64(1),
                    span: None,
                }),
                span: None,
            }],
            vec![],
            vec![col("fk_plus_one")],
        );
        let plan = analyze_join_on(plan, 0, ast::JoinType::Inner);
        assert!(producers(&plan).is_empty());
        assert!(scan_consumers(&plan, "fact").is_empty());
    }

    #[test]
    fn df_does_not_pass_rollup_or_single_step_aggregate() {
        // ROLLUP NULLs keys per grouping set. A single-step Aggregate is
        // out of scope here (its scan may sit in another fragment whose
        // wait could stall on the join's own build).
        for aggregate in [
            rollup as MakeAggregate,
            |input, group_by, aggr_exprs, schema| LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            },
        ] {
            let plan = analyze_join_on(fact_by_keys(aggregate), 0, ast::JoinType::Inner);
            assert!(producers(&plan).is_empty());
            assert!(scan_consumers(&plan, "fact").is_empty());
        }
    }

    #[test]
    fn df_does_not_pass_partial_aggregate_under_an_outer_join() {
        for join_type in [
            ast::JoinType::Left,
            ast::JoinType::Right,
            ast::JoinType::Full,
        ] {
            let plan = analyze_join_on(fact_by_keys(partial), 0, join_type);
            assert!(producers(&plan).is_empty());
            assert!(scan_consumers(&plan, "fact").is_empty());
        }
    }

    #[test]
    fn probe_side_consumer_below_partial_aggregate_is_marked() {
        let id = DynamicFilterIdAllocator::new().allocate();
        let tagged = tag_probe_side_consumer(fact_by_keys(partial), 0, id, "fk".into())
            .unwrap_or_else(|p| panic!("not tagged: {p:?}"));
        let consumers = scan_consumers(&tagged, "fact");
        assert_eq!(consumers.len(), 1);
        assert!(consumers[0].probe_side);
        assert!(tag_probe_side_consumer(fact_by_keys(partial), 2, id, "total".into()).is_err());
    }

    #[test]
    fn df_through_inner_join_gate_on_tags_deep_left_scan() {
        let _override = set_df_through_joins_for_test(true);
        let lower = join(
            scan("a", vec!["ak", "a_payload"]),
            scan("b", vec!["bk"]),
            ast::JoinType::Inner,
            JoinCondition::None,
        );
        let plan = join(
            lower,
            scan("c", vec!["ck"]),
            ast::JoinType::Inner,
            JoinCondition::On(eq_expr(0, "ak", 3, "ck")),
        );

        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = &rewritten
        else {
            panic!("expected Join at root");
        };
        assert_eq!(dynamic_filter_ids.len(), 1);
        assert_eq!(dynamic_filter_ids[0].probe_index, 0);
        assert_eq!(dynamic_filter_ids[0].build_index, 0);

        let consumers = scan_consumers(&rewritten, "a");
        assert_eq!(consumers.len(), 1);
        assert_eq!(consumers[0].column_index, 0);
        assert_eq!(consumers[0].column_name, "ck");
    }

    #[test]
    fn df_through_inner_join_gate_off_does_not_tag_deep_scan() {
        let _override = set_df_through_joins_for_test(false);
        let lower = join(
            scan("a", vec!["ak", "a_payload"]),
            scan("b", vec!["bk"]),
            ast::JoinType::Inner,
            JoinCondition::None,
        );
        let plan = join(
            lower,
            scan("c", vec!["ck"]),
            ast::JoinType::Inner,
            JoinCondition::On(eq_expr(0, "ak", 3, "ck")),
        );

        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = &rewritten
        else {
            panic!("expected Join at root");
        };
        assert!(dynamic_filter_ids.is_empty());
        assert!(scan_consumers(&rewritten, "a").is_empty());
    }

    #[test]
    fn df_through_left_join_gate_on_does_not_trace() {
        let _override = set_df_through_joins_for_test(true);
        let lower = join(
            scan("a", vec!["ak", "a_payload"]),
            scan("b", vec!["bk"]),
            ast::JoinType::Left,
            JoinCondition::None,
        );
        let plan = join(
            lower,
            scan("c", vec!["ck"]),
            ast::JoinType::Inner,
            JoinCondition::On(eq_expr(0, "ak", 3, "ck")),
        );

        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = &rewritten
        else {
            panic!("expected Join at root");
        };
        assert!(dynamic_filter_ids.is_empty());
        assert!(scan_consumers(&rewritten, "a").is_empty());
    }

    #[test]
    fn df_through_inner_join_remaps_right_child_index() {
        let _override = set_df_through_joins_for_test(true);
        let lower = join(
            scan("a", vec!["ak"]),
            scan("b", vec!["bk", "b_payload"]),
            ast::JoinType::Inner,
            JoinCondition::None,
        );
        let plan = join(
            lower,
            scan("c", vec!["ck"]),
            ast::JoinType::Inner,
            JoinCondition::On(eq_expr(1, "bk", 3, "ck")),
        );

        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        let consumers = scan_consumers(&rewritten, "b");
        assert_eq!(consumers.len(), 1);
        assert_eq!(consumers[0].column_index, 0);
        assert_eq!(consumers[0].column_name, "ck");
        assert!(scan_consumers(&rewritten, "a").is_empty());
    }

    #[test]
    fn inner_join_with_column_equi_key_gets_annotated() {
        // SELECT * FROM nation INNER JOIN supplier ON nation.nationkey = supplier.nationkey
        // nation: [nationkey, name]; supplier: [suppkey, name, nationkey]
        let nation = scan("nation", vec!["nationkey", "name"]);
        let supplier = scan("supplier", vec!["suppkey", "name", "nationkey"]);
        // left has 2 cols, so right's nationkey lives at joined-schema index 2+2=4
        let condition = JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(col_expr(0, "nationkey")),
            op: BinaryOp::Eq,
            right: Box::new(col_expr(4, "nationkey")),
            span: None,
        });
        let plan = LogicalPlan::Join {
            left: Box::new(nation),
            right: Box::new(supplier),
            join_type: ast::JoinType::Inner,
            condition,
            dynamic_filter_ids: Vec::new(),
        };

        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        let LogicalPlan::Join {
            left,
            dynamic_filter_ids,
            ..
        } = rewritten
        else {
            panic!("expected Join at root");
        };
        assert_eq!(dynamic_filter_ids.len(), 1);
        let p = &dynamic_filter_ids[0];
        assert_eq!(p.probe_index, 0);
        assert_eq!(p.build_index, 2); // supplier.nationkey is right-side col index 2
        assert_eq!(p.column_name, "nationkey");

        let LogicalPlan::TableScan {
            dynamic_filters_consumed,
            ..
        } = *left
        else {
            panic!("expected TableScan on left");
        };
        assert_eq!(dynamic_filters_consumed.len(), 1);
        assert_eq!(dynamic_filters_consumed[0].column_index, 0);
        assert_eq!(dynamic_filters_consumed[0].column_name, "nationkey");
    }

    #[test]
    fn outer_join_not_annotated() {
        let nation = scan("nation", vec!["nationkey", "name"]);
        let supplier = scan("supplier", vec!["nationkey"]);
        let condition = JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(col_expr(0, "nationkey")),
            op: BinaryOp::Eq,
            right: Box::new(col_expr(2, "nationkey")),
            span: None,
        });
        let plan = LogicalPlan::Join {
            left: Box::new(nation),
            right: Box::new(supplier),
            join_type: ast::JoinType::Left,
            condition,
            dynamic_filter_ids: Vec::new(),
        };
        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();
        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = rewritten
        else {
            panic!("expected Join");
        };
        assert!(
            dynamic_filter_ids.is_empty(),
            "LEFT OUTER joins should not produce DF"
        );
    }

    #[test]
    fn trace_through_filter_to_scan() {
        let scan_plan = scan("orders", vec!["orderkey", "custkey"]);
        let filtered = LogicalPlan::Filter {
            input: Box::new(scan_plan),
            predicate: PlanExpr::Literal {
                value: arneb_common::types::ScalarValue::Boolean(true),
                span: None,
            },
        };
        let supplier = scan("customer", vec!["custkey"]);
        let condition = JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(col_expr(1, "custkey")),
            op: BinaryOp::Eq,
            right: Box::new(col_expr(2, "custkey")),
            span: None,
        });
        let plan = LogicalPlan::Join {
            left: Box::new(filtered),
            right: Box::new(supplier),
            join_type: ast::JoinType::Inner,
            condition,
            dynamic_filter_ids: Vec::new(),
        };
        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();

        // Producer should be present on the Join.
        let LogicalPlan::Join {
            left,
            dynamic_filter_ids,
            ..
        } = rewritten
        else {
            panic!();
        };
        assert_eq!(dynamic_filter_ids.len(), 1);

        // Consumer should be on the TableScan beneath the Filter.
        let LogicalPlan::Filter { input, .. } = *left else {
            panic!("expected Filter on left");
        };
        let LogicalPlan::TableScan {
            dynamic_filters_consumed,
            ..
        } = *input
        else {
            panic!("expected TableScan beneath Filter");
        };
        assert_eq!(dynamic_filters_consumed.len(), 1);
    }

    #[test]
    fn non_column_equi_key_skipped() {
        let nation = scan("nation", vec!["nationkey"]);
        let supplier = scan("supplier", vec!["nationkey"]);
        // ON nation.nationkey + 1 = supplier.nationkey — not pure column equi
        let condition = JoinCondition::On(PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::BinaryOp {
                left: Box::new(col_expr(0, "nationkey")),
                op: BinaryOp::Plus,
                right: Box::new(PlanExpr::Literal {
                    value: arneb_common::types::ScalarValue::Int64(1),
                    span: None,
                }),
                span: None,
            }),
            op: BinaryOp::Eq,
            right: Box::new(col_expr(1, "nationkey")),
            span: None,
        });
        let plan = LogicalPlan::Join {
            left: Box::new(nation),
            right: Box::new(supplier),
            join_type: ast::JoinType::Inner,
            condition,
            dynamic_filter_ids: Vec::new(),
        };
        let pass = AssignDynamicFilterIds::new();
        let mut ctx = AnalyzerContext::default();
        let rewritten = pass.analyze(plan, &mut ctx).unwrap();
        let LogicalPlan::Join {
            dynamic_filter_ids, ..
        } = rewritten
        else {
            panic!();
        };
        assert!(dynamic_filter_ids.is_empty());
    }
}
