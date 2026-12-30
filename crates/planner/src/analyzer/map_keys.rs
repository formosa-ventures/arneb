//! Refuses maps as keys. Two maps are equal whatever the order of their
//! entries, but grouping and sorting compare them entry by entry.

use arneb_common::error::PlanError;
use arneb_common::types::ColumnInfo;

use super::plan_expr_type;
use crate::explain::plan_children;
use crate::{LogicalPlan, PlanExpr};

/// Fails if `plan` groups, sorts or removes duplicates by a value that is or
/// contains a map.
pub(super) fn check(plan: &LogicalPlan) -> Result<(), PlanError> {
    let mut plans = vec![plan];
    while let Some(plan) = plans.pop() {
        check_node(plan)?;
        plans.extend(plan_children(plan));
    }
    Ok(())
}

fn check_node(plan: &LogicalPlan) -> Result<(), PlanError> {
    use LogicalPlan as L;
    match plan {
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
        } => {
            let schema = input.schema();
            refuse("GROUP BY", group_by, &schema)?;
            for expr in aggr_exprs {
                if let PlanExpr::Function {
                    name,
                    args,
                    distinct,
                    ..
                } = expr
                {
                    if *distinct || name.eq_ignore_ascii_case("APPROX_DISTINCT") {
                        refuse("DISTINCT", args, &schema)?;
                    }
                }
            }
            Ok(())
        }
        L::Distinct { .. } => refuse_columns("DISTINCT", &plan.schema()),
        L::Intersect { .. } => refuse_columns("INTERSECT", &plan.schema()),
        L::Except { .. } => refuse_columns("EXCEPT", &plan.schema()),
        L::Sort { input, order_by } => {
            let schema = input.schema();
            refuse("ORDER BY", order_by.iter().map(|k| &k.expr), &schema)
        }
        L::Window { input, functions } => {
            let schema = input.schema();
            for f in functions {
                refuse("PARTITION BY", &f.partition_by, &schema)?;
                refuse("ORDER BY", f.order_by.iter().map(|k| &k.expr), &schema)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn refuse<'a>(
    clause: &str,
    keys: impl IntoIterator<Item = &'a PlanExpr>,
    schema: &[ColumnInfo],
) -> Result<(), PlanError> {
    for key in keys {
        if let Some(t) = plan_expr_type(key, schema).filter(|t| t.contains_map()) {
            return Err(PlanError::invalid_expression(format!(
                "{clause} is not supported for type {t}, which contains a map"
            )));
        }
    }
    Ok(())
}

fn refuse_columns(clause: &str, columns: &[ColumnInfo]) -> Result<(), PlanError> {
    match columns.iter().find(|c| c.data_type.contains_map()) {
        None => Ok(()),
        Some(c) => Err(PlanError::invalid_expression(format!(
            "{clause} is not supported for column '{}' of type {}, which contains a map",
            c.name, c.data_type
        ))),
    }
}
