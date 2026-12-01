//! Placement of TopN over single-table scans that advertise remote ordering.

use crate::{simple_column_projection_indices, LogicalPlan, PlanExpr, SortExpr};
use arneb_common::types::DataType;

/// Scan property advertising TopN. Its value is the single integer
/// primary key, or the empty string for a table without such a key.
pub const TOPN_KEY: &str = "postgresql.topn_primary_key";

/// Base-table indices of additional sort keys with compatible PostgreSQL ordering.
pub const TOPN_ORDERED_COLUMNS: &str = "postgresql.topn_ordered_columns";

/// Integer sort keys supported by PostgreSQL TopN and primary-key range scans.
pub fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

/// ORDER BY a non-output column puts a projection between LIMIT and Sort.
/// Keep that projection above the ordered scan so the sort key stays available.
pub fn topn_below_projection(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Limit {
        input,
        limit: Some(n),
        offset: None,
    } = plan
    else {
        return None;
    };
    let LogicalPlan::Projection {
        input,
        exprs,
        schema,
    } = input.as_ref()
    else {
        return None;
    };
    simple_column_projection_indices(exprs)?;
    match_sorted_scan(input, *n)?;
    Some(LogicalPlan::Projection {
        input: Box::new(LogicalPlan::Limit {
            input: input.clone(),
            limit: Some(*n),
            offset: None,
        }),
        exprs: exprs.clone(),
        schema: schema.clone(),
    })
}

/// Ordering and limit for a remote scan candidate.
pub struct ScanTopN<'a> {
    /// ORDER BY expressions in the sort input's column space.
    pub order_by: &'a [SortExpr],
    /// Maximum number of rows requested.
    pub limit: usize,
    /// A single task owns a primary-key ordered read.
    pub primary_key: bool,
}

/// Match a finite limit and supported ordering over a single table.
pub fn scan_topn(plan: &LogicalPlan) -> Option<ScanTopN<'_>> {
    let LogicalPlan::Limit {
        input,
        limit: Some(limit),
        offset: None,
    } = plan
    else {
        return None;
    };
    match_sorted_scan(input, *limit)
}

fn match_sorted_scan(plan: &LogicalPlan, limit: usize) -> Option<ScanTopN<'_>> {
    let LogicalPlan::Sort { input, order_by } = plan else {
        return None;
    };
    let mut keys = Vec::new();
    for key in order_by {
        let PlanExpr::Column { index, .. } = &key.expr else {
            return None;
        };
        keys.push(*index);
    }
    if keys.is_empty() {
        return None;
    }
    let mut node = input.as_ref();
    loop {
        match node {
            LogicalPlan::Filter { input, .. } => node = input,
            LogicalPlan::Projection { input, exprs, .. } => {
                let columns = simple_column_projection_indices(exprs)?;
                for key in &mut keys {
                    *key = *columns.get(*key)?;
                }
                node = input;
            }
            LogicalPlan::TableScan {
                schema,
                properties,
                dynamic_filters_consumed,
                ..
            } if dynamic_filters_consumed.is_empty() => {
                let pk = properties.get(TOPN_KEY)?;
                let additional = properties.get(TOPN_ORDERED_COLUMNS);
                for &index in &keys {
                    if !is_integer_type(&schema.get(index)?.data_type)
                        && !additional.is_some_and(|columns| {
                            columns.split(',').any(|s| s.parse() == Ok(index))
                        })
                    {
                        return None;
                    }
                }
                return Some(ScanTopN {
                    order_by,
                    limit,
                    primary_key: keys.len() == 1 && schema.get(keys[0])?.name == *pk,
                });
            }
            _ => return None,
        }
    }
}
