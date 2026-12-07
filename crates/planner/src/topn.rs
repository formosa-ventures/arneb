//! Placement of TopN over single-table scans that advertise remote ordering.

use crate::{
    pushdown::{resolve_scan_path, rewrite_column_indices},
    simple_column_projection_indices, LogicalPlan, PlanExpr, SortExpr,
};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
use arneb_sql_parser::ast::{BinaryOp, UnaryOp};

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

/// SQL operator families supported by TopN candidates.
pub enum TopNBinaryOp {
    /// Numeric arithmetic.
    Arithmetic(&'static str),
    /// Comparison of ordered values.
    Comparison(&'static str),
    /// Boolean operations.
    Logical(&'static str),
}

/// Classify a TopN binary operator and its SQL spelling.
pub fn topn_binary_op(op: BinaryOp) -> Option<TopNBinaryOp> {
    Some(match op {
        BinaryOp::Plus => TopNBinaryOp::Arithmetic("+"),
        BinaryOp::Minus => TopNBinaryOp::Arithmetic("-"),
        BinaryOp::Multiply => TopNBinaryOp::Arithmetic("*"),
        BinaryOp::Divide => TopNBinaryOp::Arithmetic("/"),
        BinaryOp::Modulo => TopNBinaryOp::Arithmetic("%"),
        BinaryOp::Eq => TopNBinaryOp::Comparison("="),
        BinaryOp::NotEq => TopNBinaryOp::Comparison("<>"),
        BinaryOp::Lt => TopNBinaryOp::Comparison("<"),
        BinaryOp::LtEq => TopNBinaryOp::Comparison("<="),
        BinaryOp::Gt => TopNBinaryOp::Comparison(">"),
        BinaryOp::GtEq => TopNBinaryOp::Comparison(">="),
        BinaryOp::And => TopNBinaryOp::Logical("AND"),
        BinaryOp::Or => TopNBinaryOp::Logical("OR"),
        _ => return None,
    })
}

/// Deterministic scalar functions supported by TopN candidates.
pub enum TopNFunction {
    /// Absolute value.
    Abs,
    /// Character count.
    Length,
}

/// Resolve a supported scalar function.
pub fn topn_function(name: &str) -> Option<TopNFunction> {
    if name.eq_ignore_ascii_case("abs") {
        Some(TopNFunction::Abs)
    } else if name.eq_ignore_ascii_case("length") {
        Some(TopNFunction::Length)
    } else {
        None
    }
}

/// Move the output projection above TopN, retaining columns used for sorting.
pub fn topn_below_projection(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Limit {
        input,
        limit: Some(n),
        offset: None,
    } = plan
    else {
        return None;
    };
    if let Some(normalized) = topn_below_computed_projection(input, *n) {
        return Some(normalized);
    }
    let LogicalPlan::Projection {
        input,
        exprs,
        schema,
    } = input.as_ref()
    else {
        return None;
    };
    simple_column_projection_indices(exprs)?;
    let LogicalPlan::Sort {
        input: base,
        order_by,
    } = input.as_ref()
    else {
        return None;
    };
    project_topn_columns(base, order_by, exprs, schema, *n)
}

/// Resolve ORDER BY aliases to their projection expressions.
fn topn_below_computed_projection(plan: &LogicalPlan, limit: usize) -> Option<LogicalPlan> {
    let LogicalPlan::Sort { input, order_by } = plan else {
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
    if simple_column_projection_indices(exprs).is_some() {
        return None;
    }
    let mut keys = Vec::with_capacity(order_by.len());
    let mut used = Vec::with_capacity(order_by.len());
    for sort in order_by {
        let PlanExpr::Column { index, .. } = &sort.expr else {
            return None;
        };
        let mut key = sort.clone();
        key.expr = exprs.get(*index)?.clone();
        // ABS may require a cast to the projected type.
        if matches!(&key.expr, PlanExpr::Function { name, .. } if matches!(topn_function(name), Some(TopNFunction::Abs)))
        {
            return None;
        }
        used.push(*index);
        keys.push(key);
    }
    // Do not defer unrelated computed projections past LIMIT.
    if exprs
        .iter()
        .enumerate()
        .any(|(i, e)| !matches!(e, PlanExpr::Column { .. }) && !used.contains(&i))
    {
        return None;
    }
    project_topn_columns(input, &keys, exprs, schema, limit)
}

/// Retain and remap the columns used by the projection and global sort.
fn project_topn_columns(
    base: &LogicalPlan,
    order_by: &[SortExpr],
    exprs: &[PlanExpr],
    schema: &[ColumnInfo],
    limit: usize,
) -> Option<LogicalPlan> {
    let mut sort_columns = Vec::new();
    for sort in order_by {
        collect_topn_columns(&sort.expr, &mut sort_columns)?;
    }
    match_scan_columns(base, order_by, &sort_columns)?;
    let mut columns = sort_columns;
    for expr in exprs {
        collect_topn_columns(expr, &mut columns)?;
    }
    columns.sort_unstable();
    columns.dedup();
    let base_schema = base.schema();
    let mapping = columns.iter().copied().zip(0..).collect();
    let output = exprs
        .iter()
        .map(|expr| rewrite_column_indices(expr, &mapping))
        .collect();
    let keys = order_by
        .iter()
        .map(|sort| SortExpr {
            expr: rewrite_column_indices(&sort.expr, &mapping),
            asc: sort.asc,
            nulls_first: sort.nulls_first,
        })
        .collect();
    let projected_schema: Vec<_> = columns
        .iter()
        .map(|i| base_schema.get(*i).cloned())
        .collect::<Option<_>>()?;
    let input = if columns.iter().copied().eq(0..base_schema.len()) {
        base.clone()
    } else {
        LogicalPlan::Projection {
            input: Box::new(base.clone()),
            exprs: columns
                .iter()
                .zip(&projected_schema)
                .map(|(i, col)| PlanExpr::Column {
                    index: *i,
                    name: col.name.clone(),
                    span: None,
                })
                .collect(),
            schema: projected_schema,
        }
    };
    let sorted = LogicalPlan::Sort {
        input: Box::new(input),
        order_by: keys,
    };
    Some(LogicalPlan::Projection {
        input: Box::new(LogicalPlan::Limit {
            input: Box::new(sorted),
            limit: Some(limit),
            offset: None,
        }),
        exprs: output,
        schema: schema.to_vec(),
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
        collect_topn_columns(&key.expr, &mut keys)?;
    }
    Some(ScanTopN {
        order_by,
        limit,
        primary_key: match_scan_columns(input, order_by, &keys)?,
    })
}

fn match_scan_columns(input: &LogicalPlan, order_by: &[SortExpr], keys: &[usize]) -> Option<bool> {
    if keys.is_empty() {
        return None;
    }
    let scan = resolve_scan_path(input)?;
    let pk = scan.properties.get(TOPN_KEY)?;
    let additional = scan.properties.get(TOPN_ORDERED_COLUMNS);
    for key in keys {
        let index = *scan.projection.get(*key)?;
        if !is_integer_type(&scan.schema.get(index)?.data_type)
            && !additional.is_some_and(|columns| columns.split(',').any(|s| s.parse() == Ok(index)))
        {
            return None;
        }
    }
    Some(
        order_by.len() == 1
            && matches!(&order_by[0].expr, PlanExpr::Column { .. })
            && keys.len() == 1
            && scan.schema.get(*scan.projection.get(keys[0])?)?.name == *pk,
    )
}

/// Collect columns from deterministic TopN candidates.
fn collect_topn_columns(expr: &PlanExpr, columns: &mut Vec<usize>) -> Option<()> {
    match expr {
        PlanExpr::Column { index, .. } => columns.push(*index),
        PlanExpr::Literal {
            value:
                ScalarValue::Int32(_)
                | ScalarValue::Int64(_)
                | ScalarValue::Boolean(_)
                | ScalarValue::Decimal128 { .. },
            ..
        } => {}
        PlanExpr::BinaryOp {
            left, right, op, ..
        } if topn_binary_op(*op).is_some() => {
            collect_topn_columns(left, columns)?;
            collect_topn_columns(right, columns)?;
        }
        PlanExpr::UnaryOp {
            expr,
            op: UnaryOp::Plus | UnaryOp::Minus | UnaryOp::Not,
            ..
        }
        | PlanExpr::Cast { expr, .. }
        | PlanExpr::IsNull { expr, .. }
        | PlanExpr::IsNotNull { expr, .. } => collect_topn_columns(expr, columns)?,
        PlanExpr::Function {
            name,
            args,
            distinct: false,
            order_by: None,
            ..
        } if topn_function(name).is_some() && args.len() == 1 => {
            collect_topn_columns(&args[0], columns)?;
        }
        _ => return None,
    }
    Some(())
}
