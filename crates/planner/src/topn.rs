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
    /// `ceil` / `ceiling`: smallest whole number not below the argument.
    Ceil,
    /// Largest whole number not above the argument.
    Floor,
    /// One-argument `round`: nearest whole number, half away from zero.
    Round,
    /// Character count.
    Length,
}

impl TopNFunction {
    /// Math functions typed after their argument (`abs`, `ceil`, `floor`,
    /// `round`), as opposed to `length`.
    pub fn is_math(&self) -> bool {
        !matches!(self, TopNFunction::Length)
    }
}

/// Resolve a supported scalar function.
pub fn topn_function(name: &str) -> Option<TopNFunction> {
    Some(match name.to_ascii_lowercase().as_str() {
        "abs" => TopNFunction::Abs,
        "ceil" | "ceiling" => TopNFunction::Ceil,
        "floor" => TopNFunction::Floor,
        "round" => TopNFunction::Round,
        "length" => TopNFunction::Length,
        _ => return None,
    })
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
        // Math functions may require a cast to the projected type.
        if matches!(&key.expr, PlanExpr::Function { name, .. } if topn_function(name).is_some_and(|f| f.is_math()))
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

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::TableReference;

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    fn sum(index: usize) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(col(index)),
            op: BinaryOp::Plus,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }),
            span: None,
        }
    }

    fn scan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: [
                DataType::Int32,
                DataType::Utf8,
                DataType::Int32,
                DataType::Float64,
            ]
            .into_iter()
            .enumerate()
            .map(|(index, data_type)| ColumnInfo {
                name: format!("c{index}"),
                data_type,
                nullable: true,
            })
            .collect(),
            alias: None,
            properties: [
                (TOPN_KEY.into(), "c0".into()),
                (TOPN_ORDERED_COLUMNS.into(), "1".into()),
            ]
            .into(),
            dynamic_filters_consumed: vec![],
        }
    }

    fn topn(input: LogicalPlan, expr: PlanExpr, offset: Option<usize>) -> LogicalPlan {
        LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(input),
                order_by: vec![SortExpr {
                    expr,
                    asc: false,
                    nulls_first: true,
                }],
            }),
            limit: Some(3),
            offset,
        }
    }

    #[test]
    fn topn_operator_and_function_allowlists() {
        use BinaryOp::*;
        for (op, family, expected) in [
            (Plus, "arithmetic", "+"),
            (Minus, "arithmetic", "-"),
            (Multiply, "arithmetic", "*"),
            (Divide, "arithmetic", "/"),
            (Modulo, "arithmetic", "%"),
            (Eq, "comparison", "="),
            (NotEq, "comparison", "<>"),
            (Lt, "comparison", "<"),
            (LtEq, "comparison", "<="),
            (Gt, "comparison", ">"),
            (GtEq, "comparison", ">="),
            (And, "logical", "AND"),
            (Or, "logical", "OR"),
        ] {
            let actual = match topn_binary_op(op).unwrap() {
                TopNBinaryOp::Arithmetic(s) => ("arithmetic", s),
                TopNBinaryOp::Comparison(s) => ("comparison", s),
                TopNBinaryOp::Logical(s) => ("logical", s),
            };
            assert_eq!(actual, (family, expected), "{op:?}");
        }
        assert!(topn_binary_op(Like).is_none());
        assert!(topn_binary_op(NotLike).is_none());
        for name in ["abs", "ABS", "Abs"] {
            assert!(matches!(topn_function(name), Some(TopNFunction::Abs)));
        }
        for name in ["ceil", "CEILING", "Ceiling"] {
            assert!(matches!(topn_function(name), Some(TopNFunction::Ceil)));
        }
        assert!(matches!(topn_function("FLOOR"), Some(TopNFunction::Floor)));
        assert!(matches!(topn_function("Round"), Some(TopNFunction::Round)));
        for name in ["length", "LENGTH", "Length"] {
            assert!(matches!(topn_function(name), Some(TopNFunction::Length)));
        }
        for name in ["random", "lower", ""] {
            assert!(topn_function(name).is_none());
        }
    }

    #[test]
    fn scan_topn_matches_expressions_and_rejects_unsupported_candidates() {
        for (expr, expected) in [
            (col(0), Some(true)),
            (sum(0), Some(false)),
            (col(1), Some(false)),
            (col(3), None),
            (col(99), None),
        ] {
            let plan = topn(scan(), expr, None);
            assert_eq!(
                scan_topn(&plan).map(|candidate| {
                    assert_eq!(candidate.limit, 3);
                    assert!(!candidate.order_by[0].asc);
                    assert!(candidate.order_by[0].nulls_first);
                    candidate.primary_key
                }),
                expected
            );
        }
        assert!(scan_topn(&topn(scan(), col(0), Some(1))).is_none());
        let mut disabled = scan();
        let LogicalPlan::TableScan { properties, .. } = &mut disabled else {
            unreachable!()
        };
        properties.clear();
        assert!(scan_topn(&topn(disabled, sum(0), None)).is_none());
        assert!(scan_topn(&topn(
            scan(),
            PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None
            },
            None
        ))
        .is_none());
    }

    #[test]
    fn computed_projection_topn_remaps_aliases_and_preserves_sort_options() {
        let input = scan();
        let schema = vec![ColumnInfo {
            name: "score".into(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        let projection = LogicalPlan::Projection {
            input: Box::new(input),
            exprs: vec![sum(2)],
            schema: schema.clone(),
        };
        let original = topn(projection, col(0), None);
        let normalized = topn_below_projection(&original).expect("computed alias should normalize");
        let LogicalPlan::Projection {
            input,
            exprs,
            schema: output_schema,
        } = normalized
        else {
            panic!("expected output projection");
        };
        assert_eq!(output_schema, schema);
        let PlanExpr::BinaryOp { left, .. } = &exprs[0] else {
            panic!("expected sum")
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 0, .. }));
        let candidate = scan_topn(&input).expect("expected remote candidate");
        assert_eq!(candidate.limit, 3);
        assert!(!candidate.primary_key);
        assert!(!candidate.order_by[0].asc);
        assert!(candidate.order_by[0].nulls_first);
        let PlanExpr::BinaryOp { left, .. } = &candidate.order_by[0].expr else {
            panic!("expected sort expression")
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { index: 0, .. }));
        let LogicalPlan::Limit { input, .. } = input.as_ref() else {
            panic!("expected limit")
        };
        let LogicalPlan::Sort { input, .. } = input.as_ref() else {
            panic!("expected sort")
        };
        let path = resolve_scan_path(input).unwrap();
        assert_eq!(path.projection, [2]);
    }
}
