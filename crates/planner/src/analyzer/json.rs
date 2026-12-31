//! What depends on an expression being of type JSON.
//!
//! JSON is stored as text, so the executor cannot tell it from VARCHAR.
//! Type coercion, which knows the types, plans these as function calls (in
//! `crates/execution/src/functions/json.rs`):
//!
//! - `CAST(json AS T)` reads the value: the JSON string `"x"` is the varchar
//!   `x`.
//! - `=` and `<>` compare values: `1` equals `1.0`, and the order of an
//!   object's keys does not count. So do `IN`, `CASE json WHEN`,
//!   `PARTITION BY`, `count(DISTINCT json)` and `approx_distinct(json)`.
//! - `<`, `BETWEEN`, `ORDER BY`, `greatest` and `max` are errors: JSON values
//!   have no order.
//! - `json_extract` keeps the digits of numbers in a JSON argument.

use arneb_common::error::{Location, PlanError};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
use arneb_sql_parser::ast::BinaryOp;
use arneb_sql_parser::Span;

use super::plan_expr_type;
use crate::plan::PlanExpr;

pub(super) fn call(name: &str, args: Vec<PlanExpr>, span: Option<Span>) -> PlanExpr {
    PlanExpr::Function {
        name: name.to_string(),
        args,
        distinct: false,
        order_by: None,
        span,
    }
}

fn is_json(expr: &PlanExpr, schema: &[ColumnInfo]) -> bool {
    plan_expr_type(expr, schema) == Some(DataType::Json)
}

/// `CAST(expr AS target)`, with `expr` of type JSON.
pub(super) fn cast_from_json(
    expr: PlanExpr,
    target: DataType,
    span: Option<Span>,
) -> Result<PlanExpr, PlanError> {
    use DataType as T;
    let (function, result) = match &target {
        T::Json => return Ok(expr),
        T::Utf8 | T::LargeUtf8 | T::Varchar(_) => ("__json_to_varchar", T::Utf8),
        T::Int8 | T::Int16 | T::Int32 | T::Int64 => ("__json_to_bigint", T::Int64),
        T::Float32 | T::Float64 => ("__json_to_double", T::Float64),
        T::Boolean => ("__json_to_boolean", T::Boolean),
        T::Decimal128 { .. } => ("__json_to_decimal_text", T::Utf8),
        T::Date32 => ("__json_to_date_text", T::Utf8),
        _ => {
            return Err(PlanError::UnsupportedExpression {
                message: format!("Cannot cast json to {target}"),
                location: span.map(|s| s.start),
            })
        }
    };
    let mut args = vec![expr];
    if let T::Varchar(length) = target {
        args.push(PlanExpr::Literal {
            value: ScalarValue::Int64(i64::from(length)),
            span: None,
        });
    }
    let value = call(function, args, span);
    Ok(if result == target.cast_result_type() {
        value
    } else {
        PlanExpr::Cast {
            expr: Box::new(value),
            data_type: target,
            span,
        }
    })
}

/// `expr`, or its comparison key when it is of type JSON.
pub(crate) fn comparable(expr: PlanExpr, schema: &[ColumnInfo]) -> PlanExpr {
    if is_json(&expr, schema) {
        call("__json_key", vec![expr], None)
    } else {
        expr
    }
}

/// The operands of a comparison of two JSON values, by their keys. Any other
/// operands are returned as they are.
pub(super) fn comparison_operands(
    left: PlanExpr,
    op: &BinaryOp,
    right: PlanExpr,
    schema: &[ColumnInfo],
    location: Option<Location>,
) -> Result<(PlanExpr, PlanExpr), PlanError> {
    if !is_json(&left, schema) || !is_json(&right, schema) {
        return Ok((left, right));
    }
    match op {
        BinaryOp::Eq | BinaryOp::NotEq => Ok((comparable(left, schema), comparable(right, schema))),
        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => Err(no_order(location)),
        _ => Ok((left, right)),
    }
}

fn no_order(location: Option<Location>) -> PlanError {
    PlanError::InvalidExpression {
        message: "json values have no order; cast them to compare".to_string(),
        location,
    }
}

/// Refuses to order by a JSON value among `exprs`.
pub(super) fn check_ordered<'a>(
    exprs: impl IntoIterator<Item = &'a PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<Span>,
) -> Result<(), PlanError> {
    match exprs.into_iter().find(|expr| is_json(expr, schema)) {
        Some(expr) => Err(no_order(
            span.or_else(|| expr.best_span()).map(|span| span.start),
        )),
        None => Ok(()),
    }
}

/// Refuses a call of a function that orders its arguments, over JSON.
pub(super) fn check_function(
    name: &str,
    args: &[PlanExpr],
    schema: &[ColumnInfo],
    span: Option<Span>,
) -> Result<(), PlanError> {
    let orders = ["greatest", "least", "min", "max"]
        .iter()
        .any(|function| name.eq_ignore_ascii_case(function));
    if orders {
        check_ordered(args, schema, span)
    } else {
        Ok(())
    }
}

type WhenClauses = Vec<(PlanExpr, PlanExpr)>;

/// The operand and the WHEN values of `CASE json WHEN ...`, by their keys.
/// The clauses of any other CASE are returned as they are.
#[inline(never)]
pub(super) fn case_operands(
    operand: Option<Box<PlanExpr>>,
    when_clauses: WhenClauses,
    schema: &[ColumnInfo],
) -> (Option<Box<PlanExpr>>, WhenClauses) {
    let Some(operand) = operand else {
        return (None, when_clauses);
    };
    let when_clauses = when_clauses
        .into_iter()
        .map(|(value, result)| (comparable(value, schema), result))
        .collect();
    (Some(Box::new(comparable(*operand, schema))), when_clauses)
}

/// A function call whose arguments may be JSON: `(name, args)` to plan.
pub(super) fn function_call(
    name: String,
    mut args: Vec<PlanExpr>,
    distinct: bool,
    schema: &[ColumnInfo],
) -> (String, Vec<PlanExpr>) {
    let counts_values = distinct || name.eq_ignore_ascii_case("approx_distinct");
    let Some(first) = args.first_mut() else {
        return (name, args);
    };
    if counts_values {
        let value = std::mem::replace(first, PlanExpr::Wildcard);
        *first = comparable(value, schema);
    } else if name.eq_ignore_ascii_case("json_extract") && is_json(first, schema) {
        return ("__json_extract".to_string(), args);
    }
    (name, args)
}
