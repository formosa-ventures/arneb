//! Analyzer phase: pluggable semantic-analysis passes that run between
//! [`crate::QueryPlanner`] and [`crate::LogicalOptimizer`].
//!
//! ```text
//! SQL ──► Parser ──► AST ──► QueryPlanner ──► LogicalPlan ──► Analyzer ──► LogicalPlan ──► LogicalOptimizer ──► physical
//!                                (raw)                       (semantic)     (aligned)       (rewrites for perf)
//! ```
//!
//! Analysis differs from optimization in one contract detail: analyzer
//! passes MAY return [`PlanError`] because they verify semantic
//! correctness (e.g., type coercion detecting incompatible operand
//! types). Optimizer rules, by contract, preserve semantics and never
//! introduce new errors.
//!
//! The pipeline is ordered; each pass sees the previous pass's output.
//! An error from any pass short-circuits the rest — subsequent passes
//! are not invoked. This matches Trino's `IterativeAnalyzer` / Spark
//! Catalyst's `RuleExecutor` contract.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arneb_common::error::PlanError;
use arneb_common::stack::{with_planning_stack, with_room};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
pub use arneb_common::SqlDialect;
use arneb_sql_parser::ast;

use crate::cost::CatalogStats;
use crate::plan::{LogicalPlan, PlanExpr};

mod array_functions;
pub mod assign_dynamic_filter_ids;
pub mod cast_scalar;
pub mod coercion_matrix;
pub mod correlated_exists_to_leftjoin;
pub mod decorrelate_exists;
pub mod eager_aggregation;
pub mod inner_join_below_left_join;
pub mod join_reorder;
pub(crate) mod json;
mod map_keys;
pub mod minimal_join_carry;
pub mod narrow_decimals;
pub mod narrow_keys;
pub mod outer_to_inner_join;
pub mod predicate_pushdown;
pub mod pullup_semi_anti;
pub mod remote_join_pushdown;
mod scalar_signatures;
pub mod semi_join_build_one_side;
pub mod semi_join_dedup;
pub mod semi_join_reduction;
pub mod semi_join_to_inner;
mod timestamp_units;
pub mod type_coercion;
pub mod volatile_keys;

pub use assign_dynamic_filter_ids::AssignDynamicFilterIds;
pub use correlated_exists_to_leftjoin::CorrelatedExistsToLeftJoin;
pub use decorrelate_exists::DecorrelateExists;
pub use eager_aggregation::EagerAggregation;
pub use inner_join_below_left_join::InnerJoinBelowLeftJoin;
pub use join_reorder::{JoinReorder, ReorderAnnotation, ReorderConfig};
pub use minimal_join_carry::{minimal_join_carry_enabled, MinimalJoinCarry};
pub use narrow_decimals::{narrow_decimals_enabled, NarrowDecimals};
pub use narrow_keys::{narrow_keys_enabled, NarrowKeys};
pub use outer_to_inner_join::OuterToInnerJoin;
pub use predicate_pushdown::PredicatePushdown;
pub use pullup_semi_anti::PullupSemiAnti;
pub use remote_join_pushdown::RemoteJoinPushdown;
pub use semi_join_build_one_side::SemiJoinBuildOneSide;
pub use semi_join_dedup::SemiJoinDedupBuild;
pub use semi_join_reduction::SemiJoinReduction;
pub use semi_join_to_inner::SemiJoinToInnerJoin;
pub use type_coercion::TypeCoercion;
pub use volatile_keys::VolatileKeys;

#[cfg(test)]
mod hint_tests {
    use super::{parse_hints, Hint};

    #[test]
    fn no_hint_block_returns_empty() {
        let hints = parse_hints("SELECT * FROM t");
        assert!(hints.is_empty());
    }

    #[test]
    fn recognises_no_reorder() {
        let hints = parse_hints("/*+ NO_REORDER */ SELECT * FROM t");
        assert!(hints.contains(Hint::NoReorder));
        assert_eq!(hints.len(), 1);
    }

    #[test]
    fn case_insensitive_match() {
        let hints = parse_hints("/*+ no_reorder */ SELECT * FROM t");
        assert!(hints.contains(Hint::NoReorder));
    }

    #[test]
    fn comma_separated_tokens() {
        let hints = parse_hints("/*+ NO_REORDER, FUTURE_HINT */ SELECT *");
        assert!(hints.contains(Hint::NoReorder));
    }

    #[test]
    fn skips_unrecognised_tokens() {
        let hints = parse_hints("/*+ FAKE_HINT */ SELECT *");
        assert!(!hints.contains(Hint::NoReorder));
        assert!(hints.is_empty());
    }

    #[test]
    fn unclosed_block_does_not_panic() {
        let hints = parse_hints("/*+ NO_REORDER SELECT");
        // Unclosed: parsing bails without recognising the token.
        assert!(hints.is_empty());
    }

    #[test]
    fn ignores_block_after_keyword() {
        let hints = parse_hints("SELECT /*+ NO_REORDER */ * FROM t");
        // Hint must be at the start of the statement to be recognised.
        assert!(hints.is_empty());
    }

    #[test]
    fn skips_leading_whitespace() {
        let hints = parse_hints("   \n  /*+ NO_REORDER */ SELECT");
        assert!(hints.contains(Hint::NoReorder));
    }

    #[test]
    fn skips_leading_line_comment() {
        let hints = parse_hints("-- comment\n/*+ NO_REORDER */ SELECT");
        assert!(hints.contains(Hint::NoReorder));
    }

    #[test]
    fn skips_leading_non_hint_block_comment() {
        let hints = parse_hints("/* not a hint */ /*+ NO_REORDER */ SELECT");
        assert!(hints.contains(Hint::NoReorder));
    }
}

/// Type-check helper: returns the output `DataType` of a plan
/// expression given the input schema, or `None` when the type cannot
/// be determined locally (e.g., function calls without a known
/// signature, wildcard placeholders). Callers use `None` as a signal
/// to skip coercion at that site rather than as a failure.
///
/// This is a planner-level approximation that mirrors the function
/// output-type rules in `QueryPlanner::expr_to_column_info`. It is
/// intentionally detached from the execution `FunctionRegistry` to
/// avoid a reverse dependency from `arneb-planner` onto
/// `arneb-execution`.
pub fn plan_expr_type(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<DataType> {
    with_room(|| plan_node_type(expr, schema))
}

fn plan_node_type(expr: &PlanExpr, schema: &[ColumnInfo]) -> Option<DataType> {
    match expr {
        PlanExpr::Column { index, .. } => schema.get(*index).map(|c| c.data_type.clone()),
        PlanExpr::Literal { value, .. } => Some(value.data_type()),
        PlanExpr::BinaryOp {
            left, op, right, ..
        } => {
            if is_boolean_result_op(op) {
                Some(DataType::Boolean)
            } else {
                // The projection schema is built before infer_parameter_pair.
                // In $1 + $2 a declared float supplies the missing operand type.
                if let (
                    PlanExpr::Parameter { type_hint: lt, .. },
                    PlanExpr::Parameter { type_hint: rt, .. },
                ) = (left.as_ref(), right.as_ref())
                {
                    match (lt, rt) {
                        (Some(ty @ (DataType::Float32 | DataType::Float64)), None)
                        | (None, Some(ty @ (DataType::Float32 | DataType::Float64))) => {
                            return Some(ty.clone());
                        }
                        _ => {}
                    }
                }

                let lt = plan_expr_type(left, schema)?;
                let rt = plan_expr_type(right, schema)?;

                arithmetic_type(op, left, lt, right, rt)
            }
        }
        PlanExpr::UnaryOp {
            expr: inner, op, ..
        } => match op {
            ast::UnaryOp::Not => Some(DataType::Boolean),
            _ => plan_expr_type(inner, schema),
        },
        PlanExpr::IsNull { .. } | PlanExpr::IsNotNull { .. } => Some(DataType::Boolean),
        PlanExpr::Between { .. } | PlanExpr::InList { .. } | PlanExpr::ArrayContains { .. } => {
            Some(DataType::Boolean)
        }
        PlanExpr::Cast { data_type, .. } => Some(data_type.cast_result_type()),
        PlanExpr::Function { name, args, .. } => function_return_type(name, args, schema),
        PlanExpr::CaseExpr {
            when_clauses,
            else_result,
            ..
        } => {
            // Unify all THEN + ELSE arms. Untyped string literals take
            // the type of a numeric arm, so they do not take part. Each arm
            // is typed once: twice would double the work at every level of
            // nested CASEs.
            let arms: Vec<(&PlanExpr, Option<DataType>)> = when_clauses
                .iter()
                .map(|(_, result)| result)
                .chain(else_result.as_deref())
                .map(|result| (result, plan_expr_type(result, schema)))
                .collect();
            let skip_strings = arms.iter().any(|(result, ty)| {
                !is_untyped_string_literal(result) && ty.as_ref().is_some_and(is_numeric_type)
            });
            let mut acc: Option<DataType> = None;
            for (result, ty) in arms {
                if skip_strings && is_untyped_string_literal(result) {
                    continue;
                }
                let rt = ty?;
                acc = Some(match acc {
                    None => rt,
                    Some(a) => coercion_matrix::common_supertype(
                        &a,
                        &rt,
                        coercion_matrix::CoercionSite::CaseBranch {
                            left_is_literal: false,
                            right_is_literal: is_literal_like(result),
                        },
                    )?,
                });
            }
            acc
        }
        PlanExpr::Array { elements, .. } => {
            // Same helper as `unify_array`, so the planned and evaluated
            // types agree.
            let element = array_element_type(elements, schema).ok()?;
            Some(DataType::List(Box::new(element)))
        }
        PlanExpr::Parameter { type_hint, .. } => type_hint.clone(),
        PlanExpr::ScalarSubquery { subplan, .. } => {
            subplan.schema().first().map(|col| col.data_type.clone())
        }
        PlanExpr::ArrayElement(pair) => array_element_result_type(&pair.0, schema),
        PlanExpr::GetField(pair) => get_field_result_type(&pair.0, &pair.1, schema),
        PlanExpr::Wildcard => None,
    }
}

/// The type of `left op right` for an arithmetic `op`, where the operands
/// have the types `lt` and `rt`.
#[inline(never)]
fn arithmetic_type(
    op: &ast::BinaryOp,
    left: &PlanExpr,
    lt: DataType,
    right: &PlanExpr,
    rt: DataType,
) -> Option<DataType> {
    // `date - date` is a number of days (PostgreSQL). An
    // untyped string literal side is coerced to DATE.
    if is_date_difference(op, left, &lt, right, &rt) {
        return Some(DataType::Int32);
    }
    // `date ± integer days` stays DATE (the executor's
    // `date_int_mix` path).
    let date_and_int = matches!(
        (&lt, &rt),
        (DataType::Date32, DataType::Int32 | DataType::Int64)
            | (DataType::Int32 | DataType::Int64, DataType::Date32)
    );
    if date_and_int && matches!(op, ast::BinaryOp::Plus | ast::BinaryOp::Minus) {
        return Some(DataType::Date32);
    }
    // An untyped string literal takes the numeric operand's
    // type (see `TypeCoercion`).
    if is_untyped_string_literal(left) && is_numeric_type(&rt) {
        return Some(rt);
    }
    if is_untyped_string_literal(right) && is_numeric_type(&lt) {
        return Some(lt);
    }
    // Decimal arithmetic has its own (Trino) result type.
    if let Some((l, r)) = decimal_arithmetic_operands(left, &lt, right, &rt) {
        let (precision, scale) = coercion_matrix::decimal_arithmetic_type(op, l, r)?;
        return Some(DataType::Decimal128 { precision, scale });
    }
    // Other arithmetic: widen to the common supertype.
    coercion_matrix::common_supertype(
        &lt,
        &rt,
        coercion_matrix::CoercionSite::Binary {
            left_is_literal: is_literal_like(left),
            right_is_literal: is_literal_like(right),
        },
    )
}

/// The type of `array[i]`: the element type of a `List` operand.
#[inline(never)]
fn array_element_result_type(array: &PlanExpr, schema: &[ColumnInfo]) -> Option<DataType> {
    match plan_expr_type(array, schema)? {
        DataType::List(element) => Some(*element),
        DataType::Map(_, value) => Some(*value),
        DataType::Null => Some(DataType::Null),
        _ => None,
    }
}

/// The type of `(expr).field`: the named field's type of a `Struct` operand.
#[inline(never)]
fn get_field_result_type(expr: &PlanExpr, field: &str, schema: &[ColumnInfo]) -> Option<DataType> {
    match plan_expr_type(expr, schema)? {
        DataType::Struct(fields) => struct_field_type(&fields, field).cloned(),
        _ => None,
    }
}

/// Checks `(expr).field` against the operand's type `operand`: an unknown
/// field of a struct, or a field of a non-composite type, is an error (as in
/// PostgreSQL). An undetermined type (`None`, or an untyped NULL) passes;
/// the type-coercion pass checks it again once typed.
pub fn check_get_field(operand: Option<&DataType>, field: &str) -> Result<(), PlanError> {
    match operand {
        None | Some(DataType::Null) => Ok(()),
        Some(DataType::Struct(fields)) if struct_field_type(fields, field).is_some() => Ok(()),
        Some(DataType::Struct(fields))
            if fields.iter().any(|(f, _)| f.eq_ignore_ascii_case(field)) =>
        {
            Err(PlanError::invalid_expression(format!(
                "field \"{field}\" is ambiguous: several fields differ from it only in case"
            )))
        }
        Some(t @ DataType::Struct(_)) => Err(PlanError::invalid_expression(format!(
            "column \"{field}\" not found in data type {t}"
        ))),
        Some(t) => Err(PlanError::invalid_expression(format!(
            "column notation .{field} applied to type {t}, which is not a composite type"
        ))),
    }
}

/// The type of the field `name` of a struct type (see
/// [`arneb_common::types::struct_field_position`]).
pub fn struct_field_type<'a>(fields: &'a [(String, DataType)], name: &str) -> Option<&'a DataType> {
    let names = fields.iter().map(|(f, _)| f.as_str());
    arneb_common::types::struct_field_position(names, name).map(|i| &fields[i].1)
}

/// Element type of `ARRAY[elements]`: the common supertype of the typed,
/// non-NULL elements under the `CASE` branch rules, or `Utf8` when there is
/// none (`ARRAY[NULL]` is text[] in PostgreSQL). `Err((accumulated, found))`
/// on two elements with no common type. Shared by `plan_expr_type` and the
/// type-coercion pass.
pub(crate) fn array_element_type(
    elements: &[PlanExpr],
    schema: &[ColumnInfo],
) -> Result<DataType, (DataType, DataType)> {
    let mut target: Option<DataType> = None;
    for e in elements {
        let Some(t) = plan_expr_type(e, schema) else {
            continue;
        };
        if t == DataType::Null {
            continue;
        }
        target = Some(match target {
            None => t,
            Some(acc) => coercion_matrix::common_supertype(
                &acc,
                &t,
                coercion_matrix::CoercionSite::CaseBranch {
                    left_is_literal: false,
                    right_is_literal: is_literal_like(e),
                },
            )
            .ok_or((acc, t))?,
        });
    }
    Ok(target.unwrap_or(DataType::Utf8))
}

/// `(precision, scale)` of each operand of decimal arithmetic, or `None`
/// unless one side is DECIMAL and the other DECIMAL or an integer. As in
/// Trino, TINYINT is DECIMAL(3,0), SMALLINT DECIMAL(5,0), INTEGER
/// DECIMAL(10,0) and BIGINT DECIMAL(19,0); an integer
/// literal that fits INTEGER is typed INTEGER (our literals are all Int64).
pub(crate) fn decimal_arithmetic_operands(
    left: &PlanExpr,
    lt: &DataType,
    right: &PlanExpr,
    rt: &DataType,
) -> Option<((u8, i8), (u8, i8))> {
    fn operand(expr: &PlanExpr, ty: &DataType) -> Option<(u8, i8)> {
        match (ty, expr) {
            (DataType::Decimal128 { precision, scale }, _) => Some((*precision, *scale)),
            (DataType::Int8, _) => Some((3, 0)),
            (DataType::Int16, _) => Some((5, 0)),
            (DataType::Int32, _) => Some((10, 0)),
            (
                DataType::Int64,
                PlanExpr::Literal {
                    value: arneb_common::types::ScalarValue::Int64(v),
                    ..
                },
            ) if i32::try_from(*v).is_ok() => Some((10, 0)),
            (DataType::Int64, _) => Some((19, 0)),
            _ => None,
        }
    }
    if !matches!(lt, DataType::Decimal128 { .. }) && !matches!(rt, DataType::Decimal128 { .. }) {
        return None;
    }
    Some((operand(left, lt)?, operand(right, rt)?))
}

/// True if `op` produces a Boolean result regardless of operand types.
fn is_boolean_result_op(op: &ast::BinaryOp) -> bool {
    matches!(
        op,
        ast::BinaryOp::Eq
            | ast::BinaryOp::NotEq
            | ast::BinaryOp::Lt
            | ast::BinaryOp::LtEq
            | ast::BinaryOp::Gt
            | ast::BinaryOp::GtEq
            | ast::BinaryOp::And
            | ast::BinaryOp::Or
            | ast::BinaryOp::Like
            | ast::BinaryOp::NotLike
    )
}

/// `expr` is a bare string literal (untyped in PostgreSQL terms).
fn is_untyped_string_literal(expr: &PlanExpr) -> bool {
    matches!(
        expr,
        PlanExpr::Literal {
            value: ScalarValue::Utf8(_),
            ..
        }
    )
}

fn is_numeric_type(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
    )
}

/// Returns true if `expr` is (or folds to) a literal. Used to gate
/// `Safety::LiteralOnly` matrix rules.
///
/// Today this recognises:
/// - [`PlanExpr::Literal`]
/// - [`PlanExpr::Cast`] whose inner expression is itself literal-like
///   (this covers typed-string literals such as `DATE '1998-12-01'`
///   before [`super::optimizer::ConstantFolding`] reduces them).
///
/// Unary minus over a literal is not recognised as a literal today —
/// add it here if a test case demands it (currently not needed).
pub fn is_literal_like(expr: &PlanExpr) -> bool {
    match expr {
        PlanExpr::Literal { .. } => true,
        PlanExpr::Cast { expr: inner, .. } => is_literal_like(inner),
        _ => false,
    }
}

/// Whether a call to the function `name` can return a different value each
/// time it runs (`RANDOM`, `RAND`). A plan that evaluates such a call must
/// not be moved past rows it would sample, or reused across runs.
pub fn is_volatile_function(name: &str) -> bool {
    name.eq_ignore_ascii_case("random") || name.eq_ignore_ascii_case("rand")
}

/// Result type of `LAG` / `LEAD` over `args` (value, offset, default): the
/// value's type, or the type a CASE with the value and the default as its
/// arms has.
pub(crate) fn lag_type(args: &[PlanExpr], schema: &[ColumnInfo]) -> DataType {
    let ty = match args {
        [value, _, default] => plan_expr_type(&lag_case(value.clone(), default.clone()), schema),
        [value, ..] => plan_expr_type(value, schema),
        [] => None,
    };
    ty.unwrap_or(DataType::Null)
}

/// A CASE whose arms are the value and the default of a `LAG` / `LEAD`; only
/// its type matters.
fn lag_case(value: PlanExpr, default: PlanExpr) -> PlanExpr {
    let condition = PlanExpr::Literal {
        value: ScalarValue::Boolean(true),
        span: None,
    };
    PlanExpr::CaseExpr {
        operand: None,
        when_clauses: vec![(condition, value)],
        else_result: Some(Box::new(default)),
        span: None,
    }
}

/// Minimal function return-type rules, mirroring
/// `QueryPlanner::expr_to_column_info`. Only covers aggregates whose
/// return type differs from the argument; scalar built-ins either
/// return the argument type (handled via `arg_types[0]`) or need
/// execution-time resolution (returns `None`).
pub(crate) fn function_return_type(
    name: &str,
    args: &[PlanExpr],
    schema: &[ColumnInfo],
) -> Option<DataType> {
    match name.to_uppercase().as_str() {
        "COUNT" | "APPROX_DISTINCT" => Some(DataType::Int64),
        // Trino result types. The accumulators in
        // `crates/execution/src/aggregate.rs` MUST produce exactly these
        // (enforced by `planner_and_accumulator_types_agree` there):
        // `AggregateExec` rejects a column whose type differs from the plan.
        "SUM" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    DataType::Int64
                }
                DataType::Decimal128 { scale, .. } => DataType::Decimal128 {
                    precision: 38,
                    scale,
                },
                DataType::Float32 | DataType::Float64 | DataType::Null => DataType::Float64,
                other => other,
            })
            .or(Some(DataType::Float64)),
        "AVG" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Decimal128 { precision, scale } => {
                    DataType::Decimal128 { precision, scale }
                }
                _ => DataType::Float64,
            })
            .or(Some(DataType::Float64)),
        "MIN" | "MAX" | "MAX_BY" | "MIN_BY" | "ARBITRARY" | "ANY_VALUE" => {
            args.first().and_then(|a| plan_expr_type(a, schema))
        }
        "BOOL_OR" | "BOOL_AND" => Some(DataType::Boolean),
        // Planted by the fragmenter's split of a DECIMAL AVG: the sum's type.
        "__DECIMAL_AVG" => args.first().and_then(|a| plan_expr_type(a, schema)),
        // Planted by the fragmenter's split of an `approx_distinct`.
        "__APPROX_SET" | "__APPROX_SET_MERGE" => Some(DataType::Binary),
        "__APPROX_SET_CARDINALITY" => Some(DataType::Int64),
        // Planted by SELECT-list subquery decorrelation: returns its value.
        "__SINGLE_ROW_CHECK" => args.get(1).and_then(|a| plan_expr_type(a, schema)),
        "ARRAY_AGG" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| DataType::List(Box::new(t))),
        "STDDEV_SAMP" | "STDDEV" | "STDDEV_POP" | "VAR_SAMP" | "VARIANCE" | "VAR_POP" => {
            Some(DataType::Float64)
        }
        // `percentile_*(f, x)`: DOUBLE, or the type of the WITHIN GROUP key.
        "PERCENTILE_CONT" => Some(DataType::Float64),
        // As in Trino, which has no DECIMAL form and takes it as REAL.
        "APPROX_PERCENTILE" => match args.first().and_then(|a| plan_expr_type(a, schema)) {
            Some(DataType::Float64) => Some(DataType::Float64),
            Some(DataType::Float32 | DataType::Decimal128 { .. } | DataType::Decimal64 { .. }) => {
                Some(DataType::Float32)
            }
            _ => Some(DataType::Int64),
        },
        "PERCENTILE_DISC" => args.get(1).and_then(|a| plan_expr_type(a, schema)),

        // Scalar built-ins. Return types here MUST match the
        // corresponding `ScalarFunction::return_type` impls in
        // `crates/execution/src/functions/*.rs` (enforced by the
        // `planner_and_registry_return_types_agree` test there). The
        // analyzer needs them to type-check expressions like
        // `GROUP BY EXTRACT(YEAR FROM l_shipdate)` where the
        // post-aggregate schema is built before the executor's
        // registry is consulted, and `ProjectionExec` casts each
        // evaluated column to the type recorded here.
        //
        // Date / time
        "EXTRACT" => Some(DataType::Int64),
        // date_trunc / date_add return the type of their temporal
        // argument (DATE stays DATE, TIMESTAMP stays TIMESTAMP).
        "DATE_TRUNC" => args
            .get(1)
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 => DataType::Date32,
                other => other,
            }),
        "DATE_ADD" => args
            .get(2)
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Null | DataType::Utf8 | DataType::LargeUtf8 => timestamp_us(),
                other => other,
            }),
        "CURRENT_DATE" | "LAST_DAY_OF_MONTH" | "DATE" => Some(DataType::Date32),
        "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP" | "FROM_UNIXTIME" | "DATE_PARSE" => {
            Some(timestamp_us())
        }
        "YEAR" | "QUARTER" | "MONTH" | "WEEK" | "WEEK_OF_YEAR" | "DAY" | "DAY_OF_MONTH"
        | "DAY_OF_WEEK" | "DOW" | "DAY_OF_YEAR" | "DOY" | "YEAR_OF_WEEK" | "YOW" | "HOUR"
        | "MINUTE" | "SECOND" | "MILLISECOND" | "DATE_DIFF" => Some(DataType::Int64),
        "TO_UNIXTIME" => Some(DataType::Float64),
        "DATE_FORMAT" | "FORMAT_DATETIME" => Some(DataType::Utf8),

        // String — Utf8 in, Utf8 out (except length/position which
        // return integer counts).
        // Case mapping and trimming keep a CHAR(n) argument's type (Trino).
        "UPPER" | "LOWER" | "TRIM" | "LTRIM" | "RTRIM" => {
            match args.first().and_then(|a| plan_expr_type(a, schema)) {
                Some(DataType::Char(length)) => Some(DataType::Char(length)),
                _ => Some(DataType::Utf8),
            }
        }
        // These have a VARBINARY form. An unbound parameter counts as text.
        "SUBSTRING" | "SUBSTR" | "REVERSE" | "LPAD" | "RPAD" | "CONCAT" => {
            let compared = if name.eq_ignore_ascii_case("CONCAT") {
                args
            } else {
                args.get(..1).unwrap_or_default()
            };
            let types: Vec<_> = compared
                .iter()
                .map(|a| plan_expr_type(a, schema).unwrap_or(DataType::Utf8))
                .collect();
            Some(text_or_binary(&types))
        }
        "REPLACE" | "SPLIT_PART" | "CHR" | "CONCAT_WS" | "TRANSLATE" | "REGEXP_EXTRACT"
        | "REGEXP_REPLACE" | "LIKE_ESCAPE" => Some(DataType::Utf8),
        "LENGTH"
        | "POSITION"
        | "STRPOS"
        | "REGEXP_COUNT"
        | "LEVENSHTEIN_DISTANCE"
        | "HAMMING_DISTANCE" => Some(DataType::Int64),
        "TO_HEX" | "TO_BASE64" | "FROM_UTF8" | "TYPEOF" => Some(DataType::Utf8),
        "FROM_HEX" | "FROM_BASE64" | "TO_UTF8" | "MD5" | "SHA1" | "SHA256" | "SHA512"
        | "XXHASH64" | "HMAC_MD5" | "HMAC_SHA1" | "HMAC_SHA256" | "HMAC_SHA512" => {
            Some(DataType::Binary)
        }
        "URL_EXTRACT_PROTOCOL"
        | "URL_EXTRACT_HOST"
        | "URL_EXTRACT_PATH"
        | "URL_EXTRACT_QUERY"
        | "URL_EXTRACT_FRAGMENT"
        | "URL_EXTRACT_PARAMETER"
        | "URL_ENCODE"
        | "URL_DECODE"
        | "TO_BASE"
        | "TO_ISO8601" => Some(DataType::Utf8),
        "CRC32" | "BITWISE_AND" | "BITWISE_OR" | "BITWISE_XOR" | "BITWISE_NOT" | "BIT_COUNT"
        | "FROM_BASE" | "WIDTH_BUCKET" | "URL_EXTRACT_PORT" => Some(DataType::Int64),
        // A shift keeps the type of its value.
        "BITWISE_LEFT_SHIFT" | "BITWISE_RIGHT_SHIFT" | "BITWISE_RIGHT_SHIFT_ARITHMETIC" => {
            match args.first().and_then(|a| plan_expr_type(a, schema)) {
                Some(t @ (DataType::Int8 | DataType::Int16 | DataType::Int32)) => Some(t),
                _ => Some(DataType::Int64),
            }
        }
        "SPLIT" => Some(DataType::List(Box::new(DataType::Utf8))),
        "FROM_ISO8601_DATE" => Some(DataType::Date32),
        "CODEPOINT" => Some(DataType::Int32),
        "STARTS_WITH" | "REGEXP_LIKE" => Some(DataType::Boolean),
        // PostgreSQL catalog functions (pg-catalog-tables).
        "FORMAT_TYPE"
        | "PG_GET_USERBYID"
        | "OBJ_DESCRIPTION"
        | "COL_DESCRIPTION"
        | "PG_GET_CONSTRAINTDEF"
        | "PG_GET_EXPR"
        | "PG_GET_PARTKEYDEF"
        | "PG_SIZE_PRETTY"
        | "PG_GET_INDEXDEF"
        | "PG_GET_SERIAL_SEQUENCE"
        | "JSON_BUILD_OBJECT"
        | "ARRAY_JOIN"
        | "JSON_EXTRACT_SCALAR"
        | "JSON_FORMAT"
        | "__JSON_KEY"
        | "__JSON_TO_VARCHAR"
        | "__JSON_TO_DECIMAL_TEXT"
        | "__JSON_TO_DATE_TEXT"
        | "FORMAT"
        | "VERSION"
        | "CURRENT_SETTING"
        | "__REGCLASS_NAME" => Some(DataType::Utf8),
        "PG_TABLE_SIZE" => Some(DataType::Int64),
        "PG_TABLE_IS_VISIBLE"
        | "PG_IS_OTHER_TEMP_SCHEMA"
        | "PG_COLLATION_IS_VISIBLE"
        | "__HAS_PRIVILEGE"
        | "__IS_DISTINCT_FROM"
        | "__RECURSION_LIMIT" => Some(DataType::Boolean),
        "TO_REGTYPE" | "__REGCLASS_OID" => Some(DataType::Int64),
        "JSON_EXTRACT" | "__JSON_EXTRACT" | "JSON_PARSE" => Some(DataType::Json),
        "__JSON_TO_BIGINT" => Some(DataType::Int64),
        "__JSON_TO_DOUBLE" => Some(DataType::Float64),
        "__JSON_TO_BOOLEAN" => Some(DataType::Boolean),
        "__TO_JSON" => Some(DataType::Json),
        array @ ("CARDINALITY" | "ELEMENT_AT" | "CONTAINS" | "ARRAY_POSITION"
        | "ARRAY_DISTINCT" | "ARRAY_SORT" | "ARRAY_MAX" | "ARRAY_MIN" | "SLICE"
        | "SEQUENCE" | "MAP_KEYS" | "MAP_VALUES" | "MAP_ENTRIES") => array_functions::return_type(
            array,
            args.first().and_then(|a| plan_expr_type(a, schema)),
        ),
        "CURRENT_SCHEMAS" => Some(DataType::List(Box::new(DataType::Utf8))),

        // Math — Trino types these as the input type: an integer keeps
        // its width; a DECIMAL keeps its scale (`abs`, two-argument
        // `round`) or drops it (`ceil`, `floor`, one-argument `round`).
        // `crates/execution/src/functions/math.rs` MUST agree (enforced by
        // `planner_and_registry_return_types_agree`).
        "ROUND" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Decimal128 { precision, scale } if args.len() > 1 => {
                    DataType::Decimal128 {
                        precision: precision.saturating_add(1).min(38),
                        scale,
                    }
                }
                DataType::Decimal128 { precision, scale } => {
                    integral_decimal_type(precision, scale)
                }
                t if is_integer_type(&t) => t,
                _ => DataType::Float64,
            })
            .or(Some(DataType::Float64)),
        "CEIL" | "CEILING" | "FLOOR" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                DataType::Decimal128 { precision, scale } => {
                    integral_decimal_type(precision, scale)
                }
                t if is_integer_type(&t) => t,
                _ => DataType::Float64,
            })
            .or(Some(DataType::Float64)),
        "ABS" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| match t {
                t @ DataType::Decimal128 { .. } => t,
                t if is_integer_type(&t) => t,
                _ => DataType::Float64,
            })
            .or(Some(DataType::Float64)),
        // `mod(a, b)` is `a % b` and has its type: also none while an
        // argument, such as an unbound parameter, has none.
        "MOD" => {
            let [left, right] = args else {
                return None;
            };
            let lt = plan_expr_type(left, schema)?;
            let rt = plan_expr_type(right, schema)?;
            arithmetic_type(&ast::BinaryOp::Modulo, left, lt, right, rt)
        }
        "SIGN" | "TRUNCATE" => args
            .first()
            .and_then(|a| plan_expr_type(a, schema))
            .map(|t| {
                if is_integer_type(&t) {
                    DataType::Int64
                } else {
                    DataType::Float64
                }
            })
            .or(Some(DataType::Float64)),
        "RANDOM" | "RAND" => Some(if args.is_empty() {
            DataType::Float64
        } else {
            DataType::Int64
        }),
        // POWER is DOUBLE in Trino even for integer arguments (`power(2, 0.5)`).
        "POWER" | "POW" | "SQRT" | "CBRT" | "EXP" | "LN" | "LOG2" | "LOG10" | "LOG" | "PI"
        | "E" | "DEGREES" | "RADIANS" | "SIN" | "COS" | "TAN" | "ASIN" | "ACOS" | "ATAN"
        | "ATAN2" | "SINH" | "COSH" | "TANH" | "NAN" | "INFINITY" => Some(DataType::Float64),
        "IS_NAN" | "IS_FINITE" | "IS_INFINITE" => Some(DataType::Boolean),

        // Conditional
        "GREATEST" | "LEAST" => {
            let types = args
                .iter()
                .map(|a| plan_expr_type(a, schema))
                .collect::<Option<Vec<_>>>()?;
            variadic_supertype(&types)
        }
        "TRY" => args.first().and_then(|a| plan_expr_type(a, schema)),

        _ => None, // unknown / scalar built-in — defer.
    }
}

/// `date - date`, where either side may instead be an untyped string
/// literal (which type coercion casts to DATE).
fn is_date_difference(
    op: &ast::BinaryOp,
    left: &PlanExpr,
    lt: &DataType,
    right: &PlanExpr,
    rt: &DataType,
) -> bool {
    let date_like = |e: &PlanExpr, t: &DataType| {
        *t == DataType::Date32 || (*t == DataType::Utf8 && is_untyped_string_literal(e))
    };
    matches!(op, ast::BinaryOp::Minus)
        && (*lt == DataType::Date32 || *rt == DataType::Date32)
        && date_like(left, lt)
        && date_like(right, rt)
}

/// The canonical timestamp type produced by the date/time scalar
/// functions (`now()`, `from_unixtime()`, `date_parse()`, ...):
/// microsecond precision, no zone (UTC wall-clock).
fn timestamp_us() -> DataType {
    DataType::Timestamp {
        unit: arneb_common::types::TimeUnit::Microsecond,
        timezone: None,
    }
}

/// `ceil`, `floor` and one-argument `round` of `DECIMAL(p, s)`: Trino's
/// `DECIMAL(p - s + min(s, 1), 0)`. A scale of 0 or less already holds
/// whole numbers, so the type is kept.
pub fn integral_decimal_type(precision: u8, scale: i8) -> DataType {
    if scale <= 0 {
        DataType::Decimal128 { precision, scale }
    } else {
        DataType::Decimal128 {
            precision: precision.saturating_sub(scale as u8) + 1,
            scale: 0,
        }
    }
}

/// The type of `mod(a, b)`, which is `a % b`, for two columns of these
/// types, or `None` when `%` does not take them. Shared with the
/// execution-side implementation so the planned and evaluated types always
/// agree.
pub fn modulo_type(left: &DataType, right: &DataType) -> Option<DataType> {
    // A column stands in for each argument: only literals are typed by value.
    let column = PlanExpr::Column {
        index: 0,
        name: String::new(),
        span: None,
    };
    arithmetic_type(
        &ast::BinaryOp::Modulo,
        &column,
        left.clone(),
        &column,
        right.clone(),
    )
}

fn is_integer_type(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

/// The type of a string function that also has a `VARBINARY` form, whose
/// result is that of `types`: `VARBINARY` when they are, NULLs aside, and
/// `VARCHAR` otherwise. Shared with the execution-side implementation so the
/// planned and evaluated types always agree.
pub fn text_or_binary(types: &[DataType]) -> DataType {
    let mut known = types.iter().filter(|t| **t != DataType::Null).peekable();
    if known.peek().is_some() && known.all(|t| *t == DataType::Binary) {
        DataType::Binary
    } else {
        DataType::Utf8
    }
}

/// Common supertype of a variadic argument list (`GREATEST`, `LEAST`),
/// ignoring untyped `NULL` arguments. Returns `Some(Null)` when every
/// argument is `NULL`, and `None` when two arguments have no common
/// type. Shared with the execution-side implementation so the planned
/// and evaluated types always agree.
pub fn variadic_supertype(types: &[DataType]) -> Option<DataType> {
    let mut acc: Option<DataType> = None;
    for t in types.iter().filter(|t| **t != DataType::Null) {
        acc = Some(match acc {
            None => t.clone(),
            Some(a) => coercion_matrix::common_supertype(
                &a,
                t,
                coercion_matrix::CoercionSite::CaseBranch {
                    left_is_literal: false,
                    right_is_literal: false,
                },
            )?,
        });
    }
    Some(acc.unwrap_or(DataType::Null))
}

/// Per-query mutable state that analysis passes share. Created once per
/// planner invocation and discarded when analysis finishes.
///
/// Carries:
/// - inferred parameter types (`$1`, `$2`, …) populated by `TypeCoercion`,
/// - per-query statistics snapshot consumed by cost-driven passes
///   (`JoinReorder` and the cost model),
/// - parsed query-level hints (`NO_REORDER` etc.) so passes can opt out,
/// - the SQL dialect the statement came in (see [`SqlDialect`]).
#[derive(Debug, Default)]
pub struct AnalyzerContext {
    /// Declared and inferred parameter types, keyed by the 1-based
    /// placeholder index (`$1`, `$2`, …).
    pub param_types: HashMap<usize, DataType>,
    /// Parameters with a provisional type until the client binds a value.
    pub defaulted_params: HashSet<usize>,
    /// Statistics snapshot threaded through the analyzer for cost-based
    /// passes (notably `JoinReorder`). Defaults to empty.
    pub catalog_stats: Arc<CatalogStats>,
    /// Parsed query-level hints — `JoinReorder` checks for `NoReorder`.
    pub hints: HintSet,
    /// The dialect the statement is read in. Defaults to
    /// [`SqlDialect::PostgreSql`].
    pub dialect: SqlDialect,
}

impl AnalyzerContext {
    /// Construct an empty context.
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct a context pre-populated with a stats snapshot.
    pub fn with_stats(stats: Arc<CatalogStats>) -> Self {
        Self {
            catalog_stats: stats,
            ..Self::default()
        }
    }
}

/// Query-level hint tags parsed from leading `/*+ ... */` SQL comments.
/// Today only `NoReorder` is recognised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Hint {
    /// Disable the `JoinReorder` analyzer pass for this statement.
    NoReorder,
}

/// Bag of `Hint` values attached to one statement's `AnalyzerContext`.
#[derive(Debug, Default, Clone)]
pub struct HintSet {
    set: HashSet<Hint>,
}

impl HintSet {
    /// True iff `hint` was attached to this statement.
    pub fn contains(&self, hint: Hint) -> bool {
        self.set.contains(&hint)
    }

    /// Marks `hint` as present.
    pub fn insert(&mut self, hint: Hint) {
        self.set.insert(hint);
    }

    /// Number of hints recorded.
    pub fn len(&self) -> usize {
        self.set.len()
    }

    /// Whether no hints are recorded.
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }
}

/// Parses leading `/*+ ... */` block comments out of `sql` into a
/// [`HintSet`]. Trino-compatible syntax: hints appear at the start of
/// the statement, the `/*+` opener is followed by a comma- or
/// whitespace-separated list of hint tokens, then `*/`.
///
/// Recognised hint tokens (case-insensitive):
/// - `NO_REORDER` → [`Hint::NoReorder`]
///
/// Unrecognised tokens are silently ignored — future hints can be
/// added without breaking older binaries. Anything past the first
/// non-hint, non-whitespace token (e.g. `SELECT`) is not scanned.
pub fn parse_hints(sql: &str) -> HintSet {
    let mut hints = HintSet::default();
    // Skip leading whitespace + arbitrary `--` line comments / `/* */`
    // non-hint block comments. Only `/*+ ... */` (the leading `+`) is a
    // hint block.
    let mut cursor = sql.trim_start();
    loop {
        cursor = cursor.trim_start();
        if let Some(rest) = cursor.strip_prefix("/*+") {
            // Find the matching `*/`. Hint blocks don't nest.
            let end = match rest.find("*/") {
                Some(e) => e,
                None => break, // unclosed — bail
            };
            let body = &rest[..end];
            for token in body.split(|c: char| c.is_whitespace() || c == ',') {
                if token.is_empty() {
                    continue;
                }
                if token.eq_ignore_ascii_case("NO_REORDER") {
                    hints.insert(Hint::NoReorder);
                }
            }
            cursor = &rest[end + 2..];
            continue;
        }
        if let Some(rest) = cursor.strip_prefix("/*") {
            // A non-hint block comment — skip it but keep scanning so a
            // `/*+ ... */` following a normal comment is still found.
            let end = match rest.find("*/") {
                Some(e) => e,
                None => break,
            };
            cursor = &rest[end + 2..];
            continue;
        }
        if let Some(rest) = cursor.strip_prefix("--") {
            // Line comment — skip to next newline.
            match rest.find('\n') {
                Some(n) => cursor = &rest[n + 1..],
                None => break,
            }
            continue;
        }
        // First real token (keyword) — stop scanning for hints.
        break;
    }
    hints
}

/// A single semantic-analysis pass over a [`LogicalPlan`].
///
/// Implementors SHOULD be pure functions: given the same input plan and
/// context, `analyze` returns the same output. Passes MUST NOT mutate
/// observable state outside `ctx`.
pub trait AnalysisPass: Send + Sync {
    /// A short, stable identifier used in diagnostic output and tests.
    fn name(&self) -> &'static str;

    /// Consume a plan and either return a rewritten plan or an error
    /// describing a semantic defect detected during analysis.
    fn analyze(
        &self,
        plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError>;
}

/// Ordered sequence of [`AnalysisPass`] implementations.
///
/// Use [`Analyzer::default_pipeline`] to get the production pipeline
/// used by [`crate::QueryPlanner`]. Use [`Analyzer::new`] to assemble a
/// custom pipeline from unit tests or benchmarks.
pub struct Analyzer {
    passes: Vec<Box<dyn AnalysisPass>>,
}

impl Analyzer {
    /// Build an analyzer with an explicit list of passes. Passes run in
    /// the order provided.
    pub fn new(passes: Vec<Box<dyn AnalysisPass>>) -> Self {
        Self { passes }
    }

    /// Build the empty analyzer — useful as a rollback switch if a
    /// pass is found misbehaving in production. An empty pipeline
    /// preserves the plan unchanged and the context untouched.
    pub fn empty() -> Self {
        Self::new(Vec::new())
    }

    /// Build the production pipeline. Runs [`TypeCoercion`] →
    /// [`OuterToInnerJoin`] → [`PredicatePushdown`] → [`JoinReorder`].
    /// [`OuterToInnerJoin`] comes before every pass that treats inner
    /// joins in a way of its own. Pushdown precedes
    /// JoinReorder so the cost-based DP sees post-pushdown leaf
    /// cardinalities (e.g., `WHERE r_name = 'AMERICA'` collapses
    /// `region` from 5 rows to 1 before the reorder picks an order).
    /// Later passes include [`SemiJoinBuildOneSide`], which turns an inner
    /// join in a semi or anti join build into a semi join when only one of
    /// its sides is read, and then [`SemiJoinDedupBuild`], which runs after
    /// [`MinimalJoinCarry`] and reduces semi and anti join builds that
    /// still read a join to distinct rows.
    pub fn default_pipeline() -> Self {
        // Pipeline ordering:
        //   1. TypeCoercion              — align operand types
        //   2. OuterToInnerJoin          — an outer join whose NULL-filled
        //                                   rows are dropped above it is an
        //                                   inner join for all later passes
        //   3. PredicatePushdown         — push filters down so
        //                                   JoinReorder sees post-pushdown
        //                                   leaf cardinalities
        //   4. SemiJoinToInnerJoin       — when right side is unique on
        //                                   right_key (Q18 GROUP BY),
        //                                   collapse SemiJoin → InnerJoin
        //                                   so the new Inner can join the
        //                                   reorder chain in step 5
        //   5. JoinReorder               — cost-based Selinger DP on the
        //                                   (now possibly enlarged) inner-
        //                                   join chain
        //   6. SemiJoinBuildOneSide      — after JoinReorder: an inner join
        //                                   in a semi or anti join build with
        //                                   one side read becomes a semi join
        //   7. SemiJoinDedupBuild        — after MinimalJoinCarry: a semi
        //                                   or anti join build that reads a
        //                                   join becomes the distinct rows
        //                                   of the columns the join reads
        //
        // CorrelatedExistsToLeftJoin (Q21) is implemented + has a
        // matching `StreamingHashAggregateExec` fast path
        // (zero-hash fold-aggregation via Arrow `take`), but the
        // rewrite is still NET LOSS on Q21: the SemiJoinExec path
        // touches ~10K outer rows × residual scan = 6s end-to-end;
        // the LEFT JOIN rewrite emits 18M intermediate rows that even
        // a perfect streaming aggregate spends 24s on. Re-enable
        // either after a Q21-specific cardinality gate (only fire the
        // rewrite when left × right is small) or after the LEFT JOIN
        // residual probe gets a separate optimisation.
        let mut passes: Vec<Box<dyn AnalysisPass>> = vec![
            Box::new(TypeCoercion::new()),
            Box::new(OuterToInnerJoin::new()),
            Box::new(PredicatePushdown::new()),
            Box::new(SemiJoinReduction::new()),
            Box::new(EagerAggregation::new()),
            Box::new(SemiJoinToInnerJoin::new()),
            Box::new(JoinReorder::new()),
            // Runs after JoinReorder so the inner joins keep its order.
            Box::new(InnerJoinBelowLeftJoin::new()),
            Box::new(PullupSemiAnti::new()),
            Box::new(DecorrelateExists::new()),
            Box::new(MinimalJoinCarry::new()),
            // Runs after JoinReorder so the joins keep its order.
            Box::new(SemiJoinBuildOneSide::new()),
            Box::new(SemiJoinDedupBuild::new()),
            // Runs after JoinReorder (it merges the same-database pairs the
            // reorder made adjacent) and before AssignDynamicFilterIds (a
            // pushed join produces no dynamic filters of its own).
            Box::new(RemoteJoinPushdown::new()),
            // Annotates eligible joins + probe-side scans with cross-
            // fragment dynamic filter IDs. Runtime is currently a no-op
            // (consumers wired in A1.4, producers in A1.5, default ON
            // in A1.6); presence of annotations alone must not affect
            // results — trino-diff verifies this.
            Box::new(AssignDynamicFilterIds::new()),
            // Runs last: a pass after it could put a call back into the key.
            Box::new(VolatileKeys::new()),
        ];
        if narrow_keys_enabled() {
            passes.insert(2, Box::new(NarrowKeys::new()));
            if narrow_decimals_enabled() {
                passes.insert(3, Box::new(NarrowDecimals::new()));
            }
        } else if narrow_decimals_enabled() {
            passes.insert(2, Box::new(NarrowDecimals::new()));
        }
        Self::new(passes)
    }

    /// Run every pass in order, threading `ctx` through each. The first
    /// pass to return an error short-circuits the pipeline; the
    /// remaining passes are not invoked.
    pub fn run(
        &self,
        mut plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        with_planning_stack(|| {
            for pass in &self.passes {
                plan = pass.analyze(plan, ctx)?;
            }
            Ok(plan)
        })
    }
}

impl Default for Analyzer {
    fn default() -> Self {
        Self::default_pipeline()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{ColumnInfo, TableReference};

    fn stub_plan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: vec![ColumnInfo {
                name: "a".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    /// Records the order each pass runs so tests can assert ordering.
    struct TrackingPass {
        name: &'static str,
        log: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl AnalysisPass for TrackingPass {
        fn name(&self) -> &'static str {
            self.name
        }
        fn analyze(
            &self,
            plan: LogicalPlan,
            _ctx: &mut AnalyzerContext,
        ) -> Result<LogicalPlan, PlanError> {
            self.log.lock().unwrap().push(self.name);
            Ok(plan)
        }
    }

    /// Always fails — used to verify error short-circuits the pipeline.
    struct FailingPass;

    impl AnalysisPass for FailingPass {
        fn name(&self) -> &'static str {
            "failing"
        }
        fn analyze(
            &self,
            _plan: LogicalPlan,
            _ctx: &mut AnalyzerContext,
        ) -> Result<LogicalPlan, PlanError> {
            Err(PlanError::InternalError(
                "failing pass injected an error".to_string(),
            ))
        }
    }

    #[test]
    fn empty_pipeline_returns_plan_unchanged() {
        let before = stub_plan();
        let before_str = before.to_string();
        let mut ctx = AnalyzerContext::new();
        let after = Analyzer::empty().run(before, &mut ctx).unwrap();
        assert_eq!(after.to_string(), before_str);
        assert!(ctx.param_types.is_empty());
    }

    #[test]
    fn passes_run_in_declared_order() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let analyzer = Analyzer::new(vec![
            Box::new(TrackingPass {
                name: "alpha",
                log: log.clone(),
            }),
            Box::new(TrackingPass {
                name: "beta",
                log: log.clone(),
            }),
            Box::new(TrackingPass {
                name: "gamma",
                log: log.clone(),
            }),
        ]);
        let mut ctx = AnalyzerContext::new();
        analyzer.run(stub_plan(), &mut ctx).unwrap();
        assert_eq!(*log.lock().unwrap(), vec!["alpha", "beta", "gamma"]);
    }

    #[test]
    fn pipeline_short_circuits_on_error() {
        let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let analyzer = Analyzer::new(vec![
            Box::new(TrackingPass {
                name: "alpha",
                log: log.clone(),
            }),
            Box::new(FailingPass),
            // Should NOT run:
            Box::new(TrackingPass {
                name: "gamma",
                log: log.clone(),
            }),
        ]);
        let mut ctx = AnalyzerContext::new();
        let err = analyzer.run(stub_plan(), &mut ctx).unwrap_err();
        assert!(matches!(err, PlanError::InternalError(_)));
        assert_eq!(*log.lock().unwrap(), vec!["alpha"]);
    }

    #[test]
    fn default_pipeline_is_callable() {
        // Until phases 3/5 land, the default pipeline is empty — this
        // test asserts the public surface is callable so plan_statement
        // can invoke it unconditionally.
        let mut ctx = AnalyzerContext::new();
        let plan = Analyzer::default_pipeline()
            .run(stub_plan(), &mut ctx)
            .unwrap();
        assert!(matches!(plan, LogicalPlan::TableScan { .. }));
    }
}
