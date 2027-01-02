//! Type coercion analyzer pass.
//!
//! Walks a [`LogicalPlan`] and, at every site where operand types
//! must agree, inserts [`PlanExpr::Cast`] nodes per the coercion
//! matrix ([`super::coercion_matrix`]). The expressions of a window
//! call (argument, PARTITION BY, ORDER BY) are walked like any other.
//!
//! Passes run post-order within each expression: children are
//! coerced first, then the current node decides what supertype (if
//! any) its direct operands must share and wraps the narrower side
//! in a `Cast`.
//!
//! Failures surface as [`PlanError::TypeMismatch`] with a
//! source-location sourced from [`PlanExpr::best_span`] — the error
//! is rendered as a rustc-style diagnostic by
//! `arneb_common::diagnostic::render_plan_error` at the pgwire
//! boundary.
//!
//! Parameter types come from other operands in comparisons, arrays,
//! CASE arms (including COALESCE), GREATEST and LEAST, and from aligned
//! set operation columns. After direct cast hints, linked parameters
//! share a known type or numeric default before the fallback to text.
//!
//! # What this pass does NOT do
//!
//! - **Function-argument coercion** (spec task 20): the current
//!   planner has no access to the execution-side `FunctionRegistry`
//!   and ScalarFunction has no declared input signature. The execution
//!   layer handles argument casts. `mod(a, b)` is the exception:
//!   it is `a % b`, and its arguments are coerced like that operator's
//!   operands. For `round(value, digits)`, a bare parameter in the
//!   digits position gets an integer type before direct cast hints.
//! - **Schema recomputation** for `Projection`/`Aggregate`: the
//!   existing `QueryPlanner::expr_to_column_info` already produces
//!   the widened-supertype output, so inserting internal `Cast`s
//!   doesn't shift the projection output type. We keep the schema
//!   as-is.

use std::collections::{HashMap, HashSet};
use std::num::{IntErrorKind, ParseIntError};

use arneb_common::error::{DataErrorKind, PlanError};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, CHAR_MAX_LENGTH};
use arneb_sql_parser::ast;

use super::coercion_matrix::{common_supertype, lookup_cast, CoercionSite, Safety};
use super::json;
use super::timestamp_units::{
    compare_with_literal, differ_in_unit, literal_in_unit_of, literal_value,
};
use super::{
    decimal_arithmetic_operands, is_boolean_result_op, is_literal_like, plan_expr_type,
    AnalysisPass, AnalyzerContext, SqlDialect,
};
use crate::plan::{JoinCondition, LogicalPlan, PlanExpr, SortExpr};

/// The type-coercion pass. Construct with [`TypeCoercion::new`] and
/// insert into an [`super::Analyzer`] pipeline.
#[derive(Debug, Default)]
pub struct TypeCoercion;

impl TypeCoercion {
    /// Construct a new coercion pass. There is no per-instance state
    /// today; `Default` is equivalent.
    pub fn new() -> Self {
        Self
    }
}

// Casts can convert an input of a different type. Keep their hints separate
// until comparisons and arithmetic have established the required input types.
pub(super) struct CoercionContext<'a> {
    dialect: SqlDialect,
    param_types: &'a mut HashMap<usize, DataType>,
    cast_hints: HashMap<usize, DataType>,
    numeric_defaults: HashSet<usize>,
    linked_params: HashMap<usize, Vec<usize>>,
}

impl CoercionContext<'_> {
    fn link_parameters(&mut self, left: usize, right: usize) {
        if left != right {
            self.linked_params.entry(left).or_default().push(right);
            self.linked_params.entry(right).or_default().push(left);
        }
    }

    // In `$1 IN ($2) AND $1 = 1` the type constraint can appear after
    // the link. Visit each connected group once after collecting hints.
    fn infer_linked_parameter_types(&mut self) {
        let mut visited = HashSet::new();
        let mut group = Vec::new();

        for &start in self.linked_params.keys() {
            if !visited.insert(start) {
                continue;
            }

            group.clear();
            group.push(start);
            let mut cursor = 0;

            while let Some(&index) = group.get(cursor) {
                for &neighbor in &self.linked_params[&index] {
                    if visited.insert(neighbor) {
                        group.push(neighbor);
                    }
                }

                cursor += 1;
            }

            let types: Vec<_> = group
                .iter()
                .filter_map(|index: &usize| self.param_types.get(index).cloned())
                .collect();

            match super::variadic_supertype(&types) {
                Some(DataType::Null) => {
                    if group
                        .iter()
                        .any(|i: &usize| self.numeric_defaults.contains(i))
                    {
                        self.numeric_defaults.extend(group.iter().copied());
                    }
                }
                Some(ty) => {
                    for &index in &group {
                        self.param_types.entry(index).or_insert_with(|| ty.clone());
                    }
                }
                None => continue,
            }
        }
    }
}

impl AnalysisPass for TypeCoercion {
    fn name(&self) -> &'static str {
        "TypeCoercion"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        ctx: &mut AnalyzerContext,
    ) -> Result<LogicalPlan, PlanError> {
        let mut coercion = CoercionContext {
            dialect: ctx.dialect,
            param_types: &mut ctx.param_types,
            cast_hints: HashMap::new(),
            numeric_defaults: HashSet::new(),
            linked_params: HashMap::new(),
        };

        let plan = analyze_plan(plan, &mut coercion)?;
        super::map_keys::check(&plan)?;

        for (index, hint) in coercion.cast_hints.drain() {
            coercion.param_types.entry(index).or_insert(hint);
        }

        coercion.infer_linked_parameter_types();

        for index in coercion.numeric_defaults {
            ctx.param_types.entry(index).or_insert_with(|| {
                ctx.defaulted_params.insert(index);

                // pgwire NUMERIC carries its own scale at Bind time.
                if ctx.dialect == SqlDialect::Trino {
                    DataType::Int64
                } else {
                    DataType::Decimal128 {
                        precision: 38,
                        scale: 0,
                    }
                }
            });
        }

        Ok(default_unresolved_parameters(plan, ctx))
    }
}

// ---------------------------------------------------------------------------
// Plan walker
// ---------------------------------------------------------------------------

fn analyze_plan(
    plan: LogicalPlan,
    ctx: &mut CoercionContext<'_>,
) -> Result<LogicalPlan, PlanError> {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let input = analyze_plan(*input, ctx)?;
            let schema = input.schema();
            let predicate = coerce_expr(predicate, &schema, ctx)?;
            Ok(LogicalPlan::Filter {
                input: Box::new(input),
                predicate,
            })
        }
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();

            let exprs = exprs
                .into_iter()
                .enumerate()
                .map(|(i, expr): (usize, PlanExpr)| {
                    // Set operations can supply the type of a bare parameter.
                    if let Some(index) = untyped_parameter_index(&expr) {
                        let ty = &schema[i].data_type;

                        if *ty != DataType::Null {
                            record_parameter(index, ty, None, ctx)?;
                        }
                    }

                    coerce_expr(expr, &input_schema, ctx)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::Projection {
                input: Box::new(input),
                exprs,
                schema,
            })
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();
            let group_by = group_by
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let aggr_exprs = aggr_exprs
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::Aggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();
            let group_by = group_by
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let aggr_exprs = aggr_exprs
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::RollupAggregate {
                input: Box::new(input),
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();
            let group_by = group_by
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let aggr_exprs = aggr_exprs
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::PartialAggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();
            let group_by = group_by
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let aggr_exprs = aggr_exprs
                .into_iter()
                .map(|e| coerce_expr(e, &input_schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::FinalAggregate {
                input: Box::new(input),
                group_by,
                aggr_exprs,
                schema,
            })
        }
        LogicalPlan::Sort { input, order_by } => {
            let input = analyze_plan(*input, ctx)?;
            let input_schema = input.schema();
            let order_by = order_by
                .into_iter()
                .map(|s| {
                    let expr = coerce_expr(s.expr, &input_schema, ctx)?;
                    json::check_ordered([&expr], &input_schema, None)?;
                    Ok::<_, PlanError>(SortExpr {
                        expr,
                        asc: s.asc,
                        nulls_first: s.nulls_first,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::Sort {
                input: Box::new(input),
                order_by,
            })
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => Ok(LogicalPlan::Limit {
            input: Box::new(analyze_plan(*input, ctx)?),
            limit,
            offset,
        }),
        LogicalPlan::Explain { input, analyze } => Ok(LogicalPlan::Explain {
            input: Box::new(analyze_plan(*input, ctx)?),
            analyze,
        }),
        LogicalPlan::Distinct { input } => Ok(LogicalPlan::Distinct {
            input: Box::new(analyze_plan(*input, ctx)?),
        }),
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let left = analyze_plan(*left, ctx)?;
            let right = analyze_plan(*right, ctx)?;
            let mut combined = left.schema();
            combined.extend(right.schema());
            let condition = match condition {
                JoinCondition::On(expr) => JoinCondition::On(coerce_expr(expr, &combined, ctx)?),
                JoinCondition::None => JoinCondition::None,
            };
            Ok(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type,
                condition,
                dynamic_filter_ids: Vec::new(),
            })
        }
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let left = analyze_plan(*left, ctx)?;
            let right = analyze_plan(*right, ctx)?;
            let (left_key, right_key, residual) =
                coerce_semi_join_condition(&left, &right, left_key, right_key, residual, ctx)?;
            Ok(LogicalPlan::SemiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids: Vec::new(),
            })
        }
        LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            let left = analyze_plan(*left, ctx)?;
            let right = analyze_plan(*right, ctx)?;
            let (left_key, right_key, residual) =
                coerce_semi_join_condition(&left, &right, left_key, right_key, residual, ctx)?;
            Ok(LogicalPlan::AntiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key,
                right_key,
                residual,
                probe_side_filter_ids: Vec::new(),
            })
        }
        LogicalPlan::ScalarSubquery { subplan } => Ok(LogicalPlan::ScalarSubquery {
            subplan: Box::new(analyze_plan(*subplan, ctx)?),
        }),
        LogicalPlan::UnionAll { inputs } => {
            let inputs = inputs
                .into_iter()
                .map(|p| analyze_plan(p, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(LogicalPlan::UnionAll {
                inputs: align_set_op_branches(inputs)?,
            })
        }
        LogicalPlan::Intersect { left, right } => {
            let left = analyze_plan(*left, ctx)?;
            let right = analyze_plan(*right, ctx)?;
            let aligned = align_set_op_branches(vec![left, right])?;
            let mut it = aligned.into_iter();
            let left = it.next().expect("two inputs");
            let right = it.next().expect("two inputs");
            Ok(LogicalPlan::Intersect {
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        LogicalPlan::Except { left, right } => {
            let left = analyze_plan(*left, ctx)?;
            let right = analyze_plan(*right, ctx)?;
            let aligned = align_set_op_branches(vec![left, right])?;
            let mut it = aligned.into_iter();
            let left = it.next().expect("two inputs");
            let right = it.next().expect("two inputs");
            Ok(LogicalPlan::Except {
                left: Box::new(left),
                right: Box::new(right),
            })
        }
        LogicalPlan::CreateTableAsSelect { name, source } => Ok(LogicalPlan::CreateTableAsSelect {
            name,
            source: Box::new(analyze_plan(*source, ctx)?),
        }),
        LogicalPlan::InsertInto {
            table,
            planned,
            source,
        } => Ok(LogicalPlan::InsertInto {
            table,
            planned,
            source: Box::new(analyze_plan(*source, ctx)?),
        }),
        LogicalPlan::CreateView { name, view, plan } => Ok(LogicalPlan::CreateView {
            name,
            view,
            plan: Box::new(analyze_plan(*plan, ctx)?),
        }),
        LogicalPlan::ProjectSet {
            input,
            srfs,
            schema,
        } => analyze_project_set(*input, srfs, schema, ctx),
        LogicalPlan::Window { input, functions } => analyze_window(*input, functions, ctx),
        LogicalPlan::AssignUniqueId { input, id_column } => Ok(LogicalPlan::AssignUniqueId {
            input: Box::new(analyze_plan(*input, ctx)?),
            id_column,
        }),
        LogicalPlan::DeleteFrom {
            table,
            predicate,
            keep,
        } => Ok(LogicalPlan::DeleteFrom {
            table,
            predicate,
            keep: keep
                .map(|p: Box<LogicalPlan>| analyze_plan(*p, ctx).map(Box::new))
                .transpose()?,
        }),
        // Leaf / opaque nodes: no expressions to walk.
        leaf @ (LogicalPlan::TableScan { .. }
        | LogicalPlan::ExchangeNode { .. }
        | LogicalPlan::CreateTable { .. }
        | LogicalPlan::DropTable { .. }
        | LogicalPlan::DropView { .. }
        | LogicalPlan::EmptyRelation { .. }
        | LogicalPlan::OneRow) => Ok(leaf),
    }
}

/// Coerces the keys and the residual of a semi or anti join. The operator
/// compares the keys by typed value, so they get the types of the operands of
/// `left_key = right_key`, or the type mismatch of that comparison. Each key
/// reads the columns of its own input: the right one is moved to the joined
/// layout for the comparison, and back.
///
/// Out of line so the recursive `analyze_plan` frame stays small.
#[inline(never)]
fn coerce_semi_join_condition(
    left: &LogicalPlan,
    right: &LogicalPlan,
    left_key: PlanExpr,
    right_key: PlanExpr,
    residual: Option<PlanExpr>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(PlanExpr, PlanExpr, Option<PlanExpr>), PlanError> {
    let mut schema = left.schema();
    let left_width = schema.len();
    let left_key = coerce_expr(left_key, &schema, ctx)?;
    let right_schema = right.schema();
    let right_key = coerce_expr(right_key, &right_schema, ctx)?;
    schema.extend(right_schema);

    let location = left_key
        .best_span()
        .or_else(|| right_key.best_span())
        .map(|s| s.start);
    let right_key = move_columns(right_key, &|index| index + left_width);
    let left_key = literal_in_unit_of(&right_key, left_key, &schema);
    let equal = ast::BinaryOp::Eq;
    let (left_key, right_key) =
        match compare_with_literal(&left_key, equal, &right_key, None, &schema) {
            // `literal IN (SELECT ts ...)`, and no `ts` can equal the
            // literal: the comparison itself, false or NULL, is the key.
            Some(comparison) if is_literal_like(&left_key) => {
                let holds = PlanExpr::Literal {
                    value: ScalarValue::Boolean(true),
                    span: None,
                };
                (holds, comparison)
            }
            _ => unify_binary_operands(left_key, right_key, &equal, &schema, location, ctx)?,
        };
    let right_key = move_columns(right_key, &|index| index - left_width);
    let residual = residual.map(|r| coerce_expr(r, &schema, ctx)).transpose()?;
    let left_key = json::comparable(left_key, &left.schema());
    let right_key = json::comparable(right_key, &right.schema());
    Ok((left_key, right_key, residual))
}

/// `expr` with every column reference moved to `to(index)`.
fn move_columns(expr: PlanExpr, to: &dyn Fn(usize) -> usize) -> PlanExpr {
    walk_expr(expr, &mut |expr| match expr {
        PlanExpr::Column { index, name, span } => PlanExpr::Column {
            index: to(index),
            name,
            span,
        },
        other => other,
    })
}

/// Out of line so the recursive `analyze_plan` frame stays small.
#[inline(never)]
fn analyze_project_set(
    input: LogicalPlan,
    srfs: Vec<(crate::plan::SrfKind, PlanExpr)>,
    schema: Vec<ColumnInfo>,
    ctx: &mut CoercionContext<'_>,
) -> Result<LogicalPlan, PlanError> {
    let input = analyze_plan(input, ctx)?;
    let input_schema = input.schema();
    let srfs = srfs
        .into_iter()
        .map(|(kind, e)| Ok((kind, coerce_expr(e, &input_schema, ctx)?)))
        .collect::<Result<Vec<_>, PlanError>>()?;
    Ok(LogicalPlan::rebuild_project_set(
        Box::new(input),
        srfs,
        schema,
    ))
}

/// Every expression of a window call is coerced. The Sort that the planner
/// puts below the window has the same keys, and gets the same casts. Out of
/// line so the recursive `analyze_plan` frame stays small.
#[inline(never)]
fn analyze_window(
    input: LogicalPlan,
    mut functions: Vec<crate::plan::WindowFunctionDef>,
    ctx: &mut CoercionContext<'_>,
) -> Result<LogicalPlan, PlanError> {
    let input = analyze_plan(input, ctx)?;
    let input_schema = input.schema();
    for function in &mut functions {
        for expr in function
            .args
            .iter_mut()
            .chain(&mut function.partition_by)
            .chain(function.order_by.iter_mut().map(|sort| &mut sort.expr))
        {
            *expr = coerce_expr(expr.clone(), &input_schema, ctx)?;
        }
        json::check_ordered(
            function.order_by.iter().map(|sort| &sort.expr),
            &input_schema,
            None,
        )?;
        json::check_function(&function.name, &function.args, &input_schema, None)?;
        let keys = function.args.len() - function.arg_order.len();
        json::check_ordered(&function.args[keys..], &input_schema, None)?;
        let args = std::mem::take(&mut function.args);
        (function.name, function.args) = json::function_call(
            std::mem::take(&mut function.name),
            args,
            function.distinct,
            &input_schema,
        );
        coerce_navigation_args(function, &input_schema, ctx)?;
    }
    Ok(LogicalPlan::Window {
        input: Box::new(input),
        functions,
    })
}

/// The bucket count of NTILE, the position of NTH_VALUE and the offset of LAG
/// / LEAD are BIGINT, and the default of LAG / LEAD is unified with the value like two arms of a CASE.
fn coerce_navigation_args(
    function: &mut crate::plan::WindowFunctionDef,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<(), PlanError> {
    let args = std::mem::take(&mut function.args);
    let mut args = args.into_iter();
    match function.name.as_str() {
        "NTILE" => {
            for buckets in args {
                let buckets = record_and_annotate_parameter(buckets, &DataType::Int64, None, ctx)?;
                function.args.push(buckets);
            }
        }
        "NTH_VALUE" => {
            function.args.extend(args.next());
            for position in args {
                let position =
                    record_and_annotate_parameter(position, &DataType::Int64, None, ctx)?;
                function.args.push(position);
            }
        }
        "LAG" | "LEAD" => {
            let value = args.next();
            let offset = args
                .next()
                .map(|o| record_and_annotate_parameter(o, &DataType::Int64, None, ctx))
                .transpose()?;
            let (value, default) = match (value, args.next()) {
                (Some(value), Some(default)) => {
                    let default = match plan_expr_type(&value, schema) {
                        Some(ty) => record_and_annotate_parameter(default, &ty, None, ctx)?,
                        None => default,
                    };
                    let PlanExpr::CaseExpr {
                        operand,
                        when_clauses,
                        else_result,
                        ..
                    } = super::lag_case(value, default)
                    else {
                        unreachable!("lag_case returns a CASE");
                    };
                    let (_, arms, default) =
                        unify_case(operand, when_clauses, else_result, schema, None)?;
                    let value = arms.into_iter().next().map(|(_, value)| value);
                    (value, default.map(|d| *d))
                }
                other => other,
            };
            function
                .args
                .extend(value.into_iter().chain(offset).chain(default));
        }
        _ => function.args.extend(args),
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Expression walker
// ---------------------------------------------------------------------------

/// Out-of-line so the recursive `coerce_expr` frame stays small.
#[inline(never)]
fn coerce_order_by(
    order_by: Option<Box<Vec<crate::plan::SortExpr>>>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<Option<Box<Vec<crate::plan::SortExpr>>>, PlanError> {
    let Some(v) = order_by else { return Ok(None) };
    let mut out = Vec::with_capacity(v.len());
    for s in *v {
        let expr = coerce_expr(s.expr, schema, ctx)?;
        json::check_ordered([&expr], schema, None)?;
        out.push(crate::plan::SortExpr { expr, ..s });
    }
    Ok(Some(Box::new(out)))
}

/// `mod(a, b)` is `a % b`, so its arguments take the types of that
/// operator's operands. Any other number of arguments is left for the
/// function to reject. Out of line so the recursive `coerce_expr` frame
/// stays small.
#[inline(never)]
fn coerce_mod_args(
    args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<Vec<PlanExpr>, PlanError> {
    match <[PlanExpr; 2]>::try_from(args) {
        Ok([left, right]) => {
            let op = ast::BinaryOp::Modulo;
            let (left, right) = unify_binary_operands(left, right, &op, schema, location, ctx)?;
            Ok(vec![left, right])
        }
        Err(args) => Ok(args),
    }
}

/// `__is_distinct_from(a, b)`, planned for `a IS [NOT] DISTINCT FROM b`,
/// compares what `a = b` compares. Out of line as [`coerce_mod_args`].
#[inline(never)]
fn coerce_distinct_from_args(
    args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<Vec<PlanExpr>, PlanError> {
    match <[PlanExpr; 2]>::try_from(args) {
        Ok([left, right]) => {
            let op = ast::BinaryOp::Eq;
            let (left, right) = json::comparison_operands(left, &op, right, schema, location)?;
            let (left, right) = unify_binary_operands(left, right, &op, schema, location, ctx)?;
            Ok(vec![left, right])
        }
        Err(args) => Ok(args),
    }
}

fn coerce_expr(
    expr: PlanExpr,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    // Post-order: coerce children first so their types are already
    // aligned when the parent decides its own supertype.
    match expr {
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => {
            let left = coerce_expr(*left, schema, ctx)?;
            let right = coerce_expr(*right, schema, ctx)?;
            coerce_binary(left, op, right, span, schema, ctx)
        }
        PlanExpr::UnaryOp { op, expr, span } => {
            let expr = coerce_expr(*expr, schema, ctx)?;

            if matches!(op, ast::UnaryOp::Plus | ast::UnaryOp::Minus) {
                ctx.numeric_defaults.extend(untyped_parameter_index(&expr));
            }

            Ok(PlanExpr::UnaryOp {
                op,
                expr: Box::new(expr),
                span,
            })
        }
        PlanExpr::IsNull { expr, span } => Ok(PlanExpr::IsNull {
            expr: Box::new(coerce_expr(*expr, schema, ctx)?),
            span,
        }),
        PlanExpr::IsNotNull { expr, span } => Ok(PlanExpr::IsNotNull {
            expr: Box::new(coerce_expr(*expr, schema, ctx)?),
            span,
        }),
        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => {
            let expr = coerce_expr(*expr, schema, ctx)?;
            let low = coerce_expr(*low, schema, ctx)?;
            let high = coerce_expr(*high, schema, ctx)?;

            infer_parameter_types([&expr, &low, &high].into_iter(), schema, span, ctx)?;

            coerce_between(expr, negated, low, high, span, schema, ctx)
        }
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => {
            let expr = coerce_expr(*expr, schema, ctx)?;
            let list = list
                .into_iter()
                .map(|e| coerce_expr(e, schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;

            infer_parameter_types(std::iter::once(&expr).chain(&list), schema, span, ctx)?;

            coerce_in_list(expr, list, negated, span, schema, ctx)
        }
        PlanExpr::Array { elements, span, .. } => {
            let elements = elements
                .into_iter()
                .map(|e| coerce_expr(e, schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;

            unify_array(elements, schema, span, ctx)
        }
        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => coerce_array_contains(*expr, *array, negated, span, schema, ctx),
        PlanExpr::ArrayElement(pair) => coerce_array_element(pair, schema, ctx),
        PlanExpr::GetField(pair) => coerce_get_field(pair, schema, ctx),
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => {
            let operand = match operand {
                Some(o) => Some(Box::new(coerce_expr(*o, schema, ctx)?)),
                None => None,
            };
            let when_clauses = when_clauses
                .into_iter()
                .map(|(cond, result)| {
                    Ok::<_, PlanError>((
                        coerce_expr(cond, schema, ctx)?,
                        coerce_expr(result, schema, ctx)?,
                    ))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let else_result = match else_result {
                Some(e) => Some(Box::new(coerce_expr(*e, schema, ctx)?)),
                None => None,
            };

            if let Some(value) = operand.as_deref() {
                infer_parameter_types(
                    std::iter::once(value)
                        .chain(when_clauses.iter().map(|(c, _): &(PlanExpr, PlanExpr)| c)),
                    schema,
                    span,
                    ctx,
                )?;
            }

            infer_parameter_types(
                when_clauses
                    .iter()
                    .map(|(_, r): &(PlanExpr, PlanExpr)| r)
                    .chain(else_result.as_deref()),
                schema,
                span,
                ctx,
            )?;

            let (operand, when_clauses) =
                compare_case_timestamps(operand, when_clauses, schema, ctx)?;
            let (operand, when_clauses, else_result) = unify_case(
                operand,
                when_clauses,
                else_result,
                schema,
                span.map(|s| s.start),
            )?;
            let (operand, when_clauses) = json::case_operands(operand, when_clauses, schema);
            Ok(PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                span,
            })
        }
        PlanExpr::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => {
            // Coerce children but do not unify argument types against
            // a signature — see the module-level note.
            let mut args = args
                .into_iter()
                .map(|a| coerce_expr(a, schema, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            // The length and the bytes of a CHAR(n) value count its blank padding.
            if (name.eq_ignore_ascii_case("length") || name.eq_ignore_ascii_case("to_utf8"))
                && args.len() == 1
            {
                let arg = args.pop().expect("one argument");
                args.push(pad_char_operand(arg, schema));
            }
            if (name.eq_ignore_ascii_case("substr") || name.eq_ignore_ascii_case("substring"))
                && (args.len() == 2 || args.len() == 3)
            {
                let arg = args.remove(0);
                args.insert(0, pad_char_operand(arg, schema));
            }

            if name.eq_ignore_ascii_case("greatest") || name.eq_ignore_ascii_case("least") {
                infer_parameter_types(args.iter(), schema, span, ctx)?;
            }

            if name.eq_ignore_ascii_case("mod") {
                args = coerce_mod_args(args, schema, span.map(|s| s.start), ctx)?;
            }

            if name.eq_ignore_ascii_case("__is_distinct_from") {
                args = coerce_distinct_from_args(args, schema, span.map(|s| s.start), ctx)?;
            }

            if name.eq_ignore_ascii_case("typeof") {
                return type_name(args, schema, span);
            }

            if name.eq_ignore_ascii_case("to_hex")
                || name.eq_ignore_ascii_case("to_base64")
                || name.eq_ignore_ascii_case("from_utf8")
            {
                args = varbinary_arg(&name, args, schema, span, ctx)?;
            }

            if name.eq_ignore_ascii_case("round")
                && args.get(1).and_then(untyped_parameter_index).is_some()
            {
                args[1] = record_and_annotate_parameter(
                    args[1].clone(),
                    &DataType::Int64,
                    span.map(|s: arneb_sql_parser::Span| s.start),
                    ctx,
                )?;
            }

            args = super::array_functions::coerce_arguments(&name, args, schema, span, ctx)?;

            let order_by = coerce_order_by(order_by, schema, ctx)?;
            json::check_function(&name, &args, schema, span)?;
            let (name, args) = json::function_call(name, args, distinct, schema);
            Ok(PlanExpr::Function {
                order_by,
                name,
                args,
                distinct,
                span,
            })
        }
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => {
            let expr = coerce_expr(*expr, schema, ctx)?;

            // A direct cast can supply a missing input type. Further casts of
            // the same parameter convert that input to their own target types.
            let parameter = untyped_parameter_index(&expr).filter(|_| data_type != DataType::Json);
            if let Some(index) = parameter {
                ctx.cast_hints
                    .entry(index)
                    .or_insert_with(|| data_type.cast_result_type());
            }
            if plan_expr_type(&expr, schema) == Some(DataType::Json) {
                return json::cast_from_json(expr, data_type, span);
            }
            if data_type == DataType::Json {
                return super::array_functions::cast_to_json(expr, schema, span);
            }

            Ok(PlanExpr::Cast {
                expr: Box::new(expr),
                data_type,
                span,
            })
        }
        PlanExpr::ScalarSubquery { subplan, span } => Ok(PlanExpr::ScalarSubquery {
            // Recurse: the subquery's inner plan (aggregates,
            // projections, etc.) needs the same coercion treatment
            // as the outer plan.
            subplan: Box::new(analyze_plan(*subplan, ctx)?),
            span,
        }),
        PlanExpr::Column { .. }
        | PlanExpr::Literal { .. }
        | PlanExpr::Parameter { .. }
        | PlanExpr::Wildcard => Ok(expr),
    }
}

// ---------------------------------------------------------------------------
// Site-specific unification
// ---------------------------------------------------------------------------

/// `left op right` over coerced operands. Out of line, as the functions
/// below, so the recursive `coerce_expr` frame stays small.
#[inline(never)]
fn coerce_binary(
    left: PlanExpr,
    op: ast::BinaryOp,
    right: PlanExpr,
    span: Option<arneb_sql_parser::Span>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    if let Some(comparison) = compare_with_literal(&left, op, &right, span, schema) {
        return Ok(comparison);
    }
    let location = span.map(|s| s.start);
    let (left, right) = json::comparison_operands(left, &op, right, schema, location)?;
    let (left, right) = unify_binary_operands(left, right, &op, schema, location, ctx)?;
    Ok(PlanExpr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
        span,
    })
}

/// `expr [NOT] BETWEEN low AND high` over coerced operands. Timestamps of
/// different units are compared one bound at a time: a literal that has no
/// exact value in the unit of `expr` needs its own operator.
#[inline(never)]
fn coerce_between(
    expr: PlanExpr,
    negated: bool,
    low: PlanExpr,
    high: PlanExpr,
    span: Option<arneb_sql_parser::Span>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    json::check_ordered([&expr, &low, &high], schema, span)?;
    let low = literal_in_unit_of(&expr, low, schema);
    let high = literal_in_unit_of(&expr, high, schema);
    if differ_in_unit(&expr, &low, schema) || differ_in_unit(&expr, &high, schema) {
        use ast::BinaryOp::{And, Gt, GtEq, Lt, LtEq, Or};
        let (above, both, below) = if negated {
            (Lt, Or, Gt)
        } else {
            (GtEq, And, LtEq)
        };
        return Ok(PlanExpr::BinaryOp {
            left: Box::new(coerce_binary(expr.clone(), above, low, span, schema, ctx)?),
            op: both,
            right: Box::new(coerce_binary(expr, below, high, span, schema, ctx)?),
            span,
        });
    }
    let (expr, low, high) = unify_between(expr, low, high, schema, span.map(|s| s.start))?;
    Ok(PlanExpr::Between {
        expr: Box::new(expr),
        negated,
        low: Box::new(low),
        high: Box::new(high),
        span,
    })
}

/// `expr [NOT] IN (list)` over coerced operands. An item that is a timestamp
/// of another unit is compared on its own. A literal that no value of the
/// unit of `expr` equals is left out, unless there is nothing else.
#[inline(never)]
fn coerce_in_list(
    expr: PlanExpr,
    list: Vec<PlanExpr>,
    negated: bool,
    span: Option<arneb_sql_parser::Span>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let (equal, either) = if negated {
        (ast::BinaryOp::NotEq, ast::BinaryOp::And)
    } else {
        (ast::BinaryOp::Eq, ast::BinaryOp::Or)
    };
    let mut same_unit = Vec::with_capacity(list.len());
    let mut comparisons = Vec::new();
    let mut equals_none = None;
    for item in list {
        let item = literal_in_unit_of(&expr, item, schema);
        match compare_with_literal(&expr, equal, &item, span, schema) {
            Some(comparison) if !is_literal_like(&expr) => equals_none = Some(comparison),
            Some(comparison) => comparisons.push(comparison),
            None if differ_in_unit(&expr, &item, schema) => {
                comparisons.push(coerce_binary(expr.clone(), equal, item, span, schema, ctx)?);
            }
            None => same_unit.push(item),
        }
    }
    if same_unit.is_empty() && comparisons.is_empty() {
        if let Some(comparison) = equals_none {
            return Ok(comparison);
        }
    }
    if !same_unit.is_empty() || comparisons.is_empty() {
        let (expr, list) = unify_in_list(expr, same_unit, schema, span.map(|s| s.start))?;
        let list = list
            .into_iter()
            .map(|item| json::comparable(item, schema))
            .collect();
        let expr = json::comparable(expr, schema);
        comparisons.push(PlanExpr::InList {
            expr: Box::new(expr),
            list,
            negated,
            span,
        });
    }
    let mut comparisons = comparisons.into_iter();
    let first = comparisons.next().expect("the list or a comparison");
    Ok(
        comparisons.fold(first, |all, comparison| PlanExpr::BinaryOp {
            left: Box::new(all),
            op: either,
            right: Box::new(comparison),
            span,
        }),
    )
}

/// The operand and the WHEN clauses of a CASE. `CASE ts WHEN x` becomes
/// `CASE WHEN ts = x` when `ts` and some `x` are timestamps of different
/// units.
#[inline(never)]
#[allow(clippy::type_complexity)]
fn compare_case_timestamps(
    operand: Option<Box<PlanExpr>>,
    when_clauses: Vec<(PlanExpr, PlanExpr)>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<(Option<Box<PlanExpr>>, Vec<(PlanExpr, PlanExpr)>), PlanError> {
    let Some(operand) = operand else {
        return Ok((None, when_clauses));
    };
    let when_clauses: Vec<_> = when_clauses
        .into_iter()
        .map(|(value, result)| (literal_in_unit_of(&operand, value, schema), result))
        .collect();
    if !when_clauses
        .iter()
        .any(|(value, _)| differ_in_unit(&operand, value, schema))
    {
        return Ok((Some(operand), when_clauses));
    }
    let when_clauses = when_clauses
        .into_iter()
        .map(|(value, result)| {
            let equal = ast::BinaryOp::Eq;
            let condition = coerce_binary((*operand).clone(), equal, value, None, schema, ctx)?;
            Ok((condition, result))
        })
        .collect::<Result<Vec<_>, PlanError>>()?;
    Ok((None, when_clauses))
}

fn unify_binary_operands(
    left: PlanExpr,
    right: PlanExpr,
    op: &ast::BinaryOp,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(PlanExpr, PlanExpr), PlanError> {
    // Logical operators (AND/OR) require Boolean on each side but
    // don't need type unification — skip.
    if matches!(op, ast::BinaryOp::And | ast::BinaryOp::Or) {
        return Ok((left, right));
    }
    // LIKE / NOT LIKE require Utf8 on both sides; our parser produces
    // Utf8-shaped operands by construction, so no coercion is attempted.
    // A CHAR value is matched with its blank padding, as in Trino.
    if matches!(op, ast::BinaryOp::Like | ast::BinaryOp::NotLike) {
        return Ok((pad_char_operand(left, schema), right));
    }

    // Parameter-type inference: if one side is an unbound `$n` and
    // the other has a known type, record the inference in `ctx` and
    // materialise the `type_hint` on the Parameter node itself so
    // subsequent passes and diagnostics see the resolved type.
    let (left, right) = infer_parameter_pair(left, right, op, schema, location, ctx)?;

    let lt = match plan_expr_type(&left, schema) {
        Some(t) => t,
        None => return Ok((left, right)),
    };
    let rt = match plan_expr_type(&right, schema) {
        Some(t) => t,
        None => return Ok((left, right)),
    };
    if lt == rt {
        return Ok((left, right));
    }

    // An untyped string literal against a numeric operand takes that
    // operand's type (`bigint_col = '0'`), as in PostgreSQL; against a
    // boolean one (`bool_col = 'f'`) only in the PostgreSQL dialect, as
    // Trino rejects it. Literals only: a string column against a numeric
    // one still mismatches.
    let booleans = ctx.dialect == SqlDialect::PostgreSql;
    if let Some(left) = resolve_string_literal(&left, &rt, booleans, location)? {
        return unify_binary_operands(left, right, op, schema, location, ctx);
    }
    if let Some(right) = resolve_string_literal(&right, &lt, booleans, location)? {
        return unify_binary_operands(left, right, op, schema, location, ctx);
    }

    // Date ± integer-days arithmetic: SQL semantics yields a Date
    // shifted by N days. We keep the operands at their declared
    // types (Date32 and Int32 / Int64) so the executor calls Arrow's
    // typed sub/add kernel which handles Date32 + Int → Date32
    // directly. The TPC-H reference uses this in queries like Q01
    // (`l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY`) — our
    // sql-parser `convert_interval` folds the INTERVAL to an Int32
    // literal, so the analyzer just needs to permit the mixed-type
    // arithmetic. Only addition and subtraction are accepted; Date *
    // Int / Date / Int / Date < Int etc. continue to fall through to
    // the regular supertype-unification path (which will reject them).
    let date_and_int = matches!(
        (lt.clone(), rt.clone()),
        (DataType::Date32, DataType::Int32)
            | (DataType::Date32, DataType::Int64)
            | (DataType::Int32, DataType::Date32)
            | (DataType::Int64, DataType::Date32)
    );
    if date_and_int && matches!(op, ast::BinaryOp::Plus | ast::BinaryOp::Minus) {
        return Ok((left, right));
    }

    // DATE compared with TIMESTAMP compares as TIMESTAMP (midnight), as
    // in PostgreSQL and Trino: `d >= date_trunc('year', now())`.
    let comparison = matches!(
        op,
        ast::BinaryOp::Eq
            | ast::BinaryOp::NotEq
            | ast::BinaryOp::Lt
            | ast::BinaryOp::LtEq
            | ast::BinaryOp::Gt
            | ast::BinaryOp::GtEq
    );
    if comparison {
        let to_timestamp = |expr: PlanExpr, ts: &DataType| PlanExpr::Cast {
            expr: Box::new(expr),
            data_type: ts.clone(),
            span: None,
        };
        match (&lt, &rt) {
            (DataType::Date32, DataType::Timestamp { .. }) => {
                return Ok((to_timestamp(left, &rt), right));
            }
            (DataType::Timestamp { .. }, DataType::Date32) => {
                return Ok((left, to_timestamp(right, &lt)));
            }
            _ => {}
        }
    }
    // The matrix's DATE → TIMESTAMP widening serves comparisons, BETWEEN,
    // IN, CASE and set operations. Arithmetic between the two
    // (`timestamp - date`, `date + timestamp`) stays unsupported.
    if !comparison
        && matches!(
            (&lt, &rt),
            (DataType::Date32, DataType::Timestamp { .. })
                | (DataType::Timestamp { .. }, DataType::Date32)
        )
    {
        let name = |t: &DataType| match t {
            DataType::Date32 => "date",
            _ => "timestamp",
        };
        return Err(PlanError::UnsupportedExpression {
            message: format!("operator does not exist: {} {op} {}", name(&lt), name(&rt)),
            location,
        });
    }

    // Decimal arithmetic: operands keep their own precision/scale (an
    // integer side becomes DECIMAL(10|19, 0)); the executor computes the
    // Trino result type from them, so no common supertype is forced.
    if !is_boolean_result_op(op) {
        if let Some(((lp, ls), (rp, rs))) = decimal_arithmetic_operands(&left, &lt, &right, &rt) {
            let ld = DataType::Decimal128 {
                precision: lp,
                scale: ls,
            };
            let rd = DataType::Decimal128 {
                precision: rp,
                scale: rs,
            };
            let (l_lit, r_lit) = (is_literal_like(&left), is_literal_like(&right));
            return Ok((
                maybe_cast(left, &lt, &ld, l_lit, location)?,
                maybe_cast(right, &rt, &rd, r_lit, location)?,
            ));
        }
    }

    let site = CoercionSite::Binary {
        left_is_literal: is_literal_like(&left),
        right_is_literal: is_literal_like(&right),
    };
    let supertype = common_supertype(&lt, &rt, site).ok_or_else(|| PlanError::TypeMismatch {
        expected: lt.clone(),
        found: rt.clone(),
        location,
    })?;
    Ok((
        maybe_cast(left, &lt, &supertype, site.left_is_literal(), location)?,
        maybe_cast(right, &rt, &supertype, site.right_is_literal(), location)?,
    ))
}

/// `expr` as a numeric literal when it is a string literal and `other` is
/// a numeric type, or as a boolean literal when `other` is `BOOLEAN` and
/// `booleans` is set (the PostgreSQL dialect); `None` when the rule does
/// not apply.
fn resolve_string_literal(
    expr: &PlanExpr,
    other: &DataType,
    booleans: bool,
    location: Option<arneb_common::error::Location>,
) -> Result<Option<PlanExpr>, PlanError> {
    let PlanExpr::Literal {
        value: ScalarValue::Utf8(text),
        span,
    } = expr
    else {
        return Ok(None);
    };
    if booleans && *other == DataType::Boolean {
        let value = parse_pg_bool(text).ok_or_else(|| PlanError::Data {
            kind: DataErrorKind::InvalidTextRepresentation,
            message: format!("invalid input syntax for type boolean: \"{text}\""),
            location,
        })?;
        return Ok(Some(PlanExpr::Literal {
            value: ScalarValue::Boolean(value),
            span: *span,
        }));
    }
    if !matches!(
        other,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
    ) {
        return Ok(None);
    }
    let value = coerce_string_literal_to_numeric(text, other).map_err(|e| match e {
        PlanError::Data { kind, message, .. } => PlanError::Data {
            kind,
            message,
            location,
        },
        e => e,
    })?;
    Ok(Some(PlanExpr::Literal { value, span: *span }))
}

/// PostgreSQL's boolean input: `t`/`true`, `y`/`yes`, `on`, `1` and
/// `f`/`false`, `n`/`no`, `off`, `0`, case-insensitive, with surrounding
/// blanks, and any unique prefix of the words (`tr`, `of`).
fn parse_pg_bool(lit: &str) -> Option<bool> {
    let v = lit.trim().to_ascii_lowercase();
    let prefix_of = |word: &str| !v.is_empty() && word.starts_with(v.as_str());
    match v.as_str() {
        "1" | "on" => Some(true),
        "0" => Some(false),
        _ if v.len() >= 2 && prefix_of("off") => Some(false),
        _ if prefix_of("true") || prefix_of("yes") => Some(true),
        _ if prefix_of("false") || prefix_of("no") => Some(false),
        _ => None,
    }
}

/// Parses the string literal `lit` as a value of the numeric type
/// `target`. Integer targets yield an `Int32` (SMALLINT / INTEGER) or
/// `Int64` literal and decimals a literal with the digits' own
/// precision and scale, so the usual unification then widens them.
/// Failures use PostgreSQL's `invalid input syntax for type <name>`.
fn coerce_string_literal_to_numeric(
    lit: &str,
    target: &DataType,
) -> Result<ScalarValue, PlanError> {
    let (name, bounds): (&str, Option<(i64, i64)>) = match target {
        DataType::Int8 | DataType::Int16 => ("smallint", Some((i16::MIN.into(), i16::MAX.into()))),
        DataType::Int32 => ("integer", Some((i32::MIN.into(), i32::MAX.into()))),
        DataType::Int64 => ("bigint", None),
        DataType::Decimal128 { .. } => ("numeric", None),
        _ => ("double precision", None),
    };
    let invalid = || PlanError::Data {
        kind: DataErrorKind::InvalidTextRepresentation,
        message: format!("invalid input syntax for type {name}: \"{lit}\""),
        location: None,
    };
    let out_of_range = || PlanError::Data {
        kind: DataErrorKind::NumericValueOutOfRange,
        message: format!("value \"{lit}\" is out of range for type {name}"),
        location: None,
    };
    let trimmed = lit.trim();
    match target {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            let n: i64 = trimmed.parse().map_err(|e: ParseIntError| match e.kind() {
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => out_of_range(),
                _ => invalid(),
            })?;
            if let Some((lo, hi)) = bounds {
                if n < lo || n > hi {
                    return Err(out_of_range());
                }
            }
            Ok(if *target == DataType::Int64 {
                ScalarValue::Int64(n)
            } else {
                ScalarValue::Int32(n as i32)
            })
        }
        DataType::Decimal128 { .. } => {
            let unsigned = trimmed.trim_start_matches(['+', '-']);
            let negative = trimmed.starts_with('-');
            if trimmed.len() - unsigned.len() > 1 {
                return Err(invalid());
            }
            let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
            let digits = format!("{int_part}{frac_part}");
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) || digits.len() > 38
            {
                return Err(invalid());
            }
            let magnitude: i128 = digits.parse().map_err(|_| invalid())?;
            Ok(ScalarValue::Decimal128 {
                value: if negative { -magnitude } else { magnitude },
                precision: digits.len().max(1) as u8,
                scale: frac_part.len() as i8,
            })
        }
        _ => {
            let n: f64 = trimmed.parse().map_err(|_| invalid())?;
            Ok(ScalarValue::Float64(n))
        }
    }
}

/// `expr` blank-padded to its declared length when it is a CHAR(n)
/// value (stored without trailing blanks), for the operations that see
/// the padding; any other expression is returned unchanged.
fn pad_char_operand(expr: PlanExpr, schema: &[ColumnInfo]) -> PlanExpr {
    let Some(DataType::Char(length)) = plan_expr_type(&expr, schema) else {
        return expr;
    };
    PlanExpr::Function {
        order_by: None,
        name: "rpad".to_string(),
        args: vec![
            expr,
            PlanExpr::Literal {
                value: ScalarValue::Int64(i64::from(length)),
                span: None,
            },
            PlanExpr::Literal {
                value: ScalarValue::Utf8(" ".to_string()),
                span: None,
            },
        ],
        distinct: false,
        span: None,
    }
}

fn unify_between(
    expr: PlanExpr,
    low: PlanExpr,
    high: PlanExpr,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
) -> Result<(PlanExpr, PlanExpr, PlanExpr), PlanError> {
    let et = match plan_expr_type(&expr, schema) {
        Some(t) => t,
        None => return Ok((expr, low, high)),
    };
    let lt = plan_expr_type(&low, schema);
    let ht = plan_expr_type(&high, schema);
    let mut target = et.clone();
    if let Some(lt) = &lt {
        target = bridge_supertype(&target, lt, &expr, &low, location)?;
    }
    if let Some(ht) = &ht {
        target = bridge_supertype(&target, ht, &expr, &high, location)?;
    }
    let expr_lit = is_literal_like(&expr);
    let low_lit = is_literal_like(&low);
    let high_lit = is_literal_like(&high);
    Ok((
        maybe_cast(expr, &et, &target, expr_lit, location)?,
        match lt {
            Some(lt) => maybe_cast(low, &lt, &target, low_lit, location)?,
            None => low,
        },
        match ht {
            Some(ht) => maybe_cast(high, &ht, &target, high_lit, location)?,
            None => high,
        },
    ))
}

fn unify_in_list(
    expr: PlanExpr,
    list: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
) -> Result<(PlanExpr, Vec<PlanExpr>), PlanError> {
    let et = match plan_expr_type(&expr, schema) {
        Some(t) => t,
        None => return Ok((expr, list)),
    };
    let mut target = et.clone();
    let list_types: Vec<Option<DataType>> =
        list.iter().map(|e| plan_expr_type(e, schema)).collect();
    for (e, mt) in list.iter().zip(&list_types) {
        if let Some(t) = mt {
            target = bridge_supertype(&target, t, &expr, e, location)?;
        }
    }
    let expr_lit = is_literal_like(&expr);
    let list = list
        .into_iter()
        .zip(list_types)
        .map(|(e, t)| match t {
            Some(t) => {
                let lit = is_literal_like(&e);
                maybe_cast(e, &t, &target, lit, location)
            }
            None => Ok(e),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((maybe_cast(expr, &et, &target, expr_lit, location)?, list))
}

/// `coerce_expr` for [`PlanExpr::ArrayContains`], out of line so the
/// recursive `coerce_expr` frame stays small.
#[inline(never)]
fn coerce_array_contains(
    expr: PlanExpr,
    array: PlanExpr,
    negated: bool,
    span: Option<arneb_sql_parser::Span>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let expr = coerce_expr(expr, schema, ctx)?;
    let array = coerce_expr(array, schema, ctx)?;
    // `ts = ANY (ARRAY[...])` is `ts IN (...)`, which compares timestamps of
    // different units.
    if let (Some(ts @ DataType::Timestamp { .. }), Some(DataType::List(element))) = (
        plan_expr_type(&expr, schema),
        plan_expr_type(&array, schema),
    ) {
        if *element != ts {
            let items = array_items(&array).unwrap_or_default();
            if items.iter().any(|item| differ_in_unit(&expr, item, schema)) {
                return coerce_in_list(expr, items, negated, span, schema, ctx);
            }
        }
    }
    // JSON is compared by value, so its elements have to be known here.
    let json_array = DataType::List(Box::new(DataType::Json));
    if plan_expr_type(&array, schema) == Some(json_array) {
        let Some(items) = array_items(&array) else {
            return Err(PlanError::UnsupportedExpression {
                message: "= ANY over an array of json that is not an ARRAY[...]".to_string(),
                location: span.map(|s| s.start),
            });
        };
        return coerce_in_list(expr, items, negated, span, schema, ctx);
    }
    let (expr, array) = unify_array_contains(expr, array, schema, span.map(|s| s.start), ctx)?;
    Ok(PlanExpr::ArrayContains {
        expr: Box::new(expr),
        array: Box::new(array),
        negated,
        span,
    })
}

/// The elements of an `ARRAY[...]` or of an array literal.
fn array_items(array: &PlanExpr) -> Option<Vec<PlanExpr>> {
    if let PlanExpr::Array { elements, .. } = array {
        return Some(elements.clone());
    }
    match literal_value(array)? {
        ScalarValue::List { values, .. } => Some(
            values
                .into_iter()
                .map(|value| PlanExpr::Literal {
                    value,
                    span: array.best_span(),
                })
                .collect(),
        ),
        _ => None,
    }
}

/// `coerce_expr` for [`PlanExpr::ArrayElement`]: the operand must be an
/// array (or an untyped NULL) and the index an integer, or the operand a map
/// and the index a key of it. Out of line so the
/// recursive `coerce_expr` frame stays small.
#[inline(never)]
#[allow(clippy::boxed_local)]
fn coerce_array_element(
    pair: Box<(PlanExpr, PlanExpr)>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let (array, index) = *pair;
    let array = coerce_expr(array, schema, ctx)?;
    let index = coerce_expr(index, schema, ctx)?;

    match plan_expr_type(&array, schema) {
        None | Some(DataType::Null) | Some(DataType::List(_)) => {}
        Some(DataType::Map(key, _)) => {
            let index = coerce_map_key(index, &key, schema, ctx)?;
            return Ok(PlanExpr::ArrayElement(Box::new((array, index))));
        }
        Some(t) => {
            return Err(PlanError::invalid_expression(format!(
                "cannot subscript type {t} because it is not an array or a map"
            )))
        }
    }
    if let Some(i) = untyped_parameter_index(&index) {
        record_parameter(i, &DataType::Int64, None, ctx)?;
    }
    match plan_expr_type(&index, schema) {
        None
        | Some(DataType::Null)
        | Some(DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64) => {}
        Some(t) => {
            return Err(PlanError::invalid_expression(format!(
                "array subscript must have type integer, not {t}"
            )))
        }
    }
    Ok(PlanExpr::ArrayElement(Box::new((array, index))))
}

/// The subscript of a map with keys of type `key`, in the common type of the
/// two: `m[3000000000]` on a map with INTEGER keys has no entry, it is no
/// overflow. The lookup casts the keys to it.
pub(super) fn coerce_map_key(
    index: PlanExpr,
    key: &DataType,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    if untyped_parameter_index(&index).is_some() {
        return record_and_annotate_parameter(index, key, None, ctx);
    }
    let Some(found) = plan_expr_type(&index, schema) else {
        return Ok(index);
    };
    if &found == key || found == DataType::Null {
        return Ok(index);
    }
    let site = CoercionSite::Binary {
        left_is_literal: is_literal_like(&index),
        right_is_literal: false,
    };
    match common_supertype(&found, key, site) {
        Some(common) if common == found => Ok(index),
        Some(common) => Ok(PlanExpr::Cast {
            expr: Box::new(index),
            data_type: common,
            span: None,
        }),
        None => Err(PlanError::invalid_expression(format!(
            "subscript of type {found} does not fit a map with keys of type {key}"
        ))),
    }
}

/// `coerce_expr` for [`PlanExpr::GetField`]: checks the field exists in the
/// (now typed) operand.
#[inline(never)]
#[allow(clippy::boxed_local)]
fn coerce_get_field(
    pair: Box<(PlanExpr, String)>,
    schema: &[ColumnInfo],
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let (expr, field) = *pair;
    let expr = coerce_expr(expr, schema, ctx)?;
    super::check_get_field(plan_expr_type(&expr, schema).as_ref(), &field)?;
    Ok(PlanExpr::GetField(Box::new((expr, field))))
}

/// Aligns the operands of `expr = ANY (array)`: the array must be a
/// `List(t)`; `expr` and the array's elements are cast to their common
/// supertype. An untyped `$n` on either side takes its type from the other
/// (`$n` in the array position is `List(type of expr)`), and a bare NULL
/// array is a NULL of `List(type of expr)`.
#[inline(never)]
pub(super) fn unify_array_contains(
    expr: PlanExpr,
    array: PlanExpr,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(PlanExpr, PlanExpr), PlanError> {
    let unbound = |e: &PlanExpr| {
        matches!(
            e,
            PlanExpr::Parameter {
                type_hint: None,
                ..
            }
        )
    };
    let mut expr = expr;
    let mut array = array;
    if unbound(&array) {
        if let Some(t) = plan_expr_type(&expr, schema).filter(|t| *t != DataType::Null) {
            array =
                record_and_annotate_parameter(array, &DataType::List(Box::new(t)), location, ctx)?;
        }
    } else if unbound(&expr) {
        if let Some(DataType::List(t)) = plan_expr_type(&array, schema) {
            expr = record_and_annotate_parameter(expr, &t, location, ctx)?;
        }
    }
    let (Some(lt), Some(at)) = (
        plan_expr_type(&expr, schema),
        plan_expr_type(&array, schema),
    ) else {
        return Ok((expr, array));
    };
    let element = match at.clone() {
        DataType::List(t) => *t,
        // `x = ANY ('{1,2}')`: a string literal on the array side is an
        // array literal of the element type, as in PostgreSQL.
        DataType::Null | DataType::Utf8
            if lt != DataType::Null
                && (at == DataType::Null
                    || matches!(
                        &array,
                        PlanExpr::Literal {
                            value: ScalarValue::Utf8(_),
                            ..
                        }
                    )) =>
        {
            let target = DataType::List(Box::new(lt.clone()));
            let array = PlanExpr::Cast {
                expr: Box::new(array),
                data_type: target,
                span: None,
            };
            return Ok((expr, array));
        }
        found => {
            return Err(PlanError::TypeMismatch {
                expected: DataType::List(Box::new(lt)),
                found,
                location,
            })
        }
    };
    if lt == element || lt == DataType::Null {
        return Ok((expr, array));
    }
    let site = CoercionSite::Binary {
        left_is_literal: is_literal_like(&expr),
        right_is_literal: false,
    };
    let supertype =
        common_supertype(&lt, &element, site).ok_or_else(|| PlanError::TypeMismatch {
            expected: lt.clone(),
            found: element.clone(),
            location,
        })?;
    let expr_lit = is_literal_like(&expr);
    let expr = maybe_cast(expr, &lt, &supertype, expr_lit, location)?;
    let array = if supertype == element {
        array
    } else {
        PlanExpr::Cast {
            expr: Box::new(array),
            data_type: DataType::List(Box::new(supertype)),
            span: None,
        }
    };
    Ok((expr, array))
}

/// Casts every element of an `ARRAY[...]` to the common supertype of the
/// elements (the `CASE` branch rules), and records it as `element_type`.
fn unify_array(
    elements: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<arneb_sql_parser::Span>,
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let location = span.map(|s| s.start);
    let types: Vec<Option<DataType>> = elements.iter().map(|e| plan_expr_type(e, schema)).collect();
    let element_type =
        super::array_element_type(&elements, schema).map_err(|(expected, found)| {
            PlanError::TypeMismatch {
                expected,
                found,
                location,
            }
        })?;

    // An all-untyped array defaults to text. A later use of the same
    // parameter may still supply its type.
    if types
        .iter()
        .flatten()
        .any(|ty: &DataType| *ty != DataType::Null)
    {
        for index in elements.iter().filter_map(untyped_parameter_index) {
            record_parameter(index, &element_type, location, ctx)?;
        }
    }

    let elements = elements
        .into_iter()
        .zip(types)
        .map(|(e, t)| match t {
            Some(t) if t != element_type => {
                let lit = is_literal_like(&e);
                maybe_cast(e, &t, &element_type, lit, location)
            }
            _ => Ok(e),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PlanExpr::Array {
        elements,
        element_type,
        span,
    })
}

#[allow(clippy::type_complexity)]
fn unify_case(
    operand: Option<Box<PlanExpr>>,
    when_clauses: Vec<(PlanExpr, PlanExpr)>,
    else_result: Option<Box<PlanExpr>>,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
) -> Result<
    (
        Option<Box<PlanExpr>>,
        Vec<(PlanExpr, PlanExpr)>,
        Option<Box<PlanExpr>>,
    ),
    PlanError,
> {
    // An untyped string literal arm takes the type of a numeric arm
    // (`COALESCE(n, '0')`); non-literal arms are left to the supertype
    // rules below.
    let numeric_arm = when_clauses
        .iter()
        .map(|(_, r)| r)
        .chain(else_result.as_deref())
        .filter(|e| {
            !matches!(
                e,
                PlanExpr::Literal {
                    value: ScalarValue::Utf8(_),
                    ..
                }
            )
        })
        .filter_map(|e| plan_expr_type(e, schema))
        .find(|t| {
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
        });
    let (when_clauses, else_result) = match numeric_arm {
        Some(numeric) => {
            let resolve = |e: PlanExpr| -> Result<PlanExpr, PlanError> {
                Ok(resolve_string_literal(&e, &numeric, false, location)?.unwrap_or(e))
            };
            let when_clauses = when_clauses
                .into_iter()
                .map(|(c, r)| Ok((c, resolve(r)?)))
                .collect::<Result<Vec<_>, PlanError>>()?;
            let else_result = else_result.map(|e| resolve(*e).map(Box::new)).transpose()?;
            (when_clauses, else_result)
        }
        None => (when_clauses, else_result),
    };
    // Unify result arms (THEN + ELSE).
    let mut target: Option<DataType> = None;
    let result_types: Vec<Option<DataType>> = when_clauses
        .iter()
        .map(|(_, r)| plan_expr_type(r, schema))
        .collect();
    let else_type = else_result
        .as_deref()
        .and_then(|e| plan_expr_type(e, schema));
    for (rt_opt, (_, result)) in result_types.iter().zip(when_clauses.iter()) {
        if let Some(rt) = rt_opt {
            match &target {
                None => target = Some(rt.clone()),
                Some(acc) => {
                    let lit = is_literal_like(result);
                    let site = CoercionSite::CaseBranch {
                        left_is_literal: false,
                        right_is_literal: lit,
                    };
                    target = Some(common_supertype(acc, rt, site).ok_or_else(|| {
                        PlanError::TypeMismatch {
                            expected: acc.clone(),
                            found: rt.clone(),
                            location,
                        }
                    })?);
                }
            }
        }
    }
    if let (Some(et), Some(er)) = (else_type.as_ref(), else_result.as_deref()) {
        match &target {
            None => target = Some(et.clone()),
            Some(acc) => {
                let lit = is_literal_like(er);
                let site = CoercionSite::CaseBranch {
                    left_is_literal: false,
                    right_is_literal: lit,
                };
                target = Some(common_supertype(acc, et, site).ok_or_else(|| {
                    PlanError::TypeMismatch {
                        expected: acc.clone(),
                        found: et.clone(),
                        location,
                    }
                })?);
            }
        }
    }
    let target = target; // freeze
    let when_clauses: Vec<(PlanExpr, PlanExpr)> = when_clauses
        .into_iter()
        .zip(result_types)
        .map(|((cond, result), rt_opt)| {
            let result = match (rt_opt, &target) {
                (Some(rt), Some(tgt)) if &rt != tgt => {
                    let lit = is_literal_like(&result);
                    maybe_cast(result, &rt, tgt, lit, location)?
                }
                _ => result,
            };
            Ok::<_, PlanError>((cond, result))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let else_result = match (else_type, else_result, &target) {
        (Some(et), Some(er), Some(tgt)) if &et != tgt => {
            let lit = is_literal_like(&er);
            Some(Box::new(maybe_cast(*er, &et, tgt, lit, location)?))
        }
        (_, er, _) => er,
    };
    if let Some(operand) = operand {
        let (conditions, results): (Vec<_>, Vec<_>) = when_clauses.into_iter().unzip();
        let (operand, conditions) = unify_in_list(*operand, conditions, schema, location)?;
        let when_clauses = conditions.into_iter().zip(results).collect();
        Ok((Some(Box::new(operand)), when_clauses, else_result))
    } else {
        Ok((None, when_clauses, else_result))
    }
}

/// Align the output column types of every branch of a set operation
/// by inserting a top-of-branch `Projection` with `Cast` where needed.
pub(crate) fn align_set_op_branches(
    branches: Vec<LogicalPlan>,
) -> Result<Vec<LogicalPlan>, PlanError> {
    align_branches(branches, false)
}

/// [`align_set_op_branches`] for the columns some branch has a type for:
/// an untyped (NULL or parameter) column takes the other branches' type,
/// and a column untyped in every branch is left for the analyzer, which
/// infers its type first.
pub(crate) fn align_typed_set_op_columns(
    branches: Vec<LogicalPlan>,
) -> Result<Vec<LogicalPlan>, PlanError> {
    align_branches(branches, true)
}

fn align_branches(
    branches: Vec<LogicalPlan>,
    leave_untyped: bool,
) -> Result<Vec<LogicalPlan>, PlanError> {
    if branches.is_empty() {
        return Ok(branches);
    }
    let schemas: Vec<Vec<ColumnInfo>> = branches.iter().map(|b| b.schema()).collect();
    let width = schemas[0].len();
    if !schemas.iter().all(|s| s.len() == width) {
        return Err(PlanError::invalid_expression(
            "set operation branches have differing column counts",
        ));
    }
    // Per-column supertype across all branches (None: left as it is).
    let mut target_types: Vec<Option<DataType>> = Vec::with_capacity(width);
    for col in 0..width {
        if leave_untyped && schemas.iter().all(|s| s[col].data_type == DataType::Null) {
            target_types.push(None);
            continue;
        }
        let mut acc: Option<DataType> = None;
        for s in &schemas {
            let t = s[col].data_type.clone();
            acc = Some(match acc {
                None => t,
                Some(a) => {
                    common_supertype(&a, &t, CoercionSite::UnionColumn).ok_or_else(|| {
                        PlanError::TypeMismatch {
                            expected: a.clone(),
                            found: t,
                            location: None,
                        }
                    })?
                }
            });
        }
        target_types.push(Some(acc.unwrap_or(DataType::Null)));
    }
    let target = |i: usize, schema: &[ColumnInfo]| -> DataType {
        target_types[i]
            .clone()
            .unwrap_or_else(|| schema[i].data_type.clone())
    };
    // For any branch whose schema differs from target, wrap in a
    // Projection that casts per-column.
    Ok(branches
        .into_iter()
        .zip(schemas)
        .map(|(mut branch, mut schema): (LogicalPlan, Vec<ColumnInfo>)| {
            // Keep the parameter and the column constraint together. Casting
            // a column in an outer projection would hide the parameter.
            if let LogicalPlan::Projection {
                exprs,
                schema: output,
                ..
            } = &mut branch
            {
                for (i, expr) in exprs.iter().enumerate() {
                    if untyped_parameter_index(expr).is_some() {
                        let ty = target(i, &schema);
                        output[i].data_type = ty.clone();
                        schema[i].data_type = ty;
                    }
                }
            }

            if (0..width).all(|i| schema[i].data_type == target(i, &schema)) {
                return branch;
            }
            let projected: Vec<PlanExpr> = (0..width)
                .map(|i| {
                    let col = PlanExpr::Column {
                        index: i,
                        name: schema[i].name.clone(),
                        span: None,
                    };
                    let target = target(i, &schema);
                    if schema[i].data_type == target {
                        col
                    } else {
                        PlanExpr::Cast {
                            expr: Box::new(col),
                            data_type: target,
                            span: None,
                        }
                    }
                })
                .collect();
            let output_schema: Vec<ColumnInfo> = schema
                .iter()
                .enumerate()
                .map(|(i, c)| ColumnInfo {
                    name: c.name.clone(),
                    data_type: target(i, &schema),
                    nullable: c.nullable,
                })
                .collect();
            LogicalPlan::Projection {
                input: Box::new(branch),
                exprs: projected,
                schema: output_schema,
            }
        })
        .collect())
}

/// Combine an accumulator type with a new operand type via
/// [`common_supertype`] at a binary site, reporting
/// `PlanError::TypeMismatch` with the span-derived location on
/// failure.
fn bridge_supertype(
    acc: &DataType,
    other: &DataType,
    acc_expr: &PlanExpr,
    other_expr: &PlanExpr,
    location: Option<arneb_common::error::Location>,
) -> Result<DataType, PlanError> {
    if acc == other {
        return Ok(acc.clone());
    }
    let site = CoercionSite::Binary {
        left_is_literal: is_literal_like(acc_expr),
        right_is_literal: is_literal_like(other_expr),
    };
    common_supertype(acc, other, site).ok_or_else(|| PlanError::TypeMismatch {
        expected: acc.clone(),
        found: other.clone(),
        location,
    })
}

// ---------------------------------------------------------------------------
// Parameter type inference
// ---------------------------------------------------------------------------

fn untyped_parameter_index(expr: &PlanExpr) -> Option<usize> {
    match expr {
        PlanExpr::Parameter {
            index,
            type_hint: None,
            ..
        } => Some(*index),
        _ => None,
    }
}

/// Try to infer types for [`PlanExpr::Parameter`] nodes appearing on
/// either side of a binary operator, using the other side's type as
/// the hint. Writes the inference into `ctx.param_types` and
/// rewrites the Parameter node in-place with `type_hint: Some(...)`.
///
/// Returns the (possibly-rewritten) pair unchanged when neither side
/// is a parameter.
fn infer_parameter_pair(
    left: PlanExpr,
    right: PlanExpr,
    op: &ast::BinaryOp,
    schema: &[ColumnInfo],
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(PlanExpr, PlanExpr), PlanError> {
    match (
        untyped_parameter_index(&left),
        untyped_parameter_index(&right),
    ) {
        // Flight needs a provisional type to allocate input vectors.
        // For pgwire only arithmetic operators imply a numeric default.
        (Some(a), Some(b)) => {
            ctx.link_parameters(a, b);

            if ctx.dialect == SqlDialect::Trino
                || matches!(
                    op,
                    ast::BinaryOp::Plus
                        | ast::BinaryOp::Minus
                        | ast::BinaryOp::Multiply
                        | ast::BinaryOp::Divide
                        | ast::BinaryOp::Modulo
                )
            {
                ctx.numeric_defaults.extend([a, b]);
            }
        }
        (Some(_), None) => {
            if let Some(t) = plan_expr_type(&right, schema) {
                let left = record_and_annotate_parameter(left, &t, location, ctx)?;

                return Ok((left, right));
            }
        }
        (None, Some(_)) => {
            if let Some(t) = plan_expr_type(&left, schema) {
                let right = record_and_annotate_parameter(right, &t, location, ctx)?;

                return Ok((left, right));
            }
        }
        _ => {}
    }

    Ok((left, right))
}

/// `typeof(x)`, whose argument is not evaluated: the name of its type.
fn type_name(
    args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<arneb_sql_parser::Span>,
) -> Result<PlanExpr, PlanError> {
    let location = span.map(|s| s.start);
    let [arg] = args.as_slice() else {
        return Err(PlanError::UnsupportedExpression {
            message: format!("typeof expects 1 argument, got {}", args.len()),
            location,
        });
    };
    let value = plan_expr_type(arg, schema).ok_or_else(|| PlanError::UnsupportedExpression {
        message: "typeof: the type of the argument is not known; add a CAST".to_string(),
        location,
    })?;
    Ok(PlanExpr::Literal {
        value: ScalarValue::Utf8(value.sql_name()),
        span,
    })
}

/// Checks the arguments of a function that takes one `VARBINARY`. Text is
/// refused, as in Trino, and a parameter is a `VARBINARY`.
fn varbinary_arg(
    name: &str,
    mut args: Vec<PlanExpr>,
    schema: &[ColumnInfo],
    span: Option<arneb_sql_parser::Span>,
    ctx: &mut CoercionContext<'_>,
) -> Result<Vec<PlanExpr>, PlanError> {
    let location = span.map(|s| s.start);
    let Some(first) = args.first_mut() else {
        return Ok(args);
    };
    if untyped_parameter_index(first).is_some() {
        *first = record_and_annotate_parameter(first.clone(), &DataType::Binary, location, ctx)?;
    }
    match plan_expr_type(first, schema) {
        None | Some(DataType::Null | DataType::Binary) => Ok(args),
        Some(other) => Err(PlanError::UnsupportedExpression {
            message: format!(
                "{} takes a varbinary, not {}: use to_utf8 for the bytes of a text",
                name.to_lowercase(),
                other.sql_name()
            ),
            location,
        }),
    }
}

/// Record an inference in `ctx.param_types`, detecting conflicts
/// against any previously-inferred type for the same index.
/// Returns the Parameter node updated with `type_hint: Some(t)`.
fn record_and_annotate_parameter(
    expr: PlanExpr,
    t: &DataType,
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<PlanExpr, PlanError> {
    let PlanExpr::Parameter { index, span, .. } = expr else {
        return Ok(expr);
    };

    record_parameter(index, t, location, ctx)?;

    Ok(PlanExpr::Parameter {
        index,
        type_hint: Some(t.clone()),
        span,
    })
}

/// Operands that share a type constrain each other in either direction.
/// Record constraints before the final sweep so later uses of the same
/// parameter can still widen the type or report a conflict.
fn infer_parameter_types<'a>(
    operands: impl Iterator<Item = &'a PlanExpr> + Clone,
    schema: &[ColumnInfo],
    span: Option<arneb_sql_parser::Span>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(), PlanError> {
    let mut params = operands.clone().filter_map(untyped_parameter_index);

    let Some(first) = params.next() else {
        return Ok(());
    };

    let types: Vec<_> = operands
        .filter_map(|e: &PlanExpr| plan_expr_type(e, schema))
        .collect();

    // Leave incompatible operands to the site's own coercion rules.
    let Some(target) = super::variadic_supertype(&types) else {
        return Ok(());
    };

    if target == DataType::Null {
        for index in params {
            ctx.link_parameters(first, index);
        }
    } else {
        let location = span.map(|s: arneb_sql_parser::Span| s.start);

        for index in std::iter::once(first).chain(params) {
            record_parameter(index, &target, location, ctx)?;
        }
    }

    Ok(())
}

/// Merge all constraints for one placeholder, widening compatible numbers.
fn record_parameter(
    index: usize,
    t: &DataType,
    location: Option<arneb_common::error::Location>,
    ctx: &mut CoercionContext<'_>,
) -> Result<(), PlanError> {
    if let Some(prev) = ctx.param_types.get_mut(&index) {
        if prev != t {
            // A repeated parameter can serve columns of different numeric widths.
            let common = (super::is_numeric_type(prev) && super::is_numeric_type(t))
                .then(|| common_supertype(prev, t, CoercionSite::UnionColumn))
                .flatten();

            *prev = common.ok_or_else(|| PlanError::ParameterTypeConflict {
                index,
                conflict_types: format!("{prev} vs {t}"),
                location,
            })?;
        }
    } else {
        ctx.param_types.insert(index, t.clone());
    }

    Ok(())
}

/// Apply the chosen type to every occurrence of a parameter. Only positions
/// without a constraint or numeric default still need the text fallback.
fn default_unresolved_parameters(plan: LogicalPlan, ctx: &mut AnalyzerContext) -> LogicalPlan {
    walk_plan_exprs(plan, &mut |expr| fallback_default_param(expr, ctx))
}

fn fallback_default_param(expr: PlanExpr, ctx: &mut AnalyzerContext) -> PlanExpr {
    match expr {
        PlanExpr::Parameter {
            index,
            type_hint: None,
            span,
        } => {
            let t = ctx
                .param_types
                .entry(index)
                .or_insert_with(|| {
                    ctx.defaulted_params.insert(index);
                    tracing::debug!(
                        %index,
                        "analyzer: no type inference site for parameter; defaulting to Utf8"
                    );
                    DataType::Utf8
                })
                .clone();
            PlanExpr::Parameter {
                index,
                type_hint: Some(t),
                span,
            }
        }
        other => other,
    }
}

/// Apply `f` to every `PlanExpr` in `plan` (including in nested
/// sub-plans). Recursively visits children so the transform reaches
/// deeply-nested parameter nodes.
pub(super) fn walk_plan_exprs(
    plan: LogicalPlan,
    f: &mut dyn FnMut(PlanExpr) -> PlanExpr,
) -> LogicalPlan {
    match plan {
        LogicalPlan::Filter { input, predicate } => LogicalPlan::Filter {
            input: Box::new(walk_plan_exprs(*input, f)),
            predicate: walk_expr(predicate, f),
        },
        LogicalPlan::Projection {
            input,
            exprs,
            schema,
        } => LogicalPlan::Projection {
            input: Box::new(walk_plan_exprs(*input, f)),
            exprs: exprs.into_iter().map(|e| walk_expr(e, f)).collect(),
            schema,
        },
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            schema,
        } => LogicalPlan::Aggregate {
            input: Box::new(walk_plan_exprs(*input, f)),
            group_by: group_by.into_iter().map(|e| walk_expr(e, f)).collect(),
            aggr_exprs: aggr_exprs.into_iter().map(|e| walk_expr(e, f)).collect(),
            schema,
        },
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            aggr_exprs,
            schema,
        } => LogicalPlan::RollupAggregate {
            input: Box::new(walk_plan_exprs(*input, f)),
            group_by: group_by.into_iter().map(|e| walk_expr(e, f)).collect(),
            grouping_sets,
            aggr_exprs: aggr_exprs.into_iter().map(|e| walk_expr(e, f)).collect(),
            schema,
        },
        LogicalPlan::Sort { input, order_by } => LogicalPlan::Sort {
            input: Box::new(walk_plan_exprs(*input, f)),
            order_by: order_by
                .into_iter()
                .map(|s| SortExpr {
                    expr: walk_expr(s.expr, f),
                    ..s
                })
                .collect(),
        },
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => LogicalPlan::Limit {
            input: Box::new(walk_plan_exprs(*input, f)),
            limit,
            offset,
        },
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => LogicalPlan::Join {
            left: Box::new(walk_plan_exprs(*left, f)),
            right: Box::new(walk_plan_exprs(*right, f)),
            join_type,
            condition: match condition {
                JoinCondition::On(e) => JoinCondition::On(walk_expr(e, f)),
                JoinCondition::None => JoinCondition::None,
            },
            dynamic_filter_ids: Vec::new(),
        },
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            dynamic_filter_ids,
            probe_side_filter_ids,
        } => LogicalPlan::SemiJoin {
            left: Box::new(walk_plan_exprs(*left, f)),
            right: Box::new(walk_plan_exprs(*right, f)),
            left_key: walk_expr(left_key, f),
            right_key: walk_expr(right_key, f),
            residual: residual.map(|e| walk_expr(e, f)),
            dynamic_filter_ids,
            probe_side_filter_ids,
        },
        LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            probe_side_filter_ids,
        } => LogicalPlan::AntiJoin {
            left: Box::new(walk_plan_exprs(*left, f)),
            right: Box::new(walk_plan_exprs(*right, f)),
            left_key: walk_expr(left_key, f),
            right_key: walk_expr(right_key, f),
            residual: residual.map(|e| walk_expr(e, f)),
            probe_side_filter_ids,
        },
        LogicalPlan::Explain { input, analyze } => LogicalPlan::Explain {
            input: Box::new(walk_plan_exprs(*input, f)),
            analyze,
        },
        LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
            input: Box::new(walk_plan_exprs(*input, f)),
        },
        LogicalPlan::UnionAll { inputs } => LogicalPlan::UnionAll {
            inputs: inputs.into_iter().map(|p| walk_plan_exprs(p, f)).collect(),
        },
        LogicalPlan::Intersect { left, right } => LogicalPlan::Intersect {
            left: Box::new(walk_plan_exprs(*left, f)),
            right: Box::new(walk_plan_exprs(*right, f)),
        },
        LogicalPlan::Except { left, right } => LogicalPlan::Except {
            left: Box::new(walk_plan_exprs(*left, f)),
            right: Box::new(walk_plan_exprs(*right, f)),
        },
        LogicalPlan::CreateTableAsSelect { name, source } => LogicalPlan::CreateTableAsSelect {
            name,
            source: Box::new(walk_plan_exprs(*source, f)),
        },
        LogicalPlan::InsertInto {
            table,
            planned,
            source,
        } => LogicalPlan::InsertInto {
            table,
            planned,
            source: Box::new(walk_plan_exprs(*source, f)),
        },
        LogicalPlan::CreateView { name, view, plan } => LogicalPlan::CreateView {
            name,
            view,
            plan: Box::new(walk_plan_exprs(*plan, f)),
        },
        LogicalPlan::ProjectSet {
            input,
            srfs,
            schema,
        } => walk_project_set(*input, srfs, schema, f),
        LogicalPlan::Window { input, functions } => walk_window(*input, functions, f),
        LogicalPlan::AssignUniqueId { input, id_column } => LogicalPlan::AssignUniqueId {
            input: Box::new(walk_plan_exprs(*input, f)),
            id_column,
        },
        LogicalPlan::DeleteFrom {
            table,
            predicate,
            keep,
        } => LogicalPlan::DeleteFrom {
            table,
            predicate,
            keep: keep.map(|p: Box<LogicalPlan>| Box::new(walk_plan_exprs(*p, f))),
        },
        other => other,
    }
}

#[inline(never)]
fn walk_project_set(
    input: LogicalPlan,
    srfs: Vec<(crate::plan::SrfKind, PlanExpr)>,
    schema: Vec<ColumnInfo>,
    f: &mut dyn FnMut(PlanExpr) -> PlanExpr,
) -> LogicalPlan {
    LogicalPlan::ProjectSet {
        input: Box::new(walk_plan_exprs(input, f)),
        srfs: srfs
            .into_iter()
            .map(|(kind, e)| (kind, walk_expr(e, f)))
            .collect(),
        schema,
    }
}

#[inline(never)]
fn walk_window(
    input: LogicalPlan,
    functions: Vec<crate::plan::WindowFunctionDef>,
    f: &mut dyn FnMut(PlanExpr) -> PlanExpr,
) -> LogicalPlan {
    LogicalPlan::Window {
        input: Box::new(walk_plan_exprs(input, f)),
        functions: functions
            .into_iter()
            .map(|mut w| {
                w.args = w.args.into_iter().map(|e| walk_expr(e, f)).collect();
                w.partition_by = w
                    .partition_by
                    .into_iter()
                    .map(|e| walk_expr(e, f))
                    .collect();
                w.order_by = w
                    .order_by
                    .into_iter()
                    .map(|s| SortExpr {
                        expr: walk_expr(s.expr, f),
                        ..s
                    })
                    .collect();
                w
            })
            .collect(),
    }
}

pub(crate) fn walk_expr(expr: PlanExpr, f: &mut dyn FnMut(PlanExpr) -> PlanExpr) -> PlanExpr {
    // Recurse into children first so the transform sees leaves
    // before the parent applies.
    let expr = match expr {
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => PlanExpr::BinaryOp {
            left: Box::new(walk_expr(*left, f)),
            op,
            right: Box::new(walk_expr(*right, f)),
            span,
        },
        PlanExpr::UnaryOp { op, expr, span } => PlanExpr::UnaryOp {
            op,
            expr: Box::new(walk_expr(*expr, f)),
            span,
        },
        PlanExpr::IsNull { expr, span } => PlanExpr::IsNull {
            expr: Box::new(walk_expr(*expr, f)),
            span,
        },
        PlanExpr::IsNotNull { expr, span } => PlanExpr::IsNotNull {
            expr: Box::new(walk_expr(*expr, f)),
            span,
        },
        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => PlanExpr::Between {
            expr: Box::new(walk_expr(*expr, f)),
            negated,
            low: Box::new(walk_expr(*low, f)),
            high: Box::new(walk_expr(*high, f)),
            span,
        },
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => PlanExpr::InList {
            expr: Box::new(walk_expr(*expr, f)),
            list: list.into_iter().map(|e| walk_expr(e, f)).collect(),
            negated,
            span,
        },
        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => crate::map_array_contains(expr, array, negated, span, |e| walk_expr(e, f)),
        PlanExpr::ArrayElement(pair) => crate::map_array_element(pair, |e| walk_expr(e, f)),
        PlanExpr::GetField(pair) => crate::map_get_field(pair, |e| walk_expr(e, f)),
        PlanExpr::Array {
            elements,
            element_type,
            span,
        } => PlanExpr::Array {
            elements: elements.into_iter().map(|e| walk_expr(e, f)).collect(),
            element_type,
            span,
        },
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => PlanExpr::Cast {
            expr: Box::new(walk_expr(*expr, f)),
            data_type,
            span,
        },
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => PlanExpr::CaseExpr {
            operand: operand.map(|o| Box::new(walk_expr(*o, f))),
            when_clauses: when_clauses
                .into_iter()
                .map(|(c, r)| (walk_expr(c, f), walk_expr(r, f)))
                .collect(),
            else_result: else_result.map(|e| Box::new(walk_expr(*e, f))),
            span,
        },
        PlanExpr::Function {
            name,
            args,
            distinct,
            order_by,
            span,
        } => PlanExpr::Function {
            order_by: crate::plan::SortExpr::map_exprs(order_by, &mut |e| walk_expr(e, f)),
            name,
            args: args.into_iter().map(|a| walk_expr(a, f)).collect(),
            distinct,
            span,
        },
        other => other,
    };
    f(expr)
}

/// Wrap `expr` in a `Cast` to `target` unless it is already that
/// type. The second result enforces the `LiteralOnly` safety gate:
/// if the matrix demands a literal source and `is_source_literal` is
/// false, return a `TypeMismatch`.
fn maybe_cast(
    expr: PlanExpr,
    from: &DataType,
    target: &DataType,
    is_source_literal: bool,
    location: Option<arneb_common::error::Location>,
) -> Result<PlanExpr, PlanError> {
    if from == target {
        return Ok(expr);
    }
    // CHAR(n) values are stored without trailing blanks, so a char needs
    // no conversion to a wider char or to varchar, and a varchar becomes a
    // char by dropping its trailing blanks. A varchar literal is trimmed
    // in place: `char_col = 'lit'` stays a plain column-vs-literal
    // comparison that scans can push down and prune row groups with. An
    // implicit coercion never truncates, hence the maximum length.
    match (from, target) {
        (DataType::Char(_), DataType::Char(_) | DataType::Utf8) => return Ok(expr),
        (DataType::Utf8, DataType::Char(_)) => {
            if let PlanExpr::Literal {
                value: ScalarValue::Utf8(value),
                span,
            } = &expr
            {
                return Ok(PlanExpr::Literal {
                    value: ScalarValue::Utf8(value.trim_end_matches(' ').to_string()),
                    span: *span,
                });
            }
            return Ok(PlanExpr::Cast {
                expr: Box::new(expr),
                data_type: DataType::Char(CHAR_MAX_LENGTH),
                span: None,
            });
        }
        _ => {}
    }
    // A decimal literal against a DOUBLE operand (`double_col > 0.05`)
    // becomes a DOUBLE literal here rather than a `Cast`: the optimizer
    // does not fold under every plan node, and connectors only push down
    // plain `column op literal` predicates.
    if let PlanExpr::Literal {
        value: value @ ScalarValue::Decimal128 { .. },
        span,
    } = &expr
    {
        if *target == DataType::Float64 {
            if let Ok(value) = super::cast_scalar::cast_scalar(value, target) {
                return Ok(PlanExpr::Literal { value, span: *span });
            }
        }
    }
    match lookup_cast(from, target) {
        Some(Safety::AlwaysSafe) | Some(Safety::PrecisionLoss) => Ok(PlanExpr::Cast {
            expr: Box::new(expr),
            data_type: target.clone(),
            span: None,
        }),
        Some(Safety::LiteralOnly) if is_source_literal => Ok(PlanExpr::Cast {
            expr: Box::new(expr),
            data_type: target.clone(),
            span: None,
        }),
        Some(Safety::LiteralOnly) => Err(PlanError::TypeMismatch {
            expected: target.clone(),
            found: from.clone(),
            location,
        }),
        None => Err(PlanError::TypeMismatch {
            expected: target.clone(),
            found: from.clone(),
            location,
        }),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analyzer::{Analyzer, AnalyzerContext};
    use arneb_common::types::{ScalarValue, TableReference};

    fn col(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    fn lit(v: ScalarValue) -> PlanExpr {
        PlanExpr::Literal {
            value: v,
            span: None,
        }
    }

    fn scan(schema: Vec<ColumnInfo>) -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema,
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    fn filter(input: LogicalPlan, predicate: PlanExpr) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    fn dec(p: u8, s: i8) -> DataType {
        DataType::Decimal128 {
            precision: p,
            scale: s,
        }
    }

    fn run(plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        let mut ctx = AnalyzerContext::new();
        Analyzer::new(vec![Box::new(TypeCoercion::new())]).run(plan, &mut ctx)
    }

    #[test]
    fn string_literal_coerces_to_numeric_operand() {
        let schema = vec![ColumnInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: true,
        }];
        let pred = PlanExpr::BinaryOp {
            left: Box::new(col(0, "x")),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Utf8("0".into()))),
            span: None,
        };
        let out = run(filter(scan(schema), pred)).unwrap();
        let LogicalPlan::Filter { predicate, .. } = out else {
            panic!("expected Filter");
        };
        let PlanExpr::BinaryOp { right, .. } = predicate else {
            panic!("expected BinaryOp");
        };
        assert!(matches!(
            *right,
            PlanExpr::Literal {
                value: ScalarValue::Int64(0),
                ..
            }
        ));
    }

    #[test]
    fn string_literal_coerces_to_boolean_operand() {
        let schema = vec![ColumnInfo {
            name: "b".into(),
            data_type: DataType::Boolean,
            nullable: true,
        }];
        for (text, expected) in [("f", false), ("TRUE", true), (" no ", false), ("1", true)] {
            let pred = PlanExpr::BinaryOp {
                left: Box::new(lit(ScalarValue::Utf8(text.into()))),
                op: ast::BinaryOp::Eq,
                right: Box::new(col(0, "b")),
                span: None,
            };
            let out = run(filter(scan(schema.clone()), pred)).unwrap();
            let LogicalPlan::Filter { predicate, .. } = out else {
                panic!("expected Filter");
            };
            let PlanExpr::BinaryOp { left, .. } = predicate else {
                panic!("expected BinaryOp");
            };
            assert!(
                matches!(*left, PlanExpr::Literal { value: ScalarValue::Boolean(v), .. } if v == expected),
                "{text}: {left:?}"
            );
        }
        let bad = PlanExpr::BinaryOp {
            left: Box::new(col(0, "b")),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Utf8("o".into()))),
            span: None,
        };
        let err = run(filter(scan(schema), bad)).unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid input syntax for type boolean"),
            "{err}"
        );
    }

    #[test]
    fn trino_dialect_keeps_boolean_string_mismatch() {
        let schema = vec![ColumnInfo {
            name: "b".into(),
            data_type: DataType::Boolean,
            nullable: true,
        }];
        let pred = PlanExpr::BinaryOp {
            left: Box::new(col(0, "b")),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Utf8("f".into()))),
            span: None,
        };
        let mut ctx = AnalyzerContext {
            dialect: SqlDialect::Trino,
            ..AnalyzerContext::default()
        };
        let err = Analyzer::new(vec![Box::new(TypeCoercion::new())])
            .run(filter(scan(schema), pred), &mut ctx)
            .unwrap_err();
        assert!(err.to_string().contains("type mismatch"), "{err}");
    }

    #[test]
    fn parse_pg_bool_matches_postgresql() {
        for t in ["t", "tr", "true", "y", "yes", "on", "1", " On "] {
            assert_eq!(parse_pg_bool(t), Some(true), "{t}");
        }
        for f in ["f", "false", "n", "no", "of", "off", "0", "FALSE"] {
            assert_eq!(parse_pg_bool(f), Some(false), "{f}");
        }
        for bad in ["", "o", "truex", "2", "yess", "onn"] {
            assert_eq!(parse_pg_bool(bad), None, "{bad}");
        }
    }

    #[test]
    fn string_literal_coercion_is_literal_only() {
        let schema = vec![
            ColumnInfo {
                name: "s".into(),
                data_type: DataType::Utf8,
                nullable: true,
            },
            ColumnInfo {
                name: "n".into(),
                data_type: DataType::Int64,
                nullable: true,
            },
        ];
        let pred = PlanExpr::BinaryOp {
            left: Box::new(col(0, "s")),
            op: ast::BinaryOp::Eq,
            right: Box::new(col(1, "n")),
            span: None,
        };
        let err = run(filter(scan(schema.clone()), pred)).unwrap_err();
        assert!(matches!(err, PlanError::TypeMismatch { .. }), "{err}");

        let bad = PlanExpr::BinaryOp {
            left: Box::new(col(1, "n")),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Utf8("abc".into()))),
            span: None,
        };
        let err = run(filter(scan(schema), bad)).unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid input syntax for type bigint: \"abc\""),
            "{err}"
        );
    }

    #[test]
    fn int32_plus_int64_coerces_left_to_int64() {
        let schema = vec![
            ColumnInfo {
                name: "a".into(),
                data_type: DataType::Int32,
                nullable: false,
            },
            ColumnInfo {
                name: "b".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "a")),
                op: ast::BinaryOp::Plus,
                right: Box::new(col(1, "b")),
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!("expected Filter")
        };
        match predicate {
            PlanExpr::BinaryOp { left, right, .. } => {
                assert!(matches!(
                    left.as_ref(),
                    PlanExpr::Cast {
                        data_type: DataType::Int64,
                        ..
                    }
                ));
                assert!(matches!(right.as_ref(), PlanExpr::Column { .. }));
            }
            _ => panic!("expected BinaryOp"),
        }
    }

    fn null_lit() -> PlanExpr {
        PlanExpr::Literal {
            value: ScalarValue::Null,
            span: None,
        }
    }

    fn is_null_cast_to(expr: &PlanExpr, target: &DataType) -> bool {
        matches!(
            expr,
            PlanExpr::Cast { expr, data_type, .. }
                if data_type == target
                    && matches!(expr.as_ref(), PlanExpr::Literal { value: ScalarValue::Null, .. })
        )
    }

    #[test]
    fn untyped_null_operand_coerces_to_other_side() {
        let schema = vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        for (op, null_on_left) in [
            (ast::BinaryOp::Eq, false),
            (ast::BinaryOp::Lt, true),
            (ast::BinaryOp::Plus, false),
        ] {
            let (l, r) = if null_on_left {
                (null_lit(), col(0, "a"))
            } else {
                (col(0, "a"), null_lit())
            };
            let plan = filter(
                scan(schema.clone()),
                PlanExpr::BinaryOp {
                    left: Box::new(l),
                    op,
                    right: Box::new(r),
                    span: None,
                },
            );
            let LogicalPlan::Filter { predicate, .. } = run(plan).unwrap() else {
                panic!("expected Filter")
            };
            let PlanExpr::BinaryOp { left, right, .. } = predicate else {
                panic!("expected BinaryOp")
            };
            let (null_side, col_side) = if null_on_left {
                (left, right)
            } else {
                (right, left)
            };
            assert!(
                is_null_cast_to(&null_side, &DataType::Int32),
                "{null_side:?}"
            );
            assert!(matches!(col_side.as_ref(), PlanExpr::Column { .. }));
        }
    }

    #[test]
    fn untyped_null_case_arm_coerces_to_other_arm() {
        let schema = vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int64,
            nullable: true,
        }];
        let plan = LogicalPlan::Projection {
            input: Box::new(scan(schema)),
            exprs: vec![PlanExpr::CaseExpr {
                operand: None,
                when_clauses: vec![(
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        span: None,
                    },
                    col(0, "a"),
                )],
                else_result: Some(Box::new(null_lit())),
                span: None,
            }],
            schema: vec![ColumnInfo {
                name: "c".into(),
                data_type: DataType::Int64,
                nullable: true,
            }],
        };
        let LogicalPlan::Projection { exprs, .. } = run(plan).unwrap() else {
            panic!("expected Projection")
        };
        let PlanExpr::CaseExpr { else_result, .. } = &exprs[0] else {
            panic!("expected CaseExpr")
        };
        assert!(is_null_cast_to(
            else_result.as_deref().unwrap(),
            &DataType::Int64
        ));
    }

    #[test]
    fn decimal_mul_decimal_widens_via_trino_formula() {
        // Decimal(10,2) * Decimal(10,2) → per supertype rule, result
        // type is the Trino-formula supertype Decimal(10, 2) since
        // equal operands produce themselves. A runtime widening to
        // Decimal(21, 4) is a separate arithmetic result-type rule
        // that operates AFTER coercion. The coercion pass's job is
        // only to align inputs.
        let schema = vec![
            ColumnInfo {
                name: "a".into(),
                data_type: dec(10, 2),
                nullable: false,
            },
            ColumnInfo {
                name: "b".into(),
                data_type: dec(10, 2),
                nullable: false,
            },
        ];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "a")),
                op: ast::BinaryOp::Multiply,
                right: Box::new(col(1, "b")),
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!("expected Filter")
        };
        // Same-type operands: no Cast inserted.
        match predicate {
            PlanExpr::BinaryOp { left, right, .. } => {
                assert!(matches!(left.as_ref(), PlanExpr::Column { .. }));
                assert!(matches!(right.as_ref(), PlanExpr::Column { .. }));
            }
            _ => panic!("expected BinaryOp"),
        }
    }

    #[test]
    fn tpch_extprice_times_one_minus_discount_coerces_int_literal_to_decimal() {
        // Represents `l_extendedprice * (1 - l_discount)` where
        // extendedprice: Decimal(15,2), discount: Decimal(15,2),
        // literal `1`: Int32. The inner `1 - l_discount` should
        // widen `1` to Decimal(15, 2).
        let schema = vec![
            ColumnInfo {
                name: "l_extendedprice".into(),
                data_type: dec(15, 2),
                nullable: false,
            },
            ColumnInfo {
                name: "l_discount".into(),
                data_type: dec(15, 2),
                nullable: false,
            },
        ];
        let one = lit(ScalarValue::Int32(1));
        let inner = PlanExpr::BinaryOp {
            left: Box::new(one),
            op: ast::BinaryOp::Minus,
            right: Box::new(col(1, "l_discount")),
            span: None,
        };
        let expr = PlanExpr::BinaryOp {
            left: Box::new(col(0, "l_extendedprice")),
            op: ast::BinaryOp::Multiply,
            right: Box::new(inner),
            span: None,
        };
        let plan = filter(scan(schema), expr);
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!()
        };
        // Look inside: the `1` becomes DECIMAL(10, 0) (Trino's INTEGER), the
        // decimal operands are left alone, and the declared type is
        // Trino's DECIMAL(15,2) * DECIMAL(16,2) = DECIMAL(31, 4).
        let PlanExpr::BinaryOp { left, right, .. } = &predicate else {
            panic!()
        };
        assert!(matches!(left.as_ref(), PlanExpr::Column { .. }));
        let PlanExpr::BinaryOp { left: inner_l, .. } = right.as_ref() else {
            panic!()
        };
        assert!(
            matches!(
                inner_l.as_ref(),
                PlanExpr::Cast { data_type, .. } if *data_type == dec(10, 0)
            ),
            "got: {inner_l:?}"
        );
        let schema = [dec(15, 2), dec(15, 2)].map(|data_type| ColumnInfo {
            name: "c".into(),
            data_type,
            nullable: false,
        });
        assert_eq!(plan_expr_type(&predicate, &schema), Some(dec(31, 4)));
    }

    #[test]
    fn date_column_le_utf8_literal_inserts_cast_on_literal() {
        let schema = vec![ColumnInfo {
            name: "l_shipdate".into(),
            data_type: DataType::Date32,
            nullable: false,
        }];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "l_shipdate")),
                op: ast::BinaryOp::LtEq,
                right: Box::new(lit(ScalarValue::Utf8("1998-12-01".into()))),
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!()
        };
        let PlanExpr::BinaryOp { right, .. } = &predicate else {
            panic!()
        };
        assert!(matches!(
            right.as_ref(),
            PlanExpr::Cast {
                data_type: DataType::Date32,
                ..
            }
        ));
    }

    #[test]
    fn utf8_column_le_date32_column_rejects_with_type_mismatch() {
        let schema = vec![
            ColumnInfo {
                name: "str_date".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
            ColumnInfo {
                name: "real_date".into(),
                data_type: DataType::Date32,
                nullable: false,
            },
        ];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "str_date")),
                op: ast::BinaryOp::LtEq,
                right: Box::new(col(1, "real_date")),
                span: None,
            },
        );
        let err = run(plan).unwrap_err();
        assert!(
            matches!(err, PlanError::TypeMismatch { .. }),
            "got: {err:?}"
        );
    }

    #[test]
    fn type_mismatch_error_message_mentions_types() {
        // The `thiserror` Display uses "expected {expected}, found {found}".
        // `render_plan_error` later adds an explicit CAST hint; we
        // verify here that the structured variant carries the types.
        let schema = vec![
            ColumnInfo {
                name: "s".into(),
                data_type: DataType::Utf8,
                nullable: false,
            },
            ColumnInfo {
                name: "d".into(),
                data_type: DataType::Date32,
                nullable: false,
            },
        ];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "s")),
                op: ast::BinaryOp::LtEq,
                right: Box::new(col(1, "d")),
                span: None,
            },
        );
        let err = run(plan).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Utf8") || msg.contains("Date32"), "got: {msg}");
    }

    #[test]
    fn between_unifies_across_three_operands() {
        let schema = vec![ColumnInfo {
            name: "n".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        let plan = filter(
            scan(schema),
            PlanExpr::Between {
                expr: Box::new(col(0, "n")),
                negated: false,
                low: Box::new(lit(ScalarValue::Int64(1))),
                high: Box::new(lit(ScalarValue::Int64(10))),
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!()
        };
        let PlanExpr::Between { expr, .. } = predicate else {
            panic!()
        };
        assert!(matches!(
            expr.as_ref(),
            PlanExpr::Cast {
                data_type: DataType::Int64,
                ..
            }
        ));
    }

    fn timestamp_tz() -> DataType {
        DataType::Timestamp {
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        }
    }

    fn cast_to(data_type: &DataType, expr: PlanExpr) -> PlanExpr {
        PlanExpr::Cast {
            expr: Box::new(expr),
            data_type: data_type.clone(),
            span: None,
        }
    }

    fn date_schema() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "d".into(),
            data_type: DataType::Date32,
            nullable: false,
        }]
    }

    fn date_lit(day: i32) -> PlanExpr {
        lit(ScalarValue::Date32(day))
    }

    /// The DATE → TIMESTAMP widening is for comparisons, BETWEEN, IN, CASE
    /// and set operations: `timestamp - date` and `date + timestamp` stay
    /// unsupported, refused at plan time naming the operator.
    #[test]
    fn date_timestamp_arithmetic_is_a_plan_time_error() {
        let ts = timestamp_tz();
        for (left, op, right, want) in [
            (
                cast_to(&ts, date_lit(1)),
                ast::BinaryOp::Minus,
                col(0, "d"),
                "operator does not exist: timestamp - date",
            ),
            (
                col(0, "d"),
                ast::BinaryOp::Plus,
                cast_to(&ts, date_lit(1)),
                "operator does not exist: date + timestamp",
            ),
        ] {
            let pred = PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    span: None,
                }),
                op: ast::BinaryOp::Eq,
                right: Box::new(cast_to(&ts, date_lit(2))),
                span: None,
            };
            let err = run(filter(scan(date_schema()), pred)).unwrap_err();
            assert!(err.to_string().contains(want), "{err}");
        }
    }

    #[test]
    fn between_date_column_and_timestamp_bounds_compares_as_timestamp() {
        // Metabase's relative-date filter:
        // `d BETWEEN CAST(... AS timestamptz) AND CAST(... AS timestamptz)`.
        let ts = timestamp_tz();
        let plan = filter(
            scan(date_schema()),
            PlanExpr::Between {
                expr: Box::new(col(0, "d")),
                negated: false,
                low: Box::new(cast_to(&ts, date_lit(1))),
                high: Box::new(cast_to(&ts, date_lit(30))),
                span: None,
            },
        );
        let LogicalPlan::Filter { predicate, .. } = run(plan).unwrap() else {
            panic!()
        };
        let PlanExpr::Between { expr, .. } = predicate else {
            panic!()
        };
        assert!(
            matches!(expr.as_ref(), PlanExpr::Cast { data_type, .. } if *data_type == ts),
            "the date operand compares as the timestamp type: {expr:?}"
        );
    }

    #[test]
    fn in_list_mixing_date_and_timestamp_compares_as_timestamp() {
        let ts = timestamp_tz();
        let plan = filter(
            scan(date_schema()),
            PlanExpr::InList {
                expr: Box::new(col(0, "d")),
                list: vec![date_lit(1), cast_to(&ts, date_lit(2))],
                negated: false,
                span: None,
            },
        );
        let LogicalPlan::Filter { predicate, .. } = run(plan).unwrap() else {
            panic!()
        };
        let PlanExpr::InList { expr, list, .. } = predicate else {
            panic!()
        };
        assert!(matches!(expr.as_ref(), PlanExpr::Cast { data_type, .. } if *data_type == ts));
        assert!(matches!(&list[0], PlanExpr::Cast { data_type, .. } if *data_type == ts));
    }

    #[test]
    fn date_between_dates_keeps_date_comparison() {
        // TPC-H shape (`l_shipdate BETWEEN DATE .. AND DATE ..`): no cast.
        let plan = filter(
            scan(date_schema()),
            PlanExpr::Between {
                expr: Box::new(col(0, "d")),
                negated: false,
                low: Box::new(date_lit(1)),
                high: Box::new(date_lit(30)),
                span: None,
            },
        );
        let LogicalPlan::Filter { predicate, .. } = run(plan).unwrap() else {
            panic!()
        };
        let PlanExpr::Between {
            expr, low, high, ..
        } = predicate
        else {
            panic!()
        };
        assert!(matches!(expr.as_ref(), PlanExpr::Column { .. }));
        assert!(matches!(low.as_ref(), PlanExpr::Literal { .. }));
        assert!(matches!(high.as_ref(), PlanExpr::Literal { .. }));
    }

    #[test]
    fn in_list_unifies_literal_elements() {
        let schema = vec![ColumnInfo {
            name: "n".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let plan = filter(
            scan(schema),
            PlanExpr::InList {
                expr: Box::new(col(0, "n")),
                list: vec![lit(ScalarValue::Int32(1)), lit(ScalarValue::Int32(2))],
                negated: false,
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!()
        };
        let PlanExpr::InList { list, .. } = predicate else {
            panic!()
        };
        for e in &list {
            assert!(matches!(
                e,
                PlanExpr::Cast {
                    data_type: DataType::Int64,
                    ..
                }
            ));
        }
    }

    #[test]
    fn case_unifies_mixed_numeric_branches() {
        // CASE WHEN x > 0 THEN 1 ELSE 2.5 END — Int32/Int64 branch vs
        // Float64 branch → both widen to Float64.
        let schema = vec![ColumnInfo {
            name: "x".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let cond = PlanExpr::BinaryOp {
            left: Box::new(col(0, "x")),
            op: ast::BinaryOp::Gt,
            right: Box::new(lit(ScalarValue::Int64(0))),
            span: None,
        };
        let plan = filter(
            scan(schema),
            PlanExpr::CaseExpr {
                operand: None,
                when_clauses: vec![(cond, lit(ScalarValue::Int64(1)))],
                else_result: Some(Box::new(lit(ScalarValue::Float64(2.5)))),
                span: None,
            },
        );
        let plan = run(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = plan else {
            panic!()
        };
        let PlanExpr::CaseExpr {
            when_clauses,
            else_result,
            ..
        } = predicate
        else {
            panic!()
        };
        // THEN side should be wrapped in Cast to Float64.
        assert!(matches!(
            when_clauses[0].1,
            PlanExpr::Cast {
                data_type: DataType::Float64,
                ..
            }
        ));
        // ELSE side is already Float64 — no cast.
        assert!(matches!(
            else_result.as_deref().unwrap(),
            PlanExpr::Literal {
                value: ScalarValue::Float64(_),
                ..
            }
        ));
    }

    #[test]
    fn join_condition_coerces_int_widths() {
        let left_schema = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        let right_schema = vec![ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let plan = LogicalPlan::Join {
            left: Box::new(scan(left_schema)),
            right: Box::new(scan(right_schema)),
            join_type: ast::JoinType::Inner,
            condition: JoinCondition::On(PlanExpr::BinaryOp {
                left: Box::new(col(0, "id")),
                op: ast::BinaryOp::Eq,
                right: Box::new(col(1, "id")),
                span: None,
            }),
            dynamic_filter_ids: Vec::new(),
        };
        let plan = run(plan).unwrap();
        let LogicalPlan::Join {
            condition: JoinCondition::On(expr),
            ..
        } = plan
        else {
            panic!()
        };
        let PlanExpr::BinaryOp { left, .. } = expr else {
            panic!()
        };
        assert!(matches!(
            left.as_ref(),
            PlanExpr::Cast {
                data_type: DataType::Int64,
                ..
            }
        ));
    }

    // --- Parameter inference ---

    fn param(index: usize) -> PlanExpr {
        PlanExpr::Parameter {
            index,
            type_hint: None,
            span: None,
        }
    }

    fn run_with_ctx(plan: LogicalPlan) -> Result<(LogicalPlan, AnalyzerContext), PlanError> {
        let mut ctx = AnalyzerContext::new();
        let plan = Analyzer::new(vec![Box::new(TypeCoercion::new())]).run(plan, &mut ctx)?;
        Ok((plan, ctx))
    }

    #[test]
    fn direct_cast_hints_preserve_the_first_parameter_type() {
        let plan = LogicalPlan::Projection {
            input: Box::new(scan(vec![])),
            exprs: vec![
                cast_to(&DataType::Int64, param(1)),
                cast_to(&DataType::Utf8, param(1)),
            ],
            schema: vec![],
        };

        let (_, ctx) = run_with_ctx(plan).unwrap();

        assert_eq!(ctx.param_types.get(&1), Some(&DataType::Int64));
    }

    #[test]
    fn parameter_inferred_from_date_column_sibling() {
        let schema = vec![ColumnInfo {
            name: "l_shipdate".into(),
            data_type: DataType::Date32,
            nullable: false,
        }];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(col(0, "l_shipdate")),
                op: ast::BinaryOp::LtEq,
                right: Box::new(param(1)),
                span: None,
            },
        );
        let (_, ctx) = run_with_ctx(plan).unwrap();
        assert_eq!(ctx.param_types.get(&1), Some(&DataType::Date32));
    }

    #[test]
    fn parameter_in_list_inferred_from_tested_expr() {
        let schema = vec![ColumnInfo {
            name: "n".into(),
            data_type: DataType::Int64,
            nullable: false,
        }];
        let plan = filter(
            scan(schema),
            PlanExpr::InList {
                expr: Box::new(col(0, "n")),
                list: vec![param(1), lit(ScalarValue::Int64(100))],
                negated: false,
                span: None,
            },
        );
        let (_, ctx) = run_with_ctx(plan).unwrap();
        assert_eq!(ctx.param_types[&1], DataType::Int64);
    }

    #[test]
    fn isolated_parameter_defaults_to_utf8() {
        // SELECT $1 — no surrounding context.
        let plan = LogicalPlan::Projection {
            input: Box::new(scan(vec![ColumnInfo {
                name: "a".into(),
                data_type: DataType::Int32,
                nullable: false,
            }])),
            exprs: vec![param(1)],
            schema: vec![ColumnInfo {
                name: "$1".into(),
                data_type: DataType::Utf8,
                nullable: true,
            }],
        };
        let (_, ctx) = run_with_ctx(plan).unwrap();
        assert_eq!(ctx.param_types.get(&1), Some(&DataType::Utf8));
    }

    #[test]
    fn mod_with_a_parameter_has_no_type_until_it_is_bound() {
        // SELECT k FROM t WHERE mod(k, $1) = 1, with k INTEGER.
        let schema = vec![ColumnInfo {
            name: "k".into(),
            data_type: DataType::Int32,
            nullable: true,
        }];
        // A bound integer is a BIGINT literal, so INTEGER would be wrong.
        let call = PlanExpr::Function {
            order_by: None,
            name: "mod".into(),
            args: vec![col(0, "k"), param(1)],
            distinct: false,
            span: None,
        };
        assert_eq!(plan_expr_type(&call, &schema), None);
        let predicate = PlanExpr::BinaryOp {
            left: Box::new(call),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Int64(1))),
            span: None,
        };
        let (_, ctx) = run_with_ctx(filter(scan(schema), predicate)).unwrap();
        assert_eq!(ctx.param_types.get(&1), Some(&DataType::Int32));
    }

    #[test]
    fn unresolved_parameter_below_project_set_and_window_is_defaulted() {
        let schema = vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        // A parameter among the SRF arguments, and one in a window argument
        // below it: both must be reached by the default-type walk.
        let window = LogicalPlan::Window {
            input: Box::new(scan(schema.clone())),
            functions: vec![crate::plan::WindowFunctionDef {
                name: "SUM".into(),
                args: vec![param(2)],
                partition_by: vec![],
                order_by: vec![],
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "s".into(),
            }],
        };
        let plan = LogicalPlan::ProjectSet {
            input: Box::new(window),
            srfs: vec![(crate::plan::SrfKind::Unnest, param(1))],
            schema: schema.clone(),
        };
        let walked = default_unresolved_parameters(plan, &mut AnalyzerContext::new());
        let mut untyped = 0;
        walk_plan_exprs(walked, &mut |e| {
            if matches!(
                e,
                PlanExpr::Parameter {
                    type_hint: None,
                    ..
                }
            ) {
                untyped += 1;
            }
            e
        });
        // The default pass records a type for each, so none is left untyped
        // in the context either.
        let mut ctx = AnalyzerContext::new();
        let plan = LogicalPlan::ProjectSet {
            input: Box::new(scan(schema.clone())),
            srfs: vec![(crate::plan::SrfKind::Unnest, param(1))],
            schema,
        };
        default_unresolved_parameters(plan, &mut ctx);
        assert_eq!(untyped, 0);
        assert_eq!(ctx.param_types.get(&1), Some(&DataType::Utf8));
    }

    #[test]
    fn a_parameter_in_a_window_takes_the_type_of_the_other_operand() {
        // sum(a + $1) OVER (PARTITION BY a > $2 ORDER BY a * $3), a INTEGER.
        let schema = vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int32,
            nullable: false,
        }];
        let with_param = |op, id| PlanExpr::BinaryOp {
            left: Box::new(col(0, "a")),
            op,
            right: Box::new(param(id)),
            span: None,
        };
        let plan = LogicalPlan::Window {
            input: Box::new(scan(schema)),
            functions: vec![crate::plan::WindowFunctionDef {
                name: "SUM".into(),
                args: vec![with_param(ast::BinaryOp::Plus, 1)],
                partition_by: vec![with_param(ast::BinaryOp::Gt, 2)],
                order_by: vec![SortExpr {
                    expr: with_param(ast::BinaryOp::Multiply, 3),
                    asc: true,
                    nulls_first: false,
                }],
                frame: arneb_sql_parser::ast::WindowFrame::Range,
                ignore_nulls: false,
                distinct: false,
                arg_order: vec![],
                output_name: "s".into(),
            }],
        };
        let mut ctx = AnalyzerContext::new();
        Analyzer::new(vec![Box::new(TypeCoercion::new())])
            .run(plan, &mut ctx)
            .unwrap();
        for id in 1..=3 {
            assert_eq!(ctx.param_types.get(&id), Some(&DataType::Int32), "${id}");
        }
    }

    #[test]
    fn parameter_conflicting_inferences_errors() {
        // WHERE l_shipdate <= $1 AND l_orderkey = $1
        // where l_shipdate: Date32 and l_orderkey: Int64.
        let schema = vec![
            ColumnInfo {
                name: "l_shipdate".into(),
                data_type: DataType::Date32,
                nullable: false,
            },
            ColumnInfo {
                name: "l_orderkey".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
        ];
        let plan = filter(
            scan(schema),
            PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(col(0, "l_shipdate")),
                    op: ast::BinaryOp::LtEq,
                    right: Box::new(param(1)),
                    span: None,
                }),
                op: ast::BinaryOp::And,
                right: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(col(1, "l_orderkey")),
                    op: ast::BinaryOp::Eq,
                    right: Box::new(param(1)),
                    span: None,
                }),
                span: None,
            },
        );
        let err = run_with_ctx(plan).unwrap_err();
        assert!(
            matches!(err, PlanError::ParameterTypeConflict { index: 1, .. }),
            "got: {err:?}"
        );
    }

    #[test]
    fn union_branches_aligned_via_cast_projection() {
        // Branch A: a: Int32; Branch B: a: Int64. Supertype Int64;
        // Branch A gets wrapped in a Projection that casts a → Int64.
        let left = scan(vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int32,
            nullable: false,
        }]);
        let right = scan(vec![ColumnInfo {
            name: "a".into(),
            data_type: DataType::Int64,
            nullable: false,
        }]);
        let plan = LogicalPlan::UnionAll {
            inputs: vec![left, right],
        };
        let plan = run(plan).unwrap();
        let LogicalPlan::UnionAll { inputs } = plan else {
            panic!()
        };
        assert_eq!(inputs.len(), 2);
        // Branch 0 should be wrapped in a Projection containing a Cast.
        match &inputs[0] {
            LogicalPlan::Projection { exprs, .. } => {
                assert!(matches!(
                    &exprs[0],
                    PlanExpr::Cast {
                        data_type: DataType::Int64,
                        ..
                    }
                ));
            }
            other => panic!("expected Projection, got {other:?}"),
        }
        assert!(matches!(&inputs[1], LogicalPlan::TableScan { .. }));
    }

    /// A semi and an anti join of `l(a INTEGER, b BIGINT)` with
    /// `r(c BIGINT, d <key type>)` on `a = d`, coerced: the left key, the
    /// right key and the residual (`b <> c`) of each.
    fn coerced_semi_joins(key: DataType) -> Vec<(PlanExpr, PlanExpr, Option<PlanExpr>)> {
        let column = |name: &str, data_type: DataType| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        };
        let left = scan(vec![
            column("a", DataType::Int32),
            column("b", DataType::Int64),
        ]);
        let right = scan(vec![column("c", DataType::Int64), column("d", key)]);
        let residual = PlanExpr::BinaryOp {
            left: Box::new(col(1, "b")),
            op: ast::BinaryOp::NotEq,
            right: Box::new(col(2, "c")),
            span: None,
        };
        let plans = [
            LogicalPlan::SemiJoin {
                left: Box::new(left.clone()),
                right: Box::new(right.clone()),
                left_key: col(0, "a"),
                right_key: col(1, "d"),
                residual: Some(residual.clone()),
                dynamic_filter_ids: Vec::new(),
                probe_side_filter_ids: Vec::new(),
            },
            LogicalPlan::AntiJoin {
                left: Box::new(left),
                right: Box::new(right),
                left_key: col(0, "a"),
                right_key: col(1, "d"),
                residual: Some(residual),
                probe_side_filter_ids: Vec::new(),
            },
        ];
        plans
            .into_iter()
            .map(|plan| match run(plan).unwrap() {
                LogicalPlan::SemiJoin {
                    left_key,
                    right_key,
                    residual,
                    ..
                }
                | LogicalPlan::AntiJoin {
                    left_key,
                    right_key,
                    residual,
                    ..
                } => (left_key, right_key, residual),
                other => panic!("still a semi or anti join: {other}"),
            })
            .collect()
    }

    /// The keys of `a IN (SELECT d ...)` get the common type of `a = d`. The
    /// right key still reads its own input, where `d` is column 1, and the
    /// residual the joined row, where `c` is column 2.
    #[test]
    fn semi_join_keys_of_two_types_get_one_type() {
        for (key, common) in [
            (DataType::Int64, DataType::Int64),
            (DataType::Float64, DataType::Float64),
            (dec(12, 2), dec(12, 2)),
        ] {
            for (left_key, right_key, residual) in coerced_semi_joins(key) {
                assert_eq!(left_key, cast_to(&common, col(0, "a")));
                assert_eq!(right_key, col(1, "d"));
                let Some(PlanExpr::BinaryOp { left, right, .. }) = residual else {
                    panic!("the residual is a comparison: {residual:?}");
                };
                assert_eq!((*left, *right), (col(1, "b"), col(2, "c")));
            }
        }
        // Both keys are cast when neither has the common type.
        for (left_key, right_key, _) in coerced_semi_joins(dec(5, 2)) {
            assert_eq!(left_key, cast_to(&dec(12, 2), col(0, "a")));
            assert_eq!(right_key, cast_to(&dec(12, 2), col(1, "d")));
        }
    }

    /// `predicate` over `t(ns, us, ms)`, timestamps of these units, coerced.
    fn coerced_timestamps(predicate: PlanExpr) -> String {
        use arneb_common::types::TimeUnit::*;
        let columns = [("ns", Nanosecond), ("us", Microsecond), ("ms", Millisecond)];
        let schema = columns.map(|(name, unit)| ColumnInfo {
            name: name.into(),
            data_type: DataType::Timestamp {
                unit,
                timezone: None,
            },
            nullable: true,
        });
        match run(filter(scan(schema.to_vec()), predicate)).unwrap() {
            LogicalPlan::Filter { predicate, .. } => predicate.to_string(),
            other => panic!("{other}"),
        }
    }

    fn micros(value: i64) -> PlanExpr {
        lit(ScalarValue::Timestamp {
            value,
            unit: arneb_common::types::TimeUnit::Microsecond,
            timezone: None,
        })
    }

    /// 9999-12-31, which nanoseconds cannot hold.
    const FAR: i64 = 253_402_214_400_000_000;
    const LAST: &str = "TIMESTAMP(9223372036854775807, Nanosecond)";

    #[test]
    fn between_with_timestamps_of_other_units() {
        let between = |expr, low, high, negated| {
            coerced_timestamps(PlanExpr::Between {
                expr: Box::new(expr),
                negated,
                low: Box::new(low),
                high: Box::new(high),
                span: None,
            })
        };
        // Bounds with an exact value in the unit of a column stay bounds.
        assert_eq!(
            between(col(0, "ns"), micros(1), micros(2), false),
            "ns BETWEEN TIMESTAMP(1000, Nanosecond) AND TIMESTAMP(2000, Nanosecond)"
        );
        assert_eq!(
            between(col(0, "ns"), micros(1), micros(FAR), false),
            format!("ns >= TIMESTAMP(1000, Nanosecond) AND ns <= {LAST}")
        );
        assert_eq!(
            between(col(0, "ns"), micros(1), micros(FAR), true),
            format!("ns < TIMESTAMP(1000, Nanosecond) OR ns > {LAST}")
        );
        assert_eq!(
            between(col(2, "ms"), micros(1_500), micros(2_500), false),
            "ms > TIMESTAMP(1, Millisecond) AND ms <= TIMESTAMP(2, Millisecond)"
        );
        // Each bound gets the type of its own pair: `us` meets the far date
        // in microseconds although the other bound is in nanoseconds.
        assert_eq!(
            between(col(1, "us"), col(0, "ns"), micros(FAR), false),
            format!(
                "CAST(us AS Timestamp(Nanosecond)) >= ns AND us <= TIMESTAMP({FAR}, Microsecond)"
            )
        );
    }

    #[test]
    fn in_list_with_timestamps_of_other_units() {
        let in_list = |expr, list, negated| {
            coerced_timestamps(PlanExpr::InList {
                expr: Box::new(expr),
                list,
                negated,
                span: None,
            })
        };
        // One list, whatever its length, without the date that equals nothing.
        assert_eq!(
            in_list(col(0, "ns"), vec![micros(1), micros(FAR), micros(2)], false),
            "ns IN (TIMESTAMP(1000, Nanosecond), TIMESTAMP(2000, Nanosecond))"
        );
        // Nothing else in the list: false, or NULL for a NULL.
        assert_eq!(
            in_list(col(0, "ns"), vec![micros(FAR), micros(-FAR)], false),
            format!("ns > {LAST}")
        );
        assert_eq!(
            in_list(col(0, "ns"), vec![micros(FAR)], true),
            format!("ns <= {LAST}")
        );
        // A NULL item stays: `NOT IN` is then never true.
        let null = cast_to(
            &plan_expr_type(&micros(0), &[]).unwrap(),
            lit(ScalarValue::Null),
        );
        assert!(in_list(col(0, "ns"), vec![micros(FAR), null], true).contains("NULL"));
        assert_eq!(
            in_list(micros(FAR), vec![col(0, "ns"), col(1, "us")], false),
            format!("ns > {LAST} OR TIMESTAMP({FAR}, Microsecond) IN (us)")
        );
    }

    #[test]
    fn simple_case_with_timestamps_of_other_units() {
        let case = |values: Vec<PlanExpr>| {
            coerced_timestamps(PlanExpr::CaseExpr {
                operand: Some(Box::new(col(0, "ns"))),
                when_clauses: values
                    .into_iter()
                    .map(|value| (value, lit(ScalarValue::Boolean(true))))
                    .collect(),
                else_result: None,
                span: None,
            })
        };
        assert_eq!(
            case(vec![micros(1)]),
            "CASE ns WHEN TIMESTAMP(1000, Nanosecond) THEN true END"
        );
        assert_eq!(
            case(vec![micros(1), micros(FAR)]),
            format!("CASE WHEN ns = TIMESTAMP(1000, Nanosecond) THEN true WHEN ns > {LAST} THEN true END")
        );
    }

    #[test]
    fn a_far_literal_as_a_semi_join_key() {
        let right = scan(vec![ColumnInfo {
            name: "ns".into(),
            data_type: DataType::Timestamp {
                unit: arneb_common::types::TimeUnit::Nanosecond,
                timezone: None,
            },
            nullable: true,
        }]);
        for (literal, left, right_key) in [
            (
                micros(1),
                "TIMESTAMP(1000, Nanosecond)".to_string(),
                "ns".to_string(),
            ),
            (micros(FAR), "true".to_string(), format!("ns > {LAST}")),
        ] {
            let plan = LogicalPlan::AntiJoin {
                left: Box::new(scan(date_schema())),
                right: Box::new(right.clone()),
                left_key: literal,
                right_key: col(0, "ns"),
                residual: None,
                probe_side_filter_ids: Vec::new(),
            };
            let LogicalPlan::AntiJoin {
                left_key,
                right_key: key,
                ..
            } = run(plan).unwrap()
            else {
                panic!("still an anti join")
            };
            assert_eq!((left_key.to_string(), key.to_string()), (left, right_key));
        }
    }

    /// Plain columns as keys can be partitioned on and filter scans.
    #[test]
    fn semi_join_keys_of_one_type_stay_plain_columns() {
        for (left_key, right_key, _) in coerced_semi_joins(DataType::Int32) {
            assert_eq!((left_key, right_key), (col(0, "a"), col(1, "d")));
        }
    }
}
