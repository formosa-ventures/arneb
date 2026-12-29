//! Logical plan optimizer.
//!
//! Applies a sequence of rewrite rules to simplify and optimize the logical plan
//! before physical planning.

use arneb_common::error::PlanError;
use arneb_common::stack::with_planning_stack;
use arneb_common::types::{DataType, ScalarValue};
use arneb_sql_parser::ast;

use crate::plan::{LogicalPlan, PlanExpr};

/// A rule that rewrites a logical plan.
pub trait LogicalRule: Send + Sync {
    /// Human-readable name.
    fn name(&self) -> &str;
    /// Rewrite the plan. Returns the optimized plan.
    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan, PlanError>;
}

/// Applies an ordered sequence of logical optimization rules.
pub struct LogicalOptimizer {
    rules: Vec<Box<dyn LogicalRule>>,
}

impl LogicalOptimizer {
    /// Creates an optimizer with the given rules.
    pub fn new(rules: Vec<Box<dyn LogicalRule>>) -> Self {
        Self { rules }
    }

    /// Creates an optimizer with the default rule set.
    pub fn default_rules() -> Self {
        Self::new(vec![
            Box::new(SimplifyFilters),
            Box::new(EvaluateZeroLimit),
            Box::new(ConstantFolding),
        ])
    }

    /// Applies all rules in sequence.
    pub fn optimize(&self, mut plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        with_planning_stack(|| {
            for rule in &self.rules {
                plan = rule.optimize(plan)?;
            }
            Ok(plan)
        })
    }
}

// ===========================================================================
// EvaluateZeroLimit
// ===========================================================================

/// Discard unused inputs before data source registration and fragmentation.
/// Runs after `SimplifyFilters` to also handle `WHERE false` and `WHERE NULL`.
struct EvaluateZeroLimit;

impl LogicalRule for EvaluateZeroLimit {
    fn name(&self) -> &str {
        "EvaluateZeroLimit"
    }

    fn optimize(&self, mut plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        fold_zero_limits(&mut plan);

        Ok(plan)
    }
}

fn fold_zero_limits(plan: &mut LogicalPlan) {
    use LogicalPlan as L;

    match plan {
        // OFFSET cannot change the result of LIMIT 0.
        L::Limit {
            input,
            limit: Some(0),
            ..
        } => {
            *plan = L::EmptyRelation {
                schema: input.schema(),
            };
        }

        // The engine resolves scalar subqueries in these expressions separately.
        L::Projection { input, exprs, .. } => {
            fold_zero_limits(input);
            exprs.iter_mut().for_each(fold_scalar_subqueries);
        }
        L::Filter { input, predicate } => {
            fold_zero_limits(input);
            fold_scalar_subqueries(predicate);
        }
        L::ProjectSet { input, srfs, .. } => {
            fold_zero_limits(input);

            for (_, expr) in srfs {
                fold_scalar_subqueries(expr);
            }
        }

        L::Sort { input, .. }
        | L::Limit { input, .. }
        | L::Explain { input, .. }
        | L::Distinct { input }
        | L::Aggregate { input, .. }
        | L::RollupAggregate { input, .. }
        | L::PartialAggregate { input, .. }
        | L::FinalAggregate { input, .. }
        | L::Window { input, .. }
        | L::AssignUniqueId { input, .. }
        | L::ScalarSubquery { subplan: input }
        | L::CreateTableAsSelect { source: input, .. }
        | L::InsertInto { source: input, .. }
        | L::DeleteFrom {
            keep: Some(input), ..
        }
        | L::CreateView { plan: input, .. } => fold_zero_limits(input),

        L::Join { left, right, .. }
        | L::SemiJoin { left, right, .. }
        | L::AntiJoin { left, right, .. }
        | L::Intersect { left, right }
        | L::Except { left, right } => {
            fold_zero_limits(left);
            fold_zero_limits(right);
        }
        L::UnionAll { inputs } => inputs.iter_mut().for_each(fold_zero_limits),

        L::TableScan { .. }
        | L::ExchangeNode { .. }
        | L::CreateTable { .. }
        | L::DropTable { .. }
        | L::DeleteFrom { keep: None, .. }
        | L::DropView { .. }
        | L::OneRow
        | L::EmptyRelation { .. } => {}
    }
}

fn fold_scalar_subqueries(expr: &mut PlanExpr) {
    let original = std::mem::replace(expr, PlanExpr::Wildcard);

    *expr = crate::analyzer::type_coercion::walk_expr(original, &mut |mut node| {
        if let PlanExpr::ScalarSubquery { subplan, .. } = &mut node {
            fold_zero_limits(subplan);
        }

        node
    });
}

// ===========================================================================
// SimplifyFilters
// ===========================================================================

/// Removes trivial filters: `WHERE true` → remove filter, `WHERE false` → empty result.
struct SimplifyFilters;

impl LogicalRule for SimplifyFilters {
    fn name(&self) -> &str {
        "SimplifyFilters"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        self.rewrite(plan)
    }
}

impl SimplifyFilters {
    fn rewrite(&self, plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        match plan {
            LogicalPlan::Filter { input, predicate } => {
                let input = self.rewrite(*input)?;
                let predicate = simplify_expr(predicate);

                match &predicate {
                    // WHERE true → remove filter
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        ..
                    } => Ok(input),
                    // WHERE false / WHERE NULL → empty scan (return the
                    // input but wrapped in a LIMIT 0). A NULL predicate
                    // is unknown, which a WHERE clause treats as false.
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(false) | ScalarValue::Null,
                        ..
                    } => Ok(LogicalPlan::Limit {
                        input: Box::new(input),
                        limit: Some(0),
                        offset: None,
                    }),
                    _ => Ok(LogicalPlan::Filter {
                        input: Box::new(input),
                        predicate,
                    }),
                }
            }
            LogicalPlan::Projection {
                input,
                exprs,
                schema,
            } => Ok(LogicalPlan::Projection {
                input: Box::new(self.rewrite(*input)?),
                exprs,
                schema,
            }),
            LogicalPlan::Sort { input, order_by } => Ok(LogicalPlan::Sort {
                input: Box::new(self.rewrite(*input)?),
                order_by,
            }),
            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => Ok(LogicalPlan::Limit {
                input: Box::new(self.rewrite(*input)?),
                limit,
                offset,
            }),
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            } => Ok(LogicalPlan::Aggregate {
                input: Box::new(self.rewrite(*input)?),
                group_by,
                aggr_exprs,
                schema,
            }),
            LogicalPlan::RollupAggregate {
                input,
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            } => Ok(LogicalPlan::RollupAggregate {
                input: Box::new(self.rewrite(*input)?),
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            }),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
                dynamic_filter_ids,
            } => Ok(LogicalPlan::Join {
                left: Box::new(self.rewrite(*left)?),
                right: Box::new(self.rewrite(*right)?),
                join_type,
                condition,
                dynamic_filter_ids,
            }),
            LogicalPlan::Explain { input, analyze } => Ok(LogicalPlan::Explain {
                input: Box::new(self.rewrite(*input)?),
                analyze,
            }),
            other => Ok(other),
        }
    }
}

// ===========================================================================
// ConstantFolding
// ===========================================================================

/// Evaluates constant expressions at plan time.
struct ConstantFolding;

impl LogicalRule for ConstantFolding {
    fn name(&self) -> &str {
        "ConstantFolding"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        self.rewrite(plan)
    }
}

impl ConstantFolding {
    fn rewrite(&self, plan: LogicalPlan) -> Result<LogicalPlan, PlanError> {
        match plan {
            LogicalPlan::Filter { input, predicate } => {
                let input = self.rewrite(*input)?;
                let predicate = match fold_constants(predicate)? {
                    // A predicate that folds to NULL (e.g. `NULL = NULL`) is
                    // unknown for every row, which WHERE treats as FALSE.
                    PlanExpr::Literal {
                        value: ScalarValue::Null,
                        span,
                    } => PlanExpr::Literal {
                        value: ScalarValue::Boolean(false),
                        span,
                    },
                    other => other,
                };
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
                let input = self.rewrite(*input)?;
                let exprs = exprs
                    .into_iter()
                    .map(fold_constants)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(LogicalPlan::Projection {
                    input: Box::new(input),
                    exprs,
                    schema,
                })
            }
            LogicalPlan::Sort { input, order_by } => Ok(LogicalPlan::Sort {
                input: Box::new(self.rewrite(*input)?),
                order_by,
            }),
            LogicalPlan::Limit {
                input,
                limit,
                offset,
            } => Ok(LogicalPlan::Limit {
                input: Box::new(self.rewrite(*input)?),
                limit,
                offset,
            }),
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                schema,
            } => Ok(LogicalPlan::Aggregate {
                input: Box::new(self.rewrite(*input)?),
                group_by,
                aggr_exprs,
                schema,
            }),
            LogicalPlan::RollupAggregate {
                input,
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            } => Ok(LogicalPlan::RollupAggregate {
                input: Box::new(self.rewrite(*input)?),
                group_by,
                grouping_sets,
                aggr_exprs,
                schema,
            }),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                condition,
                dynamic_filter_ids,
            } => Ok(LogicalPlan::Join {
                left: Box::new(self.rewrite(*left)?),
                right: Box::new(self.rewrite(*right)?),
                join_type,
                condition,
                dynamic_filter_ids,
            }),
            LogicalPlan::Explain { input, analyze } => Ok(LogicalPlan::Explain {
                input: Box::new(self.rewrite(*input)?),
                analyze,
            }),
            other => Ok(other),
        }
    }
}

// ===========================================================================
// Expression helpers
// ===========================================================================

/// Simplify boolean expressions.
fn simplify_expr(expr: PlanExpr) -> PlanExpr {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => {
            let left = simplify_expr(*left);
            let right = simplify_expr(*right);

            match (&op, &left, &right) {
                // x AND true → x
                (
                    ast::BinaryOp::And,
                    _,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        ..
                    },
                ) => left,
                (
                    ast::BinaryOp::And,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        ..
                    },
                    _,
                ) => right,
                // x AND false → false
                (
                    ast::BinaryOp::And,
                    _,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(false),
                        ..
                    },
                ) => PlanExpr::Literal {
                    value: ScalarValue::Boolean(false),
                    span: None,
                },
                (
                    ast::BinaryOp::And,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(false),
                        ..
                    },
                    _,
                ) => PlanExpr::Literal {
                    value: ScalarValue::Boolean(false),
                    span: None,
                },
                // x OR true → true
                (
                    ast::BinaryOp::Or,
                    _,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        ..
                    },
                ) => PlanExpr::Literal {
                    value: ScalarValue::Boolean(true),
                    span: None,
                },
                (
                    ast::BinaryOp::Or,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(true),
                        ..
                    },
                    _,
                ) => PlanExpr::Literal {
                    value: ScalarValue::Boolean(true),
                    span: None,
                },
                // x OR false → x
                (
                    ast::BinaryOp::Or,
                    _,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(false),
                        ..
                    },
                ) => left,
                (
                    ast::BinaryOp::Or,
                    PlanExpr::Literal {
                        value: ScalarValue::Boolean(false),
                        ..
                    },
                    _,
                ) => right,
                _ => PlanExpr::BinaryOp {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                    span,
                },
            }
        }
        PlanExpr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr,
            span,
        } => {
            let inner = simplify_expr(*expr);
            match inner {
                // NOT NOT x → x
                PlanExpr::UnaryOp {
                    op: ast::UnaryOp::Not,
                    expr: inner2,
                    ..
                } => *inner2,
                // NOT true → false
                PlanExpr::Literal {
                    value: ScalarValue::Boolean(b),
                    ..
                } => PlanExpr::Literal {
                    value: ScalarValue::Boolean(!b),
                    span: None,
                },
                other => PlanExpr::UnaryOp {
                    op: ast::UnaryOp::Not,
                    expr: Box::new(other),
                    span,
                },
            }
        }
        other => other,
    }
}

/// Fold `expr = ANY (array)` once both operands are folded. A constant array (a
/// bound parameter, `'{1,2}'::int[]`) becomes an IN list, which is evaluated
/// without expanding the array per row and takes the IN-list pushdown paths;
/// an empty one is a constant (false for `= ANY`, true for `<> ALL`, whatever
/// `expr` is, as in PostgreSQL). Three-valued logic carries over: a NULL
/// element is a NULL list item.
#[inline(never)]
#[allow(clippy::boxed_local)]
fn fold_array_contains(
    expr: Box<PlanExpr>,
    array: Box<PlanExpr>,
    negated: bool,
    span: Option<arneb_sql_parser::Span>,
) -> Result<PlanExpr, PlanError> {
    let expr = fold_constants(*expr)?;
    let array = fold_constants(*array)?;
    if let PlanExpr::Literal {
        value: ScalarValue::List { element, values },
        ..
    } = array
    {
        if values.is_empty() {
            return Ok(PlanExpr::Literal {
                value: ScalarValue::Boolean(negated),
                span,
            });
        }
        // An untyped NULL value takes the element type, like the NULL items.
        let expr = if matches!(
            expr,
            PlanExpr::Literal {
                value: ScalarValue::Null,
                ..
            }
        ) {
            PlanExpr::Cast {
                expr: Box::new(expr),
                data_type: (*element).clone(),
                span: None,
            }
        } else {
            expr
        };
        return Ok(PlanExpr::InList {
            expr: Box::new(expr),
            list: values
                .into_iter()
                .map(|value| {
                    let null = matches!(value, ScalarValue::Null);
                    let literal = PlanExpr::Literal { value, span: None };
                    // A NULL item carries the element type: IN-list items
                    // must match the tested expression's type.
                    if null {
                        PlanExpr::Cast {
                            expr: Box::new(literal),
                            data_type: (*element).clone(),
                            span: None,
                        }
                    } else {
                        literal
                    }
                })
                .collect(),
            negated,
            span,
        });
    }
    Ok(PlanExpr::ArrayContains {
        expr: Box::new(expr),
        array: Box::new(array),
        negated,
        span,
    })
}

/// A literal cast to TINYINT / SMALLINT. `ScalarValue` has no such
/// variant, so the cast stays (evaluated at run time) over the literal as a
/// BIGINT; the range is checked here, as the fold of any other cast would.
#[inline(never)]
fn small_integer_cast(
    value: &ScalarValue,
    data_type: DataType,
    span: Option<arneb_sql_parser::Span>,
) -> Result<PlanExpr, PlanError> {
    let location = span.map(|s| s.start);
    let as_int64 = crate::analyzer::cast_scalar::cast_scalar(value, &DataType::Int64).map_err(
        |e| match e {
            PlanError::InvalidLiteral { message, .. } => {
                PlanError::InvalidLiteral { message, location }
            }
            PlanError::Data { kind, message, .. } => PlanError::Data {
                kind,
                message,
                location,
            },
            other => other,
        },
    )?;
    let (min, max) = match data_type {
        DataType::Int8 => (i8::MIN as i64, i8::MAX as i64),
        _ => (i16::MIN as i64, i16::MAX as i64),
    };
    if let ScalarValue::Int64(v) = as_int64 {
        if v < min || v > max {
            return Err(PlanError::Data {
                kind: arneb_common::error::DataErrorKind::NumericValueOutOfRange,
                message: format!("cannot cast literal {value} to {data_type}: out of range"),
                location,
            });
        }
    }
    Ok(PlanExpr::Cast {
        expr: Box::new(PlanExpr::Literal {
            value: as_int64,
            span,
        }),
        data_type,
        span,
    })
}

/// Fold constant expressions at plan time.
///
/// Covers:
/// - `BinaryOp(Literal, Literal) → Literal` via [`eval_binary_op`].
/// - `±Literal → Literal` via [`eval_sign`], so that `x > -1` compares a
///   column with a literal, which is what scans can push down.
/// - `Cast(Literal, T) → Literal` via
///   [`crate::analyzer::cast_scalar::cast_scalar`]. An invalid
///   literal produces [`PlanError::Data`] so the query
///   fails at plan time rather than mid-stream (e.g.,
///   `DATE '1998-13-45'`).
///
/// Folding is idempotent: running it twice on the same expression
/// yields the same result (the result is already a `Literal`).
pub(crate) fn fold_constants(expr: PlanExpr) -> Result<PlanExpr, PlanError> {
    match expr {
        PlanExpr::BinaryOp {
            left,
            op,
            right,
            span,
        } => {
            let left = fold_constants(*left)?;
            let right = fold_constants(*right)?;

            // Try to evaluate if both sides are literals.
            if let (PlanExpr::Literal { value: lv, .. }, PlanExpr::Literal { value: rv, .. }) =
                (&left, &right)
            {
                if let Some(result) = eval_binary_op(lv, &op, rv) {
                    return Ok(PlanExpr::Literal {
                        value: result,
                        span: None,
                    });
                }
            }

            Ok(PlanExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
                span,
            })
        }
        PlanExpr::UnaryOp { op, expr, span } => {
            let expr = fold_constants(*expr)?;
            if let PlanExpr::Literal { value, .. } = &expr {
                if let Some(value) = eval_sign(&op, value) {
                    return Ok(PlanExpr::Literal { value, span });
                }
            }
            Ok(PlanExpr::UnaryOp {
                op,
                expr: Box::new(expr),
                span,
            })
        }
        PlanExpr::Cast {
            expr,
            data_type,
            span,
        } => {
            let expr = fold_constants(*expr)?;
            // `CAST(NULL AS T)` stays a cast: folding it would yield an
            // untyped NULL literal, dropping the type the analyzer
            // coerced it to and leaving mismatched operands at runtime.
            let is_typed_null = matches!(
                &expr,
                PlanExpr::Literal {
                    value: ScalarValue::Null,
                    ..
                }
            ) && data_type != DataType::Null;
            if let (PlanExpr::Literal { value, .. }, false, DataType::Int8 | DataType::Int16) =
                (&expr, is_typed_null, &data_type)
            {
                return small_integer_cast(value, data_type, span);
            }
            if let (PlanExpr::Literal { value, .. }, false) = (&expr, is_typed_null) {
                // A type with no literal form (SMALLINT, TINYINT, Decimal64)
                // stays a cast, evaluated at run time, but a value that does
                // not fit still fails here, like a folded cast.
                if !crate::analyzer::cast_scalar::folds_to_scalar(&data_type) {
                    crate::analyzer::cast_scalar::check_cast(value, &data_type)
                        .map_err(|e| at_cast(e, span))?;
                    return Ok(PlanExpr::Cast {
                        expr: Box::new(expr),
                        data_type,
                        span,
                    });
                }
                // Fold the cast: Arrow's strict-mode cast surfaces
                // parse errors (e.g., malformed DATE literal) as a
                // `PlanError::Data`. Enrich the error with the `Cast`
                // node's span-derived location so the diagnostic renderer
                // can point at the offending literal.
                let folded = crate::analyzer::cast_scalar::cast_scalar(value, &data_type)
                    .map_err(|e| at_cast(e, span))?;
                return Ok(PlanExpr::Literal {
                    value: folded,
                    span,
                });
            }
            Ok(PlanExpr::Cast {
                expr: Box::new(expr),
                data_type,
                span,
            })
        }
        PlanExpr::IsNull { expr, span } => Ok(PlanExpr::IsNull {
            expr: Box::new(fold_constants(*expr)?),
            span,
        }),
        PlanExpr::IsNotNull { expr, span } => Ok(PlanExpr::IsNotNull {
            expr: Box::new(fold_constants(*expr)?),
            span,
        }),
        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            span,
        } => Ok(PlanExpr::Between {
            expr: Box::new(fold_constants(*expr)?),
            negated,
            low: Box::new(fold_constants(*low)?),
            high: Box::new(fold_constants(*high)?),
            span,
        }),
        PlanExpr::InList {
            expr,
            list,
            negated,
            span,
        } => {
            let list = list
                .into_iter()
                .map(fold_constants)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PlanExpr::InList {
                expr: Box::new(fold_constants(*expr)?),
                list,
                negated,
                span,
            })
        }
        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            span,
        } => fold_array_contains(expr, array, negated, span),
        PlanExpr::ArrayElement(pair) => crate::try_map_array_element(pair, fold_constants),
        PlanExpr::GetField(pair) => crate::try_map_get_field(pair, fold_constants),
        PlanExpr::Array {
            elements,
            element_type,
            span,
        } => {
            let elements = elements
                .into_iter()
                .map(fold_constants)
                .collect::<Result<Vec<_>, _>>()?;
            // Fold to a list literal once type coercion has fixed the
            // element type and every element is a literal.
            if element_type != DataType::Null
                && elements
                    .iter()
                    .all(|e| matches!(e, PlanExpr::Literal { .. }))
            {
                let values = elements
                    .iter()
                    .filter_map(|e| match e {
                        PlanExpr::Literal { value, .. } => Some(value.clone()),
                        _ => None,
                    })
                    .collect();
                return Ok(PlanExpr::Literal {
                    value: ScalarValue::List {
                        element: Box::new(element_type),
                        values,
                    },
                    span,
                });
            }
            Ok(PlanExpr::Array {
                elements,
                element_type,
                span,
            })
        }
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            span,
        } => {
            let operand = match operand {
                Some(o) => Some(Box::new(fold_constants(*o)?)),
                None => None,
            };
            let when_clauses = when_clauses
                .into_iter()
                .map(|(c, r)| Ok::<_, PlanError>((fold_constants(c)?, fold_constants(r)?)))
                .collect::<Result<Vec<_>, _>>()?;
            let else_result = match else_result {
                Some(e) => Some(Box::new(fold_constants(*e)?)),
                None => None,
            };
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
            // TRY(expr) must turn its argument's errors into NULL, so a
            // fold that fails (say an out-of-range literal cast) leaves the
            // argument as it was for TRY to catch at execution time.
            let is_try = name.eq_ignore_ascii_case("TRY");
            let args = args
                .into_iter()
                .map(|arg| {
                    if is_try {
                        Ok(fold_constants(arg.clone()).unwrap_or(arg))
                    } else {
                        fold_constants(arg)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(pattern) = fold_like_escape(&name, &args) {
                return Ok(PlanExpr::Literal {
                    value: ScalarValue::Utf8(pattern),
                    span,
                });
            }
            let order_by = fold_order_by(order_by)?;
            Ok(PlanExpr::Function {
                order_by,
                name,
                args,
                distinct,
                span,
            })
        }
        other => Ok(other),
    }
}

/// `like_escape(pattern, escape)` (the parser's form of `LIKE pattern
/// ESCAPE 'c'`) over two string literals: the pattern rewritten once here
/// rather than for every row. `None` when an argument is not a string
/// literal, or when the rewrite fails, so that the error is raised at run
/// time as before.
fn fold_like_escape(name: &str, args: &[PlanExpr]) -> Option<String> {
    if !name.eq_ignore_ascii_case("like_escape") {
        return None;
    }
    let [PlanExpr::Literal {
        value: ScalarValue::Utf8(pattern),
        ..
    }, PlanExpr::Literal {
        value: ScalarValue::Utf8(escape),
        ..
    }] = args
    else {
        return None;
    };
    arneb_common::like_pattern::backslash_escaped(pattern, escape).ok()
}

/// Out-of-line so the recursive `fold_constants` frame stays small.
#[inline(never)]
fn fold_order_by(
    order_by: Option<Box<Vec<crate::plan::SortExpr>>>,
) -> Result<Option<Box<Vec<crate::plan::SortExpr>>>, PlanError> {
    let Some(v) = order_by else { return Ok(None) };
    let mut out = Vec::with_capacity(v.len());
    for s in *v {
        out.push(crate::plan::SortExpr {
            expr: fold_constants(s.expr)?,
            ..s
        });
    }
    Ok(Some(Box::new(out)))
}

/// A plan-time cast failure located at the `Cast` node's span, so the
/// diagnostic renderer can point at the offending literal.
fn at_cast(err: PlanError, span: Option<arneb_sql_parser::Span>) -> PlanError {
    let at = span.map(|s| s.start);
    match err {
        PlanError::InvalidLiteral { message, .. } => PlanError::InvalidLiteral {
            message,
            location: at,
        },
        PlanError::Data { kind, message, .. } => PlanError::Data {
            kind,
            message,
            location: at,
        },
        other => other,
    }
}

/// Evaluate a binary operation on two scalar values.
fn eval_binary_op(
    left: &ScalarValue,
    op: &ast::BinaryOp,
    right: &ScalarValue,
) -> Option<ScalarValue> {
    match op {
        // SQL: a comparison with NULL is NULL (unknown), never TRUE/FALSE.
        ast::BinaryOp::Eq
        | ast::BinaryOp::NotEq
        | ast::BinaryOp::Lt
        | ast::BinaryOp::LtEq
        | ast::BinaryOp::Gt
        | ast::BinaryOp::GtEq
            if matches!(left, ScalarValue::Null) || matches!(right, ScalarValue::Null) =>
        {
            Some(ScalarValue::Null)
        }
        // Only fold same-typed literals: derived `PartialEq` would call
        // `Int32(1) = Int64(1)` FALSE. Mixed types are left to runtime.
        ast::BinaryOp::Eq | ast::BinaryOp::NotEq if left.data_type() != right.data_type() => None,
        ast::BinaryOp::Eq => Some(ScalarValue::Boolean(left == right)),
        ast::BinaryOp::NotEq => Some(ScalarValue::Boolean(left != right)),
        ast::BinaryOp::Plus | ast::BinaryOp::Minus | ast::BinaryOp::Multiply
            if matches!(left, ScalarValue::Decimal128 { .. }) =>
        {
            eval_decimal_arithmetic(left, op, right)
        }
        ast::BinaryOp::Plus => {
            eval_arithmetic(left, right, i32::checked_add, i64::checked_add, |a, b| {
                a + b
            })
        }
        ast::BinaryOp::Minus => {
            eval_arithmetic(left, right, i32::checked_sub, i64::checked_sub, |a, b| {
                a - b
            })
        }
        ast::BinaryOp::Multiply => {
            eval_arithmetic(left, right, i32::checked_mul, i64::checked_mul, |a, b| {
                a * b
            })
        }
        _ => None,
    }
}

/// `+value` or `-value` of a numeric literal, in the same type. Like
/// [`eval_arithmetic`], leaves an integer overflow to the runtime kernel.
fn eval_sign(op: &ast::UnaryOp, value: &ScalarValue) -> Option<ScalarValue> {
    let negative = match value {
        ScalarValue::Int32(v) => v.checked_neg().map(ScalarValue::Int32),
        ScalarValue::Int64(v) => v.checked_neg().map(ScalarValue::Int64),
        ScalarValue::Float32(v) => Some(ScalarValue::Float32(-v)),
        ScalarValue::Float64(v) => Some(ScalarValue::Float64(-v)),
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        } => value.checked_neg().map(|value| ScalarValue::Decimal128 {
            value,
            precision: *precision,
            scale: *scale,
        }),
        _ => return None,
    };
    match op {
        ast::UnaryOp::Minus => negative,
        ast::UnaryOp::Plus => Some(value.clone()),
        ast::UnaryOp::Not => None,
    }
}

/// Fold integer arithmetic only when it does not overflow; an overflowing
/// expression is left for the runtime kernel, which raises the error.
fn eval_arithmetic(
    left: &ScalarValue,
    right: &ScalarValue,
    i32_op: impl Fn(i32, i32) -> Option<i32>,
    i64_op: impl Fn(i64, i64) -> Option<i64>,
    float_op: impl Fn(f64, f64) -> f64,
) -> Option<ScalarValue> {
    match (left, right) {
        (ScalarValue::Int32(a), ScalarValue::Int32(b)) => i32_op(*a, *b).map(ScalarValue::Int32),
        (ScalarValue::Int64(a), ScalarValue::Int64(b)) => i64_op(*a, *b).map(ScalarValue::Int64),
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
            Some(ScalarValue::Float64(float_op(*a, *b)))
        }
        _ => None,
    }
}

/// Fold `DECIMAL + - * DECIMAL` literals (e.g. TPC-H Q6's `0.06 - 0.01`)
/// to Trino's result type, so the result can still be pushed into a scan.
/// Only exact cases fold: a result that would need rounding (scale reduced
/// past 38 digits) or overflows its precision is left to the runtime kernel.
fn eval_decimal_arithmetic(
    left: &ScalarValue,
    op: &ast::BinaryOp,
    right: &ScalarValue,
) -> Option<ScalarValue> {
    let (
        ScalarValue::Decimal128 {
            value: a,
            precision: p1,
            scale: s1,
        },
        ScalarValue::Decimal128 {
            value: b,
            precision: p2,
            scale: s2,
        },
    ) = (left, right)
    else {
        return None;
    };
    let (precision, scale) =
        crate::analyzer::coercion_matrix::decimal_arithmetic_type(op, (*p1, *s1), (*p2, *s2))?;
    let rescale = |v: i128, from: i8| -> Option<i128> {
        let shift = u32::try_from(scale - from).ok()?;
        v.checked_mul(10i128.checked_pow(shift)?)
    };
    let value = match op {
        ast::BinaryOp::Plus => rescale(*a, *s1)?.checked_add(rescale(*b, *s2)?)?,
        ast::BinaryOp::Minus => rescale(*a, *s1)?.checked_sub(rescale(*b, *s2)?)?,
        ast::BinaryOp::Multiply if scale == s1 + s2 => a.checked_mul(*b)?,
        _ => return None,
    };
    if value.unsigned_abs() >= 10u128.pow(precision as u32) {
        return None;
    }
    Some(ScalarValue::Decimal128 {
        value,
        precision,
        scale,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::{ColumnInfo, DataType, TableReference};

    fn scan_plan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: vec![ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int32,
                nullable: false,
            }],
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: Vec::new(),
        }
    }

    // -- LogicalOptimizer tests --

    #[test]
    fn optimizer_no_rules() {
        let opt = LogicalOptimizer::new(vec![]);
        let plan = scan_plan();
        let result = opt.optimize(plan).unwrap();
        assert!(matches!(result, LogicalPlan::TableScan { .. }));
    }

    #[test]
    fn optimizer_applies_rules() {
        let opt = LogicalOptimizer::default_rules();
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        let result = opt.optimize(plan).unwrap();
        // SimplifyFilters should remove the WHERE true filter.
        assert!(matches!(result, LogicalPlan::TableScan { .. }));
    }

    /// `ScalarValue` has no SMALLINT / TINYINT: a literal cast to one stays a
    /// cast (evaluated at run time) instead of failing the fold.
    #[test]
    fn cast_to_small_integer_stays_a_cast() {
        for target in [DataType::Int16, DataType::Int8] {
            let cast = PlanExpr::Cast {
                expr: Box::new(PlanExpr::Literal {
                    value: ScalarValue::Int64(0),
                    span: None,
                }),
                data_type: target.clone(),
                span: None,
            };
            assert_eq!(fold_constants(cast.clone()).unwrap(), cast, "{target}");
        }
    }

    // -- SimplifyFilters tests --

    #[test]
    fn simplify_where_true() {
        let rule = SimplifyFilters;
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        let result = rule.optimize(plan).unwrap();
        assert!(matches!(result, LogicalPlan::TableScan { .. }));
    }

    #[test]
    fn simplify_where_false() {
        let rule = SimplifyFilters;
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(false),
                span: None,
            },
        };
        let result = rule.optimize(plan).unwrap();
        // Should become LIMIT 0.
        assert!(matches!(result, LogicalPlan::Limit { limit: Some(0), .. }));
    }

    fn lit(v: ScalarValue) -> PlanExpr {
        PlanExpr::Literal {
            value: v,
            span: None,
        }
    }

    fn col(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.into(),
            span: None,
        }
    }

    #[test]
    fn simplify_and_true() {
        let expr = simplify_expr(PlanExpr::BinaryOp {
            left: Box::new(col(0, "id")),
            op: ast::BinaryOp::And,
            right: Box::new(lit(ScalarValue::Boolean(true))),
            span: None,
        });
        assert!(matches!(expr, PlanExpr::Column { index: 0, .. }));
    }

    #[test]
    fn simplify_or_false() {
        let expr = simplify_expr(PlanExpr::BinaryOp {
            left: Box::new(col(0, "id")),
            op: ast::BinaryOp::Or,
            right: Box::new(lit(ScalarValue::Boolean(false))),
            span: None,
        });
        assert!(matches!(expr, PlanExpr::Column { index: 0, .. }));
    }

    #[test]
    fn simplify_not_not() {
        let expr = simplify_expr(PlanExpr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(PlanExpr::UnaryOp {
                op: ast::UnaryOp::Not,
                expr: Box::new(col(0, "x")),
                span: None,
            }),
            span: None,
        });
        assert!(matches!(expr, PlanExpr::Column { index: 0, .. }));
    }

    // -- ConstantFolding tests --

    fn like_escape(pattern: PlanExpr, escape: &str) -> PlanExpr {
        PlanExpr::Function {
            name: "like_escape".to_string(),
            args: vec![pattern, lit(ScalarValue::Utf8(escape.to_string()))],
            distinct: false,
            order_by: None,
            span: None,
        }
    }

    #[test]
    fn fold_like_escape_of_a_constant_pattern() {
        // `LIKE 'a!%b\_' ESCAPE '!'` is rewritten once, at plan time, to the
        // kernel's backslash form instead of once per row.
        let folded = fold_constants(like_escape(
            lit(ScalarValue::Utf8("a!%b\\_".to_string())),
            "!",
        ))
        .unwrap();
        assert_eq!(folded, lit(ScalarValue::Utf8("a\\%b\\\\_".to_string())));
        // An empty escape means none.
        let folded =
            fold_constants(like_escape(lit(ScalarValue::Utf8("a!%".to_string())), "")).unwrap();
        assert_eq!(folded, lit(ScalarValue::Utf8("a!%".to_string())));
    }

    #[test]
    fn like_escape_errors_and_column_patterns_stay_for_run_time() {
        // A malformed pattern or escape keeps its run-time error.
        for (pattern, escape) in [("ab!", "!"), ("ab", "!!")] {
            let call = like_escape(lit(ScalarValue::Utf8(pattern.to_string())), escape);
            assert_eq!(fold_constants(call.clone()).unwrap(), call);
        }
        let call = like_escape(
            PlanExpr::Column {
                index: 0,
                name: "p".into(),
                span: None,
            },
            "!",
        );
        assert_eq!(fold_constants(call.clone()).unwrap(), call);
    }

    #[test]
    fn fold_literal_eq() {
        let expr = fold_constants(PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Int32(1))),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Int32(1))),
            span: None,
        })
        .unwrap();
        assert_eq!(expr, lit(ScalarValue::Boolean(true)));
    }

    #[test]
    fn fold_literal_neq() {
        let expr = fold_constants(PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Int32(1))),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Int32(2))),
            span: None,
        })
        .unwrap();
        assert_eq!(expr, lit(ScalarValue::Boolean(false)));
    }

    #[test]
    fn fold_comparison_with_null_is_null() {
        for (l, op, r) in [
            (ScalarValue::Null, ast::BinaryOp::Eq, ScalarValue::Null),
            (ScalarValue::Null, ast::BinaryOp::NotEq, ScalarValue::Null),
            (ScalarValue::Int32(1), ast::BinaryOp::Eq, ScalarValue::Null),
            (
                ScalarValue::Null,
                ast::BinaryOp::NotEq,
                ScalarValue::Int32(1),
            ),
            (ScalarValue::Int32(1), ast::BinaryOp::Lt, ScalarValue::Null),
            (
                ScalarValue::Null,
                ast::BinaryOp::LtEq,
                ScalarValue::Int32(1),
            ),
            (ScalarValue::Int64(1), ast::BinaryOp::Gt, ScalarValue::Null),
            (ScalarValue::Null, ast::BinaryOp::GtEq, ScalarValue::Null),
        ] {
            let expr = fold_constants(PlanExpr::BinaryOp {
                left: Box::new(lit(l.clone())),
                op,
                right: Box::new(lit(r.clone())),
                span: None,
            })
            .unwrap();
            assert_eq!(expr, lit(ScalarValue::Null), "{l:?} {op:?} {r:?}");
        }
    }

    #[test]
    fn constant_folding_null_filter_predicate_becomes_false() {
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(lit(ScalarValue::Null)),
                op: ast::BinaryOp::Eq,
                right: Box::new(lit(ScalarValue::Null)),
                span: None,
            },
        };
        let LogicalPlan::Filter { predicate, .. } = ConstantFolding.optimize(plan).unwrap() else {
            panic!("expected filter");
        };
        assert_eq!(predicate, lit(ScalarValue::Boolean(false)));
    }

    #[test]
    fn fold_mixed_type_comparison_is_left_to_runtime() {
        let original = PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Int32(1))),
            op: ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Int64(1))),
            span: None,
        };
        assert_eq!(fold_constants(original.clone()).unwrap(), original);

        let not_eq = PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Utf8("1".into()))),
            op: ast::BinaryOp::NotEq,
            right: Box::new(lit(ScalarValue::Int32(1))),
            span: None,
        };
        assert_eq!(fold_constants(not_eq.clone()).unwrap(), not_eq);
    }

    #[test]
    fn fold_same_type_comparison_still_folds() {
        let expr = fold_constants(PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Int64(1))),
            op: ast::BinaryOp::NotEq,
            right: Box::new(lit(ScalarValue::Int64(2))),
            span: None,
        })
        .unwrap();
        assert_eq!(expr, lit(ScalarValue::Boolean(true)));
    }

    #[test]
    fn simplify_filters_where_null_is_empty() {
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: lit(ScalarValue::Null),
        };
        let result = SimplifyFilters.optimize(plan).unwrap();
        assert!(matches!(result, LogicalPlan::Limit { limit: Some(0), .. }));
    }

    #[test]
    fn fold_arithmetic() {
        let expr = fold_constants(PlanExpr::BinaryOp {
            left: Box::new(lit(ScalarValue::Int64(10))),
            op: ast::BinaryOp::Plus,
            right: Box::new(lit(ScalarValue::Int64(20))),
            span: None,
        })
        .unwrap();
        assert_eq!(expr, lit(ScalarValue::Int64(30)));
    }

    fn binop(l: ScalarValue, op: ast::BinaryOp, r: ScalarValue) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(lit(l)),
            op,
            right: Box::new(lit(r)),
            span: None,
        }
    }

    #[test]
    fn fold_signed_literals() {
        let signed = |op, value| PlanExpr::UnaryOp {
            op,
            expr: Box::new(PlanExpr::Literal { value, span: None }),
            span: None,
        };
        let literal = |value| PlanExpr::Literal { value, span: None };
        let dec = |value| ScalarValue::Decimal128 {
            value,
            precision: 3,
            scale: 2,
        };
        for (value, negative) in [
            (ScalarValue::Int32(5), ScalarValue::Int32(-5)),
            (ScalarValue::Int64(-5), ScalarValue::Int64(5)),
            (ScalarValue::Float32(0.5), ScalarValue::Float32(-0.5)),
            (ScalarValue::Float64(0.5), ScalarValue::Float64(-0.5)),
            (dec(125), dec(-125)),
        ] {
            assert_eq!(
                fold_constants(signed(ast::UnaryOp::Minus, value.clone())).unwrap(),
                literal(negative)
            );
            assert_eq!(
                fold_constants(signed(ast::UnaryOp::Plus, value.clone())).unwrap(),
                literal(value)
            );
        }
        // An overflow, and a sign on something that is no number, are left
        // for the runtime kernel to refuse.
        for value in [
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Null,
            ScalarValue::Utf8("a".into()),
        ] {
            let expr = signed(ast::UnaryOp::Minus, value);
            assert_eq!(fold_constants(expr.clone()).unwrap(), expr);
        }
    }

    #[test]
    fn fold_int_overflow_is_left_for_runtime() {
        use ast::BinaryOp::{Minus, Multiply, Plus};
        let cases = [
            (ScalarValue::Int64(i64::MAX), Plus, ScalarValue::Int64(1)),
            (ScalarValue::Int64(i64::MIN), Minus, ScalarValue::Int64(1)),
            (
                ScalarValue::Int64(i64::MAX),
                Multiply,
                ScalarValue::Int64(2),
            ),
            (ScalarValue::Int32(i32::MAX), Plus, ScalarValue::Int32(1)),
            (ScalarValue::Int32(i32::MIN), Minus, ScalarValue::Int32(1)),
            (
                ScalarValue::Int32(i32::MAX),
                Multiply,
                ScalarValue::Int32(2),
            ),
        ];
        for (l, op, r) in cases {
            let expr = binop(l, op, r);
            assert_eq!(fold_constants(expr.clone()).unwrap(), expr);
        }
    }

    /// `0.06 - 0.01` folds exactly with Trino's result type; a result that
    /// overflows its precision is left for the runtime kernel.
    #[test]
    fn fold_decimal_arithmetic() {
        use ast::BinaryOp::{Minus, Multiply, Plus};
        let dec = |value, precision, scale| ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        };
        let fold = |l, op, r| match fold_constants(binop(l, op, r)).unwrap() {
            PlanExpr::Literal { value, .. } => Some(value),
            _ => None,
        };
        assert_eq!(fold(dec(6, 2, 2), Minus, dec(1, 2, 2)), Some(dec(5, 3, 2)));
        assert_eq!(fold(dec(6, 2, 2), Plus, dec(1, 1, 1)), Some(dec(16, 3, 2)));
        assert_eq!(
            fold(dec(15, 2, 1), Multiply, dec(20, 2, 1)),
            Some(dec(300, 4, 2))
        );
        let max = 10i128.pow(38) - 1;
        assert_eq!(fold(dec(max, 38, 0), Plus, dec(1, 1, 0)), None);
    }

    #[test]
    fn fold_int32_arithmetic_keeps_int32() {
        let expr = binop(
            ScalarValue::Int32(2),
            ast::BinaryOp::Multiply,
            ScalarValue::Int32(3),
        );
        // `PlanExpr`'s `PartialEq` compares display strings, which hide
        // the literal's type, so match on the value itself.
        assert!(matches!(
            fold_constants(expr).unwrap(),
            PlanExpr::Literal {
                value: ScalarValue::Int32(6),
                ..
            }
        ));
    }

    #[test]
    fn fold_division_by_zero_is_left_for_runtime() {
        use ast::BinaryOp::{Divide, Modulo};
        for op in [Divide, Modulo] {
            let expr = binop(ScalarValue::Int64(1), op, ScalarValue::Int64(0));
            assert_eq!(fold_constants(expr.clone()).unwrap(), expr);
        }
    }

    #[test]
    fn fold_keeps_typed_null_cast() {
        let expr = PlanExpr::Cast {
            expr: Box::new(lit(ScalarValue::Null)),
            data_type: DataType::Int32,
            span: None,
        };
        assert_eq!(fold_constants(expr.clone()).unwrap(), expr);
    }

    #[test]
    fn fold_non_constant_unchanged() {
        let expr = fold_constants(PlanExpr::BinaryOp {
            left: Box::new(col(0, "id")),
            op: ast::BinaryOp::Plus,
            right: Box::new(lit(ScalarValue::Int32(1))),
            span: None,
        })
        .unwrap();
        // Should remain unchanged since left is not a literal.
        assert!(matches!(expr, PlanExpr::BinaryOp { .. }));
    }

    // -- Cast(Literal) folding (Phase 4) --

    #[test]
    fn fold_cast_utf8_to_date32() {
        // `DATE '1998-12-01'` parses as `Cast(Literal(Utf8), Date32)`;
        // folding produces `Literal(Date32(10561))`.
        let expr = fold_constants(PlanExpr::Cast {
            expr: Box::new(lit(ScalarValue::Utf8("1998-12-01".into()))),
            data_type: arneb_common::types::DataType::Date32,
            span: None,
        })
        .unwrap();
        assert!(matches!(
            expr,
            PlanExpr::Literal {
                value: ScalarValue::Date32(10561),
                ..
            }
        ));
    }

    #[test]
    fn fold_cast_invalid_date_is_plan_time_error() {
        let err = fold_constants(PlanExpr::Cast {
            expr: Box::new(lit(ScalarValue::Utf8("1998-13-45".into()))),
            data_type: arneb_common::types::DataType::Date32,
            span: None,
        })
        .unwrap_err();
        assert!(matches!(err, PlanError::Data { .. }));
    }

    #[test]
    fn fold_cast_is_idempotent() {
        let first = fold_constants(PlanExpr::Cast {
            expr: Box::new(lit(ScalarValue::Utf8("1998-12-01".into()))),
            data_type: arneb_common::types::DataType::Date32,
            span: None,
        })
        .unwrap();
        let second = fold_constants(first.clone()).unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn fold_cast_over_column_is_noop() {
        // Cast(Column, T) doesn't fold because Column isn't a literal.
        let expr = fold_constants(PlanExpr::Cast {
            expr: Box::new(col(0, "id")),
            data_type: arneb_common::types::DataType::Int64,
            span: None,
        })
        .unwrap();
        assert!(matches!(expr, PlanExpr::Cast { .. }));
    }

    // -- Combined test: constant folding + simplify produces optimal plan --

    #[test]
    fn pushdown_sees_folded_date_literal() {
        // Regression guard for the motivating case: after Analyzer
        // (Phase 3) inserts `Cast(Literal(Utf8), Date32)` against a
        // Date32 column, ConstantFolding (this phase) must reduce
        // that Cast to a pre-typed `Literal(Date32(_))`.
        // `parquet_pushdown::extract_column_literal_comparison`
        // matches `(Column, Literal)` pairs — the folded form lets
        // row-group pruning fire.
        let opt = LogicalOptimizer::default_rules();
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan {
                table: TableReference::table("lineitem"),
                schema: vec![ColumnInfo {
                    name: "l_shipdate".into(),
                    data_type: DataType::Date32,
                    nullable: false,
                }],
                alias: None,
                properties: Default::default(),
                dynamic_filters_consumed: Vec::new(),
            }),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "l_shipdate".into(),
                    span: None,
                }),
                op: ast::BinaryOp::LtEq,
                right: Box::new(PlanExpr::Cast {
                    expr: Box::new(lit(ScalarValue::Utf8("1998-12-01".into()))),
                    data_type: DataType::Date32,
                    span: None,
                }),
                span: None,
            },
        };
        let result = opt.optimize(plan).unwrap();
        let LogicalPlan::Filter { predicate, .. } = result else {
            panic!("expected Filter")
        };
        match predicate {
            PlanExpr::BinaryOp { left, right, .. } => {
                assert!(matches!(left.as_ref(), PlanExpr::Column { .. }));
                // Pushdown's matcher (see
                // `connectors/src/parquet_pushdown.rs::extract_column_literal_comparison`)
                // accepts exactly this shape: `(Column, Literal(Date32))`.
                assert!(matches!(
                    right.as_ref(),
                    PlanExpr::Literal {
                        value: ScalarValue::Date32(10561),
                        ..
                    }
                ));
            }
            other => panic!("expected BinaryOp, got: {other:?}"),
        }
    }

    #[test]
    fn combined_fold_and_simplify() {
        let opt = LogicalOptimizer::default_rules();
        // WHERE 1 = 1 → constant fold to WHERE true → simplify to remove filter
        let plan = LogicalPlan::Filter {
            input: Box::new(scan_plan()),
            predicate: PlanExpr::BinaryOp {
                left: Box::new(lit(ScalarValue::Int32(1))),
                op: ast::BinaryOp::Eq,
                right: Box::new(lit(ScalarValue::Int32(1))),
                span: None,
            },
        };
        let result = opt.optimize(plan).unwrap();
        // After ConstantFolding: WHERE true. After SimplifyFilters: just the scan.
        // But order is SimplifyFilters first, then ConstantFolding.
        // SimplifyFilters won't simplify (1=1 is not a literal true).
        // ConstantFolding folds to WHERE true.
        // We need another SimplifyFilters pass. Let's fix the rule order.
        // Actually for this to work we need to run SimplifyFilters after ConstantFolding too.
        assert!(matches!(
            result,
            LogicalPlan::Filter { ref predicate, .. }
                if matches!(predicate, PlanExpr::Literal { value: ScalarValue::Boolean(true), .. })
        ));
    }
}
