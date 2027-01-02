//! Logical plan types for the arneb query engine.
//!
//! These types represent relational algebra operations produced by the
//! query planner. They form a tree that the optimizer transforms and
//! the execution engine evaluates.

use std::fmt;

use arneb_catalog::ViewDefinition;
use arneb_common::identifiers::StageId;
use arneb_common::stack::{join_chain, with_planning_stack, with_room};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue, TableReference};
use arneb_common::DynamicFilterId;
use arneb_sql_parser::ast;
use arneb_sql_parser::Span;

/// Plan-time annotation linking a dynamic filter's build-side equi-key
/// column to its matching probe-side column.
///
/// Attached to [`LogicalPlan::Join`] and [`LogicalPlan::SemiJoin`] to
/// declare that this join PRODUCES a dynamic filter from `build_index`
/// (a column position in the join's right child) that the probe-side
/// scan CONSUMES at `probe_index` (a column position in the join's left
/// child, which is downstream of a [`LogicalPlan::TableScan`] that
/// lists this id under `dynamic_filters_consumed`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DynamicFilterProducer {
    /// The id this join produces.
    pub id: DynamicFilterId,
    /// Column index in the join's right (build) child's output schema.
    pub build_index: usize,
    /// Column index in the join's left (probe) child's output schema.
    pub probe_index: usize,
    /// Display name of the column (for `EXPLAIN` / debug).
    pub column_name: String,
}

/// Plan-time annotation declaring that a scan consumes a cross-fragment
/// dynamic filter at runtime.
///
/// Attached to [`LogicalPlan::TableScan`] for each [`DynamicFilterId`]
/// whose build side lives in an upstream fragment.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DynamicFilterConsumer {
    /// The id this scan should wait on.
    pub id: DynamicFilterId,
    /// Column index in this scan's output schema where the filter applies.
    pub column_index: usize,
    /// Display name of the column.
    pub column_name: String,
    /// True for a probe-side (reverse-direction) filter published by a
    /// semi/anti join's probe side; see
    /// [`LogicalPlan::SemiJoin::probe_side_filter_ids`]. Scans wait on these
    /// even when the general distributed dynamic-filter runtime
    /// (`ARNEB_DISTRIBUTED_DF`) is off, because their producers always
    /// publish.
    #[serde(default)]
    pub probe_side: bool,
}

/// An expression within a logical plan.
///
/// Unlike AST expressions, column references here are resolved to their
/// position (index) in the input schema.
///
/// Every variant carries an optional `span` pointing at the SQL source
/// location that produced the node. Expressions synthesized by later
/// analyzer or optimizer passes (inserted casts, rewritten conjuncts,
/// etc.) use `None`. Consumers that need a position for diagnostics
/// should call [`PlanExpr::best_span`] to fall back to the nearest
/// user-visible descendant. The span field is excluded from `serde`
/// serialization so `EXPLAIN (FORMAT JSON)` output stays
/// position-independent.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum PlanExpr {
    /// A column reference resolved to its index in the input schema.
    Column {
        /// Zero-based column index in the input schema.
        index: usize,
        /// Column name (for display purposes).
        name: String,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A literal value.
    Literal {
        /// The scalar value.
        value: ScalarValue,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A binary operation.
    BinaryOp {
        /// Left operand.
        left: Box<PlanExpr>,
        /// Operator.
        op: ast::BinaryOp,
        /// Right operand.
        right: Box<PlanExpr>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A unary operation.
    UnaryOp {
        /// Operator.
        op: ast::UnaryOp,
        /// Operand.
        expr: Box<PlanExpr>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A function call.
    Function {
        /// Function name.
        name: String,
        /// Function arguments.
        args: Vec<PlanExpr>,
        /// Whether DISTINCT was specified.
        distinct: bool,
        /// `ORDER BY` inside an aggregate call (e.g. `array_agg(x ORDER BY y)`).
        /// `None` means no ORDER BY, never `Some` of an empty vec. Boxed so
        /// this variant does not grow `PlanExpr` (deep plans recurse on it).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_by: Option<Box<Vec<SortExpr>>>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `expr IS NULL`.
    IsNull {
        /// Inner expression being tested.
        expr: Box<PlanExpr>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `expr IS NOT NULL`.
    IsNotNull {
        /// Inner expression being tested.
        expr: Box<PlanExpr>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        /// The expression being tested.
        expr: Box<PlanExpr>,
        /// Whether this is NOT BETWEEN.
        negated: bool,
        /// Lower bound.
        low: Box<PlanExpr>,
        /// Upper bound.
        high: Box<PlanExpr>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `expr [NOT] IN (list)`.
    InList {
        /// The expression being tested.
        expr: Box<PlanExpr>,
        /// The list of values.
        list: Vec<PlanExpr>,
        /// Whether this is NOT IN.
        negated: bool,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `CAST(expr AS data_type)`.
    Cast {
        /// The expression to cast.
        expr: Box<PlanExpr>,
        /// The target data type.
        data_type: DataType,
        /// Source span, if derived from user SQL. Casts inserted by
        /// type-coercion rewrites set this to `None`.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A wildcard (`*`) — only used temporarily before expansion.
    Wildcard,
    /// A scalar subquery expression that returns a single value.
    ScalarSubquery {
        /// The subquery's logical plan.
        subplan: Box<LogicalPlan>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// A CASE expression (both searched and simple forms).
    CaseExpr {
        /// For simple CASE: the operand expression. None for searched CASE.
        operand: Option<Box<PlanExpr>>,
        /// Condition/result pairs evaluated in order.
        when_clauses: Vec<(PlanExpr, PlanExpr)>,
        /// Optional ELSE result.
        else_result: Option<Box<PlanExpr>>,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `ARRAY[e1, e2, ...]`. Type coercion casts every element to
    /// `element_type`, the common supertype of the elements.
    Array {
        /// The element expressions.
        elements: Vec<PlanExpr>,
        /// Type of every element after coercion. `Null` until the type
        /// coercion pass fills it in.
        element_type: DataType,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `expr = ANY (array)` (or `expr <> ALL (array)` when `negated`) over an
    /// array-valued expression that is not an `ARRAY[...]` literal. Three-valued:
    /// an empty array gives false (`<> ALL`: true), a NULL array or NULL `expr`
    /// over a non-empty array gives NULL, and a NULL element is NULL unless a
    /// match decides the result.
    ArrayContains {
        /// The value being searched for.
        expr: Box<PlanExpr>,
        /// The array, of type `List(t)` with `expr` coerced to `t`.
        array: Box<PlanExpr>,
        /// `true` for `<> ALL`.
        negated: bool,
        /// Source span, if derived from user SQL.
        #[serde(skip)]
        span: Option<Span>,
    },
    /// `array[index]`: the element at a 1-based index of a `List` value, of
    /// the element type. NULL when the array or index is NULL, or the index
    /// is out of range. Boxed so this variant does not grow `PlanExpr`.
    ArrayElement(Box<(PlanExpr, PlanExpr)>),
    /// `(expr).field`: a field of a `Struct` value, by name (matched
    /// case-insensitively). An unknown field is a plan-time error. Boxed so
    /// this variant does not grow `PlanExpr`.
    GetField(Box<(PlanExpr, String)>),
    /// Extended-query-protocol placeholder (`$1`, `$2`, …).
    ///
    /// The analyzer's type-coercion pass walks surrounding operators
    /// and records an inferred [`DataType`] in
    /// [`crate::AnalyzerContext::param_types`]; when a sibling's
    /// type is known, the `type_hint` field is also populated so the
    /// same parameter node carries its type through subsequent passes
    /// (e.g., downstream function-signature check). Placeholders
    /// whose type cannot be inferred default to
    /// [`DataType::Utf8`] at the end of analysis.
    Parameter {
        /// 1-based placeholder index as it appeared in the SQL text.
        index: usize,
        /// Inferred data type, once analyzed.
        type_hint: Option<DataType>,
        /// Source span.
        #[serde(skip)]
        span: Option<Span>,
    },
}

/// Not derived, to ask for room at every level: operators copy their
/// expressions while a query runs, on threads with little stack.
impl Clone for PlanExpr {
    fn clone(&self) -> Self {
        macro_rules! clone_variant {
            ($($variant:ident { $($field:ident),+ })+) => {
                match self {
                    $(PlanExpr::$variant { $($field),+ } => PlanExpr::$variant {
                        $($field: Clone::clone($field)),+
                    },)+
                    PlanExpr::ArrayElement(pair) => PlanExpr::ArrayElement(pair.clone()),
                    PlanExpr::GetField(pair) => PlanExpr::GetField(pair.clone()),
                    PlanExpr::Wildcard => PlanExpr::Wildcard,
                }
            };
        }
        with_room(|| {
            clone_variant! {
                Column { index, name, span }
                Literal { value, span }
                BinaryOp { left, op, right, span }
                UnaryOp { op, expr, span }
                Function { name, args, distinct, order_by, span }
                IsNull { expr, span }
                IsNotNull { expr, span }
                Between { expr, negated, low, high, span }
                InList { expr, list, negated, span }
                Cast { expr, data_type, span }
                ScalarSubquery { subplan, span }
                CaseExpr { operand, when_clauses, else_result, span }
                Array { elements, element_type, span }
                ArrayContains { expr, array, negated, span }
                Parameter { index, type_hint, span }
            }
        })
    }
}

/// Rebuilds `expr = ANY (array)` with `f` applied to both operands.
///
/// The tree walkers (analyzer passes, rewriters) route their
/// [`PlanExpr::ArrayContains`] arm through these out-of-line helpers instead
/// of spelling the rebuild inline: in a debug build each inline arm adds its
/// temporaries to the frame of a function that recurses once per expression
/// level, and deeply nested plans overflow a 2 MiB stack.
#[inline(never)]
#[allow(clippy::boxed_local)] // the caller's boxes are moved in, not rebuilt
pub fn map_array_contains(
    expr: Box<PlanExpr>,
    array: Box<PlanExpr>,
    negated: bool,
    span: Option<Span>,
    mut f: impl FnMut(PlanExpr) -> PlanExpr,
) -> PlanExpr {
    PlanExpr::ArrayContains {
        expr: Box::new(f(*expr)),
        array: Box::new(f(*array)),
        negated,
        span,
    }
}

/// [`map_array_contains`] for a fallible `f`.
#[inline(never)]
#[allow(clippy::boxed_local)]
pub fn try_map_array_contains<E>(
    expr: Box<PlanExpr>,
    array: Box<PlanExpr>,
    negated: bool,
    span: Option<Span>,
    mut f: impl FnMut(PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    Ok(PlanExpr::ArrayContains {
        expr: Box::new(f(*expr)?),
        array: Box::new(f(*array)?),
        negated,
        span,
    })
}

/// [`map_array_contains`] over borrowed operands.
#[inline(never)]
pub fn map_array_contains_ref(
    expr: &PlanExpr,
    array: &PlanExpr,
    negated: bool,
    span: Option<Span>,
    mut f: impl FnMut(&PlanExpr) -> PlanExpr,
) -> PlanExpr {
    PlanExpr::ArrayContains {
        expr: Box::new(f(expr)),
        array: Box::new(f(array)),
        negated,
        span,
    }
}

/// [`map_array_contains_ref`] for a fallible `f`.
#[inline(never)]
pub fn try_map_array_contains_ref<E>(
    expr: &PlanExpr,
    array: &PlanExpr,
    negated: bool,
    span: Option<Span>,
    mut f: impl FnMut(&PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    Ok(PlanExpr::ArrayContains {
        expr: Box::new(f(expr)?),
        array: Box::new(f(array)?),
        negated,
        span,
    })
}

/// Rebuilds `array[index]` with `f` applied to both operands. Like
/// [`map_array_contains`], out of line to keep recursive walkers' frames small;
/// the `_ref` and `try_` forms follow the same pattern.
#[inline(never)]
#[allow(clippy::boxed_local)]
pub fn map_array_element(
    pair: Box<(PlanExpr, PlanExpr)>,
    mut f: impl FnMut(PlanExpr) -> PlanExpr,
) -> PlanExpr {
    let (array, index) = *pair;
    PlanExpr::ArrayElement(Box::new((f(array), f(index))))
}

/// [`map_array_element`] for a fallible `f`.
#[inline(never)]
#[allow(clippy::boxed_local)]
pub fn try_map_array_element<E>(
    pair: Box<(PlanExpr, PlanExpr)>,
    mut f: impl FnMut(PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    let (array, index) = *pair;
    Ok(PlanExpr::ArrayElement(Box::new((f(array)?, f(index)?))))
}

/// [`map_array_element`] over borrowed operands.
#[inline(never)]
pub fn map_array_element_ref(
    pair: &(PlanExpr, PlanExpr),
    mut f: impl FnMut(&PlanExpr) -> PlanExpr,
) -> PlanExpr {
    PlanExpr::ArrayElement(Box::new((f(&pair.0), f(&pair.1))))
}

/// [`map_array_element_ref`] for a fallible `f`.
#[inline(never)]
pub fn try_map_array_element_ref<E>(
    pair: &(PlanExpr, PlanExpr),
    mut f: impl FnMut(&PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    Ok(PlanExpr::ArrayElement(Box::new((f(&pair.0)?, f(&pair.1)?))))
}

/// Rebuilds `(expr).field` with `f` applied to the operand.
#[inline(never)]
#[allow(clippy::boxed_local)]
pub fn map_get_field(
    pair: Box<(PlanExpr, String)>,
    f: impl FnOnce(PlanExpr) -> PlanExpr,
) -> PlanExpr {
    let (expr, field) = *pair;
    PlanExpr::GetField(Box::new((f(expr), field)))
}

/// [`map_get_field`] for a fallible `f`.
#[inline(never)]
#[allow(clippy::boxed_local)]
pub fn try_map_get_field<E>(
    pair: Box<(PlanExpr, String)>,
    f: impl FnOnce(PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    let (expr, field) = *pair;
    Ok(PlanExpr::GetField(Box::new((f(expr)?, field))))
}

/// [`map_get_field`] over a borrowed operand.
#[inline(never)]
pub fn map_get_field_ref(
    pair: &(PlanExpr, String),
    f: impl FnOnce(&PlanExpr) -> PlanExpr,
) -> PlanExpr {
    PlanExpr::GetField(Box::new((f(&pair.0), pair.1.clone())))
}

/// [`map_get_field_ref`] for a fallible `f`.
#[inline(never)]
pub fn try_map_get_field_ref<E>(
    pair: &(PlanExpr, String),
    f: impl FnOnce(&PlanExpr) -> Result<PlanExpr, E>,
) -> Result<PlanExpr, E> {
    Ok(PlanExpr::GetField(Box::new((f(&pair.0)?, pair.1.clone()))))
}

/// Return the input indices of a projection consisting only of column
/// references, in projection order.
pub fn simple_column_projection_indices(exprs: &[PlanExpr]) -> Option<Vec<usize>> {
    exprs
        .iter()
        .map(|expr| match expr {
            PlanExpr::Column { index, .. } => Some(*index),
            _ => None,
        })
        .collect()
}

impl PlanExpr {
    /// Returns the source span attached directly to this node, or `None`
    /// if it was synthesized by an analyzer/optimizer pass or is a
    /// sentinel like `Wildcard`.
    pub fn span(&self) -> Option<Span> {
        match self {
            PlanExpr::Column { span, .. }
            | PlanExpr::Literal { span, .. }
            | PlanExpr::BinaryOp { span, .. }
            | PlanExpr::UnaryOp { span, .. }
            | PlanExpr::Function { span, .. }
            | PlanExpr::IsNull { span, .. }
            | PlanExpr::IsNotNull { span, .. }
            | PlanExpr::Between { span, .. }
            | PlanExpr::InList { span, .. }
            | PlanExpr::Cast { span, .. }
            | PlanExpr::ScalarSubquery { span, .. }
            | PlanExpr::CaseExpr { span, .. }
            | PlanExpr::Array { span, .. }
            | PlanExpr::ArrayContains { span, .. }
            | PlanExpr::Parameter { span, .. } => *span,
            PlanExpr::Wildcard | PlanExpr::ArrayElement(_) | PlanExpr::GetField(_) => None,
        }
    }

    /// Joins `conditions` with `AND`, in order. `None` without one. A long
    /// list nests only a few levels, see [`join_chain`].
    pub fn conjunction(conditions: Vec<PlanExpr>) -> Option<PlanExpr> {
        Self::chain(conditions, ast::BinaryOp::And)
    }

    /// Joins `conditions` with `OR`, like [`Self::conjunction`].
    pub fn disjunction(conditions: Vec<PlanExpr>) -> Option<PlanExpr> {
        Self::chain(conditions, ast::BinaryOp::Or)
    }

    fn chain(operands: Vec<PlanExpr>, op: ast::BinaryOp) -> Option<PlanExpr> {
        join_chain(operands, |left, right| PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        })
    }

    /// Returns this node's own span if present, otherwise walks the
    /// children to find the nearest descendant span. This lets error
    /// reporters point at the nearest user-visible construct even when
    /// the erroring node is synthetic (e.g., a `Cast` inserted by type
    /// coercion).
    pub fn best_span(&self) -> Option<Span> {
        if let Some(s) = self.span() {
            return Some(s);
        }
        match self {
            PlanExpr::BinaryOp { left, right, .. } => {
                left.best_span().or_else(|| right.best_span())
            }
            PlanExpr::UnaryOp { expr, .. }
            | PlanExpr::IsNull { expr, .. }
            | PlanExpr::IsNotNull { expr, .. }
            | PlanExpr::Cast { expr, .. } => expr.best_span(),
            PlanExpr::Function { args, .. } => args.iter().find_map(|a| a.best_span()),
            PlanExpr::Between {
                expr, low, high, ..
            } => expr
                .best_span()
                .or_else(|| low.best_span())
                .or_else(|| high.best_span()),
            PlanExpr::InList { expr, list, .. } => expr
                .best_span()
                .or_else(|| list.iter().find_map(|e| e.best_span())),
            PlanExpr::Array { elements, .. } => elements.iter().find_map(|e| e.best_span()),
            PlanExpr::ArrayContains { expr, array, .. } => {
                expr.best_span().or_else(|| array.best_span())
            }
            PlanExpr::ArrayElement(pair) => pair.0.best_span().or_else(|| pair.1.best_span()),
            PlanExpr::GetField(pair) => pair.0.best_span(),
            PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                ..
            } => operand
                .as_deref()
                .and_then(|o| o.best_span())
                .or_else(|| {
                    when_clauses
                        .iter()
                        .find_map(|(c, r)| c.best_span().or_else(|| r.best_span()))
                })
                .or_else(|| else_result.as_deref().and_then(|e| e.best_span())),
            PlanExpr::Column { .. }
            | PlanExpr::Literal { .. }
            | PlanExpr::ScalarSubquery { .. }
            | PlanExpr::Parameter { .. }
            | PlanExpr::Wildcard => None,
        }
    }
}

/// Two expressions are equal when they compute the same thing: the same
/// operators on the same operands, the same input columns (by index and name),
/// the same literals of the same type. Spans do not count, nor does the case
/// of a function's name. The printed text is no substitute: it names a column
/// without its table and has no parentheses.
impl PartialEq for PlanExpr {
    fn eq(&self, other: &Self) -> bool {
        self.eq_by(other, &|a, b| a == b)
    }
}

/// Whether two input columns, given by index and name, are one.
type SameColumn<'a> = &'a dyn Fn((usize, &str), (usize, &str)) -> bool;

impl PlanExpr {
    /// `==` with the caller's test for the columns.
    pub(crate) fn eq_by(&self, other: &Self, same_column: SameColumn<'_>) -> bool {
        use PlanExpr as E;
        let same = |a: &Self, b: &Self| a.eq_by(b, same_column);
        match (self, other) {
            (
                E::Column { index, name, .. },
                E::Column {
                    index: index_b,
                    name: name_b,
                    ..
                },
            ) => same_column((*index, name), (*index_b, name_b)),
            (E::Literal { value: a, .. }, E::Literal { value: b, .. }) => same_literal(a, b),
            (E::BinaryOp { .. }, E::BinaryOp { .. }) => same_binary_ops(self, other, same_column),
            (
                E::UnaryOp { op, expr, .. },
                E::UnaryOp {
                    op: op_b,
                    expr: expr_b,
                    ..
                },
            ) => op == op_b && same(expr, expr_b),
            (
                E::Function {
                    name,
                    args,
                    distinct,
                    order_by,
                    ..
                },
                E::Function {
                    name: name_b,
                    args: args_b,
                    distinct: distinct_b,
                    order_by: order_by_b,
                    ..
                },
            ) => {
                name.eq_ignore_ascii_case(name_b)
                    && distinct == distinct_b
                    && same_exprs(args, args_b, same_column)
                    && SortExpr::eq_by(
                        order_by.as_deref().map_or(&[], Vec::as_slice),
                        order_by_b.as_deref().map_or(&[], Vec::as_slice),
                        same_column,
                    )
            }
            (E::IsNull { expr: a, .. }, E::IsNull { expr: b, .. })
            | (E::IsNotNull { expr: a, .. }, E::IsNotNull { expr: b, .. }) => same(a, b),
            (
                E::Between {
                    expr,
                    negated,
                    low,
                    high,
                    ..
                },
                E::Between {
                    expr: expr_b,
                    negated: negated_b,
                    low: low_b,
                    high: high_b,
                    ..
                },
            ) => {
                negated == negated_b && same(expr, expr_b) && same(low, low_b) && same(high, high_b)
            }
            (
                E::InList {
                    expr,
                    list,
                    negated,
                    ..
                },
                E::InList {
                    expr: expr_b,
                    list: list_b,
                    negated: negated_b,
                    ..
                },
            ) => {
                negated == negated_b && same(expr, expr_b) && same_exprs(list, list_b, same_column)
            }
            (
                E::Cast {
                    expr, data_type, ..
                },
                E::Cast {
                    expr: expr_b,
                    data_type: data_type_b,
                    ..
                },
            ) => data_type == data_type_b && same(expr, expr_b),
            (E::Wildcard, E::Wildcard) => true,
            // A subquery's plan reads its own inputs, never `same_column`'s.
            (E::ScalarSubquery { subplan: a, .. }, E::ScalarSubquery { subplan: b, .. }) => a == b,
            (E::CaseExpr { .. }, E::CaseExpr { .. }) => same_cases(self, other, same_column),
            (
                E::Array {
                    elements,
                    element_type,
                    ..
                },
                E::Array {
                    elements: elements_b,
                    element_type: element_type_b,
                    ..
                },
            ) => element_type == element_type_b && same_exprs(elements, elements_b, same_column),
            (
                E::ArrayContains {
                    expr,
                    array,
                    negated,
                    ..
                },
                E::ArrayContains {
                    expr: expr_b,
                    array: array_b,
                    negated: negated_b,
                    ..
                },
            ) => negated == negated_b && same(expr, expr_b) && same(array, array_b),
            (E::ArrayElement(a), E::ArrayElement(b)) => same(&a.0, &b.0) && same(&a.1, &b.1),
            (E::GetField(a), E::GetField(b)) => a.1.eq_ignore_ascii_case(&b.1) && same(&a.0, &b.0),
            (
                E::Parameter {
                    index, type_hint, ..
                },
                E::Parameter {
                    index: index_b,
                    type_hint: type_hint_b,
                    ..
                },
            ) => index == index_b && type_hint == type_hint_b,
            _ => false,
        }
    }
}

/// [`PlanExpr::eq_by`] over two lists.
fn same_exprs(a: &[PlanExpr], b: &[PlanExpr], same_column: SameColumn<'_>) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.eq_by(b, same_column))
}

/// [`PlanExpr::eq_by`] for two binary operations. The parser nests a chain of
/// operators in the left operand, so that side is a loop, not a recursion.
#[inline(never)]
fn same_binary_ops(mut a: &PlanExpr, mut b: &PlanExpr, same_column: SameColumn<'_>) -> bool {
    while let (
        PlanExpr::BinaryOp {
            left, op, right, ..
        },
        PlanExpr::BinaryOp {
            left: left_b,
            op: op_b,
            right: right_b,
            ..
        },
    ) = (a, b)
    {
        if op != op_b || !right.eq_by(right_b, same_column) {
            return false;
        }
        (a, b) = (left, left_b);
    }
    a.eq_by(b, same_column)
}

/// [`PlanExpr::eq_by`] for two CASE expressions.
#[inline(never)]
fn same_cases(a: &PlanExpr, b: &PlanExpr, same_column: SameColumn<'_>) -> bool {
    let (
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        },
        PlanExpr::CaseExpr {
            operand: operand_b,
            when_clauses: when_clauses_b,
            else_result: else_result_b,
            ..
        },
    ) = (a, b)
    else {
        return false;
    };
    let same = |a: &Option<Box<PlanExpr>>, b: &Option<Box<PlanExpr>>| match (a, b) {
        (Some(a), Some(b)) => a.eq_by(b, same_column),
        (None, None) => true,
        _ => false,
    };
    same(operand, operand_b)
        && same(else_result, else_result_b)
        && when_clauses.len() == when_clauses_b.len()
        && when_clauses
            .iter()
            .zip(when_clauses_b)
            .all(|((when, then), (when_b, then_b))| {
                when.eq_by(when_b, same_column) && then.eq_by(then_b, same_column)
            })
}

/// The same value of the same type. Floats by their bits: `0.0 = -0.0`, but
/// the two do not compute the same.
fn same_literal(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.to_bits() == b.to_bits(),
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.to_bits() == b.to_bits(),
        (
            ScalarValue::List { element, values },
            ScalarValue::List {
                element: element_b,
                values: values_b,
            },
        ) => {
            element == element_b
                && values.len() == values_b.len()
                && values.iter().zip(values_b).all(|(a, b)| same_literal(a, b))
        }
        _ => a == b,
    }
}

/// An expression in an ORDER BY clause with sort direction.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SortExpr {
    /// The expression to sort by.
    pub expr: PlanExpr,
    /// Sort ascending.
    pub asc: bool,
    /// Nulls first.
    pub nulls_first: bool,
}

impl SortExpr {
    /// Whether two lists of sort keys order rows the same way, with the
    /// caller's test for the columns ([`PlanExpr::eq_by`]).
    pub(crate) fn eq_by(a: &[Self], b: &[Self], same_column: SameColumn<'_>) -> bool {
        a.len() == b.len()
            && a.iter().zip(b).all(|(a, b)| {
                a.asc == b.asc
                    && a.nulls_first == b.nulls_first
                    && a.expr.eq_by(&b.expr, same_column)
            })
    }

    /// Rewrites every sort key of an aggregate call's `ORDER BY`.
    /// Out-of-line so the recursive expression rewriters that call it keep
    /// small stack frames.
    #[inline(never)]
    pub fn map_exprs(
        order_by: Option<Box<Vec<SortExpr>>>,
        f: &mut dyn FnMut(PlanExpr) -> PlanExpr,
    ) -> Option<Box<Vec<SortExpr>>> {
        order_by.map(|v| {
            Box::new(
                v.into_iter()
                    .map(|s| SortExpr {
                        expr: f(s.expr),
                        ..s
                    })
                    .collect(),
            )
        })
    }

    /// Fallible [`SortExpr::map_exprs`]: the outer `None` means a key could
    /// not be rewritten.
    #[inline(never)]
    pub fn try_map_exprs(
        order_by: Option<Box<Vec<SortExpr>>>,
        f: &mut dyn FnMut(PlanExpr) -> Option<PlanExpr>,
    ) -> Option<Option<Box<Vec<SortExpr>>>> {
        let Some(v) = order_by else { return Some(None) };
        let mut out = Vec::with_capacity(v.len());
        for s in *v {
            out.push(SortExpr {
                expr: f(s.expr)?,
                asc: s.asc,
                nulls_first: s.nulls_first,
            });
        }
        Some(Some(Box::new(out)))
    }

    /// Fallible [`SortExpr::map_exprs_ref`].
    #[inline(never)]
    pub fn try_map_exprs_ref(
        order_by: &Option<Box<Vec<SortExpr>>>,
        f: &mut dyn FnMut(&PlanExpr) -> Option<PlanExpr>,
    ) -> Option<Option<Box<Vec<SortExpr>>>> {
        let Some(v) = order_by else { return Some(None) };
        let mut out = Vec::with_capacity(v.len());
        for s in v.iter() {
            out.push(SortExpr {
                expr: f(&s.expr)?,
                asc: s.asc,
                nulls_first: s.nulls_first,
            });
        }
        Some(Some(Box::new(out)))
    }

    /// Like [`SortExpr::map_exprs`], over borrowed keys.
    #[inline(never)]
    pub fn map_exprs_ref(
        order_by: &Option<Box<Vec<SortExpr>>>,
        f: &mut dyn FnMut(&PlanExpr) -> PlanExpr,
    ) -> Option<Box<Vec<SortExpr>>> {
        order_by.as_ref().map(|v| {
            Box::new(
                v.iter()
                    .map(|s| SortExpr {
                        expr: f(&s.expr),
                        asc: s.asc,
                        nulls_first: s.nulls_first,
                    })
                    .collect(),
            )
        })
    }
}

/// What `CREATE VIEW` stores.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NewView {
    /// The view.
    pub definition: ViewDefinition,
    /// `OR REPLACE`: an existing view of that name is replaced.
    pub or_replace: bool,
}

#[cfg(test)]
pub(crate) fn new_view_for_tests() -> Box<NewView> {
    Box::new(NewView {
        definition: ViewDefinition {
            sql: String::new(),
            catalog: String::new(),
            schema: String::new(),
            dialect: Default::default(),
            columns: Vec::new(),
            query_columns: Vec::new(),
        },
        or_replace: false,
    })
}

/// A logical query plan node.
///
/// Each node represents a relational algebra operation and carries
/// enough information to determine its output schema. Two plans are equal when
/// they are the same nodes over the same tables; see [`PlanExpr`]'s `==`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum LogicalPlan {
    /// Reads all rows from a table.
    TableScan {
        /// The table reference.
        table: TableReference,
        /// The table's column schema.
        schema: Vec<ColumnInfo>,
        /// Optional alias for this table.
        alias: Option<String>,
        /// Connector-specific properties from the table provider.
        #[serde(default)]
        properties: std::collections::HashMap<String, String>,
        /// Cross-fragment dynamic filters this scan should await before
        /// reading rows. Populated by `assign_dynamic_filter_ids` after
        /// `JoinReorder`; empty when the feature is off or no producing
        /// join exists for this scan.
        #[serde(default)]
        dynamic_filters_consumed: Vec<DynamicFilterConsumer>,
    },
    /// Selects/computes columns.
    Projection {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Projected expressions.
        exprs: Vec<PlanExpr>,
        /// Output schema after projection.
        schema: Vec<ColumnInfo>,
    },
    /// Filters rows by a boolean predicate.
    Filter {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Filter predicate.
        predicate: PlanExpr,
    },
    /// Joins two inputs.
    Join {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input.
        right: Box<LogicalPlan>,
        /// Join type.
        join_type: ast::JoinType,
        /// Join condition.
        condition: JoinCondition,
        /// Cross-fragment dynamic filters this join produces from its
        /// build (right) side, to be consumed by an upstream probe-side
        /// scan. Empty for non-INNER/RIGHT joins or when the feature is
        /// off. Populated by `assign_dynamic_filter_ids`.
        #[serde(default)]
        dynamic_filter_ids: Vec<DynamicFilterProducer>,
    },
    /// Groups and aggregates rows.
    Aggregate {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Group-by expressions.
        group_by: Vec<PlanExpr>,
        /// Aggregate expressions.
        aggr_exprs: Vec<PlanExpr>,
        /// Output schema.
        schema: Vec<ColumnInfo>,
    },
    /// Aggregates every grouping set of a ROLLUP, CUBE or GROUPING SETS from
    /// one input stream.
    RollupAggregate {
        input: Box<LogicalPlan>,
        /// The keys of all grouping sets.
        group_by: Vec<PlanExpr>,
        /// The keys of each grouping set, as ascending positions in
        /// `group_by`. The keys a set lacks are NULL in its rows.
        grouping_sets: Vec<Vec<usize>>,
        aggr_exprs: Vec<PlanExpr>,
        /// The keys, the aggregates, then one marker per key: 1 in the rows
        /// of the sets that lack it, else 0.
        schema: Vec<ColumnInfo>,
    },
    /// Orders rows.
    Sort {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Sort expressions.
        order_by: Vec<SortExpr>,
    },
    /// Limits the number of rows.
    Limit {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Maximum number of rows.
        limit: Option<usize>,
        /// Number of rows to skip.
        offset: Option<usize>,
    },
    /// Wraps a plan for EXPLAIN [ANALYZE] output.
    Explain {
        /// The plan to explain.
        input: Box<LogicalPlan>,
        /// `EXPLAIN ANALYZE` — when `true`, the inner plan is executed
        /// at render time and actual root-stream row count is emitted
        /// alongside the static plan tree.
        analyze: bool,
    },
    /// Exchange boundary between distributed fragments.
    ExchangeNode {
        /// The stage that produces this exchange's data.
        stage_id: arneb_common::identifiers::StageId,
        /// Output schema.
        schema: Vec<ColumnInfo>,
    },
    /// Partial (map-side) aggregation for distributed execution.
    PartialAggregate {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Group-by expressions.
        group_by: Vec<PlanExpr>,
        /// Aggregate expressions.
        aggr_exprs: Vec<PlanExpr>,
        /// Output schema.
        schema: Vec<ColumnInfo>,
    },
    /// Final (reduce-side) aggregation combining partial results.
    FinalAggregate {
        /// Input plan (typically an ExchangeNode).
        input: Box<LogicalPlan>,
        /// Group-by expressions.
        group_by: Vec<PlanExpr>,
        /// Aggregate expressions.
        aggr_exprs: Vec<PlanExpr>,
        /// Output schema.
        schema: Vec<ColumnInfo>,
    },
    /// Semi-join: returns left rows where at least one match exists in right.
    SemiJoin {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input (subquery plan).
        right: Box<LogicalPlan>,
        /// Left key expression (evaluated against left input).
        left_key: PlanExpr,
        /// Right key expression (evaluated against right input).
        right_key: PlanExpr,
        /// Optional residual predicate evaluated on a joined
        /// (left, right) row pair when an equi-key match is found.
        /// Column indices reference the concatenated joined layout —
        /// left columns first (0..left_width), then right columns
        /// (left_width..left_width+right_width). The match counts as
        /// a semi-match if at least one paired inner row passes this
        /// residual. Used for correlated EXISTS with mixed equi +
        /// non-equi correlation (e.g. TPC-H Q21's `l2.l_suppkey
        /// <> l1.l_suppkey`).
        residual: Option<PlanExpr>,
        /// Cross-fragment dynamic filters this semi-join produces from
        /// its build (right) side. Same semantics as `Join::dynamic_filter_ids`.
        #[serde(default)]
        dynamic_filter_ids: Vec<DynamicFilterProducer>,
        /// Cross-fragment dynamic filters this join produces in the
        /// reverse direction: the Domain is built from its PROBE (left) key
        /// column at `probe_index` once the left input is fully drained, and
        /// is consumed by a scan under its build (right) child at
        /// `build_index`. Lets a small probe side prune a large build-side
        /// scan before it is shuffled. Exact for semi and anti joins: a right
        /// row whose key is absent from every left row can never match.
        /// Assigned by the fragmenter on the partitioned semi/anti path only.
        #[serde(default)]
        probe_side_filter_ids: Vec<DynamicFilterProducer>,
    },
    /// Anti-join: returns left rows where NO match exists in right.
    AntiJoin {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input (subquery plan).
        right: Box<LogicalPlan>,
        /// Left key expression (evaluated against left input).
        left_key: PlanExpr,
        /// Right key expression (evaluated against right input).
        right_key: PlanExpr,
        /// Optional residual predicate; see [`LogicalPlan::SemiJoin::residual`].
        residual: Option<PlanExpr>,
        /// Reverse-direction dynamic filters; see
        /// [`LogicalPlan::SemiJoin::probe_side_filter_ids`].
        #[serde(default)]
        probe_side_filter_ids: Vec<DynamicFilterProducer>,
    },
    /// Scalar subquery: executes subplan and returns a single scalar value.
    ScalarSubquery {
        /// The subquery plan (must produce at most 1 row, 1 column).
        subplan: Box<LogicalPlan>,
    },
    /// UNION ALL: concatenate outputs of all inputs.
    UnionAll {
        /// Input plans (all must have compatible schemas).
        inputs: Vec<LogicalPlan>,
    },
    /// Deduplicate rows (used for UNION DISTINCT).
    Distinct {
        /// Input plan.
        input: Box<LogicalPlan>,
    },
    /// INTERSECT: rows in both left and right.
    Intersect {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input.
        right: Box<LogicalPlan>,
    },
    /// EXCEPT: rows in left but not in right.
    Except {
        /// Left input.
        left: Box<LogicalPlan>,
        /// Right input.
        right: Box<LogicalPlan>,
    },
    /// CREATE TABLE statement.
    CreateTable {
        name: TableReference,
        schema: Vec<ColumnInfo>,
        /// `IF NOT EXISTS`: an existing table is left as it is.
        if_not_exists: bool,
    },
    /// DROP TABLE statement.
    DropTable {
        name: TableReference,
        if_exists: bool,
    },
    /// CREATE TABLE AS SELECT.
    CreateTableAsSelect {
        name: TableReference,
        source: Box<LogicalPlan>,
    },
    /// INSERT INTO with a source plan, or another statement that gives the
    /// rows of a source to a table: see [`RowChange`].
    InsertInto {
        table: TableReference,
        planned: PlannedWrite,
        source: Box<LogicalPlan>,
    },
    /// DELETE FROM with optional predicate, on a table that is written as a
    /// whole. One whose rows can be addressed gets an
    /// [`InsertInto`](Self::InsertInto) with [`RowChange::Delete`].
    DeleteFrom {
        table: TableReference,
        /// The WHERE predicate as written, for display.
        predicate: Option<String>,
        /// With a predicate: the query reading the rows that stay (those
        /// for which the predicate is not true, NULL included).
        keep: Option<Box<LogicalPlan>>,
    },
    /// CREATE VIEW.
    CreateView {
        name: TableReference,
        view: Box<NewView>,
        /// The view's query, planned to check it.
        plan: Box<LogicalPlan>,
    },
    /// DROP VIEW.
    DropView {
        name: TableReference,
        if_exists: bool,
    },
    /// Window function computation.
    Window {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Window function definitions.
        functions: Vec<WindowFunctionDef>,
    },
    /// Appends a per-row monotonically increasing Int64 column to the
    /// input. Used by `CorrelatedExistsToLeftJoin` (F-Perf11) to give
    /// each outer-side row a stable identity so we can recover its
    /// per-row EXISTS result after a LEFT JOIN duplicates it.
    /// Mirrors Trino's `AssignUniqueIdOperator`, but the counter is a
    /// single coordinator-wide `AtomicI64` rather than Trino's
    /// `(stageId<<54 | partitionId<<40 | rowId)` encoding.
    AssignUniqueId {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// Name of the appended Int64 column (typically `__rowid`).
        id_column: String,
    },
    /// Produces a single empty (zero-column) row. Used as the synthetic
    /// FROM source for `SELECT <expr>, ...` queries without a FROM
    /// clause (e.g. `SELECT 1`, `SELECT 1 + 1`, health checks). The
    /// surrounding `Projection` evaluates literal/constant expressions
    /// against this one-row batch to produce the actual output.
    OneRow,
    /// No rows, with the output columns of the eliminated plan.
    EmptyRelation {
        /// Columns visible to parent operators and clients.
        schema: Vec<ColumnInfo>,
    },
    /// Evaluates the set-returning functions of a `SELECT` list (`unnest`,
    /// `generate_subscripts`). Each input row yields `max(len_i)` rows,
    /// the input columns repeated, followed by one column per SRF; shorter
    /// SRF results pad with NULL, and a NULL or empty array has length 0
    /// (PostgreSQL 10+ semantics). Sits below the final `Projection`.
    ProjectSet {
        /// Input plan.
        input: Box<LogicalPlan>,
        /// The SRFs, each with its array argument (evaluated against the
        /// input).
        srfs: Vec<(SrfKind, PlanExpr)>,
        /// Output schema: the input columns, then one column per SRF.
        schema: Vec<ColumnInfo>,
    },
}

impl LogicalPlan {
    /// The expressions this operator itself evaluates, not those of its inputs.
    pub fn own_exprs(&self) -> Vec<&PlanExpr> {
        use LogicalPlan as L;
        match self {
            L::Projection { exprs, .. } => exprs.iter().collect(),
            L::Filter { predicate, .. } => vec![predicate],
            L::Join {
                condition: JoinCondition::On(on),
                ..
            } => vec![on],
            L::SemiJoin {
                left_key,
                right_key,
                residual,
                ..
            }
            | L::AntiJoin {
                left_key,
                right_key,
                residual,
                ..
            } => [left_key, right_key].into_iter().chain(residual).collect(),
            L::Aggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::RollupAggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::PartialAggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::FinalAggregate {
                group_by,
                aggr_exprs,
                ..
            } => group_by.iter().chain(aggr_exprs).collect(),
            L::Sort { order_by, .. } => order_by.iter().map(|key| &key.expr).collect(),
            L::Window { functions, .. } => functions
                .iter()
                .flat_map(|function| {
                    let keys = function.order_by.iter().map(|key| &key.expr);
                    function
                        .args
                        .iter()
                        .chain(&function.partition_by)
                        .chain(keys)
                })
                .collect(),
            L::ProjectSet { srfs, .. } => srfs.iter().map(|(_, expr)| expr).collect(),
            L::TableScan { .. }
            | L::Join { .. }
            | L::Limit { .. }
            | L::Explain { .. }
            | L::ExchangeNode { .. }
            | L::ScalarSubquery { .. }
            | L::UnionAll { .. }
            | L::Distinct { .. }
            | L::Intersect { .. }
            | L::Except { .. }
            | L::CreateTable { .. }
            | L::DropTable { .. }
            | L::CreateTableAsSelect { .. }
            | L::InsertInto { .. }
            | L::DeleteFrom { .. }
            | L::CreateView { .. }
            | L::DropView { .. }
            | L::AssignUniqueId { .. }
            | L::OneRow
            | L::EmptyRelation { .. } => Vec::new(),
        }
    }

    /// The expressions this operator itself evaluates, to rewrite in place; see [`Self::own_exprs`].
    pub fn own_exprs_mut(&mut self) -> Vec<&mut PlanExpr> {
        use LogicalPlan as L;
        match self {
            L::Projection { exprs, .. } => exprs.iter_mut().collect(),
            L::Filter { predicate, .. } => vec![predicate],
            L::Join {
                condition: JoinCondition::On(on),
                ..
            } => vec![on],
            L::SemiJoin {
                left_key,
                right_key,
                residual,
                ..
            }
            | L::AntiJoin {
                left_key,
                right_key,
                residual,
                ..
            } => [left_key, right_key].into_iter().chain(residual).collect(),
            L::Aggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::RollupAggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::PartialAggregate {
                group_by,
                aggr_exprs,
                ..
            }
            | L::FinalAggregate {
                group_by,
                aggr_exprs,
                ..
            } => group_by.iter_mut().chain(aggr_exprs).collect(),
            L::Sort { order_by, .. } => order_by.iter_mut().map(|key| &mut key.expr).collect(),
            L::Window { functions, .. } => functions
                .iter_mut()
                .flat_map(|function| {
                    let keys = function.order_by.iter_mut().map(|key| &mut key.expr);
                    function
                        .args
                        .iter_mut()
                        .chain(&mut function.partition_by)
                        .chain(keys)
                })
                .collect(),
            L::ProjectSet { srfs, .. } => srfs.iter_mut().map(|(_, expr)| expr).collect(),
            L::TableScan { .. }
            | L::Join { .. }
            | L::Limit { .. }
            | L::Explain { .. }
            | L::ExchangeNode { .. }
            | L::ScalarSubquery { .. }
            | L::UnionAll { .. }
            | L::Distinct { .. }
            | L::Intersect { .. }
            | L::Except { .. }
            | L::CreateTable { .. }
            | L::DropTable { .. }
            | L::CreateTableAsSelect { .. }
            | L::InsertInto { .. }
            | L::DeleteFrom { .. }
            | L::CreateView { .. }
            | L::DropView { .. }
            | L::AssignUniqueId { .. }
            | L::OneRow
            | L::EmptyRelation { .. } => Vec::new(),
        }
    }

    /// Rebuilds a [`LogicalPlan::ProjectSet`] over a (possibly rewritten)
    /// `input`: the SRF columns keep their place at the end of `schema`,
    /// and the input part is refreshed from `input`, so passes that permute
    /// or retype the input's columns keep the schema in step.
    #[inline(never)]
    pub fn rebuild_project_set(
        input: Box<LogicalPlan>,
        srfs: Vec<(SrfKind, PlanExpr)>,
        schema: Vec<ColumnInfo>,
    ) -> LogicalPlan {
        let mut out = input.schema();
        out.extend(schema.into_iter().rev().take(srfs.len()).rev());
        LogicalPlan::ProjectSet {
            input,
            srfs,
            schema: out,
        }
    }
}

/// A set-returning function a [`LogicalPlan::ProjectSet`] evaluates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SrfKind {
    /// `unnest(array)`: one row per element.
    Unnest,
    /// `generate_subscripts(array, 1)`: the subscripts `1..=len`.
    GenerateSubscripts,
    /// `information_schema._pg_expandarray(array)`: one
    /// `STRUCT(x elem, n INT4)` per element, `n` its 1-based subscript.
    ExpandArray,
    /// `unnest(array)` of a `LEFT JOIN UNNEST(...)`: a row for which every
    /// array is NULL or empty is kept, with NULL in the columns of all the
    /// functions beside it.
    UnnestOuter,
    /// `WITH ORDINALITY`: the number of each row among those of its input
    /// row, a BIGINT from 1. The argument is a NULL literal.
    Ordinality,
}

impl SrfKind {
    /// The SQL function name.
    pub fn name(self) -> &'static str {
        match self {
            SrfKind::Unnest | SrfKind::UnnestOuter => "unnest",
            SrfKind::GenerateSubscripts => "generate_subscripts",
            SrfKind::ExpandArray => "_pg_expandarray",
            SrfKind::Ordinality => "ordinality",
        }
    }

    /// The SRF a function name denotes, if any.
    pub fn from_name(name: &str) -> Option<SrfKind> {
        if name.eq_ignore_ascii_case("unnest") {
            Some(SrfKind::Unnest)
        } else if name.eq_ignore_ascii_case("generate_subscripts") {
            Some(SrfKind::GenerateSubscripts)
        } else if name.eq_ignore_ascii_case("information_schema._pg_expandarray")
            || name.eq_ignore_ascii_case("_pg_expandarray")
        {
            Some(SrfKind::ExpandArray)
        } else {
            None
        }
    }

    /// The output column type for an argument of type `array`: the element
    /// type for `unnest`, `Int32` for `generate_subscripts`.
    pub fn output_type(self, array: &DataType) -> DataType {
        match (self, array) {
            (SrfKind::Unnest | SrfKind::UnnestOuter, DataType::List(element)) => {
                (**element).clone()
            }
            (SrfKind::Unnest | SrfKind::UnnestOuter, _) => DataType::Null,
            (SrfKind::Ordinality, _) => DataType::Int64,
            (SrfKind::GenerateSubscripts, _) => DataType::Int32,
            (SrfKind::ExpandArray, DataType::List(element)) => DataType::Struct(vec![
                ("x".to_string(), (**element).clone()),
                ("n".to_string(), DataType::Int32),
            ]),
            (SrfKind::ExpandArray, _) => DataType::Null,
        }
    }

    /// Display of a call with argument `arg`.
    pub fn display(self, arg: &PlanExpr) -> String {
        match self {
            SrfKind::Unnest => format!("unnest({arg})"),
            SrfKind::UnnestOuter => format!("outer unnest({arg})"),
            SrfKind::Ordinality => "ordinality".to_string(),
            SrfKind::GenerateSubscripts => format!("generate_subscripts({arg}, 1)"),
            SrfKind::ExpandArray => format!("_pg_expandarray({arg})"),
        }
    }
}

/// A window function definition within a Window plan node.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WindowFunctionDef {
    /// Function name (e.g., ROW_NUMBER, SUM).
    pub name: String,
    /// Function arguments (column references for aggregates).
    pub args: Vec<PlanExpr>,
    /// PARTITION BY expressions.
    pub partition_by: Vec<PlanExpr>,
    /// ORDER BY expressions with direction.
    pub order_by: Vec<SortExpr>,
    /// The rows of the partition the function reads for each row. LAG, LEAD,
    /// NTILE and the ranking functions read the partition whatever it says.
    pub frame: ast::WindowFrame,
    /// Whether LAG, LEAD, FIRST_VALUE, LAST_VALUE and NTH_VALUE skip NULL values.
    pub ignore_nulls: bool,
    /// Output column name.
    pub output_name: String,
}

impl WindowFunctionDef {
    /// Result type of this window function — the type `WindowExec` produces:
    /// BIGINT for the ranking functions and COUNT, but DOUBLE for
    /// PERCENT_RANK and CUME_DIST; SUM/AVG/MIN/MAX use the
    /// Trino result types of their GROUP BY form (`function_return_type`),
    /// e.g. `SUM(bigint)` → BIGINT, `SUM(decimal(p,s))` → DECIMAL(38,s),
    /// `AVG(decimal(p,s))` → DECIMAL(p,s), MIN/MAX → the argument type.
    /// FIRST_VALUE, LAST_VALUE and NTH_VALUE have the argument's type, LAG and LEAD the
    /// common type of the value and the default.
    /// `input_schema` is the schema the arguments are evaluated against.
    pub fn output_type(&self, input_schema: &[ColumnInfo]) -> DataType {
        match self.name.to_ascii_uppercase().as_str() {
            "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "NTILE" | "COUNT" => DataType::Int64,
            "PERCENT_RANK" | "CUME_DIST" => DataType::Float64,
            "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE" => self
                .args
                .first()
                .and_then(|value| crate::analyzer::plan_expr_type(value, input_schema))
                .unwrap_or(DataType::Null),
            "LAG" | "LEAD" => crate::analyzer::lag_type(&self.args, input_schema),
            // Same Trino result types as the GROUP BY form; WindowExec
            // evaluates them with the same accumulators.
            name => crate::analyzer::function_return_type(name, &self.args, input_schema)
                .unwrap_or(DataType::Float64),
        }
    }
}

/// A join condition in a logical plan.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum JoinCondition {
    /// ON expression.
    On(PlanExpr),
    /// No condition (for CROSS JOIN).
    None,
}

/// Mark the columns an outer join can fill with NULL as nullable: the left
/// side's for RIGHT and FULL joins, the right side's for LEFT and FULL joins.
pub fn null_extend<'a>(
    join_type: ast::JoinType,
    left: impl IntoIterator<Item = &'a mut ColumnInfo>,
    right: impl IntoIterator<Item = &'a mut ColumnInfo>,
) {
    if join_type.null_extends_left() {
        for col in left {
            col.nullable = true;
        }
    }
    if join_type.null_extends_right() {
        for col in right {
            col.nullable = true;
        }
    }
}

/// How far the operators above a plan node read its output.
#[derive(Debug, Clone, Copy)]
enum ReadUntil {
    /// To the end.
    End,
    /// Until a `LIMIT` above, in this fragment or a later one, has enough rows.
    /// An operator that reads its whole input before it returns the first row
    /// still does so.
    Enough,
    /// Perhaps not at all: the node may never run, or not to the end, whatever
    /// operators stand below it.
    Anywhere,
}

impl ReadUntil {
    /// How far an operator that reads its whole input before it returns the
    /// first row reads that input, when its own output is read `self`.
    fn below_blocking(self) -> Self {
        match self {
            ReadUntil::End | ReadUntil::Enough => ReadUntil::End,
            ReadUntil::Anywhere => ReadUntil::Anywhere,
        }
    }
}

impl LogicalPlan {
    /// ORDER BY ... LIMIT 0: the sort never opens its input.
    fn is_zero_topk(&self) -> bool {
        // TopN normalization can move the output projection above the limit.
        let mut root = self;

        while let Self::Projection { input, .. } = root {
            root = input;
        }

        matches!(root, Self::Limit { input, limit: Some(0), offset: None }
            if matches!(input.as_ref(), Self::Sort { .. }))
    }

    /// Whether the fragment with this root plan may stop reading the exchange
    /// of `stage` before its end. Only then may the producers of `stage` take
    /// a reader that goes away for a finished one; for any other exchange rows
    /// would be missing without a trace, so they fail the query.
    ///
    /// A finite `LIMIT` stops what it reads from, wherever it stands in the
    /// plan. `output_may_stop` tells that the reader of the fragment's own
    /// output may stop before its end, as if a `LIMIT` stood above this plan.
    /// Neither reaches the input of an operator that reads all of it before it
    /// returns a row. An exchange read more than once may stop when one of its
    /// readers may. An exchange that is not in the plan may not.
    pub fn may_stop_exchange_early(&self, stage: StageId, output_may_stop: bool) -> bool {
        let until = if output_may_stop {
            ReadUntil::Enough
        } else {
            ReadUntil::End
        };
        self.stops_exchange(stage, until)
    }

    /// [`Self::may_stop_exchange_early`] for a node whose output is read
    /// `until`. The match lists every variant, so a new one must be classified
    /// here.
    fn stops_exchange(&self, stage: StageId, until: ReadUntil) -> bool {
        match self {
            LogicalPlan::ExchangeNode { stage_id, .. } => {
                *stage_id == stage && !matches!(until, ReadUntil::End)
            }

            LogicalPlan::Limit { input, limit, .. } => {
                let until = if self.is_zero_topk() {
                    // The sort does not run.
                    ReadUntil::Anywhere
                } else {
                    match (limit, until) {
                        (Some(_), ReadUntil::End) => ReadUntil::Enough,
                        _ => until,
                    }
                };
                input.stops_exchange(stage, until)
            }

            // The branches run one after the other. The first one always does;
            // with enough rows from it, the later ones do not.
            LogicalPlan::UnionAll { inputs } => {
                let later = match until {
                    ReadUntil::End => ReadUntil::End,
                    ReadUntil::Enough | ReadUntil::Anywhere => ReadUntil::Anywhere,
                };
                inputs.iter().enumerate().any(|(i, input)| {
                    input.stops_exchange(stage, if i == 0 { until } else { later })
                })
            }

            // Pass each batch on as it arrives.
            LogicalPlan::Projection { input, .. }
            | LogicalPlan::ProjectSet { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::AssignUniqueId { input, .. } => input.stops_exchange(stage, until),

            // Read the whole right side before they return the first row, and
            // the left side while they return rows.
            LogicalPlan::Join { left, right, .. }
            | LogicalPlan::SemiJoin { left, right, .. }
            | LogicalPlan::AntiJoin { left, right, .. }
            | LogicalPlan::Intersect { left, right }
            | LogicalPlan::Except { left, right } => {
                left.stops_exchange(stage, until)
                    || right.stops_exchange(stage, until.below_blocking())
            }

            // Read their whole input before they return the first row.
            LogicalPlan::Sort { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::RollupAggregate { input, .. }
            | LogicalPlan::PartialAggregate { input, .. }
            | LogicalPlan::FinalAggregate { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Explain { input, .. }
            | LogicalPlan::ScalarSubquery { subplan: input }
            | LogicalPlan::CreateTableAsSelect { source: input, .. }
            | LogicalPlan::InsertInto { source: input, .. }
            | LogicalPlan::CreateView { plan: input, .. } => {
                input.stops_exchange(stage, until.below_blocking())
            }
            LogicalPlan::DeleteFrom { keep, .. } => keep
                .as_ref()
                .is_some_and(|keep| keep.stops_exchange(stage, until.below_blocking())),

            LogicalPlan::TableScan { .. }
            | LogicalPlan::OneRow
            | LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::DropView { .. } => false,
        }
    }

    /// Whether running this plan writes data or changes the catalog, so
    /// re-running it after a failure is not safe. The match lists every
    /// variant, so a new one must be classified here.
    pub fn writes_data(&self) -> bool {
        match self {
            LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::InsertInto { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. } => true,
            LogicalPlan::Explain { input, .. } => input.writes_data(),
            LogicalPlan::TableScan { .. }
            | LogicalPlan::Projection { .. }
            | LogicalPlan::ProjectSet { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::Join { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::RollupAggregate { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::ExchangeNode { .. }
            | LogicalPlan::PartialAggregate { .. }
            | LogicalPlan::FinalAggregate { .. }
            | LogicalPlan::SemiJoin { .. }
            | LogicalPlan::AntiJoin { .. }
            | LogicalPlan::ScalarSubquery { .. }
            | LogicalPlan::UnionAll { .. }
            | LogicalPlan::Distinct { .. }
            | LogicalPlan::Intersect { .. }
            | LogicalPlan::Except { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::AssignUniqueId { .. }
            | LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::OneRow => false,
        }
    }

    /// Returns the output schema of this plan node.
    pub fn schema(&self) -> Vec<ColumnInfo> {
        with_room(|| self.node_schema())
    }

    /// How many columns [`Self::schema`] has. It copies none of them, where
    /// asking a chain of joins for its schema copies those of every table.
    pub fn width(&self) -> usize {
        match self {
            LogicalPlan::TableScan { schema, .. }
            | LogicalPlan::Projection { schema, .. }
            | LogicalPlan::ProjectSet { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::RollupAggregate { schema, .. }
            | LogicalPlan::PartialAggregate { schema, .. }
            | LogicalPlan::FinalAggregate { schema, .. }
            | LogicalPlan::ExchangeNode { schema, .. } => schema.len(),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::SemiJoin { left: input, .. }
            | LogicalPlan::AntiJoin { left: input, .. } => input.width(),
            LogicalPlan::Join { left, right, .. } => left.width() + right.width(),
            LogicalPlan::Window { input, functions } => input.width() + functions.len(),
            _ => self.schema().len(),
        }
    }

    fn node_schema(&self) -> Vec<ColumnInfo> {
        match self {
            LogicalPlan::TableScan { schema, .. } | LogicalPlan::EmptyRelation { schema } => {
                schema.clone()
            }
            LogicalPlan::Projection { schema, .. } => schema.clone(),
            LogicalPlan::ProjectSet { schema, .. } => schema.clone(),
            LogicalPlan::Filter { input, .. } => input.schema(),
            LogicalPlan::Join {
                left,
                right,
                join_type,
                ..
            } => {
                let mut schema = left.schema();
                let mut right_schema = right.schema();
                null_extend(*join_type, &mut schema, &mut right_schema);
                schema.extend(right_schema);
                schema
            }
            LogicalPlan::Aggregate { schema, .. } => schema.clone(),
            LogicalPlan::RollupAggregate { schema, .. } => schema.clone(),
            LogicalPlan::Sort { input, .. } => input.schema(),
            LogicalPlan::Limit { input, .. } => input.schema(),
            LogicalPlan::Explain { input, .. } => input.schema(),
            LogicalPlan::ExchangeNode { schema, .. } => schema.clone(),
            LogicalPlan::PartialAggregate { schema, .. } => schema.clone(),
            LogicalPlan::FinalAggregate { schema, .. } => schema.clone(),
            LogicalPlan::SemiJoin { left, .. } => left.schema(),
            LogicalPlan::AntiJoin { left, .. } => left.schema(),
            LogicalPlan::ScalarSubquery { subplan } => {
                let sub_schema = subplan.schema();
                if sub_schema.is_empty() {
                    vec![ColumnInfo {
                        name: "scalar_subquery".to_string(),
                        data_type: arneb_common::types::DataType::Utf8,
                        nullable: true,
                    }]
                } else {
                    vec![ColumnInfo {
                        name: sub_schema[0].name.clone(),
                        data_type: sub_schema[0].data_type.clone(),
                        nullable: true,
                    }]
                }
            }
            // DDL/DML plans don't produce tabular output
            LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::InsertInto { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. } => vec![],

            LogicalPlan::UnionAll { inputs } => {
                if inputs.is_empty() {
                    vec![]
                } else {
                    let mut schema = inputs[0].schema();
                    for input in &inputs[1..] {
                        for (column, branch_column) in schema.iter_mut().zip(input.schema()) {
                            column.nullable |= branch_column.nullable;
                        }
                    }
                    schema
                }
            }
            LogicalPlan::Distinct { input } => input.schema(),
            LogicalPlan::Intersect { left, .. } => left.schema(),
            LogicalPlan::Except { left, .. } => left.schema(),
            LogicalPlan::Window { input, functions } => {
                let mut schema = input.schema();
                for f in functions {
                    let data_type = f.output_type(&schema);
                    schema.push(ColumnInfo {
                        name: f.output_name.clone(),
                        data_type,
                        nullable: true,
                    });
                }
                schema
            }
            LogicalPlan::AssignUniqueId { input, id_column } => {
                let mut schema = input.schema();
                schema.push(ColumnInfo {
                    name: id_column.clone(),
                    data_type: DataType::Int64,
                    nullable: false,
                });
                schema
            }
            LogicalPlan::OneRow => vec![],
        }
    }
}

// ---------------------------------------------------------------------------
// Display implementations
// ---------------------------------------------------------------------------

impl PlanExpr {
    /// The operands of `a IS DISTINCT FROM b`.
    fn distinct_from_operands(&self) -> Option<(&PlanExpr, &PlanExpr)> {
        match self {
            PlanExpr::Function { name, args, .. } if name == ast::IS_DISTINCT_FROM => {
                match &args[..] {
                    [left, right] => Some((left, right)),
                    _ => None,
                }
            }
            _ => None,
        }
    }
}

impl fmt::Display for PlanExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some((left, right)) = self.distinct_from_operands() {
            return write!(f, "{left} IS DISTINCT FROM {right}");
        }
        with_room(|| self.fmt_node(f))
    }
}

impl PlanExpr {
    fn fmt_node(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanExpr::Column { name, .. } => write!(f, "{name}"),
            PlanExpr::Literal { value, .. } => write!(f, "{value}"),
            PlanExpr::BinaryOp {
                left, op, right, ..
            } => write!(f, "{left} {op} {right}"),
            PlanExpr::UnaryOp { op, expr, .. } => match expr.distinct_from_operands() {
                Some((left, right)) if *op == ast::UnaryOp::Not => {
                    write!(f, "{left} IS NOT DISTINCT FROM {right}")
                }
                _ => write!(f, "{op} {expr}"),
            },
            PlanExpr::Function {
                name,
                args,
                distinct,
                order_by,
                ..
            } => {
                write!(f, "{name}(")?;
                if *distinct {
                    write!(f, "DISTINCT ")?;
                }
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{arg}")?;
                }
                for (i, s) in order_by.iter().flat_map(|v| v.iter()).enumerate() {
                    write!(f, "{}{}", if i == 0 { " ORDER BY " } else { ", " }, s.expr)?;
                    write!(f, "{}", if s.asc { " ASC" } else { " DESC" })?;
                    write!(
                        f,
                        "{}",
                        if s.nulls_first {
                            " NULLS FIRST"
                        } else {
                            " NULLS LAST"
                        }
                    )?;
                }
                write!(f, ")")
            }
            PlanExpr::IsNull { expr, .. } => write!(f, "{expr} IS NULL"),
            PlanExpr::IsNotNull { expr, .. } => write!(f, "{expr} IS NOT NULL"),
            PlanExpr::Between {
                expr,
                negated,
                low,
                high,
                ..
            } => {
                if *negated {
                    write!(f, "{expr} NOT BETWEEN {low} AND {high}")
                } else {
                    write!(f, "{expr} BETWEEN {low} AND {high}")
                }
            }
            PlanExpr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                write!(f, "{expr}")?;
                if *negated {
                    write!(f, " NOT")?;
                }
                write!(f, " IN (")?;
                for (i, item) in list.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, ")")
            }
            PlanExpr::Cast {
                expr, data_type, ..
            } => write!(f, "CAST({expr} AS {data_type})"),
            PlanExpr::Wildcard => write!(f, "*"),
            PlanExpr::ScalarSubquery { .. } => write!(f, "(scalar_subquery)"),
            PlanExpr::CaseExpr {
                operand,
                when_clauses,
                else_result,
                ..
            } => {
                write!(f, "CASE")?;
                if let Some(op) = operand {
                    write!(f, " {op}")?;
                }
                for (cond, result) in when_clauses {
                    write!(f, " WHEN {cond} THEN {result}")?;
                }
                if let Some(el) = else_result {
                    write!(f, " ELSE {el}")?;
                }
                write!(f, " END")
            }
            PlanExpr::Array { elements, .. } => {
                write!(f, "ARRAY[")?;
                for (i, e) in elements.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{e}")?;
                }
                write!(f, "]")
            }
            PlanExpr::ArrayContains {
                expr,
                array,
                negated,
                ..
            } => {
                if *negated {
                    write!(f, "{expr} <> ALL ({array})")
                } else {
                    write!(f, "{expr} = ANY ({array})")
                }
            }
            PlanExpr::ArrayElement(pair) => write!(f, "({})[{}]", pair.0, pair.1),
            PlanExpr::GetField(pair) => write!(f, "({}).{}", pair.0, pair.1),
            PlanExpr::Parameter {
                index, type_hint, ..
            } => match type_hint {
                Some(t) => write!(f, "${index}::{t}"),
                None => write!(f, "${index}"),
            },
        }
    }
}

/// What a write does with the rows of its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum RowChange {
    /// They are added to the table.
    #[default]
    Insert,
    /// They have the columns that [`TableProvider::with_row_ids`] adds, and
    /// say which of the table's rows to delete.
    ///
    /// [`TableProvider::with_row_ids`]: arneb_catalog::TableProvider::with_row_ids
    Delete,
    /// They have the table's columns and then those: each takes the place of
    /// the row they name.
    Update,
    /// They have the columns of [`Update`](Self::Update), and then a BOOLEAN:
    /// whether the table gets the row. The row they name goes, if they name
    /// one.
    Merge(MergeActions),
}

/// What the clauses of a `MERGE` do, each of which needs a privilege.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct MergeActions {
    /// One adds rows.
    pub inserts: bool,
    /// One changes rows.
    pub updates: bool,
    /// One deletes rows.
    pub deletes: bool,
}

/// A write as planned.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
pub struct PlannedWrite {
    /// What it does.
    pub change: RowChange,
    /// The target's properties when the statement was planned, so that a write
    /// can tell whether the table has changed. Empty for an `INSERT` without a
    /// column list.
    pub properties: std::collections::HashMap<String, String>,
}

/// What a scan reads: the table's name, with the version when the query asks
/// for a past one. Data sources are registered under it, since one query can
/// read several versions of a table, or read one that it changes.
pub fn scan_name(
    table: &TableReference,
    properties: &std::collections::HashMap<String, String>,
) -> String {
    match properties.get(arneb_catalog::TABLE_VERSION_PROPERTY) {
        Some(version) => format!("{table} {version}"),
        None if properties.contains_key(arneb_catalog::ROW_IDS_PROPERTY) => {
            format!("{table} with row IDs")
        }
        None => table.to_string(),
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        with_planning_stack(|| fmt_plan(self, f, 0))
    }
}

fn fmt_plan(plan: &LogicalPlan, f: &mut fmt::Formatter<'_>, indent: usize) -> fmt::Result {
    let pad = "  ".repeat(indent);
    match plan {
        LogicalPlan::TableScan {
            table,
            alias,
            schema,
            properties,
            ..
        } => {
            write!(f, "{pad}TableScan: {}", scan_name(table, properties))?;
            if let Some(a) = alias {
                write!(f, " AS {a}")?;
            }
            write!(
                f,
                " [{}]",
                schema
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )?;
            if let Some(Ok(join)) = crate::remote_join::PushedJoin::from_properties(properties) {
                write!(f, " remote join: {}", join.describe())?;
            }
            Ok(())
        }
        LogicalPlan::Projection { input, exprs, .. } => {
            let expr_strs: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
            writeln!(f, "{pad}Projection: {}", expr_strs.join(", "))?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Filter { input, predicate } => {
            writeln!(f, "{pad}Filter: {predicate}")?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
            ..
        } => {
            let jt = match join_type {
                ast::JoinType::Inner => "Inner",
                ast::JoinType::Left => "Left",
                ast::JoinType::Right => "Right",
                ast::JoinType::Full => "Full",
                ast::JoinType::Cross => "Cross",
            };
            write!(f, "{pad}Join: {jt}")?;
            if let JoinCondition::On(expr) = condition {
                write!(f, " ON {expr}")?;
            }
            writeln!(f)?;
            fmt_plan(left, f, indent + 1)?;
            writeln!(f)?;
            fmt_plan(right, f, indent + 1)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => {
            let gb: Vec<String> = group_by.iter().map(|e| e.to_string()).collect();
            let agg: Vec<String> = aggr_exprs.iter().map(|e| e.to_string()).collect();
            write!(f, "{pad}Aggregate: group_by=[{}]", gb.join(", "))?;
            if !agg.is_empty() {
                write!(f, ", aggr=[{}]", agg.join(", "))?;
            }
            writeln!(f)?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets,
            ..
        } => {
            writeln!(
                f,
                "{pad}RollupAggregate: {} keys, {} grouping sets",
                group_by.len(),
                grouping_sets.len()
            )?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Sort { input, order_by } => {
            let sorts: Vec<String> = order_by
                .iter()
                .map(|s| {
                    let dir = if s.asc { "ASC" } else { "DESC" };
                    let nulls = if s.nulls_first {
                        " NULLS FIRST"
                    } else {
                        " NULLS LAST"
                    };
                    format!("{} {dir}{nulls}", s.expr)
                })
                .collect();
            writeln!(f, "{pad}Sort: {}", sorts.join(", "))?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => {
            write!(f, "{pad}Limit:")?;
            if let Some(l) = limit {
                write!(f, " limit={l}")?;
            }
            if let Some(o) = offset {
                write!(f, " offset={o}")?;
            }
            writeln!(f)?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Explain { input, analyze } => {
            if *analyze {
                writeln!(f, "{pad}Explain ANALYZE:")?;
            } else {
                writeln!(f, "{pad}Explain:")?;
            }
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::ExchangeNode { stage_id, schema } => {
            write!(
                f,
                "{pad}Exchange: stage={stage_id} [{}]",
                schema
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        LogicalPlan::PartialAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => {
            let gb: Vec<String> = group_by.iter().map(|e| e.to_string()).collect();
            let agg: Vec<String> = aggr_exprs.iter().map(|e| e.to_string()).collect();
            write!(f, "{pad}PartialAggregate: group_by=[{}]", gb.join(", "))?;
            if !agg.is_empty() {
                write!(f, ", aggr=[{}]", agg.join(", "))?;
            }
            writeln!(f)?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::FinalAggregate {
            input,
            group_by,
            aggr_exprs,
            ..
        } => {
            let gb: Vec<String> = group_by.iter().map(|e| e.to_string()).collect();
            let agg: Vec<String> = aggr_exprs.iter().map(|e| e.to_string()).collect();
            write!(f, "{pad}FinalAggregate: group_by=[{}]", gb.join(", "))?;
            if !agg.is_empty() {
                write!(f, ", aggr=[{}]", agg.join(", "))?;
            }
            writeln!(f)?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::SemiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            write!(f, "{pad}SemiJoin: {left_key} = {right_key}")?;
            if let Some(r) = residual {
                write!(f, " AND {r}")?;
            }
            writeln!(f)?;
            fmt_plan(left, f, indent + 1)?;
            fmt_plan(right, f, indent + 1)
        }
        LogicalPlan::AntiJoin {
            left,
            right,
            left_key,
            right_key,
            residual,
            ..
        } => {
            write!(f, "{pad}AntiJoin: {left_key} = {right_key}")?;
            if let Some(r) = residual {
                write!(f, " AND {r}")?;
            }
            writeln!(f)?;
            fmt_plan(left, f, indent + 1)?;
            fmt_plan(right, f, indent + 1)
        }
        LogicalPlan::ScalarSubquery { subplan } => {
            writeln!(f, "{pad}ScalarSubquery:")?;
            fmt_plan(subplan, f, indent + 1)
        }
        LogicalPlan::CreateTable { name, .. } => writeln!(f, "{pad}CreateTable: {name}"),
        LogicalPlan::DropTable { name, .. } => writeln!(f, "{pad}DropTable: {name}"),
        LogicalPlan::CreateTableAsSelect { name, source } => {
            writeln!(f, "{pad}CreateTableAsSelect: {name}")?;
            fmt_plan(source, f, indent + 1)
        }
        LogicalPlan::InsertInto {
            table,
            planned,
            source,
        } => {
            let what = match planned.change {
                RowChange::Insert => "InsertInto",
                RowChange::Delete => "DeleteFrom",
                RowChange::Update => "Update",
                RowChange::Merge(_) => "MergeInto",
            };
            writeln!(f, "{pad}{what}: {table}")?;
            fmt_plan(source, f, indent + 1)
        }
        LogicalPlan::DeleteFrom { table, .. } => writeln!(f, "{pad}DeleteFrom: {table}"),
        LogicalPlan::CreateView { name, .. } => writeln!(f, "{pad}CreateView: {name}"),
        LogicalPlan::DropView { name, .. } => writeln!(f, "{pad}DropView: {name}"),
        LogicalPlan::UnionAll { inputs } => {
            writeln!(f, "{pad}UnionAll:")?;
            for input in inputs {
                fmt_plan(input, f, indent + 1)?;
                writeln!(f)?;
            }
            Ok(())
        }
        LogicalPlan::Distinct { input } => {
            writeln!(f, "{pad}Distinct:")?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::Intersect { left, right } => {
            writeln!(f, "{pad}Intersect:")?;
            fmt_plan(left, f, indent + 1)?;
            writeln!(f)?;
            fmt_plan(right, f, indent + 1)
        }
        LogicalPlan::Except { left, right } => {
            writeln!(f, "{pad}Except:")?;
            fmt_plan(left, f, indent + 1)?;
            writeln!(f)?;
            fmt_plan(right, f, indent + 1)
        }
        LogicalPlan::Window { input, functions } => {
            let fns: Vec<String> = functions.iter().map(|f| f.output_name.clone()).collect();
            writeln!(f, "{pad}Window: [{}]", fns.join(", "))?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::AssignUniqueId { input, id_column } => {
            writeln!(f, "{pad}AssignUniqueId: {id_column}")?;
            fmt_plan(input, f, indent + 1)
        }
        LogicalPlan::OneRow => writeln!(f, "{pad}OneRow"),
        LogicalPlan::EmptyRelation { .. } => writeln!(f, "{pad}EmptyRelation"),
        LogicalPlan::ProjectSet { input, srfs, .. } => {
            let calls: Vec<String> = srfs.iter().map(|(k, e)| k.display(e)).collect();
            writeln!(f, "{pad}ProjectSet: [{}]", calls.join(", "))?;
            fmt_plan(input, f, indent + 1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_extend_marks_the_null_extended_side() {
        let column = |name: &str| ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Int32,
            nullable: false,
        };
        for (join_type, left_nullable, right_nullable) in [
            (ast::JoinType::Inner, false, false),
            (ast::JoinType::Cross, false, false),
            (ast::JoinType::Left, false, true),
            (ast::JoinType::Right, true, false),
            (ast::JoinType::Full, true, true),
        ] {
            let mut left = vec![column("l")];
            let mut right = vec![column("r")];
            null_extend(join_type, &mut left, &mut right);
            assert_eq!(left[0].nullable, left_nullable, "{join_type:?} left");
            assert_eq!(right[0].nullable, right_nullable, "{join_type:?} right");
        }
    }

    fn int(value: i64) -> PlanExpr {
        PlanExpr::Literal {
            value: ScalarValue::Int64(value),
            span: None,
        }
    }

    #[test]
    fn a_long_chain_keeps_the_order_of_its_terms() {
        assert_eq!(PlanExpr::conjunction(vec![]), None);
        assert_eq!(PlanExpr::disjunction(vec![int(7)]), Some(int(7)));
        for terms in [2, 64, 65, 5000] {
            let text = |op: &str| {
                (0..terms)
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>()
                    .join(op)
            };
            let chain = PlanExpr::conjunction((0..terms).map(int).collect()).unwrap();
            assert_eq!(chain.to_string(), text(" AND "));
            let chain = PlanExpr::disjunction((0..terms).map(int).collect()).unwrap();
            assert_eq!(chain.to_string(), text(" OR "));
        }
    }

    #[test]
    fn a_deep_expression_is_copied_and_printed_on_a_small_stack() {
        let deep = (0..3000).fold(int(0), |left, _| PlanExpr::BinaryOp {
            left: Box::new(left),
            op: ast::BinaryOp::Minus,
            right: Box::new(int(1)),
            span: None,
        });
        let text = deep.clone().to_string();
        assert_eq!(text.matches(" - 1").count(), 3000);
    }

    #[test]
    fn the_width_of_a_plan_is_that_of_its_schema() {
        let scan = |columns: &[&str]| LogicalPlan::TableScan {
            table: arneb_common::types::TableReference::table("t"),
            schema: columns
                .iter()
                .map(|name| ColumnInfo {
                    name: name.to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                })
                .collect(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(scan(&["a", "b"])),
            predicate: int(1),
        };
        let numbered = LogicalPlan::AssignUniqueId {
            input: Box::new(scan(&["c"])),
            id_column: "id".to_string(),
        };
        let join = |left, right, join_type| LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            condition: JoinCondition::None,
            dynamic_filter_ids: vec![],
        };
        let plan = join(
            join(filter, numbered, ast::JoinType::Left),
            scan(&["d", "e", "f"]),
            ast::JoinType::Cross,
        );
        assert_eq!(plan.schema().len(), 7);
        assert_eq!(plan.width(), 7);
    }

    #[test]
    fn only_zero_row_topk_can_skip_its_exchange() {
        let topk = |k| LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(LogicalPlan::ExchangeNode {
                    stage_id: StageId(7),
                    schema: vec![],
                }),
                order_by: vec![],
            }),
            limit: Some(k),
            offset: None,
        };

        assert!(topk(0).may_stop_exchange_early(StageId(7), false));
        assert!(!topk(1).may_stop_exchange_early(StageId(7), false));

        let projected = LogicalPlan::Projection {
            input: Box::new(topk(0)),
            exprs: vec![],
            schema: vec![],
        };

        assert!(projected.may_stop_exchange_early(StageId(7), false));
    }

    #[test]
    fn limit_early_stop_is_structural_not_just_the_limit_node() {
        // q21/q02 SF30 hardening (2026-06-12): a positive `Limit` only legitimately
        // stops its producer early when NO blocking operator below it drains
        // the input first. `Limit(Sort)` is rewritten into a draining TopKExec,
        // and `Limit` over any blocking op (aggregate / join / window)
        // likewise reads the producer to EOF — so those producers
        // must_drain (a mid-stream drop = silent truncation, not early-stop).
        let exchange = || LogicalPlan::ExchangeNode {
            stage_id: StageId(7),
            schema: vec![],
        };
        let finite_limit = |input: LogicalPlan| LogicalPlan::Limit {
            input: Box::new(input),
            limit: Some(10),
            offset: None,
        };

        // Finite LIMIT directly over a lazy exchange — a real short-circuit.
        assert!(finite_limit(exchange()).may_stop_exchange_early(StageId(7), false));

        // Through pass-through operators (Projection / Filter) it still
        // short-circuits the producer.
        let projection = LogicalPlan::Projection {
            input: Box::new(exchange()),
            exprs: vec![],
            schema: vec![],
        };
        assert!(finite_limit(projection).may_stop_exchange_early(StageId(7), false));
        let filter = LogicalPlan::Filter {
            input: Box::new(exchange()),
            predicate: PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            },
        };
        assert!(finite_limit(filter).may_stop_exchange_early(StageId(7), false));

        // Over a BLOCKING operator the producer is drained to EOF regardless of
        // the limit → NOT an early-stopper (must_drain).
        let sort = LogicalPlan::Sort {
            input: Box::new(exchange()),
            order_by: vec![],
        };
        assert!(!finite_limit(sort).may_stop_exchange_early(StageId(7), false));
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(exchange()),
            group_by: vec![],
            aggr_exprs: vec![],
            schema: vec![],
        };
        assert!(!finite_limit(aggregate).may_stop_exchange_early(StageId(7), false));

        // A blocking operator below a pass-through chain still drains.
        let proj_over_sort = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(exchange()),
                order_by: vec![],
            }),
            exprs: vec![],
            schema: vec![],
        };
        assert!(!finite_limit(proj_over_sort).may_stop_exchange_early(StageId(7), false));

        // Offset-only / unbounded LIMIT reads to EOF — not an early-stopper.
        let offset_only = LogicalPlan::Limit {
            input: Box::new(exchange()),
            limit: None,
            offset: Some(5),
        };
        assert!(!offset_only.may_stop_exchange_early(StageId(7), false));
    }

    #[test]
    fn limit_over_streaming_set_operations_stops_early() {
        // DISTINCT, INTERSECT and EXCEPT stream their output: a LIMIT above
        // them stops pulling once it has its rows, so their producers stop
        // early on purpose and must not be told to drain.
        let exchange = || LogicalPlan::ExchangeNode {
            stage_id: StageId(7),
            schema: vec![],
        };
        let finite_limit = |input: LogicalPlan| LogicalPlan::Limit {
            input: Box::new(input),
            limit: Some(10),
            offset: None,
        };

        let distinct = LogicalPlan::Distinct {
            input: Box::new(exchange()),
        };
        assert!(finite_limit(distinct).may_stop_exchange_early(StageId(7), false));
        let intersect = LogicalPlan::Intersect {
            left: Box::new(exchange()),
            right: Box::new(exchange()),
        };
        assert!(finite_limit(intersect).may_stop_exchange_early(StageId(7), false));
        let except = LogicalPlan::Except {
            left: Box::new(exchange()),
            right: Box::new(exchange()),
        };
        assert!(finite_limit(except).may_stop_exchange_early(StageId(7), false));

        // Through a pass-through operator it still stops early.
        let proj_over_distinct = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(exchange()),
            }),
            exprs: vec![],
            schema: vec![],
        };
        assert!(finite_limit(proj_over_distinct).may_stop_exchange_early(StageId(7), false));

        // DISTINCT passes through: over a blocking input the producer is
        // still read to EOF, so it must drain.
        let distinct_over_sort = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Sort {
                input: Box::new(exchange()),
                order_by: vec![],
            }),
        };
        assert!(!finite_limit(distinct_over_sort).may_stop_exchange_early(StageId(7), false));
        let distinct_over_aggregate = LogicalPlan::Distinct {
            input: Box::new(LogicalPlan::Aggregate {
                input: Box::new(exchange()),
                group_by: vec![],
                aggr_exprs: vec![],
                schema: vec![],
            }),
        };
        assert!(!finite_limit(distinct_over_aggregate).may_stop_exchange_early(StageId(7), false));

        // An offset-only LIMIT over a set operation still reads to EOF.
        let offset_only = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::Distinct {
                input: Box::new(exchange()),
            }),
            limit: None,
            offset: Some(5),
        };
        assert!(!offset_only.may_stop_exchange_early(StageId(7), false));
    }
}

#[cfg(test)]
mod size_tests {
    use super::PlanExpr;

    /// `PlanExpr` is passed by value through deeply recursive planner and
    /// analyzer passes, so its size sets their stack-frame size. Growing it
    /// overflowed the 2 MB default test stack (`scalar_subquery_inside_subquery`),
    /// which is why `Function::order_by` is boxed. Do not raise this bound (it was 96 before `order_by`; `Function` is
    /// one byte over 96 with the boxed field, so 112 is the current size).
    #[test]
    fn plan_expr_stays_small() {
        assert!(std::mem::size_of::<PlanExpr>() <= 112);
    }
}
