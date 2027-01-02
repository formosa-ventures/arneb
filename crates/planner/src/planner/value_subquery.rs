//! `EXISTS (...)`, `x IN (SELECT ...)` and `x > ALL (SELECT ...)` as values:
//! in a SELECT list, under `CASE`, in HAVING and wherever else they are not
//! one of the conditions of a WHERE clause.
//!
//! Each is rewritten to scalar subqueries over an aggregate, which the rest
//! of the planner knows how to run once or, correlated, to join:
//!
//! - `x > ALL (q)`: the least or the greatest value of `q` decides, and
//!   whether `q` has rows and NULLs; see [`quantified`].
//! - `EXISTS (q)`, correlated: `(SELECT count(*) ...) > 0`.
//! - `x IN (q)`: whether `q` has a row with `v = x`, as a correlated count,
//!   and whether `q` has rows and NULLs. Where no join can be added (HAVING,
//!   GROUP BY, ON) or `x` is not a plain expression over columns, `q` is
//!   collected into an array; see [`QueryPlanner::plan_in_collected`].

use super::select_subquery::{
    children, children_mut, for_each_column, outer_reference_error, ref_scope, RefScope,
};
use super::*;
use arneb_sql_parser::Span;

/// Name of the derived table around a subquery and of its column.
const VALUES_TABLE: &str = "\u{0}in";
const VALUES_COLUMN: &str = "\u{0}value";

fn call(name: &str, arg: ast::FunctionArg, distinct: bool, span: Span) -> ast::Expr {
    ast::Expr::Function {
        name: name.to_string(),
        args: vec![arg],
        distinct,
        order_by: Vec::new(),
        span,
    }
}

fn count_rows(span: Span) -> ast::Expr {
    call("count", ast::FunctionArg::Wildcard, false, span)
}

fn of(name: &str, value: &ast::Expr, span: Span) -> ast::Expr {
    call(name, ast::FunctionArg::Unnamed(value.clone()), false, span)
}

fn literal(value: ScalarValue, span: Span) -> ast::Expr {
    ast::Expr::Literal { value, span }
}

fn binary(left: ast::Expr, op: ast::BinaryOp, right: ast::Expr, span: Span) -> ast::Expr {
    let nested = |expr: ast::Expr| {
        Box::new(ast::Expr::Nested {
            expr: Box::new(expr),
            span,
        })
    };
    ast::Expr::BinaryOp {
        left: nested(left),
        op,
        right: nested(right),
        span,
    }
}

fn not(expr: ast::Expr, span: Span) -> ast::Expr {
    ast::Expr::UnaryOp {
        op: ast::UnaryOp::Not,
        expr: Box::new(ast::Expr::Nested {
            expr: Box::new(expr),
            span,
        }),
        span,
    }
}

fn case(whens: Vec<(ast::Expr, ast::Expr)>, other: ast::Expr, span: Span) -> ast::Expr {
    let (conditions, results) = whens.into_iter().unzip();
    ast::Expr::Case {
        operand: None,
        conditions,
        results,
        else_result: Some(Box::new(other)),
        span,
    }
}

fn select(
    value: ast::Expr,
    from: Vec<ast::TableWithJoins>,
    filter: Option<Box<ast::Expr>>,
) -> ast::Query {
    ast::Query {
        ctes: Vec::new(),
        body: ast::QueryBody::Select(ast::SelectBody {
            distinct: false,
            projection: vec![ast::SelectItem::UnnamedExpr(value)],
            from,
            selection: filter,
            group_by: Vec::new(),
            having: None,
        }),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }
}

fn scalar(query: ast::Query, span: Span) -> ast::Expr {
    ast::Expr::Subquery {
        query: Box::new(query),
        span,
    }
}

/// 0 if the subquery has no row, 1 if one of its values is NULL, 2 otherwise.
fn contents(value: &ast::Expr, span: Span) -> ast::Expr {
    let int = |n| literal(ScalarValue::Int32(n), span);
    let zero = literal(ScalarValue::Int64(0), span);
    case(
        vec![
            (
                binary(count_rows(span), ast::BinaryOp::Eq, zero, span),
                int(0),
            ),
            (
                binary(
                    of("count", value, span),
                    ast::BinaryOp::Lt,
                    count_rows(span),
                    span,
                ),
                int(1),
            ),
        ],
        int(2),
        span,
    )
}

/// The value that a subquery selects, if an aggregate over its rows can take
/// the value's place in the same SELECT.
fn plain_value(query: &ast::Query) -> Option<(&ast::SelectBody, &ast::Expr)> {
    let ast::QueryBody::Select(body) = &query.body else {
        return None;
    };
    let [ast::SelectItem::UnnamedExpr(value) | ast::SelectItem::ExprWithAlias { expr: value, .. }] =
        body.projection.as_slice()
    else {
        return None;
    };
    let plain = query.ctes.is_empty()
        && query.limit.is_none()
        && query.offset.is_none()
        && !body.from.is_empty()
        && groups_plainly(body)
        && body.having.is_none()
        && is_plain(value);
    plain.then_some((body, value))
}

/// Whether the groups of `body`, if it has any, all have a row in them: a
/// grouping set can have one that no row is in.
fn groups_plainly(body: &ast::SelectBody) -> bool {
    let mut elements = body.group_by.iter();
    elements.all(|element| matches!(element, ast::GroupingElement::Expr(_)))
}

/// Whether `expr` gives one value per row by itself: no aggregate, window or
/// set-returning function and no subquery.
fn is_plain(expr: &ast::Expr) -> bool {
    let own = match expr {
        ast::Expr::Function { name, .. } => {
            !is_aggregate_function(name)
                && !["unnest", "generate_subscripts", "generate_series"]
                    .iter()
                    .any(|srf| name.eq_ignore_ascii_case(srf))
        }
        ast::Expr::Subquery { .. }
        | ast::Expr::InSubquery { .. }
        | ast::Expr::Exists { .. }
        | ast::Expr::Quantified { .. }
        | ast::Expr::WindowFunction { .. } => false,
        _ => true,
    };
    own && children(expr).into_iter().all(is_plain)
}

/// `(SELECT aggregate(v) FROM (query) AS t(v))`, or the same without the
/// derived table where that is possible, which a correlated subquery needs.
fn aggregated(
    query: &ast::Query,
    span: Span,
    aggregate: &dyn Fn(&ast::Expr) -> ast::Expr,
) -> ast::Expr {
    let query = match plain_value(query) {
        // What is left is a set of values: neither their order nor how often
        // each is there matters, so DISTINCT and GROUP BY go too.
        Some((body, value)) => select(aggregate(value), body.from.clone(), body.selection.clone()),
        None => {
            let (from, value) = derived(query, span);
            select(aggregate(&value), from, None)
        }
    };
    scalar(query, span)
}

fn derived(query: &ast::Query, span: Span) -> (Vec<ast::TableWithJoins>, ast::Expr) {
    let from = ast::TableWithJoins {
        relation: ast::TableFactor::Subquery {
            query: Box::new(query.clone()),
            alias: VALUES_TABLE.to_string(),
            column_aliases: vec![VALUES_COLUMN.to_string()],
        },
        joins: Vec::new(),
    };
    let value = ast::Expr::Column {
        col_ref: ast::ColumnRef::qualified(VALUES_TABLE, VALUES_COLUMN, span),
        span,
    };
    (vec![from], value)
}

/// `expr op ALL (query)`, or `expr op ANY (query)` unless `all`, as scalar
/// subqueries. Without rows `ALL` is true and `ANY` is false. Otherwise the
/// value of `query` that is hardest (easiest) to satisfy decides, except that
/// a NULL among the values leaves open what is not decided by the others.
fn quantified(
    expr: &ast::Expr,
    op: ast::BinaryOp,
    all: bool,
    query: &ast::Query,
    span: Span,
) -> ast::Expr {
    use ast::BinaryOp as Op;
    if (op, all) == (Op::NotEq, false) {
        return not(quantified(expr, Op::Eq, true, query, span), span);
    }
    let compare = |function: &str| {
        let bound = aggregated(query, span, &|value| of(function, value, span));
        binary(expr.clone(), op, bound, span)
    };
    let holds = match (op, all) {
        (Op::Gt | Op::GtEq, true) | (Op::Lt | Op::LtEq, false) => compare("max"),
        (Op::Lt | Op::LtEq, true) | (Op::Gt | Op::GtEq, false) => compare("min"),
        // `= ALL`; the parser makes `= ANY` and `<> ALL` an IN.
        _ => binary(compare("min"), Op::And, compare("max"), span),
    };
    let has = |n| {
        let contents = aggregated(query, span, &|value| contents(value, span));
        binary(contents, Op::Eq, literal(ScalarValue::Int32(n), span), span)
    };
    let boolean = |b| literal(ScalarValue::Boolean(b), span);
    let decided = if all {
        not(holds.clone(), span)
    } else {
        holds.clone()
    };
    case(
        vec![
            (has(0), boolean(all)),
            (decided, boolean(!all)),
            (has(1), literal(ScalarValue::Null, span)),
        ],
        holds,
        span,
    )
}

/// Rewrites every `x > ALL (SELECT ...)` in `expr`.
#[inline(never)]
pub(super) fn lower_quantified(expr: &mut ast::Expr) {
    for child in children_mut(expr) {
        lower_quantified(child);
    }
    if let ast::Expr::Quantified {
        expr: tested,
        op,
        all,
        subquery,
        span,
    } = expr
    {
        *expr = quantified(tested, *op, *all, subquery, *span);
    }
}

pub(super) fn contains_quantified(expr: &ast::Expr) -> bool {
    matches!(expr, ast::Expr::Quantified { .. })
        || children(expr).into_iter().any(contains_quantified)
}

/// Visits every `EXISTS` and `IN (SELECT ...)`, in a fixed order, and not
/// those in the left side of another `IN`.
#[inline(never)]
fn for_each_predicate(expr: &mut ast::Expr, f: &mut dyn FnMut(&mut ast::Expr)) {
    if matches!(
        expr,
        ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. }
    ) {
        return f(expr);
    }
    for child in children_mut(expr) {
        for_each_predicate(child, f);
    }
}

/// Whether `expr` has a subquery that [`QueryPlanner::filter_nested_subqueries`] does not
/// reach through AND, OR and NOT.
fn has_value_subquery(expr: &ast::Expr) -> bool {
    use ast::Expr as E;
    match expr {
        E::Nested { expr, .. }
        | E::UnaryOp {
            op: ast::UnaryOp::Not,
            expr,
            ..
        } => has_value_subquery(expr),
        E::BinaryOp {
            left,
            op: ast::BinaryOp::And | ast::BinaryOp::Or,
            right,
            ..
        } => has_value_subquery(left) || has_value_subquery(right),
        E::Exists { .. } => false,
        E::InSubquery { expr, .. } => !is_free_of_queries(expr),
        other => !is_free_of_queries(other),
    }
}

pub(super) fn is_free_of_queries(expr: &ast::Expr) -> bool {
    !matches!(
        expr,
        ast::Expr::Subquery { .. }
            | ast::Expr::Quantified { .. }
            | ast::Expr::InSubquery { .. }
            | ast::Expr::Exists { .. }
    ) && children(expr).into_iter().all(is_free_of_queries)
}

/// Whether `expr` is a comparison whose subqueries, if any, are operands of
/// it or of arithmetic in it, which is what
/// [`QueryPlanner::extract_correlated_scalar_subqueries`] has dealt with.
fn is_handled_comparison(expr: &ast::Expr) -> bool {
    fn arithmetic(expr: &ast::Expr) -> bool {
        match expr {
            ast::Expr::Subquery { .. } => true,
            ast::Expr::Nested { expr, .. } => arithmetic(expr),
            ast::Expr::BinaryOp {
                left,
                op:
                    ast::BinaryOp::Plus
                    | ast::BinaryOp::Minus
                    | ast::BinaryOp::Multiply
                    | ast::BinaryOp::Divide
                    | ast::BinaryOp::Modulo,
                right,
                ..
            } => arithmetic(left) && arithmetic(right),
            other => is_free_of_queries(other),
        }
    }
    use ast::BinaryOp as Op;
    matches!(expr, ast::Expr::BinaryOp {
        left,
        op: Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq,
        right,
        ..
    } if arithmetic(left) && arithmetic(right))
}

/// Applies `f` to what [`has_value_subquery`] finds below AND, OR and NOT.
fn for_each_value_part(expr: &mut ast::Expr, f: &mut dyn FnMut(&mut ast::Expr)) {
    use ast::Expr as E;
    match expr {
        E::Nested { expr, .. }
        | E::UnaryOp {
            op: ast::UnaryOp::Not,
            expr,
            ..
        } => for_each_value_part(expr, f),
        E::BinaryOp {
            left,
            op: ast::BinaryOp::And | ast::BinaryOp::Or,
            right,
            ..
        } => {
            for_each_value_part(left, f);
            for_each_value_part(right, f);
        }
        E::Exists { .. } => {}
        E::InSubquery { expr, .. } => f(expr),
        other => f(other),
    }
}

impl QueryPlanner<'_> {
    /// Rewrites each `EXISTS` and `IN (SELECT ...)` in `expr` that needs a
    /// join, in a place where a join can be added. With `grouped` only the
    /// correlated ones: GROUP BY has to recognize the others.
    /// Returns whether anything changed.
    pub(super) async fn lower_predicates(
        &self,
        expr: &mut ast::Expr,
        ctx: &PlanningContext,
        grouped: bool,
    ) -> Result<bool, PlanError> {
        let mut found = Vec::new();
        for_each_predicate(expr, &mut |e| found.push(e.clone()));
        let mut replacements = Vec::with_capacity(found.len());
        for predicate in &found {
            replacements.push(match predicate {
                ast::Expr::Exists {
                    subquery,
                    negated,
                    span,
                } => {
                    self.correlated_exists(subquery, *negated, *span, ctx)
                        .await?
                }
                ast::Expr::InSubquery {
                    expr,
                    subquery,
                    negated,
                    span,
                } => {
                    self.joined_in(expr, subquery, *negated, *span, ctx, grouped)
                        .await?
                }
                _ => None,
            });
        }
        let changed = replacements.iter().any(Option::is_some);
        let mut next = replacements.into_iter();
        for_each_predicate(expr, &mut |e| {
            if let Some(Some(replacement)) = next.next() {
                *e = replacement;
            }
        });
        Ok(changed)
    }

    /// How many columns `query` has, or `None` if it cannot be planned without
    /// those of `outer`.
    async fn uncorrelated_width(
        &self,
        query: &ast::Query,
        outer: &PlanningContext,
    ) -> Result<Option<usize>, PlanError> {
        match self.plan_query(query).await {
            Ok(plan) => Ok(Some(plan.schema().len())),
            Err(error) => match outer_reference_error(error, outer) {
                PlanError::UnsupportedExpression { .. } => Ok(None),
                error => Err(error),
            },
        }
    }

    /// A correlated `[NOT] EXISTS (query)` as a count. `None` if it is not
    /// correlated.
    async fn correlated_exists(
        &self,
        query: &ast::Query,
        negated: bool,
        span: Span,
        outer: &PlanningContext,
    ) -> Result<Option<ast::Expr>, PlanError> {
        if self.uncorrelated_width(query, outer).await?.is_some() {
            return Ok(None);
        }
        let refused = |what: &str| PlanError::UnsupportedExpression {
            message: format!(
                "correlated subquery {what} in an EXISTS used as a value is not supported"
            ),
            location: Some(span.start),
        };
        let ast::QueryBody::Select(body) = &query.body else {
            return Err(refused("with UNION, INTERSECT or EXCEPT"));
        };
        if !query.ctes.is_empty() {
            return Err(refused("with WITH"));
        }
        // A row stays a row under any other LIMIT.
        let limited = query.limit.as_ref().is_some_and(|limit| {
            !matches!(
                **limit,
                ast::Expr::Literal {
                    value: ScalarValue::Int32(1..) | ScalarValue::Int64(1..),
                    ..
                }
            )
        });
        if limited || query.offset.is_some() {
            return Err(refused("with LIMIT/OFFSET"));
        }
        if body.having.is_some() || !groups_plainly(body) {
            return Err(refused("with HAVING or grouping sets"));
        }
        let aggregates = body.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                self.contains_aggregate(e)
            }
            _ => false,
        });
        if body.group_by.is_empty() && aggregates {
            // Always one row.
            return Ok(Some(literal(ScalarValue::Boolean(!negated), span)));
        }
        let rows = if body.from.is_empty() {
            // `SELECT 1 WHERE <condition>`.
            let holds = body.selection.clone().map(|condition| {
                let boolean = |b| literal(ScalarValue::Boolean(b), span);
                case(
                    vec![(*condition, boolean(!negated))],
                    boolean(negated),
                    span,
                )
            });
            return Ok(holds);
        } else {
            select(count_rows(span), body.from.clone(), body.selection.clone())
        };
        let op = if negated {
            ast::BinaryOp::Eq
        } else {
            ast::BinaryOp::Gt
        };
        let zero = literal(ScalarValue::Int64(0), span);
        Ok(Some(binary(scalar(rows, span), op, zero, span)))
    }

    /// `expr [NOT] IN (query)` over correlated counts. `None` if it is better
    /// collected.
    async fn joined_in(
        &self,
        expr: &ast::Expr,
        query: &ast::Query,
        negated: bool,
        span: Span,
        outer: &PlanningContext,
        grouped: bool,
    ) -> Result<Option<ast::Expr>, PlanError> {
        let width = self.uncorrelated_width(query, outer).await?;
        if width.is_some_and(|width| width != 1) {
            return Err(PlanError::invalid_expression(
                "subquery must return only one column",
            ));
        }
        let correlated = width.is_none();
        if !correlated && (grouped || !is_plain(expr)) {
            return Ok(None);
        }
        let refused = |what: &str| PlanError::UnsupportedExpression {
            message: format!(
                "correlated subquery {what} in an IN used as a value is not supported"
            ),
            location: Some(span.start),
        };
        let mut tested = expr.clone();
        let (from, selection, value) = if correlated {
            let Some((body, value)) = plain_value(query) else {
                return Err(refused("with anything but a plain SELECT of one column"));
            };
            if !is_plain(expr) {
                return Err(refused(
                    "next to an aggregate, a window function or a subquery",
                ));
            }
            let (_, inner) = self.plan_from(&body.from).await?;
            if !qualify_outer(&mut tested, outer, &inner) {
                return Err(refused(
                    "with a column of the same name as the value tested",
                ));
            }
            (body.from.clone(), body.selection.clone(), value.clone())
        } else {
            let (from, value) = derived(query, span);
            (from, None, value)
        };
        let same = binary(value.clone(), ast::BinaryOp::Eq, tested, span);
        let matching = match &selection {
            Some(condition) => combine_and(vec![(**condition).clone(), same]),
            None => Some(same),
        };
        let zero = literal(ScalarValue::Int64(0), span);
        let matches = scalar(
            select(count_rows(span), from.clone(), matching.map(Box::new)),
            span,
        );
        let contents = scalar(select(contents(&value, span), from, selection), span);
        let has = |n| {
            let n = literal(ScalarValue::Int32(n), span);
            binary(contents.clone(), ast::BinaryOp::Eq, n, span)
        };
        let boolean = |b| literal(ScalarValue::Boolean(b), span);
        let null = || literal(ScalarValue::Null, span);
        let is_null = ast::Expr::IsNull {
            expr: Box::new(ast::Expr::Nested {
                expr: Box::new(expr.clone()),
                span,
            }),
            span,
        };
        Ok(Some(case(
            vec![
                (
                    binary(matches, ast::BinaryOp::Gt, zero, span),
                    boolean(!negated),
                ),
                (has(0), boolean(negated)),
                (is_null, null()),
                (has(1), null()),
            ],
            boolean(negated),
            span,
        )))
    }

    /// `EXISTS (query)` as a value where no join can be added.
    pub(super) async fn plan_exists_once(
        &self,
        query: &ast::Query,
        negated: bool,
        ctx: &PlanningContext,
    ) -> Result<PlanExpr, PlanError> {
        let plan = self
            .plan_query(query)
            .await
            .map_err(|e| outer_reference_error(e, ctx))?;
        Ok(self.exists_condition(plan, negated))
    }

    /// `expr [NOT] IN (query)` where no join can be added: the distinct
    /// values of `query` are collected into an array.
    pub(super) async fn plan_in_collected(
        &self,
        expr: &ast::Expr,
        query: &ast::Query,
        negated: bool,
        span: Span,
        ctx: &PlanningContext,
    ) -> Result<PlanExpr, PlanError> {
        let plan = self
            .plan_query(query)
            .await
            .map_err(|e| outer_reference_error(e, ctx))?;
        let schema = plan.schema();
        let [column] = schema.as_slice() else {
            return Err(PlanError::invalid_expression(
                "subquery must return only one column",
            ));
        };
        let element = match &column.data_type {
            DataType::Null => DataType::Int32,
            other => other.clone(),
        };
        let (from, value) = derived(query, span);
        let value = ast::Expr::Cast {
            expr: Box::new(value),
            data_type: element.clone(),
            length: None,
            span,
        };
        let none = ScalarValue::List {
            values: Vec::new(),
            element: Box::new(element),
        };
        let all = call("array_agg", ast::FunctionArg::Unnamed(value), true, span);
        let zero = literal(ScalarValue::Int64(0), span);
        let empty = binary(count_rows(span), ast::BinaryOp::Eq, zero, span);
        let all = case(vec![(empty, literal(none, span))], all, span);
        let found = ast::Expr::AnyAll {
            expr: Box::new(expr.clone()),
            op: if negated {
                ast::AnyAllOp::NotEqAll
            } else {
                ast::AnyAllOp::EqAny
            },
            array: Box::new(scalar(select(all, from, None), span)),
            span,
        };
        self.plan_expr(&found, ctx).await
    }

    /// Takes the subqueries out of the WHERE conditions `condition` that are
    /// neither conditions themselves nor compared directly: adds their joins
    /// to `plan` and their columns to `ctx`.
    pub(super) async fn join_value_subqueries(
        &self,
        mut plan: LogicalPlan,
        condition: ast::Expr,
        ctx: &mut PlanningContext,
    ) -> Result<(LogicalPlan, ast::Expr), PlanError> {
        let mut parts = split_and(&condition);
        for part in &mut parts {
            if !has_value_subquery(part) || is_handled_comparison(part) {
                continue;
            }
            let mut values = Vec::new();
            for_each_value_part(part, &mut |e| values.push(e.clone()));
            for value in &mut values {
                self.lower_predicates(value, ctx, false).await?;
            }
            let items: Vec<_> = values
                .iter()
                .cloned()
                .map(ast::SelectItem::UnnamedExpr)
                .collect();
            if let Some((items, subqueries)) =
                self.rewrite_select_list_subqueries(&items, ctx).await?
            {
                for subquery in subqueries {
                    plan = subquery.attach(plan, &|expr| Ok(expr.clone()))?;
                }
                for (value, item) in values.iter_mut().zip(items) {
                    if let ast::SelectItem::UnnamedExpr(expr)
                    | ast::SelectItem::ExprWithAlias { expr, .. } = item
                    {
                        *value = expr;
                    }
                }
            }
            let mut values = values.into_iter();
            for_each_value_part(part, &mut |e| {
                *e = values.next().expect("the same parts");
            });
        }
        let condition = combine_and(parts).expect("at least one condition");
        Ok((plan, condition))
    }
}

/// Makes every column of `expr` one of `outer` inside a subquery over `inner`
/// too. `false` if a column of `inner` is in the way.
fn qualify_outer(expr: &mut ast::Expr, outer: &PlanningContext, inner: &PlanningContext) -> bool {
    select_subquery::replace_columns(expr, &mut |c| {
        if ref_scope(c, outer, inner) == RefScope::Outer {
            return None;
        }
        let path = outer.resolve_path(c, None).ok()?;
        let (qualifier, column) = &outer.columns[path.index];
        if !path.fields.is_empty() {
            return None;
        }
        let mut parts = qualifier.as_ref()?.0.iter().rev().cloned();
        let col_ref = ast::ColumnRef {
            name: column.name.clone(),
            table: parts.next(),
            schema: parts.next(),
            catalog: parts.next(),
            span: c.span,
        };
        Some(ast::Expr::Column {
            col_ref,
            span: c.span,
        })
    });
    let mut outside = true;
    for_each_column(expr, &mut |c| {
        outside &= ref_scope(c, outer, inner) == RefScope::Outer;
    });
    outside
}
