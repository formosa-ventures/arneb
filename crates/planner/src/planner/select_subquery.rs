//! Correlated scalar subqueries in `SELECT` lists.
//!
//! [`QueryPlanner::rewrite_select_list_subqueries`] runs before the
//! projection is planned. It finds every `(SELECT ...)` in the select items,
//! at any depth (inside `CASE` conditions and branches, function arguments,
//! comparisons, casts, arithmetic), and replaces each *correlated* one with
//! an expression over the columns of a LEFT JOIN that
//! [`SelectSubquery::attach`] adds to the input:
//!
//! - The subquery's `WHERE` must be a conjunction of correlation equalities
//!   `inner_expr = outer_expr` (either side may be an expression), inner-only
//!   predicates (kept in the subquery) and outer-only predicates (lifted out
//!   as a guard).
//! - An aggregate subquery reuses the WHERE-side [`LeftJoinSpec`] build, so
//!   an unmatched or guarded-out row gets the empty-set value (COUNT → 0).
//! - A non-aggregate subquery is grouped by its keys, carrying each inner
//!   column its value reads (`min`, or `bool_and` for booleans) and the
//!   group's row count. Its value is then evaluated over the outer row as
//!   `CASE WHEN <guard> AND rows IS NOT NULL THEN __single_row_check(rows,
//!   value) END`. `__single_row_check` raises PostgreSQL's multi-row error;
//!   since `CASE` evaluates a branch only on the rows that take it, a
//!   subquery under a branch that is not taken never raises it.
//!
//! Uncorrelated subqueries are left alone and keep the execute-once-and-fold
//! path. Other correlated shapes fail with a "correlated subquery ... is not
//! supported" error instead of "column not found".

use super::select_clauses::SharedName;
use super::*;

/// Planning-context qualifier of the columns a decorrelated SELECT-list
/// subquery join appends. Not a user column, so `*` skips them.
pub(super) const SELECT_SUBQUERY_QUALIFIER: &str = "\u{0}subquery";

/// Name of the internal function that enforces a scalar subquery's
/// single-row rule on the rows that evaluate it.
const SINGLE_ROW_CHECK: &str = "__single_row_check";

/// A correlated subquery of the SELECT list, decorrelated.
pub(super) struct SelectSubquery {
    /// Its number, which is part of the names of its columns.
    number: usize,
    /// What its value is, over the outer columns and those of the join.
    replacement: ast::Expr,
    /// The LEFT JOIN to add below the projection. None when the subquery has
    /// no FROM and is inlined.
    join: Option<SelectSubqueryJoin>,
}

struct SelectSubqueryJoin {
    /// Right side. Its first `outer_keys.len()` columns are the inner keys.
    plan: LogicalPlan,
    /// Outer key expressions, paired by position with the inner keys.
    outer_keys: Vec<PlanExpr>,
}

impl SelectSubqueryJoin {
    /// Whether `other` adds the same columns. Only their names, which carry
    /// the number of the subquery, differ then.
    fn same(&self, other: &Self, ctx: &PlanningContext) -> bool {
        use LogicalPlan::Projection;
        let (
            Projection { input, exprs, .. },
            Projection {
                input: other_input,
                exprs: other_exprs,
                ..
            },
        ) = (&self.plan, &other.plan)
        else {
            return false;
        };
        input == other_input
            && exprs == other_exprs
            && ctx.same_list(&self.outer_keys, &other.outer_keys)
    }
}

/// [`SelectSubquery`] before its outer columns are resolved.
struct Decorrelated {
    replacement: ast::Expr,
    /// The right side of the join and its outer keys.
    join: Option<(LogicalPlan, Vec<ast::Expr>)>,
}

/// Select items with their correlated subqueries rewritten, plus those
/// subqueries.
pub(super) type RewrittenSelectList = (Vec<ast::SelectItem>, Vec<SelectSubquery>);

impl SelectSubquery {
    /// The expressions of the outer query that the join compares.
    pub(super) fn outer_keys(&self) -> &[PlanExpr] {
        self.join.as_ref().map_or(&[], |join| &join.outer_keys)
    }

    /// LEFT JOINs the subquery onto `plan`.
    pub(super) fn attach(
        self,
        plan: LogicalPlan,
        lower: select_clauses::Lower<'_>,
    ) -> Result<LogicalPlan, PlanError> {
        let Some(join) = self.join else {
            return Ok(plan);
        };
        let offset = plan.schema().len();
        let schema = join.plan.schema();
        let mut keys = Vec::with_capacity(join.outer_keys.len());
        for (i, outer) in join.outer_keys.iter().enumerate() {
            keys.push(PlanExpr::BinaryOp {
                left: Box::new(lower(outer)?),
                op: ast::BinaryOp::Eq,
                right: Box::new(PlanExpr::Column {
                    index: offset + i,
                    name: schema[i].name.clone(),
                    span: None,
                }),
                span: None,
            });
        }
        let condition =
            PlanExpr::conjunction(keys).expect("a decorrelated subquery has at least one key");
        Ok(LogicalPlan::Join {
            left: Box::new(plan),
            right: Box::new(join.plan),
            join_type: ast::JoinType::Left,
            condition: JoinCondition::On(condition),
            dynamic_filter_ids: Vec::new(),
        })
    }
}

impl QueryPlanner<'_> {
    /// Rewrites the correlated scalar subqueries in `items` (see the module
    /// docs), and appends the columns of their joins to `ctx` under
    /// [`SELECT_SUBQUERY_QUALIFIER`]. `None` when there is nothing to rewrite,
    /// so the caller plans the items exactly as before.
    pub(super) async fn rewrite_select_list_subqueries(
        &self,
        items: &[ast::SelectItem],
        ctx: &mut PlanningContext,
    ) -> Result<Option<RewrittenSelectList>, PlanError> {
        let mut found: Vec<(ast::Query, arneb_sql_parser::Span)> = Vec::new();
        for item in items {
            if let ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. } = item
            {
                for_each_scalar_subquery(expr, &mut |e| {
                    if let ast::Expr::Subquery { query, span } = e {
                        found.push(((**query).clone(), *span));
                    }
                });
            }
        }
        if found.is_empty() {
            return Ok(None);
        }

        // Those of the WHERE clause come first.
        let own = Some(SELECT_SUBQUERY_QUALIFIER.into());
        let taken = ctx.columns.iter().filter(|(q, _)| *q == own);
        let base = taken.count();
        let mut replacements: Vec<Option<ast::Expr>> = Vec::with_capacity(found.len());
        let mut subqueries: Vec<SelectSubquery> = Vec::new();
        // Where the columns of each begin in `ctx`.
        let mut first_columns = Vec::new();
        for (n, (query, span)) in (base..).zip(&found) {
            let decorrelated = self
                .decorrelate_select_subquery(query, *span, ctx, n)
                .await
                .map_err(|e| outer_reference_error(e, ctx))?;
            let Some(decorrelated) = decorrelated else {
                replacements.push(None);
                continue;
            };
            let subquery = self.resolve_outer_columns(decorrelated, n, ctx).await?;
            let first = ctx.columns.len();
            if let Some(join) = &subquery.join {
                let schema = join.plan.schema();
                let repeated = subqueries
                    .iter()
                    .zip(&first_columns)
                    .find(|(s, _)| s.join.as_ref().is_some_and(|j| j.same(join, ctx)));
                if let Some((_, &earlier)) = repeated {
                    let copies = (0..schema.len()).map(|i| (first + i, earlier + i));
                    ctx.joined.extend(copies);
                }
                for column in schema {
                    let column = ColumnInfo {
                        nullable: true,
                        ..column
                    };
                    ctx.columns
                        .push((Some(SELECT_SUBQUERY_QUALIFIER.into()), column));
                }
            }
            replacements.push(Some(subquery.replacement.clone()));
            subqueries.push(subquery);
            check_levels(subqueries.len())?;
            first_columns.push(first);
        }
        if subqueries.is_empty() {
            return Ok(None);
        }

        let mut rewritten = Vec::with_capacity(items.len());
        let mut next = replacements.into_iter();
        for item in items {
            let (mut expr, alias) = match item {
                ast::SelectItem::UnnamedExpr(expr) => (expr.clone(), None),
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    (expr.clone(), Some(alias.clone()))
                }
                other => {
                    rewritten.push(other.clone());
                    continue;
                }
            };
            // The item's name, as the uncorrelated path would give it.
            let mut named = expr.clone();
            let mut replaced = false;
            for_each_scalar_subquery_mut(&mut expr, &mut |e| {
                if let Some(Some(replacement)) = next.next() {
                    *e = replacement;
                    replaced = true;
                }
            });
            let alias = match alias {
                Some(alias) => Some(alias),
                None if replaced => Some(self.unnamed_item_name(&mut named, ctx).await),
                None => None,
            };
            rewritten.push(match alias {
                Some(alias) => ast::SelectItem::ExprWithAlias { expr, alias },
                None => ast::SelectItem::UnnamedExpr(expr),
            });
        }
        Ok(Some((rewritten, subqueries)))
    }

    /// The output name an unnamed item gets when its subqueries are planned
    /// on the uncorrelated path: each `(SELECT ...)` displays as
    /// `(scalar_subquery)`. Planned with every subquery swapped for
    /// `(SELECT NULL)`, so no helper column name leaks into it.
    async fn unnamed_item_name(&self, expr: &mut ast::Expr, ctx: &PlanningContext) -> String {
        let span = expr.span();
        let null_query = ast::Query {
            ctes: Vec::new(),
            body: ast::QueryBody::Select(ast::SelectBody {
                distinct: false,
                projection: vec![ast::SelectItem::UnnamedExpr(ast::Expr::Literal {
                    value: ScalarValue::Null,
                    span,
                })],
                from: Vec::new(),
                selection: None,
                group_by: Vec::new(),
                having: None,
            }),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        for_each_scalar_subquery_mut(expr, &mut |e| {
            *e = ast::Expr::Subquery {
                query: Box::new(null_query.clone()),
                span,
            };
        });
        match self.plan_expr(expr, ctx).await {
            Ok(planned) => self.expr_to_column_info(&planned, ctx).name,
            Err(_) => "(scalar_subquery)".to_string(),
        }
    }

    /// Plans the outer key expressions of a decorrelated subquery.
    async fn resolve_outer_columns(
        &self,
        decorrelated: Decorrelated,
        number: usize,
        ctx: &PlanningContext,
    ) -> Result<SelectSubquery, PlanError> {
        let join = match decorrelated.join {
            Some((plan, keys)) => {
                let mut outer_keys = Vec::with_capacity(keys.len());
                for key in &keys {
                    outer_keys.push(self.plan_expr(key, ctx).await?);
                }
                Some(SelectSubqueryJoin { plan, outer_keys })
            }
            None => None,
        };
        Ok(SelectSubquery {
            number,
            replacement: decorrelated.replacement,
            join,
        })
    }

    /// A scalar subquery in an expression, to be executed once. One that is
    /// correlated is an error, except in an ORDER BY that repeats one of the
    /// SELECT list. Out of line so the recursive `plan_expr` future stays
    /// small.
    pub(super) async fn plan_scalar_subquery(
        &self,
        query: &ast::Query,
        span: arneb_sql_parser::Span,
        ctx: &PlanningContext,
    ) -> Result<PlanExpr, PlanError> {
        for selected in &ctx.subqueries {
            if self.repeats_subquery(query, span, selected, ctx).await? {
                return self.plan_expr(&selected.replacement, ctx).await;
            }
        }
        let subplan = self
            .plan_query(query)
            .await
            .map_err(|e| outer_reference_error(e, ctx))?;
        Ok(PlanExpr::ScalarSubquery {
            subplan: Box::new(subplan),
            span: Some(span),
        })
    }

    /// Whether `query`, which is in ORDER BY, is the subquery `selected` of
    /// the SELECT list again: decorrelated under the same number, it has the
    /// same value over the same join.
    async fn repeats_subquery(
        &self,
        query: &ast::Query,
        span: arneb_sql_parser::Span,
        selected: &SelectSubquery,
        ctx: &PlanningContext,
    ) -> Result<bool, PlanError> {
        let number = selected.number;
        let Ok(Some(mut again)) = self
            .decorrelate_select_subquery(query, span, ctx, number)
            .await
        else {
            return Ok(false);
        };
        // Its outer columns are names in ORDER BY.
        ctx.name_outputs(&mut again.replacement, SharedName::First)?;
        for key in again.join.iter_mut().flat_map(|(_, keys)| keys) {
            ctx.name_outputs(key, SharedName::First)?;
        }
        let again = self.resolve_outer_columns(again, number, ctx).await?;
        let mut same = match (&again.join, &selected.join) {
            (Some(a), Some(b)) => a.plan == b.plan,
            (None, None) => true,
            _ => false,
        };
        same &= again.outer_keys().len() == selected.outer_keys().len();
        for (a, b) in again.outer_keys().iter().zip(selected.outer_keys()) {
            same &= ctx.same(&ctx.expand_outputs(a.clone()), b);
        }
        if !same {
            return Ok(false);
        }
        let value = self.plan_expr(&selected.replacement, ctx).await?;
        let again = self.plan_expr(&again.replacement, ctx).await?;
        Ok(ctx.same(&ctx.expand_outputs(again), &value))
    }

    /// Decorrelates one SELECT-list subquery. `None` when it is not
    /// correlated (or cannot be analysed here, e.g. its FROM names one of
    /// its own CTEs), so the existing path plans it. Otherwise the
    /// replacement expression, plus the join it reads from (none when the
    /// subquery has no FROM and is inlined).
    async fn decorrelate_select_subquery(
        &self,
        query: &ast::Query,
        span: arneb_sql_parser::Span,
        outer: &PlanningContext,
        n: usize,
    ) -> Result<Option<Decorrelated>, PlanError> {
        let ast::QueryBody::Select(body) = &query.body else {
            return Ok(None);
        };
        let Ok((inner_plan, mut inner)) = self.plan_from(&body.from).await else {
            return Ok(None);
        };

        let scope = |c: &ast::ColumnRef| ref_scope(c, outer, &inner);
        let mut correlated = false;
        for expr in query_clause_exprs(query) {
            for_each_column(expr, &mut |c| correlated |= scope(c) == RefScope::Outer);
        }
        let nested = nested_outer_reference(query, outer, &inner);
        if !correlated && !nested {
            return Ok(None);
        }

        let unsupported = |what: String| PlanError::UnsupportedExpression {
            message: format!("correlated subquery {what} is not supported"),
            location: Some(span.start),
        };
        if nested {
            return Err(unsupported(
                "with a correlation nested more than one level deep".into(),
            ));
        }
        let clauses = [
            (!query.ctes.is_empty(), "WITH"),
            (body.distinct, "DISTINCT"),
            (!body.group_by.is_empty(), "GROUP BY"),
            (body.having.is_some(), "HAVING"),
            (!query.order_by.is_empty(), "ORDER BY"),
            (
                query.limit.is_some() || query.offset.is_some(),
                "LIMIT/OFFSET",
            ),
        ];
        if let Some((_, clause)) = clauses.iter().find(|(present, _)| *present) {
            return Err(unsupported(format!("with {clause}")));
        }
        let value = match body.projection.as_slice() {
            [ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. }] => {
                expr.clone()
            }
            _ => {
                return Err(PlanError::invalid_expression(
                    "subquery must return only one column",
                ))
            }
        };
        if contains_query_or_window(&value) {
            return Err(unsupported(
                "with a subquery or window function in its select list".into(),
            ));
        }

        if body.from.is_empty() {
            // `(SELECT <outer expr>)`: the value itself.
            if body.selection.is_none() && !self.contains_aggregate(&value) {
                return Ok(Some(Decorrelated {
                    replacement: ast::Expr::Nested {
                        expr: Box::new(value),
                        span,
                    },
                    join: None,
                }));
            }
            return Err(unsupported("without FROM".into()));
        }

        // Split the WHERE conjuncts.
        let mut keys: Vec<(ast::Expr, ast::Expr)> = Vec::new(); // (outer, inner)
        let mut inner_only: Vec<ast::Expr> = Vec::new();
        let mut guards: Vec<ast::Expr> = Vec::new();
        if let Some(selection) = &body.selection {
            for part in split_and(selection) {
                let (has_inner, has_outer) = side_scopes(&part, &scope);
                if !has_outer {
                    inner_only.push(part);
                } else if !has_inner {
                    guards.push(part);
                } else if let Some(pair) = equality_key(&part, &scope) {
                    keys.push(pair);
                } else if let Some((common, remainder)) =
                    factor_or_correlations(&part, outer, &inner)
                {
                    keys.extend(common);
                    inner_only.extend(remainder);
                } else {
                    return Err(unsupported(format!(
                        "correlated through anything but an equality (`{part}`)"
                    )));
                }
            }
        }
        if keys.is_empty() {
            return Err(unsupported("without an equality correlation".into()));
        }

        let mut filtered = inner_plan;
        if let Some(predicate) = combine_and(inner_only) {
            filtered = Box::pin(self.plan_where(filtered, &mut inner, &predicate)).await?;
        }
        let scope = |c: &ast::ColumnRef| ref_scope(c, outer, &inner);
        let outer_keys: Vec<ast::Expr> = keys.iter().map(|(o, _)| o.clone()).collect();
        let column = |name: String| ast::Expr::Column {
            col_ref: ast::ColumnRef::qualified(SELECT_SUBQUERY_QUALIFIER, name, span),
            span,
        };
        let with_guards = |cond: ast::Expr| {
            let mut parts = guards.clone();
            parts.push(cond);
            combine_and(parts).expect("non-empty")
        };

        if self.contains_aggregate(&value) {
            let mut outer_in_value = false;
            for_each_column(&value, &mut |c| {
                outer_in_value |= scope(c) == RefScope::Outer;
            });
            if outer_in_value {
                return Err(unsupported(
                    "with an outer column in an aggregate select list".into(),
                ));
            }
            let Some(empty_value) = aggregate_projection_on_empty(&value) else {
                return Err(unsupported(
                    "mixing aggregates and ungrouped columns".into(),
                ));
            };
            let Some(spec) = self
                .build_aggregate_leftjoin_spec(
                    filtered,
                    &inner,
                    keys,
                    &value,
                    empty_value.clone(),
                    &format!("sel{n}"),
                )
                .await?
            else {
                return Err(unsupported("of this shape".into()));
            };
            let schema = spec.plan.schema();
            let key = column(schema[0].name.clone());
            let result = column(schema.last().expect("value column").name.clone());
            // A guarded-out or unmatched row aggregates the empty set.
            let replacement = ast::Expr::Case {
                operand: None,
                conditions: vec![with_guards(ast::Expr::IsNotNull {
                    expr: Box::new(key),
                    span,
                })],
                results: vec![result],
                else_result: Some(Box::new(empty_value)),
                span,
            };
            return Ok(Some(Decorrelated {
                replacement,
                join: Some((spec.plan, outer_keys)),
            }));
        }

        // Non-aggregate: carry the inner columns the value reads.
        let mut carried: Vec<((usize, Vec<String>), ast::Expr, ColumnInfo)> = Vec::new();
        let as_column = |path: ColumnPath| {
            let key = (path.index, path.fields.clone());
            let value = path.into_expr(None)?;
            Ok::<_, PlanError>((key, self.expr_to_column_info(&value, &inner)))
        };
        let mut resolve_error = None;
        for_each_column(&value, &mut |c| {
            if scope(c) != RefScope::Inner {
                return;
            }
            let path = inner.resolve_path(c, Some(c.span.start));
            match path.and_then(as_column) {
                Ok((key, info)) => {
                    if !carried.iter().any(|(k, _, _)| *k == key) {
                        carried.push((key, column_expr(c), info));
                    }
                }
                Err(PlanError::ColumnNotFound { .. }) => {}
                Err(e) => resolve_error = Some(e),
            }
        });
        if let Some(e) = resolve_error {
            return Err(e);
        }

        let mut group_by = Vec::with_capacity(keys.len());
        let mut agg_schema = Vec::new();
        for (_, inner_key) in &keys {
            let planned = self.plan_expr(inner_key, &inner).await?;
            agg_schema.push(self.expr_to_column_info(&planned, &inner));
            group_by.push(planned);
        }
        let mut aggr_exprs = Vec::with_capacity(carried.len() + 1);
        let mut casts_back: Vec<Option<DataType>> = Vec::with_capacity(carried.len());
        for (_, col, info) in &carried {
            let (function, arg, cast_back) = match &info.data_type {
                DataType::Boolean => ("bool_and", col.clone(), None),
                DataType::Int8 | DataType::Int16 => (
                    "min",
                    ast::Expr::Cast {
                        expr: Box::new(col.clone()),
                        data_type: DataType::Int32,
                        length: None,
                        span,
                    },
                    Some(info.data_type.clone()),
                ),
                DataType::Null
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128 { .. }
                | DataType::Utf8
                | DataType::Char(_)
                | DataType::Date32
                | DataType::Timestamp { .. } => ("min", col.clone(), None),
                other => {
                    return Err(unsupported(format!("returning a value of type {other}")));
                }
            };
            let call = ast::Expr::Function {
                name: function.to_string(),
                args: vec![ast::FunctionArg::Unnamed(arg)],
                distinct: false,
                order_by: Vec::new(),
                span,
            };
            let planned = self.plan_expr(&call, &inner).await?;
            agg_schema.push(self.expr_to_column_info(&planned, &inner));
            aggr_exprs.push(planned);
            casts_back.push(cast_back);
        }
        let count = ast::Expr::Function {
            name: "count".to_string(),
            args: vec![ast::FunctionArg::Wildcard],
            distinct: false,
            order_by: Vec::new(),
            span,
        };
        let planned = self.plan_expr(&count, &inner).await?;
        agg_schema.push(self.expr_to_column_info(&planned, &inner));
        aggr_exprs.push(planned);

        // Rename every output to a synthetic name: the inner names often
        // repeat outer ones.
        let key_count = group_by.len();
        let names: Vec<String> = (0..key_count)
            .map(|i| format!("__sel{n}_key{i}"))
            .chain((0..carried.len()).map(|j| format!("__sel{n}_c{j}")))
            .chain(std::iter::once(format!("__sel{n}_rows")))
            .collect();
        let aggregate = LogicalPlan::Aggregate {
            input: Box::new(filtered),
            group_by,
            aggr_exprs,
            schema: agg_schema.clone(),
        };
        let plan = LogicalPlan::Projection {
            input: Box::new(aggregate),
            exprs: agg_schema
                .iter()
                .enumerate()
                .map(|(index, c)| PlanExpr::Column {
                    index,
                    name: c.name.clone(),
                    span: None,
                })
                .collect(),
            schema: agg_schema
                .iter()
                .zip(&names)
                .map(|(c, name)| ColumnInfo {
                    name: name.clone(),
                    ..c.clone()
                })
                .collect(),
        };

        let mut rewritten = value;
        replace_columns(&mut rewritten, &mut |c| {
            if scope(c) != RefScope::Inner {
                return None;
            }
            let (key, _) = inner.resolve_path(c, None).and_then(as_column).ok()?;
            let j = carried.iter().position(|(k, _, _)| *k == key)?;
            let carrier = column(names[key_count + j].clone());
            Some(match &casts_back[j] {
                Some(data_type) => ast::Expr::Cast {
                    expr: Box::new(carrier),
                    data_type: data_type.clone(),
                    length: None,
                    span,
                },
                None => carrier,
            })
        });
        let rows = column(format!("__sel{n}_rows"));
        let replacement = ast::Expr::Case {
            operand: None,
            conditions: vec![with_guards(ast::Expr::IsNotNull {
                expr: Box::new(rows.clone()),
                span,
            })],
            results: vec![ast::Expr::Function {
                name: SINGLE_ROW_CHECK.to_string(),
                args: vec![
                    ast::FunctionArg::Unnamed(rows),
                    ast::FunctionArg::Unnamed(rewritten),
                ],
                distinct: false,
                order_by: Vec::new(),
                span,
            }],
            else_result: None,
            span,
        };
        Ok(Some(Decorrelated {
            replacement,
            join: Some((plan, outer_keys)),
        }))
    }
}

/// Turns a "column not found" raised while planning a subquery into the
/// unsupported-correlation error when the column belongs to the enclosing
/// scope `outer`: the subquery is correlated in a shape that is not
/// decorrelated (its own CTE, a derived table, a correlation two levels
/// deep, ...). Other errors pass through.
#[inline(never)]
pub(super) fn outer_reference_error(err: PlanError, outer: &PlanningContext) -> PlanError {
    reference_error(err, outer, "correlated subquery")
}

/// [`outer_reference_error`] for a FROM item that reads an earlier FROM item
/// (`LATERAL`).
#[inline(never)]
pub(super) fn lateral_reference_error(err: PlanError, left: &PlanningContext) -> PlanError {
    reference_error(err, left, "correlated subquery (LATERAL)")
}

fn reference_error(err: PlanError, outer: &PlanningContext, what: &str) -> PlanError {
    let PlanError::ColumnNotFound { name, location, .. } = &err else {
        return err;
    };
    let (qualifier, column) = match name.rsplit_once('.') {
        Some((qualifier, column)) => (qualifier.split('.').collect(), column),
        None => (Vec::new(), name.as_str()),
    };
    if matches!(
        outer.resolve_column(column, &qualifier, None),
        Err(PlanError::ColumnNotFound { .. })
    ) {
        return err;
    }
    PlanError::UnsupportedExpression {
        message: format!("{what} referencing outer column {name} here is not supported"),
        location: *location,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RefScope {
    /// Resolves in the subquery's FROM (innermost scope wins), or nowhere:
    /// an unresolvable name is left for the subquery's own planning to
    /// report.
    Inner,
    /// Resolves only in the enclosing query.
    Outer,
}

pub(super) fn ref_scope(
    c: &ast::ColumnRef,
    outer: &PlanningContext,
    inner: &PlanningContext,
) -> RefScope {
    if !in_scope(c, inner) && in_scope(c, outer) {
        RefScope::Outer
    } else {
        RefScope::Inner
    }
}

fn column_expr(c: &ast::ColumnRef) -> ast::Expr {
    ast::Expr::Column {
        col_ref: c.clone(),
        span: c.span,
    }
}

/// `(references an inner column, references an outer column)`.
pub(super) fn side_scopes(
    expr: &ast::Expr,
    scope: &impl Fn(&ast::ColumnRef) -> RefScope,
) -> (bool, bool) {
    let (mut inner, mut outer) = (false, false);
    for_each_column(expr, &mut |c| match scope(c) {
        RefScope::Inner => inner = true,
        RefScope::Outer => outer = true,
    });
    (inner, outer)
}

/// `inner_expr = outer_expr` (either order) → `(outer_expr, inner_expr)`.
pub(super) fn equality_key(
    part: &ast::Expr,
    scope: &impl Fn(&ast::ColumnRef) -> RefScope,
) -> Option<(ast::Expr, ast::Expr)> {
    let ast::Expr::BinaryOp {
        left,
        op: ast::BinaryOp::Eq,
        right,
        ..
    } = part
    else {
        return None;
    };
    match (side_scopes(left, scope), side_scopes(right, scope)) {
        ((true, false), (false, true)) => Some(((**right).clone(), (**left).clone())),
        ((false, true), (true, false)) => Some(((**left).clone(), (**right).clone())),
        _ => None,
    }
}

/// The expressions of a query's own clauses (not those of nested queries).
pub(super) fn query_clause_exprs(query: &ast::Query) -> Vec<&ast::Expr> {
    let mut out: Vec<&ast::Expr> = Vec::new();
    if let ast::QueryBody::Select(body) = &query.body {
        for item in &body.projection {
            if let ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. } = item
            {
                out.push(expr);
            }
        }
        out.extend(body.selection.as_deref());
        out.extend(body.group_by.iter().flat_map(ast::GroupingElement::exprs));
        out.extend(body.having.as_deref());
    }
    out.extend(query.order_by.iter().map(|o| &o.expr));
    out.extend(query.limit.as_deref());
    out.extend(query.offset.as_deref());
    out
}

/// Whether a query nested inside `query`'s clauses references a column of
/// the enclosing query by its table qualifier (a correlation two levels
/// deep). Only qualified references are recognised: an unqualified one
/// cannot be attributed without planning the nested query.
pub(super) fn nested_outer_reference(
    query: &ast::Query,
    outer: &PlanningContext,
    inner: &PlanningContext,
) -> bool {
    let mut nested: Vec<&ast::Query> = Vec::new();
    for expr in query_clause_exprs(query) {
        collect_nested_queries(expr, &mut nested);
    }
    let mut stack = nested;
    let mut declared: Vec<String> = Vec::new();
    let mut refs: Vec<ast::ColumnRef> = Vec::new();
    while let Some(q) = stack.pop() {
        if let ast::QueryBody::Select(body) = &q.body {
            for twj in &body.from {
                declared_names(&twj.relation, &mut declared);
                for join in &twj.joins {
                    declared_names(&join.relation, &mut declared);
                }
            }
        }
        for expr in query_clause_exprs(q) {
            for_each_column(expr, &mut |c| refs.push(c.clone()));
            collect_nested_queries(expr, &mut stack);
        }
    }
    let has_qualifier = |ctx: &PlanningContext, t: &str| {
        ctx.columns
            .iter()
            .any(|(q, _)| q.as_ref().is_some_and(|q| q.name().eq_ignore_ascii_case(t)))
    };
    refs.iter().any(|c| {
        let Some(t) = c.table.as_deref() else {
            return false;
        };
        !declared.iter().any(|d| d.eq_ignore_ascii_case(t))
            && !has_qualifier(inner, t)
            && outer.resolve_column_ref(c, None).is_ok()
    })
}

fn declared_names(factor: &ast::TableFactor, out: &mut Vec<String>) {
    match factor {
        ast::TableFactor::Table { name, alias, .. } => {
            out.push(alias.clone().unwrap_or_else(|| name.table.clone()));
        }
        ast::TableFactor::Subquery { alias, .. } => out.push(alias.clone()),
        ast::TableFactor::Files { scan, alias, .. } => {
            out.push(alias.clone().unwrap_or_else(|| scan.default_qualifier()));
        }
        ast::TableFactor::Unnest { alias, .. } => {
            out.push(alias.clone().unwrap_or_else(|| "unnest".to_string()));
        }
        ast::TableFactor::NestedJoin {
            relation, alias, ..
        } => {
            out.extend(alias.clone());
            declared_names(&relation.relation, out);
            for join in &relation.joins {
                declared_names(&join.relation, out);
            }
        }
    }
}

/// The direct children of an expression, not descending into the bodies of
/// nested queries.
pub(super) fn children(expr: &ast::Expr) -> Vec<&ast::Expr> {
    use ast::Expr as E;
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Interval { .. }
        | E::Subquery { .. }
        | E::Exists { .. } => Vec::new(),
        E::BinaryOp { left, right, .. } => vec![left, right],
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. }
        | E::Nested { expr, .. }
        | E::InSubquery { expr, .. }
        | E::Quantified { expr, .. } => vec![expr],
        E::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        E::InList { expr, list, .. } => std::iter::once(&**expr).chain(list).collect(),
        E::Function { args, order_by, .. } => args
            .iter()
            .filter_map(|a| match a {
                ast::FunctionArg::Unnamed(e) => Some(e),
                ast::FunctionArg::Wildcard => None,
            })
            .chain(order_by.iter().map(|o| &o.expr))
            .collect(),
        E::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => args
            .iter()
            .chain(partition_by)
            .chain(order_by.iter().map(|o| &o.expr))
            .collect(),
        E::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => operand
            .as_deref()
            .into_iter()
            .chain(conditions)
            .chain(results)
            .chain(else_result.as_deref())
            .collect(),
        E::Array { elements, .. } => elements.iter().collect(),
        E::AnyAll { expr, array, .. } => vec![expr, array],
        E::Subscript { expr, index, .. } => vec![expr, index],
        E::FieldAccess { expr, .. } => vec![expr],
    }
}

/// [`children`], mutably.
pub(super) fn children_mut(expr: &mut ast::Expr) -> Vec<&mut ast::Expr> {
    use ast::Expr as E;
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Interval { .. }
        | E::Subquery { .. }
        | E::Exists { .. } => Vec::new(),
        E::BinaryOp { left, right, .. } => vec![left, right],
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. }
        | E::Nested { expr, .. }
        | E::InSubquery { expr, .. }
        | E::Quantified { expr, .. } => vec![expr],
        E::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        E::InList { expr, list, .. } => std::iter::once(&mut **expr).chain(list).collect(),
        E::Function { args, order_by, .. } => args
            .iter_mut()
            .filter_map(|a| match a {
                ast::FunctionArg::Unnamed(e) => Some(e),
                ast::FunctionArg::Wildcard => None,
            })
            .chain(order_by.iter_mut().map(|o| &mut o.expr))
            .collect(),
        E::WindowFunction {
            args,
            partition_by,
            order_by,
            ..
        } => args
            .iter_mut()
            .chain(partition_by)
            .chain(order_by.iter_mut().map(|o| &mut o.expr))
            .collect(),
        E::Case {
            operand,
            conditions,
            results,
            else_result,
            ..
        } => operand
            .as_deref_mut()
            .into_iter()
            .chain(conditions)
            .chain(results)
            .chain(else_result.as_deref_mut())
            .collect(),
        E::Array { elements, .. } => elements.iter_mut().collect(),
        E::AnyAll { expr, array, .. } => vec![expr, array],
        E::Subscript { expr, index, .. } => vec![expr, index],
        E::FieldAccess { expr, .. } => vec![expr],
    }
}

#[inline(never)]
pub(super) fn for_each_column(expr: &ast::Expr, f: &mut dyn FnMut(&ast::ColumnRef)) {
    if let ast::Expr::Column { col_ref, .. } = expr {
        f(col_ref);
    }
    for child in children(expr) {
        for_each_column(child, f);
    }
}

/// Replaces each column reference in `expr` for which `f` has a replacement.
#[inline(never)]
pub(super) fn replace_columns(
    expr: &mut ast::Expr,
    f: &mut dyn FnMut(&ast::ColumnRef) -> Option<ast::Expr>,
) {
    if let ast::Expr::Column { col_ref, .. } = expr {
        if let Some(replacement) = f(col_ref) {
            *expr = replacement;
        }
        return;
    }
    for child in children_mut(expr) {
        replace_columns(child, f);
    }
}

/// Visits every scalar `(SELECT ...)` node, in a fixed order.
#[inline(never)]
fn for_each_scalar_subquery(expr: &ast::Expr, f: &mut dyn FnMut(&ast::Expr)) {
    if matches!(expr, ast::Expr::Subquery { .. }) {
        f(expr);
        return;
    }
    for child in children(expr) {
        for_each_scalar_subquery(child, f);
    }
}

/// [`for_each_scalar_subquery`], mutably and in the same order.
#[inline(never)]
fn for_each_scalar_subquery_mut(expr: &mut ast::Expr, f: &mut dyn FnMut(&mut ast::Expr)) {
    if matches!(expr, ast::Expr::Subquery { .. }) {
        f(expr);
        return;
    }
    for child in children_mut(expr) {
        for_each_scalar_subquery_mut(child, f);
    }
}

/// Pushes the queries of the `Subquery` / `InSubquery` / `Exists` nodes in
/// `expr` (not descending into them).
#[inline(never)]
fn collect_nested_queries<'q>(expr: &'q ast::Expr, out: &mut Vec<&'q ast::Query>) {
    match expr {
        ast::Expr::Subquery { query, .. } => out.push(query),
        ast::Expr::Exists { subquery, .. } => out.push(subquery),
        ast::Expr::InSubquery { subquery, .. } | ast::Expr::Quantified { subquery, .. } => {
            out.push(subquery)
        }
        _ => {}
    }
    for child in children(expr) {
        collect_nested_queries(child, out);
    }
}

fn contains_query_or_window(expr: &ast::Expr) -> bool {
    matches!(
        expr,
        ast::Expr::Subquery { .. }
            | ast::Expr::InSubquery { .. }
            | ast::Expr::Exists { .. }
            | ast::Expr::Quantified { .. }
            | ast::Expr::WindowFunction { .. }
    ) || children(expr).into_iter().any(contains_query_or_window)
}
