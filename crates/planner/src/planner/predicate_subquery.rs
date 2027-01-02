//! `EXISTS (...)` and correlated `IN (...)` in a WHERE clause.
//!
//! [`QueryPlanner::correlated_rows`] splits the subquery's WHERE into the
//! conjuncts that read its own tables only, which stay in the subquery, and
//! the correlated ones: equalities of an outer and an inner expression are
//! join keys, and the rest is checked on each pair of rows that the keys
//! bring together. `x IN (SELECT v ...)` adds the equality `x = v`.
//!
//! - One key, or none (a constant takes its place): a semi or an anti join.
//! - Several keys and nothing else: a join with the distinct keys of the
//!   subquery, because a semi join has a single key.
//! - Not correlated: the subquery runs once, see
//!   [`QueryPlanner::exists_condition`].

use super::select_clauses::{distinct_rows, for_each_column_mut};
use super::select_subquery::{
    equality_key, nested_outer_reference, outer_reference_error, query_clause_exprs, ref_scope,
    replace_columns, side_scopes,
};
use super::*;

/// Planning-context qualifier of a subquery's columns next to those of the
/// query around it; see [`QueryPlanner::plan_over_both`].
const INNER_QUALIFIER: &str = "\u{0}inner";

/// What a subquery in a WHERE clause does to the rows of the outer query.
#[derive(Debug)]
pub(super) enum SubqueryPredicate {
    /// A semi or an anti join.
    Join(Box<SemiJoinSpec>),
    /// Keeps the rows with a match on every key, or those without one.
    Keys {
        /// The distinct keys of the subquery.
        right_plan: Box<LogicalPlan>,
        /// The outer expression of each of its columns.
        outer_keys: Vec<PlanExpr>,
        kind: SemiJoinKind,
    },
    /// Keeps the rows where the condition is true.
    Condition(PlanExpr),
}

impl From<SemiJoinSpec> for SubqueryPredicate {
    fn from(spec: SemiJoinSpec) -> Self {
        Self::Join(Box::new(spec))
    }
}

impl SubqueryPredicate {
    /// The rows of `input` that the predicate keeps, with its columns.
    pub(super) fn apply(self, input: LogicalPlan) -> LogicalPlan {
        let (right_plan, outer_keys, kind) = match self {
            Self::Join(spec) => return apply_semi_join(input, *spec),
            Self::Condition(predicate) => {
                return LogicalPlan::Filter {
                    input: Box::new(input),
                    predicate,
                }
            }
            Self::Keys {
                right_plan,
                outer_keys,
                kind,
            } => (right_plan, outer_keys, kind),
        };
        let schema = input.schema();
        let right_column = |i: usize, c: &ColumnInfo| PlanExpr::Column {
            index: schema.len() + i,
            name: c.name.clone(),
            span: None,
        };
        let right_schema = right_plan.schema();
        let first_key = right_column(0, &right_schema[0]);
        let equal = outer_keys
            .into_iter()
            .zip(right_schema.iter().enumerate())
            .map(|(outer, (i, c))| PlanExpr::BinaryOp {
                left: Box::new(outer),
                op: ast::BinaryOp::Eq,
                right: Box::new(right_column(i, c)),
                span: None,
            });
        let condition = PlanExpr::conjunction(equal.collect()).expect("at least one key");
        let anti = matches!(kind, SemiJoinKind::Anti);
        let mut joined = LogicalPlan::Join {
            left: Box::new(input),
            right: right_plan,
            join_type: if anti {
                ast::JoinType::Left
            } else {
                ast::JoinType::Inner
            },
            condition: JoinCondition::On(condition),
            dynamic_filter_ids: Vec::new(),
        };
        if anti {
            // A key of a matching row is not NULL.
            joined = LogicalPlan::Filter {
                input: Box::new(joined),
                predicate: PlanExpr::IsNull {
                    expr: Box::new(first_key),
                    span: None,
                },
            };
        }
        let exprs = schema
            .iter()
            .enumerate()
            .map(|(index, c)| PlanExpr::Column {
                index,
                name: c.name.clone(),
                span: None,
            });
        LogicalPlan::Projection {
            input: Box::new(joined),
            exprs: exprs.collect(),
            schema,
        }
    }
}

/// The rows of a correlated subquery and what ties them to an outer row.
struct CorrelatedRows {
    plan: LogicalPlan,
    /// The columns of `plan`.
    inner: PlanningContext,
    /// Expressions that must be equal: one over the outer columns and one
    /// over those of `plan`.
    keys: Vec<(PlanExpr, PlanExpr)>,
    /// Other conditions, over the outer columns followed by those of `plan`.
    residual: Vec<PlanExpr>,
    /// The value the subquery returns.
    value: Option<Value>,
}

enum Value {
    /// Over the columns of the subquery.
    Inner(PlanExpr),
    /// Over the outer columns followed by those of the subquery.
    Both(PlanExpr),
}

fn kind(anti: bool) -> SemiJoinKind {
    if anti {
        SemiJoinKind::Anti
    } else {
        SemiJoinKind::Semi
    }
}

fn is_null(expr: &PlanExpr) -> PlanExpr {
    PlanExpr::IsNull {
        expr: Box::new(expr.clone()),
        span: None,
    }
}

fn equal(left: PlanExpr, right: PlanExpr) -> PlanExpr {
    PlanExpr::BinaryOp {
        left: Box::new(left),
        op: ast::BinaryOp::Eq,
        right: Box::new(right),
        span: None,
    }
}

impl QueryPlanner<'_> {
    /// `EXISTS (subquery)` in a WHERE clause over `outer`, or `NOT EXISTS`.
    pub(super) async fn exists_predicate(
        &self,
        subquery: &ast::Query,
        outer: &PlanningContext,
        negated: bool,
    ) -> Result<SubqueryPredicate, PlanError> {
        let rows = self
            .correlated_rows(subquery, None, outer)
            .await
            .map_err(|e| outer_reference_error(e, outer))?;
        let predicate = match rows {
            Some(Correlation::Rows(rows)) => {
                return self.correlated_predicate(*rows, outer, negated)
            }
            Some(Correlation::Condition(condition)) => {
                // Two-valued: no row is no row, whatever the condition is.
                let holds = PlanExpr::IsNotNull {
                    expr: Box::new(PlanExpr::CaseExpr {
                        operand: None,
                        when_clauses: vec![(condition, literal_one())],
                        else_result: None,
                        span: None,
                    }),
                    span: None,
                };
                if negated {
                    PlanExpr::UnaryOp {
                        op: ast::UnaryOp::Not,
                        expr: Box::new(holds),
                        span: None,
                    }
                } else {
                    holds
                }
            }
            None => {
                let plan = self
                    .plan_query(subquery)
                    .await
                    .map_err(|e| outer_reference_error(e, outer))?;
                self.exists_condition(plan, negated)
            }
        };
        Ok(SubqueryPredicate::Condition(predicate))
    }

    /// `expr IN (subquery)` with a correlated subquery, in a WHERE clause over
    /// `outer`: the rows where it has the truth value `truth`. `None` if the
    /// subquery is not correlated.
    pub(super) async fn correlated_in_predicate(
        &self,
        expr: &ast::Expr,
        subquery: &ast::Query,
        outer: &PlanningContext,
        truth: PredicateTruth,
    ) -> Result<Option<SubqueryPredicate>, PlanError> {
        let projection = match &subquery.body {
            ast::QueryBody::Select(body) => body.projection.as_slice(),
            _ => return Ok(None),
        };
        let [ast::SelectItem::UnnamedExpr(value)
        | ast::SelectItem::ExprWithAlias { expr: value, .. }] = projection
        else {
            return Ok(None);
        };
        let rows = self
            .correlated_rows(subquery, Some(value), outer)
            .await
            .map_err(|e| outer_reference_error(e, outer))?;
        let mut rows = match rows {
            Some(Correlation::Rows(rows)) => *rows,
            Some(Correlation::Condition(_)) => {
                return Err(unsupported(subquery, "without FROM"));
            }
            None => return Ok(None),
        };
        let tested = self.plan_expr(expr, outer).await?;
        let width = outer.columns.len();
        let value = rows.value.take().expect("a value was asked for");
        let over_both = match &value {
            Value::Inner(value) => shifted(value.clone(), width),
            Value::Both(value) => value.clone(),
        };
        let anti = matches!(truth, PredicateTruth::False | PredicateTruth::NotTrue);
        let nullable = |expr: &PlanExpr| match expr {
            PlanExpr::Column { index, .. } => match index.checked_sub(width) {
                Some(inner) => rows.inner.columns[inner].1.nullable,
                None => outer.columns[*index].1.nullable,
            },
            PlanExpr::Literal { value, .. } => matches!(value, ScalarValue::Null),
            _ => true,
        };
        // A row decides the matter unless its comparison is FALSE; with
        // neither side NULL that is the same as being equal.
        let mut unless_false = Vec::new();
        if matches!(truth, PredicateTruth::False | PredicateTruth::NotFalse) {
            for side in [&tested, &over_both] {
                if nullable(side) {
                    unless_false.push(is_null(side));
                }
            }
        }
        if !unless_false.is_empty() {
            unless_false.insert(0, equal(tested, over_both));
            let any = PlanExpr::disjunction(unless_false).expect("not empty");
            rows.residual.push(any);
        } else if let Value::Inner(value) = value {
            // First: most likely the key with the most different values.
            rows.keys.insert(0, (tested, value));
        } else {
            rows.residual.push(equal(tested, over_both));
        }
        self.correlated_predicate(rows, outer, anti).map(Some)
    }

    /// The outer rows that have a row in `rows`, or with `anti` those that
    /// have none.
    fn correlated_predicate(
        &self,
        rows: CorrelatedRows,
        outer: &PlanningContext,
        anti: bool,
    ) -> Result<SubqueryPredicate, PlanError> {
        let CorrelatedRows {
            plan,
            inner,
            mut keys,
            mut residual,
            value: _,
        } = rows;
        if keys.len() > 1 && residual.is_empty() {
            let (outer_keys, inner_keys): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
            let schema = inner_keys.iter().enumerate().map(|(i, key)| ColumnInfo {
                name: format!("__key{i}"),
                ..self.expr_to_column_info(key, &inner)
            });
            let keys = LogicalPlan::Projection {
                input: Box::new(plan),
                schema: schema.collect(),
                exprs: inner_keys,
            };
            return Ok(SubqueryPredicate::Keys {
                right_plan: Box::new(distinct_rows(keys)),
                outer_keys,
                kind: kind(anti),
            });
        }
        if keys.is_empty() && residual.is_empty() {
            return Ok(SubqueryPredicate::Condition(
                self.exists_condition(plan, anti),
            ));
        }
        let (left_key, right_key) = if keys.is_empty() {
            (literal_one(), literal_one())
        } else {
            keys.remove(0)
        };
        let width = outer.columns.len();
        let others = keys
            .into_iter()
            .map(|(outer, inner)| equal(outer, shifted(inner, width)));
        residual.splice(0..0, others.collect::<Vec<_>>());
        Ok(SubqueryPredicate::from(SemiJoinSpec {
            kind: kind(anti),
            right_plan: plan,
            left_key,
            right_key,
            residual: PlanExpr::conjunction(residual),
        }))
    }

    /// Whether `plan`, which reads nothing of the query around it, has a row,
    /// as an expression: `plan` runs once, before the query, up to its first
    /// row.
    pub(super) fn exists_condition(&self, plan: LogicalPlan, negated: bool) -> PlanExpr {
        let first_row = LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Limit {
                input: Box::new(plan),
                limit: Some(1),
                offset: None,
            }),
            exprs: vec![literal_one()],
            schema: vec![ColumnInfo {
                name: "exists".to_string(),
                data_type: DataType::Int32,
                nullable: false,
            }],
        };
        let expr = Box::new(PlanExpr::ScalarSubquery {
            subplan: Box::new(first_row),
            span: None,
        });
        if negated {
            PlanExpr::IsNull { expr, span: None }
        } else {
            PlanExpr::IsNotNull { expr, span: None }
        }
    }

    /// The rows of `query`, which returns `value` if that is given, split by
    /// what they have to do with `outer`. `None` if the query does not refer
    /// to `outer`.
    async fn correlated_rows(
        &self,
        query: &ast::Query,
        value: Option<&ast::Expr>,
        outer: &PlanningContext,
    ) -> Result<Option<Correlation>, PlanError> {
        let ast::QueryBody::Select(body) = &query.body else {
            return Ok(None);
        };
        let _ctes = self.enter_ctes(&query.ctes).await?;
        let (mut plan, mut inner) = Box::pin(self.plan_from(&body.from)).await?;

        let scope = |c: &ast::ColumnRef| ref_scope(c, outer, &inner);
        let reads_outer = |expr: &ast::Expr| side_scopes(expr, &scope).1;
        if !query_clause_exprs(query).into_iter().any(reads_outer)
            && !nested_outer_reference(query, outer, &inner)
        {
            return Ok(None);
        }

        let limit = self.eval_limit_expr(query.limit.as_deref()).await?;
        if query.offset.is_some() || limit.is_some_and(|n| n == 0 || value.is_some()) {
            return Err(unsupported(query, "with LIMIT/OFFSET"));
        }
        let aggregates = body.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. } => {
                self.contains_aggregate(expr)
            }
            _ => false,
        });
        if body.group_by.is_empty() && (aggregates || body.having.is_some()) {
            if body.having.is_none() && value.is_none() {
                // One row, whatever it aggregates.
                return Ok(Some(Correlation::Condition(PlanExpr::Literal {
                    value: ScalarValue::Boolean(true),
                    span: None,
                })));
            }
            return Err(unsupported(
                query,
                "with an aggregate or HAVING and without GROUP BY",
            ));
        }
        if body.from.is_empty() {
            let condition = match &body.selection {
                Some(selection) => self.plan_expr(selection, outer).await?,
                None => PlanExpr::Literal {
                    value: ScalarValue::Boolean(true),
                    span: None,
                },
            };
            return Ok(Some(Correlation::Condition(condition)));
        }

        let mut keys: Vec<(ast::Expr, ast::Expr)> = Vec::new();
        let mut inner_only: Vec<ast::Expr> = Vec::new();
        let mut others: Vec<ast::Expr> = Vec::new();
        for part in body.selection.iter().flat_map(|s| split_and(s)) {
            if !side_scopes(&part, &scope).1 {
                inner_only.push(part);
            } else if let Some(pair) = equality_key(&part, &scope) {
                keys.push(pair);
            } else if let Some((common, remainder)) = factor_or_correlations(&part, outer, &inner) {
                keys.extend(common);
                inner_only.extend(remainder);
            } else {
                others.push(part);
            }
        }

        let grouped = !body.group_by.is_empty() && (body.having.is_some() || value.is_some());
        if grouped {
            let sets = body.group_by.iter().any(|element| {
                !matches!(element, ast::GroupingElement::Expr(expr)
                    if !matches!(expr, ast::Expr::Literal { .. }))
            });
            let outer_above = body
                .having
                .as_deref()
                .into_iter()
                .chain(value)
                .chain(body.group_by.iter().flat_map(|element| element.exprs()))
                .any(reads_outer);
            if !others.is_empty() || sets || outer_above {
                return Err(unsupported(
                    query,
                    "with GROUP BY and a correlation other than an equality in its WHERE",
                ));
            }
            return self
                .grouped_rows(body, keys, inner_only, value, outer)
                .await
                .map(|rows| Some(Correlation::Rows(Box::new(rows))));
        }

        if let Some(selection) = combine_and(inner_only) {
            plan = Box::pin(self.plan_where(plan, &mut inner, &selection)).await?;
        }
        let mut planned_keys = Vec::with_capacity(keys.len());
        for (outer_key, inner_key) in &keys {
            planned_keys.push((
                self.plan_expr(outer_key, outer).await?,
                self.plan_expr(inner_key, &inner).await?,
            ));
        }
        let mut residual = Vec::with_capacity(others.len());
        for part in &others {
            residual.push(self.plan_over_both(part, outer, &inner).await?);
        }
        let scope = |c: &ast::ColumnRef| ref_scope(c, outer, &inner);
        let value = match value {
            Some(value) if side_scopes(value, &scope).1 => Some(Value::Both(
                self.plan_over_both(value, outer, &inner).await?,
            )),
            Some(value) => Some(Value::Inner(self.plan_expr(value, &inner).await?)),
            None => None,
        };
        Ok(Some(Correlation::Rows(Box::new(CorrelatedRows {
            plan,
            inner,
            keys: planned_keys,
            residual,
            value,
        }))))
    }

    /// [`Self::correlated_rows`] of a subquery with GROUP BY: an outer row
    /// sees the groups of the rows that have its keys, so the inner side of
    /// each key groups as well.
    async fn grouped_rows(
        &self,
        body: &ast::SelectBody,
        keys: Vec<(ast::Expr, ast::Expr)>,
        inner_only: Vec<ast::Expr>,
        value: Option<&ast::Expr>,
        outer: &PlanningContext,
    ) -> Result<CorrelatedRows, PlanError> {
        let mut outer_keys = Vec::with_capacity(keys.len());
        let mut group_by = body.group_by.clone();
        let mut projection = Vec::with_capacity(keys.len() + 1);
        projection.extend(value.map(|value| ast::SelectItem::ExprWithAlias {
            expr: value.clone(),
            alias: "__value".to_string(),
        }));
        let first_key = projection.len();
        for (i, (outer_key, inner_key)) in keys.into_iter().enumerate() {
            outer_keys.push(self.plan_expr(&outer_key, outer).await?);
            projection.push(ast::SelectItem::ExprWithAlias {
                expr: inner_key.clone(),
                alias: format!("__key{i}"),
            });
            group_by.push(ast::GroupingElement::Expr(inner_key));
        }
        let groups = ast::SelectBody {
            distinct: false,
            projection,
            from: body.from.clone(),
            selection: combine_and(inner_only).map(Box::new),
            group_by,
            having: body.having.clone(),
        };
        let plan = Box::pin(self.plan_select(&groups, &[])).await?;
        let inner = self.context_from_plan(&plan);
        let column = |index: usize| PlanExpr::Column {
            index,
            name: inner.columns[index].1.name.clone(),
            span: None,
        };
        Ok(CorrelatedRows {
            keys: outer_keys
                .into_iter()
                .enumerate()
                .map(|(i, outer)| (outer, column(first_key + i)))
                .collect(),
            value: value.map(|_| Value::Inner(column(0))),
            residual: Vec::new(),
            plan,
            inner,
        })
    }

    /// Plans `expr`, an expression of a subquery, over the columns of the
    /// outer query followed by those of the subquery. A name that both have
    /// is the subquery's.
    async fn plan_over_both(
        &self,
        expr: &ast::Expr,
        outer: &PlanningContext,
        inner: &PlanningContext,
    ) -> Result<PlanExpr, PlanError> {
        let width = outer.columns.len();
        let mut both = PlanningContext::new();
        both.merged.extend(&outer.merged);
        both.columns.extend(outer.columns.iter().cloned());
        for (i, (_, column)) in inner.columns.iter().enumerate() {
            let column = ColumnInfo {
                name: i.to_string(),
                ..column.clone()
            };
            both.columns.push((Some(INNER_QUALIFIER.into()), column));
        }
        let mut expr = expr.clone();
        let mut ambiguous = None;
        replace_columns(&mut expr, &mut |c| {
            let path = match inner.resolve_path(c, Some(c.span.start)) {
                Ok(path) => path,
                Err(PlanError::ColumnNotFound { .. }) => return None,
                Err(e) => {
                    ambiguous = Some(e);
                    return None;
                }
            };
            let column = ast::Expr::Column {
                col_ref: ast::ColumnRef::qualified(INNER_QUALIFIER, path.index.to_string(), c.span),
                span: c.span,
            };
            let fields = path.fields.into_iter();
            Some(fields.fold(column, |expr, field| ast::Expr::FieldAccess {
                expr: Box::new(expr),
                field,
                span: c.span,
            }))
        });
        if let Some(e) = ambiguous {
            return Err(e);
        }
        let mut planned = self.plan_expr(&expr, &both).await?;
        for_each_column_mut(&mut planned, &mut |index, name| {
            if let Some((_, column)) = index.checked_sub(width).and_then(|i| inner.columns.get(i)) {
                name.clone_from(&column.name);
            }
        });
        Ok(planned)
    }
}

enum Correlation {
    Rows(Box<CorrelatedRows>),
    /// The subquery has a row where this condition on the outer row is true.
    Condition(PlanExpr),
}

fn literal_one() -> PlanExpr {
    PlanExpr::Literal {
        value: ScalarValue::Int32(1),
        span: None,
    }
}

/// `expr` with its columns moved up by `offset`.
fn shifted(mut expr: PlanExpr, offset: usize) -> PlanExpr {
    for_each_column_mut(&mut expr, &mut |index, _| *index += offset);
    expr
}

fn unsupported(query: &ast::Query, what: &str) -> PlanError {
    PlanError::UnsupportedExpression {
        message: format!("correlated subquery {what} is not supported"),
        location: query_clause_exprs(query)
            .first()
            .map(|expr| expr.span().start),
    }
}
