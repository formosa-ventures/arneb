//! The clauses of a SELECT above its WHERE: GROUP BY, HAVING, the SELECT
//! list and ORDER BY.
//!
//! [`QueryPlanner::plan_select_clauses`] plans every expression of them once,
//! over one scope: the columns of FROM, and behind them the columns the
//! planner adds itself (see [`PlanningContext`]). A column is its index
//! there, so two expressions are the same one when they are equal trees over
//! the same indexes ([`PlanningContext::same`]), however the query writes
//! them. An aggregate call stays in the expression it is written in.
//!
//! [`QueryPlanner::build_select`] then builds the nodes. When the SELECT
//! aggregates, the expressions above its Aggregate node read that node's
//! output ([`AggregateRows::lower`]): a GROUP BY key and an aggregate call
//! each become the column that holds them, and any other column of FROM is
//! refused.

use crate::analyzer::semi_join_build_one_side::any_volatile;
use crate::analyzer::{json, volatile_keys};

use super::select_subquery::{children_mut, SelectSubquery};
use super::value_subquery::{contains_quantified, is_free_of_queries, lower_quantified};
use super::*;

/// Planning-context qualifier of the marker columns of the grouping sets, which
/// `GROUPING` reads.
const GROUPING_QUALIFIER: &str = "\u{0}grouping";

/// Planning-context qualifier of the output columns, which only ORDER BY
/// reads. Each goes by its position: two of them may have one name.
const OUTPUT_QUALIFIER: &str = "\u{0}output";

/// What [`QueryPlanner::plan_select_clauses`] planned beside what it left in
/// the [`PlanningContext`].
pub(super) struct SelectClauses {
    /// How many columns of the scope, its first ones, are those of FROM.
    from_width: usize,
    having: Option<PlanExpr>,
    order_by: Vec<SortExpr>,
    distinct: bool,
}

/// An output column of a SELECT.
pub(super) struct Output {
    /// Its value, over the scope.
    value: PlanExpr,
    pub(super) column: ColumnInfo,
    named_by: NamedBy,
    /// Whether the item is an aggregate call and nothing more.
    is_aggregate_call: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NamedBy {
    Alias,
    /// The PostgreSQL column label for an unaliased session function.
    SessionFunction,
    Value,
}

/// What a name means that several output columns have, when they do not all
/// compute the same value.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SharedName {
    /// The first of them.
    First,
    /// Nothing: it is an error.
    Ambiguous,
}

/// Makes an expression over the scope of a SELECT one over the rows of the
/// nodes built so far.
pub(super) type Lower<'a> = &'a dyn Fn(&PlanExpr) -> Result<PlanExpr, PlanError>;

impl QueryPlanner<'_> {
    /// Plans every clause of a SELECT above its WHERE. `ctx` holds the
    /// columns of FROM and gets the planner's own behind them.
    pub(super) async fn plan_select_clauses(
        &self,
        body: &ast::SelectBody,
        order_by: &[ast::OrderByExpr],
        ctx: &mut PlanningContext,
    ) -> Result<SelectClauses, PlanError> {
        let from_width = ctx.columns.len();
        self.plan_group_by(body, ctx).await?;
        let having = match &body.having {
            Some(having) => Some(self.plan_expr(having, ctx).await?),
            None => None,
        };

        // What a node of its own computes for the SELECT list becomes a
        // column of the scope, which the items then read: correlated
        // subqueries, window functions (after GROUP BY and HAVING, before
        // ORDER BY and LIMIT) and set-returning functions.
        let mut items = Cow::Borrowed(&body.projection);
        let mut subqueries = Vec::new();
        if let Some(lowered) = self.lower_select_predicates(body, ctx).await? {
            items = Cow::Owned(lowered);
        }
        if let Some(rewritten) = self.rewrite_select_list_subqueries(&items, ctx).await? {
            (items, subqueries) = (Cow::Owned(rewritten.0), rewritten.1);
        }
        self.plan_windows(&items, ctx).await?;
        let mut srfs = Vec::new();
        if items.iter().any(|item| srf_call(item).is_some()) {
            let rewritten = self.plan_srfs(&items, ctx).await?;
            (items, srfs) = (Cow::Owned(rewritten.0), rewritten.1);
        }
        let outputs = self.plan_select_items(&items, ctx).await?;

        // ORDER BY sees the output columns, and may repeat any of the SELECT
        // list.
        (ctx.subqueries, ctx.srfs) = (subqueries, srfs);
        for (position, output) in outputs.iter().enumerate() {
            let column = ColumnInfo {
                name: position.to_string(),
                ..output.column.clone()
            };
            ctx.columns.push((Some(OUTPUT_QUALIFIER.into()), column));
        }
        ctx.outputs = outputs;
        let order_by = self.plan_select_order_by(order_by, ctx).await?;
        // DISTINCT leaves only the output columns to sort by.
        if body.distinct && !order_by.iter().all(|k| ctx.reads_only_outputs(&k.expr)) {
            return Err(PlanError::invalid_expression(
                "For SELECT DISTINCT, ORDER BY expressions must appear in select list",
            ));
        }
        Ok(SelectClauses {
            from_width,
            having,
            order_by,
            distinct: body.distinct,
        })
    }

    /// The SELECT list with its `EXISTS`, `IN (SELECT ...)` and quantified
    /// comparisons as scalar subqueries. `None` if that changes nothing.
    async fn lower_select_predicates(
        &self,
        body: &ast::SelectBody,
        ctx: &PlanningContext,
    ) -> Result<Option<Vec<ast::SelectItem>>, PlanError> {
        let mut any_changed = false;
        let mut items = body.projection.clone();
        for item in &mut items {
            let (ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. }) =
                item
            else {
                continue;
            };
            if is_free_of_queries(expr) {
                continue;
            }
            let written = expr.clone();
            let mut changed = contains_quantified(expr);
            lower_quantified(expr);
            let grouped = !body.group_by.is_empty() || self.aggregates(body);
            changed |= self.lower_predicates(expr, ctx, grouped).await?;
            if !changed {
                continue;
            }
            any_changed = true;
            if let ast::SelectItem::UnnamedExpr(expr) = item {
                *item = ast::SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: format_ast_unqualified(&written),
                };
            }
        }
        Ok(any_changed.then_some(items))
    }

    /// Whether the SELECT list or HAVING makes `body` an aggregation.
    fn aggregates(&self, body: &ast::SelectBody) -> bool {
        let mut exprs = body.projection.iter().filter_map(|item| match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                Some(e)
            }
            _ => None,
        });
        body.having.is_some() || exprs.any(|e| self.contains_aggregate(e))
    }

    /// Plans the GROUP BY keys. With several grouping sets each key gets its
    /// marker column.
    async fn plan_group_by(
        &self,
        body: &ast::SelectBody,
        ctx: &mut PlanningContext,
    ) -> Result<(), PlanError> {
        use ast::GroupingElement as G;
        let plain = body.group_by.iter().all(|e| matches!(e, G::Expr(_)));
        let mut keys: Vec<PlanExpr> = Vec::new();
        let mut names = Vec::new();
        // The keys of each composite element of each element.
        let mut positions: Vec<Vec<BTreeSet<usize>>> = Vec::with_capacity(body.group_by.len());
        for element in &body.group_by {
            let lists: Vec<&[ast::Expr]> = match element {
                G::Expr(expr) => vec![std::slice::from_ref(expr)],
                G::Rollup(lists) | G::Cube(lists) | G::GroupingSets(lists) => {
                    lists.iter().map(Vec::as_slice).collect()
                }
            };
            let mut element_positions = Vec::with_capacity(lists.len());
            for list in lists {
                let mut list_positions = BTreeSet::new();
                for written in list {
                    let written = resolve_group_by_ordinal(written, body)?;
                    let key = self.plan_expr(written, ctx).await?;
                    // The same key in several sets is one key.
                    let known = keys.iter().position(|k| ctx.same(k, &key));
                    list_positions.insert(match known.filter(|_| !plain) {
                        Some(position) => position,
                        None => {
                            keys.push(key);
                            names.push(format!("GROUPING({})", format_ast_unqualified(written)));
                            keys.len() - 1
                        }
                    });
                }
                element_positions.push(list_positions);
            }
            positions.push(element_positions);
        }
        let sets = expand_grouping_sets(&body.group_by, positions)?;
        ctx.group_by = keys;
        // A single set, such as `GROUP BY (a, b)`, is a plain GROUP BY, except
        // for `()`, which groups with no key.
        if plain || (sets.len() == 1 && !ctx.group_by.is_empty()) {
            return Ok(());
        }
        ctx.grouping_sets = sets;
        ctx.grouping_markers = Some(ctx.columns.len());
        for name in names {
            let marker = ColumnInfo {
                name,
                data_type: DataType::Int64,
                nullable: false,
            };
            ctx.columns.push((Some(GROUPING_QUALIFIER.into()), marker));
        }
        Ok(())
    }

    /// Plans the SELECT list: one [`Output`] per output column.
    async fn plan_select_items(
        &self,
        items: &[ast::SelectItem],
        ctx: &PlanningContext,
    ) -> Result<Vec<Output>, PlanError> {
        let whole_column = |index: usize, column: &ColumnInfo| Output {
            value: PlanExpr::Column {
                index,
                name: column.name.clone(),
                span: None,
            },
            column: column.clone(),
            named_by: NamedBy::Value,
            is_aggregate_call: false,
        };
        let mut outputs = Vec::with_capacity(items.len());
        for item in items {
            let (expr, alias) = match item {
                ast::SelectItem::UnnamedExpr(expr) => (expr, None),
                ast::SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
                ast::SelectItem::Wildcard => {
                    outputs.extend(ctx.star_columns().map(|(i, c)| whole_column(i, c)));
                    continue;
                }
                ast::SelectItem::QualifiedWildcard(table_ref) => {
                    let columns = ctx.columns_for_qualifier(&table_reference_parts(table_ref));
                    if columns.is_empty() {
                        return Err(PlanError::TableNotFound(table_ref.to_string()));
                    }
                    outputs.extend(columns.iter().map(|(i, c)| whole_column(*i, c)));
                    continue;
                }
            };
            let value = self.plan_expr(expr, ctx).await?;
            let mut column = self.expr_to_column_info(&value, ctx);
            let mut named_by = NamedBy::Value;
            if let Some(alias) = alias {
                column.name.clone_from(alias);
                named_by = NamedBy::Alias;
            } else if let Some(name) = session_function_name(expr) {
                column.name = name;
                named_by = NamedBy::SessionFunction;
            }
            outputs.push(Output {
                value,
                column,
                named_by,
                is_aggregate_call: matches!(
                    expr,
                    ast::Expr::Function { name, .. } if is_aggregate_function(name)
                ),
            });
        }
        Ok(outputs)
    }

    /// Plans the ORDER BY of a SELECT whose output columns are in `ctx`. As
    /// in Trino, a bare name means the output column of that name if there is
    /// one, else a column of FROM; a name with its table means the column of
    /// FROM. A bare name of several output columns is ambiguous unless they
    /// all compute the same. A key that computes what an item of the SELECT
    /// list computes is that output column.
    async fn plan_select_order_by(
        &self,
        order_by: &[ast::OrderByExpr],
        ctx: &PlanningContext,
    ) -> Result<Vec<SortExpr>, PlanError> {
        let mut keys = Vec::with_capacity(order_by.len());
        let mut own_calls = Vec::new();
        for ob in order_by {
            let expr = match select_ordinal(&ob.expr, ctx.outputs.len(), "ORDER BY")? {
                Some(position) => ctx.output_column(position),
                None => {
                    let mut key = ob.expr.clone();
                    ctx.name_outputs(&mut key, SharedName::Ambiguous)?;
                    let key = self.plan_expr(&key, ctx).await?;
                    if any_volatile([&key]) {
                        own_calls.push((keys.len(), key.clone()));
                    }
                    ctx.as_output(key)
                }
            };
            keys.push(SortExpr {
                expr,
                asc: ob.asc.unwrap_or(true),
                nulls_first: ob.nulls_first.unwrap_or(false),
            });
        }
        // A sort beneath the SELECT list computes the `random()` in a key
        // itself, beside the one that is selected.
        if !keys.iter().all(|k| ctx.reads_only_outputs(&k.expr)) {
            for (position, key) in own_calls {
                keys[position].expr = key;
            }
        }
        Ok(keys)
    }

    /// The scope of the first SELECT of `body`, a set operation, with its
    /// output columns, which are those of the set operation. `None` when they
    /// cannot be planned here.
    pub(super) async fn plan_first_select(
        &self,
        mut body: &ast::QueryBody,
    ) -> Option<PlanningContext> {
        let select = loop {
            body = match body {
                ast::QueryBody::Select(select) => break select,
                ast::QueryBody::SetOperation { left, .. } => left,
                // Its own CTEs are out of scope here.
                ast::QueryBody::Query(query) if query.ctes.is_empty() => &query.body,
                ast::QueryBody::Query(_) => return None,
            };
        };
        let (_, mut ctx) = self.plan_from(&select.from).await.ok()?;
        self.plan_select_clauses(select, &[], &mut ctx).await.ok()?;
        Some(ctx)
    }

    /// The position of the output column in `ctx`, the scope of a set
    /// operation's first SELECT, whose value `key` repeats. A key that the
    /// output columns are enough for is an expression over them, whatever an
    /// item with an alias computes.
    pub(super) async fn repeated_output(
        &self,
        key: &ast::Expr,
        ctx: &PlanningContext,
    ) -> Option<usize> {
        let mut key = key.clone();
        ctx.name_outputs(&mut key, SharedName::First).ok()?;
        let key = self.plan_expr(&key, ctx).await.ok()?;
        let over_outputs = ctx.reads_only_outputs(&key);
        let PlanExpr::Column { index, .. } = ctx.as_output(key) else {
            return None;
        };
        let output = ctx.output(index)?;
        (!over_outputs || output.named_by != NamedBy::Alias).then(|| index - ctx.first_output())
    }

    /// A set-returning function that is not a whole SELECT item: ORDER BY may
    /// repeat one that is, and reads its column. Out of line so the recursive
    /// `plan_expr` future stays small.
    pub(super) async fn plan_repeated_srf(
        &self,
        kind: SrfKind,
        call: &ast::Expr,
        ctx: &PlanningContext,
    ) -> Result<PlanExpr, PlanError> {
        if !ctx.srfs.is_empty() {
            let array = srf_array_argument(kind, call)?;
            let array = self.plan_expr(array, ctx).await?;
            let same = |(_, k, a): &&(usize, SrfKind, PlanExpr)| *k == kind && ctx.same(a, &array);
            if let Some(&(index, ..)) = ctx.srfs.iter().find(same) {
                return Ok(PlanExpr::Column {
                    index,
                    name: ctx.columns[index].1.name.clone(),
                    span: Some(call.span()),
                });
            }
        }
        Err(srf_not_supported_here(kind.name(), Some(call.span())))
    }

    /// Builds the nodes of a SELECT above its WHERE, which is `plan`.
    pub(super) fn build_select(
        &self,
        mut plan: LogicalPlan,
        mut ctx: PlanningContext,
        clauses: SelectClauses,
    ) -> Result<LogicalPlan, PlanError> {
        let SelectClauses {
            from_width,
            having,
            order_by,
            distinct,
        } = clauses;
        let subqueries = std::mem::take(&mut ctx.subqueries);
        let ctx = ctx;

        // The aggregates in the order the clauses have them, each once.
        let mut aggregates = Vec::new();
        for expr in ctx
            .outputs
            .iter()
            .map(|output| &output.value)
            .chain(&having)
            .chain(order_by.iter().map(|key| &key.expr))
            .chain(subqueries.iter().flat_map(SelectSubquery::outer_keys))
        {
            ctx.collect_aggregates(expr, &mut aggregates);
        }
        for aggregate in &aggregates {
            ctx.check_aggregate_input(aggregate, from_width)?;
        }
        if having.is_some() && ctx.group_by.is_empty() && aggregates.is_empty() {
            // HAVING alone makes one group of all rows, and an Aggregate node
            // has to compute something.
            aggregates.push(PlanExpr::Function {
                name: "count".to_string(),
                args: vec![PlanExpr::Wildcard],
                distinct: false,
                order_by: None,
                span: None,
            });
        }

        let aggregating =
            !ctx.group_by.is_empty() || ctx.grouping_markers.is_some() || !aggregates.is_empty();
        let mut columns = Vec::new();
        if aggregating {
            (plan, columns) = self.build_aggregate(plan, &ctx, &aggregates);
        }
        let rows = AggregateRows {
            ctx: &ctx,
            from_width,
            keys: &ctx.group_by,
            aggregates: &aggregates,
            columns: &columns,
        };
        let lower = |expr: &PlanExpr| match aggregating {
            true => rows.lower(expr.clone()),
            false => Ok(expr.clone()),
        };

        if let Some(having) = &having {
            plan = LogicalPlan::Filter {
                predicate: lower(having)?,
                input: Box::new(plan),
            };
        }
        // The planner's own columns, in the order the scope has them.
        for subquery in subqueries {
            plan = subquery.attach(plan, &lower)?;
        }
        plan = ctx.build_windows(plan, &lower)?;
        plan = ctx.build_project_set(plan, &lower)?;
        debug_assert_eq!(
            plan.schema().len(),
            ctx.first_output()
                + if aggregating {
                    columns.len()
                } else {
                    from_width
                }
                - from_width,
            "the nodes and the scope have the same columns"
        );
        if cte_self_agg_window_enabled() {
            plan = rewrite_cte_self_agg_scalar_to_window(plan);
        }

        // The SELECT list.
        let mut above = PlanningContext::new();
        if aggregating {
            above.add_table_columns(None, &columns);
            above.columns.extend_from_slice(&ctx.columns[from_width..]);
        }
        let mut exprs = Vec::with_capacity(ctx.outputs.len());
        let mut schema = Vec::with_capacity(ctx.outputs.len());
        for output in &ctx.outputs {
            let mut expr = lower(&output.value)?;
            let mut column = output.column.clone();
            if aggregating {
                column = self.expr_to_column_info(&expr, &above);
                if output.named_by == NamedBy::Alias {
                    column.name.clone_from(&output.column.name);
                }
            }
            if let (true, PlanExpr::Column { name, .. }) = (output.is_aggregate_call, &mut expr) {
                name.clone_from(&column.name);
            }
            exprs.push(expr);
            schema.push(column);
        }

        // A sort key that is not selected (e.g. `SELECT name FROM t ORDER BY
        // position`) needs a sort beneath the projection, where every column
        // is still there. The selected keys are then computed there as well.
        let sort_beneath = !order_by.iter().all(|k| ctx.reads_only_outputs(&k.expr));
        let width = plan.schema().len();
        if sort_beneath {
            compute_volatile_beneath(&mut plan, &mut exprs, &schema, &|position| {
                let is_it = |index: usize| index == ctx.first_output() + position;
                let mut keys = order_by.iter();
                keys.any(|k| find_column(&k.expr, &is_it).is_some())
            });
        }
        let mut keys = Vec::with_capacity(order_by.len());
        for key in order_by {
            let expr = match (key.expr, sort_beneath) {
                (PlanExpr::Column { index, .. }, true) if ctx.output(index).is_some() => {
                    exprs[index - ctx.first_output()].clone()
                }
                (mut expr, true) => {
                    // A volatile output is left as it is: `lower` makes its
                    // index `width` plus its position, and `exprs` has the
                    // column that holds it.
                    replace_columns(&mut expr, &mut |index| {
                        let value = &ctx.output(index)?.value;
                        (!any_volatile([value])).then(|| value.clone())
                    });
                    let mut expr = lower(&expr)?;
                    replace_columns(&mut expr, &mut |index| {
                        Some(exprs[index.checked_sub(width)?].clone())
                    });
                    expr
                }
                (mut expr, false) => {
                    replace_columns(&mut expr, &mut |index| {
                        let index = index - ctx.first_output();
                        let name = schema[index].name.clone();
                        Some(PlanExpr::Column {
                            index,
                            name,
                            span: None,
                        })
                    });
                    expr
                }
            };
            keys.push(SortExpr { expr, ..key });
        }
        let sorted = |plan: LogicalPlan, order_by: Vec<SortExpr>| LogicalPlan::Sort {
            input: Box::new(plan),
            order_by,
        };
        if sort_beneath {
            plan = sorted(plan, std::mem::take(&mut keys));
        }
        plan = LogicalPlan::Projection {
            input: Box::new(plan),
            exprs,
            schema,
        };
        if distinct {
            plan = distinct_rows(plan);
        }
        if !keys.is_empty() {
            plan = sorted(plan, keys);
        }
        Ok(plan)
    }

    /// The Aggregate node over `plan`, the rows of FROM and WHERE, and its
    /// output columns for the GROUP BY keys and the `aggregates`.
    fn build_aggregate(
        &self,
        plan: LogicalPlan,
        ctx: &PlanningContext,
        aggregates: &[PlanExpr],
    ) -> (LogicalPlan, Vec<ColumnInfo>) {
        let input = Box::new(plan);
        let group_by = ctx.group_by.clone();
        let aggr_exprs = aggregates.to_vec();
        let mut columns: Vec<ColumnInfo> = ctx
            .group_by
            .iter()
            .chain(aggregates)
            .map(|expr| self.expr_to_column_info(expr, ctx))
            .collect();
        let Some(first_marker) = ctx.grouping_markers else {
            let plan = LogicalPlan::Aggregate {
                input,
                group_by,
                aggr_exprs,
                schema: columns.clone(),
            };
            return (plan, columns);
        };
        // NULL in the rows of the grouping sets that lack it.
        for (position, key) in columns.iter_mut().take(group_by.len()).enumerate() {
            key.nullable |= ctx.grouping_sets.iter().any(|set| !set.contains(&position));
        }
        let markers = &ctx.columns[first_marker..first_marker + group_by.len()];
        let markers = markers.iter().map(|(_, column)| column);
        let plan = LogicalPlan::RollupAggregate {
            input,
            group_by,
            grouping_sets: ctx.grouping_sets.clone(),
            aggr_exprs,
            schema: columns.iter().chain(markers).cloned().collect(),
        };
        (plan, columns)
    }
}

impl PlanningContext {
    /// Whether two window functions have the same PARTITION BY and ORDER BY.
    pub(super) fn same_over(&self, a: &WindowFunctionDef, b: &WindowFunctionDef) -> bool {
        self.same_list(&a.partition_by, &b.partition_by)
            && a.order_by.len() == b.order_by.len()
            && a.order_by.iter().zip(&b.order_by).all(|(a, b)| {
                (a.asc, a.nulls_first) == (b.asc, b.nulls_first) && self.same(&a.expr, &b.expr)
            })
    }

    /// Whether two window functions are the same one.
    pub(super) fn same_window(&self, a: &WindowFunctionDef, b: &WindowFunctionDef) -> bool {
        a.name == b.name
            && a.frame == b.frame
            && a.ignore_nulls == b.ignore_nulls
            && self.same_list(&a.args, &b.args)
            && self.same_over(a, b)
    }

    /// The column that holds the result of a window function of the SELECT
    /// list, which `call` is one of or repeats in ORDER BY.
    pub(super) fn window_column(&self, call: WindowFunctionDef) -> Option<usize> {
        let expand = |exprs: Vec<PlanExpr>| {
            let exprs = exprs.into_iter();
            exprs.map(|e| self.expand_outputs(e)).collect()
        };
        let expand_key = |key: SortExpr| SortExpr {
            expr: self.expand_outputs(key.expr),
            ..key
        };
        let call = WindowFunctionDef {
            args: expand(call.args),
            partition_by: expand(call.partition_by),
            order_by: call.order_by.into_iter().map(expand_key).collect(),
            ..call
        };
        let same = |(_, window): &&(usize, WindowFunctionDef)| self.same_window(window, &call);
        self.windows.iter().find(same).map(|(index, _)| *index)
    }

    pub(super) fn same_list(&self, a: &[PlanExpr], b: &[PlanExpr]) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(a, b)| self.same(a, b))
    }

    /// The index of the first output column.
    fn first_output(&self) -> usize {
        self.columns.len() - self.outputs.len()
    }

    /// The output column that `index` is, if it is one.
    fn output(&self, index: usize) -> Option<&Output> {
        self.outputs.get(index.checked_sub(self.first_output())?)
    }

    fn output_column(&self, position: usize) -> PlanExpr {
        PlanExpr::Column {
            index: self.first_output() + position,
            name: self.outputs[position].column.name.clone(),
            span: None,
        }
    }

    /// Makes each bare name in an ORDER BY key that is an output column's a
    /// reference to that column. The names in an aggregate and in a
    /// set-returning function mean columns of FROM, and those in a subquery
    /// are its own to resolve.
    #[inline(never)]
    pub(super) fn name_outputs(
        &self,
        key: &mut ast::Expr,
        shared: SharedName,
    ) -> Result<(), PlanError> {
        match key {
            ast::Expr::Column { col_ref, .. } => {
                if let Some(position) = self.output_named(col_ref, shared)? {
                    let position = position.to_string();
                    *col_ref = ast::ColumnRef::qualified(OUTPUT_QUALIFIER, position, col_ref.span);
                }
            }
            ast::Expr::Function { name, .. }
                if is_aggregate_function(name)
                    || name.eq_ignore_ascii_case("GROUPING")
                    || SrfKind::from_name(name).is_some() => {}
            _ => {
                for child in children_mut(key) {
                    self.name_outputs(child, shared)?;
                }
            }
        }
        Ok(())
    }

    /// The position of the output column that `name` means, if it is a bare
    /// name that one has.
    #[inline(never)]
    fn output_named(
        &self,
        name: &ast::ColumnRef,
        shared: SharedName,
    ) -> Result<Option<usize>, PlanError> {
        if name.table.is_some() {
            return Ok(None);
        }
        let mut named = self
            .outputs
            .iter()
            .enumerate()
            .filter(|(_, o)| o.column.name.eq_ignore_ascii_case(&name.name));
        let Some((position, first)) = named.next() else {
            return Ok(None);
        };
        if shared == SharedName::Ambiguous && !named.all(|(_, o)| self.same(&first.value, &o.value))
        {
            return Err(PlanError::AmbiguousReference {
                name: name.name.clone(),
                location: Some(name.span.start),
            });
        }
        Ok(Some(position))
    }

    /// The text of `expr` as it was before [`Self::name_outputs`].
    pub(super) fn as_written(&self, expr: &ast::Expr) -> String {
        let mut expr = expr.clone();
        select_subquery::replace_columns(&mut expr, &mut |c| {
            if c.table.as_deref() != Some(OUTPUT_QUALIFIER) {
                return None;
            }
            let output = self.outputs.get(c.name.parse::<usize>().ok()?)?;
            Some(ast::Expr::Column {
                col_ref: ast::ColumnRef::unqualified(output.column.name.clone(), c.span),
                span: c.span,
            })
        });
        expr.to_string()
    }

    /// `expr` with the value of each output column it reads in its place.
    pub(super) fn expand_outputs(&self, mut expr: PlanExpr) -> PlanExpr {
        if !self.outputs.is_empty() {
            replace_columns(&mut expr, &mut |index| {
                self.output(index).map(|output| output.value.clone())
            });
        }
        expr
    }

    /// `key`, or the output column that computes the same.
    fn as_output(&self, key: PlanExpr) -> PlanExpr {
        if matches!(&key, PlanExpr::Column { index, .. } if self.output(*index).is_some()) {
            return key;
        }
        let value = self.expand_outputs(key.clone());
        match self
            .outputs
            .iter()
            .position(|o| self.same(&o.value, &value))
        {
            Some(position) => self.output_column(position),
            None => key,
        }
    }

    /// Whether the output columns are enough to compute `key`.
    fn reads_only_outputs(&self, key: &PlanExpr) -> bool {
        match key {
            PlanExpr::Column { index, .. } => self.output(*index).is_some(),
            PlanExpr::Function { name, .. } if is_aggregate_function(name) => false,
            _ => operands(key)
                .into_iter()
                .all(|e| self.reads_only_outputs(e)),
        }
    }

    /// Adds the aggregate calls in `expr` that `out` does not have yet, also
    /// those that the planner's own columns are computed from.
    pub(super) fn collect_aggregates(&self, expr: &PlanExpr, out: &mut Vec<PlanExpr>) {
        match expr {
            PlanExpr::Function { name, .. } if is_aggregate_function(name) => {
                if !out.iter().any(|aggregate| self.same(aggregate, expr)) {
                    out.push(expr.clone());
                }
            }
            PlanExpr::Column { index, .. } => {
                if let Some((_, window)) = self.windows.iter().find(|(i, _)| i == index) {
                    for e in window.args.iter().chain(&window.partition_by) {
                        self.collect_aggregates(e, out);
                    }
                    for key in &window.order_by {
                        self.collect_aggregates(&key.expr, out);
                    }
                }
                if let Some((.., array)) = self.srfs.iter().find(|(i, ..)| i == index) {
                    self.collect_aggregates(array, out);
                }
            }
            _ => {
                for e in operands(expr) {
                    self.collect_aggregates(e, out);
                }
            }
        }
    }

    /// An aggregate reads the rows of FROM: none of the planner's own columns
    /// is computed yet.
    fn check_aggregate_input(
        &self,
        aggregate: &PlanExpr,
        from_width: usize,
    ) -> Result<(), PlanError> {
        let Some(index) = find_column(aggregate, &|index| index >= from_width) else {
            return Ok(());
        };
        let (qualifier, column) = &self.columns[index];
        let what = match qualifier.as_ref().map(Qualifier::name) {
            Some(SELECT_SUBQUERY_QUALIFIER) => "a correlated subquery",
            Some(WINDOW_QUALIFIER) => "a window function",
            _ => &column.name,
        };
        Err(PlanError::UnsupportedExpression {
            message: format!("{what} is not supported in the argument of an aggregate function"),
            location: aggregate.span().map(|s| s.start),
        })
    }

    /// Computes the window functions above `plan`: one `Sort` (PARTITION BY
    /// keys, then ORDER BY keys) + `Window` pair per distinct OVER clause.
    fn build_windows(
        &self,
        mut plan: LogicalPlan,
        lower: Lower<'_>,
    ) -> Result<LogicalPlan, PlanError> {
        let lower_all = |exprs: &[PlanExpr]| exprs.iter().map(lower).collect::<Result<_, _>>();
        for same_over in self.windows.chunk_by(|(_, a), (_, b)| self.same_over(a, b)) {
            let mut functions = Vec::with_capacity(same_over.len());
            let schema = plan.schema();
            for (_, window) in same_over {
                let mut order_by = Vec::with_capacity(window.order_by.len());
                for key in &window.order_by {
                    order_by.push(SortExpr {
                        expr: lower(&key.expr)?,
                        ..*key
                    });
                }
                // The Sort below and the window have to agree on the keys, so
                // JSON gets its comparison key here, not in type coercion.
                let partition_by: Vec<PlanExpr> = lower_all(&window.partition_by)?;
                functions.push(WindowFunctionDef {
                    name: window.name.clone(),
                    args: lower_all(&window.args)?,
                    partition_by: partition_by
                        .into_iter()
                        .map(|key| json::comparable(key, &schema))
                        .collect(),
                    order_by,
                    frame: window.frame,
                    ignore_nulls: window.ignore_nulls,
                    output_name: window.output_name.clone(),
                });
            }
            // WindowExec detects partitions and peers as runs of adjacent
            // rows, so its input must be sorted by the spec's keys.
            let partition_keys = functions[0].partition_by.iter().map(|expr| SortExpr {
                expr: expr.clone(),
                asc: true,
                nulls_first: false,
            });
            let sort_keys: Vec<SortExpr> = partition_keys
                .chain(functions[0].order_by.iter().cloned())
                .collect();
            if !sort_keys.is_empty() {
                plan = LogicalPlan::Sort {
                    input: Box::new(plan),
                    order_by: sort_keys,
                };
            }
            plan = LogicalPlan::Window {
                input: Box::new(plan),
                functions,
            };
        }
        Ok(plan)
    }

    /// Computes the set-returning functions above `plan`, in one `ProjectSet`.
    fn build_project_set(
        &self,
        plan: LogicalPlan,
        lower: Lower<'_>,
    ) -> Result<LogicalPlan, PlanError> {
        if self.srfs.is_empty() {
            return Ok(plan);
        }
        let mut schema = plan.schema();
        let mut srfs = Vec::with_capacity(self.srfs.len());
        for (index, kind, array) in &self.srfs {
            schema.push(self.columns[*index].1.clone());
            srfs.push((*kind, lower(array)?));
        }
        Ok(LogicalPlan::ProjectSet {
            input: Box::new(plan),
            srfs,
            schema,
        })
    }
}

/// The rows that an Aggregate node makes of those of FROM: a column for each
/// GROUP BY key, one for each aggregate, and behind them the planner's own
/// columns of the scope, which the nodes above it add.
pub(super) struct AggregateRows<'a> {
    pub(super) ctx: &'a PlanningContext,
    /// How many columns of `ctx`, its first ones, the Aggregate node reads.
    pub(super) from_width: usize,
    pub(super) keys: &'a [PlanExpr],
    pub(super) aggregates: &'a [PlanExpr],
    /// The columns for the keys and the aggregates.
    pub(super) columns: &'a [ColumnInfo],
}

impl AggregateRows<'_> {
    /// `expr`, which is over the scope, over these rows. The aggregates in it
    /// are among `aggregates`.
    pub(super) fn lower(&self, mut expr: PlanExpr) -> Result<PlanExpr, PlanError> {
        self.lower_in_place(&mut expr)?;
        Ok(expr)
    }

    fn lower_in_place(&self, expr: &mut PlanExpr) -> Result<(), PlanError> {
        if self.replace_by_column(expr)? {
            return Ok(());
        }
        for operand in operands_mut(expr) {
            self.lower_in_place(operand)?;
        }
        Ok(())
    }

    /// Replaces `expr` by the column that holds it, if one does. Out of line
    /// so the recursion's frame stays small.
    #[inline(never)]
    fn replace_by_column(&self, expr: &mut PlanExpr) -> Result<bool, PlanError> {
        // A constant is no column of FROM: it needs none here.
        if matches!(
            expr,
            PlanExpr::Literal { .. } | PlanExpr::Parameter { .. } | PlanExpr::Wildcard
        ) {
            return Ok(false);
        }
        let same = |e: &PlanExpr| self.ctx.same(e, expr);
        let mut held_by = self.keys.iter().position(same);
        if let (None, PlanExpr::Function { name, .. }) = (held_by, &*expr) {
            if is_aggregate_function(name) {
                let position = self.aggregates.iter().position(same);
                held_by = position.map(|p| p + self.keys.len());
            }
        }
        if let Some(index) = held_by {
            *expr = PlanExpr::Column {
                index,
                name: self.columns[index].name.clone(),
                span: expr.span(),
            };
            return Ok(true);
        }
        let PlanExpr::Column { index, span, .. } = expr else {
            return Ok(false);
        };
        match index.checked_sub(self.from_width) {
            Some(own) => *index = self.columns.len() + own,
            None => return Err(self.ungrouped_column(*index, *span)),
        }
        Ok(true)
    }

    #[inline(never)]
    fn ungrouped_column(&self, index: usize, span: Option<arneb_sql_parser::Span>) -> PlanError {
        let (qualifier, column) = &self.ctx.columns[index];
        let table = qualifier.as_ref().map(|q| format!("{}.", q.name()));
        PlanError::InvalidExpression {
            message: format!(
                "column {}{} must appear in the GROUP BY clause or be used in an aggregate \
                 function",
                table.unwrap_or_default(),
                column.name
            ),
            location: span.map(|s| s.start),
        }
    }
}

/// Makes a column of `plan` of each of `exprs`, the SELECT list, that calls a
/// volatile function and that a sort key reads. The sort and the SELECT list
/// above it then have the same value for a row.
fn compute_volatile_beneath(
    plan: &mut LogicalPlan,
    exprs: &mut [PlanExpr],
    schema: &[ColumnInfo],
    is_read: &dyn Fn(usize) -> bool,
) {
    let width = plan.schema().len();
    let mut columns = Vec::new();
    for (position, (expr, column)) in exprs.iter_mut().zip(schema).enumerate() {
        if any_volatile([&*expr]) && is_read(position) {
            let reference = PlanExpr::Column {
                index: width + columns.len(),
                name: column.name.clone(),
                span: None,
            };
            columns.push((std::mem::replace(expr, reference), column.clone()));
        }
    }
    if !columns.is_empty() {
        volatile_keys::append_columns(plan, columns);
    }
}

/// SELECT DISTINCT: `plan` in an Aggregate grouping by every output column,
/// planned and fragmented exactly like a GROUP BY.
pub(super) fn distinct_rows(plan: LogicalPlan) -> LogicalPlan {
    let schema = plan.schema();
    let group_by = schema
        .iter()
        .enumerate()
        .map(|(index, c)| PlanExpr::Column {
            index,
            name: c.name.clone(),
            span: None,
        })
        .collect();
    LogicalPlan::Aggregate {
        input: Box::new(plan),
        group_by,
        aggr_exprs: Vec::new(),
        schema,
    }
}

/// The operands of an expression, not descending into the plans of
/// subqueries. Those of a CASE in the order operand, ELSE, conditions,
/// results.
fn operands(expr: &PlanExpr) -> Vec<&PlanExpr> {
    use PlanExpr as E;
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Wildcard
        | E::ScalarSubquery { .. } => Vec::new(),
        E::BinaryOp { left, right, .. } => vec![left, right],
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => vec![expr],
        E::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        E::InList { expr, list, .. } => std::iter::once(&**expr).chain(list).collect(),
        E::Function { args, order_by, .. } => args
            .iter()
            .chain(
                order_by
                    .iter()
                    .flat_map(|keys| keys.iter().map(|k| &k.expr)),
            )
            .collect(),
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => operand
            .as_deref()
            .into_iter()
            .chain(else_result.as_deref())
            .chain(when_clauses.iter().map(|(condition, _)| condition))
            .chain(when_clauses.iter().map(|(_, result)| result))
            .collect(),
        E::Array { elements, .. } => elements.iter().collect(),
        E::ArrayContains { expr, array, .. } => vec![expr, array],
        E::ArrayElement(pair) => vec![&pair.0, &pair.1],
        E::GetField(pair) => vec![&pair.0],
    }
}

/// [`operands`], mutably and in the order they are written.
fn operands_mut(expr: &mut PlanExpr) -> Vec<&mut PlanExpr> {
    use PlanExpr as E;
    match expr {
        E::Column { .. }
        | E::Literal { .. }
        | E::Parameter { .. }
        | E::Wildcard
        | E::ScalarSubquery { .. } => Vec::new(),
        E::BinaryOp { left, right, .. } => vec![left, right],
        E::UnaryOp { expr, .. }
        | E::IsNull { expr, .. }
        | E::IsNotNull { expr, .. }
        | E::Cast { expr, .. } => vec![expr],
        E::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        E::InList { expr, list, .. } => std::iter::once(&mut **expr).chain(list).collect(),
        E::Function { args, order_by, .. } => args
            .iter_mut()
            .chain(
                order_by
                    .iter_mut()
                    .flat_map(|keys| keys.iter_mut().map(|k| &mut k.expr)),
            )
            .collect(),
        E::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => operand
            .as_deref_mut()
            .into_iter()
            .chain(
                when_clauses
                    .iter_mut()
                    .flat_map(|(when, then)| [when, then]),
            )
            .chain(else_result.as_deref_mut())
            .collect(),
        E::Array { elements, .. } => elements.iter_mut().collect(),
        E::ArrayContains { expr, array, .. } => vec![expr, array],
        E::ArrayElement(pair) => {
            let (array, index) = &mut **pair;
            vec![array, index]
        }
        E::GetField(pair) => vec![&mut pair.0],
    }
}

/// The first column in `expr` that `wanted` accepts.
#[inline(never)]
fn find_column(expr: &PlanExpr, wanted: &dyn Fn(usize) -> bool) -> Option<usize> {
    match expr {
        PlanExpr::Column { index, .. } => wanted(*index).then_some(*index),
        _ => operands(expr)
            .into_iter()
            .find_map(|e| find_column(e, wanted)),
    }
}

/// Visits the index and the name of each column in `expr`.
#[inline(never)]
pub(super) fn for_each_column_mut(expr: &mut PlanExpr, f: &mut dyn FnMut(&mut usize, &mut String)) {
    if let PlanExpr::Column { index, name, .. } = expr {
        f(index, name);
        return;
    }
    for operand in operands_mut(expr) {
        for_each_column_mut(operand, f);
    }
}

/// Replaces each column in `expr` for which `f` has a replacement.
#[inline(never)]
fn replace_columns(expr: &mut PlanExpr, f: &mut dyn FnMut(usize) -> Option<PlanExpr>) {
    if let PlanExpr::Column { index, .. } = expr {
        if let Some(replacement) = f(*index) {
            *expr = replacement;
        }
        return;
    }
    for operand in operands_mut(expr) {
        replace_columns(operand, f);
    }
}
