//! Statements that change rows in place. Their plan reads the columns that
//! say where the rows are ([`TableProvider::with_row_ids`]), and the target's
//! connector does the rest. Tables that do not have such columns are written
//! as a whole instead.

use std::collections::HashSet;
use std::sync::Arc;

use arneb_catalog::{TablePrivilege, TableProvider};
use arneb_common::error::{CatalogError, PlanError};
use arneb_common::types::{ColumnInfo, ScalarValue, TableReference};
use arneb_sql_parser::{ast, Span};

use super::{PlanningContext, Qualifier, QueryPlanner};
use crate::plan::{LogicalPlan, MergeActions, PlanExpr, PlannedWrite, RowChange};

/// Qualifies the columns of the row IDs, which no query can write.
const ROW_IDS_QUALIFIER: &str = "\u{0}row_ids";

/// The table a statement changes, while its rows are planned.
#[derive(Debug, Clone)]
pub(super) struct ChangedTable {
    /// With the row IDs.
    provider: Arc<dyn TableProvider>,
    /// How many columns come before them.
    columns: usize,
}

/// What [`TableVersion::WithRowIds`](ast::TableVersion::WithRowIds) stands
/// for in the query that is being planned.
pub(super) enum Changed {
    /// The scan of the table.
    Table(ChangedTable),
    /// Rows planned already, and how expressions name their columns.
    Rows(Box<(LogicalPlan, PlanningContext)>),
}

impl ChangedTable {
    /// `None` for a table whose rows have no IDs.
    fn of(table: &Arc<dyn TableProvider>) -> Option<Self> {
        Some(Self {
            provider: table.with_row_ids()?,
            columns: table.schema().len(),
        })
    }

    fn row_ids(&self) -> Vec<ColumnInfo> {
        self.provider.schema().split_off(self.columns)
    }
}

fn with_row_ids(table: &TableReference, alias: Option<&str>) -> ast::TableFactor {
    ast::TableFactor::Table {
        name: table.clone(),
        version: Some(Box::new(ast::TableVersion::WithRowIds)),
        alias: alias.map(str::to_owned),
        column_aliases: Vec::new(),
    }
}

/// A column with the qualifier that no query can write.
fn own_column(name: &str) -> ast::Expr {
    let span = Span::empty();
    ast::Expr::Column {
        col_ref: ast::ColumnRef::qualified(ROW_IDS_QUALIFIER, name, span),
        span,
    }
}

fn number(n: i64) -> ast::Expr {
    ast::Expr::Literal {
        value: ScalarValue::Int64(n),
        span: Span::empty(),
    }
}

fn null() -> ast::Expr {
    ast::Expr::Literal {
        value: ScalarValue::Null,
        span: Span::empty(),
    }
}

/// What `column` of a row becomes, a row of the table `qualifier`.
fn new_value(set: &[(String, ast::Expr)], qualifier: &str, column: &str) -> ast::Expr {
    let span = Span::empty();
    let mut set = set.iter().filter(|(c, _)| c.eq_ignore_ascii_case(column));
    match set.next() {
        Some((_, value)) => value.clone(),
        None => ast::Expr::Column {
            col_ref: ast::ColumnRef::qualified(qualifier, column, span),
            span,
        },
    }
}

/// Fails unless the table has each of the columns that `statement` writes,
/// and none is there twice.
fn check_columns<'a>(
    table: &TableReference,
    columns: &[ColumnInfo],
    written: impl Iterator<Item = &'a String>,
    statement: &str,
) -> Result<(), PlanError> {
    let mut seen = HashSet::new();
    for column in written {
        if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(column)) {
            return Err(PlanError::column_not_found(format!(
                "{column} (of table {})",
                table.table
            )));
        }
        if !seen.insert(column.to_ascii_lowercase()) {
            return Err(PlanError::invalid_expression(format!(
                "{statement} of {} sets column {column} twice",
                table.table
            )));
        }
    }
    Ok(())
}

impl QueryPlanner<'_> {
    /// `DELETE FROM table [WHERE predicate]` on a table whose rows have IDs,
    /// `None` for any other. That includes one that cannot be resolved:
    /// running the statement says why.
    pub(super) async fn plan_row_deletes(
        &self,
        table: &TableReference,
        predicate: Option<&ast::Expr>,
    ) -> Result<Option<LogicalPlan>, PlanError> {
        let Some(target) = self.changed_table(table, TablePrivilege::Delete).await else {
            return Ok(None);
        };
        if predicate.is_some() {
            self.check_readable(table, &target)?;
        }
        let properties = target.provider.properties();
        let source = self
            .rows_to_change(table, None, target, Vec::new(), predicate)
            .await?;
        Ok(Some(LogicalPlan::InsertInto {
            table: table.clone(),
            planned: PlannedWrite {
                change: RowChange::Delete,
                properties,
            },
            source: Box::new(source),
        }))
    }

    async fn changed_table(
        &self,
        table: &TableReference,
        privilege: TablePrivilege,
    ) -> Option<ChangedTable> {
        let found = self.catalog.resolve_table_for(table, privilege, "change");
        ChangedTable::of(&found.await.ok()?)
    }

    /// `UPDATE table SET column = value, ... [WHERE predicate]`: the new rows,
    /// each followed by the ID of the one it replaces.
    pub(super) async fn plan_update(
        &self,
        table: &TableReference,
        alias: Option<&str>,
        assignments: &[(String, ast::Expr)],
        predicate: Option<&ast::Expr>,
    ) -> Result<LogicalPlan, PlanError> {
        let (target, columns) = self
            .table_to_change(table, TablePrivilege::Update, "UPDATE")
            .await?;
        let set = assignments.iter().map(|(column, _)| column);
        check_columns(table, &columns, set, "UPDATE")?;
        let qualifier = alias.unwrap_or(&table.table);
        let new_row = columns.into_iter().map(|c| ast::SelectItem::ExprWithAlias {
            expr: new_value(assignments, qualifier, &c.name),
            alias: c.name,
        });
        let new_row = new_row.collect();
        let properties = target.provider.properties();
        let source = self
            .rows_to_change(table, alias, target, new_row, predicate)
            .await?;
        Ok(LogicalPlan::InsertInto {
            table: table.clone(),
            planned: PlannedWrite {
                change: RowChange::Update,
                properties,
            },
            source: Box::new(source),
        })
    }

    /// The table that `statement` changes and reads, and its columns.
    async fn table_to_change(
        &self,
        table: &TableReference,
        privilege: TablePrivilege,
        statement: &str,
    ) -> Result<(ChangedTable, Vec<ColumnInfo>), PlanError> {
        let verb = match statement {
            "MERGE" => "merge into",
            _ => "update",
        };
        let found = self
            .catalog
            .resolve_table_for(table, privilege, verb)
            .await
            .map_err(|e| match e {
                CatalogError::AccessDenied(denial) => PlanError::AccessDenied(denial),
                CatalogError::Unavailable(why) => PlanError::SourceUnavailable(why),
                CatalogError::TableUnreadable(why) => PlanError::TableUnreadable(why),
                _ => PlanError::TableNotFound(table.to_string()),
            })?;
        let target = ChangedTable::of(&found).ok_or_else(|| {
            let kind = if found.view().is_some() {
                "a view"
            } else {
                "no Iceberg table"
            };
            PlanError::UnsupportedExpression {
                message: format!("{statement}: '{table}' is {kind}"),
                location: None,
            }
        })?;
        self.check_readable(table, &target)?;
        Ok((target, found.schema()))
    }

    /// `MERGE INTO table USING source ON condition WHEN ...`. Planned in
    /// three steps, so that each condition is evaluated once for a row, and a
    /// value only for the rows whose clause it is in: the rows of the source
    /// with what they match, the clause that applies to each, and the rows
    /// that [`RowChange::Merge`] describes.
    pub(super) async fn plan_merge(&self, merge: &ast::Merge) -> Result<LogicalPlan, PlanError> {
        use ast::MergeAction;
        let table = &merge.table;
        let has = |is: fn(&MergeAction) -> bool| merge.clauses.iter().any(|c| is(&c.action));
        let actions = MergeActions {
            inserts: has(|a| matches!(a, MergeAction::Insert { .. })),
            updates: has(|a| matches!(a, MergeAction::Update(_))),
            deletes: has(|a| matches!(a, MergeAction::Delete)),
        };
        // The others are checked with those of every write.
        let privilege = match actions {
            MergeActions { updates: true, .. } => TablePrivilege::Update,
            MergeActions { deletes: true, .. } => TablePrivilege::Delete,
            _ => TablePrivilege::Insert,
        };
        let (target, columns) = self.table_to_change(table, privilege, "MERGE").await?;
        let properties = target.provider.properties();
        for clause in &merge.clauses {
            let names: Vec<&String> = match &clause.action {
                MergeAction::Insert {
                    columns: into,
                    values,
                } => {
                    let expected = match into.len() {
                        0 => columns.len(),
                        n => n,
                    };
                    if values.len() != expected {
                        return Err(PlanError::invalid_expression(format!(
                            "MERGE into {}: INSERT has {} values for {expected} columns",
                            table.table,
                            values.len(),
                        )));
                    }
                    into.iter().collect()
                }
                MergeAction::Update(set) => set.iter().map(|(column, _)| column).collect(),
                MergeAction::Delete => Vec::new(),
            };
            check_columns(table, &columns, names.into_iter(), "MERGE")?;
        }

        // The rows. Those of the source that match nothing are of use only to
        // an INSERT.
        let from = ast::TableWithJoins {
            relation: merge.source.clone(),
            joins: vec![ast::Join {
                relation: with_row_ids(table, merge.alias.as_deref()),
                join_type: match actions.inserts {
                    true => ast::JoinType::Left,
                    false => ast::JoinType::Inner,
                },
                condition: ast::JoinCondition::On(merge.on.clone()),
            }],
        };
        let target_width = columns.len() + target.row_ids().len();
        self.set_changed(Some(Changed::Table(target)));
        let joined = self.plan_table_with_joins(&from).await;
        self.set_changed(None);
        let (joined, scope) = joined?;
        let source_width = scope.columns.len() - target_width;
        let row_id = source_width + columns.len();

        // An INSERT has no row of the target to refer to, and must not
        // silently read NULL.
        if let (true, LogicalPlan::Join { left, .. }) = (actions.inserts, &joined) {
            let source_scope = scope.first_columns(source_width);
            let inserts = merge.clauses.iter().filter(|c| !c.matched);
            let items = inserts.flat_map(|c| {
                let values = match &c.action {
                    MergeAction::Insert { values, .. } => values.as_slice(),
                    _ => &[],
                };
                values.iter().chain(&c.condition)
            });
            let items = items.cloned().map(ast::SelectItem::UnnamedExpr);
            self.plan_over((**left).clone(), source_scope, items.collect(), None)
                .await?;
        }

        // The number of the clause that applies, after all columns. Those get
        // names by which the query can list them.
        let width = scope.columns.len();
        let own_name = |i: usize| format!("\u{0}{i}");
        let (mut items, mut renamed) = (Vec::new(), PlanningContext::new());
        let mut exprs = Vec::new();
        let schema = joined.schema();
        for (i, column) in schema.iter().enumerate() {
            let own = ColumnInfo {
                name: own_name(i),
                ..column.clone()
            };
            exprs.push(PlanExpr::Column {
                index: i,
                name: column.name.clone(),
                span: None,
            });
            items.push(ast::SelectItem::UnnamedExpr(own_column(&own.name)));
            renamed.add_table_columns(Some(ROW_IDS_QUALIFIER.into()), &[own]);
        }
        let mut twice = scope.first_columns(width);
        twice.append(renamed);
        let doubled = LogicalPlan::Projection {
            input: Box::new(joined),
            exprs: [exprs.clone(), exprs].concat(),
            schema: twice.columns.iter().map(|(_, c)| c.clone()).collect(),
        };
        let span = Span::empty();
        let matched = ast::Expr::IsNotNull {
            expr: Box::new(own_column(&own_name(row_id))),
            span,
        };
        let applies = merge.clauses.iter().map(|clause| {
            let is = match clause.matched {
                true => matched.clone(),
                false => ast::Expr::UnaryOp {
                    op: ast::UnaryOp::Not,
                    expr: Box::new(matched.clone()),
                    span,
                },
            };
            match &clause.condition {
                None => is,
                Some(condition) => ast::Expr::BinaryOp {
                    left: Box::new(is),
                    op: ast::BinaryOp::And,
                    right: Box::new(condition.clone()),
                    span,
                },
            }
        });
        let numbers: Vec<ast::Expr> = (1..=merge.clauses.len() as i64).map(number).collect();
        let clause = ast::Expr::Case {
            operand: None,
            conditions: applies.collect(),
            results: numbers.clone(),
            else_result: None,
            span,
        };
        items.push(ast::SelectItem::ExprWithAlias {
            expr: clause,
            alias: own_name(width),
        });
        let numbered = self.plan_over(doubled, twice, items, None).await?;

        // What is written.
        let clause = own_column(&own_name(width));
        let per_clause = |result: &dyn Fn(&MergeAction) -> ast::Expr| ast::Expr::Case {
            operand: Some(Box::new(clause.clone())),
            conditions: numbers.clone(),
            results: merge.clauses.iter().map(|c| result(&c.action)).collect(),
            else_result: None,
            span,
        };
        let qualifier = merge.alias.as_deref().unwrap_or(&table.table);
        let mut items = Vec::with_capacity(target_width + 1);
        for (at, column) in columns.iter().enumerate() {
            let value = |action: &MergeAction| {
                let value = match action {
                    MergeAction::Insert { columns, values } => {
                        let into = |c: &String| c.eq_ignore_ascii_case(&column.name);
                        let at = match columns.is_empty() {
                            true => Some(at),
                            false => columns.iter().position(into),
                        };
                        at.map_or_else(null, |at| values[at].clone())
                    }
                    MergeAction::Update(set) => new_value(set, qualifier, &column.name),
                    MergeAction::Delete => null(),
                };
                // The values of a CASE need one type, those of the clauses
                // only have to fit the column.
                ast::Expr::Cast {
                    expr: Box::new(value),
                    data_type: column.data_type.clone(),
                    length: None,
                    span,
                }
            };
            items.push(ast::SelectItem::ExprWithAlias {
                expr: per_clause(&value),
                alias: column.name.clone(),
            });
        }
        let ids = (row_id..width).map(|i| own_column(&scope.columns[i].1.name));
        items.extend(ids.map(ast::SelectItem::UnnamedExpr));
        let kept = |action: &MergeAction| ast::Expr::Literal {
            value: ScalarValue::Boolean(!matches!(action, MergeAction::Delete)),
            span,
        };
        items.push(ast::SelectItem::ExprWithAlias {
            expr: per_clause(&kept),
            alias: "written".to_owned(),
        });
        let mut last = scope;
        let number = numbered.schema().pop().into_iter().map(|c| ColumnInfo {
            name: own_name(width),
            ..c
        });
        last.add_table_columns(Some(ROW_IDS_QUALIFIER.into()), &number.collect::<Vec<_>>());
        let any = ast::Expr::IsNotNull {
            expr: Box::new(clause.clone()),
            span,
        };
        let source = self.plan_over(numbered, last, items, Some(&any)).await?;
        Ok(LogicalPlan::InsertInto {
            table: table.clone(),
            planned: PlannedWrite {
                change: RowChange::Merge(actions),
                properties,
            },
            source: Box::new(source),
        })
    }

    /// Fails unless the session may read the table, whose rows a condition
    /// can tell about.
    fn check_readable(
        &self,
        table: &TableReference,
        target: &ChangedTable,
    ) -> Result<(), PlanError> {
        let check = |table: &TableReference| {
            let select = TablePrivilege::Select;
            self.catalog
                .check_table_privilege(table, select, "select from table")
        };
        check(table).map_err(|e| match e {
            CatalogError::AccessDenied(why) => PlanError::AccessDenied(why),
            other => PlanError::TableNotFound(other.to_string()),
        })?;
        let Some((schema, name)) = target.provider.canonical_name() else {
            return Ok(());
        };
        let stored = TableReference {
            catalog: table.catalog.clone(),
            schema: Some(schema),
            table: name,
        };
        // The stored name must not be revealed.
        check(&stored).map_err(|_| PlanError::TableNotFound(table.to_string()))
    }

    /// `items` and the row ID for each row of `target` for which `predicate`
    /// is true.
    async fn rows_to_change(
        &self,
        table: &TableReference,
        alias: Option<&str>,
        target: ChangedTable,
        mut items: Vec<ast::SelectItem>,
        predicate: Option<&ast::Expr>,
    ) -> Result<LogicalPlan, PlanError> {
        let ids = target.row_ids().into_iter();
        items.extend(ids.map(|c| ast::SelectItem::UnnamedExpr(own_column(&c.name))));
        let from = with_row_ids(table, alias);
        self.plan_changed(Changed::Table(target), from, items, predicate)
            .await
    }

    /// `items` for each row of `rows`, whose columns are named by `scope`, for
    /// which `predicate` is true.
    async fn plan_over(
        &self,
        rows: LogicalPlan,
        scope: PlanningContext,
        items: Vec<ast::SelectItem>,
        predicate: Option<&ast::Expr>,
    ) -> Result<LogicalPlan, PlanError> {
        let name = TableReference {
            catalog: None,
            schema: None,
            table: ROW_IDS_QUALIFIER.to_owned(),
        };
        let changed = Changed::Rows(Box::new((rows, scope)));
        self.plan_changed(changed, with_row_ids(&name, None), items, predicate)
            .await
    }

    async fn plan_changed(
        &self,
        changed: Changed,
        from: ast::TableFactor,
        items: Vec<ast::SelectItem>,
        predicate: Option<&ast::Expr>,
    ) -> Result<LogicalPlan, PlanError> {
        let Ok(ast::Statement::Query { mut query, .. }) =
            arneb_sql_parser::parse("SELECT * FROM t")
        else {
            unreachable!("the template parses as a query");
        };
        let ast::QueryBody::Select(body) = &mut query.body else {
            unreachable!("the template is a SELECT");
        };
        body.projection = items;
        body.from[0].relation = from;
        body.selection = predicate.cloned().map(Box::new);
        self.set_changed(Some(changed));
        let plan = self.plan_query(&query).await;
        self.set_changed(None);
        plan
    }

    fn set_changed(&self, changed: Option<Changed>) {
        *self.changed_table.lock().unwrap_or_else(|e| e.into_inner()) = changed;
    }

    /// The scan of the table that the statement changes, `name`.
    pub(super) fn plan_changed_table(
        &self,
        name: &TableReference,
        alias: Option<&str>,
    ) -> Result<(LogicalPlan, PlanningContext), PlanError> {
        let changed = self.changed_table.lock();
        let changed = changed.unwrap_or_else(|e| e.into_inner()).take();
        let target = match changed {
            Some(Changed::Table(target)) => target,
            Some(Changed::Rows(rows)) => return Ok(*rows),
            None => return Err(PlanError::TableNotFound(name.to_string())),
        };
        let schema = target.provider.schema();
        let qualifier = match alias {
            Some(alias) => Qualifier::from(alias),
            None => self.table_qualifier(name),
        };
        let mut ctx = PlanningContext::new();
        ctx.add_table_columns(Some(qualifier), &schema[..target.columns]);
        ctx.add_table_columns(Some(ROW_IDS_QUALIFIER.into()), &schema[target.columns..]);
        let plan = LogicalPlan::TableScan {
            table: self.catalog.qualify_table_reference(name),
            schema,
            alias: alias.map(str::to_string),
            properties: target.provider.properties(),
            dynamic_filters_consumed: Vec::new(),
        };
        Ok((plan, ctx))
    }
}
