//! Statements that change rows in place. Their plan reads the columns that
//! say where the rows are ([`TableProvider::with_row_ids`]), and the target's
//! connector does the rest. Tables that do not have such columns are written
//! as a whole instead.

use std::sync::Arc;

use arneb_catalog::{TablePrivilege, TableProvider};
use arneb_common::error::{CatalogError, PlanError};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_sql_parser::{ast, Span};

use super::{PlanningContext, Qualifier, QueryPlanner};
use crate::plan::{LogicalPlan, PlannedWrite, RowChange};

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
        let found = self
            .catalog
            .resolve_table_for(table, TablePrivilege::Update, "update")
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
                message: format!("UPDATE: '{table}' is {kind}"),
                location: None,
            }
        })?;
        self.check_readable(table, &target)?;

        let columns = found.schema();
        for (i, (column, _)) in assignments.iter().enumerate() {
            if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(column)) {
                return Err(PlanError::column_not_found(format!(
                    "{column} (of table {})",
                    table.table
                )));
            }
            let mut before = assignments[..i].iter();
            if before.any(|(c, _)| c.eq_ignore_ascii_case(column)) {
                return Err(PlanError::invalid_expression(format!(
                    "UPDATE of {} sets column {column} twice",
                    table.table
                )));
            }
        }
        let span = Span::empty();
        let qualifier = alias.unwrap_or(&table.table);
        let new_row = columns.into_iter().map(|c| {
            let set = assignments.iter();
            let mut set = set.filter(|(column, _)| c.name.eq_ignore_ascii_case(column));
            let value = match set.next() {
                Some((_, value)) => value.clone(),
                None => ast::Expr::Column {
                    col_ref: ast::ColumnRef::qualified(qualifier, &c.name, span),
                    span,
                },
            };
            ast::SelectItem::ExprWithAlias {
                expr: value,
                alias: c.name,
            }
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
        let Ok(ast::Statement::Query { mut query, .. }) =
            arneb_sql_parser::parse("SELECT * FROM t")
        else {
            unreachable!("the template parses as a query");
        };
        let ast::QueryBody::Select(body) = &mut query.body else {
            unreachable!("the template is a SELECT");
        };
        let span = Span::empty();
        let column = |column: ColumnInfo| {
            ast::SelectItem::UnnamedExpr(ast::Expr::Column {
                col_ref: ast::ColumnRef::qualified(ROW_IDS_QUALIFIER, column.name, span),
                span,
            })
        };
        items.extend(target.row_ids().into_iter().map(column));
        body.projection = items;
        body.from[0].relation = ast::TableFactor::Table {
            name: table.clone(),
            version: Some(Box::new(ast::TableVersion::WithRowIds)),
            alias: alias.map(str::to_owned),
            column_aliases: Vec::new(),
        };
        body.selection = predicate.cloned().map(Box::new);
        self.set_changed_table(Some(target));
        let plan = self.plan_query(&query).await;
        self.set_changed_table(None);
        plan
    }

    fn set_changed_table(&self, target: Option<ChangedTable>) {
        *self.changed_table.lock().unwrap_or_else(|e| e.into_inner()) = target;
    }

    /// The scan of the table that the statement changes, `name`.
    pub(super) fn plan_changed_table(
        &self,
        name: &TableReference,
        alias: Option<&str>,
    ) -> Result<(LogicalPlan, PlanningContext), PlanError> {
        let target = self.changed_table.lock();
        let target = target.unwrap_or_else(|e| e.into_inner()).clone();
        let target = target.ok_or_else(|| PlanError::TableNotFound(name.to_string()))?;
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
