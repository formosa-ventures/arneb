//! Views: `CREATE VIEW` checks its query and describes what to store, and a
//! view that is read is replaced by the plan of its query.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use arneb_catalog::ViewDefinition;
use arneb_common::error::PlanError;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_sql_parser::ast;

use super::QueryPlanner;
use crate::analyzer::TypeCoercion;
use crate::plan::NewView;
use crate::{Analyzer, AnalyzerContext, LogicalPlan, PlanExpr, SqlDialect};

/// How many views may be read through one another.
const MAX_VIEW_NESTING: usize = 100;

/// The views a statement reads.
#[derive(Default)]
pub(super) struct Views {
    /// The view whose query this planner plans and the ones it was reached
    /// through, outermost first; empty for the statement itself.
    path: Vec<TableReference>,
    /// Every view read so far, at any depth. Shared by the planners of one
    /// statement.
    read: Arc<Mutex<HashSet<TableReference>>>,
}

impl QueryPlanner<'_> {
    /// `name` with its catalog and schema filled in.
    fn full_name(&self, name: &TableReference) -> TableReference {
        TableReference {
            catalog: Some(
                name.catalog
                    .clone()
                    .unwrap_or_else(|| self.catalog.default_catalog().to_string()),
            ),
            schema: Some(
                name.schema
                    .clone()
                    .unwrap_or_else(|| self.catalog.default_schema().to_string()),
            ),
            table: name.table.clone(),
        }
    }

    pub(super) async fn plan_create_view(
        &self,
        name: &TableReference,
        columns: &[String],
        sql: &str,
        query: &ast::Query,
        or_replace: bool,
    ) -> Result<LogicalPlan, PlanError> {
        // A stored query has nothing to bind a parameter to.
        if arneb_sql_parser::dollar_placeholders(sql).is_ok_and(|found| !found.is_empty()) {
            return Err(PlanError::View(format!(
                "view {}: its query cannot take parameters",
                name.table
            )));
        }
        let plan = coerce_types(self.plan_query(query).await?, self.dialect)?;
        // `CREATE OR REPLACE VIEW v AS SELECT ... FROM v`, or through
        // another view that reads `v`.
        let full_name = self.full_name(name);
        let read = self.views.read.lock().unwrap_or_else(|e| e.into_inner());
        if read.contains(&full_name) {
            return Err(PlanError::View(format!(
                "view {} would read itself",
                name.table
            )));
        }
        drop(read);

        let mut view_columns = plan.schema();
        if columns.len() > view_columns.len() {
            return Err(PlanError::View(format!(
                "view {} names {} columns, its query gives {}",
                name.table,
                columns.len(),
                view_columns.len()
            )));
        }
        let query_columns = match columns {
            [] => Vec::new(),
            _ => view_columns.iter().map(|c| c.name.clone()).collect(),
        };
        // As in PostgreSQL, a shorter list names the first columns.
        for (column, name) in view_columns.iter_mut().zip(columns) {
            column.name = name.clone();
        }
        for (i, column) in view_columns.iter().enumerate() {
            let twice = view_columns[..i]
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(&column.name));
            if twice {
                return Err(PlanError::View(format!(
                    "view {} has two columns named {}: give one an alias",
                    name.table, column.name
                )));
            }
        }
        Ok(LogicalPlan::CreateView {
            name: name.clone(),
            view: Box::new(NewView {
                definition: ViewDefinition {
                    sql: sql.to_string(),
                    catalog: self.catalog.default_catalog().to_string(),
                    schema: self.catalog.default_schema().to_string(),
                    dialect: self.dialect,
                    columns: view_columns,
                    query_columns,
                },
                or_replace,
            }),
            plan: Box::new(plan),
        })
    }

    /// The plan of the query of `view`, whose columns are the view's.
    ///
    /// A planner of its own plans it: names in it are looked up where they
    /// were when the view was created, and it does not see the `WITH`
    /// queries around it. The session's user and access rules stay, so
    /// reading a view takes `SELECT` on the tables under it too.
    pub(super) async fn plan_view(
        &self,
        name: &TableReference,
        view: &ViewDefinition,
    ) -> Result<LogicalPlan, PlanError> {
        let full_name = self.full_name(name);
        if self.views.path.contains(&full_name) {
            return Err(PlanError::View(format!("view {full_name} reads itself")));
        }
        if self.views.path.len() >= MAX_VIEW_NESTING {
            return Err(PlanError::View(format!(
                "view {full_name} is read through {MAX_VIEW_NESTING} other views, the most \
                 allowed"
            )));
        }
        self.views
            .read
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(full_name.clone());

        let in_view = |e: PlanError| in_view(&full_name, e);
        let ast::Statement::Query { query, .. } = arneb_sql_parser::parse(&view.sql)
            .map_err(|e| PlanError::View(format!("view {full_name}: {e}")))?
        else {
            return Err(PlanError::View(format!(
                "view {full_name}: its definition is not a query"
            )));
        };
        let catalog = self
            .catalog
            .with_session_defaults(&view.catalog, &view.schema);
        let mut path = self.views.path.clone();
        path.push(full_name.clone());
        let planner = QueryPlanner {
            copied_nodes: Arc::clone(&self.copied_nodes),
            scan_stats: Arc::clone(&self.scan_stats),
            version_stats: Arc::clone(&self.version_stats),
            evaluate_constant: self.evaluate_constant,
            planning_parallelism: self.planning_parallelism,
            distributed: self.distributed,
            dynamic_filters: self.dynamic_filters,
            views: Views {
                path,
                read: Arc::clone(&self.views.read),
            },
            ..QueryPlanner::new(&catalog)
        }
        .with_dialect(view.dialect);
        let plan = planner.plan_query(&query).await.map_err(in_view)?;
        // Counts what views add to the statement: like a `WITH` query, one
        // that reads another twice doubles the plan.
        planner.count_nodes(&plan)?;
        // In the view's dialect, before the statement's own applies.
        let plan = coerce_types(plan, view.dialect).map_err(in_view)?;
        with_view_columns(plan, view).map_err(|change| {
            PlanError::View(format!(
                "view {full_name} is stale: {change} since it was created; run CREATE OR \
                 REPLACE VIEW again"
            ))
        })
    }
}

/// `plan` with the casts its expressions need, which settle the types of
/// its columns.
pub(super) fn coerce_types(
    plan: LogicalPlan,
    dialect: SqlDialect,
) -> Result<LogicalPlan, PlanError> {
    let mut ctx = AnalyzerContext::new();
    ctx.dialect = dialect;
    Analyzer::new(vec![Box::new(TypeCoercion::new())]).run(plan, &mut ctx)
}

/// `plan` with its columns named as those of `view`; `Err` says what differs
/// when the query gives others than when the view was created. A name that
/// changed counts: under `SELECT *` it is another column of the table.
fn with_view_columns(plan: LogicalPlan, view: &ViewDefinition) -> Result<LogicalPlan, String> {
    let columns = &view.columns;
    let schema = plan.schema();
    if schema.len() != columns.len() {
        return Err(format!(
            "its query gives {} columns, not {},",
            schema.len(),
            columns.len()
        ));
    }
    for (i, (now, then)) in schema.iter().zip(columns).enumerate() {
        let name = view.query_columns.get(i).unwrap_or(&then.name);
        if !now.name.eq_ignore_ascii_case(name) {
            return Err(format!("column {name} of its query became {}", now.name));
        }
        if now.data_type != then.data_type {
            return Err(format!(
                "column {name} changed from {} to {}",
                then.data_type, now.data_type
            ));
        }
    }
    if schema.iter().zip(columns).all(|(a, b)| a.name == b.name) {
        return Ok(plan);
    }
    let exprs = schema
        .iter()
        .enumerate()
        .map(|(index, column)| PlanExpr::Column {
            index,
            name: column.name.clone(),
            span: None,
        })
        .collect();
    let schema = schema
        .into_iter()
        .zip(columns)
        .map(|(now, then)| ColumnInfo {
            name: then.name.clone(),
            ..now
        })
        .collect();
    Ok(LogicalPlan::Projection {
        input: Box::new(plan),
        exprs,
        schema,
    })
}

/// An error in the query of the view `name`, saying so. What a client tells
/// apart (a missing table, a denial, an outage) keeps its kind.
fn in_view(name: &TableReference, e: PlanError) -> PlanError {
    match e {
        // Already names the innermost view.
        PlanError::View(_)
        | PlanError::AccessDenied(_)
        | PlanError::SourceUnavailable(_)
        | PlanError::TableUnreadable(_)
        | PlanError::TableVersion(_) => e,
        PlanError::TableNotFound(table) if table.contains(" (read by view ") => {
            PlanError::TableNotFound(table)
        }
        PlanError::TableNotFound(table) => {
            PlanError::TableNotFound(format!("{table} (read by view {name})"))
        }
        e => PlanError::View(format!("view {name}: {e}")),
    }
}
