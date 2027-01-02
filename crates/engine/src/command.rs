//! DDL and DML: `CREATE TABLE [AS SELECT]`, `DROP TABLE`, `CREATE VIEW`,
//! `DROP VIEW`, `INSERT INTO` and `DELETE FROM`, run against the target
//! catalog's connector through its [`DDLProvider`], or for an `INSERT` into
//! or a `DELETE`, `UPDATE` or `MERGE` of a table of an external catalog through its
//! `TableWriteProvider` ([`write_table`](crate::write_table)). A source query (`INSERT ... SELECT`,
//! CTAS) runs through the same pipeline as any query.
//!
//! The result is a [`CommandExec`]: pgwire answers it with a command tag
//! (`CREATE TABLE`, `INSERT 0 3`, ...); other entry points see its rows
//! (`rows`, the affected row count, for DML; nothing for DDL).

use std::collections::HashMap;
use std::sync::Arc;

use arneb_catalog::{CatalogManager, TablePrivilege, TableProvider};
use arneb_common::error::{
    ArnebError, CatalogError, ConnectorError, DataErrorKind, ExecutionError, PlanError,
};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::{ConnectorRegistry, DDLProvider, TableWriteProvider};
use arneb_execution::ExecutionPlan;
use arneb_planner::{Analyzer, AnalyzerContext, LogicalPlan, PlannedWrite, RowChange};
use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;

use crate::pipeline::{execute_logical_plan, DistributedExecutor};

/// Whether `plan` is DDL or DML, which [`execute`] runs.
pub(crate) fn is_command(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::InsertInto { .. }
            | LogicalPlan::DeleteFrom { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. }
    )
}

/// What a DDL or DML statement did. Its [`ExecutionPlan::schema`] is
/// `rows BIGINT` for DML (one row: the affected count) and empty for DDL,
/// so a caller that only reads results still sees the count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandExec {
    /// The statement, as PostgreSQL's command tag names it: `CREATE TABLE`,
    /// `DROP TABLE`, `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `SELECT` (for CTAS) or `COPY`.
    pub tag: &'static str,
    /// The rows inserted, deleted or copied; `None` for DDL.
    pub rows: Option<u64>,
}

impl CommandExec {
    /// The command a statement's result plan reports, when it ran DDL or
    /// DML.
    pub fn of(plan: &Arc<dyn ExecutionPlan>) -> Option<&CommandExec> {
        let plan: &dyn std::any::Any = plan.as_ref();
        plan.downcast_ref::<CommandExec>()
    }

    /// The batches a statement with this outcome returns.
    fn batches(&self) -> Vec<RecordBatch> {
        match self.rows {
            Some(rows) => vec![RecordBatch::try_new(
                arneb_execution::column_info_to_arrow_schema(&self.schema()),
                vec![Arc::new(Int64Array::from(vec![rows as i64])) as ArrayRef],
            )
            .expect("one BIGINT column")],
            None => Vec::new(),
        }
    }
}

#[async_trait]
impl ExecutionPlan for CommandExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        match self.rows {
            Some(_) => vec![ColumnInfo {
                name: "rows".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }],
            None => Vec::new(),
        }
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        Ok(stream_from_batches(
            arneb_execution::column_info_to_arrow_schema(&self.schema()),
            self.batches(),
        ))
    }

    fn display_name(&self) -> &str {
        "CommandExec"
    }
}

type Outcome = Result<(Arc<dyn ExecutionPlan>, Vec<RecordBatch>), ArnebError>;

pub(crate) fn done(tag: &'static str, rows: Option<u64>) -> Outcome {
    let command = CommandExec { tag, rows };
    let batches = command.batches();
    Ok((Arc::new(command), batches))
}

/// Run a DDL or DML plan ([`is_command`]). DDL, whether it succeeds or
/// not, moves [`CatalogManager::metadata_generation`], so caches of what
/// the catalogs list (the pgwire `pg_catalog` tables) see the change.
pub(crate) async fn execute(
    plan: LogicalPlan,
    analyzer_ctx: &AnalyzerContext,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
) -> Outcome {
    let ddl = matches!(
        plan,
        LogicalPlan::CreateTable { .. }
            | LogicalPlan::DropTable { .. }
            | LogicalPlan::CreateTableAsSelect { .. }
            | LogicalPlan::CreateView { .. }
            | LogicalPlan::DropView { .. }
    );
    let outcome = run(
        plan,
        analyzer_ctx,
        catalogs,
        connectors,
        distributed_executor,
        memory_pool,
    )
    .await;
    if ddl {
        catalogs.note_metadata_change();
    }
    outcome
}

async fn run(
    plan: LogicalPlan,
    analyzer_ctx: &AnalyzerContext,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
) -> Outcome {
    let run_source = |source: LogicalPlan| {
        execute_logical_plan(
            source,
            analyzer_ctx,
            catalogs,
            connectors,
            distributed_executor,
            memory_pool,
            None,
        )
    };
    match plan {
        LogicalPlan::CreateTable {
            name,
            schema,
            if_not_exists,
        } => {
            if let Some((provider, table)) = write_provider(&name, catalogs, connectors) {
                match crate::write_table::create(provider, &table, &schema).await {
                    Err(ArnebError::Connector(ConnectorError::TableAlreadyExists(_)))
                        if if_not_exists => {}
                    result => result?,
                }
                return done("CREATE TABLE", None);
            }
            let (provider, table) = writable(&name, catalogs, connectors, "CREATE TABLE")?;
            match provider.create_table(&table, &schema) {
                Err(ConnectorError::TableAlreadyExists(_)) if if_not_exists => {}
                result => result?,
            }
            done("CREATE TABLE", None)
        }
        LogicalPlan::DropTable { name, if_exists } => {
            let dropped = match write_provider(&name, catalogs, connectors) {
                Some((provider, table)) => provider.drop_table(&table).await,
                None => {
                    let (provider, table) = writable(&name, catalogs, connectors, "DROP TABLE")?;
                    provider.drop_table(&table)
                }
            };
            match dropped {
                Err(ConnectorError::TableNotFound(_)) if if_exists => {}
                result => result?,
            }
            done("DROP TABLE", None)
        }
        LogicalPlan::CreateTableAsSelect { name, source } => {
            // As in PostgreSQL, a created table's columns all take NULL,
            // whatever the query's column nullability.
            let schema: Vec<ColumnInfo> = source
                .schema()
                .into_iter()
                .map(|column| ColumnInfo {
                    nullable: true,
                    ..column
                })
                .collect();
            if let Some((provider, table)) = write_provider(&name, catalogs, connectors) {
                let handle = provider
                    .begin_create(crate::statement_query_id(), &table, &schema)
                    .await?;
                let rows = Box::pin(crate::write_table::write(
                    provider,
                    handle,
                    true,
                    &name,
                    *source,
                    analyzer_ctx,
                    catalogs,
                    connectors,
                    distributed_executor,
                    memory_pool,
                ))
                .await?;
                return done("SELECT", Some(rows));
            }
            let (provider, table) = writable(&name, catalogs, connectors, "CREATE TABLE AS")?;
            let (_, batches) = Box::pin(run_source(*source)).await?;
            let batches = batches
                .into_iter()
                .map(|batch| conform(batch, &schema, &name))
                .collect::<Result<Vec<_>, _>>()?;
            // One change: a table that persists is never seen without its
            // rows, even after a crash.
            let rows = provider.create_table_with_rows(&table, &schema, batches)?;
            // PostgreSQL tags CREATE TABLE AS with the rows it selected.
            done("SELECT", Some(rows))
        }
        LogicalPlan::InsertInto {
            table: name,
            planned,
            source,
        } if planned.change != RowChange::Insert => {
            let statement = match planned.change {
                RowChange::Update => "UPDATE",
                RowChange::Merge(_) => "MERGE",
                _ => "DELETE",
            };
            let Some((provider, table)) = write_provider(&name, catalogs, connectors) else {
                // Says why the catalog takes no writes.
                writable(&name, catalogs, connectors, statement)?;
                let catalog = name.catalog.as_deref().unwrap_or_default();
                return Err(read_only(catalog, statement));
            };
            let (id, planned) = (crate::statement_query_id(), &planned.properties);
            let handle = match statement {
                "UPDATE" => provider.begin_update(id, &table, planned).await?,
                "MERGE" => provider.begin_merge(id, &table, planned).await?,
                _ => provider.begin_delete(id, &table, planned).await?,
            };
            let rows = Box::pin(crate::write_table::write(
                provider,
                handle,
                false,
                &name,
                *source,
                analyzer_ctx,
                catalogs,
                connectors,
                distributed_executor,
                memory_pool,
            ))
            .await?;
            done(statement, Some(rows))
        }
        LogicalPlan::InsertInto {
            table: name,
            planned:
                PlannedWrite {
                    properties: planned,
                    ..
                },
            source,
        } => {
            if let Some((provider, table)) = write_provider(&name, catalogs, connectors) {
                let target = insert_target(&name, catalogs).await?;
                let planned = match planned.is_empty() {
                    true => target.properties(),
                    false => planned,
                };
                let handle = provider
                    .begin_insert(crate::statement_query_id(), &table, &planned)
                    .await?;
                let rows = Box::pin(crate::write_table::write(
                    provider,
                    handle,
                    false,
                    &name,
                    *source,
                    analyzer_ctx,
                    catalogs,
                    connectors,
                    distributed_executor,
                    memory_pool,
                ))
                .await?;
                return done("INSERT", Some(rows));
            }
            let (provider, table) = writable(&name, catalogs, connectors, "INSERT")?;
            let target = insert_target(&name, catalogs).await?;
            let target = target.schema();
            let (_, batches) = Box::pin(run_source(*source)).await?;
            let batches = batches
                .into_iter()
                .map(|batch| conform(batch, &target, &name))
                .collect::<Result<Vec<_>, _>>()?;
            let rows = provider.insert_into(&table, batches)?;
            done("INSERT", Some(rows))
        }
        LogicalPlan::DeleteFrom {
            table: name, keep, ..
        } => {
            let (provider, table) = writable(&name, catalogs, connectors, "DELETE")?;
            // Before the rows that stay are read, through the view.
            let target = catalogs
                .resolve_table_for(&name, TablePrivilege::Delete, "delete from")
                .await;
            if target.is_ok_and(|target| target.view().is_some()) {
                return Err(arneb_connectors::relation_errors::is_a_view(&name).into());
            }
            let rows = match keep {
                None => provider.delete_from(&table, None)?,
                Some(keep) => {
                    // The planner left the kept-rows query unanalyzed (it
                    // sits outside the plan tree the passes walk).
                    let mut ctx = AnalyzerContext::new();
                    ctx.catalog_stats = analyzer_ctx.catalog_stats.clone();
                    ctx.dialect = analyzer_ctx.dialect;
                    // The files (or other snapshot) of the table the kept
                    // rows are read from, as planned: the provider checks at
                    // commit that no other write changed the table since.
                    let read = scanned_properties(&keep, &table);
                    let keep = Analyzer::default_pipeline().run(*keep, &mut ctx)?;
                    // Read the rows that stay, then replace the table's rows
                    // with them in one change.
                    let (_, kept) = Box::pin(execute_logical_plan(
                        keep,
                        &ctx,
                        catalogs,
                        connectors,
                        distributed_executor,
                        memory_pool,
                        None,
                    ))
                    .await?;
                    provider.replace_rows(&table, &read, kept)?
                }
            };
            done("DELETE", Some(rows))
        }
        // Planning the query checked it; it runs when the view is read.
        LogicalPlan::CreateView { name, view, .. } => {
            let (provider, name) = writable(&name, catalogs, connectors, "CREATE VIEW")?;
            provider.create_view(&name, view.definition, view.or_replace)?;
            done("CREATE VIEW", None)
        }
        LogicalPlan::DropView { name, if_exists } => {
            let (provider, name) = writable(&name, catalogs, connectors, "DROP VIEW")?;
            match provider.drop_view(&name) {
                Err(ConnectorError::TableNotFound(_)) if if_exists => {}
                result => result?,
            }
            done("DROP VIEW", None)
        }
        _ => Err(ExecutionError::InvalidOperation("not a DDL or DML statement".to_string()).into()),
    }
}

/// The table an `INSERT` names, which cannot be a view.
async fn insert_target(
    name: &TableReference,
    catalogs: &CatalogManager,
) -> Result<Arc<dyn TableProvider>, ArnebError> {
    let target = catalogs
        .resolve_table_for(name, TablePrivilege::Insert, "insert into")
        .await
        .map_err(|e| match e {
            CatalogError::AccessDenied(denial) => PlanError::AccessDenied(denial),
            CatalogError::Unavailable(why) => PlanError::SourceUnavailable(why),
            CatalogError::TableUnreadable(why) => PlanError::TableUnreadable(why),
            _ => PlanError::TableNotFound(name.to_string()),
        })?;
    if target.view().is_some() {
        return Err(arneb_connectors::relation_errors::is_a_view(name).into());
    }
    Ok(target)
}

/// The planned properties of the scan of `table` under the unanalyzed
/// kept-rows query of a `DELETE` (`SELECT * FROM table WHERE ...`: a
/// projection over a filter over the scan); empty when there is none.
fn scanned_properties(plan: &LogicalPlan, table: &TableReference) -> HashMap<String, String> {
    match plan {
        LogicalPlan::TableScan {
            table: scanned,
            properties,
            ..
        } if scanned.table == table.table => properties.clone(),
        LogicalPlan::Projection { input, .. } | LogicalPlan::Filter { input, .. } => {
            scanned_properties(input, table)
        }
        _ => HashMap::new(),
    }
}

/// `name` with the catalog and schema it resolves to filled in.
fn qualified(name: &TableReference, catalogs: &CatalogManager) -> TableReference {
    TableReference {
        catalog: Some(
            name.catalog
                .clone()
                .unwrap_or_else(|| catalogs.default_catalog().to_string()),
        ),
        schema: Some(
            name.schema
                .clone()
                .unwrap_or_else(|| catalogs.default_schema().to_string()),
        ),
        table: name.table.clone(),
    }
}

/// The DDL provider of the catalog `name` is in, and `name` with its
/// catalog and schema filled in. Fails when that catalog cannot be written.
fn writable(
    name: &TableReference,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
    statement: &str,
) -> Result<(Arc<dyn DDLProvider>, TableReference), ArnebError> {
    let name = catalogs.qualify_table_reference(&qualified(name, catalogs));
    let catalog = name.catalog.clone().unwrap_or_default();
    let factory = connectors.get(&catalog);
    if factory
        .as_ref()
        .is_some_and(|f| f.write_provider().is_some())
    {
        return Err(ConnectorError::UnsupportedOperation(format!(
            "{statement}: catalog {catalog} takes only INSERT, DELETE, UPDATE and MERGE \
             of Iceberg tables, and unless it is a Hive catalog CREATE TABLE [AS] and DROP TABLE"
        ))
        .into());
    }
    factory
        .and_then(|factory| factory.ddl_provider())
        .map(|provider| (provider, name))
        .ok_or_else(|| read_only(&catalog, statement))
}

fn read_only(catalog: &str, statement: &str) -> ArnebError {
    ExecutionError::InvalidOperation(format!(
        "{statement}: catalog {catalog} is read-only (the memory catalog \
         takes writes, and an Iceberg REST or Hive catalog with writes_enabled)"
    ))
    .into()
}

/// The two-phase write provider of the catalog `name` is in, if it has one,
/// and `name` with its catalog and schema filled in.
fn write_provider(
    name: &TableReference,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
) -> Option<(Arc<dyn TableWriteProvider>, TableReference)> {
    let name = catalogs.qualify_table_reference(&qualified(name, catalogs));
    let factory = connectors.get(name.catalog.as_deref()?)?;
    Some((factory.write_provider()?, name))
}

/// `batch` with its columns cast to `target`'s types, as `CAST` does it, and
/// named as its columns, after checking the column count. A value the
/// column's type cannot hold, or a NULL in a `NOT NULL` column, is a data
/// error. The length of a VARCHAR(n) or CHAR(n) column is not enforced.
pub(crate) fn conform(
    batch: RecordBatch,
    target: &[ColumnInfo],
    name: &TableReference,
) -> Result<RecordBatch, ArnebError> {
    if batch.num_columns() != target.len() {
        // PostgreSQL: "INSERT has more expressions than target columns"
        // (42601).
        return Err(PlanError::invalid_expression(format!(
            "INSERT into {}: the source has {} columns, the table has {}",
            name.table,
            batch.num_columns(),
            target.len()
        ))
        .into());
    }
    let schema = arneb_execution::column_info_to_arrow_schema(target);
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .zip(target)
        .map(|((column, field), info)| {
            let column = if column.data_type() == field.data_type() {
                column.clone()
            } else {
                arneb_execution::cast_array(column, &info.data_type).map_err(|e| {
                    let (from, to) = (column.data_type(), field.data_type());
                    let (kind, why) = match e {
                        ExecutionError::ArrowError(e) => {
                            (DataErrorKind::of_cast_error(from, to, &e), e.to_string())
                        }
                        e => (DataErrorKind::of_cast(from, to), e.to_string()),
                    };
                    ExecutionError::Data {
                        kind,
                        message: format!(
                            "INSERT into {}: column {} is {to}: cannot store {from} in it: {why}",
                            name.table,
                            field.name(),
                        ),
                    }
                })?
            };
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(ExecutionError::Data {
                    kind: DataErrorKind::NotNullViolation,
                    message: format!(
                        "null value in column \"{}\" of relation \"{}\" violates not-null \
                         constraint",
                        field.name(),
                        name.table
                    ),
                });
            }
            Ok(column)
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema, columns).map_err(|e| {
        ExecutionError::InvalidOperation(format!("INSERT into {}: {e}", name.table)).into()
    })
}
