//! Statement execution for the Trino protocol: control statements are
//! answered here, everything else runs through the same
//! parse → plan → optimize → execute pipeline the pgwire handler uses.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::diagnostic::SourceFile;
use arneb_common::types::{DataType, TableReference};
use arneb_connectors::ConnectorRegistry;
use arrow::array::RecordBatch;

use super::error::TrinoError;
use super::metadata::{self, Cell, TableBuilder};
use super::session::{url_encode, ClientSession};
use super::statements::{bind_placeholders, like_match, parse_control, ControlStatement};
use super::types::{trino_type_of, OutputColumn, TrinoType};
use crate::agent::explain::ScanEstimate;
use crate::handler::{execute_query_capped, BatchSink, DistributedExecutor, RowCap};
use crate::recursion_depth::MAX_RECURSION_DEPTH;

/// The result of one statement, before paging.
#[derive(Debug, Default)]
pub(crate) struct QueryOutput {
    /// `None` for statements without a result set (`USE`, `SET SESSION`, …).
    pub(crate) columns: Option<Vec<OutputColumn>>,
    pub(crate) batches: Vec<RecordBatch>,
    /// Trino `updateType` (e.g. `SET SESSION`).
    pub(crate) update_type: Option<String>,
    /// Session-mutation response headers as `(suffix, value)`, e.g.
    /// `("Set-Catalog", "hive")` → `X-Trino-Set-Catalog: hive`.
    pub(crate) headers: Vec<(&'static str, String)>,
}

impl QueryOutput {
    fn update(kind: &str) -> Self {
        Self {
            update_type: Some(kind.to_string()),
            ..Self::default()
        }
    }

    fn with_header(mut self, suffix: &'static str, value: String) -> Self {
        self.headers.push((suffix, value));
        self
    }

    fn table(builder: TableBuilder) -> Self {
        let batch = builder.batch();
        let columns = batch
            .schema()
            .fields()
            .iter()
            .map(|f| OutputColumn::from_field(f))
            .collect();
        Self {
            columns: Some(columns),
            batches: vec![batch],
            ..Self::default()
        }
    }
}

/// The catalogs one statement plans against.
struct StatementScope {
    catalogs: Arc<CatalogManager>,
    /// The registry of the virtual catalogs when the statement reads them;
    /// such statements run locally. `None` means the engine's registry, with
    /// distribution.
    virtual_registry: Option<ConnectorRegistry>,
}

/// Runs Trino-protocol statements over the shared [`arneb_engine::Engine`].
pub(crate) struct Engine {
    pub(crate) core: arneb_engine::Engine,
}

/// The engine session for a Trino client session.
fn engine_session(session: &ClientSession) -> arneb_engine::Session {
    arneb_engine::Session::new(session.user.clone())
        .with_catalog(session.catalog.clone())
        .with_schema(session.schema.clone())
        .with_read_only(session.read_only)
}

/// The session's `max_recursion_depth` property; `None` when it is not set.
fn max_recursion_depth(session: &ClientSession) -> Result<Option<usize>, TrinoError> {
    session
        .properties
        .iter()
        .rev()
        .find(|(name, _)| name.eq_ignore_ascii_case(MAX_RECURSION_DEPTH))
        .map(|(_, value)| {
            arneb_planner::parse_max_recursion_depth(value).map_err(|e| {
                TrinoError::invalid_session_property(format!("{MAX_RECURSION_DEPTH}: {e}"))
            })
        })
        .transpose()
}

fn filter_like(names: Vec<String>, like: &Option<String>) -> Vec<String> {
    match like {
        Some(p) => names.into_iter().filter(|n| like_match(p, n)).collect(),
        None => names,
    }
}

fn single_column(name: &'static str, values: Vec<String>) -> QueryOutput {
    let mut b = TableBuilder::new(&[name]);
    for v in values {
        b.push(vec![Cell::Str(Some(v))]);
    }
    QueryOutput::table(b)
}

/// Passes batches on to `sink`, remembering the first one's schema.
struct FirstSchema<'a> {
    schema: Option<arrow::datatypes::SchemaRef>,
    sink: &'a mut dyn BatchSink,
}

impl BatchSink for FirstSchema<'_> {
    fn can_replay(&self) -> bool {
        self.sink.can_replay()
    }

    fn push(&mut self, batch: RecordBatch) {
        if self.schema.is_none() {
            self.schema = Some(batch.schema());
        }
        self.sink.push(batch);
    }

    fn reset(&mut self) {
        self.sink.reset();
    }

    fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
        self.sink.ready()
    }
}

impl Engine {
    /// The catalog manager this session plans against: the root, checked
    /// against the access rules for the session user. Fails when the rules
    /// do not let the user run statements. Read-only for a read-only
    /// session.
    pub(crate) fn session_root(
        &self,
        session: &ClientSession,
    ) -> Result<Arc<CatalogManager>, TrinoError> {
        let user =
            arneb_engine::Session::new(session.user.clone()).with_read_only(session.read_only);
        self.core
            .session_catalogs(&user)
            .map_err(|e| TrinoError::from_arneb(&e, None))
    }

    /// Session catalog/schema, falling back to the server defaults.
    fn session_defaults(&self, session: &ClientSession) -> (String, String) {
        self.core.session_defaults(&engine_session(session))
    }

    /// Runs one client statement to completion.
    pub(crate) async fn run_statement(
        &self,
        session: &ClientSession,
        sql: &str,
    ) -> Result<QueryOutput, TrinoError> {
        self.run(session, sql, 0, None).await
    }

    /// [`run_statement`](Self::run_statement) for a client that keeps at most
    /// `row_cap` rows: a query stops producing rows after `row_cap` of them,
    /// so it reads no more than that needs, and every batch goes to `sink`
    /// as it is produced (the returned output has no batches), so the client
    /// can drop what it does not keep.
    pub(crate) async fn run_statement_capped(
        &self,
        session: &ClientSession,
        sql: &str,
        row_cap: usize,
        sink: &mut dyn BatchSink,
    ) -> Result<QueryOutput, TrinoError> {
        let cap = RowCap {
            rows: row_cap,
            sink: &mut *sink,
        };
        let mut output = self.run(session, sql, 0, Some(cap)).await?;
        // Control statements (`SHOW ...`) build their small result whole.
        output.batches.drain(..).for_each(|b| sink.push(b));
        Ok(output)
    }

    async fn run(
        &self,
        session: &ClientSession,
        sql: &str,
        depth: u8,
        row_cap: Option<RowCap<'_>>,
    ) -> Result<QueryOutput, TrinoError> {
        let sql = sql.trim().trim_end_matches(';').trim();
        if sql.is_empty() {
            return Err(TrinoError::user(
                1,
                "SYNTAX_ERROR",
                "SQL statement is empty",
            ));
        }
        if let Some(stmt) = parse_control(sql) {
            return Box::pin(self.control(stmt, session, depth)).await;
        }

        let scope = self.statement_scope(session, sql).await?;
        match &scope.virtual_registry {
            Some(registry) => {
                self.run_sql(sql, &scope.catalogs, registry, None, row_cap)
                    .await
            }
            None => {
                self.run_sql(
                    sql,
                    &scope.catalogs,
                    self.core.connector_registry(),
                    self.core.distributed_executor().map(|e| e.as_ref()),
                    row_cap,
                )
                .await
            }
        }
    }

    /// The catalogs `sql` plans against for this session, shared by
    /// [`run`](Self::run) and [`plan_for_explain`](Self::plan_for_explain) so
    /// the two cannot disagree: the access-checked root, scoped to the
    /// session's catalog/schema defaults, or the virtual catalogs for
    /// `system.runtime.queries` and the metadata schemas. A read-only
    /// session gets read-only catalogs either way, so the guard refuses its
    /// writes (`forbidden`).
    async fn statement_scope(
        &self,
        session: &ClientSession,
        sql: &str,
    ) -> Result<StatementScope, TrinoError> {
        let virtual_scope = |(cm, registry): (CatalogManager, ConnectorRegistry)| StatementScope {
            catalogs: Arc::new(cm.with_read_only(session.read_only)),
            virtual_registry: Some(registry),
        };
        if arneb_engine::runtime_queries::references_runtime_queries(sql) {
            let root = self.session_root(session)?;
            return Ok(virtual_scope(
                arneb_engine::runtime_queries::runtime_catalog(self.core.query_tracker(), &root),
            ));
        }
        if metadata::references_virtual_metadata(sql) {
            let (catalog, _) = self.session_defaults(session);
            let root = self.session_root(session)?;
            return Ok(virtual_scope(
                metadata::build_virtual_catalogs(&root, &catalog, sql).await,
            ));
        }
        let depth = max_recursion_depth(session)?;
        let catalogs = self
            .core
            .session_catalogs(&engine_session(session).with_max_recursion_depth(depth))
            .map_err(|e| TrinoError::from_arneb(&e, None))?;
        Ok(StatementScope {
            catalogs,
            virtual_registry: None,
        })
    }

    /// Plans `sql` as `EXPLAIN` would, without executing it: the optimized
    /// logical plan's text (what `EXPLAIN <sql>` prints) and one estimate per
    /// table scan, from the table provider's statistics. Plans against the
    /// same scoped catalogs [`run`](Self::run) uses.
    pub(crate) async fn plan_for_explain(
        &self,
        session: &ClientSession,
        sql: &str,
    ) -> Result<(String, Vec<ScanEstimate>), TrinoError> {
        let sql = sql.trim().trim_end_matches(';').trim();
        let scope = self.statement_scope(session, sql).await?;
        let executor = self.core.distributed_executor().map(|e| e.as_ref());
        plan_text_and_scans(sql, &scope.catalogs, executor).await
    }

    async fn run_sql(
        &self,
        sql: &str,
        catalog_manager: &CatalogManager,
        registry: &ConnectorRegistry,
        distributed: Option<&dyn DistributedExecutor>,
        row_cap: Option<RowCap<'_>>,
    ) -> Result<QueryOutput, TrinoError> {
        let mut tap = row_cap.map(|cap| {
            (
                cap.rows,
                FirstSchema {
                    schema: None,
                    sink: cap.sink,
                },
            )
        });
        let (plan, batches) = execute_query_capped(
            sql,
            catalog_manager,
            registry,
            distributed,
            self.core.memory_pool(),
            self.core.query_memory_limit(),
            tap.as_mut().map(|(rows, sink)| RowCap {
                rows: *rows,
                sink: sink as &mut dyn BatchSink,
            }),
            // Trino rules, not PostgreSQL's: `bool_col = 'f'` stays a type
            // mismatch, as in Trino.
            arneb_engine::SqlDialect::Trino,
        )
        .await
        .map_err(|e| TrinoError::from_arneb(&e, Some(&SourceFile::new("<query>", sql))))?;
        // DDL and DML: Trino's updateType, plus the `rows` count column for
        // DML as Trino returns it.
        if let Some(command) = arneb_engine::CommandExec::of(&plan) {
            let kind = match command.tag {
                "SELECT" => "CREATE TABLE AS",
                tag => tag,
            };
            let mut output = QueryOutput::update(kind);
            if command.rows.is_some() {
                output.columns = Some(vec![OutputColumn {
                    name: "rows".to_string(),
                    ty: trino_type_of(&DataType::Int64),
                }]);
                output.batches = batches;
            }
            return Ok(output);
        }
        let infos = plan.schema();
        // Prefer the physical Arrow type of the produced data (it is what
        // gets encoded); fall back to the planned type for empty results.
        // CHAR(n) is Utf8 in Arrow, so only the planned type names it.
        let physical = batches
            .first()
            .map(|b| b.schema())
            .or_else(|| tap.and_then(|(_, t)| t.schema))
            .filter(|s| s.fields().len() == infos.len());
        let columns = infos
            .iter()
            .enumerate()
            .map(|(i, info)| OutputColumn {
                name: info.name.clone(),
                ty: match (&info.data_type, physical.as_ref()) {
                    (DataType::Char(_) | DataType::Json, _) | (_, None) => {
                        trino_type_of(&info.data_type)
                    }
                    (_, Some(s)) => TrinoType::from_arrow(s.field(i).data_type()),
                },
            })
            .collect();
        Ok(QueryOutput {
            columns: Some(columns),
            batches,
            ..QueryOutput::default()
        })
    }

    async fn control(
        &self,
        stmt: ControlStatement,
        session: &ClientSession,
        depth: u8,
    ) -> Result<QueryOutput, TrinoError> {
        let root = self.session_root(session)?;
        let root = root.as_ref();
        let (session_catalog, session_schema) = self.session_defaults(session);
        match stmt {
            ControlStatement::ShowCatalogs { like } => Ok(single_column(
                "Catalog",
                filter_like(metadata::catalog_names(root), &like),
            )),
            ControlStatement::ShowSchemas { catalog, like } => {
                let catalog = catalog.unwrap_or(session_catalog);
                let names = metadata::schema_names(root, &catalog)
                    .await
                    .map_err(catalog_error)?
                    .ok_or_else(|| catalog_not_found(&catalog))?;
                Ok(single_column("Schema", filter_like(names, &like)))
            }
            ControlStatement::ShowTables { schema, like } => {
                let (catalog, schema) = match schema.as_deref() {
                    None => (session_catalog, session_schema),
                    Some([s]) => (session_catalog, s.clone()),
                    Some([c, s]) => (c.clone(), s.clone()),
                    Some(_) => {
                        return Err(TrinoError::user(
                            0,
                            "GENERIC_USER_ERROR",
                            "Too many dots in schema name",
                        ))
                    }
                };
                let names = metadata::table_names(root, &catalog, &schema)
                    .await
                    .map_err(catalog_error)?
                    .ok_or_else(|| schema_not_found(&catalog, &schema))?;
                Ok(single_column("Table", filter_like(names, &like)))
            }
            ControlStatement::ShowColumns { table } => {
                let (catalog, schema, table) = match table.as_slice() {
                    [t] => (session_catalog, session_schema, t.clone()),
                    [s, t] => (session_catalog, s.clone(), t.clone()),
                    [c, s, t] => (c.clone(), s.clone(), t.clone()),
                    _ => {
                        return Err(TrinoError::user(
                            0,
                            "GENERIC_USER_ERROR",
                            "Too many dots in table name",
                        ))
                    }
                };
                let columns = if schema == "information_schema"
                    || catalog == metadata::SYSTEM_CATALOG
                {
                    let probe = format!("{catalog}.information_schema.columns system.jdbc");
                    let (cm, _) = metadata::build_virtual_catalogs(root, &catalog, &probe).await;
                    metadata::table_columns(&cm, &catalog, &schema, &table).await
                } else {
                    metadata::table_columns(root, &catalog, &schema, &table).await
                };
                let columns = columns.map_err(catalog_error)?.ok_or_else(|| {
                    TrinoError::user(
                        46,
                        "TABLE_NOT_FOUND",
                        format!("Table '{catalog}.{schema}.{table}' does not exist"),
                    )
                })?;
                let mut b = TableBuilder::new(&["Column", "Type", "Extra", "Comment"]);
                for col in columns {
                    b.push(vec![
                        Cell::Str(Some(col.name)),
                        Cell::Str(Some(trino_type_of(&col.data_type).display())),
                        Cell::Str(Some(String::new())),
                        Cell::Str(Some(String::new())),
                    ]);
                }
                Ok(QueryOutput::table(b))
            }
            ControlStatement::ShowSession => {
                let mut b = TableBuilder::new(&["Name", "Value", "Default", "Type", "Description"]);
                for (name, value) in &session.properties {
                    b.push(vec![
                        Cell::Str(Some(name.clone())),
                        Cell::Str(Some(value.clone())),
                        Cell::Str(Some(String::new())),
                        Cell::Str(Some("varchar".to_string())),
                        Cell::Str(Some(if name.eq_ignore_ascii_case(MAX_RECURSION_DEPTH) {
                            "Maximum number of steps of a recursive query".to_string()
                        } else {
                            "Accepted by Arneb for client compatibility; not interpreted"
                                .to_string()
                        })),
                    ]);
                }
                Ok(QueryOutput::table(b))
            }
            ControlStatement::Use { catalog, schema } => {
                let target_catalog = catalog.clone().unwrap_or(session_catalog);
                let schemas = metadata::schema_names(root, &target_catalog)
                    .await
                    .map_err(catalog_error)?
                    .ok_or_else(|| catalog_not_found(&target_catalog))?;
                if !schemas.contains(&schema) {
                    return Err(schema_not_found(&target_catalog, &schema));
                }
                let mut out = QueryOutput::update("USE");
                if let Some(c) = catalog {
                    out = out.with_header("Set-Catalog", c);
                }
                Ok(out.with_header("Set-Schema", schema))
            }
            ControlStatement::SetSession { name, value } => Ok(QueryOutput::update("SET SESSION")
                .with_header("Set-Session", format!("{name}={}", url_encode(&value)))),
            ControlStatement::ResetSession { name } => {
                Ok(QueryOutput::update("RESET SESSION").with_header("Clear-Session", name))
            }
            ControlStatement::NoOp(kind) => Ok(QueryOutput::update(kind)),
            ControlStatement::Prepare { name, sql } => Ok(QueryOutput::update("PREPARE")
                .with_header("Added-Prepare", format!("{name}={}", url_encode(&sql)))),
            ControlStatement::Deallocate { name } => {
                Ok(QueryOutput::update("DEALLOCATE").with_header("Deallocated-Prepare", name))
            }
            ControlStatement::Execute { name, params } => {
                let sql = session.prepared_statement(&name).ok_or_else(|| {
                    TrinoError::user(
                        5,
                        "NOT_FOUND",
                        format!("Prepared statement not found: {name}"),
                    )
                })?;
                self.run_bound(session, sql, &params, depth).await
            }
            ControlStatement::ExecuteImmediate { sql, params } => {
                self.run_bound(session, &sql, &params, depth).await
            }
        }
    }

    async fn run_bound(
        &self,
        session: &ClientSession,
        sql: &str,
        params: &[String],
        depth: u8,
    ) -> Result<QueryOutput, TrinoError> {
        if depth > 0 {
            return Err(TrinoError::not_supported(
                "Nested EXECUTE of a prepared statement is not supported",
            ));
        }
        let bound = bind_placeholders(sql, params)
            .map_err(|m| TrinoError::user(0, "GENERIC_USER_ERROR", m))?;
        Box::pin(self.run(session, &bound, depth + 1, None)).await
    }
}

/// A catalog lookup that failed, classified as the query path would
/// classify it (an unreachable source is `EXTERNAL`, not "not found").
fn catalog_error(e: arneb_common::error::CatalogError) -> TrinoError {
    TrinoError::from_arneb(&arneb_common::error::ArnebError::Catalog(e), None)
}

fn catalog_not_found(catalog: &str) -> TrinoError {
    TrinoError::user(
        44,
        "CATALOG_NOT_FOUND",
        format!("Catalog '{catalog}' does not exist"),
    )
}

fn schema_not_found(catalog: &str, schema: &str) -> TrinoError {
    TrinoError::user(
        45,
        "SCHEMA_NOT_FOUND",
        format!("Schema '{catalog}.{schema}' does not exist"),
    )
}

/// Parses, plans and optimizes `sql` over `cm`; returns the plan text and
/// the scan estimates. `COPY ... TO` is planned as its query, the rows it
/// reads.
///
/// It only plans, never executes, so it does not run
/// `check_write_privileges`: a write plan (CTAS, `INSERT ... SELECT`, from
/// the agent scan budget) is planned for its scans, and the write itself
/// is checked when the statement runs. The plan text is only shown for a
/// plain query (the Query-only gate in the agent explain path).
async fn plan_text_and_scans(
    sql: &str,
    cm: &CatalogManager,
    executor: Option<&dyn DistributedExecutor>,
) -> Result<(String, Vec<ScanEstimate>), TrinoError> {
    let source = SourceFile::new("<query>", sql);
    let fail = |e: arneb_common::error::ArnebError| TrinoError::from_arneb(&e, Some(&source));
    let statement = match arneb_sql_parser::parse(sql).map_err(|e| fail(e.into()))? {
        arneb_sql_parser::ast::Statement::CopyTo { query, span, .. } => {
            arneb_sql_parser::ast::Statement::Query { query, span }
        }
        statement => statement,
    };
    let (plan, _) = arneb_engine::query_planner(cm, executor)
        .with_dialect(arneb_planner::SqlDialect::Trino)
        .plan_statement_with_context(&statement)
        .await
        .map_err(|e| fail(e.into()))?;
    let plan = arneb_planner::LogicalOptimizer::default_rules()
        .optimize(plan)
        .map_err(|e| fail(e.into()))?;
    let mut scans = Vec::new();
    for (table, past) in arneb_engine::scanned_tables(&plan) {
        scans.push(estimate_scan(table, past, cm).await);
    }
    Ok((plan.to_string(), scans))
}

/// What a scan of `table` reads, by its provider's statistics.
async fn estimate_scan(table: &TableReference, past: bool, cm: &CatalogManager) -> ScanEstimate {
    let stats = match cm.resolve_table(table).await {
        // These are the current ones, which say nothing about a past version.
        Ok(provider) if !past => provider.statistics(),
        _ => None,
    };
    let name = format!(
        "{}.{}.{}",
        table.catalog.as_deref().unwrap_or(cm.default_catalog()),
        table.schema.as_deref().unwrap_or(cm.default_schema()),
        table.table
    );
    ScanEstimate {
        table: name,
        row_count: stats.as_ref().and_then(|s| s.row_count),
        size_bytes: stats.as_ref().and_then(|s| s.size_bytes),
    }
}
