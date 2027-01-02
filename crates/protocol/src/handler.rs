use arneb_engine::{runtime_queries, ParameterTemplate};
use std::borrow::Cow;
use std::fmt::Debug;
use std::sync::Arc;
use tracing::Instrument;

use arneb_catalog::CatalogManager;
use arneb_common::error::{ArnebError, ExecutionError};
use arneb_execution::ExecutionPlan;
use arneb_planner::QueryPlanner;
use arrow::datatypes::FieldRef;
use async_trait::async_trait;
use futures::stream;
use futures::{Sink, SinkExt};
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DescribePortalResponse, DescribeResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::DEFAULT_NAME;
use pgwire::api::{ClientInfo, ClientPortalStore, NoopHandler, PgWireServerHandlers, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::data::{FORMAT_CODE_BINARY, FORMAT_CODE_TEXT};
use pgwire::messages::extendedquery::{Bind, BindComplete};
use pgwire::messages::PgWireBackendMessage;

use crate::auth::{AuthMethod, AuthStartupHandler};
use crate::encoding::{
    column_info_to_field_info, encode_record_batches, with_described_types, with_result_formats,
};
use crate::parameter_literal::{binary_literal, float4_literal, float_literal, signed_literal};
use crate::session::{handle_search_path, SearchPath};
use crate::statement::{AdvanceError, Outcome, Protocol, StatementResources, TrackedStatement};
use arneb_scheduler::{KillSwitch, QueryState};
use pgwire::api::portal::Format;

use crate::error::{arneb_error_to_pg_error, arneb_error_to_pg_error_with_source};
use arneb_common::diagnostic::SourceFile;
pub use arneb_engine::{
    admission_label, execute_query, execute_query_capped, execute_query_with_limit,
    needs_admission, BatchSink, DistributedExecutor, RowCap,
};

fn arrow_type_to_pg(dt: &arrow::datatypes::DataType) -> Type {
    use arrow::datatypes::DataType as ADT;
    match dt {
        ADT::Boolean => Type::BOOL,
        ADT::Int64 => Type::INT8,
        ADT::Int32 => Type::INT4,
        ADT::Float64 => Type::FLOAT8,
        ADT::Utf8 => Type::VARCHAR,
        ADT::List(field) | ADT::LargeList(field) => {
            // An element type Arneb cannot name falls back to text[].
            match arneb_common::types::DataType::try_from(field.data_type().clone()) {
                Ok(element) => crate::encoding::array_pg_type(&element),
                Err(_) => Type::TEXT_ARRAY,
            }
        }
        _ => Type::TEXT,
    }
}

/// Factory that creates per-connection handlers with shared state.
pub struct HandlerFactory {
    /// The shared engine: catalogs, connectors, memory pool and per-query
    /// limit, admission control, the default `statement_timeout`, the query
    /// tracker (Web UI, `system.runtime.queries`, `/metrics`), access rules
    /// (checked per statement against the rules current when it is planned,
    /// runtime-config D3) and the distributed executor.
    pub engine: arneb_engine::Engine,
    /// Client authentication mode enforced during connection startup. Covers
    /// both the Simple and Extended Query paths, which share one startup
    /// handler.
    pub auth: AuthMethod,
    /// Reject StartupMessages on connections that did not negotiate TLS
    /// (`[tls] pgwire = "required"`).
    pub tls_required: bool,
    /// Backend keys of this server's connections, for pgwire CancelRequest.
    pub backend_keys: Arc<crate::cancel::BackendKeys>,
}

impl PgWireServerHandlers for HandlerFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        Arc::new(ConnectionHandler {
            engine: self.engine.clone(),
        })
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        Arc::new(ConnectionHandler {
            engine: self.engine.clone(),
        })
    }

    fn startup_handler(&self) -> Arc<impl pgwire::api::auth::StartupHandler> {
        // pgwire calls this once per connection, so the SCRAM exchange state
        // inside the handler is never shared between clients.
        Arc::new(AuthStartupHandler::new(
            self.auth.clone(),
            self.tls_required,
            Arc::clone(&self.backend_keys),
        ))
    }

    fn cancel_handler(&self) -> Arc<impl pgwire::api::cancel::CancelHandler> {
        Arc::new(self.backend_keys.cancel_handler())
    }

    fn copy_handler(&self) -> Arc<impl pgwire::api::copy::CopyHandler> {
        Arc::new(NoopHandler)
    }
}

// A kill after the work completes must not replace a committed write's result.
fn start_statement(
    engine: &arneb_engine::Engine,
    sql: &str,
    user: Option<String>,
    tags: arneb_scheduler::QueryTags,
) -> (TrackedStatement, KillSwitch) {
    let switch = KillSwitch::new();
    let statement = TrackedStatement::start(
        engine,
        Protocol::Pgwire,
        tokio::time::Instant::now(),
        sql,
        user,
        tags,
        switch.canceller(|_: &str| {}),
    );

    (statement, switch)
}

/// The connection's `max_recursion_depth`.
fn recursion_depth<C: ClientInfo>(client: &C) -> crate::recursion_depth::SessionDepth {
    client
        .session_extensions()
        .get::<crate::recursion_depth::SessionDepth>()
        .map(|depth| *depth)
        .unwrap_or_default()
}

/// The query tags `client` has `SET`.
fn session_tags<C: ClientInfo>(client: &C) -> crate::client_tags::SessionTags {
    client
        .session_extensions()
        .get::<crate::client_tags::SessionTags>()
        .map(|t| (*t).clone())
        .unwrap_or_default()
}

/// SQLSTATE `22023`: a `SET` with a value the parameter does not take.
fn invalid_parameter(message: String) -> PgWireError {
    PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".to_owned(),
        "22023".to_owned(),
        message,
    )))
}

fn invalid_operation(message: String) -> PgWireError {
    arneb_error_to_pg_error(&ArnebError::Execution(ExecutionError::InvalidOperation(
        message,
    )))
}

/// SQLSTATE `57014`, as PostgreSQL answers a cancelled statement.
fn user_cancelled() -> PgWireError {
    PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".to_owned(),
        "57014".to_owned(),
        "canceling statement due to user request".to_owned(),
    )))
}

/// Per-connection handler that processes queries through the full pipeline.
pub struct ConnectionHandler {
    /// The shared engine; see [`HandlerFactory::engine`].
    pub engine: arneb_engine::Engine,
}

impl ConnectionHandler {
    /// The connection's effective `statement_timeout`.
    fn effective_timeout<C: ClientInfo>(&self, client: &C) -> Option<std::time::Duration> {
        client
            .session_extensions()
            .get::<crate::timeout::SessionTimeout>()
            .map_or(self.engine.statement_timeout(), |t| {
                t.effective(self.engine.statement_timeout())
            })
    }

    /// Handle the settings kept per connection ahead of `search_path`: the
    /// query tags (see [`crate::client_tags`]) and `statement_timeout`.
    fn session_command<C: ClientInfo>(
        &self,
        client: &C,
        sql: &str,
        format: &Format,
    ) -> Option<PgWireResult<Response>> {
        use crate::client_tags::{Command, SessionTags};
        if crate::timeout::is_reset_all(sql) {
            client.session_extensions().insert(SessionTags::default());
            client
                .session_extensions()
                .insert(crate::recursion_depth::SessionDepth::default());
        }
        if let Some(response) = self.recursion_depth_command(client, sql, format) {
            return Some(response);
        }
        let command = match crate::client_tags::parse(sql) {
            None => return self.timeout_command(client, sql, format),
            Some(Ok(command)) => command,
            Some(Err(message)) => return Some(Err(invalid_parameter(message))),
        };
        let mut tags = session_tags(client);
        let response = match (command.tag(), &command) {
            (_, Command::Show(parameter)) => match tags.show(*parameter, client.metadata()) {
                Ok(response) => response,
                Err(e) => return Some(Err(invalid_operation(e))),
            },
            (tag, _) => {
                tags.apply(command);
                client.session_extensions().insert(tags);
                crate::metadata::MetadataResponse::Command(tag.unwrap_or("SET").to_owned())
            }
        };
        Some(metadata_to_response(response, format))
    }

    /// Handle `SET` / `SHOW` / `RESET max_recursion_depth`. An invalid value
    /// is `ERROR 22023`.
    fn recursion_depth_command<C: ClientInfo>(
        &self,
        client: &C,
        sql: &str,
        format: &Format,
    ) -> Option<PgWireResult<Response>> {
        use crate::recursion_depth::{parse, Command, SessionDepth};
        let response = match parse(sql)? {
            Err(message) => return Some(Err(invalid_parameter(message))),
            Ok(Command::Show) => recursion_depth(client).show(),
            Ok(Command::Set(depth, tag)) => {
                client.session_extensions().insert(SessionDepth(depth));
                Ok(crate::metadata::MetadataResponse::Command(tag.to_owned()))
            }
        };
        Some(
            response
                .map_err(invalid_operation)
                .and_then(|resp| metadata_to_response(resp, format)),
        )
    }

    /// Handle `SET` / `SHOW` / `RESET statement_timeout`, and reset it on
    /// `RESET ALL` (which then falls through to `search_path`). An invalid
    /// value is `ERROR 22023`.
    fn timeout_command<C: ClientInfo>(
        &self,
        client: &C,
        sql: &str,
        format: &Format,
    ) -> Option<PgWireResult<Response>> {
        use crate::timeout::{Command, SessionTimeout};
        if crate::timeout::is_reset_all(sql) {
            client
                .session_extensions()
                .insert(SessionTimeout::default());
            return None;
        }
        let command = match crate::timeout::parse(sql)? {
            Ok(c) => c,
            Err(msg) => return Some(Err(invalid_parameter(msg))),
        };
        let response = match command.tag() {
            None => crate::timeout::show_result(self.effective_timeout(client)),
            Some(tag) => {
                let explicit = match command {
                    Command::Set(value) => Some(value),
                    _ => None,
                };
                client
                    .session_extensions()
                    .insert(SessionTimeout { explicit });
                Ok(crate::metadata::MetadataResponse::Command(tag.to_owned()))
            }
        };
        Some(
            response
                .map_err(invalid_operation)
                .and_then(|resp| metadata_to_response(resp, format)),
        )
    }

    /// Run `work` (admission wait plus execution) under the connection's
    /// `statement_timeout`, timed from statement receipt. On expiry the
    /// work future is dropped, which cancels the query on its workers, and
    /// the client gets `ERROR 57014`. (A pgwire CancelRequest drops it the
    /// same way, one level up, in pgwire; see `crate::cancel`.)
    async fn with_timeout<C: ClientInfo, T>(
        &self,
        client: &C,
        work: impl std::future::Future<Output = PgWireResult<T>>,
    ) -> PgWireResult<T> {
        match self.effective_timeout(client) {
            None => work.await,
            Some(limit) => match tokio::time::timeout(limit, work).await {
                Ok(result) => result,
                Err(_) => Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new(
                        "ERROR".to_owned(),
                        "57014".to_owned(),
                        "canceling statement due to statement timeout".to_owned(),
                    ),
                ))),
            },
        }
    }

    /// Wait for an admission slot when `sql` executes a plan. The permit is
    /// held until the statement's results are produced; a full queue is
    /// `ERROR 53000`.
    async fn admit(
        &self,
        sql: &str,
        template: &str,
        tracked: &TrackedStatement,
    ) -> PgWireResult<StatementResources> {
        let controller = self
            .engine
            .admission()
            .filter(|_: &&arneb_scheduler::AdmissionController| needs_admission(sql));

        StatementResources::acquire(controller, template, tracked.memory_pool())
            .await
            .map_err(|e: arneb_scheduler::AdmissionError| {
                PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
                    "ERROR".to_owned(),
                    "53000".to_owned(),
                    e.to_string(),
                )))
            })
    }

    /// Admit and execute one statement under the session's timeout,
    /// recording it in the query tracker. `system.runtime.queries` reads
    /// run over a snapshot of the tracker instead of the real catalogs.
    async fn run_statement<C: ClientInfo>(
        &self,
        client: &C,
        bound_sql: &str,
        template: Option<&str>,
        catalog_manager: &Arc<CatalogManager>,
    ) -> PgWireResult<
        Result<
            (
                Arc<dyn ExecutionPlan>,
                Vec<arrow::record_batch::RecordBatch>,
            ),
            ArnebError,
        >,
    > {
        let user = client.metadata().get(pgwire::api::METADATA_USER).cloned();

        // Track and route the original statement before parameter substitution.
        let sql = template.unwrap_or(bound_sql);

        let (mut tracked, switch) = start_statement(
            &self.engine,
            sql,
            user,
            session_tags(client).effective(client.metadata()),
        );
        let (id, span) = (tracked.id, tracked.span());

        let work = self.with_timeout(client, async {
            let mut resources = self.admit(bound_sql, sql, &tracked).await?;

            // A tracker cancellation can land while the statement waits for a slot.
            if let Err(error) = tracked.advance_to(QueryState::Running) {
                return match error {
                    AdvanceError::Cancelled => Err(user_cancelled()),
                    AdvanceError::Execution(error) => Ok(Err(ArnebError::Execution(error))),
                };
            }

            // Snapshot after admission so this statement sees itself as RUNNING.
            // Keep its reservation through execution, alongside the operators.
            let runtime = if runtime_queries::references_runtime_queries(sql) {
                let catalog = runtime_queries::reserved_runtime_catalog(
                    self.engine.query_tracker(),
                    catalog_manager,
                    resources.snapshot("pgwire-runtime-queries"),
                );

                match catalog {
                    Ok(catalog) => Some(catalog),
                    Err(error) => return Ok(Err(ArnebError::Execution(error))),
                }
            } else {
                None
            };

            let (cm, registry, executor) = match &runtime {
                Some((cm, registry)) => (cm, registry, None),
                None => (
                    catalog_manager.as_ref(),
                    self.engine.connector_registry().as_ref(),
                    self.engine.distributed_executor().map(|e| e.as_ref()),
                ),
            };

            Ok(execute_query(bound_sql, cm, registry, executor, &resources.pool).await)
        });

        let work = arneb_engine::with_query_id(id, work);
        let Some(result) = switch.guard(work).instrument(span).await else {
            tracked.complete_with_status(Outcome::Cancelled, Some("57014"), None);
            return Err(user_cancelled());
        };

        let (outcome, sqlstate) = match &result {
            Ok(Ok((_, batches))) => (
                Outcome::Finished(
                    batches
                        .iter()
                        .map(|b: &arrow::record_batch::RecordBatch| b.num_rows() as u64)
                        .sum(),
                ),
                None,
            ),
            Ok(Err(e)) => {
                let message = if template.is_some() {
                    e.without_values()
                } else {
                    e.to_string()
                };

                (Outcome::Failed(message), Some(e.sqlstate()))
            }
            Err(PgWireError::UserError(e)) => {
                (Outcome::Failed(e.to_string()), Some(e.code.as_str()))
            }

            Err(e) => (Outcome::Failed(e.to_string()), None),
        };

        tracked.complete_with_status(outcome, sqlstate, None);
        result
    }

    /// The catalog manager resolving unqualified names for this connection:
    /// a session view when `SET search_path` chose a non-default schema,
    /// checked against the access rules for the connection's user. Fails
    /// when the rules do not let the user run statements.
    fn session_catalog<C: ClientInfo>(&self, client: &C) -> PgWireResult<Arc<CatalogManager>> {
        let user = client
            .metadata()
            .get(pgwire::api::METADATA_USER)
            .cloned()
            .unwrap_or_default();
        let (catalog, schema) = client
            .session_extensions()
            .get::<SearchPath>()
            .and_then(|p| p.defaults.clone())
            .unzip();
        let session = arneb_engine::Session::new(user)
            .with_catalog(catalog)
            .with_schema(schema)
            .with_max_recursion_depth(recursion_depth(client).0)
            .with_read_only(
                client
                    .session_extensions()
                    .get::<crate::auth::ReadOnlyConnection>()
                    .is_some(),
            );
        self.engine
            .session_catalogs(&session)
            .map_err(|e| arneb_error_to_pg_error(&e))
    }

    /// Run catalog reads against the session's read-only snapshot before
    /// trying a compatibility response for client reflection queries.
    async fn metadata(
        &self,
        sql: &str,
        template: Option<&str>,
        catalog_manager: &CatalogManager,
        cache: &crate::pg_catalog::CatalogCache,
        read: &crate::pg_catalog::CatalogRead,
    ) -> Option<PgWireResult<crate::metadata::MetadataResponse>> {
        if !read.has_tables {
            return Some(crate::metadata::try_handle_metadata(sql)?.map_err(invalid_operation));
        }

        let error = match crate::pg_catalog::run(
            sql,
            read,
            catalog_manager,
            self.engine.access_rules().current(),
            Some(cache),
            self.engine.memory_pool(),
        )
        .await
        {
            Ok(response) => return Some(Ok(response)),
            Err(error) => error,
        };

        let Some(fixed) = crate::metadata::catalog_fallback(read, &error, catalog_manager).await
        else {
            return Some(Err(arneb_error_to_pg_error(&error)));
        };

        arneb_common::metrics::pg_catalog_fallback();

        let error_text = match template {
            Some(_) => error.without_values(),
            None => error.to_string(),
        };

        tracing::warn!(
            target: "arneb::protocol",
            error = %error_text,
            sql = template.unwrap_or(sql),
            "pg_catalog statement answered with the fixed result"
        );

        Some(fixed.map_err(invalid_operation))
    }

    /// Handle `SET`/`SHOW`/`RESET search_path` (updating the connection's
    /// state), then fall back to metadata interception.
    async fn intercept<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
        template: Option<&str>,
        catalog_manager: &CatalogManager,
    ) -> Option<PgWireResult<crate::metadata::MetadataResponse>> {
        let current = client.session_extensions().get::<SearchPath>();

        if let Some((result, new_path)) = handle_search_path(
            sql,
            self.engine.catalog_manager(),
            catalog_manager,
            current.as_deref(),
        )
        .await
        {
            if let Some(path) = new_path {
                client.session_extensions().insert(path);
            }

            return Some(result.map_err(invalid_operation));
        }

        let read = crate::pg_catalog::catalog_read(template.unwrap_or(sql));

        self.metadata(
            sql,
            template,
            catalog_manager,
            &catalog_cache(client),
            &read,
        )
        .await
    }

    /// The parameter and result types Describe Statement reports for `sql`
    /// (placeholders unbound).
    async fn describe_statement<C: ClientInfo + Sync>(
        &self,
        client: &C,
        statement: &StoredStatement<Arc<ParameterTemplate>>,
    ) -> PgWireResult<DescribeStatementResponse> {
        let sql = statement.statement.sql();
        if sql.trim().is_empty() {
            return Ok(DescribeStatementResponse::no_data());
        }
        let catalog_manager = self.session_catalog(client)?;

        let param_count = parameter_slots(statement)?;

        let describe = |fields: Vec<FieldInfo>, inferred: InferredTypes| {
            let param_types = (0..param_count)
                .map(|i: usize| parameter_type(statement, &inferred, i))
                .collect();

            DescribeStatementResponse::new(param_types, fields)
        };

        // A pg_catalog or information_schema statement is planned over its
        // catalog tables, so its parameters get types (pg-catalog-tables).
        let read = crate::pg_catalog::catalog_read(sql);

        if read.has_tables {
            let built = crate::pg_catalog::catalog_for(
                &read,
                &catalog_manager,
                self.engine.access_rules().current(),
                Some(&catalog_cache(client)),
            )
            .await;

            if let Ok((fields, param_type_map)) = plan_for_describe(statement, &built.0).await {
                return Ok(describe(fields, param_type_map));
            }
        }

        // Intercept metadata queries for Describe too
        match self
            .describe_intercept(client, sql.trim(), None, &catalog_manager, &read)
            .await
        {
            Some(Ok(crate::metadata::MetadataResponse::Query(fields, _))) => {
                return Ok(describe(metadata_fields(&fields), InferredTypes::new()));
            }
            Some(Ok(crate::metadata::MetadataResponse::Command(_))) => {
                return Ok(describe(Vec::new(), InferredTypes::new()));
            }
            Some(Err(error)) => return Err(error),
            None => {}
        }

        let runtime = runtime_queries::runtime_catalog_for_describe(sql);
        let catalog = runtime.as_ref().unwrap_or(&catalog_manager);

        // Keep the text fallback for parameters without a planning hint.
        match plan_for_describe(statement, catalog).await {
            Ok((fields, types)) => Ok(describe(fields, types)),
            Err(error) if runtime.is_some() => Err(arneb_error_to_pg_error(&error)),
            Err(
                error @ ArnebError::Plan(arneb_common::error::PlanError::ParameterTypeConflict {
                    ..
                }),
            ) => Err(arneb_error_to_pg_error(&error)),
            Err(_) => Ok(describe(Vec::new(), InferredTypes::new())),
        }
    }

    /// Bind the same parameter values for Describe Portal and Execute.
    async fn bind_portal<'p, C: ClientInfo + Sync>(
        &self,
        client: &C,
        portal: &'p Portal<Arc<ParameterTemplate>>,
    ) -> PgWireResult<BoundPortal<'p>> {
        let sql = portal.statement.statement.sql();

        if portal.parameter_len() == 0 {
            return Ok(BoundPortal {
                sql: Cow::Borrowed(sql),
                template: None,
                description: None,
            });
        }

        let needs_inference = (0..portal.parameter_len())
            .any(|i: usize| declared_type(&portal.statement, i).is_none());

        // Reuse the description for input and result types. Keep the
        // planner future off the Execute stack.
        let description = if needs_inference {
            Some(Box::pin(self.describe_statement(client, &portal.statement)).await?)
        } else {
            None
        };

        let types = description
            .as_ref()
            .map_or(&[][..], |d| d.parameters.as_slice());

        let params = extract_params(portal, types)?;

        Ok(BoundPortal {
            sql: Cow::Owned(portal.statement.statement.bind_literals(&params)),
            template: Some(sql),
            description,
        })
    }

    /// Preserve described binary types and numeric parameter types in text results.
    async fn fields_as_described<C: ClientInfo + Sync>(
        &self,
        client: &C,
        portal: &Portal<Arc<ParameterTemplate>>,
        description: Option<DescribeStatementResponse>,
        fields: Vec<FieldInfo>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        if portal.parameter_len() == 0 {
            return Ok(fields);
        }

        let binary = fields
            .iter()
            .any(|f: &FieldInfo| f.format() == FieldFormat::Binary);
        let needs_numeric_type = (0..portal.parameter_len())
            .any(|i: usize| declared_type(&portal.statement, i).is_none_or(is_exact_numeric));

        if !binary && !needs_numeric_type {
            return Ok(fields);
        }

        let described = match description {
            Some(described) => described,
            None => self.describe_statement(client, &portal.statement).await?,
        };
        Ok(with_described_types(fields, &described.fields))
    }

    /// Like [`Self::intercept`] but without updating the connection's state,
    /// for Describe: it must report the same columns Execute will return.
    async fn describe_intercept<C: ClientInfo + Sync>(
        &self,
        client: &C,
        sql: &str,
        template: Option<&str>,
        catalog_manager: &CatalogManager,
        read: &crate::pg_catalog::CatalogRead,
    ) -> Option<PgWireResult<crate::metadata::MetadataResponse>> {
        match crate::client_tags::parse(sql) {
            Some(Ok(crate::client_tags::Command::Show(parameter))) => {
                return Some(
                    session_tags(client)
                        .show(parameter, client.metadata())
                        .map_err(invalid_operation),
                )
            }
            // Execute reports an invalid value; Describe answers `SET`.
            Some(command) => {
                let tag = command.ok().and_then(|c| c.tag()).unwrap_or("SET");
                return Some(Ok(crate::metadata::MetadataResponse::Command(
                    tag.to_owned(),
                )));
            }
            None => {}
        }

        match crate::recursion_depth::parse(sql) {
            Some(Ok(crate::recursion_depth::Command::Show)) => {
                return Some(recursion_depth(client).show().map_err(invalid_operation))
            }
            // As above.
            Some(command) => {
                let tag = match command {
                    Ok(crate::recursion_depth::Command::Set(_, tag)) => tag,
                    _ => "SET",
                };
                return Some(Ok(crate::metadata::MetadataResponse::Command(
                    tag.to_owned(),
                )));
            }
            None => {}
        }

        match crate::timeout::parse(sql) {
            Some(Ok(command)) => {
                return Some(match command.tag() {
                    Some(tag) => Ok(crate::metadata::MetadataResponse::Command(tag.to_owned())),
                    None => crate::timeout::show_result(self.effective_timeout(client))
                        .map_err(invalid_operation),
                });
            }
            // Execute reports the invalid value; Describe answers `SET`.
            Some(Err(_)) => {
                return Some(Ok(crate::metadata::MetadataResponse::Command(
                    "SET".to_owned(),
                )))
            }
            None => {}
        }

        let current = client.session_extensions().get::<SearchPath>();

        if let Some((result, _)) = handle_search_path(
            sql,
            self.engine.catalog_manager(),
            catalog_manager,
            current.as_deref(),
        )
        .await
        {
            return Some(result.map_err(invalid_operation));
        }

        self.metadata(sql, template, catalog_manager, &catalog_cache(client), read)
            .await
    }
}

#[async_trait]
impl SimpleQueryHandler for ConnectionHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        tracing::debug!(query = trimmed, "processing simple query");
        if let Some(response) = self.session_command(client, trimmed, &Format::UnifiedText) {
            return response.map(|r| vec![r]);
        }

        // Intercept session commands and catalog queries.
        let catalog_manager = self.session_catalog(client)?;
        if let Some(meta_result) = self
            .intercept(client, trimmed, None, &catalog_manager)
            .await
        {
            return metadata_to_response(meta_result?, &Format::UnifiedText)
                .map(|r: Response| vec![r]);
        }

        // Capture the submitted SQL as a `SourceFile` so diagnostic
        // rendering can point at the exact token that failed. pgwire
        // error responses carry the rendered text in the message body;
        // SQLSTATE codes are unaffected.
        let source = SourceFile::new("<query>", trimmed);

        let result = self
            .run_statement(client, trimmed, None, &catalog_manager)
            .await?;

        match result {
            Ok((plan, _)) if arneb_engine::CommandExec::of(&plan).is_some() => {
                let command = arneb_engine::CommandExec::of(&plan).expect("checked above");
                Ok(vec![command_response(command)])
            }
            Ok((plan, batches)) => {
                let columns = plan.schema();
                let field_info = column_info_to_field_info(&columns);
                let schema = Arc::new(field_info);

                let (rows, _row_count) = encode_record_batches(&schema, &batches)?;

                let data_row_stream = stream::iter(rows);
                let response = Response::Query(QueryResponse::new(schema, data_row_stream));

                Ok(vec![response])
            }
            Err(err) => Err(arneb_error_to_pg_error_with_source(&err, Some(&source))),
        }
    }
}

// ---------------------------------------------------------------------------
// Extended Query protocol (Parse → Bind → Describe → Execute → Sync)
// ---------------------------------------------------------------------------

struct BoundPortal<'a> {
    template: Option<&'a str>,
    sql: Cow<'a, str>,
    description: Option<DescribeStatementResponse>,
}

type InferredTypes = std::collections::HashMap<usize, arneb_common::types::DataType>;

// Parse may specify a partial list of OIDs, or declare unused slots.
// Both ParameterDescription and Bind encode the count as a u16.
fn parameter_slots(statement: &StoredStatement<Arc<ParameterTemplate>>) -> PgWireResult<usize> {
    let count = statement
        .statement
        .count()
        .max(statement.parameter_types.len());

    if count > u16::MAX as usize {
        return Err(PgWireError::UserError(Box::new(
            pgwire::error::ErrorInfo::new(
                "ERROR".into(),
                "54000".into(),
                "too many query parameters".into(),
            ),
        )));
    }

    Ok(count)
}

fn declared_type(
    statement: &StoredStatement<Arc<ParameterTemplate>>,
    index: usize,
) -> Option<&Type> {
    statement
        .parameter_types
        .get(index)?
        .as_ref()
        .filter(|ty| **ty != Type::UNKNOWN)
}

fn parameter_type(
    statement: &StoredStatement<Arc<ParameterTemplate>>,
    inferred: &InferredTypes,
    index: usize,
) -> Type {
    declared_type(statement, index)
        .cloned()
        .or_else(|| inferred.get(&(index + 1)).map(arneb_type_to_pg_param_type))
        .unwrap_or(Type::TEXT)
}

fn is_exact_numeric(ty: &Type) -> bool {
    matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8 | Type::NUMERIC)
}

/// Portal values and described parameter types follow the same wire order.
fn extract_params(
    portal: &Portal<Arc<ParameterTemplate>>,
    inferred: &[Type],
) -> PgWireResult<Vec<String>> {
    (0..portal.parameter_len())
        .map(|i: usize| {
            let input = declared_type(&portal.statement, i)
                .or_else(|| {
                    inferred.get(i).filter(|ty: &&Type| {
                        portal.parameter_format.is_binary(i)
                            || is_exact_numeric(ty)
                            || matches!(
                                **ty,
                                Type::TEXT
                                    | Type::VARCHAR
                                    | Type::BPCHAR
                                    | Type::FLOAT4
                                    | Type::FLOAT8
                                    | Type::BYTEA
                                    | Type::BYTEA_ARRAY
                            )
                    })
                })
                .unwrap_or(&Type::UNKNOWN);

            let literal = param_literal(portal, i, input)?;

            // Preserve the float width when the bound expression is replanned.
            Ok(literal.unwrap_or_else(|| match *input {
                Type::FLOAT4 => "CAST(NULL AS REAL)".to_string(),
                Type::FLOAT8 => "CAST(NULL AS DOUBLE PRECISION)".to_string(),
                Type::BYTEA => "CAST(NULL AS VARBINARY)".to_string(),
                _ => "NULL".to_string(),
            }))
        })
        .collect()
}

/// The connection's cache of built `pg_catalog` tables (#189).
fn catalog_cache<C: ClientInfo>(client: &C) -> Arc<crate::pg_catalog::CatalogCache> {
    client
        .session_extensions()
        .get_or_insert_with(crate::pg_catalog::CatalogCache::default)
}

/// One parameter as a SQL literal, `None` for NULL. A binary value of a type
/// Arneb does not decode is an error, never a silent NULL.
fn param_literal(
    portal: &Portal<Arc<ParameterTemplate>>,
    i: usize,
    declared: &Type,
) -> PgWireResult<Option<String>> {
    macro_rules! get {
        ($t:ty, $ty:expr) => {
            portal.parameter::<$t>(i, $ty)?
        };
    }
    let quoted = |v: String| format!("'{}'", v.replace('\'', "''"));
    if let Some(element) = array_param_element(declared) {
        return array_param_literal(portal, i, &element);
    }
    if portal.parameter_format.is_binary(i) {
        return Ok(match *declared {
            Type::INT2 => get!(i16, declared).map(|v| signed_literal(v.to_string())),
            Type::INT4 => get!(i32, declared).map(|v| signed_literal(v.to_string())),
            Type::INT8 => get!(i64, declared).map(|v| signed_literal(v.to_string())),
            Type::FLOAT4 => get!(f32, declared).map(float4_literal),
            Type::FLOAT8 => get!(f64, declared).map(float_literal),
            Type::NUMERIC => portal.parameters[i]
                .as_deref()
                .map(binary_numeric_literal)
                .transpose()?,
            Type::BYTEA => portal.parameters[i].as_deref().map(binary_literal),
            Type::BOOL => get!(bool, declared).map(bool_literal),
            Type::DATE => get!(chrono::NaiveDate, declared).map(|d| format!("DATE '{d}'")),
            Type::TIMESTAMP => get!(chrono::NaiveDateTime, declared).map(timestamp_literal),
            Type::TIMESTAMPTZ => get!(chrono::DateTime<chrono::FixedOffset>, declared)
                .map(|t| timestamp_literal(t.naive_utc())),
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => portal
                .parameters[i]
                .as_deref()
                .map(|raw| parameter_text(raw, i))
                .transpose()?
                .map(quoted),
            ref other => {
                return Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new(
                        "ERROR".to_owned(),
                        "0A000".to_owned(),
                        format!(
                            "parameter ${} has binary type {}, which is not supported; \
                             send it in text format",
                            i + 1,
                            other.name()
                        ),
                    ),
                )))
            }
        });
    }
    // Not `portal.parameter::<String>`: it reads the text as the inside of a SQL
    // literal and turns `''` into `'`.
    let Some(raw) = portal.parameters[i].as_deref() else {
        return Ok(None);
    };
    let value = parameter_text(raw, i)?;

    let text = value.trim();

    Ok(Some(match *declared {
        Type::BOOL => match text.to_ascii_lowercase().as_str() {
            "t" | "tr" | "tru" | "true" | "y" | "ye" | "yes" | "on" | "1" => bool_literal(true),
            "f" | "fa" | "fal" | "fals" | "false" | "n" | "no" | "of" | "off" | "0" => {
                bool_literal(false)
            }
            _ => return Err(invalid_parameter_text(declared)),
        },
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => quoted(value),
        Type::BYTEA => arneb_common::pg_bytea::parse(&value)
            .map(|bytes| binary_literal(&bytes))
            .ok_or_else(|| invalid_parameter_text(declared))?,
        Type::INT2 | Type::INT4 | Type::INT8 => {
            let number =
                text.parse::<i64>()
                    .map_err(|e: std::num::ParseIntError| match e.kind() {
                        std::num::IntErrorKind::PosOverflow
                        | std::num::IntErrorKind::NegOverflow => parameter_out_of_range(declared),
                        _ => invalid_parameter_text(declared),
                    })?;

            if (*declared == Type::INT2 && i16::try_from(number).is_err())
                || (*declared == Type::INT4 && i32::try_from(number).is_err())
            {
                return Err(parameter_out_of_range(declared));
            }

            signed_literal(number.to_string())
        }
        Type::FLOAT4 => float4_literal(parse_float(text, declared)?),
        Type::FLOAT8 => float_literal(parse_float(text, declared)?),
        Type::NUMERIC => decimal_literal(arneb_common::pg_numeric::parse_parameter(text), "22P02")?,
        Type::DATE => format!("CAST({} AS DATE)", quoted(value)),
        Type::TIMESTAMP => format!("CAST({} AS TIMESTAMP)", quoted(value)),
        Type::TIMESTAMPTZ => format!("CAST({} AS TIMESTAMP WITH TIME ZONE)", quoted(value)),
        _ => numeric_literal(&value).unwrap_or_else(|| quoted(value)),
    }))
}

fn invalid_parameter_text(ty: &Type) -> PgWireError {
    parameter_error(
        "22P02",
        format!("invalid input syntax for type {}", ty.name()),
    )
}

fn parameter_out_of_range(ty: &Type) -> PgWireError {
    parameter_error(
        "22003",
        format!("value out of range for type {}", ty.name()),
    )
}

/// `raw` as text, which in PostgreSQL is UTF-8 without a NUL byte. A NUL
/// would also cut off the column name that a bare parameter gets from its
/// value, and with it the row description.
fn valid_text(raw: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(raw).map_err(|e| e.to_string())?;
    if text.contains('\0') {
        return Err("text cannot contain a NUL byte".to_owned());
    }
    Ok(text.to_owned())
}

fn parameter_text(raw: &[u8], i: usize) -> PgWireResult<String> {
    valid_text(raw).map_err(|why| invalid_encoding(i, &why))
}

fn invalid_encoding(i: usize, why: &str) -> PgWireError {
    parameter_error("22021", format!("parameter ${}: {why}", i + 1))
}

fn parameter_error(code: &str, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".into(),
        code.into(),
        message,
    )))
}

fn is_supported_format_code(code: i16) -> bool {
    matches!(code, FORMAT_CODE_TEXT | FORMAT_CODE_BINARY)
}

fn validate_format_codes(codes: &[i16], kind: &str) -> PgWireResult<()> {
    for &code in codes {
        if !is_supported_format_code(code) {
            return Err(parameter_error(
                "22023",
                format!("unsupported {kind} format code: {code}"),
            ));
        }
    }

    Ok(())
}

fn binary_numeric_literal(bytes: &[u8]) -> PgWireResult<String> {
    decimal_literal(arneb_common::pg_numeric::decode_parameter(bytes), "22P03")
}

// Text and binary NUMERIC share the exact decimal representation. Only
// malformed input has format-specific SQLSTATEs (22P02 and 22P03).
fn decimal_literal(
    decoded: Result<(i128, i8), arneb_common::pg_numeric::NumericError>,
    invalid_code: &str,
) -> PgWireResult<String> {
    use arneb_common::pg_numeric::NumericError;

    let (value, scale) = decoded.map_err(|error| {
        let code = match error {
            NumericError::Invalid(_) => invalid_code,
            NumericError::OutOfRange(_) => "22003",
            NumericError::NonFinite(_) => "0A000",
        };

        parameter_error(code, error.to_string())
    })?;

    // A typed literal keeps the scale and avoids parsing large whole values as BIGINT.
    let text = crate::encoding::format_decimal128(value, scale);

    Ok(format!("DECIMAL '{text}'"))
}

/// Element type of the array parameter types Arneb decodes.
fn array_param_element(declared: &Type) -> Option<Type> {
    Some(match *declared {
        Type::INT2_ARRAY => Type::INT2,
        Type::INT4_ARRAY => Type::INT4,
        Type::INT8_ARRAY => Type::INT8,
        Type::FLOAT4_ARRAY => Type::FLOAT4,
        Type::FLOAT8_ARRAY => Type::FLOAT8,
        Type::BOOL_ARRAY => Type::BOOL,
        Type::TEXT_ARRAY => Type::TEXT,
        Type::VARCHAR_ARRAY => Type::VARCHAR,
        Type::BPCHAR_ARRAY => Type::BPCHAR,
        Type::BYTEA_ARRAY => Type::BYTEA,
        Type::DATE_ARRAY => Type::DATE,
        Type::TIMESTAMP_ARRAY => Type::TIMESTAMP,
        Type::TIMESTAMPTZ_ARRAY => Type::TIMESTAMPTZ,
        _ => return None,
    })
}

/// SQL type of an array parameter's elements, `None` for an element type
/// Arneb does not decode.
fn array_element_sql_type(element: &Type) -> Option<&'static str> {
    Some(match *element {
        Type::INT2 => "SMALLINT",
        Type::INT4 => "INTEGER",
        Type::INT8 => "BIGINT",
        Type::FLOAT4 => "REAL",
        Type::FLOAT8 => "DOUBLE PRECISION",
        Type::BOOL => "BOOLEAN",
        Type::TEXT | Type::VARCHAR | Type::BPCHAR => "TEXT",
        Type::BYTEA => "BYTEA",
        Type::DATE => "DATE",
        Type::TIMESTAMP => "TIMESTAMP",
        Type::TIMESTAMPTZ => "TIMESTAMP WITH TIME ZONE",
        _ => return None,
    })
}

/// An array parameter (text `{1,NULL,"a b"}` or binary) as
/// `CAST('<array text>' AS <element>[])`. Both formats end up as PostgreSQL
/// array text that the engine's one array-text parser reads when the cast is
/// planned, so a malformed array or element is an error, never a NULL.
fn array_param_literal(
    portal: &Portal<Arc<ParameterTemplate>>,
    i: usize,
    element: &Type,
) -> PgWireResult<Option<String>> {
    let unsupported = |why: String| {
        PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
            "ERROR".to_owned(),
            "0A000".to_owned(),
            format!("parameter ${}: {why}", i + 1),
        )))
    };
    let Some(Some(raw)) = portal.parameters.get(i) else {
        return Ok(None);
    };
    let Some(sql_type) = array_element_sql_type(element) else {
        return Err(unsupported(format!(
            "arrays of {} are not supported",
            element.name()
        )));
    };
    let text = if portal.parameter_format.is_binary(i) {
        let elements = decode_binary_array(raw, element).map_err(|e| match e {
            BadArray::Encoding(why) => invalid_encoding(i, &why),
            BadArray::Other(why) => unsupported(why),
        })?;
        let mut text = String::from("{");
        for (n, item) in elements.iter().enumerate() {
            if n > 0 {
                text.push(',');
            }
            match item {
                Some(item) => {
                    text.push('"');
                    for c in item.chars() {
                        if matches!(c, '"' | '\\') {
                            text.push('\\');
                        }
                        text.push(c);
                    }
                    text.push('"');
                }
                None => text.push_str("NULL"),
            }
        }
        text.push('}');
        text
    } else {
        let text = parameter_text(raw, i)?;
        // The parser reads `BYTEA[]`, and would report a bad value as bad SQL.
        if *element == Type::BYTEA {
            arneb_common::array_text::parse_array_text(&text)
                .map_err(|why| parameter_error("22P02", why))?
                .iter()
                .flatten()
                .all(|item| arneb_common::pg_bytea::parse(item).is_some())
                .then_some(())
                .ok_or_else(|| invalid_parameter_text(element))?;
        }
        text
    };
    Ok(Some(format!(
        "CAST('{}' AS {sql_type}[])",
        text.replace('\'', "''")
    )))
}

/// Why a binary array was refused.
#[derive(Debug)]
enum BadArray {
    /// A text element that is not [`valid_text`].
    Encoding(String),
    Other(String),
}

impl From<String> for BadArray {
    fn from(why: String) -> Self {
        Self::Other(why)
    }
}

/// Elements of a one-dimensional binary array, each in its PostgreSQL text
/// form, `None` for NULL.
fn decode_binary_array(raw: &[u8], element: &Type) -> Result<Vec<Option<String>>, BadArray> {
    fn take<'a>(raw: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
        if raw.len() < n {
            return Err("truncated binary array".to_owned());
        }
        let (head, tail) = raw.split_at(n);
        *raw = tail;
        Ok(head)
    }
    fn int(raw: &mut &[u8]) -> Result<i32, String> {
        Ok(i32::from_be_bytes(take(raw, 4)?.try_into().unwrap()))
    }
    let mut rest = raw;
    let ndim = int(&mut rest)?;
    let _has_nulls = int(&mut rest)?;
    let element_oid = int(&mut rest)?;
    if u32::try_from(element_oid).ok() != Some(element.oid()) {
        return Err(format!(
            "binary array holds element type {element_oid}, declared {}",
            element.name()
        )
        .into());
    }
    match ndim {
        0 => return Ok(Vec::new()),
        1 => {}
        _ => {
            return Err("multidimensional arrays are not supported"
                .to_owned()
                .into())
        }
    }
    let len = int(&mut rest)?;
    let _lower_bound = int(&mut rest)?;
    let len = usize::try_from(len).map_err(|_| "negative array length".to_owned())?;
    let pg_epoch = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .ok_or_else(|| "internal: epoch".to_owned())?;
    let mut out = Vec::with_capacity(len.min(raw.len()));
    for _ in 0..len {
        let n = int(&mut rest)?;
        if n < 0 {
            out.push(None);
            continue;
        }
        let bytes = take(&mut rest, n as usize)?;
        let bad = || format!("bad binary {} element", element.name());
        let text = match *element {
            Type::INT2 => i16::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::INT4 => i32::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::INT8 => i64::from_be_bytes(bytes.try_into().map_err(|_| bad())?).to_string(),
            Type::FLOAT4 => float_text(f64::from(f32::from_be_bytes(
                bytes.try_into().map_err(|_| bad())?,
            ))),
            Type::FLOAT8 => float_text(f64::from_be_bytes(bytes.try_into().map_err(|_| bad())?)),
            Type::BOOL => match bytes {
                [0] => "false".to_owned(),
                [1] => "true".to_owned(),
                _ => return Err(bad().into()),
            },
            Type::TEXT | Type::VARCHAR | Type::BPCHAR => {
                valid_text(bytes).map_err(BadArray::Encoding)?
            }
            Type::BYTEA => crate::encoding::format_bytea(bytes),
            Type::DATE => {
                let days = i32::from_be_bytes(bytes.try_into().map_err(|_| bad())?);
                pg_epoch
                    .date()
                    .checked_add_signed(chrono::Duration::days(i64::from(days)))
                    .ok_or_else(bad)?
                    .to_string()
            }
            Type::TIMESTAMP | Type::TIMESTAMPTZ => {
                let micros = i64::from_be_bytes(bytes.try_into().map_err(|_| bad())?);
                pg_epoch
                    .checked_add_signed(chrono::Duration::microseconds(micros))
                    .ok_or_else(bad)?
                    .format("%Y-%m-%d %H:%M:%S%.f")
                    .to_string()
            }
            _ => return Err(bad().into()),
        };
        out.push(Some(text));
    }
    Ok(out)
}

/// A float in PostgreSQL's text form (`NaN`, `Infinity`, `-Infinity`).
fn float_text(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_owned()
    } else if v.is_infinite() {
        if v > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else {
        v.to_string()
    }
}

/// `text` as an inlined numeric literal, when it is a plain finite decimal
/// number; `None` otherwise (`inf`, `nan` and anything else that Rust's
/// float parser accepts but SQL would read as an identifier).
fn numeric_literal(text: &str) -> Option<String> {
    let plain = text
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'));
    match text.parse::<f64>() {
        Ok(v) if plain && v.is_finite() => Some(signed_literal(text.to_string())),
        _ => None,
    }
}

/// Parse at the declared precision so rounding happens once, including
/// near the smallest subnormal and the largest finite value.
fn parse_float<T: std::str::FromStr + Copy + Into<f64>>(text: &str, ty: &Type) -> PgWireResult<T> {
    let value = text
        .parse::<T>()
        .map_err(|_: T::Err| invalid_parameter_text(ty))?;

    // Rust rounds out-of-range numbers to infinity or signed zero.
    // Explicit infinities and zeros with nonzero exponents are valid.
    let unsigned = text.trim_start_matches(['+', '-']);
    let number = value.into();

    let overflow = number.is_infinite()
        && !unsigned.eq_ignore_ascii_case("inf")
        && !unsigned.eq_ignore_ascii_case("infinity");

    let underflow = number == 0.0
        && unsigned
            .bytes()
            .take_while(|b: &u8| !matches!(b, b'e' | b'E'))
            .any(|b: u8| matches!(b, b'1'..=b'9'));

    if overflow || underflow {
        return Err(parameter_out_of_range(ty));
    }

    Ok(value)
}

fn bool_literal(value: bool) -> String {
    if value { "TRUE" } else { "FALSE" }.to_string()
}

fn timestamp_literal(value: chrono::NaiveDateTime) -> String {
    format!("TIMESTAMP '{}'", value.format("%Y-%m-%d %H:%M:%S%.f"))
}

/// Plan a SQL string (without executing) to obtain output column schema.
async fn plan_for_schema(
    sql: &str,
    catalog_manager: &CatalogManager,
) -> Result<Vec<pgwire::api::results::FieldInfo>, PgWireError> {
    let statement = arneb_sql_parser::parse(sql).map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    let planner = QueryPlanner::new(catalog_manager)
        .with_constant_evaluator(arneb_execution::evaluate_constant);
    let plan = planner
        .plan_statement(&statement)
        .await
        .map_err(|e| arneb_error_to_pg_error(&e.into()))?;
    Ok(column_info_to_field_info(&plan.schema()))
}

/// Plan the unbound statement for Describe and Bind, returning its result
/// fields and the parameter types known to the analyzer.
async fn plan_for_describe(
    statement: &StoredStatement<Arc<ParameterTemplate>>,
    catalog_manager: &CatalogManager,
) -> Result<(Vec<pgwire::api::results::FieldInfo>, InferredTypes), ArnebError> {
    use arneb_common::types::DataType;

    let parsed = arneb_sql_parser::parse(statement.statement.sql())?;

    // A declared operand can constrain an undeclared sibling during Describe.
    let mut declared_types = InferredTypes::new();

    for (i, ty) in statement.parameter_types.iter().enumerate() {
        let ty = match ty {
            Some(Type::INT2) => DataType::Int16,
            Some(Type::INT4) => DataType::Int32,
            Some(Type::INT8) => DataType::Int64,
            Some(Type::TEXT | Type::VARCHAR | Type::BPCHAR) => DataType::Utf8,
            Some(Type::FLOAT4) => DataType::Float32,
            Some(Type::FLOAT8) => DataType::Float64,
            Some(Type::BYTEA) => DataType::Binary,
            _ => continue,
        };

        declared_types.insert(i + 1, ty);
    }

    let planner = QueryPlanner::new(catalog_manager)
        .for_describe()
        .with_constant_evaluator(arneb_execution::evaluate_constant)
        .with_parameter_types(declared_types);

    let (plan, ctx) = planner.plan_statement_with_context(&parsed).await?;

    let mut fields = column_info_to_field_info(&plan.schema());

    // A later use of a parameter can determine its type. Only restore
    // direct projections so explicit SQL casts keep their result types.
    if !statement.parameter_types.is_empty() || !ctx.param_types.is_empty() {
        for (column, field) in fields.iter_mut().enumerate() {
            let Some(index) = projected_parameter(&plan, column) else {
                continue;
            };

            let ty = parameter_type(statement, &ctx.param_types, index);

            if is_exact_numeric(&ty) && field.datatype() != &ty {
                *field = crate::encoding::rebuild_field(field, ty, FieldFormat::Text);
            }
        }
    }

    Ok((fields, ctx.param_types))
}

/// Follow only forwarded columns to their zero-based parameter slot.
/// SELECT DISTINCT groups by the projected columns in the logical plan.
fn projected_parameter(mut plan: &arneb_planner::LogicalPlan, mut column: usize) -> Option<usize> {
    use arneb_planner::{LogicalPlan, PlanExpr};

    loop {
        let (input, expr) = match plan {
            LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Filter { input, .. } => {
                plan = input;
                continue;
            }
            LogicalPlan::Projection { input, exprs, .. } => (input, exprs.get(column)?),
            LogicalPlan::Aggregate {
                input, group_by, ..
            } => (input, group_by.get(column)?),
            _ => return None,
        };

        match expr {
            PlanExpr::Parameter { index, .. } => return index.checked_sub(1),
            PlanExpr::Column { index, .. } => {
                column = *index;
                plan = input;
            }
            _ => return None,
        }
    }
}

/// Binary parameters distinguish timestamps with and without a time zone.
fn arneb_type_to_pg_param_type(t: &arneb_common::types::DataType) -> Type {
    use arneb_common::types::DataType as DT;
    match t {
        DT::Timestamp {
            timezone: Some(_), ..
        } => Type::TIMESTAMPTZ,
        _ => crate::encoding::datatype_to_pg_type(t),
    }
}

/// Cache the SQL and its numbered placeholders for the lifetime of a PG statement.
/// The connection handler resolves parameter and result types at Describe time.
pub struct PgQueryParser;

#[async_trait]
impl QueryParser for PgQueryParser {
    type Statement = Arc<ParameterTemplate>;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let template =
            ParameterTemplate::numbered(sql).map_err(|e| arneb_error_to_pg_error(&e.into()))?;

        Ok(Some(Arc::new(template)))
    }

    fn get_parameter_types(&self, _: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(Vec::new())
    }

    fn get_result_schema(
        &self,
        _: &Self::Statement,
        _: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(Vec::new())
    }
}

#[async_trait]
impl ExtendedQueryHandler for ConnectionHandler {
    type Statement = Arc<ParameterTemplate>;
    type QueryParser = PgQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(PgQueryParser)
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let entry = client
            .portal_store()
            .get_statement(name)
            .ok_or_else(|| PgWireError::StatementNotFound(name.to_owned()))?;

        let expected = match &entry {
            Entry::Value(statement) => parameter_slots(statement)?,
            Entry::Empty => 0,
        };

        let supplied = message.parameters.len();
        let formats = message.parameter_format_codes.len();

        let invalid_bind = |detail| parameter_error("08P01", detail);

        if supplied != expected {
            return Err(invalid_bind(format!(
                "bind message supplies {supplied} parameters, but prepared statement {name:?} requires {expected}"
            )));
        }

        if formats > 1 && formats != supplied {
            return Err(invalid_bind(format!(
                "bind message has {formats} parameter formats but {supplied} parameters"
            )));
        }

        validate_format_codes(&message.parameter_format_codes, "parameter")?;

        match entry {
            Entry::Value(statement) => {
                let mut portal = Portal::try_new(&message, statement)?;

                // pgwire converts a single unknown result code to text.
                // Keep the original code so Execute can report 22023.
                if let [code] = message.result_column_format_codes.as_slice() {
                    if !is_supported_format_code(*code) {
                        portal.result_column_format =
                            Format::Individual(message.result_column_format_codes);
                    }
                }

                client.portal_store().put_portal(Arc::new(portal));
            }
            Entry::Empty => {
                let name = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);

                client.portal_store().put_empty_portal(name);
            }
        }

        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;

        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let format = &portal.result_column_format;

        if let Format::Individual(codes) = format {
            validate_format_codes(codes, "result")?;
        }

        let catalog_manager = self.session_catalog(client)?;

        let bound = self.bind_portal(&*client, portal).await?;
        let trimmed = bound.sql.trim();

        if trimmed.is_empty() {
            return Ok(Response::EmptyQuery);
        }

        tracing::debug!(
            query = bound.template.unwrap_or(trimmed),
            "processing extended query"
        );

        if let Some(response) = self.session_command(client, trimmed, format) {
            return response;
        }

        // Intercept session commands and metadata queries
        if let Some(meta_result) = self
            .intercept(client, trimmed, bound.template, &catalog_manager)
            .await
        {
            return metadata_to_response(meta_result?, format);
        }

        let source = SourceFile::new("<query>", trimmed);
        let result = self
            .run_statement(client, trimmed, bound.template, &catalog_manager)
            .await?;

        match result {
            Ok((plan, _)) if arneb_engine::CommandExec::of(&plan).is_some() => {
                let command = arneb_engine::CommandExec::of(&plan).expect("checked above");
                Ok(command_response(command))
            }
            Ok((plan, batches)) => {
                let columns = plan.schema();
                let field_info = with_result_formats(column_info_to_field_info(&columns), format)?;

                let field_info = self
                    .fields_as_described(&*client, portal, bound.description, field_info)
                    .await?;
                let schema = Arc::new(field_info);
                let (rows, _row_count) = encode_record_batches(&schema, &batches)?;
                let data_row_stream = stream::iter(rows);
                Ok(Response::Query(QueryResponse::new(schema, data_row_stream)))
            }
            Err(err) => Err(arneb_error_to_pg_error_with_source(&err, Some(&source))),
        }
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.describe_statement(client, target).await
    }

    async fn do_describe_portal<C>(
        &self,
        client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let catalog_manager = self.session_catalog(client)?;

        let bound = self.bind_portal(&*client, target).await?;
        let trimmed = bound.sql.trim();

        if trimmed.is_empty() {
            return Ok(DescribePortalResponse::no_data());
        }

        let read = crate::pg_catalog::catalog_read(bound.template.unwrap_or(trimmed));

        match self
            .describe_intercept(client, trimmed, bound.template, &catalog_manager, &read)
            .await
        {
            Some(Ok(crate::metadata::MetadataResponse::Query(fields, _))) => {
                return Ok(DescribePortalResponse::new(describe_formats(
                    metadata_fields(&fields),
                    &target.result_column_format,
                )));
            }
            Some(Ok(crate::metadata::MetadataResponse::Command(_))) => {
                return Ok(DescribePortalResponse::no_data());
            }
            Some(Err(error)) => return Err(error),
            None => {}
        }

        let runtime = runtime_queries::runtime_catalog_for_describe(trimmed);
        let catalog = runtime.as_ref().unwrap_or(&catalog_manager);

        let fields = match plan_for_schema(trimmed, catalog).await {
            Ok(fields) => fields,
            Err(error) if runtime.is_some() => return Err(error),
            Err(_) => Vec::new(),
        };

        let fields = describe_formats(fields, &target.result_column_format);

        let fields = self
            .fields_as_described(&*client, target, bound.description, fields)
            .await?;

        Ok(DescribePortalResponse::new(fields))
    }
}

/// A portal's columns with the result formats its Bind asked for, as
/// Describe Portal reports them. A format count that does not match is
/// left for Execute to refuse, so a planning error is not masked here.
fn describe_formats(fields: Vec<FieldInfo>, format: &Format) -> Vec<FieldInfo> {
    match with_result_formats(fields.clone(), format) {
        Ok(formatted) => formatted,
        Err(_) => fields,
    }
}

/// A DDL or DML statement's result as PostgreSQL's command tag:
/// `CREATE TABLE`, `INSERT 0 3`, `DELETE 2`, `SELECT 5` (CTAS), ...
fn command_response(command: &arneb_engine::CommandExec) -> Response {
    let tag = pgwire::api::results::Tag::new(command.tag);
    let tag = match command.rows {
        Some(rows) if command.tag == "INSERT" => tag.with_oid(0).with_rows(rows as usize),
        Some(rows) => tag.with_rows(rows as usize),
        None => tag,
    };
    Response::Execution(tag)
}

fn metadata_fields(fields: &[FieldRef]) -> Vec<FieldInfo> {
    fields
        .iter()
        .map(|field: &FieldRef| {
            let pg_type = arrow_type_to_pg(field.data_type());

            FieldInfo::new(field.name().clone(), None, None, pg_type, FieldFormat::Text)
        })
        .collect()
}

/// A metadata query or session command as a pgwire response, in the result
/// `format` the client asked for (text for the simple protocol).
fn metadata_to_response(
    resp: crate::metadata::MetadataResponse,
    format: &Format,
) -> PgWireResult<Response> {
    match resp {
        crate::metadata::MetadataResponse::Query(fields, batches) => {
            let schema = Arc::new(with_result_formats(metadata_fields(&fields), format)?);
            let (rows, _) = encode_record_batches(&schema, &batches)?;

            Ok(Response::Query(QueryResponse::new(
                schema,
                stream::iter(rows),
            )))
        }
        crate::metadata::MetadataResponse::Command(tag) => {
            Ok(Response::Execution(pgwire::api::results::Tag::new(&tag)))
        }
    }
}

#[cfg(test)]
mod tests {
    fn binary_array(oid: i32, elements: &[Option<&[u8]>]) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [1i32, 1, oid, elements.len() as i32, 1] {
            out.extend_from_slice(&v.to_be_bytes());
        }
        for e in elements {
            match e {
                Some(b) => {
                    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    out.extend_from_slice(b);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out
    }

    #[test]
    fn binary_arrays_decode_to_postgres_text() {
        let ints = binary_array(
            20,
            &[
                Some(&1i64.to_be_bytes()),
                None,
                Some(&(-3i64).to_be_bytes()),
            ],
        );
        assert_eq!(
            decode_binary_array(&ints, &Type::INT8).unwrap(),
            [Some("1".to_string()), None, Some("-3".to_string())]
        );
        let text = binary_array(25, &[Some(b"a b"), Some(b"")]);
        assert_eq!(
            decode_binary_array(&text, &Type::TEXT).unwrap(),
            [Some("a b".to_string()), Some(String::new())]
        );
        // 2000-01-02 and 2000-01-01 00:00:01.5.
        let dates = binary_array(1082, &[Some(&1i32.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&dates, &Type::DATE).unwrap(),
            [Some("2000-01-02".to_string())]
        );
        let stamps = binary_array(1114, &[Some(&1_500_000i64.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&stamps, &Type::TIMESTAMP).unwrap(),
            [Some("2000-01-01 00:00:01.500".to_string())]
        );
        let floats = binary_array(701, &[Some(&f64::NAN.to_be_bytes())]);
        assert_eq!(
            decode_binary_array(&floats, &Type::FLOAT8).unwrap(),
            [Some("NaN".to_string())]
        );
        // Empty array: ndim 0.
        let mut empty = Vec::new();
        for v in [0i32, 0, 20] {
            empty.extend_from_slice(&v.to_be_bytes());
        }
        assert!(decode_binary_array(&empty, &Type::INT8).unwrap().is_empty());
    }

    #[test]
    fn binary_arrays_reject_mismatches_and_truncation() {
        let ints = binary_array(20, &[Some(&1i64.to_be_bytes())]);
        assert!(decode_binary_array(&ints, &Type::INT4).is_err());
        assert!(decode_binary_array(&ints[..ints.len() - 3], &Type::INT8).is_err());
        let two_dims = {
            let mut a = binary_array(20, &[]);
            a[..4].copy_from_slice(&2i32.to_be_bytes());
            a
        };
        assert!(decode_binary_array(&two_dims, &Type::INT8).is_err());
    }

    /// A kill that lands after an INSERT's work completed but before
    /// `finish`: the kill is not applied and the statement reports its
    /// real result (PostgreSQL never reports a cancel after commit).
    #[tokio::test]
    async fn a_kill_after_a_write_completed_is_not_applied() {
        use arneb_scheduler::{KillOutcome, QueryState};

        let engine = crate::test_support::statement_engine(None);
        let tracker = engine.query_tracker();
        let (mut tracked, switch) = start_statement(
            &engine,
            "INSERT INTO t SELECT 1",
            Some("bob".into()),
            Default::default(),
        );

        tracked.advance_to(QueryState::Running).unwrap();
        let id = tracked.id;

        assert_eq!(switch.guard(async { "committed" }).await, Some("committed"));

        // The window between completed work and recording its outcome.
        assert_eq!(
            tracker.kill_query(&id, "root").await.unwrap(),
            KillOutcome::NotApplied {
                state: QueryState::Running
            }
        );

        tracked.complete(Outcome::Finished(1));
        let info = tracker.get_query(&id).unwrap();
        assert_eq!(info.state, QueryState::Finished);
        assert_eq!(info.rows, Some(1));
    }

    /// A kill before the statement's work starts (the canceller is
    /// registered at receipt) stops all of it: the work never runs.
    #[tokio::test]
    async fn a_kill_before_the_work_starts_stops_it() {
        use arneb_scheduler::{KillOutcome, QueryState};

        let engine = crate::test_support::statement_engine(None);
        let tracker = engine.query_tracker();
        let (mut tracked, switch) = start_statement(
            &engine,
            "INSERT INTO t SELECT 1",
            Some("bob".into()),
            Default::default(),
        );
        let id = tracked.id;

        assert_eq!(
            tracker.kill_query(&id, "root").await.unwrap(),
            KillOutcome::Killed {
                was: QueryState::Queued
            }
        );
        let ran = std::sync::atomic::AtomicBool::new(false);

        let out = switch
            .guard(async { ran.store(true, std::sync::atomic::Ordering::SeqCst) })
            .await;
        assert_eq!(out, None);
        assert!(
            !ran.load(std::sync::atomic::Ordering::SeqCst),
            "the work ran"
        );

        tracked.complete(Outcome::Cancelled);
        assert_eq!(tracker.get_query(&id).unwrap().state, QueryState::Cancelled);
        match user_cancelled() {
            PgWireError::UserError(e) => assert_eq!(e.code, "57014"),
            other => panic!("{other:?}"),
        }
    }

    use super::*;
    use arneb_connectors::ConnectorRegistry;
    use arneb_execution::ExecutionContext;
    use arneb_planner::LogicalPlan;
    use arrow::datatypes::DataType as ArrowDataType;

    #[test]
    fn binary_numeric_literals_are_exact_and_report_invalid_inputs() {
        let words = |values: &[u16]| {
            values
                .iter()
                .flat_map(|v| v.to_be_bytes())
                .collect::<Vec<_>>()
        };

        let value = words(&[2, 0, 0x4000, 4, 12, 3400]);

        assert_eq!(
            binary_numeric_literal(&value).unwrap(),
            "DECIMAL '-12.3400'"
        );

        for (input, expected) in [
            (words(&[0]), "22P03"),
            (words(&[1, 0, 0, 0]), "22P03"),
            (words(&[1, 0, 0, 0, 10000]), "22P03"),
            (words(&[0, 0, 0x1000, 0]), "22P03"),
            (words(&[1, 10, 0, 0, 1]), "22003"),
            (words(&[0, 0, 0, 39]), "22003"),
            (words(&[0, 0, 0xC000, 0]), "0A000"),
            (words(&[0, 0, 0xD000, 0]), "0A000"),
        ] {
            let PgWireError::UserError(err) = binary_numeric_literal(&input).unwrap_err() else {
                panic!("expected a PostgreSQL error");
            };

            assert_eq!(err.code, expected);
        }
    }

    #[test]
    fn an_inlined_number_cannot_start_a_comment_or_become_an_identifier() {
        assert_eq!(numeric_literal("5").as_deref(), Some("5"));
        assert_eq!(numeric_literal("1.5e3").as_deref(), Some("1.5e3"));
        assert_eq!(numeric_literal("-1").as_deref(), Some("(-1)"));
        for text in ["inf", "-inf", "nan", "NaN", "Infinity", "1 --", "0x10"] {
            assert_eq!(numeric_literal(text), None, "{text}");
        }
        assert_eq!(signed_literal("-7".to_string()), "(-7)");
    }

    use arneb_common::types::{ColumnInfo, DataType};
    use arrow::array::Int64Array;
    use arrow::datatypes::{Field, Schema};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockDistributedExecutor {
        batches: Vec<arrow::record_batch::RecordBatch>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl DistributedExecutor for MockDistributedExecutor {
        async fn execute(
            &self,
            _plan: LogicalPlan,
            _exec_ctx: &ExecutionContext,
        ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.batches.clone())
        }

        fn has_workers(&self) -> bool {
            true
        }
    }

    fn col(name: &str, data_type: DataType) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
        }
    }

    /// A statement executes with the connector that matches the provider it
    /// was planned with: a catalog swapped while it plans (here, while the
    /// planner awaits the catalog's schema lookup) does not hand it the new
    /// connector.
    #[tokio::test]
    async fn a_catalog_swapped_while_planning_keeps_the_planned_connector() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };

        /// `inner`, whose first schema lookup reports `entered` and then
        /// waits for `release`.
        #[derive(Debug)]
        struct Gated {
            inner: Arc<MemoryCatalog>,
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            gated: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl arneb_catalog::CatalogProvider for Gated {
            async fn schema_names(&self) -> Vec<String> {
                self.inner.schema_names().await
            }
            async fn schema(&self, name: &str) -> Option<Arc<dyn arneb_catalog::SchemaProvider>> {
                if !self.gated.swap(true, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                self.inner.schema(name).await
            }
        }

        let catalog_of = |rows: Vec<i64>| {
            let batch = arrow::record_batch::RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "k",
                    ArrowDataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(rows))],
            )
            .unwrap();
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "t",
                Arc::new(MemoryTable::new(
                    vec![col("k", DataType::Int64)],
                    vec![batch],
                )),
            );
            let catalog = Arc::new(MemoryCatalog::new());
            catalog.register_schema("default", schema);
            catalog
        };
        let old = catalog_of(vec![1, 2, 3]);
        let (entered, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let manager = Arc::new(CatalogManager::new("memory", "default"));
        manager.register_catalog(
            "c",
            Arc::new(Gated {
                inner: Arc::clone(&old),
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                gated: std::sync::atomic::AtomicBool::new(false),
            }),
        );
        let registry = Arc::new(ConnectorRegistry::new());
        registry.register("c", Arc::new(MemoryConnectorFactory::new(old, "default")));
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());

        let running = tokio::spawn({
            let (manager, registry) = (Arc::clone(&manager), Arc::clone(&registry));
            async move {
                execute_query(
                    "SELECT count(*) FROM c.default.t",
                    &manager,
                    &registry,
                    None,
                    &pool,
                )
                .await
                .map(|(_, batches)| batches)
            }
        });
        entered.notified().await;
        // The runtime change: a new provider and connector, swapped together.
        let new = catalog_of((1..=10).collect());
        registry.swap(|| {
            registry.register(
                "c",
                Arc::new(MemoryConnectorFactory::new(Arc::clone(&new), "default")),
            );
            manager.register_catalog("c", new);
        });
        release.notify_one();
        let batches = running.await.unwrap().unwrap();
        let count = batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .unwrap()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 3, "the planned (old) catalog's connector was used");
    }

    /// A distributed statement hands its executor the version tag of the
    /// registry it pinned at the start, so its tasks name the catalog set
    /// it was planned with even if the set changes meanwhile.
    #[tokio::test]
    async fn a_distributed_statement_carries_its_pinned_catalog_version() {
        struct Recording(std::sync::Mutex<Vec<Option<(u64, u64)>>>);
        #[async_trait]
        impl DistributedExecutor for Recording {
            async fn execute(
                &self,
                _plan: LogicalPlan,
                exec_ctx: &ExecutionContext,
            ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
                self.0
                    .lock()
                    .unwrap()
                    .push(exec_ctx.catalog_version().map(|v| (v.epoch, v.generation)));
                Ok(Vec::new())
            }
            fn has_workers(&self) -> bool {
                true
            }
        }
        let manager = CatalogManager::new("memory", "default");
        let registry = ConnectorRegistry::new();
        registry.set_version(Some(arneb_common::CatalogVersion {
            epoch: 3,
            generation: 7,
            ..Default::default()
        }));
        let executor = Recording(Default::default());
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        execute_query("SELECT 1", &manager, &registry, Some(&executor), &pool)
            .await
            .unwrap();
        assert_eq!(*executor.0.lock().unwrap(), vec![Some((3, 7))]);
    }

    /// Regression: COUNT / MIN / MAX over a filter that matches nothing used
    /// to fail with "expected Int64 but found Null".
    #[tokio::test]
    async fn global_aggregate_over_filter_matching_nothing_returns_typed_nulls() {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };

        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "o_orderkey",
                ArrowDataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let table = MemoryTable::new(vec![col("o_orderkey", DataType::Int64)], vec![batch]);
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("orders", Arc::new(table));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let catalog_manager = CatalogManager::new("memory", "default");
        catalog_manager.register_catalog("memory", catalog.clone());
        let registry = ConnectorRegistry::new();
        registry.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());

        let (_, batches) = execute_query(
            "SELECT count(*), min(o_orderkey), max(o_orderkey) FROM orders \
             WHERE o_orderkey > 99999999",
            &catalog_manager,
            &registry,
            None,
            &pool,
        )
        .await
        .unwrap();

        let rows: Vec<_> = batches.iter().filter(|b| b.num_rows() > 0).collect();
        assert_eq!(rows.len(), 1);
        let b = rows[0];
        assert_eq!(b.num_rows(), 1);
        let count = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(count.value(0), 0);
        for i in [1, 2] {
            assert_eq!(b.column(i).data_type(), &ArrowDataType::Int64);
            assert!(b.column(i).is_null(0));
        }
    }

    // -- End-to-end three-valued (Kleene) boolean logic -------------------

    /// Runs `sql` against a memory table `t(a INT NULL, b BOOLEAN NULL)` with
    /// rows (1, TRUE), (NULL, FALSE), (3, NULL), (NULL, NULL), (5, FALSE) and
    /// returns the first non-empty batch.
    async fn kleene_query(sql: &str) -> arrow::record_batch::RecordBatch {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::{BooleanArray, Int32Array};
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("a", arrow::datatypes::DataType::Int32, true),
            Field::new("b", arrow::datatypes::DataType::Boolean, true),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    None,
                    Some(3),
                    None,
                    Some(5),
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    None,
                    Some(false),
                ])),
            ],
        )
        .unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![col("a", DataType::Int32), col("b", DataType::Boolean)],
            vec![batch],
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));

        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .unwrap_or_else(|| panic!("no rows: {sql}"))
    }

    #[tokio::test]
    async fn where_is_null_or_uses_kleene_logic() {
        // Rows 1, 2, 4 qualify. Row 4 is `TRUE OR NULL` = TRUE (non-Kleene
        // OR returned NULL and dropped it). Row 3 is `FALSE OR NULL` = NULL.
        let batch = kleene_query("SELECT count(*) FROM t WHERE a IS NULL OR b").await;
        let n = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) should be Int64")
            .value(0);
        assert_eq!(n, 3);
    }

    #[tokio::test]
    async fn select_null_boolean_literals_use_kleene_logic() {
        use arrow::array::{Array, BooleanArray};
        let batch =
            kleene_query("SELECT NULL OR TRUE, NULL AND FALSE, NULL AND TRUE, NULL OR FALSE").await;
        let cell = |i: usize| -> Option<bool> {
            let c = batch.column(i);
            if c.is_null(0) {
                return None;
            }
            Some(
                c.as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap_or_else(|| panic!("column {i} is {:?}", c.data_type()))
                    .value(0),
            )
        };
        assert_eq!(cell(0), Some(true), "NULL OR TRUE");
        assert_eq!(cell(1), Some(false), "NULL AND FALSE");
        assert_eq!(cell(2), None, "NULL AND TRUE");
        assert_eq!(cell(3), None, "NULL OR FALSE");
    }

    #[tokio::test]
    async fn nested_loop_join_null_condition_does_not_match() {
        // a = (1, NULL, 3, NULL, 5): only (1,3), (1,5), (3,5) satisfy a < a.
        let count = |b: arrow::record_batch::RecordBatch| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };
        let inner = kleene_query("SELECT count(*) FROM t t1 JOIN t t2 ON t1.a < t2.a").await;
        assert_eq!(count(inner), 3);
        // Plus one NULL-extended row each for 5 and the two NULLs.
        let left = kleene_query("SELECT count(*) FROM t t1 LEFT JOIN t t2 ON t1.a < t2.a").await;
        assert_eq!(count(left), 6);
    }

    // -- End-to-end: comparisons with a NULL literal ----------------------

    /// Memory table `t(a INT NULL)` with rows 1, NULL, 3.
    fn null_cmp_memory_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            arrow::datatypes::DataType::Int32,
            true,
        )]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(arrow::array::Int32Array::from(vec![
                Some(1),
                None,
                Some(3),
            ]))],
        )
        .unwrap();
        let table = Arc::new(MemoryTable::new(
            vec![col("a", DataType::Int32)],
            vec![batch],
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let catalog_manager = CatalogManager::new("memory", "default");
        catalog_manager.register_catalog("memory", catalog);
        let registry = ConnectorRegistry::new();
        registry.register("memory", Arc::new(factory));
        (catalog_manager, registry)
    }

    async fn run_sql(
        sql: &str,
        cm: &CatalogManager,
        reg: &ConnectorRegistry,
    ) -> arrow::record_batch::RecordBatch {
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, cm, reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        batches
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .unwrap_or_else(|| panic!("no rows: {sql}"))
    }

    #[tokio::test]
    async fn comparison_with_null_literal_is_unknown_not_folded() {
        use arrow::array::Array;
        let (cm, reg) = null_cmp_memory_env();
        // A comparison with NULL is NULL, so it never passes a WHERE clause.
        for pred in ["NULL = NULL", "NULL <> NULL", "NULL < NULL", "NULL >= NULL"] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            let batch = run_sql(&sql, &cm, &reg).await;
            let n = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count(*) should be Int64")
                .value(0);
            assert_eq!(n, 0, "{pred}");
        }
        let batch = run_sql("SELECT NULL = NULL, NULL <> NULL, 1 = 1", &cm, &reg).await;
        assert!(batch.column(0).is_null(0), "NULL = NULL");
        assert!(batch.column(1).is_null(0), "NULL <> NULL");
        assert!(!batch.column(2).is_null(0), "1 = 1");
    }

    fn count_of(batch: &arrow::record_batch::RecordBatch) -> i64 {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) should be Int64")
            .value(0)
    }

    #[tokio::test]
    async fn untyped_null_operand_coerces_end_to_end() {
        use arrow::array::Array;
        let (cm, reg) = null_cmp_memory_env();
        let batch = run_sql("SELECT 1 = NULL, NULL < 2, 1 + NULL", &cm, &reg).await;
        for i in 0..3 {
            assert!(batch.column(i).is_null(0), "column {i}");
        }
        // t.a is (1, NULL, 3).
        for (pred, expected) in [
            ("a = NULL", 0),
            ("NULL <> a", 0),
            ("a + NULL > 1", 0),
            ("a IN (1, NULL)", 1),
            ("a BETWEEN 0 AND NULL", 0),
            ("a IS NULL", 1),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            assert_eq!(
                count_of(&run_sql(&sql, &cm, &reg).await),
                expected,
                "{pred}"
            );
        }
        let batch = run_sql(
            "SELECT CASE WHEN a = 1 THEN a ELSE NULL END, COALESCE(NULL, a) FROM t",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(batch.column(0).null_count(), 2);
        assert_eq!(batch.column(1).null_count(), 1);
    }

    /// `count(*)` reads no column, so column pruning drops every column a
    /// branch carries. Each branch must still report its row count, also
    /// when it starts from a constant `SELECT` (an empty-schema `OneRow`).
    #[tokio::test]
    async fn count_star_keeps_row_count_when_no_column_is_read() {
        let (cm, reg) = null_cmp_memory_env();
        // t.a is (1, NULL, 3).
        for (sql, expected) in [
            ("SELECT count(*) FROM t", 3),
            ("SELECT count(*) FROM (SELECT a + 1 AS b FROM t) s", 3),
            ("SELECT count(*)", 1),
            ("SELECT count(*) FROM (SELECT 1 AS x) s", 1),
            ("SELECT count(*) FROM (SELECT 1 AS x) s WHERE 1 = 1", 1),
            (
                "SELECT count(*) FROM (SELECT 1 AS x) a CROSS JOIN (SELECT 2 AS y) b",
                1,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 3) a \
                 CROSS JOIN (SELECT 2 AS y) b",
                2,
            ),
            ("SELECT count(*) FROM t CROSS JOIN (SELECT 1 AS x) s", 3),
            ("SELECT count(*) FROM (SELECT 1 AS x) s CROSS JOIN t", 3),
            (
                "SELECT count(*) FROM t JOIN (SELECT 1 AS x) s ON t.a = s.x",
                1,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) s",
                3,
            ),
            (
                "SELECT count(*) FROM (SELECT 1 AS x UNION ALL SELECT 2) a \
                 CROSS JOIN (SELECT 1 AS y UNION ALL SELECT 2 UNION ALL SELECT 3) b",
                6,
            ),
            // Unmatched left rows are NULL-extended: 1 matches, NULL and 3 do not.
            (
                "SELECT count(*) FROM t LEFT JOIN (SELECT 1 AS x) s ON t.a = s.x",
                3,
            ),
            ("SELECT count(*) FROM t t1 LEFT JOIN t t2 ON t1.a > t2.a", 3),
        ] {
            assert_eq!(count_of(&run_sql(sql, &cm, &reg).await), expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn overflowing_constant_expression_errors_instead_of_panicking() {
        let (cm, reg) = null_cmp_memory_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        use arneb_common::error::DataErrorKind;
        for (sql, expected) in [
            (
                "SELECT 9223372036854775807 + 1",
                DataErrorKind::NumericValueOutOfRange,
            ),
            (
                "SELECT 9223372036854775807 * 2",
                DataErrorKind::NumericValueOutOfRange,
            ),
            ("SELECT 1 / 0", DataErrorKind::DivisionByZero),
        ] {
            let err = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected an error: {sql}"));
            match err {
                ArnebError::Execution(ExecutionError::Data { kind, .. }) => {
                    assert_eq!(kind, expected, "{sql}")
                }
                other => panic!("{sql}: expected a data error, got {other:?}"),
            }
        }
    }

    // -- End-to-end: aggregate result types (Trino semantics) -------------

    /// Memory table `t(i BIGINT, d DECIMAL(15,2), f DOUBLE, dt DATE,
    /// ts TIMESTAMP)` with three rows over two `dt` / `ts` / `d` groups.
    fn agg_types_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_common::types::TimeUnit;
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::{Date32Array, Decimal128Array, Float64Array, TimestampMicrosecondArray};
        let cols = vec![
            col("i", DataType::Int64),
            col(
                "d",
                DataType::Decimal128 {
                    precision: 15,
                    scale: 2,
                },
            ),
            col("f", DataType::Float64),
            col("dt", DataType::Date32),
            col(
                "ts",
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: None,
                },
            ),
        ];
        let arrow_schema = Arc::new(Schema::new(
            cols.iter().cloned().map(Field::from).collect::<Vec<_>>(),
        ));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 4])),
                Arc::new(
                    Decimal128Array::from(vec![100, 100, 450])
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
                Arc::new(Float64Array::from(vec![1.5, 2.5, 4.0])),
                Arc::new(Date32Array::from(vec![10, 10, 20])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000, 1_000, 2_000])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    fn decimal_cell(batch: &arrow::record_batch::RecordBatch, i: usize) -> (i128, u8, i8) {
        let a = batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap_or_else(|| panic!("column {i} is {:?}", batch.column(i).data_type()));
        (a.value(0), a.precision(), a.scale())
    }

    fn f64_cell(batch: &arrow::record_batch::RecordBatch, i: usize) -> f64 {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap_or_else(|| panic!("column {i} is {:?}", batch.column(i).data_type()))
            .value(0)
    }

    /// AVG(integer) / AVG(double) are DOUBLE; AVG(DECIMAL(p,s)) is an exact
    /// DECIMAL(p,s). Used to fail: planner said Int64 / executor gave Float64.
    #[tokio::test]
    async fn avg_result_types_match_trino() {
        let (cm, reg) = agg_types_env();
        let b = run_sql("SELECT avg(i), avg(d), avg(f) FROM t", &cm, &reg).await;
        assert!((f64_cell(&b, 0) - 7.0 / 3.0).abs() < 1e-12);
        // (1.00 + 1.00 + 4.50) / 3 = 2.1666.. -> 2.17
        assert_eq!(decimal_cell(&b, 1), (217, 15, 2));
        assert!((f64_cell(&b, 2) - 8.0 / 3.0).abs() < 1e-12);
    }

    /// SUM(DECIMAL(p,s)) is DECIMAL(38,s) on both the planner and executor.
    #[tokio::test]
    async fn sum_decimal_is_decimal_38() {
        let (cm, reg) = agg_types_env();
        let b = run_sql(
            "SELECT sum(i), sum(d), sum(CAST(i AS DECIMAL(15,2))), sum(f) FROM t",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.value(0), 7);
        assert_eq!(decimal_cell(&b, 1), (650, 38, 2));
        assert_eq!(decimal_cell(&b, 2), (700, 38, 2));
        assert_eq!(f64_cell(&b, 3), 8.0);
    }

    /// DISTINCT aggregates grouped by DECIMAL and TIMESTAMP keys.
    #[tokio::test]
    async fn distinct_aggregate_groups_by_decimal_and_timestamp() {
        let (cm, reg) = agg_types_env();
        let b = run_sql(
            "SELECT d, ts, count(DISTINCT i) FROM t GROUP BY d, ts ORDER BY d",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(b.num_rows(), 2);
        let counts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(counts.values(), &[2, 1]);
    }

    // -- End-to-end: decimal arithmetic result types (Trino semantics) ----

    /// Memory table `t(p, disc, tax, qty DECIMAL(15,2), i BIGINT)`, the
    /// TPC-H lineitem types, with rows (1000.00, 0.05, 0.08, 17.00, 1) and
    /// (2500.50, 0.10, 0.02, 36.00, 2).
    fn decimal_arith_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::Decimal128Array;
        let dec = DataType::Decimal128 {
            precision: 15,
            scale: 2,
        };
        let cols = vec![
            col("p", dec.clone()),
            col("disc", dec.clone()),
            col("tax", dec.clone()),
            col("qty", dec),
            col("i", DataType::Int64),
        ];
        let arrow_schema = Arc::new(Schema::new(
            cols.iter().cloned().map(Field::from).collect::<Vec<_>>(),
        ));
        let d = |v: Vec<i128>| -> arrow::array::ArrayRef {
            Arc::new(
                Decimal128Array::from(v)
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            )
        };
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                d(vec![100_000, 250_050]),
                d(vec![5, 10]),
                d(vec![8, 2]),
                d(vec![1_700, 3_600]),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        // `u` is read only from subqueries in the scalar-subquery tests.
        let u_cols = vec![col("k", DataType::Int64)];
        let u_batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::from(u_cols[0].clone())])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        schema.register_table("u", Arc::new(MemoryTable::new(u_cols, vec![u_batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// TPC-H Q1 expressions on DECIMAL(15,2). Used to fail with
    /// "arithmetic_op received mismatched types Decimal128(21, 2) vs
    /// Decimal128(22, 2)".
    #[tokio::test]
    async fn decimal_q1_expressions_have_trino_types() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT p * (1 - disc), p * (1 - disc) * (1 + tax) FROM t WHERE i = 1",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (9_500_000, 31, 4)); // 950.0000
        assert_eq!(decimal_cell(&b, 1), (1_026_000_000, 38, 6)); // 1026.000000

        let b = run_sql(
            "SELECT sum(p * (1 - disc)), avg(p * (1 - disc)), \
             sum(p * (1 - disc) * (1 + tax)) FROM t",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (32_004_500, 38, 4)); // 950 + 2250.45
        assert_eq!(decimal_cell(&b, 1), (16_002_250, 31, 4));
        assert_eq!(decimal_cell(&b, 2), (3_321_459_000, 38, 6)); // 1026 + 2295.459
    }

    #[tokio::test]
    async fn decimal_with_integer_and_division() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT qty + i, qty + 1, qty * 2, p / qty, disc / 3, p % 7 FROM t WHERE i = 1",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (1_800, 22, 2)); // BIGINT -> DECIMAL(19,0)
        assert_eq!(decimal_cell(&b, 1), (1_800, 16, 2)); // literal -> DECIMAL(10,0)
        assert_eq!(decimal_cell(&b, 2), (3_400, 25, 2));
        // 58.823529411764705882|35 (Trino: DECIMAL(33,18))
        assert_eq!(decimal_cell(&b, 3), (58_823_529_411_764_705_882, 33, 18));
        // 0.0166666666666|66 rounds half up (Trino: DECIMAL(26,13))
        assert_eq!(decimal_cell(&b, 4), (166_666_666_667, 26, 13));
        assert_eq!(decimal_cell(&b, 5), (600, 12, 2)); // 1000.00 % 7
    }

    /// TPC-H Q22 shape: a DECIMAL scalar subquery used to come back as a
    /// Utf8 literal ("compare_op received mismatched types Decimal128 vs Utf8").
    #[tokio::test]
    async fn decimal_scalar_subquery_stays_decimal() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t WHERE p > (SELECT avg(p) FROM t)",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// Standalone (no workers): a scalar subquery over a table the outer
    /// query does not scan still gets that table's data source.
    #[tokio::test]
    async fn scalar_subquery_over_a_table_only_it_reads() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t WHERE i < (SELECT count(*) FROM u) - 2",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// TPC-H Q11 shape: a scalar subquery nested inside another one's
    /// expression, resolved without workers.
    #[tokio::test]
    async fn nested_scalar_subquery_is_resolved_locally() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT count(*) FROM t \
             WHERE i >= (SELECT max(k) / (SELECT count(*) FROM u) FROM u) + 1",
            &cm,
            &reg,
        )
        .await;
        let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(n.value(0), 1);
    }

    /// The full TPC-H Q11 shape: the nested subquery sits under a HAVING
    /// threshold built from an aggregate.
    #[tokio::test]
    async fn q11_shaped_having_with_nested_scalar_subquery() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT i, sum(p * qty) AS v FROM t GROUP BY i \
             HAVING sum(p * qty) > (SELECT sum(p * qty) / (SELECT count(*) FROM u) FROM t) \
             ORDER BY v DESC",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.values(), &[2]);
    }

    /// TPC-H Q15 shape: the CTE self-MAX is rewritten to a window MAX, which
    /// used to read every DECIMAL as 0.0 and so kept every row.
    #[tokio::test]
    async fn decimal_cte_max_rewrite_keeps_only_the_max_row() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "WITH r AS (SELECT i, p FROM t) \
             SELECT i FROM r WHERE p >= (SELECT MAX(p) - 0.01 FROM r)",
            &cm,
            &reg,
        )
        .await;
        let i = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(i.values(), &[2]);
    }

    // -- End-to-end: decimal literals are DECIMAL(p,s) (Trino) -----------

    #[tokio::test]
    async fn decimal_literal_is_decimal() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql("SELECT 1.5, 0.05, 1e3, -0.05", &cm, &reg).await;
        assert_eq!(decimal_cell(&b, 0), (15, 2, 1));
        assert_eq!(decimal_cell(&b, 1), (5, 2, 2));
        assert_eq!(f64_cell(&b, 2), 1000.0);
        assert_eq!(decimal_cell(&b, 3), (-5, 2, 2));
    }

    /// TPC-H Q14 (`100.00 * sum(..)`) and Q17 (`sum(..) / 7.0`) shapes are
    /// exact on DECIMAL data, with Trino's result types.
    #[tokio::test]
    async fn decimal_literal_q14_q17_shapes_are_exact() {
        let (cm, reg) = decimal_arith_env();
        let b = run_sql(
            "SELECT 100.00 * sum(p * (1 - disc)), sum(p) / 7.0, \
             100.00 * sum(p * (1 - disc)) / sum(p) FROM t",
            &cm,
            &reg,
        )
        .await;
        // 100.00 * 3200.4500 = 320045.000000
        assert_eq!(decimal_cell(&b, 0), (320_045_000_000, 38, 6));
        // 3500.50 / 7.0 = 500.07142857.. (Trino: DECIMAL(38,6))
        assert_eq!(decimal_cell(&b, 1), (500_071_429, 38, 6));
        // 320045.000000 / 3500.50 = 91.428367376...
        let (v, _, s) = decimal_cell(&b, 2);
        assert_eq!((v, s), (91_428_367, 6));
    }

    /// DECIMAL op DOUBLE is DOUBLE (Trino), so a decimal literal against a
    /// DOUBLE column keeps DOUBLE semantics; comparisons work on both types.
    #[tokio::test]
    async fn decimal_literal_with_double_and_decimal_columns() {
        let (cm, reg) = agg_types_env();
        let b = run_sql("SELECT f * 0.5, f + 0.25 FROM t WHERE i = 1", &cm, &reg).await;
        assert_eq!(f64_cell(&b, 0), 0.75);
        assert_eq!(f64_cell(&b, 1), 1.75);
        for (pred, want) in [
            ("f BETWEEN 1.5 AND 2.5", 2),
            ("f > 2.49", 2),
            ("d BETWEEN 1.00 AND 1.0", 2),
            ("d BETWEEN 0.5 AND 4.495", 2),
            ("d = 4.5", 1),
            ("d > 1", 1),
        ] {
            let sql = format!("SELECT count(*) FROM t WHERE {pred}");
            assert_eq!(count_of(&run_sql(&sql, &cm, &reg).await), want, "{pred}");
        }
        let b = run_sql(
            "SELECT CAST('1.5' AS DECIMAL(3,1)), CAST('1.5' AS DOUBLE)",
            &cm,
            &reg,
        )
        .await;
        assert_eq!(decimal_cell(&b, 0), (15, 3, 1));
        assert_eq!(f64_cell(&b, 1), 1.5);
    }

    #[tokio::test]
    async fn decimal_overflow_is_an_error() {
        let (cm, reg) = decimal_arith_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let sql =
            "SELECT CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2)) + p FROM t";
        let err = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("too large"), "{err}");
    }

    // -- End-to-end: SQL window functions (issue #104) --------------------

    /// Memory table `w(id BIGINT, grp VARCHAR NULL, v BIGINT NULL)`:
    /// (1,a,10) (2,a,20) (3,a,20) (4,b,5) (5,b,NULL) (6,NULL,7) — ties on
    /// `v` within `a`, a NULL `v`, and a NULL partition key.
    fn window_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::StringArray;
        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", ArrowDataType::Int64, false),
                Field::new("grp", ArrowDataType::Utf8, true),
                Field::new("v", ArrowDataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    Some("b"),
                    Some("b"),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(20),
                    Some(5),
                    None,
                    Some(7),
                ])),
            ],
        )
        .unwrap();
        let table = MemoryTable::new(
            vec![
                col("id", DataType::Int64),
                col("grp", DataType::Utf8),
                col("v", DataType::Int64),
            ],
            vec![batch],
        );
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("w", Arc::new(table));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog.clone());
        let reg = ConnectorRegistry::new();
        reg.register(
            "memory",
            Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        );
        (cm, reg)
    }

    /// Runs `sql` against [`window_env`] and renders every cell as a string
    /// (`NULL` for nulls), checking the declared plan schema agrees with the
    /// produced batch types.
    async fn window_rows(sql: &str) -> Vec<Vec<String>> {
        use arrow::array::Array;
        use arrow::util::display::array_value_to_string;
        let (cm, reg) = window_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (plan, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        let declared: Vec<ArrowDataType> = plan
            .schema()
            .iter()
            .map(|c| c.data_type.clone().into())
            .collect();
        let mut rows = Vec::new();
        for b in batches.iter().filter(|b| b.num_rows() > 0) {
            let produced: Vec<ArrowDataType> =
                b.columns().iter().map(|c| c.data_type().clone()).collect();
            assert_eq!(declared, produced, "declared vs produced types: {sql}");
            for r in 0..b.num_rows() {
                rows.push(
                    b.columns()
                        .iter()
                        .map(|c| {
                            if c.is_null(r) {
                                "NULL".to_string()
                            } else {
                                array_value_to_string(c, r).unwrap()
                            }
                        })
                        .collect(),
                );
            }
        }
        rows
    }

    fn rows(expected: &[&[&str]]) -> Vec<Vec<String>> {
        expected
            .iter()
            .map(|r| r.iter().map(|c| c.to_string()).collect())
            .collect()
    }

    #[tokio::test]
    async fn window_ranking_functions_without_partition() {
        // v ascending, NULLS LAST: 5(id4) 7(id6) 10(id1) 20(id2) 20(id3) NULL(id5).
        let got = window_rows(
            "SELECT id, row_number() OVER (ORDER BY v, id), rank() OVER (ORDER BY v), \
             dense_rank() OVER (ORDER BY v) FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "3", "3", "3"],
                &["2", "4", "4", "4"],
                &["3", "5", "4", "4"],
                &["4", "1", "1", "1"],
                &["5", "6", "6", "5"],
                &["6", "2", "2", "2"],
            ])
        );
    }

    #[tokio::test]
    async fn window_ranking_functions_with_partition() {
        let got = window_rows(
            "SELECT id, row_number() OVER (PARTITION BY grp ORDER BY v, id) AS rn, \
             rank() OVER (PARTITION BY grp ORDER BY v) AS r, \
             dense_rank() OVER (PARTITION BY grp ORDER BY v DESC) AS dr \
             FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "1", "1", "2"],
                &["2", "2", "2", "1"],
                &["3", "3", "2", "1"],
                &["4", "1", "1", "1"],
                &["5", "2", "2", "2"],
                &["6", "1", "1", "1"],
            ])
        );
    }

    #[tokio::test]
    async fn window_running_aggregates_include_peers() {
        // Default frame with ORDER BY is RANGE UNBOUNDED PRECEDING .. CURRENT
        // ROW: the tied v=20 rows (and the NULL peer group) share one value.
        // sum(bigint) is BIGINT, as in Trino and the GROUP BY form.
        let got = window_rows(
            "SELECT id, sum(v) OVER (ORDER BY v), count(v) OVER (ORDER BY v), \
             count(*) OVER (ORDER BY v) FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "22", "3", "3"],
                &["2", "62", "5", "5"],
                &["3", "62", "5", "5"],
                &["4", "5", "1", "1"],
                &["5", "62", "5", "6"],
                &["6", "12", "2", "2"],
            ])
        );
    }

    #[tokio::test]
    async fn window_aggregates_without_order_cover_whole_partition() {
        let got = window_rows(
            "SELECT id, sum(v) OVER (PARTITION BY grp), max(v) OVER (PARTITION BY grp), \
             count(*) OVER () FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "50", "20", "6"],
                &["2", "50", "20", "6"],
                &["3", "50", "20", "6"],
                &["4", "5", "5", "6"],
                &["5", "5", "5", "6"],
                &["6", "7", "7", "6"],
            ])
        );
    }

    #[tokio::test]
    async fn window_two_specs_and_expression_over_window() {
        let got = window_rows(
            "SELECT id, row_number() OVER (ORDER BY id DESC) * 10 AS x, \
             sum(v) OVER (PARTITION BY grp) AS s FROM w ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["1", "60", "50"],
                &["2", "50", "50"],
                &["3", "40", "50"],
                &["4", "30", "5"],
                &["5", "20", "5"],
                &["6", "10", "7"],
            ])
        );
    }

    #[tokio::test]
    async fn window_with_where_order_by_and_limit() {
        // WHERE runs before the window: ids 1..5, v DESC NULLS LAST =
        // 20(id2) 20(id3) 10(id1) 5(id4) NULL(id5).
        let got = window_rows(
            "SELECT id, rank() OVER (ORDER BY v DESC) AS r FROM w WHERE id <= 5 \
             ORDER BY r, id LIMIT 3",
        )
        .await;
        assert_eq!(got, rows(&[&["2", "1"], &["3", "1"], &["1", "3"]]));

        // ORDER BY the window call itself (unaliased in the select list).
        let got = window_rows(
            "SELECT id, rank() OVER (ORDER BY v DESC) FROM w WHERE id <= 5 \
             ORDER BY rank() OVER (ORDER BY v DESC) DESC, id LIMIT 2",
        )
        .await;
        assert_eq!(got, rows(&[&["5", "5"], &["4", "4"]]));
    }

    #[tokio::test]
    async fn window_over_aggregate_with_group_by() {
        // Group sums: a=50, b=5, NULL=7.
        let got = window_rows(
            "SELECT grp, sum(v) AS s, rank() OVER (ORDER BY sum(v) DESC) AS r \
             FROM w GROUP BY grp ORDER BY grp",
        )
        .await;
        assert_eq!(
            got,
            rows(&[&["a", "50", "1"], &["b", "5", "3"], &["NULL", "7", "2"]])
        );
    }

    #[tokio::test]
    async fn window_filtered_in_outer_query() {
        let got = window_rows(
            "SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY grp ORDER BY id DESC) \
             AS rn FROM w) t WHERE rn = 1 ORDER BY id",
        )
        .await;
        assert_eq!(got, rows(&[&["3"], &["5"], &["6"]]));
    }

    #[tokio::test]
    async fn window_with_wildcard_expands_only_table_columns() {
        let got = window_rows(
            "SELECT *, row_number() OVER (PARTITION BY grp ORDER BY id) AS rn FROM w \
             WHERE id >= 4 ORDER BY id",
        )
        .await;
        assert_eq!(
            got,
            rows(&[
                &["4", "b", "5", "1"],
                &["5", "b", "NULL", "2"],
                &["6", "NULL", "7", "1"],
            ])
        );
    }

    #[tokio::test]
    async fn window_unsupported_shapes_error_clearly() {
        let (cm, reg) = window_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        for (sql, needle) in [
            (
                "SELECT sum(v) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM w",
                "window frame",
            ),
            (
                "SELECT max_by(v, id) OVER (ORDER BY id) FROM w",
                "not supported",
            ),
            ("SELECT id FROM w WHERE row_number() OVER () > 1", "window"),
        ] {
            let err = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected an error: {sql}"));
            let msg = err.to_string();
            assert!(msg.contains(needle), "{sql}: {msg}");
        }
    }

    // -- End-to-end: SELECT DISTINCT and ORDER BY / GROUP BY ordinals -----

    /// `nation(n_nationkey, n_name, n_regionkey)`: 10 rows split over two
    /// batches in non-sorted order. Rows per region: 0→2, 1→3, 2→2, 3→2, 4→1.
    fn nation_env() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        use arrow::array::StringArray;
        let rows: [(i64, &str, i64); 10] = [
            (9, "INDONESIA", 2),
            (3, "CANADA", 1),
            (0, "ALGERIA", 0),
            (6, "FRANCE", 3),
            (1, "ARGENTINA", 1),
            (8, "INDIA", 2),
            (4, "EGYPT", 4),
            (2, "BRAZIL", 1),
            (7, "GERMANY", 3),
            (5, "ETHIOPIA", 0),
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("n_nationkey", ArrowDataType::Int64, false),
            Field::new("n_name", ArrowDataType::Utf8, false),
            Field::new("n_regionkey", ArrowDataType::Int64, false),
        ]));
        let batches = rows
            .chunks(5)
            .map(|chunk| {
                arrow::record_batch::RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.0))),
                        Arc::new(StringArray::from_iter_values(chunk.iter().map(|r| r.1))),
                        Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.2))),
                    ],
                )
                .unwrap()
            })
            .collect();
        let table = Arc::new(MemoryTable::new(
            vec![
                col("n_nationkey", DataType::Int64),
                col("n_name", DataType::Utf8),
                col("n_regionkey", DataType::Int64),
            ],
            batches,
        ));
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("nation", table);
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// Runs `sql` against [`nation_env`]; each row is its cells joined by `|`.
    async fn nation_rows(sql: &str) -> Result<Vec<String>, String> {
        use arrow::util::display::ArrayFormatter;
        let (cm, reg) = nation_env();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
            .await
            .map_err(|e| e.to_string())?;
        let opts = arrow::util::display::FormatOptions::default().with_null("NULL");
        let mut out = Vec::new();
        for b in &batches {
            let fmts: Vec<_> = b
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
                .collect();
            for r in 0..b.num_rows() {
                let cells: Vec<String> = fmts.iter().map(|f| f.value(r).to_string()).collect();
                out.push(cells.join("|"));
            }
        }
        Ok(out)
    }

    async fn assert_rows(sql: &str, expected: &[&str]) {
        let rows = nation_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
        assert_eq!(rows, expected, "{sql}");
    }

    async fn assert_query_error(sql: &str, needle: &str) {
        let err = nation_rows(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected an error: {sql}"));
        assert!(err.contains(needle), "{sql}: {err}");
    }

    #[tokio::test]
    async fn select_distinct_removes_duplicates() {
        let mut rows = nation_rows("SELECT DISTINCT n_regionkey FROM nation")
            .await
            .unwrap();
        rows.sort();
        assert_eq!(rows, ["0", "1", "2", "3", "4"]);
        assert_rows(
            "SELECT count(*) FROM (SELECT DISTINCT n_regionkey FROM nation) t",
            &["5"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT n_regionkey, n_regionkey * 10 AS r10 FROM nation ORDER BY r10",
            &["0|0", "1|10", "2|20", "3|30", "4|40"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT n_regionkey FROM nation ORDER BY n_regionkey DESC LIMIT 2",
            &["4", "3"],
        )
        .await;
        assert_rows(
            "SELECT DISTINCT NULLIF(n_regionkey, 0) AS r FROM nation ORDER BY 1 DESC NULLS FIRST",
            &["NULL", "4", "3", "2", "1"],
        )
        .await;
        // DISTINCT over a GROUP BY result.
        assert_rows(
            "SELECT DISTINCT count(*) FROM nation GROUP BY n_regionkey ORDER BY 1",
            &["1", "2", "3"],
        )
        .await;
    }

    #[tokio::test]
    async fn select_distinct_rejects_order_by_outside_select_list_and_distinct_on() {
        assert_query_error(
            "SELECT DISTINCT n_regionkey FROM nation ORDER BY n_name",
            "ORDER BY expressions must appear in select list",
        )
        .await;
        assert_query_error(
            "SELECT DISTINCT ON (n_regionkey) n_name FROM nation",
            "DISTINCT ON",
        )
        .await;
    }

    #[tokio::test]
    async fn union_distinct_dedups_and_sorts_by_ordinal() {
        assert_rows(
            "SELECT n_regionkey FROM nation UNION SELECT n_regionkey FROM nation ORDER BY 1",
            &["0", "1", "2", "3", "4"],
        )
        .await;
        assert_rows(
            "SELECT n_name FROM nation WHERE n_regionkey = 1 \
             UNION ALL SELECT n_name FROM nation WHERE n_regionkey = 0 ORDER BY 1 DESC",
            &["ETHIOPIA", "CANADA", "BRAZIL", "ARGENTINA", "ALGERIA"],
        )
        .await;
    }

    #[tokio::test]
    async fn order_by_ordinal_sorts_by_select_list_position() {
        assert_rows(
            "SELECT n_name FROM nation ORDER BY 1 LIMIT 3",
            &["ALGERIA", "ARGENTINA", "BRAZIL"],
        )
        .await;
        assert_rows(
            "SELECT n_name, n_regionkey FROM nation ORDER BY 2 DESC, n_name LIMIT 4",
            &["EGYPT|4", "FRANCE|3", "GERMANY|3", "INDIA|2"],
        )
        .await;
        assert_rows(
            "SELECT n_regionkey, count(*) AS c FROM nation GROUP BY n_regionkey \
             ORDER BY 2 DESC, 1 LIMIT 3",
            &["1|3", "0|2", "2|2"],
        )
        .await;
        for sql in [
            "SELECT n_name FROM nation ORDER BY 0",
            "SELECT n_name FROM nation ORDER BY 2",
        ] {
            assert_query_error(sql, "ORDER BY position").await;
        }
    }

    #[tokio::test]
    async fn group_by_ordinal_groups_by_select_list_position() {
        assert_rows(
            "SELECT n_regionkey, count(*) FROM nation GROUP BY 1 ORDER BY 1",
            &["0|2", "1|3", "2|2", "3|2", "4|1"],
        )
        .await;
        assert_rows(
            "SELECT n_regionkey * 10 AS r, count(*) FROM nation GROUP BY 1 ORDER BY r DESC LIMIT 2",
            &["40|1", "30|2"],
        )
        .await;
        assert_query_error(
            "SELECT n_regionkey FROM nation GROUP BY 2",
            "GROUP BY position",
        )
        .await;
    }

    // ---- CHAR(n) padding on the streamed (row_cap) paths ----
    //
    // The agent API and MCP tools take a capped query's batches through a
    // `BatchSink`. Those batches must be blank-padded like the collected
    // ones, or clients get unpadded values labeled char(n).

    fn char_catalog() -> (CatalogManager, ConnectorRegistry) {
        use arneb_connectors::memory::{
            MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
        };
        let cols = vec![
            ColumnInfo {
                name: "id".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "cat".to_string(),
                data_type: DataType::Char(10),
                nullable: true,
            },
        ];
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", arrow::datatypes::DataType::Int64, false),
            Field::new("cat", arrow::datatypes::DataType::Utf8, true),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec![Some("Books"), None])),
            ],
        )
        .unwrap();
        let schema = Arc::new(MemorySchema::new());
        schema.register_table("t", Arc::new(MemoryTable::new(cols, vec![batch])));
        let catalog = Arc::new(MemoryCatalog::new());
        catalog.register_schema("default", schema);
        let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
        let cm = CatalogManager::new("memory", "default");
        cm.register_catalog("memory", catalog);
        let reg = ConnectorRegistry::new();
        reg.register("memory", Arc::new(factory));
        (cm, reg)
    }

    /// An unpadded one-column `cat` batch, as a worker's root stage sends it.
    fn unpadded_cat_batch(value: &str) -> arrow::record_batch::RecordBatch {
        arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "cat",
                arrow::datatypes::DataType::Utf8,
                true,
            )])),
            vec![Arc::new(arrow::array::StringArray::from(vec![Some(value)]))],
        )
        .unwrap()
    }

    /// Every non-null `cat` value the sink received, in order.
    fn sink_cats(sink: &[arrow::record_batch::RecordBatch]) -> Vec<String> {
        use arrow::array::AsArray;
        sink.iter()
            .flat_map(|b| {
                let col =
                    arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
                col.as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn run_capped(
        sql: &str,
        executor: Option<&dyn DistributedExecutor>,
    ) -> Vec<arrow::record_batch::RecordBatch> {
        let (cm, reg) = char_catalog();
        let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
            Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
        let mut sink: Vec<arrow::record_batch::RecordBatch> = Vec::new();
        let (_plan, batches) = execute_query_capped(
            sql,
            &cm,
            &reg,
            executor,
            &pool,
            None,
            Some(RowCap {
                rows: 10,
                sink: &mut sink,
            }),
            arneb_engine::SqlDialect::PostgreSql,
        )
        .await
        .unwrap();
        assert!(
            batches.is_empty(),
            "a capped query returns its rows through the sink"
        );
        sink
    }

    #[tokio::test]
    async fn capped_local_query_pads_the_char_values_it_streams() {
        let sink = run_capped("SELECT cat FROM t ORDER BY id", None).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    #[tokio::test]
    async fn capped_distributed_query_pads_the_char_values_it_streams() {
        let executor = MockDistributedExecutor {
            batches: vec![unpadded_cat_batch("Books")],
            calls: AtomicUsize::new(0),
        };
        let sink = run_capped("SELECT cat FROM t", Some(&executor)).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    /// A distributed run retried after a lost worker resets the sink; the
    /// reset must reach the caller's sink through any padding in between,
    /// so the first run's rows are dropped and the re-run's are padded.
    #[tokio::test]
    async fn capped_distributed_retry_drops_the_first_run_and_pads_the_rerun() {
        struct Retrying;
        #[async_trait]
        impl DistributedExecutor for Retrying {
            async fn execute(
                &self,
                _plan: LogicalPlan,
                _exec_ctx: &ExecutionContext,
            ) -> Result<Vec<arrow::record_batch::RecordBatch>, ArnebError> {
                unreachable!("a capped query streams through execute_into")
            }
            async fn execute_into(
                &self,
                _plan: LogicalPlan,
                _exec_ctx: &ExecutionContext,
                sink: &mut dyn BatchSink,
            ) -> Result<(), ArnebError> {
                sink.push(unpadded_cat_batch("Music"));
                sink.reset();
                sink.push(unpadded_cat_batch("Books"));
                Ok(())
            }
            fn has_workers(&self) -> bool {
                true
            }
        }
        let sink = run_capped("SELECT cat FROM t", Some(&Retrying)).await;
        assert_eq!(sink_cats(&sink), vec![format!("{:<10}", "Books")]);
    }

    #[test]
    fn sql_that_does_not_tokenize_is_returned_unchanged() {
        let params = ["1".to_string()];

        assert_eq!(
            arneb_engine::bind_parameters("SELECT '$1", &params),
            "SELECT '$1"
        );
    }

    /// Semi and anti joins whose build reads a join, over keys with
    /// duplicates and NULLs, answer as the SQL says whether or not the build
    /// is reduced to distinct rows first.
    mod semi_and_anti_joins_over_a_joined_build {
        use super::*;

        /// `s(k, w)` is probed; `b(k, w)` joined to `d(w)` is the build. `d`
        /// lists 20 twice, so the join repeats `b`'s rows for that value.
        fn env() -> (CatalogManager, ConnectorRegistry) {
            use arneb_connectors::memory::{
                MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
            };
            fn table(names: &[&str], columns: Vec<Vec<Option<i32>>>) -> Arc<MemoryTable> {
                let fields: Vec<_> = names
                    .iter()
                    .map(|n| Field::new(*n, arrow::datatypes::DataType::Int32, true))
                    .collect();
                let arrays: Vec<arrow::array::ArrayRef> = columns
                    .into_iter()
                    .map(|c| Arc::new(arrow::array::Int32Array::from(c)) as _)
                    .collect();
                let batch = arrow::record_batch::RecordBatch::try_new(
                    Arc::new(Schema::new(fields)),
                    arrays,
                )
                .unwrap();
                Arc::new(MemoryTable::new(
                    names.iter().map(|n| col(n, DataType::Int32)).collect(),
                    vec![batch],
                ))
            }
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "s",
                table(
                    &["k", "w"],
                    vec![
                        vec![Some(1), Some(2), Some(3), None, Some(4)],
                        vec![Some(10), Some(20), Some(30), Some(40), Some(50)],
                    ],
                ),
            );
            schema.register_table(
                "b",
                table(
                    &["k", "w"],
                    vec![
                        vec![
                            Some(1),
                            Some(1),
                            Some(1),
                            Some(2),
                            Some(2),
                            Some(3),
                            None,
                            Some(5),
                        ],
                        vec![
                            Some(10),
                            Some(11),
                            Some(11),
                            Some(20),
                            Some(20),
                            Some(31),
                            Some(99),
                            Some(10),
                        ],
                    ],
                ),
            );
            schema.register_table(
                "d",
                table(
                    &["w"],
                    vec![vec![
                        Some(10),
                        Some(11),
                        Some(20),
                        Some(20),
                        Some(31),
                        Some(99),
                    ]],
                ),
            );
            let catalog = Arc::new(MemoryCatalog::new());
            catalog.register_schema("default", schema);
            let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
            let catalog_manager = CatalogManager::new("memory", "default");
            catalog_manager.register_catalog("memory", catalog);
            let registry = ConnectorRegistry::new();
            registry.register("memory", Arc::new(factory));
            (catalog_manager, registry)
        }

        const BUILD: &str = "b JOIN d ON b.w = d.w";

        async fn count(predicate: &str) -> i64 {
            let (cm, reg) = env();
            let sql = format!("SELECT count(*) FROM s WHERE {predicate}");
            count_of(&run_sql(&sql, &cm, &reg).await)
        }

        async fn explain(predicate: &str) -> String {
            let (cm, reg) = env();
            let sql = format!("EXPLAIN SELECT count(*) FROM s WHERE {predicate}");
            let batch = run_sql(&sql, &cm, &reg).await;
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("EXPLAIN returns text")
                .value(0)
                .to_string()
        }

        /// The tests below run through the reduction: the joined build is
        /// grouped on the columns the join reads (with a second condition,
        /// on that column too), and a build over one table is not.
        #[tokio::test]
        async fn explain_shows_the_joined_build_grouped_on_the_columns_it_reads() {
            let joined = explain(&format!("EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k)")).await;
            assert!(joined.contains("Aggregate: group_by=[k]\n"), "{joined}");
            let with_residual = explain(&format!(
                "EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k AND b.w <> s.w)"
            ))
            .await;
            assert!(
                with_residual.contains("Aggregate: group_by=[k, w]\n"),
                "{with_residual}"
            );
            let one_table = explain("EXISTS (SELECT 1 FROM b WHERE b.k = s.k)").await;
            assert!(!one_table.contains("Aggregate: group_by=[k"), "{one_table}");
        }

        #[tokio::test]
        async fn exists_keeps_each_matching_row_once() {
            // Keys 1, 2 and 3 have build rows; 4 and NULL do not.
            let predicate = format!("EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k)");
            assert_eq!(count(&predicate).await, 3);
        }

        #[tokio::test]
        async fn not_exists_keeps_the_rows_without_a_match() {
            let predicate = format!("NOT EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k)");
            assert_eq!(count(&predicate).await, 2);
        }

        #[tokio::test]
        async fn in_matches_the_keys_the_build_has() {
            let predicate = format!("s.k IN (SELECT b.k FROM {BUILD})");
            assert_eq!(count(&predicate).await, 3);
        }

        /// The build holds a NULL key, so `NOT IN` is never true.
        #[tokio::test]
        async fn not_in_over_a_build_with_a_null_key_keeps_no_row() {
            let predicate = format!("s.k NOT IN (SELECT b.k FROM {BUILD})");
            assert_eq!(count(&predicate).await, 0);
        }

        /// (1, 10) has a build row with w 11 and (3, 30) one with w 31; (2,
        /// 20) has only build rows with w 20.
        #[tokio::test]
        async fn exists_with_a_second_condition_compares_that_column() {
            let predicate =
                format!("EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k AND b.w <> s.w)");
            assert_eq!(count(&predicate).await, 2);
        }

        #[tokio::test]
        async fn not_exists_with_a_second_condition_compares_that_column() {
            let predicate =
                format!("NOT EXISTS (SELECT 1 FROM {BUILD} WHERE b.k = s.k AND b.w <> s.w)");
            assert_eq!(count(&predicate).await, 3);
        }
    }

    /// Inner joins after a LEFT JOIN, over keys with duplicates and NULLs,
    /// answer as the SQL says wherever the planner places them.
    mod inner_joins_after_a_left_join {
        use super::*;

        /// `fact(k, x)` LEFT JOIN `ret(k, v)` on `k`, then `dim(x, t)` on `x`.
        /// `ret` has two rows for key 1, none for 2 and 4, and a NULL key;
        /// `dim` has two rows for x = 100 and none for 200.
        fn env() -> (CatalogManager, ConnectorRegistry) {
            use arneb_connectors::memory::{
                MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable,
            };
            fn table(names: &[&str], columns: Vec<Vec<Option<i32>>>) -> Arc<MemoryTable> {
                let fields: Vec<_> = names
                    .iter()
                    .map(|n| Field::new(*n, arrow::datatypes::DataType::Int32, true))
                    .collect();
                let arrays: Vec<arrow::array::ArrayRef> = columns
                    .into_iter()
                    .map(|c| Arc::new(arrow::array::Int32Array::from(c)) as _)
                    .collect();
                let batch = arrow::record_batch::RecordBatch::try_new(
                    Arc::new(Schema::new(fields)),
                    arrays,
                )
                .unwrap();
                Arc::new(MemoryTable::new(
                    names.iter().map(|n| col(n, DataType::Int32)).collect(),
                    vec![batch],
                ))
            }
            let schema = Arc::new(MemorySchema::new());
            schema.register_table(
                "fact",
                table(
                    &["k", "x"],
                    vec![
                        vec![Some(1), Some(2), Some(3), None, Some(4)],
                        vec![Some(100), Some(200), Some(300), Some(400), Some(500)],
                    ],
                ),
            );
            schema.register_table(
                "ret",
                table(
                    &["k", "v"],
                    vec![
                        vec![Some(1), Some(1), Some(3), None, Some(5)],
                        vec![Some(10), Some(11), Some(30), Some(99), Some(50)],
                    ],
                ),
            );
            schema.register_table(
                "dim",
                table(
                    &["x", "t"],
                    vec![
                        vec![
                            Some(100),
                            Some(100),
                            Some(300),
                            Some(400),
                            Some(500),
                            Some(999),
                        ],
                        vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(9)],
                    ],
                ),
            );
            let catalog = Arc::new(MemoryCatalog::new());
            catalog.register_schema("default", schema);
            let factory = MemoryConnectorFactory::new(catalog.clone(), "default");
            let catalog_manager = CatalogManager::new("memory", "default");
            catalog_manager.register_catalog("memory", catalog);
            let registry = ConnectorRegistry::new();
            registry.register("memory", Arc::new(factory));
            (catalog_manager, registry)
        }

        const LEFT: &str = "fact LEFT JOIN ret ON fact.k = ret.k";

        /// Every cell of the result as a string, `NULL` for nulls.
        async fn cells(sql: &str) -> Vec<Vec<String>> {
            use arrow::array::Array;
            use arrow::util::display::array_value_to_string;
            let (cm, reg) = env();
            let pool: Arc<dyn arneb_execution::memory_pool::MemoryPool> =
                Arc::new(arneb_execution::memory_pool::UnboundedMemoryPool::new());
            let (_, batches) = execute_query(sql, &cm, &reg, None, &pool)
                .await
                .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"));
            let mut rows = Vec::new();
            for b in batches.iter().filter(|b| b.num_rows() > 0) {
                for r in 0..b.num_rows() {
                    rows.push(
                        b.columns()
                            .iter()
                            .map(|c| {
                                if c.is_null(r) {
                                    "NULL".to_string()
                                } else {
                                    array_value_to_string(c, r).unwrap()
                                }
                            })
                            .collect(),
                    );
                }
            }
            rows
        }

        fn expect(rows: &[&[&str]]) -> Vec<Vec<String>> {
            rows.iter()
                .map(|r| r.iter().map(|c| c.to_string()).collect())
                .collect()
        }

        /// Key 1 has two `ret` rows and x = 100 two `dim` rows: four rows.
        /// x = 200 has no `dim` row; 300, 400 (NULL key) and 500 one each.
        #[tokio::test]
        async fn a_join_on_the_preserved_side_keeps_every_combination() {
            let sql =
                format!("SELECT count(*), count(ret.k) FROM {LEFT} JOIN dim ON fact.x = dim.x");
            assert_eq!(cells(&sql).await, expect(&[&["7", "5"]]));
        }

        /// `SELECT *` lists `fact`, `ret`, then `dim` columns, with the same
        /// names on both sides of each join.
        #[tokio::test]
        async fn select_star_keeps_the_written_column_order() {
            let sql = format!(
                "SELECT * FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 ORDER BY fact.x, ret.v, dim.t"
            );
            assert_eq!(
                cells(&sql).await,
                expect(&[
                    &["1", "100", "1", "10", "100", "1"],
                    &["1", "100", "1", "10", "100", "2"],
                    &["1", "100", "1", "11", "100", "1"],
                    &["1", "100", "1", "11", "100", "2"],
                    &["3", "300", "3", "30", "300", "3"],
                    &["NULL", "400", "NULL", "NULL", "400", "4"],
                    &["4", "500", "NULL", "NULL", "500", "5"],
                ])
            );
        }

        /// The fact rows without a return that survive the `dim` join: the
        /// NULL key (x = 400) and key 4 (x = 500).
        #[tokio::test]
        async fn a_filter_on_the_missing_return_applies_after_the_joins() {
            let sql = format!(
                "SELECT fact.x FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 WHERE ret.k IS NULL ORDER BY fact.x"
            );
            assert_eq!(cells(&sql).await, expect(&[&["400"], &["500"]]));
        }

        /// A join on a `ret` column drops the rows the LEFT JOIN filled with
        /// NULLs: key 1 (two `ret` rows, t = 1) and key 3 (t = 3).
        #[tokio::test]
        async fn a_join_on_the_returns_side_sees_the_filled_nulls() {
            let sql = format!(
                "SELECT fact.k, ret.v, dim.t FROM {LEFT} JOIN dim ON ret.k = dim.t \
                 ORDER BY ret.v"
            );
            assert_eq!(
                cells(&sql).await,
                expect(&[&["1", "10", "1"], &["1", "11", "1"], &["3", "30", "3"]])
            );
        }

        /// The dimension written before the parenthesized LEFT JOIN.
        #[tokio::test]
        async fn a_dimension_written_first_gives_the_same_rows() {
            let sql =
                format!("SELECT count(*), count(ret.k) FROM dim JOIN ({LEFT}) ON dim.x = fact.x");
            assert_eq!(cells(&sql).await, expect(&[&["7", "5"]]));
        }

        /// One join on the preserved side and one on the returns side.
        #[tokio::test]
        async fn joins_on_both_sides_each_keep_their_meaning() {
            let sql = format!(
                "SELECT count(*) FROM {LEFT} JOIN dim ON fact.x = dim.x \
                 JOIN dim d2 ON ret.k = d2.t"
            );
            assert_eq!(cells(&sql).await, expect(&[&["5"]]));
        }

        /// A second condition on the `dim` side (t > 1) keeps one of the two
        /// x = 100 rows.
        #[tokio::test]
        async fn a_join_with_a_second_condition_on_the_preserved_side() {
            let sql = format!(
                "SELECT count(*), count(ret.k) FROM {LEFT} \
                 JOIN dim ON fact.x = dim.x AND dim.t > 1"
            );
            assert_eq!(cells(&sql).await, expect(&[&["5", "3"]]));
        }

        /// The joins run in the rewritten order: the LEFT JOIN above the
        /// join to `dim`.
        #[tokio::test]
        async fn explain_shows_the_dimension_joined_below_the_left_join() {
            let (cm, reg) = env();
            let sql = format!("EXPLAIN SELECT count(*) FROM {LEFT} JOIN dim ON fact.x = dim.x");
            let batch = run_sql(&sql, &cm, &reg).await;
            let plan = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("EXPLAIN returns text")
                .value(0)
                .to_string();
            let left = plan.find("Join: Left").unwrap_or_else(|| panic!("{plan}"));
            let inner = plan.find("Join: Inner").unwrap_or_else(|| panic!("{plan}"));
            assert!(left < inner, "{plan}");
        }

        /// A derived table over the LEFT JOIN that drops `k` and lists `v`
        /// before `x`.
        #[tokio::test]
        async fn a_projection_that_drops_and_reorders_columns_keeps_its_rows() {
            let sql = "SELECT s.v, s.x, dim.t FROM \
                       (SELECT ret.v, fact.x FROM fact LEFT JOIN ret ON fact.k = ret.k) s \
                       JOIN dim ON s.x = dim.x ORDER BY s.x, s.v, dim.t";
            assert_eq!(
                cells(sql).await,
                expect(&[
                    &["10", "100", "1"],
                    &["10", "100", "2"],
                    &["11", "100", "1"],
                    &["11", "100", "2"],
                    &["30", "300", "3"],
                    &["NULL", "400", "4"],
                    &["NULL", "500", "5"],
                ])
            );
        }

        /// Two LEFT JOINs to `ret`: key 1 matches two rows in each (four
        /// rows), and x = 100 has two `dim` rows: eight, plus one each for
        /// x = 300, 400 and 500.
        #[tokio::test]
        async fn nested_left_joins_keep_every_combination() {
            let sql = "SELECT count(*), count(r1.k), count(r2.v) FROM fact \
                       LEFT JOIN ret r1 ON fact.k = r1.k \
                       LEFT JOIN ret r2 ON fact.k = r2.k \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["11", "9", "9"]]));
        }

        /// The rewrite fires on the nested shape too: the join to `dim`
        /// runs below both LEFT JOINs.
        #[tokio::test]
        async fn explain_shows_the_dimension_joined_below_nested_left_joins() {
            let (cm, reg) = env();
            let sql = "EXPLAIN SELECT count(*) FROM fact \
                       LEFT JOIN ret r1 ON fact.k = r1.k \
                       LEFT JOIN ret r2 ON fact.k = r2.k \
                       JOIN dim ON fact.x = dim.x";
            let batch = run_sql(sql, &cm, &reg).await;
            let plan = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("EXPLAIN returns text")
                .value(0)
                .to_string();
            let inner = plan.find("Join: Inner").unwrap_or_else(|| panic!("{plan}"));
            let lefts: Vec<_> = plan.match_indices("Join: Left").map(|(i, _)| i).collect();
            assert_eq!(lefts.len(), 2, "{plan}");
            assert!(lefts.iter().all(|&left| left < inner), "{plan}");
        }

        /// A condition on `fact` inside the LEFT JOIN's ON (x > 150) only
        /// decides which fact rows look for returns: key 1 (x = 100) keeps
        /// its row with no return, key 3 (x = 300) matches.
        #[tokio::test]
        async fn a_fact_condition_inside_the_on_clause_keeps_the_unmatched_rows() {
            let sql = "SELECT count(*), count(ret.k) FROM fact \
                       LEFT JOIN ret ON fact.k = ret.k AND fact.x > 150 \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["5", "1"]]));
        }

        /// A condition on `ret` inside the LEFT JOIN's ON only decides which
        /// returns match: key 1 keeps v = 11, key 3 keeps v = 30.
        #[tokio::test]
        async fn a_return_filter_inside_the_on_clause_keeps_the_unmatched_rows() {
            let sql = "SELECT count(*), count(ret.k) FROM fact \
                       LEFT JOIN ret ON fact.k = ret.k AND ret.v > 10 \
                       JOIN dim ON fact.x = dim.x";
            assert_eq!(cells(sql).await, expect(&[&["5", "3"]]));
        }
    }
}
