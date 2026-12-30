//! Admission and schema discovery for Flight SQL reads.
use super::{deadline_elapsed, execution_status, session_ended, FlightQueries, Running};
use crate::statement::StatementResources;
use crate::trino::metadata;
use arneb_common::metrics::FlightPhase;
use arneb_engine::{runtime_queries, Engine, ReadQuery, Session};
use arneb_scheduler::QueryState;
use arrow::datatypes::SchemaRef;
use tokio::time::Instant;
use tonic::Status;

pub(super) struct PlannedRead {
    pub query: ReadQuery,
    _resources: StatementResources,
}

impl FlightQueries {
    pub(super) async fn with_deadline<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let deadline = self
            .timeout
            .and_then(|d: std::time::Duration| Instant::now().checked_add(d));
        let mut revoked = self.revoked.clone();

        tokio::select! {
            biased;
            _ = session_ended(&mut revoked) => Err(Status::cancelled("session ended")),
            _ = deadline_elapsed(deadline) => Err(Status::deadline_exceeded("statement timed out")),
            result = work => result,
        }
    }

    // A client may prepare and describe a query many times. Only execution
    // counts as a successful statement. Record preflight failures separately.
    pub(super) async fn describe(
        &self,
        session: &Session,
        sql: &str,
        parameter_count: usize,
    ) -> Result<(SchemaRef, SchemaRef), Status> {
        let result = self
            .with_deadline(async {
                let read = Self::plan(&self.engine, session, sql, None).await?;

                Ok((
                    read.query.schema().clone(),
                    super::parameters::schema(&read.query, parameter_count)?,
                ))
            })
            .await;

        if let Err(err) = &result {
            let tracker = self.engine.query_tracker();
            let id =
                tracker.create_query_from(sql.to_owned(), "flight_sql", Some(session.user.clone()));
            let _ = tracker.fail_query(&id, err.message().to_owned());
        }
        result
    }

    pub(super) async fn admit(
        engine: &Engine,
        sql: &str,
        task: Option<&Running>,
    ) -> Result<StatementResources, Status> {
        let _queue = FlightPhase::Queue.timer();

        let pool = match task {
            Some(task) => task.statement.memory_pool(),
            None => engine.statement_memory_pool(),
        };

        StatementResources::acquire(engine.admission(), sql, pool)
            .await
            .map_err(|e: arneb_scheduler::AdmissionError| Status::resource_exhausted(e.to_string()))
    }

    pub(super) async fn plan(
        engine: &Engine,
        session: &Session,
        template: &str,
        mut task: Option<&mut Running>,
    ) -> Result<PlannedRead, Status> {
        let mut resources = Self::admit(engine, template, task.as_deref()).await?;

        let _planning = FlightPhase::Plan.timer();
        let start = Instant::now();

        if let Some(task) = task.as_deref_mut() {
            let queue = task.advance_to(QueryState::Planning)?;

            tracing::debug!(query_id = %task.statement.id, queue_ms = queue.as_millis() as u64, "Flight SQL planning");
        }

        // Admission and history use the template. Only planning needs the values.
        let sql = task
            .as_deref()
            .and_then(|task: &Running| task.binding.as_ref())
            .map_or(
                template,
                |binding: &std::sync::Arc<super::sessions::BoundStatement>| binding.sql.as_str(),
            );

        // Build virtual catalogs only from the caller's authorized view. They
        // hold a local snapshot and are never dispatched to the workers.
        let names = if sql.to_ascii_lowercase().contains("system")
            || metadata::references_virtual_metadata(sql)
        {
            arneb_sql_parser::qualified_names(sql)
                .map_err(|e: arneb_common::error::ParseError| execution_status(e.into()))?
        } else {
            String::new()
        };

        let mut runtime = false;
        let mut metadata = false;

        for name in names.split_whitespace() {
            let name = name.to_ascii_lowercase();

            if name == "system.runtime.queries" {
                runtime = true;
                break;
            }

            metadata |= name.starts_with("system.jdbc.")
                || name.starts_with("system.metadata.")
                || name.starts_with("information_schema.")
                || name.contains(".information_schema.");
        }

        let virtual_catalog = if runtime || metadata {
            let root = engine.session_catalogs(session).map_err(execution_status)?;
            let (catalog, _) = engine.session_defaults(session);
            let memory = resources.snapshot("flight-sql-catalog");

            let (cm, registry) = if runtime {
                runtime_queries::reserved_runtime_catalog(engine.query_tracker(), &root, memory)
                    .map_err(|e: arneb_common::error::ExecutionError| execution_status(e.into()))?
            } else {
                metadata::readable_virtual_catalogs(&root, &catalog, &names, memory)
                    .await
                    .map_err(execution_status)?
            };

            Some(Engine::builder(cm.into(), registry.into()))
        } else {
            None
        };

        let virtual_session = Session::new(session.user.clone());
        let (builder, session) = match virtual_catalog {
            Some(builder) => (builder, &virtual_session),
            None => (engine.to_builder(), session),
        };

        // Admission has already been acquired. Pass the same query pool to
        // the read and encoder, without nesting a second cap.
        let engine = builder
            .admission(None)
            .memory_pool(resources.pool.clone())
            .query_memory_limit(None)
            .build();

        let query = engine
            .plan_read_query(session, sql)
            .await
            .map_err(execution_status)?;

        if let Some(task) = task {
            let queue = task.advance_to(QueryState::Starting)?;

            tracing::info!(target: "arneb::profile", op = "FlightSqlPlan", protocol = "flight_sql", query_id = %task.statement.id,
                queue_ms = queue.as_millis() as u64,
                planning_ms = start.elapsed().as_millis() as u64, "Flight SQL planning finished");
        }

        Ok(PlannedRead {
            query,
            _resources: resources,
        })
    }
}
