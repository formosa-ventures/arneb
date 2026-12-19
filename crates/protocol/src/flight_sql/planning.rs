//! Admission and schema discovery for Flight SQL reads.
use super::{deadline_elapsed, execution_status, session_ended, FlightQueries, Running};
use crate::trino::metadata;
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::metrics::FlightPhase;
use arneb_engine::{admission_label, runtime_queries, Engine, ReadQuery, Session};
use arneb_scheduler::{AdmissionPermit, QueryState};
use arrow::datatypes::SchemaRef;
use tokio::time::Instant;
use tonic::Status;

pub(super) struct PlannedRead {
    pub query: ReadQuery,
    _permit: Option<AdmissionPermit>,
    _snapshot: Option<MemoryReservation>,
}

impl FlightQueries {
    pub(super) async fn with_deadline<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let deadline = self.timeout.and_then(|d| Instant::now().checked_add(d));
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
        label: impl FnOnce() -> String,
    ) -> Result<Option<AdmissionPermit>, Status> {
        let _queue = FlightPhase::Queue.timer();
        let Some(controller) = engine.admission() else {
            return Ok(None);
        };

        let entry = controller
            .admit_with(label)
            .map_err(|e| Status::resource_exhausted(e.to_string()))?;
        Ok(Some(entry.wait().await))
    }

    pub(super) async fn plan(
        engine: &Engine,
        session: &Session,
        sql: &str,
        task: Option<&Running>,
    ) -> Result<PlannedRead, Status> {
        let permit = Self::admit(engine, || {
            task.map_or_else(|| admission_label(sql), |t| t.label.clone())
        })
        .await?;

        let _planning = FlightPhase::Plan.timer();
        let start = Instant::now();
        if let Some(task) = task {
            task.tracker
                .advance_to(&task.id, QueryState::Planning)
                .map_err(|_| Status::cancelled("query cancelled"))?;
            tracing::debug!(query_id = %task.id, queue_ms = task.submitted.elapsed().as_millis() as u64, "Flight SQL planning");
        }

        let pool = match task {
            Some(task) => task.pool.clone() as std::sync::Arc<dyn MemoryPool>,
            None => engine.statement_memory_pool(),
        };
        let mut snapshot = None;

        // Build virtual catalogs only from the caller's authorized view. They
        // hold a local snapshot and are never dispatched to the workers.
        let names = if sql.to_ascii_lowercase().contains("system")
            || metadata::references_virtual_metadata(sql)
        {
            arneb_sql_parser::qualified_names(sql).map_err(|e| execution_status(e.into()))?
        } else {
            String::new()
        };
        let runtime = runtime_queries::references_runtime_queries(&names);
        let metadata = names.split_whitespace().any(|name| {
            let name = name.to_ascii_lowercase();
            name.starts_with("system.jdbc.")
                || name.starts_with("system.metadata.")
                || name.starts_with("information_schema.")
                || name.contains(".information_schema.")
        });

        let virtual_catalog = if runtime || metadata {
            let root = engine.session_catalogs(session).map_err(execution_status)?;
            let (catalog, _) = engine.session_defaults(session);
            let mut memory = MemoryConsumer::new("flight-sql-catalog").register(pool.clone());
            let (cm, registry) = if runtime {
                runtime_queries::reserved_runtime_catalog(
                    engine.query_tracker(),
                    &root,
                    &mut memory,
                )
                .map_err(|e| execution_status(e.into()))?
            } else {
                metadata::readable_virtual_catalogs(&root, &catalog, &names, &mut memory)
                    .await
                    .map_err(execution_status)?
            };
            snapshot = Some(memory);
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
            .memory_pool(pool)
            .query_memory_limit(None)
            .build();

        let query = engine
            .plan_read_query(session, sql)
            .await
            .map_err(execution_status)?;

        if let Some(task) = task {
            task.tracker
                .advance_to(&task.id, QueryState::Starting)
                .map_err(|_| Status::cancelled("query cancelled"))?;
            tracing::info!(target: "arneb::profile", op = "FlightSqlPlan", query_id = %task.id,
                queue_ms = start.duration_since(task.submitted).as_millis() as u64,
                planning_ms = start.elapsed().as_millis() as u64, "Flight SQL planning finished");
        }

        Ok(PlannedRead {
            query,
            _permit: permit,
            _snapshot: snapshot,
        })
    }
}
