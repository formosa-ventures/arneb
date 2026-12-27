//! Query tracking and resource accounting for pgwire and Flight SQL.

use std::sync::Arc;
use std::time::Duration;

use arneb_common::error::ExecutionError;
use arneb_common::identifiers::QueryId;
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation, QueryMemoryPool};
use arneb_common::metrics::QueryOutcome;
use arneb_engine::{admission_label, Engine};
use arneb_scheduler::{
    AdmissionController, AdmissionError, AdmissionPermit, Canceller, QueryState, QueryTracker,
};
use tokio::time::Instant;

/// Hold the admission slot and any virtual catalog snapshot for the same
/// lifetime as the work. The protocol decides when delivery is complete.
pub(crate) struct StatementResources {
    pub(crate) pool: Arc<dyn MemoryPool>,
    snapshot: Option<MemoryReservation>,
    _permit: Option<AdmissionPermit>,
}

impl StatementResources {
    pub(crate) async fn acquire(
        controller: Option<&AdmissionController>,
        sql: &str,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Self, AdmissionError> {
        let permit = match controller {
            Some(controller) => Some(controller.admit_with(|| admission_label(sql))?.wait().await),
            None => None,
        };

        Ok(Self {
            pool,
            snapshot: None,
            _permit: permit,
        })
    }

    /// Reuse one snapshot reservation for the statement. The first call sets
    /// the consumer name used for memory diagnostics.
    pub(crate) fn snapshot(&mut self, consumer: &'static str) -> &mut MemoryReservation {
        self.snapshot
            .get_or_insert_with(|| MemoryConsumer::new(consumer).register(self.pool.clone()))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Protocol {
    Pgwire,
    FlightSql,
}

impl Protocol {
    fn source(self) -> &'static str {
        match self {
            Self::Pgwire => "pgwire",
            Self::FlightSql => "flight_sql",
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Pgwire => "PgwireQuery",
            Self::FlightSql => "FlightSqlQuery",
        }
    }
}

pub(crate) enum Outcome {
    Finished(u64),
    Failed(String),
    Cancelled,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum AdvanceError {
    #[error("query cancelled")]
    Cancelled,
    #[error(transparent)]
    Execution(ExecutionError),
}

/// Registration precedes admission. A dropped request or task cancels its
/// entry unless the protocol has already recorded a terminal outcome.
pub(crate) struct TrackedStatement {
    pub(crate) id: QueryId,
    pub(crate) submitted: Instant,
    protocol: Protocol,
    queue: Option<Duration>,
    tracker: Arc<QueryTracker>,
    pool: Arc<QueryMemoryPool>,
    ended: bool,
}

impl TrackedStatement {
    pub(crate) fn start(
        engine: &Engine,
        protocol: Protocol,
        submitted: Instant,
        sql: &str,
        user: Option<String>,
        tags: arneb_scheduler::QueryTags,
        cancel: Canceller,
    ) -> Self {
        let tracker = engine.query_tracker().clone();
        let id = tracker.create_query_tagged(sql.to_owned(), protocol.source(), user, tags);
        tracker.set_canceller(&id, cancel);

        Self {
            id,
            submitted,
            protocol,
            queue: None,
            tracker,
            pool: engine.tracked_statement_memory_pool(),
            ended: false,
        }
    }

    pub(crate) fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        self.pool.clone()
    }

    pub(crate) fn query_peak(&self) -> usize {
        self.pool.query_peak()
    }

    /// Attach the tracker identity to nested engine and delivery events.
    pub(crate) fn span(&self) -> tracing::Span {
        tracing::info_span!(target: "arneb::profile", "statement",
            protocol = self.protocol.source(), query_id = %self.id)
    }

    /// Return the same submission-to-admission time on every transition.
    pub(crate) fn advance_to(&mut self, state: QueryState) -> Result<Duration, AdvanceError> {
        let queue = *self.queue.get_or_insert_with(|| self.submitted.elapsed());

        self.tracker.advance_to(&self.id, state).map_err(
            |error: arneb_common::error::ExecutionError| {
                if matches!(
                    self.tracker.terminal_outcome(&self.id),
                    Some((QueryOutcome::Cancelled, _))
                ) {
                    AdvanceError::Cancelled
                } else {
                    AdvanceError::Execution(error)
                }
            },
        )?;

        Ok(queue)
    }

    /// Record the first outcome only. A concurrent tracker kill may already
    /// have put the entry in a terminal state.
    pub(crate) fn complete(&mut self, outcome: Outcome) {
        self.complete_with_status(outcome, None, None);
    }

    pub(crate) fn complete_with_status(
        &mut self,
        outcome: Outcome,
        sqlstate: Option<&str>,
        grpc_code: Option<&dyn std::fmt::Debug>,
    ) {
        if self.ended {
            return;
        }

        self.ended = true;

        let (mut status, mut rows) = match &outcome {
            Outcome::Finished(rows) => (QueryOutcome::Finished, Some(*rows)),
            Outcome::Failed(_) => (QueryOutcome::Failed, None),
            Outcome::Cancelled => (QueryOutcome::Cancelled, None),
        };

        let result = match outcome {
            Outcome::Finished(rows) => self.tracker.finish_query(&self.id, rows),
            Outcome::Failed(message) => self.tracker.fail_query(&self.id, message),
            Outcome::Cancelled => self.tracker.cancel_query(&self.id),
        };

        if let Err(error) = result {
            tracing::debug!(%error, query_id = %self.id, "query already ended");

            // The tracker won the race. Use its outcome in the profile too.
            if let Some(terminal) = self.tracker.terminal_outcome(&self.id) {
                (status, rows) = terminal;
            }
        }

        let elapsed = self.submitted.elapsed();

        tracing::info!(
            target: "arneb::profile",
            op = self.protocol.operation(),
            protocol = self.protocol.source(),
            query_id = %self.id,
            outcome = status.label(),
            rows,
            queue_ms = self.queue.unwrap_or(elapsed).as_millis() as u64,
            elapsed_ms = elapsed.as_millis() as u64,
            query_peak_bytes = self.query_peak(),
            sqlstate,
            grpc_code = grpc_code.map(tracing::field::debug),
            "query finished"
        );
    }
}

impl Drop for TrackedStatement {
    fn drop(&mut self) {
        self.complete(Outcome::Cancelled);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::statement_engine;
    use arneb_scheduler::KillSwitch;

    fn start(engine: &Engine, protocol: Protocol) -> TrackedStatement {
        TrackedStatement::start(
            engine,
            protocol,
            Instant::now(),
            "SELECT 1",
            Some("reader".into()),
            Default::default(),
            KillSwitch::new().canceller(|_: &str| {}),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn queue_time_includes_registration_and_stops_at_planning() {
        let engine = statement_engine(None);
        let submitted = Instant::now();
        tokio::time::advance(Duration::from_millis(7)).await;

        let mut statement = TrackedStatement::start(
            &engine,
            Protocol::FlightSql,
            submitted,
            "SELECT 1",
            None,
            Default::default(),
            KillSwitch::new().canceller(|_: &str| {}),
        );

        tokio::time::advance(Duration::from_millis(3)).await;
        let queue = statement.advance_to(QueryState::Planning).unwrap();

        assert_eq!(queue, Duration::from_millis(10));

        tokio::time::advance(Duration::from_millis(5)).await;

        assert_eq!(statement.advance_to(QueryState::Starting).unwrap(), queue);
        assert_eq!(statement.submitted.elapsed(), Duration::from_millis(15));
    }

    #[test]
    fn drop_cancels_unfinished_work_and_preserves_the_first_outcome() {
        let engine = statement_engine(None);
        let tracker = engine.query_tracker();

        let mut pg = start(&engine, Protocol::Pgwire);
        let flight = start(&engine, Protocol::FlightSql);
        let (pg_id, flight_id) = (pg.id, flight.id);

        pg.advance_to(QueryState::Running).unwrap();
        pg.complete(Outcome::Finished(1));
        pg.complete(Outcome::Cancelled);

        drop(pg);
        drop(flight);

        let finished = tracker.get_query(&pg_id).unwrap();

        assert_eq!(finished.state, QueryState::Finished);
        assert_eq!(finished.rows, Some(1));
        assert_eq!(finished.source, "pgwire");

        let cancelled = tracker.get_query(&flight_id).unwrap();

        assert_eq!(cancelled.state, QueryState::Cancelled);
        assert_eq!(cancelled.source, "flight_sql");
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn failure_preserves_the_error_and_prevents_a_return_to_running() {
        let engine = statement_engine(None);
        let mut statement = start(&engine, Protocol::FlightSql);
        let id = statement.id;

        statement.advance_to(QueryState::Planning).unwrap();
        statement.complete(Outcome::Failed("planning failed".into()));

        assert!(matches!(
            statement.advance_to(QueryState::Running),
            Err(AdvanceError::Execution(_))
        ));

        statement.complete(Outcome::Finished(1));
        drop(statement);

        let entry = engine.query_tracker().get_query(&id).unwrap();

        assert_eq!(entry.state, QueryState::Failed);
        assert_eq!(entry.error.as_deref(), Some("planning failed"));
        assert_eq!(entry.rows, None);
        assert_eq!(engine.query_tracker().active_count(), 0);
    }

    #[tokio::test]
    async fn snapshot_reuses_the_reservation_and_releases_it_with_the_permit() {
        let engine = statement_engine(Some(60));
        let statement = start(&engine, Protocol::Pgwire);
        let admission = AdmissionController::new(1, 0);

        let mut resources =
            StatementResources::acquire(Some(&admission), "SELECT 1", statement.memory_pool())
                .await
                .unwrap();

        resources.snapshot("catalog").try_grow(40).unwrap();

        assert_eq!(resources.snapshot("catalog").size(), 40);
        assert!(resources.snapshot("catalog").try_grow(21).is_err());
        assert_eq!(statement.query_peak(), 40);
        assert_eq!(engine.memory_pool().reserved(), 40);
        assert_eq!(admission.snapshot().running, 1);

        drop(resources);

        assert_eq!(admission.snapshot().running, 0);
        assert_eq!(engine.memory_pool().reserved(), 0);
    }

    #[test]
    fn statements_share_node_capacity_but_track_independent_peaks() {
        for limit in [None, Some(60)] {
            let engine = statement_engine(limit);
            let pg = start(&engine, Protocol::Pgwire);
            let flight = start(&engine, Protocol::FlightSql);

            let mut first = MemoryConsumer::new("pg").register(pg.memory_pool());
            let mut second = MemoryConsumer::new("flight").register(flight.memory_pool());

            first.try_grow(40).unwrap();
            second.try_grow(50).unwrap();
            assert!(second.try_grow(11).is_err());
            assert_eq!(engine.memory_pool().reserved(), 90);
            assert_eq!((pg.query_peak(), flight.query_peak()), (40, 50));

            first.free();
            assert_eq!(second.try_grow(11).is_ok(), limit.is_none());

            drop(second);

            assert_eq!(engine.memory_pool().reserved(), 0);
        }
    }
}
