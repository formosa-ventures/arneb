//! Query tracking and resource accounting for pgwire and Flight SQL.

use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::identifiers::QueryId;
use arneb_common::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation, QueryMemoryPool};
use arneb_engine::{admission_label, Engine};
use arneb_scheduler::{
    AdmissionController, AdmissionError, AdmissionPermit, Canceller, QueryState, QueryTracker,
};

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
    tracker: Arc<QueryTracker>,
    pool: Arc<QueryMemoryPool>,
    ended: bool,
}

impl TrackedStatement {
    pub(crate) fn start(
        engine: &Engine,
        source: &'static str,
        sql: &str,
        user: Option<String>,
        cancel: Canceller,
    ) -> Self {
        let tracker = engine.query_tracker().clone();
        let id = tracker.create_query_from(sql.to_owned(), source, user);
        tracker.set_canceller(&id, cancel);

        Self {
            id,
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

    pub(crate) fn advance_to(&mut self, state: QueryState) -> Result<(), AdvanceError> {
        self.tracker.advance_to(&self.id, state).map_err(|error| {
            if self.tracker.cancelled_by(&self.id).is_some() {
                // The tracker already recorded the cancellation. Neither the
                // protocol error path nor Drop should submit a second outcome.
                self.ended = true;
                AdvanceError::Cancelled
            } else {
                AdvanceError::Execution(error)
            }
        })
    }

    /// Record the first outcome only. A concurrent tracker kill may already
    /// have put the entry in a terminal state.
    pub(crate) fn complete(&mut self, outcome: Outcome) {
        if self.ended {
            return;
        }

        self.ended = true;

        let result = match outcome {
            Outcome::Finished(rows) => self.tracker.finish_query(&self.id, rows),
            Outcome::Failed(message) => self.tracker.fail_query(&self.id, message),
            Outcome::Cancelled => self.tracker.cancel_query(&self.id),
        };

        if let Err(error) = result {
            tracing::debug!(%error, query_id = %self.id, "query already ended");
        }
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

    fn start(engine: &Engine, source: &'static str) -> TrackedStatement {
        TrackedStatement::start(
            engine,
            source,
            "SELECT 1",
            Some("reader".into()),
            KillSwitch::new().canceller(|_| {}),
        )
    }

    #[test]
    fn drop_cancels_unfinished_work_and_preserves_the_first_outcome() {
        let engine = statement_engine(None);
        let tracker = engine.query_tracker();

        let mut pg = start(&engine, "pgwire");
        let flight = start(&engine, "flight_sql");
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
        let mut statement = start(&engine, "flight_sql");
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
        let statement = start(&engine, "pgwire");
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
            let pg = start(&engine, "pgwire");
            let flight = start(&engine, "flight_sql");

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
