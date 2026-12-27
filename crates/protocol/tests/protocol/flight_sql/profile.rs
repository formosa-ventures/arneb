//! Capture process-wide tracing and metrics in an isolated test process.
use super::*;
use arneb_common::identifiers::QueryId;
use arneb_common::memory_pool::{GreedyMemoryPool, MemoryPool};
use arneb_scheduler::{AdmissionController, QueryState, QueryTracker};
use arrow::array::StringArray;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Clone, Default)]
pub(super) struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);

        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    pub(super) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

pub(super) fn capture() -> Option<Log> {
    // Other tests can register these same tracing callsites concurrently.
    // Isolate the subscriber without linking another protocol test binary.
    const CHILD: &str = "ARNEB_TEST_FLIGHT_PROFILE_CHILD";

    if std::env::var_os(CHILD).is_none() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(std::thread::current().name().unwrap())
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&result.stdout);

        assert!(
            result.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&result.stderr)
        );

        return None;
    }

    let log = Log::default();
    let writer = log.clone();
    let sub = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(sub).unwrap();

    Some(log)
}

fn profile_event<'a>(logs: &'a str, name: &str, id: QueryId) -> &'a str {
    let id = format!("query_id={id}");
    let mut events = logs
        .lines()
        .filter(|l: &&str| l.contains(name) && l.contains(&id));
    let line = events
        .next()
        .unwrap_or_else(|| panic!("missing {name} for {id}: {logs}"));

    assert!(events.next().is_none(), "duplicate {name} for {id}: {logs}");
    line
}

async fn flight_client(engine: Engine) -> (Channel, Arc<QueryTracker>) {
    let (port, state) = serve_engine(engine).await;
    let channel = connect_to(port).await;

    (channel, state.engine.query_tracker().clone())
}

#[tokio::test]
async fn completed_statements_report_rows_queue_and_peak() {
    let Some(log) = capture() else { return };

    // Each server runs a single query so its node peak is an independent
    // reference for the per-query peak in the profile.
    let flight_pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let engine = super::engine()
        .to_builder()
        .memory_pool(flight_pool.clone())
        .build();
    let (channel, flight) = flight_client(engine).await;
    let mut client = FlightSqlServiceClient::new(channel);

    let info = client.execute("SELECT 1".into(), None).await.unwrap();
    super::read_batches(&mut client, info).await;

    let flight_id = flight.list_queries(None)[0].query_id;

    let pg_pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let tracker = Arc::new(QueryTracker::new());

    let port = crate::support::pg_server(
        crate::support::empty_state(),
        |s: arneb_protocol::ProtocolServer| {
            s.with_memory_pool(pg_pool.clone())
                .with_query_tracker(tracker.clone())
        },
    )
    .await;
    let pg = crate::support::pg_connect(port, "user=reader").await;

    pg.simple_query("SELECT * FROM system.runtime.queries")
        .await
        .unwrap();

    let pg_id = tracker.list_queries(None)[0].query_id;
    let logs = log.text();

    for (name, protocol, id, peak) in [
        ("FlightSqlPlan", "flight_sql", flight_id, None),
        (
            "FlightSqlQuery",
            "flight_sql",
            flight_id,
            Some(flight_pool.reserved_peak()),
        ),
        (
            "PgwireQuery",
            "pgwire",
            pg_id,
            Some(pg_pool.reserved_peak()),
        ),
    ] {
        let event = profile_event(&logs, name, id);
        let field = |key: &str| {
            event
                .split_whitespace()
                .rev()
                .find_map(|s: &str| s.strip_prefix(key))
        };

        assert_eq!(field("protocol=").unwrap().trim_matches('"'), protocol);

        let queue = field("queue_ms=").unwrap().parse::<u64>().unwrap();

        if let Some(peak) = peak {
            assert!(peak > 0);
            assert_eq!(
                field("query_peak_bytes=")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap(),
                peak
            );
            assert!(field("elapsed_ms=").unwrap().parse::<u64>().unwrap() >= queue);
            assert_eq!(field("outcome="), Some("\"finished\""));
            assert_eq!(field("rows="), Some("1"));
        } else {
            let completion = profile_event(&logs, "FlightSqlQuery", id);

            assert!(completion.contains(&format!("queue_ms={queue} ")));
            assert!(field("planning_ms=").is_some());
        }
    }

    let metrics = arneb_common::metrics::render(&[]);

    for protocol in ["pgwire", "flight_sql"] {
        for line in [
            format!("arneb_protocol_queries_running{{protocol=\"{protocol}\"}} 0"),
            format!("arneb_protocol_rows_total{{protocol=\"{protocol}\"}} 1"),
            format!("arneb_protocol_query_duration_seconds_count{{protocol=\"{protocol}\",outcome=\"finished\"}} 1"),
        ] {
            assert!(metrics.lines().any(|l: &str| l == line), "{line}");
        }
    }
}

const SECRET: &str = "private-bind-value";

#[tokio::test]
async fn bound_errors_redact_values_and_report_sqlstate() {
    let Some(log) = capture() else { return };

    arneb_common::metrics::set_slow_query_threshold(Some(Duration::from_millis(1)));

    let tracker = Arc::new(QueryTracker::new());
    let port = crate::support::pg_server(
        crate::support::empty_state(),
        |s: arneb_protocol::ProtocolServer| s.with_query_tracker(tracker.clone()),
    )
    .await;
    let pg = crate::support::pg_connect(port, "user=reader").await;
    let (channel, flight) = flight_client(engine()).await;
    let mut client = FlightSqlServiceClient::new(channel);

    let sql = "SELECT CAST($1 AS VARCHAR) AS v, 42 / 0 AS n";
    pg.query_one(sql, &[&SECRET]).await.unwrap_err();

    let mut stmt = client.prepare(sql.into(), None).await.unwrap();
    stmt.set_parameters(
        RecordBatch::try_from_iter([("v", Arc::new(StringArray::from(vec![SECRET])) as _)])
            .unwrap(),
    )
    .unwrap();

    let info = stmt.execute().await.unwrap();

    // The wait for DoGet counts toward the slow-query threshold.
    tokio::time::sleep(Duration::from_millis(5)).await;
    read_stream_error(&mut client, info).await;

    let logs = log.text();
    let metrics = arneb_common::metrics::render(&[]);

    // An error that quotes the value keeps only its kind.
    let quoting = "SELECT CAST(CAST($1 AS VARCHAR) AS INTEGER)";
    let error = pg.query_one(quoting, &[&SECRET]).await.unwrap_err();
    assert!(error.as_db_error().unwrap().message().contains(SECRET));
    let recorded = tracker
        .list_queries(Some(QueryState::Failed))
        .into_iter()
        .find(|q: &arneb_scheduler::QueryInfo| q.sql == quoting)
        .and_then(|q: arneb_scheduler::QueryInfo| q.error)
        .unwrap();
    assert!(
        recorded.starts_with("invalid text for the target type (SQLSTATE 22P02"),
        "{recorded}"
    );
    assert!(!recorded.contains(SECRET), "{recorded}");

    for (name, protocol, tracker) in [
        ("PgwireQuery", "pgwire", &tracker),
        ("FlightSqlQuery", "flight_sql", &flight),
    ] {
        let mut failed = tracker.list_queries(Some(QueryState::Failed));
        failed.retain(|q: &arneb_scheduler::QueryInfo| q.sql == sql);

        assert_eq!(failed.len(), 1);
        let entry = &failed[0];

        assert_eq!(entry.sql, sql);
        assert_eq!(entry.error.as_deref(), Some("Division by zero"));

        let event = profile_event(&logs, name, entry.query_id);

        assert!(event.contains("outcome=\"failed\""), "{event}");
        assert!(event.contains("sqlstate=\"22012\""), "{event}");

        let line =
            format!("arneb_protocol_queries_total{{protocol=\"{protocol}\",outcome=\"failed\"}} 1");
        assert!(metrics.lines().any(|l: &str| l == line), "{line}");
    }

    let id = flight.list_queries(Some(QueryState::Failed))[0].query_id;
    let slow = profile_event(&logs, "arneb::slow_query", id);

    assert!(
        slow.contains("protocol=\"flight_sql\"") && slow.contains(sql),
        "{slow}"
    );
    assert!(!logs
        .lines()
        .filter(|l: &&str| l.contains("arneb::slow_query"))
        .any(|l: &str| l.contains(SECRET)));
}

#[tokio::test]
async fn cancelled_statements_keep_the_first_terminal_outcome() {
    let Some(log) = capture() else { return };

    arneb_common::metrics::set_slow_query_threshold(Some(Duration::from_millis(1)));

    let admission = AdmissionController::new(1, 1);
    let held = admission.admit("test").unwrap().wait().await;
    let tracker = Arc::new(QueryTracker::new());
    let port = crate::support::pg_server(
        crate::support::empty_state(),
        |s: arneb_protocol::ProtocolServer| {
            s.with_admission(Some(admission.clone()))
                .with_query_tracker(tracker.clone())
        },
    )
    .await;
    let pg = crate::support::pg_connect(port, "user=reader").await;

    let sql = "SELECT CAST($1 AS VARCHAR)";
    let waiting = tokio::spawn(async move { pg.query_one(sql, &[&SECRET]).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while admission.snapshot().queued == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // The tracker wins the race with the protocol's error path.
    let queued = tracker.list_queries(Some(QueryState::Queued));
    let pg_id = queued[0].query_id;

    assert_eq!(queued[0].sql, sql);

    tokio::time::sleep(Duration::from_millis(5)).await;
    tracker.cancel_query(&pg_id).unwrap();
    drop(held);

    let err = waiting.await.unwrap().unwrap_err();

    assert_eq!(err.code().unwrap().code(), "57014");

    let (channel, flight) = flight_client(engine()).await;
    let mut client = FlightSqlServiceClient::new(channel.clone());
    let mut control = arrow_flight::FlightClient::new(channel);
    let info = client.execute("SELECT 17".into(), None).await.unwrap();
    control
        .cancel_flight_info(CancelFlightInfoRequest::new(info))
        .await
        .unwrap();

    let flight_id = flight.list_queries(Some(QueryState::Cancelled))[0].query_id;
    let logs = log.text();
    let slow = profile_event(&logs, "arneb::slow_query", pg_id);

    assert!(
        slow.contains("protocol=\"pgwire\"") && slow.contains(sql),
        "{slow}"
    );
    assert!(!slow.contains(SECRET));

    let metrics = arneb_common::metrics::render(&[]);

    for (name, protocol, id, code) in [
        ("PgwireQuery", "pgwire", pg_id, "sqlstate=\"57014\""),
        (
            "FlightSqlQuery",
            "flight_sql",
            flight_id,
            "grpc_code=Cancelled",
        ),
    ] {
        let event = profile_event(&logs, name, id);

        assert!(
            event.contains("outcome=\"cancelled\"") && event.contains(code),
            "{event}"
        );

        let line = format!(
            "arneb_protocol_queries_total{{protocol=\"{protocol}\",outcome=\"cancelled\"}} 1"
        );
        assert!(metrics.lines().any(|l: &str| l == line), "{line}");
    }
}

#[tokio::test]
async fn catalog_fallback_logs_only_the_template() {
    let Some(log) = capture() else { return };
    let port =
        crate::support::pg_server(crate::support::empty_state(), std::convert::identity).await;
    let pg = crate::support::pg_connect(port, "user=reader").await;

    let sql = "SELECT * FROM information_schema.tables WHERE table_name ~~ $1 ESCAPE '\\'";
    pg.query_typed(sql, &[(&SECRET, tokio_postgres::types::Type::VARCHAR)])
        .await
        .unwrap();

    let logs = log.text();
    let fallbacks: Vec<&str> = logs
        .lines()
        .filter(|l: &&str| l.contains("answered with the fixed result"))
        .collect();
    assert!(!fallbacks.is_empty(), "{logs}");
    assert!(
        fallbacks
            .iter()
            .all(|l: &&str| l.contains("table_name ~~ $1") && !l.contains(SECRET)),
        "{logs}"
    );
    // Describe has no values yet, so only the execution withholds the error.
    assert!(
        fallbacks
            .iter()
            .any(|l: &&str| l.contains("error=invalid syntax (SQLSTATE 42601")),
        "{logs}"
    );
}
