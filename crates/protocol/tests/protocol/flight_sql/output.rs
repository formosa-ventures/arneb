use arneb_common::memory_pool::{batch_memory_size, MemoryPool};
use arneb_protocol::flight_sql::encode;
use arrow::record_batch::RecordBatch;
use futures::stream;
use prost::Message;
use std::sync::Arc;
use tonic::Status;

#[tokio::test]
async fn schema_reservation_failure_releases_the_pool() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(1));
    let mut frames = encode(
        super::SAMPLE_BATCH.schema(),
        stream::pending(),
        pool.clone(),
        1024,
    );
    let err = frames.try_next().await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    assert!(err.message().contains("flight-sql-output"));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn output_reports_one_profile_per_stream() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::Int32Array;
    use futures::TryStreamExt;
    use std::sync::Mutex;

    // Other tests can register these same tracing callsites concurrently.
    // Isolate the subscriber without linking another protocol test binary.
    const CHILD: &str = "ARNEB_TEST_FLIGHT_PROFILE_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "flight_sql::output::output_reports_one_profile_per_stream",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&result.stdout);
        assert!(
            result.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let log = Log::default();
    let writer = log.clone();
    let sub = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(sub).unwrap();

    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from_iter_values(0..1000)) as _)])
            .unwrap();
    let frames = encode(
        batch.schema(),
        stream::iter([Ok(batch.clone())]),
        pool.clone(),
        1024,
    );
    let data: Vec<_> = frames.try_collect().await.unwrap();
    let bytes: usize = data.iter().map(Message::encoded_len).sum();
    let peak = pool.reserved_peak();
    assert!(data.len() > 2);

    let mut failed = encode(
        batch.schema(),
        stream::iter([Err(Status::unavailable("worker lost"))]),
        pool.clone(),
        1024,
    );
    failed.try_next().await.unwrap().unwrap();
    assert_eq!(
        failed.try_next().await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    drop(failed);

    let mut cancelled = encode(batch.schema(), stream::pending(), pool.clone(), 1024);
    cancelled.try_next().await.unwrap().unwrap();
    drop(cancelled);
    assert_eq!(pool.reserved(), 0);

    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    let events: Vec<_> = text
        .lines()
        .filter(|l| l.contains("arneb::profile") && l.contains("FlightSqlOutput"))
        .collect();
    assert_eq!(events.len(), 3, "{text}");
    for (event, outcome) in events.iter().zip(["completed", "failed", "cancelled"]) {
        assert!(event.contains(outcome), "{event}");
        assert!(
            event.contains("elapsed_ms=") && event.contains("backpressure_wait_ms="),
            "{event}"
        );
    }

    for field in [
        "rows=1000".to_string(),
        "batches=1".to_string(),
        "first_batch_ms=".to_string(),
        format!("frames={}", data.len()),
        format!("split_count={}", data.len() - 2),
        format!("encoded_bytes={bytes}"),
        format!("peak_reserved_bytes={peak}"),
    ] {
        assert!(events[0].contains(&field), "{field}: {}", events[0]);
    }

    // Each server runs a single query so its node peak is an independent
    // reference for the per-query peak in the profile.
    let flight_pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let engine = super::engine()
        .to_builder()
        .memory_pool(flight_pool.clone())
        .build();
    let (port, state) = super::serve_engine(engine).await;

    let channel = super::Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = super::FlightSqlServiceClient::new(channel);

    let info = client.execute("SELECT 1".into(), None).await.unwrap();
    super::read_batches(&mut client, info).await;

    let flight_id = state.engine.query_tracker().list_queries(None)[0].query_id;

    let pg_pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let tracker = Arc::new(arneb_scheduler::QueryTracker::new());

    let port = crate::support::pg_server(crate::support::empty_state(), |s| {
        s.with_memory_pool(pg_pool.clone())
            .with_query_tracker(tracker.clone())
    })
    .await;
    let pg = crate::support::pg_connect(port, "user=reader").await;

    pg.simple_query("SELECT * FROM system.runtime.queries")
        .await
        .unwrap();

    let pg_id = tracker.list_queries(None)[0].query_id;

    let logs = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();

    for (name, id, peak) in [
        ("FlightSqlPlan", flight_id, None),
        (
            "FlightSqlQuery",
            flight_id,
            Some(flight_pool.reserved_peak()),
        ),
        ("PgwireQuery", pg_id, Some(pg_pool.reserved_peak())),
    ] {
        let events: Vec<_> = logs.lines().filter(|l| l.contains(name)).collect();
        assert_eq!(events.len(), 1, "{logs}");

        let event = events[0];
        let field = |key: &str| event.split_whitespace().find_map(|s| s.strip_prefix(key));

        assert_eq!(field("query_id="), Some(id.to_string().as_str()), "{event}");

        if let Some(peak) = peak {
            assert!(peak > 0);
            assert_eq!(
                field("query_peak_bytes=")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap(),
                peak
            );
            assert!(field("elapsed_ms=").is_some());
        } else {
            assert!(field("queue_ms=").is_some());
            assert!(field("planning_ms=").is_some());
        }
    }
}

#[tokio::test]
async fn list_frames_count_only_the_sliced_values() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::ListArray;
    use arrow::datatypes::Int32Type;
    use futures::TryStreamExt;

    let array =
        ListArray::from_iter_primitive::<Int32Type, _, _>((0..4096).map(|i| Some(vec![Some(i)])));
    let batch = RecordBatch::try_from_iter([("a", Arc::new(array) as _)]).unwrap();
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));

    let encoded: Vec<_> = encode(
        batch.schema(),
        stream::iter([Ok(batch.clone())]),
        pool.clone(),
        1024,
    )
    .try_collect()
    .await
    .unwrap();
    assert!(encoded.len() > 2);
    assert!(encoded.iter().all(|frame| frame.encoded_len() <= 1024));

    let decoded = arrow_flight::utils::flight_data_to_batches(&encoded).unwrap();
    assert_eq!(
        arrow::compute::concat_batches(batch.schema_ref(), &decoded).unwrap(),
        batch
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_small_result_does_not_reserve_the_full_frame_limit() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(4096));
    let frames = encode(
        super::SAMPLE_BATCH.schema(),
        stream::iter([Ok(super::SAMPLE_BATCH.clone())]),
        pool.clone(),
        2 * 1024 * 1024,
    );

    assert_eq!(frames.try_collect::<Vec<_>>().await.unwrap().len(), 2);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn frames_are_bounded_and_dropping_the_stream_releases_its_budget() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::Int32Array;
    use futures::TryStreamExt;

    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch =
        RecordBatch::try_from_iter([("n", Arc::new(Int32Array::from_iter_values(0..5000)) as _)])
            .unwrap();

    let frames = || {
        encode(
            batch.schema(),
            stream::iter([Ok(batch.clone())]),
            pool.clone(),
            1024,
        )
    };

    let mut paused = frames();
    paused.try_next().await.unwrap().unwrap();
    paused.try_next().await.unwrap().unwrap();
    assert!(pool.reserved() >= batch_memory_size(&batch));
    drop(paused);
    assert_eq!(pool.reserved(), 0);

    let encoded: Vec<_> = frames().try_collect().await.unwrap();
    assert!(encoded.len() > 2);
    assert!(encoded.iter().all(|frame| frame.encoded_len() <= 1024));

    let decoded = arrow_flight::utils::flight_data_to_batches(&encoded).unwrap();
    assert_eq!(
        arrow::compute::concat_batches(batch.schema_ref(), &decoded).unwrap(),
        batch
    );
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn oversized_row_fails_instead_of_ending_the_stream() {
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arrow::array::StringArray;
    use futures::TryStreamExt;
    let pool = Arc::new(GreedyMemoryPool::new(1 << 20));
    let batch = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringArray::from(vec!["x".repeat(2048)])) as _,
    )])
    .unwrap();

    let mut frames = encode(
        batch.schema(),
        stream::iter([Ok(batch)]),
        pool.clone(),
        1024,
    );

    frames.try_next().await.unwrap().unwrap();
    assert_eq!(
        frames.try_next().await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
    assert_eq!(pool.reserved(), 0);
}
