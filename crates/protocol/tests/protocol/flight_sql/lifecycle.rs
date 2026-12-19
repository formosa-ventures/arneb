//! Statement ownership, registration and cleanup across Flight RPCs.

use super::*;
use arneb_scheduler::{AdmissionController, QueryState};
use arrow_flight::{CancelStatus, FlightClient};
use futures::StreamExt;
use tokio::time::{advance, timeout, Duration};

fn reader() -> Session {
    Session::new("reader")
}

async fn submit(service: &FlightQueries) -> FlightInfo {
    service
        .submit(&reader(), SQL, FlightDescriptor::new_cmd(vec![]))
        .await
        .unwrap()
}

fn ticket(info: &FlightInfo) -> TicketStatementQuery {
    let endpoint = &info.endpoint[0];
    assert!(endpoint.expiration_time.is_none());
    Any::decode(endpoint.ticket.as_ref().unwrap().ticket.clone())
        .unwrap()
        .unpack()
        .unwrap()
        .unwrap()
}

async fn drained(engine: &Engine) {
    timeout(Duration::from_secs(2), async {
        while engine.query_tracker().active_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("query did not reach a terminal state");
}

#[tokio::test]
async fn statement_metrics_follow_claim_finish_cancel_and_expiry() {
    // Prometheus counters are process-wide. Other integration tests submit
    // queries concurrently, so take exact snapshots in a fresh process.
    const CHILD: &str = "ARNEB_TEST_FLIGHT_METRICS_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "flight_sql::lifecycle::statement_metrics_follow_claim_finish_cancel_and_expiry",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let log = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success() && log.contains("1 passed"), "{log}");
        return;
    }

    let metric = |name: &str| {
        let key = format!("arneb_flight_sql_{name} ");
        arneb_common::metrics::render(&[])
            .lines()
            .find_map(|line| line.strip_prefix(&key))
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };

    let engine = engine();
    let service = FlightQueries::new(&engine, Limits::default());
    let result = ticket(&submit(&service).await);
    assert_eq!(metric("pending_tickets"), 1);

    let stream = service.claim(&reader(), &result).unwrap();
    assert_eq!(metric("pending_tickets"), 0);
    assert_eq!(metric("active_streams"), 1);

    let frames: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(metric("active_streams"), 0);
    assert_eq!(metric("rows_total"), 1);
    assert_eq!(
        metric("bytes_total"),
        frames.iter().map(|f| f.encoded_len() as u64).sum::<u64>()
    );
    assert_eq!(metric("first_batch_seconds_count"), 1);

    let metrics = arneb_common::metrics::render(&[]);
    for phase in ["queue", "plan", "start", "fetch", "encode", "demand"] {
        let key = format!("arneb_flight_sql_phase_seconds_count{{phase=\"{phase}\"}} ");
        assert!(
            metrics.lines().any(|line| line
                .strip_prefix(&key)
                .is_some_and(|n| n.parse::<usize>().unwrap() > 0)),
            "{key}"
        );
    }
    service
        .cancel(
            &reader(),
            CancelFlightInfoRequest::new(submit(&service).await),
        )
        .await
        .unwrap();
    assert_eq!(metric("cancellations_total"), 1);

    tokio::time::pause();
    submit(&service).await;
    advance(Duration::from_secs(31)).await;
    drained(&engine).await;
    assert_eq!(metric("timeouts_total"), 1);
    assert_eq!(metric("pending_tickets"), 0);
}

#[tokio::test]
async fn flight_holds_the_shared_slot_until_the_reader_finishes() {
    let admission = AdmissionController::new(1, 1);
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .build();
    let service = FlightQueries::new(&engine, Limits::default());

    let port = crate::support::pg_server(crate::support::empty_state(), |server| {
        server.with_admission(Some(admission.clone()))
    })
    .await;
    let pg = crate::support::pg_connect(port, "user=t").await;

    let info = submit(&service).await;
    let mut frames = service.claim(&reader(), &ticket(&info)).unwrap();

    frames.try_next().await.unwrap().unwrap();

    let waiting = tokio::spawn(async move { pg.simple_query("SELECT 1").await });

    timeout(Duration::from_secs(5), async {
        while admission.snapshot().queued == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    assert_eq!(admission.snapshot().running, 1);

    let err = service
        .submit(&reader(), SQL, FlightDescriptor::default())
        .await
        .unwrap_err();

    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(!waiting.is_finished());

    while frames.try_next().await.unwrap().is_some() {}

    timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(admission.snapshot().running, 0);
    assert_eq!(admission.snapshot().queued, 0);
    assert_eq!(engine.memory_pool().reserved(), 0);
}

#[tokio::test]
async fn tickets_are_opaque_owned_and_single_use() {
    let engine = engine();
    let service = FlightQueries::new(&engine, Limits::default());

    let info = submit(&service).await;
    let first = ticket(&info);
    let second = ticket(&submit(&service).await);
    assert_ne!(first.statement_handle, second.statement_handle);

    let other = Session::new("other");
    assert_eq!(
        service.claim(&other, &first).err().unwrap().code(),
        Code::PermissionDenied
    );
    assert_eq!(
        service
            .cancel(&other, CancelFlightInfoRequest::new(info.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        service
            .claim(&Session::new(""), &first)
            .err()
            .unwrap()
            .code(),
        Code::Unauthenticated
    );

    let mut forged = first.clone();
    forged.statement_handle = vec![0; 16].into();
    assert_eq!(
        service.claim(&reader(), &forged).err().unwrap().code(),
        Code::NotFound
    );

    let frames = service.claim(&reader(), &first).unwrap();
    assert_eq!(
        service.claim(&reader(), &first).err().unwrap().code(),
        Code::NotFound
    );

    let data: Vec<_> = frames.try_collect().await.unwrap();
    assert_eq!(
        arrow_flight::utils::flight_data_to_batches(&data).unwrap(),
        std::slice::from_ref(&*SAMPLE_BATCH)
    );
    assert_eq!(
        service.claim(&reader(), &first).err().unwrap().code(),
        Code::NotFound
    );

    service.shutdown().await;
    let queries = engine.query_tracker().list_queries(None);
    assert_eq!(queries.len(), 2);
    assert!(queries
        .iter()
        .all(|q| q.source == "flight_sql" && q.user.as_deref() == Some("reader")));

    let finished = queries
        .iter()
        .find(|q| q.state == QueryState::Finished)
        .unwrap();
    assert_eq!(finished.rows, Some(1));
    assert_eq!(engine.query_tracker().active_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_claim_has_one_winner() {
    let engine = engine();
    let service = FlightQueries::new(&engine, Limits::default());
    let ticket = ticket(&submit(&service).await);
    let gate = Arc::new(tokio::sync::Barrier::new(2));

    let race = || {
        let (service, gate, ticket) = (service.clone(), gate.clone(), ticket.clone());
        tokio::spawn(async move {
            gate.wait().await;
            service.claim(&reader(), &ticket)
        })
    };

    let (a, b) = tokio::join!(race(), race());
    let results = [a.unwrap(), b.unwrap()];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);

    drop(results);
    drained(&engine).await;
    assert_eq!(
        engine.query_tracker().list_queries(None)[0].state,
        QueryState::Cancelled
    );
}

#[tokio::test(start_paused = true)]
async fn expired_and_idle_results_release_capacity() {
    let admission = AdmissionController::new(1, 1);
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .build();

    let limits = Limits {
        max_queries: 1,
        per_user: 1,
        claim_timeout: Duration::from_secs(3),
        idle_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let service = FlightQueries::new(&engine, limits);

    let unclaimed = ticket(&submit(&service).await);
    tokio::task::yield_now().await;
    assert_eq!(admission.snapshot().running, 1);
    assert_eq!(
        service
            .submit(&reader(), SQL, FlightDescriptor::default())
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );

    advance(Duration::from_secs(4)).await;
    drained(&engine).await;
    assert_eq!(
        service.claim(&reader(), &unclaimed).err().unwrap().code(),
        Code::NotFound
    );
    assert_eq!(admission.snapshot().running, 0);

    let mut frames = service
        .claim(&reader(), &ticket(&submit(&service).await))
        .unwrap();
    frames.try_next().await.unwrap().unwrap();

    advance(Duration::from_secs(6)).await;
    drained(&engine).await;
    assert_eq!(
        frames.try_next().await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
    assert_eq!(admission.snapshot().running, 0);
    assert_eq!(engine.memory_pool().reserved(), 0);
}

#[tokio::test]
async fn cancel_flight_info_on_the_wire() {
    let (port, state) = serve().await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut sql = FlightSqlServiceClient::new(channel.clone());
    let mut client = FlightClient::new(channel);

    let info = sql.execute(SQL.into(), None).await.unwrap();
    let result = client
        .cancel_flight_info(CancelFlightInfoRequest::new(info.clone()))
        .await
        .unwrap();
    assert_eq!(result.status(), CancelStatus::Cancelled);

    let err = sql
        .inner_mut()
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(
        state.engine.query_tracker().list_queries(None)[0].state,
        QueryState::Cancelled
    );
}

#[tokio::test]
async fn queued_read_distinguishes_cancellation_from_failure() {
    for terminal in [QueryState::Cancelled, QueryState::Failed] {
        let admission = AdmissionController::new(1, 1);
        let engine = engine()
            .to_builder()
            .admission(Some(admission.clone()))
            .build();
        let tracker = engine.query_tracker();
        let service = FlightQueries::new(&engine, Limits::default());
        let held = admission.admit("test").unwrap().wait().await;

        let session = reader();
        let request = service.submit(&session, SQL, FlightDescriptor::default());
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        timeout(Duration::from_secs(5), async {
            while admission.snapshot().queued == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let id = tracker.list_queries(Some(QueryState::Queued))[0].query_id;
        let expected = if terminal == QueryState::Cancelled {
            tracker.cancel_query(&id).unwrap();
            Code::Cancelled
        } else {
            tracker.fail_query(&id, "original failure".into()).unwrap();
            Code::Internal
        };
        let before = tracker.get_query(&id).unwrap();
        drop(held);

        let err = timeout(Duration::from_secs(5), request)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.code(), expected);
        if terminal == QueryState::Failed {
            assert_eq!(err.metadata().get("x-arneb-sqlstate").unwrap(), "XX000");
        }

        let after = tracker.get_query(&id).unwrap();
        assert_eq!(after.state, terminal);
        assert_eq!(after.error, before.error);
        assert_eq!(after.ended, before.ended);
        assert_eq!(after.rows, None);
        assert_eq!(admission.snapshot().running, 0);
        assert_eq!(admission.snapshot().queued, 0);
    }
}

#[tokio::test]
async fn queued_kill_and_shutdown_release_admission() {
    let admission = AdmissionController::new(1, 1);
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .build();

    let service = FlightQueries::new(&engine, Limits::default());
    let mut first = service
        .claim(&reader(), &ticket(&submit(&service).await))
        .unwrap();
    first.try_next().await.unwrap().unwrap();

    let session = reader();
    let second = service.submit(&session, SQL, FlightDescriptor::default());
    tokio::pin!(second);
    assert!(futures::poll!(&mut second).is_pending());
    tokio::task::yield_now().await;
    assert_eq!(admission.snapshot().queued, 1);

    let queued = engine
        .query_tracker()
        .list_queries(Some(QueryState::Queued))
        .pop()
        .unwrap();
    engine
        .query_tracker()
        .kill_query(&queued.query_id, "admin")
        .await
        .unwrap();
    assert_eq!(second.await.unwrap_err().code(), Code::Cancelled);
    assert_eq!(admission.snapshot().queued, 0);

    service.shutdown().await;
    assert_eq!(first.try_next().await.unwrap_err().code(), Code::Cancelled);
    assert_eq!(admission.snapshot().running, 0);
    assert_eq!(engine.query_tracker().active_count(), 0);
    assert_eq!(
        service
            .submit(&reader(), SQL, FlightDescriptor::default())
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
}

#[tokio::test]
async fn failed_delivery_is_reported_without_leaking_a_permit() {
    let engine = engine();
    let service = FlightQueries::new(
        &engine,
        Limits {
            frame_bytes: 1,
            ..Default::default()
        },
    );

    let mut frames = service
        .claim(&reader(), &ticket(&submit(&service).await))
        .unwrap();
    assert_eq!(
        frames.next().await.unwrap().unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(
        engine.query_tracker().list_queries(None)[0].state,
        QueryState::Failed
    );
    assert_eq!(engine.memory_pool().reserved(), 0);
}

#[tokio::test(start_paused = true)]
async fn queued_submission_times_out_before_planning() {
    let admission = AdmissionController::new(1, 1);
    let held = admission.admit("other").unwrap().wait().await;
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .statement_timeout(Some(Duration::from_secs(2)))
        .build();

    let service = FlightQueries::new(&engine, Limits::default());
    let session = reader();
    let request = service.submit(
        &session,
        "SELECT * FROM missing",
        FlightDescriptor::default(),
    );

    tokio::pin!(request);
    assert!(futures::poll!(&mut request).is_pending());
    tokio::task::yield_now().await;
    assert_eq!(admission.snapshot().queued, 1);

    advance(Duration::from_secs(3)).await;
    assert_eq!(request.await.unwrap_err().code(), Code::DeadlineExceeded);
    assert_eq!(admission.snapshot().queued, 0);

    drop(held);
    assert_eq!(engine.query_tracker().active_count(), 0);
}

#[tokio::test]
async fn dropped_submission_cancels_its_queue_slot() {
    let admission = AdmissionController::new(1, 1);
    let _held = admission.admit("other").unwrap().wait().await;
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .build();
    let service = FlightQueries::new(&engine, Limits::default());
    {
        let session = reader();

        let request = service.submit(&session, SQL, FlightDescriptor::default());
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::task::yield_now().await;
        assert_eq!(admission.snapshot().queued, 1);
    }

    drained(&engine).await;
    assert_eq!(admission.snapshot().queued, 0);
    assert_eq!(
        engine.query_tracker().list_queries(None)[0].state,
        QueryState::Cancelled
    );
}

#[tokio::test]
async fn quotas_are_shared_by_connections_and_isolate_users() {
    let engine = Engine::builder(
        Arc::new(CatalogManager::new("memory", "default")),
        Arc::new(ConnectorRegistry::new()),
    )
    .build();
    let service = FlightQueries::new(
        &engine,
        Limits {
            max_queries: 2,
            per_user: 1,
            ..Default::default()
        },
    );

    let second = service.clone();
    let first = submit(&service).await;
    let second = &second;
    let request = |name| async move {
        second
            .submit(&Session::new(name), SQL, FlightDescriptor::default())
            .await
    };

    assert_eq!(
        request("reader").await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    request("other").await.unwrap();

    assert_eq!(
        request("third").await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    service
        .cancel(&reader(), CancelFlightInfoRequest::new(first))
        .await
        .unwrap();

    request("third").await.unwrap();
    service.shutdown().await;
    assert_eq!(engine.query_tracker().active_count(), 0);
}

#[tokio::test]
async fn cancel_and_disconnect_after_first_frame_release_memory() {
    for explicit in [false, true] {
        let admission = AdmissionController::new(1, 1);
        let engine = engine()
            .to_builder()
            .admission(Some(admission.clone()))
            .build();
        let service = FlightQueries::new(&engine, Limits::default());

        let info = service
            .submit(
                &reader(),
                "SELECT n FROM numbers",
                FlightDescriptor::default(),
            )
            .await
            .unwrap();

        let mut frames = service.claim(&reader(), &ticket(&info)).unwrap();
        frames.try_next().await.unwrap().unwrap(); // schema
        frames.try_next().await.unwrap().unwrap(); // first batch
        assert!(engine.memory_pool().reserved() > 0);
        assert_eq!(admission.snapshot().running, 1);

        if explicit {
            let cancelled = service
                .cancel(&reader(), CancelFlightInfoRequest::new(info))
                .await
                .unwrap();
            assert_eq!(cancelled.status(), CancelStatus::Cancelled);
            assert_eq!(frames.try_next().await.unwrap_err().code(), Code::Cancelled);
        }

        drop(frames);
        drained(&engine).await;
        assert_eq!(engine.memory_pool().reserved(), 0);
        assert_eq!(admission.snapshot().running, 0);

        let history = engine.query_tracker().list_queries(None);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].state, QueryState::Cancelled);
    }
}

#[tokio::test(start_paused = true)]
async fn statement_deadline_ends_an_active_stream() {
    let engine = engine()
        .to_builder()
        .statement_timeout(Some(Duration::from_secs(1)))
        .build();
    let service = FlightQueries::new(&engine, Limits::default());

    let mut frames = service
        .claim(&reader(), &ticket(&submit(&service).await))
        .unwrap();
    frames.try_next().await.unwrap().unwrap();

    advance(Duration::from_secs(2)).await;
    assert_eq!(
        frames.try_next().await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        engine.query_tracker().list_queries(None)[0].state,
        QueryState::Failed
    );
    assert_eq!(engine.memory_pool().reserved(), 0);
}

#[tokio::test]
async fn worker_failure_reaches_the_wire_before_and_after_data() {
    use arneb_common::error::ArnebError;
    use arneb_engine::{BatchSink, DistributedExecutor};
    use arneb_execution::ExecutionContext;
    use arneb_planner::LogicalPlan;

    struct LostWorker {
        send_batch: bool,
    }
    #[async_trait::async_trait]
    impl DistributedExecutor for LostWorker {
        fn has_workers(&self) -> bool {
            true
        }

        async fn execute(
            &self,
            _: LogicalPlan,
            _: &ExecutionContext,
        ) -> Result<Vec<RecordBatch>, ArnebError> {
            panic!("expected streaming execution")
        }

        async fn execute_into(
            &self,
            _: LogicalPlan,
            _: &ExecutionContext,
            sink: &mut dyn BatchSink,
        ) -> Result<(), ArnebError> {
            assert!(!sink.can_replay());
            if self.send_batch {
                sink.push(SAMPLE_BATCH.clone());
                sink.ready().await;
            }
            Err(ExecutionError::WorkerLost {
                worker_id: "w".into(),
                address: "loopback".into(),
                reason: "injected".into(),
            }
            .into())
        }
    }

    for send_batch in [false, true] {
        let engine = engine()
            .to_builder()
            .distributed_executor(Some(Arc::new(LostWorker { send_batch })))
            .build();
        let (port, state) = serve_engine(engine).await;
        let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = FlightSqlServiceClient::new(channel);

        let info = client.execute(SQL.into(), None).await.unwrap();
        let mut stream = client
            .inner_mut()
            .do_get(info.endpoint[0].ticket.clone().unwrap())
            .await
            .unwrap()
            .into_inner();
        assert!(stream.message().await.unwrap().is_some()); // schema
        if send_batch {
            assert!(stream.message().await.unwrap().is_some());
        }

        assert_eq!(
            stream.message().await.unwrap_err().code(),
            Code::Unavailable
        );

        let history = state.engine.query_tracker().list_queries(None);
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].state, QueryState::Failed);
        assert_eq!(history[0].rows, None);
        assert_eq!(state.engine.memory_pool().reserved(), 0);
    }
}

#[tokio::test]
async fn same_user_on_another_connection_cannot_claim_or_cancel() {
    let (port, state) = serve().await;
    let endpoint = Channel::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    let mut owner = FlightSqlServiceClient::new(endpoint.connect().await.unwrap());
    let mut other = FlightClient::new(endpoint.connect().await.unwrap());

    let info = owner.execute(SQL.into(), None).await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let err = other
        .cancel_flight_info(CancelFlightInfoRequest::new(info.clone()))
        .await
        .unwrap_err();
    assert_eq!(Status::from(err).code(), Code::PermissionDenied);

    let err = other.inner_mut().do_get(ticket).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(read_batches(&mut owner, info).await.len(), 1);

    owner.execute(SQL.into(), None).await.unwrap();
    drop(owner);
    drained(&state.engine).await;
    assert_eq!(
        state
            .engine
            .query_tracker()
            .list_queries(Some(QueryState::Cancelled))
            .len(),
        1
    );
}

#[tokio::test]
async fn planning_errors_and_data_errors_retain_sqlstate() {
    let (port, state) = serve().await;
    let endpoint = Channel::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    let mut client = FlightSqlServiceClient::new(endpoint.connect().await.unwrap());

    let denied = client
        .execute("SELECT * FROM secret".into(), None)
        .await
        .unwrap_err();
    let denied = Status::from(denied);
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert_eq!(denied.metadata().get("x-arneb-sqlstate").unwrap(), "42501");

    state.engine.access_rules().replace(None);
    for prepare in [true, false] {
        let err = if prepare {
            client
                .prepare("SELECT * FROM missing".into(), None)
                .await
                .err()
                .unwrap()
        } else {
            client
                .execute("SELECT * FROM missing".into(), None)
                .await
                .unwrap_err()
        };
        let status = Status::from(err);
        assert_eq!(status.code(), Code::NotFound);
        assert!(status.message().contains("42P01"));
    }

    let info = client.execute("SELECT 42 / 0".into(), None).await.unwrap();
    let mut stream = client
        .inner_mut()
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .into_inner();
    let err = loop {
        match stream.message().await {
            Ok(Some(_)) => continue,
            Ok(None) => panic!("error stream ended successfully"),
            Err(e) => break e,
        }
    };

    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("22012"));
    assert_eq!(
        state
            .engine
            .query_tracker()
            .list_queries(Some(QueryState::Failed))
            .len(),
        4
    );
}

#[tokio::test]
async fn runtime_and_information_schema_use_the_callers_access_view() {
    let (port, state) = serve().await;
    let tracker = state.engine.query_tracker();
    let other = tracker.create_query_from("SELECT 17".into(), "flight_sql", Some("other".into()));
    tracker.finish_query(&other, 1).unwrap();

    let mut client = FlightSqlServiceClient::new(
        Channel::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );

    for (sql, expected) in [
        ("SELECT count(*) AS information_schema FROM numbers", 12000),
        ("SELECT count(*) FROM system.runtime.queries WHERE \"user\" = 'other'", 0),
        ("SELECT count(*) FROM information_schema.tables WHERE table_name='numbers'", 1),
        ("SELECT count(*) FROM information_schema.tables WHERE table_name='secret'", 0),
        ("SELECT count(*) FROM information_schema.columns WHERE table_name='numbers' AND column_name='n'", 1),
        ("SELECT count(*) FROM numbers WHERE 'information_schema.tables' IS NOT NULL /* system.runtime.queries */", 12000),
    ] {
        let info = client.execute(sql.to_owned(), None).await.unwrap();
        let rows = read_batches(&mut client, info).await;
        assert_eq!(rows[0].column(0).as_ref(), &arrow::array::Int64Array::from(vec![expected]), "{sql}");
    }

    client.set_header("x-arneb-catalog", "arneb");
    client.set_header("x-arneb-schema", "missing");
    let err = client
        .execute("SELECT n FROM numbers".into(), None)
        .await
        .unwrap_err();
    assert!(matches!(
        Status::from(err).code(),
        Code::NotFound | Code::PermissionDenied
    ));

    client.set_header("x-arneb-schema", "default");
    client.set_header("x-arneb-statement-timeout", "invalid");
    let err = client.execute(SQL.into(), None).await.unwrap_err();
    assert_eq!(Status::from(err).code(), Code::InvalidArgument);
}

#[tokio::test]
async fn server_deadline_caps_session_timeout_for_queries_and_metadata() {
    let admission = AdmissionController::new(1, 1);
    let engine = engine()
        .to_builder()
        .admission(Some(admission.clone()))
        .statement_timeout(Some(Duration::from_millis(100)))
        .build();

    let (port, state) = serve_engine(engine).await;
    let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_header("x-arneb-statement-timeout", "30s");

    let held = admission.admit("other").unwrap().wait().await;
    let err = timeout(Duration::from_secs(3), client.execute(SQL.into(), None))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(Status::from(err).code(), Code::DeadlineExceeded);

    let info = client.get_catalogs().await.unwrap();
    let err = timeout(
        Duration::from_secs(3),
        client.do_get(info.endpoint[0].ticket.clone().unwrap()),
    )
    .await
    .unwrap()
    .err()
    .unwrap();

    assert_eq!(Status::from(err).code(), Code::DeadlineExceeded);
    assert_eq!(admission.snapshot().queued, 0);
    assert_eq!(state.engine.query_tracker().active_count(), 0);
    drop(held);
}
