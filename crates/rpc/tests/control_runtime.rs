//! #244: Flight served on its own control runtime keeps answering while
//! every execution thread is busy, and the work behind a request still
//! runs on the execution runtime.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arneb_rpc::{BroadcastOutputBuffer, ExchangeClient, FlightState};
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::StreamExt;

const EXEC_THREADS: usize = 2;

fn runtime(name: &str, threads: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name(name)
        .enable_all()
        .build()
        .unwrap()
}

/// Serve `state` on `on` and return its address once it answers.
fn serve(
    on: &tokio::runtime::Runtime,
    client: &tokio::runtime::Runtime,
    state: FlightState,
) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    on.spawn(async move {
        let listener = tokio::net::TcpListener::from_std(listener).unwrap();
        arneb_rpc::__serve_flight_for_test(listener, state).await;
    });
    client.block_on(async {
        for _ in 0..50 {
            if arneb_rpc::ping(&addr, Duration::from_millis(200))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("Flight server never answered");
    });
    addr
}

/// Block every thread of `exec` for `hold`, as CPU-bound operators that
/// never yield do. Returns once all of them are held.
///
/// Blockers are spawned one at a time until `EXEC_THREADS` of them run.
/// A blocking barrier inside the runtime could hang forever: a worker can
/// pull two blockers into its local queue and block on the first, while the
/// other worker, parked, never steals the second. Each new spawn from
/// outside wakes a parked worker, so this always fills every thread.
fn saturate(exec: &tokio::runtime::Runtime, hold: Duration) {
    let started = Arc::new(AtomicUsize::new(0));
    let deadline = Instant::now() + Duration::from_secs(10);
    while started.load(Ordering::SeqCst) < EXEC_THREADS {
        assert!(
            Instant::now() < deadline,
            "the execution threads never all started a blocker"
        );
        let before = started.load(Ordering::SeqCst);
        let started_here = started.clone();
        exec.spawn(async move {
            started_here.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(hold);
        });
        // Give the blocker a moment to start before spawning another.
        let wait_until = Instant::now() + Duration::from_millis(100);
        while started.load(Ordering::SeqCst) == before && Instant::now() < wait_until {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn client() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn ping_answers_while_every_execution_thread_is_busy() {
    let exec = runtime("exec-test", EXEC_THREADS);
    let control = runtime("control-test", 2);
    let client = client();
    let mut state = FlightState::new();
    state.set_execution_runtime(exec.handle().clone());
    let addr = serve(&control, &client, state);

    saturate(&exec, Duration::from_secs(3));
    let started = Instant::now();
    client
        .block_on(arneb_rpc::ping(&addr, Duration::from_secs(1)))
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    exec.shutdown_background();
}

/// The failure #244 fixes: Flight on the runtime whose threads are all
/// held does not answer until they free up.
#[test]
fn ping_waits_when_flight_shares_the_busy_runtime() {
    let exec = runtime("exec-test", EXEC_THREADS);
    let client = client();
    let addr = serve(&exec, &client, FlightState::new());

    saturate(&exec, Duration::from_secs(3));
    let err = client
        .block_on(arneb_rpc::ping(&addr, Duration::from_millis(500)))
        .unwrap_err();
    assert!(err.contains("no answer within 500 ms"), "{err}");
    exec.shutdown_background();
}

#[test]
fn work_a_request_spawns_runs_on_the_execution_runtime() {
    let exec = runtime("exec-test", EXEC_THREADS);
    let control = runtime("control-test", 2);
    let client = client();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let tx = Mutex::new(tx);
    let mut state = FlightState::new();
    state.set_cancel_query_callback(Arc::new(move |_| {
        let tx = tx.lock().unwrap().clone();
        tokio::spawn(async move {
            let name = std::thread::current().name().unwrap_or("").to_string();
            let _ = tx.send(name);
        });
        1
    }));
    state.set_execution_runtime(exec.handle().clone());
    let addr = serve(&control, &client, state);

    client
        .block_on(arneb_rpc::cancel_query(&addr, arneb_common::QueryId::new()))
        .unwrap();
    let thread = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(thread.starts_with("exec-test"), "spawned on {thread}");
}

#[test]
fn do_get_output_reaches_the_consumer_through_the_control_runtime() {
    let exec = runtime("exec-test", EXEC_THREADS);
    let control = runtime("control-test", 2);
    let client = client();
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let buffer = Arc::new(BroadcastOutputBuffer::new(schema.clone()));
    for start in [0i64, 100, 200] {
        let values: Vec<i64> = (start..start + 100).collect();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
        buffer.write_batch(batch);
    }
    buffer.finish();
    let mut state = FlightState::new();
    state.register_broadcast_buffer("q.t".into(), buffer);
    state.set_execution_runtime(exec.handle().clone());
    let addr = serve(&control, &client, state);

    let sum: i64 = client.block_on(async {
        let mut stream = ExchangeClient::new(addr)
            .fetch_partition("q.t", 0)
            .await
            .unwrap();
        let mut sum = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            sum += col.values().iter().sum::<i64>();
        }
        sum
    });
    assert_eq!(sum, (0..300).sum::<i64>());
}
