//! A node reuses its connections to another node: exchange reads take an
//! idle one from an [`ExchangePool`] and give it back after a clean end, one
//! stream on a connection at a time; task submissions and dynamic-filter
//! messages share one connection per node.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arneb_common::stream::{collect_stream, SendableRecordBatchStream};
use arneb_common::types::ScalarValue;
use arneb_common::{Domain, DynamicFilterId, QueryId, StageId, TaskId};
use arneb_rpc::{
    notify_dynamic_filter, report_dynamic_filters, report_task_failure, serve_flight, submit_task,
    BroadcastOutputBuffer, ClusterSecret, ClusterSecurity, ClusterTls, ExchangeClient,
    ExchangePool, FlightState, NotifyDynamicFilterRequest, ReportDynamicFilterRequest,
    TaskDescriptor, TaskFailureReport,
};
use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use futures::StreamExt;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

const LONG: Duration = Duration::from_secs(600);
const LIMIT: Duration = Duration::from_secs(20);

/// The connections a node was reached through.
#[derive(Default)]
struct Connections {
    accepted: AtomicUsize,
    open: AtomicUsize,
}

impl Connections {
    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    /// Wait until `n` connections are open.
    async fn wait_open(&self, n: usize) {
        for _ in 0..200 {
            if self.open.load(Ordering::SeqCst) == n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("{} open, want {n}", self.open.load(Ordering::SeqCst));
    }
}

/// Serve `state` behind a counting TCP proxy on `port` (0 for any). Notifying
/// `crash` makes the node vanish: the port closes and the connections stay
/// open, their client not told, until the client sends something and gets a
/// reset, as from the kernel of a restarted host.
async fn node(
    port: u16,
    state: FlightState,
    security: ClusterSecurity,
    counts: Arc<Connections>,
    crash: Arc<tokio::sync::Notify>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = serve_flight(listener, state, &security).await;
    });
    let front = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    let port = front.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        loop {
            let (mut inbound, _) = tokio::select! {
                accepted = front.accept() => accepted.unwrap(),
                _ = crash.notified() => return,
            };
            counts.accepted.fetch_add(1, Ordering::SeqCst);
            counts.open.fetch_add(1, Ordering::SeqCst);
            let (counts, crash) = (counts.clone(), crash.clone());
            tokio::spawn(async move {
                let mut outbound = TcpStream::connect(backend).await.unwrap();
                let crashed = tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => false,
                    _ = crash.notified() => true,
                };
                if crashed {
                    drop(outbound);
                    // What the client sent before the crash is not answered.
                    let settle = tokio::time::Instant::now() + Duration::from_millis(100);
                    let mut buf = [0u8; 4096];
                    while let Ok(Ok(1..)) =
                        tokio::time::timeout_at(settle, inbound.read(&mut buf)).await
                    {
                    }
                    let _ = inbound.readable().await;
                    let _ = inbound.set_zero_linger();
                }
                drop(inbound);
                counts.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (port, task)
}

/// [`node`] without a crash, reached at the returned address.
async fn plain_node(state: FlightState) -> (String, Arc<Connections>) {
    let counts = Arc::new(Connections::default());
    let (port, _) = node(
        0,
        state,
        ClusterSecurity::default(),
        counts.clone(),
        Default::default(),
    )
    .await;
    (format!("http://127.0.0.1:{port}"), counts)
}

/// Task `t`'s finished output: `batches` batches of `rows` rows each.
fn output(state: &FlightState, batches: usize, rows: usize) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let buffer = BroadcastOutputBuffer::new(schema.clone());
    for b in 0..batches {
        let values = Int64Array::from_iter_values((0..rows).map(|r| (b * rows + r) as i64));
        buffer.write_batch(RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap());
    }
    buffer.finish();
    state.register_broadcast_buffer("t".into(), Arc::new(buffer));
}

fn pool(idle_limit: Duration) -> Arc<ExchangePool> {
    Arc::new(ExchangePool::new(ClusterSecurity::default(), idle_limit))
}

async fn open(addr: &str, pool: &Arc<ExchangePool>) -> SendableRecordBatchStream {
    let client = ExchangeClient::new(addr).with_pool(pool.clone());
    tokio::time::timeout(LIMIT, client.fetch_partition("t", 0))
        .await
        .expect("open timed out")
        .unwrap()
}

async fn rows(stream: SendableRecordBatchStream) -> usize {
    let batches = tokio::time::timeout(LIMIT, collect_stream(stream))
        .await
        .expect("read timed out")
        .unwrap();
    batches.iter().map(|b| b.num_rows()).sum()
}

#[tokio::test]
async fn reads_one_after_another_use_one_connection() {
    let state = FlightState::new();
    output(&state, 3, 10);
    let (addr, counts) = plain_node(state).await;
    let pool = pool(LONG);
    for _ in 0..5 {
        assert_eq!(rows(open(&addr, &pool).await).await, 30);
    }
    assert_eq!(counts.accepted(), 1);
}

/// Without a pool of its own a client uses the process's, as every operator
/// does.
#[tokio::test]
async fn clients_share_the_connections_of_the_process() {
    let state = FlightState::new();
    output(&state, 1, 10);
    let (addr, counts) = plain_node(state).await;
    for _ in 0..3 {
        let stream = ExchangeClient::new(&addr).fetch_partition("t", 0).await;
        assert_eq!(rows(stream.unwrap()).await, 10);
    }
    assert_eq!(counts.accepted(), 1);
}

/// An output without rows ends before its stream is handed out.
#[tokio::test]
async fn an_empty_read_gives_its_connection_back() {
    let state = FlightState::new();
    output(&state, 0, 0);
    let (addr, counts) = plain_node(state).await;
    let pool = pool(LONG);
    for _ in 0..3 {
        assert_eq!(rows(open(&addr, &pool).await).await, 0);
    }
    assert_eq!(counts.accepted(), 1);
}

/// Streams nobody reads hold back what their connection has room for. A join
/// reads one side to its end before it touches the other, so a read must not
/// wait for them.
#[tokio::test]
async fn unread_streams_do_not_hold_up_another_read() {
    let state = FlightState::new();
    output(&state, 16, 64 * 1024); // 8 MiB
    let (addr, counts) = plain_node(state).await;
    let pool = pool(LONG);
    let mut unread = Vec::new();
    for _ in 0..6 {
        unread.push(open(&addr, &pool).await);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rows(open(&addr, &pool).await).await, 16 * 64 * 1024);
    assert_eq!(counts.accepted(), 7);
    for stream in unread {
        assert_eq!(rows(stream).await, 16 * 64 * 1024);
    }
    // All seven are idle now and serve the next reads.
    let again = futures::future::join_all((0..7).map(|_| open(&addr, &pool))).await;
    assert_eq!(counts.accepted(), 7);
    drop(again);
}

/// The connection of a read given up half-way is closed, not reused.
#[tokio::test]
async fn a_read_given_up_closes_its_connection() {
    let state = FlightState::new();
    output(&state, 16, 64 * 1024);
    let (addr, counts) = plain_node(state).await;
    let pool = pool(LONG);
    let mut stream = open(&addr, &pool).await;
    stream.next().await.unwrap().unwrap();
    drop(stream);
    counts.wait_open(0).await;
    assert_eq!(rows(open(&addr, &pool).await).await, 16 * 64 * 1024);
    assert_eq!(counts.accepted(), 2);
}

/// Idle connections are closed after the limit, with no other read to
/// trigger it. One in use for longer than that is not idle.
#[tokio::test]
async fn idle_connections_are_closed() {
    let state = FlightState::new();
    output(&state, 16, 64 * 1024);
    let (addr, counts) = plain_node(state).await;
    let pool = pool(Duration::from_millis(300));
    let slow = open(&addr, &pool).await;
    let (a, b) = tokio::join!(open(&addr, &pool), open(&addr, &pool));
    tokio::join!(rows(a), rows(b));
    counts.wait_open(1).await;
    assert_eq!(rows(slow).await, 16 * 64 * 1024);
    counts.wait_open(0).await;
    assert_eq!(rows(open(&addr, &pool).await).await, 16 * 64 * 1024);
}

fn cluster_security() -> ClusterSecurity {
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = rcgen::Issuer::new(ca_params, ca_key);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&key, &issuer)
        .unwrap();
    ClusterSecurity {
        secret: Some(ClusterSecret::new("k".repeat(40)).unwrap()),
        tls: Some(ClusterTls {
            cert_pem: cert.pem().into_bytes(),
            key_pem: key.serialize_pem().into_bytes(),
            ca_pem: ca.pem().into_bytes(),
        }),
    }
}

/// The pool's security is on its connections, and a client with security of
/// its own never gets one of them.
#[tokio::test]
async fn pooled_connections_keep_the_cluster_security() {
    let security = cluster_security();
    let state = FlightState::new();
    output(&state, 1, 10);
    let counts = Arc::new(Connections::default());
    let (port, _) = node(
        0,
        state,
        security.clone(),
        counts.clone(),
        Default::default(),
    )
    .await;
    let addr = format!("http://localhost:{port}");
    let pool = Arc::new(ExchangePool::new(security.clone(), LONG));
    for _ in 0..3 {
        assert_eq!(rows(open(&addr, &pool).await).await, 10);
    }
    assert_eq!(counts.accepted(), 1);

    let stranger = ClusterSecurity {
        secret: Some(ClusterSecret::new("x".repeat(40)).unwrap()),
        ..security
    };
    let refused = ExchangeClient::new(&addr)
        .with_pool(pool)
        .with_security(stranger)
        .fetch_partition("t", 0)
        .await;
    assert!(refused.is_err());
    assert_eq!(counts.accepted(), 2);
}

/// A node restarted on the same address while connections to it were idle:
/// the reads that find them dead reach the new process.
#[tokio::test]
async fn reads_reach_a_node_restarted_on_the_same_address() {
    let counts = Arc::new(Connections::default());
    let crash = Arc::new(tokio::sync::Notify::new());
    let state = FlightState::new();
    output(&state, 1, 10);
    let none = ClusterSecurity::default;
    let (port, task) = node(0, state, none(), counts.clone(), crash.clone()).await;
    let addr = format!("http://127.0.0.1:{port}");
    let pool = pool(LONG);
    // More idle connections than a read has attempts.
    let streams = futures::future::join_all((0..6).map(|_| open(&addr, &pool))).await;
    for stream in streams {
        assert_eq!(rows(stream).await, 10);
    }
    crash.notify_waiters();
    task.await.unwrap();

    let state = FlightState::new();
    output(&state, 1, 20);
    node(port, state, none(), counts, crash).await;
    for _ in 0..3 {
        assert_eq!(rows(open(&addr, &pool).await).await, 20);
    }
}

fn task(partition: usize) -> TaskDescriptor {
    TaskDescriptor {
        task_id: TaskId {
            stage_id: StageId(1),
            partition_id: partition as _,
        },
        stage_id: StageId(1),
        query_id: QueryId::new(),
        plan_json: "{}".into(),
        output_partitions: 1,
        output_hash_columns: Vec::new(),
        broadcast: false,
        broadcast_consumers: 0,
        output_readers: 1,
        source_exchanges: Vec::new(),
        pending_dynamic_filters: Vec::new(),
        scan_task_count: 1,
        must_drain: false,
        write: None,
        catalog_version: None,
        dynamic_filtering: None,
    }
}

fn domain() -> Domain {
    Domain::DistinctValues(vec![ScalarValue::Int64(11)])
}

/// A state that records the kind of each message it gets.
fn recording() -> (FlightState, Arc<Mutex<Vec<&'static str>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut state = FlightState::new();
    let s = seen.clone();
    state.set_task_callback(Arc::new(move |_| s.lock().unwrap().push("task")));
    let s = seen.clone();
    state.set_df_report_callback(Arc::new(move |_| s.lock().unwrap().push("report")));
    let s = seen.clone();
    state.set_df_notify_callback(Arc::new(move |_| s.lock().unwrap().push("notify")));
    let s = seen.clone();
    state.set_task_failure_callback(Arc::new(move |_| s.lock().unwrap().push("failure")));
    (state, seen)
}

/// One message of each kind; panics when one is not acknowledged.
async fn send_all(addr: &str) {
    let t = task(0);
    submit_task(addr, &t).await.unwrap();
    let report = ReportDynamicFilterRequest {
        query_id: t.query_id,
        task_id: t.task_id,
        df_id: DynamicFilterId(1),
        partition_idx: 0,
        domain: domain(),
    };
    report_dynamic_filters(addr, &report).await.unwrap();
    let notify = NotifyDynamicFilterRequest {
        query_id: t.query_id,
        task_id: t.task_id,
        df_id: DynamicFilterId(1),
        domain: domain(),
    };
    notify_dynamic_filter(addr, &notify).await.unwrap();
    let failure = TaskFailureReport {
        query_id: t.query_id,
        task_id: "q.1.0".into(),
        message: "m".into(),
        resource_exhausted: false,
        data_kind: None,
    };
    report_task_failure(addr, &failure).await.unwrap();
}

#[tokio::test]
async fn messages_to_one_node_share_a_connection() {
    let (state, seen) = recording();
    let (addr, counts) = plain_node(state).await;
    send_all(&addr).await;
    futures::future::join_all((0..4).map(|_| send_all(&addr))).await;
    assert_eq!(seen.lock().unwrap().len(), 20);
    assert_eq!(counts.accepted(), 1);
}

/// Each kind of message finds the shared connection dead in turn and still
/// reaches the restarted node.
#[tokio::test]
async fn messages_reach_a_node_restarted_on_the_same_address() {
    let none = ClusterSecurity::default;
    let counts = Arc::new(Connections::default());
    let crash = Arc::new(tokio::sync::Notify::new());
    let (state, _) = recording();
    let (mut port, mut proxy) = node(0, state, none(), counts.clone(), crash.clone()).await;
    let addr = format!("http://127.0.0.1:{port}");
    send_all(&addr).await;
    let t = task(0);
    for kind in ["task", "report", "notify", "failure"] {
        crash.notify_waiters();
        proxy.await.unwrap();
        let (state, seen) = recording();
        (port, proxy) = node(port, state, none(), counts.clone(), crash.clone()).await;
        let sent = match kind {
            "task" => submit_task(&addr, &t).await,
            "report" => {
                let report = ReportDynamicFilterRequest {
                    query_id: t.query_id,
                    task_id: t.task_id,
                    df_id: DynamicFilterId(1),
                    partition_idx: 0,
                    domain: domain(),
                };
                report_dynamic_filters(&addr, &report).await
            }
            "notify" => {
                let notify = NotifyDynamicFilterRequest {
                    query_id: t.query_id,
                    task_id: t.task_id,
                    df_id: DynamicFilterId(1),
                    domain: domain(),
                };
                notify_dynamic_filter(&addr, &notify).await
            }
            _ => {
                let failure = TaskFailureReport {
                    query_id: t.query_id,
                    task_id: "q.1.0".into(),
                    message: "m".into(),
                    resource_exhausted: false,
                    data_kind: None,
                };
                report_task_failure(&addr, &failure).await
            }
        };
        sent.unwrap_or_else(|e| panic!("{kind}: {e}"));
        assert_eq!(*seen.lock().unwrap(), [kind]);
    }
    assert_eq!(counts.accepted(), 5, "one connection per life of the node");
}

/// A node that is gone fails the message at once, and in words the
/// coordinator takes for a lost worker (`is_transport_failure`).
#[tokio::test]
async fn a_message_to_a_stopped_node_fails_as_a_lost_connection() {
    let counts = Arc::new(Connections::default());
    let crash = Arc::new(tokio::sync::Notify::new());
    let (state, _) = recording();
    let (port, proxy) = node(0, state, ClusterSecurity::default(), counts, crash.clone()).await;
    let addr = format!("http://127.0.0.1:{port}");
    submit_task(&addr, &task(0)).await.unwrap();
    crash.notify_waiters();
    proxy.await.unwrap();
    let error = tokio::time::timeout(LIMIT, submit_task(&addr, &task(1)))
        .await
        .expect("no answer from a stopped node")
        .unwrap_err();
    assert!(
        error.contains("failed to connect") || error.contains("transport error"),
        "{error}"
    );
}
