//! #181: `cancel_query` / `release_query` reuse one channel per worker
//! instead of connecting (and, with TLS, handshaking) on every call, and a
//! failed call drops the channel so a restarted worker is reached again.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arneb_common::QueryId;
use arneb_rpc::{
    cancel_query_with, serve_flight, ClusterSecret, ClusterSecurity, ClusterTls, FlightState,
    QueryChannels,
};
use tokio::io::AsyncReadExt;

/// A CA and a `localhost` node certificate it signed.
fn cluster_tls() -> ClusterTls {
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
    ClusterTls {
        cert_pem: cert.pem().into_bytes(),
        key_pem: key.serialize_pem().into_bytes(),
        ca_pem: ca.pem().into_bytes(),
    }
}

/// The actions a worker received, in order.
type Seen = Arc<Mutex<Vec<(&'static str, QueryId)>>>;

/// A Flight state recording the query ids it was asked to cancel and release.
fn recording_state() -> (FlightState, Seen) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut state = FlightState::new();
    let s = seen.clone();
    state.set_cancel_query_callback(Arc::new(move |q| {
        s.lock().unwrap().push(("cancel", q));
        1
    }));
    let s = seen.clone();
    state.set_release_query_callback(Arc::new(move |q| {
        s.lock().unwrap().push(("release", q));
        1
    }));
    (state, seen)
}

/// Serve `state` with `security` on `listener`.
fn serve(
    listener: tokio::net::TcpListener,
    state: FlightState,
    security: ClusterSecurity,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _ = serve_flight(listener, state, &security).await;
    })
}

/// A TCP proxy on `listener` in front of the Flight server on `backend`,
/// counting the connections it accepts. Aborting the returned task closes
/// the port and every proxied connection, as a stopped process would.
fn proxy(
    listener: tokio::net::TcpListener,
    backend: u16,
    accepted: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                return;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            connections.spawn(async move {
                if let Ok(mut outbound) =
                    tokio::net::TcpStream::connect(("127.0.0.1", backend)).await
                {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    })
}

/// A Flight server for `state` behind a counting [`proxy`] on `port` (0 for
/// any). Returns the proxy's port and task.
async fn worker(
    port: u16,
    state: FlightState,
    security: ClusterSecurity,
    accepted: Arc<AtomicUsize>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = listener.local_addr().unwrap().port();
    serve(listener, state, security);
    let front = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    let port = front.local_addr().unwrap().port();
    let task = proxy(front, backend, accepted);
    tokio::time::sleep(Duration::from_millis(200)).await;
    (port, task)
}

/// Several cancels and releases (some concurrent) to one worker open one
/// connection, with TLS and the bearer secret in force.
#[tokio::test]
async fn calls_to_one_worker_share_one_connection() {
    let security = ClusterSecurity {
        secret: Some(ClusterSecret::new("k".repeat(40)).unwrap()),
        tls: Some(cluster_tls()),
    };
    let (state, seen) = recording_state();
    let accepted = Arc::new(AtomicUsize::new(0));
    let (port, _proxy) = worker(0, state, security.clone(), accepted.clone()).await;
    // `localhost`: the name the test certificate is issued for.
    let addr = format!("http://localhost:{port}");

    let one_shot = security.clone();
    let channels = QueryChannels::new(security);
    let queries: Vec<QueryId> = (0..6).map(|_| QueryId::new()).collect();
    for q in &queries[..3] {
        channels.release_query(&addr, *q).await.unwrap();
    }
    channels.cancel_query(&addr, queries[3]).await.unwrap();
    let (a, b) = tokio::join!(
        channels.release_query(&addr, queries[4]),
        channels.cancel_query(&addr, queries[5]),
    );
    a.unwrap();
    b.unwrap();

    assert_eq!(seen.lock().unwrap().len(), 6);
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        1,
        "one connection for six calls"
    );
    assert_eq!(channels.len(), 1);

    // The one-shot path (every call before #181) connects per call.
    let before = accepted.load(Ordering::SeqCst);
    for _ in 0..3 {
        cancel_query_with(&addr, QueryId::new(), &one_shot)
            .await
            .unwrap();
    }
    assert_eq!(accepted.load(Ordering::SeqCst) - before, 3);
}

/// The pooled channel carries the bearer secret: a worker expecting another
/// secret refuses the call, and the refused channel is not kept.
#[tokio::test]
async fn a_refused_call_drops_the_channel() {
    let (state, seen) = recording_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    serve(
        listener,
        state,
        ClusterSecurity {
            secret: Some(ClusterSecret::new("a".repeat(40)).unwrap()),
            tls: None,
        },
    );
    tokio::time::sleep(Duration::from_millis(200)).await;

    let channels = QueryChannels::new(ClusterSecurity {
        secret: Some(ClusterSecret::new("b".repeat(40)).unwrap()),
        tls: None,
    });
    let err = channels
        .release_query(&format!("http://127.0.0.1:{port}"), QueryId::new())
        .await
        .unwrap_err();
    assert!(err.contains("release_query RPC failed"), "{err}");
    assert!(seen.lock().unwrap().is_empty());
    assert!(channels.is_empty());
}

/// A worker that goes away and comes back on the same address is reached
/// again: the failed call evicts the dead channel and the next one
/// reconnects.
#[tokio::test]
async fn a_worker_restarted_on_the_same_address_is_reached_again() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let (state, first) = recording_state();
    let (port, stop) = worker(0, state, ClusterSecurity::default(), accepted.clone()).await;

    let addr = format!("http://127.0.0.1:{port}");
    let channels = QueryChannels::new(ClusterSecurity::default());
    let q1 = QueryId::new();
    channels.release_query(&addr, q1).await.unwrap();
    assert_eq!(*first.lock().unwrap(), vec![("release", q1)]);

    // The worker stops: its port and every open connection go away.
    stop.abort();
    let _ = stop.await;
    // Aborting only schedules the proxied connections to close; let that
    // happen, or the old worker can still answer the next call.
    tokio::task::yield_now().await;
    let down = channels.cancel_query(&addr, QueryId::new()).await;
    assert!(down.is_err(), "a stopped worker must not ack");
    assert!(channels.is_empty(), "the failed call evicts the channel");

    // It comes back on the same address with fresh state.
    let (state, second) = recording_state();
    worker(port, state, ClusterSecurity::default(), accepted.clone()).await;
    let q2 = QueryId::new();
    channels.release_query(&addr, q2).await.unwrap();
    assert_eq!(*second.lock().unwrap(), vec![("release", q2)]);
    assert_eq!(accepted.load(Ordering::SeqCst), 2);
}

/// `retain` drops the channels of addresses the caller no longer knows.
#[tokio::test]
async fn retain_drops_unknown_addresses() {
    let mut addrs = Vec::new();
    for _ in 0..2 {
        let (state, _) = recording_state();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ));
        serve(listener, state, ClusterSecurity::default());
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let channels = QueryChannels::new(ClusterSecurity::default());
    for addr in &addrs {
        channels.release_query(addr, QueryId::new()).await.unwrap();
    }
    assert_eq!(channels.len(), 2);
    channels.retain(|a| a == addrs[0]);
    assert_eq!(channels.len(), 1);
    channels
        .release_query(&addrs[0], QueryId::new())
        .await
        .unwrap();
    assert_eq!(channels.len(), 1);
}

/// Like [`proxy`], but stopping it (`kill`) leaves the connections it
/// accepted open, as a crashed host would: the client is not told. The
/// first bytes the client then sends on one get a reset, as the restarted
/// process's kernel answers a connection it does not know.
fn silently_dying_proxy(
    listener: tokio::net::TcpListener,
    backend: u16,
    accepted: Arc<AtomicUsize>,
    kill: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let accept = tokio::select! {
                accept = listener.accept() => accept,
                _ = kill.notified() => return,
            };
            let Ok((mut inbound, _)) = accept else {
                return;
            };
            accepted.fetch_add(1, Ordering::SeqCst);
            let kill = kill.clone();
            tokio::spawn(async move {
                let Ok(mut outbound) = tokio::net::TcpStream::connect(("127.0.0.1", backend)).await
                else {
                    return;
                };
                let killed = tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => false,
                    _ = kill.notified() => true,
                };
                if killed {
                    drop(outbound);
                    // Bytes the client sent before the restart (window
                    // updates and the like) belong to the old process.
                    let mut buf = [0u8; 4096];
                    let settle = tokio::time::Instant::now() + Duration::from_millis(100);
                    while let Ok(Ok(n)) =
                        tokio::time::timeout_at(settle, inbound.read(&mut buf)).await
                    {
                        if n == 0 {
                            return;
                        }
                    }
                    let _ = inbound.readable().await;
                    let _ = inbound.set_zero_linger();
                }
            });
        }
    })
}

/// A worker restarted on the same address before the coordinator noticed
/// the old connection is gone still gets the next call: the call fails on
/// the dead connection at the transport level and is retried once on a
/// fresh channel, so no cancel or release is lost.
#[tokio::test]
async fn a_call_on_an_unnoticed_dead_connection_reaches_the_restarted_worker() {
    let accepted = Arc::new(AtomicUsize::new(0));
    let kill = Arc::new(tokio::sync::Notify::new());
    let (state, first) = recording_state();
    let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_port = backend.local_addr().unwrap().port();
    let first_server = serve(backend, state, ClusterSecurity::default());
    let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = front.local_addr().unwrap().port();
    let stop = silently_dying_proxy(front, backend_port, accepted.clone(), kill.clone());
    tokio::time::sleep(Duration::from_millis(200)).await;

    let addr = format!("http://127.0.0.1:{port}");
    let channels = QueryChannels::new(ClusterSecurity::default());
    let q1 = QueryId::new();
    channels.release_query(&addr, q1).await.unwrap();
    assert_eq!(*first.lock().unwrap(), vec![("release", q1)]);

    // The worker restarts on the same address; the cached connection is
    // dead but nothing has told the coordinator yet.
    kill.notify_waiters();
    let _ = stop.await;
    first_server.abort();
    let (state, second) = recording_state();
    worker(port, state, ClusterSecurity::default(), accepted.clone()).await;
    assert_eq!(channels.len(), 1, "the dead channel is still cached");

    let q2 = QueryId::new();
    channels.release_query(&addr, q2).await.unwrap();
    let q3 = QueryId::new();
    channels.cancel_query(&addr, q3).await.unwrap();
    assert_eq!(
        *second.lock().unwrap(),
        vec![("release", q2), ("cancel", q3)]
    );
    assert_eq!(accepted.load(Ordering::SeqCst), 2, "one reconnect");
    assert_eq!(channels.len(), 1);
}
