//! The listener enforces the transport and authentication boundary on the wire.
use super::*;
use arrow_flight::Action;
use tokio::time::{timeout, Duration};
use tonic::transport::{Certificate, ClientTlsConfig};

#[tokio::test]
async fn password_auth_requires_tls_and_a_live_session() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let err = FlightSqlServer::from_engine(&engine(), Some(test_auth()))
        .serve(listener, None, futures::future::pending())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("requires TLS"));

    let pki = crate::support::TestPki::new();

    let (port, state) = serve_tls(&pki).await;
    let endpoint = Channel::from_shared(format!("https://127.0.0.1:{port}")).unwrap();
    let connect = |ca: &str| {
        endpoint
            .clone()
            .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca)))
            .unwrap()
    };

    let other = crate::support::TestPki::new();
    assert!(connect(&other.ca_pem).connect().await.is_err());

    let channel = connect(&pki.ca_pem).connect().await.unwrap();
    let mut other_session = FlightSqlServiceClient::new(channel.clone());
    let mut client = FlightSqlServiceClient::new(channel);

    let denied = client.get_catalogs().await.unwrap_err();
    assert_eq!(Status::from(denied).code(), Code::Unauthenticated);
    assert!(client.handshake("reader", "wrong-password").await.is_err());

    client.handshake("reader", "test-password").await.unwrap();
    let info = client.execute(SQL.into(), None).await.unwrap();
    other_session
        .handshake("reader", "test-password")
        .await
        .unwrap();

    let err = other_session
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .err()
        .unwrap();
    assert_eq!(Status::from(err).code(), Code::PermissionDenied);
    assert_eq!(read_batches(&mut client, info).await.len(), 1);

    client.execute(SQL.into(), None).await.unwrap();
    client
        .do_action(Action {
            r#type: "CloseSession".into(),
            body: Default::default(),
        })
        .await
        .unwrap()
        .message()
        .await
        .unwrap()
        .unwrap();

    let denied = client.execute(SQL.into(), None).await.unwrap_err();
    assert_eq!(Status::from(denied).code(), Code::Unauthenticated);
    timeout(Duration::from_secs(2), async {
        while state.engine.query_tracker().active_count() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        state
            .engine
            .query_tracker()
            .list_queries(Some(arneb_scheduler::QueryState::Cancelled))
            .len(),
        1
    );
}

#[tokio::test]
async fn stopping_listener_cancels_unclaimed_results_and_releases_port() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = engine();
    let service = FlightSqlServer::from_engine(&engine, None);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        service
            .serve(listener, None, async { stopped.await.unwrap() })
            .await
    });

    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.execute(SQL.into(), None).await.unwrap();
    assert_eq!(engine.query_tracker().active_count(), 1);

    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(engine.query_tracker().active_count(), 0);
    assert_eq!(engine.memory_pool().reserved(), 0);
    let _listener = TcpListener::bind(addr).await.unwrap();
}
