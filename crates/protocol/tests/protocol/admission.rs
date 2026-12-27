//! admission-control D5 end to end, on both listeners. The test holds the
//! only slot itself, so the server's statement must queue (deterministic, no
//! timing), then releases it and the statement completes.

use std::time::Duration;

use serde_json::Value;

use arneb_scheduler::AdmissionController;

use crate::support::{self, empty_state, follow, pg_connect, trino_config};

async fn wait_for(cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

async fn pg_server(admission: &AdmissionController) -> u16 {
    support::pg_server(empty_state(), |s| s.with_admission(Some(admission.clone()))).await
}

async fn pg_client(port: u16) -> tokio_postgres::Client {
    pg_connect(port, "user=t").await
}

#[tokio::test]
async fn pgwire_does_not_execute_a_statement_cancelled_while_queued() {
    use arneb_scheduler::{QueryState, QueryTracker};
    use std::sync::Arc;
    use tokio_postgres::error::SqlState;

    let admission = AdmissionController::new(1, 1);
    let tracker = Arc::new(QueryTracker::new());

    let port = support::pg_server(empty_state(), |s: arneb_protocol::ProtocolServer| {
        s.with_admission(Some(admission.clone()))
            .with_query_tracker(tracker.clone())
    })
    .await;
    let client = pg_connect(port, "user=t").await;

    let held = admission.admit("test").unwrap().wait().await;

    let queued = client.simple_query("SELECT 1");
    tokio::pin!(queued);

    tokio::select! {
        result = &mut queued => panic!("expected a queued statement, got {result:?}"),
        _ = wait_for(|| admission.snapshot().queued == 1) => {}
    }

    // End the tracker entry directly to exercise the transition after admission
    // independently of the protocol's kill switch.
    let id = tracker.list_queries(Some(QueryState::Queued))[0].query_id;
    tracker.cancel_query(&id).unwrap();
    let cancelled = tracker.get_query(&id).unwrap();
    drop(held);

    let err = tokio::time::timeout(Duration::from_secs(5), queued)
        .await
        .unwrap()
        .unwrap_err();

    assert_eq!(err.code(), Some(&SqlState::QUERY_CANCELED));
    let entry = tracker.get_query(&id).unwrap();

    assert_eq!(entry.state, QueryState::Cancelled);
    assert_eq!(entry.error, None);
    assert_eq!(entry.ended, cancelled.ended);
    assert_eq!(entry.rows, None);
    assert_eq!(admission.snapshot().running, 0);
    assert_eq!(admission.snapshot().queued, 0);

    client.simple_query("SELECT 2").await.unwrap();
}

#[tokio::test]
async fn pgwire_queues_rejects_and_bypasses() {
    let admission = AdmissionController::new(1, 1);
    let port = pg_server(&admission).await;
    let held = admission.admit("test").unwrap().wait().await;

    // Queued behind the held slot.
    let waiting = pg_client(port).await;
    let queued = tokio::spawn(async move { waiting.simple_query("SELECT 1").await });
    wait_for(|| admission.snapshot().queued == 1).await;
    assert!(!queued.is_finished());

    // Queue full: rejected at once with 53000.
    let other = pg_client(port).await;
    let err = other.simple_query("SELECT 2").await.unwrap_err();
    let db = err.as_db_error().expect("server error");
    assert_eq!(db.code().code(), "53000", "{}", db.message());
    assert!(db.message().contains("queue is full"), "{}", db.message());

    // Session and metadata statements bypass admission.
    other
        .simple_query("SET search_path TO default")
        .await
        .unwrap();
    other
        .simple_query("SELECT typname FROM pg_catalog.pg_type LIMIT 1")
        .await
        .unwrap();

    drop(held);
    let rows = tokio::time::timeout(Duration::from_secs(5), queued)
        .await
        .expect("queued statement finished")
        .unwrap()
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(admission.snapshot().running, 0);
}

async fn trino_server(admission: &AdmissionController) -> String {
    support::trino_server(trino_config(), empty_state(), |s| {
        s.with_admission(Some(admission.clone()))
    })
    .await
}

async fn submit(http: &reqwest::Client, base: &str, sql: &str) -> Value {
    http.post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "t")
        .body(sql.to_owned())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn next(http: &reqwest::Client, doc: &Value) -> Value {
    let uri = doc["nextUri"].as_str().expect("nextUri");
    http.get(uri).send().await.unwrap().json().await.unwrap()
}

#[tokio::test]
async fn trino_reports_queued_then_runs_and_rejects_when_full() {
    let admission = AdmissionController::new(1, 1);
    let base = trino_server(&admission).await;
    let http = reqwest::Client::new();
    let held = admission.admit("test").unwrap().wait().await;

    let mut doc = submit(&http, &base, "SELECT 1").await;
    wait_for(|| admission.snapshot().queued == 1).await;
    doc = next(&http, &doc).await;
    assert_eq!(doc["stats"]["state"], "QUEUED", "{doc}");
    assert_eq!(doc["stats"]["queued"], true);

    // A second query over the full queue fails with QUERY_QUEUE_FULL.
    let mut full = submit(&http, &base, "SELECT 2").await;
    while full.get("nextUri").is_some() {
        full = next(&http, &full).await;
    }
    assert_eq!(full["stats"]["state"], "FAILED", "{full}");
    assert_eq!(full["error"]["errorName"], "QUERY_QUEUE_FULL", "{full}");
    assert_eq!(
        full["error"]["errorType"], "INSUFFICIENT_RESOURCES",
        "{full}"
    );

    drop(held);
    while doc.get("nextUri").is_some() {
        doc = next(&http, &doc).await;
    }
    assert_eq!(doc["stats"]["state"], "FINISHED", "{doc}");
    wait_for(|| admission.snapshot().running == 0).await;
}

#[tokio::test]
async fn unlimited_admission_never_queues() {
    let admission = AdmissionController::new(0, 0);
    let port = pg_server(&admission).await;
    let client = pg_client(port).await;
    for _ in 0..5 {
        client.simple_query("SELECT 1").await.unwrap();
    }
    assert_eq!(admission.snapshot().queued, 0);
}

#[tokio::test]
async fn trino_execute_is_admitted_like_the_statement_it_runs() {
    let admission = AdmissionController::new(1, 2);
    let base = trino_server(&admission).await;
    let http = reqwest::Client::new();
    let held = admission.admit("test").unwrap().wait().await;

    // `EXECUTE IMMEDIATE` and `EXECUTE` of a prepared SELECT both queue.
    let immediate = submit(&http, &base, "EXECUTE IMMEDIATE 'SELECT 1'").await;
    wait_for(|| admission.snapshot().queued == 1).await;
    let prepared: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "t")
        .header("X-Trino-Prepared-Statement", "q1=SELECT%20%3F%20%2B%201")
        .body("EXECUTE q1 USING 41")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    wait_for(|| admission.snapshot().queued == 2).await;

    // Control statements, including an unknown prepared name, never queue.
    for sql in [
        "SHOW CATALOGS",
        "PREPARE q2 FROM SELECT 1",
        "EXECUTE missing",
    ] {
        let doc = follow(&http, submit(&http, &base, sql).await).await;
        assert!(
            doc["stats"]["state"] == "FINISHED" || doc["stats"]["state"] == "FAILED",
            "{sql}: {doc}"
        );
        assert_ne!(
            doc["error"]["errorName"], "QUERY_QUEUE_FULL",
            "{sql}: {doc}"
        );
    }
    assert_eq!(admission.snapshot().queued, 2);

    drop(held);
    let immediate = follow(&http, immediate).await;
    assert_eq!(immediate["stats"]["state"], "FINISHED", "{immediate}");
    let prepared = follow(&http, prepared).await;
    assert_eq!(prepared["stats"]["state"], "FINISHED", "{prepared}");
    assert_eq!(prepared["data"][0][0], 42, "{prepared}");
    wait_for(|| admission.snapshot().running == 0).await;
}
