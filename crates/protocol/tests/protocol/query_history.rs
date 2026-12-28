//! Query history end to end: pgwire and Trino statements are recorded in a
//! shared `QueryTracker` and readable as `system.runtime.queries` through
//! both protocols.

use std::sync::Arc;

use serde_json::Value;
use tokio_postgres::SimpleQueryMessage;

use arneb_scheduler::QueryTracker;

use crate::support::{self, empty_state, pg_connect, trino_config};

async fn pg(tracker: Arc<QueryTracker>, user: &str) -> tokio_postgres::Client {
    let port = support::pg_server(empty_state(), |s| s.with_query_tracker(tracker)).await;
    pg_connect(port, &format!("user={user}")).await
}

async fn trino(tracker: Arc<QueryTracker>) -> String {
    support::trino_server(trino_config(), empty_state(), |s| {
        s.with_query_tracker(tracker)
    })
    .await
}

/// Submit `sql` as `user` and follow nextUri; returns every data row.
async fn trino_rows(base: &str, user: &str, sql: &str) -> Vec<Vec<Value>> {
    let http = reqwest::Client::new();
    let mut doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", user)
        .body(sql.to_string())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut rows = Vec::new();
    loop {
        if let Some(data) = doc.get("data").and_then(Value::as_array) {
            rows.extend(data.iter().map(|r| r.as_array().unwrap().clone()));
        }
        let Some(next) = doc.get("nextUri").and_then(Value::as_str) else {
            break;
        };
        doc = http.get(next).send().await.unwrap().json().await.unwrap();
    }
    rows
}

fn pg_rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
            }
            _ => None,
        })
        .collect()
}

fn queries_total(outcome: &str) -> f64 {
    let series = format!("arneb_queries_total{{outcome=\"{outcome}\"}} ");
    arneb_common::metrics::render(&[])
        .lines()
        .find_map(|l| l.strip_prefix(series.as_str()).map(|v| v.parse().unwrap()))
        .unwrap()
}

#[tokio::test]
async fn runtime_describe_reports_columns_and_infers_parameters() {
    use tokio_postgres::types::Type;

    let tracker = Arc::new(QueryTracker::with_history_limit(50));
    let client = pg(Arc::clone(&tracker), "ann").await;

    let sql = "SELECT query_id FROM system.runtime.queries";
    let statement = client.prepare(sql).await.unwrap();

    assert_eq!(statement.columns().len(), 1);
    assert_eq!(statement.columns()[0].name(), "query_id");
    assert_eq!(statement.columns()[0].type_(), &Type::VARCHAR);
    assert!(tracker.list_queries(None).is_empty());

    let row = client.query_one(&statement, &[]).await.unwrap();
    let id: String = row.get(0);

    let filtered = client
        .prepare(&format!("{sql} WHERE state = $1"))
        .await
        .unwrap();
    let row = client.query_one(&filtered, &[&"FINISHED"]).await.unwrap();

    assert_eq!(filtered.params(), &[Type::VARCHAR]);
    assert_eq!(row.get::<_, String>("query_id"), id);

    let error = client
        .prepare("SELECT missing FROM system.runtime.queries")
        .await
        .unwrap_err();

    assert_eq!(error.code().unwrap().code(), "42703");
}

#[tokio::test]
async fn statements_from_both_protocols_appear_in_system_runtime_queries() {
    let tracker = Arc::new(QueryTracker::with_history_limit(50));
    let client = pg(Arc::clone(&tracker), "ann").await;
    let base = trino(Arc::clone(&tracker)).await;

    let (finished, failed) = (queries_total("finished"), queries_total("failed"));
    client.simple_query("SELECT 42 AS answer").await.unwrap();
    assert!(client.simple_query("SELECT nope").await.is_err());
    trino_rows(&base, "bob", "SELECT 7").await;
    // The tracker feeds `/metrics`: two finished, one failed.
    assert!(queries_total("finished") >= finished + 2.0);
    assert!(queries_total("failed") >= failed + 1.0);

    // Read through pgwire, with a filter and an ordering the engine applies.
    let rows = pg_rows(
        &client
            .simple_query(
                "SELECT source, \"user\", state, rows, error_message \
                 FROM system.runtime.queries \
                 WHERE query IN ('SELECT 42 AS answer', 'SELECT nope', 'SELECT 7') \
                 ORDER BY query",
            )
            .await
            .unwrap(),
    );
    let s = |v: &str| Some(v.to_string());
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(rows[0][..4], [s("pgwire"), s("ann"), s("FINISHED"), s("1")]);
    assert_eq!(rows[1][..4], [s("trino"), s("bob"), s("FINISHED"), s("1")]);
    assert_eq!(rows[2][..3], [s("pgwire"), s("ann"), s("FAILED")]);
    assert!(
        rows[2][4].as_deref().unwrap_or("").contains("nope"),
        "{rows:?}"
    );

    // A reader sees itself running, through either protocol.
    let me = pg_rows(
        &client
            .simple_query(
                "SELECT state FROM system.runtime.queries \
                 WHERE query LIKE 'SELECT state FROM system.runtime.queries%'",
            )
            .await
            .unwrap(),
    );
    assert_eq!(me, vec![vec![s("RUNNING")]]);

    let running = trino_rows(
        &base,
        "bob",
        "SELECT count(*) FROM system.runtime.queries WHERE state = 'RUNNING'",
    )
    .await;
    assert_eq!(running, vec![vec![Value::from(1)]]);
}

/// A client's name and tags are recorded with its statements, over both
/// protocols and both pgwire query modes.
#[tokio::test]
async fn client_tags_are_recorded_with_the_query() {
    let tracker = Arc::new(QueryTracker::with_history_limit(50));
    let port = support::pg_server(empty_state(), {
        let tracker = Arc::clone(&tracker);
        |s| s.with_query_tracker(tracker)
    })
    .await;
    let client = pg_connect(port, "user=ann application_name=etl").await;
    let tags_of = |sql: &str| {
        let queries = tracker.list_queries(None);
        let info = queries.iter().find(|q| q.sql == sql).expect(sql);
        arneb_scheduler::format_query_tags(&info.tags)
    };

    client.simple_query("SELECT 1").await.unwrap();
    assert_eq!(tags_of("SELECT 1").as_deref(), Some("application_name=etl"));

    // Set with either query mode, read by either.
    client
        .execute(
            "SET arneb.query_tags = 'agent=claude-code,task=report'",
            &[],
        )
        .await
        .unwrap();
    client
        .simple_query("SET application_name = 'nightly'")
        .await
        .unwrap();
    client.query("SELECT 2", &[]).await.unwrap();
    assert_eq!(
        tags_of("SELECT 2").as_deref(),
        Some("agent=claude-code,application_name=nightly,task=report")
    );
    let shown: String = client
        .query_one("SHOW arneb.query_tags", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(shown, "agent=claude-code,task=report");
    let shown = pg_rows(&client.simple_query("SHOW application_name").await.unwrap());
    assert_eq!(shown, vec![vec![Some("nightly".to_string())]]);

    // A bad value is refused and changes nothing.
    let bad = "SET arneb.query_tags = 'a b=1'";
    for error in [
        client.simple_query(bad).await.unwrap_err(),
        client.execute(bad, &[]).await.unwrap_err(),
    ] {
        assert_eq!(error.code().unwrap().code(), "22023", "{error}");
    }
    client.simple_query("SELECT 3").await.unwrap();
    assert_eq!(tags_of("SELECT 3"), tags_of("SELECT 2"));
    client.simple_query("RESET ALL").await.unwrap();
    client.simple_query("SELECT 4").await.unwrap();
    assert_eq!(tags_of("SELECT 4"), tags_of("SELECT 1"));

    let base = trino(Arc::clone(&tracker)).await;
    let http = reqwest::Client::new();
    for (prefix, sql) in [("X-Trino", "SELECT 5"), ("X-Presto", "SELECT 6")] {
        let response = http
            .post(format!("{base}/v1/statement"))
            .header(format!("{prefix}-User"), "bob")
            .header(format!("{prefix}-Source"), "trino-cli")
            .header(format!("{prefix}-Client-Tags"), "agent=claude-code,etl")
            .body(sql)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        assert_eq!(
            tags_of(sql).as_deref(),
            Some("agent=claude-code,etl=true,source=trino-cli")
        );
    }
}
