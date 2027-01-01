//! `max_recursion_depth`: the steps a recursive query may take, set per
//! connection on pgwire and as a session property by Trino clients.

use serde_json::Value;
use tokio_postgres::SimpleQueryMessage;

use crate::support::{self, empty_state, pg_connect, trino_config};

/// Takes 19 steps.
const TWENTY: &str = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL \
                      SELECT n + 1 FROM t WHERE n < 20) SELECT count(*) FROM t";

/// The first value a simple query returns.
async fn value(client: &tokio_postgres::Client, sql: &str) -> String {
    let messages = client.simple_query(sql).await.unwrap();
    messages
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .expect("a row")
}

async fn sqlstate(client: &tokio_postgres::Client, sql: &str) -> String {
    let error = client.batch_execute(sql).await.unwrap_err();
    error.code().expect("a server error").code().to_string()
}

#[tokio::test]
async fn a_connection_sets_its_own_limit() {
    let port = support::pg_server(empty_state(), |s| s).await;
    let client = pg_connect(port, "user=ann").await;
    let other = pg_connect(port, "user=ann").await;

    assert_eq!(value(&client, "SHOW max_recursion_depth").await, "10");
    assert_eq!(sqlstate(&client, TWENTY).await, "54001");

    // Set with one query mode, used by both.
    client
        .execute("SET max_recursion_depth = 19", &[])
        .await
        .unwrap();
    assert_eq!(value(&client, "SHOW max_recursion_depth").await, "19");
    assert_eq!(value(&client, TWENTY).await, "20");
    let row = client.query_one(TWENTY, &[]).await.unwrap();
    assert_eq!(row.get::<_, i64>(0), 20);
    assert_eq!(sqlstate(&other, TWENTY).await, "54001");

    assert_eq!(
        sqlstate(&client, "SET max_recursion_depth = 0").await,
        "22023"
    );
    for reset in ["RESET max_recursion_depth", "RESET ALL"] {
        client
            .simple_query("SET max_recursion_depth = 19")
            .await
            .unwrap();
        client.simple_query(reset).await.unwrap();
        assert_eq!(value(&client, "SHOW max_recursion_depth").await, "10");
    }
}

/// The error name of `TWENTY` with the session property `value`.
async fn trino_error(base: &str, value: Option<&str>) -> Option<String> {
    let http = reqwest::Client::new();
    let mut request = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "ann")
        .body(TWENTY);
    if let Some(value) = value {
        request = request.header("X-Trino-Session", format!("max_recursion_depth={value}"));
    }
    let mut doc: Value = request.send().await.unwrap().json().await.unwrap();
    while let Some(next) = doc["nextUri"].as_str() {
        doc = http.get(next).send().await.unwrap().json().await.unwrap();
    }
    doc["error"]["errorName"].as_str().map(str::to_string)
}

#[tokio::test]
async fn a_trino_session_property_sets_the_limit() {
    let base = support::trino_server(trino_config(), empty_state(), |s| s).await;
    assert_eq!(
        trino_error(&base, None).await.as_deref(),
        Some("NOT_SUPPORTED")
    );
    assert_eq!(trino_error(&base, Some("19")).await, None);
    assert_eq!(
        trino_error(&base, Some("0")).await.as_deref(),
        Some("INVALID_SESSION_PROPERTY")
    );
}
