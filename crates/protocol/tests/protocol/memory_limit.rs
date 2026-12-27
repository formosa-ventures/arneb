//! admission-control D1/D3 end to end: a statement over its per-query memory
//! limit fails with pgwire `53200` / Trino `EXCEEDED_LOCAL_MEMORY_LIMIT`,
//! and the next statement on the same server runs normally.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::Int32Array;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use serde_json::Value;
use tokio_postgres::error::SqlState;

use arneb_connectors::memory::{MemoryCatalog, MemorySchema};
use arneb_execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use arneb_protocol::TrinoConfig;

use crate::support::{self, follow, memory_table, pg_connect, State};

/// `memory.default.t(id)` with 10 000 distinct ids.
fn state() -> State {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "id",
        ArrowDataType::Int32,
        false,
    )]));
    let table = memory_table(
        schema,
        vec![Arc::new(Int32Array::from((0..10_000).collect::<Vec<_>>()))],
    );
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", table);
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    support::memory_state(vec![("memory", catalog, "default")])
}

/// A global aggregate buffering all 10 000 ids. It has no grouping, so it
/// cannot spill and degrade: past the limit it has to fail. (A spilled
/// `GROUP BY` now forces small partitions through and succeeds.)
const OVER_LIMIT: &str = "SELECT array_agg(id) FROM t";
/// Far below what buffering 10 000 ids reserves.
const TINY_LIMIT: usize = 1024;

fn node_pool() -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(1 << 30))
}

/// Submit `sql` as `tester` and follow nextUri to the last document.
async fn trino_run(base: &str, sql: &'static str) -> Value {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "tester")
        .body(sql)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    follow(&http, doc).await
}

#[tokio::test]
async fn pgwire_over_limit_is_53200_and_the_server_recovers() {
    let pool = node_pool();
    let port = support::pg_server(state(), |s| {
        s.with_memory_pool(Arc::clone(&pool))
            .with_query_memory_limit(Some(TINY_LIMIT))
    })
    .await;
    let client = pg_connect(port, "user=tester").await;

    let err = client.simple_query(OVER_LIMIT).await.unwrap_err();
    let db = err.as_db_error().expect("server error");
    assert_eq!(db.code(), &SqlState::OUT_OF_MEMORY, "{}", db.message());
    assert!(db.message().contains("memory limit"), "{}", db.message());

    // The failed statement released its reservations; the connection and
    // a statement that needs no reservation still work.
    assert_eq!(pool.reserved(), 0);
    let rows = client.simple_query("SELECT 1").await.unwrap();
    assert!(!rows.is_empty());
}

#[tokio::test]
async fn pgwire_runtime_snapshot_uses_the_statement_budget() {
    let pool = node_pool();
    let port = support::pg_server(state(), |s: arneb_protocol::ProtocolServer| {
        s.with_memory_pool(pool.clone())
            .with_query_memory_limit(Some(64))
    })
    .await;

    let client = pg_connect(port, "user=tester").await;

    let err = client
        .simple_query("SELECT * FROM system.runtime.queries")
        .await
        .unwrap_err();

    let db = err.as_db_error().unwrap();

    assert_eq!(db.code(), &SqlState::OUT_OF_MEMORY);
    assert!(
        db.message().contains("pgwire-runtime-queries"),
        "{}",
        db.message()
    );
    assert_eq!(pool.reserved(), 0);

    client.simple_query("SELECT 1").await.unwrap();
}

#[tokio::test]
async fn trino_over_limit_is_exceeded_local_memory_limit() {
    let base = support::trino_server(TrinoConfig::default(), state(), |s| {
        s.with_memory_pool(node_pool())
            .with_query_memory_limit(Some(TINY_LIMIT))
    })
    .await;
    let doc = trino_run(&base, OVER_LIMIT).await;
    assert_eq!(doc["stats"]["state"], "FAILED", "{doc}");
    assert_eq!(
        doc["error"]["errorName"], "EXCEEDED_LOCAL_MEMORY_LIMIT",
        "{doc}"
    );
}

/// #145: a table literally named like the old wire tag is a missing table
/// (pgwire `42P01`, Trino `TABLE_NOT_FOUND`), not a memory-limit failure.
#[tokio::test]
async fn tag_like_table_name_is_table_not_found() {
    const SQL: &str = "SELECT * FROM \"[resource exhausted] x\"";

    let port = support::pg_server(state(), |s| s).await;
    let client = pg_connect(port, "user=tester").await;
    let err = client.simple_query(SQL).await.unwrap_err();
    let db = err.as_db_error().expect("server error");
    assert_eq!(db.code(), &SqlState::UNDEFINED_TABLE, "{}", db.message());

    let base = support::trino_server(TrinoConfig::default(), state(), |s| s).await;
    let doc = trino_run(&base, SQL).await;
    assert_eq!(doc["stats"]["state"], "FAILED", "{doc}");
    assert_eq!(doc["error"]["errorName"], "TABLE_NOT_FOUND", "{doc}");
}
