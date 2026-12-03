//! pgwire and the Trino listener built from one `arneb_engine::Engine`
//! share its state: the same catalogs, the same query tracker and the same
//! default statement timeout.

use std::sync::Arc;
use std::time::Duration;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_engine::Engine;
use arneb_protocol::{ProtocolConfig, ProtocolServer, TrinoConfig, TrinoServer};
use arneb_scheduler::QueryTracker;
use arrow::array::Int64Array;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

/// An engine over one memory table, `memory.default.t(v BIGINT)` = {7}.
fn engine(tracker: Arc<QueryTracker>) -> Engine {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "v",
            ArrowDataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    let schema = Arc::new(MemorySchema::new());
    schema.register_table(
        "t",
        Arc::new(MemoryTable::new(
            vec![ColumnInfo {
                name: "v".to_string(),
                data_type: DataType::Int64,
                nullable: false,
            }],
            vec![batch],
        )),
    );
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let cm = Arc::new(CatalogManager::new("memory", "default"));
    cm.register_catalog("memory", catalog.clone());
    let registry = Arc::new(ConnectorRegistry::new());
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(catalog, "default")),
    );
    Engine::builder(cm, registry)
        .query_tracker(tracker)
        .statement_timeout(Some(Duration::from_secs(90)))
        .build()
}

async fn pg(engine: &Engine) -> tokio_postgres::Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::from_engine(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        engine,
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    let (client, conn) =
        tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user=ann"), NoTls)
            .await
            .unwrap();
    tokio::spawn(conn);
    client
}

async fn trino(engine: &Engine) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = TrinoServer::from_engine(
        TrinoConfig {
            bind_address: format!("127.0.0.1:{port}"),
            max_wait: Duration::from_millis(50),
            ..TrinoConfig::default()
        },
        engine,
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    format!("http://127.0.0.1:{port}")
}

/// Submits `sql` and follows nextUri; returns every data row.
async fn trino_rows(base: &str, sql: &str) -> Vec<Vec<Value>> {
    let http = reqwest::Client::new();
    let mut doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "bob")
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

fn pg_values(messages: &[SimpleQueryMessage]) -> Vec<Option<String>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).map(str::to_owned)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn both_protocols_run_against_the_engine_they_were_built_from() {
    let tracker = Arc::new(QueryTracker::with_history_limit(50));
    let engine = engine(Arc::clone(&tracker));
    let client = pg(&engine).await;
    let base = trino(&engine).await;

    // The same table through both protocols.
    let pg_rows = client.simple_query("SELECT v FROM t").await.unwrap();
    assert_eq!(pg_values(&pg_rows), [Some("7".to_string())]);
    assert_eq!(
        trino_rows(&base, "SELECT v FROM t").await,
        [vec![Value::from(7)]]
    );

    // Both statements land in the engine's tracker.
    let sources: Vec<String> = tracker
        .list_queries(None)
        .iter()
        .filter(|q| q.sql == "SELECT v FROM t")
        .map(|q| q.source.clone())
        .collect();
    assert!(sources.iter().any(|s| s == "pgwire"), "{sources:?}");
    assert!(sources.iter().any(|s| s == "trino"), "{sources:?}");

    // pgwire's session default comes from the engine.
    let timeout = client.simple_query("SHOW statement_timeout").await.unwrap();
    assert_eq!(pg_values(&timeout), [Some("90s".to_string())]);

    // Both protocols plan with the session user, so `current_user` is the
    // connection's user even without access rules.
    let me = client.simple_query("SELECT current_user").await.unwrap();
    assert_eq!(pg_values(&me), [Some("ann".to_string())]);
    assert_eq!(
        trino_rows(&base, "SELECT current_user").await,
        [vec![Value::from("bob")]]
    );
}
