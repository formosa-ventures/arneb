//! Engine state and servers for the end-to-end tests: build a catalog,
//! start a pgwire or Trino server on an ephemeral port in the background,
//! connect a client, and follow a Trino query to its last document.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::ArrayRef;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_postgres::NoTls;

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer, TrinoConfig, TrinoServer};

/// What both servers are built from.
pub type State = (Arc<CatalogManager>, Arc<ConnectorRegistry>);

/// No catalogs registered; `memory.default` is only the session default.
pub fn empty_state() -> State {
    (
        Arc::new(CatalogManager::new("memory", "default")),
        Arc::new(ConnectorRegistry::new()),
    )
}

/// Each `(name, catalog, default schema)` registered as a catalog and as a
/// memory connector; the session default is `memory.default`.
pub fn memory_state(catalogs: Vec<(&str, Arc<MemoryCatalog>, &str)>) -> State {
    let cm = CatalogManager::new("memory", "default");
    let registry = ConnectorRegistry::new();
    for (name, catalog, default_schema) in catalogs {
        cm.register_catalog(name, catalog.clone());
        registry.register(
            name,
            Arc::new(MemoryConnectorFactory::new(catalog, default_schema)),
        );
    }
    (Arc::new(cm), Arc::new(registry))
}

/// A one-batch memory table whose column infos follow `schema`.
pub fn memory_table(schema: Arc<Schema>, columns: Vec<ArrayRef>) -> Arc<MemoryTable> {
    let infos = schema
        .fields()
        .iter()
        .map(|f| ColumnInfo {
            name: f.name().clone(),
            data_type: DataType::try_from(f.data_type().clone()).unwrap(),
            nullable: f.is_nullable(),
        })
        .collect();
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    Arc::new(MemoryTable::new(infos, vec![batch]))
}

/// Starts a pgwire server over `state` on an ephemeral port, after
/// `configure` has set its knobs; returns the port.
pub async fn pg_server(
    state: State,
    configure: impl FnOnce(ProtocolServer) -> ProtocolServer,
) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, cr) = state;
    let server = configure(ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        cr,
    ));
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    port
}

/// A pgwire client on `port`; `params` is the rest of the connection
/// string, e.g. `"user=t"`.
pub async fn pg_connect(port: u16, params: &str) -> tokio_postgres::Client {
    let (client, conn) =
        tokio_postgres::connect(&format!("host=127.0.0.1 port={port} {params}"), NoTls)
            .await
            .unwrap();
    tokio::spawn(conn);
    client
}

/// The default Trino config with a 50 ms long-poll, so tests do not wait
/// a second per `nextUri`.
pub fn trino_config() -> TrinoConfig {
    TrinoConfig {
        max_wait: Duration::from_millis(50),
        ..TrinoConfig::default()
    }
}

/// Starts a Trino server over `state` with `config` (its `bind_address`
/// replaced by an ephemeral port) after `configure` has set its knobs;
/// returns the base URL.
pub async fn trino_server(
    config: TrinoConfig,
    state: State,
    configure: impl FnOnce(TrinoServer) -> TrinoServer,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, cr) = state;
    let server = configure(TrinoServer::new(
        TrinoConfig {
            bind_address: format!("127.0.0.1:{port}"),
            ..config
        },
        cm,
        cr,
    ));
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    format!("http://127.0.0.1:{port}")
}

/// Follows `nextUri` from `doc` and returns the last document.
pub async fn follow(http: &reqwest::Client, mut doc: Value) -> Value {
    while let Some(next) = doc.get("nextUri").and_then(Value::as_str) {
        doc = http.get(next).send().await.unwrap().json().await.unwrap();
    }
    doc
}
