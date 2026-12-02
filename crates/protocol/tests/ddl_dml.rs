//! DDL and DML over pgwire against the memory catalog: CREATE TABLE,
//! INSERT (VALUES, SELECT, a column list), CTAS, DELETE with and without
//! WHERE, DROP TABLE, and their command tags, on the simple and extended
//! protocols.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

async fn client() -> tokio_postgres::Client {
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", Arc::new(MemorySchema::new()));
    let cm = CatalogManager::new("memory", "default");
    cm.register_catalog("memory", catalog.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(catalog, "default")),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        Arc::new(cm),
        Arc::new(registry),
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

/// The command tag of a simple-protocol statement.
async fn tag(client: &tokio_postgres::Client, sql: &str) -> String {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    match messages.last() {
        Some(SimpleQueryMessage::CommandComplete(rows)) => rows.to_string(),
        other => panic!("{sql}: {other:?}"),
    }
}

fn rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<String>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("NULL").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn select(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    rows(&client.simple_query(sql).await.unwrap())
}

#[tokio::test]
async fn tables_are_created_written_and_dropped() {
    let client = client().await;
    // tokio-postgres reports the row count of the tag (0 for DDL).
    assert_eq!(
        tag(
            &client,
            "CREATE TABLE t (id BIGINT, name VARCHAR, score DOUBLE)"
        )
        .await,
        "0"
    );
    assert_eq!(
        tag(&client, "INSERT INTO t VALUES (1, 'a', 1.5), (2, 'b', 2)").await,
        "2"
    );
    // A column list: score is left NULL, and the values are cast to the
    // table's types (INTEGER literal into BIGINT).
    assert_eq!(
        tag(&client, "INSERT INTO t (name, id) VALUES ('c', 3)").await,
        "1"
    );
    assert_eq!(
        tag(
            &client,
            "INSERT INTO t SELECT id + 10, name, score FROM t WHERE id < 3"
        )
        .await,
        "2"
    );
    assert_eq!(
        select(&client, "SELECT id, name, score FROM t ORDER BY id").await,
        [
            ["1", "a", "1.5"],
            ["2", "b", "2"],
            ["3", "c", "NULL"],
            ["11", "a", "1.5"],
            ["12", "b", "2"],
        ]
    );

    // DELETE with WHERE keeps the rows it does not select, NULLs included.
    assert_eq!(tag(&client, "DELETE FROM t WHERE score > 1.6").await, "2");
    assert_eq!(
        select(&client, "SELECT id FROM t ORDER BY id").await,
        [["1"], ["3"], ["11"]]
    );

    assert_eq!(
        tag(
            &client,
            "CREATE TABLE totals AS SELECT name, count(*) AS n FROM t GROUP BY name"
        )
        .await,
        "2"
    );
    assert_eq!(
        select(&client, "SELECT name, n FROM totals ORDER BY name").await,
        [["a", "2"], ["c", "1"]]
    );

    assert_eq!(tag(&client, "DELETE FROM t").await, "3");
    assert_eq!(select(&client, "SELECT count(*) FROM t").await, [["0"]]);
    assert_eq!(tag(&client, "DROP TABLE t").await, "0");
    assert_eq!(tag(&client, "DROP TABLE IF EXISTS t").await, "0");
    let err = client.simple_query("SELECT * FROM t").await.unwrap_err();
    assert!(err.as_db_error().is_some(), "{err:?}");
}

/// The extended protocol (what JDBC's executeUpdate and psycopg use)
/// returns the affected row count too.
#[tokio::test]
async fn the_extended_protocol_reports_row_counts() {
    let client = client().await;
    client
        .execute("CREATE TABLE e (id BIGINT, label VARCHAR)", &[])
        .await
        .unwrap();
    let inserted = client
        .execute("INSERT INTO e VALUES (1, 'x'), (2, 'y'), (3, 'z')", &[])
        .await
        .unwrap();
    assert_eq!(inserted, 3);
    let deleted = client
        .execute("DELETE FROM e WHERE label = $1", &[&"y"])
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    let left: Vec<i64> = client
        .query("SELECT id FROM e ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(left, [1, 3]);
}

#[tokio::test]
async fn bad_writes_fail_clearly() {
    let client = client().await;
    tag(&client, "CREATE TABLE w (id BIGINT NOT NULL, name VARCHAR)").await;
    let message = |sql: &'static str| {
        let client = &client;
        async move {
            let err = client.simple_query(sql).await.unwrap_err();
            err.as_db_error()
                .expect("a server error")
                .message()
                .to_string()
        }
    };
    assert!(message("INSERT INTO w VALUES (1)")
        .await
        .contains("columns"));
    assert!(message("INSERT INTO w (nope) VALUES (1)")
        .await
        .contains("nope"));
    assert!(message("INSERT INTO w VALUES ('x', 'y')")
        .await
        .contains("id"));
    assert!(message("CREATE TABLE w (a BIGINT)")
        .await
        .contains("already exists"));
    assert!(message("CREATE VIEW v AS SELECT 1")
        .await
        .contains("not supported yet"));
    assert!(message("DROP TABLE missing").await.contains("missing"));
}
