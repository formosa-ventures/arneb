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
    catalog.register_schema("s2", Arc::new(MemorySchema::new()));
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

/// The SQLSTATE and message a failing simple-protocol statement returns.
async fn failure(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let err = client
        .simple_query(sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql} succeeded"));
    let db = err.as_db_error().expect("a server error");
    (db.code().code().to_string(), db.message().to_string())
}

#[tokio::test]
async fn bad_writes_fail_with_user_error_codes() {
    let client = client().await;
    tag(&client, "CREATE TABLE w (id BIGINT NOT NULL, name VARCHAR)").await;
    let cases = [
        // Wrong column count: PostgreSQL's "more expressions than target
        // columns".
        ("INSERT INTO w VALUES (1)", "42601", "columns"),
        ("INSERT INTO w VALUES (1, 'a', 2)", "42601", "columns"),
        ("INSERT INTO w (nope) VALUES (1)", "42703", "nope"),
        ("INSERT INTO w VALUES ('x', 'y')", "22P02", "id"),
        ("INSERT INTO w VALUES (1e19, 'y')", "22003", "id"),
        (
            "INSERT INTO w VALUES (9223372036854775807.5, 'y')",
            "22003",
            "id",
        ),
        ("INSERT INTO w VALUES (NULL, 'y')", "23502", "id"),
        ("INSERT INTO w (name) VALUES ('y')", "23502", "id"),
        ("CREATE TABLE w (a BIGINT)", "42P07", "already exists"),
        ("DROP TABLE missing", "42P01", "missing"),
        ("INSERT INTO missing VALUES (1)", "42P01", "missing"),
        ("CREATE VIEW w AS SELECT 1 AS x", "42P07", "already exists"),
        ("DROP VIEW w", "42809", "is a table"),
        ("DROP VIEW missing", "42P01", "missing"),
        (
            "CREATE VIEW v AS SELECT id, id FROM w",
            "42P17",
            "two columns named id",
        ),
    ];
    for (sql, code, text) in cases {
        let (got, message) = failure(&client, sql).await;
        assert_eq!(got, code, "{sql}: {message}");
        assert!(message.contains(text), "{sql}: {message}");
    }
    // None of the failed writes left a row behind.
    assert_eq!(select(&client, "SELECT count(*) FROM w").await, [["0"]]);
}

#[tokio::test]
async fn if_not_exists_and_if_exists_leave_tables_alone() {
    let client = client().await;
    tag(&client, "CREATE TABLE t (id BIGINT)").await;
    tag(&client, "INSERT INTO t VALUES (1)").await;
    tag(&client, "CREATE TABLE IF NOT EXISTS t (other VARCHAR)").await;
    assert_eq!(select(&client, "SELECT id FROM t").await, [["1"]]);
    tag(&client, "DROP TABLE IF EXISTS gone").await;
}

#[tokio::test]
async fn a_schema_in_the_name_is_where_the_table_goes() {
    let client = client().await;
    tag(&client, "CREATE TABLE memory.s2.t (id BIGINT)").await;
    tag(&client, "CREATE TABLE t (id BIGINT)").await;
    tag(&client, "INSERT INTO s2.t VALUES (1), (2)").await;
    tag(&client, "INSERT INTO t VALUES (3)").await;
    tag(&client, "DELETE FROM memory.s2.t WHERE id = 1").await;
    assert_eq!(select(&client, "SELECT id FROM s2.t").await, [["2"]]);
    assert_eq!(select(&client, "SELECT id FROM t").await, [["3"]]);
    tag(&client, "DROP TABLE s2.t").await;
    assert_eq!(failure(&client, "SELECT * FROM s2.t").await.0, "42P01");
    assert_eq!(select(&client, "SELECT id FROM t").await, [["3"]]);
    // A schema the catalog does not have is refused, not created.
    let (code, _) = failure(&client, "CREATE TABLE memory.nope.t (id BIGINT)").await;
    assert_ne!(code, "XX000");
}

/// Views over both protocols' statements, and where PostgreSQL clients look
/// for them.
#[tokio::test]
async fn views_are_created_listed_and_dropped() {
    let client = client().await;
    tag(&client, "CREATE TABLE t AS SELECT 1 AS id, TRUE AS on").await;
    tag(&client, "CREATE VIEW v AS SELECT id FROM t WHERE on = 't'").await;
    client
        .execute("CREATE VIEW s2.w AS SELECT id + 1 AS id FROM v", &[])
        .await
        .unwrap();
    // `v` is looked up where it was when `w` was created.
    tag(&client, "SET search_path TO s2").await;
    assert_eq!(select(&client, "SELECT id FROM w").await, [["2"]]);
    tag(&client, "SET search_path TO \"default\"").await;
    let row = client
        .query_one("SELECT id FROM s2.w WHERE id > $1", &[&0i64])
        .await
        .unwrap();
    assert_eq!(row.len(), 1);

    assert_eq!(
        select(
            &client,
            "SELECT table_schema, table_name, table_type FROM information_schema.tables \
             ORDER BY 1, 2"
        )
        .await,
        [
            ["default", "t", "BASE TABLE"],
            ["default", "v", "VIEW"],
            ["s2", "w", "VIEW"],
        ]
    );
    assert_eq!(
        select(
            &client,
            "SELECT table_name, view_definition FROM information_schema.views ORDER BY 1"
        )
        .await,
        [
            ["v", "SELECT id FROM t WHERE on = 't'"],
            ["w", "SELECT id + 1 AS id FROM v"],
        ]
    );
    assert_eq!(
        select(
            &client,
            "SELECT c.relname, c.relkind, a.attname FROM pg_class c \
             JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE c.relname IN ('t', 'v', 'w') AND a.attnum = 1 ORDER BY 1"
        )
        .await,
        [["t", "r", "id"], ["v", "v", "id"], ["w", "v", "id"]]
    );
    assert_eq!(
        select(&client, "SELECT viewname FROM pg_views ORDER BY 1").await,
        [["v"], ["w"]]
    );
    assert_eq!(
        select(
            &client,
            "SELECT tablename FROM pg_tables WHERE schemaname IN ('default', 's2')"
        )
        .await,
        [["t"]]
    );
    tag(&client, "DROP VIEW s2.w").await;
    tag(&client, "DROP VIEW v").await;
    assert!(select(&client, "SELECT viewname FROM pg_views")
        .await
        .is_empty());
}
