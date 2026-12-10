//! End-to-end tests for column references qualified by schema and catalog
//! (`schema.table.column`, `catalog.schema.table.column`).
//!
//! Catalog `memory` holds schemas `main` (the default), `a` and `b`, and
//! catalog `other` holds schema `a`; each holds a table `t` whose single
//! column `x` names where it lives, so a query's result shows which table a
//! column reference resolved to. An unaliased table is qualified by its
//! full name, and a reference matches it by suffix, as in Trino (which
//! matches against the name as written in FROM; Arneb also accepts the
//! catalog and schema the name resolved in, as PostgreSQL does).

use std::sync::Arc;

use arrow::array::StringArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

/// A schema holding a table `t(x)` with the one row `marker`.
fn schema_with_marker(marker: &str) -> Arc<MemorySchema> {
    let arrow_schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        ArrowDataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(StringArray::from(vec![marker]))],
    )
    .unwrap();
    let table = Arc::new(MemoryTable::new(
        vec![ColumnInfo {
            name: "x".to_string(),
            data_type: DataType::Utf8,
            nullable: false,
        }],
        vec![batch],
    ));
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", table);
    schema
}

async fn start_server() -> u16 {
    let memory = Arc::new(MemoryCatalog::new());
    for schema in ["main", "a", "b"] {
        memory.register_schema(schema, schema_with_marker(&format!("memory.{schema}")));
    }
    let other = Arc::new(MemoryCatalog::new());
    other.register_schema("a", schema_with_marker("other.a"));

    let cm = Arc::new(CatalogManager::new("memory", "main"));
    cm.register_catalog("memory", memory.clone());
    cm.register_catalog("other", other.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "main")),
    );
    registry.register("other", Arc::new(MemoryConnectorFactory::new(other, "a")));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        Arc::new(registry),
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    port
}

async fn connect(port: u16) -> Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=test dbname=memory"),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(conn);
    client
}

/// The first row, via the Simple Query protocol.
async fn row(client: &Client, sql: &str) -> Vec<String> {
    let msgs = client.simple_query(sql).await.expect(sql);
    msgs.iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or_default().to_string())
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no row for {sql}"))
}

/// The SQLSTATE and message `sql` fails with.
async fn error(client: &Client, sql: &str) -> (String, String) {
    let err = client
        .simple_query(sql)
        .await
        .expect_err(&format!("{sql} should fail"));
    let db = err.as_db_error().expect("a server error");
    (db.code().code().to_string(), db.message().to_string())
}

#[tokio::test]
async fn same_named_tables_from_two_schemas_are_told_apart() {
    let c = connect(start_server().await).await;
    for sql in [
        "SELECT a.t.x, b.t.x FROM a.t CROSS JOIN b.t",
        "SELECT a.t.x, b.t.x FROM a.t JOIN b.t ON a.t.x <> b.t.x",
        "SELECT a.t.x, b.t.x FROM a.t, b.t WHERE a.t.x < b.t.x ORDER BY a.t.x, b.t.x",
        "SELECT memory.a.t.x, memory.b.t.x FROM memory.a.t CROSS JOIN b.t",
    ] {
        assert_eq!(row(&c, sql).await, ["memory.a", "memory.b"], "{sql}");
    }
    // A correlated reference to the enclosing query's table.
    assert_eq!(
        row(
            &c,
            "SELECT a.t.x FROM a.t WHERE NOT EXISTS (SELECT 1 FROM b.t WHERE b.t.x = a.t.x)"
        )
        .await,
        ["memory.a"]
    );
    assert_eq!(
        row(
            &c,
            "SELECT b.t.x, count(*) FROM a.t CROSS JOIN b.t GROUP BY b.t.x"
        )
        .await,
        ["memory.b", "1"]
    );
}

#[tokio::test]
async fn same_named_tables_from_two_catalogs_are_told_apart() {
    let c = connect(start_server().await).await;
    let sql = "SELECT memory.a.t.x, other.a.t.x FROM a.t CROSS JOIN other.a.t";
    assert_eq!(row(&c, sql).await, ["memory.a", "other.a"]);
    // A schema-qualified reference matching both stays ambiguous.
    let (code, message) = error(&c, "SELECT a.t.x FROM a.t CROSS JOIN other.a.t").await;
    assert_eq!(code, "42703", "{message}");
}

#[tokio::test]
async fn a_table_name_alone_stays_ambiguous() {
    let c = connect(start_server().await).await;
    for sql in [
        "SELECT t.x FROM a.t CROSS JOIN b.t",
        "SELECT x FROM a.t CROSS JOIN b.t",
    ] {
        let (code, message) = error(&c, sql).await;
        assert_eq!(code, "42703", "{sql}: {message}");
    }
}

#[tokio::test]
async fn every_suffix_of_the_table_name_qualifies_its_columns() {
    let c = connect(start_server().await).await;
    for sql in [
        "SELECT x FROM a.t",
        "SELECT t.x FROM a.t",
        "SELECT a.t.x FROM a.t",
        "SELECT memory.a.t.x FROM a.t",
        "SELECT t.x FROM memory.a.t",
        "SELECT a.t.* FROM a.t",
        "SELECT memory.a.t.* FROM a.t",
    ] {
        assert_eq!(row(&c, sql).await, ["memory.a"], "{sql}");
    }
    // An unqualified table name is qualified by the default catalog and
    // schema.
    for sql in [
        "SELECT t.x FROM t",
        "SELECT main.t.x FROM t",
        "SELECT memory.main.t.x FROM t",
    ] {
        assert_eq!(row(&c, sql).await, ["memory.main"], "{sql}");
    }
    // An alias replaces the table name.
    assert_eq!(row(&c, "SELECT u.x FROM a.t u").await, ["memory.a"]);
}

#[tokio::test]
async fn a_qualifier_naming_another_table_is_not_found() {
    let c = connect(start_server().await).await;
    for sql in [
        "SELECT b.t.x FROM a.t",
        "SELECT other.a.t.x FROM a.t",
        "SELECT main.t.x FROM a.t",
        "SELECT a.t.x FROM a.t u",
        "SELECT t.x FROM a.t u",
    ] {
        let (code, message) = error(&c, sql).await;
        assert_eq!(code, "42703", "{sql}: {message}");
    }
}

/// On a `pg_catalog` statement, a table named alone is `pg_catalog`'s, as on
/// PostgreSQL's search path.
#[tokio::test]
async fn pg_catalog_qualifies_its_tables_named_alone() {
    let c = connect(start_server().await).await;
    for sql in [
        "SELECT pg_catalog.pg_class.relname FROM pg_class WHERE relname = 't' LIMIT 1",
        "SELECT pg_catalog.pg_class.relname FROM pg_catalog.pg_class \
         WHERE pg_catalog.pg_class.relname = 't' LIMIT 1",
        "SELECT pg_class.relname FROM pg_class WHERE pg_class.relname = 't' LIMIT 1",
    ] {
        assert_eq!(row(&c, sql).await, ["t"], "{sql}");
    }
}
