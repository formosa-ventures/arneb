//! The niladic session functions over both protocols: `current_catalog`,
//! `current_schema` (bare and as `current_schema()`), `current_database()`,
//! `current_schemas(bool)`, `current_user`, `session_user` and
//! `current_role`. Their values follow the session (pgwire `search_path`,
//! Trino `X-Trino-Catalog` / `X-Trino-Schema`).
//!
//! `memory.default.t` has columns named `current_schema` and
//! `current_catalog`. As in PostgreSQL and Trino, the bare keyword is the
//! function and the quoted name is the column.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::StringArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer, TrinoConfig, TrinoServer};

/// A one-row table of UTF-8 columns, `(name, value)`.
fn table(columns: &[(&str, &str)]) -> Arc<MemoryTable> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, _)| Field::new(*name, ArrowDataType::Utf8, false))
        .collect();
    let arrays = columns
        .iter()
        .map(|(_, v)| Arc::new(StringArray::from(vec![*v])) as _)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let infos = columns
        .iter()
        .map(|(name, _)| ColumnInfo {
            name: name.to_string(),
            data_type: DataType::Utf8,
            nullable: false,
        })
        .collect();
    Arc::new(MemoryTable::new(infos, vec![batch]))
}

/// `memory.default.t (current_schema, current_catalog, v)`,
/// `memory.alt.u (v)` and `lake.sales.orders (v)`.
fn state() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let default = Arc::new(MemorySchema::new());
    default.register_table(
        "t",
        table(&[
            ("current_schema", "column current_schema"),
            ("current_catalog", "column current_catalog"),
            ("v", "default"),
        ]),
    );
    let alt = Arc::new(MemorySchema::new());
    alt.register_table("u", table(&[("v", "alt")]));
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", default);
    memory.register_schema("alt", alt);

    let sales = Arc::new(MemorySchema::new());
    sales.register_table("orders", table(&[("v", "sales")]));
    let lake = Arc::new(MemoryCatalog::new());
    lake.register_schema("sales", sales);

    let cm = CatalogManager::new("memory", "default");
    cm.register_catalog("memory", memory.clone());
    cm.register_catalog("lake", lake.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        "memory",
        Arc::new(MemoryConnectorFactory::new(memory, "default")),
    );
    registry.register("lake", Arc::new(MemoryConnectorFactory::new(lake, "sales")));
    (Arc::new(cm), Arc::new(registry))
}

async fn pg_client() -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, registry) = state();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        registry,
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=alice dbname=memory"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    client
}

/// The first row of `sql` over the Simple Query protocol.
async fn pg_row(client: &Client, sql: &str) -> Vec<String> {
    let messages = client.simple_query(sql).await.expect(sql);
    messages
        .iter()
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

async fn pg_value(client: &Client, sql: &str) -> String {
    pg_row(client, sql).await.remove(0)
}

/// PostgreSQL takes a function in FROM as a relation of one row; TypeORM
/// reads its schema and database this way when it connects.
#[tokio::test]
async fn pgwire_session_functions_are_relations_in_from() {
    let c = pg_client().await;
    for (sql, name, want) in [
        (
            "SELECT * FROM current_schema()",
            "current_schema",
            "default",
        ),
        (
            "SELECT * FROM current_database()",
            "current_database",
            "memory",
        ),
        (
            "SELECT * FROM pg_catalog.current_schema()",
            "current_schema",
            "default",
        ),
        (
            "SELECT * FROM \"current_schema\"() AS \"s\"",
            "s",
            "default",
        ),
        ("SELECT s FROM current_schema() s", "s", "default"),
        ("SELECT t.x FROM current_schema() AS t(x)", "x", "default"),
        ("SELECT d FROM t, current_database() d", "d", "memory"),
    ] {
        let rows = c
            .query(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 1, "{sql}");
        assert_eq!(rows[0].columns()[0].name(), name, "{sql}");
        assert_eq!(rows[0].get::<_, String>(0), want, "{sql}");
    }

    let version = pg_value(&c, "SELECT version()").await;
    assert_eq!(pg_value(&c, "SELECT * FROM version()").await, version);

    c.simple_query("SET search_path = alt").await.unwrap();
    assert_eq!(pg_value(&c, "SELECT * FROM current_schema()").await, "alt");

    let error = c
        .query("SELECT * FROM current_schema(1)", &[])
        .await
        .unwrap_err();
    assert_eq!(error.code().unwrap().code(), "0A000");
}

#[tokio::test]
async fn pgwire_session_functions_follow_the_search_path() {
    let c = pg_client().await;
    for (sql, want) in [
        ("SELECT current_schema", "default"),
        ("SELECT CURRENT_SCHEMA", "default"),
        ("SELECT current_schema()", "default"),
        ("SELECT pg_catalog.current_schema()", "default"),
        ("SELECT current_catalog", "memory"),
        ("SELECT CURRENT_CATALOG", "memory"),
        ("SELECT current_database()", "memory"),
        ("SELECT (current_schemas(false))[1]", "default"),
        ("SELECT current_user", "alice"),
        ("SELECT session_user", "alice"),
        ("SELECT current_role", "alice"),
    ] {
        assert_eq!(pg_value(&c, sql).await, want, "{sql}");
    }

    c.simple_query("SET search_path = alt").await.unwrap();
    for (sql, want) in [
        ("SELECT current_schema", "alt"),
        ("SELECT current_schema()", "alt"),
        ("SELECT (current_schemas(true))[2]", "alt"),
        ("SELECT current_catalog", "memory"),
        ("SELECT v FROM u WHERE current_schema = 'alt'", "alt"),
    ] {
        assert_eq!(pg_value(&c, sql).await, want, "{sql}");
    }

    c.simple_query("SET search_path = lake.sales")
        .await
        .unwrap();
    assert_eq!(
        pg_row(
            &c,
            "SELECT current_catalog, current_schema, current_database()"
        )
        .await,
        ["lake", "sales", "lake"]
    );

    // Over the Extended Query protocol too.
    c.simple_query("RESET search_path").await.unwrap();
    let rows = c
        .query("SELECT current_schema, current_catalog", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), "default");
    assert_eq!(rows[0].get::<_, String>(1), "memory");
}

#[tokio::test]
async fn pgwire_session_functions_are_named_after_the_function() {
    let c = pg_client().await;
    let stmt = c
        .prepare(
            "SELECT current_schema, current_schema(), CURRENT_CATALOG, \
             current_database(), current_user, current_role",
        )
        .await
        .unwrap();
    let names: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        names,
        [
            "current_schema",
            "current_schema",
            "current_catalog",
            "current_database",
            "current_user",
            "current_role"
        ]
    );
}

#[tokio::test]
async fn pgwire_quoted_or_qualified_name_is_the_column() {
    let c = pg_client().await;
    assert_eq!(
        pg_row(&c, "SELECT \"current_schema\", \"current_catalog\" FROM t").await,
        ["column current_schema", "column current_catalog"]
    );
    assert_eq!(
        pg_row(&c, "SELECT t.current_schema, t.current_catalog FROM t").await,
        ["column current_schema", "column current_catalog"]
    );
    assert_eq!(
        pg_value(
            &c,
            "SELECT v FROM t WHERE \"current_schema\" = 'column current_schema'"
        )
        .await,
        "default"
    );
}

/// PostgreSQL: the bare keyword is the function even when a column of that
/// name is in scope.
#[tokio::test]
async fn pgwire_bare_keyword_is_the_function_beside_a_same_named_column() {
    let c = pg_client().await;
    assert_eq!(
        pg_row(&c, "SELECT current_schema, current_catalog FROM t").await,
        ["default", "memory"]
    );
}

/// A quoted name is only ever a column, and `current_database` without
/// parentheses is not a function: PostgreSQL rejects all three.
#[tokio::test]
async fn pgwire_quoted_name_without_such_a_column_is_an_error() {
    let c = pg_client().await;
    for sql in [
        "SELECT current_database",
        "SELECT \"current_schema\"",
        "SELECT \"current_catalog\"",
    ] {
        let err = c.simple_query(sql).await.expect_err(sql);
        assert_eq!(
            err.code(),
            Some(&tokio_postgres::error::SqlState::UNDEFINED_COLUMN),
            "{sql}: {err:?}"
        );
    }
}

async fn trino_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, registry) = state();
    let server = TrinoServer::new(
        TrinoConfig {
            bind_address: format!("127.0.0.1:{port}"),
            max_wait: Duration::from_millis(50),
            ..TrinoConfig::default()
        },
        cm,
        registry,
    );
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    format!("http://127.0.0.1:{port}")
}

/// Rows of `sql` with the given session catalog and schema, or the error.
async fn trino(base: &str, catalog: &str, schema: &str, sql: &str) -> Result<Vec<Value>, Value> {
    let http = reqwest::Client::new();
    let mut doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "bob")
        .header("X-Trino-Catalog", catalog)
        .header("X-Trino-Schema", schema)
        .body(sql.to_string())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut rows = Vec::new();
    loop {
        if let Some(err) = doc.get("error") {
            return Err(err.clone());
        }
        if let Some(data) = doc.get("data").and_then(Value::as_array) {
            rows.extend(data.iter().cloned());
        }
        let Some(next) = doc.get("nextUri").and_then(Value::as_str) else {
            return Ok(rows);
        };
        doc = http.get(next).send().await.unwrap().json().await.unwrap();
    }
}

#[tokio::test]
async fn trino_session_functions_follow_the_session_headers() {
    let base = trino_server().await;
    let sql = "SELECT current_catalog, current_schema, CURRENT_SCHEMA, current_schema(), \
               current_user";
    assert_eq!(
        trino(&base, "memory", "default", sql).await.unwrap(),
        [serde_json::json!([
            "memory", "default", "default", "default", "bob"
        ])]
    );
    assert_eq!(
        trino(&base, "memory", "alt", sql).await.unwrap(),
        [serde_json::json!(["memory", "alt", "alt", "alt", "bob"])]
    );
    assert_eq!(
        trino(&base, "lake", "sales", sql).await.unwrap(),
        [serde_json::json!([
            "lake", "sales", "sales", "sales", "bob"
        ])]
    );
}

#[tokio::test]
async fn trino_quoted_name_is_the_column() {
    let base = trino_server().await;
    assert_eq!(
        trino(
            &base,
            "memory",
            "default",
            "SELECT \"current_schema\", \"current_catalog\" FROM t"
        )
        .await
        .unwrap(),
        [serde_json::json!([
            "column current_schema",
            "column current_catalog"
        ])]
    );
}

/// Trino reserves both keywords: bare, they are the functions.
#[tokio::test]
async fn trino_bare_keyword_is_the_function_beside_a_same_named_column() {
    let base = trino_server().await;
    let sql = "SELECT current_schema, current_catalog FROM t";
    assert_eq!(
        trino(&base, "memory", "default", sql).await.unwrap(),
        [serde_json::json!(["default", "memory"])]
    );
}

#[tokio::test]
async fn trino_quoted_name_without_such_a_column_is_an_error() {
    let base = trino_server().await;
    let err = trino(&base, "memory", "default", "SELECT \"current_schema\"")
        .await
        .unwrap_err();
    assert_eq!(err["errorName"], "COLUMN_NOT_FOUND", "{err}");
}
