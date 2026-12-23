//! End-to-end test that Extended Query parameters bind as values, never as
//! SQL text, even when one parameter's value looks like a placeholder.

use std::sync::Arc;

use arrow::array::StringArray;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls};

use arneb_catalog::CatalogManager;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

/// A server with one table `t(v varchar)` holding the single row `secret`.
async fn start_server() -> u16 {
    let arrow_schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(StringArray::from(vec!["secret"]))],
    )
    .unwrap();
    let table = Arc::new(MemoryTable::new(
        vec![ColumnInfo {
            name: "v".to_string(),
            data_type: DataType::Utf8,
            nullable: false,
        }],
        vec![batch],
    ));
    let schema = Arc::new(MemorySchema::new());
    schema.register_table("t", table);
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema("default", schema);
    let cm = Arc::new(CatalogManager::new("memory", "default"));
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

#[tokio::test]
async fn ordered_limit_can_be_rebound_after_a_negative_value() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT v FROM t ORDER BY v LIMIT $1")
        .await
        .unwrap();

    let err = client.query(&stmt, &[&-1i64]).await.unwrap_err();

    assert!(
        err.as_db_error()
            .unwrap()
            .message()
            .contains("must be non-negative"),
        "{err:?}"
    );

    assert!(client.query(&stmt, &[&0i64]).await.unwrap().is_empty());

    let row = client.query_one(&stmt, &[&1i64]).await.unwrap();

    assert_eq!(row.get::<_, &str>(0), "secret");
}

#[tokio::test]
async fn zero_limit_preserves_parent_results() {
    let client = connect(start_server().await).await;

    let count = client
        .query_one("SELECT COUNT(*) FROM (SELECT v FROM t LIMIT 0) sub", &[])
        .await
        .unwrap();

    assert_eq!(count.get::<_, i64>(0), 0);

    let scalar = client
        .query_one("SELECT (SELECT v FROM t ORDER BY v LIMIT 0)", &[])
        .await
        .unwrap();

    assert!(scalar.get::<_, Option<String>>(0).is_none());
}

#[tokio::test]
async fn zero_limit_input_preserves_global_aggregate_values() {
    let client = connect(start_server().await).await;

    let row = client
        .query_one(
            "SELECT COUNT(DISTINCT x), SUM(x), AVG(x), MIN(x), MAX(x), COALESCE(SUM(x), 0)
             FROM (SELECT CAST(7 AS BIGINT) AS x FROM t LIMIT $1) sub",
            &[&0i64],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, i64>(0), 0);
    assert_eq!(row.get::<_, Option<i64>>(1), None);
    assert_eq!(row.get::<_, Option<f64>>(2), None);
    assert_eq!(row.get::<_, Option<i64>>(3), None);
    assert_eq!(row.get::<_, Option<i64>>(4), None);
    assert_eq!(row.get::<_, i64>(5), 0);
}

#[tokio::test]
async fn zero_limit_returns_no_rows_for_grouped_filtered_or_limited_aggregates() {
    let client = connect(start_server().await).await;

    for sql in [
        "SELECT v, COUNT(*) FROM (SELECT v FROM t LIMIT $1) sub GROUP BY v",
        "SELECT COUNT(*) FROM (SELECT v FROM t LIMIT $1) sub HAVING COUNT(*) > 0",
        "SELECT COUNT(*) FROM t LIMIT $1",
    ] {
        let rows = client.query(sql, &[&0i64]).await.unwrap();

        assert!(rows.is_empty(), "{sql}");
    }
}

#[tokio::test]
async fn unordered_limit_can_be_rebound_after_zero() {
    let client = connect(start_server().await).await;

    let stmt = client
        .prepare("SELECT v AS label FROM t LIMIT $1")
        .await
        .unwrap();

    assert_eq!(stmt.columns()[0].name(), "label");
    assert!(client.query(&stmt, &[&0i64]).await.unwrap().is_empty());

    let row = client.query_one(&stmt, &[&1i64]).await.unwrap();

    assert_eq!(row.get::<_, &str>(0), "secret");
}

/// Binding `$2 = '$1'` must not pull `$1`'s value into the statement a
/// second time. If it did, `$1`'s text would land outside its quotes and
/// run as SQL: here `OR 1=1` would return the row.
#[tokio::test]
async fn a_parameter_that_looks_like_a_placeholder_cannot_inject_sql() {
    let port = start_server().await;
    let c = connect(port).await;
    let rows = c
        .query(
            "SELECT v FROM t WHERE v = $1 AND v = $2",
            &[&" OR 1=1 --", &"$1"],
        )
        .await
        .unwrap();
    assert!(rows.is_empty(), "no row matches both literal values");

    // The values bind exactly as sent.
    let rows = c
        .query("SELECT $1 AS a, $2 AS b", &[&"it's $2", &"$1"])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, String>(0), "it's $2");
    assert_eq!(rows[0].get::<_, String>(1), "$1");
}

/// A negative number bound after a minus sign must stay one value. Inlined
/// as is, `5-$1` with `$1 = -1` became `5--1`, and the `--` turned the rest
/// of the statement (here the WHERE clause) into a comment.
#[tokio::test]
async fn a_negative_parameter_after_a_minus_cannot_comment_out_the_rest() {
    let port = start_server().await;
    let c = connect(port).await;
    let stmt = c
        .prepare_typed(
            "SELECT v, 5-$1 AS n FROM t WHERE v = $2",
            &[
                tokio_postgres::types::Type::INT8,
                tokio_postgres::types::Type::TEXT,
            ],
        )
        .await
        .unwrap();
    let rows = c.query(&stmt, &[&-1i64, &"nope"]).await.unwrap();
    assert!(rows.is_empty(), "the WHERE clause must still apply");
    let rows = c.query(&stmt, &[&-1i64, &"secret"]).await.unwrap();
    assert_eq!(rows.len(), 1);
}
