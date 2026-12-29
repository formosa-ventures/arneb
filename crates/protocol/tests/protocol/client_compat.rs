//! What BI and ELT clients send when they connect (client-smoke): psycopg2
//! and SQLAlchemy wrap statements in transactions and parse `version()`,
//! dbt-trino writes `INFORMATION_SCHEMA` in upper case, SQLAlchemy's Trino
//! dialect reads `"system"."metadata"."table_comments"`.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use serde_json::Value;
use tokio_postgres::SimpleQueryMessage;

use arneb_connectors::memory::{MemoryCatalog, MemorySchema};

use crate::support::{self, memory_table, pg_connect, trino_config, State};

/// `memory.default.nation` with three rows.
fn state() -> State {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "n_nationkey",
        ArrowDataType::Int64,
        false,
    )]));
    let nation = memory_table(
        schema,
        vec![Arc::new(Int64Array::from(vec![0, 1, 2])) as ArrayRef],
    );
    let default_schema = Arc::new(MemorySchema::new());
    default_schema.register_table("nation", nation);
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", default_schema);
    support::memory_state(vec![("memory", memory, "default")])
}

async fn pg_server() -> u16 {
    support::pg_server(state(), |s| s).await
}

fn first_value(messages: &[SimpleQueryMessage]) -> String {
    messages
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or_default().to_owned()),
            _ => None,
        })
        .expect("a row")
}

#[tokio::test]
async fn pgwire_answers_driver_session_queries() {
    let port = pg_server().await;
    let client = pg_connect(port, "user=alice dbname=memory").await;

    for (sql, tag) in [
        ("BEGIN", "BEGIN"),
        ("START TRANSACTION READ ONLY", "START TRANSACTION"),
        ("START TRANSACTION;", "START TRANSACTION"),
        ("COMMIT", "COMMIT"),
        ("ROLLBACK;", "ROLLBACK"),
        ("END", "COMMIT"),
        ("SAVEPOINT \"_pg3_1\"", "SAVEPOINT"),
        ("RELEASE \"_pg3_1\"", "RELEASE"),
    ] {
        let messages = client.simple_query(sql).await.unwrap();
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, SimpleQueryMessage::CommandComplete(_))),
            "{sql} -> {tag}"
        );
    }

    for (sql, want) in [
        ("SHOW standard_conforming_strings", "on"),
        ("SHOW transaction isolation level", "read committed"),
        ("SHOW server_version_num", "140000"),
        ("SHOW server_version", "14.0"),
        ("SELECT current_user", "alice"),
        ("SELECT count(*) FROM NATION", "3"),
        ("SELECT count(*) FROM Default.Nation", "3"),
        // dbt-trino's catalog query joins with USING.
        (
            "SELECT count(n_nationkey) FROM nation a JOIN nation b USING (\"n_nationkey\")",
            "3",
        ),
        (
            "SELECT count(*) FROM nation a LEFT JOIN nation b USING (n_nationkey) \
             WHERE b.n_nationkey IS NOT NULL",
            "3",
        ),
    ] {
        assert_eq!(
            first_value(&client.simple_query(sql).await.unwrap()),
            want,
            "{sql}"
        );
    }
}

#[tokio::test]
async fn version_matches_server_settings_and_supports_sql_expressions() {
    let client = pg_connect(pg_server().await, "user=alice dbname=memory").await;
    let server_version = first_value(&client.simple_query("SHOW server_version").await.unwrap());

    let messages = client.simple_query("SELECT version()").await.unwrap();
    let version = first_value(&messages);

    let Some(SimpleQueryMessage::RowDescription(columns)) = messages.first() else {
        panic!("expected a row description for SELECT version()");
    };

    assert_eq!(columns[0].name(), "version");
    assert!(
        version.starts_with(&format!("PostgreSQL {server_version} ")),
        "{version}"
    );
    assert!(version.contains("Arneb"), "{version}");

    let stmt = client.prepare("SELECT pg_catalog.version()").await.unwrap();
    let row = client.query_one(&stmt, &[]).await.unwrap();

    assert_eq!(stmt.columns()[0].name(), "version");
    assert_eq!(row.get::<_, &str>("version"), version);

    for sql in [
        "SELECT version() LIMIT 1",
        "SELECT version()::text",
        "SELECT CAST(pg_catalog.version() AS TEXT) LIMIT 100",
        r#"SELECT "pg_catalog"."version"()"#,
    ] {
        let messages = client.simple_query(sql).await.unwrap();

        assert_eq!(first_value(&messages), version, "{sql}");
    }

    let row = client
        .query_one(
            "SELECT version(), pg_catalog.version /* v */ () AS server_version, \
             length(version()), 'version()'",
            &[],
        )
        .await
        .unwrap();

    assert_eq!(row.get::<_, &str>("version"), version);
    assert_eq!(row.get::<_, &str>("server_version"), version);
    assert_eq!(row.get::<_, i64>(2), version.len() as i64);
    assert_eq!(row.get::<_, &str>(3), "version()");
}

#[tokio::test]
async fn version_preserves_query_row_counts() {
    let client = pg_connect(pg_server().await, "user=alice dbname=memory").await;

    for sql in ["SELECT version() LIMIT 0", "SELECT version() WHERE false"] {
        let messages = client.simple_query(sql).await.unwrap();

        assert!(
            matches!(
                messages.last(),
                Some(SimpleQueryMessage::CommandComplete(0))
            ),
            "{sql}"
        );
    }

    let version = first_value(&client.simple_query("SELECT version()").await.unwrap());

    let rows = client
        .query("SELECT pg_catalog.version() AS v FROM nation", &[])
        .await
        .unwrap();

    assert_eq!(rows.len(), 3);

    for row in rows {
        assert_eq!(row.get::<_, &str>("v"), version);
    }
}

#[tokio::test]
async fn version_rejects_arguments_and_unknown_function_names() {
    let client = pg_connect(pg_server().await, "user=alice dbname=memory").await;

    for (sql, expected) in [
        ("SELECT version(1)", "VERSION expects 0 argument(s), got 1"),
        ("SELECT other.version()", "unknown scalar function"),
        (
            r#"SELECT "pg_catalog.version"()"#,
            "unknown scalar function",
        ),
    ] {
        support::assert_query_error(&client, sql, expected).await;
    }
}

#[tokio::test]
async fn join_using_merges_the_joined_columns() {
    let port = pg_server().await;
    let client = pg_connect(port, "user=alice dbname=memory").await;
    let rows = client
        .simple_query("SELECT * FROM nation a JOIN nation b USING (n_nationkey)")
        .await
        .unwrap();
    let widths: Vec<usize> = rows
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.len()),
            _ => None,
        })
        .collect();
    assert_eq!(widths, vec![1, 1, 1]);
    let err = client
        .simple_query("SELECT * FROM nation a RIGHT JOIN nation b USING (n_nationkey)")
        .await
        .unwrap_err();
    assert!(
        err.as_db_error()
            .unwrap()
            .message()
            .contains("only supported with INNER and LEFT"),
        "{err}"
    );
}

async fn trino_server() -> String {
    support::trino_server(trino_config(), state(), |s| s).await
}

/// Rows of `sql`, or the error document.
async fn trino(base: &str, sql: &str) -> Result<Vec<Vec<Value>>, Value> {
    let http = reqwest::Client::new();
    let mut doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "alice")
        .header("X-Trino-Catalog", "memory")
        .header("X-Trino-Schema", "default")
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
            rows.extend(data.iter().map(|r| r.as_array().unwrap().clone()));
        }
        let Some(next) = doc.get("nextUri").and_then(Value::as_str) else {
            return Ok(rows);
        };
        doc = http.get(next).send().await.unwrap().json().await.unwrap();
    }
}

#[tokio::test]
async fn trino_resolves_client_metadata_queries() {
    let base = trino_server().await;
    let one = |rows: Vec<Vec<Value>>| rows[0][0].clone();

    assert_eq!(
        one(trino(&base, "SELECT current_catalog, current_schema")
            .await
            .unwrap()),
        "memory"
    );
    let rows = trino(&base, "SELECT current_schema").await.unwrap();
    assert_eq!(rows[0][0], "default");
    // dbt-trino's catalog query.
    let rows = trino(
        &base,
        "SELECT table_name FROM memory.INFORMATION_SCHEMA.tables \
         WHERE table_schema = 'default'",
    )
    .await
    .unwrap();
    assert_eq!(rows, vec![vec![Value::from("nation")]]);
    // SQLAlchemy's Trino dialect, reflecting a table.
    let rows = trino(
        &base,
        "SELECT \"comment\" FROM \"system\".\"metadata\".\"table_comments\" \
         WHERE \"catalog_name\" = 'memory' AND \"schema_name\" = 'default' \
         AND \"table_name\" = 'nation'",
    )
    .await
    .unwrap();
    assert_eq!(rows, vec![vec![Value::Null]]);
    assert_eq!(
        one(trino(&base, "SELECT count(*) FROM NATION").await.unwrap()),
        3
    );
}
