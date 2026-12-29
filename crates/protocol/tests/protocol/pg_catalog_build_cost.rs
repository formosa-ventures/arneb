//! What a `pg_catalog` statement costs the connectors (#189): how many
//! times the per-statement catalog loads a table's columns (`table()`, one
//! HMS `get_table` on Hive, one remote query on PostgreSQL) while a client
//! reflects, and that DDL stays visible to the next statement although
//! the built catalog is reused.
//!
//! The memory catalog `file` sits behind a schema wrapper that counts
//! `table()`; DDL goes through the memory connector into the same tables.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

use arneb_catalog::{CatalogManager, CatalogProvider, SchemaProvider, TableProvider};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_protocol::{ProtocolConfig, ProtocolServer};

/// User tables in `file.default`.
const TABLES: usize = 8;

/// `CACHE_TTL` in `src/pg_catalog.rs`: how long a connection reuses a built
/// catalog.
const CACHE_TTL: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct CountingCatalog {
    inner: Arc<MemoryCatalog>,
    loads: Arc<AtomicUsize>,
}

#[async_trait]
impl CatalogProvider for CountingCatalog {
    async fn schema_names(&self) -> Vec<String> {
        self.inner.schema_names().await
    }
    async fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let inner = self.inner.schema(name).await?;
        Some(Arc::new(CountingSchema {
            inner,
            loads: Arc::clone(&self.loads),
        }))
    }
}

#[derive(Debug)]
struct CountingSchema {
    inner: Arc<dyn SchemaProvider>,
    loads: Arc<AtomicUsize>,
}

#[async_trait]
impl SchemaProvider for CountingSchema {
    async fn table_names(&self) -> Vec<String> {
        self.inner.table_names().await
    }
    async fn table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        self.inner.table(name).await
    }
    fn canonical_name(&self) -> Option<String> {
        self.inner.canonical_name()
    }
}

/// A server over `file.default` with [`TABLES`] tables, and its `table()`
/// counter.
async fn server() -> (u16, Arc<AtomicUsize>) {
    let schema = Arc::new(MemorySchema::new());
    for n in 0..TABLES {
        let columns = vec![
            ColumnInfo {
                name: "id".into(),
                data_type: DataType::Int64,
                nullable: false,
            },
            ColumnInfo {
                name: "name".into(),
                data_type: DataType::Utf8,
                nullable: true,
            },
        ];
        schema.register_table(format!("t{n}"), Arc::new(MemoryTable::new(columns, vec![])));
    }
    let file = Arc::new(MemoryCatalog::new());
    file.register_schema("default", schema);
    let loads = Arc::new(AtomicUsize::new(0));
    let cm = CatalogManager::new("file", "default");
    cm.register_catalog(
        "file",
        Arc::new(CountingCatalog {
            inner: Arc::clone(&file),
            loads: Arc::clone(&loads),
        }),
    );
    let registry = ConnectorRegistry::new();
    registry.register(
        "file",
        Arc::new(MemoryConnectorFactory::new(file, "default")),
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
    (port, loads)
}

async fn connect(port: u16) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=smoke dbname=file"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    client
}

/// The SQLAlchemy 2.1 reflection statements both drivers sent for one table.
fn reflection() -> Vec<String> {
    let mut statements = Vec::new();
    for family in [
        "columns",
        "pk",
        "fk",
        "indexes",
        "unique",
        "check",
        "table_options",
    ] {
        for driver in ["psycopg2", "psycopg"] {
            let path = format!(
                "{}/tests/data/sqlalchemy_reflection/{family}_{driver}.sql",
                env!("CARGO_MANIFEST_DIR")
            );
            statements.push(std::fs::read_to_string(&path).unwrap());
        }
    }
    statements
}

/// The metadata statements (`pg_catalog`, `information_schema`) Metabase
/// and pgJDBC sent during a sync, from the corpus
/// `tests/metabase_corpus.rs` replays. Its query-builder questions are left
/// out: they read user tables, which loads them for planning, not for
/// `pg_catalog`.
fn metabase() -> Vec<String> {
    let path = format!(
        "{}/../../docs/superpowers/specs/2026-11-21-g6-stage-2b2/metabase-captured.sql",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(&path)
        .unwrap()
        .split("\n;;;;\n")
        .map(|s| s.trim().to_string())
        .filter(|s| {
            let lower = s.to_ascii_lowercase();
            lower.contains("pg_") || lower.contains("information_schema")
        })
        .collect()
}

/// `table()` calls while `statements` run on one connection, over the
/// simple protocol or the extended one (Parse, Describe, Bind, Execute, as
/// pgJDBC and tokio-postgres send them). Errors are ignored: only the cost
/// is measured here. Also returns the most calls the cache allows in the time
/// that took: a busy machine can need longer than [`CACHE_TTL`], and then the
/// catalog is rightly built again.
async fn loads(statements: &[String], extended: bool) -> (usize, usize) {
    let (port, loads) = server().await;
    let client = connect(port).await;
    let started = Instant::now();
    for sql in statements {
        if extended {
            let _ = client.query(sql.as_str(), &[]).await;
        } else {
            let _ = client.simple_query(sql).await;
        }
    }
    let expired = started.elapsed().as_nanos() / CACHE_TTL.as_nanos();
    (
        loads.load(Ordering::SeqCst),
        TABLES * (1 + expired as usize),
    )
}

/// The counts for the reflection and Metabase corpora, printed for the
/// record (`--nocapture`) and bounded: each corpus, run back to back on one
/// connection, loads every table at most once per kind of build and
/// [`CACHE_TTL`].
#[tokio::test]
async fn reflection_loads_each_table_once() {
    // The Metabase corpus has statements that fall back; hold the counter's
    // lock so the tests asserting no fallback do not count them.
    let _counter = crate::support::FALLBACK_COUNTER.lock().await;
    let reflection = reflection();
    let metabase = metabase();
    let attribute_statements = |s: &[String]| {
        s.iter()
            .filter(|sql| sql.to_ascii_lowercase().contains("pg_attribute"))
            .count()
    };
    let cases = [
        ("sqlalchemy simple", loads(&reflection, false).await),
        ("sqlalchemy extended", loads(&reflection, true).await),
        ("metabase simple", loads(&metabase, false).await),
        ("metabase extended", loads(&metabase, true).await),
    ];
    eprintln!(
        "tables={TABLES} sqlalchemy statements={} (pg_attribute: {}), metabase statements={} (pg_attribute: {})",
        reflection.len(),
        attribute_statements(&reflection),
        metabase.len(),
        attribute_statements(&metabase),
    );
    for (name, (count, allowed)) in &cases {
        eprintln!("{name}: table() calls = {count}, allowed = {allowed}");
    }
    for (name, (count, allowed)) in cases {
        assert!(
            count <= allowed,
            "{name}: {count} table() calls for {TABLES} tables, {allowed} allowed"
        );
    }
}

async fn simple_rows(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}\n{e:?}"))
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or_default().to_owned())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

const NEW_COLUMNS: &str = "SELECT a.attname FROM pg_catalog.pg_attribute a \
     JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
     WHERE c.relname = 'fresh' ORDER BY a.attnum";
const NEW_RELATION: &str = "SELECT relname FROM pg_catalog.pg_class WHERE relname = 'fresh'";

/// `CREATE TABLE` and `DROP TABLE` on the memory catalog show in the very
/// next `pg_catalog` statement of the same connection, although the one
/// before it built the catalog the cache would otherwise reuse.
#[tokio::test]
async fn ddl_is_visible_to_the_next_statement_on_the_same_connection() {
    let (port, loads) = server().await;
    let client = connect(port).await;
    assert!(simple_rows(&client, NEW_COLUMNS).await.is_empty());
    assert!(simple_rows(&client, NEW_RELATION).await.is_empty());
    let warm = loads.load(Ordering::SeqCst);
    // Warm: the same statements again cost nothing.
    assert!(simple_rows(&client, NEW_COLUMNS).await.is_empty());
    assert_eq!(loads.load(Ordering::SeqCst), warm);

    simple_rows(&client, "CREATE TABLE fresh (k BIGINT, v VARCHAR)").await;
    assert_eq!(
        simple_rows(&client, NEW_COLUMNS).await,
        vec![vec!["k".to_string()], vec!["v".to_string()]]
    );
    assert_eq!(simple_rows(&client, NEW_RELATION).await.len(), 1);

    simple_rows(&client, "DROP TABLE fresh").await;
    assert!(simple_rows(&client, NEW_COLUMNS).await.is_empty());
    assert!(simple_rows(&client, NEW_RELATION).await.is_empty());
}

/// The same over the extended protocol, with the DDL run on another
/// connection: a prepared `pg_catalog` statement executed again after it
/// sees the table.
#[tokio::test]
async fn ddl_on_another_connection_is_visible_to_a_prepared_statement() {
    let (port, _) = server().await;
    let reader = connect(port).await;
    let writer = connect(port).await;
    let columns = reader.prepare(NEW_COLUMNS).await.unwrap();
    let names = |rows: Vec<tokio_postgres::Row>| {
        rows.iter()
            .map(|r| r.get::<_, String>(0))
            .collect::<Vec<_>>()
    };
    assert!(names(reader.query(&columns, &[]).await.unwrap()).is_empty());

    writer
        .simple_query("CREATE TABLE fresh (k BIGINT)")
        .await
        .unwrap();
    assert_eq!(names(reader.query(&columns, &[]).await.unwrap()), ["k"]);

    writer.simple_query("DROP TABLE fresh").await.unwrap();
    assert!(names(reader.query(&columns, &[]).await.unwrap()).is_empty());
}
