//! File-based access control end to end (file-based-access-control): the
//! same rules checked through pgwire and the Trino protocol, for table
//! reads, metadata listings, `execute` and `system.runtime.queries`; and
//! a tracker kill stopping a running statement on either protocol.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_postgres::{NoTls, SimpleQueryMessage};

use arneb_catalog::{AccessRules, CatalogManager};
use arneb_common::error::ArnebError;
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::ExecutionContext;
use arneb_planner::LogicalPlan;
use arneb_protocol::{
    DistributedExecutor, ProtocolConfig, ProtocolServer, TrinoConfig, TrinoServer,
};
use arneb_scheduler::{KillOutcome, QueryState, QueryTracker};

const RULES: &str = r#"{
    "catalogs": [
        {"catalog": "memory", "allow": "all"},
        {"user": "alice", "catalog": "lake", "allow": "none"},
        {"allow": "read-only"}
    ],
    "schemas": [{"owner": false}],
    "tables": [
        {"user": "alice", "catalog": "memory", "table": "open_t", "privileges": ["SELECT"]},
        {"user": "writer", "catalog": "memory", "privileges": ["SELECT", "INSERT", "DELETE"]},
        {"user": "inserter", "catalog": "memory", "privileges": ["INSERT"]},
        {"user": "owner", "catalog": "memory", "privileges": ["OWNERSHIP"]},
        {"user": "admin", "privileges": ["SELECT"]}
    ],
    "queries": [
        {"user": "admin", "allow": ["execute", "view"]},
        {"user": "alice|writer|inserter|owner", "allow": ["execute"]}
    ]
}"#;

fn one_column_table() -> Arc<MemoryTable> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "n",
        ArrowDataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef],
    )
    .unwrap();
    let infos = vec![ColumnInfo {
        name: "n".into(),
        data_type: DataType::Int64,
        nullable: false,
    }];
    Arc::new(MemoryTable::new(infos, vec![batch]))
}

/// `memory.default.{open_t,secret}` and `lake.sales.orders`.
fn state() -> (Arc<CatalogManager>, Arc<ConnectorRegistry>) {
    let default_schema = Arc::new(MemorySchema::new());
    default_schema.register_table("open_t", one_column_table());
    default_schema.register_table("secret", one_column_table());
    let memory = Arc::new(MemoryCatalog::new());
    memory.register_schema("default", default_schema);
    let sales = Arc::new(MemorySchema::new());
    sales.register_table("orders", one_column_table());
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

fn rules() -> Option<Arc<AccessRules>> {
    Some(Arc::new(AccessRules::from_json(RULES).unwrap()))
}

/// Executes every plan by never returning on its own; sets `dropped` when
/// the execution future is dropped.
#[derive(Default)]
struct HangingExecutor {
    dropped: Arc<AtomicBool>,
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl DistributedExecutor for HangingExecutor {
    async fn execute(
        &self,
        _plan: LogicalPlan,
        _exec_ctx: &ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        let _guard = DropFlag(Arc::clone(&self.dropped));
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Ok(Vec::new())
    }

    fn has_workers(&self) -> bool {
        true
    }
}

async fn pg_server(tracker: Arc<QueryTracker>) -> u16 {
    pg_server_with(tracker, None).await
}

async fn pg_server_with(
    tracker: Arc<QueryTracker>,
    executor: Option<Arc<dyn DistributedExecutor>>,
) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, cr) = state();
    let mut server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        cr,
    )
    .with_query_tracker(tracker)
    .with_access_rules(rules());
    if let Some(executor) = executor {
        server = server.with_distributed_executor(executor);
    }
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    port
}

async fn pg(port: u16, user: &str) -> tokio_postgres::Client {
    let (client, conn) =
        tokio_postgres::connect(&format!("host=127.0.0.1 port={port} user={user}"), NoTls)
            .await
            .unwrap();
    tokio::spawn(conn);
    client
}

fn pg_rows(messages: &[SimpleQueryMessage]) -> Vec<Vec<String>> {
    messages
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

async fn pg_error(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let err = client.simple_query(sql).await.unwrap_err();
    let db = err.as_db_error().expect("a server error");
    (db.code().code().to_owned(), db.message().to_owned())
}

async fn trino_server(tracker: Arc<QueryTracker>) -> String {
    trino_server_with(tracker, None).await
}

async fn trino_server_with(
    tracker: Arc<QueryTracker>,
    executor: Option<Arc<dyn DistributedExecutor>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, cr) = state();
    let mut server = TrinoServer::new(
        TrinoConfig {
            bind_address: format!("127.0.0.1:{port}"),
            max_wait: Duration::from_millis(50),
            ..TrinoConfig::default()
        },
        cm,
        cr,
    )
    .with_query_tracker(tracker)
    .with_access_rules(rules());
    if let Some(executor) = executor {
        server = server.with_distributed_executor(executor);
    }
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    format!("http://127.0.0.1:{port}")
}

/// Rows of `sql` run as `user`, or the error document.
async fn trino(base: &str, user: &str, sql: &str) -> Result<Vec<Vec<Value>>, Value> {
    let http = reqwest::Client::new();
    let mut doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", user)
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

fn strings(rows: Vec<Vec<Value>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| r[0].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn pgwire_checks_reads_listings_and_execute() {
    let port = pg_server(Arc::new(QueryTracker::new())).await;
    let alice = pg(port, "alice").await;

    let rows = pg_rows(&alice.simple_query("SELECT n FROM open_t").await.unwrap());
    assert_eq!(rows.len(), 3);
    // Plan errors carry the diagnostic rendering (`error: ...`).
    let (code, message) = pg_error(&alice, "SELECT n FROM secret").await;
    assert_eq!(code, "42501");
    assert!(
        message.contains("Access Denied: Cannot select from table memory.default.secret"),
        "{message}"
    );
    let (code, message) = pg_error(&alice, "SELECT * FROM lake.sales.orders").await;
    assert_eq!(code, "42501");
    assert!(message.contains("lake.sales.orders"), "{message}");
    let (_, missing) = pg_error(&alice, "SELECT * FROM memory.default.nope").await;
    assert!(missing.contains("Access Denied"), "{missing}");

    let tables = pg_rows(
        &alice
            .simple_query(
                "SELECT table_catalog, table_schema, table_name FROM information_schema.tables",
            )
            .await
            .unwrap(),
    );
    let names: Vec<&[String]> = tables.iter().map(|r| &r[..3]).collect();
    assert_eq!(names, vec![["memory", "default", "open_t"]]);

    // Uppercase names fold to a visible table only, so the denial for a
    // hidden one names it as written, exactly as for a missing table.
    let rows = pg_rows(&alice.simple_query("SELECT n FROM OPEN_T").await.unwrap());
    assert_eq!(rows.len(), 3);
    for table in ["SECRET", "NOPE"] {
        let (code, message) = pg_error(&alice, &format!("SELECT n FROM {table}")).await;
        assert_eq!(code, "42501");
        assert!(
            message.contains(&format!("memory.default.{table}")),
            "{table}: {message}"
        );
    }

    // A hidden schema in search_path is skipped as if it did not exist, so
    // whether the path takes effect does not reveal it.
    for path in ["lake.sales", "lake.nope"] {
        alice
            .simple_query(&format!("SET search_path TO {path}"))
            .await
            .unwrap();
        let (code, message) = pg_error(&alice, "SELECT * FROM orders").await;
        assert_eq!(code, "42501");
        assert!(
            message.contains("memory.default.orders"),
            "{path}: {message}"
        );
    }
    alice.simple_query("RESET search_path").await.unwrap();

    // information_schema covers the session's catalog (PostgreSQL's current
    // database), like pg_catalog; the search path's catalog selects it.
    let admin = pg(port, "admin").await;
    let sql = "SELECT table_name FROM information_schema.tables ORDER BY 1";
    let tables = pg_rows(&admin.simple_query(sql).await.unwrap());
    assert_eq!(tables, [["open_t"], ["secret"]], "{tables:?}");
    admin
        .simple_query("SET search_path TO lake.sales")
        .await
        .unwrap();
    let tables = pg_rows(&admin.simple_query(sql).await.unwrap());
    assert_eq!(tables, [["orders"]], "{tables:?}");

    let carol = pg(port, "carol").await;
    assert_eq!(
        pg_error(&carol, "SELECT 1").await,
        ("42501".into(), "Access Denied: Cannot execute query".into())
    );
}

#[tokio::test]
async fn information_schema_and_stat_tables_hide_denied_tables() {
    let port = pg_server(Arc::new(QueryTracker::new())).await;
    let columns = "SELECT table_schema, table_name, column_name \
                   FROM information_schema.columns ORDER BY 1, 2";
    let stats = "SELECT schemaname, relname FROM pg_stat_user_tables ORDER BY 1, 2";

    // alice may read memory.default.open_t only: `secret` (same catalog)
    // and lake.sales.orders (denied catalog) are absent from both, also
    // when her search path names the denied schema.
    let alice = pg(port, "alice").await;
    for path in [None, Some("lake.sales")] {
        if let Some(path) = path {
            alice
                .simple_query(&format!("SET search_path TO {path}"))
                .await
                .unwrap();
        }
        let rows = pg_rows(&alice.simple_query(columns).await.unwrap());
        assert_eq!(rows, [["default", "open_t", "n"]], "{path:?}");
        let rows = pg_rows(&alice.simple_query(stats).await.unwrap());
        assert_eq!(rows, [["default", "open_t"]], "{path:?}");
    }

    // admin sees orders once the search path selects its catalog, so the
    // absence above is the access view, not the scope. Neither listing
    // includes the catalog's own schemas.
    let admin = pg(port, "admin").await;
    admin
        .simple_query("SET search_path TO lake.sales")
        .await
        .unwrap();
    let rows = pg_rows(&admin.simple_query(columns).await.unwrap());
    assert_eq!(rows, [["sales", "orders", "n"]]);
    let rows = pg_rows(&admin.simple_query(stats).await.unwrap());
    assert_eq!(rows, [["sales", "orders"]]);
    let rows = pg_rows(
        &admin
            .simple_query(
                "SELECT count(*) FROM pg_stat_user_tables \
                 WHERE schemaname IN ('information_schema', 'pg_catalog')",
            )
            .await
            .unwrap(),
    );
    assert_eq!(rows, [["0"]]);
}

/// `current_user` and the `has_*_privilege` functions report the
/// connection's user and what the rules grant them, in a plain statement
/// and in one over `pg_catalog`.
#[tokio::test]
async fn privilege_functions_follow_the_rules() {
    let port = pg_server(Arc::new(QueryTracker::new())).await;
    let alice = pg(port, "alice").await;
    let rows = pg_rows(
        &alice
            .simple_query(
                "SELECT current_user, has_table_privilege('open_t', 'select'), \
                 has_table_privilege(current_user, 'default.open_t', 'insert'), \
                 has_schema_privilege('default', 'usage')",
            )
            .await
            .unwrap(),
    );
    assert_eq!(rows, [["alice", "t", "f", "t"]]);
    // `secret` is hidden from alice: it does not exist for her.
    let (_, message) = pg_error(&alice, "SELECT has_table_privilege('secret', 'select')").await;
    assert!(
        message.contains("relation \"secret\" does not exist"),
        "{message}"
    );
    let (_, message) = pg_error(
        &alice,
        "SELECT has_table_privilege('bob', 'open_t', 'select')",
    )
    .await;
    assert!(message.contains("not role \"bob\""), "{message}");
    let over_pg_tables = "SELECT tablename, \
         has_table_privilege('\"' || schemaname || '\".\"' || tablename || '\"', 'select, insert'), \
         has_any_column_privilege(current_user, schemaname || '.' || tablename, 'update') \
         FROM pg_catalog.pg_tables WHERE schemaname = 'default' ORDER BY 1";
    let rows = pg_rows(&alice.simple_query(over_pg_tables).await.unwrap());
    assert_eq!(rows, [["open_t", "t", "f"]]);

    let writer = pg(port, "writer").await;
    let rows = pg_rows(&writer.simple_query(over_pg_tables).await.unwrap());
    assert_eq!(rows, [["open_t", "t", "f"], ["secret", "t", "f"]]);
    let rows = pg_rows(
        &writer
            .simple_query("SELECT has_table_privilege('secret', 'delete')")
            .await
            .unwrap(),
    );
    assert_eq!(rows, [["t"]]);
}

#[tokio::test]
async fn trino_checks_reads_and_listings() {
    let base = trino_server(Arc::new(QueryTracker::new())).await;

    let catalogs = strings(trino(&base, "alice", "SHOW CATALOGS").await.unwrap());
    assert_eq!(catalogs, vec!["memory", "system"]);
    assert!(trino(&base, "alice", "SHOW SCHEMAS FROM lake")
        .await
        .is_err());
    let tables = strings(trino(&base, "alice", "SHOW TABLES").await.unwrap());
    assert_eq!(tables, vec!["open_t"]);

    let err = trino(&base, "alice", "SELECT n FROM secret")
        .await
        .unwrap_err();
    assert_eq!(err["errorName"], "PERMISSION_DENIED");
    assert_eq!(err["errorType"], "USER_ERROR");
    assert!(
        err["message"]
            .as_str()
            .unwrap()
            .contains("Access Denied: Cannot select from table memory.default.secret"),
        "{err}"
    );
    let jdbc = trino(
        &base,
        "alice",
        "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'memory'",
    )
    .await
    .unwrap();
    assert_eq!(strings(jdbc), vec!["open_t"]);

    let admin = strings(
        trino(&base, "admin", "SHOW TABLES FROM lake.sales")
            .await
            .unwrap(),
    );
    assert_eq!(admin, vec!["orders"]);
    let err = trino(&base, "carol", "SELECT 1").await.unwrap_err();
    assert_eq!(err["errorName"], "PERMISSION_DENIED");
}

#[tokio::test]
async fn runtime_queries_show_other_users_only_where_view_is_allowed() {
    let tracker = Arc::new(QueryTracker::with_history_limit(50));
    let port = pg_server(Arc::clone(&tracker)).await;
    let base = trino_server(Arc::clone(&tracker)).await;
    let alice = pg(port, "alice").await;
    alice.simple_query("SELECT 41").await.unwrap();
    trino(&base, "admin", "SELECT 42").await.unwrap();

    let sql = "SELECT \"user\", query FROM system.runtime.queries \
               WHERE query IN ('SELECT 41', 'SELECT 42') ORDER BY query";
    let seen = pg_rows(&alice.simple_query(sql).await.unwrap());
    assert_eq!(seen, vec![vec!["alice", "SELECT 41"]]);
    let seen = trino(&base, "admin", sql).await.unwrap();
    assert_eq!(seen.len(), 2, "{seen:?}");
}

const INSERT_SQL: &str = "INSERT INTO memory.default.open_t SELECT n FROM memory.default.open_t";

#[tokio::test]
async fn pgwire_refuses_writes_without_the_privilege() {
    let port = pg_server(Arc::new(QueryTracker::new())).await;
    let alice = pg(port, "alice").await;

    let cases = [
        (
            "CREATE TABLE memory.default.t2 (n BIGINT)",
            "Cannot create table memory.default.t2 (requires OWNERSHIP)",
        ),
        (INSERT_SQL, "requires INSERT"),
        ("DELETE FROM memory.default.open_t", "requires DELETE"),
        (
            "DROP VIEW memory.default.v",
            "Access Denied: Cannot drop view memory.default.v (requires OWNERSHIP)",
        ),
        (
            "CREATE VIEW memory.default.v2 AS SELECT n FROM memory.default.open_t",
            "Access Denied: Cannot create view memory.default.v2 (requires OWNERSHIP)",
        ),
        (
            "CREATE TABLE t3 (n BIGINT)",
            "Cannot create table memory.default.t3 (requires OWNERSHIP)",
        ),
    ];
    for (sql, expected) in cases {
        let (code, message) = pg_error(&alice, sql).await;
        assert_eq!(code, "42501", "{sql}: {message}");
        assert!(message.contains(expected), "{sql}: {message}");
    }
    let (code, message) = pg_error(&alice, &format!("EXPLAIN {INSERT_SQL}")).await;
    assert_eq!(code, "42501", "{message}");
    assert!(message.contains("requires INSERT"), "{message}");

    // A user with the privilege writes.
    let writer = pg(port, "writer").await;
    writer.simple_query(INSERT_SQL).await.unwrap();
    let (code, message) = pg_error(&writer, "CREATE TABLE memory.default.t4 (n BIGINT)").await;
    assert_eq!(code, "42501", "{message}");

    // INSERT needs INSERT on the target, not SELECT (with or without a
    // column list), as in PostgreSQL; reading it back needs SELECT.
    let inserter = pg(port, "inserter").await;
    for sql in [
        "INSERT INTO memory.default.open_t VALUES (7)",
        "INSERT INTO memory.default.open_t (n) VALUES (8)",
    ] {
        inserter
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let (code, message) = pg_error(&inserter, "SELECT n FROM memory.default.open_t").await;
    assert_eq!(code, "42501", "{message}");

    let owner = pg(port, "owner").await;
    owner
        .simple_query("CREATE TABLE memory.default.t5 (n BIGINT)")
        .await
        .unwrap();
    let (code, message) = pg_error(&owner, "CREATE TABLE lake.sales.x (n BIGINT)").await;
    assert_eq!(code, "42501", "{message}");
    assert!(message.contains("catalog lake is read-only"), "{message}");
}

#[tokio::test]
async fn trino_refuses_writes_without_the_privilege() {
    let base = trino_server(Arc::new(QueryTracker::new())).await;
    let err = trino(
        &base,
        "alice",
        "CREATE TABLE memory.default.t2 AS SELECT n FROM memory.default.open_t",
    )
    .await
    .unwrap_err();
    assert_eq!(err["errorName"], "PERMISSION_DENIED", "{err}");
    let message = err["message"].as_str().unwrap();
    assert!(message.contains("memory.default.t2"), "{message}");
    assert!(message.contains("OWNERSHIP"), "{message}");

    // The owner creates it.
    trino(&base, "owner", "CREATE TABLE memory.default.t6 (n BIGINT)")
        .await
        .unwrap();
}

#[tokio::test]
async fn trino_refuses_explain_of_a_write() {
    let base = trino_server(Arc::new(QueryTracker::new())).await;
    let err = trino(&base, "alice", &format!("EXPLAIN {INSERT_SQL}"))
        .await
        .unwrap_err();
    assert_eq!(err["errorName"], "PERMISSION_DENIED", "{err}");
}

/// The only tracked query, once it is running.
async fn running_query(tracker: &QueryTracker) -> arneb_common::identifiers::QueryId {
    for _ in 0..200 {
        if let Some(q) = tracker
            .list_queries(Some(QueryState::Running))
            .into_iter()
            .next()
        {
            return q.query_id;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no query reached RUNNING");
}

#[tokio::test]
async fn tracker_kill_stops_a_pgwire_statement() {
    let tracker = Arc::new(QueryTracker::new());
    let executor = Arc::new(HangingExecutor::default());
    let dropped = Arc::clone(&executor.dropped);
    let port = pg_server_with(Arc::clone(&tracker), Some(executor)).await;
    let alice = pg(port, "alice").await;
    let statement = tokio::spawn(async move {
        let err = alice
            .simple_query("SELECT n FROM open_t")
            .await
            .unwrap_err();
        let db = err.as_db_error().expect("a server error");
        let error = (db.code().code().to_owned(), db.message().to_owned());
        (error, alice)
    });
    let id = running_query(&tracker).await;
    assert_eq!(
        tracker.kill_query(&id, "root").await.unwrap(),
        KillOutcome::Killed {
            was: QueryState::Running
        }
    );
    let ((code, message), alice) = tokio::time::timeout(Duration::from_secs(2), statement)
        .await
        .expect("the statement stopped within 2 s")
        .unwrap();
    assert_eq!(code, "57014");
    assert_eq!(message, "canceling statement due to user request");
    assert_eq!(tracker.get_query(&id).unwrap().state, QueryState::Cancelled);
    assert!(
        dropped.load(Ordering::SeqCst),
        "the execution future was dropped"
    );
    // The connection stays usable. (Every plan here goes to the hanging
    // executor, `SELECT 1` included, so use a statement answered without it.)
    let rows = pg_rows(&alice.simple_query("SHOW statement_timeout").await.unwrap());
    assert_eq!(rows.len(), 1, "{rows:?}");
}

#[tokio::test]
async fn tracker_kill_stops_a_trino_query() {
    let tracker = Arc::new(QueryTracker::new());
    let base = trino_server_with(
        Arc::clone(&tracker),
        Some(Arc::new(HangingExecutor::default())),
    )
    .await;
    let http = reqwest::Client::new();
    let doc: Value = http
        .post(format!("{base}/v1/statement"))
        .header("X-Trino-User", "alice")
        .body("SELECT n FROM open_t")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let next = doc["nextUri"].as_str().unwrap().to_owned();
    let id = running_query(&tracker).await;
    assert!(matches!(
        tracker.kill_query(&id, "root").await.unwrap(),
        KillOutcome::Killed { .. }
    ));
    let polled: Value = http.get(&next).send().await.unwrap().json().await.unwrap();
    assert_eq!(polled["stats"]["state"], "FAILED", "{polled}");
    assert_eq!(polled["error"]["errorName"], "USER_CANCELED");
    let message = polled["error"]["message"].as_str().unwrap();
    assert!(message.contains("killed by root"), "{message}");
    assert_eq!(tracker.get_query(&id).unwrap().state, QueryState::Cancelled);
}

/// runtime-config D3: a rules change applies to the next statement of a
/// connection that is already open, through both the simple and the
/// extended query path.
#[tokio::test]
async fn rules_change_applies_to_an_open_pgwire_session() {
    let allow_bob = r#"{"tables": [{"user": "bob", "privileges": ["SELECT"]}]}"#;
    let deny_bob = r#"{"tables": [{"user": "alice", "privileges": ["SELECT"]}]}"#;
    let handle =
        arneb_catalog::RulesHandle::new(Some(Arc::new(AccessRules::from_json(allow_bob).unwrap())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cm, cr) = state();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        cm,
        cr,
    )
    .with_access_rules(handle.clone());
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });

    let bob = pg(port, "bob").await;
    let sql = "SELECT n FROM memory.default.open_t ORDER BY n";
    let rows = pg_rows(&bob.simple_query(sql).await.unwrap());
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);
    assert_eq!(bob.query(sql, &[]).await.unwrap().len(), 3);

    handle.replace(Some(Arc::new(AccessRules::from_json(deny_bob).unwrap())));
    let (code, _) = pg_error(&bob, sql).await;
    assert_eq!(code, "42501", "simple query on the open session");
    let err = bob.query(sql, &[]).await.unwrap_err();
    let db = err.as_db_error().expect("a server error");
    assert_eq!(
        db.code().code(),
        "42501",
        "extended query on the open session"
    );

    // Back to allowing: the same session reads again.
    handle.replace(Some(Arc::new(AccessRules::from_json(allow_bob).unwrap())));
    assert_eq!(pg_rows(&bob.simple_query(sql).await.unwrap()).len(), 3);
}

/// Reading a view takes `SELECT` on it and on what it reads, and only who
/// may read it sees its query. Trino clients list it as a view and run it in
/// the dialect it was created in.
#[tokio::test]
async fn views_check_the_reader_and_keep_their_dialect() {
    let rules = r#"{"tables": [
        {"user": "admin", "privileges": ["SELECT", "OWNERSHIP"]},
        {"user": "bob", "table": "over_.*|open_t", "privileges": ["SELECT"]},
        {"user": "carl", "table": "over_open", "privileges": ["INSERT"]}
    ]}"#;
    let rules = Some(Arc::new(AccessRules::from_json(rules).unwrap()));
    let (cm, cr) = state();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = ProtocolServer::new(
        ProtocolConfig {
            bind_address: format!("127.0.0.1:{port}"),
        },
        Arc::clone(&cm),
        Arc::clone(&cr),
    )
    .with_access_rules(rules.clone());
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = TrinoServer::new(
        TrinoConfig {
            max_wait: Duration::from_millis(50),
            ..TrinoConfig::default()
        },
        cm,
        cr,
    )
    .with_access_rules(rules);
    tokio::spawn(async move {
        let _ = server.serve(listener).await;
    });

    let admin = pg(port, "admin").await;
    for sql in [
        "CREATE VIEW over_secret AS SELECT n FROM secret",
        "CREATE VIEW over_open AS SELECT n FROM open_t WHERE (n > 1) = 'true'",
    ] {
        admin.simple_query(sql).await.unwrap();
    }
    let bob = pg(port, "bob").await;
    let read = |sql: &'static str| {
        let bob = &bob;
        async move { pg_rows(&bob.simple_query(sql).await.unwrap()) }
    };
    assert_eq!(read("SELECT count(*) FROM over_open").await, [["2"]]);
    let (code, message) = pg_error(&bob, "SELECT * FROM over_secret").await;
    assert_eq!(code, "42501");
    assert!(message.contains("default.secret"), "{message}");
    let (code, _) = pg_error(&bob, "DROP VIEW over_open").await;
    assert_eq!(code, "42501");

    let views = "SELECT table_name, view_definition FROM memory.information_schema.views \
                 ORDER BY table_name";
    let seen = trino(&base, "bob", views).await.unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1][1], "SELECT n FROM secret");
    let seen = trino(&base, "carl", views).await.unwrap();
    assert_eq!(seen, [[Value::from("over_open"), Value::Null]]);
    let carl = pg(port, "carl").await;
    let sql = "SELECT viewname, definition IS NULL FROM pg_views";
    let seen = pg_rows(&carl.simple_query(sql).await.unwrap());
    assert_eq!(seen, [["over_open", "t"]]);

    // `= 'true'` against a BOOLEAN is PostgreSQL's; Trino's own statements
    // still refuse it.
    let count = "SELECT count(*) FROM memory.default.over_open";
    assert_eq!(
        trino(&base, "bob", count).await.unwrap(),
        [[Value::from(2)]]
    );
    let literal = "SELECT 1 FROM memory.default.open_t WHERE (n > 1) = 'true'";
    assert!(trino(&base, "bob", literal).await.is_err());
    let types = "SELECT table_name, table_type FROM memory.information_schema.tables \
                 WHERE table_name = 'over_open'";
    assert_eq!(trino(&base, "bob", types).await.unwrap()[0][1], "VIEW");
    let types = "SELECT table_type FROM system.jdbc.tables WHERE table_name = 'over_open'";
    assert_eq!(trino(&base, "bob", types).await.unwrap()[0][0], "VIEW");
}
