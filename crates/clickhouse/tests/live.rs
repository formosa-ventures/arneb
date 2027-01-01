//! Tests against a real ClickHouse loaded with `docker/clickhouse/init`.
//!
//! Skipped unless `ARNEB_TEST_CLICKHOUSE_URL` is set, e.g.
//!
//! ```text
//! docker compose up -d clickhouse
//! ARNEB_TEST_CLICKHOUSE_URL=http://127.0.0.1:8124 \
//!   cargo test -p arneb-clickhouse --test live
//! ```
//!
//! The fixture's users all have the password `arneb`.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use arneb_catalog::{CatalogManager, CatalogProvider, TableProvider};
use arneb_clickhouse::{ClickhouseCatalog, ClickhouseConfig};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::types::{DataType, TableReference, TimeUnit};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_execution::ScanContext;
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

macro_rules! require_clickhouse {
    () => {
        match std::env::var("ARNEB_TEST_CLICKHOUSE_URL") {
            Ok(url) => url,
            Err(_) => {
                eprintln!("ARNEB_TEST_CLICKHOUSE_URL not set; skipping");
                return;
            }
        }
    };
}

fn config(url: &str, user: &str) -> ClickhouseConfig {
    let mut config = ClickhouseConfig::new(url);
    config.user = Some(user.into());
    config.password = Some("arneb".into());
    config
}

/// The `arneb::rdbms` events: which statement each catalog sent.
#[derive(Default)]
struct Statement {
    catalog: String,
    sql: String,
}

impl Visit for Statement {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "catalog" => self.catalog = format!("{value:?}"),
            "sql" => self.sql = format!("{value:?}"),
            _ => {}
        }
    }
}

fn statements() -> &'static Mutex<Vec<Statement>> {
    static STATEMENTS: OnceLock<Mutex<Vec<Statement>>> = OnceLock::new();
    STATEMENTS.get_or_init(|| {
        struct Capture;
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() == "arneb::rdbms" {
                    let mut statement = Statement::default();
                    event.record(&mut statement);
                    statements().lock().unwrap().push(statement);
                }
            }
        }
        let _ =
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Capture));
        Mutex::default()
    })
}

/// The engine with one ClickHouse catalog. Its name keeps the statements of
/// tests that run at the same time apart.
struct Engine {
    name: String,
    catalog: ClickhouseCatalog,
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
}

impl Engine {
    async fn new(url: &str, name: &str, user: &str) -> Self {
        Self::with(name, config(url, user)).await
    }

    async fn with(name: &str, config: ClickhouseConfig) -> Self {
        statements();
        let catalog = ClickhouseCatalog::connect(name, config).await.unwrap();
        let catalogs = CatalogManager::new(name, "arneb_test");
        let connectors = ConnectorRegistry::new();
        connectors.register(name.to_string(), Arc::new(catalog.connector_factory()));
        catalogs.register_catalog(name.to_string(), Arc::new(catalog.clone()));
        Self {
            name: name.into(),
            catalog,
            catalogs,
            connectors,
        }
    }

    async fn try_run(&self, sql: &str) -> Result<Vec<String>, String> {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        arneb_engine::execute_query(sql, &self.catalogs, &self.connectors, None, &pool)
            .await
            .map(|(_, batches)| render(&batches))
            .map_err(|e| e.to_string())
    }

    async fn run(&self, sql: &str) -> Vec<String> {
        self.try_run(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// The statements sent since the last call.
    fn sent(&self) -> Vec<String> {
        let mut all = statements().lock().unwrap();
        let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|s| s.catalog == self.name);
        *all = rest;
        mine.into_iter().map(|s| s.sql).collect()
    }

    async fn table(&self, name: &str) -> Arc<dyn TableProvider> {
        let schema = self.catalog.schema("arneb_test").await.unwrap();
        schema.table(name).await.unwrap()
    }
}

fn render(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for batch in batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
            out.push(cells.join("|"));
        }
    }
    out
}

#[tokio::test]
async fn discovery() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "discovery", "arneb").await;
    let schemas = e.catalog.schema_names().await;
    assert!(schemas.contains(&"tpch".to_string()), "{schemas:?}");
    assert!(schemas.contains(&"arneb_test".to_string()), "{schemas:?}");
    for system in ["system", "information_schema", "INFORMATION_SCHEMA"] {
        assert!(!schemas.contains(&system.to_string()), "{schemas:?}");
    }
    let tables = e
        .catalog
        .schema("arneb_test")
        .await
        .unwrap()
        .table_names()
        .await;
    for t in ["all_types", "keyed", "keyed_view", "MixedCase"] {
        assert!(tables.contains(&t.to_string()), "{t} in {tables:?}");
    }

    let keyed = e.table("keyed").await;
    assert_eq!(keyed.statistics().unwrap().row_count, Some(200_000));
    assert!(!keyed.schema()[0].nullable);
    let mixed = e.table("mixedcase").await;
    assert_eq!(
        mixed.canonical_name(),
        Some(("arneb_test".into(), "MixedCase".into()))
    );
    let schema = e.catalog.schema("arneb_test").await.unwrap();
    assert!(schema.table("missing").await.is_none());
    assert!(schema.table("it's").await.is_none());
    assert!(e.catalog.schema("missing").await.is_none());
    assert_eq!(e.run("SELECT * FROM mixedcase").await, ["1|x"]);
}

#[tokio::test]
async fn every_type_reads_its_value() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "types", "arneb").await;
    let schema = e.table("all_types").await.schema();
    let ts = |unit, tz: Option<&str>| DataType::Timestamp {
        unit,
        timezone: tz.map(String::from),
    };
    let (us, ns) = (TimeUnit::Microsecond, TimeUnit::Nanosecond);
    let dec = |precision, scale| DataType::Decimal128 { precision, scale };
    let want = [
        ("id", DataType::Int32, "1", "2"),
        ("c_bool", DataType::Boolean, "true", "false"),
        ("c_i8", DataType::Int8, "-128", "127"),
        ("c_u8", DataType::Int16, "255", "0"),
        ("c_i16", DataType::Int16, "-32768", "32767"),
        ("c_u16", DataType::Int32, "65535", "0"),
        ("c_i32", DataType::Int32, "-2147483648", "2147483647"),
        ("c_u32", DataType::Int64, "4294967295", "0"),
        (
            "c_i64",
            DataType::Int64,
            "-9223372036854775808",
            "9223372036854775807",
        ),
        ("c_u64", dec(20, 0), "18446744073709551615", "0"),
        ("c_f32", DataType::Float32, "1.5", "-0.5"),
        ("c_f64", DataType::Float64, "-2.25", "1e300"),
        ("c_dec", dec(15, 2), "1234567890123.45", "-0.05"),
        (
            "c_dec38",
            dec(38, 10),
            "1234567890123456789012345678.0123456789",
            "-0.0000000001",
        ),
        ("c_string", DataType::Utf8, "O'Brien", ""),
        ("c_low", DataType::Utf8, "low", "naïve ✓"),
        ("c_fixed", DataType::Utf8, "ab\0\0", "abcd"),
        ("c_enum", DataType::Utf8, "large", "small"),
        (
            "c_uuid",
            DataType::Utf8,
            "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
            "00000000-0000-0000-0000-000000000000",
        ),
        ("c_ipv4", DataType::Utf8, "1.2.3.4", "0.0.0.0"),
        ("c_ipv6", DataType::Utf8, "::1", "fe80::1"),
        ("c_date", DataType::Date32, "1998-09-02", "1970-01-01"),
        ("c_date32", DataType::Date32, "1900-01-01", "2299-12-31"),
        (
            "c_datetime",
            ts(us, None),
            "2001-02-03T04:05:06",
            "1970-01-01T00:00:01",
        ),
        (
            "c_datetz",
            ts(us, Some("UTC")),
            "2001-02-03T04:05:06Z",
            "2106-02-07T06:28:15Z",
        ),
        (
            "c_dt64_3",
            ts(us, None),
            "2001-02-03T04:05:06.789",
            "1900-01-01T00:00:00.001",
        ),
        (
            "c_dt64_6tz",
            ts(us, Some("UTC")),
            "2001-02-03T04:05:06.789012Z",
            "1969-12-31T23:59:59.999999Z",
        ),
        (
            "c_dt64_9",
            ts(ns, None),
            "2001-02-03T04:05:06.789012345",
            "2262-04-11T00:00:00",
        ),
        ("c_sum", DataType::Int64, "7", "0"),
        // Array and Int256 columns are hidden; so is the EPHEMERAL one.
        ("c_alias", DataType::Int64, "10", "20"),
    ];
    let names: Vec<&str> = schema.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, want.each_ref().map(|w| w.0));
    for (column, (name, data_type, ..)) in schema.iter().zip(&want) {
        assert_eq!(column.data_type, *data_type, "{name}");
        let nullable = !matches!(*name, "id" | "c_sum" | "c_alias");
        assert_eq!(column.nullable, nullable, "{name}");
    }
    for (name, _, one, two) in &want {
        let rows = e
            .run(&format!("SELECT {name} FROM all_types ORDER BY id"))
            .await;
        assert_eq!(rows[..2], [one.to_string(), two.to_string()], "{name}");
        let third = match *name {
            "id" => "3",
            "c_sum" => "0",
            "c_alias" => "30",
            _ => "NULL",
        };
        assert_eq!(rows[2], third, "{name}");
    }
    assert_eq!(e.run("SELECT * FROM all_types").await.len(), 3);
    assert_eq!(e.run("SELECT count(*) FROM all_types").await, ["3"]);
}

/// A `DateTime` without a zone is the server's wall clock.
#[tokio::test]
async fn times_on_a_server_that_is_not_in_utc() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "taipei", "arneb_taipei").await;
    assert_eq!(
        e.run("SELECT c_datetime, c_dt64_3, c_dt64_9, c_datetz FROM all_types WHERE id = 1")
            .await,
        [
            "2001-02-03T12:05:06|2001-02-03T12:05:06.789|2001-02-03T12:05:06.789012345|\
          2001-02-03T04:05:06Z"
        ]
    );
    e.sent();
    let sql = "SELECT id FROM all_types WHERE c_datetime = TIMESTAMP '2001-02-03 12:05:06'";
    assert_eq!(e.run(sql).await, ["1"]);
    assert!(!e.sent()[0].contains("WHERE"));
}

/// Every predicate must keep the rows that Arneb keeps. The second run hides
/// it in a CASE, which is never pushed, so Arneb evaluates it.
#[tokio::test]
async fn pushed_predicates_agree_with_arneb() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "agree", "arneb").await;
    let pushed = [
        "i = 1",
        "i <> 1",
        "i < u",
        "i = u",
        "i < 1",
        "i IN (1, 300, 4294967297)",
        "i NOT IN (1, 3)",
        "i BETWEEN 0 AND 1",
        "i NOT BETWEEN 0 AND 1",
        "i IS NULL",
        "i IS NOT NULL AND u > 0",
        "NOT (i IN (1, 0))",
        "NOT (i > 0 OR u = 0)",
        "i > -2",
        "i = -1",
        "i IN (1, -1, 300)",
        "i NOT BETWEEN -1 AND 1",
        "u > -1",
        "m BETWEEN -1.011 AND 1.009",
        "u = 18446744073709551615.0",
        "u >= 9223372036854775808.0",
        "u IN (18446744073709551615.0, 1.0)",
        "u NOT IN (18446744073709551615.0, 1.0)",
        "m = 1.01",
        "m = 1.010",
        "m <> 1.015",
        "m > 1.005",
        "m >= -1.01 AND m < 1.01",
        "m = 0",
        "m > 5",
        "m IN (1.01, 0)",
        "m IN (1.015)",
        "m NOT IN (1.01, 0.001)",
        "w = 1",
        "w IN (1, 0)",
        "s = 'abc'",
        "s <> 'abc'",
        "s = 'ABC'",
        "s = 'abc '",
        "s = 'a\\b''c_%'",
        "s IN ('abc', 'a\\b''c_%')",
        "s NOT IN ('abc')",
        "s LIKE 'abc%'",
        "s NOT LIKE 'a%'",
        "s LIKE '_BC'",
        "l LIKE '_'",
        "l = 'é'",
        "l = ''",
        "l IN ('a', 'é')",
        "d = DATE '1970-01-01'",
        "d > DATE '1960-01-01'",
        "d < DATE '2200-01-01'",
        "d IN (DATE '1960-01-01', DATE '1998-09-02')",
        "d IN (DATE '2149-06-08')",
        "d NOT IN (DATE '1998-09-02')",
        "d BETWEEN DATE '1998-01-01' AND DATE '2000-02-29'",
        "t = TIMESTAMP '2000-01-01 00:00:00'",
        "t < TIMESTAMP '2000-01-01 00:00:00.5'",
        "t > TIMESTAMP '1950-01-01 00:00:00'",
        "t < TIMESTAMP '2250-01-01 00:00:00'",
        "t IN (TIMESTAMP '2000-01-01 00:00:00', TIMESTAMP '2001-02-03 04:05:06')",
        "t3 = TIMESTAMP '2000-01-01 00:00:00.123'",
        "t3 = TIMESTAMP '2000-01-01 00:00:00.123456'",
        "t3 IN (TIMESTAMP '2000-01-01 00:00:00.123456')",
        "t3 NOT IN (TIMESTAMP '2000-01-01 00:00:00.123456')",
        "t3 >= TIMESTAMP '2299-12-31 23:59:59.999'",
        "t = t3",
        "t <= t3",
        "b = true",
        "b <> true",
        "b IN (true)",
    ];
    // Kept in Arneb: ClickHouse would answer differently, or not at all.
    let local = [
        "s < 'abc'",
        "s LIKE 'a\\_%'",
        "f > 1",
        "f = 0.0",
        "NOT (f > 1)",
        "fs = 'ab'",
        "fs = 'abc'",
        "m = w",
        "w > 1.5",
        "d > DATE '1850-01-01'",
        "t3 < TIMESTAMP '2400-01-01 00:00:00'",
        "i = NULL",
        "upper(s) = 'ABC'",
    ];
    let cases = pushed
        .map(|p| (p, true))
        .into_iter()
        .chain(local.map(|p| (p, false)));
    let mut wrong = Vec::new();
    for (predicate, expect_pushed) in cases {
        e.sent();
        let remote = e
            .try_run(&format!(
                "SELECT id FROM compare WHERE {predicate} ORDER BY id"
            ))
            .await;
        let was_pushed = e.sent().iter().any(|sql| sql.contains(" WHERE "));
        let here = e
            .try_run(&format!(
                "SELECT id FROM compare WHERE CASE WHEN {predicate} THEN 1 ELSE 0 END = 1 \
                 ORDER BY id"
            ))
            .await;
        assert!(!e.sent().iter().any(|sql| sql.contains(" WHERE ")));
        if remote != here || remote.is_err() || was_pushed != expect_pushed {
            wrong.push(format!(
                "{predicate}: pushed {was_pushed}, ClickHouse {remote:?}, Arneb {here:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn projection_limit_and_joins_reach_the_server() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "pushdown", "arneb").await;
    assert_eq!(e.run("SELECT label FROM keyed LIMIT 3").await.len(), 3);
    assert!(e.sent()[0].starts_with("SELECT `label` FROM `arneb_test`.`keyed`"));
    let table = e.table("keyed").await;
    let source = e
        .catalog
        .connector_factory()
        .create_data_source(
            &TableReference::table("keyed"),
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap();
    let limited = ScanContext::default().with_limit(5);
    for projection in [vec![0], vec![]] {
        let ctx = limited.clone().with_projection(projection.clone());
        let mut stream = source.scan(&ctx, 0).await.unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            assert_eq!(batch.num_columns(), projection.len());
            rows += batch.num_rows();
        }
        assert_eq!(rows, 5);
    }
    assert_eq!(
        e.sent(),
        [
            "SELECT `id` FROM `arneb_test`.`keyed` LIMIT 5",
            "SELECT 1 FROM `arneb_test`.`keyed` LIMIT 5"
        ]
    );
    // The view and an aggregate over it.
    assert_eq!(e.run("SELECT count(*) FROM keyed_view").await, ["28572"]);
    assert_eq!(e.sent(), ["SELECT count() FROM `arneb_test`.`keyed_view`"]);
    // The build side's keys filter the probe side.
    assert_eq!(
        e.run(
            "SELECT k.id, n.n_name FROM keyed k JOIN tpch.nation n ON k.id = n.n_nationkey \
             WHERE n.n_name IN ('PERU', 'CHINA') ORDER BY k.id"
        )
        .await,
        ["17|PERU", "18|CHINA"]
    );
    let sent = e.sent().join("\n");
    assert!(
        sent.contains("(`id` IN (17, 18))") || sent.contains("(`id` IN (18, 17))"),
        "{sent}"
    );
    assert_eq!(
        e.run("SELECT grp, count(*), sum(amount) FROM keyed WHERE grp < 2 GROUP BY grp ORDER BY 1")
            .await
            .len(),
        2
    );
    // Unmerged rows are returned, as by ClickHouse itself.
    assert_eq!(
        e.run("SELECT v FROM replacing ORDER BY v").await,
        ["10", "11"]
    );
}

/// Every aggregate must give the same rows with the switch on and off, and
/// only the exact ones may run in ClickHouse.
#[tokio::test]
async fn pushed_aggregates_agree_with_arneb() {
    let url = require_clickhouse!();
    let mut off = config(&url, "arneb");
    off.aggregation_pushdown_enabled = false;
    let off = Engine::with("agg_off", off).await;
    let on = Engine::new(&url, "agg_on", "arneb").await;
    let taipei = Engine::new(&url, "agg_taipei", "arneb_taipei").await;

    let pushed = [
        "SELECT count(*), count(i), count(f), count(fs), count(1) FROM compare",
        "SELECT sum(i), sum(u), sum(m), avg(i), min(i), max(i), min(u), max(u) FROM compare",
        "SELECT min(m), max(m), min(w), max(w), sum(w) FROM compare",
        "SELECT min(s), max(s), min(l), max(l), min(d), max(d) FROM compare",
        "SELECT min(t), max(t), min(t3), max(t3), min(tz), max(tz) FROM compare",
        "SELECT bool_and(b), bool_or(b) FROM compare",
        "SELECT sum(c_i8), sum(c_u8), sum(c_i16), sum(c_u16), sum(c_i32), sum(c_u32), \
         sum(c_i64), sum(c_u64), sum(c_dec), sum(c_dec38), sum(c_sum) FROM all_types",
        "SELECT avg(c_i8), avg(c_u8), avg(c_i16), avg(c_u16), avg(c_i32) FROM all_types",
        // No row, and no value.
        "SELECT count(*), sum(id), min(label), max(amount), avg(grp), sum(amount) FROM keyed \
         WHERE id = 0",
        "SELECT count(i), sum(i), avg(i), min(s), max(d), bool_and(b), min(l) FROM compare \
         WHERE id = 4",
        "SELECT grp, count(*) FROM keyed WHERE id = 0 GROUP BY grp",
        // Every kind of key, NULL included.
        "SELECT i, u, m, w, count(*) FROM compare GROUP BY i, u, m, w",
        "SELECT s, l, fs, b, count(*) FROM compare GROUP BY s, l, fs, b",
        "SELECT d, t, t3, tz, min(id) FROM compare GROUP BY d, t, t3, tz",
        "SELECT c_enum, c_uuid, c_ipv4, c_ipv6, c_dt64_9, c_fixed, c_low, count(*) \
         FROM all_types GROUP BY c_enum, c_uuid, c_ipv4, c_ipv6, c_dt64_9, c_fixed, c_low",
        "SELECT DISTINCT b FROM compare",
        "SELECT count(DISTINCT grp) FROM keyed",
        "SELECT grp, count(*), sum(amount), avg(grp), min(label), max(id), sum(id) FROM keyed \
         WHERE id BETWEEN 1000 AND 150000 AND label LIKE 'label-1%' GROUP BY grp",
        "SELECT grp, sum(amount) FROM keyed GROUP BY grp HAVING sum(amount) > 1000",
        "SELECT label, count(*) FROM keyed_view GROUP BY label",
        "SELECT v, count(*) FROM replacing GROUP BY v",
    ];
    let local = [
        "SELECT sum(f), min(f), max(f), avg(f) FROM compare WHERE id = 1",
        "SELECT f, count(*) FROM compare GROUP BY f",
        "SELECT count(*) FROM compare WHERE f > 1",
        "SELECT avg(m) FROM compare",
        "SELECT avg(c_i64) FROM all_types",
        "SELECT min(c_enum), max(c_uuid) FROM all_types",
        "SELECT min(fs) FROM compare",
        "SELECT min(m) FROM compare WHERE upper(s) = 'ABC'",
        "SELECT max(c_dt64_9) FROM all_types",
        "SELECT sum(id + 1) FROM keyed",
        "SELECT count(DISTINCT i), count(*) FROM compare",
    ];
    let mut wrong = Vec::new();
    for (sql, expect) in pushed
        .iter()
        .map(|q| (*q, true))
        .chain(local.iter().map(|q| (*q, false)))
    {
        for e in [&on, &off] {
            e.sent();
        }
        let sorted = |rows: Result<Vec<String>, String>| {
            rows.map(|mut rows| {
                rows.sort();
                rows
            })
        };
        let there = sorted(on.try_run(sql).await);
        let here = sorted(off.try_run(sql).await);
        let aggregate = |sent: &[String]| {
            sent.iter()
                .any(|s| s.contains("count(") || s.contains("OrNull(") || s.contains("GROUP BY"))
        };
        let sent = on.sent();
        assert!(!aggregate(&off.sent()), "{sql}: switched off");
        if there != here || there.is_err() || aggregate(&sent) != expect {
            wrong.push(format!(
                "{sql}\n  sent {sent:?}\n  ClickHouse {there:?}\n  Arneb      {here:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // Wall clocks: grouped by what is shown, compared in Arneb.
    let sql = "SELECT c_datetime, count(*) FROM all_types WHERE id = 1 GROUP BY c_datetime";
    assert_eq!(taipei.run(sql).await, ["2001-02-03T12:05:06|1"]);
    assert!(taipei.sent()[0].contains("GROUP BY fromUTCTimestamp("));
    let sql = "SELECT max(c_datetime) FROM all_types WHERE id = 1";
    assert_eq!(taipei.run(sql).await, ["2001-02-03T12:05:06"]);
    assert!(!taipei.sent()[0].contains("OrNull("));
}

/// Every `ORDER BY ... LIMIT` must give the same rows with the switch on and
/// off.
#[tokio::test]
async fn pushed_topn_agrees_with_arneb() {
    let url = require_clickhouse!();
    let mut off = config(&url, "arneb");
    off.topn_pushdown_enabled = false;
    let off = Engine::with("topn_off", off).await;
    let on = Engine::new(&url, "topn_on", "arneb").await;
    let mut taipei_off = config(&url, "arneb_taipei");
    taipei_off.topn_pushdown_enabled = false;
    let taipei_off = Engine::with("topn_taipei_off", taipei_off).await;
    let taipei = Engine::new(&url, "topn_taipei", "arneb_taipei").await;

    const ORDERS: [&str; 4] = [
        "ASC NULLS FIRST",
        "ASC NULLS LAST",
        "DESC NULLS FIRST",
        "DESC NULLS LAST",
    ];
    let mut pushed = Vec::new();
    let mut zones = Vec::new();
    // Every column of every type, each NULL position, and a tie broken by id.
    for (table, limits) in [("compare", [2, 4].as_slice()), ("all_types", &[2])] {
        for column in on.table(table).await.schema() {
            for order in ORDERS {
                for limit in limits {
                    let sql = format!(
                        "SELECT id, {c} FROM {table} ORDER BY {c} {order}, id LIMIT {limit}",
                        c = column.name
                    );
                    if matches!(column.data_type, DataType::Timestamp { .. }) {
                        zones.push(sql.clone());
                    }
                    pushed.push(sql);
                }
            }
        }
    }
    for column in ["f", "f32", "s"] {
        for order in ORDERS {
            for limit in [10, 40_010, 130_000] {
                pushed.push(format!(
                    "SELECT id, {column} FROM ties ORDER BY {column} {order}, id DESC LIMIT {limit}"
                ));
            }
        }
    }
    pushed.extend(
        [
            "SELECT id FROM keyed ORDER BY id DESC LIMIT 3",
            "SELECT label FROM keyed ORDER BY amount DESC, id LIMIT 3",
            "SELECT amount AS a, id FROM keyed ORDER BY a, id LIMIT 3",
            "SELECT * FROM keyed WHERE grp = 3 AND label LIKE 'label-1%' ORDER BY id LIMIT 5",
            "SELECT * FROM keyed WHERE id = 0 ORDER BY id LIMIT 5",
            "SELECT * FROM compare ORDER BY s, l DESC, id LIMIT 100",
            // The five first rows are sorted, and two skipped here.
            "SELECT id FROM keyed ORDER BY id LIMIT 3 OFFSET 2",
        ]
        .map(String::from),
    );
    let local = [
        "SELECT id FROM keyed ORDER BY id % 10, id LIMIT 3",
        "SELECT id FROM keyed WHERE abs(grp) = 1 ORDER BY id LIMIT 3",
        // Nothing is asked of ClickHouse.
        "SELECT id FROM keyed ORDER BY id LIMIT 0",
        "SELECT grp, count(*) AS n FROM keyed GROUP BY grp ORDER BY n DESC, grp LIMIT 2",
    ];

    let mut wrong = Vec::new();
    let cases = pushed
        .iter()
        .map(|sql| (&on, &off, sql.as_str(), true))
        .chain(
            zones
                .iter()
                .map(|sql| (&taipei, &taipei_off, sql.as_str(), true)),
        )
        .chain(local.iter().map(|sql| (&on, &off, *sql, false)));
    for (on, off, sql, expect) in cases {
        on.sent();
        off.sent();
        let there = on.try_run(sql).await;
        let here = off.try_run(sql).await;
        let ordered = |sent: &[String]| sent.iter().any(|s| s.contains(" ORDER BY "));
        let sent = on.sent();
        assert!(!ordered(&off.sent()), "{sql}: switched off");
        if there != here || there.is_err() || ordered(&sent) != expect {
            let first = |rows: Result<Vec<String>, String>| {
                rows.map(|rows| rows.into_iter().take(10).collect::<Vec<_>>())
            };
            wrong.push(format!(
                "{sql}\n  sent {sent:?}\n  ClickHouse {:?}\n  Arneb      {:?}",
                first(there),
                first(here)
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_long_or_deep_filter_runs_in_arneb() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "long", "arneb").await;
    let keys: Vec<String> = (1..=30_000).map(|k| (k * 2).to_string()).collect();
    let sql = format!(
        "SELECT count(*) FROM keyed WHERE id IN ({})",
        keys.join(", ")
    );
    assert_eq!(e.run(&sql).await, ["30000"]);
    let terms: Vec<String> = (1..=1_200).map(|k| format!("id = {k}")).collect();
    let sql = format!("SELECT count(*) FROM keyed WHERE {}", terms.join(" OR "));
    assert_eq!(e.run(&sql).await, ["1200"]);
}

#[tokio::test]
async fn text_that_is_not_utf8_is_an_error() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "utf8", "arneb").await;
    let error = e.try_run("SELECT s FROM not_utf8").await.unwrap_err();
    assert!(
        error.contains("column 's'") && error.contains("UTF-8"),
        "{error}"
    );
    assert_eq!(e.run("SELECT s FROM not_utf8 WHERE id = 1").await, ["text"]);
}

/// The server has already sent rows, and `200 OK`, when the query fails.
#[tokio::test]
async fn a_query_that_fails_halfway_is_an_error() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "halfway", "arneb").await;
    let error = e.try_run("SELECT sum(n), sum(t) FROM breaks").await;
    let error = error.unwrap_err();
    assert!(error.contains("broken on purpose"), "{error}");
    assert!(error.contains("Code: 395"), "{error}");
}

#[tokio::test]
async fn profiles() {
    let url = require_clickhouse!();
    let e = Engine::new(&url, "ro", "arneb_ro").await;
    assert_eq!(e.run("SELECT count(*) FROM keyed").await, ["200000"]);
    // `limit = 10` in the profile would cut the result without an error.
    let e = Engine::new(&url, "partial", "arneb_partial").await;
    assert_eq!(e.run("SELECT count(*) FROM keyed").await, ["200000"]);

    // Sorting more rows than the profile allows is an error, not the first
    // of what was sorted.
    let e = Engine::new(&url, "sort", "arneb_sort").await;
    let error = e.try_run("SELECT id FROM keyed ORDER BY amount LIMIT 5000");
    let error = error.await.unwrap_err();
    assert!(error.contains("TOO_MANY_ROWS"), "{error}");

    let error = ClickhouseCatalog::connect("locked", config(&url, "arneb_locked"))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("readonly = 1"), "{error}");
    let mut wrong = config(&url, "arneb");
    wrong.password = Some("not-the-password".into());
    let error = ClickhouseCatalog::connect("wrong", wrong)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("Code: 516"), "{error}");
    assert!(!error.contains("not-the-password"), "{error}");
}

/// How many queries on `view` the server is running.
async fn running(url: &str, view: &str) -> usize {
    let sql = format!(
        "SELECT count() FROM system.processes WHERE query LIKE '%{view}%' \
         AND query NOT LIKE '%system.processes%'"
    );
    let text = reqwest::Client::new()
        .post(url)
        .header("X-ClickHouse-User", "arneb")
        .header("X-ClickHouse-Key", "arneb")
        .body(sql)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    text.trim().parse().unwrap()
}

async fn until(url: &str, view: &str, count: usize) {
    let start = Instant::now();
    while running(url, view).await != count {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "still not {count} queries on {view}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn a_dropped_scan_stops_the_query_and_frees_its_connection() {
    let url = require_clickhouse!();
    let mut one = config(&url, "arneb");
    one.max_connections = 1;
    one.pool_wait_timeout_secs = 1;
    let catalog = ClickhouseCatalog::connect("cancel", one).await.unwrap();
    let schema = catalog.schema("arneb_test").await.unwrap();
    let table = schema.table("endless").await.unwrap();
    let source = catalog
        .connector_factory()
        .create_data_source(
            &TableReference::table("endless"),
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap();
    let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
    let scan = tokio::spawn(async move { stream.next().await.is_some() });
    until(&url, "endless", 1).await;
    // The only connection is busy: others wait, then fail.
    let error = schema.try_table_names().await.unwrap_err().to_string();
    assert!(error.contains("pool_wait_timeout_secs"), "{error}");
    scan.abort();
    until(&url, "endless", 0).await;
    assert!(!schema.try_table_names().await.unwrap().is_empty());
}
