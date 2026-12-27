//! Join pushdown against a real MySQL. Skipped unless `ARNEB_TEST_MYSQL_URL`
//! is set.
//!
//! Every query runs through the engine twice: on a catalog with join
//! pushdown (`<name>_on`) and on one without (`<name>_off`; its other
//! pushdowns stay on). The rows must be identical, and the connector's
//! `arneb::rdbms` debug events show which run sent a `JOIN` to MySQL.
//!
//! `fixture_joins_match_local_joins` uses the `docker/mysql/init` fixture.
//! `tpch_mixed_dims_match_local_joins` uses the SF1 TPC-H dimension tables
//! the mixed-mysql benchmark layout loads (`tpch_mixed`, `utf8mb4_0900_bin`
//! text, and its `utf8mb4_0900_ai_ci` copy `tpch_mixed_ci`) and skips each
//! schema that is missing.

use std::sync::{Arc, Mutex, OnceLock};

use arneb_catalog::CatalogManager;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::ConnectorRegistry;
use arneb_mysql::{MysqlCatalog, MysqlConfig};
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use mysql_async::prelude::Queryable;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

fn url() -> Option<String> {
    std::env::var("ARNEB_TEST_MYSQL_URL").ok()
}

macro_rules! require_mysql {
    () => {
        match url() {
            Some(u) => u,
            None => {
                eprintln!("ARNEB_TEST_MYSQL_URL not set; skipping");
                return;
            }
        }
    };
}

fn config(url: &str) -> MysqlConfig {
    let opts = mysql_async::Opts::from_url(url).expect("ARNEB_TEST_MYSQL_URL");
    let mut config = MysqlConfig::new(format!(
        "mysql://{}:{}/{}",
        opts.ip_or_hostname(),
        opts.tcp_port(),
        opts.db_name().unwrap_or_default()
    ));
    config.user = opts.user().map(String::from);
    config.password = opts.pass().map(String::from);
    config
}

/// One captured `arneb::rdbms` event.
#[derive(Debug, Clone, Default)]
struct RemoteEvent {
    message: String,
    catalog: String,
    sql: String,
}

impl Visit for RemoteEvent {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let text = format!("{value:?}");
        match field.name() {
            "message" => self.message = text,
            "catalog" => self.catalog = text,
            "sql" => self.sql = text,
            _ => {}
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_debug(field, &format_args!("{value}"));
    }
}

fn events() -> &'static Mutex<Vec<RemoteEvent>> {
    static EVENTS: OnceLock<Mutex<Vec<RemoteEvent>>> = OnceLock::new();
    EVENTS.get_or_init(|| {
        struct Capture;
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() == "arneb::rdbms" {
                    let mut e = RemoteEvent::default();
                    event.record(&mut e);
                    events().lock().unwrap().push(e);
                }
            }
        }
        let _ =
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Capture));
        Mutex::new(Vec::new())
    })
}

/// The SQL `catalog` sent since the last call (drained).
fn take_sql(catalog: &str) -> Vec<String> {
    let mut all = events().lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|e| e.catalog == catalog);
    *all = rest;
    mine.into_iter().map(|e| e.sql).collect()
}

struct Engines {
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
    on: String,
    off: String,
}

/// `<name>_on` with join pushdown, `<name>_off` without. Both split
/// `arneb_test.keyed` into four key ranges.
async fn engines(url: &str, name: &str) -> Engines {
    events();
    let catalogs = CatalogManager::new("memory", "default");
    let connectors = ConnectorRegistry::new();
    let on = format!("{name}_on");
    let off = format!("{name}_off");
    for (catalog, enabled) in [(&on, true), (&off, false)] {
        let mut c = config(url);
        c.join_pushdown_enabled = enabled;
        c.split_min_rows = 50_000;
        c.max_splits = 4;
        let cat = MysqlCatalog::connect(catalog, c).await.unwrap();
        connectors.register(catalog.clone(), Arc::new(cat.connector_factory()));
        catalogs.register_catalog(catalog.clone(), Arc::new(cat));
    }
    Engines {
        catalogs,
        connectors,
        on,
        off,
    }
}

fn render(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for batch in batches {
        // The formatter cannot name time zones; every zoned column is UTC.
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| match c.data_type() {
                arrow::datatypes::DataType::Timestamp(unit, Some(_)) => {
                    arrow::compute::cast(c, &arrow::datatypes::DataType::Timestamp(*unit, None))
                        .unwrap()
                }
                _ => c.clone(),
            })
            .collect();
        let formatters: Vec<_> = columns
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join(" | "),
            );
        }
    }
    out.sort();
    out
}

fn sends_join(sql: &[String]) -> bool {
    sql.iter().any(|s| s.contains(" JOIN "))
}

impl Engines {
    async fn run(&self, catalog: &str, sql: &str) -> Vec<String> {
        let sql = sql.replace("{c}", catalog);
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let (_, batches) =
            arneb_engine::execute_query(&sql, &self.catalogs, &self.connectors, None, &pool)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        render(&batches)
    }

    async fn explain(&self, catalog: &str, sql: &str) -> String {
        self.run(catalog, &format!("EXPLAIN {sql}"))
            .await
            .join("\n")
    }

    /// Runs `sql` (`{c}` names the catalog) with join pushdown on and off,
    /// asserts equal, non-empty results and that the disabled catalog sent
    /// no `JOIN`, and returns the statements the enabled one sent.
    async fn check(&self, sql: &str) -> Vec<String> {
        let on = self.run(&self.on, sql).await;
        let off = self.run(&self.off, sql).await;
        assert!(!on.is_empty(), "{sql}: no rows");
        assert_eq!(on, off, "{sql}");
        let off_sql = take_sql(&self.off);
        assert!(!sends_join(&off_sql), "{sql}: {off_sql:#?}");
        assert!(
            !self.explain(&self.off, sql).await.contains("remote join:"),
            "{sql}"
        );
        take_sql(&self.off);
        take_sql(&self.on)
    }

    /// [`check`](Self::check), and the enabled catalog must have sent a
    /// `JOIN` containing `expected` and shown it in `EXPLAIN`.
    async fn pushed(&self, sql: &str, expected: &str) {
        let sent = self.check(sql).await;
        assert!(
            sent.iter()
                .any(|s| s.contains(" JOIN ") && s.contains(expected)),
            "{sql}: {sent:#?}"
        );
        let text = self.explain(&self.on, sql).await;
        assert!(text.contains("remote join:"), "{sql}: {text}");
        take_sql(&self.on);
    }

    /// [`check`](Self::check), and the join must stay in Arneb.
    async fn local(&self, sql: &str) {
        let sent = self.check(sql).await;
        assert!(!sends_join(&sent), "{sql}: {sent:#?}");
        let text = self.explain(&self.on, sql).await;
        assert!(!text.contains("remote join"), "{sql}: {text}");
        take_sql(&self.on);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixture_joins_match_local_joins() {
    let url = require_mysql!();
    let e = engines(&url, "fx").await;
    for (sql, expected) in [
        (
            // The char(n) filter stays local above the pushed join.
            "SELECT n_name, r_name FROM {c}.tpch.nation JOIN {c}.tpch.region \
             ON n_regionkey = r_regionkey WHERE rtrim(r_name) = 'ASIA' AND n_nationkey > 3",
            "FROM `tpch`.`nation` AS `t0` INNER JOIN `tpch`.`region` AS `t1` \
             ON `t0`.`n_regionkey` = `t1`.`r_regionkey`",
        ),
        (
            // Three tables, the second ON's inequality lifted as a filter.
            "SELECT n1.n_name, n2.n_name, r_regionkey FROM {c}.tpch.nation n1 \
             JOIN {c}.tpch.region ON n1.n_regionkey = r_regionkey \
             JOIN {c}.tpch.nation n2 ON n2.n_regionkey = r_regionkey \
             AND n1.n_nationkey < n2.n_nationkey",
            "AS `t2` ON",
        ),
        (
            // Unmatched rows come back NULL-filled.
            "SELECT n_nationkey, r_name FROM {c}.tpch.nation \
             LEFT JOIN {c}.tpch.region ON n_nationkey = r_regionkey",
            "LEFT JOIN `tpch`.`region`",
        ),
        (
            // Split table (four key ranges) joined with a view; equal
            // column names on both sides; aggregate over the pushed join.
            "SELECT count(*), sum(amount) FROM {c}.arneb_test.keyed k \
             JOIN {c}.arneb_test.keyed_view v ON k.id = v.id WHERE k.grp = 0",
            "INNER JOIN `arneb_test`.`keyed_view`",
        ),
        (
            "SELECT k.id, k.grp, v.id, v.grp FROM {c}.arneb_test.keyed k \
             JOIN {c}.arneb_test.keyed_view v ON k.id = v.id WHERE k.id < 100",
            "INNER JOIN `arneb_test`.`keyed_view`",
        ),
        (
            // Grouped aggregate over a pushed join runs in MySQL.
            "SELECT r_regionkey, count(*) AS nations FROM {c}.tpch.nation \
             JOIN {c}.tpch.region ON n_regionkey = r_regionkey GROUP BY r_regionkey",
            "GROUP BY",
        ),
        (
            // NO PAD binary text keys are exact.
            "SELECT a.id, b.id FROM {c}.arneb_test.collations a \
             JOIN {c}.arneb_test.collations b ON a.exact = b.exact",
            "ON `t0`.`exact` = `t1`.`exact`",
        ),
        (
            // Integer, date and decimal keys. (Arneb's own hash join cannot
            // yet key on tinyint, smallint or timestamp columns, so those
            // have no local result to compare with; `join_key_column`'s unit
            // test covers them.)
            "SELECT a.id, b.id FROM {c}.arneb_test.agg a JOIN {c}.arneb_test.agg b \
             ON a.d = b.d AND a.amount = b.amount AND a.grp = b.grp",
            "`t0`.`amount` = `t1`.`amount`",
        ),
    ] {
        e.pushed(sql, expected).await;
    }

    for sql in [
        // 'abc', 'ABC', 'abc ' and 'àbc' match under ai_ci; 'abc' and
        // 'abc ' under PAD SPACE utf8mb4_bin; Arneb matches none of them.
        "SELECT a.id, b.id FROM {c}.arneb_test.collations a \
         JOIN {c}.arneb_test.collations b ON a.ci = b.ci",
        "SELECT a.id, b.id FROM {c}.arneb_test.collations a \
         JOIN {c}.arneb_test.collations b ON a.padbin = b.padbin",
        // char(n) and double keys.
        "SELECT a.n_nationkey, b.n_nationkey FROM {c}.tpch.nation a \
         JOIN {c}.tpch.nation b ON a.n_name = b.n_name",
        "SELECT a.id FROM {c}.arneb_test.agg a JOIN {c}.arneb_test.agg b ON a.dbl = b.dbl",
        // An exact key beside a double one: pushing `id` alone would ship
        // rows the second equality drops.
        "SELECT a.id FROM {c}.arneb_test.agg a JOIN {c}.arneb_test.agg b \
         ON a.grp = b.grp AND a.dbl = b.dbl",
        // Exact collation, but longer than the server's sort key.
        "SELECT a.id, b.id FROM {c}.arneb_test.long_strings a \
         JOIN {c}.arneb_test.long_strings b ON a.t = b.t",
        // Non-equi only.
        "SELECT count(*) FROM {c}.tpch.nation JOIN {c}.tpch.region ON n_regionkey < r_regionkey",
    ] {
        e.local(sql).await;
    }

    // Neither a timestamp key nor a join across catalogs is pushed.
    for sql in [
        format!(
            "SELECT a.id FROM {0}.arneb_test.agg a JOIN {0}.arneb_test.agg b ON a.ts = b.ts",
            e.on
        ),
        format!(
            "SELECT n_name FROM {}.tpch.nation JOIN {}.tpch.region ON n_regionkey = r_regionkey",
            e.on, e.off
        ),
    ] {
        let text = e.explain(&e.on, &sql).await;
        assert!(!text.contains("remote join"), "{text}");
    }
}

async fn has_schema(url: &str, schema: &str) -> bool {
    let mut conn = mysql_async::Conn::new(mysql_async::Opts::from_url(url).unwrap())
        .await
        .unwrap();
    let found: Option<String> = conn
        .exec_first(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = ?",
            (schema,),
        )
        .await
        .unwrap();
    conn.disconnect().await.unwrap();
    found.is_some()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tpch_mixed_dims_match_local_joins() {
    let url = require_mysql!();
    let e = engines(&url, "mixed").await;
    for (schema, exact_text) in [("tpch_mixed", true), ("tpch_mixed_ci", false)] {
        if !has_schema(&url, schema).await {
            eprintln!("{schema} not loaded; skipping it");
            continue;
        }
        let q = |sql: &str| sql.replace("{s}", schema);
        // Integer keys are pushed whatever the text collation.
        e.pushed(
            &q(
                "SELECT n_name, r_name FROM {c}.{s}.nation JOIN {c}.{s}.region \
                ON n_regionkey = r_regionkey",
            ),
            "INNER JOIN",
        )
        .await;
        e.pushed(
            &q("SELECT s_suppkey, s_name, n_name FROM {c}.{s}.supplier \
                JOIN {c}.{s}.nation ON s_nationkey = n_nationkey \
                JOIN {c}.{s}.region ON n_regionkey = r_regionkey \
                WHERE r_name = 'EUROPE' AND s_suppkey < 2000"),
            "INNER JOIN",
        )
        .await;
        e.pushed(
            &q(
                "SELECT n_name, count(*), min(c_custkey) FROM {c}.{s}.customer \
                JOIN {c}.{s}.nation ON c_nationkey = n_nationkey GROUP BY n_name",
            ),
            "INNER JOIN",
        )
        .await;
        e.pushed(
            &q("SELECT n_name, r_name FROM {c}.{s}.nation \
                LEFT JOIN {c}.{s}.region ON n_nationkey = r_regionkey"),
            "LEFT JOIN",
        )
        .await;
        // Text keys only under the exact collation.
        let text_key = q("SELECT a.n_nationkey, b.n_nationkey FROM {c}.{s}.nation a \
                          JOIN {c}.{s}.nation b ON a.n_name = b.n_name");
        if exact_text {
            e.pushed(&text_key, "`t0`.`n_name` = `t1`.`n_name`").await;
        } else {
            e.local(&text_key).await;
        }
    }
}
