//! Join pushdown end to end, against the `docker/postgres/init` fixture.
//!
//! Each query runs through the whole engine twice, on a catalog with join
//! pushdown and on one without (`pg_off`), and must return the same rows. The pushed
//! run must show `remote join:` in `EXPLAIN` and send a `JOIN` to
//! PostgreSQL (read from the connector's `remote query` log event). Skipped
//! unless `ARNEB_TEST_POSTGRES_URL` is set:
//!
//! ```text
//! docker compose up -d postgres
//! ARNEB_TEST_POSTGRES_URL=postgresql://arneb:arneb@127.0.0.1:5433/arneb \
//!   cargo test -p arneb-postgresql --test join_pushdown
//! ```

use std::sync::{Arc, Mutex, OnceLock};

use arneb_catalog::CatalogManager;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::ConnectorRegistry;
use arneb_postgresql::{PostgresCatalog, PostgresConfig};
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

/// `sql` of every `arneb::rdbms` event, in order.
fn remote_sql() -> &'static Mutex<Vec<String>> {
    static LOG: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    static INSTALLED: OnceLock<()> = OnceLock::new();
    let log = LOG.get_or_init(|| Mutex::new(Vec::new()));
    INSTALLED.get_or_init(|| {
        struct Capture;
        struct SqlField(Option<String>);
        impl Visit for SqlField {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "sql" {
                    self.0 = Some(format!("{value:?}"));
                }
            }
        }
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() != "arneb::rdbms" {
                    return;
                }
                let mut sql = SqlField(None);
                event.record(&mut sql);
                if let Some(sql) = sql.0 {
                    remote_sql().lock().unwrap().push(sql);
                }
            }
        }
        let subscriber = tracing_subscriber::registry().with(
            Capture.with_filter(
                tracing_subscriber::filter::Targets::new()
                    .with_target("arneb::rdbms", tracing::Level::DEBUG),
            ),
        );
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    log
}

/// The log is global: tests that read it run one at a time, so one test's
/// statements never land in another's slice.
fn serial() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// `pg_on` mounts the database with join pushdown, `off` without; both split
/// `arneb_test.keyed` into four key ranges.
async fn engine(url: &str) -> (CatalogManager, ConnectorRegistry) {
    let manager = CatalogManager::new("pg_on", "tpch");
    let registry = ConnectorRegistry::new();
    for (name, enabled) in [("pg_on", true), ("pg_off", false)] {
        let mut config = PostgresConfig::new(url);
        config.join_pushdown_enabled = enabled;
        config.split_min_rows = 50_000;
        config.max_splits = 4;
        let catalog = PostgresCatalog::connect(name, config).await.unwrap();
        registry.register(name, Arc::new(catalog.connector_factory()));
        manager.register_catalog(name, Arc::new(catalog));
    }
    (manager, registry)
}

async fn run(manager: &CatalogManager, registry: &ConnectorRegistry, sql: &str) -> Vec<String> {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let (_, batches) = arneb_engine::execute_query(sql, manager, registry, None, &pool)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows(&batches)
}

/// Run `sql` and return its rows and the remote statements it sent.
async fn run_logged(
    manager: &CatalogManager,
    registry: &ConnectorRegistry,
    sql: &str,
) -> (Vec<String>, Vec<String>) {
    let log = remote_sql();
    let start = log.lock().unwrap().len();
    let rows = run(manager, registry, sql).await;
    let sent = log.lock().unwrap()[start..].to_vec();
    (rows, sent)
}

async fn explain(manager: &CatalogManager, registry: &ConnectorRegistry, sql: &str) -> String {
    run(manager, registry, &format!("EXPLAIN {sql}"))
        .await
        .join("\n")
}

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for batch in batches {
        let formatters: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out.sort();
    out
}

/// (description, query with `{c}` for the catalog, expected remote join).
const QUERIES: &[(&str, &str, &str)] = &[
    (
        "inner join with a local char(n) filter",
        "SELECT n_name, r_name FROM {c}.tpch.nation JOIN {c}.tpch.region \
         ON n_regionkey = r_regionkey WHERE rtrim(r_name) = 'ASIA' AND n_nationkey > 3",
        "INNER JOIN \"tpch\".\"region\" AS \"t1\" ON \"t0\".\"n_regionkey\" = \"t1\".\"r_regionkey\"",
    ),
    (
        "three-table chain with a lifted residual",
        "SELECT n1.n_name, n2.n_name, r_regionkey FROM {c}.tpch.nation n1 \
         JOIN {c}.tpch.region ON n1.n_regionkey = r_regionkey \
         JOIN {c}.tpch.nation n2 ON n2.n_regionkey = r_regionkey AND n1.n_nationkey < n2.n_nationkey",
        "AS \"t2\" ON",
    ),
    (
        "left join with unmatched rows",
        "SELECT n_nationkey, r_name FROM {c}.tpch.nation \
         LEFT JOIN {c}.tpch.region ON n_nationkey = r_regionkey",
        "LEFT JOIN \"tpch\".\"region\"",
    ),
    (
        "split table joined with a materialized view",
        "SELECT count(*), sum(amount) FROM {c}.arneb_test.keyed k \
         JOIN {c}.arneb_test.keyed_mv m ON k.grp = m.grp WHERE m.n > 0",
        "INNER JOIN \"arneb_test\".\"keyed_mv\"",
    ),
    (
        "aggregate over a pushed join",
        "SELECT r_regionkey, count(*) AS nations FROM {c}.tpch.nation \
         JOIN {c}.tpch.region ON n_regionkey = r_regionkey GROUP BY r_regionkey",
        "GROUP BY",
    ),
    (
        "same column names on both sides",
        "SELECT k.id, k.grp, v.id, v.grp FROM {c}.arneb_test.keyed k \
         JOIN {c}.arneb_test.keyed_view v ON k.id = v.id WHERE k.id < 100",
        "INNER JOIN \"arneb_test\".\"keyed_view\"",
    ),
    (
        "numeric(p, s) key",
        "SELECT a.id, b.id FROM {c}.arneb_test.all_types a \
         JOIN {c}.arneb_test.all_types b ON a.c_dec = b.c_dec",
        "INNER JOIN \"arneb_test\".\"all_types\"",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushed_joins_match_arneb_joins() {
    let Ok(url) = std::env::var("ARNEB_TEST_POSTGRES_URL") else {
        eprintln!("ARNEB_TEST_POSTGRES_URL not set; skipping");
        return;
    };
    let _serial = serial().lock().await;
    let (manager, registry) = engine(&url).await;
    for (what, sql, expected_sql) in QUERIES {
        let on = sql.replace("{c}", "pg_on");
        let off = sql.replace("{c}", "pg_off");
        let (pushed, sent) = run_logged(&manager, &registry, &on).await;
        let (local, sent_local) = run_logged(&manager, &registry, &off).await;
        assert!(!local.is_empty(), "{what}: no rows");
        assert_eq!(pushed, local, "{what}");
        assert!(
            sent.iter()
                .any(|s| s.contains(" JOIN ") && s.contains(expected_sql)),
            "{what}: {sent:#?}"
        );
        assert!(
            !sent_local.iter().any(|s| s.contains(" JOIN ")),
            "{what}: {sent_local:#?}"
        );
        assert!(
            explain(&manager, &registry, &on)
                .await
                .contains("remote join:"),
            "{what}"
        );
        assert!(
            !explain(&manager, &registry, &off)
                .await
                .contains("remote join:"),
            "{what}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_shows_the_pushed_join_and_refusals_stay_local() {
    let Ok(url) = std::env::var("ARNEB_TEST_POSTGRES_URL") else {
        eprintln!("ARNEB_TEST_POSTGRES_URL not set; skipping");
        return;
    };
    let _serial = serial().lock().await;
    let (manager, registry) = engine(&url).await;
    let text = explain(
        &manager,
        &registry,
        "SELECT n_name, r_name FROM pg_on.tpch.nation \
         JOIN pg_on.tpch.region ON n_regionkey = r_regionkey",
    )
    .await;
    assert!(
        text.contains(
            "remote join: tpch.nation t0 INNER JOIN tpch.region t1 ON t0.n_regionkey = t1.r_regionkey"
        ),
        "{text}"
    );
    assert!(!text.contains("Join:"), "{text}");

    // char(n) keys are not pushed; neither is a join with a second equality
    // that cannot join remotely (float8), nor an unconstrained numeric key,
    // nor a join across catalogs.
    for sql in [
        "SELECT a.id FROM pg_on.arneb_test.all_types a JOIN pg_on.arneb_test.all_types b \
         ON a.c_num = b.c_num",
        "SELECT n_name FROM pg_on.tpch.nation n JOIN pg_on.tpch.region r ON n.n_name = r.r_name",
        "SELECT a.id FROM pg_on.arneb_test.all_types a JOIN pg_on.arneb_test.all_types b \
         ON a.id = b.id AND a.c_float8 = b.c_float8",
        "SELECT n_name FROM pg_on.tpch.nation JOIN pg_off.tpch.region ON n_regionkey = r_regionkey",
    ] {
        let text = explain(&manager, &registry, sql).await;
        assert!(!text.contains("remote join"), "{text}");
        let (_, sent) = run_logged(&manager, &registry, sql).await;
        assert!(!sent.iter().any(|s| s.contains(" JOIN ")), "{sent:#?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn left_join_over_several_splits_matches_arneb() {
    let Ok(url) = std::env::var("ARNEB_TEST_POSTGRES_URL") else {
        eprintln!("ARNEB_TEST_POSTGRES_URL not set; skipping");
        return;
    };
    let _serial = serial().lock().await;
    let (manager, registry) = engine(&url).await;
    // `keyed` (four splits) keeps every row; only its grp = 0 rows find a
    // match in `keyed_view`, the rest come back with NULLs. The split
    // follows `keyed`, the side the LEFT JOIN never fills with NULL, so each
    // left row is read by exactly one split.
    // (A filter on the join key would be inferred onto `keyed_view` too, and
    // a LEFT JOIN with a filter on its right input is not pushed.)
    let sql = "SELECT k.id, k.grp, v.id, v.grp FROM {c}.arneb_test.keyed k \
               LEFT JOIN {c}.arneb_test.keyed_view v ON k.id = v.id \
               WHERE k.grp <> 3";
    let (pushed, sent) = run_logged(&manager, &registry, &sql.replace("{c}", "pg_on")).await;
    let (local, _) = run_logged(&manager, &registry, &sql.replace("{c}", "pg_off")).await;
    // grp = id % 7: ids 1..=200000 without the 28572 with grp 3.
    assert_eq!(pushed.len(), 200_000 - 28_572);
    assert_eq!(pushed, local);
    assert!(pushed.iter().any(|r| r.ends_with("|NULL|NULL")));
    assert!(pushed.iter().any(|r| !r.ends_with("|NULL|NULL")));
    let joins: Vec<_> = sent
        .iter()
        .filter(|s| s.contains("LEFT JOIN \"arneb_test\".\"keyed_view\""))
        .collect();
    assert!(
        joins.len() > 1,
        "expected one statement per split: {sent:#?}"
    );
}
