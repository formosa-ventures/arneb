//! The connector against the servers that speak MySQL's protocol: MariaDB,
//! StarRocks and Doris. Each is skipped unless its variable is set:
//!
//! ```text
//! docker compose up -d --wait mariadb
//! docker compose --profile starrocks up -d --wait starrocks && docker compose run --rm starrocks-seed
//! docker compose --profile doris up -d --wait doris && docker compose run --rm doris-seed
//! ARNEB_TEST_MARIADB_URL=mysql://arneb:arneb@127.0.0.1:3308 \
//! ARNEB_TEST_STARROCKS_URL=mysql://root@127.0.0.1:9130 \
//! ARNEB_TEST_DORIS_URL=mysql://root@127.0.0.1:9230 \
//!   cargo test -p arneb-mysql --test compat
//! ```
//!
//! What a server computes must equal what Arneb computes. Aggregates and
//! TopN run on a catalog that pushes them and on one that does not. A
//! filter runs once on the plain column, which is pushed, and once on
//! `COALESCE(col, col)`, which is not.

use std::sync::{Arc, Mutex, OnceLock};

use arneb_catalog::{CatalogManager, CatalogProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::ConnectorRegistry;
use arneb_mysql::{MysqlCatalog, MysqlConfig, Product};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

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

/// The statements sent for `catalog` since the last call.
fn take_events(catalog: &str) -> Vec<RemoteEvent> {
    let mut all = events().lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|e| e.catalog == catalog);
    *all = rest;
    mine.into_iter().filter(|e| !e.sql.is_empty()).collect()
}

struct Server {
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
    /// The catalog with every pushdown.
    on: String,
    /// The catalog with filter pushdown only.
    off: String,
    catalog: MysqlCatalog,
}

impl Server {
    /// The server `variable` names, or `None` to skip the test.
    async fn connect(variable: &str, product: Product, test: &str) -> Option<Self> {
        let Ok(url) = std::env::var(variable) else {
            eprintln!("{variable} not set; skipping");
            return None;
        };
        events();
        let opts = mysql_async::Opts::from_url(&url).expect(variable);
        let catalogs = CatalogManager::new("memory", "default");
        let connectors = ConnectorRegistry::new();
        let on = format!("{product}_{test}_on").to_lowercase();
        let off = format!("{product}_{test}_off").to_lowercase();
        let mut mounted = None;
        for (name, enabled) in [(&off, false), (&on, true)] {
            let mut config = MysqlConfig::new(format!(
                "mysql://{}:{}",
                opts.ip_or_hostname(),
                opts.tcp_port()
            ));
            config.user = opts.user().map(String::from);
            config.password = opts.pass().map(String::from);
            config.aggregation_pushdown_enabled = enabled;
            config.topn_pushdown_enabled = enabled;
            config.join_pushdown_enabled = enabled;
            config.split_min_rows = 50_000;
            config.max_splits = 4;
            let catalog = MysqlCatalog::connect(name, config).await.unwrap();
            assert_eq!(catalog.product(), product);
            connectors.register(name.clone(), Arc::new(catalog.connector_factory()));
            catalogs.register_catalog(name.clone(), Arc::new(catalog.clone()));
            mounted = Some(catalog);
        }
        Some(Self {
            catalogs,
            connectors,
            on,
            off,
            catalog: mounted?,
        })
    }

    async fn try_run(&self, catalog: &str, sql: &str) -> Result<Vec<String>, String> {
        let sql = sql.replace('$', &format!("{catalog}.arneb_test."));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let (_, batches) =
            arneb_engine::execute_query(&sql, &self.catalogs, &self.connectors, None, &pool)
                .await
                .map_err(|e| format!("{sql}: {e}"))?;
        let options = FormatOptions::default().with_null("NULL");
        let mut rows = Vec::new();
        for batch in &batches {
            let columns: Vec<_> = batch
                .columns()
                .iter()
                .map(|c| match c.data_type() {
                    // The formatter cannot name time zones; all are UTC.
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
                let values: Vec<_> = formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect();
                rows.push(values.join(" | "));
            }
        }
        Ok(rows)
    }

    async fn run(&self, catalog: &str, sql: &str) -> Vec<String> {
        self.try_run(catalog, sql).await.unwrap()
    }

    /// Runs `sql` with and without pushdown, asserts equal results, and
    /// returns whether the server ran `event` (`remote aggregate`, ...).
    async fn same(&self, sql: &str, event: &str) -> bool {
        let mut on = self.run(&self.on, sql).await;
        let mut off = self.run(&self.off, sql).await;
        if !sql.contains("ORDER BY") {
            on.sort();
            off.sort();
        }
        assert!(!on.is_empty(), "{sql}: no rows");
        assert_eq!(on, off, "{sql}");
        take_events(&self.off);
        take_events(&self.on)
            .iter()
            .any(|e| e.message == event || (event == "join" && e.sql.contains(" JOIN ")))
    }

    async fn check(&self, pushed: &[&str], local: &[&str], event: &str) {
        for sql in pushed {
            assert!(self.same(sql, event).await, "{sql}: not pushed");
        }
        for sql in local {
            assert!(!self.same(sql, event).await, "{sql}: pushed");
        }
    }

    /// Each filter names its columns in braces.
    async fn check_filters(&self, filters: &[&str]) {
        let columns = ["id", "grp", "tiny", "amount", "wide", "big", "d", "dt", "s"];
        for filter in filters {
            let (mut plain, mut wrapped) = (filter.to_string(), filter.to_string());
            for c in columns {
                plain = plain.replace(&format!("{{{c}}}"), c);
                wrapped = wrapped.replace(&format!("{{{c}}}"), &format!("COALESCE({c}, {c})"));
            }
            let sql = |filter: &str| format!("SELECT id FROM $agg WHERE {filter} ORDER BY id");
            let pushed = self.run(&self.off, &sql(&plain)).await;
            let sent = take_events(&self.off);
            assert!(
                sent.iter().all(|e| e.sql.contains(" WHERE ")),
                "{filter}: not pushed: {sent:?}"
            );
            let local = self.run(&self.off, &sql(&wrapped)).await;
            let sent = take_events(&self.off);
            assert!(
                sent.iter().all(|e| !e.sql.contains(" WHERE ")),
                "{filter}: pushed: {sent:?}"
            );
            assert_eq!(pushed, local, "{filter}");
        }
    }

    async fn check_shared(&self) {
        self.check_filters(FILTERS).await;
        self.check(AGGREGATES, AGGREGATES_LOCAL, "remote aggregate")
            .await;
        self.check(TOPN, TOPN_LOCAL, "remote TopN").await;
        self.check(JOINS, JOINS_LOCAL, "join").await;
        // Views, LIMIT, and a scan that needs no column.
        assert_eq!(
            self.run(&self.on, "SELECT id, s FROM $agg_view ORDER BY id")
                .await,
            ["1 | b", "2 | B", "11 | b"]
        );
        assert_eq!(
            self.run(&self.on, "SELECT s FROM $agg LIMIT 4").await.len(),
            4
        );
        assert_eq!(
            self.run(&self.off, "SELECT COUNT(*) FROM $agg").await,
            ["13"]
        );
        // CHAR values come without trailing spaces.
        assert_eq!(
            self.run(&self.on, "SELECT concat(c, '.') FROM $agg WHERE id = 3")
                .await,
            ["b."]
        );
        let schemas = self.catalog.schema_names().await;
        assert!(schemas.contains(&"arneb_test".to_string()));
        for hidden in [
            "information_schema",
            "mysql",
            "sys",
            "_statistics_",
            "__internal_schema",
        ] {
            assert!(!schemas.contains(&hidden.to_string()), "{schemas:?}");
        }
        arneb_catalog::conformance::check_name_resolution(&self.catalog)
            .await
            .unwrap();
    }

    async fn unsupported(&self, column: &str, named: &str) {
        let err = self
            .try_run(&self.on, &format!("SELECT {column} FROM $all_types"))
            .await
            .unwrap_err();
        assert!(err.contains("unsupported MySQL type"), "{err}");
        assert!(err.contains(named), "{err}");
    }
}

const FILTERS: &[&str] = &[
    // Integers, against integers and decimals.
    "{tiny} > 1",
    "{tiny} <> 1",
    "{tiny} >= -5 AND {tiny} < 4",
    "{grp} IN (1, 3)",
    "{grp} NOT IN (1, 3)",
    "{big} = 9223372036854775807",
    "{big} <= -9223372036854775807",
    "{big} IS NULL",
    "NOT ({grp} = 1 OR {tiny} = 2)",
    // Decimals, with more fractional digits in the literal than in the column.
    "{amount} = 3.33",
    "{amount} < 0",
    "{amount} > 3.325",
    "{amount} = 3.331",
    "{amount} BETWEEN -0.015 AND 1.505",
    "{amount} IN (1.5, 9.99)",
    "{wide} = 12345678901234567890.1234",
    "{wide} > 12345678901234567890.1233",
    // Dates and timestamps to the microsecond.
    "{d} = DATE '2024-01-01'",
    "{d} < DATE '2010-10-10'",
    "{d} <> DATE '1000-01-01'",
    "{dt} = TIMESTAMP '2023-12-31 23:59:59.999999'",
    "{dt} > TIMESTAMP '2024-01-01 10:00:00'",
    "{dt} >= TIMESTAMP '2024-01-01 10:00:00.000001'",
    "{dt} BETWEEN TIMESTAMP '1990-01-01 00:00:00' AND TIMESTAMP '2010-10-10 10:10:10'",
    "{dt} IN (TIMESTAMP '9999-12-31 23:59:59', TIMESTAMP '2021-01-01 00:00:00')",
    // Strings: case, accents, trailing spaces, empty, more than one byte.
    "{s} = 'b'",
    "{s} <> 'b'",
    "{s} = 'b '",
    "{s} = ''",
    "{s} = 'à'",
    "{s} IN ('a', 'B', '日本')",
    "{s} NOT IN ('a', 'b')",
    "{s} LIKE '_'",
    "{s} LIKE '__'",
    "{s} LIKE 'a_c'",
    "{s} LIKE 'b%'",
    "{s} NOT LIKE 'b%'",
    "{s} LIKE '%本'",
    "{s} IS NOT NULL",
];

const AGGREGATES: &[&str] = &[
    "SELECT COUNT(*), COUNT(tiny), SUM(tiny), SUM(grp), SUM(amount), AVG(tiny), AVG(grp), \
     MIN(amount), MAX(wide), MIN(big), MAX(big), MIN(d), MAX(d), MIN(dt), MAX(dt), MIN(s), MAX(s) \
     FROM $agg",
    "SELECT grp, COUNT(*), SUM(tiny), AVG(tiny), SUM(amount), MAX(s), MIN(dt) FROM $agg GROUP BY grp",
    "SELECT s, COUNT(*), MIN(id) FROM $agg GROUP BY s",
    "SELECT d, dt, amount, tiny, wide, COUNT(*) FROM $agg GROUP BY d, dt, amount, tiny, wide",
    "SELECT grp, SUM(amount) FROM $agg WHERE s = 'b' GROUP BY grp",
    "SELECT COUNT(*), MAX(amount) FROM $agg WHERE dt >= TIMESTAMP '2010-01-01 00:00:00'",
    // No rows, and a group whose values are all NULL.
    "SELECT COUNT(*), SUM(tiny), SUM(amount), MAX(s) FROM $agg WHERE grp = 99",
    "SELECT SUM(tiny), AVG(tiny), MAX(d) FROM $agg WHERE grp = 5",
];

const AGGREGATES_LOCAL: &[&str] = &[
    "SELECT c, COUNT(*) FROM $agg GROUP BY c",
    "SELECT AVG(amount) FROM $agg",
    "SELECT MIN(dbl), SUM(dbl) FROM $agg",
    "SELECT COUNT(*) FROM $agg WHERE c = 'b'",
];

const TOPN: &[&str] = &[
    "SELECT id, s FROM $agg ORDER BY id DESC LIMIT 3",
    "SELECT id, tiny FROM $agg ORDER BY tiny, id LIMIT 9",
    "SELECT id, tiny FROM $agg ORDER BY tiny DESC, id LIMIT 9",
    "SELECT id, tiny FROM $agg ORDER BY tiny NULLS FIRST, id LIMIT 9",
    "SELECT id, tiny FROM $agg ORDER BY tiny DESC NULLS LAST, id LIMIT 12",
    "SELECT id, s FROM $agg ORDER BY s, id LIMIT 13",
    "SELECT id, s FROM $agg ORDER BY s DESC NULLS FIRST, id LIMIT 13",
    "SELECT id, dt FROM $agg WHERE dt < TIMESTAMP '2024-01-01 10:00:00' ORDER BY dt DESC, id LIMIT 4",
    "SELECT id, wide FROM $agg WHERE s <> 'b' ORDER BY wide, id LIMIT 5",
];

const TOPN_LOCAL: &[&str] = &[
    "SELECT id, c FROM $agg ORDER BY c, id LIMIT 3",
    "SELECT id, dbl FROM $agg ORDER BY dbl, id LIMIT 3",
];

const JOINS: &[&str] = &[
    "SELECT a.id, b.id FROM $agg a JOIN $agg b ON a.s = b.s",
    "SELECT a.id, b.id FROM $agg a JOIN $agg b ON a.d = b.d AND a.amount = b.amount",
    "SELECT a.id, v.s FROM $agg a LEFT JOIN $agg_view v ON a.id = v.id",
    "SELECT v.s, COUNT(*) FROM $agg a JOIN $agg_view v ON a.id = v.id \
     WHERE a.dt >= TIMESTAMP '2021-01-01 00:00:00' GROUP BY v.s",
];

const JOINS_LOCAL: &[&str] = &["SELECT a.id FROM $agg a JOIN $agg b ON a.dbl = b.dbl"];

/// On StarRocks and Doris a decimal wider than 18 digits is summed in
/// Arneb: past 38 digits their sum is a wrong number, not an error.
const WIDE_SUM: &str = "SELECT SUM(wide) FROM $agg";

#[tokio::test]
async fn mariadb() {
    let Some(server) = Server::connect("ARNEB_TEST_MARIADB_URL", Product::MariaDb, "all").await
    else {
        return;
    };
    server.check_shared().await;
    server.check(&[WIDE_SUM], &[], "remote aggregate").await;
    // Only the NO PAD binary collation compares like Arneb.
    server
        .check(
            &[],
            &[
                "SELECT s_pad, COUNT(*) FROM $agg GROUP BY s_pad",
                "SELECT s_ci, COUNT(*) FROM $agg GROUP BY s_ci",
                "SELECT COUNT(*) FROM $agg WHERE s_ci = 'b'",
            ],
            "remote aggregate",
        )
        .await;
    assert_eq!(
        server
            .run(
                &server.on,
                "SELECT c_json, c_ubig, c_bit, c_enum, c_ts FROM $all_types WHERE id = 1"
            )
            .await,
        ["{\"k\": 1} | 18446744073709551615 | true | large | 2001-02-03T02:05:06"]
    );
    server.unsupported("c_uuid", "uuid").await;
    server.unsupported("c_inet6", "inet6").await;
    // A system-versioned table shows its current rows.
    assert_eq!(
        server.run(&server.on, "SELECT id, v FROM $versioned").await,
        ["1 | 10"]
    );
    // Four key ranges return every row once.
    take_events(&server.off);
    assert_eq!(
        server
            .run(
                &server.off,
                "SELECT COUNT(*), COUNT(DISTINCT id), SUM(amount) FROM $keyed"
            )
            .await,
        ["200000 | 200000 | 9999000.00"]
    );
    assert_eq!(take_events(&server.off).len(), 4);
}

const COLUMNAR_TYPES: &str = "SELECT c_bool, c_tiny, c_small, c_int, c_big, c_float, c_double, \
     c_dec, c_dec38, c_char, c_varchar, c_string, c_date, c_datetime FROM $all_types ORDER BY id";
const COLUMNAR_VALUES: [&str; 2] = [
    "1 | -128 | -32768 | 2147483647 | -9223372036854775808 | 1.5 | -2.25 | 1234567890123.45 | \
     1234567890123456789012345678.0123456789 | ab    | O'Brien | naïve ✓ | 1998-09-02 | \
     2001-02-03T04:05:06.789012",
    "NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL",
];

async fn columnar(variable: &str, product: Product) -> Option<Server> {
    let server = Server::connect(variable, product, "all").await?;
    server.check_shared().await;
    server.check(&[], &[WIDE_SUM], "remote aggregate").await;
    assert_eq!(
        server.run(&server.on, COLUMNAR_TYPES).await,
        COLUMNAR_VALUES
    );
    for (column, named) in [
        ("c_large", "largeint"),
        ("c_array", "array<"),
        ("c_map", "map<"),
        ("c_struct", "struct<"),
    ] {
        server.unsupported(column, named).await;
    }
    Some(server)
}

#[tokio::test]
async fn starrocks() {
    let Some(server) = columnar("ARNEB_TEST_STARROCKS_URL", Product::StarRocks).await else {
        return;
    };
    assert_eq!(
        server
            .run(
                &server.on,
                "SELECT c_json, c_binary FROM $all_types WHERE id = 1"
            )
            .await,
        ["{\"k\": 1} | deadbeef"]
    );
}

#[tokio::test]
async fn doris() {
    let Some(server) = columnar("ARNEB_TEST_DORIS_URL", Product::Doris).await else {
        return;
    };
    assert_eq!(
        server
            .run(&server.on, "SELECT c_json FROM $all_types WHERE id = 1")
            .await,
        ["{\"k\":1}"]
    );
}
