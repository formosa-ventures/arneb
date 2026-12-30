//! Aggregate and TopN pushdown against a real MySQL (`docker/mysql/init`,
//! table `arneb_test.agg`). Skipped unless `ARNEB_TEST_MYSQL_URL` is set.
//!
//! Every query runs through the engine twice: on a catalog with both
//! pushdowns enabled and on one with both disabled. The results must be
//! identical, and the `arneb::rdbms` debug events show which queries MySQL
//! actually answered.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, OnceLock};

use arneb_catalog::{CatalogManager, CatalogProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::stream::collect_stream;
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_execution::{AggregatePushdown, DataSource, ScanContext, TopNPushdown};
use arneb_mysql::{MysqlCatalog, MysqlConfig};
use arneb_planner::{PlanExpr, SortExpr};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Int32Type, Int64Type};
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

/// Events of `catalog` with `message`, drained.
fn take_events(catalog: &str) -> Vec<RemoteEvent> {
    let mut all = events().lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|e| e.catalog == catalog);
    *all = rest;
    mine
}

struct Engines {
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
    on: String,
    off: String,
}

async fn engines(url: &str, name: &str) -> Engines {
    events();
    let catalogs = CatalogManager::new("memory", "default");
    let connectors = ConnectorRegistry::new();
    let on = format!("{name}_on");
    let off = format!("{name}_off");
    for (catalog, enabled) in [(&on, true), (&off, false)] {
        let mut c = config(url);
        c.aggregation_pushdown_enabled = enabled;
        c.topn_pushdown_enabled = enabled;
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
    out
}

impl Engines {
    async fn run(&self, catalog: &str, sql: &str) -> Vec<String> {
        let sql = sql
            .replace("$t", &format!("{catalog}.arneb_test.agg"))
            .replace("$long", &format!("{catalog}.arneb_test.long_strings"));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let (_, batches) =
            arneb_engine::execute_query(&sql, &self.catalogs, &self.connectors, None, &pool)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        render(&batches)
    }

    /// Runs `sql` with pushdown on and off; returns the events the
    /// pushdown-on run produced with `message`.
    async fn check(&self, sql: &str, ordered: bool, message: &str) -> Vec<RemoteEvent> {
        let mut on = self.run(&self.on, sql).await;
        let mut off = self.run(&self.off, sql).await;
        if !ordered {
            on.sort();
            off.sort();
        }
        assert_eq!(on, off, "{sql}");
        assert!(!on.is_empty(), "{sql}");
        let off_events = take_events(&self.off);
        assert!(
            off_events
                .iter()
                .all(|e| !e.message.contains("aggregate") && !e.message.contains("TopN")),
            "{sql}: pushdown ran on the disabled catalog: {off_events:?}"
        );
        take_events(&self.on)
            .into_iter()
            .filter(|e| e.message == message)
            .collect()
    }
}

#[tokio::test]
async fn aggregates_match_local_results_and_push_only_exact_ones() {
    let url = require_mysql!();
    let e = engines(&url, "aggs").await;
    let pushed = [
        "SELECT COUNT(*), COUNT(tiny), COUNT(s_ci), SUM(tiny), SUM(usmall), SUM(amount), \
         AVG(tiny), AVG(usmall), MIN(amount), MAX(amount), MIN(big), MAX(big), MIN(d), \
         MAX(d), MIN(dt), MAX(dt), MIN(ts), MAX(ts), MIN(s_bin), MAX(s_bin), \
         BOOL_AND(flag), BOOL_OR(flag) FROM $t",
        "SELECT grp, COUNT(*), SUM(tiny), AVG(usmall), SUM(amount), BOOL_AND(flag), \
         BOOL_OR(flag), MAX(s_bin), MIN(ts) FROM $t GROUP BY grp",
        "SELECT s_bin, COUNT(*), MIN(id) FROM $t GROUP BY s_bin",
        "SELECT d, dt, ts, amount, tiny, COUNT(*) FROM $t GROUP BY d, dt, ts, amount, tiny",
        "SELECT grp, SUM(amount) FROM $t WHERE s_bin = 'b' GROUP BY grp",
        "SELECT grp, COUNT(*) FROM $t WHERE s_bin LIKE 'b%' OR s_bin IS NULL GROUP BY grp",
        "SELECT COUNT(*), MAX(amount) FROM $t WHERE id > 3 AND d >= DATE '2010-01-01'",
        "SELECT COUNT(*) FROM $t WHERE tiny > -2 AND amount BETWEEN -1.25 AND 1000",
        "SELECT COUNT(*) FROM $t WHERE tiny IN (-1, 1) OR big = -9223372036854775807",
        "SELECT COUNT(*) FROM $t WHERE grp = 99",
        "SELECT SUM(tiny), BOOL_AND(flag), MAX(s_bin) FROM $t WHERE grp = 5",
        // The values come from a remote GROUP BY and are counted locally.
        "SELECT COUNT(DISTINCT grp) FROM $t",
    ];
    for sql in pushed {
        let events = e.check(sql, false, "remote aggregate").await;
        assert_eq!(events.len(), 1, "{sql}: expected one remote aggregate");
        eprintln!("{sql}\n  -> {}", events[0].sql);
    }
    let local = [
        // Grouping or extrema under a case-insensitive or PAD SPACE collation.
        "SELECT s_ci, COUNT(*) FROM $t GROUP BY s_ci",
        "SELECT s_pad, COUNT(*) FROM $t GROUP BY s_pad",
        "SELECT MAX(s_ci) FROM $t",
        "SELECT MIN(s_pad) FROM $t",
        // A predicate that is not exact.
        "SELECT COUNT(*) FROM $t WHERE s_ci = 'b'",
        "SELECT grp, COUNT(*) FROM $t WHERE dbl > 0 GROUP BY grp",
        // Aggregates whose MySQL result differs from Arneb's.
        "SELECT COUNT(DISTINCT s_ci) FROM $t",
        "SELECT COUNT(DISTINCT grp), COUNT(*) FROM $t",
        "SELECT AVG(amount) FROM $t",
        "SELECT SUM(big) FROM $t",
        "SELECT MIN(dbl), SUM(dbl) FROM $t",
        "SELECT dbl, COUNT(*) FROM $t GROUP BY dbl",
    ];
    for sql in local {
        let events = e.check(sql, false, "remote aggregate").await;
        assert!(events.is_empty(), "{sql}: pushed {events:?}");
    }
}

#[tokio::test]
async fn topn_matches_local_results_and_orders_nulls_like_arneb() {
    let url = require_mysql!();
    let e = engines(&url, "topn").await;
    let pushed = [
        "SELECT id, s_bin FROM $t ORDER BY id DESC LIMIT 3",
        "SELECT id, tiny FROM $t ORDER BY tiny, id LIMIT 6",
        "SELECT id, tiny FROM $t ORDER BY tiny DESC, id LIMIT 6",
        "SELECT id, tiny FROM $t ORDER BY tiny NULLS FIRST, id LIMIT 6",
        "SELECT id, tiny FROM $t ORDER BY tiny DESC NULLS LAST, id DESC LIMIT 6",
        "SELECT id, s_bin FROM $t ORDER BY s_bin, id LIMIT 8",
        "SELECT id, s_bin FROM $t ORDER BY s_bin DESC NULLS FIRST, id LIMIT 8",
        "SELECT id, amount, d FROM $t WHERE grp = 1 ORDER BY amount, d LIMIT 2",
        "SELECT id, dt FROM $t ORDER BY dt DESC, id LIMIT 4",
        "SELECT id, ts FROM $t ORDER BY ts, id LIMIT 4",
        "SELECT id FROM $t WHERE s_bin <> 'b' ORDER BY usmall DESC, id LIMIT 3",
        "SELECT id, big FROM $t ORDER BY big NULLS FIRST, id LIMIT 12",
    ];
    for sql in pushed {
        let events = e.check(sql, true, "remote TopN").await;
        assert_eq!(events.len(), 1, "{sql}: expected one remote TopN");
        assert!(events[0].sql.contains(" LIMIT "), "{:?}", events[0]);
        eprintln!("{sql}\n  -> {}", events[0].sql);
    }
    let local = [
        "SELECT id, s_ci FROM $t ORDER BY s_ci, id LIMIT 3",
        "SELECT id, s_pad FROM $t ORDER BY s_pad, id LIMIT 3",
        "SELECT id, dbl FROM $t ORDER BY dbl, id LIMIT 3",
        "SELECT id FROM $t WHERE s_ci = 'b' ORDER BY id LIMIT 3",
    ];
    for sql in local {
        let events = e.check(sql, true, "remote TopN").await;
        assert!(events.is_empty(), "{sql}: pushed {events:?}");
    }
}

/// Strings longer than MySQL's sort key (`max_sort_length`): MySQL may
/// group or order them by that prefix, so Arneb does; `MIN` / `MAX` compare
/// whole values and are pushed.
#[tokio::test]
async fn strings_longer_than_the_sort_key_group_and_order_locally() {
    let url = require_mysql!();
    let e = engines(&url, "long").await;
    for sql in [
        "SELECT short, COUNT(*) FROM $long GROUP BY short",
        "SELECT MIN(t), MAX(t), MIN(long_v), MAX(long_v) FROM $long",
    ] {
        let events = e.check(sql, false, "remote aggregate").await;
        assert_eq!(events.len(), 1, "{sql}: expected one remote aggregate");
    }
    for sql in [
        "SELECT t, COUNT(*) FROM $long GROUP BY t",
        "SELECT long_v, COUNT(*) FROM $long GROUP BY long_v",
    ] {
        let events = e.check(sql, false, "remote aggregate").await;
        assert!(events.is_empty(), "{sql}: pushed {events:?}");
        assert_eq!(e.run(&e.on, sql).await.len(), 4, "{sql}");
    }
    let events = e
        .check(
            "SELECT id FROM $long ORDER BY short DESC, id LIMIT 3",
            true,
            "remote TopN",
        )
        .await;
    assert_eq!(events.len(), 1);
    for sql in [
        "SELECT id FROM $long ORDER BY t DESC, id LIMIT 3",
        "SELECT id FROM $long ORDER BY long_v, id LIMIT 3",
    ] {
        let events = e.check(sql, true, "remote TopN").await;
        assert!(events.is_empty(), "{sql}: pushed {events:?}");
    }
}

fn function(name: &str, args: Vec<PlanExpr>) -> PlanExpr {
    PlanExpr::Function {
        name: name.into(),
        args,
        distinct: false,
        order_by: None,
        span: None,
    }
}

fn column(index: usize) -> PlanExpr {
    PlanExpr::Column {
        index,
        name: format!("c{index}"),
        span: None,
    }
}

async fn keyed_source(url: &str, enabled: bool) -> Arc<dyn DataSource> {
    let mut c = config(url);
    c.split_min_rows = 50_000;
    c.max_splits = 4;
    c.aggregation_pushdown_enabled = enabled;
    c.topn_pushdown_enabled = enabled;
    let cat = MysqlCatalog::connect("my", c).await.unwrap();
    let table = cat
        .schema("arneb_test")
        .await
        .unwrap()
        .table("keyed")
        .await
        .unwrap();
    cat.connector_factory()
        .create_data_source(
            &TableReference {
                catalog: Some("my".into()),
                schema: Some("arneb_test".into()),
                table: "keyed".into(),
            },
            &table.schema(),
            &table.properties(),
        )
        .await
        .unwrap()
}

async fn collect(ds: &dyn DataSource) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    for p in 0..ds.partition_count() {
        let stream = ds.scan(&ScanContext::default(), p).await.unwrap();
        out.extend(collect_stream(stream).await.unwrap());
    }
    out
}

/// Distributed (partial) requests: one statement per primary-key split,
/// whose results together are the table's.
#[tokio::test]
async fn partial_aggregate_and_topn_cover_every_split() {
    let url = require_mysql!();
    let ds = keyed_source(&url, true).await;
    assert_eq!(ds.partition_count(), 4);

    // keyed: id bigint PK, grp int, label varchar (default collation),
    // amount decimal(12,2).
    let group_by = [column(1)];
    let aggregates = [function("COUNT", vec![PlanExpr::Wildcard])];
    let output_schema = [
        ColumnInfo {
            name: "grp".into(),
            data_type: DataType::Int32,
            nullable: false,
        },
        ColumnInfo {
            name: "n".into(),
            data_type: DataType::Int64,
            nullable: false,
        },
    ];
    let request = AggregatePushdown {
        group_by: &group_by,
        aggregates: &aggregates,
        filters: &[],
        output_schema: &output_schema,
        partial: true,
    };
    let aggregate = ds.pushdown_aggregate(&request).expect("pushed");
    assert_eq!(aggregate.partition_count(), 4);
    let mut counts = std::collections::BTreeMap::<i32, i64>::new();
    for batch in collect(aggregate.as_ref()).await {
        let grp = batch.column(0).as_primitive::<Int32Type>();
        let n = batch.column(1).as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            *counts.entry(grp.value(i)).or_default() += n.value(i);
        }
    }
    let mut conn = mysql_async::Conn::from_url(url.as_str()).await.unwrap();
    let expected: Vec<(i32, i64)> = conn
        .query("SELECT grp, COUNT(*) FROM arneb_test.keyed GROUP BY grp ORDER BY grp")
        .await
        .unwrap();
    assert_eq!(counts.into_iter().collect::<Vec<_>>(), expected);

    // GROUP BY a default-collation string is refused, partial or not.
    let label = [column(2)];
    let label_schema = [ColumnInfo {
        name: "label".into(),
        data_type: DataType::Utf8,
        nullable: false,
    }];
    for partial in [false, true] {
        assert!(ds
            .pushdown_aggregate(&AggregatePushdown {
                group_by: &label,
                aggregates: &[],
                filters: &[],
                output_schema: &label_schema,
                partial,
            })
            .is_none());
    }

    // Partial TopN on a non-key column: each split returns its first rows.
    let order_by = [SortExpr {
        expr: column(3),
        asc: false,
        nulls_first: false,
    }];
    let projection = [0usize, 3];
    let topn_schema = [
        ColumnInfo {
            name: "id".into(),
            data_type: DataType::Int64,
            nullable: false,
        },
        ColumnInfo {
            name: "amount".into(),
            data_type: DataType::Decimal128 {
                precision: 12,
                scale: 2,
            },
            nullable: false,
        },
    ];
    let topn = TopNPushdown {
        projection: &projection,
        output_schema: &topn_schema,
        order_by: &order_by,
        filters: &[],
        limit: 5,
        partial: true,
    };
    let pushed = ds.pushdown_topn(&topn).expect("pushed");
    assert_eq!(pushed.scan_name(), "RemotePartialTopNExec");
    assert_eq!(pushed.partition_count(), 4);
    let batches = collect(pushed.as_ref()).await;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 20);
    let top: Option<String> = conn
        .query_first("SELECT MAX(amount) FROM arneb_test.keyed")
        .await
        .unwrap();
    let rendered: BTreeSet<String> = render(&batches)
        .into_iter()
        .map(|r| r.split(" | ").nth(1).unwrap().to_string())
        .collect();
    assert!(rendered.contains(&top.unwrap()), "{rendered:?}");

    // Ordered by the primary key: a single ordered statement.
    let by_key = [SortExpr {
        expr: column(0),
        asc: true,
        nulls_first: false,
    }];
    let pk = ds
        .pushdown_topn(&TopNPushdown {
            order_by: &by_key,
            ..topn
        })
        .expect("pushed");
    assert_eq!(pk.scan_name(), "RemotePrimaryKeyTopNExec");
    assert_eq!(pk.partition_count(), 1);
    let ids: Vec<String> = render(&collect(pk.as_ref()).await)
        .into_iter()
        .map(|r| r.split(" | ").next().unwrap().to_string())
        .collect();
    assert_eq!(ids, ["1", "2", "3", "4", "5"]);
    conn.disconnect().await.unwrap();

    // The switches turn both off.
    let off = keyed_source(&url, false).await;
    assert!(off.pushdown_aggregate(&request).is_none());
    assert!(off.pushdown_topn(&topn).is_none());
}
