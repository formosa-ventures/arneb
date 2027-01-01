//! Tests against a real Elasticsearch and OpenSearch.
//!
//! Each runs on every server whose variable is set, and is skipped without
//! any, e.g.
//!
//! ```text
//! docker compose up -d --wait elasticsearch opensearch
//! ARNEB_TEST_ELASTICSEARCH_URL=http://127.0.0.1:9200 \
//! ARNEB_TEST_OPENSEARCH_URL=http://127.0.0.1:9201 \
//!   cargo test -p arneb-elasticsearch --test live
//! ```
//!
//! A test writes its own indices, whose names start with its own prefix.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arneb_catalog::{CatalogManager, CatalogProvider, TableProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_elasticsearch::{ElasticsearchCatalog, ElasticsearchConfig};
use arneb_execution::{AggregatePushdown, DataSource, ScanContext, TopNPushdown};
use arneb_planner::topn::TOPN_ORDERED_COLUMNS;
use arneb_planner::{PlanExpr, SortExpr};
use arrow::array::RecordBatch;
use arrow::temporal_conversions::timestamp_ms_to_datetime;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use reqwest::{Client, Method};
use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

/// The password of the user `elastic` in `docker-compose.yml`.
const ELASTIC_PASSWORD: &str = "arneb-dev";

struct Server {
    url: String,
    opensearch: bool,
    http: Client,
}

/// The servers to test against.
fn servers() -> Vec<Server> {
    let found: Vec<Server> = [
        ("ARNEB_TEST_ELASTICSEARCH_URL", false),
        ("ARNEB_TEST_OPENSEARCH_URL", true),
    ]
    .into_iter()
    .filter_map(|(var, opensearch)| {
        Some(Server {
            url: std::env::var(var).ok()?,
            opensearch,
            http: Client::new(),
        })
    })
    .collect();
    if found.is_empty() {
        eprintln!("no ARNEB_TEST_ELASTICSEARCH_URL or ARNEB_TEST_OPENSEARCH_URL; skipping");
    }
    found
}

impl Server {
    async fn try_call(&self, method: Method, path: &str, body: String) -> (u16, Value) {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.url))
            .header("content-type", "application/json")
            .body(body);
        if !self.opensearch {
            request = request.basic_auth("elastic", Some(ELASTIC_PASSWORD));
        }
        let answer = request.send().await.unwrap();
        let status = answer.status().as_u16();
        let body = answer.bytes().await.unwrap();
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    async fn call(&self, method: Method, path: &str, body: Value) -> Value {
        // A GET must not have a body.
        let body = match body {
            Value::Null => String::new(),
            body => body.to_string(),
        };
        let (status, answer) = self.try_call(method, path, body).await;
        assert!(status < 300, "{path}: {status} {answer}");
        answer
    }

    /// Creates an index holding `docs`, whose ids are their positions.
    async fn index(&self, name: &str, shards: usize, mappings: Value, docs: &[Value]) {
        self.try_call(Method::DELETE, &format!("/{name}"), String::new())
            .await;
        let settings = json!({"number_of_shards": shards, "number_of_replicas": 0});
        self.call(
            Method::PUT,
            &format!("/{name}"),
            json!({"settings": settings, "mappings": mappings}),
        )
        .await;
        let mut lines = String::new();
        for (id, doc) in docs.iter().enumerate() {
            lines += &format!("{}\n{doc}\n", json!({"index": {"_id": id.to_string()}}));
        }
        if !lines.is_empty() {
            let (_, answer) = self
                .try_call(Method::POST, &format!("/{name}/_bulk?refresh=true"), lines)
                .await;
            let failed = answer["items"].as_array().unwrap().iter();
            let failed = failed
                .map(|item| &item["index"])
                .find(|i| !i["error"].is_null());
            assert_eq!(failed, None);
        }
    }

    fn config(&self) -> ElasticsearchConfig {
        let mut config = ElasticsearchConfig::new(&self.url);
        if !self.opensearch {
            config.user = Some("elastic".into());
            config.password = Some(ELASTIC_PASSWORD.into());
        }
        config
    }

    async fn engine(&self, name: &str) -> Engine {
        let suffix = if self.opensearch { "os" } else { "es" };
        Engine::new(&format!("{name}_{suffix}"), self.config()).await
    }

    /// One that computes aggregates and orders in Arneb.
    async fn plain_engine(&self, name: &str) -> Engine {
        let suffix = if self.opensearch { "os" } else { "es" };
        let mut config = self.config();
        config.aggregation_pushdown_enabled = false;
        config.topn_pushdown_enabled = false;
        Engine::new(&format!("{name}_{suffix}"), config).await
    }
}

/// The `arneb::elasticsearch` events: what each catalog asked for.
#[derive(Default)]
struct Search {
    catalog: String,
    body: String,
}

impl Visit for Search {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        match field.name() {
            "catalog" => self.catalog = format!("{value:?}"),
            "body" => self.body = format!("{value:?}"),
            _ => {}
        }
    }
}

fn searches() -> &'static Mutex<Vec<Search>> {
    static SEARCHES: OnceLock<Mutex<Vec<Search>>> = OnceLock::new();
    SEARCHES.get_or_init(|| {
        struct Capture;
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() == "arneb::elasticsearch" {
                    let mut search = Search::default();
                    event.record(&mut search);
                    searches().lock().unwrap().push(search);
                }
            }
        }
        let _ =
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Capture));
        Mutex::default()
    })
}

/// The engine with one catalog. Its name keeps the searches of tests that
/// run at the same time apart.
struct Engine {
    name: String,
    catalog: ElasticsearchCatalog,
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
}

impl Engine {
    async fn new(name: &str, config: ElasticsearchConfig) -> Self {
        searches();
        let catalog = ElasticsearchCatalog::connect(name, config).await.unwrap();
        let catalogs = CatalogManager::new(name, "default");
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

    /// The searches sent since the last call.
    fn sent(&self) -> Vec<String> {
        let mut all = searches().lock().unwrap();
        let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|s| s.catalog == self.name);
        *all = rest;
        mine.into_iter().map(|s| s.body).collect()
    }

    async fn table(&self, name: &str) -> Arc<dyn TableProvider> {
        let schema = self.catalog.schema("default").await.unwrap();
        schema.table(name).await.unwrap()
    }

    async fn source(&self, name: &str) -> Arc<dyn DataSource> {
        let table = self.table(name).await;
        self.catalog
            .connector_factory()
            .create_data_source(
                &TableReference::table(name),
                &table.schema(),
                &table.properties(),
            )
            .await
            .unwrap()
    }
}

/// Rows as `a|b`.
fn render(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
            rows.push(cells.join("|"));
        }
    }
    rows
}

#[tokio::test]
async fn values_are_read_as_the_mapping_defines_them() {
    for server in servers() {
        let mappings = json!({"properties": {
            "b": {"type": "boolean"},
            "i8": {"type": "byte"}, "i16": {"type": "short"},
            "i32": {"type": "integer"}, "i64": {"type": "long"},
            "u64": {"type": "unsigned_long"},
            "f": {"type": "float"}, "d": {"type": "double"},
            "sf": {"type": "scaled_float", "scaling_factor": 100},
            "k": {"type": "keyword"}, "t": {"type": "text"},
            "cut": {"type": "keyword", "ignore_above": 5},
            "cn": {"type": "constant_keyword", "value": "prod"},
            "ip": {"type": "ip"},
            "at": {"type": "date"},
            "day": {"type": "date", "format": "dd/MM/yyyy"},
            "ns": {"type": "date_nanos"},
            "same": {"type": "alias", "path": "i64"},
            "bad": {"type": "long", "ignore_malformed": true},
            "copied": {"type": "keyword", "copy_to": "copy"}, "copy": {"type": "keyword"},
            "o": {"properties": {"p": {"properties": {"q": {"type": "keyword"}}}}},
            "place": {"type": "geo_point"},
            "lines": {"type": "nested", "properties": {"n": {"type": "long"}}},
        }});
        let docs = [
            json!({
                "b": "true", "i8": -128, "i16": 300, "i32": 1.9, "i64": "42",
                "u64": u64::MAX, "f": 1.1, "d": 0.1, "sf": 1.239,
                "k": "é", "t": "Some words", "cut": "longer than five", "ip": "2001:DB8:0:0:0:0:0:1",
                "at": "2026-01-02T03:04:05.678+08:00", "day": "03/04/2026",
                "ns": "2026-01-02T03:04:05.123456789Z", "bad": "x", "copied": "c",
                "o": {"p.q": "deep"}, "place": [1, 2], "lines": [{"n": 1}, {"n": 2}],
            }),
            json!({"at": -1500, "i64": [7], "k": [], "t": null, "cut": 12, "o": [{"p": {"q": "one"}}]}),
            json!({}),
        ];
        server.index("values", 1, mappings, &docs).await;
        let e = server.engine("values").await;
        assert_eq!(
            e.run(
                "SELECT b, i8, i16, i32, i64, u64, f, d, sf, k, t, cut, cn, ip, same, bad, copied, \
                 \"o.p.q\" FROM \"values\" ORDER BY _id"
            )
            .await,
            [
                "true|-128|300|1|42|18446744073709551615|1.1|0.1|1.24|é|Some words|\
                 longer than five|prod|2001:db8::1|42|NULL|c|deep",
                "NULL|NULL|NULL|NULL|7|NULL|NULL|NULL|NULL|NULL|NULL|12|prod|NULL|7|NULL|NULL|one",
                "NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|prod|NULL|NULL|NULL|\
                 NULL|NULL",
            ]
        );
        assert_eq!(
            e.run("SELECT _id, at, day, ns FROM \"values\" ORDER BY _id")
                .await,
            [
                "0|2026-01-01T19:04:05.678|2026-04-03T00:00:00|2026-01-02T03:04:05.123456789",
                "1|-1500-01-01T00:00:00|NULL|NULL",
                "2|NULL|NULL|NULL",
            ]
        );
        let names: Vec<String> = e
            .table("values")
            .await
            .schema()
            .into_iter()
            .map(|c| c.name)
            .collect();
        for hidden in ["place", "lines", "lines.n", "copy"] {
            assert!(!names.contains(&hidden.to_string()), "{hidden}");
        }
        assert_eq!(names.last().unwrap(), "_id");
        assert_eq!(e.run("SELECT * FROM \"values\"").await.len(), 3);
    }
}

/// Every predicate selects the same rows whether the server narrows them
/// down or Arneb does it alone.
#[tokio::test]
async fn pushed_filters_lose_no_rows() {
    for server in servers() {
        let mappings = json!({"properties": {
            "i": {"type": "integer"},
            "u": {"type": "unsigned_long"},
            "d": {"type": "double"},
            "f": {"type": "float"},
            "sf": {"type": "scaled_float", "scaling_factor": 10},
            "k": {"type": "keyword"},
            "cut": {"type": "keyword", "ignore_above": 5},
            "low": {"type": "keyword", "normalizer": "lowercase"},
            "nv": {"type": "keyword", "null_value": "none", "ignore_above": 100},
            "t": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 8}}},
            "words": {"type": "text"},
            "b": {"type": "boolean"},
            "ip": {"type": "ip"},
            "at": {"type": "date"},
            "ns": {"type": "date_nanos"},
            "hid": {"type": "long", "index": false},
        }});
        let docs = [
            json!({"i": 1, "u": 1, "d": 1.5, "f": 1.1, "sf": 1.26, "k": "abc", "cut": "abc", "low": "ABC",
                   "nv": "a", "t": "abc", "words": "abc", "b": true, "ip": "::1",
                   "at": "2026-01-01T00:00:00Z", "ns": "2026-01-01T00:00:00.000000001Z", "hid": 1}),
            json!({"i": 2, "u": u64::MAX, "d": -0.0, "f": 0, "sf": 2, "k": "ABC", "cut": "longer than five",
                   "low": "abc", "nv": null, "t": "abc and some more words", "words": "abc def",
                   "b": false, "ip": "10.0.0.7", "at": "2026-01-01T00:00:00.500Z",
                   "ns": "2026-01-01T00:00:00Z", "hid": 2}),
            json!({"i": -3, "d": 0.0, "k": "", "cut": "", "low": "x", "nv": "none", "t": "", "words": "",
                   "at": "1965-05-05", "ns": "1970-01-01"}),
            json!({"i": 2147483647, "d": 1e300, "k": "😀", "cut": "😀😀😀", "t": "ABC", "at": "9999-12-31"}),
            json!({"i": null, "k": null, "t": null}),
            json!({}),
        ];
        server.index("filters", 2, mappings, &docs).await;
        let e = server.engine("filters").await;
        let plain = server.plain_engine("filters_plain").await;
        let pushed = [
            "i = 1",
            "i <> 1",
            "1 < i",
            "i BETWEEN 1 AND 2",
            "i NOT BETWEEN 1 AND 2",
            "i IN (1, 2, 99999999999)",
            "i NOT IN (1, 2)",
            "i IN (1, NULL)",
            "NOT (i > 1)",
            "i IS NULL",
            "i IS NOT NULL",
            "NOT (i IS NULL OR i = 1)",
            "i = 1 OR k = 'ABC'",
            "i > 0 AND upper(k) = 'ABC'",
            "u = DECIMAL '18446744073709551615'",
            "u = 1",
            "u > 5",
            "d > 1.0e0",
            "d < 1.5e0",
            "d IN (1.5e0, 1.0e300)",
            "k = 'abc'",
            "k = ''",
            "k <> 'abc'",
            "k IN ('abc', '😀')",
            "k NOT IN ('abc', 'x')",
            "k IS NULL",
            "k IS NOT NULL",
            "cut = 'abc'",
            "cut <> 'abc'",
            "cut IS NULL",
            "low = 'ABC'",
            "low = 'abc'",
            "t = 'abc'",
            "t <> 'abc'",
            "t IS NULL",
            "b",
            "NOT b",
            "b = false",
            "b <> true",
            "ip = '::1'",
            "ip = '0:0:0:0:0:0:0:1'",
            "ip IS NULL",
            "at = TIMESTAMP '2026-01-01 00:00:00'",
            "at <> TIMESTAMP '2026-01-01 00:00:00'",
            "at > TIMESTAMP '2026-01-01 00:00:00.4999'",
            "at < TIMESTAMP '2026-01-01 00:00:00.5001'",
            "at < TIMESTAMP '1969-12-31 23:59:59.9999'",
            "at >= DATE '2026-01-01'",
            "at IN (TIMESTAMP '2026-01-01 00:00:00', TIMESTAMP '2026-01-01 00:00:00.500')",
            "ns = TIMESTAMP '2026-01-01 00:00:00.000000001'",
            "ns > TIMESTAMP '2026-01-01 00:00:00'",
            "ns <= TIMESTAMP '2026-01-01 00:00:00'",
            "_id = '1'",
            "_id IN ('1', '2')",
            "_id <> '1'",
        ];
        // Left to Arneb: a search would lose rows, or fail.
        let local = [
            "i < 99999999999",
            "i > 1.5",
            "i = NULL",
            "i + 0 = 1",
            "d >= 0.0e0",
            "d = 0.0e0",
            "f = 1.1",
            "sf = 1.3",
            "k > 'a'",
            "k LIKE 'a%'",
            "cut = 'longer than five'",
            "cut IS NOT NULL",
            "low <> 'ABC'",
            "nv IS NULL",
            "nv = 'none'",
            "t = 'abc and some more words'",
            "t IS NOT NULL",
            "words = 'abc'",
            "words IS NULL",
            "ip <> '0:0:0:0:0:0:0:1'",
            "ip = '10.0.0.0/8'",
            "at <> TIMESTAMP '2026-01-01 00:00:00.0001'",
            "ns > TIMESTAMP '1969-12-31 00:00:00'",
            "hid = 1",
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
                    "SELECT _id FROM filters WHERE {predicate} ORDER BY _id"
                ))
                .await;
            let was_pushed = e.sent().iter().any(|body| body.contains("\"query\""));
            let here = e
                .try_run(&format!(
                    "SELECT _id FROM filters WHERE CASE WHEN {predicate} THEN 1 ELSE 0 END = 1 \
                     ORDER BY _id"
                ))
                .await;
            assert!(!e.sent().iter().any(|body| body.contains("\"query\"")));
            // Counted by the server when it finds exactly these rows.
            let count = format!("SELECT count(*) FROM filters WHERE {predicate}");
            let (counted, expected) = (e.try_run(&count).await, plain.try_run(&count).await);
            e.sent();
            if counted != expected {
                wrong.push(format!("{count}: server {counted:?}, Arneb {expected:?}"));
            }
            if remote != here || remote.is_err() || was_pushed != expect_pushed {
                wrong.push(format!(
                    "{predicate}: pushed {was_pushed}, server {remote:?}, Arneb {here:?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}:\n{}", e.name, wrong.join("\n"));
    }
}

/// Documents that are older than a part of the mapping.
#[tokio::test]
async fn documents_older_than_the_mapping_are_found() {
    for server in servers() {
        let e = server.engine("older").await;
        // A subfield added later is empty in the documents already there.
        let mappings = json!({"properties": {"k": {"type": "long"}, "title": {"type": "text"}}});
        let old = [
            json!({"k": 1, "title": "x"}),
            json!({"k": 2, "title": ""}),
            json!({"k": 3}),
        ];
        server.index("older_text", 1, mappings, &old).await;
        server
            .call(
                Method::PUT,
                "/older_text/_mapping",
                json!({"properties": {"title": {
                    "type": "text", "fields": {"keyword": {"type": "keyword"}},
                }}}),
            )
            .await;
        for (id, doc) in [
            (4, json!({"k": 4, "title": "x"})),
            (5, json!({"k": 5, "title": "y"})),
            (6, json!({"k": 6})),
        ] {
            let path = format!("/older_text/_doc/{id}?refresh=true");
            server.call(Method::PUT, &path, doc).await;
        }
        for (predicate, rows) in [
            ("title = 'x'", vec!["1", "4"]),
            ("title IN ('x', '')", vec!["1", "2", "4"]),
            ("title = 'x' AND k > 1", vec!["4"]),
            ("title = 'y' OR k = 3", vec!["3", "5"]),
            ("title <> 'x'", vec!["2", "5"]),
            ("title IS NOT NULL", vec!["1", "2", "4", "5"]),
            ("title IS NULL", vec!["3", "6"]),
        ] {
            e.sent();
            let sql = format!("SELECT k FROM older_text WHERE {predicate} ORDER BY k");
            assert_eq!(e.run(&sql).await, rows, "{}: {predicate}", e.name);
            assert!(e.sent().iter().any(|body| body.contains("\"query\"")));
        }

        // An answer without the older documents is not used.
        use By::{Both, Server as Pushed};
        compare(
            &server,
            "older_pushed",
            &[
                ("SELECT count(*) FROM older_text WHERE title = 'x'", Both),
                ("SELECT count(*) FROM older_text WHERE title <> 'x'", Both),
                ("SELECT count(*) FROM older_text WHERE title IS NULL", Both),
                ("SELECT count(title) FROM older_text", Both),
                (
                    "SELECT title, count(*) FROM older_text GROUP BY title",
                    Both,
                ),
                (
                    "SELECT title, count(*) FROM older_text WHERE k > 3 GROUP BY title",
                    Pushed,
                ),
                (
                    "SELECT count(*) FROM older_text WHERE title = 'x' AND k > 3",
                    Pushed,
                ),
                (
                    "SELECT k FROM older_text WHERE title = 'x' ORDER BY k LIMIT 1",
                    Both,
                ),
                (
                    "SELECT k FROM older_text WHERE title = 'x' AND k > 3 ORDER BY k LIMIT 1",
                    Pushed,
                ),
                (
                    "SELECT title, k FROM older_text ORDER BY title, k LIMIT 3",
                    Both,
                ),
                (
                    "SELECT title, k FROM older_text WHERE k > 3 ORDER BY title, k LIMIT 3",
                    Pushed,
                ),
                ("SELECT k, title FROM older_text ORDER BY k LIMIT 3", Pushed),
            ],
        )
        .await;

        // One index of an alias does not know the field its documents have.
        let name = json!({"name": {"type": "keyword", "ignore_above": 9}});
        for (index, mappings) in [
            ("older_known", json!({"properties": name})),
            ("older_unknown", json!({"dynamic": false, "properties": {}})),
        ] {
            server
                .index(index, 1, mappings, &[json!({"name": "a"})])
                .await;
            server
                .call(
                    Method::PUT,
                    &format!("/{index}/_alias/older_both"),
                    json!({}),
                )
                .await;
        }
        let found = e.run("SELECT name FROM older_both WHERE name = 'a'").await;
        assert_eq!(found, ["a", "a"], "{}", e.name);
    }
}

#[tokio::test]
async fn indices_aliases_and_data_streams_are_tables() {
    for server in servers() {
        let long = json!({"properties": {"n": {"type": "long"}, "x": {"type": "keyword"}}});
        server
            .index("names-a", 1, long.clone(), &[json!({"n": 1, "x": "a"})])
            .await;
        let other = json!({"properties": {"n": {"type": "long"}, "x": {"type": "long"}}});
        server
            .index("names-b", 2, other, &[json!({"n": 2, "x": 5})])
            .await;
        server
            .call(
                Method::POST,
                "/_aliases",
                json!({"actions": [
                    {"add": {"indices": ["names-a", "names-b"], "alias": "Names-All"}},
                    {"add": {"index": "names-a", "alias": "names-none",
                             "filter": {"term": {"n": 9}}}},
                ]}),
            )
            .await;
        server
            .try_call(Method::DELETE, "/_data_stream/names-stream", String::new())
            .await;
        server
            .call(
                Method::PUT,
                "/_index_template/names-stream",
                json!({
                    "index_patterns": ["names-stream*"], "data_stream": {}, "priority": 500,
                    "template": {"mappings": {"properties": {"n": {"type": "long"}}}},
                }),
            )
            .await;
        server
            .call(
                Method::POST,
                "/names-stream/_doc?refresh=true",
                json!({"@timestamp": "2026-01-01T00:00:00Z", "n": 3}),
            )
            .await;
        let e = server.engine("names").await;
        let schema = e.catalog.schema("default").await.unwrap();
        let names = schema.try_table_names().await.unwrap();
        for name in [
            "names-a",
            "names-b",
            "Names-All",
            "names-none",
            "names-stream",
        ] {
            assert!(names.contains(&name.to_string()), "{name} in {names:?}");
        }
        assert!(!names.iter().any(|n| n.starts_with('.')), "{names:?}");
        assert_eq!(
            e.run("SELECT n FROM \"names-all\" ORDER BY n").await,
            ["1", "2"]
        );
        assert_eq!(e.run("SELECT count(*) FROM \"names-all\"").await, ["2"]);
        // A string in one index and a number in the other.
        let error = e.try_run("SELECT x FROM \"names-all\"").await.unwrap_err();
        assert!(error.contains('x'), "{error}");
        assert_eq!(e.run("SELECT count(*) FROM \"names-none\"").await, ["0"]);
        assert!(e.run("SELECT n FROM \"names-none\"").await.is_empty());
        assert_eq!(
            e.run("SELECT \"@timestamp\", n FROM \"names-stream\"")
                .await,
            ["2026-01-01T00:00:00|3"]
        );
        // Several names, or a pattern, are not a table.
        for name in ["names-*", "names-a,names-b", "missing"] {
            let error = e
                .try_run(&format!("SELECT count(*) FROM \"{name}\""))
                .await
                .unwrap_err();
            assert!(error.contains("not found"), "{name}: {error}");
        }
    }
}

/// Open scrolls over `index`.
async fn open_scrolls(server: &Server, index: &str) -> i64 {
    let stats = server
        .call(Method::GET, &format!("/{index}/_stats/search"), Value::Null)
        .await;
    stats["_all"]["total"]["search"]["open_contexts"]
        .as_i64()
        .unwrap()
}

async fn wait_for_no_scrolls(server: &Server, index: &str) {
    for _ in 0..100 {
        if open_scrolls(server, index).await == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("scrolls over {index} stay open");
}

#[tokio::test]
async fn large_tables_are_read_in_slices() {
    for server in servers() {
        const ROWS: i64 = 12_345;
        let mappings = json!({"properties": {"n": {"type": "long"}, "g": {"type": "keyword"}}});
        let docs: Vec<Value> = (0..ROWS)
            .map(|n| json!({"n": n, "g": format!("g{}", n % 7)}))
            .collect();
        server.index("large", 3, mappings, &docs).await;
        let mut config = server.config();
        config.split_min_rows = 1000;
        let e = Engine::new(&format!("large{}", server.opensearch), config).await;

        let source = e.source("large").await;
        assert_eq!(source.partition_count(), 3);
        let mut seen = 0;
        for partition in 0..3 {
            let mut stream = source
                .scan(&ScanContext::default(), partition)
                .await
                .unwrap();
            while let Some(batch) = stream.next().await {
                seen += batch.unwrap().num_rows();
            }
        }
        assert_eq!(seen as i64, ROWS);
        assert!(source.scan(&ScanContext::default(), 3).await.is_err());

        e.sent();
        assert_eq!(
            e.run("SELECT count(*), count(DISTINCT n), sum(n) FROM large")
                .await,
            [format!("{ROWS}|{ROWS}|{}", ROWS * (ROWS - 1) / 2)]
        );
        assert!(e.sent().iter().any(|body| body.contains("\"slice\"")));
        assert_eq!(
            e.run("SELECT count(*) FROM large").await,
            [ROWS.to_string()]
        );
        let sent = e.sent();
        assert!(sent.iter().all(|body| body.is_empty()), "{sent:?}");
        assert_eq!(
            e.run("SELECT g, count(*) FROM large WHERE n < 70 GROUP BY g ORDER BY g")
                .await
                .len(),
            7
        );
        wait_for_no_scrolls(&server, "large").await;

        // Without columns.
        let nothing = ScanContext::default().with_projection(vec![]);
        let mut rows = 0;
        for partition in 0..3 {
            let mut stream = source.scan(&nothing, partition).await.unwrap();
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                assert_eq!(batch.num_columns(), 0);
                rows += batch.num_rows();
            }
        }
        assert_eq!(rows as i64, ROWS);

        // A scan that is given up frees its scroll too.
        let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
        stream.next().await.unwrap().unwrap();
        assert!(open_scrolls(&server, "large").await > 0);
        drop(stream);
        wait_for_no_scrolls(&server, "large").await;
        assert_eq!(e.run("SELECT n FROM large LIMIT 5").await.len(), 5);
        wait_for_no_scrolls(&server, "large").await;
    }
}

#[tokio::test]
async fn a_scan_that_loses_its_scroll_fails() {
    for server in servers() {
        let mappings = json!({"properties": {"n": {"type": "long"}}});
        let docs: Vec<Value> = (0..2500).map(|n| json!({ "n": n })).collect();
        server.index("lost", 1, mappings, &docs).await;
        let e = server.engine("lost").await;
        let source = e.source("lost").await;
        let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1000);
        server
            .try_call(Method::DELETE, "/lost", String::new())
            .await;
        let mut failed = None;
        while let Some(batch) = stream.next().await {
            if let Err(error) = batch {
                failed = Some(error.to_string());
            }
        }
        let error = failed.expect("the rest of the rows are gone");
        assert!(error.contains("table 'lost'"), "{error}");
    }
}

#[tokio::test]
async fn arrays_are_declared_or_refused() {
    for server in servers() {
        let mappings = json!({
            "_meta": {"trino": {"tags": {"isArray": true}, "o": {"n": {"isArray": true}}}},
            "properties": {
                "tags": {"type": "keyword", "ignore_above": 5},
                "o": {"properties": {"n": {"type": "long"}}},
                "plain": {"type": "keyword"},
                "id": {"type": "long"},
            },
        });
        let docs = [
            json!({"id": 1, "tags": ["b", "a", "longer than five"], "o": [{"n": 1}, {"n": 2}], "plain": "x"}),
            json!({"id": 2, "tags": "one", "o": {"n": 3}, "plain": ["x", "y"]}),
            json!({"id": 3}),
        ];
        server.index("arrays", 1, mappings, &docs).await;
        let e = server.engine("arrays").await;
        assert_eq!(
            e.run("SELECT id, tags, \"o.n\" FROM arrays ORDER BY id")
                .await,
            [
                "1|[b, a, longer than five]|[1, 2]",
                "2|[one]|[3]",
                "3|NULL|NULL"
            ]
        );
        assert_eq!(
            e.run("SELECT id FROM arrays WHERE 'a' = ANY(tags)").await,
            ["1"]
        );
        let error = e.try_run("SELECT plain FROM arrays").await.unwrap_err();
        assert!(
            error.contains("field 'plain': document '1' has 2 values"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn joins_narrow_the_other_side() {
    for server in servers() {
        let mappings = json!({"properties": {"id": {"type": "long"}, "name": {"type": "keyword"}}});
        let many: Vec<Value> = (0..3000)
            .map(|id| json!({"id": id, "name": format!("n{id}")}))
            .collect();
        server.index("join-many", 1, mappings.clone(), &many).await;
        server
            .index(
                "join-few",
                1,
                mappings,
                &[json!({"id": 7}), json!({"id": 9})],
            )
            .await;
        let e = server.engine("joins").await;
        assert_eq!(
            e.run(
                "SELECT m.name FROM \"join-many\" m JOIN \"join-few\" f ON m.id = f.id \
                 ORDER BY m.id"
            )
            .await,
            ["n7", "n9"]
        );
        let sent = e.sent();
        assert!(
            sent.iter().any(|body| body.contains("\"terms\"")),
            "a dynamic filter in {sent:?}"
        );
    }
}

#[tokio::test]
async fn failures_name_their_cause() {
    let refused = ElasticsearchConfig::new("http://127.0.0.1:1");
    let error = ElasticsearchCatalog::connect("down", refused)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("'down'") && error.contains("127.0.0.1:1"),
        "{error}"
    );
    for server in servers() {
        let long = json!({"type": "long"});
        server
            .index(
                "failures",
                1,
                json!({"_source": {"enabled": false}, "properties": {"n": long}}),
                &[json!({"n": 1})],
            )
            .await;
        let e = server.engine("failures").await;
        let error = e.try_run("SELECT n FROM failures").await.unwrap_err();
        assert!(error.contains("_source is disabled"), "{error}");
        let error = e
            .try_run("INSERT INTO failures VALUES (1)")
            .await
            .unwrap_err();
        assert!(!error.is_empty());
    }
}

#[tokio::test]
async fn elasticsearch_credentials() {
    for server in servers() {
        if server.opensearch {
            // Runs without its security plugin.
            continue;
        }
        let mut config = server.config();
        config.password = Some("hunter2".into());
        let error = ElasticsearchCatalog::connect("denied", config.clone())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("security_exception"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");

        let mappings = json!({"properties": {"n": {"type": "long"}}});
        for index in ["keys-open", "keys-closed"] {
            server
                .index(index, 1, mappings.clone(), &[json!({"n": 1})])
                .await;
        }
        // What docs/connectors/elasticsearch.md tells to grant.
        let key = server
            .call(
                Method::POST,
                "/_security/api_key",
                json!({"name": "arneb-test", "expiration": "1h", "role_descriptors": {"arneb": {
                    "cluster": ["monitor"],
                    "indices": [{"names": ["keys-open"],
                                 "privileges": ["read", "view_index_metadata"]}],
                }}}),
            )
            .await;
        config.user = None;
        config.password = Some(key["encoded"].as_str().unwrap().into());
        let e = Engine::new("api_key", config).await;
        assert_eq!(e.run("SELECT n FROM \"keys-open\"").await, ["1"]);
        let schema = e.catalog.schema("default").await.unwrap();
        assert_eq!(schema.try_table_names().await.unwrap(), ["keys-open"]);
        let error = e
            .try_run("SELECT n FROM \"keys-closed\"")
            .await
            .unwrap_err();
        assert!(error.contains("not found"), "{error}");
    }
}

/// Milliseconds since 1970 as text: not every version takes a negative
/// number for a time.
fn iso(millis: i64) -> String {
    let at = timestamp_ms_to_datetime(millis).unwrap();
    at.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Who computed a query.
#[derive(Debug, Clone, Copy, PartialEq)]
enum By {
    Server,
    Arneb,
    /// The server first, then Arneb because of what the answer showed.
    Both,
}

/// Runs each query with and without pushdown and compares the rows.
async fn compare(server: &Server, name: &str, cases: &[(&str, By)]) {
    let e = server.engine(name).await;
    let plain = server.plain_engine(&format!("{name}_plain")).await;
    let mut wrong = Vec::new();
    for (sql, expected) in cases {
        e.sent();
        let mut pushed = e.try_run(sql).await;
        let sent = e.sent();
        let scanned = sent.iter().any(|body| body.contains("\"_doc\""));
        let asked = sent.iter().any(|body| !body.contains("\"_doc\""));
        let by = match (asked, scanned) {
            (true, false) => By::Server,
            (true, true) => By::Both,
            _ => By::Arneb,
        };
        let mut here = plain.try_run(sql).await;
        assert!(plain.sent().iter().all(|body| body.contains("\"_doc\"")));
        if !sql.contains("ORDER BY") {
            for rows in [&mut pushed, &mut here].into_iter().flatten() {
                rows.sort();
            }
        }
        // The two catalogs have different names in their errors.
        let same = match (&pushed, &here) {
            (Ok(a), Ok(b)) => a == b,
            (Err(a), Err(b)) => a.contains("isArray") && b.contains("isArray"),
            _ => false,
        };
        if !same || by != *expected {
            wrong.push(format!("{sql}\n  {by:?}: {pushed:?}\n  Arneb: {here:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn aggregates_are_what_arneb_computes() {
    for server in servers() {
        let mappings = json!({"properties": {
            "k": {"type": "keyword"}, "b": {"type": "boolean"},
            "i": {"type": "integer"}, "l": {"type": "long"}, "big": {"type": "long"},
            "d": {"type": "double"}, "f": {"type": "float"},
            "at": {"type": "date"}, "ns": {"type": "date_nanos"}, "ip": {"type": "ip"},
            "t": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 8}}},
            "long": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 8}}},
            "cut": {"type": "keyword", "ignore_above": 5},
            "many": {"type": "long"}, "tags": {"type": "keyword"}, "id": {"type": "keyword"},
            "bare": {"type": "long", "doc_values": false},
            "none": {"type": "long"},
        }});
        // More documents than groups in one answer.
        let docs: Vec<Value> = (0..10_050i64)
            .map(|n| {
                let mut doc = json!({
                    "k": (["a", "b", "", "é"][n as usize % 4]), "b": n % 3 == 0,
                    "i": n - 5000, "l": n * 1_000_003, "big": (1i64 << 53) + n,
                    "d": n as f64 / 7.0, "f": 0.5, "ip": format!("10.0.0.{}", n % 5),
                    "at": iso((n - 2000) * 40_000_001), "ns": "2026-01-01T00:00:00.000000001Z",
                    "t": format!("w {}", n % 6), "long": "short", "cut": "abc",
                    "many": 1, "tags": "x", "id": n.to_string(), "bare": n,
                });
                match n {
                    7 => doc = json!({}),
                    8 => doc["long"] = "longer than eight".into(),
                    9 => {
                        doc["cut"] = "abcdefg".into();
                        doc["many"] = json!([1, 2]);
                        doc["tags"] = json!(["x", "y"]);
                    }
                    _ => {}
                }
                doc
            })
            .collect();
        server.index("aggregates", 3, mappings, &docs).await;
        use By::{Arneb, Both, Server as Pushed};
        let cases = [
            ("SELECT count(*) FROM aggregates WHERE k = 'a'", Pushed),
            (
                "SELECT count(1), count(k), count(none) FROM aggregates",
                Pushed,
            ),
            ("SELECT k, count(*) FROM aggregates GROUP BY k", Pushed),
            ("SELECT DISTINCT k FROM aggregates", Pushed),
            (
                "SELECT b, k, t, ip, count(*), sum(i), avg(i), min(i), max(i) FROM aggregates \
                 WHERE i > -4000 AND k <> 'a' GROUP BY b, k, t, ip",
                Pushed,
            ),
            (
                "SELECT sum(i), avg(i), sum(l), min(l), max(l), min(d), max(d), min(at), max(at), \
                 sum(none), min(none), avg(none) FROM aggregates",
                Pushed,
            ),
            (
                "SELECT sum(i), min(at), count(*) FROM aggregates WHERE k = 'zz'",
                Pushed,
            ),
            (
                "SELECT k, count(*) FROM aggregates WHERE k = 'zz' GROUP BY k",
                Pushed,
            ),
            (
                "SELECT none, count(*) FROM aggregates GROUP BY none",
                Pushed,
            ),
            (
                "SELECT count(*) FROM aggregates WHERE k = 'a' AND i BETWEEN 5 AND 50",
                Pushed,
            ),
            (
                "SELECT count(*) FROM aggregates WHERE at >= TIMESTAMP '1970-01-02 00:00:00' \
                 AND at < TIMESTAMP '1970-02-01 00:00:00'",
                Pushed,
            ),
            (
                "SELECT date_trunc('day', at), count(*), max(i) FROM aggregates GROUP BY 1",
                Pushed,
            ),
            (
                "SELECT date_trunc('hour', at) h, count(*) FROM aggregates WHERE i < 0 GROUP BY 1 ORDER BY h",
                Pushed,
            ),
            (
                "SELECT date_trunc('week', at), count(*) FROM aggregates GROUP BY 1",
                Pushed,
            ),
            (
                "SELECT date_trunc('month', at), k, count(*) FROM aggregates GROUP BY 1, 2",
                Pushed,
            ),
            (
                "SELECT date_trunc('quarter', at), count(*) FROM aggregates GROUP BY 1",
                Pushed,
            ),
            (
                "SELECT date_trunc('year', at), count(*) FROM aggregates GROUP BY 1",
                Pushed,
            ),
            (
                "SELECT k, count(*) c FROM aggregates GROUP BY k HAVING count(*) > 2512 ORDER BY k",
                Pushed,
            ),
            // The answer shows that it is not exact.
            ("SELECT sum(big) FROM aggregates WHERE i < -4990", Both),
            ("SELECT min(big), max(big) FROM aggregates", Both),
            ("SELECT id, count(*) FROM aggregates GROUP BY id", Both),
            ("SELECT long, count(*) FROM aggregates GROUP BY long", Both),
            ("SELECT count(long) FROM aggregates", Both),
            ("SELECT many, count(*) FROM aggregates GROUP BY many", Both),
            ("SELECT sum(many) FROM aggregates", Both),
            ("SELECT count(*) FROM aggregates WHERE tags = 'x'", Both),
            // Without the document with several values.
            ("SELECT sum(many) FROM aggregates WHERE i > 0", Pushed),
            (
                "SELECT long, count(*) FROM aggregates WHERE i > 0 GROUP BY long",
                Pushed,
            ),
            // Known not to be exact.
            ("SELECT sum(d) FROM aggregates WHERE i < -4990", Arneb),
            (
                "SELECT d, count(*) FROM aggregates WHERE i < -4990 GROUP BY d",
                Arneb,
            ),
            ("SELECT f, max(f) FROM aggregates GROUP BY f", Arneb),
            ("SELECT ns, count(*) FROM aggregates GROUP BY ns", Arneb),
            ("SELECT max(ns) FROM aggregates", Arneb),
            ("SELECT min(k), max(ip) FROM aggregates", Arneb),
            (
                "SELECT count(DISTINCT k) FROM aggregates WHERE i + 0 > 0",
                Arneb,
            ),
            ("SELECT count(*) FROM aggregates WHERE k LIKE 'a%'", Arneb),
            ("SELECT count(*) FROM aggregates WHERE bare = 3", Arneb),
            ("SELECT sum(bare) FROM aggregates", Arneb),
            (
                "SELECT date_trunc('second', at), count(*) FROM aggregates GROUP BY 1",
                Arneb,
            ),
        ];
        compare(&server, "aggregates", &cases).await;
        // Elasticsearch names the fields it cut, OpenSearch does not.
        let cut = if server.opensearch { Arneb } else { Both };
        compare(
            &server,
            "aggregates_cut",
            &[("SELECT cut, count(*) FROM aggregates GROUP BY cut", cut)],
        )
        .await;
    }
}

#[tokio::test]
async fn the_first_rows_are_what_arneb_sorts() {
    for server in servers() {
        let mappings = json!({"properties": {
            "n": {"type": "integer"}, "k": {"type": "keyword"}, "b": {"type": "boolean"},
            "l": {"type": "long"}, "end": {"type": "integer"}, "lend": {"type": "long"},
            "zero": {"type": "date_nanos"}, "last": {"type": "date_nanos"},
            "d": {"type": "double"}, "f": {"type": "float"}, "at": {"type": "date"},
            "ns": {"type": "date_nanos"}, "ip": {"type": "ip"},
            "t": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 8}}},
        }});
        let docs: Vec<Value> = (0..300i64)
            .map(|n| match n % 50 {
                0 => json!({"n": n}),
                _ => json!({
                    "n": n, "k": format!("{}é{}", ["B", "a", "😀"][n as usize % 3], n), "b": n % 2 == 0,
                    "l": n - 100, "d": n as f64 - 150.5, "f": n, "ip": "::1", "t": n.to_string(),
                    "end": if n < 290 { n } else { i32::MAX.into() },
                    "lend": if n > 20 { n } else { i64::MIN },
                    "zero": if n > 20 { "2026-01-01T00:00:00Z" } else { "1970-01-01T00:00:00Z" },
                    "last": if n > 20 { "2026-01-01T00:00:00Z" } else { "2262-04-11T23:47:16.854775807Z" },
                    "at": n * 86_400_000_000i64 - 1, "ns": format!("2026-01-01T00:00:00.{n:09}Z"),
                }),
            })
            .collect();
        server.index("top", 3, mappings, &docs).await;
        use By::{Arneb, Both, Server as Pushed};
        let mut cases = vec![
            ("SELECT * FROM top ORDER BY n LIMIT 5".to_string(), Pushed),
            (
                "SELECT _id, n FROM top WHERE b ORDER BY n DESC LIMIT 7".into(),
                Pushed,
            ),
            (
                "SELECT n FROM top WHERE at >= DATE '1980-01-01' ORDER BY at, n LIMIT 7".into(),
                Pushed,
            ),
            (
                "SELECT n + 1, k FROM top ORDER BY n DESC LIMIT 3".into(),
                Pushed,
            ),
            (
                "SELECT n FROM top WHERE n < 0 ORDER BY n LIMIT 3".into(),
                Pushed,
            ),
            ("SELECT n FROM top ORDER BY f, n LIMIT 3".into(), Arneb),
            ("SELECT n FROM top ORDER BY ip, n LIMIT 3".into(), Arneb),
            ("SELECT n FROM top ORDER BY t, n LIMIT 3".into(), Arneb),
            ("SELECT n FROM top ORDER BY d, n LIMIT 3".into(), Arneb),
            ("SELECT n FROM top ORDER BY _id LIMIT 3".into(), Arneb),
            (
                "SELECT n FROM top WHERE k LIKE 'a%' ORDER BY n LIMIT 3".into(),
                Arneb,
            ),
            // NULL sorts as the largest or smallest integer, which some have.
            (
                "SELECT n FROM top ORDER BY end DESC NULLS FIRST, n LIMIT 10".into(),
                Both,
            ),
            (
                "SELECT n FROM top ORDER BY lend NULLS FIRST, n LIMIT 10".into(),
                Both,
            ),
        ];
        // As is 1970 for a `date_nanos`, or its last nanosecond.
        for (key, order) in [
            ("zero", "ASC NULLS FIRST"),
            ("zero", "DESC NULLS LAST"),
            ("last", "DESC NULLS FIRST"),
            ("last", "ASC NULLS LAST"),
        ] {
            for limit in [1, 10, 297] {
                cases.push((
                    format!("SELECT n FROM top ORDER BY {key} {order}, n LIMIT {limit}"),
                    match limit {
                        _ if server.opensearch => Arneb,
                        // Without a tie in the first rows no check is needed.
                        1 if order.ends_with("LAST") => Pushed,
                        10 if order.ends_with("LAST") => Pushed,
                        _ => Both,
                    },
                ));
            }
        }
        for key in ["k", "b", "l", "at", "ns"] {
            // OpenSearch can miss rows in an order by `date_nanos`.
            let by = match key {
                "ns" if server.opensearch => Arneb,
                _ => Pushed,
            };
            for order in [
                "ASC NULLS FIRST",
                "ASC NULLS LAST",
                "DESC NULLS FIRST",
                "DESC NULLS LAST",
            ] {
                cases.push((
                    format!("SELECT n, {key} FROM top ORDER BY {key} {order}, n LIMIT 20"),
                    by,
                ));
            }
        }
        // To where the rows without a value are.
        cases.push((
            "SELECT n, l FROM top ORDER BY l, n LIMIT 297".into(),
            Pushed,
        ));
        cases.push(("SELECT n, d FROM top ORDER BY n, d LIMIT 9".into(), Pushed));
        let cases: Vec<(&str, By)> = cases.iter().map(|(sql, by)| (sql.as_str(), *by)).collect();
        compare(&server, "top", &cases).await;

        // An alias with an index that lacks the field.
        let other = json!({"properties": {"n": {"type": "integer"}}});
        server
            .index("top-other", 1, other, &[json!({"n": -1})])
            .await;
        server
            .call(
                Method::POST,
                "/_aliases",
                json!({"actions": [{"add": {"indices": ["top", "top-other"], "alias": "tops"}}]}),
            )
            .await;
        compare(
            &server,
            "tops",
            &[
                (
                    "SELECT n, k FROM tops ORDER BY k NULLS FIRST, n LIMIT 3",
                    Pushed,
                ),
                (
                    "SELECT k, count(*), sum(l) FROM tops WHERE n < 9 GROUP BY k",
                    Pushed,
                ),
            ],
        )
        .await;
    }
}

/// On a cluster each worker computes its share. The first partition has the
/// server's answer, and the others must add nothing to it.
#[tokio::test]
async fn partial_operations_add_up() {
    for server in servers() {
        let docs: Vec<Value> = (0..40).map(|n| json!({"n": n, "k": "a"})).collect();
        let mappings = json!({"properties": {"n": {"type": "integer"}, "k": {"type": "keyword"}}});
        server.index("partial", 2, mappings, &docs).await;
        let mut config = server.config();
        config.split_min_rows = 1;
        let e = Engine::new(
            if server.opensearch {
                "part_os"
            } else {
                "part_es"
            },
            config,
        )
        .await;
        let source = e.source("partial").await;
        assert_eq!(source.partition_count(), 2);
        let schema = source.schema();
        let col = |index: usize| PlanExpr::Column {
            index,
            name: schema[index].name.clone(),
            span: None,
        };
        let n = schema.iter().position(|c| c.name == "n").unwrap();
        let k = schema.iter().position(|c| c.name == "k").unwrap();
        let call = |name: &str, arg: PlanExpr| PlanExpr::Function {
            name: name.into(),
            args: vec![arg],
            distinct: false,
            order_by: None,
            span: None,
        };
        let double = PlanExpr::Cast {
            expr: Box::new(col(n)),
            data_type: DataType::Float64,
            span: None,
        };
        let info = |data_type| ColumnInfo {
            name: "a".into(),
            data_type,
            nullable: true,
        };
        let aggregates = [
            call("COUNT", col(n)),
            call("SUM", col(n)),
            call("SUM", double),
            call("MAX", col(n)),
        ];
        let types = [
            DataType::Int64,
            DataType::Int64,
            DataType::Float64,
            DataType::Int32,
        ];
        let rows = |source: Arc<dyn DataSource>| async move {
            let mut found = Vec::new();
            for partition in 0..source.partition_count() {
                let scan = source
                    .scan(&ScanContext::default(), partition)
                    .await
                    .unwrap();
                let batches: Vec<RecordBatch> = scan.map(|b| b.unwrap()).collect().await;
                found.push(render(&batches));
            }
            found
        };
        let request = |group_by, output_schema| AggregatePushdown {
            group_by,
            aggregates: &aggregates,
            filters: &[],
            output_schema,
            partial: true,
        };
        let output = types.clone().map(info);
        let global = source.pushdown_aggregate(&request(&[], &output)).unwrap();
        assert_eq!(
            rows(global).await,
            [["40|780|780.0|39"], ["0|NULL|NULL|NULL"]]
        );
        let keys = [col(k)];
        let output: Vec<_> = [schema[k].clone()]
            .into_iter()
            .chain(output.clone())
            .collect();
        let grouped = source.pushdown_aggregate(&request(&keys, &output)).unwrap();
        assert_eq!(rows(grouped).await, [vec!["a|40|780|780.0|39"], vec![]]);

        let top = source
            .pushdown_topn(&TopNPushdown {
                projection: &[n],
                output_schema: &schema[n..=n],
                order_by: &[SortExpr {
                    expr: col(n),
                    asc: false,
                    nulls_first: false,
                }],
                filters: &[],
                limit: 2,
                partial: true,
            })
            .unwrap();
        assert_eq!(rows(top).await, [vec!["39", "38"], vec![]]);
        let properties = e.table("partial").await.properties();
        assert_eq!(properties[TOPN_ORDERED_COLUMNS], format!("{k},{n}"));
    }
}
