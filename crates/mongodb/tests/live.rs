//! Tests against a real MongoDB, skipped without `ARNEB_TEST_MONGODB_URL`:
//!
//! ```text
//! docker compose up -d --wait mongodb
//! ARNEB_TEST_MONGODB_URL=mongodb://127.0.0.1:27018 cargo test -p arneb-mongodb --test live
//! ```
//!
//! A test writes its own database, `arneb_<test>`. The server of
//! `docker-compose.yml` has the user `arneb` with the password `arneb-dev`.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arneb_catalog::{CatalogManager, CatalogProvider, TableProvider};
use arneb_common::error::CatalogError;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_common::types::TableReference;
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema, MemoryTable};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_execution::{DataSource, ScanContext};
use arneb_mongodb::{MongodbCatalog, MongodbConfig};
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use bson::oid::ObjectId;
use bson::spec::BinarySubtype;
use bson::{doc, Binary, Bson, DateTime, Decimal128, Document};
use futures::StreamExt;
use mongodb::{Client, Database};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

const USER: &str = "arneb";
const PASSWORD: &str = "arneb-dev";

fn url() -> Option<String> {
    let url = std::env::var("ARNEB_TEST_MONGODB_URL").ok();
    if url.is_none() {
        eprintln!("no ARNEB_TEST_MONGODB_URL; skipping");
    }
    url
}

fn config(url: &str) -> MongodbConfig {
    let mut config = MongodbConfig::new(url);
    config.user = Some(USER.into());
    config.password = Some(PASSWORD.into());
    config
}

/// The `arneb::mongodb` events: what each catalog asked for.
#[derive(Default)]
struct Sent {
    catalog: String,
    partition: String,
    command: String,
    filter: String,
    projection: String,
}

impl Visit for Sent {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let to = match field.name() {
            "catalog" => &mut self.catalog,
            "partition" => &mut self.partition,
            "command" => &mut self.command,
            "filter" => &mut self.filter,
            "projection" => &mut self.projection,
            _ => return,
        };
        *to = format!("{value:?}").trim_matches('"').to_string();
    }
}

fn events() -> &'static Mutex<Vec<Sent>> {
    static EVENTS: OnceLock<Mutex<Vec<Sent>>> = OnceLock::new();
    EVENTS.get_or_init(|| {
        struct Capture;
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() == "arneb::mongodb" {
                    let mut sent = Sent::default();
                    event.record(&mut sent);
                    events().lock().unwrap().push(sent);
                }
            }
        }
        let _ =
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Capture));
        Mutex::default()
    })
}

/// The engine with one catalog, which has the name of its test: that keeps
/// what tests running at the same time send apart.
struct Engine {
    name: String,
    db: Database,
    catalog: MongodbCatalog,
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
}

impl Engine {
    /// `None` without a server.
    async fn new(test: &str) -> Option<Self> {
        Self::with(test, |_| {}).await
    }

    async fn with(test: &str, change: impl FnOnce(&mut MongodbConfig)) -> Option<Self> {
        events();
        let url = url()?;
        let (scheme, rest) = url.split_once("://").unwrap();
        let writer = Client::with_uri_str(format!("{scheme}://{USER}:{PASSWORD}@{rest}"))
            .await
            .unwrap();
        let name = format!("arneb_{test}");
        let db = writer.database(&name);
        db.drop().await.unwrap();
        let mut config = config(&url);
        change(&mut config);
        let catalog = MongodbCatalog::connect(&name, config).await.unwrap();
        let catalogs = CatalogManager::new(&name, &name);
        let connectors = ConnectorRegistry::new();
        connectors.register(name.clone(), Arc::new(catalog.connector_factory()));
        catalogs.register_catalog(name.clone(), Arc::new(catalog.clone()));
        Some(Self {
            name,
            db,
            catalog,
            catalogs,
            connectors,
        })
    }

    async fn insert(&self, collection: &str, documents: Vec<Document>) {
        self.db
            .collection(collection)
            .insert_many(documents)
            .await
            .unwrap();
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

    /// What was sent since the last call.
    fn sent(&self) -> Vec<Sent> {
        let mut all = events().lock().unwrap();
        let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|s| s.catalog == self.name);
        *all = rest;
        mine
    }

    async fn table(&self, name: &str) -> Arc<dyn TableProvider> {
        let schema = self.catalog.schema(&self.name).await.unwrap();
        schema.table(name).await.unwrap()
    }

    async fn types(&self, name: &str) -> Vec<String> {
        self.table(name)
            .await
            .schema()
            .iter()
            .map(|c| format!("{} {}", c.name, c.data_type))
            .collect()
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

fn decimal(text: &str) -> Decimal128 {
    text.parse().unwrap()
}

fn id(n: u32) -> ObjectId {
    ObjectId::parse_str(format!("65a1b2c3d4e5f607{n:08x}")).unwrap()
}

#[tokio::test]
async fn values_are_read_exactly() {
    let Some(e) = Engine::new("values").await else {
        return;
    };
    let at = DateTime::from_millis(1_767_225_600_123);
    let bytes = Binary {
        subtype: BinarySubtype::Generic,
        bytes: b"ab".to_vec(),
    };
    e.insert(
        "values",
        vec![
            doc! {
                "_id": id(1), "b": true, "i": 1, "big": i64::MAX, "d": 0.1, "dec": decimal("12.30"),
                "s": "é", "at": at, "bin": bytes, "mixed": "text", "never": Bson::Null,
                "o": {"city": "Taipei", "zip": 100}, "tags": ["a", "b"],
                "items": [{"sku": "x", "n": 1}, {"sku": "y", "n": 2.5}], "re": Bson::MinKey,
            },
            doc! {"_id": id(2), "i": 2.0, "dec": decimal("-0.001"), "mixed": 7, "tags": []},
            doc! {"_id": id(3), "o": {"city": Bson::Null}, "mixed": {"a": [1, id(9)]}, "late": 1},
        ],
    )
    .await;
    assert_eq!(
        e.types("values").await,
        [
            "_id Utf8",
            "b Boolean",
            // A number written by the shell is a double.
            "i Float64",
            "big Int64",
            "d Float64",
            "dec Decimal128(38, 3)",
            "s Utf8",
            "at Timestamp(Microsecond)",
            "bin Binary",
            "mixed Json",
            "never Json",
            "o Struct(city: Utf8, zip: Int64)",
            "tags List(Utf8)",
            "items List(Struct(sku: Utf8, n: Float64))",
            "re Json",
            "late Int64",
        ]
    );
    assert_eq!(
        e.run("SELECT * FROM \"values\" ORDER BY _id").await,
        [
            "65a1b2c3d4e5f60700000001|true|1.0|9223372036854775807|0.1|12.300|é|\
             2026-01-01T00:00:00.123|6162|\"text\"|NULL|{city: Taipei, zip: 100}|[a, b]|\
             [{sku: x, n: 1.0}, {sku: y, n: 2.5}]|{\"$minKey\":1}|NULL",
            "65a1b2c3d4e5f60700000002|NULL|2.0|NULL|NULL|-0.001|NULL|NULL|NULL|7|NULL|NULL|[]|\
             NULL|NULL|NULL",
            "65a1b2c3d4e5f60700000003|NULL|NULL|NULL|NULL|NULL|NULL|NULL|NULL|\
             {\"a\":[1,{\"$oid\":\"65a1b2c3d4e5f60700000009\"}]}|NULL|{city: NULL, zip: NULL}|\
             NULL|NULL|NULL|1",
        ]
    );
    assert_eq!(
        e.run(
            "SELECT o.city, tags[1], sku, json_extract_scalar(mixed, '$.a[0]') \
             FROM \"values\" LEFT JOIN UNNEST(items) AS item ON true ORDER BY _id, 3"
        )
        .await,
        [
            "Taipei|a|x|NULL",
            "Taipei|a|y|NULL",
            "NULL|NULL|NULL|NULL",
            "NULL|NULL|NULL|1"
        ]
    );
}

/// Every predicate selects the same rows whether the server narrows the
/// documents down or Arneb filters all of them.
#[tokio::test]
async fn pushed_filters_lose_no_rows() {
    let Some(e) = Engine::new("filters").await else {
        return;
    };
    let mut documents = Vec::new();
    let texts = ["", "A", "a", "b", "é", "a\0b", "null"];
    let doubles = [
        f64::NAN,
        f64::INFINITY,
        -0.0,
        0.0,
        1.5,
        0.1,
        -2.0,
        f64::NEG_INFINITY,
    ];
    let instants = [-1, 0, 1, 1000, 1_767_225_600_123, 86_400_000];
    for n in 0..60_usize {
        let mut document = doc! {"_id": id(n as u32), "n": n as i32};
        // Each field is there, null or missing.
        let mut put = |name: &str, i: usize, value: Bson| match i % 5 {
            0 => {}
            1 => {
                document.insert(name, Bson::Null);
            }
            _ => {
                document.insert(name, value);
            }
        };
        put("i", n, Bson::Int64(n as i64 % 7 - 3));
        put("x", n + 1, Bson::Double(doubles[n % doubles.len()]));
        put("dec", n + 2, decimal(&format!("{}.5", n % 4)).into());
        put("s", n + 3, texts[n % texts.len()].into());
        put(
            "at",
            n + 4,
            DateTime::from_millis(instants[n % instants.len()]).into(),
        );
        put("ok", n / 2, (n % 3 == 0).into());
        put("tags", n / 3, vec![Bson::Null, "a".into()].into());
        put("j", n / 2, if n % 2 == 0 { 1.into() } else { "1".into() });
        put("ref", n, id(n as u32 % 4).into());
        put(
            "o",
            n / 2,
            doc! {"City": texts[n % texts.len()], "n": {"v": n as i32 % 3}}.into(),
        );
        put("a.b", n, Bson::Int32(n as i32 % 3));
        put(
            "u",
            n,
            if n % 2 == 0 {
                Bson::Undefined
            } else {
                5.into()
            },
        );
        documents.push(document);
    }
    e.insert("t", documents).await;
    let all: Vec<usize> = (0..e.table("t").await.schema().len()).collect();
    assert_eq!(all.len(), 14);

    let ref1 = id(1);
    let predicates: Vec<(String, bool)> = [
        ("i = 2", true),
        ("i <> 2", true),
        ("i > -1", true),
        ("NOT i > -1", true),
        ("i = 2.0", true),
        ("i < 1.5", true),
        ("i IN (1, 2, NULL)", true),
        ("i NOT IN (1, 2)", true),
        ("i NOT IN (1, NULL)", false),
        ("i BETWEEN -1 AND 1", true),
        ("i NOT BETWEEN -1 AND 1", true),
        ("i IS NULL", true),
        ("i IS NOT NULL", true),
        ("i = 1 OR i IS NULL", true),
        ("NOT (i = 1 AND ok)", true),
        ("x = 0e0", true),
        ("x <> 0e0", true),
        ("x < 1.5e0", true),
        ("NOT x < 1.5e0", true),
        ("x = 0.1", true),
        ("x <= 0.1", true),
        ("x IN (0.1, 1.5)", true),
        ("x > 1", true),
        ("x NOT BETWEEN -5e0 AND 1e0", true),
        ("x = nan()", false),
        ("dec = 1.5", true),
        ("dec > 1.49", true),
        ("dec IN (0.5, 2.50)", true),
        ("s = 'a'", true),
        ("s <> 'a'", true),
        ("s >= 'a'", true),
        ("s < 'é'", true),
        ("s = ''", true),
        ("s NOT IN ('a', 'b')", true),
        ("s LIKE 'a%'", false),
        ("at = TIMESTAMP '1970-01-01 00:00:00.001'", true),
        ("at < TIMESTAMP '1970-01-01 00:00:00.0005'", true),
        ("at >= TIMESTAMP '1970-01-01 00:00:00.0005'", true),
        ("at <> TIMESTAMP '1970-01-01 00:00:00.0005'", false),
        ("at >= DATE '1970-01-02'", true),
        ("ok", true),
        ("NOT ok", true),
        ("ok = false", true),
        ("tags IS NULL", true),
        ("tags IS NOT NULL", true),
        ("j IS NOT NULL", true),
        ("j = json_parse('1')", false),
        ("u IS NULL", true),
        ("u IS NOT NULL", true),
        ("o IS NOT NULL", true),
        ("o.city = 'a'", true),
        ("o.city IS NULL", true),
        ("o.n.v > 0", true),
        ("NOT o.n.v > 0", true),
        ("\"a.b\" = 1", false),
        ("_id = 'x'", false),
    ]
    .map(|(sql, pushed)| (sql.to_string(), pushed))
    .into_iter()
    .chain([
        (format!("ref = '{ref1}'"), true),
        (format!("ref <> '{ref1}'"), true),
        (format!("_id > '{}'", id(30)), true),
        (format!("ref = '{}'", ref1.to_hex().to_uppercase()), false),
    ])
    .collect();
    for (predicate, pushed) in predicates {
        e.sent();
        let rows = e
            .run(&format!("SELECT n FROM t WHERE {predicate} ORDER BY n"))
            .await;
        let sent = e.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0].filter != "{}",
            pushed,
            "{predicate}: {}",
            sent[0].filter
        );
        // The projection of the condition hides it from the scan.
        let wanted = e
            .run(&format!(
                "SELECT n FROM (SELECT n, ({predicate}) AS keep, row_number() OVER () AS r FROM t) \
                 WHERE keep AND r > 0 ORDER BY n"
            ))
            .await;
        assert_eq!(e.sent()[0].filter, "{}", "{predicate}");
        assert_eq!(rows, wanted, "{predicate}: {}", sent[0].filter);
    }
}

#[tokio::test]
async fn only_the_columns_asked_for_are_sent() {
    let Some(e) = Engine::new("projection").await else {
        return;
    };
    e.insert(
        "t",
        vec![
            doc! {"_id": 1, "a": 1, "b": "x", "c.d": 2, "$e": 3},
            doc! {"_id": 2},
        ],
    )
    .await;
    e.sent();
    assert_eq!(e.run("SELECT b FROM t WHERE a = 1").await, ["x"]);
    let sent = e.sent().remove(0);
    assert_eq!(sent.projection, "{ \"a\": 1, \"b\": 1, \"_id\": 0 }");
    // A projection cannot name these fields.
    assert_eq!(
        e.run("SELECT \"c.d\", \"$e\" FROM t WHERE a = 1").await,
        ["2|3"]
    );
    assert_eq!(e.sent().remove(0).projection, "");

    assert_eq!(e.run("SELECT count(*) FROM t").await, ["2"]);
    let sent = e.sent().remove(0);
    assert_eq!(sent.command, "aggregate", "{}", sent.projection);
    assert_eq!(e.run("SELECT count(*) FROM t WHERE a IS NULL").await, ["1"]);
    assert_eq!(e.run("SELECT 1 FROM t LIMIT 1").await, ["1"]);
    assert_eq!(e.run("SELECT _id FROM t LIMIT 1").await.len(), 1);
}

#[tokio::test]
async fn a_collection_is_divided_without_losing_ids_of_other_types() {
    let Some(e) = Engine::with("splits", |c| {
        c.split_min_rows = 500;
        c.max_splits = 4;
    })
    .await
    else {
        return;
    };
    let documents = |ids: Vec<Bson>| -> Vec<Document> {
        ids.into_iter().map(|id| doc! {"_id": id, "n": 1}).collect()
    };
    e.insert("ids", documents((0..5000).map(|n| id(n).into()).collect()))
        .await;
    e.insert("numbers", documents((0..5000).map(Bson::Int32).collect()))
        .await;
    for name in ["ids", "numbers"] {
        // The sample may or may not have these. MongoDB compares neither with
        // the others, so a range would not have them.
        e.insert(
            name,
            documents(vec!["text".into(), true.into(), DateTime::MIN.into()]),
        )
        .await;
        let source = e.source(name).await;
        assert_eq!(source.partition_count(), 4);
        let mut sizes = Vec::new();
        for partition in 0..4 {
            let mut stream = source
                .scan(&ScanContext::default(), partition)
                .await
                .unwrap();
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                // Those three do not fit the column.
                match batch {
                    Ok(batch) => rows += batch.num_rows(),
                    Err(e) => assert!(partition == 0 && e.to_string().contains("'_id'"), "{e}"),
                }
            }
            sizes.push(rows);
        }
        assert!(sizes[1..].iter().all(|n| *n > 100), "{sizes:?}");
        e.sent();
        assert_eq!(
            e.run(&format!("SELECT count(*), sum(n) FROM {name}")).await,
            ["5003|5003"]
        );
        assert_eq!(
            e.run(&format!("SELECT count(*) FROM {name}")).await,
            ["5003"]
        );
        let sent = e.sent();
        // The bare count is one command, the other query one for each range.
        assert_eq!(sent.len(), 5);
        assert!(sent
            .iter()
            .any(|s| s.partition == "3" && s.filter.contains("$gte")));
    }
}

#[tokio::test]
async fn a_value_of_another_type_is_an_error() {
    let Some(e) = Engine::with("misfit", |c| c.schema_sample_size = 4).await else {
        return;
    };
    let mut documents: Vec<Document> = (0..10).map(|n| doc! {"_id": n, "v": n, "w": 1}).collect();
    documents[5] = doc! {"_id": 5, "v": "five", "w": 1};
    e.insert("t", documents).await;
    let error = e.try_run("SELECT v FROM t").await.unwrap_err();
    for part in ["'v'", "BIGINT", "string", "schema_sample_size", "_schema"] {
        assert!(error.contains(part), "{error}");
    }
    // Neither a query that does not read the field nor one that leaves the
    // document out fails.
    assert_eq!(e.run("SELECT sum(w) FROM t").await, ["10"]);
    assert_eq!(
        e.run("SELECT v FROM t WHERE v > 7 ORDER BY v").await,
        ["8", "9"]
    );

    // With a larger sample the field is JSON.
    let wide = Engine {
        catalog: MongodbCatalog::connect(&e.name, config(&url().unwrap()))
            .await
            .unwrap(),
        ..e
    };
    assert_eq!(wide.types("t").await[1], "v Json");
}

#[tokio::test]
async fn columns_can_be_declared_as_for_trino() {
    let Some(e) = Engine::new("declared").await else {
        return;
    };
    e.insert(
        "orders",
        vec![doc! {"_id": id(1), "total": 5, "note": 7, "secret": "s"}],
    )
    .await;
    e.insert("empty", vec![doc! {"_id": 1}]).await;
    e.db.collection::<Document>("empty")
        .delete_many(doc! {})
        .await
        .unwrap();
    let declare = |table: &str, fields: Vec<Document>| doc! {"table": table, "fields": fields};
    e.insert(
        "_schema",
        vec![
            declare(
                "orders",
                vec![
                    doc! {"name": "_id", "type": "ObjectId", "hidden": true},
                    doc! {"name": "total", "type": "decimal(10,2)", "hidden": false},
                    doc! {"name": "note", "type": "json", "hidden": false},
                    doc! {"name": "secret", "type": "varchar", "hidden": true},
                    doc! {"name": "tags", "type": "array(varchar)", "hidden": false},
                ],
            ),
            declare("empty", vec![doc! {"name": "n", "type": "bigint"}]),
            declare("bad", vec![doc! {"name": "n", "type": "ipaddress"}]),
        ],
    )
    .await;
    e.insert("bad", vec![doc! {"n": 1}]).await;
    assert_eq!(
        e.run("SELECT * FROM orders WHERE total > 4.5").await,
        ["65a1b2c3d4e5f60700000001|5.00|7|NULL"]
    );
    assert_eq!(e.run("SELECT count(n) FROM empty").await, ["0"]);
    let error = e.try_run("SELECT * FROM bad").await.unwrap_err();
    assert!(error.contains("ipaddress"), "{error}");
    let names = e.catalog.schema(&e.name).await.unwrap().table_names().await;
    assert_eq!(names, ["bad", "empty", "orders"]);
}

#[tokio::test]
async fn views_collations_and_time_series() {
    let Some(e) = Engine::with("kinds", |c| {
        c.split_min_rows = 1;
        c.max_splits = 4;
    })
    .await
    else {
        return;
    };
    let french = doc! {"locale": "fr", "strength": 1};
    e.db.run_command(doc! {"create": "words", "collation": french.clone()})
        .await
        .unwrap();
    e.insert(
        "words",
        vec![doc! {"w": "a"}, doc! {"w": "A"}, doc! {"w": "b"}],
    )
    .await;
    e.db.run_command(doc! {
        "create": "small", "viewOn": "words", "collation": french,
        "pipeline": [{"$match": {"w": "a"}}],
    })
    .await
    .unwrap();
    // The server takes `a` and `A` for equal, SQL does not.
    assert_eq!(
        e.run("SELECT count(w) FROM words WHERE w = 'a'").await,
        ["1"]
    );
    assert_eq!(
        e.run("SELECT count(w) FROM words WHERE w <> 'a'").await,
        ["2"]
    );
    assert_eq!(e.run("SELECT w FROM small ORDER BY w").await, ["A", "a"]);
    assert_eq!(e.run("SELECT count(*) FROM small").await, ["2"]);
    for name in ["words", "small"] {
        assert_eq!(e.source(name).await.partition_count(), 1, "{name}");
    }

    e.db.run_command(doc! {
        "create": "metrics", "timeseries": {"timeField": "at", "metaField": "host"},
    })
    .await
    .unwrap();
    let points = (0..50)
        .map(|n| doc! {"at": DateTime::from_millis(n * 1000), "host": "h", "v": n})
        .collect();
    e.insert("metrics", points).await;
    assert_eq!(
        e.run("SELECT count(*), sum(v) FROM metrics WHERE at >= TIMESTAMP '1970-01-01 00:00:48'")
            .await,
        ["2|97"]
    );
    let names = e.catalog.schema(&e.name).await.unwrap().table_names().await;
    assert_eq!(names, ["metrics", "small", "words"]);

    // Of the `_id`s that make the ranges all have to be there.
    e.insert("plain", (0..50).map(|n| doc! {"v": n}).collect())
        .await;
    assert_eq!(e.source("plain").await.partition_count(), 4);
    assert_eq!(
        e.run("SELECT count(*), sum(v) FROM plain").await,
        ["50|1225"]
    );
}

#[tokio::test]
async fn names_and_empty_collections() {
    let Some(e) = Engine::new("names").await else {
        return;
    };
    e.insert(
        "userEvents",
        vec![doc! {"userId": 1, "Name": "a", "name": "b"}],
    )
    .await;
    assert_eq!(e.run("SELECT userid FROM userevents").await, ["1"]);
    // The engine looks columns up without regard to case.
    assert_eq!(e.run("SELECT * FROM userevents").await.len(), 1);
    let error = e.try_run("SELECT name FROM userevents").await.unwrap_err();
    assert!(error.contains("ambiguous"), "{error}");
    let error = e.try_run("SELECT * FROM missing").await.unwrap_err();
    assert!(error.contains("missing"), "{error}");
    e.db.create_collection("nothing").await.unwrap();
    let error = e.try_run("SELECT * FROM nothing").await.unwrap_err();
    assert!(error.contains("empty"), "{error}");
    let schemas = e.catalog.schema_names().await;
    assert!(schemas.contains(&e.name) && !schemas.contains(&"admin".to_string()));
}

#[tokio::test]
async fn joins_a_table_of_another_catalog() {
    let Some(e) = Engine::new("join").await else {
        return;
    };
    let orders = (0..200)
        .map(|n| doc! {"_id": n, "customer": n % 20, "lines": [{"qty": n % 3}, {"qty": 1}]})
        .collect();
    e.insert("orders", orders).await;
    let columns: Vec<arneb_common::types::ColumnInfo> = [
        ("id", arneb_common::types::DataType::Int64),
        ("name", arneb_common::types::DataType::Utf8),
    ]
    .map(|(name, data_type)| arneb_common::types::ColumnInfo {
        name: name.into(),
        data_type,
        nullable: true,
    })
    .to_vec();
    let batch = RecordBatch::try_new(
        arneb_execution::column_info_to_arrow_schema(&columns),
        vec![
            Arc::new(arrow::array::Int64Array::from(vec![3, 4, 99])),
            Arc::new(arrow::array::StringArray::from(vec!["Ann", "Bo", "Cy"])),
        ],
    )
    .unwrap();
    let catalog = Arc::new(MemoryCatalog::new());
    let schema = Arc::new(MemorySchema::new());
    schema.register_table(
        "customers",
        Arc::new(MemoryTable::new(columns, vec![batch])),
    );
    catalog.register_schema("default", schema);
    e.connectors.register(
        "local",
        Arc::new(MemoryConnectorFactory::new(catalog.clone(), "default")),
    );
    e.catalogs.register_catalog("local", catalog);
    assert_eq!(
        e.run(
            "SELECT c.name, count(DISTINCT o._id), sum(qty) FROM orders o \
             CROSS JOIN UNNEST(o.lines) AS line \
             JOIN local.default.customers c ON c.id = o.customer GROUP BY c.name ORDER BY 1"
        )
        .await,
        ["Ann|10|19", "Bo|10|20"]
    );
}

/// The keys of the small side of a join reach the server.
#[tokio::test]
async fn joins_narrow_the_other_side() {
    let Some(e) = Engine::new("narrow").await else {
        return;
    };
    let many = (0..3000).map(|n| doc! {"_id": n, "n": n % 100}).collect();
    e.insert("many", many).await;
    e.insert(
        "few",
        vec![doc! {"_id": id(7), "n": 7}, doc! {"_id": id(9), "n": 9}],
    )
    .await;
    assert_eq!(
        e.run("SELECT count(m._id) FROM many m JOIN few f ON m.n = f.n")
            .await,
        ["60"]
    );
    let sent = e.sent();
    assert!(
        sent.iter()
            .any(|s| s.filter.contains("$in") && s.filter.contains('9')),
        "{:?}",
        sent.iter().map(|s| &s.filter).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn failures_say_what_happened() {
    let Some(url) = url() else { return };
    let mut wrong = config(&url);
    wrong.password = Some("hunter2".into());
    let error = MongodbCatalog::connect("m", wrong).await.unwrap_err();
    let error = error.to_string();
    assert!(error.to_lowercase().contains("auth"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");

    let mut nobody = config("mongodb://127.0.0.1:1");
    nobody.connect_timeout_secs = 1;
    let start = std::time::Instant::now();
    assert!(MongodbCatalog::connect("m", nobody).await.is_err());
    assert!(start.elapsed() < Duration::from_secs(10));
}

/// A user who may read one collection sees that one.
#[tokio::test]
async fn a_user_with_few_privileges() {
    let Some(e) = Engine::new("limited").await else {
        return;
    };
    e.insert("open", vec![doc! {"_id": 1, "v": 1}]).await;
    e.insert("closed", vec![doc! {"_id": 1, "v": 1}]).await;
    e.insert("_schema", vec![doc! {"table": "x", "fields": []}])
        .await;
    for command in ["dropAllUsersFromDatabase", "dropAllRolesFromDatabase"] {
        e.db.run_command(doc! {command: 1}).await.unwrap();
    }
    e.db.run_command(doc! {
        "createRole": "one", "roles": [],
        "privileges": [{
            "resource": {"db": &e.name, "collection": "open"}, "actions": ["find"],
        }],
    })
    .await
    .unwrap();
    e.db.run_command(doc! {"createUser": "bob", "pwd": "p@ss", "roles": ["one"]})
        .await
        .unwrap();
    let base = url().unwrap();
    let mut limited = MongodbConfig::new(format!(
        "{}/?authSource={}",
        base.trim_end_matches('/'),
        e.name
    ));
    limited.user = Some("bob".into());
    limited.password = Some("p@ss".into());
    let catalog = MongodbCatalog::connect("limited", limited).await.unwrap();
    assert_eq!(catalog.schema_names().await, std::slice::from_ref(&e.name));
    let schema = catalog.schema(&e.name).await.unwrap();
    assert_eq!(schema.table_names().await, ["open"]);
    let found = schema.table_if_allowed("open", &|_, _| true).await;
    let columns = found.unwrap().found().unwrap().schema().len();
    assert_eq!(columns, 2);
    let closed = schema.table_if_allowed("closed", &|_, _| true).await;
    assert!(!matches!(closed, Err(CatalogError::Unavailable(_))));
    assert!(closed.unwrap().found().is_none());
}
