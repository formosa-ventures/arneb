//! Tests against a real Kafka, `docker/kafka/start.sh`.
//!
//! Skipped unless `ARNEB_TEST_KAFKA_URL` is set, e.g.
//!
//! ```text
//! docker compose up -d --wait kafka
//! ARNEB_TEST_KAFKA_URL=kafka://127.0.0.1:9094 cargo test -p arneb-kafka --test live
//! ```
//!
//! The tests of schemas also need `docker compose up -d --wait schema-registry`
//! and `ARNEB_TEST_SCHEMA_REGISTRY_URL=http://127.0.0.1:8085`.
//!
//! The SASL listeners are expected on the next two ports. Every test creates
//! topics of its own.

mod producer;

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use arneb_catalog::{CatalogManager, CatalogProvider, SchemaProvider, TableProvider};
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry};
use arneb_execution::ScanContext;
use arneb_kafka::{KafkaCatalog, KafkaConfig, SaslMechanism};
use arneb_rdbms::tls::SslMode;
use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::StreamExt;
use kafka_protocol::records::Compression;
use producer::{message, Producer};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

macro_rules! require_kafka {
    () => {
        match std::env::var("ARNEB_TEST_KAFKA_URL") {
            Ok(url) => url,
            Err(_) => {
                eprintln!("ARNEB_TEST_KAFKA_URL not set; skipping");
                return;
            }
        }
    };
}

/// The `scan` events: how many messages each scan partition set out to read.
#[derive(Default)]
struct ScanEvent {
    topic: String,
    messages: u64,
}

impl Visit for ScanEvent {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "topic" {
            self.topic = format!("{value:?}");
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "messages" {
            self.messages = value;
        }
    }
}

fn scans() -> &'static Mutex<Vec<ScanEvent>> {
    static SCANS: OnceLock<Mutex<Vec<ScanEvent>>> = OnceLock::new();
    SCANS.get_or_init(|| {
        struct Capture;
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                if event.metadata().target() == "arneb::kafka" {
                    let mut scan = ScanEvent::default();
                    event.record(&mut scan);
                    if !scan.topic.is_empty() {
                        scans().lock().unwrap().push(scan);
                    }
                }
            }
        }
        let _ =
            tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Capture));
        Mutex::default()
    })
}

/// The engine with one Kafka catalog, `kafka`.
struct Engine {
    catalog: KafkaCatalog,
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
}

impl Engine {
    async fn new(url: &str) -> Self {
        Self::with(KafkaConfig::new(url)).await
    }

    async fn with(config: KafkaConfig) -> Self {
        scans();
        let catalog = KafkaCatalog::connect("kafka", config).await.unwrap();
        let catalogs = CatalogManager::new("kafka", "default");
        let connectors = ConnectorRegistry::new();
        connectors.register("kafka".to_string(), Arc::new(catalog.connector_factory()));
        catalogs.register_catalog("kafka".to_string(), Arc::new(catalog.clone()));
        Self {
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

    async fn schema(&self) -> Arc<dyn SchemaProvider> {
        self.catalog.schema("default").await.unwrap()
    }

    async fn table(&self, topic: &str) -> Arc<dyn TableProvider> {
        self.schema().await.table(topic).await.unwrap()
    }
}

/// How many messages the scans of `topic` set out to read since the last
/// call.
fn planned_messages(topic: &str) -> u64 {
    let mut all = scans().lock().unwrap();
    let (mine, rest): (Vec<_>, Vec<_>) = all.drain(..).partition(|s| s.topic == topic);
    *all = rest;
    mine.iter().map(|s| s.messages).sum()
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

/// A topic name no other test and no earlier run used.
fn unique(name: &str) -> String {
    format!("{name}-{}", uuid::Uuid::new_v4().simple())
}

/// 2026-12-01 00:00:00 UTC. Brokers refuse times in the future.
const DAY: i64 = 1_796_083_200_000;

#[tokio::test]
async fn messages_are_rows() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("Rows.v1");
    p.create(&topic, 2, &[]).await;
    p.send(
        &topic,
        0,
        &[
            message(
                DAY,
                Some("k1"),
                Some(br#"{"user":{"id":7},"kind":"click"}"#),
            ),
            message(DAY + 1_234, None, Some("naïve".as_bytes())),
            message(-1, Some("gone"), None),
            message(DAY, None, Some(&[0xff, 0x00])),
        ],
    )
    .await;
    p.send(&topic, 1, &[message(DAY, None, Some(b""))]).await;

    let e = Engine::new(&url).await;
    let select = format!("SELECT * FROM kafka.\"default\".\"{topic}\"");
    assert_eq!(
        e.run(&format!(
            "{select} ORDER BY _partition_id, _partition_offset"
        ))
        .await,
        [
            "0|0|2026-12-01T00:00:00|k1|false|2|{\"user\":{\"id\":7},\"kind\":\"click\"}|false|32",
            "0|1|2026-12-01T00:00:01.234|NULL|false|NULL|naïve|false|6",
            "0|2|NULL|gone|false|4|NULL|false|NULL",
            "0|3|2026-12-01T00:00:00|NULL|false|NULL|NULL|true|2",
            "1|0|2026-12-01T00:00:00|NULL|false|NULL||false|0",
        ]
    );
    assert_eq!(
        e.run(&format!(
            "SELECT json_extract_scalar(_message, '$.user.id') FROM \"{topic}\" WHERE _key = 'k1'"
        ))
        .await,
        ["7"]
    );
    assert_eq!(
        e.run(&format!("SELECT count(*) FROM \"{topic}\"")).await,
        ["5"]
    );
    assert_eq!(
        e.run(&format!("SELECT 1 FROM \"{topic}\" LIMIT 2"))
            .await
            .len(),
        2
    );

    // A name in another case, as an unquoted one may arrive.
    let folded = e.table(&topic.to_lowercase()).await;
    assert_eq!(
        folded.canonical_name(),
        Some(("default".into(), topic.clone()))
    );
    assert_eq!(folded.statistics().unwrap().row_count, Some(5));
    let names = e.schema().await.table_names().await;
    assert!(names.contains(&topic), "{names:?}");
    assert!(!names.iter().any(|n| n.starts_with("__")), "{names:?}");
}

/// The fixture creates topics on request, as many clusters do.
#[tokio::test]
async fn looking_for_a_topic_does_not_create_it() {
    let url = require_kafka!();
    let e = Engine::new(&url).await;
    let topic = unique("nothing");
    assert!(e.schema().await.table(&topic).await.is_none());
    assert!(e.schema().await.table("not a topic name!").await.is_none());
    let error = e
        .try_run(&format!("SELECT * FROM \"{topic}\""))
        .await
        .unwrap_err();
    assert!(error.contains(&topic), "{error}");
    let names = e.schema().await.table_names().await;
    assert!(!names.contains(&topic));

    let empty = unique("empty");
    Producer::connect(&url).await.create(&empty, 3, &[]).await;
    assert_eq!(
        e.run(&format!("SELECT count(*) FROM \"{empty}\"")).await,
        ["0"]
    );
}

#[tokio::test]
async fn every_compression_reads_the_same() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("codecs");
    p.create(&topic, 1, &[]).await;
    let text: Vec<String> = (0..500).map(|i| format!("message number {i}")).collect();
    let batch: Vec<_> = text
        .iter()
        .map(|t| message(DAY, None, Some(t.as_bytes())))
        .collect();
    let codecs = [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ];
    for codec in codecs {
        p.send_compressed(&topic, 0, &batch, codec).await;
    }
    let e = Engine::new(&url).await;
    let rows = e
        .run(&format!(
            "SELECT _message, count(*) FROM \"{topic}\" GROUP BY _message"
        ))
        .await;
    assert_eq!(rows.len(), 500);
    assert!(rows.iter().all(|r| r.ends_with("|5")), "{rows:?}");
}

/// What Kafka's own tools write, which other clients' batches look like.
#[tokio::test]
async fn only_committed_messages_are_read() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("transactions");
    p.create(&topic, 1, &[]).await;
    let one = |text: &'static str| [message(DAY, None, Some(text.as_bytes()))];

    let mut a = p.begin(&unique("a"), &topic, 0).await;
    let mut b = p.begin(&unique("b"), &topic, 0).await;
    p.send_in(&mut a, &one("aborted 1")).await;
    p.send_in(&mut b, &one("committed 1")).await;
    p.send(&topic, 0, &one("plain")).await;
    p.send_in(&mut a, &one("aborted 2")).await;
    p.end(a, false).await;
    p.send_in(&mut b, &one("committed 2")).await;
    p.end(b, true).await;
    p.send(&topic, 0, &one("last")).await;

    let e = Engine::new(&url).await;
    let select = format!("SELECT _message FROM \"{topic}\" ORDER BY _partition_offset");
    let committed = ["committed 1", "plain", "committed 2", "last"];
    assert_eq!(e.run(&select).await, committed);
    // Reading from the middle of the aborted transaction leaves it out too.
    assert_eq!(
        e.run(&format!(
            "SELECT _message FROM \"{topic}\" WHERE _partition_offset >= 3 \
             ORDER BY _partition_offset"
        ))
        .await,
        ["committed 2", "last"]
    );

    // Nothing after the start of an open transaction is read yet.
    let mut open = p.begin(&unique("open"), &topic, 0).await;
    p.send_in(&mut open, &one("open")).await;
    p.send(&topic, 0, &one("after")).await;
    assert_eq!(e.run(&select).await, committed);
    p.end(open, true).await;
    assert_eq!(e.run(&select).await.len(), 6);
}

#[tokio::test]
async fn filters_narrow_what_is_read() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("filters");
    p.create(&topic, 3, &[]).await;
    // An hour between messages; partition 2 has one from long ago last.
    for partition in 0..3 {
        for i in 0..24 {
            p.send(
                &topic,
                partition,
                &[message(DAY + i * 3_600_000, None, Some(b"x"))],
            )
            .await;
        }
    }
    p.send(&topic, 2, &[message(DAY - 1, None, Some(b"late"))])
        .await;

    let e = Engine::new(&url).await;
    for (filter, rows, read) in [
        ("true", 73, 73),
        ("_partition_id = 1", 24, 24),
        ("_partition_id IN (0, 2)", 49, 49),
        ("_partition_id > 2", 0, 0),
        ("_partition_offset < 5", 15, 15),
        (
            "_partition_id = 1 AND _partition_offset BETWEEN 3 AND 4",
            2,
            2,
        ),
        ("_partition_id = 1 OR _partition_offset = 0", 26, 73),
        ("_timestamp >= TIMESTAMP '2026-12-01 20:00:00'", 12, 13),
        ("_timestamp > TIMESTAMP '2026-12-01 20:00:00'", 9, 10),
        (
            "_timestamp >= TIMESTAMP '2026-12-01 19:59:59.999999'",
            12,
            13,
        ),
        ("_timestamp > TIMESTAMP '2026-12-02 00:00:00'", 0, 0),
        // The late message is found: an upper bound does not stop a read.
        ("_timestamp < TIMESTAMP '2026-12-01 01:00:00'", 4, 73),
        (
            "_timestamp BETWEEN TIMESTAMP '2026-12-01 10:00:00' AND \
             TIMESTAMP '2026-12-01 11:00:00'",
            6,
            43,
        ),
        (
            "_timestamp >= DATE '2026-12-01' AND _partition_id = 0",
            24,
            24,
        ),
    ] {
        planned_messages(&topic);
        let count = e
            .run(&format!("SELECT count(*) FROM \"{topic}\" WHERE {filter}"))
            .await;
        assert_eq!(count, [rows.to_string()], "{filter}");
        assert_eq!(planned_messages(&topic), read, "{filter}");
    }
}

#[tokio::test]
async fn splits_cover_the_topic_once() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("splits");
    p.create(&topic, 3, &[]).await;
    let text = "y".repeat(2_000);
    let batch: Vec<_> = (0..400)
        .map(|_| message(DAY, None, Some(text.as_bytes())))
        .collect();
    // 12 MB in partition 0, so reading it takes several fetches.
    for partition in [0; 15].into_iter().chain([1; 5]) {
        p.send(&topic, partition, &batch).await;
    }
    let mut config = KafkaConfig::new(&url);
    config.split_min_rows = 100;
    config.max_splits = 7;
    let e = Engine::with(config).await;
    assert_eq!(
        e.run(&format!(
            "SELECT count(*), count(DISTINCT _partition_id * 1000000 + _partition_offset), \
             sum(_message_length) FROM \"{topic}\""
        ))
        .await,
        ["8000|8000|16000000"]
    );

    // The plan fixes what is read: later messages do not appear in it.
    let table = e.table(&topic).await;
    p.send(&topic, 2, &batch).await;
    let name = arneb_common::types::TableReference {
        catalog: Some("kafka".into()),
        schema: Some("default".into()),
        table: topic.clone(),
    };
    let factory = e.catalog.connector_factory();
    let source = factory
        .create_data_source(&name, &table.schema(), &table.properties())
        .await
        .unwrap();
    assert_eq!(source.partition_count(), 7);
    let mut rows = 0;
    for partition in 0..7 {
        let mut stream = source
            .scan(&ScanContext::default(), partition)
            .await
            .unwrap();
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
    }
    assert_eq!(rows, 8_000);

    // Created again under the same name, it is another topic. A broker that
    // has just started can take a moment to hear of it, and still sends the
    // messages of the old one.
    p.delete(&topic).await;
    p.create(&topic, 3, &[]).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    let error = loop {
        let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
        match stream.next().await.unwrap() {
            Err(error) => break error.to_string(),
            Ok(_) => assert!(Instant::now() < deadline, "still the old topic"),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(error.contains("created again"), "{error}");
}

#[tokio::test]
async fn messages_removed_after_planning_are_an_error() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("retention");
    p.create(&topic, 1, &[]).await;
    let batch: Vec<_> = (0..10).map(|_| message(DAY, None, Some(b"z"))).collect();
    p.send(&topic, 0, &batch).await;
    let e = Engine::new(&url).await;
    let table = e.table(&topic).await;
    p.delete_before(&topic, 0, 4).await;
    let name = arneb_common::types::TableReference {
        catalog: Some("kafka".into()),
        schema: Some("default".into()),
        table: topic.clone(),
    };
    let source = e
        .catalog
        .connector_factory()
        .create_data_source(&name, &table.schema(), &table.properties())
        .await
        .unwrap();
    let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
    let error = stream.next().await.unwrap().unwrap_err().to_string();
    assert!(
        error.contains("offset 0") && error.contains("retention"),
        "{error}"
    );
    // A query planned now starts after them.
    assert_eq!(
        e.run(&format!("SELECT count(*) FROM \"{topic}\"")).await,
        ["6"]
    );
}

/// Compaction leaves gaps in the offsets.
#[tokio::test]
async fn compacted_topics_are_read_to_the_end() {
    let url = require_kafka!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("compacted");
    p.create(
        &topic,
        1,
        &[
            ("cleanup.policy", "compact"),
            ("segment.ms", "200"),
            ("min.cleanable.dirty.ratio", "0.01"),
            ("delete.retention.ms", "0"),
        ],
    )
    .await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    for i in 0..20 {
        let text = i.to_string();
        p.send(
            &topic,
            0,
            &[message(
                now + i * 1_000,
                Some("same"),
                Some(text.as_bytes()),
            )],
        )
        .await;
    }
    let e = Engine::new(&url).await;
    let sql = format!("SELECT _message FROM \"{topic}\" ORDER BY _partition_offset");
    let mut rows = Vec::new();
    for _ in 0..60 {
        rows = e.run(&sql).await;
        assert_eq!(rows.last().map(String::as_str), Some("19"));
        if rows.len() < 20 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(rows.len() < 20, "never compacted");
}

/// The port `offset` after the one of `url`, on `host`.
fn listener(url: &str, host: &str, offset: u16) -> String {
    let port: u16 = url.rsplit(':').next().unwrap().parse().unwrap();
    format!("kafka://{host}:{}", port + offset)
}

fn with_login(url: String, mechanism: SaslMechanism, password: &str) -> KafkaConfig {
    let mut config = KafkaConfig::new(url);
    config.user = Some("arneb".into());
    config.password = Some(password.into());
    config.sasl_mechanism = Some(mechanism);
    config
}

const MECHANISMS: [SaslMechanism; 3] = [
    SaslMechanism::Plain,
    SaslMechanism::ScramSha256,
    SaslMechanism::ScramSha512,
];

#[tokio::test]
async fn sasl_logins() {
    let url = require_kafka!();
    let sasl = listener(&url, "127.0.0.1", 1);
    for mechanism in MECHANISMS {
        let e = Engine::with(with_login(sasl.clone(), mechanism, "arneb")).await;
        assert_eq!(e.run("SELECT count(*) FROM \"tls-ca\"").await, ["1"]);
        let error = KafkaCatalog::connect("k", with_login(sasl.clone(), mechanism, "wrong-pw"))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("authentication failed"), "{error}");
        assert!(!error.contains("wrong-pw"), "{error}");
    }
    let anonymous = KafkaCatalog::connect("k", KafkaConfig::new(sasl)).await;
    assert!(anonymous.is_err());
    let no_sasl = with_login(url, SaslMechanism::Plain, "arneb");
    assert!(KafkaCatalog::connect("k", no_sasl).await.is_err());
}

#[tokio::test]
async fn tls_levels() {
    let url = require_kafka!();
    let ca = Engine::new(&url)
        .await
        .run("SELECT _message FROM \"tls-ca\"")
        .await
        .remove(0)
        .replace('~', "\n");
    let ca_file = std::env::temp_dir().join(unique("arneb-kafka-ca"));
    std::fs::write(&ca_file, ca).unwrap();
    let config = |host: &str, mode: SslMode, with_ca: bool| {
        let mut c = with_login(listener(&url, host, 2), SaslMechanism::ScramSha512, "arneb");
        c.ssl_mode = mode;
        c.ssl_root_cert = with_ca.then(|| ca_file.clone());
        c
    };
    for (host, mode, with_ca) in [
        ("127.0.0.1", SslMode::Require, false),
        ("127.0.0.1", SslMode::VerifyFull, true),
        ("localhost", SslMode::VerifyCa, true),
    ] {
        let e = Engine::with(config(host, mode, with_ca)).await;
        assert_eq!(e.run("SELECT count(*) FROM \"tls-ca\"").await, ["1"]);
    }
    for (host, with_ca) in [("localhost", true), ("127.0.0.1", false)] {
        let error = KafkaCatalog::connect("k", config(host, SslMode::VerifyFull, with_ca))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("certificate") || error.contains("trust store"),
            "{error}"
        );
    }
    // Each side without TLS where the other has it.
    let error = KafkaCatalog::connect("k", KafkaConfig::new(listener(&url, "127.0.0.1", 2)))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("ssl_mode"), "{error}");
    let mut plain = KafkaConfig::new(&url);
    plain.ssl_mode = SslMode::Require;
    assert!(KafkaCatalog::connect("k", plain).await.is_err());
    std::fs::remove_file(ca_file).unwrap();
}

/// The schema registry, as a producer uses it.
struct Schemas {
    url: String,
    http: reqwest::Client,
}

impl Schemas {
    /// Registers a schema and returns its ID.
    async fn register(&self, subject: &str, body: serde_json::Value) -> i32 {
        let answer = self
            .http
            .post(format!("{}/subjects/{subject}/versions", self.url))
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = answer.status();
        let answer: serde_json::Value = answer.json().await.unwrap();
        assert!(status.is_success(), "{answer}");
        answer["id"].as_i64().unwrap() as i32
    }

    async fn avro(&self, subject: &str, schema: &serde_json::Value) -> i32 {
        let body = serde_json::json!({"schema": schema.to_string()});
        self.register(subject, body).await
    }
}

/// A message as a serializer writes it: the schema's ID, then the value.
fn framed(id: i32, body: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0];
    bytes.extend(id.to_be_bytes());
    bytes.extend_from_slice(body);
    bytes
}

fn avro(id: i32, schema: &serde_json::Value, value: apache_avro::types::Value) -> Vec<u8> {
    let schema = apache_avro::Schema::parse(schema.clone()).unwrap();
    let body = apache_avro::writer::datum::GenericDatumWriter::builder(&schema)
        .build()
        .and_then(|w| w.write_value_to_vec(value))
        .unwrap();
    framed(id, &body)
}

macro_rules! require_registry {
    () => {
        match std::env::var("ARNEB_TEST_SCHEMA_REGISTRY_URL") {
            Ok(url) => (
                require_kafka!(),
                Schemas {
                    url,
                    http: reqwest::Client::new(),
                },
            ),
            Err(_) => {
                eprintln!("ARNEB_TEST_SCHEMA_REGISTRY_URL not set; skipping");
                return;
            }
        }
    };
}

async fn with_registry(url: &str, schemas: &Schemas) -> Engine {
    let mut config = KafkaConfig::new(url);
    config.schema_registry_url = Some(schemas.url.clone());
    Engine::with(config).await
}

#[tokio::test]
async fn avro_fields_are_columns() {
    use apache_avro::types::Value as V;
    let (url, schemas) = require_registry!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("avro");
    p.create(&topic, 1, &[]).await;

    let key = serde_json::json!({"type": "record", "name": "K", "fields": [
        {"name": "id", "type": "long"}, {"name": "region", "type": "string"}]});
    let v1 = serde_json::json!({"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "int"},
        {"name": "note", "type": "string"},
        {"name": "price", "type":
            {"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}},
        {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "to", "type": ["null", {"type": "record", "name": "To", "fields": [
            {"name": "city", "type": "string"}, {"name": "zip", "type": ["null", "int"]}]}]},
        {"name": "counts", "type": {"type": "map", "values": "long"}}]});
    let mut v2 = v1.clone();
    // `id` is wider, `note` is gone and `paid` is new.
    v2["fields"][0]["type"] = "long".into();
    v2["fields"][1] = serde_json::json!({"name": "paid", "type": "boolean", "default": false});

    let k = schemas.avro(&format!("{topic}-key"), &key).await;
    let one = schemas.avro(&format!("{topic}-value"), &v1).await;
    let two = schemas.avro(&format!("{topic}-value"), &v2).await;
    assert_ne!(one, two);

    let record = |fields: Vec<(&str, V)>| {
        V::Record(fields.into_iter().map(|(n, v)| (n.into(), v)).collect())
    };
    let some = |v| V::Union(1, Box::new(v));
    let rest = |city: Option<&str>| {
        vec![
            (
                "price",
                V::Decimal(apache_avro::Decimal::new([0x30, 0x39]).unwrap()),
            ),
            ("at", V::TimestampMillis(DAY)),
            (
                "tags",
                V::Array(vec![V::String("a".into()), V::String("b".into())]),
            ),
            (
                "to",
                match city {
                    Some(city) => some(record(vec![
                        ("city", V::String(city.into())),
                        ("zip", some(V::Int(100))),
                    ])),
                    None => V::Union(0, Box::new(V::Null)),
                },
            ),
            ("counts", V::Map([("x".to_string(), V::Long(5))].into())),
        ]
    };
    let mut old = vec![("id", V::Int(1)), ("note", V::String("hi".into()))];
    old.extend(rest(Some("Taipei")));
    let mut new = vec![("id", V::Long(1 << 40)), ("paid", V::Boolean(true))];
    new.extend(rest(None));
    let key_of = |id| {
        avro(
            k,
            &key,
            record(vec![
                ("id", V::Long(id)),
                ("region", V::String("tw".into())),
            ]),
        )
    };
    let send = |key: Vec<u8>, value: Option<Vec<u8>>| {
        let mut m = message(DAY, None, value.as_deref());
        m.key = Some(key.into());
        m
    };
    p.send(
        &topic,
        0,
        &[
            send(key_of(10), Some(avro(one, &v1, record(old)))),
            send(key_of(20), Some(avro(two, &v2, record(new)))),
            // A tombstone, and a message that is no Avro.
            send(key_of(30), None),
            send(key_of(40), Some(b"plain text".to_vec())),
        ],
    )
    .await;

    let e = with_registry(&url, &schemas).await;
    let columns: Vec<_> = e
        .table(&topic)
        .await
        .schema()
        .into_iter()
        .skip(9)
        .map(|c| c.name)
        .collect();
    assert_eq!(
        columns,
        ["id", "paid", "price", "at", "tags", "to", "counts", "_key_id", "region"]
    );
    assert_eq!(
        e.run(&format!(
            "SELECT id, paid, price, at, tags, \"to\", counts, _key_id, region, \
                    _message_corrupt, _key_corrupt \
             FROM \"{topic}\" ORDER BY _partition_offset"
        ))
        .await,
        [
            "1|false|123.45|2026-12-01T00:00:00Z|[a, b]|{city: Taipei, zip: 100}|{x: 5}|10|tw|false|false",
            "1099511627776|true|123.45|2026-12-01T00:00:00Z|[a, b]|NULL|{x: 5}|20|tw|false|false",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|30|tw|false|false",
            "NULL|NULL|NULL|NULL|NULL|NULL|NULL|40|tw|true|false",
        ]
    );
    // Filters and aggregates on them, and access to what is nested.
    assert_eq!(
        e.run(&format!(
            "SELECT t.\"to\".city, sum(t.price) FROM \"{topic}\" t \
             WHERE t.id < 100 GROUP BY 1"
        ))
        .await,
        ["Taipei|123.45"]
    );
    assert_eq!(
        e.run(&format!(
            "SELECT _message FROM \"{topic}\" WHERE _message_corrupt"
        ))
        .await,
        ["plain text"]
    );

    // Without a registry the columns are those of any topic.
    let plain = Engine::new(&url).await;
    assert_eq!(plain.table(&topic).await.schema().len(), 9);

    // A message with an ID that the registry does not know.
    p.send(&topic, 0, &[send(key_of(50), Some(framed(i32::MAX, b"x")))])
        .await;
    let error = e
        .try_run(&format!("SELECT id FROM \"{topic}\""))
        .await
        .unwrap_err();
    assert!(
        error.contains("offset 4") && error.contains("2147483647"),
        "{error}"
    );
    assert_eq!(
        e.run(&format!("SELECT count(*), max(_key_id) FROM \"{topic}\""))
            .await,
        ["5|50"]
    );
}

#[tokio::test]
async fn schemas_that_use_others_and_json() {
    use apache_avro::types::Value as V;
    let (url, schemas) = require_registry!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("references");
    p.create(&topic, 1, &[]).await;
    let kind = serde_json::json!({"type": "enum", "name": "ns.Kind", "symbols": ["A", "B"]});
    schemas.avro(&format!("{topic}-kind"), &kind).await;
    let schema = serde_json::json!({"type": "record", "name": "ns.E", "fields": [
        {"name": "kind", "type": "ns.Kind"}]});
    let id = schemas
        .register(
            &format!("{topic}-value"),
            serde_json::json!({"schema": schema.to_string(), "references": [
                {"name": "ns.Kind", "subject": format!("{topic}-kind"), "version": 1}]}),
        )
        .await;
    let key = schemas
        .avro(&format!("{topic}-key"), &serde_json::json!("string"))
        .await;
    let mut m = message(DAY, None, Some(&framed(id, &[2])));
    m.key = Some(avro(key, &serde_json::json!("string"), V::String("k".into())).into());
    p.send(&topic, 0, &[m]).await;

    let json = unique("json");
    p.create(&json, 1, &[]).await;
    let id = schemas
        .register(
            &format!("{json}-value"),
            serde_json::json!({"schemaType": "JSON", "schema": "{\"type\": \"object\"}"}),
        )
        .await;
    let body = br#"{"a": 1}"#;
    p.send(
        &json,
        0,
        &[
            message(DAY, None, Some(&framed(id, body))),
            message(DAY, None, Some(body)),
        ],
    )
    .await;

    let e = with_registry(&url, &schemas).await;
    assert_eq!(
        e.run(&format!("SELECT kind, _key_value FROM \"{topic}\""))
            .await,
        ["B|k"]
    );
    assert_eq!(
        e.run(&format!(
            "SELECT json_extract_scalar(_message, '$.a'), _message_corrupt, _message_length \
             FROM \"{json}\" ORDER BY _partition_offset"
        ))
        .await,
        ["1|false|13", "1|false|8"]
    );
}

#[tokio::test]
async fn protobuf_fields_are_columns() {
    #[derive(Clone, PartialEq, prost::Message)]
    struct Order {
        #[prost(int64, tag = "1")]
        id: i64,
        #[prost(string, tag = "2")]
        note: String,
        #[prost(string, repeated, tag = "3")]
        tags: Vec<String>,
        #[prost(message, optional, tag = "4")]
        to: Option<To>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct To {
        #[prost(string, tag = "1")]
        city: String,
    }
    let (url, schemas) = require_registry!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("protobuf");
    p.create(&topic, 1, &[]).await;
    let register = |subject: String, text: &str, references: serde_json::Value| {
        let body = serde_json::json!({
            "schemaType": "PROTOBUF", "schema": text, "references": references});
        let schemas = &schemas;
        async move { schemas.register(&subject, body).await }
    };
    let to = r#"syntax = "proto3"; package shop; message To { string city = 1; }"#;
    register(format!("{topic}-to"), to, serde_json::json!([])).await;
    let references =
        serde_json::json!([{"name": "to.proto", "subject": format!("{topic}-to"), "version": 1}]);
    let v1 = r#"syntax = "proto3"; import "to.proto";
        message Order { int64 id = 1; string note = 2; repeated string tags = 3; shop.To to = 4; }
        message Other { int64 x = 1; }"#;
    // `note` has another name, and `paid` is new.
    let v2 = v1.replace("note = 2;", "remark = 2; optional bool paid = 5;");
    let one = register(format!("{topic}-value"), v1, references.clone()).await;
    let two = register(format!("{topic}-value"), &v2, references).await;
    assert_ne!(one, two);

    let order = |id, city: Option<&str>| Order {
        id,
        note: format!("n{id}"),
        tags: vec!["a".into(), "b".into()],
        to: city.map(|c| To { city: c.into() }),
    };
    let write = |schema, order: Order, more: &[u8]| {
        let mut body = vec![0];
        prost::Message::encode(&order, &mut body).unwrap();
        body.extend_from_slice(more);
        message(DAY, None, Some(&framed(schema, &body)))
    };
    p.send(
        &topic,
        0,
        &[
            write(one, order(1, Some("Taipei")), &[]),
            // With field 5 set.
            write(two, order(2, None), &[0x28, 1]),
            message(DAY, None, Some(b"text")),
            message(DAY, None, None),
        ],
    )
    .await;
    let e = with_registry(&url, &schemas).await;
    let select = format!(
        "SELECT id, remark, paid, tags, \"to\", _message_corrupt FROM \"{topic}\" \
         ORDER BY _partition_offset"
    );
    assert_eq!(
        e.run(&select).await,
        [
            "1|n1|NULL|[a, b]|{city: Taipei}|false",
            "2|n2|true|[a, b]|NULL|false",
            "NULL|NULL|NULL|NULL|NULL|true",
            "NULL|NULL|NULL|NULL|NULL|false",
        ]
    );
    // The second message type of the schema.
    p.send(
        &topic,
        0,
        &[message(DAY, None, Some(&framed(two, &[2, 2, 8, 1])))],
    )
    .await;
    let error = e.try_run(&select).await.unwrap_err();
    assert!(
        error.contains("offset 4") && error.contains("'Other'"),
        "{error}"
    );
}

/// The registry lets `int64` become `int32`. A number that does not fit is an
/// error, not another number.
#[tokio::test(flavor = "multi_thread")]
async fn protobuf_numbers_must_fit_the_latest_type() {
    let (url, schemas) = require_registry!();
    let mut p = Producer::connect(&url).await;
    let topic = unique("protobuf-narrow");
    p.create(&topic, 1, &[]).await;
    let mut ids = Vec::new();
    for kind in ["int64", "int32"] {
        let text = format!("syntax = \"proto3\"; message M {{ {kind} id = 1; }}");
        let body = serde_json::json!({"schemaType": "PROTOBUF", "schema": text});
        ids.push(schemas.register(&format!("{topic}-value"), body).await);
    }
    let write = |number: &[u8]| {
        let body = [&[0, 0x08], number].concat();
        message(DAY, None, Some(&framed(ids[0], &body)))
    };
    p.send(&topic, 0, &[write(&[7])]).await;
    let e = with_registry(&url, &schemas).await;
    let select = format!("SELECT id, _message_corrupt FROM \"{topic}\"");
    assert_eq!(e.run(&select).await, ["7|false"]);
    // 5,000,000,000
    p.send(&topic, 0, &[write(&[0x80, 0xe4, 0x97, 0xd0, 0x12])])
        .await;
    let error = e.try_run(&select).await.unwrap_err();
    assert!(
        error.contains("offset 1") && error.contains("5000000000 in field 'M.id'"),
        "{error}"
    );
}
