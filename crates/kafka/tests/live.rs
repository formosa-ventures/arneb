//! Tests against a real Kafka, `docker/kafka/start.sh`.
//!
//! Skipped unless `ARNEB_TEST_KAFKA_URL` is set, e.g.
//!
//! ```text
//! docker compose up -d --wait kafka
//! ARNEB_TEST_KAFKA_URL=kafka://127.0.0.1:9094 cargo test -p arneb-kafka --test live
//! ```
//!
//! The SASL listeners are expected on the next two ports. Every test creates
//! topics of its own.

mod producer;

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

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

    // Created again under the same name, it is another topic.
    p.delete(&topic).await;
    p.create(&topic, 3, &[]).await;
    let mut stream = source.scan(&ScanContext::default(), 0).await.unwrap();
    let error = stream.next().await.unwrap().unwrap_err().to_string();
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
