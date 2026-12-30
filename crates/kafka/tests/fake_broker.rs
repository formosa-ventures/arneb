//! What a real broker does only now and then, from a fake one: a new leader
//! that does not know yet how far the committed messages go, and quotas.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arneb_catalog::CatalogManager;
use arneb_common::memory_pool::{MemoryPool, UnboundedMemoryPool};
use arneb_connectors::ConnectorRegistry;
use arneb_kafka::{KafkaCatalog, KafkaConfig};
use arrow::array::Int64Array;
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{
    ApiVersionsRequest, ApiVersionsResponse, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TOPIC: &str = "t";
/// Messages in the topic; the time of each is its offset.
const MESSAGES: i64 = 10;
/// Where the committed messages end for a leader that is behind.
const BEHIND: i64 = 5;

const METADATA_VERSION: i16 = 8;
const OFFSETS_VERSION: i16 = 4;
const FETCH_VERSION: i16 = 11;

/// How many answers are not the usual ones, once the query is planned.
#[derive(Default)]
struct Broker {
    planned: AtomicBool,
    /// Answers as a leader that is behind.
    behind: Mutex<u32>,
    /// Fetches answered with only a time to wait.
    throttled: Mutex<u32>,
}

fn take(left: &Mutex<u32>) -> bool {
    let mut left = left.lock().unwrap();
    let any = *left > 0;
    *left = left.saturating_sub(1);
    any
}

fn name() -> StrBytes {
    StrBytes::from_static_str(TOPIC)
}

fn records(from: i64, to: i64) -> Bytes {
    let records: Vec<Record> = (from..to)
        .map(|offset| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset,
            sequence: offset as i32,
            timestamp: offset,
            key: None,
            value: Some(Bytes::from_static(b"x")),
            headers: Default::default(),
        })
        .collect();
    let mut bytes = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut bytes, &records, &options).unwrap();
    bytes.freeze()
}

impl Broker {
    async fn listen(self: Arc<Self>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(self.clone().serve(stream, port));
            }
        });
        port
    }

    async fn serve(self: Arc<Self>, mut stream: TcpStream, port: u16) {
        while let Ok(length) = stream.read_i32().await {
            let mut frame = vec![0; length as usize];
            stream.read_exact(&mut frame).await.unwrap();
            let mut frame = Bytes::from(frame);
            let key = i16::from_be_bytes([frame[0], frame[1]]);
            let answer = match key {
                ApiVersionsRequest::KEY => answer::<ApiVersionsRequest>(&mut frame, |_| versions()),
                MetadataRequest::KEY => answer::<MetadataRequest>(&mut frame, |_| metadata(port)),
                ListOffsetsRequest::KEY => answer(&mut frame, |r| self.offsets(r)),
                FetchRequest::KEY => answer(&mut frame, |r| self.fetch(r)),
                key => panic!("unexpected request {key}"),
            };
            stream.write_all(&answer).await.unwrap();
        }
    }

    fn offsets(&self, request: ListOffsetsRequest) -> ListOffsetsResponse {
        let time = request.topics[0].partitions[0].timestamp;
        // Planning asks for the start last.
        if time == -2 {
            self.planned.store(true, Ordering::SeqCst);
        }
        let planned = self.planned.load(Ordering::SeqCst);
        let end = if planned && time != -2 && take(&self.behind) {
            BEHIND
        } else {
            MESSAGES
        };
        let offset = match time {
            -1 => end,
            -2 => 0,
            time if time < end => time,
            _ => -1,
        };
        ListOffsetsResponse::default().with_topics(vec![ListOffsetsTopicResponse::default()
            .with_name(name().into())
            .with_partitions(vec![
                ListOffsetsPartitionResponse::default().with_offset(offset)
            ])])
    }

    fn fetch(&self, request: FetchRequest) -> FetchResponse {
        if take(&self.throttled) {
            return FetchResponse::default().with_throttle_time_ms(50);
        }
        let start = request.topics[0].partitions[0].fetch_offset;
        // Counts only answers without messages.
        let end = if start >= BEHIND && !take(&self.behind) {
            MESSAGES
        } else {
            BEHIND
        };
        FetchResponse::default().with_responses(vec![FetchableTopicResponse::default()
            .with_topic(name().into())
            .with_partitions(vec![PartitionData::default()
                .with_high_watermark(end)
                .with_last_stable_offset(end)
                .with_records((start < end).then(|| records(start, end)))])])
    }

    /// What `SELECT count(*)` over the topic returns.
    async fn count(self, filter: &str) -> Result<i64, String> {
        let port = Arc::new(self).listen().await;
        let config = KafkaConfig::new(format!("kafka://127.0.0.1:{port}"));
        let catalog = KafkaCatalog::connect("kafka", config).await.unwrap();
        let catalogs = CatalogManager::new("kafka", "default");
        let connectors = ConnectorRegistry::new();
        connectors.register("kafka".to_string(), Arc::new(catalog.connector_factory()));
        catalogs.register_catalog("kafka".to_string(), Arc::new(catalog));
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::new());
        let sql = format!("SELECT count(*) FROM {TOPIC} {filter}");
        let (_, batches) = arneb_engine::execute_query(&sql, &catalogs, &connectors, None, &pool)
            .await
            .map_err(|e| e.to_string())?;
        let counts = batches[0].column(0).as_any().downcast_ref::<Int64Array>();
        Ok(counts.unwrap().value(0))
    }
}

fn behind(answers: u32) -> Broker {
    Broker {
        behind: answers.into(),
        ..Broker::default()
    }
}

fn answer<R: Request>(frame: &mut Bytes, reply: impl FnOnce(R) -> R::Response) -> Vec<u8> {
    let version = i16::from_be_bytes([frame[2], frame[3]]);
    let header = RequestHeader::decode(frame, R::header_version(version)).unwrap();
    let request = R::decode(frame, version).unwrap();
    let mut body = BytesMut::new();
    ResponseHeader::default()
        .with_correlation_id(header.correlation_id)
        .encode(&mut body, R::Response::header_version(version))
        .unwrap();
    reply(request).encode(&mut body, version).unwrap();
    let mut out = (body.len() as i32).to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    out
}

fn versions() -> ApiVersionsResponse {
    let only = |key, version| {
        ApiVersion::default()
            .with_api_key(key)
            .with_min_version(version)
            .with_max_version(version)
    };
    ApiVersionsResponse::default().with_api_keys(vec![
        only(MetadataRequest::KEY, METADATA_VERSION),
        only(ListOffsetsRequest::KEY, OFFSETS_VERSION),
        only(FetchRequest::KEY, FETCH_VERSION),
    ])
}

fn metadata(port: u16) -> MetadataResponse {
    MetadataResponse::default()
        .with_brokers(vec![MetadataResponseBroker::default()
            .with_host(StrBytes::from_static_str("127.0.0.1"))
            .with_port(port.into())])
        .with_topics(vec![MetadataResponseTopic::default()
            .with_name(Some(name().into()))
            .with_partitions(vec![MetadataResponsePartition::default()])])
}

#[tokio::test]
async fn a_new_leader_that_is_behind_is_waited_for() {
    assert_eq!(Broker::default().count("").await, Ok(MESSAGES));
    assert_eq!(behind(5).count("").await, Ok(MESSAGES));
}

#[tokio::test]
async fn a_leader_that_stays_behind_is_an_error() {
    let error = behind(u32::MAX).count("").await.unwrap_err();
    assert!(error.contains("only up to offset 5"), "{error}");
}

/// Such a leader finds no message at or after a time that it does have.
#[tokio::test]
async fn a_time_is_looked_up_once_the_leader_has_caught_up() {
    let since = "WHERE _timestamp >= TIMESTAMP '1970-01-01 00:00:00.007'";
    assert_eq!(Broker::default().count(since).await, Ok(3));
    assert_eq!(behind(2).count(since).await, Ok(3));
}

/// The answer to a fetch over a quota does not list the partition.
#[tokio::test]
async fn a_throttled_fetch_is_sent_again() {
    let broker = Broker {
        throttled: 2.into(),
        ..Broker::default()
    };
    assert_eq!(broker.count("").await, Ok(MESSAGES));
}
