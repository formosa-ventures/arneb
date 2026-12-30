//! The writing side the live tests need: topics, messages and transactions
//! over the plaintext listener.

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::add_partitions_to_txn_request::AddPartitionsToTxnTopic;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsTopic,
};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    AddPartitionsToTxnRequest, CreateTopicsRequest, DeleteRecordsRequest, DeleteTopicsRequest,
    EndTxnRequest, FindCoordinatorRequest, InitProducerIdRequest, MetadataRequest, ProduceRequest,
    RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Errors that pass: coordinator loading, not coordinator, not enough
/// replicas (a transaction the broker is still checking), concurrent
/// transactions, topic still being created or deleted.
const PASSING: [i16; 8] = [3, 5, 6, 14, 15, 16, 19, 51];

pub struct Producer {
    stream: TcpStream,
}

/// An open transaction on one partition.
pub struct Transaction {
    name: StrBytes,
    producer_id: i64,
    epoch: i16,
    topic: String,
    partition: i32,
    sequence: i32,
}

/// A message without offset or producer, which sending fills in.
pub fn message(timestamp: i64, key: Option<&str>, value: Option<&[u8]>) -> Record {
    Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp,
        key: key.map(|k| Bytes::copy_from_slice(k.as_bytes())),
        value: value.map(Bytes::copy_from_slice),
        headers: Default::default(),
    }
}

fn text(s: &str) -> StrBytes {
    StrBytes::from_string(s.to_string())
}

impl Producer {
    pub async fn connect(url: &str) -> Self {
        let address = url.strip_prefix("kafka://").unwrap();
        Self {
            stream: TcpStream::connect(address).await.unwrap(),
        }
    }

    async fn call<R: Request>(&mut self, request: &R, version: i16) -> R::Response {
        let mut frame = BytesMut::new();
        RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_client_id(Some(text("arneb-test")))
            .encode(&mut frame, R::header_version(version))
            .unwrap();
        request.encode(&mut frame, version).unwrap();
        let mut length = BytesMut::new();
        length.put_i32(frame.len() as i32);
        self.stream.write_all(&length).await.unwrap();
        self.stream.write_all(&frame).await.unwrap();
        let length = self.stream.read_i32().await.unwrap();
        let mut answer = vec![0; length as usize];
        self.stream.read_exact(&mut answer).await.unwrap();
        let mut answer = Bytes::from(answer);
        ResponseHeader::decode(&mut answer, R::Response::header_version(version)).unwrap();
        R::Response::decode(&mut answer, version).unwrap()
    }

    /// Repeats `request` until `error` finds none in the answer.
    async fn settle<R: Request>(
        &mut self,
        request: &R,
        version: i16,
        error: impl Fn(&R::Response) -> i16,
    ) -> R::Response {
        for _ in 0..100 {
            let answer = self.call(request, version).await;
            match error(&answer) {
                0 => return answer,
                code if PASSING.contains(&code) => {
                    tokio::time::sleep(Duration::from_millis(100)).await
                }
                code => panic!("request {} failed with error code {code}", R::KEY),
            }
        }
        panic!("request {} did not succeed in time", R::KEY);
    }

    pub async fn create(&mut self, topic: &str, partitions: i32, config: &[(&str, &str)]) {
        let request = CreateTopicsRequest::default()
            .with_timeout_ms(10_000)
            .with_topics(vec![CreatableTopic::default()
                .with_name(text(topic).into())
                .with_num_partitions(partitions)
                .with_replication_factor(1)
                .with_configs(
                    config
                        .iter()
                        .map(|(name, value)| {
                            CreatableTopicConfig::default()
                                .with_name(text(name))
                                .with_value(Some(text(value)))
                        })
                        .collect(),
                )]);
        self.settle(&request, 5, |a| a.topics[0].error_code).await;
        // The answer comes before every request sees the topic.
        let seen = MetadataRequest::default()
            .with_allow_auto_topic_creation(false)
            .with_topics(Some(vec![
                MetadataRequestTopic::default().with_name(Some(text(topic).into()))
            ]));
        self.settle(&seen, 4, |a| a.topics[0].error_code).await;
    }

    pub async fn delete(&mut self, topic: &str) {
        let request = DeleteTopicsRequest::default()
            .with_timeout_ms(10_000)
            .with_topic_names(vec![text(topic).into()]);
        self.settle(&request, 5, |a| a.responses[0].error_code)
            .await;
    }

    pub async fn delete_before(&mut self, topic: &str, partition: i32, offset: i64) {
        let request = DeleteRecordsRequest::default()
            .with_timeout_ms(10_000)
            .with_topics(vec![DeleteRecordsTopic::default()
                .with_name(text(topic).into())
                .with_partitions(vec![DeleteRecordsPartition::default()
                    .with_partition_index(partition)
                    .with_offset(offset)])]);
        self.settle(&request, 2, |a| a.topics[0].partitions[0].error_code)
            .await;
    }

    pub async fn send(&mut self, topic: &str, partition: i32, messages: &[Record]) {
        self.send_compressed(topic, partition, messages, Compression::None)
            .await;
    }

    pub async fn send_compressed(
        &mut self,
        topic: &str,
        partition: i32,
        messages: &[Record],
        compression: Compression,
    ) {
        let messages = (0..)
            .zip(messages)
            .map(|(offset, m)| Record {
                offset,
                // One batch: the encoder starts another when the difference
                // between offset and sequence changes.
                sequence: offset as i32 - 1,
                ..m.clone()
            })
            .collect();
        self.produce(None, topic, partition, messages, compression)
            .await;
    }

    async fn produce(
        &mut self,
        transaction: Option<StrBytes>,
        topic: &str,
        partition: i32,
        messages: Vec<Record>,
        compression: Compression,
    ) {
        let mut records = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression,
        };
        RecordBatchEncoder::encode(&mut records, &messages, &options).unwrap();
        let request = ProduceRequest::default()
            .with_transactional_id(transaction.map(Into::into))
            .with_acks(-1)
            .with_timeout_ms(10_000)
            .with_topic_data(vec![TopicProduceData::default()
                .with_name(text(topic).into())
                .with_partition_data(vec![PartitionProduceData::default()
                    .with_index(partition)
                    .with_records(Some(records.freeze()))])]);
        self.settle(&request, 8, |a| {
            a.responses[0].partition_responses[0].error_code
        })
        .await;
    }

    pub async fn begin(&mut self, name: &str, topic: &str, partition: i32) -> Transaction {
        let name = text(name);
        let coordinator = FindCoordinatorRequest::default()
            .with_key_type(1)
            .with_key(name.clone());
        self.settle(&coordinator, 3, |a| a.error_code).await;
        let init = InitProducerIdRequest::default()
            .with_transactional_id(Some(name.clone().into()))
            .with_transaction_timeout_ms(60_000);
        let answer = self.settle(&init, 2, |a| a.error_code).await;
        let add = AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(name.clone().into())
            .with_v3_and_below_producer_id(answer.producer_id)
            .with_v3_and_below_producer_epoch(answer.producer_epoch)
            .with_v3_and_below_topics(vec![AddPartitionsToTxnTopic::default()
                .with_name(text(topic).into())
                .with_partitions(vec![partition])]);
        self.settle(&add, 3, |a| {
            a.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code
        })
        .await;
        Transaction {
            name,
            producer_id: answer.producer_id.0,
            epoch: answer.producer_epoch,
            topic: topic.to_string(),
            partition,
            sequence: 0,
        }
    }

    pub async fn send_in(&mut self, transaction: &mut Transaction, messages: &[Record]) {
        let start = transaction.sequence;
        transaction.sequence += messages.len() as i32;
        let messages = (0..)
            .zip(messages)
            .map(|(offset, m)| Record {
                transactional: true,
                producer_id: transaction.producer_id,
                producer_epoch: transaction.epoch,
                offset,
                sequence: start + offset as i32,
                ..m.clone()
            })
            .collect();
        let topic = transaction.topic.clone();
        self.produce(
            Some(transaction.name.clone()),
            &topic,
            transaction.partition,
            messages,
            Compression::None,
        )
        .await;
    }

    pub async fn end(&mut self, transaction: Transaction, commit: bool) {
        let request = EndTxnRequest::default()
            .with_transactional_id(transaction.name.into())
            .with_producer_id(transaction.producer_id.into())
            .with_producer_epoch(transaction.epoch)
            .with_committed(commit);
        self.settle(&request, 3, |a| a.error_code).await;
        // The markers are written after the answer.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
