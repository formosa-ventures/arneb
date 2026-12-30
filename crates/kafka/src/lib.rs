//! Kafka connector: a Kafka cluster mounted as a read-only Arneb catalog
//! (`[[catalogs]] type = "kafka"`), each topic a table.
//!
//! - A query reads the messages that were in the topic when it was planned:
//!   the coordinator fixes the offset ranges and the plan carries them
//!   ([`KafkaTable`]), so every node reads the same.
//! - Filters on the partition, the offset and the time of a message narrow
//!   the ranges.
//! - There is no consumer group and no offset is committed.
//!
//! See `docs/connectors/kafka.md`.

mod catalog;
mod client;
mod config;
mod prune;
mod records;
mod scram;
mod source;
mod split;

pub use catalog::{KafkaCatalog, KafkaSchema, KafkaTable, SCHEMA};
pub use config::{
    KafkaConfig, SaslMechanism, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_SPLITS, DEFAULT_POOL_WAIT_TIMEOUT_SECS, DEFAULT_SPLIT_MIN_ROWS,
};
pub use source::{KafkaConnectorFactory, KafkaDataSource};
