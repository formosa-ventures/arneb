//! Read-only MongoDB connector.
//!
//! A database is a schema and a collection or view is a table. A collection
//! declares no columns, so they come from a sample of its documents or from
//! the collection `_schema`, in the format Trino uses ([`schema`]). The
//! result travels in the plan: every node reads the same columns.
//!
//! - [`catalog`]: databases, collections, sampling and scan ranges.
//! - [`schema`]: which column type a set of BSON values makes.
//! - [`query`]: SQL filters as query documents.
//! - [`decode`]: documents to Arrow. A value that is not of its column's type
//!   is an error, never NULL.
//! - [`source`]: one cursor per scan partition.

mod catalog;
mod config;
mod decimal;
mod decode;
mod query;
mod schema;
mod source;

pub use catalog::{MongodbCatalog, MongodbSchema, MongodbTable, SCHEMA_COLLECTION};
pub use config::{
    MongodbConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
    DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_SPLITS, DEFAULT_SCHEMA_SAMPLE_SIZE,
    DEFAULT_SPLIT_MIN_ROWS,
};
pub use source::{MongodbConnectorFactory, MongodbDataSource};
