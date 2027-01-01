//! Elasticsearch and OpenSearch connector: a cluster mounted as a read-only
//! Arneb catalog (`[[catalogs]] type = "elasticsearch"` or `"opensearch"`).
//! The two servers share the APIs used here, so there is one connector.
//!
//! - Each index, alias and data stream is a table of the schema `default`;
//!   its columns come from the index mappings ([`ElasticsearchCatalog`]).
//! - A scan partition is one slice of a scroll. Values are asked for through
//!   the search API's `fields` option, which returns them as the mapping
//!   reads them, not as the client wrote them.
//! - Filters become query DSL that matches at least the rows Arneb keeps
//!   (`query.rs`); Arneb always filters again.
//!
//! See `docs/connectors/elasticsearch.md`.

mod catalog;
mod client;
mod config;
mod decode;
mod mapping;
mod pushdown;
mod query;
mod source;

pub use catalog::{ElasticsearchCatalog, ElasticsearchSchema, ElasticsearchTable, SCHEMA};
pub use config::{
    ElasticsearchConfig, DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_DOMAIN_COMPACTION_THRESHOLD,
    DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_SPLITS, DEFAULT_POOL_WAIT_TIMEOUT_SECS,
    DEFAULT_SPLIT_MIN_ROWS,
};
pub use source::{ElasticsearchConnectorFactory, ElasticsearchDataSource};
