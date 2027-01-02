#![warn(missing_docs)]
#![warn(unreachable_pub)]
#![deny(unsafe_code)]

//! Connector implementations for the arneb query engine.
//!
//! Provides [`ConnectorFactory`] trait and [`ConnectorRegistry`] for
//! dynamic data source creation, plus concrete connectors for in-memory
//! tables and local CSV/Parquet files.

mod copy;
pub mod file;
pub mod file_stream;
pub mod files;
pub mod memory;
#[cfg(feature = "orc")]
pub mod orc_scan;
pub mod parquet_pushdown;
pub mod parquet_scan;
mod read_limit;
pub mod relation_errors;
pub mod scan_adapter;
pub mod storage;
mod traits;
mod write;

pub use storage::{
    CloudStorageConfig, S3StorageConfig, StorageRegistry, StorageScheme, StorageUri,
};
pub use traits::{ConnectorFactory, ConnectorRegistry, DDLProvider};
pub use write::{CommitOutcome, TableWriteProvider, TableWriter, WriteHandle, WrittenFile};
