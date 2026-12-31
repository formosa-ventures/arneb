//! Hive Metastore connector for Arneb.
//!
//! Discover tables through Apache Hive Metastore. Read Parquet,
//! ORC and redirected Iceberg tables through the shared storage registry.

pub mod catalog;
pub mod datasource;
pub mod hms;
pub mod metastore;
mod orc;
mod types;

pub use types::{hive_type_to_arrow, hive_type_to_data_type};

#[cfg(test)]
mod scan_tests;
