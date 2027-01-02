//! Apache Iceberg tables for Arneb.
//!
//! Iceberg tables live in a Hive Metastore (`table_type=ICEBERG`,
//! `metadata_location=...`); the Hive catalog redirects them here, the
//! way Trino's Hive connector redirects to its Iceberg connector. Scans
//! are planned from the pinned snapshot's manifest list and manifests,
//! and the live Parquet data files are read through the shared Parquet
//! scan with field-ID-based column resolution.
//!
//! An Iceberg REST catalog is served as a catalog of its own
//! ([`IcebergRestCatalog`]); its tables go through the same reader.
//!
//! Out of scope (fails clearly rather than returning wrong results):
//! data and delete files that are not Parquet.
//!
//! Tables of a REST catalog can be appended to
//! ([`IcebergWriteProvider`](write_provider::IcebergWriteProvider)).

pub mod catalog;
pub mod commit;
pub mod conflicts;
pub mod data_writer;
pub mod datasource;
pub(crate) mod defaults;
mod delete_writer;
pub(crate) mod deletes;
pub(crate) mod deletion_vector;
mod encoder;
pub mod manifest;
pub mod manifest_writer;
mod merge_writer;
pub mod metadata;
pub mod metadata_file;
pub mod metadata_tables;
pub(crate) mod partition;
pub(crate) mod planning;
pub(crate) mod prune;
pub mod rest;
pub mod rest_catalog;
pub mod table_catalog;
pub mod write_provider;

pub use catalog::{is_iceberg_table, IcebergTableProvider, TABLE_TYPE_PARAM};
pub use datasource::{create_data_source, IcebergDataSource};
pub use metadata::TableMetadata;
pub use metadata_tables::MetadataTable;
pub use rest::{RestCatalogConfig, RestClient};
pub use rest_catalog::{IcebergConnectorFactory, IcebergRestCatalog};

#[cfg(test)]
mod commit_tests;
#[cfg(test)]
mod delete_tests;
#[cfg(test)]
mod rest_tests;
#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod scan_tests_deletes;
#[cfg(test)]
mod scan_tests_pruning;
#[cfg(test)]
mod write_provider_tests;
