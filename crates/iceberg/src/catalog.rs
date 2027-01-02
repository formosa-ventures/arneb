//! Iceberg table resolution from Hive Metastore table parameters.
//!
//! Iceberg tables registered in a Hive Metastore carry
//! `table_type=ICEBERG` and `metadata_location=<uri>` table parameters
//! (the convention shared by Trino, Spark, and Flink's `hive` Iceberg
//! catalogs). The Hive catalog redirects such tables here: the provider
//! reads the metadata file and exposes the Iceberg schema; the
//! storage descriptor columns HMS keeps are ignored because they carry no
//! field IDs and may be stale.

use std::collections::HashMap;
use std::sync::Arc;

use tracing::warn;

use arneb_catalog::{TableProvider, TableStatistics, TableVersion, ROW_IDS_PROPERTY};
use arneb_common::error::{CatalogError, ConnectorError};
use arneb_common::types::ColumnInfo;
use arneb_connectors::storage::StorageRegistry;

use crate::datasource::{load_metadata, row_id_columns};
use crate::metadata::{IcebergSchema, Snapshot, TableMetadata};
use crate::metadata_tables::{MetadataTable, MetadataTableProvider, METADATA_TABLE_PROP};

/// HMS parameter (and table property) naming the table format.
pub const TABLE_TYPE_PARAM: &str = "table_type";
/// HMS parameter (and table property) pointing at the metadata JSON.
pub const METADATA_LOCATION_PARAM: &str = "metadata_location";
/// Table property carrying the snapshot pinned at planning time (absent
/// for an empty table). It travels inside the logical plan, so workers
/// read the same snapshot as the coordinator.
pub const SNAPSHOT_ID_PROP: &str = "snapshot_id";

/// Table property carrying the UUID of the table that was planned.
pub const TABLE_UUID_PROP: &str = "table_uuid";
/// Table property carrying the ID of the schema that was planned. A write
/// is refused when the table has another one by then.
pub const SCHEMA_ID_PROP: &str = "schema_id";

/// `true` when HMS table parameters (or table properties) mark an
/// Iceberg table.
pub fn is_iceberg_table(parameters: &HashMap<String, String>) -> bool {
    parameters
        .get(TABLE_TYPE_PARAM)
        .is_some_and(|t| t.eq_ignore_ascii_case("ICEBERG"))
}

/// A resolved Iceberg table: its schema plus the pinned snapshot, the current
/// ones or those of a past version.
#[derive(Debug, Clone)]
pub struct IcebergTableProvider {
    name: String,
    location: String,
    metadata: Arc<TableMetadata>,
    columns: Vec<ColumnInfo>,
    properties: HashMap<String, String>,
    statistics: Option<TableStatistics>,
    canonical_name: Option<(String, String)>,
}

impl IcebergTableProvider {
    /// Record the `(schema, table)` the table is registered under in the
    /// catalog that redirected to it, as that catalog stores them, so
    /// access rules are checked on the stored name.
    pub fn with_canonical_name(mut self, schema: String, table: String) -> Self {
        self.canonical_name = Some((schema, table));
        self
    }

    /// The table itself, or its metadata table `which`.
    pub fn or_metadata_table(self, which: Option<MetadataTable>) -> Arc<dyn TableProvider> {
        let Some(table) = which else {
            return Arc::new(self);
        };
        Arc::new(MetadataTableProvider {
            table,
            properties: HashMap::from([
                (TABLE_TYPE_PARAM.to_string(), "ICEBERG".to_string()),
                (METADATA_LOCATION_PARAM.to_string(), self.location),
                (METADATA_TABLE_PROP.to_string(), table.name().to_string()),
            ]),
            metadata: self.metadata,
            canonical_name: self.canonical_name,
        })
    }

    /// Resolve an Iceberg table from its HMS table parameters.
    pub async fn resolve(
        storage: &StorageRegistry,
        qualified_name: &str,
        parameters: &HashMap<String, String>,
    ) -> Result<Self, ConnectorError> {
        let location = parameters.get(METADATA_LOCATION_PARAM).ok_or_else(|| {
            ConnectorError::ReadError(format!(
                "Iceberg table {qualified_name} has no metadata_location parameter"
            ))
        })?;
        let md = Arc::new(load_metadata(storage, location).await?);
        let snapshot = md.current_snapshot_id.map(|id| (id, md.current_snapshot()));
        Ok(Self::describe(
            qualified_name.to_string(),
            location.clone(),
            md.clone(),
            &md.current_schema,
            snapshot,
        ))
    }

    /// The table with the columns of `schema`, reading `snapshot`: its ID,
    /// and what the metadata says about it.
    fn describe(
        name: String,
        location: String,
        metadata: Arc<TableMetadata>,
        schema: &IcebergSchema,
        snapshot: Option<(i64, Option<&Snapshot>)>,
    ) -> Self {
        let (cols, skipped) = schema.to_columns();
        if !skipped.is_empty() {
            warn!(
                table = name,
                "skipping Iceberg columns with unsupported types: {}",
                skipped.join(", ")
            );
        }
        let mut properties = HashMap::from([
            (TABLE_TYPE_PARAM.to_string(), "ICEBERG".to_string()),
            (METADATA_LOCATION_PARAM.to_string(), location.clone()),
        ]);
        if let Some(uuid) = &metadata.table_uuid {
            properties.insert(TABLE_UUID_PROP.to_string(), uuid.clone());
        }
        if let Some(id) = schema.schema_id {
            properties.insert(SCHEMA_ID_PROP.to_string(), id.to_string());
        }
        let statistics = match snapshot {
            Some((id, snapshot)) => {
                properties.insert(SNAPSHOT_ID_PROP.to_string(), id.to_string());
                snapshot.map(|s| TableStatistics {
                    row_count: s.total_records(),
                    size_bytes: s.total_files_size(),
                    columns: HashMap::new(),
                })
            }
            // Empty table: zero rows is exact.
            None => Some(TableStatistics {
                row_count: Some(0),
                size_bytes: Some(0),
                columns: HashMap::new(),
            }),
        };
        Self {
            columns: cols.into_iter().map(|(_, c)| c).collect(),
            name,
            location,
            metadata,
            properties,
            statistics,
            canonical_name: None,
        }
    }
}

impl TableProvider for IcebergTableProvider {
    fn canonical_name(&self) -> Option<(String, String)> {
        self.canonical_name.clone()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    /// The columns are those the table had when the snapshot was made, as in
    /// Trino. A snapshot that does not say (format v1) has the current ones.
    fn at_version(
        &self,
        version: &TableVersion,
    ) -> Result<Option<Arc<dyn TableProvider>>, CatalogError> {
        let md = &self.metadata;
        let snapshot = md.snapshot_at(version).map_err(|why| {
            CatalogError::VersionNotFound(format!("table {} {version}: {why}", self.name))
        })?;
        let past = match snapshot.schema_id {
            Some(id) => Some(
                TableMetadata::clone(md)
                    .with_schema(id)
                    .map_err(|e| CatalogError::TableUnreadable(format!("{}: {e}", self.name)))?,
            ),
            None => None,
        };
        let mut table = Self::describe(
            self.name.clone(),
            self.location.clone(),
            md.clone(),
            past.as_ref()
                .map_or(&md.current_schema, |md| &md.current_schema),
            Some((snapshot.snapshot_id, Some(snapshot))),
        );
        table.canonical_name = self.canonical_name.clone();
        Ok(Some(Arc::new(table)))
    }

    fn with_row_ids(&self) -> Option<Arc<dyn TableProvider>> {
        let mut table = self.clone();
        let row_ids = row_id_columns().map(|(_, column)| column);
        table.columns.extend(row_ids);
        let marked = (ROW_IDS_PROPERTY.to_string(), "true".to_string());
        table.properties.extend([marked]);
        Some(Arc::new(table))
    }

    fn properties(&self) -> HashMap<String, String> {
        let mut p = self.properties.clone();
        // Planned here (the coordinator), read on every worker (#157).
        p.insert(
            arneb_connectors::parquet_scan::SCAN_PARALLELISM_PROPERTY.to_string(),
            arneb_connectors::parquet_scan::local_scan_parallelism().to_string(),
        );
        p
    }

    fn statistics(&self) -> Option<TableStatistics> {
        self.statistics.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(p: &[(&str, &str)]) -> HashMap<String, String> {
        p.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn detects_iceberg_tables_case_insensitively() {
        assert!(is_iceberg_table(&params(&[("table_type", "ICEBERG")])));
        assert!(is_iceberg_table(&params(&[("table_type", "iceberg")])));
        assert!(!is_iceberg_table(&params(&[])));
        assert!(!is_iceberg_table(&params(&[("table_type", "DELTA")])));
    }

    #[tokio::test]
    async fn iceberg_table_without_metadata_location_errors() {
        let storage = StorageRegistry::new();
        let err =
            IcebergTableProvider::resolve(&storage, "db.t", &params(&[("table_type", "ICEBERG")]))
                .await
                .unwrap_err();
        assert!(err.to_string().contains("metadata_location"));
    }
}
