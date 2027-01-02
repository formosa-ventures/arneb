//! Read-only AWS Glue Data Catalog over the AWS JSON protocol.

mod client;
mod types;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use arneb_catalog::ColumnStatistics;
use arneb_common::{error::ConnectorError, types::ColumnInfo};
use async_trait::async_trait;
use http::Uri;
use object_store::aws::AwsCredentialProvider;
use object_store::client::HttpClient;
use serde_json::{json, Value};

use self::client::{malformed, take_field};
use self::types::{Partition, Table};
use crate::datasource::HivePartition;
use crate::metastore::{HiveTableMeta, Metastore};

const TABLE_COLUMN_STATS: &str = "GetColumnStatisticsForTable";

/// Validated Glue destination shared by catalog validation and client construction.
#[derive(Debug)]
pub struct GlueConfig {
    region: String,
    endpoint: Uri,
    catalog_id: Option<String>,
}

/// Read-only Glue client using the catalog's S3 credentials.
pub struct GlueClient {
    http: HttpClient,
    credentials: AwsCredentialProvider,
    config: GlueConfig,
}

impl fmt::Debug for GlueClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GlueClient")
            .field("region", &self.config.region)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl Metastore for GlueClient {
    async fn get_all_databases(&self) -> Result<Vec<String>, ConnectorError> {
        self.names("GetDatabases", json!({}), "DatabaseList").await
    }

    async fn resolve_database(&self, name: &str) -> Result<Option<String>, ConnectorError> {
        match self
            .call("GetDatabase", json!({"Name": name.to_ascii_lowercase()}))
            .await
        {
            Ok(response) => response["Database"]["Name"]
                .as_str()
                .filter(|s: &&str| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| malformed("GetDatabase"))
                .map(Some),
            Err(ConnectorError::TableNotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn get_all_tables(&self, db: &str) -> Result<Vec<String>, ConnectorError> {
        self.names("GetTables", json!({"DatabaseName": db}), "TableList")
            .await
    }

    async fn get_table(&self, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError> {
        let mut response = self
            .call(
                "GetTable",
                json!({"DatabaseName": db, "Name": table.to_ascii_lowercase()}),
            )
            .await?;

        let table: Table = take_field(&mut response, "Table", "GetTable")?;

        table.into_metadata()
    }

    async fn get_partitions(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Vec<HivePartition>, ConnectorError> {
        let mut partitions = Vec::new();

        self.visit_partitions(db, table, &mut |partition: HivePartition| {
            partitions.push(partition);

            Ok(())
        })
        .await?;

        Ok(partitions)
    }

    async fn visit_partitions(
        &self,
        db: &str,
        table: &str,
        visit: &mut (dyn FnMut(HivePartition) -> Result<(), ConnectorError> + Send),
    ) -> Result<(), ConnectorError> {
        let request = json!({
            "DatabaseName": db,
            "TableName": table.to_ascii_lowercase(),
            "ExcludeColumnSchema": true,
        });

        self.visit_pages(
            "GetPartitions",
            request,
            "Partitions",
            |partition: Partition| visit(partition.into_hive()?),
        )
        .await
    }

    async fn get_table_column_stats(
        &self,
        db: &str,
        table: &str,
        columns: &[ColumnInfo],
    ) -> Result<HashMap<String, ColumnStatistics>, ConnectorError> {
        // Statistics are optional. Bound the entire lookup, including all batches.
        tokio::time::timeout(
            Duration::from_secs(1),
            self.column_statistics(db, table, columns),
        )
        .await
        .map_err(|_: tokio::time::error::Elapsed| {
            ConnectorError::ConnectionFailed("Glue column statistics timed out".into())
        })?
    }
}

impl GlueClient {
    async fn column_statistics(
        &self,
        db: &str,
        table: &str,
        columns: &[ColumnInfo],
    ) -> Result<HashMap<String, ColumnStatistics>, ConnectorError> {
        let mut stats = HashMap::new();

        // GetColumnStatisticsForTable accepts up to 100 names per request.
        for chunk in columns.chunks(100) {
            let names: Vec<&str> = chunk.iter().map(|c: &ColumnInfo| c.name.as_str()).collect();
            let response = self
                .call(
                    TABLE_COLUMN_STATS,
                    json!({"DatabaseName": db, "TableName": table, "ColumnNames": names}),
                )
                .await?;

            for item in response["ColumnStatisticsList"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let Some(name) = item["ColumnName"].as_str() else {
                    continue;
                };

                let data = &item["StatisticsData"];
                let ndv = if data["Type"] == "BOOLEAN" {
                    Some(2)
                } else {
                    data.as_object()
                        .and_then(|m: &serde_json::Map<String, Value>| {
                            m.values()
                                .find_map(|v: &Value| v["NumberOfDistinctValues"].as_u64())
                        })
                };

                stats.insert(
                    name.to_owned(),
                    ColumnStatistics {
                        ndv,
                        ..Default::default()
                    },
                );
            }
        }

        Ok(stats)
    }
}
