//! Glue response fields and conversion to Hive metadata.

use std::collections::HashMap;

use arneb_common::error::ConnectorError;
use serde::Deserialize;

use super::client::malformed;
use crate::datasource::{HiveFileFormat, HivePartition};
use crate::metastore::{
    data_columns, delta_location, extract_table_stats, partition_column, HiveTableMeta,
};

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Named {
    pub(super) name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Column {
    name: String,
    #[serde(rename = "Type")]
    ty: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct StorageDescriptor {
    columns: Option<Vec<Column>>,
    location: Option<String>,
    input_format: Option<String>,
    serde_info: Option<SerdeInfo>,
}

#[derive(Deserialize)]
struct SerdeInfo {
    #[serde(rename = "SerializationLibrary")]
    library: Option<String>,
    #[serde(rename = "Parameters")]
    parameters: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Table {
    name: String,
    database_name: String,
    storage_descriptor: Option<StorageDescriptor>,
    partition_keys: Option<Vec<Column>>,
    parameters: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Partition {
    values: Vec<String>,
    storage_descriptor: Option<StorageDescriptor>,
}

impl Table {
    pub(super) fn into_metadata(self) -> Result<HiveTableMeta, ConnectorError> {
        if self.database_name.is_empty() || self.name.is_empty() {
            return Err(malformed("GetTable"));
        }

        let parameters = self.parameters.unwrap_or_default();
        let descriptor = self.storage_descriptor.unwrap_or_default();
        let iceberg = arneb_iceberg::is_iceberg_table(&parameters);

        let path = descriptor
            .serde_info
            .as_ref()
            .and_then(|serde: &SerdeInfo| serde.parameters.as_ref()?.get("path"))
            .map(String::as_str);
        let location = descriptor.location.unwrap_or_default();
        let delta_location = delta_location(&parameters, path, &location);

        if !iceberg && delta_location.as_deref().unwrap_or(&location).is_empty() {
            return Err(ConnectorError::ReadError(
                "Glue table lacks a storage location".into(),
            ));
        }

        let fields = descriptor
            .columns
            .unwrap_or_default()
            .into_iter()
            .map(|field: Column| (field.name, field.ty.unwrap_or_default()));
        let (columns, data_ordinals) = data_columns(fields, &self.database_name, &self.name);

        let partition_columns = if iceberg || delta_location.is_some() {
            Vec::new()
        } else {
            self.partition_keys
                .unwrap_or_default()
                .into_iter()
                .map(|field: Column| {
                    partition_column(field.name, field.ty.as_deref().unwrap_or_default())
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        let (row_count, size_bytes) = extract_table_stats(&parameters);

        Ok(HiveTableMeta {
            columns,
            data_ordinals,
            partition_columns,
            db_name: self.database_name,
            table_name: self.name,
            location,
            delta_location,
            input_format: descriptor.input_format.unwrap_or_default(),
            serde_lib: descriptor
                .serde_info
                .and_then(|info: SerdeInfo| info.library)
                .unwrap_or_default(),
            row_count,
            size_bytes,
            column_stats: HashMap::new(),
            parameters,
        })
    }
}

impl Partition {
    pub(super) fn into_hive(self) -> Result<HivePartition, ConnectorError> {
        let descriptor = self.storage_descriptor.unwrap_or_default();
        let location = descriptor
            .location
            .filter(|s: &String| !s.is_empty())
            .ok_or_else(|| {
                ConnectorError::ReadError("Glue partition lacks a storage location".into())
            })?;

        let format = HiveFileFormat::partition_format(
            descriptor.input_format.as_deref(),
            descriptor
                .serde_info
                .as_ref()
                .and_then(|info: &SerdeInfo| info.library.as_deref()),
        )?;

        Ok(HivePartition {
            format,
            values: self.values,
            location,
        })
    }
}
