//! `INSERT` into the Iceberg tables of a catalog, `CREATE TABLE [AS]` and `DROP
//! TABLE` in it: the checks before a file is written, one directory of data
//! files per statement, and the commit.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{CommitOutcome, TableWriteProvider, TableWriter, WriteHandle, WrittenFile};
use arneb_execution::memory_pool::MemoryPool;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::warn;

use crate::catalog::{SCHEMA_ID_PROP, TABLE_UUID_PROP};
use crate::commit::{Append, TableState};
use crate::data_writer::{check_writable, IcebergDataWriter};
use crate::datasource::resolve;
use crate::manifest_writer::NewDataFile;
use crate::metadata::IcebergField;
use crate::metadata_tables::MetadataTable;
use crate::table_catalog::TableCatalog;

/// Writes the Iceberg tables of a catalog.
pub struct IcebergWriteProvider {
    catalog: Arc<dyn TableCatalog>,
    storage: Arc<StorageRegistry>,
}

impl fmt::Debug for IcebergWriteProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergWriteProvider")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

/// The connector's part of a [`WriteHandle`].
#[derive(Debug, Serialize, Deserialize)]
struct WriteState {
    /// Where the statement's data files go; nothing else is there.
    directory: String,
    /// The table as it was when the write began.
    base: TableState,
    /// Whether the commit creates the table.
    creates: bool,
}

impl WriteState {
    fn of(handle: &WriteHandle) -> Result<Self, ConnectorError> {
        WriteState::deserialize(&handle.state)
            .map_err(|e| ConnectorError::WriteError(format!("invalid Iceberg write handle: {e}")))
    }
}

/// The namespace and name of `table`, which has its schema filled in.
fn names(table: &TableReference) -> Result<(&str, &str), ConnectorError> {
    match &table.schema {
        Some(schema) => Ok((schema, &table.table)),
        None => Err(ConnectorError::TableNotFound(table.to_string())),
    }
}

impl IcebergWriteProvider {
    /// Commit to `catalog` and write files through `storage`.
    pub fn new(catalog: Arc<dyn TableCatalog>, storage: Arc<StorageRegistry>) -> Self {
        Self { catalog, storage }
    }

    /// Begins a write to `base` once it is known to be writable.
    fn begin(
        &self,
        query_id: QueryId,
        table: &TableReference,
        base: TableState,
        creates: bool,
    ) -> Result<WriteHandle, ConnectorError> {
        let schema = check_table(table, &base)?;
        let data = match base.properties.get("write.data.path") {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{}/data", base.location.trim_end_matches('/')),
        };
        let state = WriteState {
            directory: format!("{data}/{query_id}"),
            base: base.without_history(),
            creates,
        };
        // An unusable location fails here, before the query runs.
        resolve(&self.storage, &state.directory)?;
        Ok(WriteHandle {
            query_id,
            table: table.clone(),
            schema,
            state: serde_json::to_value(state)
                .map_err(|e| ConnectorError::WriteError(e.to_string()))?,
        })
    }
}

/// The Iceberg type a new table keeps values of `data_type` in, `None` if
/// there is none. Timestamps have microseconds in format v2.
fn iceberg_type(data_type: &DataType) -> Option<String> {
    let name = match data_type {
        DataType::Boolean => "boolean",
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "int",
        DataType::Int64 => "long",
        DataType::Float32 => "float",
        DataType::Float64 => "double",
        DataType::Decimal128 { precision, scale } | DataType::Decimal64 { precision, scale }
            if *scale >= 0 =>
        {
            return Some(format!("decimal({precision}, {scale})"))
        }
        DataType::Date32 => "date",
        DataType::Timestamp { timezone: None, .. } => "timestamp",
        DataType::Timestamp { .. } => "timestamptz",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Char(_) | DataType::Varchar(_) => "string",
        DataType::Binary => "binary",
        _ => return None,
    };
    Some(name.to_owned())
}

/// The Iceberg schema of the new table `table`.
fn new_schema(table: &TableReference, columns: &[ColumnInfo]) -> Result<Value, ConnectorError> {
    let refuse = |why: String| {
        ConnectorError::UnsupportedOperation(format!(
            "cannot create Iceberg table '{table}': {why}"
        ))
    };
    if columns.is_empty() {
        return Err(refuse("it has no columns".to_owned()));
    }
    let mut names = HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for (id, column) in (1..).zip(columns) {
        // Trino and Spark cannot tell names apart that differ in case only.
        if !names.insert(column.name.to_lowercase()) {
            return Err(refuse(format!(
                "it has two columns named '{}'; give one another name",
                column.name
            )));
        }
        let field_type = iceberg_type(&column.data_type).ok_or_else(|| {
            refuse(format!(
                "column '{}' has the type {}, which is not supported",
                column.name, column.data_type
            ))
        })?;
        fields.push(json!({
            "id": id, "name": column.name, "required": !column.nullable, "type": field_type
        }));
    }
    Ok(json!({"type": "struct", "schema-id": 0, "fields": fields}))
}

/// The columns of a table that can be appended to.
fn check_table(
    table: &TableReference,
    base: &TableState,
) -> Result<Vec<ColumnInfo>, ConnectorError> {
    let refuse = |why: String| {
        Err(ConnectorError::UnsupportedOperation(format!(
            "cannot write to Iceberg table '{table}': {why}"
        )))
    };
    if base.format_version != 2 {
        return refuse(format!(
            "its format version is {}, only version 2 is supported",
            base.format_version
        ));
    }
    let format = base.properties.get("write.format.default");
    if let Some(format) = format.filter(|f| !f.eq_ignore_ascii_case("parquet")) {
        return refuse(format!(
            "its write.format.default is '{format}', only 'parquet' is supported"
        ));
    }
    let fields = base.fields()?;
    // Reads hide most such columns; their rows would silently get NULL.
    let unsupported =
        |f: &&IcebergField| f.field_type.is_nested() || f.field_type.to_arneb().is_none();
    if let Some(hidden) = fields.iter().find(unsupported) {
        return refuse(format!(
            "column '{}' has a type that writes do not support",
            hidden.name
        ));
    }
    check_writable(&fields)?;
    if let Err(why) = base.partitioning(&fields) {
        return refuse(why);
    }
    let column = |f: &IcebergField| {
        Some(ColumnInfo {
            name: f.name.clone(),
            data_type: f.field_type.to_arneb()?,
            nullable: !f.required,
        })
    };
    Ok(fields.iter().filter_map(column).collect())
}

#[async_trait]
impl TableWriteProvider for IcebergWriteProvider {
    async fn begin_insert(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        let (namespace, name) = names(table)?;
        let base = self
            .catalog
            .load(namespace, name)
            .await?
            .ok_or_else(|| ConnectorError::TableNotFound(table.to_string()))?;
        let differs = |key: &str, now: &str| planned.get(key).is_some_and(|then| then != now);
        if differs(TABLE_UUID_PROP, &base.table_uuid)
            || differs(SCHEMA_ID_PROP, &base.current_schema_id.to_string())
        {
            return Err(ConnectorError::WriteError(format!(
                "the columns of Iceberg table '{table}' have changed since the statement was \
                 planned; run it again"
            )));
        }
        self.begin(query_id, table, base, false)
    }

    async fn begin_create(
        &self,
        query_id: QueryId,
        table: &TableReference,
        schema: &[ColumnInfo],
    ) -> Result<WriteHandle, ConnectorError> {
        let (namespace, name) = names(table)?;
        // Even if there is no such table yet: once there is, its metadata
        // table would hide the new one.
        if let Some((of, _)) = MetadataTable::split(name) {
            return Err(ConnectorError::WriteError(format!(
                "cannot create Iceberg table '{table}': the name stands for a metadata table \
                 of '{of}'"
            )));
        }
        let schema = new_schema(table, schema)?;
        let staged = self.catalog.stage_create(namespace, name, &schema).await?;
        self.begin(query_id, table, staged, true)
    }

    async fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError> {
        let (namespace, name) = names(table)?;
        self.catalog.drop_table(namespace, name).await
    }

    fn renew(&self, handle: &WriteHandle) -> Result<WriteHandle, ConnectorError> {
        let mut state = WriteState::of(handle)?;
        // Listings go by whole path segments, so neither is in the other.
        state.directory.push_str("-again");
        Ok(WriteHandle {
            state: serde_json::to_value(state)
                .map_err(|e| ConnectorError::WriteError(e.to_string()))?,
            ..handle.clone()
        })
    }

    async fn writer(
        &self,
        handle: &WriteHandle,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn TableWriter>, ConnectorError> {
        let state = WriteState::of(handle)?;
        let fields = state.base.fields()?;
        let partitioning = state.base.partitioning(&fields).map_err(|why| {
            ConnectorError::WriteError(format!("Iceberg table '{}': {why}", handle.table))
        })?;
        let writer = IcebergDataWriter::new(
            &self.storage,
            &state.directory,
            &fields,
            partitioning,
            memory_pool,
        )?;
        Ok(Box::new(writer))
    }

    async fn commit(&self, handle: &WriteHandle, files: Vec<WrittenFile>) -> CommitOutcome {
        let prepared = || {
            let files: Result<Vec<NewDataFile>, _> = files
                .iter()
                .map(|f| NewDataFile::deserialize(&f.state))
                .collect();
            let files = files.map_err(|e| {
                ConnectorError::WriteError(format!("invalid description of a data file: {e}"))
            })?;
            // A table must not list a file twice, and rows a query returns
            // twice are in two files.
            let mut paths = HashSet::new();
            if let Some(twice) = files.iter().find(|f| !paths.insert(&f.file_path)) {
                return Err(ConnectorError::WriteError(format!(
                    "the data file '{}' was reported twice",
                    twice.file_path
                )));
            }
            Ok((WriteState::of(handle)?, files, names(&handle.table)?))
        };
        let (state, files, (namespace, table)) = match prepared() {
            Ok(prepared) => prepared,
            Err(e) => return CommitOutcome::NotCommitted(e),
        };
        // An empty snapshot would say nothing.
        if files.is_empty() && !state.creates {
            return CommitOutcome::Committed;
        }
        let append = Append {
            catalog: self.catalog.as_ref(),
            storage: &self.storage,
            namespace,
            table,
            query_id: &handle.query_id.to_string(),
            files: &files,
        };
        match state.creates {
            true => append.create(state.base).await,
            false => append.commit(state.base).await,
        }
    }

    async fn abort(&self, handle: &WriteHandle) {
        let delete = async {
            let directory = WriteState::of(handle)?.directory;
            let (store, path) = resolve(&self.storage, &directory)?;
            let files = store.list(Some(&path)).map_ok(|f| f.location).boxed();
            // Deletes what it can before it reports the first failure.
            let results: Vec<_> = store.delete_stream(files).collect().await;
            for deleted in results {
                match deleted {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => {
                        return Err(ConnectorError::WriteError(format!("'{directory}': {e}")))
                    }
                }
            }
            Ok(())
        };
        if let Err(error) = delete.await {
            warn!(
                table = %handle.table,
                query_id = %handle.query_id,
                %error,
                "cannot delete all files of a failed write to an Iceberg table"
            );
        }
    }
}
