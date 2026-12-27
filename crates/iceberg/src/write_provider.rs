//! `INSERT` into the tables of a REST catalog: the checks before a file is
//! written, one directory of data files per statement, and the commit.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::storage::StorageRegistry;
use arneb_connectors::{CommitOutcome, TableWriteProvider, TableWriter, WriteHandle, WrittenFile};
use arneb_execution::memory_pool::MemoryPool;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::catalog::{SCHEMA_ID_PROP, TABLE_UUID_PROP};
use crate::commit::{Append, TableState};
use crate::data_writer::{check_writable, IcebergDataWriter};
use crate::datasource::resolve;
use crate::manifest_writer::NewDataFile;
use crate::metadata::IcebergField;
use crate::rest::RestClient;

/// Writes the tables of an Iceberg REST catalog.
pub struct IcebergWriteProvider {
    client: Arc<RestClient>,
    storage: Arc<StorageRegistry>,
}

impl fmt::Debug for IcebergWriteProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergWriteProvider")
            .field("client", &self.client)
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
    /// Commit through `client` and write files through `storage`.
    pub fn new(client: Arc<RestClient>, storage: Arc<StorageRegistry>) -> Self {
        Self { client, storage }
    }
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
    if base.is_partitioned() {
        return refuse("it is partitioned, which is not supported yet".into());
    }
    let format = base.properties.get("write.format.default");
    if let Some(format) = format.filter(|f| !f.eq_ignore_ascii_case("parquet")) {
        return refuse(format!(
            "its write.format.default is '{format}', only 'parquet' is supported"
        ));
    }
    let fields = base.fields()?;
    // Reads hide such a column; its rows would silently get NULL.
    if let Some(hidden) = fields.iter().find(|f| f.field_type.to_arneb().is_none()) {
        return refuse(format!(
            "column '{}' has a type that is not supported",
            hidden.name
        ));
    }
    check_writable(&fields)?;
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
        let base = TableState::load(&self.client, namespace, name)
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
        let schema = check_table(table, &base)?;
        let data = match base.properties.get("write.data.path") {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!("{}/data", base.location.trim_end_matches('/')),
        };
        let state = WriteState {
            directory: format!("{data}/{query_id}"),
            base: base.without_history(),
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

    async fn begin_create(
        &self,
        _query_id: QueryId,
        _table: &TableReference,
        _schema: &[ColumnInfo],
    ) -> Result<WriteHandle, ConnectorError> {
        Err(ConnectorError::UnsupportedOperation(
            "creating Iceberg tables is not supported yet".to_owned(),
        ))
    }

    async fn writer(
        &self,
        handle: &WriteHandle,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn TableWriter>, ConnectorError> {
        let state = WriteState::of(handle)?;
        let fields = state.base.fields()?;
        let writer = IcebergDataWriter::new(&self.storage, &state.directory, &fields, memory_pool)?;
        Ok(Box::new(writer))
    }

    async fn commit(&self, handle: &WriteHandle, files: Vec<WrittenFile>) -> CommitOutcome {
        // An empty snapshot would say nothing.
        if files.is_empty() {
            return CommitOutcome::Committed;
        }
        let prepared = || {
            let files: Result<Vec<NewDataFile>, _> = files
                .iter()
                .map(|f| NewDataFile::deserialize(&f.state))
                .collect();
            let files = files.map_err(|e| {
                ConnectorError::WriteError(format!("invalid description of a data file: {e}"))
            })?;
            Ok((WriteState::of(handle)?, files, names(&handle.table)?))
        };
        let (state, files, (namespace, table)) = match prepared() {
            Ok(prepared) => prepared,
            Err(e) => return CommitOutcome::NotCommitted(e),
        };
        let append = Append {
            client: &self.client,
            storage: &self.storage,
            namespace,
            table,
            query_id: &handle.query_id.to_string(),
            files: &files,
        };
        append.commit(state.base).await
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
