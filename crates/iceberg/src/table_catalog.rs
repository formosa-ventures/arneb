//! What a commit needs from the catalog that knows a table's current
//! metadata.

use std::fmt::Debug;

use arneb_common::error::ConnectorError;
use async_trait::async_trait;
use serde_json::Value;

use crate::commit::TableState;
use crate::rest::RestClient;

/// How the catalog answered a commit.
#[derive(Debug)]
pub enum CommitAnswer {
    /// Applied.
    Applied,
    /// The request did not reach the catalog, or it was turned away before
    /// being looked at. It can be sent again.
    NotProcessed(String),
    /// Not applied: the table is not as the request requires (409).
    Conflict(String),
    /// Not applied, and sending it again will not help.
    Rejected(String),
    /// It may or may not have been applied, or may still be.
    Unknown(String),
}

/// A catalog whose Iceberg tables can be written.
#[async_trait]
pub trait TableCatalog: Debug + Send + Sync {
    /// The current metadata of a table; `Ok(None)` when it does not exist.
    async fn load(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<TableState>, ConnectorError>;

    /// Applies `request`, a commit as the REST specification has it, if the
    /// table is as its requirements say.
    async fn commit(&self, namespace: &str, table: &str, request: &Value) -> CommitAnswer;

    /// The metadata of a new, unpartitioned table with the Iceberg schema
    /// `schema`, which is not created yet.
    async fn stage_create(
        &self,
        namespace: &str,
        table: &str,
        schema: &Value,
    ) -> Result<TableState, ConnectorError>;

    /// Drops a table.
    async fn drop_table(&self, namespace: &str, table: &str) -> Result<(), ConnectorError>;
}

#[async_trait]
impl TableCatalog for RestClient {
    async fn load(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<TableState>, ConnectorError> {
        self.table_metadata(namespace, table).await
    }

    async fn commit(&self, namespace: &str, table: &str, request: &Value) -> CommitAnswer {
        self.commit_table(namespace, table, request).await
    }

    async fn stage_create(
        &self,
        namespace: &str,
        table: &str,
        schema: &Value,
    ) -> Result<TableState, ConnectorError> {
        // As for a drop: access rules are checked on the listed spelling.
        if !self.has_namespace(namespace).await? {
            return Err(ConnectorError::WriteError(format!(
                "cannot create Iceberg table '{namespace}.{table}': the catalog has no namespace \
                 '{namespace}'"
            )));
        }
        RestClient::stage_create(self, namespace, table, schema).await
    }

    async fn drop_table(&self, namespace: &str, table: &str) -> Result<(), ConnectorError> {
        RestClient::drop_table(self, namespace, table).await
    }
}
