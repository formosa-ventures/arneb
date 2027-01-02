//! The two-phase write interface: files first, then one commit.
//!
//! [`DDLProvider`](crate::DDLProvider) takes every row at once and applies
//! them in the same call, which suits tables in this process. A table in an
//! external catalog is written in steps instead:
//!
//! 1. [`begin_insert`](TableWriteProvider::begin_insert),
//!    [`begin_delete`](TableWriteProvider::begin_delete),
//!    [`begin_update`](TableWriteProvider::begin_update),
//!    [`begin_merge`](TableWriteProvider::begin_merge) or
//!    [`begin_create`](TableWriteProvider::begin_create) checks the target
//!    and returns a [`WriteHandle`];
//! 2. one or more [`TableWriter`]s write files that no reader sees yet;
//! 3. [`commit`](TableWriteProvider::commit) makes all of them visible in
//!    one change, or [`abort`](TableWriteProvider::abort) deletes them.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use arneb_common::error::ConnectorError;
use arneb_common::identifiers::QueryId;
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_execution::memory_pool::MemoryPool;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// A write that has begun: what a [`TableWriter`] needs, on this node or
/// another one, and what the commit checks the table against.
///
/// It serializes, so it never carries credentials: every node opens the
/// storage with its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriteHandle {
    /// The statement. The connector names its files after it, so that they
    /// can be told apart from every other statement's.
    pub query_id: QueryId,
    /// The target table, with its catalog and schema filled in.
    pub table: TableReference,
    /// The columns the writers take, in order.
    pub schema: Vec<ColumnInfo>,
    /// The connector's own state (locations, field IDs, base snapshot).
    pub state: serde_json::Value,
}

/// One file a [`TableWriter`] finished. It serializes, so a worker can
/// report it to the node that commits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WrittenFile {
    /// The statement's rows that the file accounts for. Of two files about the
    /// same rows, the other one has 0.
    pub rows: u64,
    /// Size of the file in bytes.
    pub bytes: u64,
    /// The connector's own description (path, column statistics).
    pub state: serde_json::Value,
}

/// How a commit ended.
#[derive(Debug)]
#[must_use = "the files may only be deleted when the commit did not happen"]
pub enum CommitOutcome {
    /// The table has the rows.
    Committed,
    /// The table does not have the rows and never will: the files can be
    /// deleted with [`TableWriteProvider::abort`].
    NotCommitted(ConnectorError),
    /// The catalog did not say whether it applied the commit. The files may
    /// be part of the table, so nothing may delete them, and the statement
    /// must not be run again on its own. The error says what to check.
    Unknown(ConnectorError),
}

/// Writes tables in two phases. A connector offers one through
/// [`ConnectorFactory::write_provider`](crate::ConnectorFactory::write_provider).
///
/// The caller has checked the session's privileges on the table.
#[async_trait]
pub trait TableWriteProvider: Send + Sync + Debug {
    /// Begins an append to an existing table. Fails, before any file is
    /// written, when the table cannot be written faithfully.
    ///
    /// `planned` holds the properties of the table the statement was
    /// planned against ([`TableProvider::properties`]); a table whose
    /// columns have changed since then is refused.
    ///
    /// [`TableProvider::properties`]: arneb_catalog::TableProvider::properties
    async fn begin_insert(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError>;

    /// Begins to delete rows of an existing table. The handle's schema is the
    /// columns that [`TableProvider::with_row_ids`] adds to the table, and a
    /// row given to a writer stands for the row of the table to delete.
    /// `planned` is as for [`begin_insert`](Self::begin_insert), and names the
    /// state of the table that the rows were read from: a commit after which
    /// they could not all be found there any more is a
    /// [`ConnectorError::WriteConflict`].
    ///
    /// [`TableProvider::with_row_ids`]: arneb_catalog::TableProvider::with_row_ids
    async fn begin_delete(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        let _ = (query_id, planned);
        Err(ConnectorError::UnsupportedOperation(format!(
            "DELETE: rows of '{table}' cannot be deleted"
        )))
    }

    /// Begins to replace rows of an existing table. The handle's schema is the
    /// table's, then the columns of [`begin_delete`](Self::begin_delete): a
    /// row given to a writer takes the place of the one it names. What is said
    /// there about `planned` holds, and it is a conflict, too, if somebody else
    /// has deleted a row meanwhile that this write replaces.
    async fn begin_update(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        let _ = (query_id, planned);
        Err(ConnectorError::UnsupportedOperation(format!(
            "UPDATE: rows of '{table}' cannot be replaced"
        )))
    }

    /// Begins to merge rows into an existing table. The handle's schema is that
    /// of [`begin_update`](Self::begin_update) and then a BOOLEAN. A writer
    /// deletes the row that its row names, if it names one, and adds the new
    /// one if the BOOLEAN is true; a row with NULL there is not for it. All
    /// columns take NULL: the writer checks those of a new row, and that no
    /// row is named twice, see [`ConnectorError::Data`]. What is said there
    /// about conflicts holds.
    async fn begin_merge(
        &self,
        query_id: QueryId,
        table: &TableReference,
        planned: &HashMap<String, String>,
    ) -> Result<WriteHandle, ConnectorError> {
        let _ = (query_id, planned);
        Err(ConnectorError::UnsupportedOperation(format!(
            "MERGE: rows cannot be merged into '{table}'"
        )))
    }

    /// Begins a new table with the columns `schema`. The table does not
    /// exist until the commit, which may have no files; one that exists already is
    /// [`ConnectorError::TableAlreadyExists`]. The handle's schema is what
    /// the writers take, which may differ from `schema` in types the format
    /// lacks.
    async fn begin_create(
        &self,
        query_id: QueryId,
        table: &TableReference,
        schema: &[ColumnInfo],
    ) -> Result<WriteHandle, ConnectorError>;

    /// Drops a table; one that does not exist is
    /// [`ConnectorError::TableNotFound`]. Its files may stay in the store.
    async fn drop_table(&self, table: &TableReference) -> Result<(), ConnectorError>;

    /// `handle` for writers that must not meet the files written with it: a
    /// query is run again, and tasks of the first run may still write.
    /// Aborting one of the two leaves the files of the other.
    fn renew(&self, handle: &WriteHandle) -> Result<WriteHandle, ConnectorError>;

    /// Opens a writer. A write may open several, one after the other or at
    /// the same time, on any node: their files never collide. Buffers are
    /// reserved on `memory_pool`, the statement's pool.
    async fn writer(
        &self,
        handle: &WriteHandle,
        memory_pool: &Arc<dyn MemoryPool>,
    ) -> Result<Box<dyn TableWriter>, ConnectorError>;

    /// Makes `files` part of the table in one change. The caller runs it to
    /// its end, even when the client has left.
    async fn commit(&self, handle: &WriteHandle, files: Vec<WrittenFile>) -> CommitOutcome;

    /// Deletes every file of a write that was not committed, those of
    /// failed writers included. Never called once a commit has ended
    /// [`Committed`](CommitOutcome::Committed) or
    /// [`Unknown`](CommitOutcome::Unknown). What it cannot delete it logs:
    /// the statement has already failed for another reason.
    async fn abort(&self, handle: &WriteHandle);
}

/// Writes batches to files that are not part of the table yet.
#[async_trait]
pub trait TableWriter: Send {
    /// Writes a batch with the handle's columns. Returns once the writer
    /// can take another one, so a slow store holds the query back.
    async fn write(&mut self, batch: RecordBatch) -> Result<(), ConnectorError>;

    /// Completes the last file and describes all of them. No file when no
    /// row was written.
    async fn finish(self: Box<Self>) -> Result<Vec<WrittenFile>, ConnectorError>;

    /// Gives up: stops unfinished uploads and deletes this writer's files.
    /// For a query that is re-run, whose rows will come again to a new
    /// writer.
    async fn abort(self: Box<Self>);
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;

    #[test]
    fn handles_and_files_survive_the_wire() {
        let handle = WriteHandle {
            query_id: QueryId::new(),
            table: TableReference {
                catalog: Some("lake".into()),
                schema: Some("sales".into()),
                table: "orders".into(),
            },
            schema: vec![ColumnInfo {
                name: "price".into(),
                data_type: DataType::Decimal128 {
                    precision: 15,
                    scale: 2,
                },
                nullable: true,
            }],
            state: serde_json::json!({"base_snapshot": i64::MAX}),
        };
        let json = serde_json::to_string(&handle).unwrap();
        assert_eq!(serde_json::from_str::<WriteHandle>(&json).unwrap(), handle);

        let file = WrittenFile {
            rows: 3,
            bytes: 120,
            state: serde_json::json!({"path": "s3://b/t/f.parquet"}),
        };
        let json = serde_json::to_string(&file).unwrap();
        assert_eq!(serde_json::from_str::<WrittenFile>(&json).unwrap(), file);
    }
}
