//! `INSERT` and `CREATE TABLE [AS SELECT]` through a [`TableWriteProvider`]:
//! the source's batches go to files as they arrive, and one commit makes
//! them part of the table.
//!
//! Whatever ends the statement before the commit starts (an error, a
//! cancel, a timeout) deletes its files. Once the commit has started it runs
//! to its end, and only its outcome decides about the files.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::error::{ArnebError, ConnectorError};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::{
    CommitOutcome, ConnectorRegistry, TableWriteProvider, TableWriter, WriteHandle, WrittenFile,
};
use arneb_execution::memory_pool::MemoryPool;
use arneb_planner::{AnalyzerContext, LogicalPlan};
use arrow::record_batch::RecordBatch;
use futures::future::{select, BoxFuture, Either};
use tokio::sync::Notify;
use tracing::Instrument;

use crate::command::conform;
use crate::pipeline::{execute_logical_plan, BatchSink, DistributedExecutor, RowCap};
use crate::remote_write::RemoteWrite;

/// Writes the rows of `source` with the write begun as `handle`, commits
/// it and returns their number. `creates`: the commit creates the table, so
/// there is one without rows as well.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write(
    provider: Arc<dyn TableWriteProvider>,
    handle: WriteHandle,
    creates: bool,
    name: &TableReference,
    source: LogicalPlan,
    analyzer_ctx: &AnalyzerContext,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Result<u64, ArnebError> {
    let failed = Arc::new(Notify::new());
    let mut write = Write {
        provider,
        handle: Arc::new(handle),
        creates,
        name: name.clone(),
        memory_pool: Arc::clone(memory_pool),
        writer: None,
        discarded: Vec::new(),
        pending: Vec::new(),
        remote: false,
        files: Vec::new(),
        replaced: Vec::new(),
        error: None,
        failed: Arc::clone(&failed),
        uncommitted: true,
    };
    let query = Box::pin(execute_logical_plan(
        source,
        analyzer_ctx,
        catalogs,
        connectors,
        distributed_executor,
        memory_pool,
        Some(RowCap {
            rows: usize::MAX,
            sink: &mut write,
        }),
    ));
    // A write that has failed stops the query, which may have hours to go.
    let result = match select(query, Box::pin(failed.notified())).await {
        Either::Left((result, _)) => result.map(|_| ()),
        Either::Right(_) => Ok(()),
    };
    if let Some(error) = write.error.take() {
        return Err(error);
    }
    result?;
    write.finish().await
}

/// A write that has begun. Dropping it deletes the files that are not
/// wanted: all of them before the commit, those of earlier runs after it.
struct Write {
    provider: Arc<dyn TableWriteProvider>,
    handle: Arc<WriteHandle>,
    creates: bool,
    /// The table as the statement names it.
    name: TableReference,
    memory_pool: Arc<dyn MemoryPool>,
    /// Opened for the first row.
    writer: Option<Box<dyn TableWriter>>,
    /// Writers whose rows will come again.
    discarded: Vec<Box<dyn TableWriter>>,
    /// Batches pushed and not yet written; [`BatchSink::ready`] writes them.
    pending: Vec<RecordBatch>,
    /// Whether workers write with `handle`.
    remote: bool,
    /// What they have written.
    files: Vec<WrittenFile>,
    /// Handles of earlier runs of the query, whose files are not wanted.
    replaced: Vec<Arc<WriteHandle>>,
    error: Option<ArnebError>,
    /// Told when `error` is set.
    failed: Arc<Notify>,
    uncommitted: bool,
}

impl Write {
    async fn write_pending(&mut self) -> Result<(), ArnebError> {
        while let Some(writer) = self.discarded.pop() {
            writer.abort().await;
        }
        for batch in std::mem::take(&mut self.pending) {
            if self.writer.is_none() {
                let opened = self.provider.writer(&self.handle, &self.memory_pool).await;
                self.writer = Some(opened?);
            }
            if let Some(writer) = &mut self.writer {
                writer.write(batch).await?;
            }
        }
        Ok(())
    }

    /// Completes the files and commits them.
    async fn finish(mut self) -> Result<u64, ArnebError> {
        self.write_pending().await?;
        let mut files = std::mem::take(&mut self.files);
        if let Some(writer) = self.writer.take() {
            files.extend(writer.finish().await?);
        }
        if files.is_empty() && !self.creates {
            return Ok(0);
        }
        let rows = files.iter().map(|f| f.rows).sum();
        // From here on the outcome decides. No await in between: the caller
        // may stop polling at any of them.
        self.uncommitted = false;
        settle(Arc::clone(&self.provider), Arc::clone(&self.handle), files).await?;
        Ok(rows)
    }
}

/// Creates the table `table` with the columns `schema` and no rows.
pub(crate) async fn create(
    provider: Arc<dyn TableWriteProvider>,
    table: &TableReference,
    schema: &[ColumnInfo],
) -> Result<(), ArnebError> {
    let query_id = crate::statement_query_id();
    let handle = provider.begin_create(query_id, table, schema).await?;
    settle(provider, Arc::new(handle), Vec::new()).await
}

/// Runs the commit to its end, even if the caller stops polling.
async fn settle(
    provider: Arc<dyn TableWriteProvider>,
    handle: Arc<WriteHandle>,
    files: Vec<WrittenFile>,
) -> Result<(), ArnebError> {
    let commit = commit(provider, Arc::clone(&handle), files);
    match tokio::spawn(commit.in_current_span()).await {
        Ok(CommitOutcome::Committed) => Ok(()),
        Ok(CommitOutcome::NotCommitted(e) | CommitOutcome::Unknown(e)) => Err(e.into()),
        Err(e) => Err(ConnectorError::WriteError(format!(
            "the outcome of the commit to {} is unknown: {e}",
            handle.table
        ))
        .into()),
    }
}

/// Commits and logs how that ended, as the client may be gone.
async fn commit(
    provider: Arc<dyn TableWriteProvider>,
    handle: Arc<WriteHandle>,
    files: Vec<WrittenFile>,
) -> CommitOutcome {
    let (table, query_id) = (&handle.table, &handle.query_id);
    let count = files.len();
    let outcome = provider.commit(&handle, files).await;
    match &outcome {
        CommitOutcome::Committed => {
            tracing::info!(%table, %query_id, files = count, "write committed");
        }
        CommitOutcome::NotCommitted(error) => {
            tracing::warn!(%table, %query_id, %error, "write not committed");
            provider.abort(&handle).await;
        }
        CommitOutcome::Unknown(error) => {
            tracing::error!(%table, %query_id, %error, "outcome of a write is unknown");
        }
    }
    outcome
}

impl BatchSink for Write {
    fn push(&mut self, batch: RecordBatch) {
        if self.error.is_some() || batch.num_rows() == 0 {
            return;
        }
        match conform(batch, &self.handle.schema, &self.name) {
            Ok(batch) => self.pending.push(batch),
            Err(error) => self.error = Some(error),
        }
    }

    fn reset(&mut self) {
        self.pending.clear();
        self.error = None;
        self.discarded.extend(self.writer.take());
        self.files.clear();
        if std::mem::take(&mut self.remote) {
            match self.provider.renew(&self.handle) {
                Ok(new) => {
                    let old = std::mem::replace(&mut self.handle, Arc::new(new));
                    self.replaced.push(old);
                }
                Err(e) => self.error = Some(e.into()),
            }
        }
    }

    fn remote_write(&mut self) -> Option<RemoteWrite> {
        self.remote = true;
        Some(RemoteWrite::new(WriteHandle::clone(&self.handle)))
    }

    fn push_files(&mut self, files: Vec<WrittenFile>) {
        self.files.extend(files);
    }

    fn ready(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            if self.error.is_none() {
                self.error = self.write_pending().await.err();
            }
            if self.error.is_some() {
                // The statement ends now; it must not send another batch.
                self.failed.notify_one();
                std::future::pending::<()>().await;
            }
        })
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        let mut handles = std::mem::take(&mut self.replaced);
        if self.uncommitted {
            handles.push(Arc::clone(&self.handle));
        }
        if handles.is_empty() {
            return;
        }
        let writers: Vec<_> = self.discarded.drain(..).chain(self.writer.take()).collect();
        let provider = Arc::clone(&self.provider);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                for writer in writers {
                    writer.abort().await;
                }
                for handle in handles {
                    provider.abort(&handle).await;
                }
            });
        }
    }
}

#[cfg(test)]
#[path = "write_table_tests.rs"]
mod tests;
