//! Writes that run on workers: a task writes the rows of its plan to files
//! and sends the descriptions of the files instead of the rows. The commit
//! stays with the node the statement came to.

use std::fmt;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::{
    ConnectorFactory, TableWriteProvider, TableWriter, WriteHandle, WrittenFile,
};
use arneb_execution::memory_pool::MemoryPool;
use arneb_execution::ExecutionPlan;
use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::command::conform;
use crate::pipeline::pad_char_batch;

/// Name of the one column of [`RemoteWrite::file_columns`]. A worker that
/// does not know of writes sends its rows, which must not pass for files.
const FILE_COLUMN: &str = "$written_file";

/// What a task needs to write its rows to files of a write that has begun.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteWrite {
    handle: WriteHandle,
    /// Index and length of the source's `CHAR(n)` columns.
    char_columns: Vec<(usize, u32)>,
}

impl RemoteWrite {
    pub(crate) fn new(handle: WriteHandle) -> Self {
        Self {
            handle,
            char_columns: Vec::new(),
        }
    }

    pub(crate) fn with_char_columns(mut self, columns: Vec<(usize, u32)>) -> Self {
        self.char_columns = columns;
        self
    }

    /// The catalog of the table.
    pub fn catalog(&self) -> &str {
        self.handle.table.catalog.as_deref().unwrap_or_default()
    }

    /// The columns of the plan that [`over`](Self::over) makes.
    pub fn file_columns() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: FILE_COLUMN.to_owned(),
            data_type: DataType::Utf8,
            nullable: false,
        }]
    }

    /// The files a batch of such a plan describes.
    pub fn files(batch: &RecordBatch) -> Result<Vec<WrittenFile>, ExecutionError> {
        let invalid = |why: String| {
            ExecutionError::InvalidOperation(format!(
                "a worker did not describe the files it wrote: {why}"
            ))
        };
        let schema = batch.schema();
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let column = match names[..] {
            [FILE_COLUMN] => batch.column(0).as_any().downcast_ref::<StringArray>(),
            _ => None,
        };
        let column = column.ok_or_else(|| invalid(format!("it sent the columns {names:?}")))?;
        let parse = |file: Option<&str>| serde_json::from_str(file.unwrap_or_default());
        let files: Result<_, _> = column.iter().map(parse).collect();
        files.map_err(|e| invalid(e.to_string()))
    }

    /// The plan that writes the rows of `input`, which has one partition,
    /// and returns a row for every file. `connector` is that of
    /// [`catalog`](Self::catalog) on this node.
    pub fn over(
        self,
        input: Arc<dyn ExecutionPlan>,
        connector: &dyn ConnectorFactory,
        memory_pool: Arc<dyn MemoryPool>,
    ) -> Result<Arc<dyn ExecutionPlan>, ExecutionError> {
        let provider = connector.write_provider().ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "catalog '{}' takes no writes on this worker",
                self.catalog()
            ))
        })?;
        Ok(Arc::new(TableWriteExec {
            write: self,
            input,
            provider,
            memory_pool,
        }))
    }
}

/// See [`RemoteWrite::over`].
struct TableWriteExec {
    write: RemoteWrite,
    input: Arc<dyn ExecutionPlan>,
    provider: Arc<dyn TableWriteProvider>,
    memory_pool: Arc<dyn MemoryPool>,
}

impl fmt::Debug for TableWriteExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableWriteExec")
            .field("table", &self.write.handle.table)
            .field("input", &self.input)
            .finish_non_exhaustive()
    }
}

/// Deletes the files of a writer that is dropped before it has finished.
struct Unfinished(Option<Box<dyn TableWriter>>);

impl Drop for Unfinished {
    fn drop(&mut self) {
        let runtime = tokio::runtime::Handle::try_current();
        if let (Some(writer), Ok(runtime)) = (self.0.take(), runtime) {
            runtime.spawn(writer.abort());
        }
    }
}

impl TableWriteExec {
    async fn write(&self) -> Result<Vec<WrittenFile>, ArnebError> {
        let handle = &self.write.handle;
        let mut rows = self.input.execute(0).await?;
        let mut open = Unfinished(None);
        while let Some(batch) = rows.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = pad_char_batch(&self.write.char_columns, batch)?;
            let batch = conform(batch, &handle.schema, &handle.table)?;
            if open.0.is_none() {
                open.0 = Some(self.provider.writer(handle, &self.memory_pool).await?);
            }
            if let Some(writer) = &mut open.0 {
                writer.write(batch).await?;
            }
        }
        match open.0.take() {
            Some(writer) => Ok(writer.finish().await?),
            None => Ok(Vec::new()),
        }
    }
}

#[async_trait]
impl ExecutionPlan for TableWriteExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        RemoteWrite::file_columns()
    }

    async fn execute(&self, _: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let files = self.write().await.map_err(|e| match e {
            ArnebError::Execution(e) => e,
            ArnebError::Connector(ConnectorError::Data { kind, message }) => {
                ExecutionError::Data { kind, message }
            }
            e => ExecutionError::InvalidOperation(e.to_string()),
        })?;
        let files: Result<Vec<_>, _> = files.iter().map(serde_json::to_string).collect();
        let files = files.map_err(|e| ExecutionError::InvalidOperation(e.to_string()))?;
        let schema = arneb_execution::column_info_to_arrow_schema(&self.schema());
        let files = Arc::new(StringArray::from(files));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![files])?;
        Ok(stream_from_batches(schema, vec![batch]))
    }

    fn display_name(&self) -> &str {
        "TableWriteExec"
    }
}
