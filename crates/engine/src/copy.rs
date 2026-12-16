//! `COPY (query) TO 'path'`: plans the query like any other and writes its
//! rows to the file as they are produced, through the catalog manager's
//! file access (which decides whether this session may write files).

use std::sync::Arc;

use arneb_catalog::{CatalogManager, FileSink, FileWriteRequest};
use arneb_common::error::{ArnebError, CatalogError};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::ExecutionPlan;
use arneb_planner::SqlDialect;
use arneb_sql_parser::ast::{CopyOptions, Query, Statement};
use arneb_sql_parser::Span;
use arrow::record_batch::RecordBatch;

use crate::pipeline::{
    execute_logical_plan, query_planner, BatchSink, DistributedExecutor, RowCap,
};

/// Hands each batch to the file, counting rows; keeps the first error.
struct FileBatches {
    file: Box<dyn FileSink>,
    rows: u64,
    error: Option<CatalogError>,
}

impl BatchSink for FileBatches {
    fn push(&mut self, batch: RecordBatch) {
        if self.error.is_some() {
            return;
        }
        match self.file.write(&batch) {
            Ok(()) => self.rows += batch.num_rows() as u64,
            Err(error) => self.error = Some(error),
        }
    }

    fn reset(&mut self) {
        self.rows = 0;
        self.error = self.file.reset().err();
    }
}

/// Runs a `COPY ... TO`. The result is a [`crate::CommandExec`] tagged
/// `COPY` with the rows written.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute(
    query: Query,
    span: Span,
    path: String,
    options: CopyOptions,
    catalogs: &CatalogManager,
    connectors: &ConnectorRegistry,
    distributed_executor: Option<&dyn DistributedExecutor>,
    memory_pool: &Arc<dyn arneb_execution::memory_pool::MemoryPool>,
    dialect: SqlDialect,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<RecordBatch>), ArnebError> {
    let statement = Statement::Query {
        query: Box::new(query),
        span,
    };
    let (plan, analyzer_ctx) = query_planner(catalogs, distributed_executor)
        .with_dialect(dialect)
        .plan_statement_with_context(&statement)
        .await?;
    let schema = arneb_execution::column_info_to_arrow_schema(&plan.schema());
    let file = catalogs
        .create_file(&FileWriteRequest {
            path,
            format: options.format,
            header: options.header,
            delimiter: options.delimiter,
            schema: Arc::clone(&schema),
        })
        .await?;
    let mut sink = FileBatches {
        file,
        rows: 0,
        error: None,
    };
    Box::pin(execute_logical_plan(
        plan,
        &analyzer_ctx,
        catalogs,
        connectors,
        distributed_executor,
        memory_pool,
        Some(RowCap {
            rows: usize::MAX,
            sink: &mut sink,
        }),
    ))
    .await?;
    if let Some(error) = sink.error {
        return Err(error.into());
    }
    let rows = sink.rows;
    sink.file.finish(schema).await?;
    crate::command::done("COPY", Some(rows))
}
