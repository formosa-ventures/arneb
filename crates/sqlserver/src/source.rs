//! Execution side: one scan partition = one remote `SELECT`, decoded row by
//! row into Arrow builders.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::MemoryConsumer;
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{column_info_to_arrow_schema, DataSource, ScanContext};
use arneb_rdbms::{
    build_select, translate_filters, RemoteTable, SplitPlan, TranslateOptions, Translation,
};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};
use tiberius::QueryItem;

use crate::catalog::CatalogState;
use crate::client::sqlserver_error;
use crate::decode::{RowDecoder, Target};
use crate::SqlServerDialect;

const DEFAULT_BATCH_SIZE: usize = 8192;

/// Limits on the filters of one statement. SQL Server refuses a statement
/// nested about 1000 levels deep (error 191) or with tens of thousands of
/// `IN` values (8623); a filter past these stays in Arneb.
const MAX_FILTER_DEPTH: usize = 200;
const MAX_FILTER_BYTES: usize = 64 * 1024;

/// Creates [`SqlServerDataSource`]s from the table properties the catalog
/// wrote at planning time.
#[derive(Debug, Clone)]
pub struct SqlServerConnectorFactory {
    state: Arc<CatalogState>,
}

impl SqlServerConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for SqlServerConnectorFactory {
    fn name(&self) -> &str {
        "sqlserver"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("sqlserver table '{table}': {e}"));
        let remote = RemoteTable::from_properties(properties).map_err(err)?;
        let split = SplitPlan::from_properties(properties).map_err(err)?;
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, remote table has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(SqlServerDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            remote,
            split,
        }))
    }
}

/// A SQL Server table (or view) as a partitioned data source.
#[derive(Debug)]
pub struct SqlServerDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
}

/// One partition's statement and output columns with their decoders.
struct PartitionPlan {
    sql: String,
    columns: Vec<ColumnInfo>,
    targets: Vec<(String, Target)>,
    translation: Translation,
}

impl SqlServerDataSource {
    /// The statement partition `partition` runs for `ctx`.
    fn plan_partition(&self, ctx: &ScanContext, partition: usize) -> Result<PartitionPlan, String> {
        let all: Vec<usize>;
        let indices: &[usize] = match &ctx.projection {
            Some(p) => p,
            None => {
                all = (0..self.schema.len()).collect();
                &all
            }
        };
        let mut columns = Vec::with_capacity(indices.len());
        let mut targets = Vec::with_capacity(indices.len());
        for &i in indices {
            let info = self
                .schema
                .get(i)
                .ok_or_else(|| format!("projection index {i} out of range"))?;
            targets.push((
                info.name.clone(),
                Target::for_column(
                    &info.name,
                    &self.remote.columns[i].remote_type,
                    &info.data_type,
                )?,
            ));
            columns.push(info.clone());
        }
        let mut translation = translate_filters(
            &ctx.filters,
            &self.schema,
            &self.remote,
            &SqlServerDialect,
            TranslateOptions {
                dynamic_from: ctx.dynamic_filters_start,
                compaction_threshold: self.state.config.domain_compaction_threshold,
            },
        );
        translation.drop_oversized(MAX_FILTER_DEPTH, MAX_FILTER_BYTES);
        let sql = build_select(
            &self.remote,
            Some(indices),
            &translation,
            self.split.range(partition).as_ref(),
            ctx.limit,
            &SqlServerDialect,
        )?;
        Ok(PartitionPlan {
            sql,
            columns,
            targets,
            translation,
        })
    }
}

#[async_trait]
impl DataSource for SqlServerDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.split.partition_count()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let table = format!("{}.{}", self.remote.schema, self.remote.name);
        let context = format!("sqlserver catalog '{}', table '{table}'", self.state.name);
        let fail = |e: String| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        if partition >= self.partition_count() {
            return Err(fail(format!(
                "partition {partition} out of range ({} partitions)",
                self.partition_count()
            )));
        }
        let plan = self.plan_partition(ctx, partition).map_err(fail)?;
        tracing::debug!(
            target: "arneb::rdbms",
            catalog = %self.state.name,
            table = %table,
            partition,
            dynamic_pushed = plan.translation.dynamic_pushed,
            dynamic_compacted = plan.translation.dynamic_compacted,
            dynamic_skipped = plan.translation.dynamic_skipped,
            sql = %plan.sql,
            "remote query"
        );
        Ok(build_stream(&self.state, context, plan, ctx))
    }
}

fn build_stream(
    state: &Arc<CatalogState>,
    context: String,
    plan: PartitionPlan,
    ctx: &ScanContext,
) -> SendableRecordBatchStream {
    let schema = column_info_to_arrow_schema(&plan.columns);
    let batch_size = ctx.batch_size.unwrap_or(DEFAULT_BATCH_SIZE).max(1);
    let mut decoder = RowDecoder::new(
        schema.clone(),
        plan.targets,
        batch_size.min(DEFAULT_BATCH_SIZE),
    );
    let mut reservation = MemoryConsumer::new("SqlServerScan").register(ctx.memory_pool.clone());
    let state = state.clone();
    let sql = plan.sql;
    let error = move |e: String| -> ArnebError {
        ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
    };
    let inner = async_stream::try_stream! {
        // Dropped before `finished`, the lease closes the connection, which
        // stops the statement.
        let mut lease = state.connections.get().await.map_err(&error)?;
        let mut result = lease
            .client()
            .simple_query(sql)
            .await
            .map_err(|e| error(sqlserver_error(&e)))?;
        while let Some(item) = result
            .next()
            .await
            .transpose()
            .map_err(|e| error(sqlserver_error(&e)))?
        {
            let QueryItem::Row(row) = item else { continue };
            decoder.push(&row).map_err(&error)?;
            if decoder.rows() >= batch_size {
                let batch = decoder.take_batch().map_err(&error)?;
                // Track the decode buffer at the size of the batch just
                // produced (the builders refill to about that size).
                // Infallible, like the Parquet scan: a scan cannot spill.
                let bytes = arneb_common::memory_pool::batch_memory_size(&batch);
                let held = reservation.size();
                if bytes > held {
                    reservation.grow(bytes - held);
                } else {
                    reservation.shrink(held - bytes);
                }
                yield batch;
            }
        }
        drop(result);
        lease.finished();
        drop(lease);
        reservation.free();
        if decoder.rows() > 0 {
            yield decoder.take_batch().map_err(&error)?;
        }
    }
    .boxed();
    Box::pin(SqlServerStream { schema, inner })
}

struct SqlServerStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for SqlServerStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for SqlServerStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
