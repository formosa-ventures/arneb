//! Execution side: one scan partition = one remote `SELECT`, which the
//! driver decodes into Arrow.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{DataSource, ScanContext};
use arneb_rdbms::{
    build_select, translate_filters, RemoteColumn, RemoteTable, SplitPlan, TranslateOptions,
    Translation,
};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};
use oracledb::{BindParameters, Connection, Error, ErrorKind};
use tokio::sync::mpsc;

use crate::catalog::CatalogState;
use crate::client::{oracle_error, spawn};
use crate::decode::{is_long, Decoder};
use crate::OracleDialect;

const DEFAULT_BATCH_SIZE: usize = 8192;
/// Rows in a batch with `CLOB` or `BLOB` columns.
const LONG_BATCH_SIZE: usize = 256;

/// Limits on the filters of one statement, as in the other connectors: a
/// filter past these stays in Arneb.
const MAX_FILTER_DEPTH: usize = 200;
const MAX_FILTER_BYTES: usize = 64 * 1024;

/// Creates [`OracleDataSource`]s from the table properties the catalog wrote
/// at planning time.
#[derive(Debug, Clone)]
pub struct OracleConnectorFactory {
    state: Arc<CatalogState>,
}

impl OracleConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for OracleConnectorFactory {
    fn name(&self) -> &str {
        "oracle"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("oracle table '{table}': {e}"));
        let remote = RemoteTable::from_properties(properties).map_err(err)?;
        let split = SplitPlan::from_properties(properties).map_err(err)?;
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, remote table has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(OracleDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            remote,
            split,
        }))
    }
}

/// An Oracle table (or view) as a partitioned data source.
#[derive(Debug)]
pub struct OracleDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    remote: RemoteTable,
    split: SplitPlan,
}

/// One partition's statement and how its rows are read.
struct PartitionPlan {
    sql: String,
    decoder: Decoder,
    batch_size: usize,
    translation: Translation,
}

impl OracleDataSource {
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
        let columns: Vec<(&ColumnInfo, &RemoteColumn)> = indices
            .iter()
            .map(|&i| Some((self.schema.get(i)?, self.remote.columns.get(i)?)))
            .collect::<Option<_>>()
            .ok_or("projection index out of range")?;
        let decoder = Decoder::new(&columns)?;
        let mut batch_size = ctx.batch_size.unwrap_or(DEFAULT_BATCH_SIZE);
        batch_size = batch_size.min(ctx.limit.unwrap_or(usize::MAX));
        batch_size = batch_size.min(match columns.iter().any(|(_, remote)| is_long(remote)) {
            true => LONG_BATCH_SIZE,
            false => DEFAULT_BATCH_SIZE,
        });
        let mut translation = translate_filters(
            &ctx.filters,
            &self.schema,
            &self.remote,
            &OracleDialect,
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
            &OracleDialect,
        )?;
        Ok(PartitionPlan {
            sql,
            decoder,
            batch_size: batch_size.max(1),
            translation,
        })
    }
}

#[async_trait]
impl DataSource for OracleDataSource {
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
        let context = format!("oracle catalog '{}', table '{table}'", self.state.name);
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

/// A batch, or `None` after the last one: a thread that ends without it
/// (the driver panicked) has not read everything.
type Message = Result<Option<RecordBatch>, String>;

fn build_stream(
    state: &Arc<CatalogState>,
    context: String,
    plan: PartitionPlan,
    ctx: &ScanContext,
) -> SendableRecordBatchStream {
    let schema = plan.decoder.schema.clone();
    let mut reservation = MemoryConsumer::new("OracleScan").register(ctx.memory_pool.clone());
    let state = state.clone();
    let error = move |e: String| -> ArnebError {
        ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
    };
    let inner = async_stream::try_stream! {
        let lease = state.connections.get().await.map_err(&error)?;
        let (sender, mut receiver) = mpsc::channel::<Message>(1);
        spawn(move || {
            let end = lease.run(|connection| read(connection, &plan, &sender));
            // No one may be listening any more.
            let _ = sender.blocking_send(end.map(|()| None));
        })
        .map_err(&error)?;
        while let Some(batch) = receiver
            .recv()
            .await
            .ok_or_else(|| error("the Oracle driver panicked".into()))?
            .map_err(&error)?
        {
            // One batch waits in the channel while the thread builds the
            // next. Infallible, like the Parquet scan: a scan cannot spill.
            let bytes = 2 * batch_memory_size(&batch);
            let held = reservation.size();
            if bytes > held {
                reservation.grow(bytes - held);
            } else {
                reservation.shrink(held - bytes);
            }
            yield batch;
        }
        reservation.free();
    }
    .boxed();
    Box::pin(OracleStream { schema, inner })
}

/// Runs the statement and sends its batches until no one receives them.
/// The connection can be used again afterwards, also when rows are left.
fn read(
    connection: &Connection,
    plan: &PartitionPlan,
    sender: &mpsc::Sender<Message>,
) -> Result<(), String> {
    let open = || {
        connection
            .statement(&plan.sql)?
            // Each query has its own literals.
            .exclude_from_cache()
            .fetch_array_size(plan.batch_size as u32)
            .prefetch_rows(plan.batch_size as u32)
            .arrow_batch_size(plan.batch_size)
            .with_requested_schema(plan.decoder.requested.clone())
            .build()?
            .query_arrow_batches(BindParameters::default())
    };
    for batch in open().map_err(|e| read_error(&e))? {
        let batch = batch.map_err(|e| match &e {
            ArrowError::ExternalError(source) => match source.downcast_ref() {
                Some(e) => read_error(e),
                None => source.to_string(),
            },
            _ => e.to_string(),
        })?;
        let batch = plan.decoder.decode(&batch)?;
        if sender.blocking_send(Ok(Some(batch))).is_err() {
            return Ok(());
        }
    }
    Ok(())
}

fn read_error(e: &Error) -> String {
    match e.kind() {
        // The other NUMBER columns were declared with the scale they have.
        ErrorKind::CannotConvertToArrowDecimal(number, precision, scale) => format!(
            "the NUMBER {number} does not fit DECIMAL({precision},{scale}); \
             unconstrained_numeric_scale sets the scale of NUMBER columns that declare none"
        ),
        _ => oracle_error(e),
    }
}

struct OracleStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for OracleStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for OracleStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
