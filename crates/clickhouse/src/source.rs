//! Execution side: one scan is one remote `SELECT ... FORMAT ArrowStream`.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::MemoryConsumer;
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{column_info_to_arrow_schema, AggregatePushdown, DataSource, ScanContext};
use arneb_rdbms::{build_select, translate_filters, RemoteTable, TranslateOptions, Translation};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};

use crate::catalog::CatalogState;
use crate::decode::BatchReader;
use crate::pushdown::plan_aggregate;
use crate::ClickhouseDialect;

/// Limits on the filters of one statement. ClickHouse refuses a statement
/// nested deeper than 1000 levels (`max_parser_depth`) or longer than 256 KiB
/// (`max_query_size`); a filter past these stays in Arneb.
const MAX_FILTER_DEPTH: usize = 200;
const MAX_FILTER_BYTES: usize = 128 * 1024;

/// Creates [`ClickhouseDataSource`]s from the table properties the catalog
/// wrote at planning time.
#[derive(Debug, Clone)]
pub struct ClickhouseConnectorFactory {
    state: Arc<CatalogState>,
}

impl ClickhouseConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for ClickhouseConnectorFactory {
    fn name(&self) -> &str {
        "clickhouse"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("clickhouse table '{table}': {e}"));
        let remote = RemoteTable::from_properties(properties).map_err(err)?;
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, remote table has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(ClickhouseDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            remote,
        }))
    }
}

/// A ClickHouse table (or view), read as one stream.
#[derive(Debug)]
pub struct ClickhouseDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    remote: RemoteTable,
}

#[async_trait]
impl DataSource for ClickhouseDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    fn pushdown_aggregate(&self, request: &AggregatePushdown<'_>) -> Option<Arc<dyn DataSource>> {
        if !self.state.config.aggregation_pushdown_enabled {
            return None;
        }
        // The table is one partition, so a partial aggregate covers all of
        // it, like a complete one.
        Some(Arc::new(ClickhouseAggregateSource {
            state: self.state.clone(),
            table: format!("{}.{}", self.remote.schema, self.remote.name),
            schema: request.output_schema.to_vec(),
            sql: plan_aggregate(&self.remote, &self.schema, request)?,
        }))
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let table = format!("{}.{}", self.remote.schema, self.remote.name);
        let context = format!("clickhouse catalog '{}', table '{table}'", self.state.name);
        let fail = |e: String| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        if partition >= self.partition_count() {
            return Err(fail(format!("partition {partition} out of range")));
        }
        let columns: Vec<ColumnInfo> = match &ctx.projection {
            None => self.schema.clone(),
            Some(indices) => indices
                .iter()
                .map(|&i| self.schema.get(i).cloned())
                .collect::<Option<_>>()
                .ok_or_else(|| fail("projection index out of range".into()))?,
        };
        let mut translation = translate_filters(
            &ctx.filters,
            &self.schema,
            &self.remote,
            &ClickhouseDialect,
            TranslateOptions {
                dynamic_from: ctx.dynamic_filters_start,
                compaction_threshold: self.state.config.domain_compaction_threshold,
            },
        );
        drop_oversized(&mut translation);
        let sql = build_select(
            &self.remote,
            ctx.projection.as_deref(),
            &translation,
            None,
            ctx.limit,
            &ClickhouseDialect,
        )
        .map_err(fail)?;
        tracing::debug!(
            target: "arneb::rdbms",
            catalog = %self.state.name,
            table = %table,
            partition,
            dynamic_pushed = translation.dynamic_pushed,
            dynamic_compacted = translation.dynamic_compacted,
            dynamic_skipped = translation.dynamic_skipped,
            sql = %sql,
            "remote query"
        );
        Ok(stream(
            self.state.clone(),
            context,
            format!("{sql} FORMAT ArrowStream"),
            &columns,
            ctx,
        ))
    }
}

/// The result of an aggregate that ClickHouse computes.
#[derive(Debug)]
struct ClickhouseAggregateSource {
    state: Arc<CatalogState>,
    table: String,
    schema: Vec<ColumnInfo>,
    sql: String,
}

#[async_trait]
impl DataSource for ClickhouseAggregateSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = format!(
            "clickhouse catalog '{}', table '{}'",
            self.state.name, self.table
        );
        if partition >= self.partition_count() {
            return Err(ExecutionError::InvalidOperation(format!(
                "{context}: partition {partition} out of range"
            )));
        }
        tracing::debug!(
            target: "arneb::rdbms",
            catalog = %self.state.name,
            table = %self.table,
            partition,
            sql = %self.sql,
            "remote aggregate"
        );
        Ok(stream(
            self.state.clone(),
            context,
            format!("{} FORMAT ArrowStream", self.sql),
            &self.schema,
            ctx,
        ))
    }
}

/// Leaves to Arneb the filters that would make ClickHouse refuse the
/// statement.
pub(crate) fn drop_oversized(translation: &mut Translation) {
    let before = translation.conjuncts.len();
    let mut bytes = 0;
    translation.conjuncts.retain(|sql| {
        let fits = nesting(sql) <= MAX_FILTER_DEPTH && bytes + sql.len() <= MAX_FILTER_BYTES;
        if fits {
            bytes += sql.len();
        }
        fits
    });
    if translation.conjuncts.len() != before {
        translation.complete = false;
    }
}

/// How deep `sql` nests parentheses (those inside strings count too, which
/// only makes the answer larger).
fn nesting(sql: &str) -> usize {
    let (mut depth, mut deepest) = (0usize, 0);
    for b in sql.bytes() {
        match b {
            b'(' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn stream(
    state: Arc<CatalogState>,
    context: String,
    sql: String,
    columns: &[ColumnInfo],
    ctx: &ScanContext,
) -> SendableRecordBatchStream {
    let schema = column_info_to_arrow_schema(columns);
    let mut reservation = MemoryConsumer::new("ClickhouseScan").register(ctx.memory_pool.clone());
    let error = move |e: String| -> ArnebError {
        ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
    };
    let read_schema = schema.clone();
    let inner = async_stream::try_stream! {
        let answer = state.client.query(sql).await.map_err(&error)?;
        // A dropped stream drops the reader and with it the connection,
        // which stops the query on the server.
        let mut reader = BatchReader::new(answer, read_schema);
        while let Some(batch) = reader.next().await.map_err(&error)? {
            // Tracks the read buffer at the size of the batch just decoded.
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
        reservation.free();
    }
    .boxed();
    Box::pin(ClickhouseStream { schema, inner })
}

struct ClickhouseStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for ClickhouseStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for ClickhouseStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_the_server_would_refuse_stay_local() {
        let deep = format!("{}a = 1{}", "(".repeat(201), ")".repeat(201));
        let long = format!("(a = '{}')", "x".repeat(MAX_FILTER_BYTES));
        let mut t = Translation {
            conjuncts: vec!["(a = 1)".into(), deep, long, "((b) = (2))".into()],
            complete: true,
            ..Default::default()
        };
        drop_oversized(&mut t);
        assert_eq!(t.conjuncts, ["(a = 1)", "((b) = (2))"]);
        assert!(!t.complete, "a LIMIT must not be pushed then");
        t.complete = true;
        drop_oversized(&mut t);
        assert!(t.complete);
    }
}
