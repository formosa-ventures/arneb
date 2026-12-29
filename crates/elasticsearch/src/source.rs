//! Execution side: one scan partition is one slice of a scroll.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{
    column_info_to_arrow_schema, AggregatePushdown, DataSource, ScanContext, TopNPushdown,
};
use arneb_planner::PlanExpr;
use arrow::array::RecordBatch;
use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};
use reqwest::Method;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::catalog::CatalogState;
use crate::client::{parse, Scroll};
use crate::decode::{batch, empty_rows, Page, Shards};
use crate::mapping::{Column, Kind, Read, Table};
use crate::pushdown;
use crate::query::translate;

/// How long the server keeps a scroll between two pages. A scan's consumer
/// can pause while a join builds its other side.
const KEEP_ALIVE: &str = "10m";
/// The parts of an answer that are read. The rest, such as each hit's index
/// and score, is not worth sending.
const ANSWER: &str = "_scroll_id,timed_out,_shards.failed,_shards.failures,hits.total,\
                      hits.hits._id,hits.hits.fields,hits.hits._source,error,status";
/// The parameters of the search that opens a scroll.
const OPEN: &[(&str, &str)] = &[
    ("scroll", KEEP_ALIVE),
    ("allow_partial_search_results", "false"),
    ("filter_path", ANSWER),
];
/// Rows per batch when only their number is known.
const COUNT_BATCH: u64 = 8192;

/// Creates [`ElasticsearchDataSource`]s from the table properties the
/// catalog wrote at planning time.
#[derive(Debug, Clone)]
pub struct ElasticsearchConnectorFactory {
    state: Arc<CatalogState>,
}

impl ElasticsearchConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for ElasticsearchConnectorFactory {
    fn name(&self) -> &str {
        "elasticsearch"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err =
            |e: String| ConnectorError::ReadError(format!("elasticsearch table '{table}': {e}"));
        let remote = Table::from_properties(properties).map_err(err)?;
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, the index has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(ElasticsearchDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            table: Arc::new(remote),
        }))
    }
}

/// An index, alias or data stream, read as one or more slices.
#[derive(Debug, Clone)]
pub struct ElasticsearchDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    table: Arc<Table>,
}

#[async_trait]
impl DataSource for ElasticsearchDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.table.slices
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    fn pushdown_aggregate(&self, request: &AggregatePushdown<'_>) -> Option<Arc<dyn DataSource>> {
        if let Some(count) = self.count_source(request) {
            return Some(Arc::new(count));
        }
        Some(Arc::new(pushdown::aggregate(self, request)?))
    }

    fn pushdown_topn(&self, request: &TopNPushdown<'_>) -> Option<Arc<dyn DataSource>> {
        Some(Arc::new(pushdown::topn(self, request)?))
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = self.context();
        let fail = |e: &str| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        if partition >= self.partition_count() {
            return Err(fail(&format!("partition {partition} out of range")));
        }
        let indices = match &ctx.projection {
            Some(indices) => indices.clone(),
            None => (0..self.schema.len()).collect(),
        };
        let columns: Vec<ColumnInfo> = indices
            .iter()
            .map(|&i| self.schema.get(i).cloned())
            .collect::<Option<_>>()
            .ok_or_else(|| fail("projection index out of range"))?;
        let schema = column_info_to_arrow_schema(&columns);
        let query = translate(
            &ctx.filters,
            &self.table.columns,
            self.state.config.domain_compaction_threshold,
        );
        // Arneb filters the rows again, so a limit counts only without any.
        let limit = ctx
            .limit
            .filter(|_| ctx.filters.is_empty() && self.table.slices == 1);
        let inner = if indices.is_empty() && query.is_none() {
            self.count(partition, limit, schema.clone())
        } else {
            self.pages(indices, query, partition, limit, schema.clone(), ctx)
        };
        Ok(stream(schema, context, inner))
    }
}

/// The number of a table's documents, counted by the server. The first
/// partition has it, any other has 0.
#[derive(Debug)]
struct CountSource {
    state: Arc<CatalogState>,
    table: Arc<Table>,
    schema: Vec<ColumnInfo>,
    partitions: usize,
}

#[async_trait]
impl DataSource for CountSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.partitions
    }

    async fn scan(
        &self,
        _ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = format!(
            "elasticsearch catalog '{}', table '{}'",
            self.state.name, self.table.name
        );
        if partition >= self.partitions {
            return Err(ExecutionError::InvalidOperation(format!(
                "{context}: partition {partition} out of range"
            )));
        }
        let schema = column_info_to_arrow_schema(&self.schema);
        let (state, table, batch_schema) = (self.state.clone(), self.table.clone(), schema.clone());
        let inner = futures::stream::once(async move {
            let rows = if partition == 0 {
                trace(&state, &table.name, partition, "_count", None);
                count(&state, &table.name).await?
            } else {
                0
            };
            let rows = i64::try_from(rows).map_err(|e| e.to_string())?;
            let column: ArrayRef = Arc::new(Int64Array::from(vec![rows]));
            RecordBatch::try_new(batch_schema, vec![column]).map_err(|e| e.to_string())
        })
        .boxed();
        Ok(stream(schema, context, inner))
    }
}

/// `inner` as a scan's stream, its errors prefixed with `context`.
pub(crate) fn stream(
    schema: SchemaRef,
    context: String,
    inner: BoxStream<'static, Result<RecordBatch, String>>,
) -> SendableRecordBatchStream {
    let inner = inner
        .map(move |item| {
            item.map_err(|e| -> ArnebError {
                ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
            })
        })
        .boxed();
    Box::pin(ElasticsearchStream { schema, inner })
}

impl ElasticsearchDataSource {
    pub(crate) fn state(&self) -> &Arc<CatalogState> {
        &self.state
    }

    /// The index, alias or data stream.
    pub(crate) fn name(&self) -> &str {
        &self.table.name
    }

    pub(crate) fn columns(&self) -> &[Column] {
        &self.table.columns
    }

    /// What errors start with.
    pub(crate) fn context(&self) -> String {
        format!(
            "elasticsearch catalog '{}', table '{}'",
            self.state.name, self.table.name
        )
    }

    /// `COUNT(*)` of the whole table.
    fn count_source(&self, request: &AggregatePushdown<'_>) -> Option<CountSource> {
        let [PlanExpr::Function {
            name,
            args,
            distinct: false,
            ..
        }] = request.aggregates
        else {
            return None;
        };
        let counts_rows = name.eq_ignore_ascii_case("count")
            && (args.is_empty() || matches!(args[..], [PlanExpr::Wildcard]));
        if !counts_rows
            || !request.filters.is_empty()
            || !request.group_by.is_empty()
            || !matches!(request.output_schema, [c] if c.data_type == DataType::Int64)
        {
            return None;
        }
        Some(CountSource {
            state: self.state.clone(),
            table: self.table.clone(),
            schema: request.output_schema.to_vec(),
            // A partial aggregate keeps the partitions of the scan.
            partitions: if request.partial {
                self.table.slices
            } else {
                1
            },
        })
    }

    /// The number of documents, as rows without columns.
    fn count(
        &self,
        partition: usize,
        limit: Option<usize>,
        schema: SchemaRef,
    ) -> BoxStream<'static, Result<RecordBatch, String>> {
        let (state, table) = (self.state.clone(), self.table.clone());
        async_stream::try_stream! {
            if partition == 0 {
                trace(&state, &table.name, partition, "_count", None);
                let mut left = count(&state, &table.name).await?;
                if let Some(limit) = limit {
                    left = left.min(limit as u64);
                }
                while left > 0 {
                    let rows = left.min(COUNT_BATCH);
                    left -= rows;
                    yield empty_rows(&schema, rows as usize)?;
                }
            }
        }
        .boxed()
    }

    /// The documents of one slice.
    fn pages(
        &self,
        indices: Vec<usize>,
        query: Option<Value>,
        partition: usize,
        limit: Option<usize>,
        schema: SchemaRef,
        ctx: &ScanContext,
    ) -> BoxStream<'static, Result<RecordBatch, String>> {
        let (state, table) = (self.state.clone(), self.table.clone());
        let mut reservation =
            MemoryConsumer::new("ElasticsearchScan").register(ctx.memory_pool.clone());
        async_stream::try_stream! {
            let columns: Vec<&Column> = indices.iter().map(|&i| &table.columns[i]).collect();
            let size = limit.unwrap_or(usize::MAX).clamp(1, table.page_size);
            let mut body = request(&columns, size, query);
            if table.slices > 1 {
                body["slice"] = json!({"id": partition, "max": table.slices});
            }
            trace(&state, &table.name, partition, "_search", Some(&body));
            let mut bytes = state.client.open_scroll(&table.name, OPEN, body).await?;
            let mut scroll: Option<Scroll> = None;
            let mut read = 0u64;
            loop {
                let mut page: Page = parse(&bytes)?;
                if let Some(id) = page.scroll_id.take() {
                    match &mut scroll {
                        Some(scroll) => scroll.set_id(id),
                        None => scroll = Some(Scroll::new(state.client.clone(), id)),
                    }
                }
                page.check()?;
                let total = page.hits.total.value;
                let mut hits = page.hits.hits;
                if hits.is_empty() && read < total {
                    // Stops a wrong answer that nothing else would show.
                    Err(format!("the server returned {read} of {total} documents"))?;
                }
                if let Some(limit) = limit {
                    hits.truncate(limit - read as usize);
                }
                read += hits.len() as u64;
                let batch = batch(&hits, &columns, &schema)?;
                // The answer's text and the batch made of it. Infallible,
                // like the Parquet scan: a scan cannot spill.
                let held = bytes.len() + batch_memory_size(&batch);
                reservation.free();
                reservation.grow(held);
                drop((hits, bytes));
                if batch.num_rows() > 0 {
                    yield batch;
                }
                if read >= total || limit.is_some_and(|limit| read >= limit as u64) {
                    break;
                }
                let Some(scroll) = &scroll else {
                    Err("the server opened no scroll".to_string())?
                };
                bytes = state
                    .client
                    .send(
                        Method::POST,
                        &["_search", "scroll"],
                        &[("filter_path", ANSWER)],
                        Some(&json!({"scroll": KEEP_ALIVE, "scroll_id": scroll.id()})),
                    )
                    .await
                    .map_err(|e| match e.status {
                        Some(404) => format!(
                            "the server ended the search before it was read (a scroll lives \
                             {KEEP_ALIVE} between two pages): {}",
                            e.message
                        ),
                        _ => e.message,
                    })?;
            }
            reservation.free();
        }
        .boxed()
    }
}

/// The number of documents in a table.
pub(crate) async fn count(state: &CatalogState, table: &str) -> Result<u64, String> {
    #[derive(Deserialize)]
    struct Count {
        count: u64,
        #[serde(rename = "_shards")]
        shards: Shards,
    }
    let answer: Count = state.client.get(&[table, "_count"], &[]).await?;
    answer.shards.check()?;
    Ok(answer.count)
}

/// The search for `columns`.
fn request(columns: &[&Column], size: usize, query: Option<Value>) -> Value {
    // The order of the index is the cheapest.
    let mut body = json!({"size": size, "sort": ["_doc"]});
    fields_and_source(columns, &mut body);
    if let Some(query) = query {
        body["query"] = query;
    }
    body
}

/// Has a search return the values of `columns`.
pub(crate) fn fields_and_source(columns: &[&Column], body: &mut Value) {
    let mut fields = Vec::new();
    let mut source = Vec::new();
    for column in columns {
        match (&column.read, column.kind) {
            (Read::Constant(_), _) | (_, Kind::Id) => {}
            (Read::Source, _) => source.push(&column.path),
            (Read::Fields, Kind::Date) => {
                fields.push(json!({"field": column.path, "format": "epoch_millis"}));
            }
            (Read::Fields, Kind::DateNanos) => fields
                .push(json!({"field": column.path, "format": "strict_date_optional_time_nanos"})),
            (Read::Fields, _) => fields.push(column.path.as_str().into()),
        }
    }
    body["_source"] = match source.is_empty() {
        true => json!(false),
        false => json!({"includes": source}),
    };
    if !fields.is_empty() {
        body["fields"] = fields.into();
    }
}

pub(crate) fn trace(
    state: &CatalogState,
    table: &str,
    partition: usize,
    api: &str,
    body: Option<&Value>,
) {
    // Only rendered when the event is on.
    let body = body.map(tracing::field::display);
    tracing::debug!(
        target: "arneb::elasticsearch",
        catalog = %state.name,
        table,
        partition,
        api,
        body,
        "remote search"
    );
}

struct ElasticsearchStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for ElasticsearchStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for ElasticsearchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
