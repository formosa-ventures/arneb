//! Execution side: one scan partition is one cursor over a range of `_id`.

use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{column_info_to_arrow_schema, AggregatePushdown, DataSource, ScanContext};
use arneb_planner::PlanExpr;
use arrow::array::{Int64Array, RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use bson::{doc, Bson, Document};
use futures::stream::{BoxStream, Stream, StreamExt, TryStreamExt};

use crate::catalog::{message, CatalogState, Table};
use crate::decode::Rows;
use crate::query::{addressable, translate};
use crate::schema::Field;

/// Rows per Arrow batch.
const BATCH_ROWS: usize = 8192;
/// Bytes of documents per Arrow batch, after which it is not filled further.
const BATCH_BYTES: usize = 8 << 20;

/// Creates [`MongodbDataSource`]s from the table properties the catalog
/// wrote at planning time.
#[derive(Debug, Clone)]
pub struct MongodbConnectorFactory {
    state: Arc<CatalogState>,
}

impl MongodbConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for MongodbConnectorFactory {
    fn name(&self) -> &str {
        "mongodb"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("mongodb table '{table}': {e}"));
        let remote = Table::from_properties(properties).map_err(err)?;
        if schema.len() != remote.columns.len() {
            return Err(err(format!(
                "plan schema has {} columns, the collection has {}",
                schema.len(),
                remote.columns.len()
            )));
        }
        Ok(Arc::new(MongodbDataSource {
            state: self.state.clone(),
            schema: schema.to_vec(),
            table: Arc::new(remote),
        }))
    }
}

/// A collection or view, read as one or more ranges of `_id`.
#[derive(Debug)]
pub struct MongodbDataSource {
    state: Arc<CatalogState>,
    schema: Vec<ColumnInfo>,
    table: Arc<Table>,
}

#[async_trait]
impl DataSource for MongodbDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        self.table.partitions()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    /// `COUNT(*)` of the whole collection. With a filter Arneb has to see
    /// the documents: the query can match more than the filter keeps.
    fn pushdown_aggregate(&self, request: &AggregatePushdown<'_>) -> Option<Arc<dyn DataSource>> {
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
        Some(Arc::new(CountSource {
            state: self.state.clone(),
            table: self.table.clone(),
            schema: request.output_schema.to_vec(),
            ranges: request.partial,
        }))
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = context(&self.state, &self.table);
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

        let mut conditions = translate(
            &ctx.filters,
            &self.table.columns,
            self.state.config.domain_compaction_threshold,
            self.table.strings,
        );
        conditions.extend(self.table.id_range(partition).map_err(|e| fail(&e))?);
        let filter = match conditions.len() {
            0 => doc! {},
            1 => conditions.remove(0),
            _ => doc! {"$and": conditions},
        };
        // Arneb filters the rows again, so a limit counts only without any.
        let limit = ctx.limit.filter(|_| ctx.filters.is_empty());
        let fields = indices
            .iter()
            .map(|&i| self.table.columns[i].clone())
            .collect();
        let inner = self.documents(filter, fields, partition, limit, schema.clone(), ctx);
        Ok(stream(schema, context, inner))
    }
}

/// `COUNT(*)` of a collection, counted by the server.
#[derive(Debug)]
struct CountSource {
    state: Arc<CatalogState>,
    table: Arc<Table>,
    schema: Vec<ColumnInfo>,
    /// Counts each range of `_id` by itself, for a partial aggregate.
    ranges: bool,
}

#[async_trait]
impl DataSource for CountSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn partition_count(&self) -> usize {
        if self.ranges {
            self.table.partitions()
        } else {
            1
        }
    }

    async fn scan(
        &self,
        _ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = context(&self.state, &self.table);
        let fail = |e: &str| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        if partition >= self.partition_count() {
            return Err(fail(&format!("partition {partition} out of range")));
        }
        let range = match self.ranges {
            true => self.table.id_range(partition).map_err(|e| fail(&e))?,
            false => None,
        };
        let schema = column_info_to_arrow_schema(&self.schema);
        let (state, table, of) = (self.state.clone(), self.table.clone(), schema.clone());
        let inner = futures::stream::once(async move {
            let filter = range.unwrap_or_default();
            trace(&state, &table, partition, "aggregate", &filter, None);
            let answer: Option<Document> = state
                .documents(&table)
                .aggregate([doc! {"$match": filter}, doc! {"$count": "n"}])
                .with_type::<Document>()
                .await
                .map_err(message)?
                .try_next()
                .await
                .map_err(message)?;
            // There is no answer for no documents.
            let count = match answer.as_ref().map(|a| a.get("n")) {
                None => 0,
                Some(Some(Bson::Int32(n))) => i64::from(*n),
                Some(Some(Bson::Int64(n))) => *n,
                Some(_) => return Err("the server did not count the documents".to_string()),
            };
            batch(&of, vec![Arc::new(Int64Array::from(vec![count]))], 1)
        })
        .boxed();
        Ok(stream(schema, context, inner))
    }
}

/// What a scan reads, to put before its errors.
fn context(state: &CatalogState, table: &Table) -> String {
    format!(
        "mongodb catalog '{}', collection '{}.{}'",
        state.name, table.database, table.collection
    )
}

fn stream(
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
    Box::pin(MongodbStream { schema, inner })
}

impl MongodbDataSource {
    /// The documents that match `filter`.
    fn documents(
        &self,
        filter: Document,
        fields: Vec<Field>,
        partition: usize,
        limit: Option<usize>,
        schema: SchemaRef,
        ctx: &ScanContext,
    ) -> BoxStream<'static, Result<RecordBatch, String>> {
        let (state, table) = (self.state.clone(), self.table.clone());
        let mut reservation = MemoryConsumer::new("MongodbScan").register(ctx.memory_pool.clone());
        async_stream::try_stream! {
            if limit == Some(0) {
                return;
            }
            let projection = projection(&fields);
            trace(&state, &table, partition, "find", &filter, projection.as_ref());
            let documents = state.documents(&table);
            let mut find = documents.find(filter);
            if let Some(projection) = projection {
                find = find.projection(projection);
            }
            if let Some(limit) = limit {
                find = find.limit(i64::try_from(limit).unwrap_or(i64::MAX));
            }
            let mut cursor = find.await.map_err(message)?;
            let mut rows = Rows::new(&fields);
            loop {
                let (mut count, mut bytes) = (0, 0);
                while count < BATCH_ROWS
                    && bytes < BATCH_BYTES
                    && cursor.advance().await.map_err(message)?
                {
                    let document = cursor.current();
                    rows.push(document)?;
                    count += 1;
                    bytes += document.as_bytes().len();
                }
                if count == 0 {
                    break;
                }
                let batch = batch(&schema, rows.finish(), count)?;
                // The batch and the documents it was made of; the driver does
                // not tell what else it has buffered. Infallible, like the
                // Parquet scan: a scan cannot spill.
                reservation.free();
                reservation.grow(bytes + batch_memory_size(&batch));
                yield batch;
            }
            reservation.free();
        }
        .boxed()
    }
}

fn batch(
    schema: &SchemaRef,
    columns: Vec<arrow::array::ArrayRef>,
    rows: usize,
) -> Result<RecordBatch, String> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema.clone(), columns, &options).map_err(|e| e.to_string())
}

/// Asks for the fields of the columns only. `None`: the whole documents,
/// since a projection cannot name every field.
fn projection(fields: &[Field]) -> Option<Document> {
    if !fields.iter().all(|f| addressable(&f.name)) {
        return None;
    }
    let mut projection: Document = fields.iter().map(|f| (f.name.clone(), 1.into())).collect();
    // Sent unless it is turned off, and enough where no column is needed.
    if !fields.is_empty() && !projection.contains_key("_id") {
        projection.insert("_id", 0);
    }
    if fields.is_empty() {
        projection.insert("_id", 1);
    }
    Some(projection)
}

fn trace(
    state: &CatalogState,
    table: &Table,
    partition: usize,
    command: &str,
    filter: &Document,
    projection: Option<&Document>,
) {
    // Only rendered when the event is on.
    tracing::debug!(
        target: "arneb::mongodb",
        catalog = %state.name,
        database = %table.database,
        collection = %table.collection,
        partition,
        command,
        filter = %filter,
        projection = projection.map(tracing::field::display),
        "remote query"
    );
}

struct MongodbStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for MongodbStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for MongodbStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Kind;

    fn fields(names: &[&str]) -> Vec<Field> {
        names
            .iter()
            .map(|name| Field {
                name: name.to_string(),
                kind: Kind::Json,
            })
            .collect()
    }

    #[test]
    fn projections() {
        assert_eq!(
            projection(&fields(&["b", "a"])),
            Some(doc! {"b": 1, "a": 1, "_id": 0})
        );
        assert_eq!(projection(&fields(&["_id"])), Some(doc! {"_id": 1}));
        assert_eq!(projection(&[]), Some(doc! {"_id": 1}));
        assert_eq!(projection(&fields(&["a", "x.y"])), None);
    }
}
