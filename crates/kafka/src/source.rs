//! Execution side: one scan partition reads its offset ranges one after the
//! other.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arneb_common::error::{ArnebError, ConnectorError, ExecutionError};
use arneb_common::memory_pool::MemoryConsumer;
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, TableReference};
use arneb_connectors::ConnectorFactory;
use arneb_execution::{column_info_to_arrow_schema, DataSource, ScanContext};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::stream::{BoxStream, Stream, StreamExt};

use crate::catalog::CatalogState;
use crate::client::{behind, Backoff, Topic};
use crate::decode::Table;
use crate::prune::Bounds;
use crate::records::{BatchBuilder, Batches};
use crate::split::{OffsetRange, ReadPlan};

/// Rows per Arrow batch.
const BATCH_ROWS: usize = 8192;
/// Text per Arrow batch, after which it is not filled further.
const BATCH_BYTES: usize = 8 << 20;
/// Bytes asked for in one fetch. The broker sends more if the first record
/// batch is larger.
const FETCH_BYTES: i32 = 4 << 20;
/// How long a broker may wait for messages. They are all there already, so
/// this matters only for remote storage.
const FETCH_WAIT: Duration = Duration::from_millis(500);
/// Empty answers in a row, from a leader that knows the whole range, after
/// which the rest of it is taken to have no messages.
const EMPTY_ANSWERS: u32 = 3;
/// The same when the messages are in remote storage, where an empty answer
/// can also mean that they take long; then it is an error.
const EMPTY_REMOTE_ANSWERS: u32 = 60;

/// Creates [`KafkaDataSource`]s from the table properties the catalog wrote
/// at planning time.
#[derive(Debug, Clone)]
pub struct KafkaConnectorFactory {
    state: Arc<CatalogState>,
}

impl KafkaConnectorFactory {
    pub(crate) fn new(state: Arc<CatalogState>) -> Self {
        Self { state }
    }
}

#[async_trait]
impl ConnectorFactory for KafkaConnectorFactory {
    fn name(&self) -> &str {
        "kafka"
    }

    async fn create_data_source(
        &self,
        table: &TableReference,
        schema: &[ColumnInfo],
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn DataSource>, ConnectorError> {
        let err = |e: String| ConnectorError::ReadError(format!("kafka table '{table}': {e}"));
        let plan = ReadPlan::from_properties(properties).map_err(err)?;
        let columns = Table::new(&plan.schemas, |_, _| {}).map_err(err)?;
        let same =
            |(a, b): (&ColumnInfo, &ColumnInfo)| a.name == b.name && a.data_type == b.data_type;
        if schema.len() != columns.columns.len() || !schema.iter().zip(&columns.columns).all(same) {
            return Err(err("the plan's columns are not those of its schemas".into()));
        }
        Ok(Arc::new(KafkaDataSource {
            state: self.state.clone(),
            plan,
            table: Arc::new(columns),
        }))
    }
}

/// The messages a query reads of one topic.
#[derive(Debug)]
pub struct KafkaDataSource {
    state: Arc<CatalogState>,
    plan: ReadPlan,
    table: Arc<Table>,
}

#[async_trait]
impl DataSource for KafkaDataSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.table.columns.clone()
    }

    fn partition_count(&self) -> usize {
        self.plan.splits.len()
    }

    fn pushdown_stacked_filters(&self) -> bool {
        true
    }

    async fn scan(
        &self,
        ctx: &ScanContext,
        partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let context = format!(
            "kafka catalog '{}', topic '{}'",
            self.state.name, self.plan.topic
        );
        let fail = |e: String| ExecutionError::InvalidOperation(format!("{context}: {e}"));
        let ranges = self
            .plan
            .splits
            .get(partition)
            .ok_or_else(|| fail(format!("partition {partition} out of range")))?;
        let all = &self.table.columns;
        let projection = match &ctx.projection {
            None => (0..all.len()).collect(),
            Some(indices) => indices.clone(),
        };
        let projected: Vec<ColumnInfo> = projection
            .iter()
            .map(|&i| all.get(i).cloned())
            .collect::<Option<_>>()
            .ok_or_else(|| fail("projection index out of range".into()))?;
        let schema = column_info_to_arrow_schema(&projected);

        let bounds = Bounds::from_filters(&ctx.filters);
        let scan = Scan {
            state: self.state.clone(),
            planned: Topic {
                name: self.plan.topic.clone(),
                id: self.plan.topic_id,
                leaders: Default::default(),
            },
            ranges: ranges.iter().filter_map(|r| bounds.narrow(*r)).collect(),
            min_timestamp: bounds.min_timestamp,
            partition,
        };

        let mut reservation = MemoryConsumer::new("KafkaScan").register(ctx.memory_pool.clone());
        let mut builder = BatchBuilder::new(
            schema.clone(),
            &projection,
            &self.table,
            self.state.registry.as_ref(),
        )
        .map_err(fail)?;
        // Past a filter that Arneb evaluates, the limit counts other rows.
        let mut left = ctx
            .limit
            .filter(|_| ctx.filters.is_empty())
            .unwrap_or(usize::MAX);
        let error = move |e: String| -> ArnebError {
            ExecutionError::InvalidOperation(format!("{context}: {e}")).into()
        };
        let inner = async_stream::try_stream! {
            let mut reader = scan.start().await.map_err(&error)?;
            while left > 0 {
                let Some(fetched) = reader.next().await.map_err(&error)? else { break };
                let mut batches = Batches::new(fetched.bytes, fetched.aborted);
                let fetched_bytes = fetched.size;
                while let Some(batch) = batches.next().map_err(&error)? {
                    // Tracks what was fetched, one decoded batch of it and the
                    // rows collected. Infallible, like the Parquet scan: a
                    // scan cannot spill.
                    let decoded: usize = batch.records.iter().map(record_size).sum();
                    let bytes = fetched_bytes + decoded + builder.bytes();
                    let held = reservation.size();
                    if bytes > held {
                        reservation.grow(bytes - held);
                    } else {
                        reservation.shrink(held - bytes);
                    }
                    let wanted = || batch.records.iter().filter(|r| fetched.range.contains(r.offset));
                    builder
                        .prepare(wanted)
                        .await
                        .map_err(|e| error(format!("partition {}: {e}", fetched.range.partition)))?;
                    for record in wanted() {
                        if left == 0 {
                            break;
                        }
                        left -= 1;
                        builder.push(fetched.range.partition, record).map_err(|e| {
                            error(format!("partition {}: {e}", fetched.range.partition))
                        })?;
                        if builder.rows() >= BATCH_ROWS || builder.bytes() >= BATCH_BYTES {
                            yield builder.finish().map_err(&error)?;
                        }
                    }
                    reader.advance(batch.next_offset);
                }
                reader.end_of_answer().map_err(&error)?;
            }
            if builder.rows() > 0 {
                yield builder.finish().map_err(&error)?;
            }
            reservation.free();
        }
        .boxed();
        Ok(Box::pin(KafkaStream { schema, inner }))
    }
}

fn record_size(record: &kafka_protocol::records::Record) -> usize {
    std::mem::size_of_val(record)
        + record.key.as_ref().map_or(0, |k| k.len())
        + record.value.as_ref().map_or(0, |v| v.len())
}

/// What one scan partition has to read.
struct Scan {
    state: Arc<CatalogState>,
    /// Name and ID only.
    planned: Topic,
    ranges: Vec<OffsetRange>,
    min_timestamp: Option<i64>,
    /// The scan partition, for the log.
    partition: usize,
}

impl Scan {
    /// Finds the leaders and applies the lower bound on the time.
    async fn start(self) -> Result<Reader, String> {
        let client = &self.state.client;
        let mut ranges = self.ranges;
        let mut topic = self.planned;
        if !ranges.is_empty() {
            topic = client.same_topic(&topic).await?;
        }
        if let (Some(min), false) = (self.min_timestamp.filter(|t| *t >= 0), ranges.is_empty()) {
            let mut ends: BTreeMap<i32, i64> = BTreeMap::new();
            for range in &ranges {
                let end = ends.entry(range.partition).or_default();
                *end = range.end.max(*end);
            }
            // A leader that is behind would find no message at that time.
            let ends: Vec<_> = ends.into_iter().collect();
            client.reach(&topic, &ends).await?;
            let wanted: Vec<_> = ends.iter().map(|(p, _)| (*p, min)).collect();
            let first = client.offsets(&topic, &wanted).await?;
            ranges.retain_mut(|range| match first.get(&range.partition) {
                // Every message before this one is older; without one, all.
                Some(-1) => false,
                Some(offset) => {
                    range.start = range.start.max(*offset);
                    range.start < range.end
                }
                None => true,
            });
        }
        tracing::debug!(
            target: "arneb::kafka",
            catalog = %self.state.name,
            topic = %topic.name,
            partition = self.partition,
            min_timestamp = ?self.min_timestamp,
            messages = ranges.iter().map(OffsetRange::len).sum::<u64>(),
            ranges = ?ranges,
            "scan"
        );
        ranges.reverse();
        Ok(Reader {
            state: self.state,
            topic,
            ranges,
            backoff: Backoff::new(),
            progressed: false,
            empty: 0,
        })
    }
}

/// Reads offset ranges with one request at a time.
struct Reader {
    state: Arc<CatalogState>,
    topic: Topic,
    /// The ranges left, the current one last; its start moves on.
    ranges: Vec<OffsetRange>,
    backoff: Backoff,
    /// Whether the last answer had a whole record batch.
    progressed: bool,
    empty: u32,
}

/// One answer: messages of `range` and perhaps around it.
struct Fetched {
    range: OffsetRange,
    bytes: bytes::Bytes,
    size: usize,
    aborted: Vec<kafka_protocol::messages::fetch_response::AbortedTransaction>,
}

impl OffsetRange {
    fn contains(&self, offset: i64) -> bool {
        (self.start..self.end).contains(&offset)
    }
}

impl Reader {
    /// The next answer with messages, or `None` at the end.
    async fn next(&mut self) -> Result<Option<Fetched>, String> {
        self.progressed = false;
        loop {
            let Some(range) = self.ranges.last().copied() else {
                return Ok(None);
            };
            let client = &self.state.client;
            let answer = client
                .fetch(
                    &self.topic,
                    range.partition,
                    range.start,
                    FETCH_BYTES,
                    FETCH_WAIT,
                )
                .await;
            let (data, throttle) = match answer {
                Ok(answer) => answer,
                Err(failure) => {
                    self.backoff.wait(failure).await?;
                    self.topic = client.same_topic(&self.topic).await?;
                    continue;
                }
            };
            let bytes = data.records.unwrap_or_default();
            if !bytes.is_empty() {
                self.backoff = Backoff::new();
                self.empty = 0;
                return Ok(Some(Fetched {
                    range,
                    size: bytes.len(),
                    bytes,
                    aborted: data.aborted_transactions.unwrap_or_default(),
                }));
            }
            // A broker over its quota sends nothing and says how long to wait.
            if !throttle.is_zero() {
                tokio::time::sleep(throttle).await;
                continue;
            }
            if data.last_stable_offset < range.end {
                self.empty = 0;
                let failure = behind(range.partition, data.last_stable_offset);
                self.backoff.wait(failure).await?;
                self.topic = client.same_topic(&self.topic).await?;
                continue;
            }
            self.backoff = Backoff::new();
            // Compaction can remove the last messages of the range, and then
            // the broker has nothing to send.
            self.empty += 1;
            if self.empty < EMPTY_ANSWERS {
                continue;
            }
            if !client
                .is_remote(&self.topic, range.partition, range.start)
                .await
            {
                self.empty = 0;
                self.ranges.pop();
            } else if self.empty >= EMPTY_REMOTE_ANSWERS {
                return Err(format!(
                    "the broker sends no messages for offset {} of partition {}, which is in \
                     remote storage",
                    range.start, range.partition
                ));
            }
        }
    }

    /// Everything before `offset` in the current range was read.
    fn advance(&mut self, offset: i64) {
        self.progressed = true;
        if let Some(range) = self.ranges.last_mut() {
            range.start = range.start.max(offset);
        }
    }

    /// Ends the current range once it is read. A broker sends at least one
    /// whole record batch, whatever its size; without one, the same request
    /// would be sent again and again.
    fn end_of_answer(&mut self) -> Result<(), String> {
        if !self.progressed {
            return Err("the broker sent an incomplete record batch".into());
        }
        if self.ranges.last().is_some_and(|r| r.start >= r.end) {
            self.ranges.pop();
        }
        Ok(())
    }
}

struct KafkaStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
}

impl Stream for KafkaStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for KafkaStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
