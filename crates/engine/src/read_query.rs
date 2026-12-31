//! Read-only execution for callers that need the schema before fetching rows.
//!
//! This is a second flow next to `pipeline::execute_logical_plan`, on purpose:
//! that one runs a statement of any kind to its end and may start it over on a
//! lost worker. A read here is planned first and run later, holds its
//! admission slot until the client has fetched the last row, and never starts
//! over, because rows have already left. Planning, the execution context,
//! scalar subqueries and the physical plan are the pipeline's own functions,
//! so a change to how queries run belongs there and applies to both.

use std::sync::Arc;

use arneb_catalog::CatalogManager;
use arneb_common::error::{ArnebError, ExecutionError, ParseError};
use arneb_common::memory_pool::batch_memory_size;
use arneb_common::memory_profile::{mem_profile_enabled, LiveBytesGuard};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::MemoryPool;
use arneb_planner::{AnalyzerContext, LogicalOptimizer, LogicalPlan, SqlDialect};
use arneb_scheduler::AdmissionController;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::stream::{self, BoxStream, StreamExt};
use futures::{channel::mpsc, SinkExt};

use crate::{pipeline, BatchSink, DistributedExecutor, Engine, Session};

/// A planned read against one snapshot of the session catalogs and connectors.
pub struct ReadQuery {
    plan: LogicalPlan,
    analyzer: AnalyzerContext,
    catalogs: CatalogManager,
    connectors: ConnectorRegistry,
    pool: Arc<dyn MemoryPool>,
    schema: SchemaRef,
    char_columns: Vec<(usize, u32)>,
    executor: Option<Arc<dyn DistributedExecutor>>,
    admission: Option<(AdmissionController, String)>,
}

impl Engine {
    /// Plan a streaming read without evaluating scalar subqueries or
    /// starting execution. Execution runs locally unless workers are
    /// available both when planning the query and when dispatching it.
    pub async fn plan_read_query(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<ReadQuery, ArnebError> {
        let root = self.session_catalogs(session)?;
        let statement = arneb_sql_parser::parse(sql)?;

        if !matches!(statement, arneb_sql_parser::ast::Statement::Query { .. }) {
            return Err(ParseError::UnsupportedFeature("expected a read-only query".into()).into());
        }

        let executor = self.distributed_executor().cloned();
        let (connectors, catalogs) = self.connector_registry().pinned(|| root.pinned());
        let (plan, analyzer) = pipeline::query_planner(&catalogs, executor.as_deref())
            .with_dialect(SqlDialect::Trino)
            .plan_statement_with_context(&statement)
            .await?;

        if plan.writes_data() {
            return Err(ParseError::UnsupportedFeature("write in read-only query".into()).into());
        }

        let plan = LogicalOptimizer::default_rules().optimize(plan)?;
        let columns = plan.schema();

        Ok(ReadQuery {
            admission: self
                .admission()
                .filter(|_: &&AdmissionController| pipeline::needs_admission(sql))
                .map(|a: &AdmissionController| (a.clone(), pipeline::admission_label(sql))),
            executor: executor
                .filter(|_: &Arc<dyn DistributedExecutor>| analyzer.catalog_stats.is_distributed()),
            plan,
            analyzer,
            catalogs,
            connectors,
            schema: arneb_execution::column_info_to_arrow_schema(&columns),
            char_columns: pipeline::char_columns(&columns),
            pool: self.statement_memory_pool(),
        })
    }
}

impl ReadQuery {
    /// Whether a typed upload can replace the provisional parameter type.
    pub fn parameter_is_defaulted(&self, index: usize) -> bool {
        self.analyzer.defaulted_params.contains(&index)
    }

    /// Return the planner's inferred type for a one-based SQL parameter.
    pub fn parameter_type(&self, index: usize) -> Option<arrow::datatypes::DataType> {
        self.analyzer
            .param_types
            .get(&index)
            .cloned()
            .map(Into::into)
    }

    /// Charge protocol-side result buffers to this statement's memory limit.
    pub fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        self.pool.clone()
    }

    /// The Arrow schema shared by all batches, including empty results.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Execute once, yielding batches on demand with only the query's own LIMIT.
    pub async fn execute(
        self,
    ) -> Result<BoxStream<'static, Result<RecordBatch, ArnebError>>, ArnebError> {
        let permit = match self.admission {
            Some((controller, label)) => Some(
                controller
                    .admit(&label)
                    .map_err(|e: arneb_scheduler::AdmissionError| {
                        ExecutionError::ResourceExhausted(e.to_string())
                    })?
                    .wait()
                    .await,
            ),
            None => None,
        };

        let mut plan = self.plan;

        let ctx = pipeline::execution_context(
            &mut plan,
            &self.analyzer,
            &self.catalogs,
            &self.connectors,
            &self.pool,
        )
        .await?;

        let executor = self
            .executor
            .filter(|e: &Arc<dyn DistributedExecutor>| e.has_workers());
        let scalar = executor.as_deref().map(SingleAttemptExecutor);
        let plan = pipeline::resolve_plan_subqueries(
            &ctx,
            scalar
                .as_ref()
                .map(|e: &SingleAttemptExecutor<'_>| e as &dyn DistributedExecutor),
            plan,
        )
        .await?;

        let stream = if let Some(executor) = executor {
            distributed_stream(executor, plan, ctx)
        } else {
            let physical = pipeline::local_physical_plan(&ctx, &plan)?;
            physical.execute(0).await?.boxed()
        };

        // Drop the permit on the first error or EOF, even if the caller keeps
        // the terminated stream alive.
        struct ReadState {
            input: BoxStream<'static, Result<RecordBatch, ArnebError>>,
            _permit: Option<arneb_scheduler::AdmissionPermit>,
            schema: SchemaRef,
            columns: Vec<(usize, u32)>,
        }

        let state = ReadState {
            input: stream,
            _permit: permit,
            schema: self.schema,
            columns: self.char_columns,
        };

        Ok(
            stream::try_unfold(state, |mut state: ReadState| async move {
                let Some(batch) = state.input.next().await else {
                    return Ok(None);
                };

                let batch = normalize_output_batch(&state.columns, &state.schema, batch?)?;

                Ok(Some((batch, state)))
            })
            .boxed(),
        )
    }
}

// Scalar subqueries run before the root. Route them through the same
// non-replayable path so worker loss never restarts part of a streaming read.
struct SingleAttemptExecutor<'a>(&'a dyn DistributedExecutor);

#[async_trait::async_trait]
impl DistributedExecutor for SingleAttemptExecutor<'_> {
    fn has_workers(&self) -> bool {
        self.0.has_workers()
    }

    async fn execute(
        &self,
        plan: LogicalPlan,
        ctx: &arneb_execution::ExecutionContext,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        struct ScalarSubquerySink(Vec<RecordBatch>);
        impl BatchSink for ScalarSubquerySink {
            fn can_replay(&self) -> bool {
                false
            }

            fn push(&mut self, batch: RecordBatch) {
                if batch.num_rows() > 0 {
                    self.0.push(batch);
                }
            }

            fn reset(&mut self) {
                self.0.clear();
            }
        }

        // Two rows are enough to trigger the scalar cardinality error.
        let plan = pipeline::cap_plan_rows(plan, 2);
        let mut rows = ScalarSubquerySink(Vec::new());
        self.0.execute_into(plan, ctx, &mut rows).await?;

        Ok(rows.0)
    }
}

// A zero-capacity futures channel has one slot for its sole sender. send()
// waits for the receiver to take that batch before the root can produce more.
struct PendingBatch {
    batch: RecordBatch,
    _live: Option<LiveBytesGuard>,
}

struct StreamSink {
    sender: mpsc::Sender<PendingBatch>,
    pending: Option<PendingBatch>,
}

impl BatchSink for StreamSink {
    fn can_replay(&self) -> bool {
        false
    }

    fn reset(&mut self) {
        self.pending = None;
    }

    fn push(&mut self, batch: RecordBatch) {
        let live = mem_profile_enabled()
            .then(|| LiveBytesGuard::new("read-stream-pending", batch_memory_size(&batch) as u64));
        self.pending = Some(PendingBatch { batch, _live: live });
    }

    fn ready(&mut self) -> futures::future::BoxFuture<'_, ()> {
        Box::pin(async {
            if let Some(batch) = self.pending.take() {
                let _ = self.sender.send(batch).await;
            }
        })
    }
}

fn distributed_stream(
    executor: Arc<dyn DistributedExecutor>,
    plan: LogicalPlan,
    ctx: arneb_execution::ExecutionContext,
) -> BoxStream<'static, Result<RecordBatch, ArnebError>> {
    let (sender, receiver) = mpsc::channel(0);

    // Poll the producer as part of the stream. Dropping the stream drops
    // execute_into and the coordinator's cancellation guard synchronously.
    let run = stream::once(async move {
        let mut sink = StreamSink {
            sender,
            pending: None,
        };
        executor.execute_into(plan, &ctx, &mut sink).await
    })
    .filter_map(|result: Result<(), ArnebError>| futures::future::ready(result.err().map(Err)));
    stream::select(receiver.map(|item: PendingBatch| Ok(item.batch)), run).boxed()
}

// Only change storage representations. SQL casts belong to the plan:
// even strict Arrow casts can silently truncate fractional timestamps.
fn compatible_storage(source: &DataType, target: &DataType) -> bool {
    use DataType::*;
    match (source, target) {
        (Dictionary(_, value), _) => compatible_storage(value, target),
        (Null, _)
        | (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View)
        | (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => true,
        _ => source == target,
    }
}

fn normalize_output_batch(
    char_columns: &[(usize, u32)],
    schema: &SchemaRef,
    batch: RecordBatch,
) -> Result<RecordBatch, ArnebError> {
    if batch.num_columns() != schema.fields().len() {
        return Err(ExecutionError::InvalidOperation(
            "query result column count differs from plan".into(),
        )
        .into());
    }

    let batch = pipeline::pad_char_batch(char_columns, batch)?;

    if batch.schema_ref() == schema {
        return Ok(batch);
    }

    // Scans can produce dictionary arrays or string views. Publish the planned
    // type even when the representation changes between batches.
    let mut profile = pipeline::ConversionProfile::start("read-stream-normalize", &batch);
    let arrays = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(
            |(array, field): (&arrow::array::ArrayRef, &arrow::datatypes::FieldRef)| {
                if array.data_type() == field.data_type() {
                    Ok(array.clone())
                } else if compatible_storage(array.data_type(), field.data_type()) {
                    let cast = arrow::compute::cast_with_options(
                        array,
                        field.data_type(),
                        &arrow::compute::CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .map_err(ExecutionError::from)?;

                    if let Some(profile) = &mut profile {
                        profile.track(cast.as_ref());
                    }

                    Ok(cast)
                } else {
                    Err(ExecutionError::InvalidOperation(format!(
                        "query column {} produced {}, expected {}",
                        field.name(),
                        array.data_type(),
                        field.data_type()
                    )))
                }
            },
        )
        .collect::<Result<Vec<_>, _>>()?;

    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));

    Ok(
        RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
            .map_err(ExecutionError::from)?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, DictionaryArray, StringArray};
    use arrow::datatypes::{DataType, Field, Int8Type, Schema};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct ScriptedWorker {
        batches: usize,
        hang: bool,
        calls: AtomicUsize,
        produced: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl DistributedExecutor for ScriptedWorker {
        fn has_workers(&self) -> bool {
            true
        }

        async fn execute(
            &self,
            _: LogicalPlan,
            _: &arneb_execution::ExecutionContext,
        ) -> Result<Vec<RecordBatch>, ArnebError> {
            panic!("streaming reads must not use the collecting retry path")
        }

        async fn execute_into(
            &self,
            _: LogicalPlan,
            _: &arneb_execution::ExecutionContext,
            sink: &mut dyn BatchSink,
        ) -> Result<(), ArnebError> {
            assert!(!sink.can_replay());
            self.calls.fetch_add(1, Ordering::SeqCst);

            for i in 0..self.batches {
                let array = arrow::array::Int64Array::from(vec![i as i64]);
                let batch =
                    RecordBatch::try_from_iter([("n", Arc::new(array) as ArrayRef)]).unwrap();
                self.produced.fetch_add(1, Ordering::SeqCst);
                sink.push(batch);
                sink.ready().await;
            }

            if self.hang {
                futures::future::pending::<()>().await;
            }

            Err(ExecutionError::WorkerLost {
                worker_id: "w".into(),
                address: "loopback".into(),
                reason: "injected".into(),
            }
            .into())
        }
    }

    async fn scripted_query(
        worker: Arc<ScriptedWorker>,
        admission: &AdmissionController,
    ) -> ReadQuery {
        let engine = Engine::builder(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
        )
        .distributed_executor(Some(worker))
        .admission(Some(admission.clone()))
        .build();
        engine
            .plan_read_query(&Session::new("reader"), "SELECT 1 AS n")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn memory_profile_covers_handoff_and_conversion_buffers() {
        use arneb_common::memory_profile::live_bytes_snapshot;
        let worker = Arc::new(ScriptedWorker {
            batches: 1,
            ..Default::default()
        });

        let query = scripted_query(worker, &AdmissionController::new(1, 0)).await;
        let mut stream = query.execute().await.unwrap();
        stream.next().await.unwrap().unwrap();
        drop(stream);

        let words: DictionaryArray<Int8Type> = [Some("x"), Some("y")].into_iter().collect();

        let input = RecordBatch::try_from_iter([("s", Arc::new(words) as ArrayRef)]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        normalize_output_batch(&[], &schema, input.clone()).unwrap();
        normalize_output_batch(&[(0, 3)], &schema, input).unwrap();

        let peaks = live_bytes_snapshot();

        for label in [
            "read-stream-pending",
            "read-stream-normalize",
            "result-char-padding",
        ] {
            assert_eq!(
                peaks
                    .iter()
                    .any(|&(name, bytes): &(&str, u64)| name == label && bytes > 0),
                mem_profile_enabled(),
                "{label}: {peaks:?}"
            );
        }
    }

    #[tokio::test]
    async fn worker_loss_before_or_after_a_batch_is_terminal() {
        for batches in [0, 1] {
            let worker = Arc::new(ScriptedWorker {
                batches,
                ..Default::default()
            });
            let admission = AdmissionController::new(1, 0);

            let query = scripted_query(worker.clone(), &admission).await;
            let mut stream = query.execute().await.unwrap();

            assert_eq!(admission.snapshot().running, 1);

            for _ in 0..batches {
                assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
            }

            assert!(matches!(
                stream.next().await,
                Some(Err(ArnebError::Execution(
                    ExecutionError::WorkerLost { .. }
                )))
            ));

            assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
            assert_eq!(admission.snapshot().running, 0);
            assert!(stream.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn paused_cancelled_and_timed_out_streams_do_not_run_ahead() {
        use std::time::Duration;
        let admission = AdmissionController::new(1, 0);

        for batches in [0, 10] {
            let worker = Arc::new(ScriptedWorker {
                batches,
                hang: true,
                ..Default::default()
            });

            let query = scripted_query(worker.clone(), &admission).await;
            let mut stream = query.execute().await.unwrap();

            if batches == 0 {
                assert!(
                    tokio::time::timeout(Duration::from_millis(10), stream.next())
                        .await
                        .is_err()
                );
            } else {
                stream.next().await.unwrap().unwrap();

                tokio::task::yield_now().await;

                assert_eq!(worker.produced.load(Ordering::SeqCst), 1);
            }
            drop(stream);

            assert_eq!(admission.snapshot().running, 0);
        }
    }

    #[test]
    fn dictionary_batches_use_the_advertised_type_even_when_empty() {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
        let values: DictionaryArray<Int8Type> = [Some("a"), None, Some("a")].into_iter().collect();
        let batch = RecordBatch::try_from_iter([("source", Arc::new(values) as ArrayRef)]).unwrap();

        let empty = normalize_output_batch(&[], &schema, batch.slice(0, 0)).unwrap();

        assert_eq!(empty.schema_ref(), &schema);
        assert_eq!(empty.num_rows(), 0);

        let actual = normalize_output_batch(&[], &schema, batch).unwrap();

        assert_eq!(actual.schema_ref(), &schema);
        assert_eq!(
            actual.column(0).as_ref(),
            &StringArray::from(vec![Some("a"), None, Some("a")])
        );
    }

    #[test]
    fn views_binary_and_untyped_nulls_conform_to_the_result_schema() {
        use arrow::array::{BinaryArray, BinaryViewArray, Int32Array, NullArray, StringViewArray};
        let batch = RecordBatch::try_from_iter([
            (
                "s",
                Arc::new(StringViewArray::from(vec!["value"])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(BinaryViewArray::from(vec![&b"\x00\xff"[..]])) as ArrayRef,
            ),
            ("n", Arc::new(NullArray::new(1)) as ArrayRef),
        ])
        .unwrap();

        let expected = RecordBatch::try_from_iter([
            ("s", Arc::new(StringArray::from(vec!["value"])) as ArrayRef),
            (
                "b",
                Arc::new(BinaryArray::from(vec![&b"\x00\xff"[..]])) as ArrayRef,
            ),
            ("n", Arc::new(Int32Array::from(vec![None])) as ArrayRef),
        ])
        .unwrap();

        assert_eq!(
            normalize_output_batch(&[], expected.schema_ref(), batch).unwrap(),
            expected
        );
    }

    #[test]
    fn invalid_values_are_not_silently_replaced_with_nulls() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(StringArray::from(vec!["bad"])) as ArrayRef,
        )])
        .unwrap();

        assert!(matches!(
            normalize_output_batch(&[], &schema, batch),
            Err(ArnebError::Execution(ExecutionError::InvalidOperation(_)))
        ));
    }

    #[test]
    fn rejects_timestamp_precision_loss_and_wrong_column_count() {
        use arrow::array::TimestampMicrosecondArray;
        use arrow::datatypes::TimeUnit;
        let values = TimestampMicrosecondArray::from(vec![1_234_567]);
        let batch = RecordBatch::try_from_iter([("t", Arc::new(values) as ArrayRef)]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        )]));

        let err = normalize_output_batch(&[], &schema, batch.clone()).unwrap_err();

        assert!(
            matches!(err, ArnebError::Execution(ExecutionError::InvalidOperation(ref msg)) if msg.contains("column t"))
        );

        let err = normalize_output_batch(&[], &Arc::new(Schema::empty()), batch).unwrap_err();

        assert!(
            matches!(err, ArnebError::Execution(ExecutionError::InvalidOperation(ref msg)) if msg.contains("column count"))
        );
    }
}
