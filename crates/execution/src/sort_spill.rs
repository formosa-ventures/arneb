//! External merge sort for `SortExec` (#513).
//!
//! `SortExec` collects its whole input before sorting. Under a per-query
//! memory cap the collection used to fail with `ResourceExhausted` the
//! moment the pool refused the next batch. Now a refusal sorts the
//! buffered batches into a run, writes the run to a spill file, frees the
//! buffer and keeps collecting. When the input ends after at least one
//! spill, the rest becomes the last run and the runs are merged with the
//! loser-tree [`MergeExec`] (#486), several passes deep when there are
//! more than [`MAX_MERGE_FAN_IN`] runs.
//!
//! An input that fits is sorted in memory as before (concat, lexsort,
//! take). Each buffered batch is charged twice its size plus its sort
//! indices, since the sort holds two copies at a time; the sorted output
//! stays reserved until `SortExec`'s stream drops. With an unbounded pool
//! nothing spills, so an uncapped sort takes the same path as before.

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::SortExpr;
use arrow::array::{ArrayRef, RecordBatch};
use arrow::compute;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatchOptions;
use async_trait::async_trait;
use futures::{Stream, StreamExt};

use crate::merge::{MergeConfig, MergeExec};
use crate::operator::{record_batch_bytes, ExecutionPlan, COALESCE_TARGET_ROWS};
use crate::spill::{SpillFile, SpillWriter};

/// Most runs one merge pass reads at once. Each open run holds one
/// batch, so this bounds the merge's memory at about
/// `MAX_MERGE_FAN_IN` spill batches.
pub(crate) const MAX_MERGE_FAN_IN: usize = 32;

/// A refused batch is admitted past the cap while the buffer holds less
/// than this, so a pool that the rest of the query keeps full does not
/// produce one run per input batch.
const MIN_RUN_BYTES: usize = 1 << 20;

/// Target size of one batch in a spilled run. Merging reads one batch
/// per run, so smaller batches keep a wide merge cheap.
const RUN_BATCH_TARGET_BYTES: usize = 4 << 20;

/// The sort input after collection.
pub(crate) enum SortInput {
    /// Everything fit: sort it in memory. The reservation covers the
    /// batches and the sort's workspace ([`sort_charge`]).
    InMemory {
        batches: Vec<RecordBatch>,
        reservation: MemoryReservation,
    },
    /// At least one run spilled. Every run, the last one included, is
    /// on disk and sorted; nothing is held in the pool.
    Spilled {
        runs: Vec<SortedRun>,
        schema: SchemaRef,
    },
}

/// One sorted run on disk.
pub(crate) struct SortedRun {
    file: SpillFile,
    /// Largest batch in the run, used to size the merge reservation.
    max_batch_bytes: usize,
}

/// Bytes a buffered batch costs the sort: the batch, its copy in the
/// concatenated (and later the gathered) batch, and its `u32` sort
/// indices. Sorting holds two copies of the input at a time: the batches
/// and their concatenation, then the concatenation and the sorted output.
fn sort_charge(batch: &RecordBatch) -> usize {
    record_batch_bytes(batch)
        .saturating_mul(2)
        .saturating_add(batch.num_rows().saturating_mul(std::mem::size_of::<u32>()))
}

/// Collect `stream` against `pool`, spilling sorted runs whenever the
/// pool refuses a batch's [`sort_charge`].
pub(crate) async fn collect_or_spill(
    mut stream: SendableRecordBatchStream,
    pool: Arc<dyn MemoryPool>,
    consumer_name: &'static str,
    order_by: &[SortExpr],
) -> Result<SortInput, ExecutionError> {
    let mut reservation = MemoryConsumer::new(consumer_name)
        .with_can_spill(true)
        .register(pool);
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut buffered_bytes = 0usize;
    let mut runs: Vec<SortedRun> = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| {
            ExecutionError::upstream(format_args!("{consumer_name}: stream error"), e)
        })?;
        let charge = sort_charge(&batch);
        if reservation.try_grow(charge).is_err() {
            if reservation.size() < MIN_RUN_BYTES {
                // The batch is already allocated; keep it and let the
                // next refusal spill a run worth writing.
                reservation.grow(charge);
            } else {
                let schema = batch.schema();
                runs.push(spill_run(
                    &schema,
                    std::mem::take(&mut batches),
                    order_by,
                    buffered_bytes,
                )?);
                buffered_bytes = 0;
                reservation.free();
                if reservation.try_grow(charge).is_err() {
                    reservation.grow(charge);
                }
            }
        }
        buffered_bytes += record_batch_bytes(&batch);
        batches.push(batch);
    }
    if runs.is_empty() {
        return Ok(SortInput::InMemory {
            batches,
            reservation,
        });
    }
    let schema = runs[0].file.schema();
    if !batches.is_empty() {
        runs.push(spill_run(&schema, batches, order_by, buffered_bytes)?);
    }
    reservation.free();
    Ok(SortInput::Spilled { runs, schema })
}

/// Concatenate `batches` (dropping them) and compute the sort order.
fn concat_and_sort(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    order_by: &[SortExpr],
) -> Result<(RecordBatch, Option<arrow::array::UInt32Array>), ExecutionError> {
    let combined = if batches.len() == 1 {
        batches.into_iter().next().expect("one batch")
    } else {
        let combined = compute::concat_batches(schema, batches.iter())?;
        drop(batches);
        combined
    };
    if combined.num_rows() == 0 {
        return Ok((combined, None));
    }
    let indices = crate::operator::sort_indices(&combined, order_by)?;
    Ok((combined, Some(indices)))
}

/// An in-memory sort's result and phase timings.
pub(crate) struct InMemorySort {
    pub(crate) batch: RecordBatch,
    /// Shrunk to the sorted batch's bytes: hold it while the batch is
    /// in use.
    pub(crate) reservation: MemoryReservation,
    pub(crate) concat_ms: u64,
    pub(crate) sort_ms: u64,
    pub(crate) take_ms: u64,
}

/// Sort batches that [`collect_or_spill`] kept in memory. Their
/// reservation already covers the concatenation, the indices and the
/// gathered output ([`sort_charge`]); each input is dropped as soon as
/// it is consumed.
pub(crate) fn sort_in_memory(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    order_by: &[SortExpr],
    mut reservation: MemoryReservation,
) -> Result<InMemorySort, ExecutionError> {
    let t_concat = std::time::Instant::now();
    let combined = if batches.len() == 1 {
        batches.into_iter().next().expect("one batch")
    } else {
        let combined = compute::concat_batches(schema, batches.iter())?;
        drop(batches);
        combined
    };
    let concat_ms = t_concat.elapsed().as_millis() as u64;
    let t_sort = std::time::Instant::now();
    let (combined, indices) = concat_and_sort(schema, vec![combined], order_by)?;
    let sort_ms = t_sort.elapsed().as_millis() as u64;
    let t_take = std::time::Instant::now();
    let batch = match indices {
        None => combined,
        Some(indices) => {
            let columns: Vec<ArrayRef> = combined
                .columns()
                .iter()
                .map(|c| compute::take(c, &indices, None))
                .collect::<Result<_, _>>()?;
            drop(combined);
            RecordBatch::try_new(schema.clone(), columns)?
        }
    };
    let take_ms = t_take.elapsed().as_millis() as u64;
    reservation.shrink(
        reservation
            .size()
            .saturating_sub(record_batch_bytes(&batch)),
    );
    Ok(InMemorySort {
        batch,
        reservation,
        concat_ms,
        sort_ms,
        take_ms,
    })
}

/// Keep `reservation` until `stream` drops.
pub(crate) fn hold_reservation(
    stream: SendableRecordBatchStream,
    reservation: MemoryReservation,
) -> SendableRecordBatchStream {
    Box::pin(SchemaStream {
        schema: stream.schema(),
        inner: stream,
        _reservation: reservation,
    })
}

/// Sort `batches` and write them out as one run. The caller frees the
/// buffer's reservation once the run is on disk.
fn spill_run(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    order_by: &[SortExpr],
    buffered_bytes: usize,
) -> Result<SortedRun, ExecutionError> {
    let (combined, indices) = concat_and_sort(schema, batches, order_by)?;
    let rows = combined.num_rows();

    // Gather and write one output batch at a time, so the sorted copy
    // never exists in full next to `combined`.
    let bytes_per_row = buffered_bytes.div_ceil(rows.max(1)).max(1);
    let batch_rows = (RUN_BATCH_TARGET_BYTES / bytes_per_row).clamp(1, COALESCE_TARGET_ROWS);
    let mut writer = SpillWriter::new(schema.clone(), "sort_run")?;
    let mut max_batch_bytes = 0;
    if let Some(indices) = indices {
        let mut start = 0;
        while start < rows {
            let len = batch_rows.min(rows - start);
            let slice = indices.slice(start, len);
            let columns: Vec<ArrayRef> = combined
                .columns()
                .iter()
                .map(|c| compute::take(c, &slice, None))
                .collect::<Result<_, _>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(len));
            let out = RecordBatch::try_new_with_options(schema.clone(), columns, &options)?;
            max_batch_bytes = max_batch_bytes.max(writer.write(&out)?);
            start += len;
        }
    }
    let file = writer.finish()?;
    tracing::info!(
        target: "arneb::mem",
        operator = "SortExec",
        rows,
        buffered_bytes,
        spilled_batches = file.num_batches(),
        "sort: spilled a sorted run",
    );
    Ok(SortedRun {
        file,
        max_batch_bytes,
    })
}

/// Merge the spilled runs into one sorted stream with `schema`.
///
/// While there are more than [`MAX_MERGE_FAN_IN`] runs, consecutive
/// groups are merged into longer runs on disk. Groups stay in run order,
/// and the loser tree breaks ties by input position, so rows that
/// compare equal come out in input order across runs.
///
/// The merge buffers about one batch per open run. Those bytes are
/// recorded in `pool` as `SortExec.merge` with an infallible grow: the
/// sort cannot spill them, and failing here would throw away the runs.
pub(crate) async fn merge_runs(
    runs: Vec<SortedRun>,
    schema: SchemaRef,
    columns: Vec<ColumnInfo>,
    order_by: Vec<SortExpr>,
    pool: Arc<dyn MemoryPool>,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    merge_runs_with_fan_in(runs, schema, columns, order_by, pool, MAX_MERGE_FAN_IN).await
}

async fn merge_runs_with_fan_in(
    mut runs: Vec<SortedRun>,
    schema: SchemaRef,
    columns: Vec<ColumnInfo>,
    order_by: Vec<SortExpr>,
    pool: Arc<dyn MemoryPool>,
    fan_in: usize,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    let mut reservation = MemoryConsumer::new("SortExec.merge").register(pool);
    let mut passes = 0usize;
    while runs.len() > fan_in {
        passes += 1;
        let mut merged = Vec::with_capacity(runs.len().div_ceil(fan_in));
        let mut rest = runs.into_iter().peekable();
        while rest.peek().is_some() {
            let group: Vec<SortedRun> = rest.by_ref().take(fan_in).collect();
            if group.len() == 1 {
                merged.extend(group);
                continue;
            }
            reservation.grow(merge_bytes(&group));
            let mut stream = open_merge(group, &schema, &columns, &order_by).await?;
            let mut writer = SpillWriter::new(schema.clone(), "sort_run")?;
            let mut max_batch_bytes = 0;
            while let Some(batch) = stream.next().await {
                let batch = batch
                    .map_err(|e| ExecutionError::upstream("SortExec: merging spilled runs", e))?;
                max_batch_bytes = max_batch_bytes.max(writer.write(&batch)?);
            }
            drop(stream);
            reservation.free();
            merged.push(SortedRun {
                file: writer.finish()?,
                max_batch_bytes,
            });
        }
        runs = merged;
    }
    tracing::info!(
        target: "arneb::mem",
        operator = "SortExec",
        runs = runs.len(),
        passes,
        "sort: merging spilled runs",
    );
    reservation.grow(merge_bytes(&runs));
    let stream = open_merge(runs, &schema, &columns, &order_by).await?;
    Ok(Box::pin(SchemaStream {
        schema,
        inner: stream,
        _reservation: reservation,
    }))
}

/// Bytes a merge over `runs` holds: one batch per run plus about as
/// much again in its output buffer.
fn merge_bytes(runs: &[SortedRun]) -> usize {
    let heads: usize = runs.iter().map(|r| r.max_batch_bytes).sum();
    heads.saturating_mul(2)
}

async fn open_merge(
    runs: Vec<SortedRun>,
    schema: &SchemaRef,
    columns: &[ColumnInfo],
    order_by: &[SortExpr],
) -> Result<SendableRecordBatchStream, ExecutionError> {
    let inputs: Vec<Arc<dyn ExecutionPlan>> = runs
        .into_iter()
        .map(|run| {
            Arc::new(SpilledRunExec {
                file: Mutex::new(Some(run.file)),
                columns: columns.to_vec(),
            }) as Arc<dyn ExecutionPlan>
        })
        .collect();
    // The merge's bytes are recorded by the caller's `SortExec.merge`
    // reservation; see `merge_runs`.
    let merge = MergeExec::new(
        inputs,
        order_by.to_vec(),
        columns.to_vec(),
        MergeConfig::default(),
        Arc::new(UnboundedMemoryPool::new()),
    );
    let stream = merge.execute(0).await?;
    Ok(Box::pin(SchemaStream {
        schema: schema.clone(),
        inner: stream,
        _reservation: (),
    }))
}

/// One spilled run as a single-partition plan, read once.
#[derive(Debug)]
struct SpilledRunExec {
    file: Mutex<Option<SpillFile>>,
    columns: Vec<ColumnInfo>,
}

#[async_trait]
impl ExecutionPlan for SpilledRunExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let file = self
            .file
            .lock()
            .map_err(|_| ExecutionError::InvalidOperation("spilled sort run lock poisoned".into()))?
            .take()
            .ok_or_else(|| {
                ExecutionError::InvalidOperation("spilled sort run read twice".into())
            })?;
        let schema = file.schema();
        let reader = file.open_reader()?;
        // The file is removed when `file` drops, after the reader is done.
        let batches = futures::stream::iter(reader.map(move |batch| {
            let _keep = &file;
            batch.map_err(ArnebError::from)
        }));
        Ok(Box::pin(SchemaStream {
            schema,
            inner: Box::pin(batches),
            _reservation: (),
        }))
    }

    fn display_name(&self) -> &str {
        "SpilledRunExec"
    }
}

/// Re-labels a stream's batches with `schema` (same columns and types),
/// optionally keeping a value alive for the stream's lifetime.
struct SchemaStream<S, R> {
    schema: SchemaRef,
    inner: S,
    _reservation: R,
}

impl<S, R> Stream for SchemaStream<S, R>
where
    S: Stream<Item = Result<RecordBatch, ArnebError>> + Unpin + Send,
    R: Unpin + Send,
{
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.inner.poll_next_unpin(cx) {
            Poll::Ready(Some(Ok(batch))) if batch.schema() != this.schema => {
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                Poll::Ready(Some(
                    RecordBatch::try_new_with_options(
                        this.schema.clone(),
                        batch.columns().to_vec(),
                        &options,
                    )
                    .map_err(|e| ArnebError::Execution(e.into())),
                ))
            }
            other => other,
        }
    }
}

impl<S, R> RecordBatchStream for SchemaStream<S, R>
where
    S: Stream<Item = Result<RecordBatch, ArnebError>> + Unpin + Send,
    R: Unpin + Send,
{
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasource::column_info_to_arrow_schema;
    use crate::operator::SortExec;
    use arneb_common::memory_pool::GreedyMemoryPool;
    use arneb_common::stream::{collect_stream, stream_from_batches};
    use arneb_common::types::DataType;
    use arneb_planner::PlanExpr;
    use arrow::array::{Array, Float64Array, Int64Array, StringArray};
    use arrow::util::display::array_value_to_string;

    #[derive(Debug)]
    struct Batches {
        columns: Vec<ColumnInfo>,
        batches: Vec<RecordBatch>,
    }

    #[async_trait]
    impl ExecutionPlan for Batches {
        fn schema(&self) -> Vec<ColumnInfo> {
            self.columns.clone()
        }

        async fn execute(
            &self,
            _partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            Ok(stream_from_batches(
                column_info_to_arrow_schema(&self.columns),
                self.batches.clone(),
            ))
        }

        fn display_name(&self) -> &str {
            "Batches"
        }
    }

    fn columns() -> Vec<ColumnInfo> {
        let col = |name: &str, data_type| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
        };
        vec![
            col("id", DataType::Int64),
            col("k", DataType::Int64),
            col("s", DataType::Utf8),
            col("f", DataType::Float64),
        ]
    }

    /// `n_batches` batches of 1000 rows: a unique `id` in scrambled
    /// order, a low-cardinality `k` and string `s` (both with NULLs) and
    /// a float `f` with NULLs and NaN.
    fn input(n_batches: usize) -> Arc<dyn ExecutionPlan> {
        let columns = columns();
        let schema = column_info_to_arrow_schema(&columns);
        let batches = (0..n_batches)
            .map(|b| {
                let rows = (b * 1000)..(b * 1000 + 1000);
                let id: Int64Array = rows
                    .clone()
                    .map(|i| Some(((i as i64) * 7_919) % 1_000_003))
                    .collect();
                let k: Int64Array = rows
                    .clone()
                    .map(|i| (i % 13 != 0).then_some((i % 37) as i64 - 18))
                    .collect();
                let s: StringArray = rows
                    .clone()
                    .map(|i| {
                        (i % 11 != 0)
                            .then(|| format!("v{:05}-{}", (i * 31) % 997, "x".repeat(i % 7)))
                    })
                    .collect();
                let f: Float64Array = rows
                    .map(|i| match i % 17 {
                        0 => None,
                        1 => Some(f64::NAN),
                        _ => Some(((i * 13) % 101) as f64 / 3.0 - 10.0),
                    })
                    .collect();
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(id), Arc::new(k), Arc::new(s), Arc::new(f)],
                )
                .unwrap()
            })
            .collect();
        Arc::new(Batches { columns, batches })
    }

    fn key(index: usize, asc: bool, nulls_first: bool) -> SortExpr {
        SortExpr {
            expr: PlanExpr::Column {
                index,
                name: columns()[index].name.clone(),
                span: None,
            },
            asc,
            nulls_first,
        }
    }

    /// Every row rendered as text, in output order.
    fn rows(batches: &[RecordBatch]) -> Vec<String> {
        let mut out = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                let cells: Vec<String> = batch
                    .columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(row) {
                            "NULL".into()
                        } else {
                            array_value_to_string(c, row).unwrap()
                        }
                    })
                    .collect();
                out.push(cells.join("|"));
            }
        }
        out
    }

    async fn sort(
        input: Arc<dyn ExecutionPlan>,
        order_by: Vec<SortExpr>,
        pool: Arc<dyn MemoryPool>,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        let sort = SortExec {
            input,
            order_by,
            memory_pool: pool,
        };
        collect_stream(sort.execute(0).await?).await
    }

    fn orderings() -> Vec<Vec<SortExpr>> {
        vec![
            // single unique key, ascending and descending
            vec![key(0, true, false)],
            vec![key(0, false, true)],
            // multi-key with NULLS FIRST / LAST, unique tie-breaker last
            vec![
                key(1, true, true),
                key(2, false, false),
                key(0, true, false),
            ],
            vec![
                key(2, true, false),
                key(1, false, true),
                key(0, false, false),
            ],
            vec![key(3, false, true), key(2, true, true), key(0, true, true)],
        ]
    }

    #[tokio::test]
    async fn capped_sort_spills_and_matches_uncapped() {
        let input = input(60);
        for order_by in orderings() {
            let expected = sort(
                Arc::clone(&input),
                order_by.clone(),
                Arc::new(UnboundedMemoryPool::new()),
            )
            .await
            .unwrap();
            let pool = Arc::new(GreedyMemoryPool::new(2 << 20));
            let actual = sort(Arc::clone(&input), order_by.clone(), pool.clone())
                .await
                .expect("a capped sort spills instead of failing");
            assert_eq!(rows(&actual), rows(&expected), "{order_by:?}");
            assert_eq!(actual[0].schema(), expected[0].schema());
            drop(actual);
            assert_eq!(pool.reserved(), 0);

            // The same cap with spill writes refused fails: the run above
            // went through the spill path, not the in-memory one.
            let _guard = crate::spill::forbid_spill_writes_for_test();
            let err = sort(
                Arc::clone(&input),
                order_by,
                Arc::new(GreedyMemoryPool::new(2 << 20)),
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains("spill limit"), "{err}");
        }
    }

    #[tokio::test]
    async fn multi_pass_merge_matches_uncapped() {
        let input = input(150);
        let order_by = vec![key(2, false, true), key(0, true, false)];
        let expected = sort(
            Arc::clone(&input),
            order_by.clone(),
            Arc::new(UnboundedMemoryPool::new()),
        )
        .await
        .unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
        let stream = input.execute(0).await.unwrap();
        let SortInput::Spilled { runs, schema } =
            collect_or_spill(stream, Arc::clone(&pool), "SortExec.input", &order_by)
                .await
                .unwrap()
        else {
            panic!("a 1 MiB cap must spill");
        };
        assert!(runs.len() > 4, "{} runs", runs.len());
        let merged =
            merge_runs_with_fan_in(runs, schema, columns(), order_by, Arc::clone(&pool), 2)
                .await
                .unwrap();
        let actual = collect_stream(merged).await.unwrap();
        assert_eq!(rows(&actual), rows(&expected));
    }

    #[tokio::test]
    async fn ties_keep_every_row() {
        // Only the low-cardinality key: ties everywhere. The order within
        // a tie is not defined (the in-memory sort is unstable), so check
        // the key order and the multiset of rows.
        let input = input(60);
        let order_by = vec![key(1, false, false)];
        let expected = sort(
            Arc::clone(&input),
            order_by.clone(),
            Arc::new(UnboundedMemoryPool::new()),
        )
        .await
        .unwrap();
        let actual = sort(input, order_by, Arc::new(GreedyMemoryPool::new(2 << 20)))
            .await
            .unwrap();
        let key_of = |row: &String| row.split('|').nth(1).unwrap().to_string();
        let (mut a, mut e) = (rows(&actual), rows(&expected));
        assert_eq!(
            a.iter().map(key_of).collect::<Vec<_>>(),
            e.iter().map(key_of).collect::<Vec<_>>()
        );
        a.sort();
        e.sort();
        assert_eq!(a, e);
    }

    #[tokio::test]
    async fn in_memory_sort_keeps_its_output_reserved() {
        // Input plus workspace: twice the input plus u32 indices.
        async fn charge_of(input: &Arc<dyn ExecutionPlan>) -> usize {
            let batches = collect_stream(input.execute(0).await.unwrap())
                .await
                .unwrap();
            batches.iter().map(sort_charge).sum()
        }
        let input = input(5);
        let charge = charge_of(&input).await;
        let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
        let sort = SortExec {
            input: Arc::clone(&input),
            order_by: vec![key(0, true, false)],
            memory_pool: pool.clone(),
        };
        let stream = sort.execute(0).await.unwrap();
        let held = pool.reserved();
        assert!(held > 0 && held < charge, "held {held}, charge {charge}");
        drop(stream);
        assert_eq!(pool.reserved(), 0);

        // A cap that holds the input once but not the sort's workspace
        // spills instead of sorting past the cap.
        let input = super::tests::input(60);
        let charge = charge_of(&input).await;
        assert!(sort_with(Arc::clone(&input), charge).await.is_ok());
        let _guard = crate::spill::forbid_spill_writes_for_test();
        let err = sort_with(input, charge - 1).await.unwrap_err();
        assert!(err.to_string().contains("spill limit"), "{err}");
    }

    async fn sort_with(
        input: Arc<dyn ExecutionPlan>,
        limit: usize,
    ) -> Result<Vec<RecordBatch>, ArnebError> {
        sort(
            input,
            vec![key(0, true, false)],
            Arc::new(GreedyMemoryPool::new(limit)),
        )
        .await
    }

    #[tokio::test]
    async fn a_sort_that_fits_does_not_spill() {
        let _guard = crate::spill::forbid_spill_writes_for_test();
        let batches = sort(
            input(5),
            vec![key(0, true, false)],
            Arc::new(GreedyMemoryPool::new(64 << 20)),
        )
        .await
        .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 5000);
    }
}
