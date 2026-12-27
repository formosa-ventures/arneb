//! Demand-driven IPC output. Only one source batch and one frame are live.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::metrics::FlightPhase;
use arrow::array::{Array, AsArray, GenericListArray, OffsetSizeTrait};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext};
use arrow::record_batch::RecordBatch;
use arrow_flight::{FlightData, SchemaAsIpc};
use futures::{stream, Stream, StreamExt};
use prost::Message;
use tonic::Status;

// A List slice keeps its parent's entire values array. Only the child range
// between this slice's first and last offsets goes into the IPC body.
fn list_bytes<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> Result<usize, Status> {
    let offsets = list.value_offsets();
    let start = offsets[0].as_usize();
    let end = offsets[list.len()].as_usize();
    let child = list.values().slice(start, end - start);
    let validity = if list.nulls().is_some() {
        list.len().div_ceil(8)
    } else {
        0
    };

    Ok(std::mem::size_of_val(offsets) + validity + slice_bytes(child.as_ref())?)
}

fn slice_bytes(array: &dyn Array) -> Result<usize, Status> {
    match array.data_type() {
        DataType::List(_) => list_bytes(array.as_list::<i32>()),
        DataType::LargeList(_) => list_bytes(array.as_list::<i64>()),
        _ => array
            .to_data()
            .get_slice_memory_size()
            .map_err(|e: arrow::error::ArrowError| Status::internal(e.to_string())),
    }
}

// Allow for the IPC message header and one field node per nested column.
// Each normalized column has at most three 64-byte-aligned buffers.
fn ipc_overhead(schema: &SchemaRef) -> usize {
    let fields = schema.flattened_fields().len();
    256 + fields * (16 + 3 * (16 + 64))
}

/// Encode normalized Arrow batches under the statement pool. A frame takes at
/// most `limit` bytes, or `row_limit` when it holds a single row that is larger.
pub fn encode(
    schema: SchemaRef,
    batches: impl Stream<Item = Result<RecordBatch, Status>> + Send + 'static,
    pool: Arc<dyn MemoryPool>,
    limit: usize,
    row_limit: usize,
) -> stream::BoxStream<'static, Result<FlightData, Status>> {
    let output = Output {
        memory: MemoryConsumer::new("flight-sql-output").register(pool),
        overhead: ipc_overhead(&schema),
        schema: Some(schema),
        input: batches.boxed(),
        pending: None,
        limit,
        row_limit: row_limit.max(limit),
        profile: tracing::enabled!(target: "arneb::profile", tracing::Level::INFO)
            .then(OutputProfile::new),
    };
    stream::try_unfold(output, |mut output: Output| async move {
        if let Some(profile) = &mut output.profile {
            profile.resume();
        }

        let result = output.next_frame().await;

        if let Some(profile) = &mut output.profile {
            match &result {
                Ok(Some(frame)) => {
                    profile.frames += 1;
                    profile.encoded_bytes += frame.encoded_len();
                    profile.sent = Some(Instant::now());
                }

                Ok(None) => profile.outcome = "completed",
                Err(_) => profile.outcome = "failed",
            }
        }

        Ok(result?.map(|frame: FlightData| (frame, output)))
    })
    .boxed()
}

struct OutputProfile {
    start: Instant,
    sent: Option<Instant>,
    wait: Duration,
    first_batch_ms: Option<u64>,
    rows: usize,
    batches: usize,
    frames: usize,
    split_count: usize,
    encoded_bytes: usize,
    peak_reserved_bytes: usize,
    outcome: &'static str,
}

impl OutputProfile {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            sent: None,
            wait: Duration::ZERO,
            first_batch_ms: None,
            rows: 0,
            batches: 0,
            frames: 0,
            split_count: 0,
            encoded_bytes: 0,
            peak_reserved_bytes: 0,
            outcome: "cancelled",
        }
    }

    // Time between handing off a frame and the consumer polling again.
    fn resume(&mut self) {
        if let Some(sent) = self.sent.take() {
            self.wait += sent.elapsed();
        }
    }
}

impl Drop for OutputProfile {
    fn drop(&mut self) {
        self.resume();

        tracing::info!(
            target: "arneb::profile",
            op = "FlightSqlOutput",
            outcome = self.outcome,
            elapsed_ms = self.start.elapsed().as_millis() as u64,
            first_batch_ms = self.first_batch_ms,
            backpressure_wait_ms = self.wait.as_millis() as u64,
            rows = self.rows,
            batches = self.batches,
            frames = self.frames,
            split_count = self.split_count,
            encoded_bytes = self.encoded_bytes,
            peak_reserved_bytes = self.peak_reserved_bytes,
            "Flight SQL output finished"
        );
    }
}

struct Output {
    memory: MemoryReservation,
    overhead: usize,
    schema: Option<SchemaRef>,
    input: stream::BoxStream<'static, Result<RecordBatch, Status>>,
    pending: Option<RecordBatch>,
    limit: usize,
    row_limit: usize,
    profile: Option<OutputProfile>,
}

impl Output {
    fn reserve(&mut self, bytes: usize) -> Result<(), Status> {
        self.memory
            .try_resize(bytes)
            .map_err(|e: arneb_common::error::ExecutionError| {
                Status::resource_exhausted(e.to_string())
            })?;

        if let Some(profile) = &mut self.profile {
            profile.peak_reserved_bytes = profile.peak_reserved_bytes.max(bytes);
        }

        Ok(())
    }

    async fn next_frame(&mut self) -> Result<Option<FlightData>, Status> {
        if let Some(schema) = self.schema.take() {
            let _timer = FlightPhase::Encode.timer();
            let fields = schema
                .fields()
                .iter()
                .map(|field: &arrow::datatypes::FieldRef| field.size())
                .sum::<usize>();
            let metadata = schema
                .metadata()
                .iter()
                .map(|(k, v): (&String, &String)| k.len() + v.len() + 32)
                .sum::<usize>();

            self.reserve(
                self.overhead
                    .saturating_add(fields)
                    .saturating_add(metadata),
            )?;

            let frame: FlightData = SchemaAsIpc::new(&schema, &Default::default()).into();

            if frame.encoded_len() > self.limit {
                return Err(Status::resource_exhausted(
                    "Flight schema exceeds frame limit",
                ));
            }

            self.reserve(frame.encoded_len())?;

            return Ok(Some(frame));
        }

        let continuation = self.pending.is_some();
        let batch = loop {
            if let Some(batch) = self.pending.take() {
                break batch;
            }

            self.memory.free();
            let _timer = FlightPhase::Fetch.timer();
            let Some(batch) = self.input.next().await else {
                return Ok(None);
            };
            let batch = batch?;

            if batch.num_rows() > 0 {
                break batch;
            }
        };

        // Slices retain the original buffers until their final row is sent.
        let _timer = FlightPhase::Encode.timer();
        let retained = batch_memory_size(&batch);
        self.reserve(retained)?;

        let mut rows = batch.num_rows();

        loop {
            let part = batch.slice(0, rows);
            let limit = if rows == 1 {
                self.row_limit
            } else {
                self.limit
            };
            let bytes = part.columns().iter().try_fold(
                0usize,
                |sum: usize, array: &arrow::array::ArrayRef| {
                    slice_bytes(array.as_ref()).map(|n: usize| sum.saturating_add(n))
                },
            )?;

            if bytes <= limit {
                let budget = retained.saturating_add(bytes).saturating_add(self.overhead);

                if let Err(err) = self.reserve(budget) {
                    if rows == 1 {
                        return Err(err);
                    }
                    rows /= 2;
                    continue;
                }

                let (dicts, data) = IpcDataGenerator::default()
                    .encode(
                        &part,
                        &mut DictionaryTracker::new(false),
                        &Default::default(),
                        &mut IpcWriteContext::default(),
                    )
                    .map_err(|e: arrow::error::ArrowError| Status::internal(e.to_string()))?;

                if !dicts.is_empty() {
                    return Err(Status::internal("expected normalized dictionary columns"));
                }

                let frame: FlightData = data.into();

                if frame.encoded_len() <= limit {
                    self.reserve(retained.saturating_add(frame.encoded_len()))?;
                    self.pending = (rows < batch.num_rows())
                        .then(|| batch.slice(rows, batch.num_rows() - rows));

                    if let Some(profile) = &mut self.profile {
                        profile
                            .first_batch_ms
                            .get_or_insert_with(|| profile.start.elapsed().as_millis() as u64);
                        profile.rows += rows;

                        if continuation {
                            profile.split_count += 1;
                        } else {
                            profile.batches += 1;
                        }
                    }

                    return Ok(Some(frame));
                }
            }

            if rows == 1 {
                return Err(Status::resource_exhausted(format!(
                    "a result row is larger than {} bytes ([flight_sql] max_row_bytes)",
                    self.row_limit
                )));
            }
            rows /= 2;
        }
    }
}
