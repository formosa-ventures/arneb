//! A scan's output stream over the batches of a file that is not Parquet
//! (for those see [`crate::parquet_scan::ParquetBatchStream`]).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};

use arneb_common::error::ArnebError;
use arneb_common::memory_pool::MemoryPool;
use arneb_common::stream::RecordBatchStream;
use arneb_execution::scan_admission::{scan_backpressure_enabled, ScanAdmission, ScanReservation};
use arneb_execution::ScanContext;

/// Batches of a file, already in the scan's output schema.
pub struct FileBatchStream {
    schema: SchemaRef,
    inner: BoxStream<'static, Result<RecordBatch, ArnebError>>,
    memory: Option<ScanReservation>,
}

impl FileBatchStream {
    /// Stream the batches of `inner`, which have `schema`.
    pub fn new(
        schema: SchemaRef,
        inner: impl Stream<Item = Result<RecordBatch, ArnebError>> + Send + 'static,
    ) -> Self {
        Self {
            schema,
            inner: inner.boxed(),
            memory: None,
        }
    }

    /// Account the file bytes the scan holds, as
    /// [`crate::parquet_scan::ParquetBatchStream::with_scan_memory`] does.
    pub fn with_scan_memory(self, ctx: &ScanContext, bytes: usize) -> Self {
        self.with_admission(&ctx.memory_pool, Arc::clone(&ctx.scan_admission), bytes)
    }

    /// The same for a file that is not part of a scan's partitions: it never
    /// waits for room.
    pub fn with_memory_pool(self, pool: &Arc<dyn MemoryPool>, bytes: usize) -> Self {
        self.with_admission(pool, Arc::new(ScanAdmission::new()), bytes)
    }

    fn with_admission(
        mut self,
        pool: &Arc<dyn MemoryPool>,
        gate: Arc<ScanAdmission>,
        bytes: usize,
    ) -> Self {
        if bytes > 0 {
            let gated = scan_backpressure_enabled();
            self.memory = Some(ScanReservation::new(pool, gate, bytes, gated));
        }
        self
    }
}

impl Stream for FileBatchStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(memory) = &mut self.memory {
            if memory.poll_admit(cx).is_pending() {
                return Poll::Pending;
            }
        }
        let polled = self.inner.poll_next_unpin(cx);
        if let Some(memory) = &mut self.memory {
            match &polled {
                Poll::Ready(Some(Ok(_))) => memory.on_batch(),
                Poll::Ready(None | Some(Err(_))) => memory.release(),
                Poll::Pending => {}
            }
        }
        polled
    }
}

impl RecordBatchStream for FileBatchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
