use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::stream::{stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;

use crate::datasource::column_info_to_arrow_schema;
use crate::operator::ExecutionPlan;

/// Records when a consumer opens its single integer input.
#[derive(Debug)]
pub(crate) struct CountingSource {
    pub(crate) batches: Vec<RecordBatch>,
    pub(crate) execute_count: Arc<AtomicUsize>,
}

#[async_trait]
impl ExecutionPlan for CountingSource {
    fn schema(&self) -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "v".to_string(),
            data_type: DataType::Int32,
            nullable: false,
        }]
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        self.execute_count.fetch_add(1, Ordering::SeqCst);

        Ok(stream_from_batches(
            column_info_to_arrow_schema(&self.schema()),
            self.batches.clone(),
        ))
    }

    fn display_name(&self) -> &str {
        "CountingSource"
    }
}
