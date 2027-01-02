//! Turns a panic of an operator into an error of the query.
//!
//! An operator driven by a task of its own takes the sending half of a
//! channel with it when it panics, and the reader of the channel cannot tell
//! that from the end of the rows: the query would succeed with rows missing.
//! Such tasks run their input through these functions.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::SendableRecordBatchStream;
use arrow::array::RecordBatch;
use futures::{FutureExt, StreamExt};

use crate::operator::ExecutionPlan;

/// The output of `future`, or an error if it panics. What the future borrows
/// must not be used after that.
pub(crate) async fn caught<T>(future: impl Future<Output = T>) -> Result<T, ExecutionError> {
    let outcome = AssertUnwindSafe(future).catch_unwind().await;
    outcome.map_err(|panic| {
        let what = message(panic.as_ref());
        ExecutionError::InvalidOperation(format!("query execution panicked: {what}"))
    })
}

/// [`ExecutionPlan::execute`], with a panic as an error.
pub async fn execute(
    plan: &dyn ExecutionPlan,
    partition: usize,
) -> Result<SendableRecordBatchStream, ExecutionError> {
    caught(plan.execute(partition)).await?
}

/// The next batch of `stream`, with a panic as an error. The stream must not
/// be read after an error.
pub async fn next(
    stream: &mut SendableRecordBatchStream,
) -> Option<Result<RecordBatch, ArnebError>> {
    caught(stream.next())
        .await
        .unwrap_or_else(|e| Some(Err(e.into())))
}

fn message(panic: &(dyn Any + Send)) -> &str {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    text.or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown reason")
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};

    use arneb_common::stream::RecordBatchStream;
    use arneb_common::types::{ColumnInfo, DataType};
    use arneb_planner::PlanExpr;
    use arrow::array::{ArrayRef, Int64Array};

    use super::*;
    use crate::partitioning::Partitioning;
    use crate::{CoalescePartitionsExec, RepartitionExec};

    /// Two partitions; the second panics, when it starts or after a batch.
    #[derive(Debug)]
    struct Panics {
        at_start: bool,
    }

    #[async_trait::async_trait]
    impl ExecutionPlan for Panics {
        fn schema(&self) -> Vec<ColumnInfo> {
            vec![ColumnInfo {
                name: "n".into(),
                data_type: DataType::Int64,
                nullable: true,
            }]
        }

        async fn execute(
            &self,
            partition: usize,
        ) -> Result<SendableRecordBatchStream, ExecutionError> {
            assert!(partition == 0 || !self.at_start, "a bug in partition 1");
            let column: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
            let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
            Ok(Box::pin(Batches {
                batch,
                partition,
                given: 0,
            }))
        }

        fn display_name(&self) -> &str {
            "Panics"
        }

        fn output_partitioning(&self) -> Partitioning {
            Partitioning::UnknownPartitioning(2)
        }
    }

    struct Batches {
        batch: RecordBatch,
        partition: usize,
        given: usize,
    }

    impl futures::Stream for Batches {
        type Item = Result<RecordBatch, ArnebError>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.given += 1;
            assert!(
                self.partition == 0 || self.given == 1,
                "a bug in partition 1"
            );
            Poll::Ready((self.given <= 2).then(|| Ok(self.batch.clone())))
        }
    }

    impl RecordBatchStream for Batches {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            self.batch.schema()
        }
    }

    fn repartitioned(
        input: &Arc<dyn ExecutionPlan>,
        partitioning: Partitioning,
    ) -> Arc<dyn ExecutionPlan> {
        Arc::new(RepartitionExec::new(Arc::clone(input), partitioning))
    }

    #[tokio::test]
    async fn a_panic_fails_the_query() {
        for at_start in [true, false] {
            let input: Arc<dyn ExecutionPlan> = Arc::new(Panics { at_start });
            let key = PlanExpr::Column {
                index: 0,
                name: "n".into(),
                span: None,
            };
            let plans: [Arc<dyn ExecutionPlan>; 3] = [
                Arc::new(CoalescePartitionsExec::new(Arc::clone(&input))),
                repartitioned(&input, Partitioning::RoundRobinBatch(2)),
                repartitioned(&input, Partitioning::Hash(vec![key], 2)),
            ];
            for plan in plans {
                let mut stream = plan.execute(0).await.unwrap();
                let error = loop {
                    match stream.next().await.expect("the panic is an error") {
                        Ok(_) => continue,
                        Err(e) => break e.to_string(),
                    }
                };
                assert!(error.contains("panicked: a bug in partition 1"), "{error}");
            }
        }
    }
}
