//! Room on the stack for the operators of a deep plan.
//!
//! An operator opens its input inside its own `execute`, polls it inside its
//! own `poll_next` and drops it inside its own drop. A plan of a thousand
//! levels nests a thousand of those calls, on a tokio worker with 2 MiB of
//! stack. In the part of a plan that is far above its leaves the physical
//! planner puts a [`DeepPlanExec`] on every operator, which passes each call
//! on through [`with_room`].

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stack::{step_with_room, with_room, Nested};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::{plan_children, LogicalPlan, PlanExpr};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use futures::Stream;

use crate::operator::ExecutionPlan;
use crate::partitioning::Partitioning;

/// How many levels of a plan run in the room of one [`with_room`]. Few of
/// the TPC-DS queries are deeper.
pub(crate) const SHALLOW_LEVELS: usize = 16;

/// Whether `plan` nests more than [`SHALLOW_LEVELS`] operators, so that its
/// top one needs a [`DeepPlanExec`].
pub(crate) fn nests_deep(plan: &LogicalPlan) -> bool {
    fn deeper_than(levels: usize, plan: &LogicalPlan) -> bool {
        levels == 0
            || plan_children(plan)
                .into_iter()
                .any(|child| deeper_than(levels - 1, child))
    }
    deeper_than(SHALLOW_LEVELS, plan)
}

/// Runs its input with room on the stack. In every other way it is its
/// input: it passes on the batches as they are, and has its name.
#[derive(Debug)]
pub(crate) struct DeepPlanExec {
    /// The input's schema. An operator makes its own from its inputs' each
    /// time it is asked, down to the leaves; here that ends.
    schema: Vec<ColumnInfo>,
    input: Nested<Arc<dyn ExecutionPlan>>,
}

impl DeepPlanExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            schema: input.schema(),
            input: Nested::new(input),
        }
    }
}

#[async_trait]
impl ExecutionPlan for DeepPlanExec {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    fn width(&self) -> usize {
        self.schema.len()
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let inner = step_with_room(self.input.execute(partition)).await?;
        Ok(Box::pin(DeepPlanStream {
            schema: inner.schema(),
            inner: Nested::new(inner),
        }))
    }

    fn display_name(&self) -> &str {
        self.input.display_name()
    }

    fn output_partitioning(&self) -> Partitioning {
        with_room(|| self.input.output_partitioning())
    }

    fn required_input_partitioning(&self) -> Vec<Partitioning> {
        with_room(|| self.input.required_input_partitioning())
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        with_room(|| self.input.inject_dynamic_filter(filter, target_index))
    }

    fn is_leaf_scan_subtree(&self) -> bool {
        with_room(|| self.input.is_leaf_scan_subtree())
    }

    fn can_reexecute(&self) -> bool {
        with_room(|| self.input.can_reexecute())
    }

    fn peak_bytes_reserved(&self) -> usize {
        self.input.peak_bytes_reserved()
    }
}

struct DeepPlanStream {
    inner: Nested<SendableRecordBatchStream>,
    schema: SchemaRef,
}

impl Stream for DeepPlanStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let inner = &mut self.inner;
        with_room(|| inner.as_mut().poll_next(cx))
    }
}

impl RecordBatchStream for DeepPlanStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasource::{column_info_to_arrow_schema, InMemoryDataSource};
    use crate::ExecutionContext;
    use arneb_common::types::{DataType, ScalarValue, TableReference};
    use arneb_sql_parser::ast::BinaryOp;
    use arrow::array::{AsArray, Int64Array};
    use arrow::datatypes::Int64Type;
    use futures::StreamExt;

    fn column() -> PlanExpr {
        PlanExpr::Column {
            index: 0,
            name: "k".to_string(),
            span: None,
        }
    }

    fn binary(op: BinaryOp, right: i64) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(column()),
            op,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int64(right),
                span: None,
            }),
            span: None,
        }
    }

    fn schema() -> Vec<ColumnInfo> {
        vec![ColumnInfo {
            name: "k".to_string(),
            data_type: DataType::Int64,
            nullable: false,
        }]
    }

    /// A context with table `t` of 1, 2 and 3, in a batch each.
    fn context() -> ExecutionContext {
        let batches = [1, 2, 3]
            .map(|k| {
                RecordBatch::try_new(
                    column_info_to_arrow_schema(&schema()),
                    vec![Arc::new(Int64Array::from(vec![k]))],
                )
                .unwrap()
            })
            .to_vec();
        let mut context = ExecutionContext::new();
        context.register_data_source("t", Arc::new(InMemoryDataSource::new(schema(), batches)));
        context
    }

    fn scan() -> LogicalPlan {
        LogicalPlan::TableScan {
            table: TableReference::table("t"),
            schema: schema(),
            alias: None,
            properties: Default::default(),
            dynamic_filters_consumed: vec![],
        }
    }

    /// `pairs` times a filter that keeps every row and a projection of
    /// `k <op> <value>`, over `input`.
    fn deep(input: LogicalPlan, pairs: usize, op: BinaryOp, value: i64) -> LogicalPlan {
        (0..pairs).fold(input, |input, _| LogicalPlan::Projection {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(input),
                predicate: binary(BinaryOp::Gt, -1),
            }),
            exprs: vec![binary(op, value)],
            schema: schema(),
        })
    }

    fn values(batch: &RecordBatch) -> Vec<i64> {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    }

    // These run on the 2 MiB of a test thread, as much as a tokio worker has.

    #[tokio::test]
    async fn a_plan_of_a_thousand_operators_runs() {
        let plan = deep(scan(), 500, BinaryOp::Plus, 1);
        let exec = context().create_physical_plan(&plan).unwrap();
        let batches: Vec<_> = exec.execute(0).await.unwrap().collect().await;
        let rows: Vec<i64> = batches
            .into_iter()
            .flat_map(|batch| values(&batch.unwrap()))
            .collect();
        assert_eq!(rows, [501, 502, 503]);
    }

    #[tokio::test]
    async fn a_plan_of_a_thousand_operators_is_dropped_while_it_runs() {
        let plan = deep(scan(), 500, BinaryOp::Plus, 1);
        let exec = context().create_physical_plan(&plan).unwrap();
        let mut stream = exec.execute(0).await.unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(values(&first), [501]);
        drop(exec);
        drop(stream);
    }

    #[tokio::test]
    async fn an_error_passes_through_a_thousand_operators() {
        // The division fails at the bottom of the plan.
        let plan = deep(deep(scan(), 1, BinaryOp::Divide, 0), 499, BinaryOp::Plus, 1);
        let exec = context().create_physical_plan(&plan).unwrap();
        let first = exec.execute(0).await.unwrap().next().await.unwrap();
        let error = first.unwrap_err().to_string();
        assert!(error.to_lowercase().contains("zero"), "{error}");
    }

    #[test]
    fn a_shallow_plan_has_no_extra_operator() {
        let (context, wrapped) = (context(), |exec: &Arc<dyn ExecutionPlan>| {
            format!("{exec:?}").contains("DeepPlanExec")
        });
        let filters = |n: usize| {
            (0..n).fold(scan(), |input, _| LogicalPlan::Projection {
                input: Box::new(input),
                exprs: vec![binary(BinaryOp::Plus, 1)],
                schema: schema(),
            })
        };
        let shallow = filters(SHALLOW_LEVELS - 1);
        assert!(!nests_deep(&shallow));
        assert!(!wrapped(&context.create_physical_plan(&shallow).unwrap()));
        let deep = filters(SHALLOW_LEVELS);
        assert!(nests_deep(&deep));
        assert!(wrapped(&context.create_physical_plan(&deep).unwrap()));
    }

    #[test]
    fn the_operator_looks_like_its_input() {
        let input = context()
            .create_physical_plan(&deep(scan(), 1, BinaryOp::Plus, 1))
            .unwrap();
        let exec = DeepPlanExec::new(input.clone());
        assert_eq!(exec.schema(), input.schema());
        assert_eq!(exec.width(), 1);
        assert_eq!(exec.display_name(), input.display_name());
        assert_eq!(exec.output_partitioning(), input.output_partitioning());
        assert_eq!(
            exec.required_input_partitioning(),
            input.required_input_partitioning()
        );
        assert_eq!(exec.is_leaf_scan_subtree(), input.is_leaf_scan_subtree());
        assert_eq!(exec.can_reexecute(), input.can_reexecute());
        assert_eq!(exec.peak_bytes_reserved(), input.peak_bytes_reserved());
    }
}
