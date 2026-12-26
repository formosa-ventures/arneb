//! Scalar subquery physical operator.

use std::fmt;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::stream::{collect_stream, stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType, ScalarValue};
use arneb_planner::{LogicalPlan, PlanExpr};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
use async_trait::async_trait;

use crate::operator::{extract_scalar, ExecutionPlan};

/// The value of a scalar subquery that returned `batches`: NULL when they hold
/// no row, an error when they hold several or a value of a type that
/// [`ScalarValue`] cannot carry. [`scalar_subquery_expr`] gives it its type.
pub fn scalar_subquery_value(batches: &[RecordBatch]) -> Result<ScalarValue, ExecutionError> {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if total_rows > 1 {
        return Err(ExecutionError::InvalidOperation(
            "scalar subquery must return at most one row".to_string(),
        ));
    }
    let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
        return Ok(ScalarValue::Null);
    };
    let col = batch.column(0);
    match col.data_type() {
        // The untyped NULL of `(SELECT NULL)`: its array has no null buffer.
        ArrowDataType::Null => Ok(ScalarValue::Null),
        // Not in `extract_scalar`, which DISTINCT and ARRAY_AGG share: they
        // reject VARBINARY.
        ArrowDataType::Binary if col.is_valid(0) => Ok(ScalarValue::Binary(
            col.as_binary::<i32>().value(0).to_vec(),
        )),
        _ => extract_scalar(col, 0),
    }
}

/// What takes the place of the scalar subquery `subplan`, which evaluated to
/// `value`. It has the type of the subquery's column, which the expression
/// around the subquery was planned with: a literal, under a cast when the
/// literal alone is of another type ([`ScalarValue`] has an untyped NULL, and
/// no TINYINT or SMALLINT).
pub fn scalar_subquery_expr(
    value: ScalarValue,
    subplan: &LogicalPlan,
    span: Option<arneb_sql_parser::Span>,
) -> PlanExpr {
    let literal_type = ArrowDataType::from(value.data_type());
    let literal = PlanExpr::Literal { value, span };
    match subplan.schema().into_iter().next() {
        // Compared as Arrow types: a CHAR(n) value is a VARCHAR literal, like
        // every CHAR(n) literal, so scans can push the comparison down.
        Some(column)
            if column.data_type != DataType::Null
                && ArrowDataType::from(column.data_type.clone()) != literal_type =>
        {
            PlanExpr::Cast {
                expr: Box::new(literal),
                data_type: column.data_type,
                span,
            }
        }
        _ => literal,
    }
}

/// Scalar subquery operator.
///
/// Executes child plan and extracts a single scalar value.
/// - 0 rows → NULL
/// - 1 row, 1 column → that value
/// - >1 row → error
#[derive(Debug)]
pub(crate) struct ScalarSubqueryExec {
    child: Arc<dyn ExecutionPlan>,
}

impl ScalarSubqueryExec {
    pub(crate) fn new(child: Arc<dyn ExecutionPlan>) -> Self {
        Self { child }
    }
}

impl fmt::Display for ScalarSubqueryExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScalarSubqueryExec")
    }
}

#[async_trait]
impl ExecutionPlan for ScalarSubqueryExec {
    fn can_reexecute(&self) -> bool {
        self.child.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        let child_schema = self.child.schema();
        if child_schema.is_empty() {
            vec![ColumnInfo {
                name: "scalar_subquery".to_string(),
                data_type: arneb_common::types::DataType::Utf8,
                nullable: true,
            }]
        } else {
            vec![ColumnInfo {
                name: child_schema[0].name.clone(),
                data_type: child_schema[0].data_type.clone(),
                nullable: true,
            }]
        }
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        let stream = self.child.execute(0).await?;
        let batches = collect_stream(stream)
            .await
            .map_err(|e| ExecutionError::upstream("failed to collect subquery", e))?;

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        if total_rows > 1 {
            return Err(ExecutionError::InvalidOperation(
                "scalar subquery must return at most one row".to_string(),
            ));
        }

        let child_schema = self.child.schema();
        if child_schema.is_empty() {
            return Err(ExecutionError::InvalidOperation(
                "scalar subquery must return exactly one column".to_string(),
            ));
        }

        let output_field = Field::new(
            &child_schema[0].name,
            child_schema[0].data_type.clone().into(),
            true,
        );
        let output_schema = Arc::new(Schema::new(vec![output_field.clone()]));

        let result_batch = if total_rows == 0 {
            let null_array = arrow::array::new_null_array(output_field.data_type(), 1);
            RecordBatch::try_new(output_schema.clone(), vec![null_array])?
        } else {
            let batch = &batches[0];
            let col = batch.column(0);
            let idx = arrow::array::UInt32Array::from(vec![0u32]);
            let sliced = arrow::compute::take(col, &idx, None)?;
            RecordBatch::try_new(output_schema.clone(), vec![sliced])?
        };

        Ok(stream_from_batches(output_schema, vec![result_batch]))
    }

    fn display_name(&self) -> &str {
        "ScalarSubqueryExec"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, BinaryArray, Int64Array, StructArray};

    fn batch(column: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([("v", column, true)]).unwrap()
    }

    #[test]
    fn the_value_is_read_from_the_batch_that_holds_the_row() {
        let empty = batch(Arc::new(Int64Array::from(Vec::<i64>::new())));
        let row = batch(Arc::new(Int64Array::from(vec![7])));
        let value = scalar_subquery_value(&[empty.clone(), row]).unwrap();
        assert_eq!(value, ScalarValue::Int64(7));
        assert_eq!(scalar_subquery_value(&[empty]).unwrap(), ScalarValue::Null);
    }

    /// A value `ScalarValue` cannot carry is an error, never its text.
    #[test]
    fn varbinary_is_carried_and_a_row_value_is_an_error() {
        let bytes = batch(Arc::new(BinaryArray::from(vec![b"\x01\xff".as_slice()])));
        let value = scalar_subquery_value(&[bytes]).unwrap();
        assert_eq!(value, ScalarValue::Binary(vec![0x01, 0xff]));

        let field = Arc::new(Field::new("x", ArrowDataType::Int64, true));
        let x: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let row = batch(Arc::new(StructArray::from(vec![(field, x)])));
        let err = scalar_subquery_value(&[row]).unwrap_err().to_string();
        assert!(
            err.contains("cannot extract scalar from type Struct"),
            "{err}"
        );
    }

    #[test]
    fn the_expression_has_the_type_of_the_subquery_column() {
        let expr = |value: ScalarValue, data_type: DataType| {
            let subplan = LogicalPlan::Projection {
                input: Box::new(LogicalPlan::OneRow),
                exprs: vec![],
                schema: vec![ColumnInfo {
                    name: "v".to_string(),
                    data_type,
                    nullable: true,
                }],
            };
            scalar_subquery_expr(value, &subplan, None).to_string()
        };
        assert_eq!(expr(ScalarValue::Int64(7), DataType::Int64), "7");
        let small = ScalarValue::Int32(7);
        assert_eq!(expr(small, DataType::Int16), "CAST(7 AS Int16)");
        let null = ScalarValue::Null;
        assert_eq!(expr(null.clone(), DataType::Int64), "CAST(NULL AS Int64)");
        assert_eq!(expr(null, DataType::Null), "NULL");
        // A plain literal: scans push down only `column <op> literal`.
        let char = ScalarValue::Utf8("ab".to_string());
        assert_eq!(expr(char, DataType::Char(5)), "'ab'");
    }
}
