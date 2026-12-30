//! `ProjectSetExec`: evaluates the set-returning functions of a `SELECT`
//! list (`unnest`, `generate_subscripts`), and `UNNEST` in `FROM`.

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arneb_common::error::{ArnebError, ExecutionError};
use arneb_common::stream::{RecordBatchStream, SendableRecordBatchStream};
use arneb_common::types::ColumnInfo;
use arneb_planner::{PlanExpr, SrfKind};
use arrow::array::{
    new_null_array, Array, ArrayRef, Int32Array, Int64Array, ListArray, StructArray, UInt32Array,
};
use arrow::buffer::NullBuffer;
use arrow::compute;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::Stream;

use crate::agg_output::OUTPUT_BATCH_ROWS;
use crate::expression;
use crate::operator::{profile_stream, ExecutionPlan};

/// For each input row, emits `max(len_i)` rows over the SRF arguments: the
/// input columns repeated, then one column per SRF, padded with NULL where
/// an array is shorter. A NULL or empty array has length 0, so a row whose
/// arrays are all NULL or empty yields no rows (PostgreSQL 10+ semantics),
/// or one with [`SrfKind::UnnestOuter`]. An output batch has at most
/// [`OUTPUT_BATCH_ROWS`] rows, however long the arrays are.
#[derive(Debug)]
pub(crate) struct ProjectSetExec {
    input: Arc<dyn ExecutionPlan>,
    srfs: Vec<(SrfKind, PlanExpr)>,
    output_schema: Vec<ColumnInfo>,
    /// Which output columns the node above reads; `None` for all. The others
    /// are not copied, which matters most for the arrays themselves.
    used: Option<Vec<bool>>,
}

impl ProjectSetExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        srfs: Vec<(SrfKind, PlanExpr)>,
        output_schema: Vec<ColumnInfo>,
    ) -> Self {
        Self {
            input,
            srfs,
            output_schema,
            used: None,
        }
    }

    /// Fills the output columns that are not in `columns` with NULL.
    pub(crate) fn reading_only(mut self, columns: &BTreeSet<usize>) -> Self {
        self.used = Some(
            (0..self.output_schema.len())
                .map(|column| columns.contains(&column))
                .collect(),
        );
        self
    }
}

#[async_trait]
impl ExecutionPlan for ProjectSetExec {
    fn can_reexecute(&self) -> bool {
        self.input.can_reexecute()
    }

    fn schema(&self) -> Vec<ColumnInfo> {
        self.output_schema.clone()
    }

    fn output_partitioning(&self) -> crate::partitioning::Partitioning {
        // Works row by row: inherit the input's partitioning.
        self.input.output_partitioning()
    }

    fn inject_dynamic_filter(&self, filter: PlanExpr, target_index: usize) {
        // Input columns pass through at their own index; SRF columns are
        // computed and never a filter target.
        if target_index < self.input.schema().len() {
            self.input.inject_dynamic_filter(filter, target_index);
        }
    }

    async fn execute(&self, partition: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        let input_stream = self.input.execute(partition).await?;
        let srf_count = self.srfs.len();
        let srf_fields = crate::datasource::column_info_to_arrow_schema(
            &self.output_schema[self.output_schema.len() - srf_count..],
        );
        let fields: Vec<Field> = input_stream
            .schema()
            .fields()
            .iter()
            .chain(srf_fields.fields().iter())
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        let schema: SchemaRef = Arc::new(Schema::new(fields));
        let stream = Box::pin(ProjectSetStream {
            input: input_stream,
            srfs: self.srfs.clone(),
            used: self.used.clone(),
            schema,
            current: None,
        });
        Ok(profile_stream("ProjectSetExec", partition, stream))
    }

    fn display_name(&self) -> &str {
        "ProjectSetExec"
    }
}

/// The array argument of an SRF, or `None` when it is NULL for every row
/// (an untyped `NULL` literal).
fn srf_argument(array: &ArrayRef) -> Result<Option<&ListArray>, ExecutionError> {
    if array.logical_null_count() == array.len()
        && array.as_any().downcast_ref::<ListArray>().is_none()
    {
        return Ok(None);
    }
    array
        .as_any()
        .downcast_ref::<ListArray>()
        .map(Some)
        .ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "set-returning function argument must be an array, got {}",
                array.data_type()
            ))
        })
}

fn list_len(list: Option<&ListArray>, row: usize) -> usize {
    match list {
        Some(l) if l.is_valid(row) => {
            let offsets = l.value_offsets();
            (offsets[row + 1] - offsets[row]) as usize
        }
        _ => 0,
    }
}

/// The `STRUCT(x, n)` column of `_pg_expandarray`: `x` the element at each
/// output row's position, `n` its 1-based subscript within its input row's
/// array; NULL on padded rows.
fn expand_array_column(
    list: Option<&ListArray>,
    positions: &[Option<u32>],
    take_rows: &UInt32Array,
    data_type: &ArrowDataType,
) -> Result<ArrayRef, ExecutionError> {
    let ArrowDataType::Struct(fields) = data_type else {
        return Err(ExecutionError::InvalidOperation(format!(
            "_pg_expandarray: expected a struct output type, got {data_type}"
        )));
    };
    let Some(list) = list else {
        return Ok(new_null_array(data_type, positions.len()));
    };
    let indices = UInt32Array::from(positions.to_vec());
    let x = compute::take(list.values().as_ref(), &indices, None)?;
    let x = if x.data_type() != fields[0].data_type() {
        compute::cast(&x, fields[0].data_type())?
    } else {
        x
    };
    let offsets = list.value_offsets();
    let n: Int32Array = positions
        .iter()
        .zip(take_rows.values())
        .map(|(p, row)| p.map(|p| p as i32 - offsets[*row as usize] + 1))
        .collect();
    let nulls = NullBuffer::from(positions.iter().map(Option::is_some).collect::<Vec<_>>());
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        vec![x, Arc::new(n)],
        Some(nulls),
    )?))
}

/// The output rows of one input batch, made in batches of at most
/// [`OUTPUT_BATCH_ROWS`] rows.
struct Expansion {
    batch: RecordBatch,
    /// The argument of each SRF.
    args: Vec<ArrayRef>,
    /// Where the next output batch starts: an input row, and how many of its
    /// output rows were made.
    row: usize,
    done: usize,
}

impl Expansion {
    fn new(batch: RecordBatch, srfs: &[(SrfKind, PlanExpr)]) -> Result<Self, ExecutionError> {
        let args = srfs
            .iter()
            .map(|(_, e)| expression::evaluate(e, &batch, None))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            batch,
            args,
            row: 0,
            done: 0,
        })
    }

    /// The next output batch, or `None` after the last one. The columns that
    /// `used` marks as unread are NULL.
    fn next(
        &mut self,
        srfs: &[(SrfKind, PlanExpr)],
        used: Option<&[bool]>,
        schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>, ExecutionError> {
        let is_used = |column: usize| used.is_none_or(|used| used[column]);
        let lists: Vec<Option<&ListArray>> = self
            .args
            .iter()
            .map(srf_argument)
            .collect::<Result<_, _>>()?;
        let outer = srfs.iter().any(|(kind, _)| *kind == SrfKind::UnnestOuter);

        // Row `r` of the input repeats once per output row it yields.
        let mut take_rows: Vec<u32> = Vec::new();
        // Per SRF: the element index (unnest) or subscript of each output row.
        let mut positions: Vec<Vec<Option<u32>>> = vec![Vec::new(); srfs.len()];
        let mut lens = vec![0; srfs.len()];
        while self.row < self.batch.num_rows() && take_rows.len() < OUTPUT_BATCH_ROWS {
            let row = self.row;
            for (len, list) in lens.iter_mut().zip(&lists) {
                *len = list_len(*list, row);
            }
            let elements = lens.iter().copied().max().unwrap_or(0);
            let rows = if outer { elements.max(1) } else { elements };
            let room = OUTPUT_BATCH_ROWS - take_rows.len();
            let range = self.done..rows.min(self.done + room);
            take_rows.extend(std::iter::repeat_n(row as u32, range.len()));
            for (i, (kind, _)) in srfs.iter().enumerate() {
                let (len, first) = match kind {
                    SrfKind::Unnest | SrfKind::UnnestOuter | SrfKind::ExpandArray => {
                        let first = lists[i].map_or(0, |list| list.value_offsets()[row] as usize);
                        (lens[i], first)
                    }
                    SrfKind::GenerateSubscripts => (lens[i], 1),
                    SrfKind::Ordinality => (elements, 1),
                };
                positions[i].extend(range.clone().map(|k| (k < len).then(|| (first + k) as u32)));
            }
            if range.end == rows {
                self.row += 1;
                self.done = 0;
            } else {
                self.done = range.end;
            }
        }
        if take_rows.is_empty() {
            return Ok(None);
        }

        let rows = take_rows.len();
        let take_rows = UInt32Array::from(take_rows);
        let input_width = self.batch.num_columns();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        for (index, column) in self.batch.columns().iter().enumerate() {
            columns.push(if is_used(index) {
                compute::take(column.as_ref(), &take_rows, None)?
            } else {
                new_null_array(column.data_type(), rows)
            });
        }
        for (i, (kind, _)) in srfs.iter().enumerate() {
            let data_type = schema.field(input_width + i).data_type();
            if !is_used(input_width + i) {
                columns.push(new_null_array(data_type, rows));
                continue;
            }
            let positions = std::mem::take(&mut positions[i]);
            let column: ArrayRef = match kind {
                SrfKind::Unnest | SrfKind::UnnestOuter => match lists[i] {
                    Some(list) => {
                        compute::take(list.values().as_ref(), &UInt32Array::from(positions), None)?
                    }
                    None => new_null_array(data_type, rows),
                },
                SrfKind::ExpandArray => {
                    expand_array_column(lists[i], &positions, &take_rows, data_type)?
                }
                SrfKind::GenerateSubscripts => Arc::new(
                    positions
                        .iter()
                        .map(|p| p.map(|v| v as i32))
                        .collect::<Int32Array>(),
                ),
                SrfKind::Ordinality => Arc::new(
                    positions
                        .iter()
                        .map(|p| p.map(i64::from))
                        .collect::<Int64Array>(),
                ),
            };
            columns.push(if column.data_type() != data_type {
                compute::cast(&column, data_type)?
            } else {
                column
            });
        }
        Ok(Some(RecordBatch::try_new(schema.clone(), columns)?))
    }
}

struct ProjectSetStream {
    input: SendableRecordBatchStream,
    srfs: Vec<(SrfKind, PlanExpr)>,
    used: Option<Vec<bool>>,
    schema: SchemaRef,
    current: Option<Expansion>,
}

impl Stream for ProjectSetStream {
    type Item = Result<RecordBatch, ArnebError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(current) = &mut this.current {
                match current.next(&this.srfs, this.used.as_deref(), &this.schema) {
                    Ok(Some(batch)) => return Poll::Ready(Some(Ok(batch))),
                    Ok(None) => this.current = None,
                    Err(e) => {
                        this.current = None;
                        return Poll::Ready(Some(Err(e.into())));
                    }
                }
            }
            match ready!(Pin::new(&mut this.input).poll_next(cx)) {
                Some(Ok(batch)) => match Expansion::new(batch, &this.srfs) {
                    Ok(expansion) => this.current = Some(expansion),
                    Err(e) => return Poll::Ready(Some(Err(e.into()))),
                },
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                None => return Poll::Ready(None),
            }
        }
    }
}

impl RecordBatchStream for ProjectSetStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Builder, ListBuilder, StringArray};
    use arrow::datatypes::DataType as ArrowDataType;

    /// The output rows of `batch`, which fit one output batch.
    fn project_set_batch(
        batch: &RecordBatch,
        srfs: &[(SrfKind, PlanExpr)],
        schema: &SchemaRef,
    ) -> Result<RecordBatch, ExecutionError> {
        let mut expansion = Expansion::new(batch.clone(), srfs)?;
        let out = expansion.next(srfs, None, schema)?.unwrap();
        assert!(expansion.next(srfs, None, schema)?.is_none());
        Ok(out)
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    #[test]
    fn zips_pads_and_skips_null_and_empty_arrays() {
        // Rows: ([1,2,3], [10]), (NULL, []), ([], [20,30]).
        let mut a = ListBuilder::new(Int64Builder::new());
        a.values().append_slice(&[1, 2, 3]);
        a.append(true);
        a.append_null();
        a.append(true);
        let mut b = ListBuilder::new(Int64Builder::new());
        b.values().append_value(10);
        b.append(true);
        b.append(true);
        b.values().append_slice(&[20, 30]);
        b.append(true);
        let a = a.finish();
        let b = b.finish();
        let tag = StringArray::from(vec!["x", "y", "z"]);
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("tag", ArrowDataType::Utf8, false),
            Field::new("a", a.data_type().clone(), true),
            Field::new("b", b.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            in_schema.clone(),
            vec![Arc::new(tag), Arc::new(a), Arc::new(b)],
        )
        .unwrap();
        let mut fields: Vec<Field> = in_schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        fields.push(Field::new("u", ArrowDataType::Int64, true));
        fields.push(Field::new("s", ArrowDataType::Int32, true));
        fields.push(Field::new("v", ArrowDataType::Int64, true));
        let out_schema = Arc::new(Schema::new(fields));
        let srfs = vec![
            (SrfKind::Unnest, col(1)),
            (SrfKind::GenerateSubscripts, col(1)),
            (SrfKind::Unnest, col(2)),
        ];
        let out = project_set_batch(&batch, &srfs, &out_schema).unwrap();
        assert_eq!(out.num_rows(), 5);
        let tags = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            tags.iter().collect::<Vec<_>>(),
            [Some("x"), Some("x"), Some("x"), Some("z"), Some("z")]
        );
        let u = out.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            u.iter().collect::<Vec<_>>(),
            [Some(1), Some(2), Some(3), None, None]
        );
        let s = out.column(4).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            s.iter().collect::<Vec<_>>(),
            [Some(1), Some(2), Some(3), None, None]
        );
        let v = out.column(5).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            v.iter().collect::<Vec<_>>(),
            [Some(10), None, None, Some(20), Some(30)]
        );
    }

    #[test]
    fn expand_array_yields_element_and_subscript_structs() {
        // Rows: ([7, 8], [1, 2, 3]), (NULL, NULL); the shorter array pads
        // with a NULL struct.
        let mut a = ListBuilder::new(Int64Builder::new());
        a.values().append_slice(&[0, 0]);
        a.append(true);
        a.values().append_slice(&[7, 8]);
        a.append(true);
        a.append_null();
        // Sliced, so the offsets do not start at 0.
        let a: ArrayRef = Arc::new(a.finish().slice(1, 2));
        let mut b = ListBuilder::new(Int64Builder::new());
        b.values().append_slice(&[1, 2, 3]);
        b.append(true);
        b.append_null();
        let b: ArrayRef = Arc::new(b.finish());
        let in_schema = Arc::new(Schema::new(vec![
            Field::new("a", a.data_type().clone(), true),
            Field::new("b", b.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(in_schema.clone(), vec![a, b]).unwrap();
        let struct_type: ArrowDataType = arneb_common::types::DataType::Struct(vec![
            ("x".to_string(), arneb_common::types::DataType::Int64),
            ("n".to_string(), arneb_common::types::DataType::Int32),
        ])
        .into();
        let out_schema = Arc::new(Schema::new(vec![
            in_schema.field(0).clone(),
            in_schema.field(1).clone(),
            Field::new("e", struct_type, true),
            Field::new("u", ArrowDataType::Int64, true),
        ]));
        let srfs = vec![(SrfKind::ExpandArray, col(0)), (SrfKind::Unnest, col(1))];
        let out = project_set_batch(&batch, &srfs, &out_schema).unwrap();
        assert_eq!(out.num_rows(), 3);
        let e = out
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(
            (0..3).map(|i| e.is_valid(i)).collect::<Vec<_>>(),
            [true, true, false]
        );
        let x = e.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let n = e.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!((x.value(0), n.value(0)), (7, 1));
        assert_eq!((x.value(1), n.value(1)), (8, 2));
        // Read through `(e).x`, the padded row is NULL.
        let fx = crate::expression::get_field(out.column(2), "X").unwrap();
        let fx = fx.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(fx.iter().collect::<Vec<_>>(), [Some(7), Some(8), None]);
    }

    #[test]
    fn sliced_list_arrays_use_their_own_offsets() {
        let mut a = ListBuilder::new(Int64Builder::new());
        a.values().append_slice(&[1, 2]);
        a.append(true);
        a.values().append_slice(&[3, 4, 5]);
        a.append(true);
        let a: ArrayRef = Arc::new(a.finish().slice(1, 1));
        let in_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            a.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(in_schema.clone(), vec![a]).unwrap();
        let out_schema = Arc::new(Schema::new(vec![
            in_schema.field(0).clone(),
            Field::new("u", ArrowDataType::Int64, true),
        ]));
        let out = project_set_batch(&batch, &[(SrfKind::Unnest, col(0))], &out_schema).unwrap();
        let u = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(u.iter().collect::<Vec<_>>(), [Some(3), Some(4), Some(5)]);
    }

    /// `(id, a)` rows, `a` with the given number of elements 0, 1, ...
    fn arrays_of(lengths: &[usize]) -> RecordBatch {
        let mut a = ListBuilder::new(Int64Builder::new());
        for &length in lengths {
            a.append_value((0..length as i64).map(Some));
        }
        let ids = Int64Array::from_iter_values(0..lengths.len() as i64);
        RecordBatch::try_from_iter([
            ("id", Arc::new(ids) as ArrayRef),
            ("a", Arc::new(a.finish()) as ArrayRef),
        ])
        .unwrap()
    }

    fn unnested(batch: &RecordBatch) -> SchemaRef {
        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        fields.push(Field::new("u", ArrowDataType::Int64, true));
        fields.push(Field::new("n", ArrowDataType::Int64, true));
        Arc::new(Schema::new(fields))
    }

    fn values(batch: &RecordBatch, column: usize) -> Vec<Option<i64>> {
        let column = batch.column(column);
        column
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn output_batches_are_bounded_and_unread_columns_are_not_copied() {
        let batch = arrays_of(&[3, 20_000, 0, OUTPUT_BATCH_ROWS, 1]);
        let schema = unnested(&batch);
        let null = PlanExpr::Literal {
            value: arneb_common::types::ScalarValue::Null,
            span: None,
        };
        let srfs = [(SrfKind::Unnest, col(1)), (SrfKind::Ordinality, null)];
        let mut expansion = Expansion::new(batch, &srfs).unwrap();
        let used = [true, false, true, true];
        let (mut ids, mut elements, mut sizes) = (Vec::new(), Vec::new(), Vec::new());
        while let Some(out) = expansion.next(&srfs, Some(&used), &schema).unwrap() {
            sizes.push(out.num_rows());
            assert_eq!(out.column(1).null_count(), out.num_rows());
            ids.extend(values(&out, 0));
            elements.extend(values(&out, 2).into_iter().zip(values(&out, 3)));
        }
        let total = 3 + 20_000 + OUTPUT_BATCH_ROWS + 1;
        assert_eq!(sizes.iter().sum::<usize>(), total);
        assert!(sizes.iter().all(|&n| n <= OUTPUT_BATCH_ROWS), "{sizes:?}");
        assert_eq!(sizes.len(), total.div_ceil(OUTPUT_BATCH_ROWS));
        let expected = [(0, 3), (1, 20_000), (3, OUTPUT_BATCH_ROWS), (4, 1)]
            .into_iter()
            .flat_map(|(id, n)| (0..n as i64).map(move |k| (id, k)));
        let got = ids.into_iter().zip(elements);
        assert!(got.eq(expected.map(|(id, k)| (Some(id), (Some(k), Some(k + 1))))));
    }

    #[test]
    fn an_outer_unnest_keeps_rows_without_elements() {
        let batch = arrays_of(&[0, 2, 0]);
        let schema = unnested(&batch);
        let null = PlanExpr::Literal {
            value: arneb_common::types::ScalarValue::Null,
            span: None,
        };
        let srfs = [(SrfKind::UnnestOuter, col(1)), (SrfKind::Ordinality, null)];
        let out = project_set_batch(&batch, &srfs, &schema).unwrap();
        assert_eq!(values(&out, 0), [Some(0), Some(1), Some(1), Some(2)]);
        assert_eq!(values(&out, 2), [None, Some(0), Some(1), None]);
        assert_eq!(values(&out, 3), [None, Some(1), Some(2), None]);
    }
}
