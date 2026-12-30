//! Row equality in DISTINCT (UNION), INTERSECT and EXCEPT.
//!
//! These operators treat two rows as the same row only when every column
//! is equal, with NULL equal to NULL (SQL's IS NOT DISTINCT FROM). A NULL
//! is never equal to a non-NULL value, an empty string included.

use super::*;
use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field};

use arneb_common::types::DataType;

/// A leaf that returns fixed batches.
#[derive(Debug)]
struct Rows {
    schema: Vec<ColumnInfo>,
    batches: Vec<RecordBatch>,
}

#[async_trait]
impl ExecutionPlan for Rows {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.schema.clone()
    }

    async fn execute(
        &self,
        _partition: usize,
    ) -> Result<SendableRecordBatchStream, ExecutionError> {
        Ok(stream_from_batches(
            build_schema(&self.schema),
            self.batches.clone(),
        ))
    }

    fn display_name(&self) -> &str {
        "Rows"
    }
}

fn text_schema() -> Vec<ColumnInfo> {
    vec![ColumnInfo {
        name: "x".to_string(),
        data_type: DataType::Utf8,
        nullable: true,
    }]
}

fn text_batch(vals: &[Option<&str>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "x",
        ArrowDataType::Utf8,
        true,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vals.to_vec()))]).unwrap()
}

/// One leaf of nullable text, each inner slice one batch.
fn texts(batches: &[&[Option<&str>]]) -> Arc<dyn ExecutionPlan> {
    Arc::new(Rows {
        schema: text_schema(),
        batches: batches.iter().map(|b| text_batch(b)).collect(),
    })
}

fn pair_schema() -> Vec<ColumnInfo> {
    vec![
        ColumnInfo {
            name: "s".to_string(),
            data_type: DataType::Utf8,
            nullable: true,
        },
        ColumnInfo {
            name: "n".to_string(),
            data_type: DataType::Int64,
            nullable: true,
        },
    ]
}

/// One leaf of (text, bigint) rows in a single batch.
fn pairs(rows: &[(Option<&str>, Option<i64>)]) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", ArrowDataType::Utf8, true),
        Field::new("n", ArrowDataType::Int64, true),
    ]));
    let s: Vec<Option<&str>> = rows.iter().map(|r| r.0).collect();
    let n: Vec<Option<i64>> = rows.iter().map(|r| r.1).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(s)),
            Arc::new(Int64Array::from(n)),
        ],
    )
    .unwrap();
    Arc::new(Rows {
        schema: pair_schema(),
        batches: vec![batch],
    })
}

async fn run(plan: &dyn ExecutionPlan) -> Vec<RecordBatch> {
    collect_stream(plan.execute(0).await.unwrap())
        .await
        .unwrap()
}

/// The text column of every output row, sorted (NULL first).
async fn text_rows(plan: &dyn ExecutionPlan) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for batch in run(plan).await {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..col.len() {
            out.push(col.is_valid(i).then(|| col.value(i).to_string()));
        }
    }
    out.sort();
    out
}

/// Every output row as (text, bigint), sorted (NULL first).
async fn pair_rows(plan: &dyn ExecutionPlan) -> Vec<(Option<String>, Option<i64>)> {
    let mut out = Vec::new();
    for batch in run(plan).await {
        let s = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let n = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            out.push((
                s.is_valid(i).then(|| s.value(i).to_string()),
                n.is_valid(i).then(|| n.value(i)),
            ));
        }
    }
    out.sort();
    out
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

#[tokio::test]
async fn intersect_does_not_match_null_with_an_empty_string() {
    let plan = IntersectExec::new(texts(&[&[None]]), texts(&[&[Some("")]]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, Vec::<Option<String>>::new());

    let plan = IntersectExec::new(texts(&[&[Some("")]]), texts(&[&[None]]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, Vec::<Option<String>>::new());
}

#[tokio::test]
async fn except_keeps_null_when_the_other_side_has_an_empty_string() {
    let plan = ExceptExec::new(texts(&[&[None]]), texts(&[&[Some("")]]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, vec![None]);

    let plan = ExceptExec::new(texts(&[&[Some("")]]), texts(&[&[None]]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, vec![some("")]);
}

#[tokio::test]
async fn distinct_keeps_null_and_the_empty_string_apart() {
    // UNION (without ALL) runs DistinctExec over the concatenated inputs.
    let plan = DistinctExec::new(
        texts(&[&[None, Some("")], &[Some(""), None]]),
        unbounded_pool(),
    );
    assert_eq!(text_rows(&plan).await, vec![None, some("")]);
}

#[tokio::test]
async fn null_matches_null_and_duplicates_collapse_across_batches() {
    let left = texts(&[&[None, Some("a"), Some("b")], &[None, Some("a"), Some("c")]]);
    let right = texts(&[&[Some("a")], &[None, Some("a"), Some("z")]]);
    let plan = IntersectExec::new(left, right, unbounded_pool());
    assert_eq!(text_rows(&plan).await, vec![None, some("a")]);

    let left = texts(&[&[None, Some("a"), Some("b")], &[None, Some("b"), Some("c")]]);
    let right = texts(&[&[Some("a")], &[None]]);
    let plan = ExceptExec::new(left, right, unbounded_pool());
    assert_eq!(text_rows(&plan).await, vec![some("b"), some("c")]);

    let plan = DistinctExec::new(
        texts(&[&[None, Some("a")], &[None, Some("a"), Some("b")]]),
        unbounded_pool(),
    );
    assert_eq!(text_rows(&plan).await, vec![None, some("a"), some("b")]);
}

#[tokio::test]
async fn an_empty_side_gives_nothing_to_intersect_and_nothing_to_remove() {
    let plan = IntersectExec::new(texts(&[&[Some("a"), None]]), texts(&[]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, Vec::<Option<String>>::new());

    let plan = IntersectExec::new(texts(&[]), texts(&[&[Some("a"), None]]), unbounded_pool());
    assert_eq!(text_rows(&plan).await, Vec::<Option<String>>::new());

    let plan = ExceptExec::new(
        texts(&[&[Some("a"), None, Some("a")]]),
        texts(&[]),
        unbounded_pool(),
    );
    assert_eq!(text_rows(&plan).await, vec![None, some("a")]);
}

#[tokio::test]
async fn rows_compare_column_by_column() {
    // A NULL in one column must not stand in for an empty string or for a
    // value of the next column.
    let left = pairs(&[
        (None, Some(1)),
        (Some(""), Some(1)),
        (Some("1"), None),
        (Some("a"), Some(2)),
    ]);
    let right = pairs(&[(Some(""), Some(1)), (Some("1"), None), (Some("a"), None)]);
    let plan = IntersectExec::new(left, right, unbounded_pool());
    assert_eq!(
        pair_rows(&plan).await,
        vec![(some(""), Some(1)), (some("1"), None)]
    );

    let left = pairs(&[
        (None, Some(1)),
        (Some(""), Some(1)),
        (Some("1"), None),
        (Some("a"), Some(2)),
    ]);
    let right = pairs(&[(Some(""), Some(1)), (Some("1"), None), (Some("a"), None)]);
    let plan = ExceptExec::new(left, right, unbounded_pool());
    assert_eq!(
        pair_rows(&plan).await,
        vec![(None, Some(1)), (some("a"), Some(2))]
    );
}

/// Timing check, not part of the suite: q14a at SF30 intersects about 27M
/// and 23M (brand, class, category) rows. Run with
/// `cargo test --release -p arneb-execution --lib intersect_of_millions -- --ignored --nocapture`.
#[tokio::test]
#[ignore]
async fn intersect_of_millions_of_rows_with_few_distinct_values() {
    use arrow::array::Int32Array;
    let schema = vec![
        ColumnInfo {
            name: "brand".to_string(),
            data_type: DataType::Int32,
            nullable: true,
        },
        ColumnInfo {
            name: "class".to_string(),
            data_type: DataType::Int32,
            nullable: true,
        },
        ColumnInfo {
            name: "category".to_string(),
            data_type: DataType::Int32,
            nullable: true,
        },
    ];
    let side = |rows: usize, offset: i32| -> Arc<dyn ExecutionPlan> {
        let arrow_schema = build_schema(&schema);
        let batches = (0..rows / 8192)
            .map(|b| {
                let v: Vec<i32> = (0..8192).map(|i| ((b * 8192 + i) % 1000) as i32).collect();
                RecordBatch::try_new(
                    arrow_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from_iter_values(v.iter().map(|x| x + offset))),
                        Arc::new(Int32Array::from_iter_values(
                            v.iter().map(|x| (x + offset) % 16),
                        )),
                        Arc::new(Int32Array::from_iter_values(
                            v.iter().map(|x| (x + offset) % 10),
                        )),
                    ],
                )
                .unwrap()
            })
            .collect();
        Arc::new(Rows {
            schema: schema.clone(),
            batches,
        })
    };
    let plan = IntersectExec::new(
        side(8 * 1024 * 1024, 0),
        side(8 * 1024 * 1024, 500),
        unbounded_pool(),
    );
    let started = std::time::Instant::now();
    let rows: usize = run(&plan).await.iter().map(|b| b.num_rows()).sum();
    let elapsed = started.elapsed();
    println!("intersect of 2 x 8M rows: {rows} rows in {elapsed:?}");
    assert_eq!(rows, 500);
}

/// Float rows compare as `GROUP BY` and `DISTINCT` keys do elsewhere in
/// arneb: `0.0` and `-0.0` are one row, and NaNs with different bits stay two.
/// The latter pins the current behaviour; canonicalizing NaN would belong in
/// `arneb_common::float_zero`.
#[tokio::test]
async fn float_rows_compare_by_bits_except_for_zero() {
    use arrow::array::Float64Array;

    let schema = vec![ColumnInfo {
        name: "f".to_string(),
        data_type: DataType::Float64,
        nullable: true,
    }];
    let arrow_schema = build_schema(&schema);
    let batch = |vals: &[f64]| {
        RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Float64Array::from(vals.to_vec()))],
        )
        .unwrap()
    };
    let plan = DistinctExec::new(
        Arc::new(Rows {
            schema: schema.clone(),
            batches: vec![
                batch(&[f64::NAN, -f64::NAN, 0.0, -0.0, 1.0]),
                batch(&[f64::NAN, -f64::NAN, 0.0, -0.0, 1.0]),
            ],
        }),
        unbounded_pool(),
    );

    let mut bits = Vec::new();
    for out in run(&plan).await {
        let col = out
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        bits.extend(col.values().iter().map(|v| v.to_bits()));
    }
    bits.sort();
    // `-0.0` is `0.0`; the first of the two stays.
    let mut expected: Vec<u64> = [f64::NAN, -f64::NAN, 0.0, 1.0]
        .iter()
        .map(|v| v.to_bits())
        .collect();
    expected.sort();
    assert_eq!(bits, expected);
}
