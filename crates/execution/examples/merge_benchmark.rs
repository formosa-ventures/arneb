//! Reproducible comparison with the pre-streaming collect-and-sort merge.
use std::sync::Arc;
use std::time::{Duration, Instant};

use arneb_common::error::ExecutionError;
use arneb_common::memory_pool::UnboundedMemoryPool;
use arneb_common::stream::{collect_stream, stream_from_batches, SendableRecordBatchStream};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_execution::merge::{MergeConfig, MergeExec};
use arneb_execution::{column_info_to_arrow_schema, ExecutionPlan};
use arneb_planner::{PlanExpr, SortExpr};
use arrow::array::{Int64Array, RecordBatch};
use arrow::compute::{
    concat_batches, lexsort_to_indices, take_record_batch, SortColumn, SortOptions,
};
use async_trait::async_trait;
use futures::StreamExt;

#[derive(Debug)]
struct Input {
    columns: Vec<ColumnInfo>,
    batches: Vec<RecordBatch>,
}

#[async_trait]
impl ExecutionPlan for Input {
    fn schema(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }

    async fn execute(&self, _: usize) -> Result<SendableRecordBatchStream, ExecutionError> {
        Ok(stream_from_batches(
            column_info_to_arrow_schema(&self.columns),
            self.batches.clone(),
        ))
    }

    fn display_name(&self) -> &str {
        "BenchmarkInput"
    }
}

fn inputs(rows: usize, ways: usize, multi_key: bool) -> Vec<Arc<dyn ExecutionPlan>> {
    let columns: Vec<_> = ["key", "id"]
        .into_iter()
        .map(|name| ColumnInfo {
            name: name.into(),
            data_type: DataType::Int64,
            nullable: false,
        })
        .collect();
    let schema = column_info_to_arrow_schema(&columns);
    (0..ways)
        .map(|lane| {
            let ids: Vec<_> = (lane..rows).step_by(ways).map(|i| i as i64).collect();
            let batches = ids
                .chunks(8192)
                .map(|ids| {
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(Int64Array::from_iter_values(ids.iter().map(|id| {
                                if multi_key {
                                    id / 16
                                } else {
                                    *id
                                }
                            }))),
                            Arc::new(Int64Array::from(ids.to_vec())),
                        ],
                    )
                    .unwrap()
                })
                .collect();
            Arc::new(Input {
                columns: columns.clone(),
                batches,
            }) as Arc<dyn ExecutionPlan>
        })
        .collect()
}

// Same collect/concat/full sort/take algorithm as the old MergeExec,
// followed by a limit slice when needed.
async fn legacy(
    inputs: &[Arc<dyn ExecutionPlan>],
    keys: usize,
    limit: Option<usize>,
) -> RecordBatch {
    let mut batches = Vec::new();
    for input in inputs {
        batches.extend(
            collect_stream(input.execute(0).await.unwrap())
                .await
                .unwrap(),
        );
    }
    let combined = concat_batches(&batches[0].schema(), &batches).unwrap();
    let columns: Vec<_> = (0..keys)
        .map(|key| SortColumn {
            values: combined.column(key).clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: false,
            }),
        })
        .collect();
    let indices = lexsort_to_indices(&columns, None).unwrap();
    let sorted = take_record_batch(&combined, &indices).unwrap();
    sorted.slice(0, limit.unwrap_or(sorted.num_rows()).min(sorted.num_rows()))
}

async fn streaming(exec: &MergeExec, expected: usize) -> (Duration, Duration) {
    let start = Instant::now();
    let mut stream = exec.execute(0).await.unwrap();
    let first = stream.next().await.unwrap().unwrap();
    let latency = start.elapsed();
    let mut rows = first.num_rows();
    std::hint::black_box(first);
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        rows += batch.num_rows();
        std::hint::black_box(batch);
    }
    assert_eq!(rows, expected);
    (start.elapsed(), latency)
}

fn median(mut values: Vec<Duration>) -> f64 {
    values.sort_unstable();
    values[values.len() / 2].as_secs_f64() * 1000.0
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let rows = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(5_000_000);
    assert!(rows > 0);
    println!("rows={rows}, 8192-row batches, median of five alternating runs (ms)");
    println!("ways keys limit legacy_total stream_total stream_first speedup");
    for (ways, keys, limit) in [
        (8, 1, None),
        (32, 1, None),
        (8, 2, None),
        (8, 1, Some(10_000)),
    ] {
        let inputs = inputs(rows, ways, keys == 2);
        let columns = inputs[0].schema();
        let order_by = (0..keys)
            .map(|index| SortExpr {
                expr: PlanExpr::Column {
                    index,
                    name: columns[index].name.clone(),
                    span: None,
                },
                asc: true,
                nulls_first: false,
            })
            .collect();
        let exec = MergeExec::new(
            inputs.clone(),
            order_by,
            columns,
            MergeConfig {
                limit,
                ..Default::default()
            },
            Arc::new(UnboundedMemoryPool::new()),
        );
        let expected = rows.min(limit.unwrap_or(rows));
        let mut legacy_times = Vec::new();
        let mut stream_times = Vec::new();
        let mut first_times = Vec::new();
        for run in 0..5 {
            for old in [run % 2 == 0, run % 2 != 0] {
                if old {
                    let start = Instant::now();
                    let batch = legacy(&inputs, keys, limit).await;
                    legacy_times.push(start.elapsed());
                    assert_eq!(batch.num_rows(), expected);
                    std::hint::black_box(batch);
                } else {
                    let (total, first) = streaming(&exec, expected).await;
                    stream_times.push(total);
                    first_times.push(first);
                }
            }
        }
        let old = median(legacy_times);
        let new = median(stream_times);
        println!(
            "{ways:4} {keys:4} {limit:?} {old:.2} {new:.2} {:.2} {:.2}x",
            median(first_times),
            old / new
        );
    }
}
