# Streaming merge microbenchmark

Run from the workspace root:

```sh
cargo run --release -p arneb-execution --example merge_benchmark
```

An optional positional argument sets the total number of rows (default:
5,000,000). For example, use `-- 100000` for a quick smoke run.

The benchmark generates sorted, interleaved Int64 input lanes in memory
before timing. Each input has two columns and batches of at most 8192 rows.
For the multi-key workload the first key has duplicates, with the second key
breaking ties. It compares the previous collect/concatenate/full-sort/take
algorithm (with a final slice for LIMIT) against the public `MergeExec`
with its normal comparator dispatch: native for single-column keys and
row encoding for multiple keys.

The output includes the median of five alternating runs in milliseconds:
legacy total, streaming total, streaming first-batch latency, and total
speedup. The legacy implementation emits one batch, so its first-batch
latency equals its total time and is not reported separately.
Input generation and plan construction are excluded from the timings.
Both implementations are checked for the expected output row count.
The unbounded pool is passed explicitly for this isolated operator benchmark;
production planning should supply the query's memory pool.

## Reference run

Intel Core Ultra 5 225H, Rust 1.96.0, release profile, 5M rows,
median of five alternating runs. These timings use the checked-in synthetic
workload and replace the earlier row-only comparison with normal runtime dispatch.

| Ways | Keys | Limit | Legacy total (ms) | Streaming total (ms) | Streaming first batch (ms) | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | None | 635.80 | 156.00 | 0.67 | 4.08x |
| 32 | 1 | None | 594.59 | 185.78 | 0.68 | 3.20x |
| 8 | 2 | None | 765.64 | 208.11 | 0.94 | 3.68x |
| 8 | 1 | 10,000 | 425.04 | 0.34 | 0.29 | 1238.44x |

The LIMIT comparison assumes the legacy merge still sorts the entire input
before slicing the result. Timings are illustrative and depend on the host.
