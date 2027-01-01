# Performance

Arneb is measured against Trino on the 22 TPC-H and the 103 TPC-DS queries,
with both engines run the same way: a coordinator plus two workers in
containers with the same per-node CPU cap, reading the same Snappy Parquet from
the same object store through the same Hive Metastore. Correctness is a separate gate: every query is
compared cell by cell against Trino, and all of them match at the scale factors
below.

| Benchmark | Protocol | Release | Latency (Trino ÷ Arneb, geomean) | Peak memory (Arneb ÷ Trino, mean) | Faster on |
|---|---|---|--:|--:|--:|
| TPC-H SF10 | warm | v0.1.2 | **2.3×** | **0.14×** | 22 / 22 |
| TPC-H SF10 | cold | v0.1.2 | **4.6×** | **0.14×** | 22 / 22 |
| TPC-H SF30 | cold | v0.3.9 | **4.6×** | **0.21×** | 22 / 22 |
| TPC-DS SF30 | cold | v0.3.9 | **6.7×** | **0.14×** | 103 / 103 |

![Arneb vs Trino, TPC-H SF30 cold: latency and peak memory per query](/perf/tpch-sf30-cold-2026-12-31.svg)

Quote the warm SF10 column. A cold run recreates the cluster, so Trino's figure
includes the JVM re-JITting its code, a start-up cost Arneb does not have:
warming is worth a median 56% to Trino and 9% to Arneb at SF10.

## SF10

Measured 2026-10-14 on one host (10 CPUs, 15.66 GiB of container-runtime
memory) from the code released as v0.1.2. `lineitem` is 59,986,052 rows.
Latency is in milliseconds and peak memory in MB; memory is the largest
simultaneous resident set summed across all three nodes, from the warm run.

| Query | | cold arneb | cold Trino | cold | warm arneb | warm Trino | **warm** | mem arneb | mem Trino | **mem** |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| `q01` | Pricing Summary | 2,068 | 6,309 | 3.1× | 1,852 | 2,678 | **1.4×** | 357 | 6,089 | **0.06×** |
| `q02` | Minimum Cost Supplier | 638 | 5,749 | 9.0× | 492 | 2,017 | **4.1×** | 346 | 3,812 | **0.09×** |
| `q03` | Shipping Priority | 2,338 | 8,276 | 3.5× | 2,147 | 4,001 | **1.9×** | 1,905 | 6,126 | **0.31×** |
| `q04` | Order Priority Checking | 1,425 | 7,014 | 4.9× | 1,264 | 3,157 | **2.5×** | 669 | 6,607 | **0.10×** |
| `q05` | Local Supplier Volume | 2,363 | 7,983 | 3.4× | 1,997 | 3,829 | **1.9×** | 1,115 | 5,761 | **0.19×** |
| `q06` | Forecasting Revenue | 765 | 4,595 | 6.0× | 698 | 1,890 | **2.7×** | 321 | 4,525 | **0.07×** |
| `q07` | Volume Shipping | 2,041 | 8,052 | 3.9× | 1,889 | 4,574 | **2.4×** | 1,202 | 7,590 | **0.16×** |
| `q08` | National Market Share | 2,930 | 9,285 | 3.2× | 2,759 | 5,212 | **1.9×** | 1,585 | 7,101 | **0.22×** |
| `q09` | Product Type Profit | 4,909 | 11,184 | 2.3× | 4,625 | 6,193 | **1.3×** | 1,732 | 8,489 | **0.20×** |
| `q10` | Returned Item Reporting | 2,180 | 10,307 | 4.7× | 2,188 | 4,477 | **2.0×** | 939 | 5,976 | **0.16×** |
| `q11` | Important Stock ID | 762 | 5,355 | 7.0× | 694 | 2,192 | **3.2×** | 265 | 3,349 | **0.08×** |
| `q12` | Shipping Modes | 1,202 | 6,311 | 5.3× | 1,078 | 2,575 | **2.4×** | 436 | 5,504 | **0.08×** |
| `q13` | Customer Distribution | 1,657 | 7,418 | 4.5× | 1,454 | 4,020 | **2.8×** | 447 | 5,668 | **0.08×** |
| `q14` | Promotion Effect | 1,463 | 6,909 | 4.7× | 1,201 | 3,008 | **2.5×** | 924 | 5,034 | **0.18×** |
| `q15` | Top Supplier | 1,145 | 6,846 | 6.0× | 1,033 | 3,351 | **3.2×** | 403 | 6,680 | **0.06×** |
| `q16` | Parts/Supplier Relationship | 1,056 | 7,220 | 6.8× | 988 | 2,283 | **2.3×** | 534 | 4,088 | **0.13×** |
| `q17` | Small-Quantity-Order Revenue | 3,042 | 10,746 | 3.5× | 2,969 | 5,559 | **1.9×** | 1,377 | 8,746 | **0.16×** |
| `q18` | Large Volume Customer | 4,174 | 10,818 | 2.6× | 4,094 | 6,070 | **1.5×** | 2,221 | 10,889 | **0.20×** |
| `q19` | Discounted Revenue | 1,587 | 7,577 | 4.8× | 1,339 | 3,209 | **2.4×** | 671 | 5,302 | **0.13×** |
| `q20` | Potential Part Promotion | 1,384 | 8,651 | 6.2× | 1,254 | 3,738 | **3.0×** | 806 | 5,532 | **0.15×** |
| `q21` | Suppliers Who Kept Orders Waiting | 3,255 | 15,275 | 4.7× | 3,413 | 6,976 | **2.0×** | 1,067 | 7,624 | **0.14×** |
| `q22` | Global Sales Opportunity | 878 | 5,558 | 6.3× | 803 | 2,186 | **2.7×** | 320 | 4,638 | **0.07×** |
| | **aggregate** | | | **4.6×** | | | **2.3×** | | | **0.14×** |

Latency aggregates are geometric means; the memory aggregate is an arithmetic
mean.

### Memory, in absolute terms

The five largest gaps at SF10:

| Query | Arneb | Trino | Saved |
|---|--:|--:|--:|
| `q18` Large Volume Customer | 2.2 GB | 10.6 GB | **8.5 GB** |
| `q17` Small-Quantity-Order Revenue | 1.3 GB | 8.5 GB | **7.2 GB** |
| `q09` Product Type Profit | 1.7 GB | 8.3 GB | **6.6 GB** |
| `q21` Suppliers Who Kept Orders Waiting | 1.0 GB | 7.4 GB | **6.4 GB** |
| `q07` Volume Shipping | 1.2 GB | 7.4 GB | **6.2 GB** |

At idle, before any query, Trino's three-node cluster holds 1.99 GB of
committed heap (1.84–2.15 GB across 44 restarts); Arneb's holds 0.07 GB.

## SF30, cold

Measured 2026-12-31 on a separate benchmark host with the released v0.3.9 and
Trino 484, cold protocol only, one run per query, 2 CPUs per node. Latency is
in seconds; memory is the simultaneous cluster peak in GB (KiB ÷ 10⁶). The
result of each timed run was compared with Trino's cell by cell: all 22 match.
Numbers from this host are not comparable with the SF10 table.

| Query | | Arneb (s) | Trino (s) | Latency | Arneb (GB) | Trino (GB) | Memory |
|---|---|--:|--:|--:|--:|--:|--:|
| `q01` | Pricing Summary | 14.1 | 47.2 | 3.4× | 0.47 | 5.80 | 0.08× |
| `q02` | Minimum Cost Supplier | 4.3 | 44.0 | 10.1× | 0.89 | 4.52 | 0.20× |
| `q03` | Shipping Priority | 21.5 | 64.8 | 3.0× | 1.99 | 8.27 | 0.24× |
| `q04` | Order Priority Checking | 11.3 | 63.1 | 5.6× | 0.96 | 9.92 | 0.10× |
| `q05` | Local Supplier Volume | 18.5 | 81.1 | 4.4× | 1.56 | 7.67 | 0.20× |
| `q06` | Forecasting Revenue | 5.9 | 31.3 | 5.3× | 0.40 | 5.21 | 0.08× |
| `q07` | Volume Shipping | 22.7 | 73.6 | 3.2× | 1.41 | 7.33 | 0.19× |
| `q08` | National Market Share | 16.7 | 91.1 | 5.5× | 0.99 | 8.45 | 0.12× |
| `q09` | Product Type Profit | 43.6 | 115.8 | 2.7× | 1.97 | 13.27 | 0.15× |
| `q10` | Returned Item Reporting | 16.5 | 97.4 | 5.9× | 2.69 | 6.42 | 0.42× |
| `q11` | Important Stock ID | 5.8 | 34.0 | 5.9× | 0.75 | 3.97 | 0.19× |
| `q12` | Shipping Modes | 12.4 | 51.3 | 4.2× | 1.82 | 7.24 | 0.25× |
| `q13` | Customer Distribution | 10.9 | 57.2 | 5.2× | 1.13 | 8.66 | 0.13× |
| `q14` | Promotion Effect | 10.0 | 43.5 | 4.4× | 1.67 | 6.74 | 0.25× |
| `q15` | Top Supplier | 9.9 | 68.6 | 6.9× | 0.55 | 8.97 | 0.06× |
| `q16` | Parts/Supplier Relationship | 6.6 | 58.1 | 8.8× | 1.99 | 4.76 | 0.42× |
| `q17` | Small-Quantity-Order Revenue | 25.8 | 102.8 | 4.0× | 1.66 | 9.69 | 0.17× |
| `q18` | Large Volume Customer | 39.3 | 95.4 | 2.4× | 4.60 | 13.01 | 0.35× |
| `q19` | Discounted Revenue | 10.2 | 54.0 | 5.3× | 0.84 | 7.53 | 0.11× |
| `q20` | Potential Part Promotion | 12.3 | 69.4 | 5.7× | 1.36 | 8.27 | 0.16× |
| `q21` | Suppliers Who Kept Orders Waiting | 67.3 | 153.4 | 2.3× | 5.31 | 9.90 | 0.54× |
| `q22` | Global Sales Opportunity | 6.6 | 36.2 | 5.5× | 0.73 | 6.41 | 0.11× |
| | **aggregate** | | | **4.6×** | | | **0.21×** |

Earlier releases got 4.3× and 0.20× (v0.3.6, 2026-12-26), and 3.5× and 0.22×
(v0.1.3, 2026-10-18).

The chart is drawn from
[the run's data](/perf/tpch-sf30-cold-2026-12-31.csv) by
[`benchmarks/tpch/scripts/plot_comparison.py`](https://github.com/formosa-ventures/arneb/blob/main/benchmarks/tpch/scripts/plot_comparison.py),
which reads any `run_memory_bench` CSV:

```bash
python3 benchmarks/tpch/scripts/plot_comparison.py \
    benchmarks/tpch/results/memory_total_<stamp>.csv --mode cold \
    -o chart.svg --title "Arneb vs Trino — TPC-H SF30, cold"
```

## What changed in v0.1.3

v0.1.3 is about running Arneb safely next to other workloads, not about speed:

- **Security**: TLS on pgwire and on the Trino listener (HTTPS), password
  authentication on both against the same users, and a shared secret plus TLS
  on the coordinator–worker Flight RPC. See
  [Authentication](/guide/configuration#authentication),
  [TLS](/guide/configuration#tls) and
  [Securing the Cluster](/guide/distributed#securing-the-cluster).
- **Admission control**: a cap on running queries with a queue behind it, a
  per-query memory limit on every node, `statement_timeout`, and cancellation
  that reaches the workers. See
  [Admission Control](/guide/configuration#admission-control).
- **Memory accounting**: Parquet scans now count their decode buffers in the
  memory pool, so the per-query limit and a join's spill decision see the real
  usage. In the v0.1.3 run, no join spilled earlier because of it; arneb's
  median peak was 0.97× that of the run before the change.
- **Exchange resilience**: a worker-to-worker broadcast read that breaks on the
  transport (for example an h2 `BrokenPipe` under many concurrent queries) is
  reopened and resumed from the first row not yet delivered, instead of failing
  the query.

## What changed in v0.1.2

The largest wins in this release came from the semi and anti joins
(`EXISTS`, `NOT EXISTS`, `IN` subqueries):

- **Hash-partitioned semi/anti joins.** Both sides are partitioned on the join
  key across the workers, instead of one worker receiving the whole build and
  probe side. At SF10 warm this took q21 −21%, q04 −22% and q22 −20%.
- **Probe-side key-set filters.** When the build side of a partitioned
  semi/anti join is large (estimated ≥ 20M rows and ≥ 4× the probe side), each
  join task reads the small side first and publishes its keys, as a Bloom filter
  above 20K keys, to the scans on the big side, which drop non-matching rows
  before the shuffle. q21 went from losing to Trino (0.8×) to 2.0× at SF10 warm,
  and q22's SF30 peak memory fell from about 1.75 GB to 0.52 GB. The filter is
  not attached when the small side itself scans more than 100M rows, since the
  big side would mostly be read before the keys arrived; that is the case for
  q21 at SF30.
- **q18** builds the smaller join side and runs its `IN`-subquery final
  aggregate in parallel across workers.
- **Decorrelated aggregates** under a semi join are pre-filtered by the outer
  key set.

Every one of these is on by default, with an `ARNEB_*` variable to switch it
off for A/B comparisons; see
[Query Engine Levers](/guide/configuration#query-engine-levers).

## TPC-DS

Arneb runs all 103 TPC-DS query files (Trino 484's form of the 99 queries,
with the `a`/`b` variants) as written, and every result is identical to
Trino's cell by cell at SF1 and SF30. The queries are in
[`benchmarks/tpcds/queries`](https://github.com/formosa-ventures/arneb/tree/main/benchmarks/tpcds/queries)
and the Hive config is `benchmarks/tpcds/tpcds-hive.toml`.

### SF30, cold

Measured 2026-12-31 in the same session as the TPC-H SF30 table above: v0.3.9
against Trino 484, one cold run per query.

| | Arneb | Trino | |
|---|--:|--:|--:|
| Latency, geomean of the 103 ratios | | | **6.7× faster** |
| Time for all 103 queries | 1,379 s | 6,688 s | **4.9× faster** |
| Peak memory, mean of the 103 ratios | | | **0.14×** |

Arneb is faster and uses less memory on all 103 queries, and at least twice as
fast on 102 of them. Trino's JVM start-up cost weighs most on the short queries
and so on the geomean; the total time depends on it less.

The ten queries that take Trino longest (seconds and GB):

| Query | Arneb (s) | Trino (s) | Latency | Arneb (GB) | Trino (GB) | Memory |
|---|--:|--:|--:|--:|--:|--:|
| `q14a` | 36.2 | 244.8 | 6.8× | 1.03 | 7.28 | 0.14× |
| `q23b` | 67.5 | 241.2 | 3.6× | 3.78 | 12.41 | 0.30× |
| `q23a` | 64.7 | 234.5 | 3.6× | 3.75 | 12.71 | 0.29× |
| `q67` | 78.1 | 184.3 | 2.4× | 4.15 | 11.70 | 0.35× |
| `q14b` | 32.9 | 180.0 | 5.5× | 0.81 | 6.86 | 0.12× |
| `q64` | 46.9 | 179.1 | 3.8× | 1.84 | 10.57 | 0.17× |
| `q04` | 67.3 | 174.8 | 2.6× | 3.68 | 11.59 | 0.32× |
| `q47` | 18.0 | 170.6 | 9.5× | 0.60 | 7.34 | 0.08× |
| `q78` | 55.7 | 148.7 | 2.7× | 4.24 | 10.97 | 0.39× |
| `q75` | 38.3 | 130.4 | 3.4× | 5.20 | 10.04 | 0.52× |

The smallest leads are `q72` (1.8×), `q24b` (2.2×) and `q24a` (2.2×) in latency,
and `q75` (0.52×), `q78` (0.39×) and `q67` (0.35×) in memory. [The run's data](/perf/tpcds-sf30-cold-2026-12-31.csv) has every query.

### Check it

Compare the results with a running Trino:

```bash
scripts/trino-diff.sh --suite tpcds
```

It diffs every query with a float tolerance, tells NULL from an empty string,
and classifies each failure (parse, plan, exec, memory, timeout, crash,
trino-err). `--suite tpch` does the same for the 22 TPC-H queries.

## Method

The numbers on this page rest on these choices. They are the parts
that decide whether a comparison is fair, so they are stated rather than left in
the scripts.

- **Identical isolation.** Both engines run as a coordinator plus two workers in
  containers with the same per-node CPU cap, reading the same Parquet from the
  same object store through the same metastore. Neither engine runs natively
  against a containerized rival.
- **Engine rotation.** Only the engine being measured is resident; the other is
  stopped, not idle. Otherwise Trino's committed JVM heap counts against arneb's
  memory reading, and arneb's footprint against Trino's.
- **A clean baseline per query.** The cluster is recreated before each
  measurement, so it starts from its own baseline rather than its
  predecessor's high-water mark. A cold measurement also restarts the object
  store and drops the container VM's page cache, so neither engine reads
  bytes the other — or its own previous run — left cached.
- **Memory is simultaneous, not a sum of lifetime peaks.** Peak is sampled
  during the query as the maximum of the summed cgroup RSS across all three
  nodes — a footprint that actually existed at one instant. Summing each node's
  lifetime peak would report a cluster total that never simultaneously existed.
- **Correctness is a separate gate.** At SF10 each query runs twice and is
  compared run-to-run and against Trino as an order-independent,
  float-tolerant multiset at 6 significant figures
  (`benchmarks/tpch/scripts/blast_radius_oracle.py`, 22/22 clean). At SF30 the
  result of the timed run itself is compared with Trino's. Row-count
  agreement is not this guarantee — a query can return the right number of wrong
  rows, which is the failure this gate exists to catch.
- **A scenario declares its host floors.** `--scenario=sf10` requires 15 GiB of
  container-runtime memory, 6 CPUs and 40 GB free disk, and refuses the run
  before starting anything if the host cannot meet them. The scale factor
  travels with the measurement into the result document and the report header,
  so a number cannot be read without the scale it was measured at.

## Limits

- One host and one run per protocol per query for each table. Repeated SF10
  runs put run-to-run noise at a median of 4–6% per query (worst 29%), so
  single-query differences under about 30% are not results.
- `q18`'s peak memory at SF10 varied between 2.0 and 4.7 GB across the runs
  above (one worker peaked at about twice the other); it has not recurred since
  the dataset was re-seeded, and the seed now writes a fixed layout
  ([#126](https://github.com/formosa-ventures/arneb/issues/126)).
- SF30 has not been measured warm.
- `q11` numbers measured at SF10 before 2026-10-13 timed an empty result: the
  query hard-coded the SF1 threshold fraction, so above SF1 both engines
  filtered out every row. It now scales with SF; see
  [`benchmarks/tpch/README.md`](https://github.com/formosa-ventures/arneb/blob/main/benchmarks/tpch/README.md#q11).

## Reproduce it

```bash
git clone https://github.com/formosa-ventures/arneb.git && cd arneb

docker compose -f docker-compose.yml \
               -f docker/arneb-bench/docker-compose.bench.yml build

./benchmarks/tpch/scripts/run_benchmark.sh --scenario=sf10 --mode=both
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --runs 2
```

The method is described [above](#method), and the full harness guide is in
[`benchmarks/tpch/README.md`](https://github.com/formosa-ventures/arneb/blob/main/benchmarks/tpch/README.md).
