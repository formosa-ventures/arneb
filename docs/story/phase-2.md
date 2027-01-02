# Phase 2 — Distributed, Complete, and Faster than Trino

**Goal:** run one query across many machines, support the SQL that real
workloads use, and match Trino's answers — then beat its speed.
**Status:** complete. Phase 2 and Phase 2.5 landed in March 2026; the work to
make every TPC-H query correct and then fast ran from April to October.

## Phase 2 — distribution

Ten changes turned a single-process engine into a cluster.

| Change | What it built |
|---|---|
| async-streaming-execution | Every operator returns an async stream of batches, so execution is pipelined and never materializes a whole intermediate result |
| connector-pushdown | Filters, projections and limits handed to connectors; Parquet row-group pruning on min/max statistics and row-level predicates |
| hash-join-operator | Hash joins for INNER, LEFT, RIGHT and FULL equi-joins, in place of nested loops |
| logical-plan-optimizer | Rule-based rewrites: predicate, projection and limit pushdown, constant folding, filter simplification; table statistics |
| plan-fragmentation | The optimized plan cut into fragments at exchange boundaries |
| query-state-machine | Queries, stages and tasks with explicit states; the `QueryTracker` |
| flight-rpc-layer | Arrow Flight between nodes, output buffers, heartbeats |
| coordinator-worker-split | `--role coordinator` plans and schedules; `arneb worker` executes fragments |
| distributed-operators | Exchanges: split scans, broadcast and hash-partitioned joins, partitioned aggregates |
| tpch-benchmark | The TPC-H harness that measures Arneb against Trino on the same hardware |

## Phase 2.5 — SQL completeness and client compatibility

Eight more changes closed the gap between "runs SQL" and "runs your SQL".

| Change | What it added |
|---|---|
| ansi-expressions | `CASE`, `COALESCE`, `NULLIF`, `CAST`, `BETWEEN`, `IN`, `LIKE`, `IS [NOT] NULL` |
| scalar-functions | String, math, date and regex functions with Trino's semantics — 115 today |
| subquery-support | `IN`, `EXISTS` and scalar subqueries, correlated included |
| advanced-dql | CTEs, `UNION`/`INTERSECT`/`EXCEPT`, window functions, `HAVING`, ordering by aggregates and aliases |
| ddl-dml-connector-delegated | `CREATE TABLE`, CTAS, `INSERT`, `DELETE`, `DROP TABLE` |
| coordinator-web-ui | A dashboard of running queries, the cluster and its workers |
| extended-query-protocol | Parse/Bind/Describe/Execute: prepared statements for JDBC and drivers |
| pg-catalog-metadata | `pg_catalog` and `information_schema` for schema browsers |

## From correct to fast

A distributed engine is only worth running if it returns the right rows. The
TPC-H suite became a correctness gate first: every query compared cell by
cell, as an order-independent multiset, against Trino. Once all 22 matched,
single-node and distributed, the work turned to speed:

- **Multi-core execution** and **exchange backpressure**, so every core works
  and no stage runs ahead of its consumer.
- **A cost-aware planner**: join reordering, build-side selection, and
  broadcast versus partitioned joins chosen from table statistics.
- **Dynamic filters**: the small side of a join publishes its key set to the
  scans on the large side, across fragments, so rows are dropped before they
  are shuffled. This is what turned `q21` — four correlated `EXISTS` /
  `NOT EXISTS` over `lineitem`, the query Arneb used to lose — into a 2×
  win.
- **Memory accounting**: hash tables keyed by typed columns with `ahash`,
  batch-aware aggregation, and every large buffer counted against a pool.

## The result

Both engines as a coordinator plus two workers, in containers with the same
CPU cap, reading the same Snappy Parquet through the same Hive Metastore:

| TPC-H | Arneb vs Trino |
|---|---|
| Correctness | **Cell-identical on all 22**, deterministic run to run |
| SF10, warm | **2.3× faster** (geomean), faster on **all 22** |
| SF10, peak memory | **0.14×** on average, lower on all 22 |
| SF30, cold | **3.5× faster** at **0.22×** the memory, faster on all 22 |
| Idle three-node cluster | **0.07 GB**, against Trino's 1.99 GB of committed heap |

![Arneb vs Trino, TPC-H SF30 cold: latency and peak memory per query](/perf/tpch-sf30-cold-2026-10-18.svg)

Every query, both protocols, and the method are on the
[Performance](/guide/performance) page.

## Try what Phase 2 built

```bash
arneb serve  --config arneb.toml --role coordinator
arneb worker --config worker.toml
psql -h 127.0.0.1 -p 5432 -c "EXPLAIN ANALYZE SELECT ..."
```

- [Distributed Mode](/guide/distributed)
- [SQL Reference](/sql/overview) and [Functions](/sql/functions)
- [Performance](/guide/performance)

Next: [Phase 3 — safe to share, federated, and everywhere](/story/phase-3).
