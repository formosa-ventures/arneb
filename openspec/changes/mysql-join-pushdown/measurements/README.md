# mysql-join-pushdown — measurements (2026-12-06)

Same setup as `openspec/changes/mysql-agg-topn-pushdown/measurements`: mixed
TPC-H at **SF1**, dimensions in MySQL 8.4.13 (`mysql.tpch_mixed`,
`utf8mb4_0900_bin`; `tpch_mixed_ci`, a `utf8mb4_0900_ai_ci` copy), facts in
Hive on RustFS, reference Trino 484 with a `mysql` catalog over the same
server. Arneb is the host release build of this branch with
`aggregation_pushdown_enabled`, `topn_pushdown_enabled` and
`join_pushdown_enabled` all set to `true` explicitly. **Tier 2** (local); no
performance claim.

## Correctness gate — 22/22 in every mode

`blast_radius_oracle.py --layout mixed-mysql --arneb-host-run --runs 2`:

| Mode | Collation | Result | Log |
|---|---|---|---|
| Standalone | `utf8mb4_0900_bin` | **22/22 🟢** | [gate-sf1.txt](gate-sf1.txt) |
| Standalone | `utf8mb4_0900_ai_ci` copy | **22/22 🟢** | [gate-sf1-ci.txt](gate-sf1-ci.txt) |
| Distributed (coordinator + 2 workers) | `utf8mb4_0900_bin` | **22/22 🟢** | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

The case-insensitive run used a copy of `benchmarks/tpch/queries-mixed-mysql`
with `mysql.tpch_mixed.` replaced by `mysql.tpch_mixed_ci.` (restored
afterwards).

## Which queries push a join

Each query run once more, recording the `remote query` events with
`pushed_join=true` (one row per joined scan) and the `remote aggregate` /
`remote partial aggregate` / `remote TopN` events:
[standalone](per-query-standalone.md),
[standalone, case-insensitive copy](per-query-standalone-ci.md),
[distributed](per-query-distributed.md).

| Query | Pushed joins (every mode) |
|---|---|
| q02 | `region⋈nation⋈supplier⋈partsupp` (the correlated `min(ps_supplycost)` subquery) and `region⋈nation⋈supplier⋈partsupp⋈part` |
| q05 | `region⋈nation⋈supplier` |
| q07 | `nation⋈supplier` |
| q08 | `region⋈nation⋈customer` |
| q11 | `partsupp⋈supplier⋈nation` and `nation⋈supplier⋈partsupp` |
| q16 | `partsupp⋈part` |
| q20 | `supplier⋈nation` |
| q21 | `nation⋈supplier` |
| other 14 | — (one MySQL table per join with Hive facts, or none) |

8 of 22. All join keys are `bigint` columns, so the case-insensitive copy
pushes the same joins; there the text filters (`r_name = 'EUROPE'`,
`p_type LIKE '%BRASS'`) stay in Arneb above the joined scan, while under
`_bin` they are in the statement's `WHERE`. In distributed mode the joined
scans run on the workers. q11's `COUNT(*) FROM supplier` and q20's keys-only
`GROUP BY` on `part` are still pushed as aggregates
(`mysql-agg-topn-pushdown`); no TPC-H aggregate sits directly on a pushed
join, so aggregate-over-join is covered by the live tests only.

[q02-mysql-explain.md](q02-mysql-explain.md) shows MySQL merging the derived
table: the outer filters reach the base tables and the joins are primary-key
lookups.
