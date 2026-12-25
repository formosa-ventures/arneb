# mysql-join-pushdown — measurements (2026-12-06)

Same setup as `openspec/changes/mysql-agg-topn-pushdown/measurements`: mixed
TPC-H at **SF1**, dimensions in MySQL 8.4.13 (`mysql.tpch_mixed`,
`utf8mb4_0900_bin`; `tpch_mixed_ci`, a `utf8mb4_0900_ai_ci` copy), facts in
Hive on RustFS, reference Trino 484 with a `mysql` catalog over the same
server. Arneb is the host release build of this branch with
`aggregation_pushdown_enabled`, `topn_pushdown_enabled` and
`join_pushdown_enabled` all set to `true` explicitly. **Tier 2** (local); no
performance claim (latency was measured later, see the end).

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

## Re-run after the rebase onto main (2026-12-23)

Tier 2, SF1, `utf8mb4_0900_bin`, `join_pushdown_enabled = true`: 22/22
standalone and distributed; `gate-sf1.txt` and `gate-sf1-distributed.txt` are
from this run. The case-insensitive copy and the per-query files are from the
2026-12-06 run. The pushed joins are the same, except that q05 no longer pushes
one standalone (the join order differs; distributed it still does).

Standalone latency, switch on / off, median of 4 alternating rounds of 7 runs
(2 warm-up each), in ms. "Indexed" adds indexes on `n_regionkey`,
`s_nationkey`, `c_nationkey` and `ps_suppkey` and runs `ANALYZE TABLE`; the
seed creates primary keys only.

| Query | PK only, on | off | on/off | Indexed, on | off | on/off |
|---|---:|---:|---:|---:|---:|---:|
| q02 | 508 | 201 | 2.52 | 392 | 200 | 1.96 |
| q05 | 182 | 184 | 0.99 | 525 | 393 | 1.34 |
| q07 | 173 | 178 | 0.97 | 190 | 281 | 0.68 |
| q08 | 212 | 231 | 0.92 | 218 | 226 | 0.96 |
| q11 | 624 | 220 | 2.84 | 243 | 310 | 0.79 |
| q16 | 150 | 214 | 0.70 | 116 | 180 | 0.65 |
| q20 | 215 | 215 | 1.00 | 227 | 220 | 1.03 |
| q21 | 587 | 614 | 0.96 | 617 | 650 | 0.95 |

Laptop, noisy: q05 pushes no join standalone, so its 1.34 is noise, and
differences of that size mean nothing here. Distributed latency was not
measured.
