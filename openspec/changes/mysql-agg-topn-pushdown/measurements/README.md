# mysql-agg-topn-pushdown — measurements (2026-12-06)

Same setup as `openspec/changes/mysql-connector/measurements`: mixed TPC-H at
**SF1**, dimensions in MySQL 8.4.13 (`mysql.tpch_mixed`, `utf8mb4_0900_bin`;
`tpch_mixed_ci`, a `utf8mb4_0900_ai_ci` copy), facts in Hive on RustFS,
reference Trino 484 with a `mysql` catalog over the same server. Arneb is the
host release build of this branch, with `aggregation_pushdown_enabled` and
`topn_pushdown_enabled` at their default `true`. **Tier 2** (local); no
performance claim.

## Correctness gate — 22/22 in every mode

`blast_radius_oracle.py --layout mixed-mysql --arneb-host-run --runs 2`:

| Mode | Collation | Result | Log |
|---|---|---|---|
| Standalone | `utf8mb4_0900_bin` | **22/22 🟢** | [gate-sf1.txt](gate-sf1.txt) |
| Standalone | `utf8mb4_0900_ai_ci` copy | **22/22 🟢** | [gate-sf1-ci.txt](gate-sf1-ci.txt) |
| Distributed (coordinator + 2 workers) | `utf8mb4_0900_bin` | **22/22 🟢** | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

## Which TPC-H mixed queries push an aggregate or TopN

Each query run once more, recording the `remote aggregate`, `remote partial
aggregate` and `remote TopN` events it produced:
[standalone](per-query-standalone.md),
[standalone, case-insensitive copy](per-query-standalone-ci.md),
[distributed](per-query-distributed.md).

| Query | `_bin` standalone | `_ai_ci` standalone | distributed |
|---|---|---|---|
| q11 | `SELECT COUNT(*) FROM supplier` | same | same, partial, on a worker |
| q20 | `SELECT p_partkey FROM part WHERE p_name LIKE 'forest%' GROUP BY p_partkey` | — (string filter not exact) | same, partial, on a worker |
| other 20 | — | — | — |

Two of 22. TPC-H's aggregates and `ORDER BY … LIMIT`s sit above joins with
the Hive facts, so they cannot run in MySQL; the single-table ones are q11's
`(SELECT COUNT(*) FROM supplier)` subquery and q20's `IN (SELECT p_partkey …
LIKE 'forest%')`, which the optimizer turns into a keys-only `GROUP BY`. No TPC-H mixed query
has a single-table TopN. q20 shows the collation rule at work: on the
case-insensitive copy the `LIKE` cannot be pushed exactly, so the whole
aggregate stays in Arneb, and both runs still match Trino.

TopN pushdown, every aggregate form and the refusals are exercised by the
live tests (`crates/mysql/tests/pushdown.rs`): 9 aggregate and 12 TopN
queries pushed, 11 aggregate and 4 TopN queries refused, all with identical
results with the switches on and off.
