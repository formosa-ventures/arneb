# mysql-connector — measurements (2026-12-06)

Mixed TPC-H layout at **SF1**: `nation`, `region`, `customer`, `supplier`,
`part` and `partsupp` in MySQL 8.4.13 (`mysql.tpch_mixed`, seeded by
`mysql-tpch-seed`, database collation `utf8mb4_0900_bin`), `orders` and
`lineitem` in Hive on RustFS (`hive.tpch`). DOUBLE money columns
(`TPCH_DECIMAL=0`). Queries: `benchmarks/tpch/queries-mixed-mysql`.

**Host:** Apple Silicon laptop, Docker Desktop. **Tier:** 2 (local). Base
`origin/main` 6ba678b plus this change. Not a performance number; this change
makes no performance claim.

**Reference:** Trino 484 with a `mysql` catalog
(`docker/trino/catalog/mysql.properties`) over the same MySQL server, and the
bundled HMS + RustFS for `hive`.

## Seed parity

Row counts in `mysql.tpch_mixed` match `hive.tpch`: region 5, nation 25,
supplier 10,000, customer 150,000, part 200,000, partsupp 800,000.

## Correctness gate — 22/22 in every mode

`blast_radius_oracle.py --layout mixed-mysql --arneb-host-run --runs 2`
(determinism run to run, then a tolerance-aware cell diff against Trino on the
same SQL; sigfig 6, rel_tol 1e-6):

| Mode | Database collation | Result | Log |
|---|---|---|---|
| Standalone (host release binary) | `utf8mb4_0900_bin` (`tpch_mixed`) | **22/22 🟢** | [gate-sf1.txt](gate-sf1.txt) |
| Standalone (host release binary) | `utf8mb4_0900_ai_ci` (`tpch_mixed_ci`, a copy) | **22/22 🟢** | [gate-sf1-ci.txt](gate-sf1-ci.txt) |
| Distributed (host coordinator + 2 host workers) | `utf8mb4_0900_bin` | **22/22 🟢** | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

The case-insensitive run used `queries-mixed-mysql` with `tpch_mixed`
replaced by `tpch_mixed_ci`; Trino read the same copy.

## Pushdown evidence

From Arneb's `arneb::rdbms` debug event (`remote query`, with the remote SQL
and the dynamic-filter counts per scan), summarized per run:
[standalone](pushdown-evidence-sf1-standalone.md) (both collations),
[distributed](pushdown-evidence-sf1-distributed.md) (worker logs). The
MySQL general log (`/var/lib/mysql/general.log` in the `mysql` service)
showed the same statements arriving as `Prepare`/`Execute` pairs.

| Run | Remote queries | With a string predicate | With a dynamic filter |
|---|---|---|---|
| Standalone, both collations | 217 (109 `_bin`, 108 `_ai_ci`) | 39 `_bin`, **0** `_ai_ci` | 124 |
| Distributed, workers | 108 (48 worker-1, 60 worker-2; 0 on the coordinator) | 38 | 36 |

- **Projection** is pushed on every scan, e.g. a `nation` scan reads only
  `` SELECT `n_nationkey`, `n_name`, `n_regionkey` ``.
- **String predicates** are pushed on the `_bin` database:
  `` (`n_name` = 'GERMANY') ``, `` (`c_mktsegment` = 'BUILDING') ``,
  `` (`p_size` = 15) AND (`p_type` LIKE '%BRASS') ``. On the
  `_ai_ci` copy the same scans carry no string predicate (design D3) and the
  results are still identical.
- **Dynamic filters** reach MySQL as `IN` lists on small build sides and as
  compacted `BETWEEN` ranges above `domain_compaction_threshold`, e.g.
  `` WHERE (`s_suppkey` BETWEEN 1 AND 10000) ``.
- **Workers** issue the remote queries in distributed mode; the coordinator
  issued none.
- **Splits**: no TPC-H dimension splits at SF1 (customer's 150,000 rows are
  below the default `split_min_rows` of 500,000, and `partsupp` has a
  composite key). Split scans are covered by the live test
  `split_scan_returns_every_row_once` (200,000 rows, `split_min_rows`
  50,000).

Some scans carry two dynamic filters on the same column (`` (`c_nationkey` IN (...)) AND
(`c_nationkey` IN (...)) ``, or two `BETWEEN` ranges). These come from the
shared dynamic-filter path in `arneb-rdbms`, not from this connector, and
cost nothing but a redundant conjunct; not investigated further here.
