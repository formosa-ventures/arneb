# sqlserver-connector — measurements (2026-12-29)

Mixed TPC-H layout at **SF1**: `nation`, `region`, `customer`, `supplier`,
`part` and `partsupp` in SQL Server 2022 CU28 (`sqlserver.tpch_mixed`, seeded by
`sqlserver-tpch-seed`), `orders` and `lineitem` in Hive on RustFS (`hive.tpch`),
DOUBLE money columns. Queries: `benchmarks/tpch/queries-mixed-sqlserver`.

**Host:** 4-core x86-64 Linux container. **Tier:** 2 (local). Base `origin/main`
28d1784 plus this change. Not a performance number; this change makes no
performance claim.

**Reference:** Trino 484 with a `sqlserver` catalog
(`docker/trino/catalog/sqlserver.properties`) over the same server.

`blast_radius_oracle.py --layout mixed-sqlserver --arneb-host-run --runs 2`
(the two runs must agree, then a cell diff against Trino on the same SQL; sigfig
6, rel_tol 1e-6).

| Mode | Result | Remote queries | With a dynamic filter | Log |
|---|---|---|---|---|
| Standalone | 22/22 | 108 | 40 | [gate-sf1.txt](gate-sf1.txt) |
| Coordinator + 2 workers | 22/22 | 108 (60 + 48 on the workers, 0 on the coordinator) | 30 | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

For example, from a worker:

```sql
SELECT [s_suppkey], [s_nationkey] FROM [tpch_mixed].[supplier]
WHERE ([s_nationkey] IN (7, 6)) AND ([s_nationkey] IN (6, 7))
```

The connector's live tests (`crates/sqlserver/tests`) pass on SQL Server 2019
CU32, 2022 CU28 and 2025 CU11.
