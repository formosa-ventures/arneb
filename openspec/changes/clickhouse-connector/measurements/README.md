# clickhouse-connector — measurements (2026-12-27)

Mixed TPC-H layout at **SF1**: `nation`, `region`, `customer`, `supplier`,
`part` and `partsupp` in ClickHouse 26.8.77 (`clickhouse.tpch_mixed`, seeded by
`clickhouse-tpch-seed`), `orders` and `lineitem` in Hive on RustFS
(`hive.tpch`). Queries: `benchmarks/tpch/queries-mixed-clickhouse`.

**Host:** 4-core Linux container. **Tier:** 2 (local). Base `origin/main`
552d51d plus this change. Not a performance number; this change makes no
performance claim.

**Reference:** Trino 484 with a `clickhouse` catalog
(`docker/trino/catalog/clickhouse.properties`) over the same server.

`blast_radius_oracle.py --layout mixed-clickhouse --arneb-host-run --runs 1`
(cell diff against Trino on the same SQL; sigfig 6, rel_tol 1e-6). One run per
query, so this does not check that repeated runs agree.

| Mode | Result | Remote queries | Log |
|---|---|---|---|
| Standalone | 22/22 | 54 | [gate-sf1.txt](gate-sf1.txt) |
| Coordinator + 2 workers | 22/22 | 54 (24 + 30 on the workers, 0 on the coordinator) | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

Dynamic filters reach ClickHouse from the workers, for example:

```sql
SELECT `s_suppkey`, `s_nationkey` FROM `tpch_mixed`.`supplier`
WHERE (`s_nationkey` IN (7, 19, 22, 6, 23)) AND (`s_nationkey` IN (7, 23, 6, 22, 19))
```
