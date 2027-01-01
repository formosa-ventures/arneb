# oracle-connector — measurements (2027-01-01)

Mixed TPC-H layout at **SF1**: `nation`, `region`, `customer`, `supplier`,
`part` and `partsupp` in Oracle 23.26.4 (`oracle.tpch_mixed`, seeded by
`oracle-tpch-seed`), `orders` and `lineitem` in Hive on RustFS (`hive.tpch`),
DOUBLE money columns. Queries: `benchmarks/tpch/queries-mixed-oracle`.

**Host:** 4-core x86-64 Linux container. **Tier:** 2 (local). Base `origin/main`
plus this change. Not a performance number; this change makes no performance
claim.

**Reference:** Trino 484 with an `oracle` catalog
(`docker/trino/catalog/oracle.properties`) over the same server.

`blast_radius_oracle.py --layout mixed-oracle --arneb-host-run --runs 2`
(the two runs must agree, then a cell diff against Trino on the same SQL; sigfig
6, rel_tol 1e-6).

| Mode | Result | Remote queries | With a dynamic filter | Log |
|---|---|---|---|---|
| Standalone | 22/22 | 106 | 0 | [gate-sf1.txt](gate-sf1.txt) |
| Coordinator + 2 workers | 22/22 | 104 (58 + 46 on the workers, 0 on the coordinator) | 0 | [gate-sf1-distributed.txt](gate-sf1-distributed.txt) |

For example:

```sql
SELECT "P_PARTKEY", "P_BRAND", "P_TYPE", "P_SIZE" FROM "TPCH_MIXED"."PART"
WHERE ("P_BRAND" <> 'Brand#45') AND ("P_TYPE" NOT LIKE 'MEDIUM POLISHED%')
AND ("P_SIZE" IN (49, 14, 23, 45, 19, 3, 36, 9))
```

No dynamic filters, because the engine builds none from DECIMAL join keys.

The connector's live tests (`crates/oracle/tests`) pass on Oracle 23.26.4. On
21c (21.3, Express Edition) they pass with the `BOOLEAN` and `VECTOR` columns,
which it does not have, taken out of the fixture and the tests.
