## Context

The PostgreSQL connector (`crates/postgresql`, on the database-neutral
`crates/rdbms` framework) already pushes filters, projections, exact limits,
dynamic filters, single-table aggregates and TopN. Every pushed operation
works on one table: a scan's `TableScan` carries that table's properties
(`rdbms.remote_table`, `rdbms.split_plan`, …) and the worker rebuilds its
`COPY (SELECT …)` from them.

Joins between two tables of the same database are planned like any other
join: two scans, a hash join in Arneb, and (in distributed mode) an exchange
between them. In the mixed TPC-H layout (`benchmarks/tpch/queries-mixed/`)
all six dimensions are in PostgreSQL, so dimension chains such as
`region ⋈ nation ⋈ supplier` are read table by table.

A MySQL connector is being added on the same framework at the same time, so
the join support has to sit in the neutral layers and leave each connector a
small, declarative part.

## Goals / Non-Goals

**Goals:**

- Push an `INNER` equi-join, and a `LEFT` equi-join when that is safe, into
  PostgreSQL when both inputs are scans of the same catalog; push chains of
  such joins as one statement.
- Keep the result identical to the local join: only push keys whose
  equality means the same thing in both engines.
- Compose with filter, projection, dynamic-filter, split and aggregate
  pushdown.
- Work in distributed mode with no new RPC: the pushed join travels in the
  plan like every other pushdown.
- Show the pushed join in `EXPLAIN` and the remote SQL in the log.
- A per-catalog switch that restores today's plans.

**Non-Goals:**

- `RIGHT` / `FULL` joins, semi/anti joins, `LEFT` joins with non-key `ON`
  conjuncts, cross joins.
- Joins across schemas' owners in different databases, or across catalogs.
- TopN over a pushed join (follow-up).
- Cost-based choice between pushing and not pushing.

## Decisions

### 1. A logical rewrite after join ordering, not a physical one

`RemoteJoinPushdown` is an analysis pass placed after `SemiJoinDedupBuild`
(so after `JoinReorder` and build-side selection) and before
`AssignDynamicFilterIds`. It replaces
`Join(side, side)` with `Projection(Filter*(TableScan joined))`.

- After `JoinReorder`, the join tree is the one Arneb would run, so the pass
  pushes exactly the joins whose inputs ended up next to each other. Running
  it before reordering would freeze a join order chosen without the
  statistics of the other tables.
- Before `AssignDynamicFilterIds`, so the joined scan can still receive
  dynamic filters from the joins above it (the q20 and q02 statements in the
  PostgreSQL log show `"c0" BETWEEN …` on a joined scan).
- A logical node, so the fragmenter, column pruning, filter pushdown into the
  scan and the coordinator → worker plan transfer need no change: the joined
  scan is a `TableScan` with properties.

**Alternative considered:** a physical rewrite of `HashJoinExec(ScanExec,
ScanExec)`. Rejected: by then the plan is fragmented and the two scans can be
in different stages.

### 2. A database-neutral property contract

A connector opts in per scan with two properties:

- `remote_join.group`: scans with the same value may be joined remotely.
  PostgreSQL sets it to the catalog name.
- `remote_join.key_columns`: the column indices whose `=` is safe to run
  remotely.

The pass writes `remote_join.spec` (JSON `PushedJoin`) on the joined scan:
the relations (each with its table reference, width and own scan
properties) and the join tree (`Relation(i)` or `Join { kind, left, right,
on }`). `crates/rdbms` turns the spec back into remote tables and SQL. A
connector on the framework gets join pushdown by setting the two properties
and calling `build_join_select`.

The scan's name is `{a⋈b⋈…}#{fnv1a(spec):08x}`, so two different joins of
the same tables never share stats or a data-source registration.

### 3. What the rule pushes

- **INNER:** at least one `left_col = right_col` conjunct over key columns of
  equal Arneb types. The other `ON` conjuncts become a filter above the
  joined scan (they can then still reach PostgreSQL through normal filter
  pushdown if they translate).
- **LEFT:** the `ON` is only such equalities, and the right input has no
  filter (a filter on the null-supplying side under a `LEFT JOIN` changes
  meaning when lifted). Left-input filters are lifted. The right side's
  columns become nullable in the joined scan's schema.
- **Inputs:** a `TableScan` under any number of `Filter`s and column-only
  `Projection`s, with no dynamic filter consumed yet. Filters are remapped
  to the joined layout and placed above the scan; the top `Projection`
  restores the join's output columns and names.
- **Chains:** a side that is already a joined scan merges, so
  `(a ⋈ b) ⋈ c` becomes one relation list and one join tree.
- **Subqueries:** the pass also rewrites plans inside scalar subqueries
  (q02's and q11's inner joins are pushed too).

### 4. Key types (PostgreSQL)

Allowed: `smallint`, `integer`, `bigint`, `numeric`, `text`, `varchar`,
`date`, `boolean`, `timestamp`, `timestamptz`.

Refused:

- `char(n)`: PostgreSQL compares `bpchar` ignoring trailing blanks; Arneb
  compares the padded strings.
- Floating point: `-0 = 0` and `NaN = NaN` differ between the engines.
- `uuid`, `bytea` and unmapped types: not worth the risk without tests.

Text equality is deterministic for every collation PostgreSQL ships except
nondeterministic ICU collations, which a column only gets with an explicit
`COLLATE`; the default is deterministic, so text keys are allowed.

Both keys must also have the same Arneb `DataType`, so `int4 = int8` stays
local (PostgreSQL would accept it, but the rule keeps one simple invariant).

### 5. Rendering: a derived table with positional aliases

```sql
SELECT "c1", "c4" FROM (
  SELECT t0."n_nationkey" AS "c0", t0."n_name" AS "c1", …, t1."s_suppkey" AS "c4", …
  FROM "tpch_mixed"."nation" AS "t0"
  INNER JOIN "tpch_mixed"."supplier" AS "t1" ON t0."n_nationkey" = t1."s_nationkey"
) AS "j" WHERE …
```

- `c0 … cN` follow the joined scan's column order, so equal column names on
  both sides never collide.
- `RemoteJoin::table()` is a synthetic `RemoteTable` over those aliases with
  the real remote types. `translate_filters`, the select list, `LIMIT`,
  dynamic filters and aggregate rendering run unchanged against it.
  `select.rs` only had to accept a `FROM` item instead of a table name;
  `build_select` and `build_aggregate_select` keep their signatures.
- A nested right-hand join is parenthesized.

### 6. Splits follow one preserved relation

The joined result is split like the relation with the most splits among
those no `LEFT JOIN` fills with NULL (the left side of a LEFT join, any side
of an INNER join). Its split column is renamed to `c{k}`, so each split is
`… WHERE "c{k}" >= lo AND "c{k}" < hi` over the derived table, and
PostgreSQL pushes it into the base table. Every row of the join belongs to
exactly one row of that relation, so the split ranges still partition the
result.

### 7. Statistics

The pass gives the joined scan a row count chosen so that
`cardinality(Filter*(joined))` equals the cardinality estimate of the join
it replaces (it probes the estimator once with a known count and scales), and
copies the relations' column statistics. Later passes and the physical
planner (build-side choice, broadcast vs partitioned) see the same estimate
as before.

### 8. The switch and its default

`join_pushdown_enabled` (per PostgreSQL catalog, default `true`). With
`false`, the catalog sets no `remote_join.*` properties and plans are
exactly today's.

Default `true` because:

- It never changes results: the key rule only pushes equalities with equal
  semantics, and the live tests compare every pushed query against the
  switch-off result.
- Every pushed join in the mixed SF1 run was faster standalone (on/off 0.23 –
  0.93), and the PostgreSQL side does less: one statement per split instead
  of one per table, and only joined rows cross the network.
- Aggregate and TopN pushdown, the precedents, are also on by default.

What it gives up, and why that is acceptable:

- A pushed join no longer receives Arneb's dynamic filters *between* its
  inputs (PostgreSQL's own join replaces that). It can still receive filters
  from joins above it.
- The inputs' own splits are replaced by the splits of one relation, so a
  join of two large split tables is read with one table's parallelism.
- Distributed, one shape is slower (see Risks). The switch is the escape
  hatch until the follow-up lands.

### 9. Observability

- `EXPLAIN` appends ` remote join: <from clause>` to the scan line, e.g.
  `remote join: tpch_mixed.nation t0 INNER JOIN tpch_mixed.region t1 ON t0.n_regionkey = t1.r_regionkey`.
- The `remote query` event (`arneb::rdbms`, debug) carries
  `pushed_join = true`, the join label as `table`, and the full `COPY`.
- `EXPLAIN ANALYZE` names the data source `RemoteJoinScanExec`.
- `pg_pushdown_evidence.py` reports pushed statements as
  `JOIN(nation, supplier)`.

## Measurements (Tier 2: local SF1, laptop, noisy)

Mixed layout, Hive facts + PostgreSQL dimensions. Correctness: 22/22
cell-identical vs Trino standalone and distributed (coordinator + 2 workers).

Queries with a pushed join: q02 (5 tables, plus a 4-table join in the
subquery), q05, q07, q08, q11 (also in the subquery), q16, q20, q21.

Median latency, ms, switch on / off:

| Query | Standalone on | off | on/off | Distributed on | off | on/off |
|---|---:|---:|---:|---:|---:|---:|
| q02 | 124 | 234 | 0.53 | 84 | 126 | 0.67 |
| q05 | 317 | 495 | 0.64 | 207 | 216 | 0.96 |
| q07 | 193 | 290 | 0.67 | 180 | 140 | 1.29 |
| q08 | 225 | 334 | 0.67 | 217 | 236 | 0.92 |
| q11 | 58 | 251 | 0.23 | 50 | 165 | 0.30 |
| q16 | 96 | 179 | 0.53 | 57 | 112 | 0.51 |
| q20 | 227 | 243 | 0.93 | 123 | 126 | 0.97 |
| q21 | 1038 | 1172 | 0.89 | 254 | 239 | 1.06 |

Standalone: 4 alternating rounds × 7 runs. Distributed: 3 rounds × 9 runs,
cluster restarted per round. No Tier 3 run: the change is about which
statements PostgreSQL receives, which SF1 already shows; SF30 numbers can
come with the next mixed-layout benchmark.

## Risks / Trade-offs

- **[Distributed q07 is ~30% slower at SF1]** → Root cause found, fix left as
  a follow-up. The joined `nation ⋈ supplier` scan becomes the broadcast
  build side of the `lineitem` join. The pass's top `Projection` reorders
  the columns, so cross-fragment pruning
  (`collapse_exchange_projections`) leaves a `Projection` over the
  `ExchangeNode` in the probe fragment. `build_join_inputs` treats
  `ProjectionExec` as "scan-like" (`is_scan_like`), so it hash-repartitions
  both sides instead of using the shared broadcast build: the probe runs as
  ~190 tiny batches per partition and `stream_single_probe` is not used.
  The fix is to make `is_scan_like` look through to a real scan
  (`is_leaf_scan_subtree`), but that changes plans for non-federated
  queries too and needs its own TPC-H/TPC-DS run, so it is not in this
  change. q21's 1.06 is within run-to-run noise. Users who hit it can set
  `join_pushdown_enabled = false`.
- **[Lost parallelism on big × big joins]** → splits follow one relation.
  For dimension joins this is what PostgreSQL would do anyway; for two
  large tables the remote plan is PostgreSQL's choice.
- **[Remote plan quality depends on PostgreSQL statistics]** → the same
  as for aggregates; `ANALYZE` the tables.
- **[Spec size in the plan]** → each relation's properties are embedded;
  a 5-table spec is a few KB, sent once per task.

## Follow-ups

- `is_scan_like` / build-side shape for `Projection` over a broadcast
  exchange (the q07 distributed regression), or have the joined scan emit
  the join's output order so no reordering `Projection` is needed.
- TopN over a pushed join.
- `LEFT` joins with non-key `ON` conjuncts or right-side filters (render
  them inside the `ON`), `RIGHT` / `FULL` joins.
- Mark MySQL scans once that connector lands (group + key columns).
- Push joins whose keys differ only in integer width, with a cast.
