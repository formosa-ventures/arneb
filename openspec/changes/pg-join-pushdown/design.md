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
`Join(side, side)` with `Filter*(TableScan joined)`, whose columns are the
join's output columns in order (decision 3).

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
  equal Arneb types, and no other equality whose two operands reference one
  side each (a non-key or mismatched-type column, a cast). Such an equality
  is a hash key of the local join; lifted above the scan it would make
  PostgreSQL join on the other keys alone and ship their (possibly
  many-to-many) product for Arneb to filter, so the join stays local. The
  other `ON` conjuncts (non-equalities, equalities within one side) become a
  filter above the joined scan (they can then still reach PostgreSQL through
  normal filter pushdown if they translate). They do not change the
  join's size: the local hash join also pairs rows on the equalities alone
  and evaluates them on each pair.
- **LEFT:** the `ON` is only such equalities, and the right input has no
  filter (a filter on the null-supplying side under a `LEFT JOIN` changes
  meaning when lifted). Left-input filters are lifted. The right side's
  columns become nullable in the joined scan's schema.
- **Inputs:** a `TableScan` under any number of `Filter`s and column-only
  `Projection`s, with no dynamic filter consumed yet. Filters are remapped
  to the joined scan's columns and placed above the scan.
- **Scan columns = the join's output, in order.** `PushedJoin::output`
  maps each scan column to a column of the relations concatenated (the
  *base layout*, which `ON` pairs index), so the scan has exactly the
  join's output columns, names and order, and the rewrite needs no
  projection on top. A column only a lifted input filter reads (one the
  input's own projection dropped) is appended after them, and then a
  projection of the leading columns drops it. That projection is a prefix,
  so cross-fragment pruning removes it like any pruning projection. None of
  the 22 mixed TPC-H queries needs it (the pass's debug event reports
  `filter_only_columns=false` for all 19 pushes).

  An earlier version kept every base column in the scan and put a
  reordering `Projection` on top. In distributed q07 that projection stayed
  above the broadcast `ExchangeNode` of the joined `nation ⋈ supplier` build
  side (cross-fragment pruning only drops projections that keep the
  order), and `build_join_inputs` treats `ProjectionExec` as scan-like
  (`is_scan_like`), so it hash-repartitioned both sides of the `lineitem`
  join instead of sharing the broadcast build: q07 ran ~30% slower
  distributed. With the scan in output order, the build side is a bare
  broadcast exchange again, as with the switch off.
- **Chains:** a side that is already a joined scan merges, so
  `(a ⋈ b) ⋈ c` becomes one relation list and one join tree.
- **Subqueries:** the pass also rewrites plans inside scalar subqueries
  (q02's and q11's inner joins are pushed too).

### 4. Key types (PostgreSQL)

Allowed: `smallint`, `integer`, `bigint`, `numeric(p, s)`, `text`, `varchar`,
`date`, `boolean`, `timestamp`, `timestamptz`.

Refused:

- Unconstrained `numeric` (`atttypmod` < 0): Arneb reads it as
  `DECIMAL(38, unconstrained_numeric_scale)`, so values differing only past
  that scale are equal locally and not in PostgreSQL. A `numeric(p, s)`
  column stores no digits past `s`, so both engines compare the same values.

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

- `c<i>` is the `i`-th base-layout column, so equal column names on both
  sides never collide. The derived table selects only the scan's columns
  and the split column.
- `RemoteJoin::table()` is a synthetic `RemoteTable` whose column `k` is
  `c<output[k]>`, with the real remote types. `translate_filters`, the select list, `LIMIT`,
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
gives each scan column its own relation column's statistics. Statistics are
keyed by column name, so a name two different relation columns share
(`a.id`, `b.id`) gets none (the estimator's defaults) rather than one
table's for both; a self-join's repeated name keeps them. Columns of a
relation a `LEFT JOIN` fills with NULL get the estimator's null-extended
null fraction, as under the join they replace. Later passes and the physical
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
- If a pushed join is slower for some shape, the switch is the escape
  hatch.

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

Median latency, ms, switch on / off (scan in output order):

| Query | Standalone on | off | on/off | Distributed on | off | on/off |
|---|---:|---:|---:|---:|---:|---:|
| q02 | 100 | 175 | 0.57 | 84 | 126 | 0.67 |
| q05 | 276 | 302 | 0.92 | 207 | 215 | 0.96 |
| q07 | 172 | 178 | 0.97 | 139 | 142 | 0.98 |
| q08 | 209 | 227 | 0.92 | 233 | 239 | 0.98 |
| q11 | 48 | 200 | 0.24 | 51 | 162 | 0.32 |
| q16 | 61 | 118 | 0.51 | 58 | 119 | 0.49 |
| q20 | 180 | 182 | 0.99 | 123 | 123 | 1.00 |
| q21 | 646 | 676 | 0.96 | 230 | 229 | 1.01 |

Standalone: 4 alternating rounds × 7 runs (2 warm-up), median of the round
medians. Distributed: 3 rounds × 9 runs (2 warm-up), cluster restarted per
round. With the earlier reordering projection, distributed q07 was 180 ms
on vs 140 ms off (1.29); q20 and q21 within noise either way. No Tier 3 run: the change is about which
statements PostgreSQL receives, which SF1 already shows; SF30 numbers can
come with the next mixed-layout benchmark.

## Risks / Trade-offs

- **[A filter-only column brings back a projection]** → when a lifted
  filter reads a column the join does not output, the rewrite keeps a
  prefix projection. Cross-fragment pruning drops a prefix projection, so
  the build-side shape of decision 3 is unaffected; no mixed TPC-H query
  hits this case.
- **[`is_scan_like` treats any `ProjectionExec` as a scan]** → not changed
  here. It still misclassifies a non-pruned `Projection` over an exchange
  for any query; making it look through to a real scan
  (`is_leaf_scan_subtree`) needs its own TPC-H/TPC-DS run.
- **[Lost parallelism on big × big joins]** → splits follow one relation.
  For dimension joins this is what PostgreSQL would do anyway; for two
  large tables the remote plan is PostgreSQL's choice.
- **[Remote plan quality depends on PostgreSQL statistics]** → the same
  as for aggregates; `ANALYZE` the tables.
- **[Spec size in the plan]** → each relation's properties are embedded;
  a 5-table spec is a few KB, sent once per task.

## Follow-ups

- `is_scan_like` looking through `ProjectionExec` to a real scan
  (independent of this change).
- TopN over a pushed join.
- `LEFT` joins with non-key `ON` conjuncts or right-side filters (render
  them inside the `ON`), `RIGHT` / `FULL` joins.
- Mark MySQL scans once that connector lands (group + key columns).
- Push joins whose keys differ only in integer width, with a cast.
