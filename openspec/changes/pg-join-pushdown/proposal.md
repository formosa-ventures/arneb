## Why

M4's "Deeper pushdown" item has three parts
(`docs/superpowers/specs/2026-10-16-phase3-roadmap-design.md`). Aggregate
pushdown (#319, #344, #350, #352) and TopN pushdown (#355) are done for
PostgreSQL. Join pushdown, for a join whose two sides are in the same
PostgreSQL catalog, is the last part left.

Today Arneb reads each side of such a join through its own scan and runs
the hash join itself. When both tables live in one database, that ships
both tables (or their filtered rows) to Arneb, although the database could
join them on its own indexes and send only the result. In the mixed TPC-H
layout all six dimension tables are in PostgreSQL, so a dimension-to-dimension
join (`nation ⋈ region`, `supplier ⋈ nation`, `partsupp ⋈ part`, …) is the
common shape.

## What Changes

- **Planner, database-neutral.** A new analysis pass, `RemoteJoinPushdown`,
  runs after `JoinReorder` and before `AssignDynamicFilterIds`. When a join's
  two inputs are (filtered, column-projected) scans that carry the same
  `remote_join.group` property, it replaces the join with one `TableScan`.
  That scan's `remote_join.spec` property describes the join tree, and each
  joined table keeps its own scan properties. The new scan's columns are
  the join's output columns in order, so no projection is needed above
  it, and the inputs' filters move above the new scan.
  Joins of joined scans merge, so a chain of joins over one database
  becomes one scan.
- **What is pushed.** `INNER` joins with at least one `col = col` conjunct
  whose columns the connector marked as join keys and whose types are
  equal, and no equality between the two sides that is not such a
  conjunct. The other `ON` conjuncts become filters above the scan. `LEFT`
  joins whose `ON` is only such equalities and whose right input has no
  filter. Anything else stays in Arneb.
- **`arneb-rdbms`.** `RemoteJoin` resolves the spec to the remote tables and
  renders the join as a derived table. The derived table exposes every
  column under a positional alias (`c0`, `c1`, …), so equal column names on
  the two sides never collide, and the existing filter translation, limit,
  split ranges and aggregate rendering apply to it unchanged. The joined
  result is split like the largest split table that no `LEFT JOIN` fills
  with NULL.
- **PostgreSQL connector.** Each scan of a catalog with
  `join_pushdown_enabled` (new per-catalog switch, default `true`) is marked
  with the catalog name as its group, and with its join-key columns:
  integers, `numeric(p, s)`, `text`/`varchar`, `date`, `boolean` and
  timestamps, but never `char(n)`, unconstrained `numeric`, `uuid`, floating
  point or unsupported types. A
  pushed join is read as one `COPY (SELECT … FROM (… JOIN …) AS j …)` per
  split. Aggregate pushdown applies to a pushed join as to a table.
- **Observability.** `EXPLAIN` shows the pushed join on its scan
  (`remote join: tpch_mixed.nation t0 INNER JOIN tpch_mixed.region t1 ON …`).
  The `remote query` event (`RUST_LOG=arneb::rdbms=debug`) carries the
  `COPY` statement and `pushed_join = true`. `EXPLAIN ANALYZE` names the
  operator `RemoteJoinScanExec`.

No **BREAKING** changes. Queries that join nothing in one PostgreSQL catalog
plan as before. `join_pushdown_enabled = false` restores the previous plans
exactly.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `rdbms-connector`: a new requirement for join pushdown. It covers which
  joins are pushed, the derived-table rendering, splits, the switch, and
  how the pushed join shows up in `EXPLAIN` and the log.
- `server-config`: `postgresql` catalog entries accept
  `join_pushdown_enabled` (default `true`), which is logged with the other
  effective settings.

## Impact

- **`crates/planner`**: `remote_join.rs` (spec types and properties),
  `analyzer/remote_join_pushdown.rs` (the pass, after `SemiJoinDedupBuild`),
  and `TableScan`'s `Display` (the `remote join:` suffix).
- **`crates/rdbms`**: `join.rs` (`RemoteJoin`, `build_join_select`,
  `build_join_aggregate_select`). `select.rs` builds over any `FROM` item.
  `build_select` and `build_aggregate_select` keep their signatures, so the
  MySQL connector being added at the same time gets join pushdown by
  marking its scans.
- **`crates/postgresql`**: `join_pushdown_enabled`, scan marking in
  `catalog.rs`, the join-key type rule in `dialect.rs`, and the join source
  in `source.rs`.
- **`crates/server`**: config field, validation round trip, startup log.
- **Docs**: `docs/connectors/postgresql.md` (join pushdown section and
  switch), `docs/guide/configuration.md`, the roadmap status lines.
- **Validation tiers**: Tier 1 (`cargo test`, including live tests against
  the fixture database) covers the rule, the SQL and results with the switch
  on and off. Tier 2 (local SF1, standalone and coordinator + 2 workers)
  covers the 22/22 mixed gate against Trino and the PostgreSQL statement
  log. No Tier 3 run is needed. The measured latency change is labeled
  Tier 2 (SF1, local).
