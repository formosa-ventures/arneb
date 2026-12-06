## 1. Planner: spec and pass

- [x] 1.1 `crates/planner/src/remote_join.rs`: `PushedJoin`, `PushedRelation`, `JoinTree`, `PushedJoinKind`; property names `remote_join.group`, `remote_join.key_columns`, `remote_join.spec`; merge, label and `describe`
- [x] 1.2 `RemoteJoinPushdown` analysis pass after `SemiJoinDedupBuild`, before `AssignDynamicFilterIds`: INNER (residual lifted) and LEFT (keys only, no right filter), chains merge, scalar subqueries rewritten
- [x] 1.3 Joined-scan statistics: row count matching the original join estimate, column stats copied
- [x] 1.4 `EXPLAIN` shows `remote join: <from clause>` on the scan line
- [x] 1.4b Joined scan in the join's output order (`PushedJoin::output`); a projection only for filter-only columns
- [x] 1.5 Unit tests: filters lifted, refusals (other group, non-key, type mismatch, LEFT with residual or right filter), chains and projections, subqueries, row-count estimate

## 2. arneb-rdbms

- [x] 2.1 `select.rs` builds over any `FROM` item; `build_select` / `build_aggregate_select` keep their signatures
- [x] 2.2 `join.rs`: `RemoteJoin::from_pushed`, derived table with positional aliases, split from the largest preserved split relation, `build_join_select`, `build_join_aggregate_select`
- [x] 2.3 Unit tests: rendering, nested right join, name collisions, split choice, aggregate

## 3. PostgreSQL connector

- [x] 3.1 `join_pushdown_enabled` (default `true`) in `PostgresConfig`
- [x] 3.2 Scan marking in `catalog.rs`; key-type rule in `dialect.rs` (no `char(n)`, float, `uuid`, `bytea`)
- [x] 3.3 `source.rs`: joined data source (`RemoteJoinScanExec`), splits, aggregate pushdown over a join, no TopN over a join, `pushed_join` in the `remote query` event
- [x] 3.4 Live tests (`tests/join_pushdown.rs`, `ARNEB_TEST_POSTGRES_URL`): seven queries on/off identical with the join in the remote SQL; `EXPLAIN`; `char(n)` and cross-catalog stay local

## 4. Server config

- [x] 4.1 `join_pushdown_enabled` on `[[catalogs]]`, applied to the PostgreSQL config, round-trip test, startup log

## 5. Validation

- [x] 5.1 Tier 1: `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo nextest run --workspace`
- [x] 5.2 Tier 2: mixed SF1 22/22 vs Trino, standalone
- [x] 5.3 Tier 2: mixed SF1 22/22 vs Trino, coordinator + 2 workers; workers log `pushed_join=true`
- [x] 5.4 PostgreSQL statement log shows the joined statements (`pg_pushdown_evidence.py` reports `JOIN(...)`), including dynamic filters on a joined scan
- [x] 5.5 On/off latency for the eight queries that push a join, standalone and distributed (design.md)
- [x] 5.6 Distributed q07: build side a bare broadcast exchange again (fragment dump), latency on par with the switch off

## 6. Docs

- [x] 6.1 `docs/connectors/postgresql.md`: join pushdown section, switch, limitations
- [x] 6.2 `docs/guide/configuration.md`: the new catalog option
- [x] 6.3 Roadmap status lines (CLAUDE.md, README, `docs/story/phase-3.md`, `docs/story/roadmap.md`)

## 7. Review follow-ups (#461)

- [x] 7.1 An `INNER` join with an equality between the two sides that cannot join remotely (non-key type, cast) stays local, instead of shipping the product of the other keys
- [x] 7.2 Unconstrained `numeric` is not a join key (Arneb reads it at `unconstrained_numeric_scale`); `numeric(p, s)` still is
- [x] 7.3 Joined-scan column statistics per scan column: a name shared by two different relation columns gets none instead of the first table's; LEFT-filled columns get the null-extended null fraction
- [x] 7.4 `is_scan_like` counts `RemoteJoinScanExec` as a leaf, so a bare joined scan takes the leaf hash shuffle as it did under a lifted filter
- [x] 7.5 Live test: a LEFT join over a four-split table, one statement per split, rows equal to the local join; live tests serialized on the shared log (they raced when run in parallel)
