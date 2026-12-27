## Why

The PostgreSQL join pushdown (`openspec/changes/pg-join-pushdown`) added a
database-neutral path for running a join of two tables of one catalog as one
remote statement: the planner pass `RemoteJoinPushdown`, the scan properties
`remote_join.group` / `remote_join.key_columns`, and `RemoteJoin` /
`build_join_select` / `build_join_aggregate_select` in `crates/rdbms`. Only
PostgreSQL opted in, so every join between two MySQL tables still read both
tables into Arneb, and `join_pushdown_enabled` on a `mysql` catalog was
refused. This is the last open Phase 3 M4 item.

## What Changes

- **Join pushdown** for MySQL catalogs (`join_pushdown_enabled`, default
  `false`): the connector marks its scans with its catalog name as the join
  group and lists as join keys the columns whose MySQL `=` is Arneb's
  equality: integers, `decimal`, `date`, `datetime`, and `varchar` / `text`
  under an exact collation (`*_bin` or `binary`, `NO PAD`) that fit in the
  server's sort key. `timestamp`,
  `char(n)`, other collations, floating point, `bit`, `enum`, `set`, `json`
  and binary columns are never keys.
- The data source reads a pushed join (`remote_join.spec`), runs it with
  `build_join_select`, names its scan `RemoteJoinScanExec`, logs
  `pushed_join=true` in its `remote query` event, and runs aggregate
  pushdown over it with `build_join_aggregate_select`. TopN over a pushed
  join is refused, as for PostgreSQL.
- **Config**: `join_pushdown_enabled` applies to `mysql` catalogs (it was
  refused), is logged at startup and survives the state store.
- **Docs**: a join-pushdown section in `docs/connectors/mysql.md`, the
  configuration guide, and the Phase 3 story / roadmap (M4 done).

No change to `crates/rdbms`, `crates/planner`, `crates/postgresql` or the
execution engine. No **BREAKING** change: queries return the same rows; only
where a join runs changes.

## Capabilities

### Modified Capabilities

- `mysql-connector`: join pushdown and its switch.
- `server-config`: `join_pushdown_enabled` applies to `mysql` catalogs.

## Impact

- `crates/mysql`: `pushdown.rs` (`join_key_column`), `catalog.rs` (join
  properties), `source.rs` (pushed joins), `config.rs` (the switch); new live
  test `tests/join_pushdown.rs`.
- `crates/server`: `config.rs` applies the switch for MySQL; `catalogs.rs`
  logs it.
- Docs as above.
