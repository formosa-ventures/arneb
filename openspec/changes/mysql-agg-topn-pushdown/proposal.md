## Why

The MySQL connector (`openspec/changes/mysql-connector`) pushes filters,
projections and limits, but every aggregate and every `ORDER BY … LIMIT` over
a MySQL table still ships all qualifying rows to Arneb. PostgreSQL has had
single-table aggregate pushdown (#319, #344, #350, #352) and TopN pushdown
(#355) since Phase 3 M4; the MySQL connector's design (D11) listed porting
them as its first follow-up.

MySQL makes this harder than PostgreSQL. Its aggregate result types are not
Arneb's (`SUM` of integers is `DECIMAL`, `AVG` adds four fractional digits,
`BIT_AND` of no rows is all ones), its grouping and ordering of strings follow
the column's collation, and it has no `NULLS FIRST` / `NULLS LAST`. Each of
these either has to be rendered so the result is exactly Arneb's, or left to
Arneb.

## What Changes

- **Aggregate pushdown** for MySQL catalogs (`aggregation_pushdown_enabled`,
  default `true`): `COUNT(*)`, `COUNT(col)`, `SUM` of narrow integers and of
  `decimal(p<38,s)`, `AVG` of narrow integers (standalone, MySQL 8.0.17
  or later), `MIN` / `MAX`, `BOOL_AND` / `BOOL_OR` of `bit(1)`, and
  `GROUP BY` with or without aggregates, over one table with
  exactly-translated filters. Standalone: one
  statement. Distributed: one statement per primary-key split, merged by
  Arneb.
- **TopN pushdown** for MySQL catalogs (`topn_pushdown_enabled`, default
  `true`): `ORDER BY <columns> LIMIT n` over one table, with explicit
  `col IS NULL` terms where Arneb's NULL placement differs from MySQL's. One
  statement ordered by the primary key, one statement standalone, or one per
  split in distributed mode.
- Only columns whose MySQL order and equality are Arneb's take part in
  `GROUP BY`, `MIN` / `MAX` and `ORDER BY`: integers, decimals, `date`,
  `datetime`, `timestamp`, and `varchar` / `text` with an exact collation
  (`*_bin` or `binary`, `NO PAD`); for `GROUP BY` and `ORDER BY`, only
  strings no longer than MySQL's `max_sort_length` bytes. Anything else keeps
  the whole operation in Arneb.
- **Config**: both switches are accepted on `mysql` catalogs (they were
  refused) and logged at startup.
- **Fixture**: `arneb_test.agg` in `docker/mysql/init` (NULLs everywhere, an
  all-NULL group, strings equal only under case-insensitive or `PAD SPACE`
  collations).
- **Docs**: aggregate and TopN sections in `docs/connectors/mysql.md`.

No change to `crates/rdbms`, `crates/postgresql`, the planner or the
execution engine. No **BREAKING** change: queries return the same results;
only where they are computed changes.

## Capabilities

### Modified Capabilities

- `mysql-connector`: aggregate and TopN pushdown; the two switches.
- `server-config`: `aggregation_pushdown_enabled` and `topn_pushdown_enabled`
  apply to `mysql` catalogs.

## Impact

- `crates/mysql`: new `pushdown.rs`; `source.rs` (`pushdown_aggregate`,
  `pushdown_topn`, a statement-per-partition source); `catalog.rs` (primary
  key and TopN scan properties); `config.rs` (two switches).
- `crates/server`: `config.rs` accepts the switches for MySQL; `catalogs.rs`
  logs them.
- Validation: Tier 1 (unit tests; live tests with pushdown on vs off on bin,
  case-insensitive and `PAD SPACE` columns) and Tier 2 (mixed-mysql TPC-H
  gate at SF1, standalone on both collations and distributed). No Tier 3: no
  performance claim.
