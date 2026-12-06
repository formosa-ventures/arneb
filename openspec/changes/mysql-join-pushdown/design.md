## Context

`openspec/changes/pg-join-pushdown` made join pushdown database-neutral:

- the planner pass `RemoteJoinPushdown` merges a join of two scans that carry
  the same `remote_join.group` and whose `ON` pairs columns listed in
  `remote_join.key_columns` (of equal Arneb type) into one scan with a
  `remote_join.spec` property (a serialized `PushedJoin`);
- `arneb_rdbms::RemoteJoin::from_pushed` resolves that spec from the
  relations' own scan properties into a derived table whose columns are
  positional aliases, and `build_join_select` / `build_join_aggregate_select`
  render it through the connector's `Dialect`.

A connector opts in by writing the two properties and handling the spec in
its data source. PostgreSQL did; this change does the same for MySQL, on top
of `mysql-agg-topn-pushdown`.

## Goals / Non-Goals

**Goals**

- Same-catalog `INNER` and key-only `LEFT` joins between MySQL tables run in
  MySQL, with results identical to Arneb's join.
- Only keys whose MySQL equality is Arneb's are offered.
- Aggregate pushdown keeps working on top of a pushed join.
- `join_pushdown_enabled` works for `mysql` catalogs.

**Non-Goals**

- TopN over a pushed join (not pushed for PostgreSQL either).
- `RIGHT` / `FULL` joins, joins across catalogs.
- Any change to `crates/rdbms`, the planner or PostgreSQL.

## Decisions

### D1. Default `true`, like PostgreSQL

MySQL gives no reason to default differently:

- MySQL 8 merges a derived table without aggregation or `LIMIT` into the
  outer query (`derived_merge`, on by default), so the outer `WHERE`, the
  projection and the split range reach the base tables and their indexes,
  as in PostgreSQL. The `EXPLAIN` of the SF1 statements shows no
  materialized derived table.
- Joins without a usable index use MySQL's hash join (8.0.18+; the connector
  is tested on 8.4), not a block nested loop, so an unindexed equi-join is
  not a pathological plan.
- Running the join where both tables live ships one result instead of both
  tables. In the TPC-H mixed layout the pushed joins are dimension chains
  (`region ⋈ nation ⋈ supplier`, `partsupp ⋈ part`, …) whose result is
  usually smaller than the inputs because of filters on `r_name` / `p_type`.
- Key eligibility (D2) is conservative, so a pushed join is never a
  correctness risk; the remaining cost is Arneb's dynamic filters no longer
  running between the two sides, the same trade PostgreSQL made, and the
  switch turns it off per catalog.

### D2. Join keys: `exact_order` minus `timestamp`

`pushdown::join_key_column(remote, input)` is true when
`pushdown::exact_order` is (the columns MySQL already orders and groups
exactly as Arneb: integers decoded to Int8–Int64, `bigint unsigned` decoded
to DECIMAL(20,0), `decimal`, `date`, `datetime`, `timestamp`, and
`varchar` / `text` tagged `bin sortkey`, i.e. `binary` or `*_bin` with
`NO PAD` and no longer than the server's `max_sort_length`),
except for `timestamp`.

- Ordering and grouping exactly implies equality exactly, so the existing
  rule is reused instead of a second list that could drift.
- The `max_sort_length` limit came with #462's review, for `GROUP BY` and
  `ORDER BY`. A join's `=` compares whole values, so it may be stricter than
  needed; it is kept because long keys were not checked on servers before
  8.4, and such keys are rare.
- `timestamp` is excluded to be conservative: MySQL stores it in UTC but
  converts through the session time zone for comparison with other values;
  the connector sets `+00:00`, but a key only needs to be wrong once.
- `char(n)` is excluded (MySQL strips trailing blanks; Arneb's CHAR does
  not compare blank-padded the same way), as are other collations (`'a' =
  'A' = 'à'` under `ai_ci`; `'a' = 'a '` under PAD SPACE `utf8mb4_bin`),
  `float` / `double`, `bit`, `enum`, `set`, `json`, binary and unsupported
  columns.

### D3. Integers across widths and signedness

The planner pairs keys only when both columns have the same Arneb type. Two
MySQL integer columns can map to the same Arneb type with different MySQL
types (`int unsigned` and `bigint` both map to BIGINT; `bigint unsigned`
and `decimal(20,0)` both to DECIMAL(20,0)). MySQL compares integers by value
across widths and signedness (and an unsigned `bigint` with a decimal as a
decimal), so such pairs agree with Arneb on the decoded values and stay
eligible. No extra signedness check is needed.

### D4. Aggregate over a pushed join

`RemoteJoin::table()` returns a `RemoteTable` whose columns carry each
source column's `remote_type` tag (`varchar bin`, `int unsigned`, …).
`pushdown::plan_aggregate` and `exact_filters` only read those tags and the
Arneb schema, so they work on the joined table unchanged; the data source
renders the plan with `build_join_aggregate_select` instead of
`build_aggregate_select`. A partial aggregate uses the join's split ranges.
The live test checks a grouped aggregate over a pushed join and a split
table joined with a view (four ranges).

### D5. TopN over a pushed join is refused

`pushdown_topn` returns `None` when the scan is a join, as PostgreSQL does:
the MySQL TopN plan keys on the base table's primary key (`TOPN_KEY`) and
builds a base-table `SELECT`.

### D6. No framework change

The data source mirrors PostgreSQL's: parse `remote_join.spec` in
`create_data_source`, take the table and split plan from the `RemoteJoin`,
branch to `build_join_select` / `build_join_aggregate_select`, report
`RemoteJoinScanExec` and `pushed_join`. The framework's SQL is accepted by
MySQL as is: backtick-quoted `c<i>` aliases, `AS \`t0\`` table aliases, the
derived table alias `AS \`j\``, `LEFT JOIN`, and parenthesized nested joins
(`(a INNER JOIN b ON …) INNER JOIN c ON …`), all exercised by the live tests
and by the SF1 statements (up to five tables in q02).

### D7. Tests

- Unit: `join_key_column` for every type / tag (`pushdown.rs`).
- Live (`crates/mysql/tests/join_pushdown.rs`), two catalogs differing only
  in `join_pushdown_enabled`:
  - fixture (CI): `nation ⋈ region` with a local `char(n)` filter, a
    three-table chain with a lifted inequality, `LEFT JOIN` with unmatched
    rows, a four-range split table joined with a view (aggregate pushed over
    it), equal column names on both sides, `GROUP BY` over a join, exact
    text keys, and integer / date / decimal keys pushed; `ai_ci` and PAD
    SPACE text keys, `char(n)` and `double` keys and a non-equi join kept
    local; `timestamp` keys and cross-catalog joins not pushed;
  - SF1 TPC-H dimensions in `tpch_mixed` and `tpch_mixed_ci` (skipped when a
    schema is missing): integer-key joins pushed in both, a filtered
    three-table chain, an aggregate over `customer ⋈ nation`, a `LEFT JOIN`,
    and a text key (`n_name`) pushed under `_bin` and kept local under
    `_ai_ci`.
  Each query asserts equal rows, a `JOIN` in the enabled catalog's SQL only,
  and `remote join:` in `EXPLAIN` only when pushed.

## Measurements (Tier 2: local SF1, laptop)

See `measurements/README.md`: the mixed-mysql gate is 22/22 standalone (both
collations) and distributed with all three switches on; 8 of 22 queries
(q02, q05, q07, q08, q11, q16, q20, q21) push a join, in every mode.

## Risks / Trade-offs

- **Dynamic filters**: Arneb's build-side dynamic filter no longer runs
  between the two sides of a pushed join; MySQL's own join replaces it.
  Filters from joins above the pushed scan still apply.
- **MySQL plan quality**: the join order inside the statement is MySQL's
  choice. For dimension joins this is cheap; for a bad plan,
  `join_pushdown_enabled = false` restores the previous behavior.
- **Text keys**: only `utf8mb4_0900_bin`-style collations are keys, so most
  real schemas (default `utf8mb4_0900_ai_ci`) join on text in Arneb. That is
  the correct result, not a gap.

## Follow-ups

- TopN over a pushed join (shared with PostgreSQL).
- Arneb's hash repartition has no key hashing for TINYINT, SMALLINT and
  TIMESTAMP (`hash repartition: unsupported key type`), so a local join on
  such keys fails in Arneb itself; a pushed join avoids it for MySQL tables,
  but the engine gap is independent of this change.
