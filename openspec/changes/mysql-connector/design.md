## Context

`arneb-rdbms` (F1) and `arneb-postgresql` (F2) landed together in
`archive/2026-10-20-rdbms-postgresql-connector`. The framework owns filter
translation, `SELECT` building and primary-key range splits; a database
supplies a `Dialect` (quoting, literal rendering, per-column pushability, the
empty select list) and a client. `archive/2026-10-22-cross-source-join` (F4)
then added the mixed TPC-H layout (facts in Hive, dimensions in PostgreSQL)
and its 22/22 gate against Trino, plus dynamic filters pushed into remote SQL.

F3 is the first second dialect. The roadmap's question is whether the seam
holds: can MySQL be added without changing `crates/rdbms`, and with
PostgreSQL's behavior untouched? It can (D2), with three points of friction
recorded below for whoever next changes the framework.

A pushed conjunct is always evaluated again by the `FilterExec` above the scan
(`crates/rdbms/src/lib.rs`). So a remote filter that returns a **superset** of
the rows only costs performance, but one that returns a **subset** returns
wrong results. Most of MySQL's traps are subset traps.

## Goals / Non-Goals

**Goals**
- `type = "mysql"` catalogs on coordinators and workers, configured like
  PostgreSQL's.
- Trino's type mapping, so the same query on Trino's `mysql` catalog and
  Arneb's returns the same cells.
- Filter, projection, limit, split and dynamic-filter pushdown wherever
  MySQL's semantics match Arneb's exactly, and nowhere else.
- The mixed TPC-H layout with MySQL in place of PostgreSQL is 22/22
  cell-identical to Trino, standalone and distributed.

**Non-Goals**
- Writes (`CREATE`, `INSERT`, `DELETE`). The catalog is read-only.
- Aggregate and TopN pushdown. PostgreSQL has both (#319, #355); porting them
  is a follow-up (D11).
- TLS to MySQL. The `minimal-rust` feature set has no TLS backend; the
  PostgreSQL connector has none either.
- `TIME`, `YEAR` and spatial types.
- Any change to `crates/rdbms`, `crates/postgresql` or the planner.

## Decisions

### D1. `mysql_async`, binary protocol

`mysql_async` 0.37 with `default-features = false, features =
["minimal-rust"]`: pure Rust, no OpenSSL, no compression codecs, no
`bigdecimal`/`chrono`/`time` integrations (the decoder converts values
itself). `caching_sha2_password`, MySQL 8's default, works without TLS
through the server's RSA key exchange.

Each scan partition runs `conn.exec_iter(sql, ())`: a server-side prepared
statement, so rows arrive in the binary protocol as typed `Value`s
(`Int`/`UInt`/`Double`/`Float`/`Date`/`Bytes`) instead of text that would need
parsing. `DECIMAL` still arrives as text bytes and is parsed exactly. The cost
is one extra round trip (`COM_STMT_PREPARE`) per partition, which is noise next
to a scan.

*Alternative:* the text protocol (`query_iter`). Rejected: every number and
date would be parsed from text, and `FLOAT` values would round-trip through
decimal text.

### D2. No framework change; how each seam is used

`crates/rdbms` is unchanged, and so is PostgreSQL's behavior. The dialect
uses the seams as they are:

- `quote_identifier`: backticks, with an embedded backtick doubled. This does
  not depend on `ANSI_QUOTES`.
- `render_literal`: D4.
- `pushable_column`: D3. It is the only place a dialect can say "this column's
  comparison semantics differ".
- `empty_select_list`: `"1"`.

Three points of friction, recorded instead of fixed so this change does not
conflict with the concurrent join-pushdown work in `crates/rdbms`:

1. **The empty select list.** The framework's `empty_select_list` doc assumes
   a database that accepts `SELECT FROM t` (PostgreSQL) and returns rows with
   zero columns. MySQL rejects an empty select list, so the dialect returns
   `"1"` and the row decoder, given no columns, ignores the values and only
   counts rows. The seam allowed this; its doc just does not say a dialect may
   return a real expression.
2. **Collation is not part of `RemoteColumn`.** The pushability rule needs the
   column's collation and pad attribute, and `RemoteColumn` carries only
   `name` and `remote_type`. The connector encodes them into `remote_type` as
   a tag (`"varchar bin"`, `"int unsigned"`). The tag travels to workers in
   the scan properties with the rest of `RemoteTable`, so no new property was
   needed. A structured field (or a free-form `attributes` map) on
   `RemoteColumn` would be cleaner.
3. **Pushability is per column, not per operator.** Under a case-insensitive
   or `PAD SPACE` collation, `=`, `IN` and `LIKE` return a **superset** of
   Arneb's rows (re-checked locally, so safe), while `<>`, `NOT IN` and
   `NOT LIKE` return a **subset** (wrong). The framework's text family pushes
   all six together, so the dialect must refuse the whole column. A
   per-operator hook would let `=`/`IN`/`LIKE` push on default-collation
   columns. That hook is not enough on its own: the framework pushes `LIMIT`
   when every conjunct was translated, and `LIMIT` over a superset filter
   returns too few rows. A "superset translation" must also mark the
   translation incomplete. This matters for dynamic filters on string join
   keys, which are refused on default collations today.

A fourth gap is harmless: `char(n)` columns are not in the translator's text
family, so they are never pushed, for MySQL as for PostgreSQL. The TPC-H seed
creates its string columns as `varchar` (Trino's `tpch` connector types), so the gate
still exercises string pushdown.

### D3. Collations: strings push only under exact byte comparison

A text column's string predicates are pushed only when its collation is
`binary` or ends in `_bin` **and** its `PAD_ATTRIBUTE` (from
`information_schema.COLLATIONS`) is `NO PAD`. That is exactly the set of
collations where MySQL's `=`, `<>`, `IN`, `LIKE` agree with Arneb's byte-wise
UTF-8 comparison:

| Collation | Why not |
|---|---|
| `utf8mb4_0900_ai_ci` (the 8.0+ default) | case- and accent-insensitive |
| `utf8mb4_0900_as_cs` | still linguistic (`'ß'` vs `'ss'` rules) |
| `utf8mb4_bin`, `latin1_bin`, other pre-8.0 `_bin` | `PAD SPACE`: `'a' = 'a '` is true |
| `utf8mb4_0900_bin` | pushed |

Other types refused by the dialect:
- `enum` and `set`: `<`/`>` compare by index; `=` compares the label, but the
  rule stays simple.
- `json`: compares as JSON.
- `bit(1)`: compares as a number against Arneb's boolean.
- `timestamp`: D6.
- Every unsupported (`!`-tagged) column.

The framework already never pushes float comparisons and text range
comparisons, for both databases.

Measured (measurements/README.md): on a `utf8mb4_0900_bin` copy of the TPC-H
dimensions 39 of 109 remote queries carry a string predicate; on a
`utf8mb4_0900_ai_ci` copy, none do, and both are 22/22.

### D4. Literals and backslashes

`render_literal` renders `Int32`, `Int64`, `Decimal128` (exact text),
`Date32` as `DATE 'yyyy-mm-dd'` (years 1000–9999, MySQL's supported range),
naive `Timestamp` as `TIMESTAMP 'yyyy-mm-dd hh:mm:ss.ffffff'` (same range), and
`Utf8` as a single-quoted string with `'` doubled. Everything else returns
`None`, so the conjunct stays local: booleans (MySQL has no boolean type),
floats, time-zoned timestamps.

A string containing a backslash or NUL is **refused**, not escaped. In MySQL a
backslash is an escape character in string literals unless the server runs
with `NO_BACKSLASH_ESCAPES`, and it is `LIKE`'s default escape character
regardless. Escaping correctly needs the server's `sql_mode`, which can change
per session; refusing costs only predicates on strings with a backslash.

### D5. Types follow Trino

| MySQL | Arneb | Notes |
|---|---|---|
| `tinyint` (incl. `tinyint(1)`, `boolean`) | `tinyint` | Trino's default; MySQL `BOOLEAN` is `tinyint(1)` |
| `tinyint unsigned` | `smallint` | |
| `smallint` / `unsigned` | `smallint` / `integer` | |
| `mediumint` / `unsigned` | `integer` | both fit |
| `int` / `unsigned` | `integer` / `bigint` | |
| `bigint` / `unsigned` | `bigint` / `decimal(20,0)` | |
| `bit(1)` | `boolean` | other widths unsupported |
| `float`, `double` | `real`, `double` | |
| `decimal(p,s)`, p ≤ 38 | `decimal(p,s)` | wider: unsupported |
| `char(n)` | `char(n)` | |
| `varchar`, `*text` | `varchar` | |
| `enum`, `set`, `json` | `varchar` | |
| `binary`, `varbinary`, `*blob` | `varbinary` | |
| `date` | `date` | |
| `datetime(p)` | `timestamp(6)` | |
| `timestamp(p)` | `timestamp(6) with time zone` (UTC) | D6 |

As in the PostgreSQL connector, a column of an unsupported type is still
listed (as `varchar`) so `SELECT` of other columns works; reading it fails
with `column 'c' has unsupported MySQL type 'time'`. A zero or invalid date
(`0000-00-00`, possible with a permissive `sql_mode`) fails the read naming the
column instead of producing a wrong date.

### D6. `TIMESTAMP` and the session time zone

MySQL stores `TIMESTAMP` as a UTC instant and converts it through the
session's `time_zone` on read; `DATETIME` is a naive value. Every pooled
connection runs `SET time_zone = '+00:00'` when it opens (`OptsBuilder::setup`,
which also re-runs after a connection reset), so a `TIMESTAMP` value arrives
as UTC and maps to `timestamp with time zone` in UTC. `DATETIME` maps to a
naive `timestamp`, unchanged.

`timestamp` columns are not pushable: a remote comparison would read a
literal in the session time zone, and the safety of that depends on the setup
having run on that exact connection. Naive `DATETIME` comparisons are pushed.

The same setup sets `net_write_timeout = 600`: a scan's consumer can pause for
minutes (a join building its other side) and the default 60 s would make the
server abort the result.

### D7. Schemas are databases

A MySQL server's databases are the catalog's schemas, listed from
`information_schema.SCHEMATA` without `information_schema`, `mysql`,
`performance_schema` and `sys`. Tables and views come from
`information_schema.TABLES`. The database in `connection_url` is not used to
scope the catalog (it only becomes the connection's default database);
`default_schema` picks the schema unqualified names resolve in.

Name resolution matches PostgreSQL's: an exact match wins, otherwise a unique
case-insensitive match (MySQL on Linux keeps table-name case by default,
`lower_case_table_names=0`, so `MixedCase` and `mixedcase` can both exist and
then neither lower-case lookup resolves).

### D8. Splits and statistics

A table whose `PRIMARY` index (from `information_schema.STATISTICS`) is a
single integer column is split into primary-key ranges by the framework's
`plan_splits`, with `MIN`/`MAX` read as `CAST(... AS SIGNED)`. `bigint
unsigned` keys are not split: their values may not fit `i64`. Row estimates
come from `information_schema.TABLES.TABLE_ROWS`, which InnoDB keeps
up to date without `ANALYZE` (an estimate; enough for splitting and join
ordering). The split plan is decided on the coordinator and carried in the scan
properties, as for PostgreSQL.

### D9. Pool and cancellation

One `mysql_async::Pool` per catalog per node, `PoolConstraints(0,
max_connections)`, with connection reset on return turned off (it would cost a
`COM_RESET_CONNECTION` round trip per checkout; the session setup is fixed and
nothing else changes session state). Waiting for a free connection is bounded
by `pool_wait_timeout_secs` (default 60), and the error names the setting, so a
query cannot hang behind a saturated pool. Opening a connection is bounded by
`connect_timeout_secs`.

When a scan stream is dropped mid-result (a `LIMIT` satisfied, a query
cancelled), `mysql_async` returns the connection to the pool and drains the
rest of the result first. That keeps the connection reusable, but a cancelled
scan of a large table keeps reading in the background. PostgreSQL's connector
detaches the connection instead. `KILL QUERY` on a second connection would
end it sooner; it is a follow-up. The live test
`small_pool_survives_cancellation` checks a one-connection pool still serves
the next query after a dropped scan.

### D10. Credentials

The password comes from the catalog's `password` field or
`ARNEB_CATALOG_<NAME>_PASSWORD`. A password inside `connection_url` is refused
at config validation, so it cannot leak through logs that print the URL. Errors
for a malformed URL do not echo the URL. `MysqlConfig`'s `Debug` redacts the
password, and the manage API's catalog listing redacts it as for PostgreSQL.

### D11. Not ported: aggregate and TopN pushdown

PostgreSQL's aggregate (#319) and TopN (#355) pushdown live in
`crates/postgresql`, not the framework. Porting them needs the same collation
care as D3 (MySQL's `GROUP BY` and `ORDER BY` on strings follow the
collation) and their own Trino comparisons. `aggregation_pushdown_enabled` and
`topn_pushdown_enabled` on a `mysql` catalog are refused at startup instead of
being silently ignored.

### D12. Acceptance layout

`mysql-tpch-seed` creates `tpch_mixed` with `utf8mb4_0900_bin` (`CALL
mysql.system.execute`, so the database collation is explicit), then loads the
six dimension tables through Trino CTAS from `hive.tpch`, using the same table
script as `pg-tpch-seed`. It adds the TPC-H primary keys (which also refreshes
InnoDB statistics; Trino's `system.execute` refuses `ANALYZE TABLE` because it
returns rows). `_bin` makes the gate exercise string pushdown; the gate was
also run on an `_ai_ci` copy to check the refusal path.

## Risks / Trade-offs

- **Default-collation databases push no string predicates.** On a typical
  MySQL schema (`utf8mb4_0900_ai_ci`), `WHERE name = 'x'` reads the whole
  table. Correct, but slow on large tables; the D2.3 hook would fix it.
- **Draining on cancel** (D9) can keep a MySQL server busy after a query was
  cancelled.
- **`TABLE_ROWS` is an estimate** that can be far off right after bulk loads;
  it only affects split counts and join ordering.
- **No TLS** to MySQL.

## Migration Plan

None. New catalog type; existing configs are unaffected.

## Open Questions

- Should `default_schema` default to the database in `connection_url`, as a
  MySQL client would? Today it follows the shared catalog default.
