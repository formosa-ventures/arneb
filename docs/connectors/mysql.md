# MySQL

Arneb mounts a MySQL server as a **read-only** catalog, so one SQL statement
can join MySQL tables with Hive, Iceberg, PostgreSQL or file tables:

```sql
SELECT n.n_name, count(*) AS customers
FROM datalake.tpch.customer c
JOIN shop.tpch.nation n ON c.c_nationkey = n.n_nationkey
WHERE n.n_regionkey = 3
GROUP BY n.n_name;
```

Projections, limits, and the filters, aggregates, `ORDER BY … LIMIT` and joins
between tables of the catalog that MySQL evaluates exactly as Arneb does are
pushed into MySQL, and large tables
are read in parallel as primary-key
ranges, across workers in distributed mode. Types follow Trino's MySQL
connector, so a query returns the same values on both engines.

Needs MySQL 8.0 or newer: reading a table's columns uses
`information_schema.COLLATIONS.PAD_ATTRIBUTE`, which MySQL 5.7 does not have.
Tested with MySQL 8.4. The same catalog type reads
[MariaDB, StarRocks and Doris](#mariadb-starrocks-and-doris).

## Configuration

```toml
[[catalogs]]
name = "shop"
type = "mysql"
connection_url = "mysql://db.internal:3306"
user = "arneb"
password = "..."            # or ARNEB_CATALOG_SHOP_PASSWORD
default_schema = "sales"    # a MySQL database
# max_connections = 8
# split_min_rows = 500000
# max_splits = 16
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# ssl_mode = "prefer"
# ssl_root_cert = "/etc/arneb/db-ca.pem"
# aggregation_pushdown_enabled = true
# topn_pushdown_enabled = true
# join_pushdown_enabled = false
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `mysql://host[:port][/database]`. It may carry the user, but **not the password**: a URL with a password is refused (and never echoed). The database, if given, is only the connection's default database; every database on the server is listed. |
| `user`, `password` | user from the URL | Credentials. The password is never logged. |
| `default_schema` | `default` | The database used for unqualified names when this is the default (first) catalog. Set it: MySQL has no `default` database. |
| `max_connections` | `8` | Connection pool size, per catalog **per node**. |
| `split_min_rows` | `500000` | A table is split once its estimated row count exceeds this value. |
| `max_splits` | `16` | The maximum number of key-range splits per table. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a scan or a metadata lookup waits for a free connection when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | A dynamic filter with more values than this is sent as a `BETWEEN min AND max` range instead of an `IN` list. See [PostgreSQL: cross-source joins](/connectors/postgresql#cross-source-joins), which works the same way. |
| `aggregation_pushdown_enabled` | `true` | Run eligible aggregates in MySQL. See [Aggregate pushdown](#aggregate-pushdown). |
| `topn_pushdown_enabled` | `true` | Run eligible `ORDER BY ... LIMIT` queries in MySQL. See [TopN pushdown](#topn-pushdown). |
| `join_pushdown_enabled` | `false` | Run eligible joins between this catalog's tables in MySQL. See [Join pushdown](#join-pushdown). |
| `ssl_mode` | `prefer` | How connections are encrypted and what is checked. See [Encrypted connections](#encrypted-connections). |
| `ssl_root_cert` | the system's CAs | PEM file with the CA certificates that `verify-full` trusts. Every node reads it from this path. |

`unconstrained_numeric_scale` is a PostgreSQL option. Setting it on a `mysql`
catalog is an error.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`
(`shop-eu` reads `ARNEB_CATALOG_SHOP_EU_PASSWORD`).

As with PostgreSQL, the catalog is registered on the coordinator **and on
every worker**, so every node needs network access to MySQL. The coordinator's
definition is sent to workers; see
[PostgreSQL: configuration](/connectors/postgresql#configuration) for how that
interacts with the cluster secret and runtime catalog changes. A server that
cannot be reached at startup is logged and skipped. Each mounted catalog logs
its effective settings, without the password.

The user needs `SELECT` on the tables it reads. Discovery reads
`information_schema`, which shows each user only what it may access.

Every connection runs `SET time_zone = '+00:00'` and
`SET SESSION net_write_timeout = 600` when it opens. The first makes
`TIMESTAMP` values arrive in UTC; the second keeps the server from dropping a
result that Arneb reads slowly while a join builds its other side.

## Encrypted connections

`ssl_mode` and `ssl_root_cert` work as for PostgreSQL (see
[PostgreSQL: encrypted connections](/connectors/postgresql#encrypted-connections)),
with these differences:

- `verify-ca` is not supported. Use `verify-full`.
- `verify-full` compares the host in `connection_url` with the names in the
  certificate's subject alternative names. The certificates MySQL generates for
  itself at first start have none, so they work with `prefer` and `require`
  only.
- Under `prefer`, a server without TLS, or one whose handshake fails, is
  connected to unencrypted, with a warning in the log. That is decided once,
  when the catalog is mounted.
- TLS parameters in `connection_url` (`require_ssl`, `verify_ca`,
  `verify_identity`, `built_in_roots`) are refused.

## Databases, tables and types

Each MySQL database is a schema of the catalog. `information_schema`, `mysql`,
`performance_schema` and `sys` are hidden. Base tables and views both appear.
An exact name match is tried first, then a unique case-insensitive one, so
`shop.sales.mixedcase` finds `MixedCase`.

| MySQL | Arneb |
|---|---|
| `tinyint` (including `tinyint(1)` / `BOOLEAN`) | TINYINT |
| `tinyint unsigned` | SMALLINT |
| `smallint` / `smallint unsigned` | SMALLINT / INTEGER |
| `mediumint` (signed or unsigned) | INTEGER |
| `int` / `int unsigned` | INTEGER / BIGINT |
| `bigint` / `bigint unsigned` | BIGINT / DECIMAL(20,0) |
| `bit(1)` | BOOLEAN |
| `float` / `double` | REAL / DOUBLE |
| `decimal(p,s)`, p ≤ 38 | DECIMAL(p,s) |
| `char(n)` | CHAR(n) |
| `varchar(n)`, `tinytext`, `text`, `mediumtext`, `longtext` | VARCHAR |
| `enum`, `set`, `json` | VARCHAR |
| `binary`, `varbinary`, `tinyblob`, `blob`, `mediumblob`, `longblob` | VARBINARY |
| `date` | DATE |
| `datetime(p)` | TIMESTAMP(6) |
| `timestamp(p)` | TIMESTAMP(6) WITH TIME ZONE, in UTC |

As in Trino, `tinyint(1)` stays TINYINT rather than becoming BOOLEAN.

A column of any other type, such as `time`, `year`, `bit(n)` with n > 1,
spatial types or `decimal` wider than 38 digits, still appears in the table
schema (as VARCHAR). A query that **reads** it fails with
`column 'x' has unsupported MySQL type 'time'`. A query that selects only other
columns works. A zero or invalid date (`0000-00-00`, which a permissive
`sql_mode` allows) also fails the query, naming the column, rather than being
read as a wrong date.

## Pushdown

Each scan partition runs one `SELECT` as a prepared statement and decodes the
binary-protocol rows straight into Arrow.

- **Projection**: only the referenced columns are selected.
- **Filters**: an `AND` conjunct is added to the remote `WHERE` only when MySQL
  evaluates it exactly as Arneb does: comparisons between a column and a
  literal (or two columns), `IN`, `BETWEEN`, `LIKE`, `IS [NOT] NULL`, and
  `AND` / `OR` / `NOT` over those, on integer, decimal, `date`, `datetime` and
  exact-collation string columns.
- **Limit**: `SELECT … FROM shop.db.t LIMIT n` sends `LIMIT n`, but only when
  every filter was pushed.
- **Dynamic filters** from hash joins are pushed as `IN` lists or compacted
  ranges, as for PostgreSQL.

### Collations

MySQL compares strings by the column's collation. The default,
`utf8mb4_0900_ai_ci`, ignores case and accents, so in MySQL `'abc' = 'ABC'` is
true; `PAD SPACE` collations such as `utf8mb4_bin` ignore trailing spaces, so
`'a' = 'a '` is true. Arneb compares strings exactly. Pushing `c <> 'abc'` to a
case-insensitive column would drop rows Arneb keeps.

So string comparisons and `LIKE` are pushed **only** on `char` / `varchar` /
`text` columns whose collation is `binary` or ends in `_bin` **and** is
`NO PAD`, such as `utf8mb4_0900_bin`. On every other column they run in Arneb
after the scan. The result is the same either way; only the amount of data
read from MySQL differs. To have string filters pushed, give the column (or the
table or database) a `utf8mb4_0900_bin` collation.

### Kept in Arneb

- Anything on string columns with other collations (above).
- String literals containing a backslash: MySQL treats `\` as an escape
  character in literals (unless `NO_BACKSLASH_ESCAPES` is set) and in `LIKE`
  patterns.
- Anything on `enum`, `set`, `json`, `bit(1)` and `timestamp` columns, and on
  `float` / `double` columns.
- Range comparisons on strings, function calls, arithmetic and comparisons with
  a NULL literal.
- `datetime` and `date` literals outside years 1000–9999.

A conjunct kept in Arneb costs transfer, never correctness. To see the SQL
each partition sends, set `RUST_LOG=arneb::rdbms=debug` (the `remote query`
event, which also counts each scan's dynamic filters).

## Aggregate pushdown

With `aggregation_pushdown_enabled = true` (the default), an aggregate
directly over one MySQL table, or over a [pushed join](#join-pushdown), runs in MySQL when MySQL computes exactly what
Arneb would: the same values in the same types. Otherwise the whole aggregate
runs in Arneb. Set it to `false` to always aggregate in Arneb.

Standalone, one statement computes the aggregate. Distributed, one statement
runs per primary-key range and Arneb merges the partial results.

What is pushed:

| Arneb | MySQL statement | Notes |
|---|---|---|
| `COUNT(*)`, `COUNT(col)` | `COUNT(*)`, `COUNT(col)` | for `COUNT(DISTINCT col)` alone, only `GROUP BY col` runs in MySQL |
| `SUM` of `tinyint` … `int` (and `tinyint`/`smallint`/`mediumint unsigned`) | `SUM(col)` | MySQL returns `DECIMAL`; Arneb reads it as BIGINT and fails on overflow, like its own `SUM` |
| `SUM` of `decimal(p,s)`, p < 38 | `SUM(col)` | exact, DECIMAL(38,s) |
| `AVG` of the same integers, standalone only | `AVG(CAST(col AS DOUBLE))` | MySQL's own `AVG` returns `DECIMAL` with four more digits; averaging as DOUBLE matches Arneb. `CAST(… AS DOUBLE)` needs MySQL 8.0.17 or newer: on an older server (the version is read when the catalog connects) `AVG` runs in Arneb |
| `MIN`, `MAX` | `MIN(col)`, `MAX(col)` | on the column types below |
| `BOOL_AND`, `BOOL_OR` of `bit(1)` | `MIN(col + 0)`, `MAX(col + 0)` | NULL when no non-NULL value, like Arneb (`BIT_AND` would return all ones) |
| `GROUP BY` columns, with or without aggregate functions | `GROUP BY col, …` | on the column types below |

`MIN`, `MAX` and `GROUP BY` columns must be integers, decimals, `date`,
`datetime`, `timestamp`, or `varchar`/`text` columns with an exact collation
(`*_bin` or `binary`, `NO PAD`, such as `utf8mb4_0900_bin`). Under any other
collation MySQL would merge `'a'` with `'A'` or `'a '`, or pick a different
minimum. A `GROUP BY` string column must also be no longer, in bytes, than the
server's `max_sort_length` (1024 by default, read when the catalog connects):
MySQL builds its sort keys from that many leading bytes, and some versions
(8.0.19, for one) then group values that differ only after them together. So
`varchar(n)` with up to 1024 bytes (`varchar(256)` in `utf8mb4`) and
`tinytext` are grouped in MySQL, while longer `varchar`, `text`, `mediumtext`
and `longtext` columns are grouped in Arneb. `MIN` and `MAX` compare whole
values and are pushed on any of them. `SUM(bigint)`, `AVG` of decimals, anything on `float`/`double`,
`char(n)`, `enum`, `set`, `json` and binary columns, expressions as arguments,
and `DISTINCT` aggregates run in Arneb; distributed, an `AVG` of a
`decimal(p,s)` with p ≤ 20 pushes its `SUM` and `COUNT`. Every `WHERE` conjunct below the
aggregate must be pushed exactly (see [Pushdown](#pushdown)); otherwise the
aggregate runs in Arneb.

`RUST_LOG=arneb::rdbms=debug` logs each statement as a `remote aggregate` (or
`remote partial aggregate`) event.

## TopN pushdown

With `topn_pushdown_enabled = true` (the default), `ORDER BY … LIMIT n` over
one MySQL table runs in MySQL when every sort key is a column MySQL may group
by (above: integers, decimals, `date`, `datetime`, `timestamp`, exact-collation
strings no longer than `max_sort_length` bytes) and every filter is pushed
exactly. `OFFSET` and computed sort keys
sort in Arneb. Set it to `false` to always sort in Arneb.

MySQL has no `NULLS FIRST` / `NULLS LAST` and sorts NULL first ascending and
last descending. Where the requested order differs (Arneb's default
`ASC NULLS LAST`, or `DESC NULLS FIRST`), the statement leads with a
`col IS NULL` term; a column declared `NOT NULL` needs none.

| Query | Execution |
|---|---|
| Ordered by the single integer primary key | One statement, `ORDER BY pk LIMIT n`, read by one task. |
| Other keys, standalone | One statement returns the first `n` rows. |
| Other keys, distributed | One statement per primary-key range returns up to `n` rows each; Arneb takes the global first `n`. |

`RUST_LOG=arneb::rdbms=debug` logs each statement as a `remote TopN` event.

## Join pushdown

With `join_pushdown_enabled = true`, a join whose inputs are both tables of the
same MySQL catalog runs in MySQL as one statement. A chain of such joins, such
as `region ⋈ nation ⋈ supplier`, becomes one statement too.

It is off by default, unlike for PostgreSQL. The rows are the same either way,
but the speed depends on MySQL's plan: without an index on the join columns,
MySQL may look up one row at a time, and two of the TPC-H queries we measured
at SF1 ran 2.5 to 2.8 times slower pushed. With indexes, one of them ran faster
pushed and the other was still about twice as slow. Turn it on where the join
columns are indexed, and compare your own queries. Arneb pushes:

- `INNER` joins with at least one `a.col = b.col` condition and no other
  equality between the two tables that cannot be such a condition (one on a
  `double` column, or on an expression such as a cast). With one, the whole
  join runs in Arneb, as for
  [PostgreSQL](/connectors/postgresql#join-pushdown). Other conditions
  in the `ON` clause are applied to the joined rows, in MySQL when they are
  pushed exactly (see [Pushdown](#pushdown)) and in Arneb otherwise.
- `LEFT` joins whose `ON` clause has only such equalities and whose right
  table has no filter of its own.

Both columns of an equality must have the same Arneb type, and MySQL's `=` on
them must agree with Arneb's equality:

| Key column | Pushed |
|---|---|
| `tinyint` … `bigint`, signed or unsigned | yes (MySQL compares integers by value) |
| `decimal(p,s)` | yes |
| `date`, `datetime` | yes |
| `varchar` / `text` with an exact collation (`*_bin` or `binary`, `NO PAD`, such as `utf8mb4_0900_bin`), no longer in bytes than the server's `max_sort_length` (1024 by default) | yes |
| longer `varchar` / `text` | no: the same length limit as [`GROUP BY`](#aggregate-pushdown), to be safe |
| `varchar` / `text` with any other collation | no: MySQL would match `'a'` with `'A'`, `'à'` or `'a '` |
| `char(n)` | no: MySQL strips trailing blanks |
| `timestamp` | no: compared through the session time zone; left out to be safe |
| `float`, `double`, `bit`, `enum`, `set`, `json`, binary types | no |

Joins across catalogs (with Hive tables, or with another MySQL or PostgreSQL
catalog) run in Arneb, with dynamic filters pushed into each side's scan.

Arneb runs the join as a derived table, so both sides can have columns with
the same name; MySQL merges the derived table into the outer query:

```sql
SELECT `c1`, `c5` FROM (
  SELECT `t0`.`n_nationkey` AS `c0`, `t0`.`n_name` AS `c1`, …, `t1`.`r_name` AS `c5`, …
  FROM `tpch`.`nation` AS `t0`
  INNER JOIN `tpch`.`region` AS `t1` ON `t0`.`n_regionkey` = `t1`.`r_regionkey`
) AS `j` WHERE …
```

Filters, projections, dynamic filters from joins above it, and
[aggregate pushdown](#aggregate-pushdown) apply to the joined result. TopN is
not pushed over a join. The joined result is split into key ranges like the
largest split table that a `LEFT JOIN` does not fill with NULLs.

`EXPLAIN` shows a pushed join on its scan (`remote join: tpch.nation t0 INNER
JOIN tpch.region t1 ON …`), and `RUST_LOG=arneb::rdbms=debug` logs each
statement in a `remote query` event with `pushed_join=true`.

Arneb's own dynamic filters no longer run between the two sides of a pushed
join.

## Parallel reads

On the coordinator, while planning, Arneb reads the row estimate
(`information_schema.TABLES.TABLE_ROWS`) and primary key of each referenced
table. A table qualifies for splitting when its primary key is a single
integer column (any width except `bigint unsigned`) and its estimate exceeds
`split_min_rows`. Such a table is cut into
`min(max_splits, ceil(rows / split_min_rows))` equal-width key ranges, read in
parallel and, in distributed mode, by the workers. The first and last ranges are
open-ended, so rows inserted after planning are still read exactly once.

InnoDB keeps `TABLE_ROWS` current without `ANALYZE TABLE`, but it is an
estimate and can be far off right after a bulk load.

## MariaDB, StarRocks and Doris

These servers speak MySQL's protocol. Use `type = "mysql"` with their MySQL
port (9030 by default on a StarRocks or Doris frontend). Arneb asks the server
what it is when the catalog connects, logs it (`connected to a MySQL-compatible
server`), and adapts. Everything above holds except for what this section says.

| | MariaDB | StarRocks | Doris |
|---|---|---|---|
| Tested with | 11.8, 10.11 | 4.2 | 4.1 |
| String comparisons pushed | on `utf8mb4_nopad_bin` columns (also `utf8mb4_0900_bin`, its alias in newer versions) | on every `varchar` / `string` column | same as StarRocks |
| `SUM` of `decimal(p,s)` pushed | p < 38 | p ≤ 18 | p ≤ 18 |
| Key-range reads | yes | no, one statement per table | no, one statement per table |

- **StarRocks and Doris compare strings by their bytes**, as Arneb does, so
  the collation rules do not apply. `char(n)` columns are still compared in
  Arneb, because trailing spaces count there.
- **Wide decimal sums stay in Arneb.** StarRocks and Doris sum decimals in 38
  digits and return a wrong number, without an error, when that overflows.
- **A StarRocks or Doris table is read by one connection**, through the
  frontend, whatever its size. Filter or aggregate large tables so that most of
  the work is pushed down.
- **Time limits.** StarRocks cancels a query after `query_timeout` (300 seconds
  by default), Doris after 900. A long scan then fails with the server's error.
  Raise the limit for Arneb's user if you need to.
- **Row estimates** of 0 from StarRocks and Doris count as unknown: they report
  0 for a while after a load.

Types that differ from the table above:

| Type | Arneb |
|---|---|
| StarRocks / Doris `boolean` | TINYINT (reported as `tinyint(1)`) |
| StarRocks / Doris `string` | VARCHAR |
| StarRocks / Doris `largeint`, `array`, `map`, `struct`, `bitmap`, `hll`, `variant`, `ipv4`, `ipv6` | unsupported: reading the column fails |
| MariaDB `json` | VARCHAR (MariaDB stores it as `longtext`) |
| MariaDB `uuid`, `inet4`, `inet6` | unsupported: reading the column fails |

MariaDB's system-versioned tables show their current rows. The databases
`_statistics_` and `__internal_schema` are hidden as well.

A server that is none of the four is treated as MySQL. TiDB and others are not
tested.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against a MySQL catalog fail, and
  nothing is sent to the server.
- **Cancellation drains**: when a query stops reading a MySQL result early (a
  `LIMIT` satisfied by a downstream operator, or a cancelled query), the
  connection reads and discards the rest of the result before it is reused.
- `RIGHT` and `FULL` joins, and TopN over a pushed join, run in Arneb.
- Metadata is read on each query that references a table, with no cache.

## Local environment

`docker compose up -d mysql` starts MySQL 8.4 on `127.0.0.1:3307`
(user and password `arneb`), seeded from `docker/mysql/init` with TPC-H
`nation`/`region` in database `tpch` and type-coverage, collation and split
fixtures in `arneb_test`. The general query log is on
(`/var/lib/mysql/general.log` in the container), so you can see the statements
Arneb sends. TLS is on, with a
certificate for `127.0.0.1` from a CA made at first start; a volume from before
that has to be recreated for the TLS tests.
The bundled Trino has a `mysql` catalog over the same server.

```toml
[[catalogs]]
name = "mysql"
type = "mysql"
connection_url = "mysql://127.0.0.1:3307"
user = "arneb"
password = "arneb"
default_schema = "arneb_test"
```

### Mixed TPC-H layout

The six TPC-H dimension tables can be loaded into MySQL (database
`tpch_mixed`, collation `utf8mb4_0900_bin`) next to the Hive facts, with the
same scale factor and column definitions as the Hive seed:

```bash
docker compose run --rm tpch-seed                       # hive.tpch
docker compose run --rm mysql-tpch-seed                 # mysql.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-mysql.toml
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --layout mixed-mysql --arneb-host-run
```

`benchmarks/tpch/queries-mixed-mysql/` holds the 22 queries with
catalog-qualified names (`qualify_queries.py --remote-catalog mysql`
regenerates them). The same SQL runs on the bundled Trino.

The connector's integration tests run against this server:

```bash
ARNEB_TEST_MYSQL_URL=mysql://arneb:arneb@127.0.0.1:3307 \
  cargo test -p arneb-mysql --test live
```

MariaDB, StarRocks and Doris have services too. The last two are opt-in, because
their images are about 3 GB each:

```bash
docker compose up -d --wait mariadb                          # 127.0.0.1:3308
docker compose --profile starrocks up -d --wait starrocks    # 127.0.0.1:9130, user root
docker compose run --rm starrocks-seed
docker compose --profile doris up -d --wait doris            # 127.0.0.1:9230, user root
docker compose run --rm doris-seed

ARNEB_TEST_MARIADB_URL=mysql://arneb:arneb@127.0.0.1:3308 \
ARNEB_TEST_STARROCKS_URL=mysql://root@127.0.0.1:9130 \
ARNEB_TEST_DORIS_URL=mysql://root@127.0.0.1:9230 \
  cargo test -p arneb-mysql --test compat
```

A test whose variable is not set is skipped.
