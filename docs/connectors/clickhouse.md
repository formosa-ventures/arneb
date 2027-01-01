# ClickHouse

Arneb mounts a ClickHouse server as a **read-only** catalog, so one SQL
statement can join ClickHouse tables with Hive, Iceberg, PostgreSQL, MySQL or
file tables:

```sql
SELECT c.c_mktsegment, count(*) AS views
FROM events.web.page_views v
JOIN datalake.tpch.customer c ON v.customer_id = c.c_custkey
WHERE v.day >= DATE '2026-12-01'
GROUP BY c.c_mktsegment;
```

The column list, and the filters, aggregates and `ORDER BY … LIMIT` that
ClickHouse evaluates exactly as Arneb does, are pushed into ClickHouse. Joins
and everything else run in Arneb.

Arneb uses ClickHouse's HTTP interface and reads results as Arrow.
Tested with ClickHouse 24.8, 25.8 and 26.8.

## Configuration

```toml
[[catalogs]]
name = "events"
type = "clickhouse"
connection_url = "https://clickhouse.internal:8443"
user = "arneb"
password = "..."            # or ARNEB_CATALOG_EVENTS_PASSWORD
default_schema = "web"      # a ClickHouse database
# max_connections = 8
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# aggregation_pushdown_enabled = true
# topn_pushdown_enabled = true
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `http://host:8123` or `https://host:8443`: the HTTP interface, not the native port 9000. It must **not carry credentials**: a URL with a user or password is refused (and never echoed). |
| `user`, `password` | the server's `default` user | Credentials. The password is never logged. |
| `default_schema` | `default` | The database used for unqualified names when this is the default (first) catalog. |
| `max_connections` | `8` | Concurrent queries on ClickHouse, per catalog **per node**. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a scan or a metadata lookup waits when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | A dynamic filter with more values than this is sent as a `BETWEEN min AND max` range instead of an `IN` list. See [PostgreSQL: cross-source joins](/connectors/postgresql#cross-source-joins), which works the same way. |
| `aggregation_pushdown_enabled` | `true` | Run eligible aggregates in ClickHouse. See [Aggregate pushdown](#aggregate-pushdown). |
| `topn_pushdown_enabled` | `true` | Sort `ORDER BY … LIMIT` over one table in ClickHouse. See [TopN pushdown](#topn-pushdown). |

The split and pushdown options of the other databases (`split_min_rows`,
`max_splits`, `join_pushdown_enabled`, `unconstrained_numeric_scale`,
`ssl_mode`, `ssl_root_cert`) are an error on a
`clickhouse` catalog. An `https://` URL is always encrypted, and its certificate
is checked against the system's CAs.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`.

As with PostgreSQL, the catalog is registered on the coordinator **and on
every worker**, so every node needs network access to ClickHouse. A server that
cannot be reached at startup is logged and skipped.

### The ClickHouse user

The user needs `SELECT` on the tables it reads. Discovery reads
`system.databases`, `system.tables` and `system.columns`, which show each user
only what it may access.

Its settings profile must have `readonly = 0` or `readonly = 2`. With
`readonly = 1`, ClickHouse refuses every setting a client sends, and the catalog
fails to load with an error that says so. Arneb itself sends `readonly = 2`
with each query, so it can never write. For example:

```sql
CREATE USER arneb IDENTIFIED BY '...' SETTINGS readonly = 2;
GRANT SELECT ON web.* TO arneb;
```

Other settings Arneb sends make a query fail rather than return part of its
result when the profile has a `limit` or a `break` overflow mode, and give Arneb
up to 10 minutes to read on while a join builds its other side
(`http_send_timeout`). Limits such as `max_execution_time` and
`max_result_rows` stay as the profile has them.

## Databases, tables and types

Each ClickHouse database is a schema of the catalog. `system` and
`information_schema` are hidden. Tables, views, materialized views and
dictionaries all appear. An exact name match is tried first, then a unique
case-insensitive one.

| ClickHouse | Arneb |
|---|---|
| `Bool` | BOOLEAN |
| `Int8` / `UInt8` | TINYINT / SMALLINT |
| `Int16` / `UInt16` | SMALLINT / INTEGER |
| `Int32` / `UInt32` | INTEGER / BIGINT |
| `Int64` / `UInt64` | BIGINT / DECIMAL(20,0) |
| `Float32` / `Float64` | REAL / DOUBLE |
| `Decimal(p,s)`, p ≤ 38 | DECIMAL(p,s) |
| `String`, `FixedString(n)` | VARCHAR |
| `Enum8`, `Enum16`, `UUID`, `IPv4`, `IPv6` | VARCHAR, as ClickHouse prints them |
| `Date`, `Date32` | DATE |
| `DateTime`, `DateTime64(p)` with p ≤ 6 | TIMESTAMP(6) |
| `DateTime64(p)` with p > 6 | TIMESTAMP(9) |
| `DateTime('zone')`, `DateTime64(p, 'zone')` | the same WITH TIME ZONE, in UTC |

`Nullable(T)`, `LowCardinality(T)` and `SimpleAggregateFunction(f, T)` read as
`T`.

**Columns of any other type are hidden**: arrays, maps, tuples, `JSON`,
`AggregateFunction`, 128- and 256-bit integers and decimals wider than 38
digits, among others. They do not appear in the table's schema, and the server
logs a warning that names them the first time the table is used. To read one,
convert it in a ClickHouse view, for example with `toString(tags)`.

- **Text must be UTF-8.** A `String` can hold any bytes. A query that reads
  one that is not valid UTF-8 fails and names the column. Read it through a
  view with `hex(...)`.
- **`FixedString(n)`** keeps its trailing zero bytes, so a two-letter value in a
  `FixedString(3)` is three characters long and is not equal to `'ab'`.
- **A `DateTime` without a time zone** is what ClickHouse shows for it: the
  wall clock in the server's time zone (or in the `session_timezone` of the
  user's profile). One with a time zone of its own is an instant.
- `ALIAS` and `MATERIALIZED` columns appear like any other, also in
  `SELECT *`. `EPHEMERAL` columns do not.

### Duplicate rows

A `ReplacingMergeTree` or `CollapsingMergeTree` table can return rows that
ClickHouse has not merged yet, as it does for a plain `SELECT` in ClickHouse.
Arneb does not add `FINAL`. To get merged rows, read a view defined with
`FINAL`, or set `final = 1` in the user's profile.

## Pushdown

A scan runs one `SELECT … FORMAT ArrowStream`.

- **Projection**: only the referenced columns are selected.
- **Filters**: an `AND` conjunct is added to the remote `WHERE` only when
  ClickHouse evaluates it exactly as Arneb does: comparisons between a column
  and a literal (or two columns), `IN`, `BETWEEN`, `LIKE`, `IS [NOT] NULL`, and
  `AND` / `OR` / `NOT` over those, on boolean, integer, decimal, `String`, date
  and timestamp columns. ClickHouse uses its primary key, partitions and
  skipping indexes for them.
- **Dynamic filters** from hash joins are pushed as `IN` lists or compacted
  ranges, as for PostgreSQL.
- **`LIMIT`** without `ORDER BY` is applied in Arneb and is not part of the remote SQL. Once the
  query has enough rows, Arneb closes the connection, and ClickHouse stops
  reading.

Kept in Arneb:

- Anything on `Float32` / `Float64`, `FixedString`, `Enum`, `UUID`, `IPv4` and
  `IPv6` columns, and on `DateTime64` columns with more than 6 digits.
- Anything on a `DateTime` without a time zone when the server's zone is not
  UTC: a wall clock can repeat an hour. Partition or index on a `Date`, or give
  the column a time zone, to have its filters pushed.
- Range comparisons on strings, `LIKE` patterns with a backslash, comparisons
  between two decimal columns, function calls, arithmetic and comparisons with a
  NULL literal.
- Dates and timestamps outside the years 1900–2299.
- Filters nested more than 200 levels deep, and what goes past 128 KiB of filter
  text: ClickHouse refuses such statements.

A conjunct kept in Arneb costs transfer, never correctness. To see the SQL of
each scan, set `RUST_LOG=arneb::rdbms=debug` (the `remote query` event).

## Aggregate pushdown

With `aggregation_pushdown_enabled = true` (the default), an aggregate directly
over one ClickHouse table or view runs in ClickHouse when ClickHouse computes
exactly what Arneb would: the same values in the same types. Otherwise the whole
aggregate runs in Arneb. Set it to `false` to always aggregate in Arneb, for
example to keep the memory of a `GROUP BY` with many groups off the ClickHouse
server.

| Arneb | ClickHouse statement | Notes |
|---|---|---|
| `COUNT(*)`, `COUNT(col)` | `count()`, `count(col)` | any column; for `COUNT(DISTINCT col)` alone, only `GROUP BY col` runs in ClickHouse |
| `SUM` of integers | `sumOrNull(toDecimal128(col, 0))` | ClickHouse's own integer `sum` wraps around without an error. This one cannot, and a result past `BIGINT` fails the query |
| `SUM` of `Decimal(p, s)` | `sumOrNull(col)`, for p > 18 `sumOrNull(toDecimal256(col, s))` | for the same reason |
| `AVG` of `Int8` … `Int32`, `UInt8`, `UInt16` | `avgOrNull(col)` | distributed, Arneb asks for the `SUM` and the `COUNT` instead, also for a `Decimal(p, s)` with p ≤ 20 |
| `MIN`, `MAX` of integers, decimals, `String`, dates and timestamps | `minOrNull(col)`, `maxOrNull(col)` | |
| `BOOL_AND`, `BOOL_OR` | `minOrNull(col)`, `maxOrNull(col)` | |
| `GROUP BY` columns, with or without aggregate functions | `GROUP BY` the expression a scan reads the column with | every type but `Float32` / `Float64` |

The `OrNull` forms return NULL when there is nothing to aggregate, as Arneb does.

Every filter of the query must run in ClickHouse (see [Pushdown](#pushdown));
otherwise the aggregate runs in Arneb. So do `SUM`, `AVG`, `MIN` and `MAX` of
floats, `AVG` of 64-bit integers and (standalone) of decimals, `MIN` and `MAX` of the types whose
filters stay in Arneb, expressions as arguments (`SUM(a * b)`), and other
`DISTINCT` aggregates.

With `RUST_LOG=arneb::rdbms=debug`, each statement is a `remote aggregate` event.

## TopN pushdown

With `topn_pushdown_enabled = true` (the default), `ORDER BY … LIMIT n` over one
ClickHouse table or view is sorted in ClickHouse, which then sends only `n` rows.
When the sort keys are a prefix of the table's own `ORDER BY`, ClickHouse also
reads only the start (or end) of the table. With an `OFFSET`, ClickHouse sends
the skipped rows too; past 100,000 rows in all, the sort runs in Arneb.

Columns of every type can be sort keys, in any direction and with
`NULLS FIRST` or `NULLS LAST` (NULLs are last unless the query says otherwise).
The order is always Arneb's:

- `Enum`, `UUID`, `IPv4` and `IPv6` sort by the text Arneb reads, as
  `toString(col)`, not by ClickHouse's own order.
- NaN is the largest number. ClickHouse keeps NaN next to the NULLs, so for
  `DESC NULLS LAST` and `ASC NULLS FIRST` the statement sorts by `isNaN(col)`
  first.
- A `DateTime` without a time zone, on a server that is not in UTC, sorts by its
  wall clock.

The query is sorted in Arneb when a sort key is an expression, when a filter
stays in Arneb (see [Pushdown](#pushdown)), and when the sort is above a join or
an aggregate. Rows that are equal on all sort keys have no order among them, so
which of them make the limit can differ from one run to the next. Add a unique
column to the sort keys to fix it.

Set the option to `false` to keep the sort off the ClickHouse server. With
`RUST_LOG=arneb::rdbms=debug`, each statement is a `remote TopN` event.

## Failures and cancellation

ClickHouse starts to answer before it has the whole result. If the query fails
later, Arneb reports ClickHouse's error and fails the query; it never takes the
rows that arrived for the result.

When a query is cancelled, fails, or needs no more rows (a satisfied `LIMIT`),
Arneb closes the connection and ClickHouse stops the query.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against a ClickHouse catalog fail,
  and nothing is sent to the server.
- A table is read as one stream, by one worker in distributed mode.
- Joins between tables of the catalog run in Arneb.
- Metadata is read on each query that references a table, with no cache.

## Local environment

`docker compose up -d clickhouse` starts ClickHouse 26.8 with its HTTP interface
on `127.0.0.1:8124` (user and password `arneb`), seeded from
`docker/clickhouse/init` with TPC-H `nation`/`region` in database `tpch` and
type, comparison and failure fixtures in `arneb_test`. The statements Arneb sends
are in `system.query_log`. The bundled Trino has a `clickhouse` catalog over the
same server.

```toml
[[catalogs]]
name = "clickhouse"
type = "clickhouse"
connection_url = "http://127.0.0.1:8124"
user = "arneb"
password = "arneb"
default_schema = "arneb_test"
```

### Mixed TPC-H layout

The six TPC-H dimension tables can be loaded into ClickHouse (database
`tpch_mixed`) next to the Hive facts, with the same scale factor as the Hive
seed:

```bash
docker compose run --rm tpch-seed                       # hive.tpch
docker compose run --rm clickhouse-tpch-seed            # clickhouse.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-clickhouse.toml
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --layout mixed-clickhouse --arneb-host-run
```

`benchmarks/tpch/queries-mixed-clickhouse/` holds the 22 queries with
catalog-qualified names (`qualify_queries.py --remote-catalog clickhouse`
regenerates them). The same SQL runs on the bundled Trino.

The connector's integration tests run against this server:

```bash
ARNEB_TEST_CLICKHOUSE_URL=http://127.0.0.1:8124 cargo test -p arneb-clickhouse --test live
```
