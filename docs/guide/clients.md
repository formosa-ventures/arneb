# Client Compatibility

Which BI and ELT clients are checked against Arneb, how, and what does not
work yet. The checks in the table below run on every pull request in the **Cluster smoke** CI
job (`scripts/client-smoke/run.sh`): a coordinator and two workers on TPC-H
SF1 Parquet, with the client versions pinned in
`scripts/client-smoke/requirements.txt`.

## Checked in CI

| Client | Protocol | What is checked |
|---|---|---|
| psycopg2 2.9 | pgwire | Default (non-autocommit) mode: statements inside `BEGIN … COMMIT`, a bound parameter, `version()` |
| psycopg 3.3 | pgwire | Server-side parameters (integers, floats, booleans, dates and timestamps sent in binary) |
| `trino-python-client` 0.340 (DB-API) | Trino | `SHOW CATALOGS`, `current_catalog` / `current_schema`, an upper-case table name |
| SQLAlchemy 2.1 Trino dialect (Superset's path) | Trino | Inspector: schemas, tables, columns, keys, indexes, table comment; a reflected table queried with `GROUP BY` / `ORDER BY` / `LIMIT` |
| dbt-trino 1.10 | Trino | `dbt debug`, `dbt test` (not-null, unique, relationships, accepted-values tests on sources and an ephemeral model), `dbt show`, `dbt docs generate` |
| SQLAlchemy 2.1 postgresql dialect (psycopg2 and psycopg 3) | pgwire | Inspector: schemas, tables, `has_table`, views, columns, primary key, foreign keys, indexes, unique and check constraints (the last five empty, because Arneb has none); `Table(..., autoload_with=engine)` queried with `GROUP BY` / `ORDER BY` / `LIMIT`; no `pg_catalog` fallback answer is counted. Also checks that arrays needing quotes round-trip through psycopg 3 |
| dbt-postgres 1.11 | pgwire | `dbt debug`, `dbt test`, `dbt show`, `dbt docs generate` (the same project as dbt-trino) |

SQLAlchemy's postgresql dialect is checked from 2.0 to 2.1. CI pins 2.1
(2.1.10 when last checked by hand, on Python 3.11). SQLAlchemy 2.0 (2.0.59,
the newest release a Python 3.9 venv installs) was checked by hand with
psycopg2 2.9 and psycopg 3.2: the same inspector calls and `Table(...,
autoload_with=engine)`. The `pg_reflection` protocol test replays the
statements where 2.0 differs from 2.1: its columns statement and the domain
and enum lookups it runs on every `get_columns`. SQLAlchemy 1.4 (1.4.54,
psycopg2 2.9) was checked by hand with the same inspector calls and
`Table(..., autoload_with=engine)`, with no `pg_catalog` fallback answer;
the `pg_reflection` protocol test replays the statements its inspector
sends.

The same job checks the 22 TPC-H queries against DuckDB and runs 5 rounds of
20 concurrent queries with the admission cap lifted, failing on any error.

Superset itself and Metabase are not started in CI. Superset reaches Trino
through the SQLAlchemy dialect checked above. Metabase is checked by hand
over pgwire ([below](#metabase)); in CI, the `metabase_corpus` protocol test
runs every statement Metabase sent during that check. Metabase's Trino
driver uses the Trino JDBC driver; the `system.jdbc` tables its metadata
queries read are covered by the protocol test suite, but that driver has
not been run against Arneb.

## Arrow Flight SQL

Enable the [Flight SQL listener](/guide/configuration#arrow-flight-sql)
on a standalone node or coordinator. These examples assume port `32010`.
Port `9090` is reserved for internal cluster RPC.

| Driver checked in Linux CI | Coverage |
|---|---|
| Python ADBC Flight SQL 1.8.0 with PyArrow 20.0.0 | Ordinary and prepared reads, parameter binding, reuse, catalog and column discovery |
| Flight SQL JDBC 20.0.0 with JDK 21 | Ordinary and prepared reads, empty results, parameter binding, reuse, JDBC catalog and column metadata |

Both drivers run against the listener on loopback, once anonymously and
once with password authentication and a trusted test CA. Arneb uses Trino
SQL semantics. Each statement must be a single read-only query. Transactions, writes and bulk ingestion
are unsupported. Enable autocommit in clients that start transactions.

Use `?` or numbered `$1` placeholders in a prepared read. Use one style per
statement. Send one Arrow batch with one row through `DoPut` before execution.
A new upload clears the previous binding. Bind again after a failed upload.
Only one upload can run per handle. An overlapping upload returns `ABORTED`
and leaves the first upload in progress.
Each upload and the resulting SQL are limited to 2 MiB, with at most 1,024
parameters.

Flight SQL and pgwire use the same SQL tokenizer for numbered parameters.
The highest index determines the number of slots. Repeated references to
`$1` share one value. Quoted text, quoted identifiers and comments do not
add slots.

Comparisons, arithmetic and the integer precision argument of `ROUND`
determine the input type before the planner considers direct casts. For example,
`SELECT CAST($1 AS VARCHAR), $1 + 1` takes a numeric input in either
column order. When only direct casts supply a type, the first one sets the
input type. Incompatible requirements return SQLSTATE `42P08` and Flight SQL
reports `INVALID_ARGUMENT`. In `SELECT CAST($1 AS VARCHAR), ROUND(1.2345, $1)`,
binding the integer 2 returns the text `'2'` and the decimal `1.2300`.

For two unconstrained operands in a comparison or arithmetic expression,
Flight SQL suggests `Int64` at preparation. Other unconstrained parameters
default to `Utf8`. These defaults let drivers allocate input columns. The
server uses the uploaded Arrow types on each bind. For example, `? < ?`
returns true for integers 2 and 10 and false for strings "2" and "10".
An uploaded floating-point value in `? + 1` retains its fractional part.
When the result type depends on a parameter, use the schema returned by
`GetFlightInfo` after binding, or specify an explicit cast for a fixed type.

All supported parameter types accept nulls, including Arrow `Null` values.

| Parameter | Supported Arrow types |
|---|---|
| Boolean | `Boolean` |
| Integer | `Int8`, `Int16`, `Int32`, `Int64` |
| Floating point | `Float32`, `Float64` |
| Text | `Utf8`, `LargeUtf8`, `Utf8View` |
| Binary | `Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary` |
| Date | `Date32` |
| Timestamp | `Timestamp` without a time zone |
| Decimal | `Decimal128` with a nonnegative scale |

Timestamp and decimal parameters also accept text values such as
`2020-01-01 01:02:03` and `12.34`. Decimal parameters accept `Int32` and
`Int64` inputs. For a parameter with a provisional type, unsigned integers up
to 32 bits bind as `BIGINT`, and `UInt64` binds as `DECIMAL(20,0)`.

Table names follow the catalog's visibility rules. For example, a user with
only `INSERT` can see a table name. When the driver asks for column schemas,
Flight SQL returns only matching tables the user can read. This also applies
to column discovery through `information_schema.columns`. Query
`system.runtime.queries` to inspect queries visible to the current user.
Query virtual metadata and regular tables in separate statements.

### Python ADBC

Install `adbc-driver-flightsql` and `pyarrow`. For an anonymous local server
without TLS, read one Arrow batch at a time with the DB-API driver.

```python
import adbc_driver_flightsql.dbapi as db

with db.connect("grpc://127.0.0.1:32010", autocommit=True) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS n")
        for batch in cur.fetch_record_batch():
            print(batch)
```

For password authentication, pass the user, password and PEM contents
through the driver options and use a host covered by the server certificate.

```python
import os
from pathlib import Path
import adbc_driver_flightsql.dbapi as db

options = {
    "username": os.environ["ARNEB_USER"],
    "password": os.environ["ARNEB_PASSWORD"],
    "adbc.flight.sql.client_option.tls_root_certs": Path("ca.crt").read_text(),
}
with db.connect("grpc+tls://localhost:32010", db_kwargs=options, autocommit=True) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS n")
        print(cur.fetch_arrow_table())
```

### Java JDBC

Put the `org.apache.arrow:flight-sql-jdbc-driver:20.0.0` jar on the classpath.
Version 18.3.0 can report each column twice when a query returns no rows.
On JDK 21, start Java with `--add-opens=java.base/java.nio=ALL-UNNAMED`.
The JDBC driver takes a CA file path.

```java
var options = new java.util.Properties();
options.setProperty("useEncryption", "true");
options.setProperty("tlsRootCerts", "/etc/arneb/ca.crt");
options.setProperty("user", System.getenv("ARNEB_USER"));
options.setProperty("password", System.getenv("ARNEB_PASSWORD"));
try (var conn = java.sql.DriverManager.getConnection(
         "jdbc:arrow-flight-sql://localhost:32010/", options);
     var stmt = conn.prepareStatement("SELECT 1 AS n");
     var rows = stmt.executeQuery()) {
    while (rows.next()) System.out.println(rows.getLong("n"));
}
```

For anonymous local use without TLS, connect to
`jdbc:arrow-flight-sql://127.0.0.1:32010/?useEncryption=false` without credentials.

### Sessions and results

The driver exchanges a username and password for a bearer session over TLS.
Sessions last one hour. A password change, user removal or `CloseSession`
invalidates the session. Clients that set gRPC metadata directly can send
`Authorization: Bearer <API token>` over TLS on each RPC. The server checks
the token on every call. Keep the same connection for handles and tickets.
Prepared handles expire after 15 minutes. Close them when finished.
Anonymous handles belong to one connection and expire when it closes.

To override the defaults for a request, set the gRPC metadata fields
`x-arneb-catalog`, `x-arneb-schema` and `x-arneb-statement-timeout` (for
example, `5s`). Send the same settings on preparation and execution. The
server timeout still applies when the request specifies a longer duration.

`GetFlightInfo` waits for admission and planning. The statement deadline
includes that wait and result delivery. Each execution returns one ticket
that only the submitting session can use. Fetch it within 30 seconds. A stream
idle for 60 seconds expires. Each service accepts up to 128 outstanding
queries, including at most 16 per authenticated user or per anonymous
connection ([configurable](/guide/configuration#arrow-flight-sql)). Password sessions and direct API tokens share the user's quota.
A listener allows 1,024 password sessions, up to 64 per user. At a limit, a
new login replaces the least recently used session with no open connection,
because some drivers, such as JDBC, close without ending their session. The
login is refused only when every session has an open connection. A connection
that logs in several times without `CloseSession` keeps all those sessions
until it closes. Prepared
statements are limited to 64 per session, 256 per authenticated user and
4,096 per listener. TLS handshakes time out after 10 seconds. At 512 pending
handshakes, one from the address with the most of them gives way to a new
connection (an IPv6 /64 counts as one address).

Results arrive in messages of up to 2 MiB. A larger row is sent in a message of
its own, up to `max_row_bytes` (16 MiB by default). ADBC accepts messages of
16 MiB unless `adbc.flight.sql.client_option.with_max_msg_size` is set. Other
gRPC clients can have a lower limit: Rust's tonic stops at 4 MiB.

If a worker fails midstream, discard
partial results before resubmitting the query. See [metrics](/guide/observability#flight-sql).

## Metabase

Checked by hand with Metabase v0.64.8.3 and its built-in **PostgreSQL**
driver (pgJDBC), on the client-smoke cluster (a coordinator and two workers
on TPC-H SF1). The steps and scripts are in
`scripts/client-smoke/metabase/README.md`.

### Connecting

Add a database of type **PostgreSQL**:

| Setting | Value |
|---|---|
| Host, Port | The coordinator and its pgwire port (`5432` by default) |
| Database name | Any name; Arneb does not use it (see below) |
| Username, Password | An Arneb user, if [authentication](/guide/configuration#authentication) is on; otherwise any user name |
| Use a secure connection (SSL) | Off, unless pgwire [TLS](/guide/configuration#tls) is configured |
| Additional JDBC connection string options | None needed: pgJDBC's defaults work, binary results included |
| Schemas | All, or the schemas to show |

One Metabase database shows one Arneb catalog: the session's catalog, which
is the server's default (`current_database()` returns its name).
`information_schema` and `pg_catalog` describe only the session's catalog,
as PostgreSQL's describe only the current database. A client that issues
`SET search_path TO catalog.schema` sees that catalog instead. Metabase
sends no `SET search_path`, so it always shows the default catalog.

### What works

With pgJDBC's default settings, Metabase's sync finds all 8 TPC-H tables and
61 columns, with the same Metabase types (`base_type`) and database types
as against PostgreSQL 17 holding the same DDL, and no statement is answered
by the `pg_catalog` fallback. These work, with the same results as DuckDB
on the same data apart from the day-of-week and decimal-average gaps below:
- native SQL questions, including a `{{variable}}` parameter;
- table preview, count, sum, average, min, max, standard deviation,
  distinct count, median (`percentile_cont`);
- grouping by month, year, quarter of year, week and a numeric binning;
- date range and relative date filters ("last 30 years"), `contains` and
  `starts with`;
- sorting by an aggregate with a limit, custom expressions (arithmetic,
  `CASE`, string functions, `datetime-diff`, `get-year`), cumulative count,
  explicit joins and nested questions;
- filter drop-downs (field values) and the x-ray of a table.

The SQL features this needed are general and documented in
[Expressions](/sql/expressions) (regex operators, intervals, `date - date`,
subscripts, field access, untyped literals) and
[Functions](/sql/functions) (`format`, `percentile_cont`/`percentile_disc`,
`current_schemas`, `col_description`).

### Known gaps

- **Day of week is ISO.** `EXTRACT(DOW ...)` follows Trino (Monday = 1 …
  Sunday = 7), not PostgreSQL (Sunday = 0), so Metabase's "day of week"
  grouping labels Sunday as day 8 instead of day 1. The counts per day are
  right.
- **Averages of decimals keep the column's scale** (Trino's rule), so
  Metabase shows `151219.54` where PostgreSQL shows `151219.5376…`.
- **No constraints in the catalog.** Primary and foreign
  keys are always empty, so Metabase finds no keys and no table
  relationships; set them in the table metadata settings.
- **No row counts.** `pg_stat_user_tables.n_live_tup` is 0, so Metabase
  shows no estimated row counts.
- **Regular expressions are Rust's `regex` syntax.** POSIX-only syntax
  (back-references, look-around) in a native question or a regex filter is
  refused.
- **One-part intervals only.** `INTERVAL '1 day 2 hours'` and
  `INTERVAL '...' DAY TO SECOND` are refused; `INTERVAL '-30 year'` and
  `INTERVAL '3' MONTH` work.
- **Medians and percentiles run on one node.** `percentile_cont` and
  `percentile_disc` buffer every value of a group on one node. The buffered
  values count against the query memory pool, so a median too large for it
  (Metabase's "Median" over a big table) fails with a memory-limit error
  (SQLSTATE 53200) rather than exhausting the node; they do not spill.
- **Column names of unaliased expressions** are the expression's text
  (`upper(n_name)`, `1 + 1`), where PostgreSQL uses the function name or
  `?column?`. Metabase aliases every column it generates, so this only shows
  in native questions.

## Not supported yet

- **Read-only.** dbt models can be `ephemeral` only: `table`, `view` and
  `incremental` need `CREATE TABLE AS` / `CREATE VIEW` on a writable
  connector. `dbt seed` and snapshots need writes too.
- **PostgreSQL catalog introspection** is partial.
  - pgwire identifies catalog reads by table references. Names in comments,
    string literals and bound values do not trigger metadata queries.
    Spaces and comments between identifiers are allowed, including in
    `system . runtime . queries`.
  - `version()` and `pg_catalog.version()` call the same scalar function.
    Queries such as `SELECT version()::text LIMIT 1` return the PostgreSQL
    compatibility version, platform and Arneb version. Both `SELECT version()`
    and `SELECT pg_catalog.version()` name the column `version` by default.
  - Over pgwire, `pg_catalog` reads run in the engine over tables that
    describe the session's catalog: `pg_namespace`, `pg_class`,
    `pg_attribute`, `pg_type`, `pg_database`, `pg_roles`, `pg_am` and
    `pg_tablespace`. `pg_depend`, `pg_description`, `pg_attrdef` and
    `pg_constraint` are there too, always empty.
  - `information_schema` reads run in the engine the same way, over
    `schemata`, `tables`, `columns`, `views`, `table_constraints` and
    `key_column_usage`, and can join `pg_catalog` tables. They describe the
    session's catalog only (PostgreSQL's current database; set
    `search_path` to `catalog.schema` to switch). `columns` reports
    PostgreSQL's `data_type` and `udt_name` spellings. `views` lists the
    views made with `CREATE VIEW`; those of a PostgreSQL or MySQL catalog
    are a `BASE TABLE`, as their tables are. `table_constraints` and
    `key_column_usage` are always empty.
  - These work: joins, filters, unqualified names, `'name'::regclass`,
    `= ANY (ARRAY[...])`, and the
    [catalog functions](/sql/functions#postgresql-catalog-functions).
  - Reflection queries from SQLAlchemy's postgresql dialect run in the
    engine, with `ARRAY[...]`, `array_agg`, `unnest`, `generate_subscripts`,
    `json_build_object` and correlated subqueries in the `SELECT` list (see
    [Expressions](/sql/expressions) and [Functions](/sql/functions)). Over
    `pg_catalog`, `pg_index`, `pg_inherits`, `pg_sequence`, `pg_collation`
    and `pg_opclass` are empty, and `current_setting()` answers a fixed set
    of settings.
  - The catalog snapshot and `system.runtime.queries` are read-only.
    Writes such as `INSERT ... SELECT` and `CREATE TABLE AS` that read
    these tables fail. Arneb reports `42501` when the snapshot rejects
    a write. Missing columns (`42703`), missing tables (`42P01`) and
    execution errors keep their original SQLSTATE.
  - If the engine reports a parse error or an invalid or unsupported
    expression, pgwire can return a whole table. The first token after
    comments must be `SELECT`, and the router must have identified a
    schema-qualified reference to a supported table.
    For example, `pg_catalog.pg_class` can trigger this fallback, while
    `pg_class` alone preserves the error. A reference to a visible CTE
    named `pg_class` resolves to the CTE.
  - Fallback priority is independent of the order tables appear in SQL.
    Within `pg_catalog`, the order is `pg_type`, `pg_class`, `pg_attribute`,
    `pg_namespace`, then `pg_database`. For example, psql's `\dp` lists
    relations even though its column privileges subquery mentions
    `pg_attribute` before `pg_class`.
  - The `information_schema` fallbacks have lower priority and cover
    `tables`, `columns` and `schemata` in that order. They include every
    visible catalog, while the same query run in the engine lists only
    the session's catalog.
  - Each fallback is logged at `warn` on `arneb::protocol` with its SQL
    or prepared statement template and counted in
    `arneb_pg_catalog_fallbacks_total`.
  - Array and correlated-subquery limits (see the expression and function
    pages for the full rules):
    - `array_agg` over `smallint`, `tinyint`, `bytea` and `decimal64`
      values fails at run time.
    - Aggregate `ORDER BY` works in `array_agg` only, and `WITHIN GROUP`
      in `percentile_cont`/`percentile_disc` only. `FILTER` is refused.
    - In a `SELECT` list, `unnest` and `generate_subscripts` work only as
      whole items; `unnest` also works in `FROM`. `generate_subscripts` takes dimension 1 only.
    - A correlated subquery in the `SELECT` list needs at least one
      equality correlation. A correlated subquery over a CTE, a derived
      table or `LATERAL`, or correlated through two levels, is refused.
    - A `smallint` column compared with a literal is widened, so the
      comparison is not pushed into the connector.
  - A query that mixes `pg_catalog` tables with your own tables cannot see
    your tables.
- **Several statements in one simple-query message** (`BEGIN; SELECT 1;
  COMMIT`) are refused; drivers send them one at a time.
- **`JOIN … USING`** works with `INNER` and `LEFT` joins. `RIGHT` / `FULL`
  joins with `USING`, and `NATURAL JOIN`, are refused.
- **Prepared statements.** Parse can declare parameter types for all or
  part of the statement. Describe infers the remaining types from other
  operands in comparisons (including `IN` and `BETWEEN`), `CASE`,
  `COALESCE`, `GREATEST`, `LEAST` and array constructors. Set operations
  and `VALUES` use the corresponding column in other branches or rows.
  Array subscripts take integers. In `$1 IN ($2) AND $1 = 1`, both
  parameters take the integer type regardless of condition order.
  Without a stronger type constraint, arithmetic expressions such as
  `$1 + $2` and `-$1` use `numeric`. This default also applies to
  parameters compared with those operands.
  Repeated references to the same parameter can use compatible numeric widths.
  Incompatible parameter requirements return SQLSTATE `42P08`. Bind
  rejects missing or extra values with `08P01` before execution.
  For `system.runtime.queries`, Describe uses the table schema. Execute
  reads the query history visible to the current user at execution time.
  Direct projections of integer and `numeric` parameters keep their
  declared or inferred type in text and binary results, including NULLs.
  Explicit casts keep their own result type.
  Describe infers `int4` for an undeclared
  `generate_subscripts` dimension. Execution still requires dimension 1.
- **Text parameters.** When Describe infers a string type or defaults to
  `text`, Bind preserves the original string. For example, `SELECT $1`
  with the text value `017` keeps the leading zero.
  Declared and inferred integer types require integer values. For
  example, sending `1.5` as `int4` returns `22P02`. For
  `CAST($1 AS regclass)` or `$1::regclass`, an undeclared parameter accepts
  a relation name such as `pg_catalog.pg_constraint`.
- **Exact decimals.** For a parameter declared or inferred as PostgreSQL `numeric`
  (OID 1700), pgwire accepts decimal text, exponent notation and binary
  values. It preserves the input scale before applying any SQL cast.
  Precision and scale must fit within 38 digits. Malformed text returns
  `22P02`, malformed binary data returns `22P03` and values outside the
  supported range return `22003`. A `numeric` NaN or infinity returns `0A000`.
- **Binary parameters** support integers, floats, booleans, text, `bytea`,
  dates, timestamps and finite `numeric` values. Send unsupported binary
  types such as `uuid` as text.
- **`bytea` parameters** in text format take PostgreSQL's hex form
  (`\x6162`) or its escape form (`ab\000`). Malformed text returns `22P02`.
  `'\x6162'::bytea`, which psycopg2 writes for `bytes`, reads the same forms.
  `bytea[]` parameters, as in `checksum = ANY ($1)`, work in both formats.
- **Float parameters.** For a parameter declared as `float4` or `float8`,
  `SELECT $1` returns the same type. In `SELECT $1 + $2`, a single declared
  float type determines the other parameter's type and the result type.
  Bind uses that precision for both text and binary operands.
  An explicit cast leaves the parameter's input type unchanged.
  Text and binary inputs preserve negative zero and accept `NaN`,
  `Infinity` and `-Infinity`. A finite text
  value that rounds to infinity or a nonzero value that rounds to zero
  returns SQLSTATE `22003`. Invalid float text returns `22P02`.
  When comparing a `float8` parameter with a `decimal` column or inserting
  it into one, the input is a double-precision value. For example, `0.1`
  has already been rounded to binary floating point before conversion.
- **Result formats.** Over the extended protocol, each result column comes
  back in the format the client asked for in Bind: text, binary, or one
  format per column. For both parameters and results, the supported format
  codes are text (`0`) and binary (`1`). An unsupported code returns SQLSTATE
  `22023` at Bind for parameters and at Execute for results.
  pgJDBC switches a statement to binary results from its
  5th execution on, and tokio-postgres asks for binary always. Binary
  encodings cover `bool`, `int2`/`int4`/`int8`, `float4`/`float8`,
  `numeric`, `text`/`varchar`/`bpchar`, `bytea`, `date`, `timestamp` and
  arrays of these. Structs, maps and arrays of nested values are `json`
  (see [Nested values in results](/sql/expressions#nested-values-in-results)),
  whose binary form is its text. A result column of another type
  requested in binary is refused with SQLSTATE `0A000` naming the type; a binary `timestamp` keeps
  microseconds, as PostgreSQL does. The simple query protocol is always
  text.

## Running it locally

```bash
python3 -m venv .venv && .venv/bin/pip install -r scripts/client-smoke/requirements.txt
.venv/bin/python scripts/k8s-smoke/gen_tpch.py /tmp/tpch 1
cargo build --release --bin arneb
PYTHON=.venv/bin/python scripts/client-smoke/run.sh /tmp/tpch
```

The cluster listens on pgwire `15432`, Trino `18080` and the Web UI `16432`
(`PG_PORT` / `TRINO_PORT` change them), and stops when the script exits.
`scripts/client-smoke/cluster.sh start DATA_DIR RUN_DIR` starts the same
cluster on its own for manual testing.
