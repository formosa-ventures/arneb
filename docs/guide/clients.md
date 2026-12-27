# Client Compatibility

Which BI and ELT clients are checked against Arneb, how, and what does not
work yet. The checks run on every pull request in the **Cluster smoke** CI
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
  - A statement the engine cannot plan still gets the old fixed answer:
    the whole first `pg_catalog` table it names (or the whole of
    `information_schema.tables`, `columns` or `schemata` across every
    visible catalog), whatever it asks for. Each
    such answer is logged at `warn` on `arneb::protocol` with its SQL and
    counted in `arneb_pg_catalog_fallbacks_total`.
  - So an `information_schema` statement answered by that fallback lists
    every visible catalog, while the same statement run in the engine
    lists only the session's catalog.
  - Array and correlated-subquery limits (see the expression and function
    pages for the full rules):
    - `array_agg` over `smallint`, `tinyint`, `bytea` and `decimal64`
      values fails at run time.
    - Aggregate `ORDER BY` works in `array_agg` only, and `WITHIN GROUP`
      in `percentile_cont`/`percentile_disc` only. `FILTER` is refused.
    - `unnest` and `generate_subscripts` work only as whole `SELECT`
      items. `generate_subscripts` takes dimension 1 only, and an untyped
      argument is refused.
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
  part of the statement. Describe infers the remaining types. Repeated
  references to the same parameter can use compatible numeric widths.
  Incompatible parameter requirements return SQLSTATE `42P08`. Bind
  rejects missing or extra values with `08P01` before execution.
  A directly projected integer parameter keeps its declared width for
  both text and binary results. Describe infers `int4` for an undeclared
  `generate_subscripts` dimension. Execution still requires dimension 1.
- **Text parameters.** A declared integer requires an integer value.
  For example, sending `1.5` as `int4` returns `22P02`.
- **Exact decimals.** For a parameter declared as PostgreSQL `numeric`
  (OID 1700), pgwire accepts decimal text, exponent notation and binary
  values. It preserves the input scale before applying any SQL cast.
  Precision and scale must fit within 38 digits. Malformed text returns
  `22P02`, malformed binary data returns `22P03` and values outside the
  supported range return `22003`. A `numeric` NaN or infinity returns `0A000`.
- **Binary parameters** support integers, floats, booleans, text, dates,
  timestamps and finite `numeric` values. Send unsupported binary types
  such as `bytea` and `uuid` as text.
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
  format per column. pgJDBC switches a statement to binary results from its
  5th execution on, and tokio-postgres asks for binary always. Binary
  encodings cover `bool`, `int2`/`int4`/`int8`, `float4`/`float8`,
  `numeric`, `text`/`varchar`/`bpchar`, `bytea`, `date`, `timestamp` and
  one-dimensional arrays of these. A result column of another type
  requested in binary is refused with SQLSTATE `0A000` naming the type
  (multi-dimensional arrays, for example); a binary `timestamp` keeps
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
