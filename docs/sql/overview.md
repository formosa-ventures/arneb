# SQL Overview

Arneb supports a broad subset of ANSI SQL. This section documents all supported statements, expressions, and functions.

## Supported Statements

| Statement | Description |
|-----------|-------------|
| [`SELECT`](/sql/expressions) | Query data with filtering, grouping, ordering, and joins |
| `EXPLAIN` | Display the query execution plan |
| `CREATE TABLE` | Create a new table |
| `DROP TABLE [IF EXISTS]` | Remove a table |
| `CREATE TABLE AS SELECT` | Create a table from a query result |
| `INSERT INTO` | Insert rows: `VALUES (...), (...)` or a query, with an optional column list |
| `DELETE FROM` | Delete rows, all of them or those a `WHERE` selects |
| `UPDATE ... SET` | Change rows of [Iceberg tables](/connectors/iceberg#updating-rows) |
| `MERGE INTO` | Add, change and delete rows of [Iceberg tables](/connectors/iceberg#merging-rows) by what they match |
| `COPY ... TO` | Write a query's rows to a Parquet, CSV or JSON file; see [Writing files](/sql/files#writing-files) |

## Writing Tables

`CREATE TABLE`, CTAS, `INSERT`, `DELETE` and `DROP TABLE` write the
`memory` catalog: in-memory tables that live until the server stops.
All of them also write an Iceberg REST catalog with
[`writes_enabled`](/connectors/iceberg#writing), and a Hive catalog with it takes
`INSERT` into and `DELETE` from Iceberg tables. Both take `UPDATE` and `MERGE` of Iceberg
tables, too, which the `memory` catalog does not. Other catalogs (PostgreSQL, files) are read-only, and writing them is an error naming the
catalog.

```sql
CREATE TABLE memory.default.events (id BIGINT NOT NULL, kind VARCHAR, score DOUBLE);
INSERT INTO memory.default.events VALUES (1, 'click', 0.5), (2, 'view', NULL);
INSERT INTO memory.default.events (kind, id) VALUES ('click', 3);   -- score is NULL
INSERT INTO memory.default.events SELECT id + 10, kind, score FROM memory.default.events;
DELETE FROM memory.default.events WHERE score IS NULL;
CREATE TABLE memory.default.kinds AS SELECT kind, count(*) AS n FROM memory.default.events GROUP BY kind;
```

- A table goes in the schema its name gives (`memory.s2.t`, `s2.t`), or
  the default schema; the schema must exist. `CREATE TABLE IF NOT EXISTS`
  and `DROP TABLE IF EXISTS` leave an existing (or missing) table alone.
- `CREATE TABLE` refuses what it cannot do: temporary tables, `DEFAULT`,
  constraints other than `NOT NULL`, options such as `WITH (...)` and
  `PARTITION BY`, and `WITH NO DATA`. For a table without rows, add
  `LIMIT 0` to the query.
- `INSERT` and `DELETE` refuse the clauses of other databases that would
  change what they do: `ON CONFLICT`, `RETURNING`, `INSERT OVERWRITE`,
  `INSERT IGNORE`, `REPLACE INTO`, `INSERT ... BY NAME` or `PARTITION`, and
  `DELETE` with `USING`, `ORDER BY` or `LIMIT`. `DROP TABLE ... CASCADE` is
  accepted, but keeps the views that read the table.
- Inserted values are cast to the table's column types. A value that does
  not fit fails the statement with a data error (`22P02`, `22003`, ...), and
  a `NULL` in a `NOT NULL` column with `23502`. The columns of a table made
  by CTAS all take `NULL`.
- Other failures have PostgreSQL's codes too: an existing table is `42P07`,
  a missing one `42P01`, and a wrong number of values `42601`.
- `DELETE ... WHERE` keeps the rows for which the condition is false or
  `NULL`.
- Over pgwire the result is PostgreSQL's command tag (`INSERT 0 2`,
  `DELETE 1`, `SELECT 3` for CTAS), so `executeUpdate` and friends see the
  row count. Over the Trino protocol the statement reports its `updateType`,
  and DML returns a `rows` column.
- Access rules apply: `INSERT` needs `INSERT` on the table (not `SELECT`),
  `DELETE` needs `DELETE` (and `SELECT` when it has a condition, which reads
  the table), `UPDATE` needs `UPDATE` and `SELECT`, `MERGE` needs `SELECT` and the privilege of
  each of its clauses, and creating or dropping a table needs `OWNERSHIP`
  (see [Access Control](/guide/access-control)).
- Statements are not transactional. `BEGIN`, `COMMIT` and `ROLLBACK` are
  accepted, for drivers that open a transaction by default (psycopg2,
  SQLAlchemy), but do nothing: a write is kept as soon as its statement
  succeeds, and `ROLLBACK` does not undo it. A failed `INSERT` writes
  nothing.
- In the `memory` catalog, a `DELETE` with a condition reads the rows to keep,
  empties the table and writes them back. A row another session inserts in between is lost,
  without an error, so don't run it alongside other writers to the table. In Iceberg tables it
  [does not touch other rows](/connectors/iceberg#deleting-rows).

### Views

`CREATE [OR REPLACE] VIEW name [(columns)] AS query` stores a query under a
name, and `DROP VIEW [IF EXISTS] name` removes it, in the same catalogs that
take `CREATE TABLE`. The query may read any catalog:

```sql
CREATE VIEW memory.default.big_orders AS
SELECT o_orderkey, o_totalprice FROM datalake.tpch.orders WHERE o_totalprice > 400000;

SELECT count(*) FROM memory.default.big_orders;
```

- A view holds no rows: its query runs each time the view is read, as part
  of the statement that reads it. Views may read other views.
- Unqualified names in the query are looked up in the catalog and schema the
  session used when it created the view, whoever reads it later.
- A view keeps the columns it was created with. When a table under it
  changes so that the query gives other columns (a `SELECT *` over a table
  that gained one), reading the view fails with `view ... is stale` until
  `CREATE OR REPLACE VIEW` runs again.
- Creating or dropping a view needs `OWNERSHIP` on it. Reading one needs
  `SELECT` on the view **and** on every table it reads: a view does not give
  access to a table its reader may not read (`SECURITY INVOKER` in Trino and
  PostgreSQL, where the owner's rights are the default).
- Dropping a table leaves the views that read it, which then fail.
- `INSERT`, `DELETE`, `UPDATE` and `MERGE` do not write through a view. Materialized and
  temporary views, `IF NOT EXISTS` and view options are refused.
- `information_schema.tables` and `views`, `pg_class`, `pg_views` and Trino's
  `system.jdbc.tables` list views.
- Like its tables, the views of a server's memory catalog are gone when the
  server stops. A [database on disk](/guide/embedding#databases-on-disk)
  keeps them.

## Query Capabilities

Arneb supports the following query features:

- **Joins**: INNER, LEFT, RIGHT, FULL OUTER, CROSS, and semi-joins
- **Aggregations**: GROUP BY with HAVING, `GROUP BY ROLLUP`, `CUBE` and `GROUPING SETS` with `GROUPING(...)`, `FILTER (WHERE ...)`, aggregate functions (COUNT, SUM, AVG, MIN, MAX, BOOL_AND, BOOL_OR, ARRAY_AGG with DISTINCT and ORDER BY, APPROX_DISTINCT, APPROX_PERCENTILE, MAX_BY, MIN_BY, ARBITRARY, COUNT_IF, LISTAGG, and the variance family STDDEV, STDDEV_SAMP, STDDEV_POP, VARIANCE, VAR_SAMP, VAR_POP)
- **Subqueries**: Scalar, IN, and EXISTS subqueries
- **Arrays**: `ARRAY[...]` literals, `'{...}'::type[]` casts, `= ANY` / `<> ALL`, `UNNEST` in `FROM` (also of maps and arrays of structs) and in the SELECT list, `GENERATE_SUBSCRIPTS`, and array parameters and results over pgwire — see [Arrays](/sql/advanced#arrays)
- **CTEs**: Common Table Expressions via `WITH` clauses, also [recursive](/sql/advanced#recursive-queries) ones
- **Set Operations**: UNION ALL, UNION, INTERSECT, EXCEPT, and `VALUES` lists
- **Window Functions**: ROW_NUMBER, RANK, DENSE_RANK, PERCENT_RANK, CUME_DIST, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE (with `IGNORE NULLS`), and aggregate window functions with PARTITION BY and ORDER BY, plus `ROWS` frames (`6 PRECEDING`, `CURRENT ROW`, `UNBOUNDED FOLLOWING`, ...) and the `WINDOW` clause — see [Window Functions](/sql/advanced#window-functions)
- **Time travel**: `FROM orders FOR VERSION AS OF 123` and `FROM orders FOR TIMESTAMP AS OF TIMESTAMP '2026-12-01 09:00:00'` read an earlier state of an Iceberg table — see [Time Travel](/connectors/iceberg#time-travel)
- **Reading files**: `read_parquet('data/*.parquet')`, `read_csv('x.csv', delim => ';')` and `FROM 'data/x.parquet'` query Parquet and CSV files on local disk or an object store without registering a table — see [Reading Files](/sql/files)
- **Ordering and Limiting**: ORDER BY (including on aliases and aggregates), LIMIT, OFFSET (any constant integer expression, such as `LIMIT $1::INTEGER` from a driver; not a column), and `FETCH FIRST n ROWS ONLY`, which is `LIMIT n`

A clause of another SQL dialect that Arneb does not run is an error
(`0A000`), never ignored: `QUALIFY`, `TABLESAMPLE`, `SELECT TOP`,
`SELECT * EXCEPT` / `EXCLUDE` / `REPLACE`, `LIMIT ... BY`, `LIMIT 5, 10`,
`FETCH FIRST ... WITH TIES`, `FOR UPDATE`, `SELECT INTO` and others. Hints (`/*+ ... */`) are ignored.

`EXPLAIN` prints the plan as text. It takes `ANALYZE`, also as
`EXPLAIN (ANALYZE)`, and `VERBOSE`, which changes nothing; other options,
such as `FORMAT JSON` or `TYPE DISTRIBUTED`, are refused.

## Session Settings

PostgreSQL clients can set the schema used for unqualified table names, per connection:

```sql
SET search_path = tpch;             -- a schema in the default catalog
SET search_path TO datalake.tpch;   -- catalog.schema
SHOW search_path;
RESET search_path;                  -- back to the server default
```

- Like Trino, Arneb has one current schema: the first entry that names an existing schema is used. If none does — for example PostgreSQL's default `"$user", public`, or `public`, which Arneb doesn't have — the server's default schema is kept, so tools that send these keep working.
- The setting lasts for the rest of the connection, including `SET LOCAL`.
- Fully qualified names (`catalog.schema.table`) are always resolved as written.

Trino clients set the catalog and schema with `USE` instead; see [Trino Clients](/guide/trino-clients#session-statements).

### Statement timeout

```sql
SET statement_timeout = '30s';      -- also 30000 (ms), '2min', '1h'; 0 = off
SHOW statement_timeout;             -- 30s
RESET statement_timeout;            -- back to the server default
```

A statement still running when the timeout expires (counting any time spent
waiting in the admission queue, as in PostgreSQL) is cancelled on every
node and fails with `ERROR 57014 canceling statement due to statement
timeout`; the connection stays usable. An invalid value is `22023`. The
server default is `[admission] statement_timeout`
([Admission Control](/guide/configuration#admission-control)).

### Cancelling a statement

A client's cancel request (psql's Ctrl-C, JDBC's `Statement.cancel`, the
stop button in Metabase or DBeaver) cancels the statement running on that
connection on every node, the same way a timeout does. It fails with
`ERROR 57014 canceling statement due to user request`, and the connection
stays usable. Each connection gets its own random cancel key at startup,
so a request only reaches the connection that issued the key. A request
that arrives while the connection is idle does nothing.

### Resource errors

| SQLSTATE | Meaning |
|---|---|
| `53200` | The query exceeded its per-node memory limit (`query_max_memory_per_node`). |
| `53000` | The admission queue is full (`max_queued_queries`). |
| `57014` | The statement timed out (`statement_timeout`). |

### Data errors

A value the query computes that its type cannot hold is a data error, with
the code PostgreSQL (pgwire) or Trino (Trino protocol) gives the same
failure. It is the same whether the planner folds the expression or a worker
evaluates it. [`TRY`](/sql/functions#try) turns any of these into `NULL`.

| SQLSTATE | Trino `errorName` (`errorCode`) | Example |
|---|---|---|
| `22003` | `NUMERIC_VALUE_OUT_OF_RANGE` (19) | `CAST(300 AS TINYINT)`, `CAST(infinity() AS INTEGER)`, an INTEGER `+` that overflows, a BIGINT `SUM` that overflows, a DECIMAL result too wide for its type |
| `22003` | `INVALID_CAST_ARGUMENT` (9) | `CAST(nan() AS INTEGER)`: PostgreSQL calls it out of range, Trino an invalid cast argument (`Cannot cast double NaN to integer`) |
| `22P02` | `INVALID_CAST_ARGUMENT` (9) | `CAST('abc' AS INTEGER)`, `int_col = 'abc'`, `sqrt('abc')`, and a numeric string too large for the type, `CAST('99999999999' AS INTEGER)` (see below) |
| `22007` | `INVALID_CAST_ARGUMENT` (9) | `CAST('2024-13-45' AS DATE)`, `year('2024-13-45')` |
| `22012` | `DIVISION_BY_ZERO` (8) | `x / 0`, `x % 0` on integers |
| `22023` | `INVALID_FUNCTION_ARGUMENT` (7) | `NTILE(0)`, `NTH_VALUE(x, 0)`, a negative or NULL `offset` of `LAG` / `LEAD` |

A string that is a number too large for the target type is `22P02` here,
where PostgreSQL reports `22003`. The cast library gives the same error for a
string that does not parse and one that parses but does not fit, so Arneb
cannot tell them apart. Trino reports both as `INVALID_CAST_ARGUMENT`, as
Arneb does. A quoted integer next to a number is read by the planner, so
`int_col = '99999999999'` is `22003`.

## Further Reading

- [Expressions](/sql/expressions) — operators, CASE, CAST, LIKE, and more
- [Functions](/sql/functions) — all 115 built-in scalar functions (Trino-compatible)
- [Advanced](/sql/advanced) — CTEs, window functions, set operations
- [Reading Files](/sql/files) — `read_parquet`, `read_csv` and `FROM 'path'`
