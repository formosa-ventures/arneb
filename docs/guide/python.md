# Python

The `arneb` Python package runs Arneb's engine inside a Python process, with
no server, and talks to a remote Arneb server with the same calls.

```python
import arneb

conn = arneb.connect()
conn.register_parquet("trips", "data/trips.parquet")

result = conn.sql("SELECT vendor, count(*) AS n FROM trips GROUP BY 1 ORDER BY 2 DESC")
result.to_arrow()   # pyarrow.Table, zero-copy
result.df()         # pandas DataFrame
result.pl()         # polars DataFrame
result.fetchall()   # [(vendor, n), ...]
```

The planner and executor are the ones the server runs, through the
[Rust embedding crate](/guide/embedding): the same Trino SQL, the same
cells.

## Install

The package is not on PyPI yet. Until it is, install a wheel from a
[release](https://github.com/formosa-ventures/arneb/releases) that lists
them (`arneb-<version>-cp311-abi3-<platform>.whl`; the Linux wheels need
glibc 2.28 or newer), or build it from a checkout, which needs a Rust
toolchain:

```bash
pip install https://github.com/formosa-ventures/arneb/releases/download/<tag>/<wheel file>
pip install 'arneb[pandas] @ https://github.com/formosa-ventures/arneb/releases/download/<tag>/<wheel file>'
pip install ./python            # builds the wheel with maturin, then installs it
```

Once it is on PyPI:

```bash
pip install arneb               # the engine, DB-API and the remote client
pip install 'arneb[pandas]'     # + pyarrow and pandas, for .df()
pip install 'arneb[polars]'     # + polars, for .pl()
```

The package follows CPython's end of life: it supports every CPython that
is not past it (3.11 to 3.15 today). A new version is added when it is
released, and one is dropped in the next minor release after its end of
life. One wheel per platform serves them all (`abi3`). Wheels are
built for macOS (arm64, x86_64) and Linux (x86_64, aarch64).

## Querying

- **`arneb.connect(memory_limit=None, file_roots=None, read_only=False, *, database=None)`**
  opens an engine. Without `database` it has no tables, and the tables it
  makes live as long as the connection.
  - `database` is a directory: the tables `CREATE TABLE`, CTAS, `INSERT`,
    `DELETE` and `DROP TABLE` change are kept there as Parquet files plus a
    manifest, and are there the next time (`arneb.connect(database="analytics.arneb")`).
    It is created when nothing is there. One connection may write it at a
    time; with `read_only=True` any number may read it while none writes.
    Opening fails at once while it is taken. See
    [Databases on disk](/guide/embedding#databases-on-disk).
  - `memory_limit` caps the bytes its statements may hold at once. Joins,
    aggregations and sorts spill to disk to stay under it.
  - `file_roots` limits the files queries may read or write directly to
    paths under these directories or `s3://` prefixes.
  - `read_only=True` refuses every statement that writes.
- **`conn.sql(query, params=None)`** runs one statement and returns a
  `Result`. Queries can read files directly with `read_parquet`, `read_csv`,
  `read_json` or `FROM 'path'` (see [Reading files](/sql/files)). DDL and
  DML (`CREATE TABLE`, `INSERT`, `COPY ... TO`) work on the database's
  tables, or the connection's in-memory tables without one.
- **`params`** is a list or tuple bound to the `?` placeholders (`$1`,
  `$2`, ... also work). Each value becomes a typed SQL literal, so a string
  stays one value whatever it contains. `None`, `bool`, `int`, `float`,
  `str`, `bytes`, `decimal.Decimal`, `datetime.date` and naive
  `datetime.datetime` are accepted.

```python
conn.sql("SELECT * FROM 'data/2026-*.parquet' WHERE fare > ? AND day = ?",
         [20.0, datetime.date(2026, 12, 1)]).pl()
```

The GIL is released while a statement runs, so other Python threads keep
running, and a connection can be shared between threads. Ctrl-C stops the
running statement and raises `KeyboardInterrupt`. `conn.interrupt()`, from
another thread, stops every statement running on the connection; each
raises `OperationalError`.

A process forked after a query ran (`multiprocessing` with the `fork`
start method, a pre-forking server) can run queries too: the child starts
its own engine runtime on its first statement.

## Results

A `Result` holds the statement's Arrow batches.

| Member | Returns |
|---|---|
| `columns`, `types` | The column names, and their types as Trino spells them (`bigint`, `decimal(12,2)`). |
| `fetchone()`, `fetchmany(n)`, `fetchall()`, iteration | Rows as tuples of Python values, from a cursor only these move. |
| `to_arrow()` | A `pyarrow.Table` over the same buffers, no copy. |
| `df()` | A pandas DataFrame (through pyarrow). Integer columns use pandas' nullable integer dtypes (`Int64`, `Int32`, ...), so a `bigint` column with NULLs stays exact instead of becoming `float64`. |
| `pl()` | A polars DataFrame, no copy. |
| `__arrow_c_stream__()` | The [Arrow PyCapsule](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html) stream, for any Arrow consumer (`pyarrow.table(result)`, `polars.DataFrame(result)`, ...). |
| `len(result)` | The number of rows. |

`to_arrow()`, `df()` and `pl()` always return the whole result, whatever
was fetched. The whole result is in memory; to write a result larger than
memory, use `COPY (SELECT ...) TO 'out.parquet'`.

Values become `int`, `float`, `str`, `bytes`, `bool`, `decimal.Decimal`,
`datetime.date`, `datetime.datetime` (aware when the column has a time
zone), `list` and `dict`. Python's `datetime` holds microseconds, so
nanoseconds are cut in `fetch*` (not in Arrow).

## Registering data

```python
import pandas as pd, polars as pl, pyarrow as pa

conn.register("zones", pd.read_csv("zones.csv"))      # pandas (the index is dropped)
conn.register("fares", pl.read_parquet("fares.parquet"))
conn.register("events", pa.table({"id": [1, 2, 3]}))
conn.register_csv("cities", "cities.csv")             # read when queried
conn.register_parquet("trips", "s3://bucket/trips.parquet")
conn.tables()                                         # ['cities', 'events', ...]
```

`register(name, data)` takes a pyarrow Table or RecordBatchReader, a pandas
or polars DataFrame, or any object with `__arrow_c_stream__`, and replaces
an in-memory table of that name. With `database=`, the files of
`register_csv` and `register_parquet` stay registered for the next
connection, and `DROP TABLE` forgets them; `register`'s tables last as long as
the connection. The data is read once through the Arrow C
stream interface. Columns the engine has no type for are converted:
unsigned integers to the next wider signed type, string and binary views and
dictionary-encoded columns to plain strings and binaries, `time` to text. A
value that does not fit (a `UInt64` above `BIGINT`) is refused with
`NotSupportedError`.

## DB-API 2.0

Both connections are [PEP 249](https://peps.python.org/pep-0249/)
connections. `apilevel = "2.0"`, `threadsafety = 2` (threads share the
module and connections, not cursors) and `paramstyle = "qmark"`.

```python
cur = conn.cursor()
cur.execute("SELECT id, name FROM people WHERE id > ?", [10])
cur.description     # [('id', 'bigint', None, None, None, None, True), ...]
cur.fetchmany(100)

cur.execute("INSERT INTO t VALUES (?, ?)", [1, "a"])
cur.rowcount        # 1
```

- `?` is the placeholder style because it is what `sqlite3` and DuckDB use.
  It is rewritten to the engine's `$1`, `$2`, ... (outside string literals,
  quoted identifiers and comments); a statement may use either style, not
  both.
- `description` gives each column's type name as `type_code`; it compares
  equal to `arneb.NUMBER`, `STRING`, `DATETIME` or `BINARY`. A statement
  without rows (DDL, DML) has none.
- `rowcount` is the rows in a query's result, the rows a DML statement
  changed, or -1.
- `commit()` does nothing: every statement takes effect at once. There are
  no transactions, so `rollback()` raises `NotSupportedError`.

### Errors

Every error is a subclass of `arneb.Error`. An embedded error carries the
SQLSTATE the server sends over pgwire in `sqlstate`, which picks the class:

| Class | Raised for | SQLSTATE |
|---|---|---|
| `ProgrammingError` | Syntax errors, missing tables, columns or functions, type mismatches, access denied, wrong parameter count | `42xxx`, `3D000` |
| `DataError` | Bad values: a cast that does not fit, division by zero | `22xxx` |
| `IntegrityError` | A NULL in a `NOT NULL` column | `23502` |
| `OperationalError` | Cancelled, over the memory limit, a source that cannot be read, a write on a read-only table, a write that lost to other writers | `57014`, `53200`, `58030`, `25006`, `40001` |
| `NotSupportedError` | A parameter type that cannot be bound, named parameters, `rollback()` | |
| `InternalError` | An internal engine error | `XX000` |
| `InterfaceError` | A closed connection or cursor, a malformed server response | |

## Remote servers

```python
cluster = arneb.remote("https://arneb.example.com:6432", token="arneb_…",
                       catalog="datalake", schema="tpch")
cluster.sql("SELECT * FROM nation WHERE n_regionkey = ?", [1]).df()
```

`arneb.remote(url, token=None, *, user=None, catalog=None, schema=None,
max_rows=10000, timeout=60)` runs statements on a server's
[HTTP API](/guide/http-api#querying) (`/api/v2`, on the Web port). It
returns the same `Result` and supports the same cursor API.

- `token` is an [API token](/guide/http-api#api-tokens). Under `[auth] type
  = "none"`, pass `user` (sent as `X-Arneb-User`) or nothing.
- Each statement is submitted, long-polled until it ends, fetched page by
  page, then released on the server. Ctrl-C cancels it on the server once
  the submit request has answered with the statement's id; that request
  waits up to a second for a fast statement to finish, and Ctrl-C during it
  leaves the statement to run to its end (it is not tracked by the client).
- Parameters are bound into the SQL as typed literals before it is sent.
- A result keeps at most `max_rows` rows; the server's
  `[agent_api] max_rows` (10,000 by default) is the ceiling. When the
  server drops rows, `Result.truncated` is `True` and a warning says why.
- The server cuts every value longer than its `[agent_api] max_cell_bytes`
  (8192 bytes by default) and the client cannot ask for more. A cut string
  ends with `…`, `Result.truncated` is `True` and a warning says how many
  values were cut. A cut `array`, `map` or `row` value cannot be read as its
  type, so the statement raises `DataError`. Raise `max_cell_bytes` on the
  server, or run the query with `arneb.connect()`, to get long values whole.
- The HTTP API runs queries, not DDL or DML, and refuses session statements
  (`USE`, `SET SESSION`): pass `catalog` and `schema` instead. `register`
  raises `NotSupportedError`.
- Remote errors carry the API's error `code` (`table_not_found`,
  `syntax_error`, ...) and `hint`, and use the same classes. A failure the
  API reports only as `query_failed` is a `DatabaseError`.
- Values come from the API's JSON: `varbinary` reads as its base64 text and
  `time` as text.

The client uses only the standard library (`urllib`), so HTTPS uses
Python's own TLS and certificate store. A redirect to another scheme, host
or port is followed without the token (and without `X-Arneb-User`). A token
given with an `http://` URL to a host other than the loopback one raises a
warning: it would travel unencrypted.
