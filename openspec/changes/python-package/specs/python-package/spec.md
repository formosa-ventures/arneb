## ADDED Requirements

### Requirement: Embedded connection
`arneb.connect(memory_limit=None, file_roots=None, read_only=False)` SHALL open an in-process engine with no tables, running the same `arneb-engine` pipeline as the server through the `arneb` embedding crate. `memory_limit`, `file_roots` and `read_only` SHALL have the meaning of `arneb::OpenOptions`. `conn.sql(query, params=None)` SHALL run one statement and return a `Result`. A closed connection SHALL raise `InterfaceError`.

#### Scenario: Query
- **WHEN** `arneb.connect().sql("SELECT 1 AS a, 'x' AS b")` runs
- **THEN** the result's `columns` are `["a", "b"]`, its `types` are `["bigint", "varchar"]` and `fetchall()` is `[(1, "x")]`

#### Scenario: Read-only
- **WHEN** a connection opened with `read_only=True` runs `CREATE TABLE`
- **THEN** it raises `ProgrammingError` with `sqlstate` `42501`

### Requirement: Results and Arrow interop
A `Result` SHALL hold its statement's Arrow batches and expose `columns`, `types` (Trino type names), `description`, `len()`, `fetchone`, `fetchmany`, `fetchall` and iteration (from a cursor only these move), and `__arrow_c_stream__` (an `arrow_array_stream` PyCapsule). `to_arrow()` SHALL return a `pyarrow.Table` and `pl()` a polars DataFrame sharing the result's buffers without copying; `df()` SHALL return a pandas DataFrame. These SHALL return the whole result whatever was fetched, and an empty result SHALL keep its columns. Cells SHALL become `int`, `float`, `str`, `bytes`, `bool`, `decimal.Decimal`, `datetime.date`, `datetime.datetime` (aware in the column's zone when it has one), `list`, `dict` or `None`.

#### Scenario: Zero-copy
- **WHEN** a result is read with `to_arrow()` and again with `pyarrow.RecordBatchReader.from_stream(result)`
- **THEN** both tables' columns point at the same buffer address

#### Scenario: Types
- **WHEN** a query returns a `DECIMAL '12345678901234567890.123'`, a `DATE`, a `TIMESTAMP` and a NULL
- **THEN** `fetchone()` returns a `decimal.Decimal`, a `datetime.date`, a `datetime.datetime` and `None`, and `to_arrow()` has `decimal128`, `date32` and `timestamp` columns

### Requirement: Registering Python data
`conn.register(name, data)` SHALL register a pyarrow Table or RecordBatchReader, a pandas DataFrame (without its index), a polars DataFrame, or any object with `__arrow_c_stream__` as the in-memory table `name`, replacing an in-memory table of that name. Columns SHALL be converted to a type the engine has (unsigned integers widened, views, large and dictionary-encoded variants made plain, `time` as text); a value that does not fit SHALL raise `NotSupportedError`. Any other object SHALL raise `ProgrammingError`. `register_parquet` and `register_csv` SHALL register files as the embedding crate does.

#### Scenario: pandas and polars
- **WHEN** a pandas DataFrame and a polars DataFrame with a `UInt32` column are registered and queried
- **THEN** the rows come back with the same values and the pandas index is not a column

#### Scenario: Out of range
- **WHEN** a pyarrow table with a `UInt64` value of `2**64 - 1` is registered
- **THEN** it raises `NotSupportedError`

### Requirement: Parameters
`params` SHALL be a list or tuple bound to `?` placeholders (outside string literals, quoted identifiers and comments) or to `$1`, `$2`, ..., each as a typed SQL literal, so a string stays one value. A statement using both styles, or the wrong number of values, SHALL raise `ProgrammingError`. `None`, `bool`, `int` (an exact `DECIMAL` beyond `BIGINT`), `float`, `str`, `decimal.Decimal`, `datetime.date` and naive `datetime.datetime` SHALL be accepted; a dict, a timezone-aware datetime or another type SHALL raise `NotSupportedError`.

#### Scenario: Injection
- **WHEN** `conn.sql("SELECT $1 || $2", ["a", "' OR '1'='1"])` runs
- **THEN** it returns the single string `a' OR '1'='1`

### Requirement: DB-API 2.0
The module SHALL define `apilevel = "2.0"`, `threadsafety = 2`, `paramstyle = "qmark"`, the PEP 249 exceptions, type objects (`STRING`, `BINARY`, `NUMBER`, `DATETIME`, `ROWID`) and constructors. Embedded and remote connections SHALL provide `cursor()`, `commit()` (a no-op), `rollback()` (raises `NotSupportedError`) and `close()`. A cursor SHALL provide `execute`, `executemany`, `fetchone`, `fetchmany` (default `arraysize`), `fetchall`, `description`, `rowcount`, `arraysize`, `close`, `setinputsizes` and `setoutputsize`. `description` SHALL be `None` for a statement without rows; `rowcount` SHALL be the rows of a query, the rows a DML statement changed, or -1.

#### Scenario: DML
- **WHEN** a cursor executes `INSERT INTO t VALUES (?, ?), (?, ?)`
- **THEN** `description` is `None` and `rowcount` is 2

### Requirement: Errors
Every error SHALL be an `arneb.Error`. An embedded statement error SHALL carry the SQLSTATE pgwire sends (`ArnebError::sqlstate`) and its class SHALL follow it: class `22` `DataError`, `23` `IntegrityError`, `42` and `3D` `ProgrammingError`, `08`/`25`/`53`/`57`/`58` `OperationalError`, `XX` `InternalError`, `0A` `NotSupportedError`, otherwise `DatabaseError`. A cancelled statement SHALL raise `OperationalError` with `57014`. A remote error SHALL carry the `/api/v2` `code` and `hint` and map to the same classes.

#### Scenario: Classes
- **WHEN** `SELECT * FROM missing`, `SELECT 1 / 0` and an `INSERT` of NULL into a `NOT NULL` column run
- **THEN** they raise `ProgrammingError` (`42P01`), `DataError` (`22012`) and `IntegrityError` (`23502`)

### Requirement: GIL and cancellation
A statement SHALL run with the GIL released, so other Python threads run meanwhile and threads may share a connection. A signal while it runs (Ctrl-C) SHALL stop that statement and raise the signal's exception (`KeyboardInterrupt`); the connection SHALL stay usable. `conn.interrupt()` SHALL stop every statement running on the connection.

#### Scenario: GIL released
- **WHEN** a thread appends timestamps in a loop while the main thread runs a query lasting at least 0.2 s
- **THEN** the thread records more than 10 timestamps during the query

#### Scenario: Ctrl-C
- **WHEN** `_thread.interrupt_main()` fires 0.1 s into a long query
- **THEN** `conn.sql` raises `KeyboardInterrupt` well before the query would finish, and the next statement runs

### Requirement: Remote connection
`arneb.remote(url, token=None, *, user=None, catalog=None, schema=None, max_rows=10000, timeout=60)` SHALL run statements on the server's `/api/v2` (submit, long-poll, fetch every page, then release the statement; cancel it on error or Ctrl-C) with `Authorization: Bearer <token>` (or `X-Arneb-User`), and return the same `Result` type with the same cursor API. Parameters SHALL be bound into the SQL as typed literals before it is sent. When the server drops rows, `Result.truncated` SHALL be `True` and a `UserWarning` SHALL say why. `register` SHALL raise `NotSupportedError`. The client SHALL add no dependency beyond the standard library.

#### Scenario: Same cells
- **WHEN** the same query over the same Parquet file runs remotely and embedded
- **THEN** `fetchall()` returns equal rows

#### Scenario: Bad token
- **WHEN** a statement is sent with an invalid token
- **THEN** it raises `OperationalError`

### Requirement: Packaging
The package SHALL be built with maturin as one abi3 wheel per platform for every CPython not past its end of life (3.11 and newer), with pyarrow, pandas and polars optional. The extension SHALL link none of pgwire, axum, rmcp, tonic / Arrow Flight, the HMS Thrift client or the PostgreSQL driver (`scripts/check-embedded-deps.sh`).

#### Scenario: Lean wheel
- **WHEN** `scripts/check-embedded-deps.sh` runs
- **THEN** it reports the Python extension links no server, wire-protocol or remote-connector crates
