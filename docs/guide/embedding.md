# Embedding in Rust

The `arneb` crate runs Arneb's engine inside a Rust program, with no server.

Register Parquet files, CSV
files and in-memory Arrow batches as tables, query them with Trino SQL, and
get Arrow `RecordBatch`es back. No server, no configuration, no network
listener. The planner and executor are the ones the Arneb server runs.

```rust
use arneb::{params, Connection};

async fn demo() -> arneb::Result<()> {

    let conn = Connection::open_in_memory()?;
    conn.register_parquet("trips", "data/trips.parquet").await?;
    conn.register_csv("zones", "data/zones.csv").await?;

    let result = conn
        .sql("SELECT z.borough, count(*) FROM trips t JOIN zones z ON t.zone = z.id GROUP BY 1")
        .await?;
    println!("{} rows", result.num_rows());

    let by_vendor = conn.prepare("SELECT count(*) FROM trips WHERE vendor = $1");
    let result = by_vendor.query(params!["CMT"]).await?;
    println!("{} trips", result.num_rows());
    Ok(())
}
```

## API

- **`Connection::open_in_memory()`** opens an engine with no tables. Clones share the tables.
  - Memory is unlimited by default. `open_in_memory_with(OpenOptions::default().with_memory_limit(bytes))` caps it: joins, aggregations and sorts spill to stay under it.
  - Queries can read any file the process can with `read_parquet('...')` or `FROM 'path'`, and write one with `COPY (SELECT ...) TO 'out.parquet'` (refused on a read-only connection). `OpenOptions::default().with_file_roots(["./data", "s3://bucket/prefix"])` limits both to paths under those roots; one outside them, through `..` or a symlink included, fails with an access-denied error, as does a wildcard that matches a file outside them through a symlink.
- **`Connection::open(dir)`** opens the database in the directory `dir`, creating it when nothing is there (`open_with(dir, options)` takes `OpenOptions`). `CREATE TABLE`, CTAS, `INSERT`, `DELETE` and `DROP TABLE` change its tables, and each change is on disk when the statement returns. See [Databases on disk](#databases-on-disk).
- **`register_batches`, `register_parquet` and `register_csv`** add tables. A Parquet or CSV table is read-only: `INSERT`, `DELETE` and `DROP TABLE` on it fail naming the file (in a [database](#databases-on-disk), `DROP TABLE` forgets the file), and `CREATE TABLE` with its name fails as already existing. `register_batches_with_schema` also takes an empty table, such as a zero-row result.
  - Parquet and CSV files are read when queried; Parquet gets row-group pruning and predicate pushdown.
  - CSV columns are inferred from the header and the first 8 MiB.
  - Paths are local, or `s3://` URIs, with credentials from the standard AWS environment variables.
- **`sql(&str)`** returns a `QueryResult`: its schema and batches, also available as a stream. Queries can also read files directly, with `read_parquet`, `read_csv`, `read_json` or `FROM 'path'` (see [Reading files](/sql/files)).
- **`sql_stream(&str)`** returns a `ResultStream` whose `next()` yields batches as they are produced, holding the statement back while a few are unread, so a large result never sits in memory whole. Dropping the stream stops the statement. After `Ok(None)` or an error the stream has ended, and later calls answer the same.
- **`tables()` and `table_schema(name)`** list the registered tables and give a table's columns as an Arrow schema.
- **`prepare(sql)` and `Statement::query(&[Value])`** bind `$1`, `$2`, ... as typed literals. A string stays one value whatever it contains. The number of values must match the highest `$N`.
- **`cancel()`** stops every running statement on the connection and its clones. To stop one statement, drop its `sql()` future.
- **`Error`** and **`Value`** are `#[non_exhaustive]`: a `match` on them needs a wildcard arm. A failed statement is `Error::Query(QueryError)`, whose message is the one the server sends.
- **The `blocking` feature** adds `arneb::blocking::Connection`, the same calls without async.

Queries and `EXPLAIN` work as on the server. DDL and DML (`CREATE TABLE`,
CTAS, `INSERT`, `DELETE`, `DROP TABLE`) write the tables of the database
`open` opened, or, on an `open_in_memory` connection, in-memory tables
gone when it is dropped (see [SQL overview](/sql/overview)).

## Databases on disk

```rust
let conn = arneb::Connection::open("analytics.arneb")?;
conn.sql("CREATE TABLE trips AS SELECT * FROM 'data/trips/*.parquet'").await?;
drop(conn);

let conn = arneb::Connection::open("analytics.arneb")?; // trips is still there
```

A database is a directory, not a file format of its own:

```text
analytics.arneb/
  manifest.json            tables, their columns and their files; the committed state
  lock                     locked while a connection has the database open
  data/trips-1/2.parquet   one directory of Parquet files per table
```

- **Commits.** A write first writes its new Parquet file and syncs it, then
  writes the next manifest to `manifest.json.tmp`, syncs it and renames it
  over `manifest.json`. The rename is the commit. A crash at any point
  leaves the previous manifest or the new one, so a table is never seen
  without its rows (`CREATE TABLE ... AS SELECT` creates the table and its
  rows in one commit, and a `DELETE ... WHERE` replaces the rows in one).
  A statement that fails leaves the database, and the connection's view of
  it, as they were.
- **Leftovers.** Files no manifest lists (written by a statement that did
  not commit, or replaced by `DELETE` and `DROP TABLE`) are never read.
  They are deleted when a writer next opens the database, or when the
  connection (its last clone) is dropped.
- **Small files.** Each `INSERT` adds a file. When the last 16 files of a
  table are all small (under 8 MiB and about a million rows), the `INSERT`
  merges them, or some of them, into one file in the same commit, so many
  small inserts do not leave as many files to read. The merged files are
  leftovers, as above. If a merge fails, a warning is logged and the
  `INSERT` keeps its file.
- **Concurrency.** One read-write connection holds an exclusive lock on
  `lock`; read-only ones (`OpenOptions::default().with_read_only(true)`)
  hold a shared lock, so any number may read a database no one is writing.
  Opening fails at once with `Error::Invalid` (`database ... is locked`)
  rather than waiting. Clones of a connection share its lock. Within a
  connection, writes run one at a time, and each query reads the files of
  the last committed manifest.
- **Reads.** Tables are read from their Parquet files when queried, with
  row-group pruning and predicate pushdown, as registered Parquet files are.
  Every column type a table can have is kept, decimals, dates, timestamps
  and arrays included.
- **Registered files.** A file added with `register_parquet` or
  `register_csv` stays registered, unless the connection is read-only. The
  manifest keeps its absolute path and format, never its rows or any
  credentials. Each connection reads the file's columns again when a
  statement first uses the table, so a file that is gone fails only the
  statements that read it. `DROP TABLE` forgets the file and does not delete
  it. With `with_file_roots`, a file registered by an earlier connection is
  read only under the roots.
- **Not kept.** Tables from `register_batches` last as long as the
  connection; they share names with the database's tables.
- **Views.** `CREATE VIEW` is kept in the manifest. A view over a table that
  is not kept (above) fails after a reopen until that table is registered
  again. A relative path in a view's query (`FROM 'data/x.csv'`) stays as
  written, and starts in the current directory of whoever reads the view. A database with views has format version 2, which Arneb 0.3.6
  refuses to open. One with registered files has version 3, which Arneb
  0.3.10 refuses; without either it stays at version 1.
- **Refused.** A path that is a file, a non-empty directory without a
  manifest, and a manifest from a newer database format. A read-only open
  never creates a database.

## Lean by default

The crate links the engine and the local connectors only: no pgwire, axum,
rmcp, Arrow Flight, Hive Metastore client or PostgreSQL driver. CI checks
this with `scripts/check-embedded-deps.sh`.

## Examples

```text
cargo run -p arneb --example query
cargo run -p arneb --features blocking --example blocking
```
