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
- **`register_batches`, `register_parquet` and `register_csv`** add tables. A Parquet or CSV table is read-only: `INSERT`, `DELETE` and `DROP TABLE` on it fail naming the file, and `CREATE TABLE` with its name fails as already existing. `register_batches_with_schema` also takes an empty table, such as a zero-row result.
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
CTAS, `INSERT`, `DELETE`, `DROP TABLE`) write in-memory tables of the
connection, gone when it is dropped (see [SQL overview](/sql/overview)).

## Lean by default

The crate links the engine and the local connectors only: no pgwire, axum,
rmcp, Arrow Flight, Hive Metastore client or PostgreSQL driver. CI checks
this with `scripts/check-embedded-deps.sh`.

## Examples

```text
cargo run -p arneb --example query
cargo run -p arneb --features blocking --example blocking
```
