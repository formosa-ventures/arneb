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
- **`register_batches`, `register_parquet` and `register_csv`** add tables.
  - Parquet and CSV files are read when queried; Parquet gets row-group pruning and predicate pushdown.
  - CSV columns are inferred from the header and the first 8 MiB.
  - Paths are local, or `s3://`, `gs://` or `az://` URIs, with credentials from the environment.
- **`sql(&str)`** returns a `QueryResult`: its schema and batches, also available as a stream.
- **`prepare(sql)` and `Statement::query(&[Value])`** bind `$1`, `$2`, ... as typed literals. A string stays one value whatever it contains.
- **`cancel()`** stops the running statements. Dropping a `sql()` future also stops its statement.
- **The `blocking` feature** adds `arneb::blocking::Connection`, the same calls without async.

Queries and `EXPLAIN` work as on the server. DDL and DML (`CREATE TABLE`,
`INSERT`) are not executed yet, here or on the server.

## Lean by default

The crate links the engine and the local connectors only: no pgwire, axum,
rmcp, Arrow Flight, Hive Metastore client or PostgreSQL driver. CI checks
this with `scripts/check-embedded-deps.sh`.

## Examples

```text
cargo run -p arneb --example query
cargo run -p arneb --features blocking --example blocking
```
