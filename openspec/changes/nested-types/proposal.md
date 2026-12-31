## Why

Hive, Iceberg and Delta tables hide their `array`, `map` and `struct`
columns: `SELECT *` leaves them out without an error, and naming one says the
column does not exist. Such columns are common in data lakes, and event data is
often of no use without them. `UNNEST` works only in the `SELECT` list, so
queries written for Trino or Spark have to be rewritten.

## What Changes

- **Tables**: nested columns of Hive (Parquet and ORC), Iceberg and Delta
  tables are listed and read, with schema changes inside a struct applied.
- **SQL**: `addr.city` without parentheses, `attrs['key']`,
  `FROM UNNEST(...)` with `WITH ORDINALITY`, and a first set of array and map
  functions (`cardinality`, `element_at`, `contains`, `map_keys`, ...).
- **pgwire**: struct, map and array-of-array values are sent as `json`.

Not in this change: writing nested columns to Iceberg, `ROW(...)` and
`MAP(...)` constructors, lambda functions (`transform`, `filter`), comparing
and joining on nested values, filters on struct fields inside the Parquet
reader.

**BREAKING**

- `SELECT *` on a table with nested columns returns more columns.
- Over pgwire a struct or map column has type `json`, no longer `text` in an
  undocumented format; an array of arrays or of structs is `json` too.
- `GROUP BY`, `DISTINCT` and set operations on a map are refused. Today two
  equal maps with their entries in a different order are counted as different.

## Capabilities

### New Capabilities

- `nested-types`: which nested columns are listed, how a file's nested column
  is matched with the table's, and how SQL reaches into the values.
- `unnest-in-from`: `UNNEST` as a table in `FROM`.

### Modified Capabilities

- `pg-encoding`: the types and text of nested values.

## Impact

- `crates/connectors` (`scan_adapter.rs`), `crates/hive`, `crates/iceberg`,
  `crates/delta`, `crates/sql-parser`, `crates/planner`, `crates/execution`,
  `crates/protocol`.
- Docs: `docs/connectors/{hive,iceberg,delta}.md`, `docs/sql/advanced.md`,
  `docs/sql/functions.md`.
- No new dependency.
