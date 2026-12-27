## Why

ClickHouse is a common analytics store, and there was no way to join it with
lake, PostgreSQL or MySQL data in Arneb (#633, part of #629). It is the third
database on the `arneb-rdbms` framework and the first that is not a
transactional one: it has no wire protocol worth decoding row by row, but it
answers in Arrow.

## What Changes

- **New crate `crates/clickhouse`** (`arneb-clickhouse`): `[[catalogs]] type =
  "clickhouse"` over the HTTP interface with `FORMAT ArrowStream`. Discovery
  from `system.*`, projection, filter and dynamic-filter pushdown, one
  stream per table. HTTPS works from the start.
- **`arneb-rdbms`**: four `Dialect` methods with defaults that keep PostgreSQL's
  and MySQL's SQL unchanged: `render_literal_for`, `render_in_list`,
  `comparable_columns` and `select_expression`.
- **Server**: config, catalog build, validation and redaction for the new type.
- **Local environment and CI**: a `clickhouse` compose service with a fixture,
  a TPC-H seed, `queries-mixed-clickhouse`, and live tests in the CI test job.

Not in this change: a SQL `LIMIT` in the remote query (the planner gives a scan
a limit only when the two are adjacent, and in planned SQL they are not),
aggregate, TopN and join pushdown, splits, arrays and maps.

## Impact

- New dependency edge only: `reqwest` is already linked by the Iceberg REST
  catalog. The embedded crate does not link the connector.
- No change for existing catalogs.
