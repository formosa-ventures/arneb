## Why

Oracle holds the operational data of many companies that would put Arneb next to
it, and there was no way to join it with a lake or another database (#745, part of
#629). The open question was the driver: most need Oracle's client libraries on
every node, under a license that users have to accept.

## What Changes

- **New crate `crates/oracle`** (`arneb-oracle`): `[[catalogs]] type = "oracle"`
  with Oracle's own pure-Rust driver (`oracledb`, UPL-1.0 or Apache-2.0).
  Discovery from the `ALL_*` views, Trino's type mapping, projection, filter
  and limit pushdown, primary-key splits, and TLS.
- **`arneb-rdbms`**: `Dialect::row_limit`, with a default that keeps the other
  databases' SQL unchanged.
- **Server**: config, catalog build, validation and redaction for the new type.
- **Local environment and CI**: an `oracle` compose service with a fixture, a
  TPC-H seed, `queries-mixed-oracle`, and live tests in a CI job of their own.

Not in this change: dynamic filters on DECIMAL join keys (the engine builds none,
and every Oracle number is a DECIMAL), aggregate, TopN and join pushdown, client certificates,
Oracle's native network encryption, synonyms, and the types `LONG`, `ROWID`,
`JSON`, `XMLTYPE`, `INTERVAL` and `VECTOR`.

## Impact

- New dependency: `oracledb`, pinned to an exact version because it is a beta. The
  embedded crate does not link it.
- No change for existing catalogs.
