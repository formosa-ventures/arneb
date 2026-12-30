## Why

SQL Server holds the operational data of many companies that would put Arneb
next to it, and there was no way to join it with a lake or another database
(#635, part of #629). It is the fourth database on the `arneb-rdbms` framework
and, like MySQL, a transactional one that is read row by row.

## What Changes

- **New crate `crates/sqlserver`** (`arneb-sqlserver`): `[[catalogs]] type =
  "sqlserver"` over TDS with the `tiberius` driver. Discovery from the `sys`
  views, Trino's type mapping, projection, filter and dynamic-filter pushdown,
  primary-key splits, TLS, and `SNAPSHOT` isolation where the database allows it.
- **`arneb-rdbms`**: two `Dialect` methods with defaults that keep the other
  databases' SQL unchanged, `pushable_comparison` and `select_top`; split bounds
  go through `render_literal`; the limit on filter depth and size moves here from
  the ClickHouse connector.
- **Server**: config, catalog build, validation and redaction for the new type.
- **Local environment and CI**: a `sqlserver` compose service with a fixture,
  a TPC-H seed, `queries-mixed-sqlserver`, and live tests in the CI test job.

Not in this change: aggregate, TopN and join pushdown, Windows and Entra ID
logins, strict encryption (TDS 8.0), and the `time` type, which Arneb does not
have.

## Impact

- New dependencies: `tiberius` (MIT or Apache-2.0) and `deadpool`, which the
  PostgreSQL connector's pool already uses. The embedded crate links neither.
- No change for existing catalogs.
