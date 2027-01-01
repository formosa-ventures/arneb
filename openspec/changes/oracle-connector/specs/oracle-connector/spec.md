## ADDED Requirements

### Requirement: Oracle catalog configuration
A `[[catalogs]]` entry with `type = "oracle"` SHALL mount one Oracle service as a
read-only catalog. It SHALL require `connection_url` of the form
`oracle://[user@]host[:port]/service` and accept `user`, `password`,
`max_connections` (default 8), `split_min_rows` (default 500000), `max_splits`
(default 16), `connect_timeout_secs` (default 10), `pool_wait_timeout_secs`
(default 60), `domain_compaction_threshold`, `unconstrained_numeric_scale` (default
10), `ssl_mode` (`disable`, the default, or `verify-full`), `ssl_root_cert` and
`default_schema` (default `user`). A `connection_url` carrying a password or
parameters SHALL be refused with an error that does not echo the URL.

#### Scenario: Password in the URL
- **WHEN** an `oracle` catalog has `connection_url = "oracle://u:secret@db/erp"`
- **THEN** the catalog is refused and the error does not contain `secret`

### Requirement: Discovery and types
The catalog's schemas SHALL be the database's users except those Oracle maintains.
Tables and views SHALL be listed. A name stored in upper case SHALL be shown in
lower case unless another name is stored that way. A column whose type cannot be
read SHALL appear in the table, and a query that reads it SHALL fail with an error
that names the column and its type.

#### Scenario: Unquoted name
- **WHEN** a table was created as `CREATE TABLE products` and a query reads `erp.sales.products`
- **THEN** the table is found

#### Scenario: JSON column
- **WHEN** a table has a `JSON` column
- **THEN** queries of its other columns work and a query of the `JSON` column fails naming it

### Requirement: Values are never changed silently
A `NUMBER` that does not fit its column's DECIMAL type, and a date the Gregorian
calendar does not have, SHALL fail the query.

#### Scenario: One third
- **WHEN** a `NUMBER` column without a scale holds one third
- **THEN** a query that reads it fails, naming `unconstrained_numeric_scale`

### Requirement: Exact pushdown
A filter SHALL be sent to Oracle only when Oracle keeps exactly the rows Arneb would
keep. Every other filter SHALL run in Arneb.

#### Scenario: Empty string
- **WHEN** a query has `WHERE name <> ''`
- **THEN** the filter runs in Arneb and every row whose name is not NULL is returned

#### Scenario: TIMESTAMP(9) range
- **WHEN** a query has `WHERE ts >= TIMESTAMP '…' AND ts < TIMESTAMP '…'` on a `TIMESTAMP(9)` column
- **THEN** both comparisons are sent to Oracle

### Requirement: Parallel reads
A table whose primary key is one `NUMBER` column and whose row count in Oracle's
statistics exceeds `split_min_rows` SHALL be read as at most `max_splits` key
ranges, each row in exactly one.

#### Scenario: Split table
- **WHEN** a table of 200000 rows is read with `split_min_rows = 50000` and `max_splits = 4`
- **THEN** four statements return each row once

### Requirement: Complete results only
A result that ends before Oracle has sent all of it SHALL fail the query.

#### Scenario: Killed session
- **WHEN** the scan's session is killed after it has sent rows
- **THEN** the query fails

### Requirement: Cancellation
A scan that is dropped before its end SHALL return at once, whatever its statement
does on the server.

#### Scenario: Cancelled query
- **WHEN** a query is cancelled before Oracle has sent a row
- **THEN** other queries of the catalog run without waiting for it
