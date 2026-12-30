## ADDED Requirements

### Requirement: SQL Server catalog configuration
A `[[catalogs]]` entry with `type = "sqlserver"` SHALL mount one SQL Server
database as a read-only catalog. It SHALL require `connection_url` of the form
`sqlserver://[user@]host[:port]/database` and accept `user`, `password`,
`max_connections` (default 8), `split_min_rows` (default 500000), `max_splits`
(default 16), `connect_timeout_secs` (default 10), `pool_wait_timeout_secs`
(default 60), `domain_compaction_threshold`, `snapshot_isolation_enabled` (default
true), `ssl_mode` (default `prefer`), `ssl_root_cert` and `default_schema` (default
`dbo`). A `connection_url` carrying a password or parameters SHALL be refused with
an error that does not echo the URL.

#### Scenario: Password in the URL
- **WHEN** a `sqlserver` catalog has `connection_url = "sqlserver://u:secret@db/erp"`
- **THEN** the catalog is refused and the error does not contain `secret`

### Requirement: Discovery and types
The catalog's schemas SHALL be the database's schemas except the system's own.
Tables and views SHALL be listed. `money` SHALL map to `decimal(19,4)`. Text SHALL
be read as written from columns of every code page. A column whose type cannot be
read SHALL appear in the table, and a query that reads it SHALL fail with an error
that names the column and its type.

#### Scenario: UTF-8 collation
- **WHEN** a `varchar` column has a `_UTF8` collation and holds `資料庫`
- **THEN** a query returns `資料庫`

#### Scenario: Time column
- **WHEN** a table has a `time` column
- **THEN** queries of its other columns work and a query of the `time` column fails naming it

### Requirement: Exact pushdown
A filter SHALL be sent to SQL Server only when SQL Server keeps exactly the rows
Arneb would keep. Every other filter SHALL run in Arneb.

#### Scenario: Case-insensitive collation
- **WHEN** a query has `WHERE name <> 'abc'` and the column's collation ignores case
- **THEN** the filter runs in Arneb and the row `ABC` is returned

#### Scenario: datetime2 with seven digits
- **WHEN** a query has `WHERE ts >= TIMESTAMP '…' AND ts < TIMESTAMP '…'` on a `datetime2(7)` column
- **THEN** both comparisons are sent to SQL Server

### Requirement: Parallel reads
A table whose primary key is one integer column and whose row count exceeds
`split_min_rows` SHALL be read as at most `max_splits` key ranges, each row in
exactly one.

#### Scenario: Split table
- **WHEN** a table of 200000 rows is read with `split_min_rows = 50000` and `max_splits = 4`
- **THEN** four statements return each row once

### Requirement: Snapshot isolation
Reads SHALL use `SNAPSHOT` isolation when the database allows it and
`snapshot_isolation_enabled` is true, and the server's default level otherwise.

#### Scenario: A writer holds a row
- **WHEN** a transaction has updated a row without committing and the database allows snapshot isolation
- **THEN** a query returns the row's last committed value without waiting

### Requirement: Complete results only
A result that ends before SQL Server has sent all of it SHALL fail the query.

#### Scenario: Killed session
- **WHEN** the scan's session is killed after it has sent rows
- **THEN** the query fails

### Requirement: Cancellation
A scan that is dropped before its end SHALL stop its statement on the server.

#### Scenario: Cancelled query
- **WHEN** a query is cancelled before SQL Server has sent a row
- **THEN** its request leaves `sys.dm_exec_requests`
