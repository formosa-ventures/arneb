## ADDED Requirements

### Requirement: MySQL catalog configuration
A `[[catalogs]]` entry with `type = "mysql"` SHALL mount a MySQL server as a
read-only catalog. It SHALL require `connection_url` of the form
`mysql://[user@]host[:port][/database]` and accept `user`, `password`,
`max_connections` (default 8), `split_min_rows` (default 500,000),
`max_splits` (default 16), `connect_timeout_secs` (default 10),
`pool_wait_timeout_secs` (default 60), `domain_compaction_threshold` and
`default_schema`. A `connection_url` carrying a password SHALL be refused with
an error that names the `password` field and does not echo the URL.
`aggregation_pushdown_enabled`, `topn_pushdown_enabled` and
`unconstrained_numeric_scale` SHALL be refused on a `mysql` catalog.

#### Scenario: Password in the URL
- **WHEN** a `mysql` catalog has `connection_url = "mysql://u:secret@db:3306"`
- **THEN** the catalog is refused and the error mentions the `password` field but not `secret`

#### Scenario: Unreachable server
- **WHEN** the server in `connection_url` is not reachable, or the password is wrong
- **THEN** mounting fails within `connect_timeout_secs` with a connection error, and other catalogs are mounted

### Requirement: Discovery
The catalog's schemas SHALL be the server's databases except
`information_schema`, `mysql`, `performance_schema` and `sys`. A schema's
tables SHALL be its base tables and views. A column list SHALL follow the
table's column order. A name SHALL resolve to the exact table name, or else to
the unique table whose name matches case-insensitively.

#### Scenario: Views are listed
- **WHEN** a database has a view over a table
- **THEN** the view is listed and can be queried

### Requirement: Type mapping
Columns SHALL map to Arneb types as Trino's MySQL connector maps them:
`tinyint` → `tinyint`, unsigned integers widened one step (`bigint unsigned`
→ `decimal(20,0)`), `bit(1)` → `boolean`, `float` → `real`, `double` →
`double`, `decimal(p,s)` with p ≤ 38 → `decimal(p,s)`, `char(n)` →
`char(n)`, `varchar`/`text` types, `enum`, `set` and `json` → `varchar`,
`binary`/`varbinary`/`blob` types → `varbinary`, `date` → `date`, `datetime`
→ `timestamp(6)`, `timestamp` → `timestamp(6) with time zone` in UTC. A column
of any other type SHALL be listed, and a query that reads it SHALL fail with an
error naming the column and its MySQL type; queries that do not read it SHALL
succeed.

#### Scenario: Every mapped type round-trips
- **WHEN** a table holds one row of each mapped type, including NULLs and the extreme values of each integer type
- **THEN** each value is read back exactly in its mapped Arneb type

#### Scenario: TIMESTAMP is read in UTC
- **WHEN** a `timestamp` column is read on any pooled connection
- **THEN** the value is the stored UTC instant, because every connection sets `time_zone = '+00:00'` when it opens

#### Scenario: Unsupported type
- **WHEN** a query reads a `time` column
- **THEN** it fails with an error naming the column and `time`

### Requirement: Collation-safe pushdown
Projection, `LIMIT` and filter conjuncts SHALL be pushed into the remote
`SELECT` under the `arneb-rdbms` rules, and every pushed filter SHALL select
exactly the rows Arneb's own evaluation selects. String comparisons and `LIKE`
SHALL be pushed only on text columns whose collation is `binary` or ends in
`_bin` and has `PAD_ATTRIBUTE = 'NO PAD'`. Conjuncts on `enum`, `set`,
`json`, `bit` and `timestamp` columns, and string literals containing a
backslash, SHALL stay local. Dynamic filters SHALL be pushed under the same
rules.

#### Scenario: Case-insensitive collation
- **WHEN** a `utf8mb4_0900_ai_ci` column holds `'abc'` and `'ABC'` and a query filters `c <> 'abc'`
- **THEN** the remote SQL has no predicate on `c` and the result contains `'ABC'`

#### Scenario: Exact collation
- **WHEN** the same filter is on a `utf8mb4_0900_bin` column
- **THEN** the predicate appears in the remote SQL and the result is the same

#### Scenario: PAD SPACE collation
- **WHEN** a `utf8mb4_bin` column holds `'a'` and a query filters `c = 'a '`
- **THEN** the predicate stays local and the result is empty

### Requirement: Splits
A table whose primary key is a single integer column other than `bigint
unsigned`, with an estimated row count (`information_schema.TABLES.TABLE_ROWS`)
above `split_min_rows`, SHALL be read as primary-key range splits
planned on the coordinator. Every row SHALL be read exactly once.

#### Scenario: Split scan
- **WHEN** a 200,000-row keyed table is scanned with `split_min_rows = 50000`
- **THEN** the scan has more than one partition and returns 200,000 distinct keys

### Requirement: Read-only catalog
`CREATE TABLE`, `INSERT` and `DELETE` against a `mysql` catalog SHALL fail
with a read-only error and send nothing to the server.

#### Scenario: Insert refused
- **WHEN** a client runs `INSERT INTO mysql.db.t VALUES (1)`
- **THEN** the statement fails with a read-only catalog error

### Requirement: Connection pool
Each node SHALL keep one pool per catalog of at most `max_connections`
connections. A scan or metadata lookup that cannot get a connection within
`pool_wait_timeout_secs` SHALL fail with an error naming that setting. A scan
stream dropped before its end SHALL leave the pool usable.

#### Scenario: Full pool
- **WHEN** a one-connection pool is held by one scan and a second scan starts
- **THEN** the second scan fails after `pool_wait_timeout_secs` with an error naming it

#### Scenario: Cancellation
- **WHEN** a scan on a one-connection pool is dropped after its first batch
- **THEN** the next query on that catalog succeeds

### Requirement: Memory accounting
A scan's decode buffer SHALL be reserved in the query's memory pool while it is
filled and released when the batch is emitted and when the scan ends.

#### Scenario: Buffer released
- **WHEN** a scan of a MySQL table completes
- **THEN** the query memory pool's reservation returns to zero

### Requirement: Workers
`type = "mysql"` catalogs SHALL be mounted on workers as well as coordinators,
so scan fragments placed on workers read MySQL directly.

#### Scenario: Distributed scan
- **WHEN** a query reads a split MySQL table on a coordinator with two workers
- **THEN** the remote queries are issued by the workers and the result equals the standalone result
