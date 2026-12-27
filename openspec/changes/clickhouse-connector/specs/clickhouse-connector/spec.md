## ADDED Requirements

### Requirement: ClickHouse catalog configuration
A `[[catalogs]]` entry with `type = "clickhouse"` SHALL mount a ClickHouse
server as a read-only catalog over its HTTP interface. It SHALL require
`connection_url` of the form `http[s]://host[:port]` and accept `user`,
`password`, `max_connections` (default 8), `connect_timeout_secs` (default 10),
`pool_wait_timeout_secs` (default 60), `domain_compaction_threshold` and
`default_schema`. A `connection_url` carrying credentials SHALL be refused with
an error that does not echo the URL. The split and pushdown options of other
catalog types SHALL be refused.

#### Scenario: Password in the URL
- **WHEN** a `clickhouse` catalog has `connection_url = "http://u:secret@db:8123"`
- **THEN** the catalog is refused and the error does not contain `secret`

#### Scenario: A profile that refuses settings
- **WHEN** the user's profile has `readonly = 1`
- **THEN** mounting fails with an error that names `readonly`

### Requirement: Discovery and types
The catalog's schemas SHALL be the server's databases except `system` and
`information_schema`. `Nullable`, `LowCardinality` and
`SimpleAggregateFunction` SHALL be looked through. `UInt64` SHALL map to
`decimal(20,0)`. A column whose type cannot be read SHALL be hidden and named in
a warning.

#### Scenario: Array column
- **WHEN** a table has an `Array(Int32)` column
- **THEN** the column is not in the table's schema and the other columns can be queried

#### Scenario: Bytes that are not text
- **WHEN** a query reads a `String` value that is not valid UTF-8
- **THEN** the query fails with an error naming the column

### Requirement: Exact pushdown
A filter SHALL be sent to ClickHouse only when ClickHouse keeps exactly the rows
Arneb would keep. Every other filter SHALL run in Arneb.

#### Scenario: More digits than the column has
- **WHEN** a `DateTime64(3)` column is compared by `IN` with a literal that has microseconds
- **THEN** no row matches

### Requirement: Complete results only
A result SHALL be accepted only when ClickHouse has sent all of it. A failure
after rows were sent SHALL fail the query with ClickHouse's error.

#### Scenario: Failure halfway
- **WHEN** a query fails in ClickHouse after it has sent rows
- **THEN** the query fails in Arneb with ClickHouse's message

### Requirement: Cancellation
A scan that is dropped before its end SHALL stop its query on the server and
free its connection.

#### Scenario: Cancelled query
- **WHEN** a query on a ClickHouse table is cancelled
- **THEN** the query leaves `system.processes`
