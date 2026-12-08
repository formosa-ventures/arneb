## ADDED Requirements

### Requirement: Aggregate pushdown
When `aggregation_pushdown_enabled` is true (the default), an aggregate
directly over one MySQL table SHALL run in MySQL if, and only if, every
grouping key, every aggregate call and every pre-aggregate filter is
computed by MySQL with exactly Arneb's result values and types:

- `COUNT(*)` and `COUNT(col)` (not `DISTINCT`);
- `SUM` of `tinyint`, `smallint`, `mediumint` and `int` columns read as
  TINYINT, SMALLINT or INTEGER, returning BIGINT, failing on overflow;
- `SUM` of `decimal(p,s)` with p < 38, returning DECIMAL(38,s);
- `AVG` of the same integers, returning DOUBLE, in a complete (not partial)
  aggregate, on MySQL 8.0.17 or later (`CAST(… AS DOUBLE)`; the version is
  read when the catalog connects);
- `MIN` and `MAX`, and `GROUP BY` keys, on integer, decimal, `date`,
  `datetime` and `timestamp` columns, and on `varchar` / `text` columns whose
  collation is `binary` or `*_bin` with `NO PAD`; a string `GROUP BY` key
  only when its longest value (`CHARACTER_OCTET_LENGTH`) is at most the
  server's `max_sort_length`;
- `BOOL_AND` and `BOOL_OR` of `bit(1)` columns, NULL when no value is
  non-NULL;
- filters that translate completely under the MySQL dialect.

Any other aggregate SHALL run in Arneb in full. A complete aggregate SHALL
run as one statement; a partial (distributed) aggregate SHALL run as one
statement per primary-key split. When the switch is false no aggregate SHALL
be pushed.

#### Scenario: Same results either way
- **WHEN** an aggregate query over `arneb_test.agg` runs on a catalog with pushdown enabled and on one with it disabled
- **THEN** both return the same rows

#### Scenario: Case-insensitive grouping stays local
- **WHEN** a query groups by a `utf8mb4_0900_ai_ci` or `utf8mb4_bin` column holding `'b'`, `'B'` and `'b '`
- **THEN** no aggregate statement is sent to MySQL and the result has a separate group for each value

#### Scenario: Strings longer than the sort key group locally
- **WHEN** a query groups by a `utf8mb4_0900_bin` `text` column, or a `varchar` column longer than `max_sort_length` bytes, holding values that differ only after byte 1024
- **THEN** no aggregate statement is sent to MySQL and the result has a separate group for each value, while `MIN` / `MAX` of the same column are pushed

#### Scenario: Integer sum
- **WHEN** `SUM` of an `int` column is pushed
- **THEN** the result column is BIGINT, not MySQL's DECIMAL

#### Scenario: AVG on a server before 8.0.17
- **WHEN** the catalog's server reports version 8.0.16 and a query computes `AVG` of an `int` column
- **THEN** the `AVG` runs in Arneb over the scanned column and the query succeeds, while `SUM` alone is still pushed

#### Scenario: Distributed
- **WHEN** a partial aggregate is requested on a table split into four primary-key ranges
- **THEN** four statements run, one per range, and their merged result equals MySQL's own aggregate over the table

### Requirement: TopN pushdown
When `topn_pushdown_enabled` is true (the default), `ORDER BY … LIMIT n` over
one MySQL table SHALL run in MySQL if every sort key is a column eligible
for MySQL grouping (as above) and every filter translates completely. The
statement SHALL return NULLs where Arneb places them, adding a `col IS NULL`
term where MySQL's own placement differs and the column is nullable. Ordered
by the single integer primary key, it SHALL be one statement read by one
task; otherwise one statement standalone, or one statement per primary-key
split in distributed mode, each limited to `n` rows. When the switch is false
no TopN SHALL be pushed.

#### Scenario: NULLs last ascending
- **WHEN** `SELECT id, tiny FROM t ORDER BY tiny, id LIMIT 6` is pushed and `tiny` is nullable
- **THEN** the statement orders by `` `tiny` IS NULL ASC, `tiny` ASC, `id` ASC `` and the rows equal Arneb's local TopN

#### Scenario: Inexact sort key
- **WHEN** a query orders by a `utf8mb4_0900_ai_ci` column, or by a `double` column
- **THEN** no TopN statement is sent and Arneb sorts

#### Scenario: Long string sort key
- **WHEN** a query orders by a `utf8mb4_0900_bin` `text` column
- **THEN** no TopN statement is sent and Arneb sorts

#### Scenario: Primary-key order
- **WHEN** a TopN orders by the table's single integer primary key
- **THEN** it runs as one `ORDER BY` statement with one partition

## MODIFIED Requirements

### Requirement: MySQL catalog configuration
A `[[catalogs]]` entry with `type = "mysql"` SHALL mount a MySQL server as a
read-only catalog. It SHALL require `connection_url` of the form
`mysql://[user@]host[:port][/database]` and accept `user`, `password`,
`max_connections` (default 8), `split_min_rows` (default 500,000),
`max_splits` (default 16), `connect_timeout_secs` (default 10),
`pool_wait_timeout_secs` (default 60), `domain_compaction_threshold`,
`aggregation_pushdown_enabled` (default true), `topn_pushdown_enabled`
(default true) and `default_schema`. A `connection_url` carrying a password
SHALL be refused with an error that names the `password` field and does not
echo the URL. `unconstrained_numeric_scale` SHALL be refused on a `mysql`
catalog.

#### Scenario: Password in the URL
- **WHEN** a `mysql` catalog has `connection_url = "mysql://u:secret@db:3306"`
- **THEN** the catalog is refused and the error mentions the `password` field but not `secret`

#### Scenario: Unreachable server
- **WHEN** the server in `connection_url` is not reachable, or the password is wrong
- **THEN** mounting fails within `connect_timeout_secs` with a connection error, and other catalogs are mounted

#### Scenario: Pushdown switches
- **WHEN** a `mysql` catalog sets `aggregation_pushdown_enabled = false`
- **THEN** the catalog mounts, logs the setting, and pushes no aggregate
