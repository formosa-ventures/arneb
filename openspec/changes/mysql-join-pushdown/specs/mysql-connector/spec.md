## ADDED Requirements

### Requirement: Join pushdown
When `join_pushdown_enabled` is true (it defaults to false), the MySQL connector SHALL
mark each scan with its catalog name as `remote_join.group`, so the planner's
`RemoteJoinPushdown` pass (capability `rdbms-connector`, requirement "Join
pushdown") can replace an `INNER` or key-only `LEFT` join of two of its
tables by one scan. When the switch is false it SHALL mark no scan, and
every join SHALL run in Arneb.

The connector SHALL list as `remote_join.key_columns` only columns whose
MySQL `=` agrees with Arneb's equality on the decoded value:

- `tinyint`, `smallint`, `mediumint`, `int` and `bigint`, signed or unsigned
  (the planner pairs only keys of equal Arneb type, and MySQL compares
  integers by value);
- `decimal(p,s)`, `date` and `datetime`;
- `varchar` and `text` columns whose collation is `binary` or `*_bin` with
  `NO PAD` and whose longest value (`CHARACTER_OCTET_LENGTH`) is at most the
  server's `max_sort_length`.

`timestamp`, `char(n)`, `varchar` / `text` under any other collation,
`float`, `double`, `bit`, `enum`, `set`, `json`, binary and unsupported
columns SHALL never be keys.

A pushed join SHALL run as one MySQL statement per split of the joined
result, built by the framework's derived-table rendering with backtick
quoting; filters, projections, limits and dynamic filters SHALL apply to it
as to a table. Aggregate pushdown SHALL apply to a pushed join under the
rules of "Aggregate pushdown"; TopN SHALL NOT be pushed over it. The scan
SHALL be named `RemoteJoinScanExec`, and its `remote query` debug event
SHALL carry `pushed_join=true` and the join's label as `table`.

#### Scenario: Same results either way
- **WHEN** a join of two tables of one MySQL catalog runs on a catalog with join pushdown enabled and on one with it disabled
- **THEN** both return the same rows, and only the enabled catalog sends a statement containing `JOIN` to MySQL

#### Scenario: Chain of joins
- **WHEN** `region ⋈ nation ⋈ supplier` is joined on integer keys in one MySQL catalog
- **THEN** one statement with two `INNER JOIN`s runs the whole chain

#### Scenario: LEFT JOIN
- **WHEN** `nation LEFT JOIN region ON n_nationkey = r_regionkey` runs with join pushdown
- **THEN** MySQL runs the `LEFT JOIN` and the unmatched nations come back with NULL region columns

#### Scenario: Case-insensitive text key stays local
- **WHEN** two tables are joined on `varchar` columns under `utf8mb4_0900_ai_ci` or `utf8mb4_bin` (PAD SPACE)
- **THEN** no `JOIN` is sent to MySQL and `'a'` does not match `'A'` or `'a '`

#### Scenario: Long text key stays local
- **WHEN** two tables are joined on `utf8mb4_0900_bin` `text` columns
- **THEN** no `JOIN` is sent to MySQL and the rows equal Arneb's join

#### Scenario: A second equality that cannot be pushed
- **WHEN** an `INNER JOIN` has an equality on `int` columns and another on `double` columns
- **THEN** no `JOIN` is sent to MySQL

#### Scenario: Exact text key is pushed
- **WHEN** two tables are joined on `varchar` columns under `utf8mb4_0900_bin`
- **THEN** the join runs in MySQL

#### Scenario: Aggregate over a pushed join
- **WHEN** `SELECT r_regionkey, count(*) FROM nation JOIN region ON n_regionkey = r_regionkey GROUP BY r_regionkey` runs with all switches on
- **THEN** one MySQL statement contains both the `JOIN` and the `GROUP BY`

#### Scenario: Off by default
- **WHEN** a catalog does not set `join_pushdown_enabled`, or sets it to `false`
- **THEN** `EXPLAIN` shows no `remote join` and no statement it sends contains `JOIN`
