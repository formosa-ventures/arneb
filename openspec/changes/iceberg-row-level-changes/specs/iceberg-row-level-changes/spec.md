## ADDED Requirements

### Requirement: Delete rows of Iceberg tables
`DELETE FROM` SHALL remove from a format v2 table exactly the rows for which the condition is true, in one snapshot, and report their number. It SHALL be available where `writes_enabled` is true, for REST catalogs and for the Iceberg tables of a Hive Metastore.

#### Scenario: Same rows as Trino
- **WHEN** Arneb and Trino run the same `DELETE` on two copies of a table
- **THEN** Arneb, Trino and Spark SHALL read the same rows from both

#### Scenario: Condition with a subquery
- **WHEN** several rows of the subquery match one row of the table
- **THEN** that row SHALL be deleted and counted once

#### Scenario: Nothing to delete
- **WHEN** the condition is true for no row
- **THEN** the statement SHALL succeed with 0 rows and create no snapshot

#### Scenario: Format v3
- **WHEN** the table's format version is 3
- **THEN** the statement SHALL fail with an error that says so, and write no file

### Requirement: Merge rows into Iceberg tables
`MERGE INTO` SHALL apply to each source row, and the row of the table it matches, the first clause whose condition is true, all in one snapshot, and report the number of rows added, changed and deleted.

#### Scenario: Same rows as Trino
- **WHEN** Arneb and Trino run the same `MERGE` on two copies of a table
- **THEN** Arneb, Trino and Spark SHALL read the same rows from both

#### Scenario: Several source rows for one row
- **WHEN** two source rows change the same row of the table, be it on different workers
- **THEN** the statement SHALL fail with SQLSTATE `21000` and leave the table unchanged

#### Scenario: Two upserts at once
- **WHEN** two `MERGE` statements add a row for the same missing key at the same time
- **THEN** one SHALL fail as a write conflict, unless `write.merge.isolation-level` is `snapshot`

### Requirement: Changes next to other writers
A statement that changes rows SHALL commit only if what it has read still holds. Otherwise it SHALL fail as a write conflict (SQLSTATE `40001`) and leave the table unchanged.

#### Scenario: Data file rewritten
- **WHEN** another writer compacts a data file while a `DELETE` of its rows runs
- **THEN** the `DELETE` SHALL fail as a write conflict

#### Scenario: Rows added
- **WHEN** another writer adds rows while a `DELETE` runs
- **THEN** it SHALL fail as a write conflict, unless `write.delete.isolation-level` is `snapshot`

#### Scenario: Two deletes at once
- **WHEN** two `DELETE` statements run at the same time
- **THEN** both SHALL commit, and the rows of both SHALL be gone

### Requirement: Rights to change rows
A `DELETE` SHALL require the `DELETE` privilege, and `SELECT` too when it has a condition.

#### Scenario: Condition without the right to read
- **WHEN** a user with `DELETE` only runs a `DELETE` with a condition
- **THEN** it SHALL be denied before any file is written
