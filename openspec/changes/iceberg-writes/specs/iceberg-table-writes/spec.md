## ADDED Requirements

### Requirement: Append to Iceberg tables
`INSERT INTO` and `CREATE TABLE AS SELECT` SHALL write to a REST catalog whose `writes_enabled` is true, and report the number of rows written. The files SHALL follow Iceberg format v2, with Parquet field IDs.

#### Scenario: Insert read by another engine
- **WHEN** Arneb inserts rows into a table and Trino or Spark reads it
- **THEN** they SHALL return the rows that were there before and the inserted ones, with identical values

#### Scenario: Nothing to insert
- **WHEN** the source of an `INSERT` has no rows
- **THEN** the statement SHALL succeed with 0 rows and create no snapshot

#### Scenario: Create table as select fails
- **WHEN** a `CREATE TABLE AS SELECT` fails before its commit
- **THEN** the table SHALL NOT exist

### Requirement: Refuse tables that cannot be written faithfully
Before writing any file, the system SHALL refuse a table whose format version is not 2, that has columns Arneb hides, or whose `write.format.default` is not Parquet. The error SHALL name the reason.

#### Scenario: Hidden column
- **WHEN** an `INSERT` targets a table with a `struct` column
- **THEN** it SHALL fail with an error that names the column, and no file SHALL be written

### Requirement: Write to partitioned tables
`INSERT INTO` SHALL accept tables partitioned by `identity`, `bucket`, `truncate`, `year`, `month`, `day` and `hour`. Every file SHALL have rows of one partition, and its partition values SHALL be those of the Iceberg specification. The number of open files SHALL be bounded.

#### Scenario: Same partitions as Trino
- **WHEN** Arneb and Trino insert the same rows into two tables with the same partitioning
- **THEN** the partition values and their row counts SHALL be equal

#### Scenario: Rows that jump between too many partitions
- **WHEN** closed partitions keep getting more rows, beyond a fixed number of times
- **THEN** the statement SHALL fail, leave the table unchanged and suggest an `ORDER BY`

#### Scenario: Unknown transform
- **WHEN** a table is partitioned by a transform Arneb does not know
- **THEN** the `INSERT` SHALL fail before it writes a file

### Requirement: Create and drop tables
`CREATE TABLE` without a query SHALL create an empty table with the given types and `NOT NULL` columns. `DROP TABLE` SHALL remove a table from the catalog without asking it to purge the files. Both SHALL use a name only as the catalog lists it.

#### Scenario: Options that would be left out
- **WHEN** `CREATE TABLE` has a `WITH` clause or partitions
- **THEN** it SHALL fail and create nothing

#### Scenario: The answer to a drop is lost
- **WHEN** the catalog does not answer a `DROP TABLE` and still has the table afterwards
- **THEN** the statement SHALL fail, say that the outcome is unknown, and SHALL NOT send the request again

### Requirement: Workers write their rows
On a cluster, the tasks that produce the rows of a statement SHALL write them, unless the coordinator has to process them last. Only the coordinator SHALL commit.

#### Scenario: A worker is lost while it writes
- **WHEN** a worker is killed during an `INSERT`
- **THEN** the statement SHALL fail or run again, and the table SHALL have none of its rows or all of them once

### Requirement: Insert into Iceberg tables of a Hive Metastore
In a `hive` catalog whose `writes_enabled` is true, `INSERT INTO` SHALL append to Iceberg tables. The commit SHALL hold the table's exclusive lock unless the table turns it off, and SHALL require the metadata location it was built on. It SHALL keep whatever it does not know in the metadata file. Hive tables SHALL be refused.

#### Scenario: Trino writes at the same time
- **WHEN** Arneb and Trino insert into one table at the same time, with or without the lock
- **THEN** the table SHALL have the rows of every statement that succeeded, once

#### Scenario: The answer of the metastore is lost
- **WHEN** the connection breaks after HMS has changed the table
- **THEN** the statement SHALL succeed and its rows SHALL be there once

### Requirement: Column statistics never exclude a matching row
Column bounds written to a manifest SHALL contain every value of the column in the file. A bound that cannot be computed SHALL be left out.

#### Scenario: Long string
- **WHEN** a string column's largest value is longer than 16 characters
- **THEN** the upper bound SHALL be greater than or equal to that value, or absent

### Requirement: Commit a statement at most once
Every commit request of a statement SHALL carry the same snapshot ID and require the table to be at the base snapshot it was built on. The system SHALL NOT build on another base before it has seen that the earlier requests can no longer succeed.

#### Scenario: Concurrent writers
- **WHEN** several writers append to one table at the same time
- **THEN** the table SHALL hold exactly the rows of the statements that reported success, plus those of any whose outcome was reported unknown and that were committed

#### Scenario: Applied, but the answer is lost
- **WHEN** the catalog applies a commit and the client receives a 504
- **THEN** the system SHALL find its snapshot in the table and report success, without adding the rows again

#### Scenario: Schema changed meanwhile
- **WHEN** the table's schema changes between the start of an `INSERT` and its commit
- **THEN** the statement SHALL fail and leave the table unchanged

#### Scenario: Snapshot retention of the branch
- **WHEN** `main` has retention settings of its own
- **THEN** an append SHALL keep them

### Requirement: Never delete files that may be committed
The system SHALL delete only files the statement wrote, and only when it knows they are not part of the table.

#### Scenario: Cancelled while writing
- **WHEN** a statement is cancelled before its commit starts
- **THEN** its files SHALL be deleted and the table SHALL be unchanged

#### Scenario: Unknown outcome
- **WHEN** the outcome of a commit is still unknown after all retries
- **THEN** no file SHALL be deleted
- **AND** the error SHALL say that the outcome is unknown and name the snapshot ID

#### Scenario: Client leaves during the commit
- **WHEN** the client disconnects after the commit has started
- **THEN** the commit SHALL run to its end and its outcome SHALL be logged

### Requirement: Writes obey access control
Iceberg writes SHALL be subject to the access rules, read-only tokens and the audit log, as writes to the memory catalog are.

#### Scenario: Read-only token
- **WHEN** a session with a read-only token runs an `INSERT` into an Iceberg table
- **THEN** it SHALL be refused before any file is written
