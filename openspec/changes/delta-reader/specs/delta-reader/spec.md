## ADDED Requirements

### Requirement: Latest version
A query on a Delta table SHALL read the live files of the table's latest version
at planning time, and no other files of its directory. Every node SHALL read the
version that was planned.

#### Scenario: After DELETE, OPTIMIZE and a checkpoint
- **WHEN** rows were deleted, files merged and a checkpoint written by Spark or delta-rs
- **THEN** a query returns the rows those engines return

#### Scenario: Commit after planning
- **WHEN** a commit is added between planning and the scan on a worker
- **THEN** the worker reads the planned version

#### Scenario: Table replaced
- **WHEN** the table is deleted and another is created at its path after planning
- **THEN** the scan fails with an error saying so

### Requirement: Reader features
Deletion vectors, column mapping, type widening, `timestampNtz` and v2
checkpoints SHALL be applied. A table that needs a reader feature that is not
implemented SHALL be refused with an error naming the feature.

#### Scenario: Unknown feature
- **WHEN** the protocol lists a reader feature Arneb does not know
- **THEN** a query on the table fails with an error that contains its name

#### Scenario: Deletion vector in a split file
- **WHEN** a file with a deletion vector is read as several splits
- **THEN** no deleted row is returned and no other row is missing

#### Scenario: Column added again
- **WHEN** a mapped column was dropped and one with its name added
- **THEN** rows from before have NULL in it

### Requirement: Storage of data files
A data file outside the table's directory SHALL be read only from the same kind
of storage as the table.

#### Scenario: Local file in a remote log
- **WHEN** the log of a table in an object store names a `file://` path
- **THEN** the query fails

### Requirement: Skipping files
A data file SHALL NOT be opened when its partition values or statistics in the
log show that no row of it passes the scan's filters. A file SHALL be read when
the log does not settle that.

#### Scenario: Partition value
- **WHEN** a query filters on a value of a partition column
- **THEN** only files with that partition value are opened

#### Scenario: Timestamp cut to milliseconds
- **WHEN** the highest value in the statistics is below the real one because it
  was cut to milliseconds, and a query looks for the real one
- **THEN** the row is found

### Requirement: Tables in a Hive Metastore
A `hive` catalog SHALL read a table whose metastore entry names `delta` as its
Spark provider from its transaction log. A table whose log cannot be read SHALL
be an error that says why, not a missing table.

#### Scenario: Removed files
- **WHEN** rows of such a table were deleted and its old files are still in its
  directory
- **THEN** a query through the `hive` catalog does not return them

### Requirement: Reading by path
`read_delta('path')` SHALL read the latest version of the table in that
directory for the users who may read files, and be refused for others.

#### Scenario: Reading files is off
- **WHEN** a server without `[files] enabled` gets `read_delta('path')`
- **THEN** the query fails as `read_parquet` does
