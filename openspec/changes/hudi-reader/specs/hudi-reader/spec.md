## ADDED Requirements

### Requirement: Latest state
A query on a copy-on-write Hudi table SHALL read, of each file group, the latest
file of a commit that had completed when the query was planned, and no file group
that a completed `replacecommit` took out. Every node SHALL read the same files.

#### Scenario: After updates, deletes, overwrites and clustering
- **WHEN** Spark changed a table in these ways
- **THEN** a query returns the rows Spark returns

#### Scenario: Commit that did not complete
- **WHEN** a commit is requested or in flight
- **THEN** its files are not read, and those it replaces are

#### Scenario: Commit that completes after planning
- **WHEN** a commit, before or after the planned one, completes between planning and the scan on a worker
- **THEN** the worker does not read its files

#### Scenario: Archived commits
- **WHEN** the commit of a live file is no longer in the active timeline
- **THEN** the file is read

#### Scenario: Files gone
- **WHEN** a worker does not find the files that were planned
- **THEN** the scan fails with an error that says to run the query again

### Requirement: Tables that cannot be read
A merge-on-read table, a table version other than 6, 8 and 9, data files that are
not Parquet, a bootstrapped table, and a table with a schema history SHALL be
refused with an error that says which of these it is.

#### Scenario: Merge-on-read
- **WHEN** a merge-on-read table is queried
- **THEN** the query fails, even if the table has no log files

### Requirement: Tables in a Hive Metastore
A `hive` catalog SHALL read a table as a Hudi table if its Spark provider is
`hudi` or its input format is one of Hudi's, from the table's location, never as
a plain Hive table.

#### Scenario: Registered by Spark or by Hudi's sync
- **WHEN** a copy-on-write table was created in Spark SQL, or written by the DataFrame writer with the sync enabled
- **THEN** a query through the `hive` catalog returns the rows Spark returns

#### Scenario: Merge-on-read
- **WHEN** the merge-on-read table, or its `_ro` or `_rt` table, is queried
- **THEN** the query fails with an error that says why, and the table stays in listings

### Requirement: Skipping partitions
A file SHALL NOT be opened if its partition's path shows that no row passes the
filters. A path SHALL only be used when it has the column's own value.

#### Scenario: Timestamp-based key generator
- **WHEN** the path has the month of a timestamp column and a filter compares the column
- **THEN** no file is skipped because of its path
