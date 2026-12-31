## ADDED Requirements

### Requirement: Plan scans from manifests
The system SHALL find the data files of the pinned snapshot by reading its manifest list and manifests (Avro object container files).

#### Scenario: Live files only
- **WHEN** a manifest contains entries with status `ADDED`, `EXISTING`, and `DELETED`
- **THEN** the scan SHALL include the `ADDED` and `EXISTING` data files and SHALL NOT open any `DELETED` (tombstoned) file

#### Scenario: Provably empty manifests
- **WHEN** a manifest-list entry records zero added and zero existing files
- **THEN** the system SHALL NOT fetch that manifest

### Requirement: Reject row-level delete files
The system SHALL NOT return rows from a snapshot that has live delete files, because it doesn't apply them.

#### Scenario: Position deletes present
- **WHEN** the pinned snapshot has a delete manifest with a live position delete file (for example, after a merge-on-read `DELETE`)
- **THEN** the query SHALL fail with an `unsupported operation` error that names the table, the snapshot, and the delete-file kind, and that suggests compacting the table

#### Scenario: Deletes compacted away
- **WHEN** the table is compacted (for example, with Trino `ALTER TABLE … EXECUTE optimize`) and the new current snapshot has no live delete files
- **THEN** the table SHALL be readable, and its results SHALL match other engines

### Requirement: Reject unsupported data file formats
The system SHALL read only Parquet data files.

#### Scenario: ORC data file
- **WHEN** a live data file has `file_format = ORC` or `AVRO`
- **THEN** the query SHALL fail with an `unsupported operation` error that names the file

#### Scenario: Legacy snapshot without a manifest list
- **WHEN** the pinned snapshot lists its manifests inline (legacy v1) instead of through a manifest list
- **THEN** the query SHALL fail with an `unsupported operation` error

### Requirement: Resolve columns by field ID
The system SHALL match table columns to data-file columns by Iceberg field ID (the Parquet `field_id`), not by name or position.

#### Scenario: Renamed column
- **WHEN** column 2 was renamed from `n_name` to `nation_name` after some files were written
- **THEN** `SELECT nation_name` SHALL return the values from those older files

#### Scenario: Added column
- **WHEN** a column was added after a data file was written
- **THEN** rows from that file SHALL return `NULL` for the column

#### Scenario: Promoted type
- **WHEN** a column was promoted from `int` to `long`
- **THEN** values from files that store it as `int` SHALL be returned as Int64

#### Scenario: Reordered physical columns
- **WHEN** a data file stores the table's columns in a different physical order
- **THEN** each output column SHALL contain the values of the matching field ID

#### Scenario: Files without field IDs
- **WHEN** a data file has no Parquet field IDs
- **THEN** the system SHALL match columns with the `schema.name-mapping.default` table property, or with current column names if that property isn't set

### Requirement: Pushdown into data files
The system SHALL apply projection pushdown, row-group statistics pruning, and row-filter predicate pushdown to each data file, through the same Parquet scan the Hive connector uses. Filter column references SHALL be translated to that file's physical columns by field ID.

#### Scenario: Type-safe filter pushdown
- **WHEN** a pushed filter references a column whose physical type in a file differs from the table type, or compares it to a literal of a different type
- **THEN** that filter SHALL NOT be pushed into that file's Parquet reader. The engine SHALL still evaluate it above the scan

### Requirement: Time travel
`FROM t FOR VERSION AS OF v` SHALL read the snapshot with the ID `v`, or the one
the tag or branch named `v` points to. `FROM t FOR TIMESTAMP AS OF ts` SHALL read
the snapshot that was current at `ts` according to the table's snapshot log. The
columns SHALL be those of the snapshot's schema. The value SHALL be a constant
expression.

#### Scenario: Several versions in one query
- **WHEN** a query joins a table with an earlier version of itself
- **THEN** each scan reads its own snapshot, standalone and on workers

#### Scenario: Column renamed since
- **WHEN** a column was renamed after the snapshot that is read
- **THEN** the query finds it under its old name only

#### Scenario: No such state
- **WHEN** the snapshot has expired, the name does not exist, or the time is before the first snapshot or in the future
- **THEN** the query fails with SQLSTATE `22023` and reads nothing

#### Scenario: Nothing to travel in
- **WHEN** the clause is on a view, a `WITH` query, or a table of a connector that keeps no versions
- **THEN** the query is refused

### Requirement: Metadata tables
`"t$snapshots"`, `"t$history"` and `"t$refs"` SHALL be readable for every Iceberg
table `t`, with the names, columns and contents of Trino's.

#### Scenario: Finding a snapshot
- **WHEN** a query reads `"t$snapshots"`
- **THEN** it returns a row for each snapshot in the table's metadata, whose `snapshot_id` can be used with `FOR VERSION AS OF`

#### Scenario: Denied table
- **WHEN** the user may not read `t`
- **THEN** its metadata tables cannot be read either

#### Scenario: Creating a table of such a name
- **WHEN** `CREATE TABLE` names `"t$refs"`, whether or not there is a table `t`
- **THEN** it is refused
