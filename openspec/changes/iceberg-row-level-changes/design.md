## Context

`iceberg-writes` gave connectors a two-phase write (files, then one commit),
writers on the workers, and commits that are never applied twice. The reader
applies position deletes, equality deletes and deletion vectors. What is missing
is a way to name rows, files that delete them, and a commit that notices when
the rows have changed since they were read.

## Goals / Non-Goals

**Goals:** the rows Trino would change for the same statement; results that Trino
and Spark read; no lost change next to other writers; the same path alone, on a
cluster, over REST and HMS.

**Non-Goals:** copy-on-write, format v3 writes, equality deletes, and removing
data from storage.

## Decisions

### D1: Merge-on-read

A statement writes position delete files and leaves the data files alone. Trino
does only this; Spark does either, by `write.delete.mode`.

- A small change to a large table writes little, and the reader has applied such
  files since #643.
- Reads get slower with every delete until somebody compacts the table, which
  Arneb does not do. On TPC-H SF10 with 5% of the rows deleted, scans took about
  10–15% longer.
- *Alternative: copy-on-write.* Reads stay fast, but one row costs a rewrite of
  its file, all columns have to be written faithfully (nested ones cannot be yet),
  and two statements on one file always conflict. It can be added later as the
  behavior for `write.delete.mode = copy-on-write`, which Arneb ignores for now as
  Trino does.

### D2: Row IDs are columns of the scan

`TableProvider::with_row_ids` gives the table with more columns after its own:
for Iceberg `$path`, `$pos` and `$partition` (the partition spec and values of the
data file). `DELETE` is planned as `SELECT <row IDs> FROM t WHERE ...`, whose
result goes to the connector like that of an `INSERT`. So every condition a
query can have works, with its pushdown, joins and distribution.

- Positions come from the Parquet reader's row-number column, which counts rows
  that filters, pruning and splits leave out.
- The columns are qualified with a name no query can write, so they do not clash
  with the table's columns and are not visible to users.
- Such a scan has a name of its own (`scan_name`), as a scan of an old version
  has: a subquery on the same table reads it without row IDs.
- The plan is `InsertInto` with a `RowChange`, not a node of its own: rules that
  walk plans treat it as the write it is.
- Tables without row IDs (the `memory` catalog, databases on disk) are deleted
  from as before.

### D3: One delete file for each data file and task

The writer keeps a bitmap of positions for each data file and writes each to a
file of its own at the end, or earlier when memory is short. Equal bounds of
`file_path`, and `referenced_data_file`, let readers open only what they need.
With the files of a Trino table that is also what Trino writes.

Delete files are in the partition of their data file, in one manifest for each
partition spec. An old spec may be computed from a column the table no longer has,
so its manifest carries the schema that still has it.

### D4: What makes a statement conflict

A commit goes on top of the current snapshot. If that is not the one the
statement has read, both are compared. Manifests never change, so what happened
in between is in the manifests only one of them names. This needs neither the
snapshots in between nor trust in their summaries.

| Since it was read | `DELETE` |
|---|---|
| A data file with deleted rows is gone | conflict |
| Rows were added | conflict, unless `write.delete.isolation-level` is `snapshot` |
| Rows were deleted | fine: the deletes add up |
| Deleted rows are back (rollback) | conflict, unless `snapshot` |

`UPDATE` and `MERGE` add: rows were deleted from a data file the statement
changes. Otherwise a row that is gone would come back with new values.

A conflict is SQLSTATE `40001`, and nothing has changed. Trino and Spark look only
at new files that can have rows for the condition; Arneb does not yet (Open
Questions).

### D5: What is refused

Format versions other than 2, and delete formats other than Parquet. Unlike an
`INSERT`, a `DELETE` takes tables with columns Arneb cannot write, as it writes
none of them.

### D6: How a `MERGE` is planned

In three steps, so that every condition is evaluated once for a row and a value
only for the rows of its clause:

1. `source LEFT JOIN t ON condition` with the row IDs of `t`, an inner join if
   there is no `INSERT`. A row matched if it has a row ID.
2. The number of the first clause that applies.
3. For each of these rows the new values, the row ID, and whether the table gets
   the new row. Each value is cast to its column's type, so the clauses need not
   agree on one.

A row of `t` that several source rows change is an error (`21000`). Each writer
sees repeats among its own rows in its bitmaps. Two writers can have rows of one
data file, so the commit reads the delete files of such data files back and
compares them. *Alternative: a count per row ID in the plan*, which would send
every changed row through a shuffle or a sort.

A `MERGE` into a table without a snapshot conflicts with any that is there at the
commit: two of them at the same time would add the same keys.

## Risks / Trade-offs

- **Erasure.** Deleted rows stay in the data files until the table is compacted,
  its snapshots expire and orphans are removed. The docs say so.
- **Concurrent inserts.** A table with a steady stream of inserts makes a long
  `DELETE` fail again and again with the default isolation level. The property is
  the way out until Q1 is done.
- **Deleting everything** writes a position for each row instead of dropping the
  files (Q2).

## Open Questions

- Q1: Check new files against the condition, as Trino does.
- Q2: Drop a data file whose rows are all deleted, and a whole table without
  reading it. This takes rewriting manifests without losing a field.
- Q3: Deletion vectors for format v3.
