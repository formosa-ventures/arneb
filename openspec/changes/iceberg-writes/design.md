## Context

Checked on `main` at `f5eb7f0`:

- `DDLProvider` (`crates/connectors/src/traits.rs`) is synchronous and takes
  every batch at once. `INSERT` and CTAS (`crates/engine/src/command.rs`)
  collect the whole source result on the coordinator first.
- `BatchSink::ready` holds a query back for a slow sink. Local execution
  awaits it; `QueryCoordinator::execute_once` only calls `push`.
- `RestClient::get` retries 429, 502, 503 and 504. That is wrong for a
  commit, which may have been applied.
- `manifest.rs` and `metadata.rs` keep only the fields a scan needs.
- File pruning (`prune.rs`) trusts the column bounds in manifests, so a wrong
  bound makes queries silently lose rows.
- `check_write_privileges` already covers every DDL/DML plan, read-only
  tokens included.
- Query retry skips plans whose `writes_data()` is true, but the coordinator
  is handed only the *source* of an `INSERT`, so that source is retried.

## Goals / Non-Goals

**Goals**

- Tables written by Arneb read identically in Trino and Spark, and the other
  way round.
- Concurrent writers lose no rows; no statement is applied twice.
- A crash at any step leaves the table readable and correct.
- Memory stays bounded whatever the size of the result.

**Non-Goals**

- Row-level changes, overwrites, format v1/v3, sorted writes, table
  maintenance, vended credentials, the embedded engine (which does not link
  `arneb-iceberg`).

## Decisions

### D1. The coordinator writes data files first, workers later

#640 starts with worker-side writes. Here the first version writes on the
coordinator, through the sink `COPY` uses. The commit protocol, where the
correctness risk is, is the same either way, and it can be proven without
fragmenter changes. Worker-side writes follow as their own PR (D9).

### D2. An async, two-phase interface

`TableWriteProvider` (working name), offered optionally by `ConnectorFactory`:

- `begin_insert` / `begin_create`: checks the table and returns a
  serializable handle (locations, schema, field IDs), without credentials.
- `writer(handle)`: takes batches, returns file descriptions.
- `commit(handle, files)`: `Committed`, `NotCommitted` or `Unknown`.
- `abort(handle)`: deletes files; called only when nothing was committed.

`begin_insert` loads the table once and pins its UUID, schema ID, partition
spec ID and `main` snapshot (S0). The planner resolves the table separately,
so a different schema ID there fails the statement.

### D3. Refuse what cannot be written faithfully, before writing a file

- A format version other than 2; a default partition spec with a transform
  Arneb does not know, or one on a `uuid` column itself (D10).
- Columns Arneb hides (`time`, nested types): they would become `NULL`
  without the user knowing.
- `write.format.default` other than Parquet.

CTAS maps `TINYINT` and `SMALLINT` to `int`, second and millisecond
timestamps to microseconds, and `CHAR(n)` to `string`. Nanosecond timestamps
(format v3) and nested types are errors.

### D4. One directory per statement

Data files go to `<data path>/<query_id>/`. Iceberg never derives anything
from paths, so this is valid, and cleaning up needs no listing of the whole
table. `write.data.path` and `write.metadata.path` are honored. Files roll
over at about 512 MB, Iceberg's default target.

### D5. Statistics are right or absent

Bounds come from Parquet statistics. Strings are cut to 16 characters and
the upper bound rounded up; one that cannot be rounded up is left out.
Floating-point columns get no bounds at first, because Parquet statistics do
not count NaN.

### D6. One snapshot ID per statement, and every request requires `main` = S0

The manifest is written once: its entries leave the sequence number to be
inherited. Each attempt on a new base writes a new manifest list, which
carries every existing entry over with all its fields. The server writes the
metadata JSON.

An `INSERT` commit sends `add-snapshot` and `set-snapshot-ref` with
`assert-table-uuid`, `assert-ref-snapshot-id` (`main` = S0, `null` for an
empty table), `assert-current-schema-id` and `assert-default-spec-id`.

| Answer | Action |
|---|---|
| 200 | Committed |
| Connection failed before sending, 429 | Send again |
| 401, 419 | Renew the token once, send again |
| 409, 408, any 5xx, timeout, broken connection | Reload the table (below) |
| Any other 4xx | Not committed. If an earlier request on this S0 is unresolved, reload the table first |

After a reload (`snapshots=all`; `load_table` asks for `refs`, which hides a
snapshot another writer has already built on):

0. The table cannot be loaded, is gone, or has another UUID: `Unknown`, and
   the files stay. This holds after a 409 as well, because a proxy that
   repeats a request may answer 409 to one that was applied.
1. Our snapshot is there, or named as a parent: committed.
2. `main` moved, but the history does not reach back to S0: snapshots have
   expired, and ours may be one of them. If the current manifest list has a
   manifest that our snapshot added: committed. If not, and the last outcome
   was unknown: `Unknown`, as the manifests may have been rewritten.
3. `main` moved: no request that required S0 can succeed any more. Take the
   new `main` as S0, rewrite the manifest list, send again. If the schema or
   partition spec changed, stop: not committed.
4. `main` is still S0 and the last outcome was unknown: send the same request
   again. If the first one lands after all, the second gets a 409.
5. `main` is still S0 after a 409 or another 4xx: stop. Not committed, unless an earlier
   request on this S0 is unresolved, in which case the outcome is `Unknown`.

The REST specification defines 500, 502 and 504 as "commit state unknown" and
says a 503 may have been partially processed, so all 5xx are treated alike.
At most 4 retries, from 100 ms, doubling.

### D7. CTAS is one commit

`stage-create` returns the initial metadata without creating the table. The
commit then sends that metadata and the first snapshot with `assert-create`.
There is no S0, so after an unknown outcome the table UUID decides: ours
means committed, another one means a name conflict, no table means send
again. A catalog without `stage-create` gets a clear error, not a
create-then-insert that could leave an empty table behind.

### D8. Delete only our own files, and only when nothing was committed

| Failure | Table | Files |
|---|---|---|
| Error, cancel or lost worker while writing | unchanged | statement directory deleted in the background |
| Commit refused | unchanged | the same, plus our manifests and lists by name |
| Success after a rebase | updated | manifest lists of earlier attempts deleted, never the one the snapshot names |
| Unknown outcome | unknown | all kept; the error names the snapshot ID and location |
| Coordinator crash | old or new version, never half | kept, as orphans |
| Cleanup fails | unchanged | WARN with the path |

- Once a commit starts it runs in its own task to the end, so a client
  disconnect or `statement_timeout` cannot cut it off. The outcome is logged.
- The snapshot summary carries the query ID.
- `BatchSink::reset` (query retry) deletes the files written so far.
- Parquet and upload buffers are reserved on the query's memory pool.
- Orphans are removed with Trino's or Spark's `remove_orphan_files`. The docs
  must say that its retention has to exceed the longest write, and recommend
  a bucket lifecycle rule for incomplete multipart uploads.

### D9. Worker-side writes reuse the exchange

The query is split into stages as ever. When the root stage only projects,
filters or unions rows, that work moves into the stages below, and their tasks
write: each sends one row per file, which reaches the coordinator through the
existing Flight exchange. The task descriptor carries the write handle. There
is no plan node for it, so no planner rule has to know about writes.

Otherwise (a `LIMIT`, `VALUES`) the coordinator writes, as in the first version.

Query retry still works. A run that is repeated gets a new directory, so files
of the first run are never committed and can be deleted as a whole. A worker
that was declared lost may still write a file after that; it is never
committed.

Rows are not redistributed by partition value: a partition gets up to one file
per task.

Two stages with the same plan each write files of their own (`SELECT * FROM t
UNION ALL SELECT * FROM t`), so a stage that writes must never run once in the
place of its copies. The commit refuses a file that is reported twice.

### D10. Partitioned tables

All transforms the reader knows. A task keeps a bounded number of files open
and closes the least recently used one beyond that. Two `apache-avro` 0.23
quirks (checked with a small program) must be handled for partition values:
it drops `adjust-to-utc` on timestamps and writes `precision` and `scale`
twice on decimals. It keeps `field-id`, `element-id` and `logicalType: map`.
So Arneb writes the header of the Avro files itself, with the schema as is.

A partition whose file was closed to make room gets another one, at most 1,000
times in a statement. After that the statement fails and asks for an `ORDER BY`:
rows in random order over thousands of partitions would make a file for every
few rows.

Readers disagree on the order of `uuid` values (signed or unsigned), so a
manifest list summary that is right for one would make another skip rows.
Tables partitioned by the identity of a `uuid` column are refused.

### D11. Hive Metastore last

There Arneb writes the metadata JSON itself, keeping unknown fields, and
points the table to it with `alter_table`.

Trino 484 and Iceberg 1.10.1 (Spark) both take the table's exclusive HMS
lock by default. With `engine.hive.lock-enabled=false` on the table, or
their own setting, they use a conditional `alter_table` instead
(`expected_parameter_key`, HIVE-26882: HMS 2.3.10 and 4.0.0-beta-1). Writers
that lock and writers that do not are only safe together if every one of
them sends the condition. So Arneb takes the lock unless the table says
otherwise, and sends the condition always: an HMS that does not know it
ignores it.

Only the parameter in HMS counts as the table's word. Trino does not send
the condition when it locks, and it looks for the property in HMS alone,
while its own `CREATE TABLE` writes it to the metadata file alone. Arneb
first took the file's word as well, did not lock such a table, and Trino's
commits overwrote some of Arneb's.

The commit loop is the one for REST catalogs. `TableCatalog` is what it needs
of a catalog; the Hive implementation applies the same request, requirements
and updates, to the metadata file under the lock. An exception from
`alter_table` does not decide the outcome, because HMS repeats a call on its
own and may refuse what it has done: Arneb looks where the table points.

`CREATE TABLE` and `DROP TABLE` are left out. A Hive catalog would have to say
whether a new table is an Iceberg or a Hive one.

### Why not `iceberg-rust`

0.11.0 still needs Arrow 58.4; the workspace is on Arrow 60. This follows
decision 1 of `iceberg-connector`.

## Risks / Trade-offs

- **Single-node write speed** until D9. Not measured.
- **Many small files and manifests.** Every `INSERT` adds a manifest; the
  docs recommend compaction with Trino or Spark.
- **Rollback during a commit retry.** If someone rolls `main` back to S0
  while an old request is still in flight, it could be applied late.
- **The catalog must be linearizable**: it checks requirements and applies
  updates atomically, and a reload sees the latest state.

## Open Questions

Implementation follows the proposed answers unless the review changes them.

- **Q1.** Is a coordinator-side first version acceptable (D1)? Proposed: yes.
- **Q2.** Does CTAS belong in the first version (D7)? Proposed: yes.
- **Q3.** Should `DROP TABLE` ask the catalog to purge data? Proposed: no
  (`purgeRequested=false`).
- **Q4.** Which production REST catalog do we verify against? Undecided;
  Compose has only Apache's test fixture. Needed before task 6.4.
