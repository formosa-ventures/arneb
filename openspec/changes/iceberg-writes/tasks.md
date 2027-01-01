Each numbered section is one PR. Sections 1–6 are the first version.

## 1. Write interface

- [x] 1.1 `TableWriteProvider` and its handle, file description and commit outcome types; optional method on `ConnectorFactory`
- [x] 1.2 `writes_enabled` in `CatalogConfig`: validation, startup log, state store, manage API
- [x] 1.3 `QueryCoordinator::execute_once` awaits `BatchSink::ready`, behind an async lock that a dropped run releases
- [x] 1.4 Tests: slow sink stays bounded in distributed mode; worker loss while waiting; `COPY` and memory tables unchanged

## 2. Manifest writers

- [x] 2.1 Avro writers for v2 manifests and manifest lists
- [x] 2.2 Carry existing manifest-list entries over with every field, v1 spellings included
- [x] 2.3 Tests: round trip through the reader; a manifest list written by Trino keeps all its fields

## 3. Data file writer

- [x] 3.1 Parquet with field IDs, rollover, streaming upload, abort of unfinished uploads
- [x] 3.2 Counts and bounds (D5)
- [x] 3.3 Memory reservation on the query pool
- [x] 3.4 Tests: bounds of every type; random data returns the same rows with file pruning on and off

## 4. REST commit

- [x] 4.1 `POST` without the retry rules of `GET`; answers classified as in D6
- [x] 4.2 The commit loop: reload, rebase, send again, unknown outcome
- [x] 4.3 Extend the fake catalog of `rest_tests.rs` to fail before or after applying a commit (409, 500, 502, 503, 504, timeout, disconnect)
- [x] 4.4 Tests: every failure on both sides; N concurrent writers; unresolved request followed by a 4xx keeps the files

## 5. INSERT

- [x] 5.1 Route `INSERT` through the interface; table checks (D3); schema ID check
- [x] 5.2 Cleanup, cancel, detached commit, `reset`
- [x] 5.3 Tests: switch off, read-only token, denied by rules, audit entry
- [x] 5.4 Spark in Compose; cross-engine workflow (daily, and when `crates/iceberg` changes)
- [x] 5.5 Fault script: kill the coordinator while writing, before and after the commit; Trino checks the table
- [x] 5.6 Docs: setup, guarantees, unknown outcomes, orphan files

## 6. CREATE TABLE AS SELECT

- [x] 6.1 `stage-create`, type mapping, commit with `assert-create`
- [x] 6.2 Unknown outcome decided by table UUID; name conflicts
- [x] 6.3 Tests: a failed CTAS leaves no table; a catalog without `stage-create` gets a clear error
- [x] 6.4 Run the first version once against Polaris 1.10.0 and Lakekeeper 0.13.9, the candidates for Q4

## 7. Worker-side writes

- [x] 7.1 Tasks write the rows of their stage and send file descriptions (no redistribution by partition)
- [x] 7.2 Fault test that kills a worker
- [ ] 7.3 SF30 write numbers (Tier 3)

## 8. Partitioned tables

- [x] 8.1 Partition values for every transform the reader knows; partition summaries in the manifest list
- [x] 8.2 Bounded open files (redistribution by partition comes with the workers, section 7)
- [x] 8.3 Avro partition schema for timestamps and decimals (D10)
- [x] 8.4 Tests: partition values equal Trino's

## 9. CREATE TABLE and DROP TABLE

- [x] 9.1 Both over REST (the cached names may stay: a table that is gone is a 404 when it is loaded)
- [x] 9.2 Purge behavior as decided in Q3

## 10. Hive Metastore

- [x] 10.1 Find out how Trino and Spark guard HMS commits; choose lock or conditional alter (both, see D11)
- [x] 10.2 Metadata JSON writer that keeps unknown fields; commit; concurrent writes with Trino
