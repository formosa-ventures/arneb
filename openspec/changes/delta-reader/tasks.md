## 1. Reader (`arneb-delta`)

- [x] 1.1 Snapshot, protocol check and live files with `delta_kernel` on the registry's object stores
- [x] 1.2 Columns: type mapping, column mapping by name and ID, partition values
- [x] 1.3 Scan over the shared Parquet scan, with deletion vectors on the query's memory pool
- [x] 1.4 Version and table ID in the plan
- [x] 1.5 Tests on tables written by Spark 4.0 / Delta 4.0 and delta-rs, with the scripts that write them

## 2. Wiring

- [x] 2.1 `FormatTable` in the `file` catalog
- [x] 2.2 `[[tables]] format = "delta"`; distributed test with two workers
- [x] 2.3 Embedded crate does not link it (`scripts/check-embedded-deps.sh`)

## 3. Docs

- [x] 3.1 `docs/connectors/delta.md`, overview, sidebar, configuration, README, CLAUDE.md

## 4. Skipping files

- [x] 4.1 By partition values, with `ConstantColumns` (as Hive tables)
- [x] 4.2 By the log's statistics; the range logic of Iceberg moved to `arneb_execution::ValueRange`
- [x] 4.3 Tests: a skipped file is not opened, and no row of the fixtures is lost

## 5. Hive Metastore

- [x] 5.1 `hive` catalogs redirect tables with `spark.sql.sources.provider=delta`, by the SerDe parameter `path`
- [x] 5.2 Checked with tables that Trino 484 and Spark 4.0.1 registered in HMS 4.2

## 6. By path in a query

- [x] 6.1 `read_delta('path')` under `[files] enabled`, also on workers
