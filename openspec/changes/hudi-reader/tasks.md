## 1. Reader (`arneb-hudi`)

- [x] 1.1 `hoodie.properties`, with a refusal for tables that need more
- [x] 1.2 Timeline layouts 1 and 2: completed, pending and archived commits
- [x] 1.3 Columns from the Avro schema of the last commit
- [x] 1.4 Live files, replaced file groups, row count from the commits
- [x] 1.5 Last commit, pending commits and fingerprint in the plan
- [x] 1.6 Skipping partitions
- [x] 1.7 Tests on tables written by Spark 3.5 with Hudi 0.15.0, 1.0.2 and 1.2.1, with the script that writes them

## 2. Wiring

- [x] 2.1 `[[tables]] format = "hudi"`; distributed test with two workers
- [x] 2.2 Embedded crate does not link it (`scripts/check-embedded-deps.sh`)

## 3. Hive Metastore

- [x] 3.1 Tell Hudi tables by their provider or input format; read them by their location
- [x] 3.2 Checked against Hive Metastore 3.1.3 and 4.2.1 with tables that Spark 3.5 and Hudi's sync registered

## 4. Docs

- [x] 4.1 `docs/connectors/hudi.md`, overview, sidebar, configuration, README, CLAUDE.md
