## 1. Workspace setup

- [x] 1.1 Create `crates/mysql` (`arneb-mysql`), add it to the workspace members, and add `mysql_async` (`default-features = false`, `minimal-rust`) to `[workspace.dependencies]`
- [x] 1.2 Forbid `mysql_async`, `mysql_common` and `arneb-mysql` in the embedded crate (`scripts/check-embedded-deps.sh`)

## 2. Connector (`arneb-mysql`)

- [x] 2.1 `MysqlConfig`: URL validation (scheme, no password, no URL echo in errors), pool options, session setup (`time_zone`, `net_write_timeout`), redacting `Debug`; tests
- [x] 2.2 Type mapping per D5 with the remote-type tag (`unsigned`, `bin`, `!unsupported`); tests for every type, collation and pad attribute
- [x] 2.3 `MysqlDialect` per D2–D4: backtick quoting, literal rendering, per-column pushability, `empty_select_list = "1"`; tests through `translate_filters`
- [x] 2.4 Binary-protocol row decoder into Arrow builders (all mapped types, NULLs, integer range checks, exact decimals, zero/invalid dates as errors, zero-column projections); tests
- [x] 2.5 Catalog: databases as schemas (system databases hidden), tables and views, column order, `TABLE_ROWS` statistics, name resolution, access gate, single-integer-PK split plan on the coordinator
- [x] 2.6 Connector factory + data source: partitions from properties, per-partition `exec_iter`, batch flush at `batch_size`, decode-buffer memory reservation, `arneb::rdbms` debug event per remote query, stacked-filter and dynamic-filter pushdown
- [x] 2.7 Pool wait and connect timeouts with errors naming the setting
- [x] 2.8 Live tests (`crates/mysql/tests/live.rs`, skipped without `ARNEB_TEST_MYSQL_URL`): discovery, type round-trip, unsupported type, pushed filters vs remote results, collation rules, splits, limit and empty projection, cancellation on a one-connection pool, full pool, memory release, connection errors, dynamic `IN` lists, name resolution

## 3. Server wiring

- [x] 3.1 `CatalogConfig::mysql_config` (required URL, positive sizes, PostgreSQL-only options refused), `ARNEB_CATALOG_<NAME>_PASSWORD`, name-collision check; config tests
- [x] 3.2 `catalogs.rs`: build `type = "mysql"` on every role, log effective settings, manage-API validation and redaction; tests
- [x] 3.3 Read-only: no DDL provider, so `INSERT` / `CREATE TABLE` fail with the engine's read-only error (checked by hand against the fixture)

## 4. Local environment, benchmark, CI

- [x] 4.1 `mysql` compose service (MySQL 8.4.13, host port 3307, general log) with `docker/mysql/init/01-fixture.sql`; Trino `mysql` catalog
- [x] 4.2 `mysql-tpch-seed` profile (`utf8mb4_0900_bin` database, shared table script, primary keys)
- [x] 4.3 `qualify_queries.py --remote-catalog`, `queries-mixed-mysql/`, `tpch-mixed-mysql.toml`, `blast_radius_oracle.py --layout mixed-mysql`
- [x] 4.4 CI test job starts `mysql` and sets `ARNEB_TEST_MYSQL_URL`

## 5. Acceptance (Tier 2, SF1)

- [x] 5.1 Standalone gate 22/22 on `utf8mb4_0900_bin`
- [x] 5.2 Standalone gate 22/22 on a `utf8mb4_0900_ai_ci` copy, with no string predicate pushed
- [x] 5.3 Distributed gate 22/22 (coordinator + 2 workers), remote queries issued by workers
- [x] 5.4 Pushdown evidence and gate logs in `measurements/`

## 6. Docs

- [x] 6.1 `docs/connectors/mysql.md`, connectors overview, sidebar
- [x] 6.2 README and CLAUDE.md

## 7. Follow-ups (not in this change)

- [ ] 7.1 Aggregate and TopN pushdown for MySQL (D11)
- [ ] 7.2 `KILL QUERY` on a dropped scan instead of draining (D9)
- [ ] 7.3 Per-operator pushability in `arneb-rdbms` so `=` / `IN` / `LIKE` push on case-insensitive collations, with `LIMIT` withheld (D2.3)
- [ ] 7.4 `TIME` and `YEAR` types
- [ ] 7.5 `default_schema` from the URL's database (open question)
- [x] 7.6 TLS to MySQL (`ssl_mode`, `ssl_root_cert`)
