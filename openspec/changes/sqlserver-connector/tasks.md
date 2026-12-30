## 1. Framework (`arneb-rdbms`)

- [x] 1.1 `Dialect::pushable_comparison` and `select_top` with defaults; split bounds through `render_literal`; PostgreSQL, MySQL and ClickHouse SQL unchanged
- [x] 1.2 `Translation::drop_oversized`, moved from the ClickHouse connector

## 2. Connector (`arneb-sqlserver`)

- [x] 2.1 Config: URL validation, no secret in errors or `Debug`, TLS settings; tests
- [x] 2.2 Connections: pool, session settings, snapshot isolation, `prefer` fallback, one redirect; a connection left in the middle of a result is closed
- [x] 2.3 Type mapping with the code page in the type tag; tests
- [x] 2.4 Dialect: typed literals, operators and column pairs that compare exactly; tests
- [x] 2.5 Row decoder; tests
- [x] 2.6 Catalog discovery, row counts and primary-key splits
- [x] 2.7 Live tests (`crates/sqlserver/tests`, skipped without `ARNEB_TEST_SQLSERVER_URL`): discovery, types, code pages, filters against an in-memory copy, splits, cancellation, a killed session, snapshot isolation, TLS; run on 2019, 2022 and 2025

## 3. Server wiring

- [x] 3.1 `type = "sqlserver"` in config, `ARNEB_CATALOG_<NAME>_PASSWORD`, `snapshot_isolation_enabled`; tests
- [x] 3.2 Catalog build, manage-API validation and redaction, OpenAPI document and TypeScript types
- [x] 3.3 Embedded crate does not link the connector (`scripts/check-embedded-deps.sh`)

## 4. Local environment, benchmark, CI

- [x] 4.1 `sqlserver` compose service with a fixture and TLS; Trino `sqlserver` catalog
- [x] 4.2 `sqlserver-tpch-seed`, `queries-mixed-sqlserver/`, `tpch-mixed-sqlserver.toml`, `--layout mixed-sqlserver`
- [x] 4.3 CI test job starts `sqlserver` and sets `ARNEB_TEST_SQLSERVER_URL`

## 5. Acceptance (Tier 2, SF1)

- [x] 5.1 Standalone gate 22/22
- [x] 5.2 Distributed gate 22/22, remote queries issued by the workers

## 6. Docs

- [x] 6.1 `docs/connectors/sqlserver.md`, connectors overview, sidebar, configuration
- [x] 6.2 README and CLAUDE.md

## Later

- [ ] Aggregate, TopN and join pushdown
- [ ] Azure SQL Database, Apple silicon: not tested
