## 1. Framework (`arneb-rdbms`)

- [x] 1.1 `Dialect::row_limit`, default `LIMIT n`

## 2. Connector (`arneb-oracle`)

- [x] 2.1 Config: URL validation, no secret in errors or `Debug`, TLS settings; tests
- [x] 2.2 Connections: threads, pool, session settings, CA directory
- [x] 2.3 Type mapping, dialect and decoder; tests
- [x] 2.4 Catalog discovery, names, row counts and primary-key splits
- [x] 2.5 Live tests (`crates/oracle/tests`, skipped without `ARNEB_TEST_ORACLE_URL`): discovery, types, filters against an in-memory copy, splits, cancellation, a killed session, a silent server, TLS

## 3. Server wiring

- [x] 3.1 `type = "oracle"` in config, `ARNEB_CATALOG_<NAME>_PASSWORD`; tests
- [x] 3.2 Catalog build, manage-API validation and redaction, OpenAPI document and TypeScript types
- [x] 3.3 Embedded crate does not link the connector (`scripts/check-embedded-deps.sh`)

## 4. Local environment, benchmark, CI

- [x] 4.1 `oracle` compose service with a fixture; Trino `oracle` catalog
- [x] 4.2 `oracle-tpch-seed`, `queries-mixed-oracle/`, `tpch-mixed-oracle.toml`, `--layout mixed-oracle`
- [x] 4.3 CI job `test-oracle`, `scripts/test-connector.sh oracle`

## 5. Acceptance (Tier 2, SF1)

- [x] 5.1 Standalone gate 22/22
- [x] 5.2 Distributed gate 22/22, remote queries issued by the workers

## 6. Docs

- [x] 6.1 `docs/connectors/oracle.md`, connectors overview, sidebar, configuration
- [x] 6.2 README and CLAUDE.md

## Later

- [x] Dynamic filters on DECIMAL join keys, in the engine (`openspec/changes/decimal-dynamic-filters`)
- [ ] Aggregate, TopN and join pushdown
- [ ] Interrupting a statement, once the driver can
- [ ] Autonomous Database, and 12c to 19c: not tested
