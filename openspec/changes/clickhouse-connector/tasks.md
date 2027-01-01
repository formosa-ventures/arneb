## 1. Framework (`arneb-rdbms`)

- [x] 1.1 `Dialect` methods with defaults: `render_literal_for`, `render_in_list`, `comparable_columns`, `select_expression`; PostgreSQL and MySQL SQL unchanged (their tests, unit and live)

## 2. Connector (`arneb-clickhouse`)

- [x] 2.1 Config: URL validation, no secret in errors or `Debug`, connection and timeout settings; tests
- [x] 2.2 HTTP client: settings sent with each query, `max_connections`, errors that keep ClickHouse's message
- [x] 2.3 Type mapping, unsupported types hidden with one warning; tests
- [x] 2.4 Dialect: literals per column type, `IN` only where ClickHouse compares exactly, everything else local; tests
- [x] 2.5 Arrow stream decoder that accepts only a complete stream; tests for truncation and an error after `200 OK`
- [x] 2.6 Catalog discovery from `system.*`; one stream per table
- [x] 2.7 Cancel closes the connection and ClickHouse stops the query
- [x] 2.8 Live tests (`crates/clickhouse/tests/live.rs`, skipped without `ARNEB_TEST_CLICKHOUSE_URL`), run on 24.8, 25.8 and 26.8

## 3. Server wiring

- [x] 3.1 `type = "clickhouse"` in config, `ARNEB_CATALOG_<NAME>_PASSWORD`; tests
- [x] 3.2 Catalog build, manage-API validation and redaction, OpenAPI document and TypeScript types
- [x] 3.3 Embedded crate does not link the connector (`scripts/check-embedded-deps.sh`)

## 4. Local environment, benchmark, CI

- [x] 4.1 `clickhouse` compose service with a fixture; Trino `clickhouse` catalog
- [x] 4.2 `clickhouse-tpch-seed`, `queries-mixed-clickhouse/`, `tpch-mixed-clickhouse.toml`, `--layout mixed-clickhouse`
- [x] 4.3 CI test job starts `clickhouse` and sets `ARNEB_TEST_CLICKHOUSE_URL`

## 5. Acceptance (Tier 2, SF1)

- [x] 5.1 Standalone gate 22/22
- [x] 5.2 Distributed gate 22/22, remote queries issued by the workers

## 6. Docs

- [x] 6.1 `docs/connectors/clickhouse.md`, connectors overview, sidebar
- [x] 6.2 README and CLAUDE.md

## Later

- [x] Aggregate pushdown (#732)
- [x] TopN pushdown (`clickhouse-topn-pushdown`)
- [ ] `LIMIT` in the remote query
- [ ] Splits
