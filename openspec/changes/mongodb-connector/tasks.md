## 1. Connector (`arneb-mongodb`)

- [x] 1.1 Config: URL with several servers, allowed options, no secret in errors or `Debug`; tests
- [x] 1.2 Databases, collections and views as schemas and tables, also for a user without `listCollections`
- [x] 1.3 Columns from a sample and from `_schema`; tests
- [x] 1.4 BSON to Arrow with an error for a value that does not fit; tests
- [x] 1.5 Projection, filter, `LIMIT` and `COUNT(*)` pushdown; tests
- [x] 1.6 Ranges of `_id` carried in the plan
- [x] 1.7 Live tests (`crates/mongodb/tests/live.rs`, skipped without `ARNEB_TEST_MONGODB_URL`), run on 6.0, 7.0, 8.0 and 8.2

## 2. Server wiring

- [x] 2.1 `type = "mongodb"` and `schema_sample_size` in config; tests
- [x] 2.2 Catalog build, manage-API validation and redaction, OpenAPI document and TypeScript types
- [x] 2.3 Embedded crate does not link the connector (`scripts/check-embedded-deps.sh`)

## 3. Local environment, CI, docs

- [x] 3.1 `mongodb` compose service
- [x] 3.2 CI test job starts `mongodb` and sets `ARNEB_TEST_MONGODB_URL`
- [x] 3.3 `docs/connectors/mongodb.md`, connectors overview, configuration, sidebar

## 4. Acceptance

- [x] 4.1 A collection joined with a table of another catalog, on a coordinator with a worker
- [x] 4.2 TLS with a private CA

## Later

- [ ] Pushdown of aggregates with `GROUP BY`, of `ORDER BY ... LIMIT` and of `LIKE 'prefix%'`
- [ ] Ask only for the fields of an object that a query reads
- [ ] Snapshot reads on replica sets
