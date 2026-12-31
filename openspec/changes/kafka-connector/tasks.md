## 1. Connector (`arneb-kafka`)

- [x] 1.1 Config: URL with several servers, no secret in errors or `Debug`, TLS and SASL settings; tests
- [x] 1.2 Client: versions, metadata without creating topics, offsets, fetch, retries, connection pool
- [x] 1.3 SASL PLAIN and SCRAM (RFC 7677 example as a test), TLS with the shared `ssl_mode` levels
- [x] 1.4 Record batches: aborted transactions, control records, partial batches, `LogAppendTime`; tests
- [x] 1.5 Splits carried in the plan; tests
- [x] 1.6 Partition, offset and lower time bounds narrow the ranges; tests
- [x] 1.7 Live tests (`crates/kafka/tests/live.rs`, skipped without `ARNEB_TEST_KAFKA_URL`), run on 3.9 and 4.4

## 2. Server wiring

- [x] 2.1 `type = "kafka"` and `sasl_mechanism` in config; tests
- [x] 2.2 Catalog build, manage-API validation and redaction, OpenAPI document and TypeScript types
- [x] 2.3 Embedded crate does not link the connector (`scripts/check-embedded-deps.sh`)

## 3. Local environment, CI, docs

- [x] 3.1 `kafka` compose service with SASL and TLS listeners
- [x] 3.2 CI test job starts `kafka` and sets `ARNEB_TEST_KAFKA_URL`
- [x] 3.3 `docs/connectors/kafka.md`, connectors overview, configuration, sidebar

## 4. Acceptance

- [x] 4.1 A topic joined with a table of another catalog, on a coordinator with a worker

## Later

- [ ] Declared JSON fields
- [x] Avro with a schema registry (`openspec/changes/kafka-schema-registry`)
- [ ] Protobuf with a schema registry
- [ ] Message headers
- [ ] Upper bound on `_timestamp` for `LogAppendTime` topics
