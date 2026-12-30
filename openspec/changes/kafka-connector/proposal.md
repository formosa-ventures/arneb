## Why

Events that have not reached the lake yet are only in Kafka, and Arneb could not
read them (#746, part of #629).

## What Changes

- **New crate `crates/kafka`** (`arneb-kafka`): `[[catalogs]] type = "kafka"`.
  Every topic is a table with Trino's column names. A query reads the messages
  the topic held when it was planned.
- **Server**: config, catalog build, validation and redaction for the new type,
  and the field `sasl_mechanism`.
- **Local environment and CI**: a `kafka` compose service with SASL and TLS
  listeners, and live tests in the CI test job.

Not in this change: declared fields, Avro and Protobuf with a schema registry,
message headers (they need the map type of `nested-types`), an upper bound on
`_timestamp` for topics with `LogAppendTime`, and writes.

## Impact

- New dependency `kafka-protocol` (pure Rust, encodings only) with `lz4`, which
  builds a small C library, as `zstd` already does. No OpenSSL.
- No change for existing catalogs. The embedded crate does not link the
  connector.
