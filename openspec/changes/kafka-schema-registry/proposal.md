# Kafka: read messages with a schema registry

## Why

Most Avro and Protobuf topics carry only a schema ID, and the schema is in a
schema registry. The connector shows their messages as `_message_corrupt`, so
they cannot be queried at all (#773).

## What Changes

- `kafka` catalogs take `schema_registry_url`, `schema_registry_user`,
  `schema_registry_password` and `schema_registry_ssl_root_cert`.
- The fields of a topic's latest Avro schemas (`<topic>-value`, `<topic>-key`)
  are columns after the nine that every topic has.
- With a decoder, `_message_corrupt` and `_key_corrupt` say whether decoding failed.
- The schema ID before JSON messages is left out of `_message` and `_key`.
- Protobuf follows in a second pull request.

Catalogs without `schema_registry_url` do not change.

## Impact

- Code: `arneb-kafka` (`registry.rs`, `avro.rs`, `value.rs`, `decode.rs`), server
  config, manage API, OpenAPI document.
- New dependency of `arneb-kafka`: `reqwest`, which the workspace has already.
