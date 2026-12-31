## Why

Logs, events and search data often live only in Elasticsearch or OpenSearch,
and there was no way to join them with lake or database tables in Arneb (#748,
part of #629).

## What Changes

- **New crate `crates/elasticsearch`** (`arneb-elasticsearch`): `[[catalogs]]
  type = "elasticsearch"` or `"opensearch"`, one connector for both. Indices,
  aliases and data streams are tables; reads are sliced scrolls; filters are
  sent as query DSL; `COUNT(*)` of a table is counted by the cluster.
- **Server**: config, catalog build, validation and redaction for the new types.
- **Local environment and CI**: `elasticsearch` and `opensearch` compose
  services, and live tests in the CI test job.

Not in this change: aggregate and TopN pushdown, full-text search functions,
`nested` and runtime fields, index patterns as table names, AWS request signing.

## Impact

- New dependency edge only: `reqwest` is already linked by other connectors.
  The embedded crate does not link the connector.
- No change for existing catalogs.
