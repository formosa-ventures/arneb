# Tasks

## 1. Connector

- [x] 1.1 `arneb-elasticsearch` crate: config, REST client (basic, API key, private CA), server and version check
- [x] 1.2 Tables from indices, aliases and data streams; columns from mappings, hidden fields logged, declared arrays
- [x] 1.3 Scan: sliced scrolls, page checks, row count check, scrolls freed when a scan is dropped
- [x] 1.4 Filters as query DSL that never matches too little; `COUNT(*)` of a whole table
- [x] 1.5 Live tests on Elasticsearch and OpenSearch, in CI

## 2. Server

- [x] 2.1 `type = "elasticsearch"` / `"opensearch"` in the config file and in catalogs created at run time
- [x] 2.2 OpenAPI document, TypeScript schema, MCP tool text

## 3. Docs

- [x] 3.1 Connector page, overview, configuration, introduction, README, CLAUDE.md

## Later

- Aggregate and TopN pushdown (`elasticsearch-agg-topn-pushdown`)
- Runtime fields, `nested` fields
- AWS SigV4 authentication
