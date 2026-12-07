## 1. Connector

- [x] 1.1 `MysqlConfig.aggregation_pushdown_enabled` / `topn_pushdown_enabled` (default `true`), in `Debug`
- [x] 1.2 `pushdown::exact_order` (D3), `exact_filters` (D4); unit tests per type and collation
- [x] 1.3 `pushdown::plan_aggregate` / `render_aggregate` per D5 (COUNT, narrow-integer SUM as BIGINT, decimal SUM, standalone AVG as DOUBLE, MIN/MAX, BOOL_AND/BOOL_OR via MIN/MAX(col + 0), keys-only GROUP BY); unit tests for every accepted and refused form, partial and complete
- [x] 1.4 `pushdown::order_terms` (D6) and `plan_topn` (D7: primary key, complete, partial); unit tests
- [x] 1.5 Catalog: primary key for every table (D9); `TOPN_KEY` / `TOPN_ORDERED_COLUMNS` properties when TopN is enabled
- [x] 1.6 `MysqlDataSource::pushdown_aggregate` / `pushdown_topn` and the statement-per-partition source (D8), with `arneb::rdbms` events

- [x] 1.7 Review: strings longer than `max_sort_length` (read at connect, `sortkey` tag from `CHARACTER_OCTET_LENGTH`) group and sort in Arneb; `MIN` / `MAX` keep them (`exact_compare`); unit tests and fixture table `arneb_test.long_strings` with a live test
- [x] 1.8 Review: the catalog reads `VERSION()` at connect; `AVG` is pushed only to MySQL 8.0.17 or later (`CAST(… AS DOUBLE)`); unit tests per version string

## 2. Server

- [x] 2.1 `CatalogConfig::mysql_config` applies the two switches (no longer refused); round-trip test through serde; startup log shows them

## 3. Tests

- [x] 3.1 Fixture table `arneb_test.agg` (NULLs, all-NULL group, strings equal only under ci / PAD SPACE)
- [x] 3.2 Live (`crates/mysql/tests/pushdown.rs`): aggregate and TopN queries through the engine with pushdown on vs off, identical results; which are pushed checked from the `arneb::rdbms` events
- [x] 3.3 Live: partial aggregate and partial TopN over four splits; primary-key TopN; switches off

## 4. Acceptance (Tier 2, SF1)

- [x] 4.1 mixed-mysql gate 22/22: standalone `_bin`, standalone `_ai_ci` copy, distributed
- [x] 4.2 Per-query evidence of pushed aggregates / TopN in `measurements/`

## 5. Docs

- [x] 5.1 `docs/connectors/mysql.md`: switches, aggregate and TopN sections; `docs/guide/configuration.md`
