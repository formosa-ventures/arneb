## 1. Connector

- [x] 1.1 `MysqlConfig.join_pushdown_enabled` (default `false`, D1), in `Debug`
- [x] 1.2 `pushdown::join_key_column` (D2, D3); unit test for every type and collation tag
- [x] 1.3 Catalog: `remote_join.group` (catalog name) and `remote_join.key_columns` when the switch is on
- [x] 1.4 Data source: read `remote_join.spec` into a `RemoteJoin`; `build_join_select`; `RemoteJoinScanExec`; `pushed_join` and the join label in the `remote query` event
- [x] 1.5 Aggregate pushdown over a pushed join with `build_join_aggregate_select` (D4); TopN refused over a join (D5)

## 2. Server

- [x] 2.1 `CatalogConfig::mysql_config` applies `join_pushdown_enabled` (it was refused); serde round-trip test; startup log shows it

## 3. Tests

- [x] 3.1 Live (`crates/mysql/tests/join_pushdown.rs`), fixture: pushed vs local joins identical; `JOIN` sent only with the switch on; ci / PAD SPACE / `char(n)` / `double` keys local; `timestamp` and cross-catalog joins not pushed (D7)
- [x] 3.2 Live, SF1 dimensions in `tpch_mixed` and `tpch_mixed_ci` (skipped when absent): integer keys pushed under both collations, text key only under `_bin`
- [x] 3.3 Workspace nextest with `ARNEB_TEST_POSTGRES_URL` and `ARNEB_TEST_MYSQL_URL` (PostgreSQL join pushdown tests unchanged)

## 4. Acceptance (Tier 2, SF1)

- [x] 4.1 mixed-mysql gate 22/22 with all switches on: standalone `_bin`, standalone `_ai_ci` copy, distributed
- [x] 4.2 Per-query list of pushed joins and MySQL's plan for one, in `measurements/`

## 5. Docs

- [x] 5.1 `docs/connectors/mysql.md` join-pushdown section and switch; `docs/guide/configuration.md`
- [x] 5.2 `docs/story/phase-3.md`, `docs/story/roadmap.md`, the Phase 3 design doc and `CLAUDE.md`: M4 done

## 6. Rebase onto main (2026-12-23)

- [x] 6.1 Text keys limited to `max_sort_length`, following `exact_order` since #462
- [x] 6.2 Gate re-run: 22/22 standalone and distributed (`_bin`; the `_ai_ci` copy was not re-run)
- [x] 6.3 On/off latency; default changed to `false` (D1)
- [ ] 6.4 Explain q02's slowdown with indexes
