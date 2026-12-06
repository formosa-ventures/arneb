## Why

Phase 3 milestone M4 ("wider federation",
`docs/superpowers/specs/2026-10-16-phase3-roadmap-design.md`) lists F3, a
MySQL connector. It is also the test the RDBMS framework was built for: F1
(`arneb-rdbms`) was designed against one database, and the roadmap names MySQL
as the place where the `Dialect` seam proves it generalizes. MySQL is the
other operational database most lakehouse users have, so "join the lake with
the OLTP database" needs it as much as it needs PostgreSQL.

MySQL differs from PostgreSQL in ways a remote-SQL connector cannot ignore:
string comparison follows the column's collation (case- and
accent-insensitive by default, trailing spaces ignored under `PAD SPACE`),
backslash is an escape character inside string literals and `LIKE` patterns,
`TIMESTAMP` values are converted through the session time zone, and a
"schema" is a database. This change handles each of them without changing the
framework.

## What Changes

- **New crate `crates/mysql`** (`arneb-mysql`) on `mysql_async` 0.37
  (`minimal-rust` features: pure Rust, no OpenSSL, no compression codecs):
  - `[[catalogs]] type = "mysql"` with `connection_url`
    (`mysql://host:port[/database]`), `user`, `password`, `max_connections`,
    `split_min_rows`, `max_splits`, `connect_timeout_secs`,
    `pool_wait_timeout_secs` and `domain_compaction_threshold`. The password
    comes from `password` or `ARNEB_CATALOG_<NAME>_PASSWORD`; a password in
    the URL is refused.
  - Schemas are MySQL databases, discovered from `information_schema`
    (`information_schema`, `mysql`, `performance_schema` and `sys` are
    hidden). Tables and views are both listed. Row-count estimates come from
    `information_schema.TABLES.TABLE_ROWS`.
  - Types follow Trino's MySQL connector: signed and unsigned integers
    (unsigned widened one step, `bigint unsigned` → `decimal(20,0)`), `bit(1)`
    → `boolean`, `float`, `double`, `decimal(p≤38,s)`, `char(n)`, the
    `varchar`/`text` family, `enum`, `set`, `json` → `varchar`, the
    `binary`/`blob` family → `varbinary`, `date`, `datetime` → `timestamp`,
    `timestamp` → `timestamp with time zone` (UTC). Any other type (`time`,
    `year`, spatial, `decimal` wider than 38) is listed but fails when read,
    naming the column and the type.
  - `MysqlDialect` (an `arneb-rdbms` dialect): backtick quoting, MySQL literal
    rendering, and per-column pushdown rules. String comparisons and `LIKE`
    are pushed only on columns whose collation compares bytes exactly
    (`*_bin` or `binary` with `NO PAD`); literals containing a backslash are
    never pushed.
  - Rows are read with the binary protocol (a server-side prepared statement)
    and decoded straight into Arrow builders, with the decode buffer accounted
    in the query's memory pool. A table with a single-column integer primary
    key and enough rows is read as several primary-key range splits.
  - Read-only, like the PostgreSQL catalog.
- **Server wiring**: `crates/server` accepts `type = "mysql"` on coordinators
  and workers, validates it at startup and through the manage API, and redacts
  its password the same way as PostgreSQL's.
- **Local environment**: a `mysql` compose service (MySQL 8.4, host port
  3307) with a fixture, a `mysql-tpch-seed` profile that loads the TPC-H
  dimensions into `mysql.tpch_mixed`, and a `mysql` catalog in the bundled
  Trino.
- **Benchmark**: `benchmarks/tpch/tpch-mixed-mysql.toml` and
  `benchmarks/tpch/queries-mixed-mysql/` (generated with
  `qualify_queries.py --remote-catalog mysql`), and a `mixed-mysql` layout in
  `blast_radius_oracle.py`.
- **CI**: the test job starts the `mysql` service and sets
  `ARNEB_TEST_MYSQL_URL`, so the live tests run on Linux.
- **Docs**: `docs/connectors/mysql.md`, the connectors overview and sidebar,
  README and CLAUDE.md.

No **BREAKING** changes. Configs without a `mysql` catalog behave as before.
`crates/rdbms` and `crates/postgresql` are not changed.

## Capabilities

### New Capabilities

- `mysql-connector`: the MySQL catalog. Covers configuration, discovery, type
  mapping, collation-aware pushdown, read-only behavior, pooling,
  credentials, and availability on workers.

### Modified Capabilities

- `server-config`: `[[catalogs]]` accepts `type = "mysql"`.
- `federated-tpch-benchmark`: a second mixed layout with the dimensions in
  MySQL, and its correctness gate.

## Impact

- **New crate**: `crates/mysql`. New workspace dependency `mysql_async`
  (MIT/Apache-2.0) and its `mysql_common`. The embedded crate (`arneb`) must
  not link them (`scripts/check-embedded-deps.sh`).
- **`crates/server`**: `config.rs` (`CatalogConfig::mysql_config`, password
  env var), `catalogs.rs` (build, validation, redaction), the MCP
  `create_catalog` doc.
- **`crates/rdbms`, `crates/postgresql`, planner**: unchanged.
- **Validation tiers**: Tier 1 is unit tests plus live tests against a real
  MySQL (skipped unless `ARNEB_TEST_MYSQL_URL` is set). Tier 2 is the mixed
  TPC-H layout at SF1, standalone and distributed, compared cell by cell with
  Trino's `mysql` catalog over the same database. No Tier 3: this change makes
  no performance claim.
