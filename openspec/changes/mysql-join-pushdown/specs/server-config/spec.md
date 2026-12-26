## MODIFIED Requirements

### Requirement: MySQL catalog entries
`[[catalogs]]` entries SHALL accept `type = "mysql"` alongside `"hive"` and
`"postgresql"`, with the fields listed by the `mysql-connector` capability,
including `aggregation_pushdown_enabled`, `topn_pushdown_enabled` and
`join_pushdown_enabled` (default `false`).
The password SHALL be read from `password` or, overriding it,
`ARNEB_CATALOG_<NAME>_PASSWORD`, as for PostgreSQL; two `postgresql` or
`mysql` catalogs whose names map to the same variable SHALL be refused. The
effective non-secret settings of each mounted MySQL catalog SHALL be logged at
startup. The manage API SHALL validate and redact `mysql` catalog specs as it
does `postgresql` ones, and its refusal of an unknown catalog `type` SHALL list
`hive`, `postgresql` and `mysql`. Startup handling of an unknown `type` is
unchanged.

#### Scenario: Mixed catalogs
- **WHEN** the config has one `hive` catalog and one `mysql` catalog
- **THEN** both are mounted and both can be referenced in the same query

#### Scenario: Effective settings logged
- **WHEN** a `mysql` catalog is mounted
- **THEN** a startup log line shows its name, host, port, database, `max_connections`, `split_min_rows`, `max_splits`, `connect_timeout_secs`, `pool_wait_timeout_secs`, `domain_compaction_threshold`, `aggregation_pushdown_enabled`, `topn_pushdown_enabled` and `join_pushdown_enabled`, without the password

#### Scenario: Password from the environment
- **WHEN** a `mysql` catalog named `shop` has no `password` and `ARNEB_CATALOG_SHOP_PASSWORD` is set
- **THEN** the catalog connects with that password

#### Scenario: Switches survive the state store
- **WHEN** a `mysql` catalog with `join_pushdown_enabled = true` is stored through the manage API and read back
- **THEN** the switch is still true

#### Scenario: PostgreSQL-only option
- **WHEN** a `mysql` entry sets `unconstrained_numeric_scale`
- **THEN** startup fails with an error naming the catalog and the field
