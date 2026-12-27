## ADDED Requirements

### Requirement: ClickHouse catalog entries
`[[catalogs]]` entries SHALL accept `type = "clickhouse"` with the fields listed
by the `clickhouse-connector` capability. The password SHALL be read from
`password` or, overriding it, `ARNEB_CATALOG_<NAME>_PASSWORD`. The effective
non-secret settings of each mounted catalog SHALL be logged. The manage API
SHALL validate and redact `clickhouse` catalog specs as it does `mysql` ones.

#### Scenario: Password from the environment
- **WHEN** a `clickhouse` catalog named `events` has no `password` and `ARNEB_CATALOG_EVENTS_PASSWORD` is set
- **THEN** the catalog connects with that password

#### Scenario: Unsupported option
- **WHEN** a `clickhouse` entry sets `max_splits`
- **THEN** the catalog is refused with an error naming the catalog and the field
