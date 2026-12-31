## ADDED Requirements

### Requirement: SQL Server catalog entries
`[[catalogs]]` entries SHALL accept `type = "sqlserver"` with the fields listed
by the `sqlserver-connector` capability. The password SHALL be read from
`password` or, overriding it, `ARNEB_CATALOG_<NAME>_PASSWORD`. The effective
non-secret settings of each mounted catalog SHALL be logged. The manage API
SHALL validate and redact `sqlserver` catalog specs as it does `mysql` ones.

#### Scenario: Password from the environment
- **WHEN** a `sqlserver` catalog named `erp` has no `password` and `ARNEB_CATALOG_ERP_PASSWORD` is set
- **THEN** the catalog connects with that password

#### Scenario: Unsupported option
- **WHEN** a `sqlserver` entry sets `aggregation_pushdown_enabled`
- **THEN** the catalog is refused with an error naming the catalog and the field

#### Scenario: Setting of another type
- **WHEN** a `mysql` entry sets `snapshot_isolation_enabled`
- **THEN** the catalog is refused with an error naming the catalog and the field
