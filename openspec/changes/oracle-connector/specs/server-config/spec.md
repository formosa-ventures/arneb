## ADDED Requirements

### Requirement: Oracle catalog entries
`[[catalogs]]` entries SHALL accept `type = "oracle"` with the fields listed by
the `oracle-connector` capability. The password SHALL be read from `password` or,
overriding it, `ARNEB_CATALOG_<NAME>_PASSWORD`. The effective non-secret settings
of each mounted catalog SHALL be logged. The manage API SHALL validate and redact
`oracle` catalog specs as it does `mysql` ones.

#### Scenario: Password from the environment
- **WHEN** an `oracle` catalog named `erp` has no `password` and `ARNEB_CATALOG_ERP_PASSWORD` is set
- **THEN** the catalog connects with that password

#### Scenario: Unsupported option
- **WHEN** an `oracle` entry sets `aggregation_pushdown_enabled`
- **THEN** the catalog is refused with an error naming the catalog and the field

#### Scenario: Unsupported TLS mode
- **WHEN** an `oracle` entry sets `ssl_mode = "prefer"`
- **THEN** the catalog is refused with an error that names the modes it can use
