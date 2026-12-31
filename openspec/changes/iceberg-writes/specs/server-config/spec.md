## ADDED Requirements

### Requirement: Per-catalog write switch
`[[catalogs]]` entries of `type = "iceberg"` and `type = "hive"` SHALL accept `writes_enabled` (default `false`). Its effective value SHALL be logged when the catalog is mounted. Any other catalog type that sets it to `true` SHALL be refused with an error naming the catalog and the field.

#### Scenario: Writes off
- **WHEN** an `INSERT` targets an Iceberg catalog without `writes_enabled = true`
- **THEN** it SHALL fail with an error that names the setting, and no file SHALL be written

#### Scenario: The switch survives the state store
- **WHEN** a catalog with `writes_enabled = true` is stored through the manage API and read back
- **THEN** the switch SHALL still be true
