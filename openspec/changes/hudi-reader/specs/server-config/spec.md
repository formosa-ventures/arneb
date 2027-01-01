## ADDED Requirements

### Requirement: Hudi table entries
`[[tables]]` entries SHALL accept `format = "hudi"` with the table's directory as
`path`. An entry with a `schema` SHALL refuse the start. A table that cannot be
read SHALL NOT stop the server; a query on it SHALL fail with the reason.

#### Scenario: Directory without a timeline
- **WHEN** `path` has no `.hoodie`
- **THEN** the server starts, and a query on the table fails with `cannot read table <name>` and the reason
