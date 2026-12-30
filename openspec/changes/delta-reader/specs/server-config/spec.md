## ADDED Requirements

### Requirement: Delta table entries
`[[tables]]` entries SHALL accept `format = "delta"` with the table's directory
as `path`. An entry with a `schema` SHALL refuse the start. A table that cannot
be read SHALL NOT stop the server; a query on it SHALL fail with the reason.

#### Scenario: Directory without a log
- **WHEN** `path` has no `_delta_log`
- **THEN** the server starts, and a query on the table fails with `cannot read table <name>` and the reason
