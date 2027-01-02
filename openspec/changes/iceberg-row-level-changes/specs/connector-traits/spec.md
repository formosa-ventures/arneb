## ADDED Requirements

### Requirement: Scans with row IDs
A table provider SHALL be able to offer its table with additional columns that say where each row is stored. Queries SHALL NOT be able to refer to them.

#### Scenario: Table without row IDs
- **WHEN** a provider does not offer them
- **THEN** statements on its table SHALL behave as before

### Requirement: Writes that delete rows
The two-phase write interface SHALL accept a write whose rows are row IDs, and delete those rows with its commit. A connector that does not implement it SHALL refuse the statement.

#### Scenario: Connector without deletes
- **WHEN** a `DELETE` reaches a connector that only implements inserts
- **THEN** it SHALL fail with an error that says the operation is not supported
