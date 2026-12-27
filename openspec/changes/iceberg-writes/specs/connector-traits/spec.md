## ADDED Requirements

### Requirement: Two-phase write interface
A connector factory SHALL be able to offer an asynchronous write interface that separates writing files from committing them. A commit SHALL report one of three outcomes: committed, not committed, or unknown. Connectors that do not offer it SHALL behave as before.

#### Scenario: Large result
- **WHEN** the source of an `INSERT` through this interface is larger than the query's memory limit
- **THEN** its batches SHALL be streamed to the writer, not collected first

#### Scenario: Existing providers
- **WHEN** a statement writes to the memory catalog
- **THEN** it SHALL run through `DDLProvider` as before
