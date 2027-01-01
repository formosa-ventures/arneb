## ADDED Requirements

### Requirement: Indices as tables
Each open index, alias and data stream whose name does not start with a dot
SHALL be a table of the schema `default`. Object fields SHALL be columns with
dotted names. Fields Arneb cannot read SHALL be hidden and named in a warning.

#### Scenario: Alias over two indices
- **WHEN** an alias covers two indices and a field has a different type in each
- **THEN** the table has the fields the two agree on, and the other is hidden

### Requirement: No value is lost
A value present in a document SHALL be returned, or the query SHALL fail.

#### Scenario: Longer than ignore_above
- **WHEN** a `keyword` value is longer than the field's `ignore_above`
- **THEN** a scan returns it in full

#### Scenario: Several values
- **WHEN** a field not declared an array has two values in a document
- **THEN** a query that reads the field fails and names the field and the document

#### Scenario: Partial answer
- **WHEN** a page reports a failed shard or a timeout, or the scroll ends before the counted documents were read
- **THEN** the query fails

### Requirement: Filters lose no rows
A search SHALL match at least the documents the query's filters keep, except
documents that were not indexed again after a mapping change that the current
mapping does not show. Arneb SHALL apply the filters again.

#### Scenario: Case-insensitive field
- **WHEN** a query filters `k <> 'ABC'` on a `keyword` with a lowercase normalizer
- **THEN** no filter is sent and rows with `abc` are returned

#### Scenario: Subfield added later
- **WHEN** a `keyword` subfield is added to a `text` field and a query filters the field with `=`
- **THEN** matching documents from before the change are returned

### Requirement: Scrolls are freed
A scroll SHALL be freed when its scan ends, fails or is dropped, also while its
first page is awaited.

#### Scenario: LIMIT
- **WHEN** a `LIMIT` is met before all partitions have answered
- **THEN** the cluster has no scroll of that query left open
