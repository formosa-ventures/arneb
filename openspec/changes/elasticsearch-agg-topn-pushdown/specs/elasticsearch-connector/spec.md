## ADDED Requirements

### Requirement: Exact aggregate pushdown
An aggregate SHALL run in the cluster only if its result is what Arneb would
compute. If the answer shows that it may not be, Arneb SHALL compute the aggregate
from the documents.

#### Scenario: Group by a field
- **WHEN** a query groups by a `keyword` and counts and sums integers
- **THEN** one search returns the result and no scroll is opened

#### Scenario: Large integers
- **WHEN** a sum of a `long` field could pass 2^53
- **THEN** Arneb adds the values up

#### Scenario: Several values
- **WHEN** a grouping field holds two values in a matching document
- **THEN** the query fails as it does without pushdown

### Requirement: TopN pushdown
`ORDER BY ... LIMIT` over one table SHALL be sorted by the cluster when the keys
sort there as in Arneb and every filter is applied exactly.

#### Scenario: Latest rows
- **WHEN** a query asks for the 10 latest documents by a `date` field
- **THEN** one search returns 10 documents

#### Scenario: Switched off
- **WHEN** the catalog sets `topn_pushdown_enabled = false`
- **THEN** the documents are read and sorted in Arneb
