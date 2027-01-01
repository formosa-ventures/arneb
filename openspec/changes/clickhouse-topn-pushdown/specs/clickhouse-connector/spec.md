## ADDED Requirements

### Requirement: TopN pushdown
`ORDER BY ... LIMIT` over one table SHALL be sorted in ClickHouse when every sort
key is a column and every filter runs in ClickHouse. The rows SHALL be those
Arneb would return, up to rows that are equal on all sort keys.

#### Scenario: Latest rows
- **WHEN** a query asks for the 10 latest rows by a `DateTime` column
- **THEN** ClickHouse sends 10 rows

#### Scenario: NaN
- **WHEN** a query sorts a float column `DESC NULLS LAST`
- **THEN** NaN comes first and NULL last

#### Scenario: A filter that stays in Arneb
- **WHEN** the query also filters with a function call
- **THEN** the rows are read and sorted in Arneb

#### Scenario: A profile that cuts sorts short
- **WHEN** the user's profile has `sort_overflow_mode = 'break'` and the sort exceeds its limit
- **THEN** the query fails with ClickHouse's error

#### Scenario: Switched off
- **WHEN** the catalog sets `topn_pushdown_enabled = false`
- **THEN** no statement has an `ORDER BY`
