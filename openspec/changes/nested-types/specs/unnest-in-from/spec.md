## ADDED Requirements

### Requirement: UNNEST as a table
`UNNEST(value, ...)` in `FROM` SHALL return one row per element, and MAY use the
columns of the tables before it. Shorter arguments SHALL be filled with NULL. An
array of structs SHALL give one column per field, and a map a key and a value
column.

#### Scenario: Cross join
- **WHEN** `t` has the rows `(1, ['a','b'])`, `(2, [])` and `(3, NULL)`
- **THEN** `SELECT id, x FROM t CROSS JOIN UNNEST(tags) AS u(x)` returns `(1,'a')` and `(1,'b')`

#### Scenario: Left join
- **WHEN** the same query uses `LEFT JOIN UNNEST(tags) AS u(x) ON TRUE`
- **THEN** it also returns `(2, NULL)` and `(3, NULL)`

#### Scenario: Unsupported join
- **WHEN** `UNNEST` is the right side of a `RIGHT JOIN` or `FULL JOIN`
- **THEN** the query fails with an error that says so

### Requirement: Ordinality
`WITH ORDINALITY` SHALL add a last column of type `BIGINT` that numbers the
elements of each input row from 1.

#### Scenario: Numbering starts again
- **WHEN** two rows have two elements each
- **THEN** the ordinality is 1, 2, 1, 2

### Requirement: Bounded output
An output batch SHALL NOT have more rows than the batch size, however long the
arrays are. A filter that uses only columns of the tables before `UNNEST` SHALL
be applied before the elements are produced.

#### Scenario: Partition filter
- **WHEN** a partitioned table is joined with `UNNEST` and filtered on its partition column
- **THEN** only the matching partitions are read
