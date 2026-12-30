## ADDED Requirements

### Requirement: Equal stages run once
When stages of one distributed query compute the same rows, the coordinator
SHALL submit one of them and SHALL let the readers of the others read its
output. Results SHALL be the same as when every stage runs.

Stages SHALL NOT be shared when they wait for a dynamic filter made outside
of them, when they contain a volatile function, or when they write files of a
table.

#### Scenario: A query read twice
- **WHEN** a `WITH` query with a `GROUP BY` is joined to itself in a cluster
- **THEN** its stages are submitted once and the result is the one a single node returns

#### Scenario: Copies with different filters
- **WHEN** the two copies of a `WITH` query are filtered by different years and the filter reaches the scan
- **THEN** both run

#### Scenario: Volatile function
- **WHEN** the repeated part calls `random()`
- **THEN** every copy runs

#### Scenario: Copies that write
- **WHEN** an `INSERT` reads `SELECT * FROM t UNION ALL SELECT * FROM t` and the workers write its files
- **THEN** both stages run, and every file is in the table once

### Requirement: Shared output is kept for every reader
A worker SHALL give each reader of a shared stage all of its rows from the
first, whenever the reader starts, and SHALL NOT make the stage wait for a
reader. It SHALL reserve what it keeps on the query's memory pool, SHALL
write the rest to disk when the pool has no room, and SHALL free it once all
readers have read it.

#### Scenario: Build side and probe side
- **WHEN** a join builds from one copy and probes with the other
- **THEN** the query completes

#### Scenario: No room in memory
- **WHEN** the output does not fit in the memory limit
- **THEN** the query completes with the same rows, and spill files are removed when it ends

#### Scenario: A reader stops early
- **WHEN** one reader has a `LIMIT` and stops before the end
- **THEN** the other readers get all rows and the query does not fail

#### Scenario: The stage fails
- **WHEN** the shared stage fails
- **THEN** every reader fails with its error, and none returns a part of the rows
