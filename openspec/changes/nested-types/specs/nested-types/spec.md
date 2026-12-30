## ADDED Requirements

### Requirement: Nested columns are listed and read
Tables of Hive, Iceberg and Delta catalogs SHALL list columns of array, map and
struct types, at any depth, and return their values. A column with a part whose
type is not supported SHALL stay hidden and be named in the log.

#### Scenario: Array of structs
- **WHEN** a table has a column `items array<struct<sku:string,qty:int>>`
- **THEN** `SELECT items[1].sku FROM t` returns the field of the first element

#### Scenario: Part that is not supported
- **WHEN** a struct of an Iceberg table has a `time` field
- **THEN** the struct column is not listed, and the other columns can be queried

### Requirement: Schema changes inside a nested column
The fields of a struct SHALL be matched with those of a data file by field ID in
Iceberg tables, by name ignoring case in Hive tables, and by the table's column
mapping in Delta tables. A field that the file does not have SHALL be NULL. A
NULL struct SHALL stay NULL.

#### Scenario: Field dropped and added again
- **WHEN** field `zip` of an Iceberg struct was dropped and a new `zip` added
- **THEN** rows written before have NULL in it

#### Scenario: Fields in another order
- **WHEN** a file has the fields of a struct in another order than the table
- **THEN** each field has its own values

#### Scenario: Widened field
- **WHEN** a field was changed from `int` to `bigint`
- **THEN** rows written before and after are returned

### Requirement: Struct fields by dotted name
A dotted name that is not a column SHALL be resolved as a column followed by
struct fields. Field names SHALL match ignoring case.

#### Scenario: Field without parentheses
- **WHEN** `addr` is a struct column of `t` with a field `city`
- **THEN** `addr.city`, `t.addr.city` and `(addr).city` return the same

#### Scenario: Table of the same name
- **WHEN** `FROM` has a table `addr` with a column `city`, and another table with a struct column `addr`
- **THEN** `addr.city` is the column of the table `addr`

### Requirement: Map subscript
`map[key]` SHALL return the value of the key, and NULL if the map is NULL or
does not have it.

#### Scenario: Missing key
- **WHEN** a map does not have the key `x`
- **THEN** `m['x']` is NULL

### Requirement: Maps are not grouping keys
`GROUP BY`, `DISTINCT`, set operations and `ORDER BY` on a value that contains a
map SHALL fail when the query is planned.

#### Scenario: DISTINCT on a map
- **WHEN** a query runs `SELECT DISTINCT attrs FROM t` and `attrs` is a map
- **THEN** it fails with an error that names the type

### Requirement: No writes that lose nested values
`INSERT` into an Iceberg table with a nested column SHALL be refused before a
file is written.

#### Scenario: INSERT without the nested column
- **WHEN** an `INSERT` lists only the other columns
- **THEN** it fails and names the nested column
