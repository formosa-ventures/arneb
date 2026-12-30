## ADDED Requirements

### Requirement: Nested values as JSON
Struct and map columns, and arrays of arrays, structs or maps, SHALL have the
type `json` (OID 114) and be sent as JSON text in the text and in the binary
format. Arrays of other types SHALL stay PostgreSQL arrays.

#### Scenario: Struct column
- **WHEN** a client reads a struct with `city` = `TPE` and `zip` = NULL
- **THEN** it receives `{"city":"TPE","zip":null}` with type OID 114

#### Scenario: Binary format
- **WHEN** a client asks for a map column in the binary format
- **THEN** it receives the same JSON text, not an error

#### Scenario: Array of integers
- **WHEN** a client reads a `bigint[]` column
- **THEN** its type OID is 1016, as before
