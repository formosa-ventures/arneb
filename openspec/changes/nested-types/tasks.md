Each section is one PR, in this order. 2 and 3 are independent of each other,
and so are 4 and 5.

## 1. SQL access and output

- [ ] 1.1 `a.b.c` falls back to struct fields (D3)
- [ ] 1.2 `map[key]` (D4)
- [ ] 1.3 `json` over pgwire, `information_schema` and `pg_attribute` included (D5)
- [ ] 1.4 Refuse to group or sort by a map (D6)

## 2. Iceberg

- [ ] 2.1 The shared adapter in `scan_adapter.rs` (D1)
- [ ] 2.2 Nested types in the metadata, matched by field ID and by nested name mapping
- [ ] 2.3 Writes refuse nested columns (D10)
- [ ] 2.4 Comparison with Trino on tables with changed schemas

## 3. Hive

- [ ] 3.1 Parser for nested type strings
- [ ] 3.2 Parquet and ORC scans through the adapter
- [ ] 3.3 Fixtures written by Spark and Hive

## 4. UNNEST in FROM

- [ ] 4.1 Parser and planner (D7)
- [ ] 4.2 `outer`, `ordinality` and output batches of bounded size (D7, D8)
- [ ] 4.3 Column pruning and filters through `ProjectSet`; row estimate (D8)
- [ ] 4.4 Distributed test and comparison with Trino

## 5. Functions

- [ ] 5.1 The first set (D9), compared with Trino

## 6. Delta

- [ ] 6.1 Nested columns, with column mapping inside structs

## Later

- [ ] Read only the leaves a query uses (D2)
- [ ] Equality, joins and grouping on every nested type, maps included
- [ ] `ARRAY_AGG` and `MAX_BY` of nested values
- [ ] `ROW(...)`, `MAP(...)`, lambda functions
- [ ] Nested columns in Iceberg writes
