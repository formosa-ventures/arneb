## Context

Checked on `main` at `28d1784`, with a Parquet file that has a list, a map, a
struct, a list of structs and a list of lists, through `[[tables]]`:

| Works | Does not |
|---|---|
| Scan, `IS NULL`, `CASE`, `COALESCE`, window `LAG`, outer joins that carry the column | `addr.city` (only `(addr).city`) |
| `tags[1]`, `items[1].zip`, `deep[1][2]`, `= ANY(tags)` | `attrs['k']` |
| `unnest(tags)` in the `SELECT` list | `UNNEST` in `FROM`, `unnest(map)` |
| `GROUP BY` and `DISTINCT` on a list or a struct | `GROUP BY` a map: wrong groups when the entry order differs |
| Trino protocol: types and values as Trino sends them | pgwire: `{City: , zip: 2}`, which cannot be parsed back; an error in binary |
| | `=`, joins, `MAX`, `ARRAY_AGG`, `MAX_BY` on nested values: an error |

So `DataType` and the operators mostly carry nested values already. What hides
the columns is the type mapping of the connectors: `hive_type_to_arrow`,
`IcebergType::Unsupported` and `column_type` in `crates/delta`.

Two things have to be right before the columns appear:

- `adapt_batch` casts a column that differs from the table's type with Arrow's
  `cast`. For a struct that knows nothing of field IDs, or of a field that was
  dropped and added again with the same name, so it could return the values of
  another field.
- The Iceberg write path refuses tables with columns `to_arneb` cannot map.
  Once it can map nested types, that check no longer catches them.

`ProjectSet` (the node behind `unnest` in the `SELECT` list) copies every input
column for each element, the array included, and turns one input batch into one
output batch. A batch of 8,192 rows with 1,000 elements each becomes one batch
of 8 million rows. No filter is pushed through it.

## Goals / Non-Goals

**Goals**

- The values Trino and Spark return for the same table, after any schema
  change those engines allow.
- A column that cannot be read exactly stays hidden, with the log line there is
  today. Never a wrong value.
- `UNNEST` with bounded memory, and with filters on the other columns still
  reaching the scan.

**Non-Goals**

- Writes, constructors, lambdas, comparison of nested values (see the proposal).

## Decisions

### D1. One adapter for nested columns, resolved per file

For each file and column the connector builds a tree that says where each part
of the table's type is in the file: cast this leaf, NULL, or a struct whose
fields come from these positions; a list and a map have the tree of their
children. `adapt_batch` applies the tree. It keeps the NULLs of each level, so a
NULL struct stays NULL and does not become a struct of NULLs.

Fields of a struct are matched the way the connector matches columns:

| Table | Match | Not in the file |
|---|---|---|
| Iceberg | field ID; the name mapping if the file has no IDs | NULL |
| Hive, Parquet and ORC | name, ignoring case | NULL |
| Delta | name, or physical name / ID under column mapping | NULL |

List elements, map keys and map values are matched by their place. A leaf is
cast under the rules for a top-level column: only a widening, and a value that
does not fit is an error.

A struct field whose type Arneb cannot represent (Iceberg `time`, Hive
`uniontype`) hides the whole column, as it would without this change.
`char(n)` inside a nested type is read as `varchar`.

### D2. The whole column is read at first

A query on `addr.city` reads every leaf of `addr`. Reading only the leaves used
is a later step: it needs the paths in the scan's projection, which goes
through the plan and to the workers. The results do not depend on it.

Filters on a struct field stay above the scan. `remap_filter` already refuses
them, and statistics pruning looks at primitive columns only.

### D3. `a.b.c` is a column first, then a field

A dotted name is resolved as today. Only if no column has that name, the longest
prefix that names a column is taken and the rest are struct fields. So no query
that works today changes its meaning. Trino resolves names in the same order.
Fields match ignoring case; if two differ only in case, the exact spelling wins,
and without one the name is ambiguous.

### D4. A subscript that is not there gives NULL

`tags[9]` is NULL today, as in PostgreSQL, where Trino raises an error. `attrs['x']`
follows: NULL for a missing key. `element_at` is the same in both engines, and
also takes a negative index for arrays.

### D5. Nested values are `json` over pgwire

PostgreSQL has no map type, and its composite types need an OID the client can
look up; without one, drivers return the raw text. With `json`, psycopg and
most drivers return a dictionary or a list, and the binary format is the text.

- Struct: an object. Map: an object with the key as text, as over the Trino
  protocol.
- Array of arrays, structs or maps: `json` as well. PostgreSQL arrays cannot
  hold rows of different length, which these arrays may have.
- An array of scalars stays a PostgreSQL array (`int8[]`, `text[]`).

`_pg_expandarray` keeps working: clients read its fields, never the struct.

### D6. Maps cannot be grouped

`GROUP BY`, `DISTINCT` and set operations on a type that contains a map become a
planning error, as in Spark 3. Trino compares maps regardless of the entry order.
That needs its own hashing and equality; it can be added later without changing
a result. `ORDER BY` a map is refused as in Trino. Lists and structs can still
be grouped and sorted.

### D7. `UNNEST` in `FROM` is a `ProjectSet` over what is left of it

| Form | Plan |
|---|---|
| `FROM UNNEST(ARRAY[1, 2])` | `ProjectSet` over one row |
| `FROM t, UNNEST(t.a)`, `t CROSS JOIN UNNEST(t.a)` | `ProjectSet` over `t` |
| `t JOIN UNNEST(t.a) AS u(x) ON cond` | the same, with a filter above |
| `t LEFT JOIN UNNEST(t.a) ON TRUE` | the same, keeping rows without elements |
| `RIGHT`, `FULL`, `LEFT ... ON` anything else, `USING` | refused |

The output follows Trino, and PostgreSQL where the form exists there:

- Several arguments are read side by side; the shorter ones end in NULL.
- An array of structs gives one column per field, a map a key and a value
  column.
- `WITH ORDINALITY` adds a `BIGINT` that starts at 1 for each row. In a `LEFT
  JOIN` it is NULL for a row without elements.

A map is two `unnest` calls, on `map_keys` and `map_values`. The fields of a
struct are a projection above the node. `ProjectSet` gets two flags: `outer` and
`ordinality`. No general `LATERAL` join is added.

### D8. `ProjectSet` with bounded memory

It comes with D7, because large arrays are what the form is used for:

- Output batches have at most the session's batch size.
- Columns nobody reads above the node are not copied. In particular the array
  itself is dropped as soon as it is unnested.
- A filter that uses only input columns goes below the node. With `outer` that
  holds as well, because every output row has the values of its input row.
- The planner assumes 10 rows per input row for a column without statistics,
  so the output of an `UNNEST` is not taken for the small side of a join.

### D9. Functions

First set, with Trino's names, NULL rules and result types: `CARDINALITY`,
`ELEMENT_AT`, `CONTAINS`, `ARRAY_POSITION`, `ARRAY_DISTINCT`, `ARRAY_SORT`,
`ARRAY_MAX`, `ARRAY_MIN`, `SLICE`, `MAP_KEYS`, `MAP_VALUES`, `MAP_ENTRIES`, and
`CAST` of a nested value to `JSON`. `SEQUENCE` if it turns out to be small.

### D10. Iceberg writes keep refusing nested columns

`check_table` refuses on the Iceberg type instead of on "Arneb cannot map it",
and its test covers a list, a map and a struct. The refusal comes in the same PR
as the reads.

## Risks / Trade-offs

- [`SELECT *` returns columns it did not] → release notes, and the connector
  pages. There is no switch: hiding data without a word is the bug.
- [A wide struct is read whole for one field] → no worse than today, where it
  cannot be read; D2's later step.
- [Workers of an older version do not know the new flags of `ProjectSet`] → the
  version handshake already keeps mixed versions out of a query.
- [Older Parquet writers use other layouts for lists] → the parquet crate reads
  them; the fixtures include files by Spark, Hive and PyArrow.

## Testing

- Unit tests of the adapter on each level: renamed, dropped, added again,
  reordered, widened, NULL at each depth, sliced batches.
- Tables written by Spark and PyIceberg, with the scripts that write them, read
  by Arneb and by Trino 484 and compared.
- `UNNEST`: generated queries on Arneb and Trino, as was done for the window
  functions; one distributed test with two workers.
- psycopg 2 and 3 (text and binary), pgjdbc and the Trino client for the types
  on the wire.
