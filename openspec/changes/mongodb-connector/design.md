## Decisions

### D1: Columns from a sample, and a value that does not fit is an error

A collection does not declare its fields. Trino makes the columns from one
document and shows NULL where a value has another type, so a sum can miss rows
without a sign. Here the columns come from `schema_sample_size` documents, half
from each end of `_id`, because the shape of documents changes over time. A
value outside the sample that does not fit its column fails the query and names
the field, the type found and what to do.

A field that is in no sampled document stays invisible. Nothing at run time can
tell, because the scan asks only for the fields the query names. The
documentation warns about it.

### D2: Mixed types are JSON

A field with values of several types becomes a JSON column, in relaxed extended
JSON. VARCHAR would lose the difference between `5` and `"5"`. Numbers are the
exception where every value stays exact.

### D3: The columns travel in the plan

The columns and the ranges of `_id` are found once, by the coordinator, and are
stored in the `TableScan` properties. A worker that took its own sample could
find other columns.

### D4: Trino's `_schema` collection is read, never written

It is the only declaration format that exists, and a deployment that Trino also
reads needs no second one. Trino writes to it when it reads a collection. Arneb
does not: a read-only user is enough, and a guess does not become permanent.

### D5: Filters match a superset

MongoDB compares within a type and knows missing fields, so the same condition
does not mean the same. Every pushed condition matches at least the documents
that SQL keeps, and Arneb filters again. So `NOT` over doubles keeps NaN, and
timestamps are rounded outwards to milliseconds. Strings are not pushed to a
collection with a collation, nor when Arneb may not ask whether it has one.

A document that a pushed filter leaves out is not decoded, so its bad value in
another column is not reported. Reading it to check would undo the pushdown.

### D6: Ranges of `_id`

`$sample` gives the bounds. A comparison on `_id` matches one BSON type only, so
the first range is written as "not at or past the first bound": it holds every id
of another type. Views, time series collections and collections with a collation
are read in one piece.

### D7: The driver's own URL options, from a list

The URL is given to the driver, which knows many options. Only listed ones pass:
the others carry secrets, turn certificate checks off or contradict a setting
of the catalog. Credentials in the URL are refused as for the other connectors.

### D8: One crypto provider

The driver's default TLS feature adds `ring` next to the `aws-lc-rs` of the rest
of the workspace. rustls then has no default provider, and the TLS between nodes
panics at its first connection. The driver is built with `rustls-tls-aws-lc`.
