# Dynamic filters for DECIMAL join keys

## Why

A join sends the keys of its build side to the scan of its probe side, but only
INTEGER, BIGINT and DATE keys. Every Oracle number is a DECIMAL to Arneb, so no
such filter ever reached Oracle, and `numeric` keys in the other databases and in
files had none either. A key that is cast, as type coercion does when the two
sides differ in type, had none for any type.

## What changes

- DECIMAL keys make dynamic filters, in one process and across workers.
- So do keys of different integer and decimal types, when the type they are
  compared in holds every value of both.
- The Parquet reader drops rows by DECIMAL key sets.

Results do not change.
