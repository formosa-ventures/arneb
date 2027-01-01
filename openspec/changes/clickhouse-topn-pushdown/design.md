# Design

## D1: Arneb's order, in ClickHouse's terms

| Type | ClickHouse's order | Statement |
|---|---|---|
| integers, decimals, `Bool`, `String`, `FixedString`, dates, instants | the same | the bare column, so that ClickHouse can read in key order |
| `Enum`, `UUID`, `IPv4`, `IPv6` | by number, or by half of the value | `toString(col)`, the text Arneb reads |
| `DateTime` without a zone, server not in UTC | by instant; a wall clock repeats an hour | the expression a scan reads it with |
| floats | NaN next to the NULLs | `isNaN(col)` first, where NaN and NULL belong at different ends |

`-0.0` and `0.0` are equal to both as sort keys: a later key orders such rows.
The NULL position is always written out.

## D2: No column is excluded, no key is special

Every type a scan reads can be sorted by, so the table offers the planner all
its columns. ClickHouse's primary key is not unique, so none is offered as a key.

## D3: One statement, also distributed

A ClickHouse table is one partition. A partial TopN therefore covers all of it,
and one worker runs the same statement as a standalone server.

## D4: `sort_overflow_mode = throw`

A profile with `max_rows_to_sort` and `sort_overflow_mode = 'break'` sorts a part
of the rows and reports no error. Every query now sends `throw`, as it does for
the other overflow modes.
