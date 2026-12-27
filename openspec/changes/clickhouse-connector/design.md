## Decisions

Everything under "observed" was measured on ClickHouse 26.8.77.

### D1: HTTP and ArrowStream, decoded as it arrives

`arrow-ipc`'s `StreamDecoder` reads the body chunk by chunk, so a scan holds one
record batch, and back-pressure is TCP's. ClickHouse answers `200 OK` before it
has the result; a query that fails later breaks off the body and appends the
exception. So a result counts only when the stream's end marker arrived and the
HTTP body ended. `StreamDecoder::finish` alone also accepts a stream cut between
two batches; a unit test cuts a stream at every byte. The exception is found in
the last 64 KiB of the body.

### D2: Types are converted where it is exact and cheap

Integers, decimals and text are converted in Arneb. Enums, UUIDs and IP addresses
use `toString(...)` in the select list; `Date` and `DateTime`, which can arrive
as bare integers, use `toDate32` / `toDateTime64`. The select list has no
aliases: ClickHouse resolves an alias inside `WHERE`, which would make a filter
see the converted value.

`String` is asked for as bytes and checked to be UTF-8. An unreadable column is
hidden with one warning per table, as #633 asks (PostgreSQL and MySQL show it as
VARCHAR and fail when it is read).

### D3: `DateTime` without a zone is a wall clock

As in Trino. On a UTC server the value is the instant. Elsewhere it is moved by
`fromUTCTimestamp(..., zone)` and its filters stay local, since a wall clock can
repeat an hour. The zone is read once, when the catalog connects, and travels in
the column's type tag, so all nodes agree.

### D4: What is pushed

Observed differences from Arneb, each with its rule:

| ClickHouse | Rule |
|---|---|
| `1.5` is a `Float64` | decimal literals are `toDecimal256('1.5', 1)`; no common scale overflows |
| `Int32 IN (toDecimal…)` is an error | a literal takes the column's kind |
| `DateTime64(3) IN (…123456)` matches `.123` | `IN` only for integers, strings, booleans and dates; `=` joined by `OR` otherwise |
| comparing two decimals, or a `DateTime64(9)` with year 2299, can fail with an overflow | not pushed |
| a date literal outside 1900–2299 moves to the nearest end | not pushed |
| `FixedString(3) = 'a'` ignores zero bytes | not pushed |
| more than 1000 levels or 256 KiB of SQL is refused | filters past 200 levels or 128 KiB stay local |

Primary-key and partition pruning work with these literal forms (checked with
`EXPLAIN indexes = 1`).

### D5: Settings sent with each query

`readonly = 2` (no writes; also what makes the next one apply),
`cancel_http_readonly_queries_on_client_close = 1` (dropping the scan stops the
query), `http_send_timeout = 600` (a paused consumer), `transform_null_in = 0`,
and `limit`, `offset`, `*_overflow_mode` and `skip_unavailable_shards` at their
defaults, because a profile that changes them gets part of a result with no
error.

`join_use_nulls` and `aggregate_functions_null_for_empty` are not sent. This
version pushes no join or aggregate, so they only affect what a user's own view
returns, and that should be what the user sees in ClickHouse.

A profile with `readonly = 1` refuses all settings, so the catalog does not
mount and says why.

### D6: No `FINAL`

`ReplacingMergeTree` returns unmerged rows, as in ClickHouse. Documented, with
the ways to opt in.
