## Decisions

Everything under "observed" was measured on SQL Server 2022 CU28.

### D1: `tiberius`, one connection per statement, rows as they arrive

`tiberius` is a TDS client in Rust with rustls. A scan reads its result as it
arrives and holds one batch. The driver has no pool, so `deadpool` keeps the
connections. One whose result was not read to its end is closed, not returned:
SQL Server then stops the statement, also one that has not sent anything yet
(a live test watches `sys.dm_exec_requests`). A session killed halfway through a
result is an error, not a shorter table (also a live test).

### D2: `SNAPSHOT` isolation when the database allows it

At the default level readers take shared locks and wait for writers. #635 asks to
use snapshot isolation. It is per session and needs no permission, but fails in a
database that has it off, so `sys.databases.snapshot_isolation_state` is read
once, when the catalog connects. `snapshot_isolation_enabled = false` is for
databases with memory-optimized tables, which cannot be read under it.

Splits and tables are separate statements on separate connections, each with its
own snapshot. This is documented; one snapshot for all of them does not exist in
SQL Server.

### D3: What is pushed

Observed differences from Arneb, each with its rule:

| SQL Server | Rule |
|---|---|
| `'a' = 'a '` is true under every collation, `'a' = 'A'` under the default ones; `[` is special in `LIKE` | no string filter is pushed |
| a `datetime` compared with a `datetime2` is 1/300 s against milliseconds, so `=` with its own printed value is false | a literal is a `datetime`, sent only if it is the millisecond of a tick |
| `datetime2(7)` has a digit more than Arneb | only `>=` and `<`, which cutting the digit does not change |
| two decimals are compared in one type of at most 38 digits | not pushed if both do not fit |
| an `int` compared with `money` becomes `money` and can overflow | the literal is a `numeric` (`5.`), and an integer column is not compared with a `money` one |
| an integer literal past 32 bits is a `numeric`, and a `bigint` index is then read through a computed range | `CAST(n AS bigint)` |
| 1500 nested levels (error 191) or 60 000 `IN` values (8623) are refused | filters past 200 levels or 64 KiB stay local |

Date and time literals are casts of ISO 8601 text with a `T`, which SQL Server
reads alike under every language and `DATEFORMAT`.

`tests/filters.rs` runs each operator on each type at its edge values twice, on
SQL Server and on a copy in memory, and compares the rows.

### D4: Values the driver would change are converted by the server

- `money` is decoded as a float: selected as `CAST(… AS decimal(19, 4))`.
- `varchar` in a `_UTF8` collation or in code page 437 or 850 is decoded wrongly or
  not at all: selected as `CAST(… AS nvarchar(…))`. The code page is in the column's
  type tag, so all nodes agree.
- The seventh digit of a time is cut. Rounding would move `9999-12-31
  23:59:59.9999999`, the open end of a temporal table's rows, to year 10000.

### D5: Session settings

`SET TEXTSIZE -1`, because a smaller value cuts long text without an error, and
`SET IMPLICIT_TRANSACTIONS OFF`, because a transaction left open would keep one
snapshot for the life of the connection.

### D6: `ssl_root_cert` adds to the system's CAs

The driver cannot replace them. Documented as a difference from PostgreSQL and
MySQL. `verify-ca` is refused, as for MySQL.
