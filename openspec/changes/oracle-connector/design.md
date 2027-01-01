## Decisions

Everything under "observed" was measured on Oracle 23.26.4.

### D1: Oracle's `oracledb` crate

| Driver | Needs an Oracle client | License | State |
|---|---|---|---|
| `oracledb` 26.0.0-beta.7 | no | UPL-1.0 or Apache-2.0 | from Oracle, beta |
| `oracle` (ODPI-C), `sibyl` | yes, under Oracle's own terms | UPL / Apache-2.0, MIT | stable |
| `oracle-rs` | no | MIT or Apache-2.0 | third party, young |

`oracledb` adds no license to accept, forbids unsafe code, uses rustls like the
rest of Arneb, and builds Arrow arrays itself. It is a beta, so the version is
pinned exactly and everything it does is behind the crate's own tests.

### D2: The driver blocks, so it gets its own threads

Its calls do not run on tokio's blocking pool: a statement that thinks for minutes
would take a thread from the rest of the server, and hold up its shutdown.

- A scan is a thread that sends batches through a channel of one. It ends with an
  explicit end marker, so a driver that panics is an error and not a shorter
  table.
- Connection attempts hold a permit that moves into their thread, so a server that
  accepts connections and says nothing cannot gather threads.
- Closing a connection is a round trip too, so it also runs on a thread, wherever
  the connection is dropped. (Observed: a test whose proxy shared the runtime
  with the connector hung.)
- The driver has no call that interrupts a statement. A cancelled scan stops
  waiting at once, and its connection is returned after the round trip under way.
  Documented as a limitation. A connection whose result was not read to its end
  can be used again (observed).

### D3: Times are selected as text

Observed: the driver's Arrow conversion fails on `9999-12-31`, the usual open end
of a validity range, and cuts towards zero before 1970. `TO_CHAR` in the `SELECT`
list and a parser in the connector have neither problem and cost no measurable
time (500,000 rows: 216 to 248 ms, against 217 to 220 ms). The seventh to ninth
digits are cut, as in the SQL Server connector.

### D4: What is pushed

Observed differences from Arneb, each with its rule:

| Oracle | Rule |
|---|---|
| `''` is NULL | no comparison with it is sent |
| `CHAR` and literals are compared without trailing spaces, `VARCHAR2` with them | no `CHAR` comparison is sent |
| `VARCHAR2` is compared in bytes only with a binary collation, and the bytes are UTF-8 only in `AL32UTF8` | the session sets `NLS_COMP` and `NLS_SORT`; other collations and character sets stay local |
| `TIMESTAMP(9)` has digits Arneb does not | only `>=` and `<`, which cutting digits does not change |
| a year before 1583 is in the Julian calendar | such literals stay local |
| an empty `CLOB` is not NULL, but the driver reads NULL | nothing is sent on `CLOB` and `BLOB` columns |
| a list of more than 1000 values is an error before 23ai | several lists |

Dynamic filters are translated like any other, but none arrive: the engine builds
them from INTEGER, BIGINT and DATE join keys, and an Oracle key is a DECIMAL.
Reading `NUMBER(p,0)` as BIGINT would bring them, and would change what `/` and the
result types are compared with Trino. The engine is the place to fix it.

`tests/filters.rs` runs each operator on each type at its edge values twice, on
Oracle and on a copy in memory, and compares the rows.

### D5: A `NUMBER` without a scale is DECIMAL(38,10), and never rounded

This is what Arneb does for PostgreSQL's unconstrained `numeric`, with the same
setting. Trino refuses such columns unless a scale and a rounding mode are set.

### D6: Names

Oracle folds unquoted names to upper case and Arneb does not fold. Showing stored
upper-case names in lower case, as Trino does, makes unquoted names work. Two
names that differ in case alone are both shown as stored.

### D7: `ssl_mode` is `disable` or `verify-full`

TLS is on a port of its own, so nothing can fall back, and the driver always
checks the certificate. The default is `disable`, because the usual port speaks
no TLS; the password is never sent in the clear. The driver reads CAs from a
wallet directory, which the connector writes to a private temporary directory. It
trusts the public CAs besides them.

### D8: A CI job of its own

The image takes 6.5 GB of disk, next to a build and nine other servers.
