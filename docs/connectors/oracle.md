# Oracle

Arneb mounts an Oracle database as a **read-only** catalog, so one SQL
statement can join Oracle tables with Hive, Iceberg, PostgreSQL, MySQL or file
tables:

```sql
SELECT p.category, sum(l.l_quantity) AS sold
FROM datalake.tpch.lineitem l
JOIN erp.sales.products p ON l.l_partkey = p.product_id
WHERE p.region = 'EU'
GROUP BY p.category;
```

The column list and the filters that Oracle evaluates exactly as Arneb does are
pushed into Oracle, and large tables are read in parallel as primary-key ranges,
across workers in distributed mode. Joins, aggregates and sorts run in Arneb.

The connector uses [Oracle's own Rust driver](https://github.com/oracle/rust-oracledb)
(`oracledb`, under the UPL or Apache-2.0 license). It is part of the Arneb binary:
no Oracle client has to be installed on any node. Oracle still calls the driver a
beta.

The driver supports Oracle Database 12.1 and later. The connector is tested with
Oracle Database 21c and 23ai (23.26, also called 26ai).

## Configuration

```toml
[[catalogs]]
name = "erp"
type = "oracle"
connection_url = "oracle://db.internal:1521/erp.example.com"
user = "arneb"
password = "..."            # or ARNEB_CATALOG_ERP_PASSWORD
default_schema = "sales"
# max_connections = 8
# split_min_rows = 500000
# max_splits = 16
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# unconstrained_numeric_scale = 10
# ssl_mode = "disable"
# ssl_root_cert = "/etc/arneb/db-ca.pem"
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `oracle://host[:port]/service`. The port is 1521 if none is given, or 2484 with `ssl_mode = "verify-full"`. The service is usually the name of a pluggable database; a SID is not accepted. The URL may carry the user, but **not the password**: a URL with a password is refused (and never echoed). It takes no parameters. |
| `user`, `password` | user from the URL | A database user. External authentication (Kerberos, wallets, tokens) is not supported. The password is never logged, and is not sent in the clear, even without TLS. |
| `default_schema` | `user` | The schema used for unqualified names when this is the default (first) catalog. |
| `max_connections` | `8` | Connection pool size, per catalog **per node**. |
| `split_min_rows` | `500000` | A table is split once its estimated row count exceeds this value. |
| `max_splits` | `16` | The maximum number of key-range splits per table. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a scan or a metadata lookup waits for a free connection when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | A dynamic filter with more values than this is sent as a `BETWEEN min AND max` range instead of an `IN` list. See [PostgreSQL: cross-source joins](/connectors/postgresql#cross-source-joins), which works the same way. |
| `unconstrained_numeric_scale` | `10` | The scale of `NUMBER` columns that declare none. See [Numbers](#numbers). |
| `ssl_mode` | `disable` | `disable` or `verify-full`. See [Encrypted connections](#encrypted-connections). |
| `ssl_root_cert` | none | PEM file with CA certificates that `verify-full` trusts in addition to the public ones. Every node reads it from this path. |

The aggregate, TopN and join pushdown switches of other catalogs are errors on an
`oracle` catalog.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`
(`erp-eu` reads `ARNEB_CATALOG_ERP_EU_PASSWORD`).

As with PostgreSQL, the catalog is registered on the coordinator **and on every
worker**, so every node needs network access to Oracle. The coordinator's
definition is sent to workers; see
[PostgreSQL: configuration](/connectors/postgresql#configuration) for how that
interacts with the cluster secret and runtime catalog changes. A server that
cannot be reached at startup is logged and skipped. Each mounted catalog logs its
effective settings, without the password.

The user needs to connect and to read the tables, and nothing else:

```sql
CREATE USER arneb IDENTIFIED BY "...";
GRANT CREATE SESSION TO arneb;
GRANT SELECT ON sales.products TO arneb;
```

## Encrypted connections

An Oracle listener takes TLS on a port of its own, so there is no mode that tries
TLS first and falls back. `ssl_mode` has two values:

- `disable` (the default) connects without TLS. Oracle's own network encryption
  (`SQLNET.ENCRYPTION_SERVER = REQUIRED`) is not supported.
- `verify-full` connects with TLS (`PROTOCOL=TCPS`) and checks that the server's
  certificate comes from a trusted CA and names the host in `connection_url`.

The public CAs are trusted always, and the CAs in `ssl_root_cert` besides them.
Without `ssl_root_cert`, the CAs of the node's system are trusted too. A server
that asks for a client certificate (`SSL_CLIENT_AUTHENTICATION = TRUE`) refuses the
connection.

## Schemas and tables

Each Oracle user is a schema of the catalog. The users Oracle maintains itself,
such as `SYS`, are hidden. Tables and views both appear, except those the user may
not read. Synonyms are not listed.

Oracle stores a name written without quotes in upper case. Such a name is shown in
lower case, as in Trino, so `erp.sales.products` finds `SALES.PRODUCTS`. A name
with lower-case letters is shown as it is stored. An exact match is tried first,
then a unique case-insensitive one. If two names differ in case alone, both are
shown as they are stored.

## Types

| Oracle | Arneb |
|---|---|
| `NUMBER(p,s)` | DECIMAL(p,s) |
| `NUMBER(p,-s)` | DECIMAL(p+s,0) |
| `NUMBER(p,s)` with s > p | DECIMAL(s,s) |
| `INTEGER`, `NUMBER(*,s)` | DECIMAL(38,s) |
| `NUMBER` | DECIMAL(38,`unconstrained_numeric_scale`) |
| `FLOAT(p)`, `BINARY_DOUBLE` | DOUBLE |
| `BINARY_FLOAT` | REAL |
| `BOOLEAN` (23ai and later) | BOOLEAN |
| `CHAR(n)`, `NCHAR(n)` | CHAR(n) |
| `VARCHAR2`, `NVARCHAR2`, `CLOB`, `NCLOB` | VARCHAR |
| `RAW`, `BLOB` | VARBINARY |
| `DATE`, `TIMESTAMP(p)` | TIMESTAMP(6) |
| `TIMESTAMP(p) WITH TIME ZONE`, `TIMESTAMP(p) WITH LOCAL TIME ZONE` | TIMESTAMP(6) WITH TIME ZONE, in UTC |

A column of any other type (`LONG`, `ROWID`, `JSON`, `XMLTYPE`, `INTERVAL`,
`VECTOR`, object types), and a `NUMBER` of more than 38 digits, still appears in
the table schema (as VARCHAR). A query that **reads** it fails with
`column 'x' has unsupported Oracle type 'JSON'`. A query that selects only other
columns works. Most of them can be converted in a view.

### Empty strings are NULL

Oracle stores an empty string as NULL, so Arneb reads NULL. In Arneb, as in Trino,
`''` is a value that is not NULL, so `WHERE name = ''` finds no row of an Oracle
table. Use `name IS NULL`. An empty `CLOB` or `BLOB`, which Oracle tells from NULL,
is read as NULL too.

### Numbers

An Oracle `NUMBER` without precision and scale holds any number of up to 38
digits, with the decimal point anywhere. It is read as DECIMAL(38,10), or with the
scale that `unconstrained_numeric_scale` sets for the catalog. A value with more
decimal places, such as one third, or with more than 28 digits before the point, is
an error that names the setting. It is never rounded. To read such a column, choose
a scale that fits, or round or cast in a view.

### Dates and times

- An Oracle `DATE` has a time of day, so it is a TIMESTAMP in Arneb.
  `WHERE d = DATE '2026-01-01'` finds the rows at midnight only. For a whole day,
  write `d >= DATE '2026-01-01' AND d < DATE '2026-01-02'`.
- Fractional digits after the sixth are cut off, not rounded.
- A time with a time zone is read as its instant. The zone it was stored with is
  not kept.
- Oracle uses the Julian calendar before 1582-10-15. Such dates are read with the
  same year, month and day; one that the Gregorian calendar does not have, such
  as 1500-02-29, is an error.

## Pushdown

Each scan partition runs one `SELECT`, whose rows the driver decodes straight into
Arrow as they arrive.

- **Projection**: only the referenced columns are selected.
- **Limit**: a `LIMIT` with no filter left in Arneb is sent as
  `FETCH FIRST n ROWS ONLY`.
- **Filters**: an `AND` conjunct is added to the remote `WHERE` only when Oracle
  evaluates it exactly as Arneb does: comparisons between a column and a literal
  (or two columns), `IN`, `BETWEEN`, `IS [NOT] NULL`, and `AND` / `OR` / `NOT` over
  those, on `NUMBER`, `BOOLEAN`, `DATE` and `TIMESTAMP` columns, and `=`, `<>`, `IN`
  and `LIKE` on `VARCHAR2` columns. The literals keep the column's type, so Oracle
  can use an index on it.

**Dynamic filters** from hash joins are pushed as `IN` lists or compacted
ranges, also when the other side's key is an integer. The type in which Arneb
compares the two keys must hold every value of both, which a `NUMBER` without a
precision or a `NUMBER(38)` may not.

### Kept in Arneb

A filter kept in Arneb costs transfer, never correctness.

- Comparisons with `''`, which is NULL to Oracle.
- `<`, `>` and `BETWEEN` on text.
- Any comparison on `CHAR`, `NCHAR` and `NVARCHAR2` columns, on `VARCHAR2` columns
  with a collation of their own, and on all text if the database character set is
  not `AL32UTF8`.
- Any comparison on `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE`, `RAW`, `CLOB` and
  `BLOB` columns.
- On `TIMESTAMP(7)` to `TIMESTAMP(9)` columns, every operator but `>=` and `<`,
  because of the digits that are cut off. Write a range as `ts >= … AND ts < …`.
- Date and time literals before 1583, because of the calendar.
- Function calls and arithmetic.
- Filters nested deeper than 200 levels or longer than 64 KiB.

To see the SQL each partition sends, set `RUST_LOG=arneb::rdbms=debug` (the
`remote query` event).

## Parallel reads

On the coordinator, while planning, Arneb reads the row count and primary key of
each referenced table. The count is the one in Oracle's optimizer statistics, so a
table that was never analyzed is read by one statement
(`EXEC DBMS_STATS.GATHER_TABLE_STATS('SALES', 'ORDERS')`). A table qualifies for
splitting when its primary key is a single `NUMBER` column, enabled and validated,
and its row count exceeds `split_min_rows`. Such a table is cut into
`min(max_splits, ceil(rows / split_min_rows))` equal-width key ranges, read in
parallel and, in distributed mode, by the workers. The first and last ranges are
open-ended, so rows inserted after planning are still read exactly once. Views are
read by one statement.

Each statement sees one state of the database, and waits for no writer. One query
can send several: one per table, and one per key range of a split table. A write
committed between them can be in one and not in another. Set `max_splits = 1` to
read every table in one statement.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against an Oracle catalog fail, and
  nothing is sent to the server.
- Aggregates, `ORDER BY … LIMIT` and joins between tables of the catalog run in
  Arneb.
- **A cancelled statement goes on until it answers.** The driver cannot interrupt
  one. When a query is cancelled, or stops reading early, Arneb stops waiting at
  once, and the connection returns to the pool after Oracle has sent its next
  block of rows. If a statement runs long before its first row, such as a view that
  aggregates a large table, that takes until then. To limit it, set
  `CPU_PER_CALL` in the profile of the user.
- Metadata is read on each query that references a table, with no cache.

## Local environment

`docker compose up -d --wait oracle` starts Oracle Database Free 23.26 on
`127.0.0.1:1522` (service `FREEPDB1`, user and password `arneb`), seeded from
`docker/oracle/init` with TPC-H `nation`/`region` in schema `tpch` and type, filter
and split fixtures in `arneb_test`. The image is
[gvenzl/oracle-free](https://github.com/gvenzl/oci-oracle-free), for x86-64 and
ARM; the database in it is under
[Oracle's Free Use Terms and Conditions](https://www.oracle.com/downloads/licenses/oracle-free-license.html).
It takes 6.5 GB of disk. The bundled Trino has an `oracle` catalog over the same
server.

```toml
[[catalogs]]
name = "oracle"
type = "oracle"
connection_url = "oracle://127.0.0.1:1522/FREEPDB1"
user = "arneb"
password = "arneb"
default_schema = "arneb_test"
```

### Mixed TPC-H layout

The six TPC-H dimension tables can be loaded into Oracle (schema `tpch_mixed`) next
to the Hive facts, with the same scale factor and column definitions as the Hive
seed:

```bash
docker compose run --rm tpch-seed                       # hive.tpch
docker compose run --rm oracle-tpch-seed                # oracle.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-oracle.toml
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --layout mixed-oracle --arneb-host-run
```

`benchmarks/tpch/queries-mixed-oracle/` holds the 22 queries with
catalog-qualified names (`qualify_queries.py --remote-catalog oracle` regenerates
them). The same SQL runs on the bundled Trino.

The connector's integration tests run against this server:

```bash
./scripts/test-connector.sh oracle
```
