# SQL Server

Arneb mounts a SQL Server database as a **read-only** catalog, so one SQL
statement can join SQL Server tables with Hive, Iceberg, PostgreSQL, MySQL or
file tables:

```sql
SELECT p.category, sum(l.l_quantity) AS sold
FROM datalake.tpch.lineitem l
JOIN erp.dbo.products p ON l.l_partkey = p.product_id
WHERE p.discontinued = false
GROUP BY p.category;
```

The column list and the filters that SQL Server evaluates exactly as Arneb
does are pushed into SQL Server, and large tables are read in parallel as
primary-key ranges, across workers in distributed mode. Joins, aggregates and
sorts run in Arneb.

Tested with SQL Server 2019, 2022 and 2025. Azure SQL Database speaks the same
protocol, but the connector has not been tested with it.

## Configuration

```toml
[[catalogs]]
name = "erp"
type = "sqlserver"
connection_url = "sqlserver://db.internal:1433/erp"
user = "arneb"
password = "..."            # or ARNEB_CATALOG_ERP_PASSWORD
default_schema = "dbo"
# max_connections = 8
# split_min_rows = 500000
# max_splits = 16
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# snapshot_isolation_enabled = true
# ssl_mode = "prefer"
# ssl_root_cert = "/etc/arneb/db-ca.pem"
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `sqlserver://host[:port]/database`, port 1433 if none is given. The database is required: a catalog is one database, so mount another one as another catalog. The URL may carry the user, but **not the password**: a URL with a password is refused (and never echoed). It takes no parameters. For a named instance, give its port. |
| `user`, `password` | user from the URL | A SQL Server login. Windows (Kerberos, NTLM) and Microsoft Entra ID logins are not supported. The password is never logged. |
| `default_schema` | `dbo` | The schema used for unqualified names when this is the default (first) catalog. |
| `max_connections` | `8` | Connection pool size, per catalog **per node**. |
| `split_min_rows` | `500000` | A table is split once its estimated row count exceeds this value. |
| `max_splits` | `16` | The maximum number of key-range splits per table. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. |
| `pool_wait_timeout_secs` | `60` | How long a scan or a metadata lookup waits for a free connection when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | A dynamic filter with more values than this is sent as a `BETWEEN min AND max` range instead of an `IN` list. See [PostgreSQL: cross-source joins](/connectors/postgresql#cross-source-joins), which works the same way. |
| `snapshot_isolation_enabled` | `true` | Read under `SNAPSHOT` isolation if the database allows it. See [Consistency and locks](#consistency-and-locks). |
| `ssl_mode` | `prefer` | How connections are encrypted and what is checked. See [Encrypted connections](#encrypted-connections). |
| `ssl_root_cert` | none | PEM file with CA certificates that `verify-full` trusts in addition to the system's. Every node reads it from this path. |

The aggregate, TopN and join pushdown switches of other catalogs and
`unconstrained_numeric_scale` are errors on a `sqlserver` catalog.

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`
(`erp-eu` reads `ARNEB_CATALOG_ERP_EU_PASSWORD`).

As with PostgreSQL, the catalog is registered on the coordinator **and on
every worker**, so every node needs network access to SQL Server. The
coordinator's definition is sent to workers; see
[PostgreSQL: configuration](/connectors/postgresql#configuration) for how that
interacts with the cluster secret and runtime catalog changes. A server that
cannot be reached at startup is logged and skipped. Each mounted catalog logs
its effective settings, without the password.

The login needs `SELECT` on the tables or schemas it reads, and nothing else:

```sql
CREATE LOGIN arneb WITH PASSWORD = '...';
CREATE USER arneb FOR LOGIN arneb;          -- in the database
GRANT SELECT ON SCHEMA::dbo TO arneb;
```

## Consistency and locks

By default SQL Server's readers take shared locks: they wait for writers, and
writers wait for them. If the database allows `SNAPSHOT` isolation, Arneb uses
it instead. Its reads then see the last committed rows, wait for no one and
hold no one up. A database administrator turns it on with:

```sql
ALTER DATABASE erp SET ALLOW_SNAPSHOT_ISOLATION ON;
```

Whether it is on is read when the catalog connects, and logged as
`snapshot_isolation`. Otherwise reads run at `READ COMMITTED`.

`SNAPSHOT` isolation cannot read memory-optimized tables. If a database allows
it and has such tables, set `snapshot_isolation_enabled = false`.

Each statement sees one state of the database, but one query can send several:
one per table, and one per key range of a [split table](#parallel-reads), each
on its own connection. A write committed between them can be in one and not in
another. Set `max_splits = 1` to read every table in one statement.

## Encrypted connections

`ssl_mode` and `ssl_root_cert` work as for PostgreSQL (see
[PostgreSQL: encrypted connections](/connectors/postgresql#encrypted-connections)),
with these differences:

- `verify-ca` is not supported. Use `verify-full`.
- `verify-full` compares the host in `connection_url` with the names in the
  certificate's subject alternative names. The certificate SQL Server makes for
  itself is not trusted, so it works with `prefer` and `require` only.
- The CAs in `ssl_root_cert` are trusted besides the system's, not instead of
  them.
- Under `prefer`, a server without TLS, or one whose handshake fails, is
  connected to unencrypted, with a warning in the log. That is decided once,
  when the catalog is mounted.
- Only TLS inside the login handshake (TDS 7.x, what `Encrypt=Mandatory` does in
  Microsoft's drivers) is supported. A server that forces strict encryption (TDS
  8.0) refuses the connection.

## Schemas, tables and types

Each schema of the database is a schema of the catalog. `sys`,
`INFORMATION_SCHEMA`, `guest` and the schemas of the fixed roles are hidden.
Tables and views both appear, except those the login may not read. An exact name
match is tried first, then a unique case-insensitive one, so
`erp.dbo.products` finds `Products`.

| SQL Server | Arneb |
|---|---|
| `bit` | BOOLEAN |
| `tinyint` (0 to 255), `smallint` | SMALLINT |
| `int` / `bigint` | INTEGER / BIGINT |
| `real` / `float` | REAL / DOUBLE |
| `decimal(p,s)`, `numeric(p,s)` | DECIMAL(p,s) |
| `money` / `smallmoney` | DECIMAL(19,4) / DECIMAL(10,4) |
| `char(n)`, `nchar(n)` | CHAR(n) |
| `varchar`, `nvarchar`, `text`, `ntext` | VARCHAR |
| `uniqueidentifier` | VARCHAR, in upper case as SQL Server prints it |
| `xml` | VARCHAR |
| `binary`, `varbinary`, `image`, `rowversion` | VARBINARY |
| `date` | DATE |
| `datetime`, `smalldatetime`, `datetime2(p)` | TIMESTAMP(6) |
| `datetimeoffset(p)` | TIMESTAMP(6) WITH TIME ZONE, in UTC |

- Text is read correctly from columns of every code page and from `_UTF8`
  collations.
- `datetime` counts in steps of 1/300 second. It is read as the milliseconds SQL
  Server prints, which end in 0, 3 or 7.
- The seventh fractional digit of `datetime2(7)` and `datetimeoffset(7)` is cut
  off, not rounded, so `9999-12-31 23:59:59.9999999`, which ends the current
  rows of a temporal table, stays in year 9999.
- An alias type (`CREATE TYPE … FROM varchar(20)`) is read as its base type.

A column of any other type (`time`, `sql_variant`, `geography`, `geometry`,
`hierarchyid`), and one protected by Always Encrypted, still appears in the table
schema (as VARCHAR). A query that **reads** it fails with
`column 'x' has unsupported SQL Server type 'time'`. A query that selects only
other columns works.

## Pushdown

Each scan partition runs one `SELECT` and decodes its rows straight into Arrow as
they arrive.

- **Projection**: only the referenced columns are selected.
- **Filters**: an `AND` conjunct is added to the remote `WHERE` only when SQL
  Server evaluates it exactly as Arneb does: comparisons between a column and a
  literal (or two columns), `IN`, `BETWEEN`, `IS [NOT] NULL`, and `AND` / `OR` /
  `NOT` over those, on integer, `bit`, decimal, `money`, `date`, `datetime`,
  `datetime2` and `datetimeoffset` columns. The literals keep their type, so
  SQL Server can use an index on the column.
- **Dynamic filters** from hash joins are pushed as `IN` lists or compacted
  ranges, as for PostgreSQL.

### Kept in Arneb

A filter kept in Arneb costs transfer, never correctness.

- **String comparisons and `LIKE`.** SQL Server ignores trailing spaces in
  `'a' = 'a '` under every collation, and case under the default ones; in a
  `LIKE` pattern, `[` starts a character class. Only `IS [NOT] NULL` is pushed on
  text and `uniqueidentifier` columns.
- Anything but `IS [NOT] NULL` on `real`, `float`, `xml` and binary columns.
- A comparison between two decimals that do not fit in one type of 38 digits,
  such as a `decimal(38,10)` column with a literal of six decimal places. SQL
  Server would round one of them.
- On a `datetime` column, a literal that no `datetime` value has, such as
  `TIMESTAMP '2026-01-01 00:00:00.001'`. Literals of whole seconds are pushed.
- On `datetime2(7)` and `datetimeoffset(7)` columns, every operator but `>=` and
  `<`, because of the digit that is cut off. `datetime2` without a precision is
  `datetime2(7)`, so write a range as `ts >= … AND ts < …`.
- Comparisons between columns of different date or time types.
- Function calls and arithmetic.
- Filters nested deeper than 200 levels or longer than 64 KiB.

To see the SQL each partition sends, set `RUST_LOG=arneb::rdbms=debug` (the
`remote query` event, which also counts each scan's dynamic filters).

## Parallel reads

On the coordinator, while planning, Arneb reads the row count
(`sys.partitions`) and primary key of each referenced table. A table qualifies
for splitting when its primary key is a single integer column and its row count
exceeds `split_min_rows`. Such a table is cut into
`min(max_splits, ceil(rows / split_min_rows))` equal-width key ranges, read in
parallel and, in distributed mode, by the workers. The first and last ranges are
open-ended, so rows inserted after planning are still read exactly once. Views
are read by one statement.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against a SQL Server catalog fail, and
  nothing is sent to the server.
- Aggregates, `ORDER BY … LIMIT` and joins between tables of the catalog run in
  Arneb.
- Metadata is read on each query that references a table, with no cache.

A query that is cancelled, or that stops reading early, closes its connection,
and SQL Server stops the statement.

## Local environment

`docker compose up -d sqlserver` starts SQL Server 2022 (Developer edition, not
for production) on `127.0.0.1:1434` (login and password `arneb`, database `arneb`),
seeded from `docker/sqlserver/init` with TPC-H `nation`/`region` in schema `tpch`
and type, code page, filter and split fixtures in `arneb_test`. Starting it
accepts [Microsoft's licence terms](https://go.microsoft.com/fwlink/?linkid=857698).
TLS is on, with a certificate for `127.0.0.1` from a CA made at first start. The
bundled Trino has a `sqlserver` catalog over the same server.

Microsoft publishes the image for x86-64 only. On Apple silicon, Docker Desktop
runs it with "Use Rosetta for x86_64/amd64 emulation" turned on.

```toml
[[catalogs]]
name = "sqlserver"
type = "sqlserver"
connection_url = "sqlserver://127.0.0.1:1434/arneb"
user = "arneb"
password = "arneb"
default_schema = "arneb_test"
```

### Mixed TPC-H layout

The six TPC-H dimension tables can be loaded into SQL Server (schema
`tpch_mixed`) next to the Hive facts, with the same scale factor and column
definitions as the Hive seed:

```bash
docker compose run --rm tpch-seed                       # hive.tpch
docker compose run --rm sqlserver-tpch-seed             # sqlserver.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed-sqlserver.toml
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --layout mixed-sqlserver --arneb-host-run
```

`benchmarks/tpch/queries-mixed-sqlserver/` holds the 22 queries with
catalog-qualified names (`qualify_queries.py --remote-catalog sqlserver`
regenerates them). The same SQL runs on the bundled Trino.

The connector's integration tests run against this server:

```bash
ARNEB_TEST_SQLSERVER_URL=sqlserver://arneb:arneb@127.0.0.1:1434/arneb \
  cargo test -p arneb-sqlserver
```
