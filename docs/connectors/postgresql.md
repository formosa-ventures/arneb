# PostgreSQL

Arneb mounts a PostgreSQL database as a **read-only** catalog, so one SQL
statement can join PostgreSQL tables with Hive, Iceberg or file tables:

```sql
SELECT n.n_name, count(*) AS customers
FROM datalake.tpch.customer c
JOIN pg.tpch.nation n ON c.c_nationkey = n.n_nationkey
WHERE n.n_regionkey = 3
GROUP BY n.n_name;
```

Filters, projections and limits are pushed into PostgreSQL, and large tables are
read in parallel as primary-key ranges, across workers in distributed mode.

## Configuration

```toml
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://db.internal:5432/sales"
user = "arneb"
password = "..."            # or ARNEB_CATALOG_PG_PASSWORD
# default_schema = "public"
# max_connections = 8
# split_min_rows = 500000
# max_splits = 16
# aggregation_pushdown_enabled = true
# topn_pushdown_enabled = true
# join_pushdown_enabled = true
# unconstrained_numeric_scale = 10
# connect_timeout_secs = 10
# pool_wait_timeout_secs = 60
# domain_compaction_threshold = 1000
# ssl_mode = "prefer"
# ssl_root_cert = "/etc/arneb/db-ca.pem"
```

| Field | Default | Description |
|---|---|---|
| `connection_url` | required | `postgresql://host:port/database`. It may carry the user and password, but the separate fields are preferred. Percent-encode an `@` anywhere past the host (`user=admin%40srv`, `password=Xy%409zK`): the driver ends the credentials at the first `@`, so a URL whose first `@` comes after the first `/`, `?` or `#` is refused (with or without a port, IPv6 hosts included). Likewise percent-encode a `/`, `?` or `#` in the user or password (`%2F`, `%3F`, `%23`); encoded passwords such as base64 ones work. A refused URL is never echoed, and the catalog API, MCP and the audit log show any stored URL the driver config refuses (for example one seeded from the config file) as `postgresql://<redacted>` when it starts with `postgresql://` or `postgres://`, and as `<redacted>` otherwise (a libpq `host=... password=...` string, even one with a `file:///` parameter). A `password` query parameter must be the last parameter (so it appears once at most), with any `&` in it percent-encoded (`%26`): in `?password=Xy&host=9zK` the driver would read `host=9zK` as a separate parameter, so that URL is refused (a single trailing `&` is ignored, as the driver ignores it). **Upgrade note:** a URL such as `?password=pw&sslmode=require`, accepted before v0.2.0, is now refused (the catalog fails to build with a WARN at startup); write `?sslmode=require&password=pw` or set `password` separately (see [Upgrading to v0.2.0 (runtime config)](/guide/configuration#upgrading-to-v020-runtime-config)). A user name is checked as written, so a percent-encoded one (`dom%2Fsvc`) is accepted; a `user` parameter is found with its key percent-decoded (`us%65r=` sets the user too), as the driver decodes it. |
| `user`, `password` | from the URL | Credentials. The password is never logged. |
| `default_schema` | `public` | The schema used for unqualified names when this is the default (first) catalog. |
| `max_connections` | `8` | Connection pool size, per catalog **per node**. |
| `split_min_rows` | `500000` | A table is split once its estimated row count reaches this value. |
| `max_splits` | `16` | The maximum number of key-range splits per table. |
| `aggregation_pushdown_enabled` | `true` | Run eligible complete and partial aggregates in PostgreSQL. |
| `topn_pushdown_enabled` | `true` | Run eligible `ORDER BY ... LIMIT` queries in PostgreSQL. |
| `join_pushdown_enabled` | `true` | Run eligible joins between tables of this catalog in PostgreSQL. See [Join pushdown](#join-pushdown). |
| `unconstrained_numeric_scale` | `10` | The scale used for `numeric` columns that have no declared precision. |
| `connect_timeout_secs` | `10` | How long opening one connection may take before it fails. A `connect_timeout` in `connection_url` takes precedence for the TCP connect. |
| `pool_wait_timeout_secs` | `60` | How long a scan or a metadata lookup waits for a free connection when all `max_connections` are busy, before the query fails. |
| `domain_compaction_threshold` | `1000` | A dynamic filter with more values than this is sent as a `BETWEEN min AND max` range instead of an `IN` list. See [Cross-source joins](#cross-source-joins). |
| `ssl_mode` | `prefer` | How connections are encrypted and what is checked. See [Encrypted connections](#encrypted-connections). |
| `ssl_root_cert` | the system's CAs | PEM file with the CA certificates that `verify-ca` and `verify-full` trust. Every node reads it from this path. |

`ARNEB_CATALOG_<NAME>_PASSWORD` overrides `password`. `<NAME>` is the catalog
name in upper case, with every non-alphanumeric character replaced by `_`. For
example, the catalog `pg-prod` reads `ARNEB_CATALOG_PG_PROD_PASSWORD`.

The catalog is registered on the coordinator **and on every worker**, so every
node needs network access to the database. Only the coordinator's
`[[catalogs]]` counts: workers receive the catalog definitions from the
coordinator (and ignore their own `[[catalogs]]`), and under password auth a
catalog can also be added, changed or dropped at runtime through
[`/api/v2/catalog-configs`](/guide/http-api#catalogs). The password then
crosses the cluster RPC port; set
[`[cluster] secret` and `[cluster.tls]`](/guide/configuration#cluster-security).
`ARNEB_CATALOG_<NAME>_PASSWORD` is read on the coordinator only. If the
database cannot be reached when a node builds the catalog, it logs a warning,
skips the catalog and keeps serving the rest. An unreachable Hive Metastore is handled the
same way. Each mounted catalog logs its effective settings, without the
password, at startup.

## Encrypted connections

`ssl_mode` takes the names and meanings of PostgreSQL's own `sslmode`:

| `ssl_mode` | Encrypted | Server certificate |
|---|---|---|
| `disable` | never | |
| `prefer` (default) | if the server supports it | not checked |
| `require` | always, or the catalog fails to load | not checked |
| `verify-ca` | always | issued by a trusted CA |
| `verify-full` | always | issued by a trusted CA, for the host in `connection_url` |

Use `verify-full` across a network you do not control. Without a certificate
check, a server that sits between Arneb and the database can read everything.

```toml
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://sales.example.com:5432/sales"
user = "arneb"
ssl_mode = "verify-full"
ssl_root_cert = "/etc/arneb/db-ca.pem"
```

Without `ssl_root_cert`, the CAs of the operating system are trusted. A managed
database often has a CA of its own: for Amazon RDS, download the certificate
bundle from AWS and name it in `ssl_root_cert`. RDS for PostgreSQL 15 and later
refuses unencrypted connections by default, and the default `prefer` connects
to it. The file has to be at the same path on the coordinator and every worker.

- `ssl_root_cert` with `disable`, `prefer` or `require` is an error, because
  those modes would not use it.
- `sslmode=disable`, `prefer` or `require` in `connection_url` also works;
  `ssl_mode` wins over it. `verify-ca`, `verify-full` and `sslrootcert` are only
  accepted as catalog fields.
- Under `prefer`, if the TLS handshake fails or the server's `pg_hba.conf` has
  no entry for encrypted connections, the catalog connects unencrypted and logs
  a warning. That is decided once, when the catalog is mounted.
- The `connected to postgresql` log line shows `ssl_mode` and whether the
  connection is `encrypted`.
- `verify-ca` and `verify-full` need a certificate that a CA issued. A
  self-signed server certificate that is marked as a CA is refused, even when
  `ssl_root_cert` names it.
- Client certificates are not supported.

## Tables and types

The catalog lists every schema except `pg_catalog`, `information_schema` and the
`pg_toast` / `pg_temp` schemas. Ordinary tables, views, materialized views,
foreign tables and partitioned tables all appear. An exact name match is tried
first, then a unique case-insensitive one, so `pg.public.mixedcase` finds
`"MixedCase"`.

| PostgreSQL | Arneb |
|---|---|
| `boolean` | BOOLEAN |
| `smallint` / `integer` / `bigint` | SMALLINT / INTEGER / BIGINT |
| `real` / `double precision` | REAL / DOUBLE |
| `numeric(p,s)`, p ≤ 38 | DECIMAL(p,s) |
| `numeric` (no precision) | DECIMAL(38, `unconstrained_numeric_scale`) |
| `char(n)` / `varchar(n)` / `text` | VARCHAR (`char(n)` keeps its padding) |
| `date` | DATE |
| `timestamp` | TIMESTAMP(6) |
| `timestamptz` | TIMESTAMP(6) WITH TIME ZONE, in UTC |
| `uuid` | VARCHAR, canonical lower-case form |
| `bytea` | VARBINARY |

The binary COPY reader converts each `numeric` value to the target column's
scale. For example, `12.3400` fits `DECIMAL(8,2)` exactly, while `12.345`
would require rounding and fails the query. The error names the column.
The reader also rejects `NaN` and `±Infinity` in `numeric` and `±infinity`
dates and timestamps.

`unconstrained_numeric_scale` applies to source columns without a declared
precision. [Prepared statement parameters](/guide/clients) sent to Arneb
over pgwire retain their own scale.

A column of any other type, such as `jsonb`, arrays, enums or domains, still
appears in the table schema. A query that **reads** it fails with
`column 'x' has unsupported PostgreSQL type 'jsonb'`. A query that selects only
other columns works.

## Pushdown

Each scan partition runs one `COPY (SELECT …) TO STDOUT (FORMAT binary)`, and
the result is decoded straight into Arrow.

- **Projection**: only the referenced columns are selected.
- **Filters**: every `AND` conjunct that PostgreSQL is guaranteed to evaluate
  exactly as Arneb does is added to the remote `WHERE`. That covers comparisons
  between a column and a literal (or two columns), `IN`, `BETWEEN`, `LIKE`,
  `IS [NOT] NULL`, and `AND` / `OR` / `NOT` over those. Lossless widening casts
  that the analyzer adds, such as `integer` → `bigint`, are looked through.
- **Kept in Arneb**: function calls and arithmetic, comparisons with a NULL
  literal, range comparisons on text (PostgreSQL collation order can differ
  from Arneb's), anything on `real` / `double precision` columns (PostgreSQL
  sorts `NaN` above every number), anything on `char(n)` columns
  (PostgreSQL ignores their trailing spaces), and anything on `uuid` columns
  (PostgreSQL compares them as uuids, not as the text Arneb sees). Such a conjunct is evaluated by
  Arneb after the scan. It costs transfer, never correctness.
- **Limit**: `SELECT … FROM pg.t LIMIT n` sends `LIMIT n`, but only when
  every filter was pushed.

To see the SQL each partition sends, set `RUST_LOG=arneb::rdbms=debug`.

## Cross-source joins

A PostgreSQL table joins with Hive, Iceberg or file tables like any other
table. Arneb reads each side through its own connector and runs the join
itself:

```sql
SELECT n_name, SUM(l_extendedprice)
FROM hive.tpch.lineitem
JOIN postgresql.tpch_mixed.supplier ON l_suppkey = s_suppkey
JOIN postgresql.tpch_mixed.nation ON s_nationkey = n_nationkey
GROUP BY n_name;
```

**Dynamic filters.** When a PostgreSQL scan is the probe side of a hash join,
the join first builds its hash table from the other side. It then hands the
build keys to the scan, and they become part of the remote `WHERE`:

- up to `domain_compaction_threshold` values (default 1000) are sent as
  `"col" IN (…)`;
- more values are compacted to `"col" BETWEEN min AND max`, which keeps the
  SQL small (it is repeated once per split) at the cost of returning extra
  rows;
- keys are integers, decimals or dates. The two sides may differ in type, such as
  `bigint` and `numeric(12,2)`, if the type they are compared in holds every value
  of both. Decimal keys make a filter up to 20,000 different values;
- a filter that cannot be translated, or one that arrives too late, is not
  sent.

A dynamic filter only prunes rows; the join still compares every key, so none
of these choices changes a result. User-written `IN` lists are always sent in
full. The `remote query` log event (`RUST_LOG=arneb::rdbms=debug`) counts each
scan's `dynamic_pushed`, `dynamic_compacted` and `dynamic_skipped` filters.

Dynamic filters reach a scan in the same plan fragment as its join: always in
standalone mode, and for broadcast joins in distributed mode. Filters across
fragments, for partitioned joins, are off by default for every connector.

## Parallel reads

On the coordinator, while planning, Arneb reads the row estimate
(`pg_class.reltuples`) and primary key of each referenced table. A table qualifies
for splitting when it has a single-column `smallint` / `integer` / `bigint`
primary key and at least `split_min_rows` estimated rows. Such a table is cut into
`min(max_splits, ceil(rows / split_min_rows))` equal-width key ranges. The first
and last ranges are open-ended, so rows inserted after planning are still read
exactly once. The ranges travel with the plan, so every worker reads the same
ones.

A table that was never analyzed reports no row estimate and is read as a single
partition. Run `ANALYZE` to enable splitting. Skewed keys are read correctly,
but the partitions are uneven.

## Limitations

- **Read-only**: `INSERT`, `DELETE` and DDL against a PostgreSQL catalog fail,
  and nothing is sent to the database.
- Only `INNER` and key-only `LEFT` joins between tables of one catalog are
  pushed down (see [Join pushdown](#join-pushdown)); other joins run in Arneb.
- Metadata is read on each query that references a table, with no cache.

## TopN pushdown

Set `topn_pushdown_enabled = false` in a catalog's `[[catalogs]]` entry to
sort and limit rows in Arneb. This setting is independent of aggregate pushdown.

Arneb pushes single-table `ORDER BY ... LIMIT n` down to PostgreSQL when all
filters and sort keys translate exactly.

Supported column types are `smallint`, `integer`, `bigint`, `boolean`,
`date`, `timestamp`, `timestamptz`, `bytea`, `numeric(p,s)` with `p < 38`,
`text` and `varchar`. Text keys use `C` collation. Each key keeps its
direction and NULL ordering, including keys omitted from the select list.

Supported expressions include integer arithmetic and casts, numeric
comparisons, boolean operations, `IS [NOT] NULL` and `LENGTH` on text.
Decimal addition, subtraction and multiplication require result precision
below 38 without reducing scale. `ABS`, `CEIL`/`CEILING`, `FLOOR` and
one-argument `ROUND` on `smallint`, `integer`, `bigint` and `numeric(p,s)`
are supported as a complete sort key.

| Query | Execution |
|---|---|
| Order by the single integer primary key | One task runs a single ordered query. |
| Order by the primary key within a key range | One task reads matching splits in order until it has `n` rows. Reads across multiple splits share a read-only `REPEATABLE READ` transaction. |
| Other supported sort keys (e.g. `id + 1`), standalone | PostgreSQL returns the first `n` rows. |
| Other supported sort keys, distributed | Each split returns up to `n` rows. Arneb selects the global TopN. |

Primary-key range filters also prune splits for other sort keys.
Unsupported expressions and queries with `OFFSET` use the local sort.
Set `RUST_LOG=arneb::rdbms=debug` to see the strategy and SQL in the
`remote TopN` log event.

## Aggregate pushdown

Set `aggregation_pushdown_enabled = false` in a PostgreSQL catalog's
`[[catalogs]]` entry to run its aggregates in Arneb.

Standalone pushdown runs one aggregate statement in PostgreSQL. Distributed
pushdown runs one statement per primary-key range, and Arneb merges the partial
results. Each statement reads its own snapshot, so concurrent writes can cause
different ranges to reflect different snapshots. Distributed `smallint`,
`integer` and `numeric(p,s)` averages, the last with `p <= 20`, use `SUM` and
`COUNT`.

For `BOOL_AND` and `BOOL_OR` on boolean columns, Arneb merges partial results
with the same function. Global aggregation gathers the results into one
partition. Parallel grouped aggregation partitions them by the group keys.
Both functions ignore NULLs and return NULL when no non-NULL values remain.

A `GROUP BY` with no aggregate functions, such as a `DISTINCT` over its
keys, runs as `SELECT keys ... GROUP BY keys`, so PostgreSQL removes the
duplicates. Distributed, each range returns its own distinct keys and Arneb
removes the ones repeated across ranges.

The supported forms include column-only grouping, `COUNT(*)`, `COUNT(column)`,
`SUM` on `smallint`, `integer` and `numeric(p,s)` with `p < 38`, and
`MIN` / `MAX` on compatible ordered types. Standalone `AVG` supports
`smallint` and `integer`. Text grouping
and extrema use PostgreSQL's `C` collation. All pre-aggregate predicates must
translate exactly. Text predicates, computed aggregate arguments, distinct
aggregates, `SUM(bigint)`, and unsupported type combinations keep aggregation
in Arneb.

Set `RUST_LOG=arneb::rdbms=debug` to see the `remote aggregate` event,
the split number, and the generated `COPY` statement.

## Join pushdown

Set `join_pushdown_enabled = false` in a PostgreSQL catalog's `[[catalogs]]`
entry to run its joins in Arneb.

When both inputs of a join are tables of the same PostgreSQL catalog, Arneb
sends the join to PostgreSQL as one statement. A chain of such joins, such as
`region ⋈ nation ⋈ supplier`, becomes one statement too. Arneb pushes:

- `INNER` joins with at least one `a.col = b.col` condition and no other
  equality between the two tables that cannot be such a condition (an
  equality on a column of another type, such as `float8`, `char(n)` or
  `uuid`, or on an expression such as a cast). With one, the whole join runs
  in Arneb: Arneb would join on all the equalities, while PostgreSQL would
  join on the pushable ones only and send every combination they match.
  Other conditions in the `ON` clause (`<`, `<>`, an equality within one
  table) are applied to the joined rows, in PostgreSQL when they translate
  and in Arneb otherwise.
- `LEFT` joins whose `ON` clause has only such equalities and whose right
  table has no filter of its own.

Both columns of an equality must have the same type, one of `smallint`,
`integer`, `bigint`, `numeric(p, s)`, `text`, `varchar`, `date`, `boolean`,
`timestamp` and `timestamptz`. Unconstrained `numeric` keys stay in Arneb:
Arneb reads them at `unconstrained_numeric_scale` digits, so two values that
differ only past that scale are equal in Arneb but not in PostgreSQL. `char(n)` keys stay in Arneb, because
PostgreSQL ignores trailing blanks when it compares them. Floating-point,
`uuid` and `bytea` keys also stay in Arneb. Joins across catalogs (with Hive
tables, or with another PostgreSQL catalog) run in Arneb as
[cross-source joins](#cross-source-joins).

Arneb runs the join as a derived table, so both sides can have columns with the
same name:

```sql
COPY (SELECT "c1", "c5" FROM (
  SELECT t0."n_nationkey" AS "c0", t0."n_name" AS "c1", …, t1."r_name" AS "c5", …
  FROM "tpch"."nation" AS "t0"
  INNER JOIN "tpch"."region" AS "t1" ON t0."n_regionkey" = t1."r_regionkey"
) AS "j" WHERE …) TO STDOUT (FORMAT binary)
```

Filters, projections, dynamic filters from joins above it, and
[aggregate pushdown](#aggregate-pushdown) apply to the joined result.
TopN is not pushed over a join. The joined result is split into key ranges
like the largest split table that a `LEFT JOIN` does not fill with NULLs.

`EXPLAIN` shows a pushed join on its scan:

```text
TableScan: postgresql.tpch.nation⋈region#c7e3deaf … remote join: tpch.nation t0 INNER JOIN tpch.region t1 ON t0.n_regionkey = t1.r_regionkey
```

`RUST_LOG=arneb::rdbms=debug` logs each statement in a `remote query` event
with `pushed_join=true`.

Arneb's own dynamic filters no longer run between the two sides of a pushed
join, and the result is read with one table's split ranges. If a join is slower
pushed, set `join_pushdown_enabled = false`.

## Local environment

`docker compose up -d postgres` starts PostgreSQL 18 on `127.0.0.1:5433`,
seeded from `docker/postgres/init` with TPC-H `nation`/`region` in schema `tpch`
and type-coverage and split fixtures in schema `arneb_test`. TLS is on, with a
certificate for `127.0.0.1` from a CA made at first start; a volume from before
that has to be recreated for the TLS tests. The bundled
Trino has a `postgresql` catalog over the same database for comparisons.
After adding the catalog file, restart Trino once so it picks it up.

PostgreSQL 18 cannot open a data directory written by 17. If `pg-data` came
from the earlier 17 image, the container exits at start with an error that
begins:

```text
Error: in 18+, these Docker images are configured to store database data in a
       format which is compatible with "pg_ctlcluster" ...
```

Drop the volume and let the fixture load again:
`docker compose rm -sf postgres && docker volume rm arneb_pg-data`, then
`docker compose up -d postgres`. Dropping it also removes the
`postgresql.tpch_mixed` tables, so if you use the mixed TPC-H layout below,
run `docker compose run --rm pg-tpch-seed` again with the same `TPCH_SF`.

```toml
[[catalogs]]
name = "pg"
type = "postgresql"
connection_url = "postgresql://127.0.0.1:5433/arneb"
user = "arneb"
password = "arneb"
```

### Mixed TPC-H layout

The six TPC-H dimension tables can be loaded into PostgreSQL (schema
`tpch_mixed`) next to the Hive facts. The seed uses the same scale factor and
the same column definitions as the Hive seed:

```bash
docker compose run --rm tpch-seed                       # hive.tpch
docker compose run --rm pg-tpch-seed                    # postgresql.tpch_mixed
cargo run --release --bin arneb -- serve --config benchmarks/tpch/tpch-mixed.toml
python3 benchmarks/tpch/scripts/blast_radius_oracle.py --layout mixed --arneb-host-run
python3 benchmarks/tpch/scripts/pg_pushdown_evidence.py --queries q05,q11
```

`benchmarks/tpch/queries-mixed/` holds the 22 queries with catalog-qualified
names (`qualify_queries.py` regenerates them). The same SQL runs on the bundled
Trino. The `postgres` service logs every statement with its client's
`application_name`, and `pg_pushdown_evidence.py` uses that log to show what
PostgreSQL received for each query.

The connector's integration tests run against this database:

```bash
ARNEB_TEST_POSTGRES_URL=postgresql://arneb:arneb@127.0.0.1:5433/arneb \
  cargo test -p arneb-postgresql --test live
```

Use the `topn` test filter for expression ordering, range reads, snapshot
consistency, per-split candidates, nullable sort keys and disabled pushdown.
The execution planner test `partial_topn_pushdown_remaps_columns_and_merges_candidates`
checks the connector request and the global ordering of three partitions.
