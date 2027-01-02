# Install

Each release ships a prebuilt `arneb` binary for macOS and
Linux, on x86_64 and arm64. It is one file with no runtime dependencies: the
same binary runs `arneb sql`, `arneb mcp`, `arneb serve` and the rest.

| Platform | Target |
|---|---|
| macOS 11 or newer, Apple silicon | `aarch64-apple-darwin` |
| macOS 11 or newer, Intel | `x86_64-apple-darwin` |
| Linux arm64, glibc 2.28 or newer | `aarch64-unknown-linux-gnu` |
| Linux x86_64, glibc 2.28 or newer | `x86_64-unknown-linux-gnu` |

glibc 2.28 or newer means RHEL 8, Debian 11, Ubuntu 20.04 or later. On
arm64 the builds also need a kernel with 4 KiB pages, which is what most
distributions use; RHEL 8 on arm64 uses 64 KiB pages, so
[build from source](#from-source) there. On Alpine and other musl-based
systems, use the [container image](./kubernetes.md) or build from source.

## Install script

```bash
curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh | sh
```

The script picks the archive for your OS and CPU, checks it against the
release's `.sha256` file, and puts `arneb` in `~/.local/bin`. Options go
after `sh -s --`:

<!-- x-release-please-start-version -->
```bash
# A given release, into another directory
curl -fsSL https://github.com/formosa-ventures/arneb/releases/latest/download/install.sh \
  | sh -s -- --version v0.3.11 --dir /usr/local/bin
```
<!-- x-release-please-end -->

| Option | Variable | Default |
|---|---|---|
| `--version TAG` | `ARNEB_VERSION` | the latest release |
| `--dir DIR` | `ARNEB_INSTALL_DIR` | `~/.local/bin` |
| | `ARNEB_DOWNLOAD_URL` | `https://github.com/formosa-ventures/arneb/releases/download` (assets are read from `<url>/<tag>/<file>`) |

It needs `curl` or `wget`, `tar`, and `sha256sum`, `shasum` or `openssl`.
On Linux it checks the glibc version first, and it runs the downloaded
binary once before installing it, so a build that cannot run on your system
is reported and not installed.

A new release is published a few minutes before its binaries and
`install.sh` are attached (all at once, after every build has finished). In
that window `releases/latest/download/install.sh` returns 404, and a script
from an earlier release that looks up the latest one reports that its builds
may still be uploading. Wait a few minutes, or install an earlier release
with its own script,
`https://github.com/formosa-ventures/arneb/releases/download/<tag>/install.sh`,
and `--version <tag>`.

## Homebrew

```bash
brew install formosa-ventures/tap/arneb
```

`brew upgrade arneb` picks up new releases. The formula installs the same
release archives.

## Debian, Ubuntu, RHEL and Fedora packages

Each release also has a `.deb` and an `.rpm` for x86_64 and arm64, for a
machine that runs a server. They install the same binary as `/usr/bin/arneb`
and what a service needs around it: a system user `arneb`, the config file
`/etc/arneb/arneb.toml`, the data directory `/var/lib/arneb` and a systemd
unit. They need the same glibc as the archives above.

<!-- x-release-please-start-version -->
```bash
# Debian, Ubuntu
v=0.3.11 arch=$(dpkg --print-architecture)      # amd64 or arm64
curl -fsSLO "https://github.com/formosa-ventures/arneb/releases/download/v$v/arneb_$v-1_$arch.deb"
sudo apt install "./arneb_$v-1_$arch.deb"

# RHEL, AlmaLinux, Rocky Linux, Fedora
v=0.3.11 arch=$(uname -m)                       # x86_64 or aarch64
sudo dnf install "https://github.com/formosa-ventures/arneb/releases/download/v$v/arneb-$v-1.$arch.rpm"
```
<!-- x-release-please-end -->

Installing does not start anything. The config listens on `127.0.0.1`
without authentication: before other machines connect, go through the
comments in the file and the
[production checklist](./production-checklist.md). Then:

```bash
sudo arneb config check --config /etc/arneb/arneb.toml
sudo systemctl enable --now arneb
journalctl -u arneb -f
```

- **The service** runs `arneb serve --config /etc/arneb/arneb.toml` as the
  user `arneb`. Change how it is started with `sudo systemctl edit arneb`,
  not in the unit file, which upgrades replace. For a worker of a cluster
  (see [Distributed](./distributed.md)), put this there; the empty
  `ExecStart=` clears the packaged command first:

  ```ini
  [Service]
  ExecStart=
  ExecStart=/usr/bin/arneb worker --config /etc/arneb/arneb.toml
  ```
- **Files.** Only root and `arneb` can read the config, since it can hold
  password hashes and catalog credentials. The service has its own `/tmp`
  and `/var/tmp`, so it does not see files in the system's: keep data files
  somewhere else that `arneb` can read.
- **Spill files** go to that private `/var/tmp`, which is on disk, and are
  removed when the service stops.
- **Upgrades.** Install the newer package the same way. The config is kept,
  and a running server keeps running the old version until
  `sudo systemctl restart arneb`.
- **Removing** the package stops and disables the service. What is in
  `/var/lib/arneb` (users, API tokens, the audit log) stays, and so does a
  config you edited (`dnf` renames it to `arneb.toml.rpmsave`);
  `apt purge arneb` deletes the config.
- There is no apt or dnf repository yet and the packages are not signed, so
  `apt upgrade` and `dnf upgrade` do not find new releases. The release's
  `SHA256SUMS` lists their checksums.

## cargo binstall

[`cargo binstall`](https://github.com/cargo-bins/cargo-binstall) downloads
the release archive instead of compiling. The binary's crate is
`arneb-server`, which is not on crates.io, so point binstall at the
repository:

```bash
cargo binstall --git https://github.com/formosa-ventures/arneb arneb-server
```

## Manual download

Every [release](https://github.com/formosa-ventures/arneb/releases) has
`arneb-<tag>-<target>.tar.gz` for each target in the table above, a
`.sha256` file next to each, and `SHA256SUMS` for all of them:

<!-- x-release-please-start-version -->
```bash
tag=v0.3.11 target=aarch64-apple-darwin
curl -fsSLO "https://github.com/formosa-ventures/arneb/releases/download/$tag/arneb-$tag-$target.tar.gz"
curl -fsSLO "https://github.com/formosa-ventures/arneb/releases/download/$tag/arneb-$tag-$target.tar.gz.sha256"
shasum -a 256 -c "arneb-$tag-$target.tar.gz.sha256"   # or sha256sum -c on Linux
tar -xzf "arneb-$tag-$target.tar.gz"
./arneb-$tag-$target/arneb --version
```
<!-- x-release-please-end -->

## Check it works

```bash
arneb --version
arneb sql -c "SELECT 40 + 2 AS answer"
```

Next: [SQL from the command line](./sql-cli.md), [MCP Server](./mcp.md), or
[run a server](./quickstart.md#start-the-server).

## From source

With Rust 1.95.0 or later ([rustup](https://rustup.rs/)):

```bash
git clone https://github.com/formosa-ventures/arneb.git
cd arneb
cargo build --release      # target/release/arneb
```

The [Quickstart](./quickstart.md) covers building a given release from its
tag.

On Windows, `arneb sql` and `arneb mcp` work on local files since v0.3.8. There
is no prebuilt binary, so build from source; the result is
`target\release\arneb.exe`. Running a server or a worker there is not
supported.

## Container image

`ghcr.io/formosa-ventures/arneb` runs a server; see
[Kubernetes](./kubernetes.md) for the image and the Helm chart.

## Upgrading to v0.3.11

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

**v0.3.10 can lose rows that it wrote to an Iceberg table in a Hive Metastore**
([#815](https://github.com/formosa-ventures/arneb/pull/815)). Upgrade before you write to such a table again if all of this is true:

- the `hive` catalog has `writes_enabled = true` (it is off by default),
- the table was created in Trino with
  `extra_properties = MAP(ARRAY['engine.hive.lock-enabled'], ARRAY['false'])`, and
- Trino writes to the table at the same time as Arneb.

An `INSERT` of Arneb could then report success, and a commit of Trino that ran
at the same moment removed its rows from the table. In a test with constant
writes from both, 18 of 685 inserts were lost. Rows written by Trino were not.
If v0.3.10 wrote to such a table, compare it with its source and insert what is
missing. Iceberg REST catalogs are not affected.

**A database on disk with registered files cannot be opened by v0.3.10 or
earlier** ([#814](https://github.com/formosa-ventures/arneb/pull/814)):

- A Parquet or CSV file that is registered on a database opened for writing, or
  named to `arneb sql --db DIR`, is now a table of that database at the next
  open too. There is no switch for it.
- Such a database gets format version 3, which earlier releases refuse to open.
  A database without registered files keeps its version. Upgrade every program
  that opens the directory, or copy the directory first if you may have to go back.
- The name stays taken until `DROP TABLE`, which forgets the file and does not
  delete it.
- **v0.3.11 does not warn when another file gets the same name.** After
  `a/data.csv`, `arneb sql --db DIR b/data.csv` moves the table `data`, and any
  view over it, to the other file. Run `DROP TABLE data` first, or give the
  files different names. Later releases refuse the second file
  ([#817](https://github.com/formosa-ventures/arneb/pull/817)).

**Results that earlier releases got wrong without an error:**

- In an Iceberg v3 table, a column added with a default value was `NULL` in the
  rows written before. It has the default now ([#807](https://github.com/formosa-ventures/arneb/pull/807)).
- A Hudi table in a Hive Metastore was read as a plain Hive table, so old
  versions of rows could appear next to the current ones. A copy-on-write table
  is now read as of its last completed commit, and a merge-on-read table is an
  error ([#808](https://github.com/formosa-ventures/arneb/pull/808)).

**Other changes that a query or an operator can notice:**

- `WITH RECURSIVE` runs, with at most 10 steps as in Trino. A query that needs
  more is an error; `max_recursion_depth` sets the limit ([#797](https://github.com/formosa-ventures/arneb/pull/797)).
- ClickHouse catalogs sort `ORDER BY ... LIMIT` in ClickHouse, which takes work
  there. `topn_pushdown_enabled = false` turns it off ([#799](https://github.com/formosa-ventures/arneb/pull/799)).

## Upgrading to v0.3.10

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

The changelog lists a breaking change to structs, maps and arrays over the
PostgreSQL protocol. It came with v0.3.9 and is in the notes below; nothing
about it changes when you upgrade from there.

**String functions count bytes on `VARBINARY`** ([#767](https://github.com/formosa-ventures/arneb/pull/767)):

- `length`, `substring`, `reverse`, `lpad`, `rpad` and `||` work on the bytes of
  a `VARBINARY` value, as in Trino. `length(X'c3a9')` is 2; it was 1. The others
  return `VARBINARY` instead of `VARCHAR`.
- Some tools write text into Parquet files without marking it as text, and such
  a column is `VARBINARY`. Use `CAST(col AS VARCHAR)` there to count characters.
- The other string functions, such as `upper`, still read the value as text.
  Bytes that are not UTF-8 are an error there; the result was `NULL`.

**Results that earlier releases got wrong without an error:**

- A query parameter sent as text lost a quote where it had two in a row: `it''s`
  was stored and compared as `it's` ([#789](https://github.com/formosa-ventures/arneb/pull/789)). psycopg 3 and
  node-postgres send strings that way. Values that are already stored do not
  change; if your data can contain two single quotes in a row, write it again.
- NaNs could count as several values in `GROUP BY`, `DISTINCT`, set operations
  and `ORDER BY`. They are one value there now, above every number
  ([#787](https://github.com/formosa-ventures/arneb/pull/787)).
- `CREATE TABLE AS` over a PostgreSQL catalog table could report success for a
  table that then did not exist, and a failed `INSERT ... SELECT` could return
  rows. Both fail now ([#702](https://github.com/formosa-ventures/arneb/pull/702)).

**Other changes that a query or an operator can notice:**

- `SELECT *` on a Delta Lake table can return more columns: `array`, `map` and
  `struct` columns are listed now ([#766](https://github.com/formosa-ventures/arneb/pull/766)).
- The scan budget of the agent API (`max_scan_bytes`) counts the tables of
  scalar subqueries, and it applies to `DELETE`. A statement that passed before
  can be refused ([#763](https://github.com/formosa-ventures/arneb/pull/763)).
- Arneb removes the spill files of a process that was killed, but only files
  written by v0.3.10 or later. To free the space of older ones, delete
  `arneb-*.arrow` from the temporary directory while no Arneb process runs
  ([#783](https://github.com/formosa-ventures/arneb/pull/783)).

## Upgrading to v0.3.9

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

**Clauses that Arneb used to ignore are errors now** ([#724](https://github.com/formosa-ventures/arneb/pull/724)). These
statements ran before as if the clause were not there. They fail with SQLSTATE
`0A000`, or `42601` for a wrong number of arguments:

- In a query: `FOR UPDATE`, `QUALIFY`, `TABLESAMPLE`, `SELECT TOP`,
  `SELECT * EXCEPT (...)`, `LIMIT 5, 10`, `WITH RECURSIVE` over itself, and
  aggregates with a second argument, such as `max(x, 2)`.
- In a write: `INSERT ... ON CONFLICT`, `RETURNING`, `INSERT OVERWRITE` (it
  appended), and `DELETE` with `USING`, `ORDER BY` or `LIMIT` (it deleted every
  row that the `WHERE` matched).
- `EXPLAIN (FORMAT JSON)`.

`FETCH FIRST n ROWS ONLY` returned every row and is `LIMIT n` now.
`x IS TRUE` and `x IS FALSE` were `NULL` for a `NULL` and are `false` now.
`EXPLAIN (ANALYZE)` runs the statement now.

**Arrays, maps and structs:**

- `SELECT *` can return more columns: Hive and Iceberg tables list their
  `array`, `map` and `struct` columns, which were hidden before
  ([#751](https://github.com/formosa-ventures/arneb/pull/751), [#753](https://github.com/formosa-ventures/arneb/pull/753)).
- Over the PostgreSQL protocol, structs, maps and arrays of nested values have
  the type `json`. They were text in no defined format
  ([#741](https://github.com/formosa-ventures/arneb/pull/741)). Arrays of plain values stay PostgreSQL arrays.
- A map is refused as a key of `GROUP BY`, `DISTINCT`, `UNION`, `PARTITION BY`
  and `ORDER BY`, because equal maps could count as different
  ([#741](https://github.com/formosa-ventures/arneb/pull/741)).
- A string function over an array is an error. `ARRAY[1, 2] || ARRAY[3]` gave
  the text `[1, 2][3]` ([#757](https://github.com/formosa-ventures/arneb/pull/757)).

**Results that earlier releases got wrong without an error.** If you stored
some of these, compute them again:

- A window function with an array or a struct in `PARTITION BY` or `ORDER BY`
  could take different values for the same one ([#765](https://github.com/formosa-ventures/arneb/pull/765)).
- `VARBINARY` values read as text over the PostgreSQL protocol, as psycopg does
  by default, came without the `\x` in front, so the client took the hexadecimal
  digits for the bytes ([#768](https://github.com/formosa-ventures/arneb/pull/768)). A script that
  parses the bare digits has to change.
- A query parameter without a type, compared with a text column, could lose its
  leading zeros: `01` became `1` ([#700](https://github.com/formosa-ventures/arneb/pull/700)).
- `read_csv` over several files read codes such as `01234` as numbers when they
  were only in a later file ([#727](https://github.com/formosa-ventures/arneb/pull/727)). Such a column
  is `VARCHAR` now.

**Other changes that a query or a client can notice:**

- Connections to PostgreSQL and MySQL catalogs are encrypted when the server
  offers it, without checking its certificate. `ssl_mode` on the catalog sets
  another level ([#725](https://github.com/formosa-ventures/arneb/pull/725)).
- A `REAL` reaches Trino clients and `/api/v2` with its shortest digits: `1.1`,
  not `1.100000023841858` ([#731](https://github.com/formosa-ventures/arneb/pull/731)).
- A cluster runs equal parts of a query once and keeps their output until every
  reader has it. What does not fit in half of the query's memory limit goes to
  the worker's disk ([#735](https://github.com/formosa-ventures/arneb/pull/735)).

## Upgrading to v0.3.8

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

**`CREATE TABLE` refuses what it used to ignore** ([#713](https://github.com/formosa-ventures/arneb/pull/713)). These
statements ran before, but a part of them did nothing. They fail with
SQLSTATE `0A000` now:

- `PRIMARY KEY`, `UNIQUE`, `CHECK`, `REFERENCES` and `DEFAULT` on a column or a
  table. `NOT NULL` is still accepted.
- `CREATE TEMPORARY TABLE`, which made a permanent table.
- `WITH (...)`, `PARTITION BY`, `WITH NO DATA`, and a column list before
  `AS SELECT`. For a table without rows, add `LIMIT 0` to the query.

This stops SQLAlchemy's `metadata.create_all()` for a table with a primary key,
and dbt's incremental models, which use `CREATE TEMPORARY TABLE ... AS`. Take
these parts out of your scripts before you upgrade.

**Check data written by earlier releases.** These wrote a wrong value without
an error. Rows that are already stored stay as they are:

- **`INSERT` of a fraction into an integer column** cut it off: `1.7` was stored
  as `1`. It is rounded now, as `CAST` does, so `2` ([#696](https://github.com/formosa-ventures/arneb/pull/696)). A value that
  does not fit, such as `32767.5` for a `SMALLINT`, is an error. A timestamp
  put into a `VARCHAR` column has a space in the middle now, not a `T`.
- **Casts between array types** did the same with each element, also in
  `INSERT`, and `CHAR(n)[]` kept the whole string ([#715](https://github.com/formosa-ventures/arneb/pull/715)).
- **CSV columns with leading zeros**, such as the postal code `01234`, were
  read as numbers, so the zeros were lost ([#716](https://github.com/formosa-ventures/arneb/pull/716)).
- **`INSERT` into an Iceberg table** dropped the retention settings of its
  `main` branch (`min-snapshots-to-keep`, `max-snapshot-age-ms`,
  `max-ref-age-ms`), so a later snapshot expiry used the table's defaults
  ([#709](https://github.com/formosa-ventures/arneb/pull/709)). If you had set them, set them again.

**Other changes that a query or a client can notice:**

- A CSV column with leading zeros is `VARCHAR` now, also a month written `01`
  to `12`. `WHERE month = 1` is a type error: write `month = '01'` or
  `CAST(month AS INTEGER) = 1` ([#716](https://github.com/formosa-ventures/arneb/pull/716)).
- A function that needs a number or a date fails with `22P02` or `22007` for
  text that is none, where it returned `NULL`: `abs('4,5')`, `year('2024-13-45')`
  ([#697](https://github.com/formosa-ventures/arneb/pull/697)). `TRY(...)` gives the `NULL` back.
- `id = 'abc'` on a number column has SQLSTATE `22P02`, no longer `42P01`
  ([#697](https://github.com/formosa-ventures/arneb/pull/697)).
- An `INSERT` into an Iceberg table that loses to other writers fails with
  `40001`, and can be run again ([#709](https://github.com/formosa-ventures/arneb/pull/709)).
- An Iceberg table that Arneb cannot read, for example one with ORC files,
  fails when it is scanned, with `XX000` instead of `58030` ([#699](https://github.com/formosa-ventures/arneb/pull/699)).

## Upgrading to v0.3.7

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

**Check data written by earlier releases.** These queries returned wrong
values without an error. A file or table written from one (`COPY (query) TO`,
`CREATE TABLE AS`, an export by a client) holds the wrong values and has to be
written again.

- **Hive tables in Parquet whose files do not have exactly the table's
  columns in the table's order**, for example after a column was dropped, or
  when the table has a column of a type Arneb does not read. Columns were
  matched by position, so a query could return another column's values
  ([#627](https://github.com/formosa-ventures/arneb/pull/627)). They are matched by name now, as in Trino. A renamed column
  therefore reads as `NULL` from files written before the rename.
- **INT96 timestamps before 1677-09-21 or after 2262-04-11** in Parquet files,
  such as `9999-12-31` for "no end", were read as another date. Hive writes
  its timestamps as INT96, and so does Trino for Hive tables ([#650](https://github.com/formosa-ventures/arneb/pull/650)).
  Digits below a microsecond are cut now.
- **`CAST(x AS VARCHAR(n))`** kept the whole string, and a `CHAR 'ab'` literal
  only its first character ([#648](https://github.com/formosa-ventures/arneb/pull/648)).

Other queries that returned wrong rows and now return the right ones:

- Conditions, joins and groups over `-0.0` and `0.0`, which are one value now
  ([#654](https://github.com/formosa-ventures/arneb/pull/654)).
- Conditions and join keys that meet `NaN`: it is not equal to, less or
  greater than any value, itself included, so `x > 1` no longer keeps it
  ([#674](https://github.com/formosa-ventures/arneb/pull/674)). `GROUP BY`, `DISTINCT` and `ORDER BY` treat it as before.
- `GROUP BY` and `COUNT(DISTINCT ...)` with more than 4 GiB of keys in one hash
  table ([#676](https://github.com/formosa-ventures/arneb/pull/676)).
- `ORDER BY random()` when the sort spills, and window functions ordered or
  partitioned by `random()` ([#691](https://github.com/formosa-ventures/arneb/pull/691)).

**Some statements that ignored a part of the query are refused now:**

- `GROUP BY a WITH ROLLUP`, `WITH CUBE` and `WITH TOTALS`
  ([#658](https://github.com/formosa-ventures/arneb/pull/658)). Write `GROUP BY ROLLUP (a)`.
- `IGNORE NULLS` on a function other than `LAG`, `LEAD`, `FIRST_VALUE` and
  `LAST_VALUE` ([#657](https://github.com/formosa-ventures/arneb/pull/657)), and `array_agg` with more than one argument
  ([#663](https://github.com/formosa-ventures/arneb/pull/663)).

**Other changes that a query or a client can notice:**

- `CAST(12345 AS VARCHAR(3))` is an error, as the text of a number, date or
  boolean has to fit; `TRY_CAST` gives `NULL`. Without an alias, the name of
  such a column has the length in it ([#648](https://github.com/formosa-ventures/arneb/pull/648)).
- `GREATEST` and `LEAST` fail for a value that does not fit the common type,
  where they returned `NULL` ([#649](https://github.com/formosa-ventures/arneb/pull/649)).
- `TIMESTAMP '2026-01-01 00:00:00 UTC'`, a literal that names a zone or an
  offset, is a `TIMESTAMP WITH TIME ZONE` ([#647](https://github.com/formosa-ventures/arneb/pull/647)).
- A number in `ROLLUP (1, 2)` is a position in the `SELECT` list, and
  `GROUPING(...)` is an `INTEGER` ([#658](https://github.com/formosa-ventures/arneb/pull/658)). A `ROLLUP` has at most 256
  grouping sets ([#619](https://github.com/formosa-ventures/arneb/pull/619)).
- Over pgwire, parameters are checked more strictly: `1.5` for an integer is
  `22P02`, a missing or extra value `08P01`, and an unknown format code
  `22023` ([#577](https://github.com/formosa-ventures/arneb/pull/577), [#679](https://github.com/formosa-ventures/arneb/pull/679), [#683](https://github.com/formosa-ventures/arneb/pull/683)). See
  [Not supported yet](./clients.md#not-supported-yet).
- The slow-query log line starts with `protocol` and `query_id`. Check rules
  that parse it ([Observability](./observability.md)).

**Before you go back to v0.3.6:** revoke the
[read-only API tokens](./http-api.md#read-only-tokens), because v0.3.6 gives
them all of their user's rights. It also refuses to open a
[database on disk](./embedding.md#databases-on-disk) that has views.

## Upgrading to v0.3.6

On a cluster, upgrade every node together: workers must run the
coordinator's version ([Restarts and upgrades](./kubernetes.md#restarts-and-upgrades)).

**Check files written by earlier releases.** Until v0.3.6, a query that used
every column of a Parquet table, in another order than the file's and with no
`WHERE` of its own, returned the values under the wrong names, without an
error ([#604](https://github.com/formosa-ventures/arneb/pull/604)):

```sql
-- data.parquet has the columns a, b, c
SELECT c, a, b FROM 'data.parquet';   -- returned a, b, c under the names c, a, b
```

A query that leaves out a column, or keeps the file's order, was not affected.
What such a query wrote (a file from `COPY (query) TO`, or an export by a
client) holds the wrong values and has to be written again.

Other queries that returned wrong rows or values and now return the right ones:

- `IN` lists of 16 or more literals on a `REAL`, `DOUBLE`, `DECIMAL`,
  `TIMESTAMP` or `BOOLEAN` column, which matched nothing
  ([#606](https://github.com/formosa-ventures/arneb/pull/606)).
- `IN` and `EXISTS` subqueries whose keys have different types
  ([#597](https://github.com/formosa-ventures/arneb/pull/597)).
- Joins under subqueries combined with `OR`
  ([#595](https://github.com/formosa-ventures/arneb/pull/595)).
- Two expressions that look alike in one query, such as
  `sum(x.v), sum(y.v)` over a join or `sum((a + b) * c), sum(a + b * c)`: both
  could return the first one's value
  ([#596](https://github.com/formosa-ventures/arneb/pull/596)).
- Window calls whose `ORDER BY` mixes types, such as
  `rank() OVER (ORDER BY coalesce(b, 1.5))` with an integer `b`
  ([#607](https://github.com/formosa-ventures/arneb/pull/607)).
- Scalar subqueries that return no value inside a long `NOT IN` list, or an
  array on a cluster ([#609](https://github.com/formosa-ventures/arneb/pull/609)).

**Some ambiguous queries are refused now**, as in Trino
([#596](https://github.com/formosa-ventures/arneb/pull/596)): a selected column
that is not grouped although another table's column of that name is
(`SELECT y.v ... GROUP BY x.v`), and a bare name in `ORDER BY` that two
different output columns have (`SELECT y.v, x.v ... ORDER BY v`). Qualify the
name, or give the columns aliases.

**`MOD(a, b)` is now exactly `a % b`**
([#611](https://github.com/formosa-ventures/arneb/pull/611)). A zero divisor is
a `Division by zero` error for integers and decimals and `NaN` for `REAL` and
`DOUBLE`, where it was `NULL`; use `TRY(MOD(a, b))` to keep the `NULL`. The
result has the type of `a % b`, so `MOD(int_col, 3)` is `BIGINT`.
