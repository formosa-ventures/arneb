# SQL from the command line

`arneb sql` runs SQL on the embedded engine: no server, no configuration
file. Name data files and they become tables. Use it as a REPL, or run
statements from `-c`, `-f` or stdin in a script. With `--server` or
`--profile`, the same REPL runs statements on a server instead (see
[Remote mode](#remote-mode)).

```text
$ arneb sql data/trips.parquet data/zones.csv
arneb 0.3.0 (embedded, in memory). Enter .help for help.
Tables: trips, zones
arneb> SELECT z.borough, count(*) AS trips
FROM trips t JOIN zones z ON t.zone = z.id
GROUP BY 1 ORDER BY 2 DESC;
```

## Opening files

Each file named on the command line becomes a table named after the file:
`data/trips.parquet` is `trips`, and `Sales-2024.csv` is `sales_2024`.
Two files that would get the same name (`a/sales.csv` and `b/sales.csv`) are
an error (exit status 2): open one, and query the other with `read_csv(...)`.
A JSON file with `*`, `?` or `[` in its path cannot be opened this way,
since those characters are read as a glob.

| Extension | Read as |
|---|---|
| `.parquet`, `.parq` | Parquet, read when queried (row-group pruning and pushdown) |
| `.csv` | CSV with a header line; types inferred from the first 8 MiB |
| `.json`, `.ndjson`, `.jsonl` | Newline-delimited JSON, loaded into memory |

Parquet and CSV tables are read-only. `INSERT`, `DELETE` and `DROP TABLE` on
one fail with `table t is a read-only file table (t.csv)` (SQLSTATE `25006`
over pgwire), and `CREATE TABLE` with its name fails as already existing.
Write to a new table instead: `CREATE TABLE t2 AS SELECT * FROM t`. A JSON
file is copied into an in-memory table, so writes to it change that copy,
never the file.

Paths are local, or `s3://` URIs with credentials from the standard AWS
environment variables. Queries can also read files without opening them first:
`read_parquet('x/*.parquet')`, `read_csv(...)`, `read_json(...)` and
`FROM 'path'` all work (see [Reading files](/sql/files)).

## A database on disk

`--db DIR` opens a database in the directory `DIR`, creating it when nothing
is there. Tables made with `CREATE TABLE` and `CREATE TABLE ... AS SELECT`,
and what `INSERT`, `DELETE` and `DROP TABLE` do to them, are kept there and
are there again the next time:

```text
$ arneb sql --db analytics.arneb -c "CREATE TABLE trips AS SELECT * FROM 'data/trips/*.parquet'"
$ arneb sql --db analytics.arneb -c "SELECT count(*) FROM trips"
```

Parquet and CSV files named on the command line stay registered in the
database: the next run has them as tables without naming them again. Without
`--db`, tables live in memory and are gone when `arneb sql` exits.

A database is a directory of Parquet files, one directory per table under
`data/`, plus `manifest.json`, which lists each table's columns and files.
It is not a format of its own: any Parquet reader can read the files the
manifest lists.

- **Each statement is on disk when it returns.** A write adds a new Parquet
  file, then replaces the manifest with a rename. A crash, a `kill -9` or a
  full disk leaves the database as it was before the statement or after
  it: never a table without its rows, nor half of an `INSERT`.
- **One writer.** One `arneb sql --db` (or other connection) may have a
  database open at a time; another fails at once with `database ... is
  locked`. Embedded programs can open it read-only alongside each other
  (`OpenOptions::with_read_only` in Rust, `read_only=True` in Python), and
  so does [`arneb mcp --db`](/guide/mcp#local-an-engine-over-your-files),
  but not while it is open for writing.
- **Space.** Files that a `DELETE`, a `DROP TABLE` or a merge replaced, or
  that a failed statement wrote, are deleted when the database is next
  opened or closed. `DELETE` rewrites the rows it keeps as a new file, and
  many small `INSERT`s are merged into one file as they come.
- **Registered files stay where they are.** The database keeps their
  absolute paths, not their rows, so a query reads the file as it is then. A
  file that is gone fails only the queries that read it. `DROP TABLE` on
  such a table forgets the file and does not delete it. Opening another file
  that would be a table of the same name (`b/data.csv` after `a/data.csv`)
  is refused until then.
- **Not kept.** Settings, and tables of JSON files (`.json`, `.ndjson`,
  `.jsonl`), which are loaded into memory. To keep a JSON file as a table,
  use `CREATE TABLE ... AS SELECT * FROM read_json('...')`.

## Running statements

| How | Runs |
|---|---|
| `arneb sql` (in a terminal) | The REPL |
| `arneb sql -c "SQL"` | The statements in `SQL`, then exits; `-c` may repeat |
| `arneb sql -f script.sql` | The statements in the file, then exits; `-f` may repeat and runs before `-c` |
| `... \| arneb sql` | The statements on stdin, then exits |

A statement ends with `;`. In a script, the last one may leave it out. A
statement or meta command that fails stops the run, and `arneb sql` exits
with status 1. A command line that cannot run (such as `--format parquet`
with no `-o`) exits with 2. When whatever reads the output stops early,
as `head` does, the run stops quietly with status 0. In the REPL, an error
is printed and the REPL carries on.

In the REPL a statement can span lines: input is read until a `;`. History
is kept in `~/.arneb_history`. Ctrl-C cancels a running statement, or
clears the line being typed. Ctrl-D or `.quit` exits. In a script, `.quit`
ends the whole run, including any `-c` or `-f` after it, with status 0.

## Output

`--format` picks how results are written, and `.mode` changes it in a
session:

| Format | Output |
|---|---|
| `table` (default) | An aligned table and a row count; NULL is shown as `NULL` |
| `csv`, `tsv` | A header line, then one line per row; NULL is an empty field |
| `json` | One JSON array of objects per result |
| `ndjson` | One JSON object per row |
| `markdown` | A GitHub-flavored markdown table |
| `parquet` | A Parquet file; needs `-o` or `\o` |

`-o PATH` (or `\o PATH` in a session) writes results to a file instead of
stdout. Text results, and the text of `.schema`, `.mode` and `.help`, are
appended to it in turn. A Parquet result replaces
the file. `\o` with no file goes back to stdout.

```text
arneb sql events.ndjson --format parquet -o events.parquet -c "SELECT * FROM events"
arneb sql orders.csv --format csv -c "SELECT status, count(*) FROM orders GROUP BY 1" > counts.csv
```

## Meta commands

A meta command starts a line, where a statement would start.

| Command | Does |
|---|---|
| `.tables`, `\dt` | List the tables |
| `\d [TABLE]` | List the tables, or describe `TABLE`'s columns |
| `.schema [TABLE]` | Print `CREATE TABLE` statements for every table, or `TABLE` |
| `.mode [FORMAT]` | Show or set the output format |
| `\o [FILE]`, `.output [FILE]` | Write results to `FILE`, or back to stdout |
| `\timing [on\|off]`, `.timer` | Show or toggle each statement's run time (on stderr) |
| `.help`, `\?` | List the commands |
| `.quit`, `.exit`, `\q` | Exit |

`--timing` turns timing on from the start. Rows are written as they are
produced, so the time runs until the last row is written: with output
piped to a pager, it includes the time spent reading.

## Limits

- Tables live in memory for the session. `CREATE TABLE`, CTAS, `INSERT`,
  `DELETE` and `DROP TABLE` work on in-memory tables, which are gone when
  `arneb sql` exits. Opened files are read-only; write a result to a file
  with `COPY (SELECT ...) TO 'out.parquet'` ([Writing
  files](/sql/files#writing-files)).
- Results are written as the engine produces them, in every format but
  `table`, so a large `SELECT *` to `csv`, `json`, `ndjson`, `markdown` or
  `parquet` never sits in memory whole. `table` needs every row to size its
  columns, so it holds the result first. `--memory-limit SIZE` (`4GB`,
  `512MiB`, or bytes) caps what statements use, so joins, aggregations and
  sorts spill to disk. A statement that fails part-way has already written
  the rows before the failure.
- In local mode, statements run on this machine. See
  [Remote mode](#remote-mode) for its own limits.

## Remote mode

`arneb sql --server URL` runs statements on a server, through its
[HTTP API](/guide/http-api) on the Web port (pgwire port + 1000, for
example `6432`). It is the same REPL, with the same meta commands, output
formats, `-c` / `-f` / stdin and exit codes. Nothing needs to be enabled on
the server.

```text
$ arneb sql --server https://db.example.com:6432 --user alice --catalog datalake --schema tpch
Password for alice at https://db.example.com:6432:
arneb 0.3.4 (remote: https://db.example.com:6432 as alice (basic)). Enter .help for help.
Using datalake.tpch.
arneb> SELECT l_returnflag, count(*) FROM lineitem GROUP BY 1;
```

Each statement is submitted to `POST /api/v2/statements`, polled until it
ends, and its rows fetched page by page; it is then released on the server.
**Ctrl-C** cancels it on the server (`DELETE /api/v2/statements/{id}`) and
the REPL carries on. The statement's id is only known once the submit
returns, so a Ctrl-C during that one round trip sends no cancel: if the
submit had reached the server, the statement runs on until the server's idle
timeout (`ARNEB_AGENT_IDLE_TIMEOUT_SECS`) reaps it. Polls wait up to a
second each, or the server's `max_wait_ms` when that is lower. Rows arrive as JSON with the columns' SQL types and are
turned back into the same Arrow types, so a result prints exactly as it
would in local mode. A value of a type `arneb sql` cannot rebuild (an
interval, say), or a nested value the server cut short, is shown as text.
A failed statement prints the server's message, as local mode prints its
own.

### Signing in

Credentials, the first one found:

| Source | Sent as |
|---|---|
| `--token-file PATH` | `Authorization: Bearer` with the API token in the file |
| `--user USER` | HTTP Basic; the password comes from `ARNEB_PASSWORD`, or is asked for without echo |
| `ARNEB_TOKEN` | `Authorization: Bearer` |
| the profile's `token`, then its `user` | as above |

With none of them, no credentials are sent, which works against a server
with `[auth] type = "none"`. Use `https://` beyond your own machine: the
Web port serves plain HTTP, so put TLS in front of it (`arneb sql` and
`arneb login` warn, before asking for a password, when credentials would go
over plain HTTP to another host). A server URL with a user name or password
in it (`https://alice:pw@host`) is refused, so the password is not echoed
in banners and errors or kept in a profile. `--ca-cert PATH`
trusts the CA certificates in a PEM file, besides the system's roots, for a
certificate from a private CA.

### `arneb login` and profiles

`arneb login` signs in with a user and password, has the server issue an
[API token](/guide/http-api#api-tokens) (`POST /api/v2/tokens`), and saves
it in a profile:

```bash
arneb login --server https://db.example.com:6432 --user alice     # asks for the password
echo "$PASSWORD" | arneb login --server https://db.example.com:6432 --user alice --password-stdin
arneb sql --profile default                     # signs in with the saved token
arneb sql --server https://db.example.com:6432  # so does the profile for this server
```

Profiles live in `~/.config/arneb/config.toml` (`$XDG_CONFIG_HOME/arneb/config.toml`
when that is set). On Windows, `~` is `%USERPROFILE%`, as in
`C:\Users\alice\.config\arneb\config.toml`. `arneb login` writes the profile named by `--profile`
(or `ARNEB_PROFILE`; `default` otherwise), creates the file with mode 0600
(its directory 0700), and never prints the token. On Windows it sets no
permissions: the file has those of the folder it is in, below
`%USERPROFILE%` unless `XDG_CONFIG_HOME` points elsewhere. Logging in again replaces
the profile's token and revokes the old one on the server that issued it,
signing in with that token itself, also when the new login is to another
server or as another user. When that fails (the old server cannot be
reached, say), `arneb login` warns that the old token is still valid and
names its id, so it can be revoked there by hand. `--token-name` names the token
(`arneb-cli` by default), `--expires-in-days N` gives it an expiry and
`--read-only` makes it a [read-only token](/guide/http-api#read-only-tokens),
which cannot write or manage anything. The server says when it keeps tokens
in memory only, so they are lost when it restarts. `arneb sql` warns when the
file can be read by other users.

A profile may also be written by hand:

```toml
[profiles.prod]
server = "https://db.example.com:6432"   # the Web port
user = "alice"                           # for Basic, or the next arneb login
token = "arneb_…"                        # written by arneb login
ca_cert = "/etc/arneb/ca.pem"            # like --ca-cert
catalog = "datalake"                     # like --catalog
schema = "tpch"                          # like --schema
max_rows = 10000                         # like --max-rows
```

`--profile NAME` (or `ARNEB_PROFILE`) picks one; `--server` and the other
flags override its fields. With only `--server`, the first profile for that
server is used. A profile's settings belong to its server: with `--server`
naming another one, none of them apply (its token and user are not sent, its
`ca_cert` is not trusted, and its catalog, schema and `max_rows` are not
used).

### Remote options

| Option | Does |
|---|---|
| `--server URL` | The server's Web port, e.g. `https://db.example.com:6432` |
| `--profile NAME` | Use this profile (also `ARNEB_PROFILE`) |
| `--user USER` | Sign in with Basic as `USER` |
| `--token-file PATH` | Read the API token from a file |
| `--ca-cert PATH` | Trust the CA certificates in this PEM file |
| `--catalog NAME`, `--schema NAME` | The default catalog and schema for unqualified names |
| `--max-rows N` | Rows a statement keeps (the server's `default_max_rows`, 1000, when unset) |

Data file arguments and `--memory-limit` are for local mode, and the remote
options need `--server` or `--profile`: either mistake exits with status 2,
as does a server that cannot be reached or refuses the credentials.

### What differs on a server

- Each statement runs in its own session on the server, so session
  statements (`SET SESSION`, `PREPARE`, ...) fail. `USE catalog.schema` (or
  `USE schema`) is handled by `arneb sql` itself: it checks the schema
  exists and makes it the default for the statements after it.
- `.tables` lists the tables of the default schema, and `\d` / `.schema`
  take `table`, `schema.table` or `catalog.schema.table`. Types are the
  server's SQL types.
- The server keeps at most `max_rows` rows of a result (`--max-rows`, up to
  its configured ceiling, 10000 by default), and limits the bytes it keeps
  and the length of a value (see
  [Limits and truncation](/guide/http-api#limits-and-truncation)). When the
  server keeps only part of a result's rows, a script (`-c`, `-f` or stdin)
  fails with exit status 1 and writes none of them, so a short CSV or
  Parquet file never looks like a success; the REPL prints the rows it got
  and a warning. A value cut to the server's `max_cell_bytes` is a warning
  in both. Add a `LIMIT`, a filter or an aggregate for large results, or
  raise `--max-rows`.
- DDL and DML are not supported over the HTTP API yet: they fail with the
  server's error.
- A result is held in memory until its last page arrives, then written.
- A statement in a long computation that does not yield (a large cross
  join) may finish its current step before the server acts on the cancel;
  `arneb sql` waits up to 5 seconds for the server to confirm, then warns
  that it may still be running.
