# SQL from the command line

`arneb sql` runs SQL on the embedded engine: no server, no configuration
file. Name data files and they become tables. Use it as a REPL, or run
statements from `-c`, `-f` or stdin in a script.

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
A path with `[` or `%` in its file name cannot be opened this way, since
those characters are read as a glob or URL escape.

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
- Statements run on this machine. Remote mode (`arneb sql --server ...`) is
  planned.
