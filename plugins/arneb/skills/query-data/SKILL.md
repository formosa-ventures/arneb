---
name: query-data
description: Query Parquet, CSV and newline-delimited JSON files with SQL through the arneb MCP tools. Use when asked to explore, summarize, join or check data in such files in the project.
---

# Querying data files with Arneb

The `arneb` MCP server runs an embedded SQL engine (`arneb mcp --read-only`)
in this session. It has no tables of its own: queries read files directly by
path. It is read-only, so `CREATE TABLE`, `INSERT`, `DELETE` and `DROP` fail.
It reads only files under the directory it was started in (the project);
anything else, S3/GCS/Azure included, fails with `Access Denied: Cannot read
...: files may be read directly only under ...`. Tell the user which file
was refused instead of looking for a way around it.

## Reading files

Name the file, or a glob, in `FROM`. Relative paths are taken from the
project directory; absolute ones must be inside it.

```sql
SELECT * FROM 'data/trips.parquet' LIMIT 5;
SELECT count(*) FROM 'data/events/2026-*.parquet';
SELECT * FROM read_csv('data/export.txt', header => false, delim => '|');
SELECT level, count(*) FROM read_json('logs/*.ndjson') GROUP BY level;
SELECT * FROM read_parquet('data/events/*.parquet', union_by_name => true);
```

- The extension picks the format: `.parquet`, `.csv` / `.tsv`, `.json` /
  `.ndjson` / `.jsonl`. Otherwise use `read_parquet`, `read_csv` or
  `read_json`.
- When files in a glob have different columns, add `union_by_name => true`.
  Without it, Parquet and CSV fail with an error naming both files, and JSON
  silently drops keys the first file doesn't have.
- When a CSV column needs another type than the inferred one, add
  `types => 'zip VARCHAR, price DECIMAL(10,2)'` to `read_csv`.
- `s3://`, `gs://` and `az://` URIs are refused by this plugin's server.
  If the user needs them, point them to the plugin README, which registers
  the server with `--allow-any-path` instead.
- Files can be joined to each other like tables.

## Running a query

1. `submit_query` with `sql`, `wait_ms` (for example `10000`) and
   `format: "csv"`. CSV and markdown pages take fewer tokens than the JSON
   default. A short query comes back `finished`, with a first page.
2. If the state is `queued` or `running`, call `get_query_status` with
   `wait_ms` until it ends.
3. Read more rows with `fetch_results`, passing `first_page.next_cursor` and
   then each `next_cursor` until it is null.
4. Call `cancel_query` when you are done with a statement, to free its rows.

A statement keeps at most `max_rows` rows (1000 by default). When
`truncated` is true, do not page through everything. Read
`truncated_summary`: NULLs, min and max per column over the first `rows`
rows produced. Unless its `complete` is true, that is not the whole result;
use an aggregate query (below) for the full range. Then narrow the query
with a filter, `GROUP BY` or `LIMIT`.

## Learning a file before querying it

- Look at a few rows and the column types with
  `SELECT * FROM '<path>' LIMIT 5`. The status's `columns` gives the types.
- Get counts, NULLs and ranges with one aggregate query instead of reading
  rows: `SELECT count(*), count(col), min(col), max(col), count(DISTINCT col)
  FROM '<path>'`.
- `explain_query` shows the plan without running it, which is useful before
  a large join.

## When a call fails

A failed statement is a status with state `failed` and an `error`. Its
`message` names the problem, and a tool error carries a `hint`. A misspelled
name often comes with `candidates`. Fix the SQL and submit again; nothing
needs to be cleaned up.

## Without the MCP tools

If the `arneb` tools are not available, the same engine runs from the shell:

```bash
arneb sql -c "SELECT count(*) FROM 'data/trips.parquet'" --format csv
```

If `arneb` is not installed, build it with
`cargo install --git https://github.com/formosa-ventures/arneb arneb-server --locked`
(this installs the `arneb` binary).
