# Reading Files

Arneb can query Parquet files directly, without registering a table first.
This is an extension to Trino SQL, modeled on DuckDB:

```sql
-- A table function over a path or glob
SELECT count(*) FROM read_parquet('data/events/*.parquet');

-- A quoted path in FROM; the format comes from the extension
SELECT * FROM 'data/events/2026-12-01.parquet' AS e WHERE e.user_id = 42;

-- Object stores work the same way
SELECT region, sum(amount)
FROM read_parquet('s3://analytics/sales/**/*.parquet')
GROUP BY region;
```

A file read behaves like a table: it can be filtered, joined, aggregated and
aliased. Parquet row-group pruning and predicate pushdown apply. In a cluster,
the coordinator lists the files once, and the workers split them between them.

## Paths and globs

A path is a local path or an `s3://`, `gs://` or `az://` URI. Object stores
use the [`[storage]` settings](/guide/configuration#object-store-configuration),
the same ones `[[tables]]` use. A relative local path is resolved against the
server's working directory.

| Wildcard | Matches |
|---|---|
| `*` | Any characters within one path segment |
| `?` | One character within a segment |
| `[abc]`, `[a-z]` | One of the listed characters, or one in a range |
| `[!abc]`, `[^a-z]` | One character not listed or not in the range |
| `**` | Any number of segments, including none |

Files are read in path order. A glob that matches no file is an error.

In a cluster, the coordinator lists the files and each worker opens the ones
it is given on its own. A local path must therefore name the same files at
the same path on every worker (a shared mount, for example); otherwise use an
object-store URI.

## Formats

| Form | Format |
|---|---|
| `read_parquet('path')` | Parquet |
| `FROM 'path'` | From the extension: `.parquet` / `.parq` is Parquet |

Every file a glob matches must have the same column names and types. The
columns are qualified with the alias, or without one, with the function name
(`read_parquet`) or the file name up to its first `.` (`events` for
`'data/events.parquet'`).

`read_csv` and `read_json` (newline-delimited JSON), CSV options such as
`header => true`, and combining files with different columns
(`union_by_name`) are planned (#368); until then they are rejected with an
error.

## Turning it on

A user who may read files can read any file the server process can,
including the files behind tables that [access rules](/guide/access-control)
hide from them. A server therefore keeps it off unless you turn it on:

```toml
[files]
enabled = true          # ARNEB_FILES_ENABLED
users   = ["etl", "ana"] # ARNEB_FILES_USERS (comma-separated)
```

`users` lists the users who may read files. Without it, every user may when
no access rules are configured, and nobody may when they are, so a server
with access rules needs the list. Other users get a permission error
(`42501`) naming `[files] users`.

Only the coordinator (or a standalone server) needs the settings. When
reading files is off, `read_parquet` and quoted paths fail with
`reading files directly is turned off on this server`.
