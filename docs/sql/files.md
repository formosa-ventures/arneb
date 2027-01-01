# Reading Files

Arneb can query Parquet, CSV and newline-delimited JSON files directly,
without registering a table first.
This is an extension to Trino SQL, modeled on DuckDB:

```sql
-- A table function over a path or glob
SELECT count(*) FROM read_parquet('data/events/*.parquet');

-- A quoted path in FROM; the format comes from the extension
SELECT * FROM 'data/events/2026-12-01.parquet' AS e WHERE e.user_id = 42;

-- CSV, with its options named
SELECT city, sum(amount) FROM read_csv('sales/*.csv', delim => ';') GROUP BY city;

-- Newline-delimited JSON: one object per line
SELECT level, count(*) FROM read_json('logs/2026-12-*.ndjson') GROUP BY level;

-- Object stores work the same way
SELECT region, sum(amount)
FROM read_parquet('s3://analytics/sales/**/*.parquet')
GROUP BY region;
```

A file read behaves like a table: it can be filtered, joined, aggregated and
aliased. For Parquet, row-group pruning and predicate pushdown apply. In a cluster,
the coordinator lists the files once, and the workers split them between them.

## Paths and globs

A path is a local path or an `s3://`, `gs://` or `az://` URI. Object stores
use the [`[storage]` settings](/guide/configuration#object-store-configuration),
the same ones `[[tables]]` use. A relative local path is resolved against the
server's working directory, and `.` and `..` work as they do for the system. Other
characters stand for themselves: `%2F` in a path is those three characters.
On Windows, a path may be written `'C:\data\a.csv'`, `'C:/data/a.csv'` or
`'file:///C:/data/a.csv'`; a network share needs a drive letter, and a wildcard a
directory before it (`'C:\data\*.csv'`, not `'C:\*.csv'`).

| Wildcard | Matches |
|---|---|
| `*` | Any characters within one path segment |
| `?` | One character within a segment |
| `[abc]`, `[a-z]` | One of the listed characters, or one in a range |
| `[!abc]`, `[^a-z]` | One character not listed or not in the range |
| `**` | Any number of segments, including none |

Files are read in path order. A glob that matches no file is an error, and
`..` may come before a wildcard but not after one.

In a cluster, the coordinator lists the files and each worker opens the ones
it is given on its own. A local path must therefore name the same files at
the same path on every worker (a shared mount, for example); otherwise use an
object-store URI.

## Formats

| Form | Format |
|---|---|
| `read_parquet('path')` | Parquet |
| `read_csv('path', ...)` | CSV, with the options below |
| `read_json('path', ...)` | Newline-delimited JSON (one object per line) |
| `read_delta('path')` | A [Delta Lake](/connectors/delta) table, by its directory |
| `FROM 'path'` | From the extension: `.parquet` / `.parq` is Parquet, `.csv` / `.tsv` is CSV with the default options, `.json` / `.jsonl` / `.ndjson` is newline-delimited JSON |

The columns are qualified with the alias, or without one, with the function
name (`read_parquet`) or the file name up to its first `.` (`events` for
`'data/events.parquet'`).

Every Parquet file a glob matches must have the same column names and types.
A column of a type SQL does not have is read as one that holds its values
([Parquet column types](#parquet-column-types)).
CSV column names and types are inferred from the first file (a
[leading zero](#csv-options) also counts in the next ones), and the other
files are read with them; a value that does not fit its column fails the
query. Columns are matched by position, so with `header => true` every file's
header must name the same columns in the same order; a file that differs is
an error naming both files. Each CSV file is read as one stream, so a large
file takes little memory but is decoded on one core; split large CSV data
into several files to read it in parallel.

JSON columns are the keys of the first file's objects, up to `sample_size`
of them, with their types inferred from the values, in the order the keys
first appear (so a file `COPY` wrote reads back with the columns it was
written with). Files with no objects
(empty, or blank lines only) are skipped, so the sample comes from the first
file that has any. Every file is read by key, so the key order may differ
between files and a missing key is `NULL`. A key the sample did not see is
not read, silently: when later files add keys, use `union_by_name => true`
(below), which samples every file. Like CSV, each file is one stream.

### Delta Lake tables

`read_delta('s3://lake/events')` reads the latest version of the
[Delta Lake](/connectors/delta) table in that directory, the one with
`_delta_log` in it. The path has no wildcards and there are no options. Reading
the same directory with `read_parquet` gives wrong results: it also has the
files that the table's log has removed.

It works on a server only. In a cluster, workers get the path and the version
from the plan, and read the log and the files on their own.

### Files with different columns

By default, every Parquet file a glob matches must have the same columns,
and every CSV file the same header. `union_by_name => true` reads files
whose columns differ, matching them by name:

```sql
SELECT id, name, score
FROM read_parquet('events/*.parquet', union_by_name => true);
```

- The columns are the first file's, then each column a later file adds, in
  the order it first appears.
- A column a file lacks reads as `NULL` for that file's rows.
- A column with different numeric types in two files takes the wider type:
  integers widen to the widest integer, and integers with floats become
  `DOUBLE`. Any other type difference is an error naming both files (for
  JSON, the column is `VARCHAR` instead).
- A column with no values in one file (an empty CSV column) takes the other
  files' type.
- Parquet and CSV column names match ignoring case, as SQL resolves them:
  `ID` in one file and `id` in another are one column, named as the first
  file spells it. A file with two names that differ only in case is an
  error. JSON keys match exactly, as they are read: `ID` and `id` are two
  columns, and naming either in SQL is ambiguous.
- For CSV, it needs `header => true`, and the types of every file are
  inferred (from each file's first 8 MiB), so planning reads the start of
  every file.
- Filters are pushed into a Parquet file only for columns whose type in that
  file is the table's type.

- For JSON, the keys and types of every file's sample are merged, so
  planning reads the start of every file. Files are always read by key, so
  only the columns change.

### Parquet column types

Files written by pandas, pyarrow and other Arrow-based tools can hold types
that SQL has no counterpart of. They are read as:

| Type in the file | SQL type |
|---|---|
| `uint8`, `uint16`, `uint32` | `SMALLINT`, `INTEGER`, `BIGINT` |
| `uint64` | `DECIMAL(20,0)` |
| `float16` | `REAL` |
| `large_string`, `string_view` | `VARCHAR` |
| `large_binary`, `binary_view`, `fixed_size_binary` | `VARBINARY` |
| `dictionary` (a pandas `category`) | the type of its values |
| `decimal32`, `decimal64`, `decimal256` up to 38 digits | `DECIMAL` |
| `date64` | `DATE` |
| `large_list`, `fixed_size_list` | `ARRAY` |

A filter on a column that is converted after it is read (`uint8` to `uint64`,
`float16`, `fixed_size_binary`, `date64`) does not skip row groups.

A column of another type, such as `time64`, `duration` or `decimal256` with
more than 38 digits, cannot be read. It is listed as `VARCHAR`, and a query
that uses it, `SELECT *` included, fails with an error that names the column
and its type. Queries on the file's other columns work.

### CSV options

| Option | Default | Meaning |
|---|---|---|
| `header` | `true` | The first line names the columns. Without one, they are `column_1`, `column_2`, ... |
| `delim` (or `sep`) | `,` | The field separator; `'\t'` is a tab |
| `quote` | `"` | The quote character |
| `escape` | none | The escape character inside quotes; without one, a quote is escaped by doubling it |
| `sample_size` | `20480` | Rows of the first file the column types are inferred from |
| `types` | none | The types of some columns, instead of the inferred ones: `'zip VARCHAR, price DECIMAL(10,2)'` |
| `union_by_name` | `false` | Match files' columns by header name ([Files with different columns](#files-with-different-columns)) |

```sql
SELECT column_1, column_2
FROM read_csv('exports/*.txt', header => false, delim => '|')
```

Inference picks `BIGINT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP` or
`VARCHAR` for each column. An empty field is `NULL`.

A column where a number starts with a zero followed by another digit, such as
the postal code `01234`, is `VARCHAR`, so the zeros are kept (`0`, `0.5` and
`-0.25` are numbers). With `union_by_name => true`, one file with such a value
makes the column `VARCHAR` in all of them. Without it, the first 10
files count, each up to `sample_size` rows (and, after the first file, the
first 1 MiB). A leading zero that first appears after that is lost, so give
the column's type with `types` if the samples may miss it.

`types` is a list of column names and SQL types, separated by commas. The
columns it does not name keep their inferred types:

```sql
SELECT zip, sum("Unit Price")
FROM read_csv('sales/*.csv', types => 'zip VARCHAR, "Unit Price" DECIMAL(10,2)')
GROUP BY zip
```

- Names match ignoring case, and a name with a space or another special
  character goes in double quotes. Without a header, the names are
  `column_1`, `column_2`, ... A name that no file has is an error.
- The types are `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`,
  `DOUBLE`, `DECIMAL(p,s)`, `VARCHAR` (without a length), `DATE`, `TIMESTAMP`
  and `TIMESTAMP WITH TIME ZONE`.
- A value that does not fit its type fails the query. `BOOLEAN` takes only
  `true` and `false`, in any case; for `t`, `1` or `yes`, read the column as
  `VARCHAR` and use `CAST`. A decimal with more
  digits after the point than the type has is rounded.

### JSON options

| Option | Default | Meaning |
|---|---|---|
| `sample_size` | `20480` | Objects of the first file the keys and types are inferred from |

A number is `BIGINT`, or `DOUBLE` once any sampled value has a fraction; `true`
/ `false` is `BOOLEAN`; a string is `VARCHAR`; an array is an `ARRAY` and a
nested object a `ROW`. A key that is only ever `null` in the sample is
`VARCHAR`. A key whose values mix types (a number in one object, a string in
another) is `VARCHAR`, and every value reads as text: `1` as `'1'`, `true`
as `'true'`.

A value that does not fit its column (an object where the sample saw
numbers) fails the query with SQLSTATE `22P02`, naming the file.

## Writing files

`COPY` writes a query's rows to one file, local or in an object store:

```sql
COPY (SELECT * FROM orders WHERE day = DATE '2026-12-01') TO 'out/orders.parquet';
COPY (SELECT city, sum(amount) FROM sales GROUP BY city) TO 's3://reports/by-city.csv';
COPY orders (id, total) TO 'out/orders.tsv';
COPY (SELECT * FROM events) TO 'out/events.data' (FORMAT json);
```

| Option | Default | Meaning |
|---|---|---|
| `FORMAT` | from the extension | `parquet`, `csv` or `json` (newline-delimited) |
| `HEADER [boolean]` | `true` | CSV only: write the column names first |
| `DELIMITER 'c'` | `,` (a tab for `.tsv`) | CSV only: the field separator |

The format comes from the extension when `FORMAT` is left out: `.parquet`
/ `.parq`, `.csv` / `.tsv`, and `.json` / `.jsonl` / `.ndjson`. Over pgwire
the result is PostgreSQL's `COPY n` tag, with the rows written. Parquet
files are Snappy-compressed. In JSON, a `NULL` value is written as `null`.

Rows are written as the query produces them, to a temporary file, so a
large result takes little memory. The destination is replaced only once the
whole result is written: a query that fails leaves it as it was. A replaced
file keeps its permissions; a new one gets the usual mode for a new file
(`0666` less the server's umask). A local file's directory must exist. The
path names one file, so it may not have wildcards. CSV holds no
arrays or rows: a query with such a column fails before it runs.

A path or option COPY cannot use fails with SQLSTATE `22023`; a write that
fails part-way (a full disk, an object store refusing the upload) with
`58030`.

`COPY ... FROM`, `COPY ... TO STDOUT` and the other PostgreSQL options are
not supported; load a file with `INSERT INTO t SELECT * FROM
read_parquet('path')`.

## Turning it on

A user who may read files can read any file the server process can,
including the files behind tables that [access rules](/guide/access-control)
hide from them. A server therefore keeps it off unless you turn it on:

```toml
[files]
enabled = true          # ARNEB_FILES_ENABLED
writes  = false         # ARNEB_FILES_WRITES: also allow COPY ... TO
users   = ["etl", "ana"] # ARNEB_FILES_USERS (comma-separated)
```

Writing files is more dangerous still: a user who may write can overwrite
any file the server process can, its configuration and rules files
included. `writes = true` turns `COPY ... TO` on for the same users, and it
needs `enabled` and a `users` list (the server will not start with `writes =
true` and no `users`); without it, `COPY` fails with `writing files is turned off
on this server`.

`users` lists the users who may read files. Without it, every user may when
no access rules are configured, and nobody may when they are, so a server
with access rules needs the list. Other users get a permission error
(`42501`) naming `[files] users`.

Only the coordinator (or a standalone server) needs the settings. Embedded
mode (the `arneb` crate and `arneb sql`) runs in your own process, so
reading and writing files are always on there (a read-only connection
refuses `COPY ... TO`, and `arneb mcp` limits both to the paths it was
given). When
reading files is off, `read_parquet` and quoted paths fail with
`reading files directly is turned off on this server`.
