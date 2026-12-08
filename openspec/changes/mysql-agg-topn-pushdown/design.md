## Context

The execution planner already asks a data source to take over two shapes
(`crates/execution/src/planner.rs`):

- `DataSource::pushdown_aggregate(AggregatePushdown)` for an `Aggregate` (or,
  distributed, a `PartialAggregate`) directly over a table scan with only
  filters and column projections between them. The source returns a source of
  aggregate rows or `None`.
- `DataSource::pushdown_topn(TopNPushdown)` for `Limit(Sort(scan))`, offered
  only when the scan carries the `TOPN_KEY` property (and, for non-integer
  sort keys, lists them in `TOPN_ORDERED_COLUMNS`).

The PostgreSQL connector implements both in `crates/postgresql`
(`aggregate.rs`, `source/topn.rs`). The framework contributes only
`build_aggregate_select` and `build_select`. Nothing above the pushed
operation checks its result: unlike a pushed filter, which `FilterExec`
re-evaluates, a pushed aggregate or TopN must be **exactly** right.

## Goals / Non-Goals

**Goals**
- Push every aggregate and TopN shape PostgreSQL pushes, where MySQL can
  compute it exactly, with the same switches.
- Identical results with the switches on and off, on exact and inexact
  collations; the mixed-mysql TPC-H gate stays 22/22.

**Non-Goals**
- Changes to `crates/rdbms`, the planner or PostgreSQL.
- `COUNT(DISTINCT)` and other `DISTINCT` aggregates (PostgreSQL does not push
  them either).
- PostgreSQL's ordered-range TopN read under one `REPEATABLE READ`
  transaction (D7).

## Decisions

### D1. No framework change

The aggregate statement is `build_aggregate_select` with `MysqlDialect`. The
TopN statement is `build_select` (projection, filters, split range, no limit)
followed by an `ORDER BY … LIMIT n` tail built in the connector. Both run
through the same binary-protocol reader and decoder as scans. `crates/rdbms`
is untouched, so the concurrent join-pushdown work in
`crates/rdbms/src/select.rs` does not conflict.

One naming wart: the planner's scan properties are called
`postgresql.topn_primary_key` and `postgresql.topn_ordered_columns`
(`arneb_planner::topn`). They are database-neutral in meaning, and the MySQL
catalog writes them as they are; renaming them would touch the planner and
PostgreSQL for no behavior change.

### D2. Both switches default to `true`

Same defaults as PostgreSQL, for the same reason: a pushed operation is
chosen from a whitelist of shapes whose MySQL result is exactly Arneb's, and
everything else stays in Arneb, so the switches are not a correctness valve.
They exist for operators who want aggregation and sorting load off a
production MySQL. The live tests run every whitelisted shape with the switches
on and off and require identical results, and the TPC-H gate is 22/22 with
them on.

### D3. Which columns take part

`exact_order(column)` is true for:

| MySQL | Why it is exact |
|---|---|
| `tinyint` … `bigint`, signed or unsigned | numeric order and equality |
| `decimal(p,s)` | exact numeric |
| `date`, `datetime` | calendar order |
| `timestamp` | stored as UTC and read in UTC (connector D6) |
| `varchar` / `*text` with a `*_bin` or `binary` collation and `NO PAD` | compares UTF-8 bytes, i.e. code points, which is Arneb's (and Trino's) string order |

and false for everything else: other collations (`'a'` = `'A'` = `'a '`
under `utf8mb4_0900_ai_ci`, `'a'` = `'a '` under `PAD SPACE`), `char(n)`,
`float` / `double`, `bit`, `enum` (orders by index), `set`, `json`, binary
strings, and unsupported types. `MIN` / `MAX` arguments must satisfy it
(`exact_compare`). `GROUP BY` and `ORDER BY` keys must satisfy it and, for a
string, fit in MySQL's sort key (`exact_order`): MySQL sorts (and groups by
sorting) on a key holding the first `max_sort_length` bytes of a string, 1024
by default. On MySQL 8.0.19 a sort-based `GROUP BY` (`SQL_BIG_RESULT`) over a
`utf8mb4_0900_bin` `varchar(3000)`, `text` or `longtext` column put values
that differ only after byte 1024 in one group, as did `varchar(256)` with
`max_sort_length = 100`; MySQL 8.4.13 kept them apart in every case tried,
but no release note says when that changed. So the catalog reads
`@@max_sort_length` when it connects and tags a string column `sortkey` when
its `CHARACTER_OCTET_LENGTH` is at most that: `varchar(n)` up to 1024 bytes
and `tinytext` (255 bytes) take part; longer `varchar`, `text`, `mediumtext`
and `longtext` group and sort in Arneb. `MIN` / `MAX` compare whole values
(they were exact on both versions, even with `max_sort_length = 4`), so they
keep every exact-collation string. The catalog lists the non-integer
columns that satisfy it in `TOPN_ORDERED_COLUMNS` (`tinyint`, which maps to
TINYINT, is one: the planner's "integer" check only covers SMALLINT…BIGINT).

### D4. Filters under a pushed operation

Every filter below the aggregate or TopN must translate, with `MysqlDialect`,
to a complete translation. PostgreSQL uses a narrower dialect here
(integer, boolean, date and timestamp columns only). MySQL's scan dialect
already pushes only conjuncts it evaluates
exactly (connector D3: text only under exact collations, no backslashes, no
floats, no `enum`/`set`/`json`/`bit`/`timestamp`), and runtime dynamic
filters are not part of these requests. So the same dialect is used, and
`WHERE s_bin = 'b'` or `LIKE 'forest%'` on an exact-collation column can sit
under a pushed aggregate (TPC-H q20 does).

### D5. Aggregate result types

| Arneb | Pushed as | Read as |
|---|---|---|
| `COUNT(*)`, `COUNT(col)` → BIGINT | `COUNT(*)`, `COUNT(col)` | BIGINT. `COUNT(col)` of an unsupported column is refused: Arneb would fail reading it. |
| `SUM(i)` → BIGINT, `i` of `tinyint`/`smallint`/`mediumint`/`int` (incl. unsigned narrower than `int unsigned`) | `SUM(col)` | MySQL returns `DECIMAL(…,0)`; the decoder reads its digits as BIGINT and fails on overflow, as Arneb's `SUM` does (#347). |
| `SUM(decimal(p,s))` → DECIMAL(38,s), p < 38 | `SUM(col)` | MySQL's exact decimal at scale `s`. |
| `AVG(i)` → DOUBLE, same integers, complete only | `AVG(CAST(col AS DOUBLE))` | DOUBLE. MySQL's own `AVG(int)` is `DECIMAL` with four more digits. Integer sums are exact in a double below 2^53, so this equals Arneb's average. |
| `MIN` / `MAX` of an `exact_order` column | `MIN(col)` / `MAX(col)` | the column's own type |
| `BOOL_AND` / `BOOL_OR` of `bit(1)` | `MIN(col + 0)` / `MAX(col + 0)` | BOOLEAN from 0/1. `BIT_AND`/`BIT_OR` would return all ones / zero for no non-NULL rows; `MIN`/`MAX` return NULL, as Arneb does. |

Refused, so the whole aggregate stays in Arneb: `SUM(bigint)` and
`SUM(int unsigned)` (a split's sum can leave the i64 range before Arneb
combines splits), `AVG` of decimals (Trino rounds to the input scale; MySQL
adds four digits), anything on floats, `DISTINCT` aggregates, expressions as
arguments, and a partial `AVG` (as for PostgreSQL).

### D6. NULL ordering

MySQL sorts NULL below every value: first ascending, last descending, with
no syntax to change it. When the requested placement differs (`ASC NULLS
LAST`, Arneb's default ascending, or `DESC NULLS FIRST`), the key is
preceded by `col IS NULL ASC` (NULLs last) or `col IS NULL DESC` (NULLs
first). A column declared `NOT NULL` gets no extra term, so `ORDER BY pk`
stays an index-order read.

### D7. TopN strategies

| Request | Statement(s) |
|---|---|
| single key = the single integer primary key | one `… ORDER BY pk LIMIT n`, one task (the planner sees `TOPN_KEY`) |
| other keys, standalone | one statement |
| other keys, distributed (`partial`) | one statement per primary-key split, each `LIMIT n`; Arneb's TopK takes the first `n` |

PostgreSQL additionally reads primary-key-ordered splits one after another
inside a read-only `REPEATABLE READ` transaction when the key is range
filtered. For MySQL, `ORDER BY pk LIMIT n` with the filter on `pk` is a
range read of the clustered index that stops after `n` rows, so one
statement already does what the range-by-range read achieves. Not ported.

Ties: a TopN returns any `n` rows that sort first, as Arneb's own TopK does.

### D8. A statement-per-partition source

Pushed aggregates and TopNs return a `StatementSource`: a list of prepared
statements, one per partition, read by the scan's stream code with the same
memory accounting. Its `scan_name` is `RemotePrimaryKeyTopNExec`,
`RemoteTopNExec` or `RemotePartialTopNExec` for TopN, as PostgreSQL's. Each
statement is logged on `arneb::rdbms` as `remote aggregate`, `remote partial
aggregate` or `remote TopN`.

### D9. Primary key discovery

The catalog now reads the primary key of every table it resolves (not only
tables large enough to split), because TopN needs it on small tables too. A
key qualifies when it is a single integer column other than `bigint
unsigned`, as for splits.

## Risks / Trade-offs

- **`CAST(… AS DOUBLE)` needs MySQL 8.0.17 or later** (8.0.16 answers a
  syntax error). The catalog reads `VERSION()` when it connects (with
  `@@max_sort_length`) and pushes `AVG` only to MySQL 8.0.17 or later; on an
  older server, MariaDB or a version that does not parse, `AVG` runs in Arneb
  (logged once at connect) and the other aggregates are still pushed.
- **`col IS NULL` sort terms** on a nullable key prevent MySQL from reading an
  index in order; it sorts the filtered rows (still shipping only `n`).
- **Default collations** (`utf8mb4_0900_ai_ci`) keep every string `GROUP BY`,
  `MIN`/`MAX` and `ORDER BY` in Arneb. Correct, but the common MySQL schema
  benefits only for numeric and date keys.

## Migration Plan

None. Queries return the same results. Operators who want MySQL left alone set
either switch to `false`.

## Open Questions

None.
