## ADDED Requirements

### Requirement: Join pushdown
A connector MAY mark a scan with `remote_join.group` (scans with equal values
can be joined in one remote statement) and `remote_join.key_columns` (the
column indices whose equality is safe to evaluate remotely). After join
reordering and before dynamic-filter assignment, the planner SHALL replace a
join whose two inputs are such scans of one group (each under any filters and
column-only projections, with no dynamic filter consumed) by one `TableScan`
whose `remote_join.spec` property describes the joined relations and the join
tree. The new scan's columns SHALL be the join's output columns in order,
with the same names, so no reordering projection sits above it. The inputs'
filters SHALL be lifted above the scan; a column only such a filter reads
SHALL be appended after the join's columns and dropped by a projection of
the leading columns.

The planner SHALL push:

- an `INNER` join with at least one `left = right` conjunct over key columns
  of equal type and no other equality between the two inputs; its other `ON`
  conjuncts SHALL become a filter above the scan. An `INNER` join with an
  equality between the two inputs that is not such a conjunct (a column
  that is not a key, types that differ, an expression) SHALL NOT be pushed;
- a `LEFT` join whose `ON` is only such equalities and whose right input has
  no filter; the right side's columns SHALL be nullable in the scan's schema.

Every other join SHALL run in Arneb as before. A join of joined scans SHALL
merge into one scan. Joins inside scalar subqueries SHALL be pushed by the
same rule.

The framework SHALL render the joined relations as a derived table whose
columns have positional aliases (`c0`, `c1`, …), so equal column names on the
two sides never collide, and SHALL apply filter, projection, limit,
dynamic-filter, split and aggregate pushdown to it as to a table. The joined
result SHALL be split like the relation with the most splits among those not
null-supplied by a `LEFT JOIN`. TopN SHALL NOT be pushed over a joined scan.

The PostgreSQL connector SHALL mark a scan only when its catalog's
`join_pushdown_enabled` is `true`, with the catalog name as the group, and
SHALL mark as keys only `smallint`, `integer`, `bigint`, `numeric(p, s)`, `text`,
`varchar`, `date`, `boolean`, `timestamp` and `timestamptz` columns — never
`char(n)`, unconstrained `numeric`, floating point, `uuid`, `bytea` or
unsupported types.

`EXPLAIN` SHALL show the pushed join on its scan line (`remote join: …`), and
the `remote query` log event SHALL carry `pushed_join = true` and the SQL.
Results SHALL be identical with the switch on and off.

#### Scenario: Two tables of one catalog are joined remotely
- **WHEN** a query runs `SELECT n_name, r_name FROM pg.tpch.nation JOIN pg.tpch.region ON n_regionkey = r_regionkey WHERE rtrim(r_name) = 'ASIA'`
- **THEN** PostgreSQL receives one statement containing `INNER JOIN`, `EXPLAIN` shows `remote join:` on one scan, and the rows equal those with `join_pushdown_enabled = false`

#### Scenario: A chain of joins becomes one statement
- **WHEN** three tables of one PostgreSQL catalog are joined by key equalities
- **THEN** one joined scan covers all three and its SQL contains two joins

#### Scenario: Distributed build side stays a broadcast exchange
- **WHEN** a pushed join is the build side of a join with a fact table in distributed mode (TPC-H q07, mixed layout)
- **THEN** the probe fragment reads the build side as a bare broadcast `ExchangeNode`, with no projection above it

#### Scenario: Same column names on both sides
- **WHEN** the two joined tables have columns with the same names
- **THEN** the derived table exposes them as distinct positional aliases and the result columns are correct

#### Scenario: LEFT join keeps unmatched rows
- **WHEN** a `LEFT JOIN` on a key equality has left rows with no match
- **THEN** it is pushed and those rows come back with NULLs on the right

#### Scenario: Unsafe joins stay local
- **WHEN** the join key is a `char(n)` column, or an `INNER JOIN` has a second equality on a `float8` column, or the two tables are in different catalogs, or a `LEFT JOIN` has a filter on its right input
- **THEN** no remote statement contains a join and the result is unchanged

#### Scenario: Aggregate over a pushed join
- **WHEN** an aggregate runs over a pushed join and aggregate pushdown is enabled
- **THEN** PostgreSQL receives one `GROUP BY` statement over the derived join table

#### Scenario: Distributed
- **WHEN** a pushed join runs on a coordinator with two workers and the driving table is split
- **THEN** each worker reads its splits of the joined result and the rows equal the standalone result

#### Scenario: Switch off
- **WHEN** `join_pushdown_enabled = false` on the catalog
- **THEN** no scan carries `remote_join.*` properties and the plan is the one without join pushdown

## MODIFIED Requirements

### Requirement: Observable remote SQL
Each remote query the framework issues SHALL be logged at `debug` level on
the `arneb::rdbms` tracing target, with the catalog name, the partition index
and the full SQL text. The same event SHALL carry the counts `dynamic_pushed`
(dynamic-filter conjuncts pushed exactly), `dynamic_compacted` (dynamic lists compacted to
a range) and `dynamic_skipped` (dynamic conjuncts not pushed), all zero when the
scan has no dynamic filters, and `pushed_join`, which is `true` when the scan
is a pushed join (its `table` is then the join's label, such as
`nation⋈region`). Credentials SHALL never appear in that log or in error
messages.

#### Scenario: Remote SQL is logged
- **WHEN** `RUST_LOG=arneb::rdbms=debug` is set and a PostgreSQL table is scanned
- **THEN** one log event per partition contains the generated SQL

#### Scenario: Dynamic-filter conjuncts are counted
- **WHEN** a PostgreSQL probe scan receives one dynamic filter that is pushed exactly and one that is compacted
- **THEN** its log event reports `dynamic_pushed=1`, `dynamic_compacted=1`, `dynamic_skipped=0`

#### Scenario: Pushed join is logged
- **WHEN** `RUST_LOG=arneb::rdbms=debug` is set and a pushed join is scanned
- **THEN** its log event has `pushed_join=true` and SQL containing the join
