# Advanced SQL

## Common Table Expressions (CTEs)

CTEs provide a way to define temporary named result sets within a query using the `WITH` clause.

### Syntax

```sql
WITH cte_name AS (
    SELECT ...
)
SELECT ... FROM cte_name;
```

### Single CTE

```sql
WITH high_value_orders AS (
    SELECT customer_id, SUM(total) AS total_spent
    FROM orders
    GROUP BY customer_id
    HAVING SUM(total) > 10000
)
SELECT c.name, h.total_spent
FROM customers c
JOIN high_value_orders h ON c.id = h.customer_id;
```

### Multiple CTEs

```sql
WITH
    regional_sales AS (
        SELECT region, SUM(amount) AS total_sales
        FROM orders
        GROUP BY region
    ),
    top_regions AS (
        SELECT region
        FROM regional_sales
        WHERE total_sales > (SELECT SUM(total_sales) / 10 FROM regional_sales)
    )
SELECT region, total_sales
FROM regional_sales
WHERE region IN (SELECT region FROM top_regions);
```

### Recursive queries

After `WITH RECURSIVE`, a query can read itself, to walk a hierarchy or a
graph of unknown depth:

```sql
WITH RECURSIVE reports(id, name, depth) AS (
    SELECT id, name, 0 FROM employees WHERE manager_id IS NULL
    UNION ALL
    SELECT e.id, e.name, r.depth + 1
    FROM reports r
    JOIN employees e ON e.manager_id = r.id
)
SELECT * FROM reports ORDER BY depth, id;
```

The query is `base UNION [ALL] step`. The step runs over the rows of the
base, then over the rows that run returned, and so on until a run returns
none. As in Trino:

- **The depth is limited**, to 10 steps unless `max_recursion_depth` is set.
  A query that needs more fails with `Recursion depth limit exceeded` rather
  than return part of its rows. Set it for a session with
  `SET max_recursion_depth = 50` (pgwire) or
  `SET SESSION max_recursion_depth = 50` (Trino clients), or for the whole
  server with `ARNEB_MAX_RECURSION_DEPTH`.
- **The plan repeats the step** for each level and for the levels before it,
  so the tables in the step are read again each time, and the plan grows with
  the square of the limit. Set it to what the data needs; plans stop being
  possible at a few hundred steps. For a series of numbers or dates,
  `UNNEST(SEQUENCE(...))` is faster.
- **`UNION` removes duplicates at the end**, not after each step, so a cycle in
  the data runs into the limit. Carry a depth or a path column and filter on
  it in the step.
- The step reads the query **once**, in its `FROM`. It may not do so in a
  subquery of `WHERE`, on the side of an outer join that is filled with
  NULLs, or after `EXCEPT`. The query cannot end in `ORDER BY` or `LIMIT`; put
  those in the query that reads it.
- The base sets the **column types**. A step whose type is wider is an error:
  cast the column in the base, as in `SELECT CAST(1.5 AS DECIMAL(12, 1))`.

Unlike in Trino, the column names after the query's name are optional.

## Window Functions

Window functions compute values across a set of rows related to the current row without collapsing the result set.

### Syntax

```sql
function_name(...) [IGNORE NULLS] OVER (
    [PARTITION BY column1, column2, ...]
    [ORDER BY column3, column4, ...]
    [frame]
)
```

### Ranking Functions

#### ROW_NUMBER

Assigns a unique sequential number to each row within a partition.

```sql
SELECT
    name,
    department,
    salary,
    ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rank
FROM employees;
```

#### RANK

Assigns a rank with gaps for ties.

```sql
SELECT
    name,
    score,
    RANK() OVER (ORDER BY score DESC) AS rank
FROM students;
-- Scores: 95, 90, 90, 85 → Ranks: 1, 2, 2, 4
```

#### DENSE_RANK

Assigns a rank without gaps for ties.

```sql
SELECT
    name,
    score,
    DENSE_RANK() OVER (ORDER BY score DESC) AS dense_rank
FROM students;
-- Scores: 95, 90, 90, 85 → Ranks: 1, 2, 2, 3
```

#### PERCENT_RANK and CUME_DIST

Where a row stands in its partition, as a `DOUBLE` from 0 to 1. `PERCENT_RANK`
is `(rank - 1) / (rows - 1)`, and 0 in a partition of one row. `CUME_DIST` is
the share of the rows that come before the current one or tie with it. Neither
takes a frame clause.

```sql
SELECT
    name,
    score,
    PERCENT_RANK() OVER (ORDER BY score) AS percent_rank,
    CUME_DIST() OVER (ORDER BY score) AS cume_dist
FROM students;
-- Scores: 85, 90, 90, 95 → 0, 0.33, 0.33, 1 and 0.25, 0.75, 0.75, 1
```

#### NTILE

`NTILE(n)` cuts each partition into `n` buckets, numbered from 1, whose sizes
differ by at most one row; the larger ones come first.

```sql
SELECT
    name,
    score,
    NTILE(4) OVER (ORDER BY score DESC) AS quartile
FROM students;
```

### Values from Other Rows

#### LAG and LEAD

`LAG(x [, offset [, default]])` is the value of `x` in the row `offset` rows
before the current one in its partition, and `LEAD` in the row that many rows
after. `offset` is 1 if omitted. If there is no such row, the result is
`default`, or NULL without one.

```sql
SELECT
    month,
    revenue,
    revenue - LAG(revenue) OVER (ORDER BY month) AS change,
    LEAD(revenue, 1, 0) OVER (ORDER BY month) AS next_month
FROM monthly_revenue;
```

As in Trino, both need an `ORDER BY` and take no frame clause, and `offset` must
be at least 0 and not NULL. If `offset` is a column, a partition has to fit in
memory.

#### FIRST_VALUE and LAST_VALUE

The value in the first or the last row of the [frame](#frames). The default
frame ends at the current row and its ties, so for the last value of the
partition, write the frame out:

```sql
SELECT
    order_date,
    amount,
    FIRST_VALUE(amount) OVER (ORDER BY order_date) AS first_amount,
    LAST_VALUE(amount) OVER (
        ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS last_amount
FROM orders;
```

#### NTH_VALUE

`NTH_VALUE(x, n)` is the value of `x` in row `n` of the [frame](#frames),
counted from 1, and NULL if the frame has fewer rows or `n` is NULL. `n` may be
a column.

```sql
SELECT
    product,
    price,
    NTH_VALUE(price, 2) OVER (
        ORDER BY price DESC
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS second_price
FROM products;
```

#### IGNORE NULLS

`LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` skip rows where the value is
NULL with `IGNORE NULLS` after the arguments. This fills gaps with the last
known value:

```sql
SELECT
    ts,
    LAST_VALUE(reading) IGNORE NULLS OVER (ORDER BY ts) AS reading
FROM sensor;
```

### Aggregate Window Functions

Standard aggregate functions can be used as window functions:

```sql
SELECT
    name,
    department,
    salary,
    SUM(salary) OVER (PARTITION BY department) AS dept_total,
    AVG(salary) OVER (PARTITION BY department) AS dept_avg,
    COUNT(*) OVER (PARTITION BY department) AS dept_count,
    MIN(salary) OVER (PARTITION BY department) AS dept_min,
    MAX(salary) OVER (PARTITION BY department) AS dept_max
FROM employees;
```

So can the other aggregates, with `DISTINCT` and with the `ORDER BY` of
`ARRAY_AGG` and `LISTAGG`, but not `PERCENTILE_CONT` and `PERCENTILE_DISC`:

```sql
SELECT
    order_date,
    COUNT(DISTINCT customer_id) OVER (ORDER BY order_date) AS customers_so_far,
    STDDEV(amount) OVER (ORDER BY order_date ROWS 29 PRECEDING) AS spread,
    MAX_BY(order_id, amount) OVER (PARTITION BY customer_id) AS largest_order,
    LISTAGG(status, ',') WITHIN GROUP (ORDER BY order_id)
        OVER (PARTITION BY customer_id) AS statuses
FROM orders;
```

`DISTINCT` aggregates, `ARRAY_AGG`, `LISTAGG`, `APPROX_DISTINCT` and
`APPROX_PERCENTILE` read each frame again unless it contains the one before
it, so a long frame whose start moves takes long. `ARRAY_AGG` and `LISTAGG`
make one array for each row. A query with one of these fails if a partition
does not fit in memory.

### Window with ORDER BY

When ORDER BY is specified, aggregate window functions compute a running total:

```sql
SELECT
    order_date,
    amount,
    SUM(amount) OVER (ORDER BY order_date) AS running_total
FROM orders;
```

### Frames

Aggregates, `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` read the rows of a
frame:

| Frame | Rows |
|-------|------|
| `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (default) | From the start of the partition to the last row that ties with the current one on the `ORDER BY` key |
| `ROWS BETWEEN <start> AND <end>` | From row to row, even when rows tie. An end is `UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`, `n FOLLOWING` or `UNBOUNDED FOLLOWING`, where `n` is an integer literal |
| `RANGE BETWEEN <start> AND <end>` | The rows whose `ORDER BY` key is at most `n` below or above that of the current row. `n` is an integer or decimal literal for a numeric key and an interval for a date or timestamp, and the window needs exactly one key |
| `GROUPS BETWEEN <start> AND <end>` | From group to group, where a group is the rows that tie |
| `RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` | The whole partition |

`ROWS n PRECEDING` is short for `ROWS BETWEEN n PRECEDING AND CURRENT ROW`, and
so for `RANGE` and `GROUPS`.

A moving average over the last seven rows:

```sql
SELECT
    order_date,
    AVG(amount) OVER (ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS moving_avg
FROM daily_orders;
```

A `RANGE` frame counts time instead of rows, so days without an order do not
matter:

```sql
SELECT
    order_date,
    SUM(amount) OVER (
        ORDER BY order_date RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
    ) AS last_7_days
FROM orders;
```

With an offset, a row whose key is `NULL` has the other `NULL` rows as its
frame, and `CURRENT ROW` includes the rows that tie with it.

A frame without rows gives `NULL`, and 0 for `COUNT`. Near the ends of the
partition a frame has fewer rows.

With the default frame, rows that tie all get the same running total. A
`ROWS` frame gives each its own:

```sql
SELECT
    order_date,
    amount,
    SUM(amount) OVER (ORDER BY order_date ROWS UNBOUNDED PRECEDING) AS running_total
FROM orders;
```

An offset that is a column or another expression is rejected. Offsets of
months or years need a date or a timestamp without time zone. A partition that
does not fit in memory is spilled to disk, except under a frame that starts
after the start of the partition and ends at `UNBOUNDED FOLLOWING`, and under
`RANGE` and `GROUPS` frames other than the default and the whole partition:
that query fails. So does
one with an `NTH_VALUE` whose frame starts after the start of the partition or
whose `n` is not a constant.

### WINDOW clause

A `WINDOW` clause names a window that several functions use. A function may add
the `ORDER BY` or the frame that the named window does not have:

```sql
SELECT
    order_date,
    SUM(amount) OVER w AS running_total,
    AVG(amount) OVER (w ROWS 6 PRECEDING) AS moving_avg
FROM orders
WINDOW w AS (PARTITION BY region ORDER BY order_date);
```

## Set Operations

Combine results from multiple queries.

### UNION ALL

Returns all rows from both queries, including duplicates:

```sql
SELECT name, email FROM customers
UNION ALL
SELECT name, email FROM prospects;
```

### UNION

Returns distinct rows from both queries:

```sql
SELECT city FROM customers
UNION
SELECT city FROM suppliers;
```

### INTERSECT

Returns rows that appear in both queries:

```sql
SELECT customer_id FROM orders_2023
INTERSECT
SELECT customer_id FROM orders_2024;
```

### EXCEPT

Returns rows from the first query that don't appear in the second:

```sql
SELECT customer_id FROM orders_2023
EXCEPT
SELECT customer_id FROM orders_2024;
```

The column types of the two inputs are unified (for example `INTEGER` and
`DECIMAL(2, 1)` become a `DECIMAL`), and a query over a set operation in a
subquery sees the unified type.

### VALUES

`VALUES` builds rows from literal expressions, as a query of its own or in
`FROM`. Its columns are named `_col0`, `_col1`, ... as in Trino; rename them
with a table alias. The rows get a common column type the way `UNION ALL`
inputs do, and every row must have the same number of columns. Rows of one
column need no parentheses.

```sql
SELECT id, name FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, name);
VALUES (1), (2);
VALUES 1, 2;   -- the same
```

In `IN (VALUES ...)`, put every row in parentheses if the first one has them or
starts with a sign: `IN (VALUES -1)` reads a column named `values`.

## GROUP BY with HAVING

`HAVING` filters groups after aggregation, unlike `WHERE` which filters rows before aggregation.

```sql
SELECT
    department,
    COUNT(*) AS employee_count,
    AVG(salary) AS avg_salary
FROM employees
GROUP BY department
HAVING COUNT(*) > 5 AND AVG(salary) > 50000
ORDER BY avg_salary DESC;
```

### ORDER BY on Aggregates and Aliases

Arneb supports ordering by aggregate expressions and column aliases:

```sql
SELECT
    category,
    SUM(revenue) AS total_revenue
FROM sales
GROUP BY category
ORDER BY total_revenue DESC;

SELECT
    region,
    COUNT(*) AS order_count
FROM orders
GROUP BY region
ORDER BY COUNT(*) DESC;
```

A name without its table, alone or inside an expression, means the output
column of that name before a column of `FROM`. If two output columns have the
name and compute different values, it is an error (`ambiguous column
reference`): give one of them another name, or write `x.v`, or its position
(`ORDER BY 1`).

## GROUP BY ROLLUP, CUBE and GROUPING SETS

These group the same rows in several ways in one query. Each way is a
grouping set, and a key that a row's grouping set lacks is NULL in that row:

| Clause | Grouping sets |
|--------|---------------|
| `GROUPING SETS ((a, b), (a), ())` | Those written; `()` is the grand total |
| `ROLLUP(a, b)` | `(a, b)`, `(a)`, `()`: subtotals and the grand total |
| `CUBE(a, b)` | Every combination: `(a, b)`, `(a)`, `(b)`, `()` |

`GROUPING(x)` is 1 on rows whose grouping set lacks `x` and 0 otherwise, which
tells a subtotal from a NULL in the data. With several arguments,
`GROUPING(x, y)` is Trino's bit set: one bit per argument, the first
argument the most significant, so it equals `GROUPING(x) * 2 + GROUPING(y)`.
Its type is INTEGER, or BIGINT with more than 31 arguments. Under a plain
`GROUP BY` every key is grouped and `GROUPING` is 0. Each argument must be a
grouping key.

```sql
SELECT
    region,
    category,
    SUM(amount) AS total,
    GROUPING(region, category) AS level
FROM sales
GROUP BY CUBE(region, category)
ORDER BY level, region, category;
```

- Keys in parentheses go together: `ROLLUP((year, month), day)` groups by
  `(year, month, day)`, `(year, month)` and `()`.
- Several elements combine, each set of one with each set of the other:
  `GROUP BY region, ROLLUP(year, month)` groups by `(region, year, month)`,
  `(region, year)` and `(region)`.
- A grouping set that occurs twice gives its rows twice. An element repeated
  inside one `CUBE` counts once: `CUBE(a, a)` is `CUBE(a)`.
- A number is the position of a SELECT item, as in a plain `GROUP BY`.
- A `GROUP BY` may have at most 256 grouping sets, so a `CUBE` at most 8 keys.
- `GROUPING SETS` cannot contain `ROLLUP` or `CUBE`.

## Arrays

Arneb has arrays with PostgreSQL's syntax, so clients that
read or send arrays over pgwire (SQLAlchemy's reflection, Metabase, ORMs)
work as they do against PostgreSQL.

| Form | Example | Reference |
|------|---------|-----------|
| `ARRAY[...]` literal | `SELECT ARRAY[1, 2.5]` → `{1,2.5}` | [Expressions](/sql/expressions#array-constructor-and-any-all) |
| Array text cast | `SELECT '{1,NULL,3}'::int[]` | [Expressions](/sql/expressions#array-constructor-and-any-all) |
| `= ANY` / `<> ALL` | `WHERE x = ANY (ARRAY[1, 2])`, `WHERE id = ANY ($1)` | [Expressions](/sql/expressions#array-constructor-and-any-all) |
| `ARRAY_AGG` | `array_agg(name ORDER BY name DESC)` | [Functions](/sql/functions#array-and-json-functions) |
| `UNNEST` in `FROM` | `FROM t CROSS JOIN UNNEST(t.tags) AS u(tag)` | [below](#unnest-in-from) |
| `UNNEST`, `GENERATE_SUBSCRIPTS` in `SELECT` | `SELECT unnest(ARRAY[1, 2, 3])` | [Functions](/sql/functions#array-and-json-functions) |

For functions such as `cardinality` and `array_sort`, see
[Array and JSON Functions](/sql/functions#array-and-json-functions). For maps,
structs and arrays of arrays, see [Struct Fields](/sql/expressions#struct-fields).

### UNNEST in FROM

`UNNEST` makes a row of each element of an array or map. Its arguments may read
the columns of the `FROM` items to its left, whose values are repeated for every
element:

```sql
SELECT o.id, i.sku, i.qty
FROM orders o CROSS JOIN UNNEST(o.items) AS i(sku, qty);

-- Orders without items too, with NULL in sku, qty and n.
SELECT o.id, i.sku, i.n
FROM orders o LEFT JOIN UNNEST(o.items) WITH ORDINALITY AS i(sku, qty, n) ON TRUE;
```

| Argument | Columns | Names without a column list |
|---|---|---|
| Array | The element | `unnest`, or the alias when it is the only argument |
| Array of structs | One per field | The names of the fields |
| Map | The key and the value | `key`, `value` |
| `WITH ORDINALITY` | The number of the element, from 1 (`BIGINT`) | `ordinality` |

- Several arguments are read side by side, and the shorter ones end in `NULL`.
- A row whose arrays are all `NULL` or empty gives no rows, or one with `NULL`s
  in a `LEFT JOIN`.
- When `UNNEST` reads a column of the other side, a `LEFT JOIN` takes
  `ON TRUE` only, and `RIGHT JOIN`, `FULL JOIN` and `USING` are refused. A
  `JOIN ... ON` takes any condition.
- In a subquery, `UNNEST` cannot read the columns of the outer query.
- A filter on the table's own columns runs before the arrays are unnested, and
  still skips partitions and files. One on the elements does not: Parquet
  files are not skipped by the values inside an array.

### UNNEST in FROM

`UNNEST` makes a row of each element of an array or map. Its arguments may read
the columns of the `FROM` items to its left, whose values are repeated for every
element:

```sql
SELECT o.id, i.sku, i.qty
FROM orders o CROSS JOIN UNNEST(o.items) AS i(sku, qty);

-- Orders without items too, with NULL in sku, qty and n.
SELECT o.id, i.sku, i.n
FROM orders o LEFT JOIN UNNEST(o.items) WITH ORDINALITY AS i(sku, qty, n) ON TRUE;
```

| Argument | Columns | Names without a column list |
|---|---|---|
| Array | The element | `unnest`, or the alias when it is the only argument |
| Array of structs | One per field | The names of the fields |
| Map | The key and the value | `key`, `value` |
| `WITH ORDINALITY` | The number of the element, from 1 (`BIGINT`) | `ordinality` |

- Several arguments are read side by side, and the shorter ones end in `NULL`.
- A row whose arrays are all `NULL` or empty gives no rows, or one with `NULL`s
  in a `LEFT JOIN`.
- When `UNNEST` reads a column of the other side, a `LEFT JOIN` takes
  `ON TRUE` only, and `RIGHT JOIN`, `FULL JOIN` and `USING` are refused. A
  `JOIN ... ON` takes any condition.
- In a subquery, `UNNEST` cannot read the columns of the outer query.
- A filter on the table's own columns runs before the arrays are unnested, and
  still skips partitions and files. One on the elements does not: Parquet
  files are not skipped by the values inside an array.

## Aggregate Functions

COUNT, SUM, AVG, MIN and MAX (of booleans too: `false` is the smaller);
`BOOL_AND` and `BOOL_OR` (NULL inputs are
skipped, and a group with none left is NULL); `ARRAY_AGG` (see
[Array and JSON functions](/sql/functions#array-and-json-functions));
[`APPROX_DISTINCT`](#approx_distinct) and
[`APPROX_PERCENTILE`](#approx_percentile); and these from Trino:

| Function | Result |
|----------|--------|
| `MAX_BY(x, y)`, `MIN_BY(x, y)` | The `x` of the row with the greatest or least `y` |
| `ARBITRARY(x)`, `ANY_VALUE(x)` | Some value of `x` that is not NULL |
| `COUNT_IF(b)` | The number of rows for which `b` is true |
| `LISTAGG(x [, 'sep']) WITHIN GROUP (ORDER BY ...)` | The values joined into one string |
| `STDDEV_SAMP(x)`, `STDDEV(x)` | Sample standard deviation |
| `STDDEV_POP(x)` | Population standard deviation |
| `VAR_SAMP(x)`, `VARIANCE(x)` | Sample variance |
| `VAR_POP(x)` | Population variance |

- `MAX_BY` and `MIN_BY` skip rows whose `y` is NULL; a NULL `x` in the best row
  is the result. The first of several rows with the best `y` wins, but which row
  comes first depends on how the table is read. A NaN `y` loses to every number.
- `LISTAGG` skips NULLs. `x` must be VARCHAR (cast it if it is not), and the
  separator a string literal; without one the values are joined directly.
  With `DISTINCT` it must be ordered by `x`. `ON OVERFLOW` is refused, and there
  is no limit on the length of the result.
- `COUNT_IF` also works with `OVER (...)`; the others in this table do not.
- `MAX_BY(x, y, n)`, which returns an array in Trino, is refused.
- In a cluster, `ARBITRARY` and `COUNT_IF` run partly on the workers. The others
  send the rows of a group to one node first.

### FILTER

`FILTER (WHERE condition)` after an aggregate call keeps only the rows for
which the condition is true, for that call alone:

```sql
SELECT
    region,
    COUNT(*) AS orders,
    COUNT(*) FILTER (WHERE status = 'returned') AS returned,
    SUM(amount) FILTER (WHERE status = 'paid') AS paid
FROM orders
GROUP BY region;
```

A group whose rows are all rejected stays in the result, with a count of 0 and
NULL for the other aggregates (`APPROX_DISTINCT` counts, so it gives 0). The
condition cannot contain a subquery or a window function. FILTER also works on
an aggregate window function (`SUM(x) FILTER (WHERE ...) OVER (...)`), as in
PostgreSQL; Trino has no FILTER there.
`PERCENTILE_CONT` and `PERCENTILE_DISC` do not take one.

### Variance

The variance family returns DOUBLE and skips NULL inputs. It returns NULL
when there are too few non-NULL values: none for the population forms,
fewer than two for the sample forms.

### APPROX_PERCENTILE

The value at a given fraction of the ordered values:

```sql
APPROX_PERCENTILE(x, p)

SELECT o_orderpriority, approx_percentile(o_totalprice, 0.95) FROM orders GROUP BY 1;
```

- `x` is numeric. The result is BIGINT for integers, DOUBLE for DOUBLE, and REAL
  for REAL and DECIMAL, as in Trino. NULLs are skipped, and no values give NULL.
- `p` is a constant between 0 and 1. The result is the value of row
  `floor(p * n)`, counted from 0: the median of 1, 2, 3, 4 is 3.
- The result is exact for up to 4,096 values in a group. Larger groups are
  summarized in at most 64 KiB; the rank of the result is then off by about 0.2%
  of the rows or less.
- NaN, infinite values, and integers that DOUBLE cannot hold exactly (only beyond
  2^53) are an error, as in Trino.
- An array of percentiles, weights, `DISTINCT` and `OVER (...)` are refused.
- For exact results use
  [`PERCENTILE_CONT` or `PERCENTILE_DISC`](/sql/functions#ordered-set-aggregates).

### APPROX_DISTINCT

An estimate of `COUNT(DISTINCT x)`, as BIGINT, that needs little memory for
each group however many values there are:

```sql
APPROX_DISTINCT(x)
APPROX_DISTINCT(x, e)

SELECT l_shipdate, approx_distinct(l_orderkey) FROM lineitem GROUP BY l_shipdate;
```

- `e` is the maximum standard error, a constant between 0.0040625 and 0.26.
  The default is 0.023, as in Trino: about two thirds of the estimates are
  within 2.3% of the true count, and almost all within three times that.
- NULLs are not counted, and no values give 0.
- Counts up to 256 are exact with the default error. Above that a group takes
  2 KiB (64 KiB with the smallest error).
- Workers send these sketches instead of the values, so unlike
  `COUNT(DISTINCT x)` it runs partly on the workers in a cluster. The estimate
  does not depend on how the rows were split. It is
  usually close to Trino's estimate of the same data, but not equal to it.
- `OVER (...)` is not supported.
