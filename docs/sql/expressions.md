# Expressions

Arneb supports a wide range of SQL expressions for filtering, transforming, and computing values.

## Arithmetic Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `+` | Addition | `price + tax` |
| `-` | Subtraction | `total - discount` |
| `*` | Multiplication | `quantity * price` |
| `/` | Division | `total / count` |
| `%` | Modulo | `id % 10` |

## Comparison Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `=` | Equal | `status = 'active'` |
| `<>` or `!=` | Not equal | `status <> 'deleted'` |
| `<` | Less than | `price < 100` |
| `>` | Greater than | `quantity > 0` |
| `<=` | Less than or equal | `age <= 65` |
| `>=` | Greater than or equal | `score >= 90` |

The floating-point values `-0.0` and `0.0` are equal, also in joins,
`GROUP BY`, `DISTINCT`, set operations and `ORDER BY`. A group of both is
returned with either of them.

NaN is not equal to any value, itself included, and neither less nor greater:
a comparison with it is false, except for `<>`, which is true. So
`x > 1e0` and `x <= 1e0` both leave out a row where `x` is NaN, and
`NOT (x > 1e0)` keeps it. A NaN join key matches nothing. Use `is_nan(x)` to
find NaN. For `GROUP BY`, `DISTINCT`, set operations, windows and `ORDER BY`, all
NaNs are one value, and it sorts above every number.

## Regular Expression Match Operators

PostgreSQL's POSIX match operators. Each is the same as a
[`REGEXP_LIKE`](/sql/functions#regexp_like) call:

| Operator | Meaning | Same as |
|----------|---------|---------|
| `a ~ p` | `a` matches `p` | `regexp_like(a, p)` |
| `a ~* p` | matches, ignoring case | `regexp_like(a, '(?i)' \|\| p)` |
| `a !~ p` | does not match | `NOT regexp_like(a, p)` |
| `a !~* p` | does not match, ignoring case | `NOT regexp_like(a, '(?i)' \|\| p)` |

```sql
SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname !~ '^pg_';
SELECT * FROM users WHERE email ~* '@example\.com$';
```

- A match is found anywhere in the string unless the pattern is anchored
  (`^`, `$`), as in PostgreSQL.
- A `NULL` operand gives `NULL`.
- The patterns use the Rust `regex` syntax. PostgreSQL-only syntax such as
  back-references (`\1`) and look-around (`(?=...)`, `(?<=...)`) is refused.
  A constant pattern is checked at planning time, with an error that names
  the operator.

## Untyped String Literals

A quoted literal compared with, or combined with, a number takes the
number's type, as PostgreSQL's untyped literals do:

```sql
SELECT * FROM t WHERE int_col = '0';         -- same as int_col = 0
SELECT NULLIF(n_live_tup, '0') FROM ...;     -- BIGINT
SELECT COALESCE(x, '0') + 1 FROM t;
```

- Only a string *literal* is converted. A text column compared with a number
  column is still a type error.
- A literal that is not a number of that type is an error:
  `x = 'abc'` gives `invalid input syntax for type bigint: "abc"`.
- Over pgwire, in the embedded engine and in `arneb sql`, a quoted literal
  compared with a `BOOLEAN` operand is read as a boolean, with PostgreSQL's
  spellings: `t`/`true`, `y`/`yes`, `on`, `1` and `f`/`false`, `n`/`no`,
  `off`, `0`, in any case, or a unique prefix of one of the words
  (`WHERE indisprimary = 'f'`). Any other text is
  `invalid input syntax for type boolean`. This applies to operators only,
  not to `COALESCE` / `NULLIF` / `CASE` arms. The Trino client protocol
  (and the HTTP agent API, which runs on it) follows Trino instead:
  `bool_col = 'f'` is `TYPE_MISMATCH`; write `bool_col = false`.

## Dates, Timestamps and Intervals

An interval can be written in the SQL form `INTERVAL '3' MONTH` or in
PostgreSQL's string form `INTERVAL '3 months'` / `INTERVAL '-1 day'`. The
units are `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAY`, `HOUR`, `MINUTE` and
`SECOND`, singular or plural.

| Expression | Result |
|------------|--------|
| `date ± INTERVAL 'n' DAY` (or `WEEK`) | `DATE` |
| `date ± INTERVAL 'n' MONTH` (or `QUARTER`, `YEAR`) | `DATE`; the day is clamped to the end of a shorter month (`DATE '2000-03-31' - INTERVAL '1 month'` is `2000-02-29`) |
| `date ± INTERVAL 'n' HOUR` (or `MINUTE`, `SECOND`) | `TIMESTAMP` |
| `timestamp ± INTERVAL ...` | `TIMESTAMP` |
| `date - date` | `INTEGER`, the number of days (PostgreSQL; Trino has no such operator) |
| `date ± integer` | `DATE` |

```sql
SELECT o_orderdate + INTERVAL '1 month' FROM orders;
SELECT count(*) FROM orders WHERE o_orderdate >= date_trunc('year', now() + INTERVAL '-30 year');
SELECT DATE '2000-01-01' - o_orderdate FROM orders;   -- days
```

- An interval is not a value of its own: it can only be added to or
  subtracted from a `DATE` or `TIMESTAMP`. `SELECT INTERVAL '1 day'` and
  `INTERVAL '1 day' * 2` are refused.
- A string with several parts (`INTERVAL '1 day 2 hours'`) and
  `INTERVAL '...' DAY TO SECOND` are refused.
- A `DATE` compared with a `TIMESTAMP` (`=`, `<`, `BETWEEN`, `IN`, ...)
  compares as a `TIMESTAMP` at midnight, and a `DATE` widens to `TIMESTAMP`
  where the two meet in `CASE`, `COALESCE` or a `UNION`.
- A `TIMESTAMP` that meets a `TIMESTAMP WITH TIME ZONE` in the same places is
  taken as UTC. `TIMESTAMP '2026-01-01 08:00:00 +08:00'` and
  `TIMESTAMP '2026-01-01 00:00:00 UTC'` are the same `TIMESTAMP WITH TIME
  ZONE` value; it is held, and shown, in UTC.
- Timestamps read from files keep their unit: milliseconds, microseconds or
  nanoseconds. Different units compare exactly, and the finer unit is used
  where two meet in `CASE`, `COALESCE` or a `UNION`. Nanoseconds reach only
  from 1677 to 2262: a column value outside that range next to a nanosecond
  column is an error, a literal is just an earlier or later date.

## Binary Values

`X'65683F'` is a `VARBINARY` literal, as in Trino: two hexadecimal digits for
each byte, with white space allowed between them.

```sql
SELECT id FROM files WHERE checksum = X'9f86d081';
```

- `VARBINARY` values compare byte by byte, a shorter value before a longer one
  it starts. They work as join keys and in `IN`, `GROUP BY`, `ORDER BY`,
  `MIN` and `MAX`.
- A quoted string is not converted: `checksum = 'abc'` is an error. Write
  `CAST('abc' AS VARBINARY)`, the bytes of the text in UTF-8.
- `'\x6162'::bytea` reads PostgreSQL's text form of the bytes instead. It works
  on string literals and parameters only. `'{"\\x6162",NULL}'::bytea[]` and
  `ARRAY['\x6162', NULL]::bytea[]` are arrays of such values.
- `||`, `LENGTH`, `SUBSTRING`, `REVERSE`, `LPAD` and `RPAD` work on the bytes:
  `X'ff' || X'fe'` is `X'fffe'`. Any other string function, and `||` with a
  string, reads the value as UTF-8 text. Bytes that are not UTF-8 are an error
  there.

## Logical Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `AND` | Logical AND | `a > 1 AND b < 10` |
| `OR` | Logical OR | `status = 'A' OR status = 'B'` |
| `NOT` | Logical NOT | `NOT is_deleted` |

## CASE Expression

```sql
CASE
    WHEN condition1 THEN result1
    WHEN condition2 THEN result2
    ELSE default_result
END
```

Example:

```sql
SELECT
    name,
    CASE
        WHEN score >= 90 THEN 'A'
        WHEN score >= 80 THEN 'B'
        WHEN score >= 70 THEN 'C'
        ELSE 'F'
    END AS grade
FROM students;
```

## COALESCE

Returns the first non-NULL argument.

```sql
COALESCE(value1, value2, ...)
```

```sql
SELECT COALESCE(nickname, first_name, 'Unknown') AS display_name
FROM users;
```

## NULLIF

Returns NULL if the two arguments are equal; otherwise returns the first argument.

```sql
NULLIF(value1, value2)
```

```sql
SELECT NULLIF(discount, 0) AS safe_discount
FROM orders;
```

## CAST

Convert a value to a different data type.

```sql
CAST(expression AS type)
```

```sql
SELECT CAST(price AS INTEGER) FROM products;
SELECT CAST('2024-01-15' AS DATE) AS order_date;
```

Casting a DOUBLE, REAL or DECIMAL to an integer type (TINYINT, SMALLINT,
INTEGER, BIGINT) rounds half away from zero, as Trino does: `2.5` becomes
`3` and `-2.5` becomes `-3`. A value whose rounded result does not fit the
target type is an error, for example `CAST(2147483647.5e0 AS INTEGER)` or
`CAST(DECIMAL '9223372036854775807.5' AS BIGINT)`; wrap the cast in [`TRY`](/sql/functions#try) to get
`NULL` instead.

Any cast the target type cannot hold is an error, whether the value is a
literal or comes from a column: an integer out of range
(`CAST(3000000000 AS INTEGER)`, `CAST(70000 AS SMALLINT)`), a string that is
not a number or date (`CAST('abc' AS INTEGER)`, `CAST('1998-13-45' AS DATE)`),
or NaN and infinity cast to an integer. `TRY(CAST(...))`, or its shorthand
`TRY_CAST(x AS type)`, returns `NULL` for just the rows that fail.

A string cast to `VARCHAR(n)` keeps its first `n` characters, so
`CAST('abcdef' AS VARCHAR(3))` is `abc`. The text of any other value has to
fit: `CAST(12345 AS VARCHAR(3))` is an error. The length only counts in a cast:
the column a query returns is a `VARCHAR` without a length, and the length of a
`VARCHAR(n)` column in `CREATE TABLE` is not enforced. A literal such as
`CHAR 'ab'` is as long as its text; in a cast, `CHAR` without a length is
`CHAR(1)`.

An array cast converts each element by the same rules:
`CAST(ARRAY[1.7, 2.5] AS INTEGER[])` is `{2,3}`. An element the target type
cannot hold fails the cast of the whole array.

A cast is evaluated only on the rows the result depends on, where Arneb can
tell which those are: the right side of `AND` / `OR` sees only the rows the
left side leaves open, and a `CASE` branch or later `COALESCE` argument only
the rows that reach it. In a `WHERE` over a single table, a conjunct that can
fail on a row (a cast, function call or arithmetic over a column) runs after
the conjuncts written before it, so
`WHERE s <> 'n/a' AND CAST(s AS INTEGER) > 0` never casts `'n/a'`.

This is not a promise about evaluation order. Trino documents none, and
Arneb can still run a guard after the cast it guards: a conjunct that stays
above a join (one on the outer side of an outer join, one over both sides, or
a subquery) runs after a later conjunct pushed below the join, and a cast
common to every branch of an `OR` is lifted out of the `OR` and runs on its
own. Where the order matters, put the guard in a `CASE`, or use `TRY_CAST`.

## BETWEEN

Test whether a value falls within a range (inclusive).

```sql
expression BETWEEN low AND high
```

```sql
SELECT * FROM orders WHERE total BETWEEN 100 AND 500;
```

A `DATE` tested against `TIMESTAMP` bounds compares as a `TIMESTAMP` (see
[Dates, Timestamps and Intervals](#dates-timestamps-and-intervals)).

## IN

Test whether a value matches any value in a list or subquery.

```sql
expression IN (value1, value2, ...)
expression IN (subquery)
```

```sql
SELECT * FROM orders WHERE status IN ('shipped', 'delivered');
SELECT * FROM users WHERE id IN (SELECT user_id FROM premium_users);
```

For `= ANY` / `<> ALL` over an array, see
[ARRAY constructor and ANY / ALL](#array-constructor-and-any-all).

## LIKE

Pattern matching on strings. `%` matches any sequence of characters, `_` matches a single character.

```sql
expression LIKE pattern
```

```sql
SELECT * FROM products WHERE name LIKE 'Widget%';
SELECT * FROM users WHERE email LIKE '%@example.com';
```

## IS TRUE / IS FALSE / IS UNKNOWN

`b IS [NOT] TRUE`, `b IS [NOT] FALSE` and `b IS [NOT] UNKNOWN` test a boolean
and are never NULL: where `b` is NULL, `b IS TRUE` and `b IS FALSE` are false
and `b IS UNKNOWN` is true.

```sql
SELECT * FROM users WHERE active IS NOT TRUE;   -- false or NULL
```

## IS NULL / IS NOT NULL

Test for NULL values.

```sql
SELECT * FROM orders WHERE shipped_at IS NULL;
SELECT * FROM users WHERE email IS NOT NULL;
```

## IS DISTINCT FROM

`a IS DISTINCT FROM b` is `a <> b` with `NULL` as a value like any other, and
`a IS NOT DISTINCT FROM b` is `a = b` that way. Neither is ever NULL.

| `a` | `b` | `a = b` | `a IS NOT DISTINCT FROM b` |
|-----|-----|---------|----------------------------|
| `1` | `1` | true | true |
| `1` | `NULL` | NULL | false |
| `NULL` | `NULL` | NULL | true |
| `nan()` | `nan()` | false | true |

```sql
SELECT * FROM orders WHERE status IS DISTINCT FROM 'shipped';   -- NULL too
```

As the only condition of a join it compares every pair of rows, so give a
join of large tables an `=` condition too. The condition of an `EXISTS`
subquery on the outer row needs an `=` as well.

## ARRAY constructor and ANY / ALL

`ARRAY[a, b, ...]` builds an array. The elements must have
one common type (integers widen to the widest integer or to `double`; text
stays text); `NULL` elements are allowed. Over pgwire an array is sent as a
PostgreSQL array literal (`{1,2,NULL}`), quoting elements that are empty,
contain a comma, quote, backslash, brace or whitespace, or are `NULL` text; an
array of arrays is [JSON](#nested-values-in-results). Over the Trino protocol it is an `array(...)` of its element
type, which the Python client returns as a `list`.

```sql
SELECT ARRAY[1, 2, 3], ARRAY['a,b', NULL];
```

`'{...}'::type[]` casts PostgreSQL array text (quoted elements, `NULL`,
backslash escapes): `'{1,NULL,3}'::int[]`. Malformed text is an error, never
`NULL`. `ARRAY[]` needs a cast to give it a type (`ARRAY[]::int[]`).

`x = ANY (array)` and `x <> ALL (array)` work over an array expression or an
array bind parameter (for example `= ANY($1)` with `{}` or `{1,NULL}`):
`= ANY` over an empty array is false, and over an array with a `NULL` element
it is `NULL` unless another element matches. Array operators other than
these are not supported.

### Array subscripts

`array[i]` is the element at 1-based position `i`. Wrap any expression other
than a column in parentheses: `(ARRAY[10, 20, 30])[2]` is `20`.

```sql
SELECT nspname FROM pg_catalog.pg_namespace
WHERE nspname = (pg_catalog.current_schemas(true))[1];
```

- A position out of range (including `0` and negative positions) gives
  `NULL`, as does a `NULL` array or a `NULL` position.
- The position must be an integer. Slices (`a[1:2]`) are refused.
  `a[1][2]` reads an array of arrays.

### Map subscripts

`map[key]` is the value of a key, and `NULL` if the map does not have it (Trino
raises an error there). The key must fit the type of the map's keys.

```sql
SELECT attrs['browser'] FROM read_parquet('events.parquet');
```

A value that is or contains a map cannot be a key of `GROUP BY`, `DISTINCT`,
`UNION`, `INTERSECT`, `EXCEPT`, `PARTITION BY` or `ORDER BY`. Use the values:
`GROUP BY attrs['browser']`.

## Struct Fields

A dot reads a field of a struct (row) column, at any depth:

```sql
SELECT addr.city, u.addr.geo.lat, u.items[1].sku FROM users u;
```

- A dotted name is a column first: with a table `addr` in `FROM` that has a
  column `city`, `addr.city` is that column. `(addr).city` and
  `u.addr.city` are always the field.
- Field names match ignoring case. If several fields differ only in case, the
  one spelled as written is taken.
- An unaliased field is named after the field. An unknown field is an error
  naming it.
- An expression other than a column needs parentheses. PostgreSQL drivers list
  key columns this way, with a function that yields one `(x, n)` row per
  element: `(information_schema._pg_expandarray(ARRAY[7, 8])).n`.

## Nested values in results

| Value | pgwire | Trino protocol |
|---|---|---|
| Array of numbers, text, dates, ... | PostgreSQL array, `{1,2,NULL}` | `array(...)` |
| Struct | `json`, `{"city":"TPE","zip":100}` | `row(...)` |
| Map | `json`, `{"a":1}`, the keys as text | `map(...)` |
| Array of arrays, structs or maps | `json`, `[[1,2],[3]]` | `array(...)` |

## Subquery Expressions

### Scalar Subquery

A subquery that returns a single value:

```sql
SELECT
    name,
    (SELECT AVG(score) FROM scores WHERE scores.user_id = users.id) AS avg_score
FROM users;
```

One that does not refer to the outer query runs once, before the query, and can
stand wherever an expression can: also in `ORDER BY`, `GROUP BY`, a join
condition, and the arguments of aggregate and window functions.

```sql
SELECT sum(amount * (SELECT max(rate) FROM rates)) FROM payments;
```

### IN Subquery

```sql
SELECT * FROM orders
WHERE customer_id IN (SELECT id FROM customers WHERE region = 'US');
```

`IN` and `NOT IN` subqueries can sit anywhere in a `WHERE` clause, under
`AND`, `OR` and `NOT`, for example
`WHERE x NOT IN (SELECT y FROM u) OR x = 2`. They follow SQL's three-valued
logic: `x NOT IN (...)` is NULL, so the row is dropped, when `x` is NULL
and the subquery has rows, or when the subquery returns a NULL and nothing
matches.

The subquery may refer to the outer row, and a list of rows works in its
place:

```sql
SELECT * FROM orders o
WHERE o.price IN (SELECT p.price FROM prices p WHERE p.item = o.item);

SELECT * FROM orders WHERE region IN (VALUES 'US', 'CA');
```

### EXISTS Subquery

```sql
SELECT * FROM customers c
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id);
```

The subquery may compare with the outer row in any way, for example with
several columns, with `<` or inside an `OR`, or not refer to it at all. At
least one `=` between a column of the subquery and one of the outer row makes
it a hash join; without one every pair of rows is compared, which is slow for
large tables.

A correlated `EXISTS` or `IN` subquery is refused with a planning error when
it has a `LIMIT 0`, an `OFFSET`, or a `GROUP BY` / `HAVING` next to a
condition other than `=`, when an `IN` subquery aggregates or has a `LIMIT`,
and when a subquery nested inside it refers to the outermost query.

### Comparison with ALL, ANY or SOME

```sql
SELECT * FROM products WHERE price >= ALL (SELECT price FROM products);
SELECT * FROM orders WHERE total > ANY (SELECT total FROM refunds);
```

`ALL` is true if the comparison holds for every value of the subquery, also
if there is none. `ANY`, or `SOME`, is true if it holds for at least one. A
NULL among the values makes the result NULL unless the others decide it.
`= ANY` is `IN` and `<> ALL` is `NOT IN`. With an array in place of the
subquery only these two are supported.

### Subqueries as values

`EXISTS`, `IN` and the comparisons above are boolean expressions and can stand
anywhere, for example in the `SELECT` list or under `CASE`:

```sql
SELECT id,
       EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id) AS has_orders,
       CASE WHEN id IN (SELECT customer_id FROM vip) THEN 'vip' END AS tier
FROM customers c;
```

- Outside the conditions of a `WHERE` clause, a correlated one follows the
  rules of the next section: it needs an `=` correlation and takes no other
  kind. It works in the `SELECT` list and in `WHERE`, not in `HAVING`,
  `ORDER BY` or `ON`.
- In a query with `GROUP BY` or aggregates, and in `HAVING`, `ORDER BY` and
  `ON`, the distinct values of an `IN` subquery are held in memory.

A list of rows can take the place of a subquery: `SELECT (VALUES 3)`.

### Correlated scalar subquery in the SELECT list

A scalar subquery in the `SELECT` list (or under a `CASE` branch) may refer to
the outer row:

```sql
SELECT c_custkey,
       (SELECT count(*) FROM orders WHERE o_custkey = c_custkey),
       CASE WHEN c_acctbal < 0
            THEN (SELECT r_name FROM region WHERE r_regionkey = c_nationkey % 5)
       END
FROM customer;
```

- The subquery must have at least one equality correlation
  (`inner_col = outer_col`); it is planned as a left join on those keys, so
  an unmatched row gets `NULL`; an aggregate subquery gets its empty-set
  value (`count(*)` → 0), as in PostgreSQL.
- A subquery that yields more than one row for an outer row fails with
  `more than one row returned by a subquery used as an expression`, but
  only for rows where the expression is evaluated: a `CASE` branch that is not
  taken does not raise.
- A correlated subquery over a CTE, a derived table or `LATERAL`, one
  correlated through two levels, and one with no equality correlation are
  refused with a planning error. An outer reference that cannot be
  decorrelated is never silently ignored.
