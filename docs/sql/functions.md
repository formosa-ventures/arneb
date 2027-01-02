# Functions

Arneb provides 148 built-in scalar functions (plus 11 alternate spellings), organized by category. Names, argument order, NULL handling and return types follow [Trino](https://trino.io/docs/current/functions.html) unless a difference is called out under [Differences from Trino](#differences-from-trino).

Unless stated otherwise, a function returns `NULL` when any argument is `NULL`. Function names are case-insensitive.

Text given where a function needs a number or a date is read as `CAST` reads it, so `sqrt('2.25')` is `1.5` and `sqrt('abc')` is a [data error](/sql/overview#data-errors). [`TRY`](#try) turns the error into `NULL`.

| Category | Functions |
|---|---|
| [Conditional](#conditional-functions) | `IF`, `TRY`, `TYPEOF`, `GREATEST`, `LEAST` (plus `CASE`, `COALESCE`, `NULLIF` — see [Expressions](/sql/expressions)) |
| [String](#string-functions) | `UPPER`, `LOWER`, `SUBSTRING`/`SUBSTR`, `TRIM`, `LTRIM`, `RTRIM`, `CONCAT`, `\|\|`, `CONCAT_WS`, `LENGTH`, `REPLACE`, `POSITION`, `STRPOS`, `SPLIT`, `SPLIT_PART`, `STARTS_WITH`, `REVERSE`, `LPAD`, `RPAD`, `CHR`, `CODEPOINT`, `TRANSLATE`, `LEVENSHTEIN_DISTANCE`, `HAMMING_DISTANCE` |
| [Binary](#binary-functions) | `TO_HEX`, `FROM_HEX`, `TO_BASE64`, `FROM_BASE64`, `TO_UTF8`, `FROM_UTF8`, `MD5`, `SHA1`, `SHA256`, `SHA512`, `XXHASH64`, `CRC32`, `HMAC_MD5`, `HMAC_SHA1`, `HMAC_SHA256`, `HMAC_SHA512` |
| [URL](#url-functions) | `URL_EXTRACT_PROTOCOL`, `URL_EXTRACT_HOST`, `URL_EXTRACT_PORT`, `URL_EXTRACT_PATH`, `URL_EXTRACT_QUERY`, `URL_EXTRACT_FRAGMENT`, `URL_EXTRACT_PARAMETER`, `URL_ENCODE`, `URL_DECODE` |
| [Regular expression](#regular-expression-functions) | `REGEXP_LIKE`, `REGEXP_EXTRACT`, `REGEXP_REPLACE`, `REGEXP_COUNT` |
| [Math](#math-functions) | `ABS`, `ROUND`, `CEIL`/`CEILING`, `FLOOR`, `TRUNCATE`, `MOD`, `POWER`/`POW`, `SQRT`, `CBRT`, `EXP`, `LN`, `LOG2`, `LOG10`, `LOG`, `SIGN`, `PI`, `E`, `RANDOM`/`RAND`, `DEGREES`, `RADIANS`, `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`, `SINH`, `COSH`, `TANH`, `NAN`, `INFINITY`, `IS_NAN`, `IS_FINITE`, `IS_INFINITE`, `TO_BASE`, `FROM_BASE`, `WIDTH_BUCKET`, `BITWISE_AND`, `BITWISE_OR`, `BITWISE_XOR`, `BITWISE_NOT`, `BITWISE_LEFT_SHIFT`, `BITWISE_RIGHT_SHIFT`, `BITWISE_RIGHT_SHIFT_ARITHMETIC`, `BIT_COUNT` |
| [Array and JSON](#array-and-json-functions) | `ARRAY_AGG`, `ARRAY_JOIN`, `MAP_KEYS`, `MAP_VALUES`, `MAP_ENTRIES`, `CARDINALITY`, `ELEMENT_AT`, `CONTAINS`, `ARRAY_POSITION`, `ARRAY_DISTINCT`, `ARRAY_SORT`, `ARRAY_MAX`, `ARRAY_MIN`, `SLICE`, `SEQUENCE`, `BOOL_AND`, `UNNEST`, `GENERATE_SUBSCRIPTS`, `JSON_EXTRACT`, `JSON_EXTRACT_SCALAR`, `JSON_PARSE`, `JSON_FORMAT`, `JSON_BUILD_OBJECT` (plus `ARRAY[...]` and `= ANY` — see [Expressions](/sql/expressions)) |
| [Ordered-set aggregates](#ordered-set-aggregates) | `PERCENTILE_CONT`, `PERCENTILE_DISC` (`WITHIN GROUP`) |
| [Date and time](#date-and-time-functions) | `CURRENT_DATE`, `NOW`/`CURRENT_TIMESTAMP`/`LOCALTIMESTAMP`, `EXTRACT`, `YEAR`, `QUARTER`, `MONTH`, `WEEK`/`WEEK_OF_YEAR`, `DAY`/`DAY_OF_MONTH`, `DAY_OF_WEEK`/`DOW`, `DAY_OF_YEAR`/`DOY`, `YEAR_OF_WEEK`/`YOW`, `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND`, `DATE_TRUNC`, `DATE_ADD`, `DATE_DIFF`, `LAST_DAY_OF_MONTH`, `DATE`, `FROM_UNIXTIME`, `TO_UNIXTIME`, `DATE_FORMAT`, `DATE_PARSE`, `FORMAT_DATETIME`, `TO_ISO8601`, `FROM_ISO8601_DATE` |

## Conditional Functions

### IF

Returns `true_value` when `condition` is true, otherwise `false_value` (or `NULL` when omitted). Only the selected branch is evaluated per row; a `NULL` condition selects the false branch.

```sql
IF(condition, true_value [, false_value]) → same type as the values
```

```sql
SELECT IF(amount > 100, 'large', 'small') FROM orders;
SELECT IF(status = 'F', 1);  -- 1 or NULL
```

### TRY

Evaluates `expression` and returns `NULL` instead of failing for rows whose evaluation raises an error (invalid argument, bad cast, division by zero, ...). Other rows keep their value.

```sql
TRY(expression) → type of expression
```

```sql
SELECT TRY(date_parse(raw_ts, '%Y-%m-%d'));   -- NULL for malformed rows
SELECT TRY(chr(code_point));                  -- NULL for invalid code points
```

### TYPEOF

Returns the name of the type of an expression, which is not evaluated.

```sql
TYPEOF(expr) → VARCHAR
```

```sql
SELECT TYPEOF(CAST(1.5 AS DECIMAL(5, 2)));  -- 'decimal(5,2)'
SELECT TYPEOF(ARRAY['a']);                  -- 'array(varchar)'
```

### GREATEST / LEAST

Return the largest / smallest argument. Arguments are coerced to their common supertype, which is also the return type. Returns `NULL` if **any** argument is `NULL`.

```sql
GREATEST(value1, value2, ...) → common type
LEAST(value1, value2, ...) → common type
```

```sql
SELECT GREATEST(1, 5, 3);          -- 5
SELECT LEAST(2, 1.5);              -- 1.5
SELECT GREATEST('apple', 'kiwi');  -- 'kiwi'
SELECT GREATEST(1, NULL);          -- NULL
```

## String Functions

### UPPER

Converts a string to uppercase.

```sql
UPPER(string) → VARCHAR
```

```sql
SELECT UPPER('hello');  -- 'HELLO'
```

### LOWER

Converts a string to lowercase.

```sql
LOWER(string) → VARCHAR
```

```sql
SELECT LOWER('HELLO');  -- 'hello'
```

### SUBSTRING

Extracts a substring starting at a 1-based position with an optional length. `SUBSTR` is an alias.
Negative starting positions count characters from the end of the string, with `-1` selecting the last character. A zero or out-of-range starting position returns an empty string, as does a non-positive length.

```sql
SUBSTRING(string FROM start [FOR length]) → VARCHAR
SUBSTRING(string, start [, length]) → VARCHAR
SUBSTRING(binary, start [, length]) → VARBINARY
```

```sql
SELECT SUBSTRING('Hello World' FROM 1 FOR 5);  -- 'Hello'
SELECT SUBSTR('Hello World', 7);               -- 'World'
SELECT SUBSTR('abcdef', -3, 2);                -- 'de'
SELECT SUBSTR('abcdef', 0, 3);                 -- ''
```

### TRIM

Removes leading and trailing whitespace, or any of the given characters, from a string.

```sql
TRIM([LEADING | TRAILING | BOTH] [characters FROM] string) → VARCHAR
TRIM(string [, characters]) → VARCHAR
```

```sql
SELECT TRIM('  hello  ');                    -- 'hello'
SELECT TRIM(BOTH '*' FROM '**hello**');      -- 'hello'
SELECT TRIM(LEADING '0' FROM '000123');      -- '123'
SELECT TRIM('xxhixyx', 'xy');                -- 'hi'
```

### LTRIM / RTRIM

Remove leading (`LTRIM`) or trailing (`RTRIM`) whitespace, or any of the given characters.

```sql
LTRIM(string [, characters]) → VARCHAR
RTRIM(string [, characters]) → VARCHAR
```

```sql
SELECT LTRIM('  hello');      -- 'hello'
SELECT RTRIM('hello!!', '!'); -- 'hello'
```

### CONCAT / `||`

Concatenates strings. Returns `NULL` if any argument is `NULL`.

```sql
CONCAT(string1, string2, ...) → VARCHAR
string1 || string2 → VARCHAR
binary1 || binary2 → VARBINARY
```

```sql
SELECT CONCAT('Hello', ' ', 'World');  -- 'Hello World'
SELECT 'Hello' || '!';                 -- 'Hello!'
```

### CONCAT_WS

Joins strings with a separator, **skipping** `NULL` arguments. Returns `NULL` only when the separator is `NULL`.

```sql
CONCAT_WS(separator, string1, ...) → VARCHAR
```

```sql
SELECT CONCAT_WS(',', 'a', NULL, 'b');  -- 'a,b'
```

### LENGTH

Returns the number of characters in a string.

```sql
LENGTH(string) → BIGINT
LENGTH(binary) → BIGINT   -- the number of bytes
```

```sql
SELECT LENGTH('hello');  -- 5
```

### REPLACE

Replaces all occurrences of `search` with `replacement`; the 2-argument form removes them.

```sql
REPLACE(string, search [, replacement]) → VARCHAR
```

```sql
SELECT REPLACE('hello world', 'world', 'there');  -- 'hello there'
SELECT REPLACE('a-b-c', '-');                     -- 'abc'
```

### POSITION / STRPOS

Return the 1-based character position of a substring, or `0` when absent. `STRPOS` takes an optional `instance` to find the n-th occurrence (must be positive).

```sql
POSITION(substring IN string) → BIGINT
STRPOS(string, substring [, instance]) → BIGINT
```

```sql
SELECT POSITION('world' IN 'hello world');  -- 7
SELECT STRPOS('high', 'ig');                -- 2
SELECT STRPOS('abcabc', 'bc', 2);           -- 5
```

### SPLIT

Splits a string into an array. With a `limit`, the last of at most that many elements holds the rest of the string. The delimiter must not be empty.

```sql
SPLIT(string, delimiter [, limit]) → ARRAY(VARCHAR)
```

```sql
SELECT SPLIT('a,b,c', ',');     -- {a,b,c}
SELECT SPLIT('a,b,c', ',', 2);  -- {a,"b,c"}
```

### SPLIT_PART

Splits `string` on `delimiter` and returns field `index` (1-based). Returns `NULL` when `index` exceeds the number of fields; `index` must be positive.

```sql
SPLIT_PART(string, delimiter, index) → VARCHAR
```

```sql
SELECT SPLIT_PART('a,b,c', ',', 2);  -- 'b'
SELECT SPLIT_PART('a,b,c', ',', 4);  -- NULL
```

### STARTS_WITH

Tests whether `string` starts with `prefix`.

```sql
STARTS_WITH(string, prefix) → BOOLEAN
```

```sql
SELECT STARTS_WITH('hello', 'he');  -- true
```

### REVERSE

Reverses the characters of a string.

```sql
REVERSE(string) → VARCHAR
REVERSE(binary) → VARBINARY
```

```sql
SELECT REVERSE('abc');  -- 'cba'
```

### LPAD / RPAD

Pad `string` on the left / right to `size` characters with `padstring` (repeated as needed). If `string` is longer than `size` it is truncated to `size` characters. `size` must be non-negative and `padstring` non-empty.

```sql
LPAD(string, size, padstring) → VARCHAR
RPAD(string, size, padstring) → VARCHAR
LPAD(binary, size, padbinary) → VARBINARY
RPAD(binary, size, padbinary) → VARBINARY
```

```sql
SELECT LPAD('42', 5, '0');     -- '00042'
SELECT RPAD('ab', 5, 'xy');    -- 'abxyx'
SELECT LPAD('hello', 3, '*');  -- 'hel'
```

### CHR / CODEPOINT

`CHR` returns the character for a Unicode code point; `CODEPOINT` returns the code point of a single-character string. Invalid input is an error.

```sql
CHR(n) → VARCHAR
CODEPOINT(string) → INTEGER
```

```sql
SELECT CHR(65);         -- 'A'
SELECT CODEPOINT('A');  -- 65
```

### TRANSLATE

Replaces each character of `source` that appears in `from` with the character at the same position in `to`. Characters of `from` without a counterpart in `to` are deleted.

```sql
TRANSLATE(source, from, to) → VARCHAR
```

```sql
SELECT TRANSLATE('abcd', 'abc', 'x');  -- 'xd'
```

### LEVENSHTEIN_DISTANCE / HAMMING_DISTANCE

Edit distance between two strings. `HAMMING_DISTANCE` requires strings of equal length.

```sql
LEVENSHTEIN_DISTANCE(string1, string2) → BIGINT
HAMMING_DISTANCE(string1, string2) → BIGINT
```

```sql
SELECT LEVENSHTEIN_DISTANCE('kitten', 'sitting');  -- 3
SELECT HAMMING_DISTANCE('abcde', 'abxdz');         -- 2
```

## Binary Functions

Conversions between `VARBINARY` and text. `CONCAT`, `LENGTH`, `SUBSTRING`, `REVERSE`, `LPAD` and `RPAD` also take a `VARBINARY`.

### TO_HEX / FROM_HEX

```sql
TO_HEX(binary) → VARCHAR
FROM_HEX(string) → VARBINARY   -- upper or lower case
```

```sql
SELECT TO_HEX(X'ff00ab');   -- 'FF00AB'
```

### TO_BASE64 / FROM_BASE64

`FROM_BASE64` also reads a text without its `=` padding.

```sql
TO_BASE64(binary) → VARCHAR
FROM_BASE64(string) → VARBINARY
```

```sql
SELECT TO_BASE64(X'ff00ab');  -- '/wCr'
```

### TO_UTF8 / FROM_UTF8

`FROM_UTF8` puts the character U+FFFD in place of each byte sequence that is not valid UTF-8; `CAST(binary AS VARCHAR)` does not read such a value.

```sql
TO_UTF8(string) → VARBINARY
FROM_UTF8(binary) → VARCHAR
```

```sql
SELECT TO_HEX(TO_UTF8('é'));   -- 'C3A9'
SELECT FROM_UTF8(X'c3a9');     -- 'é'
```

### MD5, SHA1, SHA256, SHA512, XXHASH64, CRC32

Hashes of bytes. They take a `VARBINARY` only: use `TO_UTF8` for a text. `MD5` differs from PostgreSQL's, which takes a text and gives the hexadecimal digits.

```sql
MD5(binary) → VARBINARY      SHA1(binary) → VARBINARY
SHA256(binary) → VARBINARY   SHA512(binary) → VARBINARY
XXHASH64(binary) → VARBINARY
CRC32(binary) → BIGINT
```

```sql
SELECT LOWER(TO_HEX(MD5(TO_UTF8('a'))));  -- '0cc175b9c0f1b6a831c399e269772661'
```

### HMAC_MD5, HMAC_SHA1, HMAC_SHA256, HMAC_SHA512

The HMAC of bytes under a key, which must not be empty.

```sql
HMAC_SHA256(binary, key) → VARBINARY
```

## URL Functions

### URL_EXTRACT_*

The parts of a URL, without their `%` escapes. A part that the URL does not have is an empty string, or `NULL` for the port. All give `NULL` for a text that is not a URL, for example one with a space. As in Trino, a host with an underscore or with letters outside ASCII is read as no host.

```sql
URL_EXTRACT_PROTOCOL(url) → VARCHAR
URL_EXTRACT_HOST(url) → VARCHAR
URL_EXTRACT_PORT(url) → BIGINT
URL_EXTRACT_PATH(url) → VARCHAR
URL_EXTRACT_QUERY(url) → VARCHAR
URL_EXTRACT_FRAGMENT(url) → VARCHAR
URL_EXTRACT_PARAMETER(url, name) → VARCHAR   -- the first of that name, or NULL
```

```sql
SELECT URL_EXTRACT_HOST('https://arneb.io:8443/docs?q=a%20b');            -- 'arneb.io'
SELECT URL_EXTRACT_PARAMETER('https://arneb.io:8443/docs?q=a%20b', 'q');  -- 'a b'
```

### URL_ENCODE / URL_DECODE

Escapes a text for use in a query, with `+` for a space, and the reverse.

```sql
SELECT URL_ENCODE('a b/c');    -- 'a+b%2Fc'
SELECT URL_DECODE('a+b%2Fc');  -- 'a b/c'
```

## Regular Expression Functions

Patterns use the Rust [`regex`](https://docs.rs/regex) syntax, which matches Trino's Java-style syntax for character classes, quantifiers, anchors, (named) groups and inline flags such as `(?i)`. Look-around and back-references are not supported.

### REGEXP_LIKE

Tests whether `pattern` matches anywhere in `string` (anchor with `^`/`$` for a full match).

```sql
REGEXP_LIKE(string, pattern) → BOOLEAN
```

```sql
SELECT * FROM users WHERE REGEXP_LIKE(email, '@example\.com$');
```

### REGEXP_EXTRACT

Returns the first match of `pattern` (or of capturing `group`); `NULL` when nothing matches.

```sql
REGEXP_EXTRACT(string, pattern [, group]) → VARCHAR
```

```sql
SELECT REGEXP_EXTRACT('1a 2b 14m', '\d+');               -- '1'
SELECT REGEXP_EXTRACT('1a 2b 14m', '(\d+)([a-z]+)', 2);  -- 'a'
```

### REGEXP_REPLACE

Replaces every match of `pattern` with `replacement` (default: remove matches). The replacement can reference groups as `$1` or `${name}`; write `\$` for a literal dollar sign.

```sql
REGEXP_REPLACE(string, pattern [, replacement]) → VARCHAR
```

```sql
SELECT REGEXP_REPLACE('1a 2b 14m', '\d+[ab] ');                 -- '14m'
SELECT REGEXP_REPLACE('1a 2b 14m', '(\d+)([ab]) ', '3c$2 ');    -- '3ca 3cb 14m'
```

### REGEXP_COUNT

Counts the matches of `pattern` in `string`.

```sql
REGEXP_COUNT(string, pattern) → BIGINT
```

```sql
SELECT REGEXP_COUNT('1a 2b 14m', '\d+');  -- 3
```

## Math Functions

### ABS

Returns the absolute value of a number. Integer and DECIMAL arguments keep their type, as in Trino; the absolute value of the smallest TINYINT, SMALLINT, INTEGER or BIGINT is out of range and an error.

```sql
ABS(number) → same type for an integer or DECIMAL, DOUBLE otherwise
```

```sql
SELECT ABS(-42);              -- 42
SELECT ABS(DECIMAL '-1.50');  -- 1.50 (DECIMAL(3,2))
```

### ROUND

Rounds a number to `d` decimal places (0 by default), half away from zero.

```sql
ROUND(number [, d]) → same type for an integer;
                      DECIMAL(p - s + min(s, 1), 0) for DECIMAL(p, s) without d,
                      DECIMAL(p + 1, s) with d; DOUBLE otherwise
```

For an integer, `d >= 0` returns the value unchanged and `d < 0` rounds to a multiple of `10^-d` exactly. A result outside the argument's type, or `d <= -19` (`10^-d` is beyond BIGINT), is an error, as in Trino. A NULL `d` gives NULL for an integer.

```sql
SELECT ROUND(3.14159, 2);  -- 3.14000 (DECIMAL(7,5))
SELECT ROUND(3.5);         -- 4 (DECIMAL(2,0))
SELECT ROUND(-25, -1);     -- -30 (BIGINT)
SELECT ROUND(CAST(125 AS TINYINT), -1);  -- error: 130 is out of range for tinyint
```

### CEIL / CEILING, FLOOR

Round up / down to the nearest integer.

```sql
CEIL(number) → same type for an integer, DECIMAL(p - s + min(s, 1), 0) for DECIMAL(p, s), DOUBLE otherwise
FLOOR(number) → same type for an integer, DECIMAL(p - s + min(s, 1), 0) for DECIMAL(p, s), DOUBLE otherwise
```

The DECIMAL result type has room for every result, so it cannot overflow.

```sql
SELECT CEIL(3.2);              -- 4 (DECIMAL(2,0))
SELECT FLOOR(-3.2);            -- -4 (DECIMAL(2,0))
SELECT CEIL(DOUBLE '3.2');     -- 4.0
```

### TRUNCATE

Rounds toward zero, optionally keeping `n` decimal places (negative `n` zeroes digits left of the decimal point).

```sql
TRUNCATE(number [, n]) → BIGINT for integer input, otherwise DOUBLE
```

```sql
SELECT TRUNCATE(-3.7);         -- -3.0
SELECT TRUNCATE(3.14159, 2);   -- 3.14
```

### MOD

Returns the remainder of a division, with the sign of the dividend. `MOD(a, b)` is the operator `a % b`: it has the same type, and the same exact result for integers and decimals.

```sql
MOD(dividend, divisor) → type of dividend % divisor
```

```sql
SELECT MOD(10, 3);     -- 1
SELECT MOD(-7, 4);     -- -3
SELECT MOD(7.25, 3);   -- 1.25
```

A divisor of zero is an error for integers and decimals, and gives `NaN` for `REAL` and `DOUBLE`.

### POWER / POW

Returns a number raised to a power.

```sql
POWER(base, exponent) → DOUBLE
```

```sql
SELECT POWER(2, 10);  -- 1024
```

### SQRT, CBRT, EXP, LN, LOG2, LOG10, LOG

Square / cube root, `e^x`, and logarithms. `LOG(b, x)` is the base-`b` logarithm of `x`. Out-of-domain input follows IEEE-754 like Trino: `SQRT(-1)` is `NaN`, `LN(0)` is `-Infinity`.

```sql
SQRT(x) → DOUBLE      CBRT(x) → DOUBLE      EXP(x) → DOUBLE
LN(x) → DOUBLE        LOG2(x) → DOUBLE      LOG10(x) → DOUBLE
LOG(b, x) → DOUBLE
```

```sql
SELECT SQRT(16), LOG10(1000), LOG(2, 8);  -- 4.0, 3.0, 3.0
```

### SIGN

Returns -1, 0 or 1 (`NaN` for `NaN`).

```sql
SIGN(x) → BIGINT for integer input, otherwise DOUBLE
```

### PI, E, NAN, INFINITY

Constants.

```sql
PI() → DOUBLE    E() → DOUBLE    NAN() → DOUBLE    INFINITY() → DOUBLE
```

### IS_NAN, IS_FINITE, IS_INFINITE

Floating-point classification.

```sql
IS_NAN(x) → BOOLEAN    IS_FINITE(x) → BOOLEAN    IS_INFINITE(x) → BOOLEAN
```

### RANDOM / RAND

`RANDOM()` returns a pseudo-random `DOUBLE` in `[0, 1)`, a new value per row. `RANDOM(n)` returns a pseudo-random `BIGINT` in `[0, n)`; `n` must be positive. Not cryptographically secure.

```sql
SELECT * FROM events WHERE RANDOM() < 0.01;  -- ~1% sample
```

### Trigonometric functions

All take and return `DOUBLE`, in radians.

```sql
SIN(x)  COS(x)  TAN(x)  ASIN(x)  ACOS(x)  ATAN(x)  ATAN2(y, x)
SINH(x) COSH(x) TANH(x)  DEGREES(x)  RADIANS(x)
```

### TO_BASE / FROM_BASE

An integer in the digits of another base, from 2 to 36, and the reverse.

```sql
TO_BASE(x, radix) → VARCHAR
FROM_BASE(string, radix) → BIGINT
```

```sql
SELECT TO_BASE(255, 16);      -- 'ff'
SELECT FROM_BASE('ff', 16);   -- 255
```

### WIDTH_BUCKET

Which of `n` buckets of the same width between two bounds holds `x`, counted from 1. A value before the first is in bucket 0, one past the last in `n + 1`. The form with an array of bounds is not available.

```sql
WIDTH_BUCKET(x, bound1, bound2, n) → BIGINT
```

```sql
SELECT WIDTH_BUCKET(5.35, 0.024, 10.06, 5);  -- 3
```

### Bitwise functions

On integers in two's complement. A shift keeps the type of `x` and drops the bits that do not fit; `BITWISE_RIGHT_SHIFT` fills with zeros and `BITWISE_RIGHT_SHIFT_ARITHMETIC` with the sign.

```sql
BITWISE_AND(x, y)  BITWISE_OR(x, y)  BITWISE_XOR(x, y)  BITWISE_NOT(x) → BIGINT
BITWISE_LEFT_SHIFT(x, shift)                  → type of x
BITWISE_RIGHT_SHIFT(x, shift)                 → type of x
BITWISE_RIGHT_SHIFT_ARITHMETIC(x, shift)      → type of x
BIT_COUNT(x, bits) → BIGINT   -- set bits of x as a number of 2 to 64 bits
```

```sql
SELECT BITWISE_AND(19, 25);          -- 17
SELECT BITWISE_LEFT_SHIFT(1, 2);     -- 4
SELECT BIT_COUNT(-7, 8);             -- 6
```

## Array and JSON Functions

The array and map functions follow Trino. `GENERATE_SUBSCRIPTS` and
`JSON_BUILD_OBJECT` exist mainly for PostgreSQL clients reading `pg_catalog`. Trino's JSON functions are [below](#json_extract).

| Function | Result |
|---|---|
| `ARRAY_AGG([DISTINCT] x [ORDER BY k [ASC\|DESC] [NULLS FIRST\|LAST], ...])` | The values of `x` in a group as an array, `NULL`s included. An empty input gives one `NULL` row (no `GROUP BY`). `DISTINCT` keeps each value once, `NULL` too, and allows only `x` in `ORDER BY`; it does not take `JSON`. |
| `BOOL_AND(b)` | `true` if every non-`NULL` value is true, `NULL` for no values. The counterpart of `BOOL_OR`. |
| `UNNEST(array)` | One row per element. For `FROM`, see [UNNEST in FROM](/sql/advanced#unnest-in-from). |
| `MAP_KEYS(map)`, `MAP_VALUES(map)` | The keys and the values of a map as arrays, both in the same order. |
| `ARRAY_JOIN(array, delimiter [, null_text])` | The elements of an array of `VARCHAR` as one string. `NULL` elements are left out, or written as `null_text`. |
| `MAP_ENTRIES(map)` | The entries as an array of structs with the fields `key` and `value`. |
| `CARDINALITY(x)` | The number of elements of an array, or entries of a map. |
| `ELEMENT_AT(array, n)` | The element at `n`, from 1; a negative `n` counts from the end. `NULL` past the ends, an error for 0. |
| `ELEMENT_AT(map, key)` | The value of `key`, or `NULL`. The same as `map[key]`. |
| `CONTAINS(array, x)` | Whether an element equals `x`. `NULL` when none does but one is `NULL`. |
| `ARRAY_POSITION(array, x)` | The position of the first element equal to `x`, from 1, or 0. |
| `ARRAY_DISTINCT(array)` | The array without repeated elements. |
| `ARRAY_SORT(array)` | The elements in ascending order, `NULL`s last. No comparison function. |
| `ARRAY_MAX(array)`, `ARRAY_MIN(array)` | The largest and smallest element. `NULL` when an element is `NULL`; `NaN` only when all are. |
| `SLICE(array, start, length)` | Up to `length` elements from `start`, which counts from the end when negative. |
| `SEQUENCE(start, stop [, step])` | The integers from `start` to `stop`, or the days between two dates (without a step). At most 10,000. |
| `GENERATE_SUBSCRIPTS(array, 1)` | One row per index, from 1. Only dimension 1. |
| `JSON_BUILD_OBJECT(k1, v1, k2, v2, ...)` | A JSON object as text, e.g. `{"a" : 1, "b" : "x"}` (PostgreSQL's spacing). An odd argument count is a planning error. |

```sql
SELECT n_regionkey, array_agg(n_name ORDER BY n_name) FROM nation GROUP BY 1;
SELECT r, unnest(a), generate_subscripts(a, 1) FROM (SELECT 1 r, ARRAY[10, 20] a) s;
```

Rules and limits:
- `array_agg` is the only aggregate that accepts `ORDER BY`, and the
  [percentiles](#ordered-set-aggregates) and
  [`LISTAGG`](/sql/advanced#aggregate-functions) the only ones that accept
  `WITHIN GROUP`. Every aggregate but the percentiles takes
  [`FILTER (WHERE ...)`](/sql/advanced#filter). `array_agg` runs in a single phase
  (no partial aggregation on workers), and fails at run time over `smallint`,
  `tinyint`, `bytea` and `decimal64` values.
- In a `SELECT` list, `UNNEST` and `GENERATE_SUBSCRIPTS` are accepted only as
  whole items, not nested in another expression, and an argument with no type
  (a bare `NULL`) is refused. Several in one `SELECT` zip by position and
  pad the shorter ones with `NULL`; a `NULL` or empty array yields no rows.
- `CONTAINS`, `ARRAY_POSITION`, `ARRAY_DISTINCT`, `ARRAY_SORT`, `ARRAY_MAX` and
  `ARRAY_MIN` refuse arrays whose elements are or contain maps or `JSON`.
- `JSON_BUILD_OBJECT` returns text, not the `JSON` type; its text can be
  given to the functions below.
- A `smallint` column compared with a literal is widened to a wider integer,
  so the comparison is not pushed into the connector.

### JSON_EXTRACT

The value at a path in a JSON document, as `JSON`. A path that leads nowhere
gives `NULL`, and so does text that is not JSON.

```sql
JSON_EXTRACT(json, path) → JSON          -- json: VARCHAR or JSON
JSON_EXTRACT_SCALAR(json, path) → VARCHAR
JSON_PARSE(varchar) → JSON
JSON_FORMAT(json) → VARCHAR
```

```sql
SELECT json_extract(payload, '$.user') FROM events;             -- {"id":7,"name":"Ann"}
SELECT json_extract_scalar(payload, '$.user.name') FROM events; -- Ann
SELECT CAST(json_extract(payload, '$.items[0].price') AS DOUBLE) FROM events;
```

- `JSON_EXTRACT_SCALAR` returns a string without its quotes, and a number or
  boolean as text. It gives `NULL` for an object, an array or JSON `null`.
- `JSON_PARSE` fails on text that is not JSON; wrap it in [`TRY`](#try) to get
  `NULL`. `JSON_FORMAT` is its counterpart, without spaces.
- A path is `$` followed by `.name`, `["name"]` or `[index]` steps, counted
  from 0. Any other path is an error.
- `CAST` from `JSON` reads the value, so the JSON string `"12"` becomes `12` as
  `BIGINT` and `x` without quotes as `VARCHAR`. The targets are `VARCHAR`,
  the integer types, `REAL`, `DOUBLE`, `DECIMAL`, `BOOLEAN` and `DATE`. An
  object or array casts to none of them; use `JSON_FORMAT`.
- `CAST` to `JSON` takes numbers, booleans, dates, timestamps, and arrays, maps
  and structs of these and of text: `CAST(ARRAY['a', NULL] AS JSON)` is
  `["a",null]`. A struct becomes an object with the names of its fields, and a
  map one with its keys sorted. Text on its own is refused, because Trino makes a
  JSON string of it and PostgreSQL parses it: use `JSON_PARSE`.
- `=`, `<>`, `IN` (a list or a subquery), `CASE x WHEN`, joins, `PARTITION BY`
  and `COUNT(DISTINCT ...)` compare values: `1` equals `1.0`, and the order of
  an object's keys does not count.
- `JSON` values have no order: `<`, `BETWEEN`, `ORDER BY`, `MIN`, `MAX`,
  `GREATEST` and `LEAST` are refused. Cast them, or use `JSON_EXTRACT_SCALAR`.
- PostgreSQL clients see the type `json`, and Trino clients `json`.

Limits:
- `GROUP BY`, `SELECT DISTINCT`, `UNION`, `INTERSECT` and `EXCEPT` on a `JSON`
  value compare its text, unlike `=` and unlike Trino: `1` and `1.0` are two
  groups, and `SELECT json_parse('1') EXCEPT SELECT json_parse('1.0')` returns
  a row. Use `JSON_EXTRACT_SCALAR` or a cast there instead.
- `JSON '...'` literals, casts from `JSON` to arrays, and `JSON` columns in
  `CREATE TABLE` are not available.

## Ordered-Set Aggregates

| Function | Result |
|---|---|
| `PERCENTILE_CONT(f) WITHIN GROUP (ORDER BY x [ASC\|DESC])` | The value at fraction `f` of the ordered `x` values, interpolated linearly between the two nearest values. `DOUBLE`. `x` must be numeric. |
| `PERCENTILE_DISC(f) WITHIN GROUP (ORDER BY x [ASC\|DESC])` | The first `x` value whose position in the ordered values reaches fraction `f`. The type of `x`, which may be any orderable type, such as a date. |

```sql
SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY o_totalprice) AS median FROM orders;
SELECT o_orderstatus,
       percentile_disc(0.9) WITHIN GROUP (ORDER BY o_totalprice)
FROM orders GROUP BY o_orderstatus;
```

These are PostgreSQL's ordered-set aggregates, which Metabase's "Median" and
"Percentile" use. [`APPROX_PERCENTILE`](/sql/advanced#approx_percentile) needs less memory; these
are exact.

- `NULL` values of `x` are skipped. A group with no non-`NULL` value gives
  `NULL`.
- `DESC` reverses the order, so `percentile_cont(0.25) … DESC` is the 75th
  percentile.
- `f` must be a numeric literal between 0 and 1. A parameter, an expression,
  a `NULL` or an array of fractions is refused. `DISTINCT`, `FILTER` and
  `OVER` are refused.
- They run in a single phase (no partial aggregation on workers) and buffer
  every value of a group, like `array_agg`, and like it they fail at run time
  over `bytea` and `decimal64` values.
- Known gap: the buffered values are not counted against the query memory
  limit, so a large ungrouped percentile (all values on one node) can
  exhaust memory instead of failing with a memory-limit error.

## Date and Time Functions

DATE values are days since 1970-01-01. TIMESTAMP values returned by these functions have microsecond precision and no time zone. Arneb does not yet have a session time zone: all functions behave as if the Trino session time zone were UTC.

### CURRENT_DATE / NOW

`CURRENT_DATE` returns today's date; `NOW()` (aliases `CURRENT_TIMESTAMP`, `LOCALTIMESTAMP`) returns the current timestamp.

```sql
CURRENT_DATE → DATE
NOW() → TIMESTAMP
```

### CURRENT_CATALOG / CURRENT_SCHEMA

The session's default catalog and schema (Trino's `X-Trino-Catalog` /
`X-Trino-Schema`, or the server defaults). Written without parentheses, as in
Trino; the planner replaces them with the value. As in Trino and
PostgreSQL, the bare keyword is always the function, even beside a column of
the same name; quote the name (`"current_schema"`) or qualify it
(`t.current_schema`) to read the column. Over pgwire the planner also
replaces `current_schema()`,
`current_database()` (the session's catalog), and `current_user`,
`session_user` and `current_role` (the connection's user).
`current_schema()`, `current_database()` and `version()` also work in `FROM`,
as in PostgreSQL: `SELECT * FROM current_schema()` returns one row.

```sql
current_catalog → VARCHAR
current_schema → VARCHAR
```

### EXTRACT

Extracts a field from a date or timestamp.

```sql
EXTRACT(field FROM source) → BIGINT
```

Supported fields: `YEAR`, `QUARTER`, `MONTH`, `WEEK` (ISO week), `DAY`, `DOW`/`DAY_OF_WEEK` (ISO: Monday = 1 … Sunday = 7), `DOY`/`DAY_OF_YEAR`, `YOW`/`YEAR_OF_WEEK` (ISO week-year), `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND`. Time fields of a DATE are 0.

```sql
SELECT EXTRACT(YEAR FROM DATE '2024-06-15');   -- 2024
SELECT EXTRACT(DOW FROM DATE '2024-07-04');    -- 4 (Thursday)
SELECT EXTRACT(HOUR FROM TIMESTAMP '2024-06-15 10:30:00');  -- 10
```

### YEAR, QUARTER, MONTH, WEEK, DAY, DAY_OF_WEEK, DAY_OF_YEAR, YEAR_OF_WEEK, HOUR, MINUTE, SECOND, MILLISECOND

Shorthand for the matching `EXTRACT` field. Aliases: `WEEK_OF_YEAR`, `DAY_OF_MONTH`, `DOW`, `DOY`, `YOW`.

```sql
YEAR(x) → BIGINT   ...   MILLISECOND(x) → BIGINT
```

```sql
SELECT YEAR(o_orderdate), COUNT(*) FROM orders GROUP BY YEAR(o_orderdate);
```

### DATE_TRUNC

Truncates a date or timestamp to the given unit. Returns the same type as its input.

```sql
DATE_TRUNC(unit, x) → same type as x
```

Units: `millisecond`, `second`, `minute`, `hour` (timestamps only), `day`, `week` (ISO, Monday), `month`, `quarter`, `year`.

```sql
SELECT DATE_TRUNC('month', DATE '2024-06-15');                  -- 2024-06-01
SELECT DATE_TRUNC('hour', TIMESTAMP '2024-06-15 10:30:45');     -- 2024-06-15 10:00:00
```

### DATE_ADD

Adds `value` units to a date or timestamp (negative values subtract). Month-based units clamp to the end of the month. DATE inputs accept only `day` and larger units.

```sql
DATE_ADD(unit, value, x) → same type as x
```

```sql
SELECT DATE_ADD('month', 1, DATE '2024-01-31');   -- 2024-02-29
SELECT DATE_ADD('day', -7, CURRENT_DATE);
SELECT DATE_ADD('hour', 3, TIMESTAMP '2024-01-31 22:00:00');  -- 2024-02-01 01:00:00
```

### DATE_DIFF

Number of whole `unit`s from `a` to `b` (negative when `b` is earlier), truncated toward zero. Month-based units count calendar months (`2024-01-31` → `2024-02-29` is 1 month).

```sql
DATE_DIFF(unit, a, b) → BIGINT
```

```sql
SELECT DATE_DIFF('day', DATE '2024-01-01', DATE '2024-03-01');   -- 60
SELECT DATE_DIFF('month', DATE '2024-01-31', DATE '2024-02-29'); -- 1
```

### LAST_DAY_OF_MONTH

```sql
LAST_DAY_OF_MONTH(x) → DATE
```

```sql
SELECT LAST_DAY_OF_MONTH(DATE '2024-02-10');  -- 2024-02-29
```

### DATE

Converts a VARCHAR (`'YYYY-MM-DD'`) or TIMESTAMP to a DATE; same as `CAST(x AS DATE)`.

```sql
DATE(x) → DATE
```

### FROM_UNIXTIME / TO_UNIXTIME

Convert between Unix epoch seconds (with fraction) and timestamps.

```sql
FROM_UNIXTIME(seconds) → TIMESTAMP
TO_UNIXTIME(timestamp) → DOUBLE
```

```sql
SELECT FROM_UNIXTIME(0);                            -- 1970-01-01 00:00:00
SELECT TO_UNIXTIME(TIMESTAMP '1970-01-02 00:00:00');  -- 86400.0
```

### DATE_FORMAT / DATE_PARSE

Format and parse timestamps with MySQL-style specifiers.

```sql
DATE_FORMAT(timestamp, format) → VARCHAR
DATE_PARSE(string, format) → TIMESTAMP
```

| Specifier | Meaning | Specifier | Meaning |
|---|---|---|---|
| `%Y` | Year, 4 digits | `%y` | Year, 2 digits |
| `%m` | Month `01`–`12` | `%c` | Month `1`–`12` |
| `%M` | Month name (`January`) | `%b` | Abbreviated month (`Jan`) |
| `%d` | Day `01`–`31` | `%e` | Day `1`–`31` |
| `%D` | Day with suffix (`1st`; format only) | `%j` | Day of year `001`–`366` |
| `%H` | Hour `00`–`23` | `%k` | Hour `0`–`23` |
| `%h`, `%I` | Hour `01`–`12` | `%l` | Hour `1`–`12` |
| `%i` | Minutes `00`–`59` | `%S`, `%s` | Seconds `00`–`59` |
| `%f` | Microseconds `000000`–`999999` | `%p` | `AM` / `PM` |
| `%T` | `%H:%i:%s` | `%r` | `%h:%i:%s %p` |
| `%W` | Weekday name (`Sunday`) | `%a` | Abbreviated weekday (`Sun`) |
| `%v` | ISO week `01`–`53` | `%x` | ISO week-year |
| `%%` | Literal `%` | | |

`%U`, `%u`, `%V`, `%w`, `%X` are not supported (Trino rejects them too). For `DATE_PARSE`, fields missing from the format default to `1970-01-01 00:00:00`; input that does not match is an error (wrap in `TRY` to get `NULL`).

```sql
SELECT DATE_FORMAT(TIMESTAMP '2024-03-01 15:04:05', '%Y-%m-%d %H:%i:%s');  -- '2024-03-01 15:04:05'
SELECT DATE_FORMAT(TIMESTAMP '2024-03-01 15:04:05', '%W, %M %D %Y');       -- 'Friday, March 1st 2024'
SELECT DATE_PARSE('03/15/2024 07:05 PM', '%m/%d/%Y %h:%i %p');              -- 2024-03-15 19:05:00
```

### FORMAT_DATETIME

Formats a timestamp with a [Joda-Time](https://www.joda.org/joda-time/apidocs/org/joda/time/format/DateTimeFormat.html) pattern.

```sql
FORMAT_DATETIME(timestamp, format) → VARCHAR
```

Supported letters: `yyyy`/`yy` (year), `xxxx` (ISO week-year), `M`/`MM`/`MMM`/`MMMM` (month), `d`/`dd`, `D`/`DDD` (day of year), `H`/`HH`, `h`/`hh`, `m`/`mm`, `s`/`ss`, `S`…`SSSSSSSSS` (fraction of second), `a` (AM/PM), `E`/`EEE` and `EEEE` (weekday), `e` (ISO day of week), `w`/`ww` (ISO week), `Z` (`+0000`), `z` (`UTC`), and `'quoted literals'`.

```sql
SELECT FORMAT_DATETIME(TIMESTAMP '2024-03-01 15:04:05', 'yyyy-MM-dd''T''HH:mm:ss');  -- '2024-03-01T15:04:05'
SELECT FORMAT_DATETIME(TIMESTAMP '2024-03-01 15:04:05', 'EEE, d MMM yyyy');          -- 'Fri, 1 Mar 2024'
```

### TO_ISO8601

A date or timestamp in ISO 8601 format. A timestamp has all digits of its type, six for most; one with a time zone is written in UTC, with `Z`.

```sql
TO_ISO8601(date_or_timestamp) → VARCHAR
```

```sql
SELECT TO_ISO8601(DATE '2024-03-01');                -- '2024-03-01'
SELECT TO_ISO8601(TIMESTAMP '2024-03-01 15:04:05');  -- '2024-03-01T15:04:05.000000'
```

### FROM_ISO8601_DATE

Reads a calendar date, a week date or an ordinal date. What is left out is 1.

```sql
FROM_ISO8601_DATE(string) → DATE
```

```sql
SELECT FROM_ISO8601_DATE('2020-05-11');  -- 2020-05-11
SELECT FROM_ISO8601_DATE('2020-W10');    -- 2020-03-02
SELECT FROM_ISO8601_DATE('2020-123');    -- 2020-05-02
```

## PostgreSQL Catalog Functions

PostgreSQL clients call these while reading `pg_catalog` over pgwire (see
[Client Compatibility](/guide/clients)). A `pg_catalog.` qualifier is
accepted on any function name.

| Function | Result |
|---|---|
| `FORMAT_TYPE(type_oid, typmod)` | The SQL name of a type, such as `integer`, `numeric(12,2)` or `character varying`. `???` for an unknown oid. |
| `PG_GET_USERBYID(role_oid)` | `arneb`, the role that owns every object. `unknown (OID=n)` for any other oid. |
| `VERSION()` | A `varchar` starting with `PostgreSQL` and the version reported by `SHOW server_version`, followed by the platform and Arneb version. |
| `PG_TABLE_IS_VISIBLE(oid)` | `true` |
| `PG_GET_PARTKEYDEF(oid)` | `NULL`, as the catalog exposes no PostgreSQL partition keys. `pg_class.relpartbound` is also `NULL`. |
| `PG_TABLE_SIZE(oid)` | `NULL` of type `bigint`. Arneb has no PostgreSQL storage size for these tables, so psql leaves the size blank in `\dt+`. |
| `PG_SIZE_PRETTY(bytes)` | Formats a `bigint` byte count using PostgreSQL 14 units from bytes to TB. For example, `10240` returns `10 kB`. |
| `PG_IS_OTHER_TEMP_SCHEMA(oid)` | `false` |
| `OBJ_DESCRIPTION(oid[, catalog])`, `COL_DESCRIPTION(oid, column)` | `NULL`, because Arneb stores no comments. |
| `CURRENT_SCHEMAS(include_implicit)` | The session's search path as a `varchar` array, with `pg_catalog` first when the argument is true: `{pg_catalog,default}` and `{default}` for the default schema. |
| `FORMAT(template, arg, ...)` | `template` with each `%s` replaced by the next argument's text (`NULL` gives an empty string), each `%I` by the argument quoted as an identifier when it needs quoting (`format('%I', 'Mixed Case')` is `"Mixed Case"`; a `NULL` is an error), each `%L` by the argument as a quoted literal (`NULL` gives `NULL`), and `%%` by `%`. Too few arguments is an error. Positions (`%1$s`) and widths (`%10s`) are refused. Arguments are converted with `CAST(... AS VARCHAR)`, so a boolean prints `true`, not PostgreSQL's `t`. |
| `CURRENT_SETTING(name[, missing_ok])` | The value of a fixed set of static settings (the ones `SHOW` answers, such as `server_version` and `standard_conforming_strings`). An unknown name is an error, or `NULL` when `missing_ok` is true; `search_path` is per session, so use `SHOW search_path`. |
| `PG_GET_INDEXDEF(oid[, column, pretty])` | `NULL`, because Arneb has no indexes. |
| `TO_REGTYPE(name)` | The oid of a built-in type, by `typname` (`int4`) or SQL name (`integer`). `NULL` when there is none. |

`'name'::regclass` (or `CAST('name' AS REGCLASS)`) is the oid that
`pg_class` reports for that relation:
- An unqualified name is looked up first among PostgreSQL's system
  relations, then in the session's schema.
- A string literal is resolved at plan time; a `text` or column argument is resolved at run time, and a name no relation has fails there, as in PostgreSQL. `CAST(oid_column AS text)` on a `regclass` gives the relation's name.
- Unlike PostgreSQL, the relation does not have to exist.

`SHOW default_table_access_method` answers `heap`. `pg_inherits` is an empty table.

`'int4'::regtype` is the type's oid. A `regtype` cast of an oid column,
such as `atttypid::regtype`, gives the type's name, as `FORMAT_TYPE` does.
`CAST(x AS oid)` is a `BIGINT` cast.

`x LIKE pattern ESCAPE 'c'` treats `c` as the escape character. Without
`ESCAPE`, `\` escapes `%`, `_` and itself, as in PostgreSQL.

## Differences from Trino

- **Time zones**: there is no session time zone. `NOW()`/`CURRENT_TIMESTAMP` and `FROM_UNIXTIME` return a zone-less `TIMESTAMP` holding UTC time, where Trino returns `TIMESTAMP WITH TIME ZONE` in the session zone. `NOW()` is read once per batch rather than once per query.
- **Regular expressions** use the Rust `regex` engine: no look-around or back-references, and matching is always linear-time.
- **`TYPEOF`** gives the type Arneb uses, which for a literal can differ from Trino: `1` is `bigint` (Trino: `integer`), `'abc'` is `varchar` without its length, and a timestamp literal is `timestamp(6)`. Functions whose result depends on the type follow it: `BITWISE_LEFT_SHIFT(1, 40)` is 1099511627776 (Trino: 0), and `TO_ISO8601` of a timestamp literal has six digits after the seconds.
- **Decimal results**: `SIGN`, `TRUNCATE` and the transcendental functions return `DOUBLE` for `DECIMAL` input (Trino returns `DECIMAL` for `SIGN`/`TRUNCATE`). `RANDOM(n)` always returns `BIGINT`.
- **Time fields of a DATE** (`HOUR(date)`, ...) return 0 instead of failing analysis.
- **`TRY`** turns every evaluation error into `NULL`; Trino only catches a fixed set of error codes (in practice the same ones scalar evaluation raises).
- **`GREATEST`/`LEAST` with `NaN`** use IEEE total order (`NaN` is the largest value).
- **`FORMAT_DATETIME`** fraction widths other than 3, 6 or 9 `S` letters round up to the next of those widths.
- Not yet available: `LEFT`/`RIGHT` (not Trino functions either), the replacement argument of `FROM_UTF8`, `MURMUR3` and `SPOOKY_HASH_V2_*`, `FROM_ISO8601_TIMESTAMP`, `REGEXP_EXTRACT_ALL` and other array functions beyond those above, `AT TIME ZONE`, an `INTERVAL` type (intervals work only in date and timestamp arithmetic, see [Expressions](/sql/expressions#dates-timestamps-and-intervals)), other JSON functions (`JSON_ARRAY_LENGTH`, `JSON_VALUE`, ...).
