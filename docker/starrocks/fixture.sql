-- Fixture for Arneb's mysql connector against StarRocks
-- (crates/mysql/tests/compat.rs), loaded by the `starrocks-seed` service.
-- docker/doris/fixture.sql is the same with Doris's syntax.
--
--   arneb_test.agg        filters, aggregates and TopN; NULLs in every column
--                         and strings that differ in case, accents and
--                         trailing spaces
--   arneb_test.all_types  every mapped type, and types that cannot be read
--   arneb_test.agg_view   a view
--
-- Loading it again changes nothing: the tables have keys.
CREATE DATABASE IF NOT EXISTS arneb_test;

CREATE TABLE IF NOT EXISTS arneb_test.agg (
  id     int NOT NULL,
  grp    int,
  tiny   tinyint,
  flag   boolean,
  amount decimal(10,2),
  wide   decimal(30,4),
  big    bigint,
  dbl    double,
  d      date,
  dt     datetime,
  s      varchar(20),
  c      char(5)
) PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 2
PROPERTIES ("replication_num" = "1");

INSERT INTO arneb_test.agg VALUES
  (1, 1, -5, true, 1.50, 1.5, 10, 0.5, '2024-01-01', '2024-01-01 10:00:00.000001', 'b', 'b'),
  (2, 1, 7, false, -2.25, -2.25, -3, 1.25, '2023-12-31', '2023-12-31 23:59:59.999999', 'B', 'B'),
  (3, 2, NULL, true, 100.00, 12345678901234567890.1234, NULL, NULL, '1999-05-05', NULL, 'b ', 'b '),
  (4, 2, 127, NULL, NULL, NULL, 5, 2.5, NULL, '2000-02-29 00:00:00', 'à', 'à'),
  (5, NULL, -128, true, 0.01, 0.0001, 0, -1.0, '2024-01-01', '2024-01-01 10:00:00.000001', NULL, NULL),
  (6, NULL, 0, NULL, 3.33, 3.33, 9, 3.0, '2010-10-10', '1990-01-01 00:00:00', 'a', 'a'),
  (7, 3, 1, false, 3.33, 3.3300, 1, 0.1, '2010-10-10', '2010-10-10 10:10:10', 'A', 'A'),
  (8, 3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '', ''),
  (9, 4, 2, true, 9.99, 9.99, 9223372036854775807, 0.2, '2020-02-02', '2020-02-02 02:02:02', 'z', 'z'),
  (10, 4, 3, true, -0.01, -0.01, -9223372036854775807, 0.3, '2020-02-03', '2020-02-03 03:03:03', '100%', 'Z'),
  (11, 1, 4, false, 0.00, 0, 4, 0.4, '2021-01-01', '2021-01-01 00:00:00', 'b', 'b'),
  (12, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'a_c', NULL),
  (13, 6, 5, true, 5.00, 5, 6, 0.6, '1000-01-01', '9999-12-31 23:59:59', '日本', '日');

CREATE TABLE IF NOT EXISTS arneb_test.all_types (
  id         int NOT NULL,
  c_bool     boolean,
  c_tiny     tinyint,
  c_small    smallint,
  c_int      int,
  c_big      bigint,
  c_float    float,
  c_double   double,
  c_dec      decimal(15,2),
  c_dec38    decimal(38,10),
  c_char     char(5),
  c_varchar  varchar(20),
  c_string   string,
  c_json     json,
  c_binary   varbinary,
  c_date     date,
  c_datetime datetime,
  c_large    largeint,
  c_array    array<int>,
  c_map      map<int, string>,
  c_struct   struct<a int, b string>
) PRIMARY KEY (id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");

INSERT INTO arneb_test.all_types VALUES
  (1, true, -128, -32768, 2147483647, -9223372036854775808, 1.5, -2.25,
   1234567890123.45, 1234567890123456789012345678.0123456789, 'ab', 'O''Brien', 'naïve ✓',
   parse_json('{"k": 1}'), to_binary('DEADBEEF', 'hex'), '1998-09-02', '2001-02-03 04:05:06.789012',
   170141183460469231731687303715884105727, [1, 2], map{1: 'x'}, row(1, 'x')),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL);

CREATE VIEW IF NOT EXISTS arneb_test.agg_view AS SELECT id, s FROM arneb_test.agg WHERE grp = 1;
