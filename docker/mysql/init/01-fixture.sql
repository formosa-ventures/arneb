-- Fixture for Arneb's mysql connector (crates/mysql).
-- Loaded once by the mysql image (as root) on an empty data volume.
--
--   tpch.region / tpch.nation  TPC-H tiny rows, standard prefixed names
--   arneb_test.all_types       every mapped type, plus a NULL row and an
--                              unsupported (TIME) column
--   arneb_test.keyed           200,000 rows with a bigint primary key, so
--                              the connector splits it into key ranges
--   arneb_test.collations      the same strings under a case-insensitive,
--                              a PAD SPACE binary and a NO PAD binary
--                              collation (only the last is pushed down)
--   arneb_test.MixedCase       case-sensitive name resolution
--   arneb_test.agg             aggregate and TopN pushdown
--   arneb_test.long_strings    strings longer than MySQL's sort key
--   arneb_test.keyed_view      a view

-- The entrypoint's client reads this file as latin1 otherwise.
SET NAMES utf8mb4;

-- The `arneb` user (created by the image from MYSQL_USER) reads every
-- database, and the TPC-H seed creates `tpch_mixed` through Trino.
GRANT ALL PRIVILEGES ON *.* TO 'arneb'@'%';
FLUSH PRIVILEGES;

CREATE DATABASE tpch;

CREATE TABLE tpch.region (
  r_regionkey integer PRIMARY KEY,
  r_name      char(25) NOT NULL,
  r_comment   varchar(152)
);

CREATE TABLE tpch.nation (
  n_nationkey integer PRIMARY KEY,
  n_name      char(25) NOT NULL,
  n_regionkey integer NOT NULL,
  n_comment   varchar(152)
);

INSERT INTO tpch.region VALUES
  (0, 'AFRICA', 'lar deposits. blithely final packages cajole. regular waters are final requests. regular accounts are according to '),
  (1, 'AMERICA', 'hs use ironic, even requests. s'),
  (2, 'ASIA', 'ges. thinly even pinto beans ca'),
  (3, 'EUROPE', 'ly final courts cajole furiously final excuse'),
  (4, 'MIDDLE EAST', 'uickly special accounts cajole carefully blithely close requests. carefully final asymptotes haggle furiousl');

INSERT INTO tpch.nation VALUES
  (0, 'ALGERIA', 0, ' haggle. carefully final deposits detect slyly agai'),
  (1, 'ARGENTINA', 1, 'al foxes promise slyly according to the regular accounts. bold requests alon'),
  (2, 'BRAZIL', 1, 'y alongside of the pending deposits. carefully special packages are about the ironic forges. slyly special '),
  (3, 'CANADA', 1, 'eas hang ironic, silent packages. slyly regular packages are furiously over the tithes. fluffily bold'),
  (4, 'EGYPT', 4, 'y above the carefully unusual theodolites. final dugouts are quickly across the furiously regular d'),
  (5, 'ETHIOPIA', 0, 'ven packages wake quickly. regu'),
  (6, 'FRANCE', 3, 'refully final requests. regular, ironi'),
  (7, 'GERMANY', 3, 'l platelets. regular accounts x-ray: unusual, regular acco'),
  (8, 'INDIA', 2, 'ss excuses cajole slyly across the packages. deposits print aroun'),
  (9, 'INDONESIA', 2, ' slyly express asymptotes. regular deposits haggle slyly. carefully ironic hockey players sleep blithely. carefull'),
  (10, 'IRAN', 4, 'efully alongside of the slyly final dependencies. '),
  (11, 'IRAQ', 4, 'nic deposits boost atop the quickly final requests? quickly regula'),
  (12, 'JAPAN', 2, 'ously. final, express gifts cajole a'),
  (13, 'JORDAN', 4, 'ic deposits are blithely about the carefully regular pa'),
  (14, 'KENYA', 0, ' pending excuses haggle furiously deposits. pending, express pinto beans wake fluffily past t'),
  (15, 'MOROCCO', 0, 'rns. blithely bold courts among the closely regular packages use furiously bold platelets?'),
  (16, 'MOZAMBIQUE', 0, 's. ironic, unusual asymptotes wake blithely r'),
  (17, 'PERU', 1, 'platelets. blithely pending dependencies use fluffily across the even pinto beans. carefully silent accoun'),
  (18, 'CHINA', 2, 'c dependencies. furiously express notornis sleep slyly regular accounts. ideas sleep. depos'),
  (19, 'ROMANIA', 3, 'ular asymptotes are about the furious multipliers. express dependencies nag above the ironically ironic account'),
  (20, 'SAUDI ARABIA', 4, 'ts. silent requests haggle. closely express packages sleep across the blithely'),
  (21, 'VIETNAM', 2, 'hely enticingly express accounts. even, final '),
  (22, 'RUSSIA', 3, ' requests against the platelets use never according to the quickly regular pint'),
  (23, 'UNITED KINGDOM', 3, 'eans boost carefully special requests. accounts are. carefull'),
  (24, 'UNITED STATES', 1, 'y final packages. slow foxes cajole quickly. quickly silent platelets breach ironic accounts. unusual pinto be');

CREATE DATABASE arneb_test;

CREATE TABLE arneb_test.all_types (
  id          integer PRIMARY KEY,
  c_bool      boolean,
  c_tiny      tinyint,
  c_utiny     tinyint unsigned,
  c_small     smallint,
  c_usmall    smallint unsigned,
  c_medium    mediumint,
  c_int       integer,
  c_uint      integer unsigned,
  c_big       bigint,
  c_ubig      bigint unsigned,
  c_float     float,
  c_double    double,
  c_dec       decimal(15,2),
  c_char      char(5),
  c_varchar   varchar(20),
  c_text      text,
  c_enum      enum('small', 'large'),
  c_json      json,
  c_bit       bit(1),
  c_binary    varbinary(8),
  c_blob      blob,
  c_date      date,
  c_datetime  datetime(6),
  c_timestamp timestamp(6) NULL,
  c_time      time
);

-- Inserted with the session in UTC, so c_timestamp holds the instants
-- written here.
SET time_zone = '+00:00';
INSERT INTO arneb_test.all_types VALUES
  (1, true, -128, 255, -32768, 65535, -8388608, 2147483647, 4294967295,
   -9223372036854775808, 18446744073709551615, 1.5, -2.25, 1234567890123.45,
   'ab', 'O''Brien', 'line1', 'large', '{"k": 1}', b'1', X'DEADBEEF', X'00FF',
   DATE '1998-09-02', TIMESTAMP '2001-02-03 04:05:06.789012',
   TIMESTAMP '2001-02-03 02:05:06', '12:34:56'),
  (2, false, 127, 0, 32767, 0, 8388607, -2147483648, 0,
   9223372036854775807, 0, -0.5, 1e300, -0.05,
   'abcde', '', 'naïve ✓', 'small', '[]', b'0', X'', X'',
   DATE '1000-01-01', TIMESTAMP '1969-12-31 23:59:59.999999',
   TIMESTAMP '1970-01-01 00:00:01', '-01:00:00'),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE arneb_test.keyed (
  id     bigint PRIMARY KEY,
  grp    integer NOT NULL,
  label  varchar(16) NOT NULL,
  amount decimal(12,2) NOT NULL
);

SET SESSION cte_max_recursion_depth = 200000;
INSERT INTO arneb_test.keyed
WITH RECURSIVE seq (g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM seq WHERE g < 200000)
SELECT g, g % 7, CONCAT('label-', g % 100), (g % 10000) / 100.0 FROM seq;

CREATE TABLE arneb_test.collations (
  id     integer PRIMARY KEY,
  ci     varchar(10) COLLATE utf8mb4_0900_ai_ci,
  padbin varchar(10) COLLATE utf8mb4_bin,
  exact  varchar(10) COLLATE utf8mb4_0900_bin
);

-- 'abc', 'ABC', 'abc ' and 'àbc' are equal under utf8mb4_0900_ai_ci;
-- 'abc' and 'abc ' are equal under utf8mb4_bin (PAD SPACE).
INSERT INTO arneb_test.collations VALUES
  (1, 'abc', 'abc', 'abc'),
  (2, 'ABC', 'ABC', 'ABC'),
  (3, 'abc ', 'abc ', 'abc '),
  (4, 'àbc', 'àbc', 'àbc'),
  (5, 'a_c', 'a_c', 'a_c');

CREATE TABLE arneb_test.`MixedCase` (`Id` integer PRIMARY KEY, `Value` text);
INSERT INTO arneb_test.`MixedCase` VALUES (1, 'one'), (2, 'two');

-- Aggregate and TopN pushdown: NULLs in every column, an all-NULL group
-- (grp 5), and strings that are equal under a case-insensitive or a
-- PAD SPACE collation but not in Arneb ('b', 'B', 'b ', 'à').
CREATE TABLE arneb_test.agg (
  id      integer PRIMARY KEY,
  grp     integer,
  tiny    tinyint,
  usmall  smallint unsigned,
  flag    bit(1),
  amount  decimal(10,2),
  big     bigint,
  dbl     double,
  d       date,
  dt      datetime(6),
  ts      timestamp(6) NULL,
  s_bin   varchar(10) COLLATE utf8mb4_0900_bin,
  s_ci    varchar(10) COLLATE utf8mb4_0900_ai_ci,
  s_pad   varchar(10) COLLATE utf8mb4_bin
);

INSERT INTO arneb_test.agg VALUES
  (1, 1, -5, 10, b'1', 1.50, 10, 0.5, '2024-01-01', '2024-01-01 10:00:00.000001', '2024-01-01 10:00:00', 'b', 'b', 'b'),
  (2, 1, 7, 20, b'0', -2.25, -3, 1.25, '2023-12-31', '2023-12-31 23:59:59.999999', '2023-12-31 23:59:59', 'B', 'B', 'B'),
  (3, 2, NULL, 30, b'1', 100.00, NULL, NULL, '1999-05-05', NULL, NULL, 'b ', 'b ', 'b '),
  (4, 2, 127, NULL, NULL, NULL, 5, 2.5, NULL, '2000-02-29 00:00:00', '2000-02-29 00:00:00', 'à', 'à', 'à'),
  (5, NULL, -128, 65535, b'1', 0.01, 0, -1.0, '2024-01-01', '2024-01-01 10:00:00.000001', '2038-01-19 03:14:07', NULL, NULL, NULL),
  (6, NULL, 0, 0, NULL, 3.33, 9, 3.0, '2010-10-10', '1990-01-01 00:00:00', NULL, 'a', 'a', 'a'),
  (7, 3, 1, 1, b'0', 3.33, 1, 0.1, '2010-10-10', '2010-10-10 10:10:10', '2010-10-10 10:10:10', 'A', 'A', 'A'),
  (8, 3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
  (9, 4, 2, 2, b'1', 9.99, 2, 0.2, '2020-02-02', '2020-02-02 02:02:02', '2020-02-02 02:02:02', 'z', 'z', 'z'),
  (10, 4, 3, 3, b'1', -0.01, 3, 0.3, '2020-02-03', '2020-02-03 03:03:03', '2020-02-03 03:03:03', 'Z', 'Z', 'Z'),
  (11, 1, 4, 4, b'0', 0.00, 4, 0.4, '2021-01-01', '2021-01-01 00:00:00', '2021-01-01 00:00:00', 'b', 'b', 'b'),
  (12, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

-- Strings that differ only after MySQL's sort key (max_sort_length,
-- 1024 bytes): `long_v` (varchar(1200), 4800 bytes) and `t` (text) are
-- grouped and ordered by Arneb; `short` (varchar(256), 1024 bytes) and
-- MIN / MAX of any of them are pushed down.
CREATE TABLE arneb_test.long_strings (
  id      integer PRIMARY KEY,
  short   varchar(256) COLLATE utf8mb4_0900_bin,
  long_v  varchar(1200) COLLATE utf8mb4_0900_bin,
  t       text COLLATE utf8mb4_0900_bin
);
INSERT INTO arneb_test.long_strings VALUES
  (1, CONCAT(REPEAT('a', 255), 'X'), CONCAT(REPEAT('a', 1100), 'X'), CONCAT(REPEAT('a', 1100), 'X')),
  (2, CONCAT(REPEAT('a', 255), 'Y'), CONCAT(REPEAT('a', 1100), 'Y'), CONCAT(REPEAT('a', 1100), 'Y')),
  (3, CONCAT(REPEAT('a', 255), 'A'), CONCAT(REPEAT('a', 1100), 'A'), CONCAT(REPEAT('a', 1100), 'A')),
  (4, CONCAT(REPEAT('a', 255), 'X'), CONCAT(REPEAT('a', 1100), 'X'), CONCAT(REPEAT('a', 1100), 'X')),
  (5, NULL, NULL, NULL);

CREATE VIEW arneb_test.keyed_view AS SELECT id, grp FROM arneb_test.keyed WHERE grp = 0;

ANALYZE TABLE tpch.region, tpch.nation, arneb_test.all_types, arneb_test.keyed,
  arneb_test.collations, arneb_test.`MixedCase`, arneb_test.agg,
  arneb_test.long_strings;
