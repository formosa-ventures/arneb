-- Fixture for Arneb's clickhouse connector (crates/clickhouse).
-- Loaded once by the clickhouse image on an empty data volume.
--
--   tpch.region / tpch.nation  TPC-H tiny rows, standard prefixed names
--   arneb_test.all_types       every mapped type, a row of NULLs where the
--                              type allows them, and columns Arneb hides
--   arneb_test.compare         values on which ClickHouse's comparisons could
--                              differ from Arneb's
--   arneb_test.keyed           200,000 rows
--   arneb_test.not_utf8        a String that is not text
--   arneb_test.replacing       ReplacingMergeTree with an unmerged duplicate
--   arneb_test.MixedCase       case-sensitive name resolution
--   arneb_test.keyed_view      a view
--   arneb_test.ties            200,000 rows of equal zeros, NaNs and NULLs

CREATE DATABASE tpch;

CREATE TABLE tpch.region (
  r_regionkey Int32,
  r_name      String,
  r_comment   Nullable(String)
) ENGINE = MergeTree ORDER BY r_regionkey;

CREATE TABLE tpch.nation (
  n_nationkey Int32,
  n_name      String,
  n_regionkey Int32,
  n_comment   Nullable(String)
) ENGINE = MergeTree ORDER BY n_nationkey;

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
  id          Int32,
  c_bool      Nullable(Bool),
  c_i8        Nullable(Int8),
  c_u8        Nullable(UInt8),
  c_i16       Nullable(Int16),
  c_u16       Nullable(UInt16),
  c_i32       Nullable(Int32),
  c_u32       Nullable(UInt32),
  c_i64       Nullable(Int64),
  c_u64       Nullable(UInt64),
  c_f32       Nullable(Float32),
  c_f64       Nullable(Float64),
  c_dec       Nullable(Decimal(15, 2)),
  c_dec38     Nullable(Decimal(38, 10)),
  c_string    Nullable(String),
  c_low       LowCardinality(Nullable(String)),
  c_fixed     Nullable(FixedString(4)),
  c_enum      Nullable(Enum8('small' = 1, 'large' = 2)),
  c_uuid      Nullable(UUID),
  c_ipv4      Nullable(IPv4),
  c_ipv6      Nullable(IPv6),
  c_date      Nullable(Date),
  c_date32    Nullable(Date32),
  c_datetime  Nullable(DateTime),
  c_datetz    Nullable(DateTime('Asia/Taipei')),
  c_dt64_3    Nullable(DateTime64(3)),
  c_dt64_6tz  Nullable(DateTime64(6, 'America/New_York')),
  c_dt64_9    Nullable(DateTime64(9)),
  c_sum       SimpleAggregateFunction(sum, Int64),
  c_array     Array(Int32),
  c_i256      Int256,
  c_alias     Int64 ALIAS id * 10,
  c_ephemeral Int32 EPHEMERAL
) ENGINE = MergeTree ORDER BY id;

INSERT INTO arneb_test.all_types VALUES
  (1, true, -128, 255, -32768, 65535, -2147483648, 4294967295,
   -9223372036854775808, 18446744073709551615, 1.5, -2.25, 1234567890123.45,
   '1234567890123456789012345678.0123456789', 'O''Brien', 'low', 'ab', 'large',
   '61f0c404-5cb3-11e7-907b-a6006ad3dba0', '1.2.3.4', '::1', '1998-09-02',
   '1900-01-01', '2001-02-03 04:05:06', toDateTime('2001-02-03 04:05:06', 'UTC'),
   '2001-02-03 04:05:06.789', toDateTime64('2001-02-03 04:05:06.789012', 6, 'UTC'),
   '2001-02-03 04:05:06.789012345', 7, [1, 2], 5),
  (2, false, 127, 0, 32767, 0, 2147483647, 0,
   9223372036854775807, 0, -0.5, 1e300, -0.05,
   '-0.0000000001', '', 'naïve ✓', 'abcd', 'small',
   '00000000-0000-0000-0000-000000000000', '0.0.0.0', 'fe80::1', '1970-01-01',
   '2299-12-31', '1970-01-01 00:00:01', toDateTime('2106-02-07 06:28:15', 'UTC'),
   '1900-01-01 00:00:00.001', toDateTime64('1969-12-31 23:59:59.999999', 6, 'UTC'),
   '2262-04-11 00:00:00', 0, [], 0),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, 0, [], 0);

CREATE TABLE arneb_test.compare (
  id  Int32,
  i   Nullable(Int32),
  u   Nullable(UInt64),
  m   Nullable(Decimal(15, 2)),
  w   Nullable(Decimal(38, 0)),
  s   Nullable(String),
  l   LowCardinality(String),
  d   Nullable(Date),
  t   Nullable(DateTime),
  t3  Nullable(DateTime64(3)),
  tz  Nullable(DateTime('Asia/Taipei')),
  b   Nullable(Bool),
  f   Nullable(Float64),
  fs  FixedString(3)
) ENGINE = MergeTree ORDER BY id;

INSERT INTO arneb_test.compare VALUES
  (1, 1, 1, 1.01, 1, 'abc', 'a', '1970-01-01', '2000-01-01 00:00:00',
   '2000-01-01 00:00:00.123', toDateTime('2000-01-01 00:00:00', 'UTC'), true, 1.5, 'a'),
  (2, -1, 18446744073709551615, -1.01, 99999999999999999999999999999999999, 'ABC', 'b',
   '2149-06-06', '1970-01-01 00:00:00', '2299-12-31 23:59:59.999',
   toDateTime('2106-01-01 00:00:00', 'UTC'), false, nan, 'abc'),
  (3, 0, 0, 0, -99999999999999999999999999999999999, 'abc ', 'c', '2000-02-29',
   '2106-02-07 06:28:15', '1900-01-01 00:00:00', toDateTime('1970-01-01 00:00:00', 'UTC'),
   true, -0., 'ab'),
  (4, NULL, NULL, NULL, NULL, NULL, '', NULL, NULL, NULL, NULL, NULL, NULL, ''),
  (5, 2147483647, 9223372036854775808, 9999999999999.99, 0, 'a\\b''c_%', 'é', '1998-09-02',
   '2001-02-03 04:05:06', '2001-02-03 04:05:06.5', toDateTime('2001-02-03 04:05:06', 'UTC'),
   false, inf, 'é');

CREATE TABLE arneb_test.keyed (
  id     UInt32,
  grp    Int32,
  label  String,
  amount Decimal(12, 2)
) ENGINE = MergeTree ORDER BY id;

INSERT INTO arneb_test.keyed
SELECT number + 1, (number + 1) % 7, concat('label-', toString((number + 1) % 100)),
       toDecimal64((number + 1) % 10000, 2) / 100
FROM numbers(200000);

CREATE VIEW arneb_test.keyed_view AS SELECT id, label FROM arneb_test.keyed WHERE grp = 1;

-- Enough rows for ClickHouse's radix sort and for merges of sorted blocks.
CREATE VIEW arneb_test.ties AS
SELECT toInt32(number) AS id,
       multiIf(number % 5 = 0, NULL, number % 5 = 1, nan, number % 5 = 2, -0.,
               number % 5 = 3, 0., toFloat64(number % 1000) - 500) AS f,
       toFloat32(f) AS f32,
       if(number % 3 = 0, NULL, toString(number % 50)) AS s
FROM numbers(200000);

CREATE TABLE arneb_test.not_utf8 (id Int32, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO arneb_test.not_utf8 VALUES (1, 'text'), (2, unhex('FFFE'));

CREATE TABLE arneb_test.replacing (id Int32, v Int32) ENGINE = ReplacingMergeTree ORDER BY id;
SYSTEM STOP MERGES arneb_test.replacing;
INSERT INTO arneb_test.replacing VALUES (1, 10);
INSERT INTO arneb_test.replacing VALUES (1, 11);

CREATE TABLE arneb_test.`MixedCase` (`Id` Int32, `Value` String) ENGINE = MergeTree ORDER BY `Id`;
INSERT INTO arneb_test.`MixedCase` VALUES (1, 'x');

-- Fails after it has sent rows.
CREATE VIEW arneb_test.breaks AS
SELECT toInt32(number) AS n, throwIf(number = 3000000, 'broken on purpose') AS t
FROM numbers(5000000) SETTINGS max_threads = 1;

-- Runs for hours without sending a row.
CREATE VIEW arneb_test.endless AS
SELECT toInt32(1) AS n FROM numbers(1000000000000) WHERE sipHash64(number) = 1;

-- Profiles a server may have. arneb_ro may send settings, arneb_locked not;
-- arneb_partial's profile silently cuts every result to 10 rows, and
-- arneb_sort's the rows it sorts.
CREATE USER arneb_ro IDENTIFIED BY 'arneb' SETTINGS readonly = 2;
CREATE USER arneb_locked IDENTIFIED BY 'arneb' SETTINGS readonly = 1;
CREATE USER arneb_partial IDENTIFIED BY 'arneb' SETTINGS limit = 10;
CREATE USER arneb_sort IDENTIFIED BY 'arneb'
  SETTINGS max_rows_to_sort = 1000, sort_overflow_mode = 'break';
CREATE USER arneb_taipei IDENTIFIED BY 'arneb' SETTINGS session_timezone = 'Asia/Taipei';
GRANT SELECT ON *.* TO arneb_ro, arneb_locked, arneb_partial, arneb_sort, arneb_taipei;
