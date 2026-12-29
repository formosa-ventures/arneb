-- Fixture for Arneb's sqlserver connector (crates/sqlserver).
-- Loaded once by entrypoint.sh (as sa) on an empty data volume.
--
--   tpch.region / tpch.nation  TPC-H tiny rows, standard prefixed names
--   arneb_test.all_types       every mapped type, plus a NULL row and
--                              columns of unsupported types
--   arneb_test.keyed           200,000 rows with a bigint primary key, so
--                              the connector splits it into key ranges
--   arneb_test.code_pages      the same text under several code pages
--   arneb_test.strings         strings that compare equal in SQL Server only
--   arneb_test.times           values at the edges of each time type
--   arneb_test.numbers         integers, decimals and money at their edges
--   arneb_test.long_values     values longer than a TDS packet
--   arneb_test.MixedCase       case-sensitive name resolution
--   arneb_test.keyed_view      a view
--   arneb_test.big_view        a view of 20 million rows
--   arneb_test.slow_view       a view that takes minutes to answer

SET QUOTED_IDENTIFIER ON;
GO
CREATE DATABASE arneb;
ALTER DATABASE arneb SET RECOVERY SIMPLE;
ALTER DATABASE arneb SET ALLOW_SNAPSHOT_ISOLATION ON;
GO
-- The tests and the TPC-H seed use this login. The server permissions are for
-- the tests that look at, and kill, the connector's sessions.
CREATE LOGIN arneb WITH PASSWORD = 'arneb', CHECK_POLICY = OFF, DEFAULT_DATABASE = arneb;
GRANT VIEW SERVER STATE TO arneb;
GRANT ALTER ANY CONNECTION TO arneb;
GO
USE arneb;
GO
CREATE USER arneb FOR LOGIN arneb;
ALTER ROLE db_owner ADD MEMBER arneb;
GO
CREATE SCHEMA tpch;
GO
CREATE SCHEMA arneb_test;
GO

CREATE TABLE tpch.region (
  r_regionkey int PRIMARY KEY,
  r_name      char(25) NOT NULL,
  r_comment   varchar(152)
);

CREATE TABLE tpch.nation (
  n_nationkey int PRIMARY KEY,
  n_name      char(25) NOT NULL,
  n_regionkey int NOT NULL,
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
GO

CREATE TYPE arneb_test.phone FROM varchar(20);
GO

CREATE TABLE arneb_test.all_types (
  id          int PRIMARY KEY,
  c_bit       bit,
  c_tiny      tinyint,
  c_small     smallint,
  c_big       bigint,
  c_real      real,
  c_float     float,
  c_dec       decimal(15,2),
  c_dec38     decimal(38,10),
  c_money     money,
  c_smallmoney smallmoney,
  c_char      char(5),
  c_varchar   varchar(20),
  c_varmax    varchar(max),
  c_text      text,
  c_nchar     nchar(5),
  c_nvarchar  nvarchar(20),
  c_nvarmax   nvarchar(max),
  c_ntext     ntext,
  c_alias     arneb_test.phone,
  c_guid      uniqueidentifier,
  c_xml       xml,
  c_binary    binary(4),
  c_varbinary varbinary(8),
  c_image     image,
  c_rowver    rowversion,
  c_date      date,
  c_smalldt   smalldatetime,
  c_datetime  datetime,
  c_dt2       datetime2(7),
  c_dt2_0     datetime2(0),
  c_dto       datetimeoffset(3),
  c_time      time,
  c_variant   sql_variant,
  c_geo       geography,
  c_hier      hierarchyid
);

INSERT INTO arneb_test.all_types
  (id, c_bit, c_tiny, c_small, c_big, c_real, c_float, c_dec, c_dec38, c_money,
   c_smallmoney, c_char, c_varchar, c_varmax, c_text, c_nchar, c_nvarchar,
   c_nvarmax, c_ntext, c_alias, c_guid, c_xml, c_binary, c_varbinary, c_image,
   c_date, c_smalldt, c_datetime, c_dt2, c_dt2_0, c_dto, c_time, c_variant,
   c_geo, c_hier)
VALUES
  (1, 1, 255, -32768, -9223372036854775808, 1.5, -2.25, 1234567890123.45,
   -1234567890123456789012345678.0123456789, 922337203685477.5807, -214748.3648,
   'ab', 'O''Brien', 'max', 'line1', N'ab', N'naïve ✓', N'中文 😀', N'ntext',
   '555-0100', '6F9619FF-8B86-D011-B42D-00C04FC964FF', N'<a k="1">x</a>',
   0xDEADBEEF, 0x00FF, 0x01, '1998-09-02', '2001-02-03T04:05:00',
   '2001-02-03T04:05:06.787', '2001-02-03T04:05:06.7890129',
   '2001-02-03T04:05:06', '2001-02-03T04:05:06.789+02:00', '12:34:56', CAST(1 AS sql_variant),
   geography::Point(47, -122, 4326), '/1/'),
  (2, 0, 0, 32767, 9223372036854775807, -0.5, 1e300, -0.05, 0.0000000001,
   -922337203685477.5808, 0.0001, 'abcde', '', '', '', N'abcde', N'', N'', N'',
   '', '00000000-0000-0000-0000-000000000000', N'', 0x00, 0x, 0x,
   '0001-01-01', '1900-01-01', '1753-01-01', '0001-01-01', '9999-12-31T23:59:59',
   '1969-12-31T23:59:59.999-05:00', '00:00', CAST(N'a' AS sql_variant), NULL, NULL),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE arneb_test.keyed (
  id     bigint PRIMARY KEY,
  grp    int NOT NULL,
  label  varchar(16) NOT NULL,
  amount decimal(12,2) NOT NULL
);

INSERT INTO arneb_test.keyed WITH (TABLOCK)
SELECT g, g % 7, CONCAT('label-', g % 100), (g % 10000) / 100.0
FROM (SELECT TOP (200000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS g
      FROM sys.all_columns a CROSS JOIN sys.all_columns b) AS seq;

-- Each column holds the text its code page has; `want` is the same as
-- Unicode. 1252, UTF-8, 950, 932, 936, 437, 850 and 1251.
CREATE TABLE arneb_test.code_pages (
  id       int PRIMARY KEY,
  want     nvarchar(20),
  cp1252   varchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS,
  utf8     varchar(60) COLLATE Latin1_General_100_CI_AS_SC_UTF8,
  utf8char char(60) COLLATE Latin1_General_100_CI_AS_SC_UTF8,
  cp950    varchar(40) COLLATE Chinese_Taiwan_Stroke_CI_AS,
  cp932    varchar(40) COLLATE Japanese_CI_AS,
  cp936    varchar(40) COLLATE Chinese_PRC_CI_AS,
  cp437    varchar(20) COLLATE SQL_Latin1_General_CP437_CI_AS,
  cp850    varchar(max) COLLATE SQL_Latin1_General_CP850_CI_AS,
  cp1251   varchar(20) COLLATE Cyrillic_General_CI_AS
);
INSERT INTO arneb_test.code_pages (id, want, utf8, utf8char, cp950) VALUES
  (1, N'資料庫連接器', N'資料庫連接器', N'資料庫連接器', N'資料庫連接器');
INSERT INTO arneb_test.code_pages (id, want, utf8, utf8char, cp932) VALUES
  (2, N'データベース', N'データベース', N'データベース', N'データベース');
INSERT INTO arneb_test.code_pages (id, want, utf8, utf8char, cp936) VALUES
  (3, N'数据库', N'数据库', N'数据库', N'数据库');
INSERT INTO arneb_test.code_pages (id, want, cp1252, utf8, utf8char, cp437, cp850) VALUES
  (4, N'Zürich é', N'Zürich é', N'Zürich é', N'Zürich é', N'Zürich é', N'Zürich é');
INSERT INTO arneb_test.code_pages (id, want, utf8, utf8char, cp1251) VALUES
  (5, N'Привет', N'Привет', N'Привет', N'Привет');

-- 'abc', 'ABC' and 'abc ' are equal here under `ci`, and 'abc' and 'abc '
-- under `bin` too.
CREATE TABLE arneb_test.strings (
  id  int PRIMARY KEY,
  ci  varchar(10) COLLATE Latin1_General_CI_AS,
  bin nvarchar(10) COLLATE Latin1_General_100_BIN2
);
INSERT INTO arneb_test.strings VALUES
  (1, 'abc', 'abc'), (2, 'ABC', 'ABC'), (3, 'abc ', 'abc '), (4, 'a[c', 'a[c'),
  (5, NULL, NULL);

CREATE TABLE arneb_test.times (
  id   int PRIMARY KEY,
  dt   datetime,
  sdt  smalldatetime,
  dt2  datetime2(7),
  dt6  datetime2(6),
  dto7 datetimeoffset(7),
  dto  datetimeoffset(0),
  d    date
);
INSERT INTO arneb_test.times VALUES
  (1, '2024-01-01T00:00:00.000', '2024-01-01T00:00:00', '2024-01-01T00:00:00.0000000',
   '2024-01-01T00:00:00.000000', '2024-01-01T00:00:00.0000000+00:00', '2024-01-01T08:00:00+08:00', '2024-01-01'),
  (2, '2024-01-01T00:00:00.003', '2024-01-01T00:01:00', '2024-01-01T00:00:00.0000001',
   '2024-01-01T00:00:00.000001', '2024-01-01T00:00:00.0000001+00:00', '2023-12-31T19:00:00-05:00', '2023-12-31'),
  (3, '2024-01-01T00:00:00.007', '2079-06-06T23:59:00', '2024-01-01T00:00:00.0000009',
   '2024-01-01T00:00:00.999999', '2024-01-01T08:00:00.0000009+08:00', '2024-01-01T00:00:01+00:00', '2024-01-02'),
  (4, '9999-12-31T23:59:59.997', '1900-01-01T00:00:00', '9999-12-31T23:59:59.9999999',
   '9999-12-31T23:59:59.999999', '9999-12-31T23:59:59.9999999+00:00', '9999-12-31T23:59:59+00:00', '9999-12-31'),
  (5, '1753-01-01', NULL, '0001-01-01', '0001-01-01', '0001-01-01T00:00:00+00:00', '0001-01-01T00:00:00+00:00', '0001-01-01'),
  (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE arneb_test.numbers (
  id    int PRIMARY KEY,
  big   bigint,
  dec2  decimal(15,2),
  dec38 decimal(38,0),
  frac  decimal(38,38),
  m     money,
  sm    smallmoney,
  flag  bit
);
-- Strings, so that one row's literals do not decide another's type.
INSERT INTO arneb_test.numbers VALUES
  ('1', '1', '1.00', '1', '0.1', '1', '1', '1'),
  ('2', '9223372036854775807', '9999999999999.99', '99999999999999999999999999999999999999',
   '0.99999999999999999999999999999999999999', '922337203685477.5807', '214748.3647', '0'),
  ('3', '-9223372036854775808', '-9999999999999.99', '-99999999999999999999999999999999999999',
   '-0.99999999999999999999999999999999999999', '-922337203685477.5808', '-214748.3648', '1'),
  ('4', '0', '0.01', '0', '0', '0.0001', '0.0001', '0'),
  ('5', '9007199254740993', '1.50', '9007199254740993', '0.5', '1.5', '1.5', NULL),
  ('6', NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE arneb_test.long_values (
  id int PRIMARY KEY,
  v  varchar(max),
  n  nvarchar(max),
  t  text,
  b  varbinary(max)
);
INSERT INTO arneb_test.long_values VALUES
  (1, REPLICATE(CAST('v' AS varchar(max)), 1000000), REPLICATE(CAST(N'中' AS nvarchar(max)), 300000),
   REPLICATE(CAST('t' AS varchar(max)), 100000), CAST(REPLICATE(CAST('b' AS varchar(max)), 500000) AS varbinary(max)));

CREATE TABLE arneb_test.[MixedCase] ([Id] int PRIMARY KEY, [Va]]lue] nvarchar(max));
INSERT INTO arneb_test.[MixedCase] VALUES (1, 'one'), (2, 'two');
GO
CREATE VIEW arneb_test.keyed_view AS SELECT id, grp FROM arneb_test.keyed WHERE grp = 0;
GO
CREATE VIEW arneb_test.slow_view AS
  SELECT COUNT_BIG(*) AS n FROM arneb_test.keyed a CROSS JOIN arneb_test.keyed b
  WHERE (a.amount * b.amount) % 7 = 3;
GO
CREATE VIEW arneb_test.big_view AS
  SELECT a.id, a.label FROM arneb_test.keyed a
  CROSS JOIN (SELECT TOP (100) id FROM arneb_test.keyed ORDER BY id) b;
GO
