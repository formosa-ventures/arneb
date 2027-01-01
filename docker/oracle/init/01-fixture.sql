-- Fixture for Arneb's oracle connector (crates/oracle).
-- Loaded once by the image, as SYS, on an empty data volume.
--
--   tpch.region / tpch.nation  TPC-H tiny rows, standard prefixed names
--   tpch_mixed, tpch_decimal_mixed
--                              empty; the TPC-H seed fills them
--   arneb_test.all_types       every mapped type, plus a NULL row and
--                              columns of unsupported types
--   arneb_test.keyed           200,000 rows with a NUMBER primary key, so
--                              the connector splits it into key ranges
--   arneb_test.strings         strings that Oracle compares in its own way
--   arneb_test.times           values at the edges of each time type
--   arneb_test.numbers         NUMBER columns at their edges
--   arneb_test.long_values     CLOB and BLOB values of a megabyte
--   arneb_test."MixedCase"     case-sensitive name resolution
--   arneb_test.same / "same"   two names that differ in case alone
--   arneb_test.keyed_view      a view
--   arneb_test.big_view        a view of 20 million rows
--   arneb_test.slow_view       a view that takes minutes to answer

WHENEVER SQLERROR EXIT FAILURE
SET DEFINE OFF
SET SQLBLANKLINES ON
ALTER SESSION SET CONTAINER = FREEPDB1;

-- The tests and the TPC-H seed use this login. A DBA, so that the tests can
-- look at, and kill, the connector's sessions.
CREATE USER arneb IDENTIFIED BY "arneb" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, DBA TO arneb;
CREATE USER tpch NO AUTHENTICATION DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
CREATE USER tpch_mixed NO AUTHENTICATION DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
CREATE USER tpch_decimal_mixed NO AUTHENTICATION DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
CREATE USER arneb_test NO AUTHENTICATION DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
-- For the view over other tables of the same user.
GRANT CREATE VIEW TO arneb_test;

CREATE TABLE tpch.region (
  r_regionkey number(10) PRIMARY KEY,
  r_name      char(25) NOT NULL,
  r_comment   varchar2(152)
);

CREATE TABLE tpch.nation (
  n_nationkey number(10) PRIMARY KEY,
  n_name      char(25) NOT NULL,
  n_regionkey number(10) NOT NULL,
  n_comment   varchar2(152)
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

COMMIT;

CREATE TYPE arneb_test.point AS OBJECT (x number, y number);
/

CREATE TABLE arneb_test.all_types (
  id          number(10) PRIMARY KEY,
  c_num       number,
  c_dec       number(15,2),
  c_dec38     number(38,10),
  c_int       integer,
  c_neg       number(3,-2),
  c_frac      number(2,4),
  c_float     float,
  c_bfloat    binary_float,
  c_bdouble   binary_double,
  c_bool      boolean,
  c_char      char(5),
  c_nchar     nchar(5),
  c_varchar   varchar2(40),
  c_nvarchar  nvarchar2(40),
  c_clob      clob,
  c_nclob     nclob,
  c_raw       raw(8),
  c_blob      blob,
  c_date      date,
  c_ts        timestamp(6),
  c_ts0       timestamp(0),
  c_ts9       timestamp(9),
  c_tstz      timestamp(3) with time zone,
  c_tsltz     timestamp(6) with local time zone,
  c_rowid     rowid,
  c_json      json,
  c_ym        interval year to month,
  c_xml       xmltype,
  c_vec       vector(3, float32),
  c_point     arneb_test.point,
  c_long      long
);

INSERT INTO arneb_test.all_types VALUES (
  1, 1234.5678901234, 1234567890123.45, -1234567890123456789012345678.0123456789,
  99999999999999999999999999999999999999, 99900, 0.0099, -2.25, 1.5, 1e300d, TRUE,
  'ab', N'ab', 'O''Brien', UNISTR('\4E2D\6587 \D83D\DE00'), 'clob', UNISTR('na\00EFve'),
  HEXTORAW('00FF'), TO_BLOB(HEXTORAW('DEADBEEF')),
  TO_DATE('1998-09-02 13:14:15', 'YYYY-MM-DD HH24:MI:SS'),
  TIMESTAMP '2001-02-03 04:05:06.789012', TIMESTAMP '2001-02-03 04:05:06',
  TIMESTAMP '2001-02-03 04:05:06.789012999',
  TIMESTAMP '2001-02-03 04:05:06.789 +02:00', TIMESTAMP '2001-02-03 04:05:06.789012 Asia/Taipei',
  NULL, JSON('{"a":1}'), INTERVAL '1-2' YEAR TO MONTH, XMLTYPE('<a/>'), '[1,2,3]',
  arneb_test.point(1, 2), 'long');
-- Oracle stores '' as NULL, but an empty CLOB is not.
INSERT INTO arneb_test.all_types (id, c_num, c_dec, c_dec38, c_int, c_neg, c_frac, c_float,
   c_bfloat, c_bdouble, c_bool, c_char, c_nchar, c_varchar, c_nvarchar, c_clob, c_nclob, c_raw,
   c_blob, c_date, c_ts, c_ts0, c_ts9, c_tstz, c_tsltz)
VALUES (
  2, -0.0000000001, -0.05, 0.0000000001, -1, -100, -0.0001, 0, -0.5, BINARY_DOUBLE_NAN, FALSE,
  'abcde', N' ', '', N'x ', EMPTY_CLOB(), EMPTY_CLOB(), HEXTORAW('00'), EMPTY_BLOB(),
  TO_DATE('0001-01-01', 'YYYY-MM-DD'),
  TIMESTAMP '9999-12-31 23:59:59.999999', TIMESTAMP '1969-12-31 23:59:59',
  TIMESTAMP '1969-12-31 23:59:59.999999999',
  TIMESTAMP '1969-12-31 23:59:59.999 -05:00', TIMESTAMP '1969-12-31 23:59:59.999999 +00:00');
INSERT INTO arneb_test.all_types (id) VALUES (3);

CREATE TABLE arneb_test.keyed (
  id     number(19) PRIMARY KEY,
  grp    number(10) NOT NULL,
  label  varchar2(16) NOT NULL,
  amount number(12,2) NOT NULL
);
INSERT INTO arneb_test.keyed
SELECT g, MOD(g, 7), 'label-' || MOD(g, 100), MOD(g, 10000) / 100
FROM (SELECT LEVEL AS g FROM dual CONNECT BY LEVEL <= 200000);
COMMIT;
-- The row count the connector splits by.
EXEC DBMS_STATS.GATHER_TABLE_STATS('ARNEB_TEST', 'KEYED')
EXEC DBMS_STATS.GATHER_SCHEMA_STATS('TPCH')

-- A key with fractions, and values outside the BIGINT range.
CREATE TABLE arneb_test.odd_keys (id number PRIMARY KEY);
INSERT INTO arneb_test.odd_keys SELECT (LEVEL - 500) / 4 FROM dual CONNECT BY LEVEL <= 1000;
CREATE TABLE arneb_test.huge_keys (id number(38) PRIMARY KEY);
INSERT INTO arneb_test.huge_keys
SELECT LEVEL * 100000000000000000000 FROM dual CONNECT BY LEVEL <= 1000;
COMMIT;
EXEC DBMS_STATS.GATHER_TABLE_STATS('ARNEB_TEST', 'ODD_KEYS')
EXEC DBMS_STATS.GATHER_TABLE_STATS('ARNEB_TEST', 'HUGE_KEYS')

-- CHAR values are padded with spaces.
CREATE TABLE arneb_test.strings (
  id  number(10) PRIMARY KEY,
  v   varchar2(20),
  w   varchar2(20 char),
  n   nvarchar2(20),
  c   char(5)
);
INSERT INTO arneb_test.strings VALUES (1, 'abc', 'abc', N'abc', 'abc');
INSERT INTO arneb_test.strings VALUES (2, 'ABC', 'abc', N'ABC', 'ABC');
INSERT INTO arneb_test.strings VALUES (3, 'abc ', 'abd', N'abc ', 'abc ');
INSERT INTO arneb_test.strings VALUES (4, 'a%c', 'a_c', N'a%c', 'a%c');
INSERT INTO arneb_test.strings VALUES (5, NULL, 'x', NULL, NULL);
INSERT INTO arneb_test.strings VALUES (6, ' ', ' ', N' ', ' ');
INSERT INTO arneb_test.strings VALUES (7, UNISTR('\00E9'), UNISTR('\FF21'), UNISTR('\00E9'), 'e');
-- After U+FFFF in bytes, before it in UTF-16.
INSERT INTO arneb_test.strings VALUES (8, UNISTR('\D83D\DE00'), 'z', UNISTR('\D83D\DE00'), 'z');
INSERT INTO arneb_test.strings VALUES (9, UNISTR('\FF21'), UNISTR('\D83D\DE00'), UNISTR('\FF21'), 'a\c');

CREATE TABLE arneb_test.times (
  id   number(10) PRIMARY KEY,
  d    date,
  ts6  timestamp(6),
  ts0  timestamp(0),
  ts9  timestamp(9),
  tz6  timestamp(6) with time zone,
  tz9  timestamp(9) with time zone,
  ltz  timestamp(6) with local time zone
);
ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS';
INSERT INTO arneb_test.times VALUES (1, '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00',
  TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00',
  TIMESTAMP '2024-01-01 08:00:00 +08:00', TIMESTAMP '2024-01-01 00:00:00 +00:00',
  TIMESTAMP '2024-01-01 00:00:00 +00:00');
INSERT INTO arneb_test.times VALUES (2, '2024-01-01 00:00:01', TIMESTAMP '2024-01-01 00:00:00.000001',
  TIMESTAMP '2024-01-01 00:00:01', TIMESTAMP '2024-01-01 00:00:00.000000001',
  TIMESTAMP '2024-01-01 00:00:00.000001 +00:00', TIMESTAMP '2024-01-01 00:00:00.000000001 +00:00',
  TIMESTAMP '2024-01-01 00:00:00.000001 +00:00');
INSERT INTO arneb_test.times VALUES (3, '2023-12-31 23:59:59', TIMESTAMP '2023-12-31 23:59:59.999999',
  TIMESTAMP '2023-12-31 23:59:59', TIMESTAMP '2024-01-01 00:00:00.000001999',
  TIMESTAMP '2023-12-31 19:00:00 -05:00', TIMESTAMP '2024-01-01 08:00:00.000001999 +08:00',
  TIMESTAMP '2023-12-31 23:59:59.999999 +00:00');
INSERT INTO arneb_test.times VALUES (4, '9999-12-31 23:59:59', TIMESTAMP '9999-12-31 23:59:59.999999',
  TIMESTAMP '9999-12-31 23:59:59', TIMESTAMP '9999-12-31 23:59:59.999999999',
  TIMESTAMP '9999-12-31 23:59:59.999999 +00:00', TIMESTAMP '9999-12-31 23:59:59.999999999 +00:00',
  TIMESTAMP '9999-12-31 23:59:59.999999 +00:00');
INSERT INTO arneb_test.times VALUES (5, '1582-10-15 00:00:00', TIMESTAMP '1582-10-15 00:00:00',
  TIMESTAMP '1582-10-04 00:00:00', TIMESTAMP '0001-01-01 00:00:00',
  TIMESTAMP '1582-10-15 00:00:00 +00:00', TIMESTAMP '0001-01-02 00:00:00 +00:00',
  TIMESTAMP '1582-10-15 00:00:00 +00:00');
INSERT INTO arneb_test.times (id) VALUES (6);

-- Dates only Oracle's calendar has.
CREATE TABLE arneb_test.julian (id number(10) PRIMARY KEY, d date);
INSERT INTO arneb_test.julian VALUES (1, '1500-02-29 00:00:00');

CREATE TABLE arneb_test.numbers (
  id    number(10) PRIMARY KEY,
  big   number(19),
  dec2  number(15,2),
  dec38 number(38),
  frac  number(38,38),
  num   number,
  f     float,
  bd    binary_double,
  flag  boolean
);
INSERT INTO arneb_test.numbers VALUES (1, 1, 1, 1, 0.1, 1, 1, 1, TRUE);
INSERT INTO arneb_test.numbers VALUES (2, 9223372036854775807, 9999999999999.99,
  99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999,
  9999999999999999999999999999.9999999999, 1e100, BINARY_DOUBLE_NAN, FALSE);
INSERT INTO arneb_test.numbers VALUES (3, -9223372036854775808, -9999999999999.99,
  -99999999999999999999999999999999999999, -0.99999999999999999999999999999999999999,
  -9999999999999999999999999999.9999999999, -1e-100, BINARY_DOUBLE_INFINITY, TRUE);
INSERT INTO arneb_test.numbers VALUES (4, 0, 0.01, 0, 0, 0.0000000001, 0.1, 0.1, FALSE);
INSERT INTO arneb_test.numbers VALUES (5, 9007199254740993, 1.5, 9007199254740993, 0.5, 1.5, 1.5,
  1.5, NULL);
INSERT INTO arneb_test.numbers (id) VALUES (6);

CREATE TABLE arneb_test.too_fine (id number(10) PRIMARY KEY, v number);
INSERT INTO arneb_test.too_fine VALUES (1, 1/3);

CREATE TABLE arneb_test.long_values (id number(10) PRIMARY KEY, v clob, n nclob, b blob);
DECLARE
  v clob; n nclob; b blob;
BEGIN
  INSERT INTO arneb_test.long_values VALUES (1, EMPTY_CLOB(), EMPTY_CLOB(), EMPTY_BLOB())
    RETURNING v, n, b INTO v, n, b;
  FOR i IN 1..100 LOOP
    DBMS_LOB.WRITEAPPEND(v, 10000, RPAD('v', 10000, 'v'));
    DBMS_LOB.WRITEAPPEND(n, 3000, RPAD(UNISTR('\4E2D'), 6000, UNISTR('\4E2D')));
    DBMS_LOB.WRITEAPPEND(b, 10000, UTL_RAW.COPIES(HEXTORAW('62'), 10000));
  END LOOP;
END;
/

CREATE TABLE arneb_test."MixedCase" ("Id" number(10) PRIMARY KEY, "Va]lue" varchar2(10));
INSERT INTO arneb_test."MixedCase" VALUES (1, 'one');
INSERT INTO arneb_test."MixedCase" VALUES (2, 'two');
CREATE TABLE arneb_test.same (upper_one number(10));
CREATE TABLE arneb_test."same" (lower_one number(10));
COMMIT;

CREATE VIEW arneb_test.keyed_view AS SELECT id, grp FROM arneb_test.keyed WHERE grp = 0;
CREATE VIEW arneb_test.slow_view AS
  SELECT COUNT(*) AS n FROM arneb_test.keyed a CROSS JOIN arneb_test.keyed b
  WHERE MOD(a.amount * b.amount, 7) = 3;
CREATE VIEW arneb_test.big_view AS
  SELECT a.id, a.label FROM arneb_test.keyed a
  CROSS JOIN (SELECT id FROM arneb_test.keyed WHERE id <= 100) b;
