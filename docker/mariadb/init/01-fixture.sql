-- Fixture for Arneb's mysql connector against MariaDB
-- (crates/mysql/tests/compat.rs), loaded once by the image on an empty data
-- volume. `agg` is the table of docker/starrocks/fixture.sql with MariaDB's
-- collations:
--
--   arneb_test.agg        filters, aggregates and TopN; `s` compares bytes
--                         (NO PAD), `s_pad` ignores trailing spaces, `s_ci`
--                         also ignores case
--   arneb_test.keyed      200,000 rows with a bigint primary key (key ranges)
--   arneb_test.all_types  types MariaDB has and MySQL has not
--   arneb_test.versioned  a system-versioned table with a deleted row
--   arneb_test.agg_view   a view
SET NAMES utf8mb4;
GRANT ALL PRIVILEGES ON *.* TO 'arneb'@'%';
FLUSH PRIVILEGES;

CREATE DATABASE arneb_test CHARACTER SET utf8mb4;
-- The sequence tables below need a current database.
USE arneb_test;

CREATE TABLE arneb_test.agg (
  id     int PRIMARY KEY,
  grp    int,
  tiny   tinyint,
  flag   boolean,
  amount decimal(10,2),
  wide   decimal(30,4),
  big    bigint,
  dbl    double,
  d      date,
  dt     datetime(6),
  s      varchar(20) COLLATE utf8mb4_nopad_bin,
  c      char(5),
  s_pad  varchar(20) COLLATE utf8mb4_bin AS (s) STORED,
  s_ci   varchar(20) COLLATE utf8mb4_general_nopad_ci AS (s) STORED
);

INSERT INTO arneb_test.agg (id, grp, tiny, flag, amount, wide, big, dbl, d, dt, s, c) VALUES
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

CREATE TABLE arneb_test.keyed (
  id     bigint PRIMARY KEY,
  grp    int NOT NULL,
  amount decimal(12,2) NOT NULL
);
INSERT INTO arneb_test.keyed
  SELECT seq, seq % 7, (seq % 10000) / 100.0 FROM seq_1_to_200000;

CREATE TABLE arneb_test.all_types (
  id      int PRIMARY KEY,
  c_json  json,
  c_ubig  bigint unsigned,
  c_bit   bit(1),
  c_enum  enum('small', 'large'),
  c_ts    timestamp(6) NULL,
  c_uuid  uuid,
  c_inet6 inet6
);
SET time_zone = '+00:00';
INSERT INTO arneb_test.all_types VALUES
  (1, '{"k": 1}', 18446744073709551615, b'1', 'large', '2001-02-03 02:05:06',
   '123e4567-e89b-12d3-a456-426655440000', '::1'),
  (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

CREATE TABLE arneb_test.versioned (id int PRIMARY KEY, v int) WITH SYSTEM VERSIONING;
INSERT INTO arneb_test.versioned VALUES (1, 10), (2, 20);
DELETE FROM arneb_test.versioned WHERE id = 2;

CREATE VIEW arneb_test.agg_view AS SELECT id, s FROM arneb_test.agg WHERE grp = 1;

ANALYZE TABLE arneb_test.agg, arneb_test.keyed, arneb_test.all_types, arneb_test.versioned;
