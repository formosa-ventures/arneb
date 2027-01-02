# Changelog

## [0.3.12](https://github.com/formosa-ventures/arneb/compare/v0.3.11...v0.3.12) (2027-01-02)


### Features

* **protocol:** take arrays of bytes as parameters ([#818](https://github.com/formosa-ventures/arneb/issues/818)) ([a842951](https://github.com/formosa-ventures/arneb/commit/a84295176b7d608b69b3623e685b34dc5eeab60d))


### Bug Fixes

* **cli:** refuse a file whose name the database keeps for another one ([#817](https://github.com/formosa-ventures/arneb/issues/817)) ([e2267fd](https://github.com/formosa-ventures/arneb/commit/e2267fd22b77ea5b6199d4af7f15223f02849b36)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)
* **connectors:** limit the reads that run at the same time ([#801](https://github.com/formosa-ventures/arneb/issues/801)) ([cd484ab](https://github.com/formosa-ventures/arneb/commit/cd484ab3194b0c5bdd54457abfce121166e71a55))
* **execution:** a panic in a task of a query is an error ([#833](https://github.com/formosa-ventures/arneb/issues/833)) ([6edafd1](https://github.com/formosa-ventures/arneb/commit/6edafd197eac7f3a1c66b1cb12416a7fb5cc4fba))
* **pgwire:** refuse a NUL byte in a text parameter ([#825](https://github.com/formosa-ventures/arneb/issues/825)) ([f4b8db9](https://github.com/formosa-ventures/arneb/commit/f4b8db9336a53f9963fda42120b823a286f204d5))
* **sql-parser:** read 1_000, 0x1F, 0o17 and 0b11 as numbers ([#824](https://github.com/formosa-ventures/arneb/issues/824)) ([8ae2bc6](https://github.com/formosa-ventures/arneb/commit/8ae2bc673088d946325b30c7334bb4b30cce1cf9))
* **sql:** read session functions in FROM ([#826](https://github.com/formosa-ventures/arneb/issues/826)) ([b865ace](https://github.com/formosa-ventures/arneb/commit/b865ace216f421f7515fd83e07b783d3dc101009))


### Performance Improvements

* **connectors:** cut large files into more scan partitions than small ones ([#804](https://github.com/formosa-ventures/arneb/issues/804)) ([3ac84df](https://github.com/formosa-ventures/arneb/commit/3ac84dfb64da7baf4d049d1facf838aba6ab612c))
* **execution:** dynamic filters for DECIMAL join keys ([#811](https://github.com/formosa-ventures/arneb/issues/811)) ([95eda46](https://github.com/formosa-ventures/arneb/commit/95eda4693baf7ddc749b2bce7e3d76a994b2ca45))
* **rpc:** reuse connections between nodes ([#812](https://github.com/formosa-ventures/arneb/issues/812)) ([df2ada4](https://github.com/formosa-ventures/arneb/commit/df2ada4a0746a37a01aea3b27729e5355bd1a840))

## [0.3.11](https://github.com/formosa-ventures/arneb/compare/v0.3.10...v0.3.11) (2027-01-01)


### Features

* **clickhouse:** push ORDER BY ... LIMIT down ([#799](https://github.com/formosa-ventures/arneb/issues/799)) ([d198b7e](https://github.com/formosa-ventures/arneb/commit/d198b7e7456ea12e1e17222c73cfa20159186d6e))
* **embedded:** keep registered files in a database on disk ([#814](https://github.com/formosa-ventures/arneb/issues/814)) ([c374574](https://github.com/formosa-ventures/arneb/commit/c374574e9c96f5f44dc2752ca57149ba2f75dc9c)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)
* **embedded:** merge small INSERT files in a database on disk ([#796](https://github.com/formosa-ventures/arneb/issues/796)) ([8829685](https://github.com/formosa-ventures/arneb/commit/8829685c55bcde14f761f3419caad1834905b326)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)
* **hive:** read Hudi tables in a Hive Metastore ([#808](https://github.com/formosa-ventures/arneb/issues/808)) ([76bb92f](https://github.com/formosa-ventures/arneb/commit/76bb92f85f0eadd171c325a91a887f6d6420a65c))
* **hudi:** read copy-on-write Hudi tables by path ([#798](https://github.com/formosa-ventures/arneb/issues/798)) ([db54eab](https://github.com/formosa-ventures/arneb/commit/db54eabe9d81b1f6d2d83039c680f49fe5f2707e))
* **iceberg:** read deletion vectors of format v3 tables ([#803](https://github.com/formosa-ventures/arneb/issues/803)) ([f225d1a](https://github.com/formosa-ventures/arneb/commit/f225d1acc17a2ddbc2cc7d619e6615850e06cab1))
* **oracle:** read-only Oracle connector ([#810](https://github.com/formosa-ventures/arneb/issues/810)) ([b42c1e9](https://github.com/formosa-ventures/arneb/commit/b42c1e96cb504ac4c4f3df55a7d100e76cefdd08))
* **sql:** nth_value, percent_rank, cume_dist, array_agg(DISTINCT) ([#800](https://github.com/formosa-ventures/arneb/issues/800)) ([7729bd7](https://github.com/formosa-ventures/arneb/commit/7729bd714f5edbfde1d8f7befc2a3f0e51472bbf))
* **sql:** run recursive WITH queries ([#797](https://github.com/formosa-ventures/arneb/issues/797)) ([7e1ba25](https://github.com/formosa-ventures/arneb/commit/7e1ba251d97dbd9d8a3d2c626fc8a73284e62bc3))


### Bug Fixes

* **embedded:** delete a data file whose write failed ([#806](https://github.com/formosa-ventures/arneb/issues/806)) ([d4da7f4](https://github.com/formosa-ventures/arneb/commit/d4da7f468c5c1a4d2c8a6fe1cb1f0344838c6da9)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)
* **hive:** lock Iceberg tables that are unlocked in their file only ([#815](https://github.com/formosa-ventures/arneb/issues/815)) ([43d52da](https://github.com/formosa-ventures/arneb/commit/43d52da9487f3e06b311a01fde9c1b477633e583))
* **iceberg:** read default values of columns added to v3 tables ([#807](https://github.com/formosa-ventures/arneb/issues/807)) ([7fe1f2a](https://github.com/formosa-ventures/arneb/commit/7fe1f2a61daad68ffb3fd6b94c678abd22cc9bf5))
* **oracle:** read dates in the Gregorian calendar whatever the database's ([#813](https://github.com/formosa-ventures/arneb/issues/813)) ([d521d4d](https://github.com/formosa-ventures/arneb/commit/d521d4d31b0ec71cee71827064d7c06d2b3efa20)), refs [#745](https://github.com/formosa-ventures/arneb/issues/745)


### Performance Improvements

* **iceberg:** encode the columns of a file in parallel ([#802](https://github.com/formosa-ventures/arneb/issues/802)) ([1c15e20](https://github.com/formosa-ventures/arneb/commit/1c15e20336ce4d2327c9295b0efa2aba4ee12e99)), refs [#640](https://github.com/formosa-ventures/arneb/issues/640)

## [0.3.10](https://github.com/formosa-ventures/arneb/compare/v0.3.9...v0.3.10) (2027-01-01)


### ⚠ BREAKING CHANGES

* **delta:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.

### Features

* **delta:** read array, map and struct columns ([#766](https://github.com/formosa-ventures/arneb/issues/766)) ([5a3509a](https://github.com/formosa-ventures/arneb/commit/5a3509abcda827d56823e82ff641d159b55e1f7e))
* **delta:** read_delta() for a Delta table by path in a query ([#760](https://github.com/formosa-ventures/arneb/issues/760)) ([ba56716](https://github.com/formosa-ventures/arneb/commit/ba567167e2f9832c2dc5f443dfa2d1807330c5e5))
* **elasticsearch:** push aggregates and ORDER BY ... LIMIT down ([#793](https://github.com/formosa-ventures/arneb/issues/793)) ([b68ecbb](https://github.com/formosa-ventures/arneb/commit/b68ecbbd5d432c0e64276bd424172c9800f28f75))
* **elasticsearch:** read-only Elasticsearch and OpenSearch connector ([#755](https://github.com/formosa-ventures/arneb/issues/755)) ([edc3ade](https://github.com/formosa-ventures/arneb/commit/edc3ade2307209963c7985b015fba3772725afc6))
* **functions:** typeof, and to_hex, from_hex and other VARBINARY conversions ([#781](https://github.com/formosa-ventures/arneb/issues/781)) ([6819de6](https://github.com/formosa-ventures/arneb/commit/6819de65e0f7cee7b73232523d07a6507e1e6e34))
* **hive:** INSERT into Iceberg tables of a Hive Metastore ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#769](https://github.com/formosa-ventures/arneb/issues/769)) ([034b009](https://github.com/formosa-ventures/arneb/commit/034b0094a6aed9a2dfd5af948792980adaa6e472))
* **iceberg:** list snapshots, history and refs as metadata tables ([#772](https://github.com/formosa-ventures/arneb/issues/772)) ([50771a4](https://github.com/formosa-ventures/arneb/commit/50771a46e5c4aa797cb32d5f05151179563fcee5))
* **kafka:** read avro messages with a schema registry ([#774](https://github.com/formosa-ventures/arneb/issues/774)) ([fa64120](https://github.com/formosa-ventures/arneb/commit/fa6412063de887d4b46db13237e245ef1e92397d)), refs [#773](https://github.com/formosa-ventures/arneb/issues/773)
* **kafka:** read protobuf messages with a schema registry ([#790](https://github.com/formosa-ventures/arneb/issues/790)) ([2d63132](https://github.com/formosa-ventures/arneb/commit/2d6313275bb4787e02b8bc44e62e4b43707e615f)), refs [#773](https://github.com/formosa-ventures/arneb/issues/773)
* **mongodb:** read-only MongoDB connector ([#780](https://github.com/formosa-ventures/arneb/issues/780)) ([e68e369](https://github.com/formosa-ventures/arneb/commit/e68e369aeb7a83ef9626ff0dc9be96513ec94533))
* **sql:** a types option for read_csv ([#792](https://github.com/formosa-ventures/arneb/issues/792)) ([58fdd12](https://github.com/formosa-ventures/arneb/commit/58fdd12ab2208c6267eef012eeaeb9d8d7f9c341))
* **sql:** bind bytes as parameters ([#779](https://github.com/formosa-ventures/arneb/issues/779)) ([953a320](https://github.com/formosa-ventures/arneb/commit/953a320c24c875f7f85d5ecb95267c618bac6058))


### Bug Fixes

* **agent:** count the scans of scalar subqueries in the budget ([#763](https://github.com/formosa-ventures/arneb/issues/763)) ([587534e](https://github.com/formosa-ventures/arneb/commit/587534eabaa6c56e7aca412d68035fead38b529a))
* **execution:** remove spill files of killed processes ([#783](https://github.com/formosa-ventures/arneb/issues/783)) ([90275e8](https://github.com/formosa-ventures/arneb/commit/90275e81dc9b2f32f94b3d167700b5c2c5deae8c))
* **execution:** treat all NaNs as one value ([#787](https://github.com/formosa-ventures/arneb/issues/787)) ([c8fb4b1](https://github.com/formosa-ventures/arneb/commit/c8fb4b1fc9d4614c9966048571c29339d9643ace))
* **iceberg:** refuse to create a table named like a metadata table ([#788](https://github.com/formosa-ventures/arneb/issues/788)) ([d580989](https://github.com/formosa-ventures/arneb/commit/d580989bd94b592f4a256101c8346d105ffe4484))
* **pgwire:** keep doubled quotes in text parameters ([#789](https://github.com/formosa-ventures/arneb/issues/789)) ([a814546](https://github.com/formosa-ventures/arneb/commit/a8145467fa8d7ee304823d6e261978319c09aed7))
* **pgwire:** reject writes to catalog snapshots and preserve SQLSTATE ([#702](https://github.com/formosa-ventures/arneb/issues/702)) ([775b8b8](https://github.com/formosa-ventures/arneb/commit/775b8b8c9b80068fad39b0cf548ebaac296dcf9c))
* **server:** find a lost worker on Windows too ([#794](https://github.com/formosa-ventures/arneb/issues/794)) ([f40ad9b](https://github.com/formosa-ventures/arneb/commit/f40ad9bb881f1ab5a6754f2b7eb3207e192c349a))
* **server:** look for the lost worker behind a lost reader ([#784](https://github.com/formosa-ventures/arneb/issues/784)) ([04da29b](https://github.com/formosa-ventures/arneb/commit/04da29b8a09bd6264cc7a12d2908121eccf39309))
* **server:** read annotated file columns in a cluster ([#785](https://github.com/formosa-ventures/arneb/issues/785)) ([ee076a4](https://github.com/formosa-ventures/arneb/commit/ee076a461d0c17de74fb214ef10683446bfc2edf))
* **sql:** name IS DISTINCT FROM columns after the operator ([#762](https://github.com/formosa-ventures/arneb/issues/762)) ([db538cf](https://github.com/formosa-ventures/arneb/commit/db538cfa1c70573c928f8c56efa685bdf5097991))
* **sql:** subscripts on a column with its table name ([#761](https://github.com/formosa-ventures/arneb/issues/761)) ([fbc8a14](https://github.com/formosa-ventures/arneb/commit/fbc8a145e37eccc78ff2d528fe3e846038f7959e))
* **sql:** VARBINARY forms of || and the string functions ([#767](https://github.com/formosa-ventures/arneb/issues/767)) ([3cc195b](https://github.com/formosa-ventures/arneb/commit/3cc195bc149263c961fa5b4120113bd38d407546))


### Performance Improvements

* **hive:** prune registered partitions before listing files ([#776](https://github.com/formosa-ventures/arneb/issues/776)) ([fa61194](https://github.com/formosa-ventures/arneb/commit/fa61194169557f82c303c72bf8579cbc2de66107))
* **planner:** prune columns below RIGHT and FULL joins ([#786](https://github.com/formosa-ventures/arneb/issues/786)) ([b979d2b](https://github.com/formosa-ventures/arneb/commit/b979d2b09608963c9e9f9c8947b7df456791094e))

## [0.3.9](https://github.com/formosa-ventures/arneb/compare/v0.3.8...v0.3.9) (2026-12-30)


### ⚠ BREAKING CHANGES

* **functions:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.
* **hive:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.
* **iceberg:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.
* **planner:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.
* **sql:** over pgwire, structs, maps and arrays of nested values are `json` instead of text in no defined format. A map is refused as a key of GROUP BY, DISTINCT, set operations and ORDER BY: equal maps with their entries in another order were taken for different ones.
* **sql:** statements with a clause that Arneb ignored now fail with 0A000 (or 42601): among others ON CONFLICT, RETURNING, INSERT OVERWRITE, DELETE with USING, ORDER BY or LIMIT, FOR UPDATE, QUALIFY, TABLESAMPLE, SELECT TOP, SELECT * EXCEPT, LIMIT 5, 10, EXPLAIN (FORMAT JSON), and aggregates with a second argument such as max(x, 2).

### Features

* **clickhouse:** run exact aggregates in ClickHouse ([#732](https://github.com/formosa-ventures/arneb/issues/732)) ([4d72e78](https://github.com/formosa-ventures/arneb/commit/4d72e78765b3ae698eccba14fe911334b2f5ff5a))
* **connectors:** fail only queries that read an unsupported Parquet column ([#722](https://github.com/formosa-ventures/arneb/issues/722)) ([71e6b02](https://github.com/formosa-ventures/arneb/commit/71e6b028e970d8363cea535bf06eca937b1b2b46)), refs [#708](https://github.com/formosa-ventures/arneb/issues/708)
* **connectors:** TLS to PostgreSQL and MySQL ([#725](https://github.com/formosa-ventures/arneb/issues/725)) ([6a9c1ab](https://github.com/formosa-ventures/arneb/commit/6a9c1abeec2eebe3608b3821a0edaf4d65dcecfb))
* **delta:** read Delta Lake tables by path ([#726](https://github.com/formosa-ventures/arneb/issues/726)) ([52a3162](https://github.com/formosa-ventures/arneb/commit/52a3162d0b9aee6ad3eb79d3bc98a5db84b959ea))
* **delta:** read Delta tables of a Hive Metastore ([#739](https://github.com/formosa-ventures/arneb/issues/739)) ([ca61933](https://github.com/formosa-ventures/arneb/commit/ca61933e7d5dc7673ef6bfa42e9a0e3e7011f38f))
* **functions:** add array and map functions ([#757](https://github.com/formosa-ventures/arneb/issues/757)) ([93bb3ee](https://github.com/formosa-ventures/arneb/commit/93bb3ee9223823bcea7d693207f91eca4cb3977a))
* **hive:** read array, map and struct columns ([#753](https://github.com/formosa-ventures/arneb/issues/753)) ([e0ec4e3](https://github.com/formosa-ventures/arneb/commit/e0ec4e38d1cef95c1098cbb3ddb1751d30c94f46))
* **iceberg:** CREATE TABLE and DROP TABLE in REST catalogs ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#734](https://github.com/formosa-ventures/arneb/issues/734)) ([2d96fdf](https://github.com/formosa-ventures/arneb/commit/2d96fdf76212e315a0e5147feadf365bdf1bac6f))
* **iceberg:** INSERT into partitioned tables ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#719](https://github.com/formosa-ventures/arneb/issues/719)) ([22a0cc4](https://github.com/formosa-ventures/arneb/commit/22a0cc475174f0566deb55a16ad57f1764d273c5))
* **iceberg:** read earlier snapshots with FOR VERSION / TIMESTAMP AS OF ([#747](https://github.com/formosa-ventures/arneb/issues/747)) ([896d7fd](https://github.com/formosa-ventures/arneb/commit/896d7fd61e46093fbf5589468c111124b2c64151))
* **iceberg:** read struct, list and map columns ([#751](https://github.com/formosa-ventures/arneb/issues/751)) ([84e8467](https://github.com/formosa-ventures/arneb/commit/84e84679cb7b87be0d1657175e32c7fceab575f3))
* **iceberg:** workers write the rows of INSERT and CREATE TABLE AS ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#738](https://github.com/formosa-ventures/arneb/issues/738)) ([52fef02](https://github.com/formosa-ventures/arneb/commit/52fef026af0d7860da4297b34dd6862a0c4416cb))
* **kafka:** read-only Kafka connector ([#754](https://github.com/formosa-ventures/arneb/issues/754)) ([f53560e](https://github.com/formosa-ventures/arneb/commit/f53560e638b280829524628033b9562fc47a6b89))
* **mysql:** read MariaDB, StarRocks and Doris ([#750](https://github.com/formosa-ventures/arneb/issues/750)) ([2048249](https://github.com/formosa-ventures/arneb/commit/20482493e214d00b89373aff3a9cf5bd977ed8a3))
* **planner:** UNNEST in FROM ([#756](https://github.com/formosa-ventures/arneb/issues/756)) ([c847ac1](https://github.com/formosa-ventures/arneb/commit/c847ac123fda7ecdb65c886a2b46723def5bc49f))
* **sql:** IS [NOT] DISTINCT FROM ([#759](https://github.com/formosa-ventures/arneb/issues/759)) ([31c5ea2](https://github.com/formosa-ventures/arneb/commit/31c5ea2c630e53340d7fd99c8efaf451adab1c0b))
* **sql:** max_by, min_by, arbitrary, count_if, approx_percentile, listagg ([#730](https://github.com/formosa-ventures/arneb/issues/730)) ([28d1784](https://github.com/formosa-ventures/arneb/commit/28d178487cc97107b45f6fc754c35afade1078cf))
* **sql:** ROWS frames with any start and end, and the WINDOW clause ([#728](https://github.com/formosa-ventures/arneb/issues/728)) ([e224c2f](https://github.com/formosa-ventures/arneb/commit/e224c2f519c77a043a3dbc8a9703ceb12300956e))
* **sqlserver:** read-only SQL Server connector ([#752](https://github.com/formosa-ventures/arneb/issues/752)) ([02d90cd](https://github.com/formosa-ventures/arneb/commit/02d90cdfe07e1c143d9d5d4a8cc76b4c69027c23)), refs [#635](https://github.com/formosa-ventures/arneb/issues/635)
* **sql:** struct fields by dotted name, map subscripts, JSON over pgwire ([#741](https://github.com/formosa-ventures/arneb/issues/741)) ([7238010](https://github.com/formosa-ventures/arneb/commit/7238010fcf691f67046b3424b0363fbe2e34cd7e))
* **sql:** VARBINARY keys, comparisons and X'...' literals ([#749](https://github.com/formosa-ventures/arneb/issues/749)) ([6e29a7e](https://github.com/formosa-ventures/arneb/commit/6e29a7ec4034abcc3ec81c3e8b0ed2f203f23cbd)), refs [#708](https://github.com/formosa-ventures/arneb/issues/708)


### Bug Fixes

* **connectors:** look for CSV codes with leading zeros in later files ([#727](https://github.com/formosa-ventures/arneb/issues/727)) ([ef32dca](https://github.com/formosa-ventures/arneb/commit/ef32dcae938545545bc915a2fdcb2a689d0c2d2a)), refs [#707](https://github.com/formosa-ventures/arneb/issues/707)
* **execution:** compare window keys by value ([#765](https://github.com/formosa-ventures/arneb/issues/765)) ([dd8e9ce](https://github.com/formosa-ventures/arneb/commit/dd8e9ce255e75cc3c09a643f6220c8781226607a))
* **pgwire:** preserve numeric-looking strings in text parameters ([#700](https://github.com/formosa-ventures/arneb/issues/700)) ([966c04e](https://github.com/formosa-ventures/arneb/commit/966c04edb0bd8f1d079bdfa7c645bbb82ae06f72))
* **pgwire:** route metadata queries by parsed SQL references ([#689](https://github.com/formosa-ventures/arneb/issues/689)) ([368a26e](https://github.com/formosa-ventures/arneb/commit/368a26e727b0a59a239b0700c2ff941547f345d2))
* **pgwire:** send bytea text with its \x prefix ([#768](https://github.com/formosa-ventures/arneb/issues/768)) ([23c4c89](https://github.com/formosa-ventures/arneb/commit/23c4c89d2b6927104a3843fdc527c45dfc0fd31e))
* **protocol:** send REAL values with their shortest digits ([#731](https://github.com/formosa-ventures/arneb/issues/731)) ([cfc8121](https://github.com/formosa-ventures/arneb/commit/cfc812192bb14ec976edc18d0ecc453bea139ee2))
* **rpc:** stop Flight calls from hanging when a connection closes ([#758](https://github.com/formosa-ventures/arneb/issues/758)) ([d84eb66](https://github.com/formosa-ventures/arneb/commit/d84eb66d45f3c00499c918b04c68ae0fbb3ac8d9))
* **server:** find the cause behind a lost reader ([#764](https://github.com/formosa-ventures/arneb/issues/764)) ([a9c2c91](https://github.com/formosa-ventures/arneb/commit/a9c2c911192705e7b3613a25ab55c60d4d824fb5))
* **sql:** refuse clauses that were ignored, support FETCH FIRST ([#724](https://github.com/formosa-ventures/arneb/issues/724)) ([373fd89](https://github.com/formosa-ventures/arneb/commit/373fd89b018788243f4a2f665f2f22c02b2dcef2))


### Performance Improvements

* **delta:** skip files by partition values and statistics ([#736](https://github.com/formosa-ventures/arneb/issues/736)) ([f0a15ae](https://github.com/formosa-ventures/arneb/commit/f0a15ae35d0b7f86b6cd89de0105e8a403b2681e))
* **planner:** push down comparisons with negative literals ([#729](https://github.com/formosa-ventures/arneb/issues/729)) ([58eaeaa](https://github.com/formosa-ventures/arneb/commit/58eaeaa4f78563b81a8f43d2078acd5f13d78f94))
* **server:** run equal stages of a query once ([#735](https://github.com/formosa-ventures/arneb/issues/735)) ([ec6b526](https://github.com/formosa-ventures/arneb/commit/ec6b52616a6ae93eebe3cfb3e729a56cc09f49b3))

## [0.3.8](https://github.com/formosa-ventures/arneb/compare/v0.3.7...v0.3.8) (2026-12-28)


### ⚠ BREAKING CHANGES

* **sql:** CREATE TABLE fails with 0A000 for what it used to ignore without a message: temporary tables, PRIMARY KEY, UNIQUE, CHECK, REFERENCES, DEFAULT, WITH (...), PARTITION BY, WITH NO DATA and a column list before AS SELECT. SQLAlchemy's metadata.create_all() for a table with a primary key, and CREATE TEMPORARY TABLE ... AS (which dbt uses for incremental models), now fail where they ran before.

### Features

* **cli:** build and run the embedded engine on Windows ([#717](https://github.com/formosa-ventures/arneb/issues/717)) ([538b99c](https://github.com/formosa-ventures/arneb/commit/538b99cb48df6bd00f0670283d0a74384c8fc52f))
* **connectors:** read Parquet columns of types SQL does not have ([#718](https://github.com/formosa-ventures/arneb/issues/718)) ([a0d28cb](https://github.com/formosa-ventures/arneb/commit/a0d28cb04b45de2d3aa41e6df26313a992d98f99)), refs [#708](https://github.com/formosa-ventures/arneb/issues/708)
* **iceberg:** CREATE TABLE AS SELECT in REST catalogs ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#694](https://github.com/formosa-ventures/arneb/issues/694)) ([a284a6c](https://github.com/formosa-ventures/arneb/commit/a284a6c9cd4c27d3809535ac63e4528a177a059d))
* **iceberg:** skip whole manifests by their partition summaries ([#639](https://github.com/formosa-ventures/arneb/issues/639)) ([#699](https://github.com/formosa-ventures/arneb/issues/699)) ([63787c0](https://github.com/formosa-ventures/arneb/commit/63787c0e10e78b487d540374ac3f52df9bd8c674))
* **mcp:** open a database on disk with `arneb mcp --db` ([#706](https://github.com/formosa-ventures/arneb/issues/706)) ([815243b](https://github.com/formosa-ventures/arneb/commit/815243b67d16dc074c11bceb6e84e8c245b2fee5)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)


### Bug Fixes

* **connectors:** read CSV codes with leading zeros as text ([#716](https://github.com/formosa-ventures/arneb/issues/716)) ([9c0513b](https://github.com/formosa-ventures/arneb/commit/9c0513ba5049d245a526123128ea353d5e2fd149)), refs [#707](https://github.com/formosa-ventures/arneb/issues/707)
* **engine:** convert inserted values as CAST does ([#696](https://github.com/formosa-ventures/arneb/issues/696)) ([b87baff](https://github.com/formosa-ventures/arneb/commit/b87baff5a2739486bdb29ecbc6dd2457ec5a9e8b))
* **engine:** evaluate scalar subqueries in every operator's expressions ([#703](https://github.com/formosa-ventures/arneb/issues/703)) ([0852f88](https://github.com/formosa-ventures/arneb/commit/0852f8865b524368f3074afadfe156b433988b76)), refs [#601](https://github.com/formosa-ventures/arneb/issues/601)
* **execution:** cast array elements as CAST does ([#715](https://github.com/formosa-ventures/arneb/issues/715)) ([55b0d65](https://github.com/formosa-ventures/arneb/commit/55b0d6568764eec2ab1e25cb0de7e868005c95fc)), refs [#693](https://github.com/formosa-ventures/arneb/issues/693)
* **execution:** refuse text that is no number ([#697](https://github.com/formosa-ventures/arneb/issues/697)) ([0acbade](https://github.com/formosa-ventures/arneb/commit/0acbaded7151fa36d268b698a6764e66b903cf35))
* **iceberg:** keep the branch's retention settings, report lost races as 40001 ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#709](https://github.com/formosa-ventures/arneb/issues/709)) ([5f49194](https://github.com/formosa-ventures/arneb/commit/5f49194923fa9d2a154e4accaf93e8520a008d2f))
* **pgwire:** describe prepared queries over system.runtime.queries ([#701](https://github.com/formosa-ventures/arneb/issues/701)) ([548ee79](https://github.com/formosa-ventures/arneb/commit/548ee79ebda4fd08edaed5dfd48b3675793bbe6e))
* **planner:** compare any time with a zoned literal ([#714](https://github.com/formosa-ventures/arneb/issues/714)) ([3a5c8d4](https://github.com/formosa-ventures/arneb/commit/3a5c8d41ce9a42978b776a943e08b8e2485a264c))
* **sql:** refuse CREATE TABLE parts it ignored ([#713](https://github.com/formosa-ventures/arneb/issues/713)) ([d8916a3](https://github.com/formosa-ventures/arneb/commit/d8916a370b5b6ed96b7cb5f5e4f13eca61a7402f))

## [0.3.7](https://github.com/formosa-ventures/arneb/compare/v0.3.6...v0.3.7) (2026-12-27)


### Features

* **agent:** record agent statements in the audit log ([#625](https://github.com/formosa-ventures/arneb/issues/625)) ([b8d951f](https://github.com/formosa-ventures/arneb/commit/b8d951f173150a68b041baa2c3ce9d8c62d1b958)), refs [#380](https://github.com/formosa-ventures/arneb/issues/380)
* **auth:** issue API tokens that can only read ([#623](https://github.com/formosa-ventures/arneb/issues/623)) ([8490784](https://github.com/formosa-ventures/arneb/commit/8490784ae76267fb80874f24be5d99deac319c80)), refs [#380](https://github.com/formosa-ventures/arneb/issues/380)
* **clickhouse:** read-only ClickHouse connector ([#662](https://github.com/formosa-ventures/arneb/issues/662)) ([2e28100](https://github.com/formosa-ventures/arneb/commit/2e281005516548b95572768f5470a012e9bb9c0a)), refs [#633](https://github.com/formosa-ventures/arneb/issues/633)
* **connectors:** two-phase write interface and sink back-pressure ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#656](https://github.com/formosa-ventures/arneb/issues/656)) ([1e46f63](https://github.com/formosa-ventures/arneb/commit/1e46f634da434d39f0ec8cbbddcb0662c84a265e))
* **execution:** add json_extract and approx_distinct ([#661](https://github.com/formosa-ventures/arneb/issues/661)) ([bfbc6bd](https://github.com/formosa-ventures/arneb/commit/bfbc6bdb9eb7db20dad103fe3c437b05fec98a40))
* **execution:** add LAG, LEAD, FIRST_VALUE, LAST_VALUE and NTILE ([#657](https://github.com/formosa-ventures/arneb/issues/657)) ([20d2fac](https://github.com/formosa-ventures/arneb/commit/20d2facd87c6cacb09429302a17538b21c625b10))
* **flight-sql:** send rows past 2 MiB and make the limits configurable ([#681](https://github.com/formosa-ventures/arneb/issues/681)) ([5b23dc5](https://github.com/formosa-ventures/arneb/commit/5b23dc50a5a3903572c763a822fab136a36ce5af))
* **iceberg:** commit appended files to a REST catalog ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#686](https://github.com/formosa-ventures/arneb/issues/686)) ([5e2a09f](https://github.com/formosa-ventures/arneb/commit/5e2a09f1fa2ad5e093d90ae35b4f966c269b9c03))
* **iceberg:** INSERT into REST catalog tables ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#692](https://github.com/formosa-ventures/arneb/issues/692)) ([b6c3cc6](https://github.com/formosa-ventures/arneb/commit/b6c3cc65d3608effb9070ec89a30aabdd2961baf))
* **iceberg:** read tables from an Iceberg REST catalog ([#642](https://github.com/formosa-ventures/arneb/issues/642)) ([90b16a9](https://github.com/formosa-ventures/arneb/commit/90b16a904d120480f3bc17ee3598ecc2be903795)), refs [#630](https://github.com/formosa-ventures/arneb/issues/630)
* **iceberg:** read tables with position and equality delete files ([#643](https://github.com/formosa-ventures/arneb/issues/643)) ([347c744](https://github.com/formosa-ventures/arneb/commit/347c74479f191d751338bfa246d11861ae91b956))
* **iceberg:** write Parquet data files ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#678](https://github.com/formosa-ventures/arneb/issues/678)) ([71d2ff0](https://github.com/formosa-ventures/arneb/commit/71d2ff0c8389257eec8dd01de026818fe919f679))
* **iceberg:** write v2 manifests and manifest lists ([#640](https://github.com/formosa-ventures/arneb/issues/640)) ([#664](https://github.com/formosa-ventures/arneb/issues/664)) ([56a04f7](https://github.com/formosa-ventures/arneb/commit/56a04f7a4405e6ba0eaea99c89766a0b05165f1b))
* **protocol:** add a read-only Arrow Flight SQL endpoint ([#566](https://github.com/formosa-ventures/arneb/issues/566)) ([569a122](https://github.com/formosa-ventures/arneb/commit/569a1227c31608cd200ca7c1285633b4000f2389))
* **protocol:** query tags from Trino and pgwire clients ([#624](https://github.com/formosa-ventures/arneb/issues/624)) ([37a0c35](https://github.com/formosa-ventures/arneb/commit/37a0c35f0f59e15cc2c8b3cd58474aa0466229f5)), refs [#380](https://github.com/formosa-ventures/arneb/issues/380)
* **sql:** CREATE VIEW and DROP VIEW ([#660](https://github.com/formosa-ventures/arneb/issues/660)) ([dcad846](https://github.com/formosa-ventures/arneb/commit/dcad846ded6de59d3acf951fec50d9dfc76afc06)), refs [#371](https://github.com/formosa-ventures/arneb/issues/371)
* **sql:** FILTER (WHERE ...) on aggregates ([#663](https://github.com/formosa-ventures/arneb/issues/663)) ([9f6c323](https://github.com/formosa-ventures/arneb/commit/9f6c323438edabf4980217a36b0edc281dba8a5c))
* **sql:** FILTER (WHERE ...) on approx_distinct ([#688](https://github.com/formosa-ventures/arneb/issues/688)) ([dba82bf](https://github.com/formosa-ventures/arneb/commit/dba82bfe43fc4e046e6efc65dec7fad931bdc8ac))
* **sql:** GROUP BY CUBE and GROUPING SETS ([#658](https://github.com/formosa-ventures/arneb/issues/658)) ([03d9000](https://github.com/formosa-ventures/arneb/commit/03d9000ae5b353ee5b3c7e5ec74d6614f1bca2a5))


### Bug Fixes

* **connectors:** merge NOT NULL over Parquet files ([#652](https://github.com/formosa-ventures/arneb/issues/652)) ([e42a599](https://github.com/formosa-ventures/arneb/commit/e42a599f0a7ab41c6fd3e9a618beb10ec1c3e6b6))
* **connectors:** read INT96 timestamps as micros ([#650](https://github.com/formosa-ventures/arneb/issues/650)) ([00acb00](https://github.com/formosa-ventures/arneb/commit/00acb006313ab8699ddb5a8cec0639e912ec124a))
* **execution:** keep group keys past 4 GiB apart ([#676](https://github.com/formosa-ventures/arneb/issues/676)) ([f1979c6](https://github.com/formosa-ventures/arneb/commit/f1979c6af20ba718d95c9a60a2251991044fcac6))
* **execution:** NaN is not equal to, less or greater than any value ([#674](https://github.com/formosa-ventures/arneb/issues/674)) ([e231182](https://github.com/formosa-ventures/arneb/commit/e231182f84c05301fd68c5c946c955599fa028e6))
* **execution:** spill a GROUP BY with an untyped NULL key ([#622](https://github.com/formosa-ventures/arneb/issues/622)) ([3c128d3](https://github.com/formosa-ventures/arneb/commit/3c128d3fe041642fc958034c9b400b31f00c344b))
* **execution:** stream ROLLUP output and limit its grouping sets ([#619](https://github.com/formosa-ventures/arneb/issues/619)) ([fb80b5a](https://github.com/formosa-ventures/arneb/commit/fb80b5aa887d46761e724d4d19ed63e2784ab6e3))
* **execution:** treat -0.0 and 0.0 as one value ([#654](https://github.com/formosa-ventures/arneb/issues/654)) ([028ae34](https://github.com/formosa-ventures/arneb/commit/028ae340267c707203b51761a39987e70ea25cc2)), refs [#602](https://github.com/formosa-ventures/arneb/issues/602)
* **flight-sql:** JDBC lockout, TLS flood and hidden errors of bound statements ([#675](https://github.com/formosa-ventures/arneb/issues/675)) ([c0a60d5](https://github.com/formosa-ventures/arneb/commit/c0a60d50834598baec6c4024469f65d2cd43a9f9))
* **hive:** match parquet columns by name ([#627](https://github.com/formosa-ventures/arneb/issues/627)) ([91372db](https://github.com/formosa-ventures/arneb/commit/91372db7d03928ada4059720e7587ab0fc1598f1))
* **pgwire:** decode inferred numeric text parameters exactly ([#671](https://github.com/formosa-ventures/arneb/issues/671)) ([#683](https://github.com/formosa-ventures/arneb/issues/683)) ([22a17be](https://github.com/formosa-ventures/arneb/commit/22a17be7ad73ddd1a06fb4e505a1ed758c56009c))
* **pgwire:** preserve FLOAT4 and FLOAT8 parameter types and precision ([#582](https://github.com/formosa-ventures/arneb/issues/582)) ([18472f9](https://github.com/formosa-ventures/arneb/commit/18472f9a2ffe8d56abe242cb537f89d73ac76ffb))
* **pgwire:** preserve numeric result OIDs across Bind ([#672](https://github.com/formosa-ventures/arneb/issues/672)) ([#682](https://github.com/formosa-ventures/arneb/issues/682)) ([2018896](https://github.com/formosa-ventures/arneb/commit/2018896fc77b836d049ea2bec1f4a3950664d3e6))
* **pgwire:** reject unsupported Bind format codes ([#673](https://github.com/formosa-ventures/arneb/issues/673)) ([#679](https://github.com/formosa-ventures/arneb/issues/679)) ([c21d85f](https://github.com/formosa-ventures/arneb/commit/c21d85f617e845de4dafc81e36c3c1d270329601))
* **planner:** apply the length of VARCHAR(n) casts ([#648](https://github.com/formosa-ventures/arneb/issues/648)) ([8607eeb](https://github.com/formosa-ventures/arneb/commit/8607eebe13eec297f174a77b0ec1534d8b3fa27d))
* **planner:** compare timestamps with and without a time zone ([#647](https://github.com/formosa-ventures/arneb/issues/647)) ([db190d7](https://github.com/formosa-ventures/arneb/commit/db190d78c88aeb9a3fb5532392bb12995f8ae5f5))
* **planner:** compute random() sort keys once ([#691](https://github.com/formosa-ventures/arneb/issues/691)) ([4d95f92](https://github.com/formosa-ventures/arneb/commit/4d95f92ee5c5b85ebc24f812b7fe1bf7c4002f0d)), refs [#684](https://github.com/formosa-ventures/arneb/issues/684)
* **planner:** fold LIMIT 0 into an empty relation ([#590](https://github.com/formosa-ventures/arneb/issues/590)) ([dd3795d](https://github.com/formosa-ventures/arneb/commit/dd3795dd2f5be363e0fffcb748c4c725e69c2211))
* **planner:** keep timestamp literals in the column's unit ([#649](https://github.com/formosa-ventures/arneb/issues/649)) ([67ef96c](https://github.com/formosa-ventures/arneb/commit/67ef96c6140c20f134eb52bb4003be69b1447935))
* **planner:** let a LIMIT stop only what it reads ([#651](https://github.com/formosa-ventures/arneb/issues/651)) ([8ac504f](https://github.com/formosa-ventures/arneb/commit/8ac504fada11c19fecfb6f12e576985c0fdaa3c7))


### Performance Improvements

* **execution:** keep only the best rows of ORDER BY with LIMIT ([#618](https://github.com/formosa-ventures/arneb/issues/618)) ([9449005](https://github.com/formosa-ventures/arneb/commit/9449005d43e400d2325555f1f78864b955f49e8c))
* **execution:** spill DISTINCT aggregates ([#620](https://github.com/formosa-ventures/arneb/issues/620)) ([f5eb7f0](https://github.com/formosa-ventures/arneb/commit/f5eb7f041a7263411433759de142a3f9a2d3e628))
* **execution:** spill UNION, INTERSECT and EXCEPT ([#621](https://github.com/formosa-ventures/arneb/issues/621)) ([7b32c81](https://github.com/formosa-ventures/arneb/commit/7b32c814ee736daf761d796841c8e335c064ef5a))
* **execution:** use top-k for hidden keys and OFFSET ([#677](https://github.com/formosa-ventures/arneb/issues/677)) ([4e68694](https://github.com/formosa-ventures/arneb/commit/4e6869405a2a6575e7bd200edd671e69b9bbbe17))
* **hive:** skip files of partitions the filters rule out ([#641](https://github.com/formosa-ventures/arneb/issues/641)) ([15b40f8](https://github.com/formosa-ventures/arneb/commit/15b40f8ec7657dac35e13725eb2d062451fe800f)), refs [#638](https://github.com/formosa-ventures/arneb/issues/638)
* **iceberg:** skip data files using partition values and column bounds ([#645](https://github.com/formosa-ventures/arneb/issues/645)) ([63838be](https://github.com/formosa-ventures/arneb/commit/63838bedc719c08ebf109a6ea2a713bb5fb6ae02)), refs [#639](https://github.com/formosa-ventures/arneb/issues/639)
* **planner:** plan an outer join as inner when it is one ([#628](https://github.com/formosa-ventures/arneb/issues/628)) ([552d51d](https://github.com/formosa-ventures/arneb/commit/552d51df5b215bc59597713d4b1acedcf0a72c59))
* **planner:** plan one-sided build joins as semi joins ([#585](https://github.com/formosa-ventures/arneb/issues/585)) ([c92109e](https://github.com/formosa-ventures/arneb/commit/c92109e9252ca38d5094098334e2263017fb13c0))

## [0.3.6](https://github.com/formosa-ventures/arneb/compare/v0.3.5...v0.3.6) (2026-12-25)


### Features

* **api:** typed clients checked against the /api/v2 OpenAPI document ([#570](https://github.com/formosa-ventures/arneb/issues/570)) ([fa65198](https://github.com/formosa-ventures/arneb/commit/fa65198a9925b72a39d6143188788cad789c9902))
* **arneb:** persistent local database (directory of Parquet + manifest) ([#574](https://github.com/formosa-ventures/arneb/issues/574)) ([228172a](https://github.com/formosa-ventures/arneb/commit/228172a2436eb563a3fd86994ec4c2fd3f6b466f))
* **mysql:** same-catalog join pushdown, off by default ([#587](https://github.com/formosa-ventures/arneb/issues/587)) ([9e51fe1](https://github.com/formosa-ventures/arneb/commit/9e51fe17be75c0868ac84549cf52fadb52a60eba))


### Bug Fixes

* **connectors:** open the file a path names ([#608](https://github.com/formosa-ventures/arneb/issues/608)) ([6e0636a](https://github.com/formosa-ventures/arneb/commit/6e0636a55bf334f20ae94b06a6cbcb1fcd9b3ad9))
* **connectors:** return scan columns as projected ([#604](https://github.com/formosa-ventures/arneb/issues/604)) ([8140a04](https://github.com/formosa-ventures/arneb/commit/8140a04862ce088d5af5ea3ddbb25e5270601b06))
* **engine:** keep the type of a scalar subquery's value ([#609](https://github.com/formosa-ventures/arneb/issues/609)) ([db10be7](https://github.com/formosa-ventures/arneb/commit/db10be7c981d83ddf5631c4a5c9dd6b5dd7ceaa2))
* **execution:** compute mod() like the % operator ([#611](https://github.com/formosa-ventures/arneb/issues/611)) ([9540cc0](https://github.com/formosa-ventures/arneb/commit/9540cc0847a9fc0e626941c0deb640e0782b8477))
* **execution:** count batches waiting between operators on the query pool ([#575](https://github.com/formosa-ventures/arneb/issues/575)) ([e25ae91](https://github.com/formosa-ventures/arneb/commit/e25ae911bd9e98c12ea6961b67ae592bbf0d59c9))
* **execution:** find values of every type in a long IN list ([#606](https://github.com/formosa-ventures/arneb/issues/606)) ([b52d938](https://github.com/formosa-ventures/arneb/commit/b52d93895188c12024e2348933bd345b921383ac))
* **execution:** keep the type of a TRY that always fails ([#610](https://github.com/formosa-ventures/arneb/issues/610)) ([dd88ed6](https://github.com/formosa-ventures/arneb/commit/dd88ed6a034fa5ee15e627796d0c7a3055e32c75))
* **execution:** reserve set-operation row sets against the memory pool ([#568](https://github.com/formosa-ventures/arneb/issues/568)) ([e31cb7e](https://github.com/formosa-ventures/arneb/commit/e31cb7ea108d5044d9e71bdac865487276883dfa)), refs [#564](https://github.com/formosa-ventures/arneb/issues/564)
* **execution:** run EXISTS with an outer-only condition ([#598](https://github.com/formosa-ventures/arneb/issues/598)) ([bfb272d](https://github.com/formosa-ventures/arneb/commit/bfb272dba4f3f2d1d627a73712fab6f275d2927f))
* **execution:** skip TopK input for ORDER BY with LIMIT 0 ([#581](https://github.com/formosa-ventures/arneb/issues/581)) ([3f4a76a](https://github.com/formosa-ventures/arneb/commit/3f4a76a397e28fc1368c184b1682441323ac592e)), refs [#579](https://github.com/formosa-ventures/arneb/issues/579)
* **planner:** coerce the expressions in a window call ([#607](https://github.com/formosa-ventures/arneb/issues/607)) ([77e6d92](https://github.com/formosa-ventures/arneb/commit/77e6d92d3a3cc36c1b54ae25fdb7c6e7e22a4f24))
* **planner:** compare subquery keys as `=` does ([#597](https://github.com/formosa-ventures/arneb/issues/597)) ([476e37f](https://github.com/formosa-ventures/arneb/commit/476e37f6d01710424bf3c2be8751077b2ea876e0))
* **planner:** keep a join's columns under OR subqueries ([#595](https://github.com/formosa-ventures/arneb/issues/595)) ([169616b](https://github.com/formosa-ventures/arneb/commit/169616bd352cb185fd971594cc098437840f7dc7))
* **planner:** tell look-alike expressions apart ([#596](https://github.com/formosa-ventures/arneb/issues/596)) ([4540f07](https://github.com/formosa-ventures/arneb/commit/4540f07278898b49bc66bb0c90545a1ef1a58fc3))
* run long operator chains without a crash ([#612](https://github.com/formosa-ventures/arneb/issues/612)) ([ccbc14c](https://github.com/formosa-ventures/arneb/commit/ccbc14c73f37c9f488da3f568294555f1c73da6f)), refs [#599](https://github.com/formosa-ventures/arneb/issues/599)


### Performance Improvements

* **execution:** bound the partial aggregate's state ([#580](https://github.com/formosa-ventures/arneb/issues/580)) ([cfa828a](https://github.com/formosa-ventures/arneb/commit/cfa828a6806222ea09471c31928331f8791c0dfa))
* **planner:** fold a dimension CASE over a filtered dimension when the join's dynamic filter reaches the fact ([#526](https://github.com/formosa-ventures/arneb/issues/526)) ([#576](https://github.com/formosa-ventures/arneb/issues/576)) ([b0e590a](https://github.com/formosa-ventures/arneb/commit/b0e590ad6eafce1ba688e4a6ff1081f019d03c6e))
* **planner:** split AVG over DECIMAL across workers ([#593](https://github.com/formosa-ventures/arneb/issues/593)) ([6610251](https://github.com/formosa-ventures/arneb/commit/6610251052887ed35da73de784dc23aff5611c60))
* **rpc:** accept 1 MiB HTTP/2 frames between nodes ([#613](https://github.com/formosa-ventures/arneb/issues/613)) ([fc8bddd](https://github.com/formosa-ventures/arneb/commit/fc8bddd8c68d38eb8b14e256d79e2c4e595f493c)), refs [#557](https://github.com/formosa-ventures/arneb/issues/557)

## [0.3.5](https://github.com/formosa-ventures/arneb/compare/v0.3.4...v0.3.5) (2026-12-19)


### Features

* **agent:** guardrails for agent statements (read-only, scan budget, tags) ([#561](https://github.com/formosa-ventures/arneb/issues/561)) ([73ffe92](https://github.com/formosa-ventures/arneb/commit/73ffe924e666d1d54054b501eeb4a51f89e645f1))
* **api:** OpenAPI 3.1 spec for /api/v2 with a router sync test ([#560](https://github.com/formosa-ventures/arneb/issues/560)) ([0ed3f46](https://github.com/formosa-ventures/arneb/commit/0ed3f467c219734d536651312fdc4225c7e1a173))
* **cli:** arneb admin over the manage routes ([#552](https://github.com/formosa-ventures/arneb/issues/552)) ([9c66807](https://github.com/formosa-ventures/arneb/commit/9c6680718af339d802a0746102ec382dba620c6c))


### Bug Fixes

* **connectors:** opt-in S3 runtime of its own (ARNEB_S3_IO_THREADS, off by default) ([#549](https://github.com/formosa-ventures/arneb/issues/549)) ([d6ef00a](https://github.com/formosa-ventures/arneb/commit/d6ef00aa06122c81e1a2231b5c70cce0ce4d17ba))
* **execution:** compare set-operation rows by value, not by text hash ([#562](https://github.com/formosa-ventures/arneb/issues/562)) ([a5501a7](https://github.com/formosa-ventures/arneb/commit/a5501a730520d7ac7da1cf0e5cd753b51d102140))
* **execution:** floor the grace pass-2 build chunk and yield during pass 2 ([#548](https://github.com/formosa-ventures/arneb/issues/548)) ([337cb67](https://github.com/formosa-ventures/arneb/commit/337cb674aaca89995d793017dffef0e4a7fbd228))
* **execution:** yield while a spilling aggregate merges ([#554](https://github.com/formosa-ventures/arneb/issues/554)) ([bfc25ef](https://github.com/formosa-ventures/arneb/commit/bfc25ef8a48155313a06c4cbfdfcbfbf290ad7e2))


### Performance Improvements

* **execution:** resolve a join's dynamic filter in its own task ([#534](https://github.com/formosa-ventures/arneb/issues/534)) ([#546](https://github.com/formosa-ventures/arneb/issues/546)) ([efa31e4](https://github.com/formosa-ventures/arneb/commit/efa31e4dc36e757ed3c91836a7d5f510a9f61dcc)), refs [#526](https://github.com/formosa-ventures/arneb/issues/526)
* **planner:** avoid building on the fact table in local joins ([#521](https://github.com/formosa-ventures/arneb/issues/521)) ([4429134](https://github.com/formosa-ventures/arneb/commit/4429134c76a0e4bafab7a01a3992d61668945415))
* **rpc:** ARNEB_FLIGHT_IO_THREADS sizes the Flight connection runtime, 0 turns it off ([#558](https://github.com/formosa-ventures/arneb/issues/558)) ([16e472c](https://github.com/formosa-ventures/arneb/commit/16e472c02252c073821016da4ace5917267c678d)), refs [#557](https://github.com/formosa-ventures/arneb/issues/557)

## [0.3.4](https://github.com/formosa-ventures/arneb/compare/v0.3.3...v0.3.4) (2026-12-15)


### Features

* **cli:** arneb sql remote mode over /api/v2, and arneb login ([#544](https://github.com/formosa-ventures/arneb/issues/544)) ([a10d8fb](https://github.com/formosa-ventures/arneb/commit/a10d8fb561e72bd47f7c08b998fc0fcc48cb8e58))
* **mcp:** catalog resources and explore/explain prompts (A3) ([#541](https://github.com/formosa-ventures/arneb/issues/541)) ([4cdc4ce](https://github.com/formosa-ventures/arneb/commit/4cdc4cee296525ab12099affc4f50d53376347d4)), refs [#379](https://github.com/formosa-ventures/arneb/issues/379)
* **spool:** add the arneb-spool crate for exchange spooling ([#248](https://github.com/formosa-ventures/arneb/issues/248) step 1) ([#527](https://github.com/formosa-ventures/arneb/issues/527)) ([6e8457f](https://github.com/formosa-ventures/arneb/commit/6e8457f1a2bfc92e7e9c2135db810d891211b0c0))
* **spool:** review follow-ups for [#527](https://github.com/formosa-ventures/arneb/issues/527) (separate upload, checksum, O(1) buffered bytes) ([#547](https://github.com/formosa-ventures/arneb/issues/547)) ([189768d](https://github.com/formosa-ventures/arneb/commit/189768dc4348c70f5afd900c7eaf78042e4a6437))


### Bug Fixes

* **connectors:** make Parquet scans wait for room under a memory cap ([#538](https://github.com/formosa-ventures/arneb/issues/538)) ([42b1c28](https://github.com/formosa-ventures/arneb/commit/42b1c28fe6bb23268c22da1a355fca51116f8bc6))
* **execution:** publish every dynamic filter a scan waits for ([#534](https://github.com/formosa-ventures/arneb/issues/534)) ([#536](https://github.com/formosa-ventures/arneb/issues/536)) ([a76c77e](https://github.com/formosa-ventures/arneb/commit/a76c77e59655565319b3b9ab2689870cd4563d89))
* **execution:** spill a window partition that does not fit under the query cap ([#528](https://github.com/formosa-ventures/arneb/issues/528)) ([1c70058](https://github.com/formosa-ventures/arneb/commit/1c700582d9ea7e7076efc158bd11fcd771c70899))
* **execution:** spill outer, residual and semi-join builds under a query memory cap ([#524](https://github.com/formosa-ventures/arneb/issues/524)) ([33a9250](https://github.com/formosa-ventures/arneb/commit/33a92506168c12b5dd86818447bee1cdf8e49b3f))
* **execution:** spill SortExec and the grace hash join under a query memory cap ([#522](https://github.com/formosa-ventures/arneb/issues/522)) ([c56ad66](https://github.com/formosa-ventures/arneb/commit/c56ad6651a181b2013d8ea974eecbd1f03293017))
* **execution:** split aggregate spill partitions that do not fit on reload ([#525](https://github.com/formosa-ventures/arneb/issues/525)) ([169f8a5](https://github.com/formosa-ventures/arneb/commit/169f8a5952b94a8a6eba1bcdfe1bdfe13fc8f0df))
* **execution:** stream nested-loop joins and yield so a cancel stops them ([#545](https://github.com/formosa-ventures/arneb/issues/545)) ([#553](https://github.com/formosa-ventures/arneb/issues/553)) ([ef6dde9](https://github.com/formosa-ventures/arneb/commit/ef6dde95f5fd6a0440f60fa391651570584cec40))
* **execution:** stream WindowExec by partition and reserve what it holds ([#523](https://github.com/formosa-ventures/arneb/issues/523)) ([7d84a82](https://github.com/formosa-ventures/arneb/commit/7d84a82b69a77612d60ac14b8f0414728854891b))
* **planner:** plan a UNION ALL chain as one flat union ([#533](https://github.com/formosa-ventures/arneb/issues/533)) ([#537](https://github.com/formosa-ventures/arneb/issues/537)) ([81c0161](https://github.com/formosa-ventures/arneb/commit/81c016168b770be4defa244cb18199e26ea8b305))
* **protocol:** SQLAlchemy 1.4 reflection over pgwire (pg_index.indexprs, boolean string literals) ([#529](https://github.com/formosa-ventures/arneb/issues/529)) ([08008ca](https://github.com/formosa-ventures/arneb/commit/08008caacae002b424573905b0bde48a65387f56))
* **rpc:** keep outbound Flight connections off the execution runtime ([#530](https://github.com/formosa-ventures/arneb/issues/530)) ([c42649e](https://github.com/formosa-ventures/arneb/commit/c42649e507e30f1579aab80b5de47508b2d37e23)), refs [#512](https://github.com/formosa-ventures/arneb/issues/512)


### Performance Improvements

* **planner:** trace dynamic filters through a PartialAggregate group key ([#531](https://github.com/formosa-ventures/arneb/issues/531)) ([c52c691](https://github.com/formosa-ventures/arneb/commit/c52c69168c6cf093cd88f8db0a05adc9690241e9)), refs [#526](https://github.com/formosa-ventures/arneb/issues/526)

## [0.3.3](https://github.com/formosa-ventures/arneb/compare/v0.3.2...v0.3.3) (2026-12-13)


### Features

* **postgresql:** push down TopN expressions ([#483](https://github.com/formosa-ventures/arneb/issues/483)) ([64fabb9](https://github.com/formosa-ventures/arneb/commit/64fabb9d7b391f9fe8b3db80b1620861d57feb16))
* **rpc:** free a broadcast buffer once every consumer has read it ([#498](https://github.com/formosa-ventures/arneb/issues/498)) ([5f2438b](https://github.com/formosa-ventures/arneb/commit/5f2438b81395523d231c9db66b65453e9648ceb2)), closes [#181](https://github.com/formosa-ventures/arneb/issues/181)


### Bug Fixes

* **execution:** ABS, CEIL and FLOOR of an integer keep its type when they run ([#487](https://github.com/formosa-ventures/arneb/issues/487)) ([97f0fb6](https://github.com/formosa-ventures/arneb/commit/97f0fb6fc0af2f295f8e1b85501a34e66242b993))
* **execution:** handle zero and negative substring positions ([#517](https://github.com/formosa-ventures/arneb/issues/517)) ([40e52dc](https://github.com/formosa-ventures/arneb/commit/40e52dc1705d93247c18d6341835e0d020800f42))
* **execution:** keep a shared hash-join build reserved through the probe ([#511](https://github.com/formosa-ventures/arneb/issues/511)) ([5d37eeb](https://github.com/formosa-ventures/arneb/commit/5d37eeb69e7d21073fea2d3dddd70fba68537a90))
* **execution:** reserve the exchange's received batches on the query pool ([#515](https://github.com/formosa-ventures/arneb/issues/515)) ([4382685](https://github.com/formosa-ventures/arneb/commit/43826851e11d298062fad5d2d0df44892e6aa10a))
* **execution:** ROUND of an integer and ABS/CEIL/FLOOR of a DECIMAL keep the input type ([#505](https://github.com/formosa-ventures/arneb/issues/505)) ([1281077](https://github.com/formosa-ventures/arneb/commit/1281077df554d521eb79893ad40f1327d6ff713d)), closes [#495](https://github.com/formosa-ventures/arneb/issues/495)
* **execution:** spill multi-partition hash aggregates under a query memory cap ([#519](https://github.com/formosa-ventures/arneb/issues/519)) ([e4156fe](https://github.com/formosa-ventures/arneb/commit/e4156fee039271535ef8593f468d4d878079b121))
* **planner:** keep the full catalog.schema.table qualifier on column references ([#501](https://github.com/formosa-ventures/arneb/issues/501)) ([2fce6ef](https://github.com/formosa-ventures/arneb/commit/2fce6ef2716f41e47f9fe65509c336512bc0877b))
* **protocol:** add pg_type.typdefault so SQLAlchemy 2.0 reflects columns ([#508](https://github.com/formosa-ventures/arneb/issues/508)) ([1184a59](https://github.com/formosa-ventures/arneb/commit/1184a59b00899fec9505b93f7cf01d57652e880d))
* **rpc:** retry ENOBUFS writes on Flight server connections ([#493](https://github.com/formosa-ventures/arneb/issues/493)) ([f6f7c48](https://github.com/formosa-ventures/arneb/commit/f6f7c48788ce165c071481dba83e32d505498216))
* **server:** release a restarted coordinator's finished outputs during a worker drain ([#502](https://github.com/formosa-ventures/arneb/issues/502)) ([80c6bc6](https://github.com/formosa-ventures/arneb/commit/80c6bc6883b39da3f98371129ebd5a191da643ab))
* **sql-parser:** accept the i64::MIN literal -9223372036854775808 ([#518](https://github.com/formosa-ventures/arneb/issues/518)) ([5dfa0cd](https://github.com/formosa-ventures/arneb/commit/5dfa0cd8c97ba180c31ae30b82a5b161b2b96595))


### Performance Improvements

* **execution:** cache merge head keys and reuse output buffers ([#494](https://github.com/formosa-ventures/arneb/issues/494)) ([7250566](https://github.com/formosa-ventures/arneb/commit/7250566a392d3136d9d1fe4cac8f349df5b3ad87))
* **execution:** fold resident aggregate groups in memory, spill their state only when it can't grow ([#507](https://github.com/formosa-ventures/arneb/issues/507)) ([712a496](https://github.com/formosa-ventures/arneb/commit/712a496dc1efc7eaa0a82269d2a5d952d926a16b))
* **execution:** merge sorted streams with a loser tree ([#486](https://github.com/formosa-ventures/arneb/issues/486)) ([275e32b](https://github.com/formosa-ventures/arneb/commit/275e32b3f11fc3746deab5d46e23668ee638535b))
* **execution:** prune unread window functions and count the narrowest column ([#482](https://github.com/formosa-ventures/arneb/issues/482)) ([74ecce3](https://github.com/formosa-ventures/arneb/commit/74ecce32261da92485abb9db3707335fac382811))
* **execution:** size grouped SUM/AVG state for the input type only ([#514](https://github.com/formosa-ventures/arneb/issues/514)) ([dc4b282](https://github.com/formosa-ventures/arneb/commit/dc4b2822ff29a4f53513de0fa10939c134481fa2))
* **execution:** slice SUBSTRING results from the input ([#504](https://github.com/formosa-ventures/arneb/issues/504)) ([e22f23b](https://github.com/formosa-ventures/arneb/commit/e22f23b40bfa738c79b39f624d7f32cda4439e8b))
* **execution:** stream HashAggregateExec output, reserved, beside no state ([#516](https://github.com/formosa-ventures/arneb/issues/516)) ([1b5101b](https://github.com/formosa-ventures/arneb/commit/1b5101b0b77ff7a6bbbc3768a760e5b4be953a62))
* **planner:** keep work over a set operation in its single task ([#454](https://github.com/formosa-ventures/arneb/issues/454)) ([#475](https://github.com/formosa-ventures/arneb/issues/475)) ([8a3530d](https://github.com/formosa-ventures/arneb/commit/8a3530d6250001acaea1b966da9b339ff4500797))
* **planner:** place a semi join below the deepest qualifying join ([#484](https://github.com/formosa-ventures/arneb/issues/484)) ([911146d](https://github.com/formosa-ventures/arneb/commit/911146d65675c2ee5baaa88ef00926df7f36b402))
* **planner:** sum a fact before a dimension CASE join ([#520](https://github.com/formosa-ventures/arneb/issues/520)) ([7fe25cd](https://github.com/formosa-ventures/arneb/commit/7fe25cde1d141458bc453fcdd614f7f0ab591743))
* **protocol:** reuse the built pg_catalog across statements of a connection ([#506](https://github.com/formosa-ventures/arneb/issues/506)) ([1751e3e](https://github.com/formosa-ventures/arneb/commit/1751e3e6ee7dc6edda7b104ba7e2b87fd9e95eb8))
* **rpc:** reuse one channel per worker for cancel_query and release_query ([#491](https://github.com/formosa-ventures/arneb/issues/491)) ([5da4636](https://github.com/formosa-ventures/arneb/commit/5da46366d2cf13aebcd0994ba04e1e1a35319312))

## [0.3.2](https://github.com/formosa-ventures/arneb/compare/v0.3.1...v0.3.2) (2026-12-07)


### Features

* **mysql:** aggregate and TopN pushdown ([#462](https://github.com/formosa-ventures/arneb/issues/462)) ([c41aa4e](https://github.com/formosa-ventures/arneb/commit/c41aa4e48cbe6db49b698a4b900ba9ce96398e05))
* **mysql:** read-only MySQL connector (Phase 3 M4 F3) ([#460](https://github.com/formosa-ventures/arneb/issues/460)) ([211cab6](https://github.com/formosa-ventures/arneb/commit/211cab6bcd97412ff721b116942b54741a4ceed6))
* **postgresql:** push joins between tables of one catalog (Phase 3 M4) ([#461](https://github.com/formosa-ventures/arneb/issues/461)) ([3e13049](https://github.com/formosa-ventures/arneb/commit/3e1304964e3ea11ff3676778457641df2d920912))
* **python:** the arneb Python package, embedded and remote (E5) ([#468](https://github.com/formosa-ventures/arneb/issues/468)) ([f60f536](https://github.com/formosa-ventures/arneb/commit/f60f536de371769edd577c80a2fb44f6936e689b))


### Bug Fixes

* **deps:** update serde_json to 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650 ([#485](https://github.com/formosa-ventures/arneb/issues/485)) ([d056db3](https://github.com/formosa-ventures/arneb/commit/d056db31ca9d1ac7094233b44660f581bd43f13e))
* **engine:** run nothing for plain EXPLAIN in distributed mode ([#470](https://github.com/formosa-ventures/arneb/issues/470)) ([0ba277b](https://github.com/formosa-ventures/arneb/commit/0ba277b92ab91334b92c986f200169d306f3faf7))
* **execution:** cast a timestamp to VARCHAR as Trino writes it ([#469](https://github.com/formosa-ventures/arneb/issues/469)) ([933cb64](https://github.com/formosa-ventures/arneb/commit/933cb648c586fdb11dacaf3a850c3c671378cf59)), closes [#464](https://github.com/formosa-ventures/arneb/issues/464)
* **execution:** hash-join on TINYINT, SMALLINT and TIMESTAMP keys ([#463](https://github.com/formosa-ventures/arneb/issues/463)) ([7d6bb04](https://github.com/formosa-ventures/arneb/commit/7d6bb0406a46b74f014cd6790a7c3a50c6aac5df))
* **planner:** count a multi-table join edge as connecting only once its tables are placed ([#453](https://github.com/formosa-ventures/arneb/issues/453)) ([#474](https://github.com/formosa-ventures/arneb/issues/474)) ([feed57b](https://github.com/formosa-ventures/arneb/commit/feed57b55552289589f6590ee966fd43f1441c29))
* **planner:** follow-ups to the outer join filter reviews ([#467](https://github.com/formosa-ventures/arneb/issues/467)) ([9e3bfc9](https://github.com/formosa-ventures/arneb/commit/9e3bfc9d78179bbf2d9d7488c246e5a6d697eed1))
* **planner:** plan join order without reading the host's CPU count ([#471](https://github.com/formosa-ventures/arneb/issues/471)) ([a479b65](https://github.com/formosa-ventures/arneb/commit/a479b65a9b1be3fe48a704d57bd031f7aaabaff6)), closes [#442](https://github.com/formosa-ventures/arneb/issues/442)
* **protocol:** pg_catalog follow-ups from [#188](https://github.com/formosa-ventures/arneb/issues/188) ([#481](https://github.com/formosa-ventures/arneb/issues/481)) ([f388dce](https://github.com/formosa-ventures/arneb/commit/f388dcee082c85180a76f2ccd523abd023d3da50))
* **protocol:** report unsupported SQL as feature_not_supported, not a syntax error ([75312bb](https://github.com/formosa-ventures/arneb/commit/75312bb63cbc32d3476c7112142d79a155300c04))
* **rpc:** h2 keep-alive on Flight client connections ([#472](https://github.com/formosa-ventures/arneb/issues/472)) ([1308972](https://github.com/formosa-ventures/arneb/commit/1308972843b008904939b7d732233c5d74dd4dd4)), closes [#440](https://github.com/formosa-ventures/arneb/issues/440)
* **sql:** refuse INTERSECT ALL, EXCEPT ALL and BY NAME ([#448](https://github.com/formosa-ventures/arneb/issues/448)) ([6ba678b](https://github.com/formosa-ventures/arneb/commit/6ba678b3567afa1e7c6583c3285c755d427d991c))
* **sql:** stop quietly when the reader of the output goes away ([#459](https://github.com/formosa-ventures/arneb/issues/459)) ([680025c](https://github.com/formosa-ventures/arneb/commit/680025c19d4d0e0e7036194824d8f2a05c24b8a9))


### Performance Improvements

* **execution:** stream CROSS JOIN output instead of materializing it ([#458](https://github.com/formosa-ventures/arneb/issues/458)) ([ea62ce6](https://github.com/formosa-ventures/arneb/commit/ea62ce6b8ed9cf4091b88101ead443e8e52a8df0))
* **planner:** filter an outer join's filled side on its key ([#450](https://github.com/formosa-ventures/arneb/issues/450)) ([754144f](https://github.com/formosa-ventures/arneb/commit/754144f4282ee16b8de2bc65b6684e3a972946ed))
* **planner:** join dimensions below a filtered LEFT JOIN ([#451](https://github.com/formosa-ventures/arneb/issues/451)) ([4236d3a](https://github.com/formosa-ventures/arneb/commit/4236d3ae21d20be8d731ba2ba40add61a47d66bd))

## [0.3.1](https://github.com/formosa-ventures/arneb/compare/v0.3.0...v0.3.1) (2026-12-06)


### Features

* **agent:** summarize the columns of a truncated result ([#432](https://github.com/formosa-ventures/arneb/issues/432)) ([c7b2883](https://github.com/formosa-ventures/arneb/commit/c7b28834772187b21233fd1d13c74484844d1db1))
* **arneb:** COPY ... TO in embedded mode and arneb sql ([#438](https://github.com/formosa-ventures/arneb/issues/438)) ([4829d45](https://github.com/formosa-ventures/arneb/commit/4829d452ed1e554048317b3207efe4289845093d))
* **cli:** arneb sql, a local REPL on the embedded engine ([#417](https://github.com/formosa-ventures/arneb/issues/417)) ([bde6821](https://github.com/formosa-ventures/arneb/commit/bde6821722dfe7799b3ef2ee383c7218b6d32a2b))
* **mcp:** arneb mcp over stdio, local and proxy ([#431](https://github.com/formosa-ventures/arneb/issues/431)) ([8716d78](https://github.com/formosa-ventures/arneb/commit/8716d78e5360696b8ead21a5cf4dfdd63fbf380a)), closes [#377](https://github.com/formosa-ventures/arneb/issues/377)
* **mcp:** rows as CSV or markdown, and a profile_table tool ([#429](https://github.com/formosa-ventures/arneb/issues/429)) ([31dd5f8](https://github.com/formosa-ventures/arneb/commit/31dd5f8fb344c8cdb3016e0876b913192c9dcbb6))
* **plugin:** Claude Code plugin with the arneb MCP server and a skill ([#433](https://github.com/formosa-ventures/arneb/issues/433)) ([41b6f51](https://github.com/formosa-ventures/arneb/commit/41b6f51726cafa6a9c77e95384a922f407a48fdd))
* **sql:** COPY (query) TO 'path' for Parquet, CSV and JSON files ([#427](https://github.com/formosa-ventures/arneb/issues/427)) ([9042840](https://github.com/formosa-ventures/arneb/commit/90428407220e767434e6bd69598f4af00554cc63))
* **sql:** read newline-delimited JSON with read_json ([#410](https://github.com/formosa-ventures/arneb/issues/410)) ([9be2e0a](https://github.com/formosa-ventures/arneb/commit/9be2e0ab9fd61fb109f72547f98cdb7f8f6c2df2))
* **sql:** stream arneb sql results as they are produced ([#436](https://github.com/formosa-ventures/arneb/issues/436)) ([433d76b](https://github.com/formosa-ventures/arneb/commit/433d76bd9f845323e6f674fd6d12aca0e1789543))
* **sql:** union_by_name for globs whose files differ in columns ([#412](https://github.com/formosa-ventures/arneb/issues/412)) ([c8b84e4](https://github.com/formosa-ventures/arneb/commit/c8b84e4131b357da4e464e113e3767d31e9edc23))


### Bug Fixes

* **arneb:** refuse writes to file tables by name ([#435](https://github.com/formosa-ventures/arneb/issues/435)) ([f0e8d3f](https://github.com/formosa-ventures/arneb/commit/f0e8d3fefa8e09befff40595e6a880a2c44e8fe0)), closes [#434](https://github.com/formosa-ventures/arneb/issues/434)
* **connectors:** read_json columns keep the order of the file's keys ([#441](https://github.com/formosa-ventures/arneb/issues/441)) ([a0bcf36](https://github.com/formosa-ventures/arneb/commit/a0bcf365abe04d3c79373b957abe783e84b2334c))
* **execution:** read ARNEB_AGG_SPILL like the other switches ([#422](https://github.com/formosa-ventures/arneb/issues/422)) ([c687ded](https://github.com/formosa-ventures/arneb/commit/c687dede368ec9821d8723d614eb888dca121dcd))
* **mcp:** limit local file reads to the given paths; proxy fixes ([#437](https://github.com/formosa-ventures/arneb/issues/437)) ([78d3649](https://github.com/formosa-ventures/arneb/commit/78d3649e90a25372d25e4e4344653e4800a0b3c2))
* **planner:** align typed set-operation columns when another is NULL ([#428](https://github.com/formosa-ventures/arneb/issues/428)) ([30c4dc4](https://github.com/formosa-ventures/arneb/commit/30c4dc4dad5e868eb47f728ec0e40e6ebeb87fb1))
* **planner:** keep the greedy join order on joined tables ([#443](https://github.com/formosa-ventures/arneb/issues/443)) ([85c5571](https://github.com/formosa-ventures/arneb/commit/85c5571d2973a9aacfda3e02062e05fbb71aab9d))


### Performance Improvements

* **planner:** push filters through renaming projections over aggregates ([#444](https://github.com/formosa-ventures/arneb/issues/444)) ([dd7df22](https://github.com/formosa-ventures/arneb/commit/dd7df22aed63c5f28b7912b3d30b0f27637dce1b))
* **planner:** scan INTERSECT and EXCEPT inputs in source fragments ([#445](https://github.com/formosa-ventures/arneb/issues/445)) ([88a2f5f](https://github.com/formosa-ventures/arneb/commit/88a2f5f5135b68ea08e161f2261524561a9f987d))

## [0.3.0](https://github.com/formosa-ventures/arneb/compare/v0.2.4...v0.3.0) (2026-12-03)


### Features

* **cli:** subcommand layout for the arneb binary ([#409](https://github.com/formosa-ventures/arneb/issues/409)) ([8557ef0](https://github.com/formosa-ventures/arneb/commit/8557ef0329ef6e9d9fb892b88368722ff57e70e7))
* execute DDL and DML in the engine ([#415](https://github.com/formosa-ventures/arneb/issues/415)) ([890ec53](https://github.com/formosa-ventures/arneb/commit/890ec5305cfc37e724db6b1f1216aa80744d2846))
* public Rust embedding API (the arneb crate) ([#411](https://github.com/formosa-ventures/arneb/issues/411)) ([3b03720](https://github.com/formosa-ventures/arneb/commit/3b03720ce4d7ad9cea45e75b12d814302a91ea28))
* **sql:** read CSV files directly with read_csv ([#403](https://github.com/formosa-ventures/arneb/issues/403)) ([5cd80a3](https://github.com/formosa-ventures/arneb/commit/5cd80a3a7ce56d81bf17f4a0149f7a03f8de9da3))
* **sql:** read Parquet files directly with read_parquet and FROM 'path' ([#402](https://github.com/formosa-ventures/arneb/issues/402)) ([9ed3632](https://github.com/formosa-ventures/arneb/commit/9ed36328a876907bb2826e1b8a77cc5d0cf01830))


### Bug Fixes

* **execution:** one wait deadline for a scan's dynamic filters ([#420](https://github.com/formosa-ventures/arneb/issues/420)) ([f3bb296](https://github.com/formosa-ventures/arneb/commit/f3bb296ba733ea3cf6cb43804c641bf050872add))
* **execution:** publish join filters while a blocking probe runs ([#421](https://github.com/formosa-ventures/arneb/issues/421)) ([834325d](https://github.com/formosa-ventures/arneb/commit/834325deaeba6ef082803c7c66dfd9a862a1be14))
* **planner:** follow up the [#388](https://github.com/formosa-ventures/arneb/issues/388) and [#390](https://github.com/formosa-ventures/arneb/issues/390) reviews ([#406](https://github.com/formosa-ventures/arneb/issues/406)) ([30e02a6](https://github.com/formosa-ventures/arneb/commit/30e02a619bfed01aab4cbb28b8bc76730c2eacde))
* **planner:** stop at window results when walking positions to scans ([#418](https://github.com/formosa-ventures/arneb/issues/418)) ([92d2921](https://github.com/formosa-ventures/arneb/commit/92d29217fa0dd042962089f537f9c8f21331885f))
* **state:** satisfy clippy needless_bool in refused_by_hook ([#416](https://github.com/formosa-ventures/arneb/issues/416)) ([d5c89fb](https://github.com/formosa-ventures/arneb/commit/d5c89fb22de92970eed68df1d7c4b6cdcc5e7f2d))


### Performance Improvements

* **execution:** spill aggregates by default ([#407](https://github.com/formosa-ventures/arneb/issues/407)) ([301bbfa](https://github.com/formosa-ventures/arneb/commit/301bbfad1462896d86db07f6eb6a8bbeff85de35))
* **planner:** dedup semi and anti join builds that read a join ([#387](https://github.com/formosa-ventures/arneb/issues/387)) ([274f268](https://github.com/formosa-ventures/arneb/commit/274f2683b99de7bb6668995aa1b95327f433afcf))

## [0.2.4](https://github.com/formosa-ventures/arneb/compare/v0.2.3...v0.2.4) (2026-12-01)


### Features

* **execution:** profile event for the streaming hash-join probe ([#300](https://github.com/formosa-ventures/arneb/issues/300)) ([57fac7a](https://github.com/formosa-ventures/arneb/commit/57fac7a691dd863fbaeebfebe71c853f60b45ac4))
* **execution:** say whether a streaming probe was polled ([#348](https://github.com/formosa-ventures/arneb/issues/348)) ([a7126aa](https://github.com/formosa-ventures/arneb/commit/a7126aa11f82ad14026294b2157ecf6852c98146))
* **postgresql:** add a catalog setting for aggregate pushdown ([#344](https://github.com/formosa-ventures/arneb/issues/344)) ([7152603](https://github.com/formosa-ventures/arneb/commit/7152603c3938a60676a07c620b4d2c33d3d99860))
* **postgresql:** push down boolean aggregates ([#350](https://github.com/formosa-ventures/arneb/issues/350)) ([dba0da4](https://github.com/formosa-ventures/arneb/commit/dba0da49c23349794ff3594257c7ac4a0abd44cc))
* **postgresql:** push down TopN queries ([#355](https://github.com/formosa-ventures/arneb/issues/355)) ([d16ba58](https://github.com/formosa-ventures/arneb/commit/d16ba58daae9e91903d95895428d61d7280534ef))


### Bug Fixes

* **execution:** account aggregate state at its real size ([#308](https://github.com/formosa-ventures/arneb/issues/308)) ([3e821e5](https://github.com/formosa-ventures/arneb/commit/3e821e587fa3d634c7b23e3c66ff9425c0dbdf01))
* **execution:** count(NULL) counts no rows ([#323](https://github.com/formosa-ventures/arneb/issues/323)) ([d61829e](https://github.com/formosa-ventures/arneb/commit/d61829ec3ba2c260976ef32dcfb8e63fbaa8179e))
* **execution:** enforce single-partition complete aggregate pushdown ([#343](https://github.com/formosa-ventures/arneb/issues/343)) ([3f16a8e](https://github.com/formosa-ventures/arneb/commit/3f16a8e6d30a033b2ee15832c0740af003c13eeb))
* **execution:** fail a BIGINT SUM that overflows; sum a distributed AVG(bigint) as DOUBLE ([#347](https://github.com/formosa-ventures/arneb/issues/347)) ([039255f](https://github.com/formosa-ventures/arneb/commit/039255fda030c73d607be6519defa7fae83f03db)), closes [#345](https://github.com/formosa-ventures/arneb/issues/345)
* **execution:** fail cleanly when the compact &lt;&gt; build can't re-read its input ([#332](https://github.com/formosa-ventures/arneb/issues/332)) ([389fab6](https://github.com/formosa-ventures/arneb/commit/389fab6ac4b77a6da42be410e5ddcd61139152ee)), closes [#325](https://github.com/formosa-ventures/arneb/issues/325)
* **execution:** stop an operator's spawned tasks when its output is dropped ([#337](https://github.com/formosa-ventures/arneb/issues/337)) ([6f41b22](https://github.com/formosa-ventures/arneb/commit/6f41b224c547584f68604cdb915542651c2b6e89)), closes [#335](https://github.com/formosa-ventures/arneb/issues/335)
* **execution:** stream the hash-join probe side by default ([#299](https://github.com/formosa-ventures/arneb/issues/299)) ([c9af5ed](https://github.com/formosa-ventures/arneb/commit/c9af5ed57fef59078efc6733f02ea13750ea633c))
* **planner:** count same-column point filters once ([#353](https://github.com/formosa-ventures/arneb/issues/353)) ([6c5a1cb](https://github.com/formosa-ventures/arneb/commit/6c5a1cb46fc86d442fa1094694ce5a29425a0aca))
* **planner:** estimate IS NULL on the outer join's null side ([#307](https://github.com/formosa-ventures/arneb/issues/307)) ([dfb6477](https://github.com/formosa-ventures/arneb/commit/dfb6477f059ed40e8ae6e86a92e74ff4805de9b7))
* **planner:** follow up the [#359](https://github.com/formosa-ventures/arneb/issues/359) review ([#390](https://github.com/formosa-ventures/arneb/issues/390)) ([fe4657d](https://github.com/formosa-ventures/arneb/commit/fe4657dec8a7e8e71f856011961a23401e2520ff))
* **planner:** keep the fragmenter's recursion frames small ([#389](https://github.com/formosa-ventures/arneb/issues/389)) ([252f1e1](https://github.com/formosa-ventures/arneb/commit/252f1e1250750248a7171f12e856256052c32a25))
* **planner:** resolve column statistics by position, not name ([#356](https://github.com/formosa-ventures/arneb/issues/356)) ([6f1b6e2](https://github.com/formosa-ventures/arneb/commit/6f1b6e28873821a685a0098862de4f8d7d13bfdc))
* **planner:** stop borrowing statistics by name at aggregates ([#392](https://github.com/formosa-ventures/arneb/issues/392)) ([ab28075](https://github.com/formosa-ventures/arneb/commit/ab280753179f111e2f75054fd49ffd3828c2e98e))
* **protocol:** report data errors with their SQLSTATE and Trino code ([#289](https://github.com/formosa-ventures/arneb/issues/289)) ([f3ff005](https://github.com/formosa-ventures/arneb/commit/f3ff005c4611e471c8779e06765a46b28895c883))
* **server:** end a worker's drain once the coordinator stops answering ([#334](https://github.com/formosa-ventures/arneb/issues/334)) ([db70126](https://github.com/formosa-ventures/arneb/commit/db701269b6f23004b7d49579f96dd445fcacb771))


### Performance Improvements

* **execution:** prune columns through UNION ALL, DISTINCT and Window ([#338](https://github.com/formosa-ventures/arneb/issues/338)) ([1861dac](https://github.com/formosa-ventures/arneb/commit/1861dac68d65f0326c8d2ed233466f67c13e69d7))
* **execution:** share one spill encoder across partitions ([#340](https://github.com/formosa-ventures/arneb/issues/340)) ([d706719](https://github.com/formosa-ventures/arneb/commit/d7067196d6bf79780d1d46f9d5d11d158bb1e44d)), closes [#317](https://github.com/formosa-ventures/arneb/issues/317)
* **execution:** spill later rows of resident aggregate groups ([#341](https://github.com/formosa-ventures/arneb/issues/341)) ([4e3e708](https://github.com/formosa-ventures/arneb/commit/4e3e708be3c5572b0d900016a8eb224850055c85))
* **execution:** spread a single-partition scan probe across cores ([#361](https://github.com/formosa-ventures/arneb/issues/361)) ([734120b](https://github.com/formosa-ventures/arneb/commit/734120bfa63aa3505894f16cd9dbf942c4bb6361))
* **planner:** filter group keys below the aggregate ([#354](https://github.com/formosa-ventures/arneb/issues/354)) ([e0c78ac](https://github.com/formosa-ventures/arneb/commit/e0c78ac1cce3986cb173ee9f87171fb44df8e022))
* **planner:** join dimensions before a LEFT JOIN to returns ([#388](https://github.com/formosa-ventures/arneb/issues/388)) ([ee26919](https://github.com/formosa-ventures/arneb/commit/ee26919f0c47c2f1cd08f74937116fa3e9fe4323))
* **planner:** place a semi join below the inner joins it filters ([#339](https://github.com/formosa-ventures/arneb/issues/339)) ([3f4076a](https://github.com/formosa-ventures/arneb/commit/3f4076ae275f5f5f10f2e0facd908d53c2f65ef0))
* **planner:** pre-aggregate a distributed ROLLUP at its finest level ([#362](https://github.com/formosa-ventures/arneb/issues/362)) ([6a69c4a](https://github.com/formosa-ventures/arneb/commit/6a69c4a89b942ab46b989cd0150fe186b28c6eca)), closes [#232](https://github.com/formosa-ventures/arneb/issues/232)
* **planner:** read UNION ALL branches in source fragments ([#359](https://github.com/formosa-ventures/arneb/issues/359)) ([661a907](https://github.com/formosa-ventures/arneb/commit/661a907769d347c9e5bd3d1388e7afadaac3c6f9))
* **planner:** split a GROUP BY that has no aggregates ([#320](https://github.com/formosa-ventures/arneb/issues/320)) ([127a7f2](https://github.com/formosa-ventures/arneb/commit/127a7f28dc9db70c5de438d90b91d44a5a35a404))
* **postgresql:** push down a GROUP BY that has no aggregate functions ([#352](https://github.com/formosa-ventures/arneb/issues/352)) ([d9ad20c](https://github.com/formosa-ventures/arneb/commit/d9ad20c44e96072f8aeed25df48397e9d6b7386f))
* **protocol:** run a repeated scalar subquery once ([#349](https://github.com/formosa-ventures/arneb/issues/349)) ([1364daf](https://github.com/formosa-ventures/arneb/commit/1364dafa3c48235e750fe80be2cfb344b21bd4ff))

## [0.2.3](https://github.com/formosa-ventures/arneb/compare/v0.2.2...v0.2.3) (2026-11-27)


### Features

* **postgresql:** push down single-table aggregates ([#319](https://github.com/formosa-ventures/arneb/issues/319)) ([9808b3a](https://github.com/formosa-ventures/arneb/commit/9808b3a33cf6bceb6afc3858c836b10b759ad979))
* **protocol:** G6 stage 2b-2 — Metabase over pgwire ([#277](https://github.com/formosa-ventures/arneb/issues/277)) ([f0b6380](https://github.com/formosa-ventures/arneb/commit/f0b63809e2a77ef1cb12e574826b07dbfdc746e7))
* **protocol:** SQLAlchemy reflection over pgwire (G6 2b-1, part 2/2) ([#276](https://github.com/formosa-ventures/arneb/issues/276)) ([08bef06](https://github.com/formosa-ventures/arneb/commit/08bef069d66d70cc36ee290d032fb8b2744392ec))


### Bug Fixes

* account percentile state in the memory pool; privilege checks without a session user ([#310](https://github.com/formosa-ventures/arneb/issues/310)) ([d62677b](https://github.com/formosa-ventures/arneb/commit/d62677be3f97829685051e030f1a42f0a2430403))
* **cluster:** run the root stage's heavy work on a worker, not the coordinator ([#306](https://github.com/formosa-ventures/arneb/issues/306)) ([e576180](https://github.com/formosa-ventures/arneb/commit/e576180ff3d88e746d4c59a60ff1a06d0a15d665))
* **cluster:** serve Flight on its own control runtime ([#294](https://github.com/formosa-ventures/arneb/issues/294)) ([f8dfe85](https://github.com/formosa-ventures/arneb/commit/f8dfe85af5835e3fc87ebaa449b8566d665fbfda))
* **execution:** reserve DISTINCT aggregate state against the memory pool ([#285](https://github.com/formosa-ventures/arneb/issues/285)) ([d4eba42](https://github.com/formosa-ventures/arneb/commit/d4eba42e3bcbfac3b876346ff35a554044c61a59))
* **protocol:** bind Extended Query parameters in a single tokenizer pass ([#284](https://github.com/formosa-ventures/arneb/issues/284)) ([10ad168](https://github.com/formosa-ventures/arneb/commit/10ad168e73f5c144ecc91cc6f0a19c01acbe57f8))
* **sql:** strict run-time casts, SMALLINT/TINYINT literals, FROM (VALUES) ([#286](https://github.com/formosa-ventures/arneb/issues/286)) ([24c8398](https://github.com/formosa-ventures/arneb/commit/24c839818ddffda61b990e1cfc36fe735248ba8a))


### Performance Improvements

* **connectors:** prune and push filters into registered Parquet files ([#296](https://github.com/formosa-ventures/arneb/issues/296)) ([7771909](https://github.com/formosa-ventures/arneb/commit/77719097443f7ec6cdf5600ee6384c66a2bce617))
* **connectors:** split a Parquet file by whole row groups when it has enough ([#311](https://github.com/formosa-ventures/arneb/issues/311)) ([78376f7](https://github.com/formosa-ventures/arneb/commit/78376f78f0004ec113ad0fc2b8b9977c37b73db5))
* **connectors:** split a single Parquet file into row-range partitions ([#291](https://github.com/formosa-ventures/arneb/issues/291)) ([febd9f4](https://github.com/formosa-ventures/arneb/commit/febd9f4260db2cbb5424a5e95f3e1b1e48333535))

## [0.2.2](https://github.com/formosa-ventures/arneb/compare/v0.2.1...v0.2.2) (2026-11-23)


### Features

* **engine:** arrays, ANY/ALL, array_agg and unnest (G6 2b-1, part 1/2) ([#275](https://github.com/formosa-ventures/arneb/issues/275)) ([74c07e6](https://github.com/formosa-ventures/arneb/commit/74c07e624abf4b67ef88288ff1cb52dd50b144fa))
* **planner:** GROUPING with several arguments and under a plain GROUP BY ([#288](https://github.com/formosa-ventures/arneb/issues/288)) ([f1d494e](https://github.com/formosa-ventures/arneb/commit/f1d494e21e958d5fbf19c07db03b110332ae7ae1))
* **planner:** plan IN subqueries in a not-false position ([#287](https://github.com/formosa-ventures/arneb/issues/287)) ([41b5f0f](https://github.com/formosa-ventures/arneb/commit/41b5f0fa395eeaf6e06814b5e1c2b547535a2458))


### Bug Fixes

* **cluster:** fail a distributed query as soon as one of its tasks fails ([#281](https://github.com/formosa-ventures/arneb/issues/281)) ([11f94c2](https://github.com/formosa-ventures/arneb/commit/11f94c26bdf8e18fedaa9e5365ba02e14e48f2d7))
* **cluster:** probe a silent worker before failing its queries ([#293](https://github.com/formosa-ventures/arneb/issues/293)) ([5bbecc6](https://github.com/formosa-ventures/arneb/commit/5bbecc68c92902df2844fa03ca105ac9eb914157))
* coerce TINYINT and SMALLINT like the other integer types ([#292](https://github.com/formosa-ventures/arneb/issues/292)) ([7538644](https://github.com/formosa-ventures/arneb/commit/75386446d0de9b854afa3015ad7149a27e589916))
* **execution:** stop spilling before the disk fills ([#280](https://github.com/formosa-ventures/arneb/issues/280)) ([303e1dd](https://github.com/formosa-ventures/arneb/commit/303e1ddf95b1b86d45426617cf75475d440e1895))
* **protocol:** honor pgwire CancelRequest ([#278](https://github.com/formosa-ventures/arneb/issues/278)) ([b4140d2](https://github.com/formosa-ventures/arneb/commit/b4140d266b436d8fbc6522811055c46b7f973d16))


### Performance Improvements

* **connectors:** prepare row-group pruning checks once per file ([#295](https://github.com/formosa-ventures/arneb/issues/295)) ([db27b69](https://github.com/formosa-ventures/arneb/commit/db27b690f0749bde01dd70c30d40862c28bf1a2a))
* **planner:** fuse the partial aggregate into the join fragment by default, keeping the join's tasks ([#282](https://github.com/formosa-ventures/arneb/issues/282)) ([ea99df0](https://github.com/formosa-ventures/arneb/commit/ea99df04c982655fbab7fd4496142c9fba0f15ef))

## [0.2.1](https://github.com/formosa-ventures/arneb/compare/v0.2.0...v0.2.1) (2026-11-20)


### Features

* run all 103 TPC-DS queries cell-identical to Trino ([#224](https://github.com/formosa-ventures/arneb/issues/224)) ([f1e5cde](https://github.com/formosa-ventures/arneb/commit/f1e5cdef515c05b6d193ff24a559be3a2dee92a8))


### Bug Fixes

* **execution:** hash-join on expression equality keys ([#253](https://github.com/formosa-ventures/arneb/issues/253)) ([a07bb5d](https://github.com/formosa-ventures/arneb/commit/a07bb5dda0778b571411b131fb7dea6d370d8ab9))
* **execution:** round half away from zero casting to integers ([#240](https://github.com/formosa-ventures/arneb/issues/240)) ([a4e1a0b](https://github.com/formosa-ventures/arneb/commit/a4e1a0b9d91a28a2ee31be864f39817561b5fe70))
* **execution:** split join output by bytes to avoid overflow ([#243](https://github.com/formosa-ventures/arneb/issues/243)) ([9720b3c](https://github.com/formosa-ventures/arneb/commit/9720b3c17a5c75755d6f29c5204c3dedb2c419ba))
* **planner:** keep IN over a multi-key GROUP BY as a semi join ([#241](https://github.com/formosa-ventures/arneb/issues/241)) ([2a6d08d](https://github.com/formosa-ventures/arneb/commit/2a6d08ddca790ebdfd4332819d60f76298b7582a))
* **planner:** keep multi-task fragments sound ([#257](https://github.com/formosa-ventures/arneb/issues/257)) ([d2cb484](https://github.com/formosa-ventures/arneb/commit/d2cb484aa3af4ec05e859800f534764c8fe09a51))
* **rpc:** end a worker heartbeat after 5 seconds ([#252](https://github.com/formosa-ventures/arneb/issues/252)) ([9035da5](https://github.com/formosa-ventures/arneb/commit/9035da53065c9f2dfe387f43403910ea41e5ce38))
* **server:** keep a reordering projection over an exchange ([#225](https://github.com/formosa-ventures/arneb/issues/225)) ([#235](https://github.com/formosa-ventures/arneb/issues/235)) ([bcbfce3](https://github.com/formosa-ventures/arneb/commit/bcbfce35cf7cca5970426700d113f5e58493ba0d))
* **server:** log a heartbeat dropped for getting no answer ([#254](https://github.com/formosa-ventures/arneb/issues/254)) ([62edc26](https://github.com/formosa-ventures/arneb/commit/62edc2629a9ac9a7db1e51e4c8608ee387b65e85))
* **server:** read one column when a plan needs none ([#259](https://github.com/formosa-ventures/arneb/issues/259)) ([3df261b](https://github.com/formosa-ventures/arneb/commit/3df261bb2d106c54fc7c79a5a348081cecdc5e0a))
* **server:** run the worker heartbeat loop on a dedicated thread ([#242](https://github.com/formosa-ventures/arneb/issues/242)) ([43a3ef9](https://github.com/formosa-ventures/arneb/commit/43a3ef9ae7cf952700de1653f10bed16d8dee42d))
* stop distributed dynamic filters from stalling scans ([#234](https://github.com/formosa-ventures/arneb/issues/234)) ([744d19d](https://github.com/formosa-ventures/arneb/commit/744d19da890cf2764b32e4610a093cd542f47bba))
* v0.2.0 review follow-ups (secrets check, shutdown wording, agent/MCP/OAuth nits) ([#226](https://github.com/formosa-ventures/arneb/issues/226)) ([6dad43e](https://github.com/formosa-ventures/arneb/commit/6dad43e6c0aaebe45930dd7e43564da407a754e6))

## [0.2.0](https://github.com/formosa-ventures/arneb/compare/v0.1.8...v0.2.0) (2026-11-07)


### Features

* agent query API (H2): discovery, explain, bounded async statements ([#216](https://github.com/formosa-ventures/arneb/issues/216)) ([2bae379](https://github.com/formosa-ventures/arneb/commit/2bae37991a6dd6d2246681f9cec920949b5d9160))
* headless API auth — tokens, state file, /api/v2 (H1) ([#215](https://github.com/formosa-ventures/arneb/issues/215)) ([6541da7](https://github.com/formosa-ventures/arneb/commit/6541da7b18067dc63939683fb5c223dc0a84ef8e))
* manage API (H4): privileges, cancel any query, cordon/drain, admission limits, audit log ([#218](https://github.com/formosa-ventures/arneb/issues/218)) ([fdab0c9](https://github.com/formosa-ventures/arneb/commit/fdab0c912be559692a732bdfcb4e862439f96236))
* **mcp:** OAuth 2.1 resource server for /mcp (H6) ([#220](https://github.com/formosa-ventures/arneb/issues/220)) ([1bbaa87](https://github.com/formosa-ventures/arneb/commit/1bbaa878a465376c26c1745ee59b1a25ec9ff984))
* remote MCP endpoint (H3): 18 agent tools over /api/v2 at /mcp ([#217](https://github.com/formosa-ventures/arneb/issues/217)) ([289341e](https://github.com/formosa-ventures/arneb/commit/289341e8bfeb7cea294ccf0247419692b57320c1))
* **server:** runtime config — rules, users, catalogs and settings changed at runtime (H5) ([#219](https://github.com/formosa-ventures/arneb/issues/219)) ([1a265af](https://github.com/formosa-ventures/arneb/commit/1a265af14b5826f6b625645df8a8604d06adb0d0))
* **sql-parser:** accept an alias on a parenthesized join ([#208](https://github.com/formosa-ventures/arneb/issues/208)) ([7f8a194](https://github.com/formosa-ventures/arneb/commit/7f8a1942c5738fd14b3d706f2020320ea7af7bd8))


### Bug Fixes

* **access:** check rules on the name the connector resolved ([#221](https://github.com/formosa-ventures/arneb/issues/221)) ([c7f35f0](https://github.com/formosa-ventures/arneb/commit/c7f35f0a120cf9683881ed2870014d88dceeb261))
* keep column aliases on FROM tables and subqueries ([#211](https://github.com/formosa-ventures/arneb/issues/211)) ([3a044be](https://github.com/formosa-ventures/arneb/commit/3a044be893b1311c45ade45f1414ac451779f0bc))

## [0.1.8](https://github.com/formosa-ventures/arneb/compare/v0.1.7...v0.1.8) (2026-10-30)


### Bug Fixes

* **execution:** copartitioned joins publish no partial cross-fragment domain ([#192](https://github.com/formosa-ventures/arneb/issues/192)) ([#198](https://github.com/formosa-ventures/arneb/issues/198)) ([32317b8](https://github.com/formosa-ventures/arneb/commit/32317b81eed9bdc1e180df7ba49ae41df0001da5))
* **execution:** stop per-partition grace builds dropping probe rows ([#191](https://github.com/formosa-ventures/arneb/issues/191)) ([2f9d3b1](https://github.com/formosa-ventures/arneb/commit/2f9d3b14be126aa4c5bcba17dee0591328f726eb))
* make null-extended outer join columns nullable ([#203](https://github.com/formosa-ventures/arneb/issues/203)) ([760a40f](https://github.com/formosa-ventures/arneb/commit/760a40fc99a327ceb4ae159e5b6d3c1f14ad5cfd))
* **planner:** offset the join key in right-preserved eager aggregation ([#206](https://github.com/formosa-ventures/arneb/issues/206)) ([6fa6e5a](https://github.com/formosa-ventures/arneb/commit/6fa6e5a4a99f2a10b0cdee914a6969536500c715))
* **sql-parser:** keep the joins inside parenthesized FROM ([#202](https://github.com/formosa-ventures/arneb/issues/202)) ([e84c66f](https://github.com/formosa-ventures/arneb/commit/e84c66f9cf86006f1912337381ade9ba5b9e21fb))

## [0.1.7](https://github.com/formosa-ventures/arneb/compare/v0.1.6...v0.1.7) (2026-10-26)


### Features

* client smoke test in CI and the client fixes it found (G6) ([#185](https://github.com/formosa-ventures/arneb/issues/185)) ([75be7e9](https://github.com/formosa-ventures/arneb/commit/75be7e9dceb353b939fe2c046dfb281f26370f46))
* file-based access control (G3) ([#183](https://github.com/formosa-ventures/arneb/issues/183)) ([d861726](https://github.com/formosa-ventures/arneb/commit/d861726985e74726b9aed70a28048548224bc8bd))
* GHCR images, Helm chart and kind acceptance test (P6) ([#182](https://github.com/formosa-ventures/arneb/issues/182)) ([5fc283a](https://github.com/formosa-ventures/arneb/commit/5fc283a763a9654d3f8f1ffe9c5eaf6072aed6e3))
* query retry after a worker loss (P4 stage 2) ([#184](https://github.com/formosa-ventures/arneb/issues/184)) ([c1a99b1](https://github.com/formosa-ventures/arneb/commit/c1a99b1a573e05daf095c5ac42e3e683082c68d8))
* queryable pg_catalog over pgwire (G6 stage 2a) ([#188](https://github.com/formosa-ventures/arneb/issues/188)) ([303c604](https://github.com/formosa-ventures/arneb/commit/303c604bf0337dd82150a764349c2a640f000755))

## [0.1.6](https://github.com/formosa-ventures/arneb/compare/v0.1.5...v0.1.6) (2026-10-25)


### Features

* cluster version handshake (G5) ([#178](https://github.com/formosa-ventures/arneb/issues/178)) ([a2534d1](https://github.com/formosa-ventures/arneb/commit/a2534d153ea89c7401887c69e28df6a1663fa83c))
* exchange observability, cancel race fix and concurrency soak test (Phase 3, G1/G2) ([#177](https://github.com/formosa-ventures/arneb/issues/177)) ([c001243](https://github.com/formosa-ventures/arneb/commit/c0012438cfd6a818ed6ee7c11866c81ff8d23763))
* worker graceful drain and release of finished queries (G4) ([#179](https://github.com/formosa-ventures/arneb/issues/179)) ([b3735e7](https://github.com/formosa-ventures/arneb/commit/b3735e748adcd9b05b2b4cb61bcbaee0d196eab6))

## [0.1.5](https://github.com/formosa-ventures/arneb/compare/v0.1.4...v0.1.5) (2026-10-22)


### Features

* bounded query history and system.runtime.queries (Phase 3 M3, P5) ([#173](https://github.com/formosa-ventures/arneb/issues/173)) ([1ac1e1b](https://github.com/formosa-ventures/arneb/commit/1ac1e1b2e5dd1e8819ea309d037a015ed7b73738))
* cross-source joins — PostgreSQL dimensions × Hive facts (Phase 3 M2, F4) ([#167](https://github.com/formosa-ventures/arneb/issues/167)) ([db6b2b6](https://github.com/formosa-ventures/arneb/commit/db6b2b6ee3fea0c22d72c33dd67fa21ec66f0274))
* fail queries cleanly when a worker is lost (Phase 3 M3, P4 stage 1) ([#171](https://github.com/formosa-ventures/arneb/issues/171)) ([79fe426](https://github.com/formosa-ventures/arneb/commit/79fe4263529dcf1864f7b097212003e808e72494))
* Prometheus /metrics, slow-query log and a Grafana dashboard (Phase 3 M3, P5) ([#172](https://github.com/formosa-ventures/arneb/issues/172)) ([29ac414](https://github.com/formosa-ventures/arneb/commit/29ac4141cd7ccb2a84d7f17679a17939128e3168))


### Bug Fixes

* **memory:** count a batch's shared allocations once (exec-memory-accounting 4.5) ([#169](https://github.com/formosa-ventures/arneb/issues/169)) ([00ce541](https://github.com/formosa-ventures/arneb/commit/00ce541c36589344db4f4b1132fec070920e452d))
* **rpc:** set TCP_NODELAY on accepted Flight connections (SF10 regression from [#136](https://github.com/formosa-ventures/arneb/issues/136)) ([#170](https://github.com/formosa-ventures/arneb/issues/170)) ([5d49c9f](https://github.com/formosa-ventures/arneb/commit/5d49c9fdc902653703f743167c5e9e8871f92680))

## [0.1.4](https://github.com/formosa-ventures/arneb/compare/v0.1.3...v0.1.4) (2026-10-20)


### Features

* PostgreSQL connector on a shared RDBMS framework (Phase 3 M2, F1+F2) ([#158](https://github.com/formosa-ventures/arneb/issues/158)) ([5c5ada9](https://github.com/formosa-ventures/arneb/commit/5c5ada9c6da7e76a89e0bdd15079e54589ab77f7))


### Bug Fixes

* **hive,iceberg:** every node computes the same scan partitions ([#160](https://github.com/formosa-ventures/arneb/issues/160)) ([cebfe9e](https://github.com/formosa-ventures/arneb/commit/cebfe9ef5028f1b8d41310517781e851c3684596)), closes [#157](https://github.com/formosa-ventures/arneb/issues/157)

## [0.1.3](https://github.com/formosa-ventures/arneb/compare/v0.1.2...v0.1.3) (2026-10-18)


### Features

* admission control — per-query memory limit, cluster cancel, query queue, statement timeout ([#138](https://github.com/formosa-ventures/arneb/issues/138)) ([656b747](https://github.com/formosa-ventures/arneb/commit/656b7477f91c382cef62f8e259f234f85c2ed25f))
* **connectors:** account Parquet scan decode buffers in the memory pool ([#137](https://github.com/formosa-ventures/arneb/issues/137)) ([33d675c](https://github.com/formosa-ventures/arneb/commit/33d675c576c20749cbc7b43cde0969bbe1f3d2e1))
* TLS, Trino Basic auth, and cluster RPC authentication (Phase 3 P3) ([#136](https://github.com/formosa-ventures/arneb/issues/136)) ([f9d85df](https://github.com/formosa-ventures/arneb/commit/f9d85dff59c627039b5479241c9325538bf0f3ad))


### Bug Fixes

* admission review follow-ups ([#145](https://github.com/formosa-ventures/arneb/issues/145)) ([#150](https://github.com/formosa-ventures/arneb/issues/150)) ([2c29cba](https://github.com/formosa-ventures/arneb/commit/2c29cbadc7fb0c6d631292543d729a0f9cf0b252))
* admission review nits from [#150](https://github.com/formosa-ventures/arneb/issues/150) ([#152](https://github.com/formosa-ventures/arneb/issues/152)) ([166247a](https://github.com/formosa-ventures/arneb/commit/166247a266b6dd98957b70cd847156fd764d7cf5))
* **connectors:** scan memory accounting follow-ups from [#137](https://github.com/formosa-ventures/arneb/issues/137) ([#148](https://github.com/formosa-ventures/arneb/issues/148)) ([6654007](https://github.com/formosa-ventures/arneb/commit/6654007b90853f9735560f90d9d9ba7c334882a5))
* **rpc:** refuse a broadcast resume past the end; cover the mid-batch resume ([#153](https://github.com/formosa-ventures/arneb/issues/153)) ([a7a9aeb](https://github.com/formosa-ventures/arneb/commit/a7a9aeb8a8e622aae88bb717d218f023295545eb))
* **rpc:** resume a broadcast exchange read after a transport break ([#140](https://github.com/formosa-ventures/arneb/issues/140)) ([4681f79](https://github.com/formosa-ventures/arneb/commit/4681f79784a3ee2fee96a16ea0c132fd6b61bbca))
* **rpc:** resume a broken broadcast read from the first undelivered row ([#147](https://github.com/formosa-ventures/arneb/issues/147)) ([dba1074](https://github.com/formosa-ventures/arneb/commit/dba107499264cad24012b5014232dda7f128281a))
* security review follow-ups ([#145](https://github.com/formosa-ventures/arneb/issues/145)) ([#149](https://github.com/formosa-ventures/arneb/issues/149)) ([135594b](https://github.com/formosa-ventures/arneb/commit/135594b45cd17c99b1e2b099cc8c838c4f28ec7b))
* **trino:** bound the auth verification queue and dedupe concurrent misses ([#151](https://github.com/formosa-ventures/arneb/issues/151)) ([13f2aae](https://github.com/formosa-ventures/arneb/commit/13f2aae0d12b29c885ce735613e632c3763d0219))

## [0.1.2](https://github.com/formosa-ventures/arneb/compare/v0.1.1...v0.1.2) (2026-10-15)


### Bug Fixes

* **compose:** initialize HMS Derby at build time for fresh hms-db volumes ([#125](https://github.com/formosa-ventures/arneb/issues/125)) ([1a12cd8](https://github.com/formosa-ventures/arneb/commit/1a12cd83ca76395549b1088dcf447ca8ae51ab35))
* **execution:** map cross-fragment filter consumers by source column ([#131](https://github.com/formosa-ventures/arneb/issues/131)) ([55a776f](https://github.com/formosa-ventures/arneb/commit/55a776f0ead63a9f769b336e03be01a7c6b41ab2))


### Performance Improvements

* **planner,server:** flip TPC-H q18 by building the smaller join side and parallelizing the IN-subquery final aggregate ([#118](https://github.com/formosa-ventures/arneb/issues/118)) ([6499e68](https://github.com/formosa-ventures/arneb/commit/6499e68b3b7c6ccd7c25e55e72724cfa8fa92b09))
* **planner:** default hash-partitioned semi/anti joins on (q21 -21%, q04 -22%, q22 -20% @ SF10) ([#127](https://github.com/formosa-ventures/arneb/issues/127)) ([fd4d292](https://github.com/formosa-ventures/arneb/commit/fd4d292bc0bee3a141c3a44934b014658d15fd91))
* **planner:** pre-filter decorrelated aggregates by the outer semi-join key set ([#123](https://github.com/formosa-ventures/arneb/issues/123)) ([7afe347](https://github.com/formosa-ventures/arneb/commit/7afe347639813b2b62a92be6da83ad0f0124430b))
* probe-side dynamic filters for partitioned semi/anti joins (q21 0.8x → 2.0x vs Trino @ SF10) ([#129](https://github.com/formosa-ventures/arneb/issues/129)) ([07adde7](https://github.com/formosa-ventures/arneb/commit/07adde7507ec7423331f58768b21b758a3245478))

## [0.1.1](https://github.com/formosa-ventures/arneb/compare/v0.1.0...v0.1.1) (2026-10-10)


### ⚠ BREAKING CHANGES

* binary renamed from trino-alt to arneb, config file from trino-alt.toml to arneb.toml, and env var prefix from TRINO_ to ARNEB_

### Features

* add Phase 2 distributed architecture and advanced SQL ([eea8f31](https://github.com/formosa-ventures/arneb/commit/eea8f31479fcdde87a3d44ad136924c7347afc79))
* add serde serialization to plan types ([6ac0ce9](https://github.com/formosa-ventures/arneb/commit/6ac0ce9cd8d1652993934b504be5fe4a4c76789c))
* **benchmark:** add TPC-H runner with 16 queries and data generation ([22e87a7](https://github.com/formosa-ventures/arneb/commit/22e87a72bf402f7d35f5c2f7b42b2c3eb78465f2))
* **catalog:** add catalog system with traits, in-memory impl, and manager ([69ca5c1](https://github.com/formosa-ventures/arneb/commit/69ca5c1154d461f4b06384107020d02722eb7e62))
* **common:** add trino-common crate with error types, data types, and config ([ec2985c](https://github.com/formosa-ventures/arneb/commit/ec2985c16b251aa2591947342faa4afdeff273f6))
* **connectors:** add DDLProvider trait and memory connector writes ([ac43595](https://github.com/formosa-ventures/arneb/commit/ac43595961a365d716ea13ca8d03db049454697a))
* **connectors:** add memory and file connectors with CSV/Parquet support ([9ddcff8](https://github.com/formosa-ventures/arneb/commit/9ddcff80627feaa95e324d07cfb679f615219e33))
* **connectors:** Parquet pushdown, type support, and benchmark infra ([#30](https://github.com/formosa-ventures/arneb/issues/30)) ([ae161bb](https://github.com/formosa-ventures/arneb/commit/ae161bbc42de5e9a00505473705840bf7dd676dc))
* **execution:** add 71 Trino scalar functions (batch 1) ([#79](https://github.com/formosa-ventures/arneb/issues/79)) ([12589f6](https://github.com/formosa-ventures/arneb/commit/12589f6437268a1b8577461b5dda142d4d2e0f73))
* **execution:** add async streaming execution and pushdown ([5b46b27](https://github.com/formosa-ventures/arneb/commit/5b46b27dd559078942c40003105d521dc4967399))
* **execution:** add execution engine with physical operators and expression evaluator ([6a558f2](https://github.com/formosa-ventures/arneb/commit/6a558f2cd305c5127c796473ea449675dd49a3ca))
* **execution:** add hash join operator and logical optimizer ([5effd29](https://github.com/formosa-ventures/arneb/commit/5effd290b74d63fa13c99a4e482ce49b15bd2dba))
* **execution:** add scalar functions, set ops, window, semi-join operators ([0fa554e](https://github.com/formosa-ventures/arneb/commit/0fa554e2054f4e4a73dcc83fb4cee0eb2734dcb7))
* **hive:** object store support, hive connector, and hms 4.x ([#18](https://github.com/formosa-ventures/arneb/issues/18)) ([6fd9a31](https://github.com/formosa-ventures/arneb/commit/6fd9a31fb417c83710b430671d35c739b45ee35b))
* **hive:** read ORC tables and partitioned Hive tables ([#113](https://github.com/formosa-ventures/arneb/issues/113)) ([f633055](https://github.com/formosa-ventures/arneb/commit/f6330558fd2d6d8379c2d5101794ed7525ab4e4c))
* **iceberg:** read-only Apache Iceberg tables via Hive Metastore ([#80](https://github.com/formosa-ventures/arneb/issues/80)) ([e13a2ab](https://github.com/formosa-ventures/arneb/commit/e13a2abb94ada3f7d6b78a16439688e702a776fe))
* modern Web UI with Vite 8, React 19, and shadcn/ui ([#9](https://github.com/formosa-ventures/arneb/issues/9)) ([d10554f](https://github.com/formosa-ventures/arneb/commit/d10554f712e2cfd49acdcd658a5c9ebf09639f6e))
* **parser:** add DDL/DML, CASE, subquery, CTE, window, set ops to AST ([71742b9](https://github.com/formosa-ventures/arneb/commit/71742b9eea95376cd823a1db6f5a37006749a9fa))
* **planner:** add aggregate fixes, subquery, set ops, window planning ([9973f04](https://github.com/formosa-ventures/arneb/commit/9973f04c60a3ca4620e3c6ff3520a39b0a045893))
* **planner:** add distributed planning infrastructure ([60eed62](https://github.com/formosa-ventures/arneb/commit/60eed6208cc681ab0935c90eb57bf308ac0418f2))
* **planner:** add query planner with AST-to-LogicalPlan conversion ([d134ec5](https://github.com/formosa-ventures/arneb/commit/d134ec58554f769841021ba63af2880b19ff1404))
* **planner:** source spans and type-coercion analyzer ([#42](https://github.com/formosa-ventures/arneb/issues/42)) ([bfb3e43](https://github.com/formosa-ventures/arneb/commit/bfb3e433878cc902bb384fdbe81c23cd8838a228))
* **protocol:** add extended query, pg_catalog metadata, SET/SHOW ([3125fc7](https://github.com/formosa-ventures/arneb/commit/3125fc78787bc02bc75dd132d281595ba0a39c6a))
* **protocol:** add PostgreSQL wire protocol handler with pgwire ([3def001](https://github.com/formosa-ventures/arneb/commit/3def001da175e37151210aa614d92482e7c787ed))
* **protocol:** add SCRAM-SHA-256 password authentication for pgwire ([#77](https://github.com/formosa-ventures/arneb/issues/77)) ([a1f0017](https://github.com/formosa-ventures/arneb/commit/a1f0017c1fd6ccf6cf30968f001ad2b9cc74e7fd))
* **protocol:** serve the Trino client REST protocol ([#78](https://github.com/formosa-ventures/arneb/issues/78)) ([c0e0d50](https://github.com/formosa-ventures/arneb/commit/c0e0d505bb0aac17b3f1f536bd352254a054370a))
* **protocol:** wire distributed execution path ([c28998f](https://github.com/formosa-ventures/arneb/commit/c28998fdd91a25e140acc28e0cd67b7a9c648518))
* **rpc:** add flight server and coordinator/worker split ([7a378a4](https://github.com/formosa-ventures/arneb/commit/7a378a471a3860eaff8d25b9a7b5855494e50dbc))
* **rpc:** add task submission and worker task manager ([10954cd](https://github.com/formosa-ventures/arneb/commit/10954cd6ee7b5de31b55a0424d1901377912b430))
* **server:** add --iterations to arneb hash-password ([#84](https://github.com/formosa-ventures/arneb/issues/84)) ([bc5d1a4](https://github.com/formosa-ventures/arneb/commit/bc5d1a476ac5ebbe30a9083759c9b1e2f3003c01))
* **server:** add trino-alt binary with end-to-end query pipeline ([1a431d7](https://github.com/formosa-ventures/arneb/commit/1a431d779efca932fb10d9cb572aaba1357428f1))
* **server:** add web UI with dashboard, REST API, cluster view ([dbb8525](https://github.com/formosa-ventures/arneb/commit/dbb85252567744db25862fb853900f6593ebfbad))
* **sql-parser:** add SQL parsing crate with AST types and sqlparser-rs conversion ([6aa8741](https://github.com/formosa-ventures/arneb/commit/6aa8741050ef6cf2adf7ab8605c8d525912d6690))
* **sql-parser:** native DATE 'YYYY-MM-DD' literal support ([#33](https://github.com/formosa-ventures/arneb/issues/33)) ([4a3b322](https://github.com/formosa-ventures/arneb/commit/4a3b3221653735742465c55398f1fdced6007bfd))


### Bug Fixes

* align SUM/AVG result types with Trino and support decimal/timestamp DISTINCT group keys ([#91](https://github.com/formosa-ventures/arneb/issues/91)) ([0169b72](https://github.com/formosa-ventures/arneb/commit/0169b7222f3bd8b594539eed0db3975a98020793))
* **benchmark:** correct local sf001 parquet types ([#41](https://github.com/formosa-ventures/arneb/issues/41)) ([c374fb7](https://github.com/formosa-ventures/arneb/commit/c374fb72a6268b38b2ee4b064a51254f379126c7))
* **ci:** patch h2/rustls advisories and clippy 1.99 double_must_use ([#87](https://github.com/formosa-ventures/arneb/issues/87)) ([45add6c](https://github.com/formosa-ventures/arneb/commit/45add6cf9bda827abdef678ddfd34166582c55d0))
* **docker:** pull MinIO images from quay.io ([#73](https://github.com/formosa-ventures/arneb/issues/73)) ([91aac59](https://github.com/formosa-ventures/arneb/commit/91aac59dac1d978e68e5bb6f86931d62067f06e0))
* **docs:** remove root CNAME that triggers Jekyll fallback ([e98d294](https://github.com/formosa-ventures/arneb/commit/e98d2946f6d3b3307a4afdf9cba131eba804ecbd))
* **execution:** emit typed NULLs from aggregates over empty input ([#82](https://github.com/formosa-ventures/arneb/issues/82)) ([8642801](https://github.com/formosa-ventures/arneb/commit/864280152905d0ed1a2b0799482a8863f208f810))
* **execution:** NULL join conditions, decimal SUM overflow, window decimal aggregates ([#94](https://github.com/formosa-ventures/arneb/issues/94)) ([c865ec1](https://github.com/formosa-ventures/arneb/commit/c865ec1b4531875a289f810428d57d6c6b116e45))
* **execution:** SUM/AVG over TINYINT/SMALLINT ([#102](https://github.com/formosa-ventures/arneb/issues/102)) ([bf9005e](https://github.com/formosa-ventures/arneb/commit/bf9005e8fc594928bcd0808c54c7b71ff015efff)), closes [#93](https://github.com/formosa-ventures/arneb/issues/93)
* **execution:** use Kleene three-valued logic for AND/OR ([#81](https://github.com/formosa-ventures/arneb/issues/81)) ([5a74191](https://github.com/formosa-ventures/arneb/commit/5a7419161586f4513aead86f11f8a7cae446910a))
* **execution:** window aggregates return Trino result types ([#108](https://github.com/formosa-ventures/arneb/issues/108)) ([6acd213](https://github.com/formosa-ventures/arneb/commit/6acd213f7c0ce8adfa8dccc25c2a751bb5b41135))
* **hive:** resolve table location per scan, not from a name-keyed cache ([#112](https://github.com/formosa-ventures/arneb/issues/112)) ([558f928](https://github.com/formosa-ventures/arneb/commit/558f928b04eece95e034800967a7c3b32a8572bd))
* **planner,execution:** Trino decimal arithmetic result types ([#100](https://github.com/formosa-ventures/arneb/issues/100)) ([8928952](https://github.com/formosa-ventures/arneb/commit/892895226362f39a320eec4e4bab9cfa0c1f849f))
* **planner:** coerce untyped NULL operands and stop folding overflowing ints ([#90](https://github.com/formosa-ventures/arneb/issues/90)) ([ce94267](https://github.com/formosa-ventures/arneb/commit/ce942677ccdb1a473e84bb6f08c4c86a7a4fc7dc))
* **planner:** fold comparisons with a NULL literal to NULL ([#83](https://github.com/formosa-ventures/arneb/issues/83)) ([2452024](https://github.com/formosa-ventures/arneb/commit/2452024d4a094af3a127beb9b0c3f142aa9a4a0d))
* **planner:** honor SELECT DISTINCT and ORDER BY/GROUP BY ordinals ([#105](https://github.com/formosa-ventures/arneb/issues/105)) ([f0d3e5e](https://github.com/formosa-ventures/arneb/commit/f0d3e5e6d1e17995e1fee56ad29e7f18cb9731b8))
* **planner:** plan SQL window functions into Window nodes ([#106](https://github.com/formosa-ventures/arneb/issues/106)) ([fcc334f](https://github.com/formosa-ventures/arneb/commit/fcc334ff04142784cde9edd0796f29d8ceb3da93)), closes [#104](https://github.com/formosa-ventures/arneb/issues/104)
* **planner:** POWER/POW return DOUBLE for integer arguments ([#109](https://github.com/formosa-ventures/arneb/issues/109)) ([2630a42](https://github.com/formosa-ventures/arneb/commit/2630a421df31d46d6fae324361b78644af714165))
* **pr30:** CI failures, TPC-H correctness, auto-gen rustfmt skip ([#31](https://github.com/formosa-ventures/arneb/issues/31)) ([4a8221d](https://github.com/formosa-ventures/arneb/commit/4a8221df52d9b0a755de86d4b3cac916be4744c9))
* **protocol:** hide empty schemas from metadata queries ([#27](https://github.com/formosa-ventures/arneb/issues/27)) ([8f45210](https://github.com/formosa-ventures/arneb/commit/8f452101ab877cf358b8500f78d7f2f3a2431a45))
* **protocol:** honor SET search_path per pgwire connection ([#101](https://github.com/formosa-ventures/arneb/issues/101)) ([e5aa0c9](https://github.com/formosa-ventures/arneb/commit/e5aa0c996f08c28e847d64dcb26310f514444963))
* **protocol:** send NULL-typed columns as SQL NULL over pgwire ([#110](https://github.com/formosa-ventures/arneb/issues/110)) ([6c877e2](https://github.com/formosa-ventures/arneb/commit/6c877e296445e549df15358c006266eeaeb99b43))
* **release:** tag releases as vX.Y.Z without the component name ([#89](https://github.com/formosa-ventures/arneb/issues/89)) ([28b1751](https://github.com/formosa-ventures/arneb/commit/28b1751e4c4d3506f09123414abbcc95e24d5f3e))
* **release:** use simple release type with workspace version jsonpath ([#86](https://github.com/formosa-ventures/arneb/issues/86)) ([0033ab4](https://github.com/formosa-ventures/arneb/commit/0033ab4c005074fa6503e2ee514e5c9756e8657c))
* **sql-parser:** type decimal literals as Trino DECIMAL(p,s) ([#103](https://github.com/formosa-ventures/arneb/issues/103)) ([1fab4b4](https://github.com/formosa-ventures/arneb/commit/1fab4b4e2c169c7a28eaed7caf3b3a8faa4f71a0))


### Performance Improvements

* **execution:** TPC-H 16/16 vs Trino + 1.17x quick-win speedup ([#47](https://github.com/formosa-ventures/arneb/issues/47)) ([06329c0](https://github.com/formosa-ventures/arneb/commit/06329c063b28e1c30f59f5f43527dfb9e26c340c))
* ship the validated TPC-H config and fix the estimate behind it ([#74](https://github.com/formosa-ventures/arneb/issues/74)) ([f7e46e2](https://github.com/formosa-ventures/arneb/commit/f7e46e28f94c4fde52b9ada989a1c6689dab8702))
* TPC-H engine optimizations and arneb-vs-Trino benchmark ([#62](https://github.com/formosa-ventures/arneb/issues/62)) ([aab31fb](https://github.com/formosa-ventures/arneb/commit/aab31fb46423574d6150342634610cca5e4c1474))


### Code Refactoring

* rename project from trino-alt to Arneb ([b9a52cf](https://github.com/formosa-ventures/arneb/commit/b9a52cf37565d7fb51bec993415e353564b5791a))

## Changelog
