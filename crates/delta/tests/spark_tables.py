"""Writes the Delta tables under `spark/` with Spark and Delta Lake.

usage: spark_tables.py OUTPUT_DIRECTORY

Written with pyspark 4.0.1 and delta-spark_2.13 4.0.0 (with its dependencies
in PYSPARK_SUBMIT_ARGS="--jars ... pyspark-shell"). Hadoop's `.*.crc` files and
empty directories were deleted afterwards.
"""
import shutil
import sys

from pyspark.sql import SparkSession

out = sys.argv[1]
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.databricks.delta.snapshotPartitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)


def table(name, statements):
    path = f"{out}/{name}"
    shutil.rmtree(path, ignore_errors=True)
    for s in statements:
        spark.sql(s.replace("{t}", f"delta.`{path}`"))


NO_DV = "'delta.enableDeletionVectors' = 'false'"

# Every primitive type, with NULLs, and a nested column.
table("types", [
    "CREATE TABLE {t} (b BOOLEAN, i8 TINYINT, i16 SMALLINT, i32 INT, i64 BIGINT, f32 FLOAT, "
    "f64 DOUBLE, d9 DECIMAL(9,2), d38 DECIMAL(38,10), s STRING, bin BINARY, d DATE, "
    f"ts TIMESTAMP, ntz TIMESTAMP_NTZ, arr ARRAY<INT>) USING delta TBLPROPERTIES ({NO_DV})",
    "INSERT INTO {t} VALUES (true, 1, 2, 3, 4, 1.5, 2.5, 12.34, 1234567890.0123456789, 'x', "
    "X'0AFF', DATE'2024-02-29', TIMESTAMP'2024-02-29 12:34:56.123456', "
    "TIMESTAMP_NTZ'1965-01-01 00:00:00.000001', array(1, 2)), "
    "(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null)",
])

# Partition values of several types, one that needs escaping, and NULL.
table("partitioned", [
    "CREATE TABLE {t} (id INT, day DATE, region STRING, at TIMESTAMP) "
    f"USING delta PARTITIONED BY (region, day, at) TBLPROPERTIES ({NO_DV})",
    "INSERT INTO {t} VALUES "
    "(1, DATE'2024-01-01', 'a/b %20é', TIMESTAMP'2024-01-01 01:02:03.5'), "
    "(2, null, null, null), "
    "(3, DATE'1969-12-31', 'plain', TIMESTAMP'1969-12-31 23:59:59')",
])

# Rows removed by rewriting files, small files merged, then a checkpoint
# and a commit after it.
table("rewritten", [
    "CREATE TABLE {t} (id INT, v STRING) USING delta TBLPROPERTIES "
    f"({NO_DV}, 'delta.checkpointInterval' = '4')",
    "INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    "INSERT INTO {t} VALUES (4, 'd')",
    "DELETE FROM {t} WHERE id = 2",
    "OPTIMIZE {t}",
    "UPDATE {t} SET v = 'z' WHERE id = 3",
    "INSERT INTO {t} VALUES (5, 'e')",
])

# Rows removed by deletion vectors, twice in one file.
table("deletion_vectors", [
    "CREATE TABLE {t} (id BIGINT, v STRING) USING delta "
    "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
    "INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, concat('v', id) FROM range(1000)",
    "DELETE FROM {t} WHERE id % 10 = 3",
    "DELETE FROM {t} WHERE id BETWEEN 500 AND 599",
    "UPDATE {t} SET v = 'new' WHERE id = 7",
])

# Columns renamed, dropped and added again under an old name.
for mode in ("name", "id"):
    table(f"mapped_by_{mode}", [
        "CREATE TABLE {t} (id INT, a STRING, p STRING, gone STRING) USING delta "
        f"PARTITIONED BY (p) TBLPROPERTIES ('delta.columnMapping.mode' = '{mode}', {NO_DV})",
        "INSERT INTO {t} VALUES (1, 'one', 'x', 'old')",
        "ALTER TABLE {t} RENAME COLUMN a TO b",
        "ALTER TABLE {t} RENAME COLUMN p TO part",
        "ALTER TABLE {t} DROP COLUMN gone",
        "ALTER TABLE {t} ADD COLUMN gone STRING",
        "ALTER TABLE {t} ADD COLUMN `a` INT",
        "INSERT INTO {t} (id, b, part, gone, a) VALUES (2, 'two', 'y', 'new', 20)",
    ])

# Column types widened after files were written.
table("widened", [
    f"CREATE TABLE {{t}} (id INT, s SMALLINT, f FLOAT, d DECIMAL(6,2)) USING delta TBLPROPERTIES "
    f"('delta.enableTypeWidening' = 'true', {NO_DV})",
    "INSERT INTO {t} VALUES (1, 2, 1.5, 3.25)",
    "ALTER TABLE {t} ALTER COLUMN id TYPE BIGINT",
    "ALTER TABLE {t} ALTER COLUMN s TYPE INT",
    "ALTER TABLE {t} ALTER COLUMN f TYPE DOUBLE",
    "ALTER TABLE {t} ALTER COLUMN d TYPE DECIMAL(12,4)",
    "INSERT INTO {t} VALUES (5000000000, 70000, 0.1, 12345678.1234)",
])

# Arrays, maps and structs in each other, whose fields change after the first
# file was written. Without column mapping, fields can only be added.
for mode in ("none", "name", "id"):
    table(f"nested_{mode}", [
        "CREATE TABLE {t} (id INT, s STRUCT<city: STRING, gone: STRING, geo: STRUCT<lat: INT>>, "
        "a ARRAY<STRUCT<sku: STRING, qty: INT>>, m MAP<STRING, STRUCT<n: INT>>, aa ARRAY<ARRAY<INT>>) "
        f"USING delta TBLPROPERTIES ('delta.columnMapping.mode' = '{mode}', "
        f"'delta.enableTypeWidening' = 'true', {NO_DV})",
        "INSERT INTO {t} VALUES "
        "(1, struct('Taipei', 'old', struct(25)), array(struct('x', 1), null), "
        "map('k', struct(7), 'z', null), array(array(1, null), null, array())), "
        "(2, null, null, null, null), "
        "(3, struct(null, null, null), array(), map(), array())",
        *([] if mode == "none" else [
            "ALTER TABLE {t} RENAME COLUMN s.city TO town",
            "ALTER TABLE {t} RENAME COLUMN a.element.sku TO code",
            "ALTER TABLE {t} DROP COLUMN s.gone",
            "ALTER TABLE {t} ADD COLUMN s.gone STRING AFTER town",
        ]),
        "ALTER TABLE {t} ADD COLUMN s.geo.lon INT FIRST",
        "ALTER TABLE {t} ADD COLUMN m.value.added STRING",
        "ALTER TABLE {t} ALTER COLUMN a.element.qty TYPE BIGINT",
        "INSERT INTO {t} VALUES (4, struct('Tainan', 'new', struct(120, 23)), "
        "array(struct('y', 5000000000)), map('k', struct(8, 'yes')), array(array(9)))",
    ])

# A v2 checkpoint, with sidecar files.
table("v2_checkpoint", [
    "CREATE TABLE {t} (id INT) USING delta TBLPROPERTIES "
    f"('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '2', {NO_DV})",
    "INSERT INTO {t} VALUES (1)",
    "INSERT INTO {t} VALUES (2)",
    "INSERT INTO {t} VALUES (3)",
])

table("empty", [f"CREATE TABLE {{t}} (id INT, v STRING) USING delta TBLPROPERTIES ({NO_DV})"])
