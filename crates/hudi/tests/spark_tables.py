"""Writes the Hudi tables under `data/` with Spark.

usage: spark_tables.py OUTPUT_DIRECTORY

Run with pyspark 3.5.7 once with each of these in
PYSPARK_SUBMIT_ARGS="--jars hudi-spark3.5-bundle_2.12-VERSION.jar pyspark-shell":

    0.15.0  into data/v6    table version 6
    1.0.2   into data/v8    table version 8; only some are kept
    1.2.1   into data/v9    table version 9

`upgraded` is then written by 0.15.0 and, with the argument `upgrade`, by
1.2.1. Files that Arneb does not read are deleted afterwards.
"""
import os
import shutil
import sys

from pyspark.sql import SparkSession

out = os.path.abspath(sys.argv[1])
upgrade = sys.argv[2:] == ["upgrade"]
spark = (
    SparkSession.builder.master("local[2]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
# One file group per partition and commit, small files, and no metadata table.
SETTINGS = {
    "hoodie.metadata.enable": "false",
    "hoodie.index.bloom.num_entries": "10",
    "hoodie.upsert.shuffle.parallelism": "1",
    "hoodie.insert.shuffle.parallelism": "1",
    "hoodie.bulkinsert.shuffle.parallelism": "1",
    "hoodie.delete.shuffle.parallelism": "1",
    "hoodie.finalize.write.parallelism": "1",
}


def tidy(path):
    for root, dirs, files in os.walk(path, topdown=False):
        for f in files:
            if f.endswith(".crc") or f.endswith(".properties.backup"):
                os.remove(f"{root}/{f}")
        for d in dirs:
            if d in (".temp", ".aux", ".heartbeat", ".bucket_index", "metadata", ".index_defs", ".locks"):
                shutil.rmtree(f"{root}/{d}", ignore_errors=True)
            elif not os.listdir(f"{root}/{d}"):
                os.rmdir(f"{root}/{d}")


def table(name, statements, settings={}, keep=False):
    path = f"{out}/{name}"
    if not keep:
        shutil.rmtree(path, ignore_errors=True)
    settings = SETTINGS | settings
    for k, v in settings.items():
        spark.sql(f"SET {k}={v}")
    name = f"t_{name}"
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    for s in statements:
        print("  ", s, flush=True)
        spark.sql(s.replace("{t}", name).replace("{path}", f"LOCATION '{path}'"))
    spark.sql(f"REFRESH TABLE {name}")
    print("==", name)
    for row in spark.table(name).collect():
        print("  ", row)
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    for k in settings:
        spark.conf.unset(k)
    tidy(path)


if upgrade:
    table("upgraded", [
        "CREATE TABLE {t} USING hudi {path}",
        "INSERT INTO {t} VALUES (3, 'c')",
        "UPDATE {t} SET v = 'new' WHERE id = 1",
    ], keep=True)
    sys.exit()

# Every type, with NULLs: written by an insert, and by the writer that merges
# an update with the rows that were there.
COLUMNS = (
    "id INT, b BOOLEAN, i8 TINYINT, i16 SMALLINT, i64 BIGINT, f32 FLOAT, f64 DOUBLE, "
    "d9 DECIMAL(9,2), d38 DECIMAL(38,10), s STRING, bin BINARY, d DATE, ts TIMESTAMP, "
    "arr ARRAY<INT>, m MAP<STRING, INT>, st STRUCT<a: INT, l: ARRAY<STRUCT<x: STRING, y: INT>>>"
)
VALUES = (
    "true, 1, 2, 4, 1.5, 2.5, 12.34, 1234567890.0123456789, 'x', X'0AFF', DATE'2024-02-29', "
    "TIMESTAMP'2024-02-29 12:34:56.123456', array(1, 2), map('k', 7, 'n', null), "
    "named_struct('a', 1, 'l', array(named_struct('x', 'y', 'y', 2), named_struct('x', null, 'y', 3)))"
)
table("types", [
    f"CREATE TABLE {{t}} ({COLUMNS}) USING hudi TBLPROPERTIES (primaryKey = 'id') {{path}}",
    f"INSERT INTO {{t}} VALUES (1, {VALUES}), (2, {', '.join(['null'] * 15)})",
    "UPDATE {t} SET i8 = 3 WHERE id = 1",
])
table("types_bulk", [
    f"CREATE TABLE {{t}} ({COLUMNS}) USING hudi TBLPROPERTIES (primaryKey = 'id') {{path}}",
    f"INSERT INTO {{t}} VALUES (1, {VALUES}), (2, {', '.join(['null'] * 15)}), "
    f"(3, {VALUES.replace('array(1, 2)', 'array(1, null)')})",
    # The other writer cannot write NULL in an array.
], {"hoodie.spark.sql.insert.into.operation": "bulk_insert"})

# Changed rows, partitions replaced and deleted, and values that need care.
table("partitioned", [
    "CREATE TABLE {t} (id INT, v STRING, day DATE, region STRING) USING hudi "
    "PARTITIONED BY (day, region) TBLPROPERTIES (primaryKey = 'id') {path}",
    "INSERT INTO {t} VALUES (1, 'a', DATE'2024-01-01', 'x'), (2, 'b', DATE'2024-01-01', 'x'), "
    "(3, 'c', DATE'2024-01-02', 'x'), (4, 'd', DATE'2024-01-02', 'y z'), (5, 'e', null, null), "
    "(6, 'f', DATE'2024-01-03', 'x')",
    "UPDATE {t} SET v = 'new' WHERE id = 1",
    "DELETE FROM {t} WHERE id = 2",
    "INSERT OVERWRITE {t} VALUES (7, 'g', DATE'2024-01-02', 'x')",
    "ALTER TABLE {t} DROP PARTITION (day = '2024-01-03', region = 'x')",
], {"hoodie.datasource.overwrite.mode": "dynamic"})
table("encoded", [
    "CREATE TABLE {t} (id INT, region STRING) USING hudi PARTITIONED BY (region) "
    "TBLPROPERTIES (primaryKey = 'id', hoodie.datasource.write.hive_style_partitioning = 'false', "
    "hoodie.datasource.write.partitionpath.urlencode = 'true') {path}",
    "INSERT INTO {t} VALUES (1, 'a/b %20é'), (2, 'plain'), (3, null), (4, '')",
])
table("slashes", [
    "CREATE TABLE {t} (id INT, region STRING) USING hudi PARTITIONED BY (region) "
    "TBLPROPERTIES (primaryKey = 'id') {path}",
    "INSERT INTO {t} VALUES (1, 'a/b é'), (2, 'c')",
])

# Small files merged by clustering, old ones cleaned, old commits archived.
table("maintained", [
    "CREATE TABLE {t} (id INT, v STRING) USING hudi TBLPROPERTIES (primaryKey = 'id') {path}",
    *[f"INSERT INTO {{t}} VALUES ({i}, 'v{i}')" for i in range(1, 5)],
    "CALL run_clustering(table => '{t}')",
    "INSERT INTO {t} VALUES (5, 'v5')",
    "DELETE FROM {t} WHERE id = 2",
    *[f"UPDATE {{t}} SET v = 'u{i}' WHERE id = 5" for i in range(4)],
], {
    "hoodie.parquet.small.file.limit": "0",
    "hoodie.clean.commits.retained": "1",
    "hoodie.cleaner.commits.retained": "1",
    "hoodie.keep.min.commits": "2",
    "hoodie.keep.max.commits": "3",
    "hoodie.commits.archival.batch": "1",
})

# Columns added, and one widened, after files were written.
table("evolved", [
    "CREATE TABLE {t} (id INT, n INT, s STRUCT<a: INT>) USING hudi "
    "TBLPROPERTIES (primaryKey = 'id') {path}",
    "INSERT INTO {t} VALUES (1, 10, named_struct('a', 1))",
    "ALTER TABLE {t} ADD COLUMNS (added STRING)",
    "INSERT INTO {t} VALUES (2, 20, named_struct('a', 2), 'x')",
], {"hoodie.parquet.small.file.limit": "0"})
path = f"{out}/evolved"
# 0.15 refuses a field that is new in a struct.
struct = "named_struct('a', 3)" if out.endswith("v6") else "named_struct('a', 3, 'b', 'y')"
(
    spark.sql(f"SELECT 3 AS id, 5000000000L AS n, {struct} AS s, 'z' AS added")
    .write.format("hudi").mode("append").options(**SETTINGS)
    .options(**{"hoodie.table.name": "t_evolved", "hoodie.datasource.write.recordkey.field": "id",
                "hoodie.datasource.write.operation": "insert", "hoodie.parquet.small.file.limit": "0"})
    .save(path)
)
tidy(path)

# Written by a job: the partition is the month of a timestamp, and the
# partition column is only in the path.
frame = spark.sql(
    "SELECT * FROM VALUES (1, 1704067200000L, 'x'), (2, 1706745600000L, 'y') AS t(id, at, p)"
)
JOB = SETTINGS | {
    "hoodie.datasource.write.recordkey.field": "id",
    "hoodie.datasource.write.operation": "bulk_insert",
}
for name, options in {
    "by_month": {
        "hoodie.datasource.write.partitionpath.field": "at",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
        "hoodie.keygen.timebased.timestamp.type": "EPOCHMILLISECONDS",
        "hoodie.keygen.timebased.output.dateformat": "yyyy/MM",
    },
    "dropped": {
        "hoodie.datasource.write.partitionpath.field": "p",
        "hoodie.datasource.write.drop.partition.columns": "true",
    },
    "no_meta_columns": {
        "hoodie.populate.meta.fields": "false",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.partitionpath.field": "p",
    },
}.items():
    path = f"{out}/{name}"
    (
        frame.write.format("hudi").mode("overwrite").options(**JOB)
        .options(**{"hoodie.table.name": name}).options(**options).save(path)
    )
    tidy(path)

table("empty", [
    "CREATE TABLE {t} (id INT, v STRING) USING hudi TBLPROPERTIES (primaryKey = 'id') {path}",
])

# Not read: a merge-on-read table, and one whose columns were renamed.
table("merge_on_read", [
    "CREATE TABLE {t} (id INT, v STRING) USING hudi TBLPROPERTIES (primaryKey = 'id', type = 'mor') {path}",
    "INSERT INTO {t} VALUES (1, 'a')",
    "UPDATE {t} SET v = 'new' WHERE id = 1",
])
table("renamed", [
    "CREATE TABLE {t} (id INT, v STRING) USING hudi TBLPROPERTIES (primaryKey = 'id') {path}",
    "INSERT INTO {t} VALUES (1, 'a')",
    "ALTER TABLE {t} RENAME COLUMN v TO w",
], {"hoodie.schema.on.read.enable": "true", "hoodie.datasource.write.schema.allow.auto.evolution.column.drop": "true"})

table("upgraded", [
    "CREATE TABLE {t} (id INT, v STRING) USING hudi TBLPROPERTIES (primaryKey = 'id') {path}",
    "INSERT INTO {t} VALUES (1, 'a'), (2, 'b')",
    "DELETE FROM {t} WHERE id = 2",
])
