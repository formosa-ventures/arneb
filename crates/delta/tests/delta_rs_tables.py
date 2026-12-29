"""Writes the Delta tables under `delta-rs/` with the `deltalake` package.

usage: delta_rs_tables.py OUTPUT_DIRECTORY

Written with deltalake 1.7.0.
"""
import datetime
import shutil
import sys

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

out = sys.argv[1]


def rows(ids, day):
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "day": pa.array([datetime.date(2024, 1, day)] * len(ids), pa.date32()),
        "at": pa.array(
            [datetime.datetime(2024, 1, day, 6, 7, 8, 9, tzinfo=datetime.timezone.utc)] * len(ids),
            pa.timestamp("us", tz="UTC"),
        ),
        "v": pa.array([f"v{i}" for i in ids]),
    })


# Append, delete, merge small files, checkpoint, then overwrite one partition
# and append again.
path = f"{out}/partitioned"
shutil.rmtree(path, ignore_errors=True)
write_deltalake(path, rows([1, 2, 3], 1), partition_by=["day", "at"])
write_deltalake(path, rows([4, 5], 2), mode="append")
write_deltalake(path, rows([6], 2), mode="append")
table = DeltaTable(path)
table.delete("id = 2")
table.optimize.compact()
table.create_checkpoint()
write_deltalake(path, rows([7], 1), mode="overwrite", predicate="day = '2024-01-01'")
write_deltalake(path, rows([8], 3), mode="append")
