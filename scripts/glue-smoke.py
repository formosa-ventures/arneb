#!/usr/bin/env python3
"""Seed Moto and RustFS and check the Hive catalog through pgwire.

Start RustFS with docker compose up -d --wait s3 and run moto_server
on port 5000. Build arneb and run this script with the Python packages
listed in the Glue smoke job in .github/workflows/ci.yml.
"""

import os
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import boto3
import psycopg
import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as parquet
from pyiceberg.catalog.glue import GlueCatalog

GLUE = "http://127.0.0.1:" + str(int(os.getenv("MOTO_PORT", "5000")))
S3 = "http://127.0.0.1:" + str(int(os.getenv("RUSTFS_PORT", "9000")))
REGION = "us-east-1"
BUCKET = "glue-" + uuid.uuid4().hex
DB = BUCKET.replace("-", "_")
ROOT = f"s3://{BUCKET}"
BINARY = Path(os.getenv("ARNEB_BIN", "target/debug/arneb")).resolve()


def seed() -> None:
    s3 = boto3.client("s3", endpoint_url=S3, region_name=REGION)
    glue = boto3.client("glue", endpoint_url=GLUE, region_name=REGION)
    s3.create_bucket(Bucket=BUCKET)
    glue.create_database(DatabaseInput={"Name": DB})

    descriptor = {
        "Columns": [{"Name": "id", "Type": "bigint"}],
        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    }

    def upload(prefix: str, value: int, use_orc: bool = False) -> None:
        out = pa.BufferOutputStream()
        data = pa.table({"id": [value]})
        if use_orc:
            orc.write_table(data, out)
        else:
            parquet.write_table(data, out)

        ext = "orc" if use_orc else "parquet"
        s3.put_object(Bucket=BUCKET, Key=f"{prefix}/part.{ext}", Body=out.getvalue().to_pybytes())

    for name in ("pq", "orc_data", "parts", "acid"):
        sd = dict(descriptor, Location=f"{ROOT}/{name}/")
        if name == "orc_data":
            sd["InputFormat"] = "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"

        glue.create_table(
            DatabaseName=DB,
            TableInput={
                "Name": name,
                "StorageDescriptor": sd,
                "TableType": "EXTERNAL_TABLE",
                "PartitionKeys": [{"Name": "p", "Type": "int"}] if name == "parts" else [],
                "Parameters": {"transactional": "true"} if name == "acid" else {},
            },
        )

        # A root file must never leak into a scan of registered partitions.
        upload(name, 99 if name == "parts" else 42, name == "orc_data")

    # A hidden first column must not change the physical position of id.
    for name, writer, input_format in [
        ("pos_pq", parquet.write_table, descriptor["InputFormat"]),
        ("pos_orc", orc.write_table, "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"),
    ]:
        out = pa.BufferOutputStream()
        writer(pa.table({"_col0": [11], "_col1": [22]}), out)
        s3.put_object(Bucket=BUCKET, Key=f"{name}/part", Body=out.getvalue().to_pybytes())

        glue.create_table(
            DatabaseName=DB,
            TableInput={
                "Name": name,
                "TableType": "EXTERNAL_TABLE",
                "StorageDescriptor": {
                    "Location": f"{ROOT}/{name}/",
                    "Columns": [{"Name": "x"}, {"Name": "id", "Type": "bigint"}],
                    "InputFormat": input_format,
                },
            },
        )

    for p in (1, 2):
        prefix = f"external/{p}"
        upload(prefix, 10 * p, use_orc=p == 2)
        partition_sd = dict(descriptor, Location=f"{ROOT}/{prefix}/")
        if p == 2:
            partition_sd["InputFormat"] = "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat"

        glue.create_partition(
            DatabaseName=DB,
            TableName="parts",
            PartitionInput={
                "Values": [str(p)],
                "StorageDescriptor": partition_sd,
            },
        )

    catalog = GlueCatalog(
        "local",
        **{
            "glue.endpoint": GLUE,
            "glue.region": REGION,
            "s3.endpoint": S3,
            "s3.region": REGION,
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "warehouse": ROOT,
        },
    )

    data = pa.table({"id": [17, 23]})
    table = catalog.create_table((DB, "ice"), schema=data.schema)
    table.append(data)

    # This orphan must be absent from the current Iceberg snapshot.
    upload(table.location().removeprefix(ROOT + "/") + "/data", 99)
    print(f"Seeded {DB} in {ROOT}", flush=True)


def check(conn: psycopg.Connection) -> None:
    tables = conn.execute(
        "SELECT table_name FROM information_schema.tables "
        f"WHERE table_catalog = 'lake' AND table_schema = '{DB}' ORDER BY table_name"
    ).fetchall()
    assert tables == [(t,) for t in ["acid", "ice", "orc_data", "parts", "pos_orc", "pos_pq", "pq"]], tables

    schema = f"lake.{DB}"
    for name in ("pos_pq", "pos_orc"):
        for predicate, expected in [("", [(22,)]), (" WHERE id = 22", [(22,)]), (" WHERE id = 11", [])]:
            sql = f"SELECT id FROM {schema}.{name}{predicate}"
            rows = conn.execute(sql).fetchall()
            assert rows == expected, (sql, rows)

    for sql, expected in [
        (f"SELECT id FROM {schema}.pq", [(42,)]),
        (f"SELECT id FROM {schema}.orc_data", [(42,)]),
        (f"SELECT id, p FROM {schema}.parts ORDER BY p", [(10, 1), (20, 2)]),
        (f"SELECT id FROM {schema}.parts WHERE p = 1", [(10,)]),
        (f"SELECT id FROM {schema}.parts WHERE p = 2", [(20,)]),
        (f"SELECT id FROM {schema}.ice ORDER BY id", [(17,), (23,)]),
    ]:
        rows = conn.execute(sql).fetchall()
        assert rows == expected, (sql, rows)
        print(sql, rows)

    try:
        conn.execute(f"SELECT * FROM {schema}.acid").fetchall()
    except psycopg.Error as error:
        assert "acid" in str(error).lower() and "transactional" in str(error).lower(), error
    else:
        raise AssertionError("transactional table accepted")

    # Reuse the unregistered root file (99) and the registered external file
    # (10). An unsupported key must never turn this into a root scan.
    glue = boto3.client("glue", endpoint_url=GLUE, region_name=REGION)
    descriptor = glue.get_table(DatabaseName=DB, Name="parts")["Table"]["StorageDescriptor"]
    glue.create_table(
        DatabaseName=DB,
        TableInput={
            "Name": "bad_key",
            "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": descriptor,
            "PartitionKeys": [{"Name": "p", "Type": "timestamp with local time zone"}],
        },
    )
    glue.create_partition(
        DatabaseName=DB,
        TableName="bad_key",
        PartitionInput={
            "Values": ["1"],
            "StorageDescriptor": dict(descriptor, Location=f"{ROOT}/external/1/"),
        },
    )

    descriptor.pop("Location")
    glue.create_table(
        DatabaseName=DB,
        TableInput={"Name": "no_location", "TableType": "EXTERNAL_TABLE", "StorageDescriptor": descriptor},
    )

    for name, state in [("bad_key", "58030"), ("no_location", "58030"), ("absent", "42P01")]:
        try:
            rows = conn.execute(f"SELECT id FROM {schema}.{name}").fetchall()
        except psycopg.Error as error:
            assert error.sqlstate == state, (name, error)
            print(name, error.sqlstate)
        else:
            raise AssertionError((name, rows))


def main() -> None:
    os.environ.update(
        AWS_ACCESS_KEY_ID=os.getenv("RUSTFS_ACCESS_KEY", "s3admin"),
        AWS_SECRET_ACCESS_KEY=os.getenv("RUSTFS_SECRET_KEY", "s3adminsecret"),
        AWS_EC2_METADATA_DISABLED="true",
    )
    seed()

    with tempfile.TemporaryDirectory() as work:
        config = Path(work) / "arneb.toml"
        config.write_text(f"""
bind_address = "127.0.0.1"
port = 15462
[[catalogs]]
name = "lake"
type = "hive"
metastore = "glue"
region = "{REGION}"
endpoint = "{GLUE}"
[catalogs.storage.s3]
region = "{REGION}"
endpoint = "{S3}"
allow_http = true
""")

        server = subprocess.Popen([BINARY, "serve", "--config", config, "--no-trino"], cwd=work)
        try:
            for _ in range(100):
                if server.poll() is not None:
                    raise RuntimeError("arneb stopped during startup")

                try:
                    conn = psycopg.connect(
                        "host=127.0.0.1 port=15462 user=root dbname=default sslmode=disable",
                        autocommit=True,
                    )
                    break
                except psycopg.OperationalError:
                    time.sleep(0.1)
            else:
                raise TimeoutError("pgwire did not start")

            with conn:
                check(conn)
        finally:
            server.terminate()
            server.wait(timeout=30)


if __name__ == "__main__":
    main()
