"""Exercise the Flight SQL listener with and without password authentication."""

import os
import sys
from pathlib import Path

import adbc_driver_flightsql.dbapi as dbapi

SQL = "SELECT 1 AS n"


def check_query(cursor):
    cursor.execute(SQL)
    result = cursor.fetch_arrow_table().to_pydict()
    if result != {"n": [1]}:
        raise AssertionError(f"unexpected query result: {result!r}")


ca = os.environ.get("ARNEB_TEST_FLIGHT_CA")
scheme = "grpc+tls" if ca else "grpc"
options = {}
if ca:
    options = {
        "username": "reader",
        "password": "test-password",
        "adbc.flight.sql.client_option.tls_root_certs": Path(ca).read_text(),
    }

with dbapi.connect(
    f"{scheme}://127.0.0.1:{sys.argv[1]}", db_kwargs=options, autocommit=True
) as conn:
    with conn.cursor() as cursor:
        check_query(cursor)

        cursor.adbc_prepare(SQL)
        check_query(cursor)
        check_query(cursor)

        cursor.execute("SELECT n FROM numbers WHERE n = ?", (17,))
        if cursor.fetch_arrow_table().to_pydict() != {"n": [17]}:
            raise AssertionError("parameter binding failed")

        for sql, names in [
            ("SELECT 1 AS a, 2 AS b, 3 AS c WHERE false", ["a", "b", "c"]),
            ("SELECT 1 AS a, 2 AS b, 3 AS c, 4 AS d LIMIT 0", ["a", "b", "c", "d"]),
        ]:
            cursor.execute(sql)
            table = cursor.fetch_arrow_table()
            if table.num_rows or table.column_names != names:
                raise AssertionError(f"unexpected empty result: {table}")

    with conn.adbc_get_objects(depth="all") as catalogs:
        objects = catalogs.read_all().to_pylist()

        columns = [
            (catalog["catalog_name"], schema["db_schema_name"], table["table_name"], col["column_name"])
            for catalog in objects
            for schema in catalog["catalog_db_schemas"]
            for table in schema["db_schema_tables"]
            for col in table["table_columns"]
        ]

        if columns != [("arneb", "default", "numbers", "n")]:
            raise AssertionError(f"unexpected columns: {columns!r}")
