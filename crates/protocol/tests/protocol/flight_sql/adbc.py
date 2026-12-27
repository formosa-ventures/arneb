"""Exercise the Flight SQL listener with and without password authentication."""

import os
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import adbc_driver_flightsql.dbapi as dbapi
from adbc_driver_manager.dbapi import Cursor

SQL = "SELECT 1 AS n"


def check_query(cursor: Cursor) -> None:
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

        for expr, args, expected_value in [
            ("? < ?", (2, 10), True),
            ("? > ?", (10, 2), True),
            ("? BETWEEN ? AND ?", (3, 2, 10), True),
            ("? + ?", (2, 3), 5),
            ("? + 1", (3.9,), 4.9),
            ("2 * ? + 1", (3.9,), 8.8),
            ("1 = ?", (1.1,), False),
            ("ROUND(1.2345, ?)", (2,), Decimal("1.2300")),
            ("ROUND(123.45, ?)", (-1,), Decimal("120.00")),
        ]:
            cursor.execute(f"SELECT {expr}", args)
            rows = cursor.fetchall()
            if rows != [(expected_value,)]:
                raise AssertionError(f"{expr} returned {rows!r}")

        # Rows past one 2 MiB frame, up to the largest message the driver takes.
        for size in (3_000_000, 16_000_000):
            cursor.execute(f"SELECT rpad('x', {size}, 'y') AS s")
            if [len(s) for (s,) in cursor.fetchall()] != [size]:
                raise AssertionError(f"a row of {size} bytes did not arrive")

        for expr, value, expected in [
            ("CAST($1 AS TIMESTAMP)", "2020-01-01 01:02:03", (datetime(2020, 1, 1, 1, 2, 3),)),
            ("CAST($1 AS DECIMAL(8,2))", "12.34", (Decimal("12.34"),)),
            ("CAST($1 AS SMALLINT)", None, (None,)),
            ("CAST($1 AS VARCHAR), $1 + 1", 42, ("42", 43)),
            ("$1 + 1, CAST($1 AS VARCHAR)", 42, (43, "42")),
        ]:
            cursor.execute(f"SELECT {expr}", (value,))
            rows = cursor.fetchall()
            if rows != [expected]:
                raise AssertionError(f"{expr} returned {rows!r}")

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
