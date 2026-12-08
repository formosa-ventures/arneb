"""DB-API 2.0 (PEP 249) basics on the embedded engine."""

from __future__ import annotations

import datetime

import pytest

import arneb


def test_module_globals():
    assert arneb.apilevel == "2.0"
    assert arneb.threadsafety == 2
    assert arneb.paramstyle == "qmark"
    for name in (
        "Warning",
        "Error",
        "InterfaceError",
        "DatabaseError",
        "DataError",
        "OperationalError",
        "IntegrityError",
        "InternalError",
        "ProgrammingError",
        "NotSupportedError",
    ):
        assert issubclass(getattr(arneb, name), Exception)
    assert issubclass(arneb.InterfaceError, arneb.Error)
    for name in (
        "DataError",
        "OperationalError",
        "IntegrityError",
        "InternalError",
        "ProgrammingError",
        "NotSupportedError",
    ):
        assert issubclass(getattr(arneb, name), arneb.DatabaseError)
    assert isinstance(arneb.__version__, str)


def test_cursor_execute_fetch_and_description():
    conn = arneb.connect()
    cur = conn.cursor()
    assert cur.description is None
    assert cur.rowcount == -1
    assert cur.execute("SELECT ? AS n, ? AS s, DECIMAL '1.25' AS d", [1, "x"]) is cur
    assert [d[0] for d in cur.description] == ["n", "s", "d"]
    assert all(len(d) == 7 for d in cur.description)
    n, s, d = (col[1] for col in cur.description)
    assert n == arneb.NUMBER and s == arneb.STRING and d == arneb.NUMBER
    assert s != arneb.NUMBER
    assert cur.description[2][4:6] == (3, 2)  # precision, scale
    assert cur.rowcount == 1
    assert cur.fetchone() == (1, "x", __import__("decimal").Decimal("1.25"))
    assert cur.fetchone() is None

    cur.execute("SELECT x FROM (VALUES (1), (2), (3)) AS t(x) ORDER BY x")
    assert cur.arraysize == 1
    assert cur.fetchmany() == [(1,)]
    cur.arraysize = 5
    assert cur.fetchmany() == [(2,), (3,)]
    cur.execute("SELECT DATE '2026-01-01' AS d")
    assert cur.description[0][1] == arneb.DATETIME
    assert list(cur) == [(datetime.date(2026, 1, 1),)]


def test_a_failed_execute_forgets_the_previous_result():
    cur = arneb.connect().cursor()
    cur.execute("SELECT 1 AS a")
    with pytest.raises(arneb.ProgrammingError):
        cur.execute("SELEC 2")
    assert cur.description is None
    assert cur.rowcount == -1
    with pytest.raises(arneb.ProgrammingError, match="no statement"):
        cur.fetchall()
    with pytest.raises(arneb.ProgrammingError):
        cur.fetchone()
    cur.execute("SELECT 3 AS b")
    assert cur.fetchall() == [(3,)]


def test_dml_sets_rowcount_and_no_description():
    conn = arneb.connect()
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (id BIGINT, name VARCHAR)")
    assert cur.description is None
    assert cur.rowcount == -1
    cur.execute("INSERT INTO t VALUES (?, ?), (?, ?)", [1, "a", 2, "b"])
    assert cur.description is None
    assert cur.rowcount == 2
    cur.executemany("INSERT INTO t VALUES (?, ?)", [(3, "c"), (4, "d"), (5, "e")])
    assert cur.rowcount == 3
    cur.execute("DELETE FROM t WHERE id > ?", [3])
    assert cur.rowcount == 2
    with pytest.raises(arneb.ProgrammingError):
        cur.fetchall()
    cur.execute("SELECT count(*) AS rows FROM t")
    assert cur.description is not None
    assert cur.fetchall() == [(3,)]
    conn.commit()
    with pytest.raises(arneb.NotSupportedError):
        conn.rollback()


def test_connection_execute_and_context_managers():
    with arneb.connect() as conn:
        assert conn.execute("SELECT 42").fetchone() == (42,)
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        with pytest.raises(arneb.InterfaceError):
            cur.execute("SELECT 1")
    assert conn.closed
    with pytest.raises(arneb.InterfaceError):
        conn.cursor().execute("SELECT 1")


def test_cursor_results_as_dataframes():
    pytest.importorskip("pyarrow")
    cur = arneb.connect().cursor()
    cur.execute("SELECT 1 AS a")
    assert cur.to_arrow().column_names == ["a"]
    pytest.importorskip("pandas")
    assert cur.df()["a"].tolist() == [1]


def test_type_constructors():
    assert arneb.Date(2026, 1, 2) == datetime.date(2026, 1, 2)
    assert arneb.Timestamp(2026, 1, 2, 3, 4, 5) == datetime.datetime(2026, 1, 2, 3, 4, 5)
    assert arneb.Time(1, 2, 3) == datetime.time(1, 2, 3)
    assert arneb.Binary(b"x") == b"x"
    assert isinstance(arneb.DateFromTicks(0), datetime.date)
    assert isinstance(arneb.TimestampFromTicks(0), datetime.datetime)
    assert isinstance(arneb.TimeFromTicks(0), datetime.time)
