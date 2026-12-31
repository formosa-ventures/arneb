"""The embedded engine from Python: queries, parameters, registering
pyarrow / pandas / polars data, Arrow round-trips and value types."""

from __future__ import annotations

import datetime
import decimal
import sys
import threading
import time
import warnings

import pytest

import arneb

pa = pytest.importorskip("pyarrow")


@pytest.fixture
def conn():
    c = arneb.connect()
    yield c
    c.close()


def test_sql_returns_rows_columns_and_types(conn):
    result = conn.sql("SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' ORDER BY 1")
    assert result.columns == ["a", "b"]
    assert result.types == ["bigint", "varchar"]
    assert len(result) == 2
    assert result.fetchone() == (1, "x")
    assert result.fetchall() == [(2, "y")]
    assert result.fetchone() is None
    assert "2 rows" in repr(result)


def test_fetchmany_and_iteration(conn):
    result = conn.sql("SELECT x FROM (VALUES (1), (2), (3), (4), (5)) AS t(x) ORDER BY x")
    assert result.fetchmany(2) == [(1,), (2,)]
    assert [row for row in result] == [(3,), (4,), (5,)]
    assert result.fetchmany(10) == []


def test_values_become_python_types(conn):
    result = conn.sql(
        """SELECT
             CAST(7 AS TINYINT) AS i8, CAST(7 AS SMALLINT) AS i16, CAST(7 AS INTEGER) AS i32,
             CAST(7 AS BIGINT) AS i64, CAST(1.5 AS REAL) AS f32, CAST(2.5 AS DOUBLE) AS f64,
             DECIMAL '12345678901234567890.123' AS dec, true AS b, 'héllo' AS s,
             DATE '2026-12-01' AS d, TIMESTAMP '2026-12-01 10:11:12.345' AS ts,
             NULL AS n, ARRAY[1, NULL, 3] AS arr"""
    )
    row = result.fetchone()
    assert row == (
        7,
        7,
        7,
        7,
        1.5,
        2.5,
        decimal.Decimal("12345678901234567890.123"),
        True,
        "héllo",
        datetime.date(2026, 12, 1),
        datetime.datetime(2026, 12, 1, 10, 11, 12, 345000),
        None,
        [1, None, 3],
    )
    assert isinstance(row[6], decimal.Decimal)
    assert result.types[:7] == [
        "tinyint",
        "smallint",
        "integer",
        "bigint",
        "real",
        "double",
        "decimal(23,3)",
    ]


def test_nulls_of_every_type(conn):
    row = conn.sql(
        "SELECT CAST(NULL AS BIGINT), CAST(NULL AS VARCHAR), CAST(NULL AS DECIMAL(10,2)), "
        "CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP)"
    ).fetchone()
    assert row == (None, None, None, None, None)


def test_to_arrow_keeps_types(conn):
    table = conn.sql(
        "SELECT CAST(1 AS BIGINT) AS i, DECIMAL '1.50' AS d, DATE '2026-01-02' AS dt, "
        "TIMESTAMP '2026-01-02 03:04:05.678' AS ts, 'a' AS s, CAST(NULL AS DOUBLE) AS n"
    ).to_arrow()
    assert isinstance(table, pa.Table)
    assert table.schema.field("i").type == pa.int64()
    assert table.schema.field("d").type == pa.decimal128(3, 2)
    assert table.schema.field("dt").type == pa.date32()
    assert pa.types.is_timestamp(table.schema.field("ts").type)
    assert pa.types.is_string(table.schema.field("s").type) or pa.types.is_large_string(
        table.schema.field("s").type
    )
    assert table.to_pylist() == [
        {
            "i": 1,
            "d": decimal.Decimal("1.50"),
            "dt": datetime.date(2026, 1, 2),
            "ts": datetime.datetime(2026, 1, 2, 3, 4, 5, 678000),
            "s": "a",
            "n": None,
        }
    ]


def test_an_empty_result_keeps_its_columns(conn):
    result = conn.sql("SELECT 1 AS a, 'x' AS b WHERE false")
    assert result.columns == ["a", "b"]
    assert result.fetchall() == []
    table = result.to_arrow()
    assert table.num_rows == 0
    assert table.column_names == ["a", "b"]
    assert result.df().columns.tolist() == ["a", "b"]
    assert result.pl().columns == ["a", "b"]


def test_arrow_c_stream_is_zero_copy(conn):
    conn.register("t", pa.table({"x": list(range(1000))}))
    result = conn.sql("SELECT x FROM t")
    first = result.to_arrow()
    second = pa.RecordBatchReader.from_stream(result).read_all()
    # Both tables share the result's buffers instead of copying them.
    a = first.column(0).chunk(0).buffers()[1]
    b = second.column(0).chunk(0).buffers()[1]
    assert a.address == b.address
    assert first.equals(second)


def test_register_pyarrow_table_and_reader(conn):
    table = pa.table({"id": [1, 2, 3], "name": ["a", "b", None]})
    conn.register("people", table)
    assert conn.sql("SELECT count(*) FROM people WHERE name IS NOT NULL").fetchone() == (2,)
    conn.register("again", pa.RecordBatchReader.from_batches(table.schema, table.to_batches()))
    assert conn.sql("SELECT sum(id) FROM again").fetchone() == (6,)
    assert conn.tables() == ["again", "people"]


def test_register_pandas(conn):
    pd = pytest.importorskip("pandas")
    df = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "price": [1.5, 2.5, None],
            "name": ["x", "y", "z"],
            "day": pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-03"]),
        },
        index=[10, 20, 30],
    )
    conn.register("items", df)
    result = conn.sql("SELECT * FROM items ORDER BY id")
    # The index is not a column.
    assert result.columns == ["id", "price", "name", "day"]
    out = result.df()
    assert out["id"].tolist() == [1, 2, 3]
    assert out["name"].tolist() == ["x", "y", "z"]
    assert out["day"].tolist() == df["day"].tolist()
    assert conn.sql("SELECT sum(price) FROM items").fetchone() == (4.0,)


def test_df_keeps_integers_with_nulls_exact(conn):
    pd = pytest.importorskip("pandas")
    big = 2**53 + 1  # not a float64
    conn.register(
        "ints",
        pa.table(
            {
                "big": pa.array([big, None], pa.int64()),
                "small": pa.array([1, None], pa.int8()),
                "full": pa.array([1, 2], pa.int32()),
                "f": [0.5, None],
            }
        ),
    )
    out = conn.sql("SELECT * FROM ints").df()
    assert out["big"].dtype == pd.Int64Dtype()
    assert out["small"].dtype == pd.Int8Dtype()
    assert out["full"].dtype == pd.Int32Dtype()
    assert out["f"].dtype == "float64"
    assert out["big"][0] == big
    assert out["big"].isna().tolist() == [False, True]


def test_dictionary_columns_fetch_their_values(conn):
    keys = pa.array([2, 0, None, 1, 2] * 1000, pa.int32())
    values = pa.array(["a", "b", "c"])
    conn.register("d", pa.table({"s": pa.DictionaryArray.from_arrays(keys, values)}))
    rows = conn.sql("SELECT s FROM d").fetchall()
    assert rows[:5] == [("c",), ("a",), (None,), ("b",), ("c",)]
    assert len(rows) == 5000


def test_register_polars(conn):
    pl = pytest.importorskip("polars")
    df = pl.DataFrame(
        {
            "k": ["a", "b", "a"],
            "v": [1, 2, 3],
            "u": pl.Series([1, 2, 3], dtype=pl.UInt32),
        }
    )
    conn.register("kv", df)
    out = conn.sql("SELECT k, sum(v) AS s, sum(u) AS su FROM kv GROUP BY k ORDER BY k").pl()
    assert isinstance(out, pl.DataFrame)
    assert out.to_dicts() == [{"k": "a", "s": 4, "su": 4}, {"k": "b", "s": 2, "su": 2}]


def test_register_rejects_other_objects(conn):
    with pytest.raises(arneb.ProgrammingError):
        conn.register("t", [1, 2, 3])


def test_round_trip_through_register(conn):
    first = conn.sql(
        "SELECT DECIMAL '10.25' AS d, DATE '2026-03-04' AS dt, "
        "TIMESTAMP '2026-03-04 05:06:07.123456' AS ts, 'z' AS s, CAST(NULL AS BIGINT) AS n"
    )
    conn.register("copy", first.to_arrow())
    second = conn.sql("SELECT * FROM copy")
    assert second.fetchall() == first.fetchall()


def test_parameters_bind_typed_values(conn):
    row = conn.sql(
        "SELECT ? + 1, ?, ?, ? * 2, ?, ? + INTERVAL '1' DAY, ?, ? IS NULL",
        [
            41,
            "it's",
            True,
            decimal.Decimal("1.25"),
            2.5,
            datetime.date(2026, 12, 31),
            datetime.datetime(2026, 1, 1, 12, 30),
            None,
        ],
    ).fetchone()
    assert row == (
        42,
        "it's",
        True,
        decimal.Decimal("2.50"),
        2.5,
        datetime.date(2027, 1, 1),
        datetime.datetime(2026, 1, 1, 12, 30),
        True,
    )
    # $N placeholders work too, and a string stays one value.
    assert conn.sql("SELECT $1 || $2", ["a", "' OR '1'='1"]).fetchone() == ("a' OR '1'='1",)
    # A ? inside a literal is not a placeholder.
    assert conn.sql("SELECT '?', ?", [1]).fetchone() == ("?", 1)
    every_byte = bytes(range(256))
    assert conn.sql("SELECT ?, ?", [every_byte, bytearray(b"a'b")]).fetchone() == (
        every_byte,
        b"a'b",
    )
    # Beyond BIGINT: an exact DECIMAL.
    assert conn.sql("SELECT ?", [2**70]).fetchone() == (decimal.Decimal(2**70),)


def test_parameter_errors(conn):
    with pytest.raises(arneb.ProgrammingError, match="2 parameters, 1 given"):
        conn.sql("SELECT ?, ?", [1])
    with pytest.raises(arneb.ProgrammingError, match="mixes"):
        conn.sql("SELECT ?, $1", [1])
    with pytest.raises(arneb.NotSupportedError):
        conn.sql("SELECT ?", [object()])
    with pytest.raises(arneb.NotSupportedError):
        conn.sql("SELECT :a", {"a": 1})
    with pytest.raises(arneb.NotSupportedError, match="timezone"):
        conn.sql("SELECT ?", [datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)])


def test_ddl_and_dml(conn):
    conn.sql("CREATE TABLE t (id BIGINT, name VARCHAR)")
    inserted = conn.sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
    assert inserted.fetchone() == (2,)
    assert conn.sql("SELECT count(*) FROM t").fetchone() == (2,)


def test_files(conn, tmp_path):
    csv = tmp_path / "data.csv"
    csv.write_text("id,city\n1,Taipei\n2,Tainan\n")
    conn.register_csv("cities", str(csv))
    assert conn.sql("SELECT city FROM cities WHERE id = 2").fetchone() == ("Tainan",)
    parquet = tmp_path / "out.parquet"
    conn.sql(f"COPY (SELECT * FROM cities) TO '{parquet}'")
    conn.register_parquet("back", str(parquet))
    assert conn.sql("SELECT count(*) FROM back").fetchone() == (2,)
    assert conn.sql(f"SELECT count(*) FROM '{parquet}'").fetchone() == (2,)


def test_options(tmp_path):
    ro = arneb.connect(read_only=True)
    with pytest.raises(arneb.ProgrammingError) as info:
        ro.sql("CREATE TABLE t (x BIGINT)")
    assert info.value.sqlstate == "42501"

    (tmp_path / "ok").mkdir()
    rooted = arneb.connect(file_roots=[str(tmp_path / "ok")])
    with pytest.raises(arneb.ProgrammingError, match="only under"):
        rooted.sql(f"SELECT * FROM '{tmp_path / 'elsewhere.csv'}'")

    small = arneb.connect(memory_limit=1)
    small.register("big", pa.table({"x": list(range(100_000))}))
    # A GROUP BY or ORDER BY spills to disk under the limit and finishes;
    # an aggregate without GROUP BY keeps its state in memory, so it is
    # the statement that still runs out of memory.
    with pytest.raises(arneb.OperationalError) as info:
        small.sql("SELECT array_agg(x) FROM big")
    assert info.value.sqlstate == "53200"


def test_errors_map_to_dbapi_classes(conn):
    conn.register("one", pa.table({"x": [1]}))
    cases = [
        ("SELEC 1", arneb.ProgrammingError, "42601"),
        ("SELECT * FROM missing", arneb.ProgrammingError, "42P01"),
        ("SELECT nope FROM one", arneb.ProgrammingError, "42703"),
        ("SELECT 1 / 0", arneb.DataError, "22012"),
        ("SELECT CAST('abc' AS INTEGER)", arneb.DataError, "22P02"),
    ]
    for sql, klass, sqlstate in cases:
        with pytest.raises(klass) as info:
            conn.sql(sql)
        assert info.value.sqlstate == sqlstate, sql
        assert isinstance(info.value, arneb.DatabaseError)
        assert isinstance(info.value, arneb.Error)

    conn.sql("CREATE TABLE nn (x BIGINT NOT NULL)")
    with pytest.raises(arneb.IntegrityError) as info:
        conn.sql("INSERT INTO nn VALUES (NULL)")
    assert info.value.sqlstate == "23502"

    conn.close()
    with pytest.raises(arneb.InterfaceError):
        conn.sql("SELECT 1")


def slow(conn, n=3000):
    """A query that takes a while: a filtered cross join of n x n rows."""
    conn.register("slow_a", pa.table({"x": list(range(n))}))
    conn.register("slow_b", pa.table({"y": list(range(n))}))
    return "SELECT count(*) FROM slow_a CROSS JOIN slow_b WHERE (x * y) % 7 = 3"


def test_the_gil_is_released_while_a_query_runs(conn):
    # A query that takes at least 0.2 s on this machine and build.
    n = 250
    while True:
        sql = slow(conn, n)
        start = time.perf_counter()
        conn.sql(sql)
        if time.perf_counter() - start >= 0.2 or n >= 16000:
            break
        n *= 2
    ticks = []
    done = threading.Event()

    def tick():
        while not done.is_set():
            ticks.append(time.perf_counter())
            time.sleep(0.001)

    ticker = threading.Thread(target=tick)
    ticker.start()
    try:
        start = time.perf_counter()
        conn.sql(sql).fetchone()
        elapsed = time.perf_counter() - start
    finally:
        done.set()
        ticker.join()
    during = [t for t in ticks if start <= t <= start + elapsed]
    assert elapsed > 0.05, f"the query was too fast to tell ({elapsed:.3f}s)"
    # With the GIL held for the whole query, the ticker would not run.
    assert len(during) > 10, (len(during), elapsed)


def slow_query_for_interrupt(conn):
    # A query that takes at least 1 s uninterrupted on this machine and
    # build, so the interrupt surely lands while it runs.
    n = 1000
    while True:
        sql = slow(conn, n)
        start = time.perf_counter()
        conn.sql(sql)
        full = time.perf_counter() - start
        if full >= 1.0 or n >= 64000:
            break
        n *= 2
    assert full >= 1.0, f"the query was too fast to tell ({full:.3f}s)"
    return sql, full


def test_interrupt_stops_a_running_statement(conn):
    sql, full = slow_query_for_interrupt(conn)
    errors = []

    def run():
        try:
            conn.sql(sql)
        except arneb.Error as e:
            errors.append(e)

    thread = threading.Thread(target=run)
    start = time.perf_counter()
    thread.start()
    time.sleep(0.1)
    conn.interrupt()
    thread.join(timeout=10)
    stopped = time.perf_counter() - start
    assert not thread.is_alive()
    assert len(errors) == 1, "the statement was not interrupted"
    assert isinstance(errors[0], arneb.OperationalError)
    assert errors[0].sqlstate == "57014"
    assert stopped < full, (stopped, full)
    assert conn.sql("SELECT 1").fetchone() == (1,)


def test_threads_share_a_connection(conn):
    conn.register("n", pa.table({"x": list(range(100))}))
    results = []

    def worker(i):
        results.append(conn.sql("SELECT sum(x) + ? FROM n", [i]).fetchone()[0])

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(results) == [4950 + i for i in range(8)]


def test_ctrl_c_stops_the_statement(conn):
    import _thread

    sql, full = slow_query_for_interrupt(conn)
    timer = threading.Timer(0.1, _thread.interrupt_main)
    start = time.perf_counter()
    timer.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            conn.sql(sql)
    finally:
        timer.cancel()
        timer.join()
    stopped = time.perf_counter() - start
    assert stopped < min(full, 5), (stopped, full)
    # The connection keeps working.
    assert conn.sql("SELECT 1").fetchone() == (1,)


def test_time_zones_and_other_arrow_types(conn):
    utc = datetime.UTC
    noon = datetime.datetime(2026, 1, 1, 12, 0, tzinfo=utc)
    table = pa.table(
        {
            "at": pa.array([noon], pa.timestamp("us", tz="UTC")),
            "taipei": pa.array([noon], pa.timestamp("ms", tz="+08:00")),
            "big": pa.array([2**63 + 1], pa.uint64()).cast(pa.decimal128(20, 0)),
            "blob": pa.array([b"\x00\x01"], pa.binary()),
            "tags": pa.array([["a", "b"]], pa.list_(pa.large_string())),
            "dict": pa.array(["x"]).dictionary_encode(),
            "small": pa.array([7], pa.uint8()),
        }
    )
    conn.register("typed", table)
    row = conn.sql("SELECT * FROM typed").fetchone()
    assert row[0] == noon
    assert row[0].tzinfo is not None
    assert row[1] == noon
    assert row[1].utcoffset() == datetime.timedelta(hours=8)
    assert row[2] == decimal.Decimal(2**63 + 1)
    assert row[3] == b"\x00\x01"
    assert row[4] == ["a", "b"]
    assert row[5] == "x"
    assert row[6] == 7
    with pytest.raises(arneb.NotSupportedError):
        conn.register("too_big", pa.table({"u": pa.array([2**64 - 1], pa.uint64())}))


def _query_in_child(queue):
    try:
        fresh = arneb.connect()
        queue.put(("ok", fresh.sql("SELECT 40 + 2 AS n").fetchone()))
    except BaseException as e:  # noqa: BLE001 - report anything, a panic included
        queue.put(("error", repr(e)))


def _query_inherited_in_child(conn, queue):
    try:
        queue.put(("ok", conn.sql("SELECT sum(x) FROM forked").fetchone()))
    except BaseException as e:  # noqa: BLE001 - as above
        queue.put(("error", repr(e)))


@pytest.mark.skipif(sys.platform == "win32", reason="no fork on Windows")
@pytest.mark.parametrize("inherited", [False, True], ids=["new-connection", "inherited"])
def test_queries_run_in_a_forked_child(conn, inherited):
    import multiprocessing

    # The parent's runtime is started before the fork.
    conn.register("forked", pa.table({"x": [1, 2, 3]}))
    assert conn.sql("SELECT sum(x) FROM forked").fetchone() == (6,)
    context = multiprocessing.get_context("fork")
    queue = context.Queue()
    with warnings.catch_warnings():
        # Python 3.12+ warns that forking a process with threads may
        # deadlock; the engine's runtime threads are what this tests.
        warnings.simplefilter("ignore", DeprecationWarning)
        if inherited:
            child = context.Process(target=_query_inherited_in_child, args=(conn, queue))
        else:
            child = context.Process(target=_query_in_child, args=(queue,))
        child.start()
    try:
        status, value = queue.get(timeout=60)
    finally:
        child.join(timeout=10)
        if child.is_alive():
            child.kill()
    assert status == "ok", value
    assert value == ((6,) if inherited else (42,))
    assert child.exitcode == 0
    # The parent's runtime still works.
    assert conn.sql("SELECT 1").fetchone() == (1,)


def test_database_keeps_tables_across_connections(tmp_path):
    path = tmp_path / "analytics.arneb"
    with arneb.connect(database=path) as c:
        c.sql("CREATE TABLE t (id BIGINT, name VARCHAR)")
        c.sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        # One writer at a time.
        with pytest.raises(arneb.Error, match="is locked"):
            arneb.connect(database=path)
    with arneb.connect(database=str(path), read_only=True) as c:
        assert c.tables() == ["t"]
        assert c.sql("SELECT name FROM t ORDER BY id").fetchall() == [("a",), ("b",)]


def test_connect_takes_memory_limit_positionally():
    # As before ``database`` was added: it is keyword-only.
    with arneb.connect(512 * 1024 * 1024) as c:
        assert c.sql("SELECT 1").fetchone() == (1,)
        c.sql("CREATE TABLE t (x INTEGER)")
        assert c.tables() == ["t"]
    with pytest.raises(TypeError):
        arneb.connect(512 * 1024 * 1024, None, False, "analytics.arneb")  # type: ignore[misc]
