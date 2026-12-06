"""The remote client against a real `arneb serve` with token auth.

Needs the server binary: ``ARNEB_BIN``, or ``target/release/arneb`` /
``target/debug/arneb`` in the repository. Skipped when there is none, unless
``ARNEB_REQUIRE_REMOTE_TESTS=1`` (CI), which turns a missing binary into a
failure.
"""

from __future__ import annotations

import datetime
import decimal
import json
import os
import socket
import subprocess
import time
import urllib.request
from pathlib import Path

import pytest

import arneb

REPO = Path(__file__).resolve().parents[2]
PASSWORD = "remote-test-password"


def _binary():
    candidates = [os.environ.get("ARNEB_BIN")] + [
        str(REPO / "target" / profile / "arneb") for profile in ("release", "debug")
    ]
    for candidate in candidates:
        if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return os.path.abspath(candidate)
    if os.environ.get("ARNEB_REQUIRE_REMOTE_TESTS") == "1":
        pytest.fail("no arneb server binary: set ARNEB_BIN or build target/*/arneb")
    pytest.skip("no arneb server binary (set ARNEB_BIN to run the remote tests)")


def _free_port_pair():
    """A port P with P and P + 1000 free (pgwire and the Web port)."""
    for _ in range(50):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port + 1000 > 65535:
            continue
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port + 1000))
            except OSError:
                continue
        return port
    raise RuntimeError("no free port pair")


def _post(url, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, json.dumps(body).encode(), headers, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    binary = _binary()
    work = tmp_path_factory.mktemp("server")
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    data = work / "cities.parquet"
    pq.write_table(
        pa.table(
            {
                "id": pa.array([1, 2, 3], pa.int64()),
                "city": ["Taipei", "Tainan", "Hualien"],
                "population": pa.array([2500000, 1850000, None], pa.int64()),
                "founded": pa.array(
                    [datetime.date(1884, 1, 1), datetime.date(1624, 1, 1), datetime.date(1946, 1, 1)],
                    pa.date32(),
                ),
            }
        ),
        data,
    )
    hashed = subprocess.run(
        [binary, "hash-password"], input=PASSWORD, capture_output=True, text=True, check=True
    ).stdout.strip()
    port = _free_port_pair()
    rpc_port = _free_port_pair()
    config = work / "arneb.toml"
    config.write_text(
        f"""bind_address = "127.0.0.1"
port = {port}

[[tables]]
name = "cities"
path = "{data}"
format = "parquet"

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "{hashed}"

[cluster]
rpc_port = {rpc_port}
"""
    )
    log = open(work / "server.log", "w")
    process = subprocess.Popen(
        [binary, "serve", "--config", str(config), "--no-trino"],
        stdout=log,
        stderr=subprocess.STDOUT,
        cwd=work,
    )
    url = f"http://127.0.0.1:{port + 1000}"
    try:
        deadline = time.time() + 60
        while True:
            try:
                with urllib.request.urlopen(url + "/api/v2/health", timeout=1):
                    break
            except OSError:
                if process.poll() is not None or time.time() > deadline:
                    log.flush()
                    raise RuntimeError(
                        "the server did not start:\n" + (work / "server.log").read_text()
                    )
                time.sleep(0.2)
        session = _post(url + "/api/v2/sessions", {"user": "alice", "password": PASSWORD})
        token = _post(url + "/api/v2/tokens", {"name": "pytest"}, session["token"])["token"]
        yield {"url": url, "token": token, "data": str(data)}
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
        log.close()


@pytest.fixture
def remote(server):
    conn = arneb.remote(server["url"], token=server["token"])
    yield conn
    conn.close()


def test_query_returns_the_same_result_type(remote):
    result = remote.sql("SELECT id, city FROM cities ORDER BY id")
    assert isinstance(result, arneb.Result)
    assert result.columns == ["id", "city"]
    assert result.types == ["bigint", "varchar"]
    assert result.fetchall() == [(1, "Taipei"), (2, "Tainan"), (3, "Hualien")]
    assert not result.truncated


def test_values_and_types(remote):
    row = remote.sql(
        "SELECT CAST(7 AS INTEGER) AS i, DECIMAL '12.50' AS d, DATE '2026-12-01' AS dt, "
        "TIMESTAMP '2026-12-01 10:11:12.345' AS ts, CAST(1.5 AS DOUBLE) AS f, "
        "true AS b, NULL AS n, ARRAY[1, 2] AS arr, nan() AS nan"
    ).fetchone()
    assert row[:8] == (
        7,
        decimal.Decimal("12.50"),
        datetime.date(2026, 12, 1),
        datetime.datetime(2026, 12, 1, 10, 11, 12, 345000),
        1.5,
        True,
        None,
        [1, 2],
    )
    assert row[8] != row[8]  # NaN


def test_same_cells_as_embedded(remote, server):
    sql = (
        "SELECT city, population, founded, population * 2 AS doubled "
        "FROM cities WHERE id >= 2 ORDER BY id"
    )
    local = arneb.connect()
    local.register_parquet("cities", server["data"])
    assert remote.sql(sql).fetchall() == local.sql(sql).fetchall()


def test_params_arrow_pandas_polars(remote):
    result = remote.sql("SELECT city FROM cities WHERE id = ? OR city = ?", [1, "Hualien"])
    assert sorted(r[0] for r in result.fetchall()) == ["Hualien", "Taipei"]
    pa = pytest.importorskip("pyarrow")
    table = remote.sql("SELECT id, DECIMAL '1.50' AS d FROM cities ORDER BY id").to_arrow()
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("d").type == pa.decimal128(3, 2)
    assert table.column("id").to_pylist() == [1, 2, 3]
    pytest.importorskip("pandas")
    assert remote.sql("SELECT count(*) AS n FROM cities").df()["n"].tolist() == [3]
    pytest.importorskip("polars")
    assert remote.sql("SELECT max(id) AS m FROM cities").pl()["m"].to_list() == [3]


def test_empty_result(remote):
    result = remote.sql("SELECT id, city FROM cities WHERE false")
    assert result.columns == ["id", "city"]
    assert result.fetchall() == []


def test_dbapi_cursor(remote):
    cur = remote.cursor()
    cur.execute("SELECT id FROM cities WHERE id <= ? ORDER BY id", [2])
    assert [d[0] for d in cur.description] == ["id"]
    assert cur.description[0][1] == arneb.NUMBER
    assert cur.rowcount == 2
    assert cur.fetchall() == [(1,), (2,)]


def test_errors(remote, server):
    with pytest.raises(arneb.ProgrammingError) as info:
        remote.sql("SELECT * FROM missing_table")
    assert info.value.code == "table_not_found"
    with pytest.raises(arneb.ProgrammingError) as info:
        remote.sql("SELEC 1")
    assert info.value.code == "syntax_error"
    with pytest.raises(arneb.OperationalError):
        arneb.remote(server["url"], token="arneb_0000000000000000_wrong").sql("SELECT 1")
    with pytest.raises(arneb.NotSupportedError):
        remote.register("t", object())
    with pytest.raises(arneb.OperationalError):
        arneb.remote("http://127.0.0.1:9", timeout=2).sql("SELECT 1")


def test_truncation_warns(server):
    small = arneb.remote(server["url"], token=server["token"], max_rows=2)
    with pytest.warns(UserWarning, match="max_rows"):
        result = small.sql("SELECT id FROM cities ORDER BY id")
    assert result.truncated
    assert len(result) == 2
