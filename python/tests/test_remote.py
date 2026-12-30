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
import urllib.error
import urllib.request
import warnings
from pathlib import Path

import pytest

import arneb

REPO = Path(__file__).resolve().parents[2]
PASSWORD = "remote-test-password"
NUMBERS = 3000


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


def _free_ports():
    """A port P with P and P + 1000 free (pgwire and the Web port), and a
    third free port for Flight."""
    # macOS hands out ports in order, so 1,000 in a row can be too high.
    for _ in range(5_000):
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
            # Both ports are held here, so this is another one.
            with socket.socket() as pgwire, socket.socket() as flight:
                try:
                    pgwire.bind(("127.0.0.1", port))
                except OSError:
                    continue
                flight.bind(("127.0.0.1", 0))
                return port, flight.getsockname()[1]
    raise RuntimeError("no free ports")


def _post(url, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, json.dumps(body).encode(), headers, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def _write_data(work):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    cities = work / "cities.parquet"
    pq.write_table(
        pa.table(
            {
                "id": pa.array([1, 2, 3], pa.int64()),
                "city": ["Taipei", "Tainan", "Hualien"],
                "population": pa.array([2500000, 1850000, None], pa.int64()),
                "founded": pa.array(
                    [
                        datetime.date(1884, 1, 1),
                        datetime.date(1624, 1, 1),
                        datetime.date(1946, 1, 1),
                    ],
                    pa.date32(),
                ),
            }
        ),
        cities,
    )
    # 3000 rows: more than one result page with a wide column, and enough
    # for a long array.
    start = datetime.datetime(2026, 12, 1, 10, 11, 12, 345000, tzinfo=datetime.UTC)
    numbers = work / "numbers.parquet"
    pq.write_table(
        pa.table(
            {
                "x": pa.array(range(NUMBERS), pa.int64()),
                "at": pa.array(
                    [start + datetime.timedelta(minutes=i) for i in range(NUMBERS)],
                    pa.timestamp("us", tz="UTC"),
                ),
            }
        ),
        numbers,
    )
    return cities, numbers


def _serve(work, extra_config=""):
    """Starts `arneb serve` on the data in `work`; yields its URL, an API
    token and the data paths, and stops it."""
    binary = _binary()
    cities, numbers = _write_data(work)
    hashed = subprocess.run(
        [binary, "hash-password"],
        input=PASSWORD,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    port, rpc_port = _free_ports()
    config = work / "arneb.toml"
    config.write_text(
        f"""bind_address = "127.0.0.1"
port = {port}

[[tables]]
name = "cities"
path = "{cities}"
format = "parquet"

[[tables]]
name = "numbers"
path = "{numbers}"
format = "parquet"

[auth]
type = "password"

[[auth.users]]
name = "alice"
password_hash = "{hashed}"

[cluster]
rpc_port = {rpc_port}
{extra_config}"""
    )
    log = open(work / "server.log", "w")  # noqa: SIM115 - closed in the finally below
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
        yield {"url": url, "token": token, "data": str(cities), "numbers": str(numbers)}
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
        log.close()


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    """A server with the default `[agent_api]` limits (8192-byte cells)."""
    yield from _serve(tmp_path_factory.mktemp("server"))


@pytest.fixture(scope="module")
def wide_server(tmp_path_factory):
    """A server that sends cells of up to 1 MiB whole."""
    yield from _serve(
        tmp_path_factory.mktemp("wide_server"),
        "\n[agent_api]\nmax_cell_bytes = 1048576\n",
    )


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


LONG_STRING = "SELECT lpad('', 20000, 'x') AS s"
LONG_ARRAY = "SELECT array_agg(x ORDER BY x) AS a FROM numbers"


def test_long_values_round_trip(wide_server):
    remote = arneb.remote(wide_server["url"], token=wide_server["token"])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = remote.sql(LONG_STRING)
        assert result.fetchall() == [("x" * 20000,)]
        assert not result.truncated
        result = remote.sql(LONG_ARRAY)
        assert result.fetchall() == [(list(range(NUMBERS)),)]
        assert not result.truncated


def test_cut_values_warn_and_set_truncated(remote):
    with pytest.warns(UserWarning, match="max_cell_bytes"):
        result = remote.sql(LONG_STRING)
    assert result.truncated
    (value,) = result.fetchone()
    assert value.startswith("x" * 8192) and value.endswith("…") and len(value) < 20000
    # A list cut to text cannot be read as a list: a clear error, not a
    # JSON decoding one.
    with pytest.raises(arneb.DataError, match="max_cell_bytes"):
        remote.sql(LONG_ARRAY)


def test_results_over_several_pages(remote, server):
    sql = "SELECT x, lpad(CAST(x AS VARCHAR), 200, '-') AS pad FROM numbers ORDER BY x"
    # The rows are over 600 KB: several pages of the default 256 KiB.
    pages = []
    original = remote._request

    def spy(method, path, body=None):
        pages.append(path)
        return original(method, path, body)

    remote._request = spy
    rows = remote.sql(sql).fetchall()
    assert any("/results?cursor=" in p for p in pages), pages
    assert len(rows) == NUMBERS
    assert [r[0] for r in rows] == list(range(NUMBERS))
    local = arneb.connect()
    local.register_parquet("numbers", server["numbers"])
    assert rows == local.sql(sql).fetchall()


def test_timestamp_with_time_zone(remote, server):
    sql = "SELECT x, at FROM numbers WHERE x IN (0, 61) ORDER BY x"
    result = remote.sql(sql)
    assert result.types[1].endswith("with time zone")
    utc = datetime.UTC
    assert result.fetchall() == [
        (0, datetime.datetime(2026, 12, 1, 10, 11, 12, 345000, tzinfo=utc)),
        (61, datetime.datetime(2026, 12, 1, 11, 12, 12, 345000, tzinfo=utc)),
    ]
    local = arneb.connect()
    local.register_parquet("numbers", server["numbers"])
    assert remote.sql(sql).fetchall() == local.sql(sql).fetchall()


def test_token_over_plain_http_warns():
    with pytest.warns(UserWarning, match="unencrypted"):
        arneb.remote("http://arneb.example.com:6432", token="arneb_x")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        arneb.remote("https://arneb.example.com:6432", token="arneb_x")
        arneb.remote("http://127.0.0.1:6432", token="arneb_x")
        arneb.remote("http://localhost:6432", token="arneb_x")
        arneb.remote("http://[::1]:6432", token="arneb_x")
        arneb.remote("http://arneb.example.com:6432")  # no token to leak


@pytest.mark.parametrize("target_host", ["localhost", "127.0.0.1"])
def test_a_redirect_keeps_the_token_on_its_origin(target_host):
    """A server on 127.0.0.1 redirects the submit to `target_host`: the
    token follows a redirect to the same origin only."""
    import http.server
    import threading

    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _record(self):
            seen.append((self.command, self.path, self.headers.get("Authorization")))

        def do_POST(self):
            self._record()
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            port = self.server.server_address[1]
            self.send_response(303)
            self.send_header("Location", f"http://{target_host}:{port}/api/v2/redirected")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            self._record()
            body = json.dumps(
                {
                    "id": "s1",
                    "state": "finished",
                    "columns": [{"name": "a", "type": "integer"}],
                    "first_page": {
                        "rows": [[1]],
                        "next_cursor": None,
                        "truncated_cells": 0,
                    },
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_DELETE(self):
            self._record()
            self.send_response(204)
            self.end_headers()

    httpd = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        port = httpd.server_address[1]
        remote = arneb.remote(f"http://127.0.0.1:{port}", token="arneb_secret")
        assert remote.sql("SELECT 1 AS a").fetchall() == [(1,)]
    finally:
        httpd.shutdown()
        httpd.server_close()
    by_path = {(method, path.split("?")[0]): auth for method, path, auth in seen}
    assert by_path[("POST", "/api/v2/statements")] == "Bearer arneb_secret"
    expected = "Bearer arneb_secret" if target_host == "127.0.0.1" else None
    assert by_path[("GET", "/api/v2/redirected")] == expected


def test_traffic_matches_the_openapi_document(server, monkeypatch):
    """Every request the client sends is a documented operation, every
    answer validates against the document, and the client reads only
    documented fields: paging, a failed statement, an error envelope,
    truncation and cut cells (tests/openapi_contract.py)."""
    from openapi_contract import CheckedOpener, Spec

    def connect(**kwargs):
        conn = arneb.remote(server["url"], token=server["token"], **kwargs)
        real = conn._opener

        def send(method, url, headers, data):
            request = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with real.open(request, timeout=30) as response:
                    return response.status, response.read()
            except urllib.error.HTTPError as e:
                return e.code, e.read()

        opener = CheckedOpener(Spec(), send)
        opener.install(monkeypatch, conn)
        return conn, opener

    remote, opener = connect()
    sql = "SELECT x, lpad(CAST(x AS VARCHAR), 200, '-') AS pad FROM numbers ORDER BY x"
    assert len(remote.sql(sql).fetchall()) == NUMBERS
    with pytest.raises(arneb.ProgrammingError):
        remote.sql("SELECT * FROM missing_table")
    with pytest.raises(arneb.DatabaseError):
        remote.sql("SELECT CAST('x' AS INTEGER) FROM cities")
    with pytest.warns(UserWarning, match="max_cell_bytes"):
        remote.sql(LONG_STRING)
    seen = {(method, template) for method, template, _ in opener.calls}
    # Polling (GET /statements/{id}) happens only when a statement outlasts
    # the submit's wait.
    statements = "/api/v2/statements"
    assert {("POST", statements), ("GET", statements + "/{id}/results")} <= seen
    assert {("DELETE", statements + "/{id}")} <= seen
    assert seen <= {
        ("POST", statements),
        ("GET", statements + "/{id}"),
        ("GET", statements + "/{id}/results"),
        ("DELETE", statements + "/{id}"),
    }

    small, _ = connect(max_rows=2)
    with pytest.warns(UserWarning, match="max_rows"):
        assert small.sql("SELECT id FROM cities ORDER BY id").truncated
    wrong, opener = connect()
    wrong._token = "arneb_0000000000000000_wrong"
    with pytest.raises(arneb.OperationalError):
        wrong.sql("SELECT 1")
    assert [status for _, _, status in opener.calls] == [401]
