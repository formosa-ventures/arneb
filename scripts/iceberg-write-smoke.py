#!/usr/bin/env python3
"""Writes to Iceberg tables, checked with Trino and Spark.

Runs the arneb binary against the Iceberg REST catalog of docker-compose.yml:

  1. rows of every type copied by Arneb read the same in Trino and Spark,
     also through filters that skip files;
  2. tables created by Arneb from a query, also without rows;
  3. Arneb, Trino and Spark take turns writing one table;
  4. a proxy in front of the catalog loses answers, and the server is killed
     while it writes, before its commit and after it. Trino then checks that
     the table has all rows of a statement or none, and never twice;
  5. the two workers of a cluster write, and one of them is killed;
  6. Arneb and Trino read the same rows of earlier snapshots, and of a table
     with default values of columns (format v3);
  7. Arneb and Trino write tables of a Hive Metastore at the same time, with
     and without its locks, also when its answers get lost;
  8. Arneb reads the deletion vectors Spark and Trino write (format v3);
  9. Arneb deletes, updates and merges the rows that Trino does in a copy of the table, also
     on a cluster, in turn with Trino and Spark and at the same time.

Needs psql, and these services:

  docker compose up -d --wait s3 && docker compose run --rm s3-init
  docker compose up -d --no-deps iceberg-rest iceberg-spark trino trino-worker-1 \
    hive-metastore
  cargo build --bin arneb && scripts/iceberg-write-smoke.py

Environment:
  ARNEB_BIN   the binary (default target/debug/arneb)
  TRINO_CMD   the Trino CLI (default: docker compose exec -T trino trino)
  SPARK_CMD   spark-sql (default: docker compose exec -T iceberg-spark ...)
  REST_URL    the catalog (default http://127.0.0.1:8181)
  HMS         host:port of the Hive Metastore (default 127.0.0.1:9083);
              empty: leave out the part that needs it
  S3_URL      the object store (default http://127.0.0.1:9000)
  CATALOG_SETTINGS  more lines for Arneb's [[catalogs]] entry, such as the
              warehouse and the credential
  TRINO_CATALOG  Trino's name of the catalog (default iceberg_rest)
"""

import concurrent.futures
import http.server
import json
import os
import random
import re
import shlex
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

ENV = os.environ.get
ARNEB = os.path.abspath(ENV("ARNEB_BIN", "target/debug/arneb"))
TRINO = shlex.split(ENV("TRINO_CMD", "docker compose exec -T trino trino"))
SPARK = shlex.split(
    ENV("SPARK_CMD", "docker compose exec -T iceberg-spark /opt/spark/bin/spark-sql")
)
REST = ENV("REST_URL", "http://127.0.0.1:8181").rstrip("/")
HMS = ENV("HMS", "127.0.0.1:9083")
S3 = ENV("S3_URL", "http://127.0.0.1:9000")
CATALOG = ENV("TRINO_CATALOG", "iceberg_rest")
SETTINGS = ENV("CATALOG_SETTINGS", "")

# Talk to localhost directly, whatever proxy the machine uses.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Proxy(http.server.BaseHTTPRequestHandler):
    """Passes requests on to the catalog, but fails commits as `fault` says."""

    protocol_version = "HTTP/1.1"
    # "lose": the catalog never sees the commit; "drop answer": it does.
    # Both answer 504. "hold before" and "hold after" wait for `release`.
    fault = None
    held = release = None

    @classmethod
    def start(cls):
        """A proxy with faults of its own, and its address."""
        events = {"held": threading.Event(), "release": threading.Event()}
        proxy = type("Proxy", (cls,), events)
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), proxy)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return proxy, f"http://127.0.0.1:{server.server_port}"

    def log_message(self, *args):
        pass

    def forward(self, body):
        passed = ("Content-Type", "Authorization")
        headers = {name: self.headers[name] for name in passed if self.headers[name]}
        request = urllib.request.Request(
            REST + self.path, data=body, headers=headers, method=self.command
        )
        try:
            with OPENER.open(request, timeout=60) as answer:
                return answer.status, answer.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()

    def hold(self):
        self.held.set()
        self.release.wait(60)

    def handle_request(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0))) or None
        fault = None
        # POST .../tables stages a new table, which is no commit.
        if self.command == "POST" and "/tables/" in self.path:
            fault, type(self).fault = self.fault, None
        if fault == "hold before":
            self.hold()
        status, answer = (504, b"{}") if fault == "lose" else self.forward(body)
        if fault == "hold after":
            self.hold()
        if fault == "drop answer":
            assert status == 200, (status, answer)
            status, answer = 504, b"{}"
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)
        except OSError:
            pass  # The server was killed meanwhile.

    do_GET = do_POST = do_HEAD = do_DELETE = handle_request

    @classmethod
    def inject(cls, fault):
        cls.held.clear()
        cls.release.clear()
        cls.fault = fault


class Metastore:
    """Passes connections on to the Hive Metastore, but cuts one that alters a
    table as `fault` says."""

    fault = None

    def __init__(self):
        self.server = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self.server.getsockname()[1]}"
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        host, port = HMS.rsplit(":", 1)
        while True:
            client, _ = self.server.accept()
            server = socket.create_connection((host, int(port)))
            cut = threading.Event()
            for ends in ((client, server, True), (server, client, False)):
                threading.Thread(target=self.copy, args=(*ends, cut), daemon=True).start()

    def copy(self, source, target, requests, cut):
        try:
            while data := source.recv(1 << 16):
                if requests and self.fault and b"alter_table" in data:
                    fault, self.fault = self.fault, None
                    if fault == "lose":
                        break
                    cut.set()
                # The answer to it.
                elif not requests and cut.is_set():
                    break
                target.sendall(data)
        except OSError:
            pass
        for end in (source, target):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


# A node's Web UI is at its port + 1000, so every second thousand is left out.
PORTS = [port for port in range(20_000, 32_000) if port // 1000 % 2 == 0]
random.shuffle(PORTS)
PORTS_LOCK = threading.Lock()


def free_port():
    """A port that stays free until its node binds it: each is given out once,
    and all are below those the system gives to outgoing connections, which
    the nodes that already run keep opening."""
    while True:
        with PORTS_LOCK:
            port = PORTS.pop()
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue


class Arneb:
    options = ["serve", "--no-trino"]
    catalog_type = 'type = "iceberg"\nuri'

    def __init__(self, directory, catalog_url):
        self.directory = directory
        self.port = free_port()
        self.config = os.path.join(directory, "arneb.toml")
        catalog = f"""
[[catalogs]]
name = "%s"
{self.catalog_type} = "{catalog_url}"
writes_enabled = %s
{SETTINGS}
"""
        self.rpc_port = free_port()
        storage = f"""
[storage.s3]
region = "us-east-1"
endpoint = "{S3}"
allow_http = true
access_key_id = "s3admin"
secret_access_key = "s3adminsecret"
"""
        self.settings = f'bind_address = "127.0.0.1"\n{storage}'
        with open(self.config, "w") as f:
            f.write(
                f"port = {self.port}\n{self.settings}[cluster]\nrpc_port = {self.rpc_port}\n"
                + catalog % ("lake", "true")
                + catalog % ("readonly", "false")
            )
        self.start()

    def start(self):
        self.process = self.run(*self.options, "--config", self.config)
        for _ in range(120):
            if self.psql("SELECT 1").returncode == 0:
                return
            assert self.process.poll() is None, "arneb has stopped"
            time.sleep(0.5)
        raise AssertionError("arneb does not start")

    def run(self, *arguments):
        env = {k: v for k, v in os.environ.items() if not k.lower().endswith("_proxy")}
        env["RUST_LOG"] = "warn,arneb_engine=info"
        # The nodes of a cluster refuse each other without one once a
        # catalog has a password.
        env["ARNEB_CLUSTER_SECRET"] = "only-for-the-nodes-of-this-smoke-test"
        env["ARNEB_RETRY_POLICY"] = getattr(self, "retry", "none")
        log = open(os.path.join(self.directory, "arneb.log"), "a")
        return subprocess.Popen(
            [ARNEB, *arguments], cwd=self.directory, env=env, stdout=log, stderr=log
        )

    def kill(self):
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()

    def command(self, sql):
        url = f"postgresql://smoke@127.0.0.1:{self.port}/lake"
        return ["psql", url, "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", sql]

    def psql(self, sql):
        return subprocess.run(self.command(sql), capture_output=True, text=True)

    def begin(self, sql):
        """Starts a statement and does not wait for it."""
        return subprocess.Popen(
            self.command(sql), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

    def sql(self, sql):
        done = self.psql(sql)
        assert done.returncode == 0, f"{sql}: {done.stderr}"
        return done.stdout.strip()

    def refuses(self, sql, reason):
        done = self.psql(sql)
        assert done.returncode != 0 and reason in done.stderr, f"{sql}: {done}"


class OnHive(Arneb):
    catalog_type = 'type = "hive"\nmetastore_uri'


class Cluster(Arneb):
    """A coordinator and two workers, which get the catalogs from it."""

    options = [*Arneb.options, "--role", "coordinator"]
    workers = ()
    retry = "none"

    def start(self):
        super().start()
        self.workers = [self.start_worker(n) for n in (1, 2)]
        self.wait_for_workers(2)

    def start_worker(self, n):
        config = os.path.join(self.directory, f"worker-{n}.toml")
        with open(config, "w") as f:
            f.write(
                f"""{self.settings}[cluster]
rpc_port = {free_port()}
coordinator_address = "127.0.0.1:{self.rpc_port}"
worker_id = "worker-{n}"
"""
            )
        return self.run("worker", "--config", config)

    def wait_for_workers(self, n):
        url = f"http://127.0.0.1:{self.port + 1000}/api/v1/cluster/workers"
        for _ in range(120):
            with OPENER.open(url, timeout=10) as answer:
                workers = json.load(answer)
            if len([w for w in workers if w["alive"] and w["state"] == "active"]) == n:
                return
            time.sleep(0.5)
        raise AssertionError(f"not {n} workers: {workers}")

    def kill(self):
        for process in (*self.workers, self.process):
            process.kill()
            process.wait()


def run(command):
    done = subprocess.run(command, capture_output=True, text=True)
    assert done.returncode == 0, f"{command}: {done.stdout}{done.stderr}"
    return done.stdout


def trino(sql, catalog=CATALOG):
    out = run([*TRINO, "--catalog", catalog, "--schema", "smoke", "--execute", sql])
    return [line.strip().strip('"') for line in out.splitlines() if line.strip()]


ONE_SPARK = threading.Lock()  # Its embedded metastore takes one process.


def spark(*statements):
    with ONE_SPARK:
        out = run([*SPARK, "-e", "USE lake.smoke; " + "; ".join(statements)])
    return [line.strip() for line in out.splitlines() if line.strip()]


def check(what, got, expected):
    assert got == expected, f"FAIL {what}: got {got}, expected {expected}"
    print(f"PASS {what}", flush=True)


TYPES = """
CREATE TABLE src (id bigint NOT NULL, b boolean, i integer, r real, d double,
    d9 decimal(9,2), d18 decimal(18,4), d38 decimal(38,10), day date,
    ts timestamp(6), tz timestamp(6) with time zone, s varchar, bin varbinary, u uuid);
INSERT INTO src VALUES
(1, true, 2147483647, 1.5, 2.5, 9999999.99, 99999999999999.9999,
 DECIMAL '9999999999999999999999999999.9999999999', DATE '9999-12-31',
 TIMESTAMP '9999-12-31 23:59:59.999999', TIMESTAMP '9999-12-31 23:59:59.999999 UTC',
 'a string longer than sixteen characters', X'00ff', UUID '00000000-0000-0000-0000-000000000001'),
(2, false, -2147483648, -0.0, -infinity(), -9999999.99, -99999999999999.9999,
 DECIMAL '-9999999999999999999999999999.9999999999', DATE '0001-01-01',
 TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP '1500-01-01 00:00:00.000001 UTC',
 '', X'', UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
(3, NULL, NULL, nan(), nan(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
(4, true, 0, infinity(), 1e308, 0, 0, 0, DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00',
 TIMESTAMP '1970-01-01 00:00:00 UTC', U&'\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\6F22\\5B57\\+01F600\\+01F600', X'41',
 UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59');
CREATE TABLE dst AS SELECT * FROM src WITH NO DATA
"""
NO_VECTORS = "SET spark.sql.iceberg.vectorization.enabled=false"
COLUMNS = "b i r d d9 d18 d38 day ts tz s bin u".split()


def same_values(arneb):
    trino("DROP TABLE IF EXISTS src; DROP TABLE IF EXISTS dst;" + TYPES)
    # One file for each row: every filter below can skip some.
    for n in range(1, 5):
        arneb.sql(f"INSERT INTO lake.smoke.dst SELECT * FROM lake.smoke.src WHERE id = {n}")
    ids = trino("SELECT element_at(summary, 'arneb.query-id') FROM \"dst$snapshots\" "
        "WHERE operation = 'append' ORDER BY committed_at DESC LIMIT 1")
    query = f"SELECT query FROM system.runtime.queries WHERE query_id = '{ids[0]}'"
    check("a snapshot names its statement", arneb.sql(query)[-6:], "id = 4")
    differences = (
        "SELECT count(*) FROM ((SELECT * FROM src EXCEPT SELECT * FROM dst) "
        "UNION ALL (SELECT * FROM dst EXCEPT SELECT * FROM src))"
    )
    check("every type reads the same in Trino", trino(differences), ["0"])
    # Spark's default (vectorized) reader takes Arneb's files, but not the
    # encoding Trino gives strings, so only the comparison is without it.
    spark("DROP TABLE IF EXISTS copy", "CREATE TABLE copy USING iceberg AS SELECT * FROM dst")
    got = spark(NO_VECTORS, differences.replace("dst", "copy"))
    check("every type reads the same in Spark", got[-1:], ["0"])
    found = " + ".join(
        f"(SELECT count(*) FROM src JOIN dst USING ({c}) WHERE src.id = dst.id)" for c in COLUMNS
    )
    # Three rows with a value in each column, less two NaNs.
    check("Trino finds each value", trino(f"SELECT {found}"), [str(3 * len(COLUMNS))])
    for n in (1, 2, 4):
        where = " AND ".join(
            f"{c} = (SELECT {c} FROM src WHERE id = {n})" for c in COLUMNS
        )
        check(
            f"Trino finds row {n} by all its columns",
            trino(f"SELECT id FROM dst WHERE {where}"),
            [str(n)],
        )


def creating(arneb):
    trino("DROP TABLE IF EXISTS made; DROP TABLE IF EXISTS made_empty")
    arneb.sql("CREATE TABLE lake.smoke.made AS SELECT * FROM lake.smoke.src")
    differences = (
        "SELECT count(*) FROM ((SELECT * FROM original EXCEPT SELECT * FROM made) "
        "UNION ALL (SELECT * FROM made EXCEPT SELECT * FROM original))"
    )
    # Arneb reads a UUID as its 16 bytes.
    others = ", ".join(["id", *COLUMNS[:-1]])
    original = f"WITH original AS (SELECT {others}, CAST(u AS varbinary) u FROM src) "
    check("a new table reads the same in Trino", trino(original + differences), ["0"])
    rows = "SELECT count(*), count(s), sum(i) FROM made"
    check("a new table is read by Spark", spark(rows), ["4\t3\t-1"])
    arneb.refuses("CREATE TABLE lake.smoke.made AS SELECT 1 AS n", "already exists")
    arneb.refuses("CREATE TABLE lake.nowhere.t AS SELECT 1 AS n", "nowhere")
    arneb.refuses("CREATE TABLE lake.smoke.made_empty AS SELECT 1 / (id - 3) n FROM lake.smoke.src", "zero")
    check("a failed statement leaves no table", trino("SHOW TABLES LIKE 'made_empty'"), [])
    arneb.sql("CREATE TABLE lake.smoke.made_empty AS SELECT id FROM lake.smoke.src WHERE id > 9")
    arneb.sql("INSERT INTO lake.smoke.made_empty VALUES (1)")
    trino("INSERT INTO made_empty VALUES (2)")
    check("a table made empty takes rows", trino("SELECT sum(id) FROM made_empty"), ["3"])


def bare(arneb):
    """CREATE TABLE without a query, and DROP TABLE."""
    trino("DROP TABLE IF EXISTS bare")
    columns = ("id BIGINT NOT NULL, b BOOLEAN, i INTEGER, r REAL, d DOUBLE, p DECIMAL(20, 4), "
               "day DATE, ts TIMESTAMP, s VARCHAR, bin VARBINARY")
    arneb.sql(f"CREATE TABLE lake.smoke.bare ({columns})")
    check("a created table has the types", trino("DESCRIBE bare"), [
        f'{name}","{kind}","",' for name, kind in (
            ("id", "bigint"), ("b", "boolean"), ("i", "integer"), ("r", "real"), ("d", "double"),
            ("p", "decimal(20,4)"), ("day", "date"), ("ts", "timestamp(6)"), ("s", "varchar"),
            ("bin", "varbinary"))
    ])
    check("a created table is empty", trino("SELECT count(*) FROM bare"), ["0"])
    arneb.refuses(f"CREATE TABLE lake.smoke.bare ({columns})", "already exists")
    arneb.sql("CREATE TABLE IF NOT EXISTS lake.smoke.bare (other BIGINT)")
    arneb.refuses("INSERT INTO lake.smoke.bare (i) VALUES (1)", "null")
    arneb.sql("INSERT INTO lake.smoke.bare (id, s, p) VALUES (1, 'x', 1.5)")
    trino("INSERT INTO bare (id) VALUES (2)")
    check("a created table takes rows of both", spark("SELECT count(*), max(p) FROM bare"), ["2\t1.5000"])
    arneb.refuses("CREATE TABLE lake.smoke.parts (n BIGINT) WITH (format = 'ORC')", "options")
    arneb.refuses("DROP TABLE lake.smoke.\"BARE\"", "BARE")
    arneb.sql("DROP TABLE lake.smoke.bare")
    check("a dropped table is gone", trino("SHOW TABLES LIKE 'bare'"), [])
    arneb.refuses("SELECT * FROM lake.smoke.bare", "bare")
    arneb.refuses("DROP TABLE lake.smoke.bare", "bare")
    arneb.sql("DROP TABLE IF EXISTS lake.smoke.bare")
    arneb.sql("CREATE TABLE lake.smoke.bare (n BIGINT)")
    arneb.sql("INSERT INTO lake.smoke.bare VALUES (7)")
    check("the name can be used again", trino("SELECT * FROM bare"), ["7"])


# Each list is the partitioning of one table; between them every transform
# meets every type it takes.
PARTITIONINGS = """
r, d | b, i, d9, tz | d18, day, ts, s | d38, bin | bucket(i, 3), bucket(d9, 3), bucket(day, 3)
bucket(ts, 3), bucket(tz, 3), bucket(s, 3) | bucket(d38, 3), bucket(bin, 3), bucket(u, 3)
bucket(d18, 3), truncate(i, 16), truncate(d9, 9), truncate(s, 3) | truncate(d38, 9), truncate(bin, 1)
year(day), year(ts), year(tz) | month(day), month(ts), month(tz) | day(day), day(ts), day(tz) | hour(ts), hour(tz)
"""


def partitioning(arneb):
    tables = [t for line in PARTITIONINGS.strip().splitlines() for t in line.split(" | ")]
    # A split outside parentheses.
    fields = [re.split(r", (?![^(]*\))", table) for table in tables]
    make = []
    for n, by in enumerate(fields):
        by = ", ".join(f"'{f}'" for f in by)
        for name in ("theirs", "ours"):
            make.append(
                f"DROP TABLE IF EXISTS {name}_{n}; CREATE TABLE {name}_{n} "
                f"WITH (partitioning = ARRAY[{by}]) AS SELECT * FROM src WITH NO DATA"
            )
        make.append(f"INSERT INTO theirs_{n} SELECT * FROM src")
    trino("; ".join(make))
    for n in range(len(fields)):
        arneb.sql(f"INSERT INTO lake.smoke.ours_{n} SELECT * FROM lake.smoke.src")
    # The values Trino gives the same rows, and what it finds by them.
    partitions = "SELECT partition, record_count FROM"
    # But Trino 484 makes 0.0 of an infinity, and does not find the row again.
    finite = "WHERE NOT is_infinite(partition.r) AND NOT is_infinite(partition.d)"
    different = []
    for n in range(len(fields)):
        ours, theirs = (f'{partitions} "{name}_{n}$partitions"' for name in ("ours", "theirs"))
        query = f"({ours} {finite} EXCEPT {theirs})"
        if n:
            query = f"({ours} EXCEPT {theirs}) UNION ALL ({theirs} EXCEPT {ours})"
        different.append(f"SELECT count(*) FROM ({query})")
    different = trino("; ".join(different))
    for by, count in zip(fields, different, strict=True):
        check(f"partition values equal Trino's: {', '.join(by)}", count, "0")
    # Constants, by which Trino skips manifests and files.
    rows = re.findall(r"^\((\d), (.*?)\)[,;]$", TYPES, re.DOTALL | re.MULTILINE)
    for n in ("1", "2"):
        values = re.split(r",\s+", dict(rows)[n])
        where = " AND ".join(f"{c} = {v}" for c, v in zip(COLUMNS, values, strict=True))
        found = trino("; ".join(f"SELECT id FROM ours_{t} WHERE {where}" for t in range(len(fields))))
        check(f"Trino finds row {n} in its partitions", found, [n] * len(fields))
    got = spark(NO_VECTORS, "SELECT " + " + ".join(
        f"(SELECT count(*) FROM ours_{n} WHERE id < 9)" for n in range(len(fields))))
    check("Spark reads partitions", got[-1:], [str(4 * len(fields))])

    # A spec that changed: old files keep theirs, new ones follow the new.
    trino("ALTER TABLE ours_0 SET PROPERTIES partitioning = ARRAY['bucket(s, 4)']")
    arneb.sql("INSERT INTO lake.smoke.ours_0 SELECT * FROM lake.smoke.src")
    trino("DELETE FROM ours_0 WHERE id = 1")
    check("a changed partitioning", trino("SELECT count(*), sum(id) FROM ours_0"), ['6","18'])
    check("read by Arneb", arneb.sql("SELECT count(*), sum(id) FROM lake.smoke.ours_0"), "6|18")
    trino("ALTER TABLE ours_0 EXECUTE optimize")
    check("compacted", trino("SELECT count(*), sum(id) FROM ours_0"), ['6","18'])

    # More partitions than files can be open.
    trino("DROP TABLE IF EXISTS many; CREATE TABLE many (n bigint, m bigint) WITH (partitioning = ARRAY['m'])")
    numbers = "SELECT a.n * 1000 + b.n * 100 + c.n * 10 + d.n AS n FROM " + ", ".join(
        f"(VALUES {', '.join(f'({v})' for v in range(10))}) {t}(n)" for t in "abcd"
    )
    many = f"INSERT INTO lake.smoke.many SELECT n, n % 2000 AS m FROM ({numbers}) t"
    arneb.sql(many + " ORDER BY m")
    files = 'SELECT count(*), sum(record_count) FROM "many$files"'
    check("rows in order make one file a partition", trino(files), ['2000","10000'])
    arneb.refuses(many, "ORDER BY")


def on_workers(arneb):
    """The workers write, each its part of the rows."""
    trino("DROP TABLE IF EXISTS facts; DROP TABLE IF EXISTS copied; DROP TABLE IF EXISTS joined; "
          "DROP TABLE IF EXISTS copied_parts; DROP TABLE IF EXISTS twice; DROP TABLE IF EXISTS strict; "
          "CREATE TABLE facts WITH (partitioning = ARRAY['part']) AS "
          "SELECT a * 1000 + b AS n, mod(b, 8) AS part, CAST(a AS varchar) AS s "
          "FROM UNNEST(sequence(0, 999)) x(a) CROSS JOIN UNNEST(sequence(0, 999)) y(b); "
          "CREATE TABLE copied (n bigint, part bigint, s varchar); "
          "CREATE TABLE strict (n integer NOT NULL); "
          "CREATE TABLE copied_parts (n bigint, part bigint, s varchar) "
          "WITH (partitioning = ARRAY['part', 'bucket(s, 3)'])")
    facts = "SELECT count(*), count(DISTINCT n), sum(n) FROM "
    everything = ['1000000","1000000","499999500000']

    def files(table):
        return int(trino(f'SELECT count(*) FROM "{table}$files"')[0])

    arneb.sql("INSERT INTO lake.smoke.copied SELECT * FROM lake.smoke.facts")
    check("workers copy a table", trino(facts + "copied"), everything)
    assert files("copied") >= 2, "one node has written all rows"
    arneb.sql("INSERT INTO lake.smoke.copied_parts SELECT * FROM lake.smoke.facts")
    check("into partitions", trino(facts + "copied_parts"), everything)
    check("each with its rows", trino("SELECT count(*) FROM copied_parts WHERE part = 3"), ["125000"])
    arneb.sql(
        "CREATE TABLE lake.smoke.joined AS SELECT a.s, count(*) AS n, sum(b.n) AS total "
        "FROM lake.smoke.facts a JOIN lake.smoke.copied b ON a.n = b.n GROUP BY a.s "
        "UNION ALL SELECT s, 0, n FROM lake.smoke.facts WHERE n < 10"
    )
    check("a join, an aggregate and a union", trino("SELECT count(*), sum(n), sum(total) FROM joined"),
          ['1010","1000000","499999500045'])
    # Two stages with the same plan. Each has to write files of its own.
    arneb.sql("CREATE TABLE lake.smoke.twice AS SELECT * FROM lake.smoke.facts UNION ALL SELECT * FROM lake.smoke.facts")
    check("the same rows twice", trino(facts + "twice"), ['2000000","1000000","999999000000'])
    check("in different files", trino('SELECT count(*) - count(DISTINCT file_path) FROM "twice$files"'), ["0"])
    arneb.sql("INSERT INTO lake.smoke.copied SELECT * FROM lake.smoke.facts ORDER BY n DESC LIMIT 5")
    check("a limit stays one", trino("SELECT count(*) FROM copied"), ["1000005"])
    check("Spark reads them", spark("SELECT count(*) FROM copied"), ["1000005"])

    arneb.sql("DELETE FROM lake.smoke.twice WHERE n IN (SELECT n FROM lake.smoke.copied_parts WHERE part < 3)")
    check("workers delete", trino(facts + "twice"), ['1250000","625000","625001250000'])
    check("read by the workers", arneb.sql(facts + "lake.smoke.twice"), "1250000|625000|625001250000")
    arneb.sql("UPDATE lake.smoke.twice SET n = -n, s = 'neg' WHERE part = 3")
    check("workers update", trino("SELECT count(*), count_if(n < 0 OR s = 'neg'), sum(abs(n)) FROM twice"),
          ['1250000","250000","625001250000'])

    # Rows of one data file are on both workers, and so is a row matched twice.
    arneb.sql("MERGE INTO lake.smoke.copied_parts AS t USING (SELECT n + 500000 AS n FROM lake.smoke.facts) AS s "
              "ON t.n = s.n WHEN MATCHED AND t.part = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET s = 'merged' "
              "WHEN NOT MATCHED THEN INSERT VALUES (s.n, 9, 'new')")
    merged = ("SELECT count(*), count(DISTINCT n), count_if(s = 'merged'), count_if(s = 'new'), "
              "count_if(part = 1) FROM copied_parts")
    check("workers merge", trino(merged), ['1437500","1437500","437500","500000","62500'])
    arneb.refuses("MERGE INTO lake.smoke.copied_parts AS t USING (SELECT n FROM lake.smoke.facts UNION ALL "
                  "SELECT 999999) AS s ON t.n = s.n WHEN MATCHED THEN UPDATE SET s = 'twice'", "several rows")
    check("a row matched twice on workers", trino(merged), ['1437500","1437500","437500","500000","62500'])

    arneb.refuses("INSERT INTO lake.smoke.strict SELECT nullif(n, 999999) FROM lake.smoke.facts", "not-null")
    arneb.refuses("INSERT INTO lake.smoke.strict SELECT 1 / (n - 5) FROM lake.smoke.facts", "zero")
    check("a failure on a worker writes nothing", trino("SELECT count(*) FROM strict"), ["0"])

    def lose_a_worker(times):
        """Kills one during an INSERT of `times` million rows."""
        insert = arneb.begin(
            "INSERT INTO lake.smoke.copied SELECT a.* FROM lake.smoke.facts a, "
            f"lake.smoke.facts b WHERE b.n < {times}"
        )
        time.sleep(3)
        assert insert.poll() is None, "too fast to kill a worker"
        arneb.workers[0].kill()
        arneb.workers[0].wait()
        return insert.wait(300)

    before = trino("SELECT count(*) FROM copied")
    assert lose_a_worker(40) != 0
    check("a lost worker: nothing is written", trino("SELECT count(*) FROM copied"), before)
    arneb.wait_for_workers(1)
    arneb.sql("INSERT INTO lake.smoke.copied SELECT * FROM lake.smoke.facts WHERE n < 10")
    check("the other one goes on", trino("SELECT count(*) FROM copied"), ["1000015"])

    arneb.kill()
    arneb.retry = "query"
    arneb.start()
    assert lose_a_worker(10) == 0
    check("run again: every row once", trino("SELECT count(*) FROM copied"), ["11000015"])


def taking_turns(arneb):
    spark(
        "DROP TABLE IF EXISTS turns",
        "CREATE TABLE turns (w string, n bigint) USING iceberg TBLPROPERTIES "
        "('format-version'='2', 'write.delete.mode'='merge-on-read')",
        "INSERT INTO turns VALUES ('spark', 1), ('spark', 2)",
    )
    arneb.sql("INSERT INTO lake.smoke.turns VALUES ('arneb', 1), ('arneb', 2)")
    trino("INSERT INTO turns VALUES ('trino', 1), ('trino', 2)")
    spark(NO_VECTORS, "DELETE FROM turns WHERE n = 1 AND w <> 'trino'")
    arneb.sql("INSERT INTO lake.smoke.turns (n) SELECT n + 2 FROM lake.smoke.turns")
    rows = "SELECT count(*), count(w), sum(n) FROM turns"
    # 4 rows are left (arneb 2, spark 2, trino 1 and 2: 7), then 4 more.
    check("three writers, read by Trino", trino(rows), ['8","4","22'])
    check("three writers, read by Spark", spark(NO_VECTORS, rows)[-1:], ["8\t4\t22"])
    arneb_rows = arneb.sql("SELECT count(*), count(w), sum(n) FROM lake.smoke.turns")
    check("three writers, read by Arneb", arneb_rows, "8|4|22")
    spark(NO_VECTORS, "CALL lake.system.rewrite_data_files(table => 'smoke.turns', options => map('min-input-files', '1'))")
    trino("ALTER TABLE turns EXECUTE optimize")
    check("the table can be compacted", trino(rows), ['8","4","22'])


def column_defaults(arneb):
    added = [
        ("b", "boolean", "true"), ("i", "integer", "42"), ("l", "bigint", "9000000000"),
        ("r", "real", "REAL '1.1'"), ("d", "double", "2.5E0"), ("n", "decimal(9,2)", "-14.20"),
        ("day", "date", "DATE '2017-11-16'"),
        ("ts", "timestamp(6)", "TIMESTAMP '2017-11-16 22:31:08.123456'"), ("s", "varchar", "'it''s'"),
    ]
    trino(
        "DROP TABLE IF EXISTS defaults; CREATE TABLE defaults WITH (format_version = 3) "
        "AS SELECT * FROM (VALUES 1, 2, 3) t(a);"
        + "".join(f"ALTER TABLE defaults ADD COLUMN {n} {t} DEFAULT {v};" for n, t, v in added)
        + "INSERT INTO defaults (a, i) VALUES (4, 7), (5, NULL)"
    )
    # Casts of both engines print the same for these types.
    columns = ", ".join(f"cast({n} AS varchar)" for n in ["i", "l", "n", "day", "s"])
    others = "count_if(b), count_if(r = REAL '1.1'), count_if(d = 2.5E0), " \
        "count_if(ts = TIMESTAMP '2017-11-16 22:31:08.123456')"
    for what, sql in [
        ("rows", f"SELECT a, {columns} FROM {{}}defaults WHERE i IS NOT NULL ORDER BY a"),
        ("the other types", f"SELECT {others} FROM {{}}defaults"),
        ("a filter", "SELECT count(*), sum(a) FROM {}defaults WHERE i = 42 AND s = 'it''s'"),
        ("a filter for NULL", "SELECT count(*), sum(a) FROM {}defaults WHERE i IS NULL"),
        ("groups", "SELECT i, count(*) FROM {}defaults WHERE i > 0 GROUP BY i ORDER BY i"),
        ("a join", "SELECT count(*) FROM {0}defaults x JOIN {0}defaults y ON x.i = y.i"),
    ]:
        ours = [row.split("|") for row in arneb.sql(sql.format("lake.smoke.")).splitlines()]
        check(f"column defaults: {what}", ours, [r.split('","') for r in trino(sql.format(""))])


def time_travel(arneb):
    trino(
        "DROP TABLE IF EXISTS travel; CREATE TABLE travel (id bigint, name varchar);"
        "INSERT INTO travel VALUES (1, 'a'), (2, 'b'), (3, 'c');"
        "ALTER TABLE travel RENAME COLUMN name TO label;"
        "ALTER TABLE travel ADD COLUMN extra integer;"
        "INSERT INTO travel VALUES (4, 'd', 40);"
        "DELETE FROM travel WHERE id = 2"
    )
    versions = 'FROM "travel$snapshots" ORDER BY committed_at'
    created, first, second, deleted = trino(f"SELECT snapshot_id {versions}")
    times = trino(f"SELECT cast(committed_at AT TIME ZONE 'UTC' AS timestamp(3)) {versions}")
    rows = (
        "SELECT count(*), coalesce(max(id), 0), coalesce(cast(max({}) AS varchar), '-') "
        "FROM {}travel FOR {} AS OF {}"
    )
    for what, column, clause, value in [
        ("an empty snapshot", "name", "VERSION", created),
        ("a snapshot with the old columns", "name", "VERSION", first),
        ("a snapshot before a DELETE", "label", "VERSION", second),
        ("the state at a time", "name", "TIMESTAMP", f"TIMESTAMP '{times[1]}'"),
        ("the main branch", "extra", "VERSION", "'main'"),
    ]:
        theirs = trino(rows.format(column, "", clause, value))
        ours = arneb.sql(rows.format(column, "lake.smoke.", clause, value))
        check(f"time travel to {what}", ours.split("|"), theirs[0].split('","'))
    gone = arneb.sql(
        f"SELECT old.id, old.label FROM lake.smoke.travel FOR VERSION AS OF {second} AS old "
        "LEFT JOIN lake.smoke.travel AS now ON now.id = old.id WHERE now.id IS NULL"
    )
    check("two versions in one query", gone, "2|b")
    arneb.refuses("SELECT * FROM lake.smoke.travel FOR VERSION AS OF 1", "no such snapshot")
    for table, columns in [
        ("snapshots", "snapshot_id, coalesce(parent_id, 0), operation, manifest_list, "
            "summary['total-records']"),
        ("history", "snapshot_id, coalesce(parent_id, 0)"),
        ("refs", "name, type, snapshot_id"),
    ]:
        rows = f'SELECT {columns} FROM {{}}"travel${table}" ORDER BY snapshot_id'
        ours = arneb.sql(rows.format("lake.smoke.")).splitlines()
        check(f"${table}", [r.split("|") for r in ours], [r.split('","') for r in trino(rows.format(""))])
    arneb.refuses(f"SELECT label FROM lake.smoke.travel FOR VERSION AS OF {first}", "label")


def deletion_vectors(arneb):
    # The second table has position delete files from when it was v2.
    spark(
        "DROP TABLE IF EXISTS lake.smoke.vectors",
        "CREATE TABLE lake.smoke.vectors USING iceberg TBLPROPERTIES ('format-version'='3', "
        "'write.delete.mode'='merge-on-read') AS SELECT id, id % 7 AS k FROM range(0, 300000, 1, 2)",
        "DELETE FROM lake.smoke.vectors WHERE id % 11 = 0",
        "DELETE FROM lake.smoke.vectors WHERE id BETWEEN 50000 AND 120000",
        "DROP TABLE IF EXISTS lake.smoke.upgraded",
        "CREATE TABLE lake.smoke.upgraded USING iceberg TBLPROPERTIES ('format-version'='2', "
        "'write.delete.mode'='merge-on-read') AS SELECT id, id % 7 AS k FROM range(0, 90000, 1, 3)",
        "DELETE FROM lake.smoke.upgraded WHERE id % 13 = 0",
        "ALTER TABLE lake.smoke.upgraded SET TBLPROPERTIES ('format-version'='3')",
        "DELETE FROM lake.smoke.upgraded WHERE id % 17 = 0 AND id < 30000",
    )
    trino(
        "DROP TABLE IF EXISTS trino_vectors; CREATE TABLE trino_vectors WITH (format_version = 3) "
        "AS SELECT orderkey AS id, orderkey % 7 AS k FROM tpch.tiny.orders;"
        "DELETE FROM trino_vectors WHERE id % 3 = 0"
    )
    for table in ["vectors", "upgraded", "trino_vectors"]:
        kinds = trino(f"SELECT DISTINCT file_format FROM \"{table}$files\" WHERE content = 1")
        assert "PUFFIN" in kinds, (table, kinds)
        for condition in ["true", "k = 3 AND id > 20000"]:
            rows = f"SELECT count(*), sum(id), sum(k) FROM {{}}{table} WHERE {condition}"
            ours = arneb.sql(rows.format("lake.smoke."))
            check(f"{table} where {condition}", ours.split("|"), trino(rows.format(""))[0].split('","'))


# Rows of each statement; `t` stands for the table.
DELETES = [
    "n % 10 = 3", "day = DATE '1995-03-04' OR price > 300000.00", "status = 'F' AND n < 4000",
    "n IN (SELECT n FROM {0}picked WHERE n % 4 = 0)",
    "NOT EXISTS (SELECT 1 FROM {0}picked p WHERE p.n = {1}.n) AND n > 50000",
    "price = (SELECT max(price) FROM {0}{1})", "note IS NULL", "n < 0",
]


# What an UPDATE sets, and where.
UPDATES = [
    ("note = 'x' || coalesce(note, '-'), price = price * 2", "n % 10 = 5"),
    ("status = 'X'", "day < DATE '1993-01-01'"),
    ("price = (SELECT avg(n) FROM {0}picked), day = NULL", "n IN (SELECT n FROM {0}picked WHERE n % 3 = 0)"),
    ("n = n + 1000000, status = upper(substr(note, 1, 1))", "note LIKE 'x%'"),
    ("note = NULL", "true"),
]


def updating(arneb):
    make = ("DROP TABLE IF EXISTS {0}; CREATE TABLE {0} WITH (partitioning = ARRAY['status']) AS "
            "SELECT orderkey AS n, orderstatus AS status, orderdate AS day, CAST(totalprice AS "
            "decimal(12,2)) AS price, substr(comment, 1, 9) AS note FROM tpch.tiny.orders;")
    trino(make.format("changed") + make.format("changed_twin") + "DROP TABLE IF EXISTS picked_too;"
          "CREATE TABLE picked_too AS SELECT DISTINCT orderkey AS n FROM tpch.tiny.lineitem WHERE partkey < 900")
    rows = "SELECT status, n, count(*) c, max(day) d, max(price) p, max(note) t FROM {} GROUP BY 1, 2"
    ours, theirs = rows.format("changed"), rows.format("changed_twin")
    different = (f"SELECT count(*), (SELECT count(*) FROM changed) - (SELECT count(*) FROM changed_twin) "
                 f"FROM (({ours} EXCEPT {theirs}) UNION ALL ({theirs} EXCEPT {ours}))")

    def update(prefix, table, what):
        columns, where = (part.format(prefix).replace("picked", "picked_too") for part in what)
        return f"UPDATE {prefix}{table} SET {columns} WHERE {where}"

    for n, what in enumerate(UPDATES):
        arneb.sql(update("lake.smoke.", "changed", what))
        trino(update("", "changed_twin", what))
        check(f"rows updated by Arneb and Trino, {n + 1}", trino(different), ['0","0'])
        count = "SELECT count(*), sum(n), sum(price), count(note), min(day) FROM {}changed"
        check("read by Arneb", arneb.sql(count.format("lake.smoke.")).split("|"),
              trino(count.format(""))[0].split('","'))
    check("Spark reads them", spark(NO_VECTORS, "SELECT count(*), sum(n) FROM changed")[-1:],
          ["\t".join(trino("SELECT count(*), sum(n) FROM changed_twin")[0].split('","'))])
    spark(NO_VECTORS, "ALTER TABLE changed SET TBLPROPERTIES ('write.update.mode'='merge-on-read')",
          "UPDATE changed SET price = 1 WHERE n % 4 = 0")
    arneb.sql("UPDATE lake.smoke.changed SET price = price + 1 WHERE n % 4 < 2")
    trino("UPDATE changed SET price = price + 1 WHERE n % 4 = 0; "
          "UPDATE changed_twin SET price = if(n % 4 = 0, 3, price + 1) WHERE n % 4 < 2")
    check("three engines update", trino(different), ['0","0'])
    arneb.refuses("UPDATE lake.smoke.changed SET price = 99999999999", "")
    check("a value that does not fit changes nothing", trino(different), ['0","0'])
    # Every type goes through an UPDATE unharmed.
    trino("DROP TABLE IF EXISTS src_too; DROP TABLE IF EXISTS kept;" + TYPES.replace("src", "src_too")
          .replace("dst", "kept") + "; INSERT INTO kept SELECT * FROM src_too")
    arneb.sql("UPDATE lake.smoke.kept SET id = id")
    check("the other columns keep their values", trino(
        "SELECT count(*) FROM ((SELECT * FROM src_too EXCEPT SELECT * FROM kept) "
        "UNION ALL (SELECT * FROM kept EXCEPT SELECT * FROM src_too))"), ["0"])
    trino("DROP TABLE IF EXISTS filled; CREATE TABLE filled (id bigint NOT NULL); INSERT INTO filled VALUES 1, 2")
    arneb.refuses("UPDATE lake.smoke.filled SET id = NULL WHERE id = 2", "null value")
    check("no NULL in a NOT NULL column", trino("SELECT sum(id) FROM filled"), ["3"])


# The source of a MERGE and what follows. {0} is the catalog's prefix, {1} the
# table. Trino wants a parenthesis or a name after ON, and no alias in SET.
MERGES = [
    # An upsert.
    ("(SELECT n + 3 AS n, max(part) AS part FROM {0}merged_from GROUP BY n) s ON t.n = s.n "
     "WHEN MATCHED THEN UPDATE SET price = t.price + s.part, note = 'merged' "
     "WHEN NOT MATCHED THEN INSERT (n, status, note) VALUES (s.n, 'N', 'new')"),
    # All three, with conditions, and rows that no clause is for.
    ("(SELECT DISTINCT n, n % 7 AS k FROM {0}merged_from) s ON t.n = s.n AND t.status <> 'F' "
     "WHEN MATCHED AND s.k = 0 THEN DELETE "
     "WHEN MATCHED AND s.k < 4 THEN UPDATE SET status = 'M', n = -t.n, price = NULL "
     "WHEN NOT MATCHED AND s.k = 5 THEN INSERT VALUES (s.n + 5000000, 'Z', DATE '2020-02-02', 1.5, NULL)"),
    # A MERGE of the table into itself.
    ("(SELECT status, max(n) AS top FROM {0}{1} GROUP BY status) s ON t.n = s.top AND t.status = s.status "
     "WHEN MATCHED THEN UPDATE SET note = s.status, day = NULL"),
    # Without a join on equal keys.
    ("(VALUES (100, 200), (300, 350)) AS s(low, high) ON t.n BETWEEN s.low AND s.high "
     "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (n) VALUES (s.low)"),
]


def merging(arneb):
    make = ("DROP TABLE IF EXISTS {0}; CREATE TABLE {0} WITH (partitioning = ARRAY['status']) AS "
            "SELECT orderkey AS n, orderstatus AS status, orderdate AS day, CAST(totalprice AS "
            "decimal(12,2)) AS price, substr(comment, 1, 9) AS note FROM tpch.tiny.orders;")
    trino(make.format("merged") + make.format("merged_twin") + "DROP TABLE IF EXISTS merged_from;"
          "CREATE TABLE merged_from AS SELECT orderkey AS n, partkey AS part FROM tpch.tiny.lineitem "
          "WHERE partkey < 900")
    rows = "SELECT status, n, count(*) c, max(day) d, max(price) p, max(note) t FROM {} GROUP BY 1, 2"
    ours, theirs = rows.format("merged"), rows.format("merged_twin")
    different = (f"SELECT count(*), (SELECT count(*) FROM merged) - (SELECT count(*) FROM merged_twin) "
                 f"FROM (({ours} EXCEPT {theirs}) UNION ALL ({theirs} EXCEPT {ours}))")
    for n, what in enumerate(MERGES):
        prefix = "lake.smoke."
        arneb.sql(f"MERGE INTO {prefix}merged AS t USING " + what.format(prefix, "merged"))
        trino("MERGE INTO merged_twin AS t USING " + what.format("", "merged_twin"))
        check(f"rows merged by Arneb and Trino, {n + 1}", trino(different), ['0","0'])
        count = "SELECT count(*), sum(n), sum(price), count(note), min(day) FROM {}merged"
        check("read by Arneb", arneb.sql(count.format(prefix)).split("|"), trino(count.format(""))[0].split('","'))
    check("Spark reads them", spark(NO_VECTORS, "SELECT count(*), sum(n) FROM merged")[-1:],
          ["\t".join(trino("SELECT count(*), sum(n) FROM merged_twin")[0].split('","'))])
    arneb.refuses(
        "MERGE INTO lake.smoke.merged AS t USING (SELECT max(n) AS n FROM "
        "lake.smoke.merged CROSS JOIN (VALUES 1, 2) AS twice(x) GROUP BY x) AS s ON t.n = s.n "
        "WHEN MATCHED THEN UPDATE SET note = 'twice'", "several rows of the source")
    check("a row matched twice changes nothing", trino(different), ['0","0'])
    trino("DROP TABLE IF EXISTS filled_too; CREATE TABLE filled_too (id bigint NOT NULL); "
          "INSERT INTO filled_too VALUES 1, 2")
    merge = "MERGE INTO lake.smoke.filled_too AS t USING (VALUES 1, 3) AS s(id) ON t.id = s.id "
    arneb.refuses(merge + "WHEN NOT MATCHED THEN INSERT VALUES (NULL)", "null value")
    arneb.sql(merge + "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id)")
    check("NOT NULL columns", trino("SELECT count(*), sum(id) FROM filled_too"), ['2","5'])


def deleting(arneb):
    make = ("DROP TABLE IF EXISTS {0}; CREATE TABLE {0} WITH (partitioning = ARRAY['status']) AS "
            "SELECT orderkey AS n, orderstatus AS status, orderdate AS day, "
            "CAST(totalprice AS decimal(12,2)) AS price, nullif(substr(comment, 1, 9), 'furiously') "
            "AS note FROM tpch.tiny.orders;")
    trino(make.format("doomed") + make.format("twin") + "DROP TABLE IF EXISTS picked;"
          "CREATE TABLE picked AS SELECT orderkey AS n FROM tpch.tiny.lineitem WHERE partkey < 900")
    different = ("SELECT count(*) FROM ((SELECT * FROM doomed EXCEPT SELECT * FROM twin) "
                 "UNION ALL (SELECT * FROM twin EXCEPT SELECT * FROM doomed))")
    counts = "SELECT (SELECT count(*) FROM {0}doomed), (SELECT count(*) FROM {0}twin)"

    def compare(what):
        check(what, trino(different), ["0"])
        ours = arneb.sql(counts.format("lake.smoke.")).split("|")
        check(f"{what}: counts", [ours], [r.split('","') for r in trino(counts.format(""))])
        assert ours[0] == ours[1], ours

    for n, where in enumerate(DELETES):
        arneb.sql("DELETE FROM lake.smoke.doomed WHERE " + where.format("lake.smoke.", "doomed"))
        trino("DELETE FROM twin WHERE " + where.format("", "twin"))
        # Files that come later, with rows that an earlier statement deleted.
        if n % 3 == 1:
            trino(";".join(f"INSERT INTO {t} SELECT n + {n}, 'P', DATE '1999-01-01', 1, 'new' FROM picked WHERE n < 99"
                           for t in ("doomed", "twin")))
    compare("rows deleted by Arneb and Trino")
    kinds = 'SELECT content, file_format, count(*) > 1 FROM "doomed$files" GROUP BY 1, 2 ORDER BY 1'
    check("deletes are position delete files", trino(kinds), ['0","PARQUET","true', '1","PARQUET","true'])
    rows = "SELECT count(*), sum(n) FROM doomed"
    check("Spark reads them", spark(NO_VECTORS, rows)[-1:], ["\t".join(trino(rows)[0].split('","'))])

    # Every engine deletes next to the deletes of the others, also from a file
    # with an older partitioning.
    trino("".join(f"ALTER TABLE {t} SET PROPERTIES partitioning = ARRAY['bucket(n, 3)'];"
                  f"INSERT INTO {t} SELECT n, 'N', DATE '2000-01-01', 2, 'newer' FROM picked WHERE n % 8 = 1;"
                  for t in ("doomed", "twin")))
    turns = ["n % 7 = 1", "n % 7 = 2", "n % 7 = 3", "n % 7 = 1 OR n % 7 = 4"]
    arneb.sql(f"DELETE FROM lake.smoke.doomed WHERE {turns[0]}")
    spark(NO_VECTORS, "ALTER TABLE doomed SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
          f"DELETE FROM doomed WHERE {turns[1]}")
    trino(f"DELETE FROM doomed WHERE {turns[2]}")
    arneb.sql(f"DELETE FROM lake.smoke.doomed WHERE {turns[3]}")
    trino("; ".join(f"DELETE FROM twin WHERE {t}" for t in turns))
    compare("three engines delete")
    trino("ALTER TABLE doomed EXECUTE optimize")
    compare("the deletes are compacted")
    spark(NO_VECTORS, "ALTER TABLE doomed SET TBLPROPERTIES ('write.delete.mode'='copy-on-write')",
          "DELETE FROM doomed WHERE n % 5 = 0")
    arneb.sql("DELETE FROM lake.smoke.doomed WHERE n % 5 = 1")
    trino("DELETE FROM twin WHERE n % 5 < 2")
    compare("files are rewritten in between")
    arneb.sql("DELETE FROM lake.smoke.doomed")
    check("all rows are deleted", trino("SELECT count(*) FROM doomed"), ["0"])
    arneb.sql("DELETE FROM lake.smoke.doomed")

    trino("DROP TABLE IF EXISTS deep; CREATE TABLE deep (n bigint, r row(a bigint), at time(6), u uuid);"
          "INSERT INTO deep VALUES (1, row(1), TIME '01:02:03', uuid()), (2, row(2), NULL, uuid());"
          "DROP TABLE IF EXISTS third; CREATE TABLE third WITH (format_version = 3) AS SELECT 1 AS n")
    arneb.sql("DELETE FROM lake.smoke.deep WHERE n = 1 AND u IS NOT NULL")
    check("from a table with columns Arneb does not write", trino("SELECT r.a FROM deep"), ["2"])
    arneb.refuses("DELETE FROM lake.smoke.third", "format version is 3")


def refusals(arneb):
    arneb.refuses("INSERT INTO readonly.smoke.turns VALUES ('x', 1)", "read-only")
    arneb.refuses("DELETE FROM readonly.smoke.turns", "read-only")
    trino(
        "DROP TABLE IF EXISTS nested; CREATE TABLE nested (n bigint, r row(a bigint));"
        "DROP TABLE IF EXISTS parted; CREATE TABLE parted (u uuid) "
        "WITH (partitioning = ARRAY['u'])"
    )
    arneb.refuses("INSERT INTO lake.smoke.nested VALUES (1)", "column 'r'")
    arneb.refuses("INSERT INTO lake.smoke.parted SELECT u FROM lake.smoke.src", "partition field")
    check("refused tables are unchanged", trino("SELECT count(*) FROM nested"), ["0"])


def faults(arneb, proxy):
    trino("DROP TABLE IF EXISTS faults; CREATE TABLE faults (statement bigint, n bigint)")
    expected = {}
    rows = 1000

    def insert(statement):
        return (
            f"INSERT INTO lake.smoke.faults SELECT {statement}, a.n FROM lake.smoke.numbers a "
            f"WHERE a.n < {rows}"
        )

    def table_is(what):
        got = trino("SELECT statement, count(*), count(DISTINCT n) FROM faults GROUP BY 1 ORDER BY 1")
        check(what, got, [f'{s}","{n}","{n}' for s, n in sorted(expected.items())])

    trino(
        "DROP TABLE IF EXISTS numbers; CREATE TABLE numbers AS SELECT n FROM "
        "UNNEST(sequence(0, 9999)) t(n)"
    )
    proxy.inject("lose")
    arneb.sql(insert(1))
    expected[1] = rows
    table_is("a commit that got lost is sent again")

    proxy.inject("drop answer")
    arneb.sql(insert(2))
    expected[2] = rows
    table_is("a commit whose answer got lost is not")

    trino("DROP TABLE IF EXISTS undone; CREATE TABLE undone AS SELECT n FROM numbers")
    for n, fault in enumerate(("lose", "drop answer")):
        proxy.inject(fault)
        arneb.sql(f"DELETE FROM lake.smoke.undone WHERE n % 10 = {n}")
        proxy.inject(fault)
        arneb.sql(f"UPDATE lake.smoke.undone SET n = n + 1000000 WHERE n % 10 = {n + 2} AND n < 1000000")
    deletes = "SELECT count(*), (SELECT sum(record_count) FROM \"undone$files\" WHERE content = 1) FROM undone"
    check("a DELETE and an UPDATE are applied once", trino(deletes), ['8000","4000'])
    check("with their values", trino("SELECT count_if(n >= 1000000), max(n) < 2000000 FROM undone"), ['2000","true'])

    for n, fault in enumerate(("lose", "drop answer")):
        proxy.inject(fault)
        arneb.sql("MERGE INTO lake.smoke.undone t USING (SELECT n + 5000 AS n FROM lake.smoke.numbers) s "
                  f"ON t.n = s.n WHEN MATCHED AND t.n % 10 = {n + 4} THEN DELETE "
                  f"WHEN NOT MATCHED AND s.n % 10 = {n} THEN INSERT VALUES (s.n)")
    check("so is a MERGE", trino("SELECT count(*), count(DISTINCT n) FROM undone"), ['9000","9000'])

    proxy.inject("hold before")
    client = arneb.begin(insert(3))
    assert proxy.held.wait(60)
    client.kill()
    client.wait()
    time.sleep(1)
    proxy.release.set()
    expected[3] = rows
    for _ in range(50):
        if arneb.sql("SELECT count(*) FROM lake.smoke.faults") == str(3 * rows):
            break
        time.sleep(0.2)
    table_is("a commit goes on when the client leaves")

    client = arneb.begin(
        "INSERT INTO lake.smoke.faults SELECT 4, a.n * b.n FROM lake.smoke.numbers a "
        "CROSS JOIN lake.smoke.numbers b"
    )
    time.sleep(3)
    assert client.poll() is None, "the statement is over already"
    arneb.kill()
    client.wait()
    table_is("killed while writing")

    for statement, fault in ((5, "hold after"), (6, "hold before")):
        arneb.start()
        proxy.inject(fault)
        client = arneb.begin(insert(statement))
        assert proxy.held.wait(60)
        arneb.kill()
        client.wait()
        if fault == "hold after":
            expected[statement] = rows
            proxy.release.set()
            table_is("killed after the catalog applied the commit")
        else:
            table_is("killed before the catalog got the commit")
            # The request is on its way still: all of it or nothing.
            proxy.release.set()
            time.sleep(2)
            expected[statement] = rows
            table_is("the commit arrives after the server is gone")

    arneb.start()
    arneb.sql(insert(7))
    expected[7] = rows
    table_is("writes go on after a restart")


def faults_creating(arneb, proxy):
    drop = "".join(f"DROP TABLE IF EXISTS created_{n};" for n in range(1, 5))
    trino(drop + "DROP TABLE IF EXISTS source;"
          "CREATE TABLE source AS SELECT n FROM UNNEST(sequence(1, 1000)) t(n)")

    def create(n):
        return f"CREATE TABLE lake.smoke.created_{n} AS SELECT * FROM lake.smoke.source"

    def table_is_whole(n, what):
        got = trino(f"SELECT count(*), count(DISTINCT n) FROM created_{n}")
        check(what, got, ['1000","1000'])

    proxy.inject("lose")
    arneb.sql(create(1))
    table_is_whole(1, "a create that got lost is sent again")
    proxy.inject("drop answer")
    arneb.sql(create(2))
    table_is_whole(2, "a create whose answer got lost is a success")

    for n, fault in ((3, "hold after"), (4, "hold before")):
        proxy.inject(fault)
        client = arneb.begin(create(n))
        assert proxy.held.wait(60)
        arneb.kill()
        client.wait()
        if fault == "hold before":
            check("killed before the create: no table", trino("SHOW TABLES LIKE 'created_4'"), [])
        proxy.release.set()
        time.sleep(2)
        table_is_whole(n, f"killed during a create ({fault})")
        arneb.start()


def on_hive(arneb, metastore):
    """Tables of a Hive Metastore, which Trino's catalog `iceberg` has, too."""

    def theirs(sql):
        return trino(sql, "iceberg")

    run([*TRINO, "--execute", "CREATE SCHEMA IF NOT EXISTS iceberg.smoke "
         "WITH (location = 's3a://warehouse/hive-smoke')"])
    theirs("DROP TABLE IF EXISTS src; DROP TABLE IF EXISTS dst;" + TYPES)
    arneb.sql("INSERT INTO lake.smoke.dst SELECT * FROM lake.smoke.src")
    check("Hive: every type reads the same in Trino", theirs(
        "SELECT count(*) FROM ((SELECT * FROM src EXCEPT SELECT * FROM dst) "
        "UNION ALL (SELECT * FROM dst EXCEPT SELECT * FROM src))"), ["0"])

    def create(table, lock):
        theirs(
            f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (w varchar, n bigint) WITH "
            "(partitioning = ARRAY['w'], extra_properties = "
            f"MAP(ARRAY['engine.hive.lock-enabled'], ARRAY['{lock}']))"
        )

    create("locked", "true")
    # Trino writes the property to the metadata file only, and looks for it
    # only in HMS: it still takes the lock of this one.
    create("unlocked_in_file", "false")
    # Its Hive connector writes what it is told to HMS. The files are those of
    # another table, with a name of its own: once they are gone, it could not
    # be dropped.
    source = f"unlocked_{os.getpid()}"
    create(source, "false")
    file = theirs(f'SELECT file FROM "{source}$metadata_log_entries" ORDER BY timestamp DESC LIMIT 1')[0]
    theirs(
        "DROP TABLE IF EXISTS unlocked; CREATE TABLE hive.smoke.unlocked (w varchar, n bigint) WITH "
        f"(external_location = '{file.rsplit('/metadata/', 1)[0]}', extra_properties = MAP("
        "ARRAY['table_type', 'metadata_location', 'engine.hive.lock-enabled'], "
        f"ARRAY['ICEBERG', '{file}', 'false']))"
    )

    for table in ("locked", "unlocked_in_file", "unlocked"):

        def write(w):
            written = 0
            for n in range(10):
                done = arneb.psql(f"INSERT INTO lake.smoke.{table} VALUES ('{w}', {n})")
                assert done.returncode == 0 or "write conflict" in done.stderr, done
                written += done.returncode == 0
            return written

        with concurrent.futures.ThreadPoolExecutor() as pool:
            ours = [pool.submit(write, w) for w in ("arneb1", "arneb2")]
            for n in range(10):
                theirs(f"INSERT INTO {table} VALUES ('trino', {n})")
        count = theirs(f"SELECT w, count(*), count(DISTINCT n) FROM {table} GROUP BY w ORDER BY w")
        expected = [f'arneb{i}","{n.result()}","{n.result()}' for i, n in enumerate(ours, 1)]
        check(f"Hive: at the same time as Trino, {table}", count, [*expected, 'trino","10","10'])

        for n, fault in ((100, "lose"), (101, "drop answer")):
            metastore.fault = fault
            arneb.sql(f"INSERT INTO lake.smoke.{table} VALUES ('fault', {n})")
            assert metastore.fault is None
            check(f"Hive: {fault}, {table}",
                  theirs(f"SELECT count(*) FROM {table} WHERE n = {n}"), ["1"])

    theirs("ALTER TABLE locked EXECUTE optimize; DELETE FROM locked WHERE n = 100")
    check("Hive: Trino goes on", arneb.sql("SELECT count(*) FROM lake.smoke.locked WHERE n > 99"), "1")
    arneb.sql("INSERT INTO lake.smoke.locked VALUES ('last', 102)")
    # Iceberg's Java library is stricter about metadata than Trino. Spark's
    # client for Hive is too old for Hive 4, so the REST catalog gets it.
    files = 'SELECT file FROM "locked$metadata_log_entries" ORDER BY timestamp DESC LIMIT 1'
    # A name of its own: once the files are gone, it could not be dropped.
    name = f"registered_{os.getpid()}"
    got = spark(NO_VECTORS, f"CALL lake.system.register_table('smoke.{name}', '{theirs(files)[0]}')",
                f"SELECT count(*) FROM {name} WHERE n > 100", f"DROP TABLE {name}")
    check("Hive: Spark reads the metadata", got[-1:], ["2"])

    # Two that delete, one that deletes and adds, and one that rewrites.
    theirs("DROP TABLE IF EXISTS raced; CREATE TABLE raced AS SELECT a * 100 + b AS n, a, b FROM "
           "UNNEST(sequence(0, 9)) x(a), UNNEST(sequence(0, 99)) y(b)")

    def delete(b):
        for a in range(10):
            while (done := arneb.psql(f"DELETE FROM lake.smoke.raced WHERE b = {b} AND a = {a}")).returncode:
                assert "write conflict" in done.stderr, done

    def raise_by_one():
        for _ in range(5):
            while (done := arneb.psql("UPDATE lake.smoke.raced SET a = a + 1 WHERE b = 50")).returncode:
                assert "write conflict" in done.stderr, done

    raised = 10
    with concurrent.futures.ThreadPoolExecutor() as pool:
        ours = [pool.submit(delete, b) for b in (1, 2)]
        for a in range(4):
            theirs(f"DELETE FROM raced WHERE b = 3 AND a = {a}; INSERT INTO raced VALUES ({1000 + a}, 99, 99)")
        theirs("ALTER TABLE raced EXECUTE optimize")
        # Counts lost updates, if there are any.
        ours += [pool.submit(raise_by_one) for _ in range(2)]
        for _ in range(3):
            try:
                theirs("UPDATE raced SET a = a + 1 WHERE b = 50")
                raised += 1
            except AssertionError as error:
                assert "conflict" in str(error).lower() or "commit" in str(error).lower(), error
        for each in ours:
            each.result()
    left = "SELECT count(*), count(DISTINCT n), count_if(b IN (1, 2)), count_if(b = 3) FROM raced"
    check("Hive: deletes at the same time as Trino", theirs(left), ['980","980","0","6'])
    check("Hive: updates at the same time as Trino", theirs("SELECT sum(a) FROM raced WHERE b = 50"),
          [str(45 + 10 * raised)])

    # Each key is there once, whoever finds that it is missing.
    theirs("DROP TABLE IF EXISTS upserted; CREATE TABLE upserted (k bigint, n bigint)")
    upsert = ("MERGE INTO {}upserted AS t USING (SELECT * FROM (VALUES {}, {}) AS v(k)) AS s ON t.k = s.k "
              "WHEN MATCHED THEN UPDATE SET n = t.n + 1 WHEN NOT MATCHED THEN INSERT VALUES (s.k, 1)")

    def upserting():
        for k in range(5):
            while (done := arneb.psql(upsert.format("lake.smoke.", k, k + 1))).returncode:
                assert "write conflict" in done.stderr, done

    merges = 2 * 5
    with concurrent.futures.ThreadPoolExecutor() as pool:
        ours = [pool.submit(upserting) for _ in range(2)]
        for k in range(3):
            try:
                theirs(upsert.format("", k, k + 1))
                merges += 1
            except AssertionError as error:
                assert "conflict" in str(error).lower() or "commit" in str(error).lower(), error
        for each in ours:
            each.result()
    check("Hive: merges at the same time as Trino",
          theirs("SELECT count(*), count(DISTINCT k), sum(n) FROM upserted"), [f'6","6","{2 * merges}'])

    run([*TRINO, "--execute", "DROP TABLE IF EXISTS hive.smoke.plain; "
         "CREATE TABLE hive.smoke.plain (n bigint)"])
    arneb.refuses("INSERT INTO lake.smoke.plain VALUES (1)", "only Iceberg tables")
    arneb.refuses("DELETE FROM lake.smoke.plain", "UPDATE and MERGE of Iceberg tables")
    arneb.refuses("CREATE TABLE lake.smoke.new AS SELECT 1 AS n", "takes only INSERT")
    arneb.refuses("DROP TABLE lake.smoke.locked", "takes only INSERT")


def on_server(catalog_url, *parts, server=Arneb):
    """Runs the parts one after the other on an Arneb of their own."""
    with tempfile.TemporaryDirectory(prefix="arneb-iceberg-") as directory:
        arneb = None
        try:
            arneb = server(directory, catalog_url)
            for part in parts:
                part(arneb)
        except BaseException:
            with open(os.path.join(directory, "arneb.log")) as log:
                print("arneb.log:\n" + "".join(log.readlines()[-40:]), flush=True)
            raise
        finally:
            if arneb:
                arneb.kill()


def main():
    proxy, url = Proxy.start()
    creating_proxy, creating_url = Proxy.start()
    run([*TRINO, "--execute", f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.smoke"])
    # The groups share no table, server or proxy, so they run at the same
    # time.
    with concurrent.futures.ThreadPoolExecutor() as pool:
        groups = [
            pool.submit(on_server, REST, same_values, creating, bare, partitioning, column_defaults),
            pool.submit(on_server, REST, taking_turns, time_travel, deletion_vectors, refusals),
            pool.submit(on_server, REST, deleting, updating),
            pool.submit(on_server, REST, merging),
            pool.submit(on_server, REST, on_workers, server=Cluster),
            pool.submit(on_server, url, lambda arneb: faults(arneb, proxy)),
            pool.submit(on_server, creating_url, lambda arneb: faults_creating(arneb, creating_proxy)),
        ]
        if HMS:
            metastore = Metastore()
            groups.append(pool.submit(
                on_server, metastore.address, lambda arneb: on_hive(arneb, metastore), server=OnHive))
    for group in groups:
        group.result()


if __name__ == "__main__":
    main()
