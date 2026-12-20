"""Arneb's SQL engine in Python.

Query Parquet, CSV, pandas, polars and Arrow data with Trino SQL in your
process, or run the same calls against a remote Arneb server::

    import arneb

    conn = arneb.connect()
    conn.register_parquet("trips", "data/trips.parquet")
    table = conn.sql("SELECT vendor, count(*) FROM trips GROUP BY 1").to_arrow()

    cluster = arneb.remote("https://arneb.example.com:6432", token="arneb_...")
    df = cluster.sql("SELECT * FROM datalake.tpch.nation").df()

Both connections are also DB-API 2.0 (PEP 249) connections:
``conn.cursor().execute("SELECT ?", [1]).fetchall()``.
"""

from __future__ import annotations

import os
from collections.abc import Sequence

from ._arneb import Result, __version__
from ._dbapi import (
    BINARY,
    DATETIME,
    NUMBER,
    ROWID,
    STRING,
    BaseConnection,
    Binary,
    Connection,
    Cursor,
    Date,
    DateFromTicks,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
)
from ._remote import RemoteConnection
from .exceptions import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)

#: DB-API 2.0.
apilevel = "2.0"
#: Threads may share the module and connections, not cursors.
threadsafety = 2
#: ``?`` placeholders (``$1``, ``$2``, ... also work).
paramstyle = "qmark"


def connect(
    memory_limit: int | None = None,
    file_roots: Sequence[str] | None = None,
    read_only: bool = False,
    *,
    database: str | os.PathLike[str] | None = None,
) -> Connection:
    """Opens an in-process engine: with no tables, or on the database in
    the directory ``database``.

    With ``database``, the tables ``CREATE TABLE``, ``CREATE TABLE ... AS
    SELECT``, ``INSERT``, ``DELETE`` and ``DROP TABLE`` change are kept in
    that directory (Parquet files plus a manifest), created when nothing is
    there, and are there again the next time it is opened. One connection
    may write a database at a time, or any number may read it with
    ``read_only``; opening fails at once while it is taken. Without it,
    tables live in memory until the connection is closed. ``database`` is
    keyword-only (``arneb.connect(database="analytics.arneb")``), so the
    positional ``memory_limit`` of earlier releases keeps its place.

    ``memory_limit`` caps the bytes its statements may hold at once (joins,
    aggregations and sorts spill to disk to stay under it). ``file_roots``
    limits the files queries may read or write directly
    (``read_parquet('...')``, ``FROM 'path'``, ``COPY ... TO``) to paths
    under these local directories or ``s3://`` prefixes. ``read_only``
    refuses every statement that writes.
    """
    return Connection(
        memory_limit=memory_limit,
        file_roots=file_roots,
        read_only=read_only,
        database=database,
    )


def remote(
    url: str,
    token: str | None = None,
    *,
    user: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    max_rows: int | None = 10000,
    timeout: float = 60.0,
) -> RemoteConnection:
    """A connection to an Arneb server's HTTP API at ``url`` (its Web port,
    e.g. ``http://127.0.0.1:6432``), with the same ``sql`` and cursor API.

    ``token`` is an API token (``Authorization: Bearer``); under
    ``[auth] type = "none"`` pass ``user`` instead, or nothing.
    ``catalog`` and ``schema`` resolve unqualified table names. A result
    keeps at most ``max_rows`` rows (the server's ``[agent_api] max_rows``
    is the ceiling).
    """
    return RemoteConnection(
        url,
        token,
        user=user,
        catalog=catalog,
        schema=schema,
        max_rows=max_rows,
        timeout=timeout,
    )


__all__ = [
    "BINARY",
    "DATETIME",
    "NUMBER",
    "ROWID",
    "STRING",
    "BaseConnection",
    "Binary",
    "Connection",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Date",
    "DateFromTicks",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "RemoteConnection",
    "Result",
    "Time",
    "TimeFromTicks",
    "Timestamp",
    "TimestampFromTicks",
    "Warning",
    "__version__",
    "apilevel",
    "connect",
    "paramstyle",
    "remote",
    "threadsafety",
]
