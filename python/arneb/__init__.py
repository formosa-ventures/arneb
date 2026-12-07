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

from typing import Optional, Sequence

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
    memory_limit: Optional[int] = None,
    file_roots: Optional[Sequence[str]] = None,
    read_only: bool = False,
) -> Connection:
    """Opens an in-process engine with no tables.

    ``memory_limit`` caps the bytes its statements may hold at once (joins,
    aggregations and sorts spill to disk to stay under it). ``file_roots``
    limits the files queries may read or write directly
    (``read_parquet('...')``, ``FROM 'path'``, ``COPY ... TO``) to paths
    under these local directories or ``s3://`` prefixes. ``read_only``
    refuses every statement that writes.
    """
    return Connection(memory_limit=memory_limit, file_roots=file_roots, read_only=read_only)


def remote(
    url: str,
    token: Optional[str] = None,
    *,
    user: Optional[str] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    max_rows: Optional[int] = 10000,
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
    "connect",
    "remote",
    "Connection",
    "RemoteConnection",
    "BaseConnection",
    "Cursor",
    "Result",
    "apilevel",
    "threadsafety",
    "paramstyle",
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
    "STRING",
    "BINARY",
    "NUMBER",
    "DATETIME",
    "ROWID",
    "Date",
    "Time",
    "Timestamp",
    "Binary",
    "DateFromTicks",
    "TimeFromTicks",
    "TimestampFromTicks",
    "__version__",
]

