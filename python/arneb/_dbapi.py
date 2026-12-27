"""Connections and DB-API 2.0 cursors, shared by the embedded engine and
the remote client."""

from __future__ import annotations

import datetime
import os
import re
import time
from collections.abc import Iterator, Sequence
from typing import Any, Self

from . import exceptions
from ._arneb import NativeConnection, Result

# A statement whose result is a row count, not rows: its first keyword,
# after comments.
_COMMENTS = re.compile(r"(\s+|--[^\n]*\n?|/\*.*?\*/)", re.DOTALL)
_COUNTED = {"insert", "delete", "update", "merge", "copy", "create"}


def _first_keyword(sql: str) -> str:
    rest = sql
    while True:
        match = _COMMENTS.match(rest)
        if not match or match.end() == 0:
            break
        rest = rest[match.end() :]
    word = re.match(r"[A-Za-z]+", rest)
    return word.group(0).lower() if word else ""


class Cursor:
    """A DB-API 2.0 cursor. ``execute`` runs a statement; the ``fetch``
    methods read its rows. ``to_arrow``, ``df`` and ``pl`` return the
    whole result of the last statement."""

    #: Rows ``fetchmany`` returns by default.
    arraysize: int = 1

    def __init__(self, connection: BaseConnection) -> None:
        self.connection = connection
        self._result: Result | None = None
        self._description: list[tuple] | None = None
        self._rowcount = -1
        self._closed = False

    @property
    def description(self) -> list[tuple] | None:
        """Per column of the last result ``(name, type_code, None, None,
        precision, scale, null_ok)``; ``None`` for a statement without
        rows (DDL, DML) or before any."""
        return self._description

    @property
    def rowcount(self) -> int:
        """Rows in the last query's result, or rows the last DML statement
        changed; -1 when unknown."""
        return self._rowcount

    def _check(self) -> None:
        if self._closed:
            raise exceptions.InterfaceError("the cursor is closed")

    def _rows(self) -> Result:
        self._check()
        if self._result is None or self._description is None:
            raise exceptions.ProgrammingError("no statement with rows has been executed")
        return self._result

    def execute(self, operation: str, parameters: Sequence[Any] | None = None) -> Cursor:
        """Runs ``operation``, binding ``parameters`` to its ``?``
        placeholders. Returns the cursor."""
        self._check()
        # Forget the previous result first: when this statement fails,
        # fetching must raise, not return the earlier rows (PEP 249).
        self._result = None
        self._description = None
        self._rowcount = -1
        result = self.connection.sql(operation, parameters)
        self._result = result
        columns = result.columns
        if not columns:
            self._description = None
            self._rowcount = -1
        elif columns == ["rows"] and _first_keyword(operation) in _COUNTED:
            row = result.fetchone()
            self._description = None
            self._rowcount = int(row[0]) if row and row[0] is not None else -1
        else:
            self._description = result.description
            self._rowcount = len(result)
        return self

    def executemany(self, operation: str, seq_of_parameters: Sequence[Sequence[Any]]) -> Cursor:
        """Runs ``operation`` once per parameter sequence. ``rowcount`` is
        the total rows changed."""
        self._check()
        total = 0
        counted = False
        for parameters in seq_of_parameters:
            self.execute(operation, parameters)
            if self._rowcount >= 0:
                total += self._rowcount
                counted = True
        self._rowcount = total if counted else -1
        return self

    def fetchone(self) -> tuple | None:
        """The next row, or ``None``."""
        return self._rows().fetchone()

    def fetchmany(self, size: int | None = None) -> list[tuple]:
        """The next ``size`` rows (default ``arraysize``)."""
        return self._rows().fetchmany(self.arraysize if size is None else size)

    def fetchall(self) -> list[tuple]:
        """The remaining rows."""
        return self._rows().fetchall()

    def to_arrow(self) -> Any:
        """The last result as a ``pyarrow.Table``."""
        return self._rows().to_arrow()

    def df(self) -> Any:
        """The last result as a pandas DataFrame."""
        return self._rows().df()

    def pl(self) -> Any:
        """The last result as a polars DataFrame."""
        return self._rows().pl()

    def close(self) -> None:
        """Closes the cursor; the connection stays open."""
        self._closed = True
        self._result = None

    def setinputsizes(self, sizes: Any) -> None:
        """Does nothing (DB-API)."""

    def setoutputsize(self, size: Any, column: int | None = None) -> None:
        """Does nothing (DB-API)."""

    def __iter__(self) -> Iterator[tuple]:
        return iter(self._rows())

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class BaseConnection:
    """What the embedded and the remote connection share: ``sql``, the
    DB-API ``cursor``, ``commit`` and ``close``."""

    def sql(self, query: str, params: Sequence[Any] | None = None) -> Result:
        raise NotImplementedError

    def cursor(self) -> Cursor:
        """A new DB-API cursor."""
        return Cursor(self)

    def execute(self, query: str, params: Sequence[Any] | None = None) -> Cursor:
        """A new cursor with ``query`` executed on it."""
        return self.cursor().execute(query, params)

    def commit(self) -> None:
        """Does nothing: every statement takes effect at once."""

    def rollback(self) -> None:
        """Not supported: there are no transactions."""
        raise exceptions.NotSupportedError("arneb has no transactions to roll back")

    def close(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class Connection(BaseConnection):
    """A connection to an in-process engine with its own tables, from
    :func:`arneb.connect`. Safe to share between threads; statements run
    with the GIL released."""

    def __init__(
        self,
        memory_limit: int | None = None,
        file_roots: Sequence[str] | None = None,
        read_only: bool = False,
        database: str | os.PathLike[str] | None = None,
    ) -> None:
        roots = None if file_roots is None else [str(r) for r in file_roots]
        path = None if database is None else os.fspath(database)
        self._native = NativeConnection(memory_limit, roots, read_only, path)

    def sql(self, query: str, params: Sequence[Any] | None = None) -> Result:
        """Runs one SQL statement and returns its result. ``params`` binds
        the ``?`` (or ``$1``, ``$2``, ...) placeholders. Ctrl-C stops it."""
        return self._native.sql(query, params)

    def register(self, name: str, data: Any) -> None:
        """Registers ``data`` as the in-memory table ``name``, replacing one
        of that name: a pyarrow Table or RecordBatchReader, a pandas or
        polars DataFrame, or anything with ``__arrow_c_stream__``."""
        module = type(data).__module__.split(".")[0]
        if module == "pandas":
            try:
                import pyarrow
            except ImportError as e:
                raise ImportError(
                    "registering a pandas DataFrame needs pyarrow: pip install 'arneb[pandas]'"
                ) from e
            data = pyarrow.Table.from_pandas(data, preserve_index=False)
        elif not hasattr(data, "__arrow_c_stream__"):
            if hasattr(data, "to_arrow"):
                data = data.to_arrow()
            else:
                raise exceptions.ProgrammingError(
                    f"cannot register a {type(data).__name__}: pass a pyarrow Table or "
                    "RecordBatchReader, a pandas or polars DataFrame, or an object with "
                    "__arrow_c_stream__"
                )
        self._native.register_arrow(name, data)

    def register_parquet(self, name: str, path: str) -> None:
        """Registers the Parquet file at ``path`` (local or ``s3://``) as
        the table ``name``; it is read when queried."""
        self._native.register_parquet(name, str(path))

    def register_csv(self, name: str, path: str) -> None:
        """Registers the CSV file with a header at ``path`` as the table
        ``name``; column types are inferred from its first 8 MiB."""
        self._native.register_csv(name, str(path))

    def tables(self) -> list[str]:
        """The registered tables' names, sorted."""
        return self._native.tables()

    def interrupt(self) -> None:
        """Stops every statement running on this connection (from another
        thread); each raises :class:`OperationalError`."""
        self._native.interrupt()

    def close(self) -> None:
        """Drops the connection's tables."""
        self._native.close()

    @property
    def closed(self) -> bool:
        return self._native.closed

    def __repr__(self) -> str:
        return f"<arneb.Connection (embedded){' closed' if self.closed else ''}>"


class _TypeObject:
    """A DB-API type object: equal to every type name in its group
    (``NUMBER == "decimal(12,2)"``)."""

    def __init__(self, *names: str) -> None:
        self.names = frozenset(names)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _TypeObject):
            return self.names == other.names
        if isinstance(other, str):
            return other.split("(")[0].strip().lower() in self.names
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        equal = self.__eq__(other)
        return equal if equal is NotImplemented else not equal

    def __hash__(self) -> int:
        return hash(self.names)

    def __repr__(self) -> str:
        return f"<type object {sorted(self.names)}>"


STRING = _TypeObject("varchar", "char")
BINARY = _TypeObject("varbinary")
NUMBER = _TypeObject("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal")
DATETIME = _TypeObject("date", "time", "timestamp")
ROWID = _TypeObject()

Date = datetime.date
Time = datetime.time
Timestamp = datetime.datetime
Binary = bytes


def DateFromTicks(ticks: float) -> datetime.date:
    return Date(*time.localtime(ticks)[:3])


def TimeFromTicks(ticks: float) -> datetime.time:
    return Time(*time.localtime(ticks)[3:6])


def TimestampFromTicks(ticks: float) -> datetime.datetime:
    return Timestamp(*time.localtime(ticks)[:6])
