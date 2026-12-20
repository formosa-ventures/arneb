"""Type stubs for the native extension ``arneb._arneb``."""

import os
from collections.abc import Iterator, Sequence
from typing import Any

__version__: str

class Result:
    """The result of a statement, embedded or remote."""

    @property
    def columns(self) -> list[str]:
        """The column names."""
    @property
    def types(self) -> list[str]:
        """The column types as Trino spells them (``bigint``, ``decimal(12,2)``)."""
    @property
    def description(
        self,
    ) -> list[tuple[str, str, None, None, int | None, int | None, bool]]:
        """DB-API description: ``(name, type_code, None, None, precision, scale, null_ok)``."""
    @property
    def num_rows(self) -> int: ...
    @property
    def truncated(self) -> bool:
        """Whether the server dropped rows or cut long values (remote only)."""
    def __len__(self) -> int: ...
    def fetchone(self) -> tuple[Any, ...] | None: ...
    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]: ...
    def fetchall(self) -> list[tuple[Any, ...]]: ...
    def __iter__(self) -> Iterator[tuple[Any, ...]]: ...
    def __next__(self) -> tuple[Any, ...]: ...
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """The Arrow PyCapsule stream interface: the whole result, zero-copy."""
    def to_arrow(self) -> Any:
        """The whole result as a ``pyarrow.Table``."""
    def arrow_reader(self) -> Any:
        """The whole result as a ``pyarrow.RecordBatchReader``."""
    def df(self) -> Any:
        """The whole result as a ``pandas.DataFrame``."""
    def pl(self) -> Any:
        """The whole result as a ``polars.DataFrame``."""

class NativeConnection:
    def __init__(
        self,
        memory_limit: int | None = None,
        file_roots: Sequence[str] | None = None,
        read_only: bool = False,
        database: str | os.PathLike[str] | None = None,
    ) -> None: ...
    def sql(self, sql: str, params: Sequence[Any] | None = None) -> Result: ...
    def register_arrow(self, name: str, data: Any) -> None: ...
    def register_parquet(self, name: str, path: str) -> None: ...
    def register_csv(self, name: str, path: str) -> None: ...
    def tables(self) -> list[str]: ...
    def interrupt(self) -> None: ...
    def close(self) -> None: ...
    @property
    def closed(self) -> bool: ...

def bind_parameters(sql: str, params: Sequence[Any]) -> str:
    """``sql`` with ``params`` bound as typed SQL literals."""

def result_from_trino_json(
    columns: Sequence[tuple[str, str]], rows_json: str, truncated: bool = False
) -> Result: ...
