"""The DB-API 2.0 (PEP 249) exception hierarchy.

Embedded errors carry the SQLSTATE the server would send over pgwire
(``sqlstate``); remote errors carry the ``/api/v2`` error ``code`` and
``hint``. Both pick the class the same way.
"""

from __future__ import annotations


class Warning(Exception):
    """An important warning (not raised by this package today)."""


class Error(Exception):
    """The base class of every error this package raises."""

    #: The PostgreSQL SQLSTATE of the error (``42P01``, ``22012``, ...),
    #: when known.
    sqlstate: str | None = None
    #: The ``/api/v2`` error code of a remote error (``table_not_found``).
    code: str | None = None
    #: What to do next, when the server says.
    hint: str | None = None


class InterfaceError(Error):
    """A misuse of the interface: a closed connection, a bad response."""


class DatabaseError(Error):
    """An error from the engine."""


class DataError(DatabaseError):
    """A bad value: a cast that does not fit, division by zero."""


class OperationalError(DatabaseError):
    """The statement could not complete: cancelled, out of memory, a source
    or server that could not be reached."""


class IntegrityError(DatabaseError):
    """A constraint was violated (a NULL in a NOT NULL column)."""


class InternalError(DatabaseError):
    """An internal engine error."""


class ProgrammingError(DatabaseError):
    """A bad statement: a syntax error, a missing table or column, a type
    mismatch, the wrong number of parameters."""


class NotSupportedError(DatabaseError):
    """The engine or this client does not support what was asked."""


def _class_for_sqlstate(sqlstate: str | None) -> type:
    """The exception class for an error with this SQLSTATE."""
    if not sqlstate:
        return DatabaseError
    if sqlstate == "0A000":
        return NotSupportedError
    klass = sqlstate[:2]
    if klass == "22":
        return DataError
    if klass == "23":
        return IntegrityError
    if klass in ("42", "3D", "3F"):
        return ProgrammingError
    if klass in ("08", "25", "40", "53", "54", "57", "58", "F0"):
        return OperationalError
    if klass == "XX":
        return InternalError
    return DatabaseError


# `/api/v2` error codes (docs/guide/http-api.md) by exception class. Every
# code in the OpenAPI document has an entry (tests/test_openapi.py).
_REMOTE_CODES = {
    "syntax_error": ProgrammingError,
    "catalog_not_found": ProgrammingError,
    "schema_not_found": ProgrammingError,
    "table_not_found": ProgrammingError,
    "column_not_found": ProgrammingError,
    "function_not_found": ProgrammingError,
    "type_mismatch": ProgrammingError,
    "forbidden": ProgrammingError,
    "invalid_argument": ProgrammingError,
    "not_found": ProgrammingError,
    "not_supported": NotSupportedError,
    "query_failed": DatabaseError,
    "exceeded_memory": OperationalError,
    "exceeded_time": OperationalError,
    "exceeded_scan_budget": OperationalError,
    "cancelled": OperationalError,
    "overloaded": OperationalError,
    "conflict": OperationalError,
    "unauthenticated": OperationalError,
    "manage_requires_auth": OperationalError,
    "auth_disabled": OperationalError,
    "audit_unavailable": OperationalError,
    "auth_provider_unavailable": OperationalError,
    "internal": InternalError,
}


def _from_remote(error: dict) -> Error:
    """The exception for an ``/api/v2`` error object
    (``{"code", "message", "hint"}``)."""
    code = error.get("code")
    klass = _REMOTE_CODES.get(code or "", DatabaseError)
    message = error.get("message") or code or "the server reported an error"
    exc = klass(message)
    exc.code = code
    exc.hint = error.get("hint")
    return exc


__all__ = [
    "DataError",
    "DatabaseError",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Warning",
]
