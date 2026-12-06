"""The remote client: the same ``sql`` / cursor API against an Arneb server
over its HTTP API (``/api/v2``: submit, poll, fetch pages, cancel).

A thin client on the standard library (``urllib``): it adds no
dependency and no TLS stack of its own to the wheel. The rows the server
returns (Trino-encoded JSON) are read into Arrow by the native extension,
so a remote result is the same :class:`arneb.Result` as an embedded one.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
import warnings
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import exceptions
from ._arneb import Result, __version__, bind_parameters, result_from_trino_json
from ._dbapi import BaseConnection

_TERMINAL = {"finished", "failed", "cancelled"}


class RemoteConnection(BaseConnection):
    """A connection to an Arneb server, from :func:`arneb.remote`. Each
    statement is submitted, waited for and fetched whole; the server's
    ``max_rows`` and byte limits apply (``Result.truncated`` says when
    rows were dropped)."""

    def __init__(
        self,
        url: str,
        token: Optional[str] = None,
        *,
        user: Optional[str] = None,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
        max_rows: Optional[int] = 10000,
        wait_ms: int = 1000,
        timeout: float = 60.0,
    ) -> None:
        base = url.rstrip("/")
        if not base.endswith("/api/v2"):
            base += "/api/v2"
        self.url = base
        self.catalog = catalog
        self.schema = schema
        self.max_rows = max_rows
        self._token = token
        self._user = user
        self._wait_ms = wait_ms
        self._timeout = timeout
        self._closed = False

    # -- HTTP ---------------------------------------------------------------

    def _request(self, method: str, path: str, body: Optional[dict] = None) -> Dict[str, Any]:
        if self._closed:
            raise exceptions.InterfaceError("the connection is closed")
        headers = {
            "Accept": "application/json",
            "User-Agent": f"arneb-python/{__version__}",
        }
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        if self._user:
            headers["X-Arneb-User"] = self._user
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self.url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                payload = response.read()
        except urllib.error.HTTPError as e:
            raise _http_error(e) from None
        except urllib.error.URLError as e:
            raise exceptions.OperationalError(f"cannot reach {self.url}: {e.reason}") from e
        except OSError as e:  # a timeout or a reset connection
            raise exceptions.OperationalError(f"cannot reach {self.url}: {e}") from e
        if not payload:
            return {}
        try:
            return json.loads(payload)
        except ValueError as e:
            raise exceptions.InterfaceError(f"the server sent malformed JSON: {e}") from e

    def _release(self, statement_id: str) -> None:
        """Cancels a running statement or releases a finished one's rows."""
        try:
            self._request("DELETE", f"/statements/{_quote(statement_id)}")
        except exceptions.Error:
            pass

    # -- statements -----------------------------------------------------------

    def sql(self, query: str, params: Optional[Sequence[Any]] = None) -> Result:
        """Runs one statement on the server and returns its whole result.
        ``params`` is bound into the SQL as typed literals before it is
        sent. Ctrl-C cancels the statement on the server."""
        if params is not None:
            query = bind_parameters(query, params)
        body: Dict[str, Any] = {"sql": query}
        if self.catalog is not None:
            body["catalog"] = self.catalog
        if self.schema is not None:
            body["schema"] = self.schema
        if self.max_rows is not None:
            body["max_rows"] = self.max_rows
        status = self._request("POST", f"/statements?wait_ms={self._wait_ms}", body)
        statement_id = status.get("id")
        if not statement_id:
            raise exceptions.InterfaceError("the server did not return a statement id")
        try:
            while status.get("state") not in _TERMINAL:
                status = self._request(
                    "GET", f"/statements/{_quote(statement_id)}?wait_ms={self._wait_ms}"
                )
            if status["state"] != "finished":
                error = status.get("error") or {
                    "code": "cancelled" if status["state"] == "cancelled" else "query_failed",
                    "message": f"the statement {status['state']}",
                }
                raise exceptions._from_remote(error)
            rows, cursor = _page(status.get("first_page"))
            while cursor is not None:
                page = self._request(
                    "GET", f"/statements/{_quote(statement_id)}/results?cursor={cursor}"
                )
                more, cursor = _page(page)
                rows.extend(more)
        finally:
            # Cancels it when interrupted (Ctrl-C) or failing, and releases
            # the rows the server keeps for it otherwise.
            self._release(statement_id)
        columns: List[Tuple[str, str]] = [
            (c["name"], c["type"]) for c in (status.get("columns") or [])
        ]
        truncated = bool(status.get("truncated"))
        if truncated:
            warnings.warn(
                f"the server kept {len(rows)} rows of the result "
                f"(truncated by {status.get('truncated_by')}); "
                f"{status.get('truncated_hint') or 'add a LIMIT or an aggregate, or raise max_rows'}",
                stacklevel=2,
            )
        return result_from_trino_json(columns, json.dumps(rows), truncated)

    def register(self, name: str, data: Any) -> None:
        raise exceptions.NotSupportedError(
            "a remote connection cannot register local data; use arneb.connect()"
        )

    def register_parquet(self, name: str, path: str) -> None:
        self.register(name, path)

    def register_csv(self, name: str, path: str) -> None:
        self.register(name, path)

    def close(self) -> None:
        """Closes the connection (no request is made)."""
        self._closed = True

    @property
    def closed(self) -> bool:
        return self._closed

    def __repr__(self) -> str:
        return f"<arneb.RemoteConnection {self.url}{' closed' if self._closed else ''}>"


def _quote(segment: str) -> str:
    return urllib.parse.quote(segment, safe="")


def _page(page: Optional[dict]) -> Tuple[List[Any], Optional[int]]:
    if not page:
        return [], None
    return list(page.get("rows") or []), page.get("next_cursor")


def _http_error(e: urllib.error.HTTPError) -> exceptions.Error:
    try:
        body = json.loads(e.read() or b"{}")
    except ValueError:
        body = {}
    error = body.get("error") if isinstance(body, dict) else None
    if not isinstance(error, dict):
        error = {"code": None, "message": f"HTTP {e.code}: {e.reason}"}
    exc = exceptions._from_remote(error)
    if exc.code is None and e.code in (401, 403):
        exc = exceptions.OperationalError(f"HTTP {e.code}: {e.reason}")
    return exc
