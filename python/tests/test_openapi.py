"""The remote client against the OpenAPI document of ``/api/v2``, without a
server: a scripted server whose answers are themselves validated against the
document, so the client is held to what the document promises.

``test_remote.py`` runs the same checks against a real server.
"""

from __future__ import annotations

import json
import urllib.parse

import pytest
from openapi_contract import CheckedOpener, Spec, watch

import arneb
from arneb import _remote, exceptions

SPEC = Spec()
STATUS = "/api/v2/statements/{id}"


def _status(state, **fields):
    status = {
        "id": "s1",
        "state": state,
        "queue_position": None,
        "elapsed_ms": 3,
        "update_type": None,
        "columns": None,
        "total_rows": None,
        "truncated": False,
        "truncated_by": None,
        "truncated_hint": None,
        "truncated_summary": None,
        "max_rows": 100,
        "first_page": None,
        "error": None,
    }
    status.update(fields)
    return status


def _finished(rows, next_cursor=None, **fields):
    return _status(
        "finished",
        columns=[{"name": "id", "type": "bigint"}, {"name": "city", "type": "varchar"}],
        total_rows=3,
        first_page={"rows": rows, "next_cursor": next_cursor, "truncated_cells": 0},
        **fields,
    )


class Script:
    """Answers each `(method, path template)` from a queue of
    `(status, body)`; records the request bodies and queries."""

    def __init__(self, answers):
        self.answers = {key: list(queue) for key, queue in answers.items()}
        self.requests = []

    def send(self, method, url, headers, data):
        template, _ = SPEC.operation(method, url)
        query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        self.requests.append((method, template, query, json.loads(data) if data else None))
        status, body = self.answers[(method, template)].pop(0)
        return status, b"" if body is None else json.dumps(body).encode()


@pytest.fixture
def scripted(monkeypatch):
    def connect(answers, **kwargs):
        script = Script(answers)
        conn = arneb.remote("http://127.0.0.1:1", token="arneb_test", **kwargs)
        opener = CheckedOpener(SPEC, script.send)
        opener.install(monkeypatch, conn)
        return conn, opener, script

    return connect


def test_submit_poll_pages_and_release(scripted):
    conn, opener, script = scripted(
        {
            ("POST", "/api/v2/statements"): [(201, _status("running"))],
            ("GET", STATUS): [(200, _finished([[1, "Taipei"]], next_cursor=1))],
            ("GET", STATUS + "/results"): [
                (
                    200,
                    {"rows": [[2, "Tainan"], [3, None]], "next_cursor": None, "truncated_cells": 0},
                )
            ],
            ("DELETE", STATUS): [(200, _finished([]) | {"first_page": None})],
        },
        catalog="memory",
        schema="default",
        max_rows=100,
    )
    result = conn.sql("SELECT id, city FROM cities WHERE id > ?", [0])
    assert result.fetchall() == [(1, "Taipei"), (2, "Tainan"), (3, None)]
    assert result.columns == ["id", "city"]
    assert [(m, t, s) for m, t, s in opener.calls] == [
        ("POST", "/api/v2/statements", 201),
        ("GET", STATUS, 200),
        ("GET", STATUS + "/results", 200),
        ("DELETE", STATUS, 200),
    ]
    submit = script.requests[0]
    assert submit[3] == {
        "sql": "SELECT id, city FROM cities WHERE id > 0",
        "catalog": "memory",
        "schema": "default",
        "max_rows": 100,
    }
    assert script.requests[2][2] == {"cursor": "1"}


def test_a_failed_statement(scripted):
    error = {"code": "table_not_found", "message": "no table x", "hint": "SHOW TABLES"}
    conn, opener, _ = scripted(
        {
            ("POST", "/api/v2/statements"): [(201, _status("failed", error=error))],
            ("DELETE", STATUS): [(200, _status("failed", error=error))],
        }
    )
    with pytest.raises(arneb.ProgrammingError) as info:
        conn.sql("SELECT * FROM x")
    assert (info.value.code, info.value.hint) == ("table_not_found", "SHOW TABLES")
    assert [c[0] for c in opener.calls] == ["POST", "DELETE"]


@pytest.mark.parametrize(
    ("status", "code", "klass"),
    [
        (400, "syntax_error", arneb.ProgrammingError),
        (401, "unauthenticated", arneb.OperationalError),
        (503, "overloaded", arneb.OperationalError),
    ],
)
def test_an_error_envelope(scripted, status, code, klass):
    envelope = {"error": {"code": code, "message": "no", "hint": None}}
    conn, _, _ = scripted({("POST", "/api/v2/statements"): [(status, envelope)]})
    with pytest.raises(klass) as info:
        conn.sql("SELEC 1")
    assert info.value.code == code


def test_truncation_fields(scripted):
    truncated = _finished(
        [[1, "Taipei"]],
        truncated=True,
        truncated_by="max_rows",
        truncated_hint="add a LIMIT",
    )
    conn, _, _ = scripted(
        {
            ("POST", "/api/v2/statements"): [(201, truncated)],
            ("DELETE", STATUS): [(200, truncated | {"first_page": None})],
        }
    )
    with pytest.warns(UserWarning, match="add a LIMIT"):
        assert conn.sql("SELECT id, city FROM cities").truncated


def test_states_the_client_waits_on_are_documented():
    states = set(SPEC.schema("StatementState")["enum"])
    assert states >= _remote._TERMINAL
    assert states - _remote._TERMINAL == {"queued", "running"}


def test_every_documented_error_code_has_a_class():
    documented = set(SPEC.schema("ErrorCode")["enum"])
    documented |= set(SPEC.schema("StatementError")["properties"]["code"]["enum"])
    mapped = set(exceptions._REMOTE_CODES)
    assert mapped - documented == set(), "codes the document no longer lists"
    assert documented - mapped == set(), "codes with no exception class in _REMOTE_CODES"


def test_the_checks_catch_drift():
    status = SPEC.schema("StatementStatus")
    assert SPEC.validate(status, _status("running")) == []
    assert SPEC.validate(status, {k: v for k, v in _status("running").items() if k != "id"})
    assert SPEC.validate(status, _status("running") | {"extra": 1})
    assert SPEC.validate(status, _status("sleeping"))
    watched = watch(SPEC, status, _status("running"))
    assert watched.get("state") == "running"
    with pytest.raises(AssertionError, match="does not list"):
        watched.get("progress")
    with pytest.raises(AssertionError, match="undocumented query parameter"):
        SPEC.check_request("GET", "http://h/api/v2/statements/s1?wait=1", None)
    with pytest.raises(AssertionError, match="is not integer"):
        SPEC.check_request("GET", "http://h/api/v2/statements/s1?wait_ms=soon", None)
    with pytest.raises(AssertionError, match="missing sql"):
        SPEC.check_request("POST", "http://h/api/v2/statements", {"query": "SELECT 1"})
    with pytest.raises(AssertionError, match="matches no documented path"):
        SPEC.check_request("GET", "http://h/api/v2/statement/s1", None)
