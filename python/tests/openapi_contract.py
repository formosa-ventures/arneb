"""The remote client's HTTP traffic against the OpenAPI document of
``/api/v2`` (``docs/public/openapi.json``, which the server's own tests keep
in step with its routes and responses).

:class:`CheckedOpener` stands in for the client's urllib opener: every
request must be a documented operation (method, path, query parameters and
their types, request body), and every response is validated against the
schema documented for its status. The decoded JSON the client reads is
wrapped (:func:`watch`) so that reading a field the document does not list
fails, wherever in the client it happens.
"""

from __future__ import annotations

import io
import json
import re
import types
import urllib.error
import urllib.parse
from pathlib import Path
from typing import Any, Self

REPO = Path(__file__).resolve().parents[2]
SPEC_PATH = REPO / "docs" / "public" / "openapi.json"

# The JSON Schema keywords the validator understands, plus annotations. A
# schema with any other keyword fails, so no constraint is skipped silently
# (the server's validator works the same way).
_KEYWORDS = {
    "$ref",
    "type",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "enum",
    "anyOf",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minProperties",
    "maxProperties",
    "propertyNames",
    "pattern",
    "description",
    "default",
    "title",
}


def load_spec() -> dict[str, Any]:
    return json.loads(SPEC_PATH.read_text())


class Spec:
    def __init__(self, doc: dict[str, Any] | None = None) -> None:
        self.doc = doc if doc is not None else load_spec()

    # -- schemas ----------------------------------------------------------------

    def resolve(self, node: dict[str, Any]) -> dict[str, Any]:
        while "$ref" in node:
            ref = node["$ref"]
            assert ref.startswith("#/"), f"non-local $ref {ref}"
            target: Any = self.doc
            for part in ref[2:].split("/"):
                target = target[part]
            node = target
        return node

    def schema(self, name: str) -> dict[str, Any]:
        return self.doc["components"]["schemas"][name]

    def validate(self, schema: dict[str, Any], value: Any, at: str = "$") -> list[str]:
        """The ways ``value`` breaks ``schema`` (empty when it fits)."""
        unknown = set(schema) - _KEYWORDS
        assert not unknown, f"{at}: the validator does not understand {sorted(unknown)}"
        if "$ref" in schema:
            return self.validate(self.resolve(schema), value, at)
        errors: list[str] = []
        if "anyOf" in schema and all(
            self.validate(option, value, at) for option in schema["anyOf"]
        ):
            errors.append(f"{at}: {_short(value)} matches no anyOf option")
        if "type" in schema:
            allowed = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
            if not any(_has_type(t, value) for t in allowed):
                return [f"{at}: {_short(value)} is not {'/'.join(allowed)}"]
        if "enum" in schema and value not in schema["enum"]:
            errors.append(f"{at}: {_short(value)} is not one of {schema['enum']}")
        if _has_type("number", value):
            if "minimum" in schema and value < schema["minimum"]:
                errors.append(f"{at}: {value} < {schema['minimum']}")
            if "maximum" in schema and value > schema["maximum"]:
                errors.append(f"{at}: {value} > {schema['maximum']}")
        if isinstance(value, str):
            if "minLength" in schema and len(value) < schema["minLength"]:
                errors.append(f"{at}: shorter than {schema['minLength']}")
            if "maxLength" in schema and len(value) > schema["maxLength"]:
                errors.append(f"{at}: longer than {schema['maxLength']}")
            if "pattern" in schema and not re.search(schema["pattern"], value):
                errors.append(f"{at}: {value!r} does not match {schema['pattern']}")
        if isinstance(value, list) and "items" in schema:
            for i, item in enumerate(value):
                errors += self.validate(schema["items"], item, f"{at}[{i}]")
        if isinstance(value, dict):
            properties = schema.get("properties", {})
            for name in schema.get("required", []):
                if name not in value:
                    errors.append(f"{at}: missing {name}")
            if "minProperties" in schema and len(value) < schema["minProperties"]:
                errors.append(f"{at}: fewer than {schema['minProperties']} properties")
            if "maxProperties" in schema and len(value) > schema["maxProperties"]:
                errors.append(f"{at}: more than {schema['maxProperties']} properties")
            extra = schema.get("additionalProperties", True)
            for name, item in value.items():
                if "propertyNames" in schema:
                    errors += self.validate(schema["propertyNames"], name, f"{at} key {name!r}")
                if name in properties:
                    errors += self.validate(properties[name], item, f"{at}.{name}")
                elif extra is False:
                    errors.append(f"{at}: undocumented field {name}")
                elif isinstance(extra, dict):
                    errors += self.validate(extra, item, f"{at}.{name}")
        return errors

    # -- operations -------------------------------------------------------------

    def operation(self, method: str, url: str) -> tuple[str, dict[str, Any]]:
        """The documented ``(path template, operation)`` a request is for."""
        path = urllib.parse.urlsplit(url).path
        segments = path.split("/")
        for template, item in self.doc["paths"].items():
            parts = template.split("/")
            if len(parts) != len(segments):
                continue
            if all(
                p == s or (p.startswith("{") and p.endswith("}") and s)
                for p, s in zip(parts, segments, strict=True)
            ):
                op = item.get(method.lower())
                assert op is not None, f"{method} {template} is not documented"
                return template, op
        raise AssertionError(f"{method} {path} matches no documented path")

    def parameters(self, op: dict[str, Any], where: str) -> dict[str, dict[str, Any]]:
        params = (self.resolve(p) for p in op.get("parameters", []))
        return {p["name"]: p for p in params if p["in"] == where}

    def check_request(self, method: str, url: str, body: Any) -> dict[str, Any]:
        """Asserts that a request is a documented operation, sent as the
        document says; returns the operation."""
        template, op = self.operation(method, url)
        at = f"{method} {template}"
        documented = self.parameters(op, "query")
        query = urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query, keep_blank_values=True)
        names = [name for name, _ in query]
        assert len(names) == len(set(names)), f"{at}: a repeated query parameter in {names}"
        for name, text in query:
            assert name in documented, f"{at}: undocumented query parameter {name}"
            schema = self.resolve(documented[name]["schema"])
            value = _query_value(schema, text)
            assert value is not None, f"{at}: {name}={text!r} is not {schema.get('type')}"
            errors = self.validate(schema, value, f"{at} ?{name}")
            assert not errors, errors
        for name, p in documented.items():
            assert not p.get("required") or name in names, f"{at}: missing ?{name}"
        request_body = op.get("requestBody")
        if request_body is None:
            assert body is None, f"{at} takes no request body"
        else:
            assert body is not None or not request_body.get("required"), f"{at}: no body"
            schema = request_body["content"]["application/json"]["schema"]
            errors = self.validate(schema, body, f"{at} body")
            assert not errors, errors
        return op

    def response_schema(self, op: dict[str, Any], status: int) -> dict[str, Any] | None:
        """The schema documented for a response status (``None``: no body)."""
        responses = op["responses"]
        response = responses.get(str(status)) or responses.get(f"{status // 100}XX")
        assert response is not None, f"{op['operationId']}: status {status} is not documented"
        content = self.resolve(response).get("content")
        return None if content is None else content["application/json"]["schema"]

    def check_response(self, op: dict[str, Any], status: int, payload: bytes) -> Any:
        schema = self.response_schema(op, status)
        if schema is None:
            assert not payload, f"{op['operationId']}: a body on a documented empty {status}"
            return None
        value = json.loads(payload)
        errors = self.validate(schema, value, f"{op['operationId']} {status}")
        assert not errors, errors
        return schema


def _has_type(t: str, value: Any) -> bool:
    if t == "null":
        return value is None
    if t == "boolean":
        return isinstance(value, bool)
    if t == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if t == "number":
        return isinstance(value, int | float) and not isinstance(value, bool)
    if t == "string":
        return isinstance(value, str)
    if t == "array":
        return isinstance(value, list)
    if t == "object":
        return isinstance(value, dict)
    raise AssertionError(f"unknown type {t}")


def _query_value(schema: dict[str, Any], text: str) -> Any:
    """A query parameter's text as the type its schema documents, or None."""
    kind = schema.get("type")
    if kind == "integer":
        return int(text) if re.fullmatch(r"-?[0-9]+", text) else None
    if kind == "boolean":
        return {"true": True, "false": False}.get(text)
    if kind == "string":
        return text
    raise AssertionError(f"no query parameters of type {kind}")


def _short(value: Any) -> str:
    text = json.dumps(value)
    return text if len(text) < 80 else text[:77] + "..."


# -- reads of the decoded JSON ----------------------------------------------------


class WatchedDict(dict):
    """A decoded JSON object whose reads must be documented fields."""

    def __init__(self, spec: Spec, schema: dict[str, Any], value: dict, at: str) -> None:
        super().__init__(value)
        self._spec, self._schema, self._at = spec, schema, at

    def _child(self, key: Any) -> dict[str, Any]:
        options = _object_schemas(self._spec, self._schema)
        for schema in options:
            if key in schema.get("properties", {}):
                return schema["properties"][key]
            extra = schema.get("additionalProperties", True)
            if isinstance(extra, dict):
                return extra
        raise AssertionError(f"the client reads {self._at}.{key}, which the document does not list")

    def __getitem__(self, key: Any) -> Any:
        child = self._child(key)
        return watch(self._spec, child, super().__getitem__(key), f"{self._at}.{key}")

    def get(self, key: Any, default: Any = None) -> Any:
        child = self._child(key)
        if key not in self:
            return default
        return watch(self._spec, child, super().__getitem__(key), f"{self._at}.{key}")

    def __contains__(self, key: object) -> bool:
        self._child(key)
        return super().__contains__(key)


class WatchedList(list):
    def __init__(self, spec: Spec, schema: dict[str, Any], value: list, at: str) -> None:
        super().__init__(value)
        self._spec, self._items, self._at = spec, _items_schema(spec, schema), at

    def __getitem__(self, index: Any) -> Any:
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self)))]
        value = super().__getitem__(index)
        return watch(self._spec, self._items, value, f"{self._at}[{index}]")

    def __iter__(self):
        for i, value in enumerate(super().__iter__()):
            yield watch(self._spec, self._items, value, f"{self._at}[{i}]")


def _branches(spec: Spec, schema: dict[str, Any]) -> list[dict[str, Any]]:
    schema = spec.resolve(schema)
    if "anyOf" in schema:
        return [b for option in schema["anyOf"] for b in _branches(spec, option)]
    return [schema]


def _object_schemas(spec: Spec, schema: dict[str, Any]) -> list[dict[str, Any]]:
    found = []
    for b in _branches(spec, schema):
        kinds = b.get("type")
        kinds = kinds if isinstance(kinds, list) else [kinds]
        if "object" in kinds or "properties" in b:
            found.append(b)
    return found or [{}]


def _items_schema(spec: Spec, schema: dict[str, Any]) -> dict[str, Any]:
    for b in _branches(spec, schema):
        if "items" in b:
            return b["items"]
    return {}


def watch(spec: Spec, schema: dict[str, Any], value: Any, at: str = "$") -> Any:
    if isinstance(value, dict) and not isinstance(value, WatchedDict):
        return WatchedDict(spec, schema, value, at)
    if isinstance(value, list) and not isinstance(value, WatchedList):
        return WatchedList(spec, schema, value, at)
    return value


# -- the opener --------------------------------------------------------------------


class _Response:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        pass


class CheckedOpener:
    """Checks each request against the document, sends it through
    ``send(method, url, headers, body) -> (status, payload)``, and checks
    the response. Records ``(method, path template, status)`` in ``calls``.

    Install with :meth:`install`, which also makes the client's JSON decoding
    return watched values."""

    def __init__(self, spec: Spec, send) -> None:
        self.spec = spec
        self.send = send
        self.calls: list[tuple[str, str, int]] = []
        self._schema: dict[str, Any] = {}

    def open(self, request, timeout=None):
        method = request.get_method()
        url = request.full_url
        body = json.loads(request.data) if request.data is not None else None
        if body is not None:
            assert request.get_header("Content-type") == "application/json"
        op = self.spec.check_request(method, url, body)
        headers = dict(request.header_items())
        status, payload = self.send(method, url, headers, request.data)
        template, _ = self.spec.operation(method, url)
        self.calls.append((method, template, status))
        self._schema = self.spec.check_response(op, status, payload) or {}
        if status >= 400:
            raise urllib.error.HTTPError(url, status, "error", {}, io.BytesIO(payload))
        return _Response(payload)

    def loads(self, payload: bytes | str) -> Any:
        return watch(self.spec, self._schema, json.loads(payload))

    def install(self, monkeypatch, connection) -> None:
        import arneb._remote

        connection._opener = self
        shim = types.SimpleNamespace(loads=self.loads, dumps=json.dumps)
        monkeypatch.setattr(arneb._remote, "json", shim)
