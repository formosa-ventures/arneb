## Why

Item E5 of the v0.3.x milestone (`docs/superpowers/specs/2026-12-01-v0.3-milestone-design.md`, issue #370, target 0.3.2). Scenario 3 of the milestone is Python code: `pip install arneb`, then `arneb.connect().sql("…").to_arrow()`, `.df()` and `.pl()` in-process, and the same calls against a remote cluster. E2 gave Rust the embedded engine (`arneb` crate); Python, where most analysts and agent frameworks live, still has to run a server and speak pgwire or Trino to it.

## What Changes

- **A Python package `arneb`** in `python/`: a pyo3 extension (`arneb._arneb`, abi3, CPython ≥ 3.11) built with maturin over the `arneb` embedding crate, plus pure-Python modules for the DB-API, the exceptions and the remote client. No engine logic in the package.
- **Embedded API.** `arneb.connect(memory_limit=None, file_roots=None, read_only=False)`; `conn.sql(query, params=None)` returns a `Result` with `fetchone` / `fetchmany` / `fetchall`, `columns`, `types`, `description`, `to_arrow()` (zero-copy, Arrow PyCapsule interface), `df()`, `pl()` and `__arrow_c_stream__`. `conn.register(name, obj)` takes a pyarrow Table or RecordBatchReader, a pandas or polars DataFrame, or any `__arrow_c_stream__` object; `register_parquet` / `register_csv` pass through.
- **DB-API 2.0.** `cursor()`, `execute` / `executemany`, `fetch*`, `description`, `rowcount`, `arraysize`, `close`, the module globals (`apilevel = "2.0"`, `threadsafety = 2`, `paramstyle = "qmark"`), the type objects and constructors, and the PEP 249 exception hierarchy, chosen from the engine's SQLSTATE.
- **GIL and Ctrl-C.** Every statement runs on the engine's runtime with the GIL released; a pending signal (Ctrl-C) aborts the statement and raises `KeyboardInterrupt`. `conn.interrupt()` stops every statement on the connection.
- **Remote client.** `arneb.remote(url, token=..., user=, catalog=, schema=, max_rows=)` runs statements over `/api/v2` (submit, long-poll, fetch pages, cancel / release) and returns the same `Result` type, the rows read into Arrow by the extension.
- **Engine-side additions.** `ArnebError::sqlstate()` in `arneb-common` (the pgwire mapping, moved so every client shares one), `arneb::QueryError::sqlstate()`, and `arneb::Value::Decimal` (a `DECIMAL` literal parameter).
- **CI.** Lint and build the abi3 wheel once, test it on every supported Python (3.11 to 3.15) (embedded and, against the release server binary, remote with token auth). A manual-only workflow builds release wheels for macOS arm64/x86_64 and Linux x86_64/aarch64 plus the sdist, and uploads them without publishing.
- **Docs.** `docs/guide/python.md` (sidebar: Without a Server), the package README, README "Try it", the roadmap ("in review").

## Capabilities

### New Capabilities

- `python-package`: the `arneb` Python package — embedded connection, results and Arrow interop, registration, DB-API 2.0, errors, GIL/cancellation, and the remote client.

### Modified Capabilities

## Impact

- New `python/` (its own cargo workspace, excluded from the root one): `Cargo.toml`, `pyproject.toml`, `src/*.rs`, `arneb/*.py`, `arneb/_arneb.pyi`, `tests/`.
- `crates/common/src/error.rs` (`sqlstate`), `crates/protocol/src/error.rs` (uses it; codes unchanged), `crates/arneb` (`QueryError::sqlstate`, `Value::Decimal`).
- `scripts/check-embedded-deps.sh` also checks the extension's dependency tree.
- `.github/workflows/ci.yml` (python jobs), `.github/workflows/python-wheels.yml` (manual), `.github/workflows/release.yml` and `release-please-config.json` (version and lock of `python/`).
- Not in this change: publishing to PyPI (needs a trusted publisher set up by the maintainers), A5's OpenAPI-typed client.
