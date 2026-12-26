## 1. Engine-side additions

- [x] 1.1 `ArnebError::sqlstate()` / `DataErrorKind::sqlstate()` in `arneb-common`; pgwire uses it (codes unchanged)
- [x] 1.2 `arneb::QueryError::sqlstate()` and `arneb::Value::Decimal`, with tests in `crates/arneb/tests/connection.rs`

## 2. Extension (`python/src`)

- [x] 2.1 maturin + pyo3 0.30 (`abi3-py311`) project in `python/`, excluded from the root workspace; `scripts/check-embedded-deps.sh` covers it
- [x] 2.2 `NativeConnection`: open options, `sql` with parameters, `register_arrow` / `register_parquet` / `register_csv`, `tables`, `interrupt`, `close`
- [x] 2.3 Statements on a shared runtime with the GIL released; Ctrl-C aborts the statement and raises `KeyboardInterrupt`
- [x] 2.4 `Result`: `columns`, `types`, `description`, `fetch*`, iteration, `__arrow_c_stream__`, `to_arrow`, `arrow_reader`, `df`, `pl`
- [x] 2.5 Arrow C stream import with type normalization for registration
- [x] 2.6 `?` → `$N` rewriting and Python → `Value` binding; `bind_parameters` for the remote client
- [x] 2.7 Trino JSON rows → Arrow (`result_from_trino_json`)

## 3. Python package (`python/arneb`)

- [x] 3.1 `connect`, `Connection` (`register` for pyarrow / pandas / polars / `__arrow_c_stream__`)
- [x] 3.2 DB-API 2.0: `Cursor`, module globals, type objects and constructors, exception hierarchy from SQLSTATE
- [x] 3.3 `remote` / `RemoteConnection` over `/api/v2` (submit, poll, pages, cancel / release, truncation warning, error codes)
- [x] 3.4 Type stubs (`_arneb.pyi`, `py.typed`) and the package README

## 4. Tests

- [x] 4.1 pytest: embedded queries, parameters, value types (ints, decimals, dates, timestamps, time zones, NULLs, strings, arrays, empty results), Arrow / pandas / polars round-trips, zero-copy, registration, files, options
- [x] 4.2 pytest: DB-API basics, error classes and SQLSTATEs, GIL released, Ctrl-C and `interrupt`, threads sharing a connection
- [x] 4.3 pytest: remote against `arneb serve` with password auth and an API token (same cells as embedded, parameters, DataFrames, cursor, errors, truncation)
- [x] 4.4 Local runs on CPython 3.11 and 3.13

## 5. CI and docs

- [x] 5.1 `ci.yml`: lint + abi3 wheel; tests on Python 3.11 to 3.15 with remote tests against the release binary
- [x] 5.2 `python-wheels.yml` (manual): macOS arm64 / x86_64, Linux x86_64 / aarch64 wheels and the sdist as artifacts, no publishing
- [x] 5.3 release-please bumps `python/Cargo.toml`; the release workflow syncs `python/Cargo.lock`
- [x] 5.4 `docs/guide/python.md` + sidebar, README "Try it", roadmap ("in review")
- [x] 5.5 `ci.yml` `python-lint`: `ruff check` / `ruff format --check` (pinned ruff; `[tool.ruff]` in `python/pyproject.toml`, `target-version = "py311"`)
- [x] 5.6 `macos.yml` `python-test` (daily): own maturin wheel, embedded tests on 3.11 and 3.15
- [x] 5.7 `ci.yml` `python-test-lowest`: `uv pip install --resolution lowest-direct` of the `test` extra on 3.11 (floors pyarrow 15, pandas 1.5, polars 1.0, pytest 7 hold)
- [x] 5.8 `ci.yml` `python-test-prerelease`: the next CPython pre-release (3.16), allowed to fail

## 6. Follow-ups (not in this change)

- [ ] 6.1 PyPI: a maintainer creates the `arneb` project's trusted publisher on PyPI (workflow `release.yml`, environment `pypi`) and sets the repository variable `PYPI_PUBLISH` to `true`; the release workflow already builds the wheels and the sdist, attaches them to the GitHub release and holds the publishing job. The first release after that reserves the name
- [x] 6.2 Run the test matrix on every supported CPython, 3.11 to 3.15 (CI)
- [ ] 6.3 A streaming `Result` over `Connection::sql_stream` for results larger than memory
- [ ] 6.4 Replace the remote client's HTTP layer with the A5 OpenAPI client when it exists
