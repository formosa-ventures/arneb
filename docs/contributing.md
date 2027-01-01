# Contributing

Thank you for your interest in contributing to Arneb!

## Prerequisites

- **Rust** — version 1.85.0 or later ([install via rustup](https://rustup.rs/))
- **Node.js** — version 24 or later (for the Web UI)
- **pnpm** — version 10 or later (`npm install -g pnpm`)
- **Docker** — for running the Hive Metastore demo (optional)

## Building

```bash
# Debug build
cargo build

# Release build
cargo build --release
```

The Web UI (in `web/`) must be built before the Rust binary if you need embedded frontend assets:

```bash
cd web && pnpm install && pnpm build
```

## Running Tests

```bash
# Run all tests
cargo test

# Run tests with stdout output
cargo test -- --nocapture

# Run a specific test
cargo test test_name
```

### Connector tests

The connectors for databases and Kafka have tests against a real server. A plain
`cargo test` skips them, so it needs no Docker. After a change to a connector, run
its tests with:

```bash
./scripts/test-connector.sh mysql
```

This starts the server in Docker, waits until it is ready, runs the tests and
removes the server with its data. The names are `postgresql`, `mysql`, `mariadb`,
`clickhouse`, `sqlserver`, `oracle`, `mongodb` and `kafka`.

```bash
# Leave the server up, so the next run starts at once
./scripts/test-connector.sh mysql --keep

# Arguments after -- go to cargo test
./scripts/test-connector.sh mysql -- --test live
```

To try queries by hand, start a server on its own with `docker compose up -d mysql`
and stop it with `docker compose rm -sf mysql`. The page of each connector has the
address and the catalog configuration.

When you add a connector, give its server in `docker-compose.yml` a profile, so
that `docker compose up -d` does not start it, and add it to this script and to
the `test` job in `.github/workflows/ci.yml`.

## Linting and Formatting

```bash
# Check formatting
cargo fmt -- --check

# Auto-format
cargo fmt

# Lint with clippy (warnings as errors)
cargo clippy -- -D warnings
```

## Running the TPC-H Benchmark

```bash
cd benchmarks/tpch
cargo run --release -- --engine arneb --port 5432
```

Make sure an Arneb instance is running with the TPC-H data loaded before running the benchmark.

## Running the Hive Demo

```bash
# Start RustFS + HMS + Trino
docker compose up -d

# Seed TPC-H data
docker compose run --rm tpch-seed

# Start Arneb with Hive catalog
cargo run --bin arneb -- serve --config benchmarks/tpch/tpch-hive.toml

# Query
psql -h 127.0.0.1 -p 5432 -c "SELECT COUNT(*) FROM datalake.tpch.nation;"

# Tear down
docker compose down
```

## Pull Request Workflow

1. Fork the repository and create a feature branch
2. Make your changes
3. Ensure `cargo fmt -- --check` and `cargo clippy -- -D warnings` pass
4. Run `cargo test` and verify all tests pass
5. Submit a pull request against `main`

PRs are squash-merged, so the PR title becomes the commit message. Write it as a [Conventional Commit](https://www.conventionalcommits.org/) (`feat: …`, `fix(planner): …`), because the release changelog is generated from it.

## Releases

Releases are managed by [release-please](https://github.com/googleapis/release-please). Every push to `main` updates an open release PR (`chore(main): release X.Y.Z`) with the next version, the `CHANGELOG.md` entries and the synced `Cargo.lock`. Merging that PR tags `vX.Y.Z` and publishes the GitHub Release. The same run then publishes the multi-arch image (`.github/workflows/image.yml`) and the Helm chart (`.github/workflows/chart.yml`) to GHCR, and attaches the CLI archives for macOS and Linux on x86_64 and arm64, their checksums, `install.sh`, the Homebrew formula `arneb.rb` and the `.deb` and `.rpm` packages to the release (`.github/workflows/cli.yml`; run it by hand with a tag to publish an existing release), and the Python wheels (`.github/workflows/python-wheels.yml`). Once the chart is out, the run installs it on a fresh cluster (`.github/workflows/chart-install.yml`).

- **CI on the release PR** waits for a maintainer to approve the workflow runs, and needs it again after every push to `main`. Approve them after the last merge.

- **Homebrew tap:** `brew install formosa-ventures/tap/arneb` reads the tap repository `formosa-ventures/homebrew-tap`, which copies `arneb.rb` from the latest release by itself. The `HOMEBREW_TAP_TOKEN` Actions secret is only needed to push the formula from the release run instead (a fine-grained token with Contents read and write on the tap; set the `HOMEBREW_TAP` Actions variable to use another repository).
- **macOS tests** run once a day on `main` (`.github/workflows/macos.yml`), not on pull requests. Check that the last run passed before merging the release PR, or start one with `gh workflow run macos.yml`.

- **Versioning:** before 1.0, every release is a patch bump (`always-bump-patch`), including `feat` and breaking changes.
- **Changelog:** only `feat`, `fix`, `perf` and `revert` commits are listed; `docs`, `refactor`, `test`, `build`, `ci`, `chore` and `style` are hidden.
- **Minor (or any specific) version:** bump it deliberately by merging a commit whose body has a `Release-As` footer:

  ```bash
  git commit --allow-empty -m "chore: release 0.2.0" -m "Release-As: 0.2.0"
  ```

  For a squash-merged PR, put `Release-As: 0.2.0` on its own line at the end of the squash commit message. release-please then retitles the release PR to that version.

## Code Conventions

- Use `thiserror` for library error types, `anyhow` only in the server binary
- Use `Arc<dyn Trait>` for polymorphic plan nodes and operators
- All public APIs get doc comments; internal functions don't need them
- Tests live in `#[cfg(test)] mod tests` within source files (unit) or the `tests/` directory (integration)
- Use `tracing` for logging, not `log`
- Quoted identifiers: use `Ident.value`, not `to_string()`

## Updating Documentation

When changing user-facing behavior (SQL syntax, configuration options, connector features), please update the relevant documentation in the `docs/` directory alongside your code changes.
