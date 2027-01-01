#!/usr/bin/env bash
#
# Run a connector's live tests: starts the server they need from
# docker-compose.yml, waits until it is ready, runs the tests against it and
# removes it again, with its data.
#
# Plain `cargo test` needs none of this: it skips these tests.
#
# Usage:
#   ./scripts/test-connector.sh mysql                 # all tests of the crate
#   ./scripts/test-connector.sh mysql --keep          # leave the server up for the next run
#   ./scripts/test-connector.sh mysql -- --test live  # the rest goes to cargo test
#
# The server is in a Compose project of its own (arneb-test-<name>), so the data
# of `docker compose up` is not touched. If that stack already runs the service,
# its server is used and left alone.

set -euo pipefail

NAMES="postgresql mysql mariadb clickhouse sqlserver oracle mongodb kafka"

usage() {
    echo "Usage: $0 <name> [--keep] [-- <cargo test arguments>]"
    echo "Names: $NAMES"
    exit "$1"
}

name=""
keep=false
while [[ $# -gt 0 ]]; do
    case "$1" in
        --keep) keep=true ;;
        -h | --help) usage 0 ;;
        --) shift; break ;;
        -*) echo "unknown option '$1'" >&2; usage 2 >&2 ;;
        *) [[ -z "$name" ]] || usage 2 >&2; name="$1" ;;
    esac
    shift
done
[[ -n "$name" ]] || usage 2 >&2

# The addresses are those of the `test` jobs in .github/workflows/ci.yml.
tests=()
case "$name" in
    postgresql)
        services=(postgres); package=arneb-postgresql
        export ARNEB_TEST_POSTGRES_URL="postgresql://arneb:arneb@127.0.0.1:${POSTGRES_HOST_PORT:-5433}/arneb" ;;
    mysql)
        services=(mysql); package=arneb-mysql
        export ARNEB_TEST_MYSQL_URL="mysql://arneb:arneb@127.0.0.1:${MYSQL_HOST_PORT:-3307}" ;;
    mariadb)
        services=(mariadb); package=arneb-mysql; tests=(--test compat)
        export ARNEB_TEST_MARIADB_URL="mysql://arneb:arneb@127.0.0.1:${MARIADB_HOST_PORT:-3308}" ;;
    clickhouse)
        services=(clickhouse); package=arneb-clickhouse
        export ARNEB_TEST_CLICKHOUSE_URL="http://127.0.0.1:${CLICKHOUSE_HOST_PORT:-8124}" ;;
    sqlserver)
        services=(sqlserver); package=arneb-sqlserver
        export ARNEB_TEST_SQLSERVER_URL="sqlserver://arneb:arneb@127.0.0.1:${SQLSERVER_HOST_PORT:-1434}/arneb" ;;
    oracle)
        services=(oracle); package=arneb-oracle
        export ARNEB_TEST_ORACLE_URL="oracle://arneb:arneb@127.0.0.1:${ORACLE_HOST_PORT:-1522}/FREEPDB1" ;;
    mongodb)
        services=(mongodb); package=arneb-mongodb
        export ARNEB_TEST_MONGODB_URL="mongodb://127.0.0.1:${MONGODB_HOST_PORT:-27018}" ;;
    kafka)
        services=(kafka schema-registry); package=arneb-kafka
        export ARNEB_TEST_KAFKA_URL="kafka://127.0.0.1:${KAFKA_HOST_PORT:-9094}"
        export ARNEB_TEST_SCHEMA_REGISTRY_URL="http://127.0.0.1:${SCHEMA_REGISTRY_HOST_PORT:-8085}" ;;
    *) echo "unknown connector '$name'" >&2; usage 2 >&2 ;;
esac
[[ $# -gt 0 ]] && tests=("$@")

cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"

running=$(docker compose ps --services --status running)
missing=()
for service in "${services[@]}"; do
    grep -qx "$service" <<<"$running" || missing+=("$service")
done

if [[ ${#missing[@]} -eq 0 ]]; then
    echo "==> using the running ${services[*]} of the arneb stack"
elif [[ ${#missing[@]} -lt ${#services[@]} ]]; then
    echo "the arneb stack runs only a part of: ${services[*]}" >&2
    echo "start the rest (docker compose up -d --wait ${services[*]}) or stop them" >&2
    exit 1
else
    compose=(docker compose -p "arneb-test-$name")
    if ! $keep; then
        # Also when the server does not start or the run is interrupted.
        trap '"${compose[@]}" --profile "*" down -v --timeout 5' EXIT
    fi
    echo "==> starting ${services[*]}"
    "${compose[@]}" up -d --wait "${services[@]}"
fi

echo "==> cargo test -p $package ${tests[*]-}"
cargo test -p "$package" ${tests[@]+"${tests[@]}"}

if $keep; then
    echo "==> still running; to remove it: docker compose -p arneb-test-$name --profile '*' down -v"
fi
