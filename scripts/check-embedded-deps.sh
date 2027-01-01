#!/usr/bin/env bash
# The embedding crate (`arneb`) must stay lean: its default build, the
# `blocking` feature, and the Python package's extension (python/, its own
# workspace) link no wire protocol, HTTP server, MCP, Hive Metastore client,
# PostgreSQL, MySQL, ClickHouse, SQL Server, Oracle, Kafka, MongoDB or Elasticsearch
# connector. Fails naming any that appear.
set -euo pipefail
cd "$(dirname "$0")/.."

forbidden='^(pgwire|axum|rmcp|tonic|arrow-flight|volo|volo-thrift|pilota|hive-metastore-thrift|tokio-postgres|postgres-protocol|deadpool-postgres|arneb-protocol|arneb-server|arneb-rpc|arneb-hive|arneb-iceberg|arneb-delta|arneb-hudi|delta_kernel|arneb-postgresql|arneb-mysql|arneb-clickhouse|arneb-sqlserver|tiberius|arneb-oracle|oracledb|arneb-kafka|kafka-protocol|arneb-mongodb|arneb-elasticsearch|mongodb|deadpool|mysql_async|mysql_common|arneb-rdbms|arneb-state) '

status=0
# name | cargo tree arguments
builds=(
    "arneb (default features)|-p arneb"
    "arneb --features blocking|-p arneb --features blocking"
    "arneb-python (the Python extension)|--manifest-path python/Cargo.toml"
)
for build in "${builds[@]}"; do
    name=${build%%|*}
    args=${build#*|}
    # cargo tree runs on its own so its failure (a renamed package, no
    # index) fails the check instead of reading as "nothing forbidden".
    # shellcheck disable=SC2086
    if ! tree=$(cargo tree $args -e normal --prefix none); then
        echo "cargo tree failed for $name" >&2
        exit 2
    fi
    if [ -z "$tree" ]; then
        echo "cargo tree printed nothing for $name" >&2
        exit 2
    fi
    found=$(printf '%s\n' "$tree" | sed 's/ (\*)$//' | sort -u | grep -E "$forbidden" || true)
    if [ -n "$found" ]; then
        echo "$name links crates the embedded build must not:"
        echo "$found" | sed 's/^/  /'
        status=1
    else
        echo "$name: no server, wire-protocol or remote-connector crates"
    fi
done
exit $status
