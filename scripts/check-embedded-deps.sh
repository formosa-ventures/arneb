#!/usr/bin/env bash
# The embedding crate (`arneb`) must stay lean: its default build, and the
# `blocking` feature, link no wire protocol, HTTP server, MCP, Hive
# Metastore client or PostgreSQL driver. Fails naming any that appear.
set -euo pipefail
cd "$(dirname "$0")/.."

forbidden='^(pgwire|axum|rmcp|tonic|arrow-flight|volo|volo-thrift|pilota|hive-metastore-thrift|tokio-postgres|postgres-protocol|deadpool-postgres|arneb-protocol|arneb-server|arneb-rpc|arneb-hive|arneb-iceberg|arneb-postgresql|arneb-rdbms|arneb-state) '

status=0
for features in "" "--features blocking"; do
    # shellcheck disable=SC2086
    found=$(cargo tree -p arneb -e normal --prefix none $features 2>/dev/null \
        | sed 's/ (\*)$//' | sort -u | grep -E "$forbidden" || true)
    if [ -n "$found" ]; then
        echo "arneb ${features:-(default features)} links crates the embedded build must not:"
        echo "$found" | sed 's/^/  /'
        status=1
    else
        echo "arneb ${features:-(default features)}: no server, wire-protocol or remote-connector crates"
    fi
done
exit $status
