#!/usr/bin/env bash
#
# Seed the TPC-H dimension tables into ClickHouse via Trino, for the mixed
# (federated) layout with ClickHouse in place of PostgreSQL: dimensions in
# ClickHouse, facts (orders, lineitem) in Hive. See
# benchmarks/tpch/queries-mixed-clickhouse.
#
# Uses the same select lists as the Hive seed (docker/tpch-seed/tables.sh), so
# both stores hold identical values. The ClickHouse database is
# `<hive schema>_mixed` (the clickhouse fixture already owns `tpch`). The
# tables are created in ClickHouse itself: a table Trino creates has only
# Nullable columns, which a MergeTree cannot be ordered by.
#
# Environment:
#   TPCH_SF       - Scale factor (default: sf1). Must match the Hive seed.
#   TPCH_DECIMAL  - 1 = DECIMAL(15,2) money columns (tpch_decimal_mixed),
#                   matching TPCH_DECIMAL=1 on the Hive seed (default: 0)
#   TRINO_SERVER  - Trino server address (default: trino:8080)
#
# Usage:
#   docker compose up -d clickhouse trino
#   docker compose run --rm clickhouse-tpch-seed
#   TPCH_SF=sf10 docker compose run --rm clickhouse-tpch-seed

set -euo pipefail

SF="${TPCH_SF:-sf1}"
SERVER="${TRINO_SERVER:-trino:8080}"
if [[ "${TPCH_DECIMAL:-0}" == "1" ]]; then
    SCHEMA=tpch_decimal
    NUM="Decimal(15, 2)"
else
    SCHEMA=tpch
    NUM="Float64"
fi
CH_SCHEMA="${SCHEMA}_mixed"

# shellcheck source=../tpch-seed/tables.sh
source /tables/tables.sh

TABLES=(region nation supplier customer part partsupp)

columns() {
    case "$1" in
        region) echo "r_regionkey Int64, r_name String, r_comment String" ;;
        nation) echo "n_nationkey Int64, n_name String, n_regionkey Int64, n_comment String" ;;
        supplier) echo "s_suppkey Int64, s_name String, s_address String, s_nationkey Int64, s_phone String, s_acctbal ${NUM}, s_comment String" ;;
        customer) echo "c_custkey Int64, c_name String, c_address String, c_nationkey Int64, c_phone String, c_acctbal ${NUM}, c_mktsegment LowCardinality(String), c_comment String" ;;
        part) echo "p_partkey Int64, p_name String, p_mfgr LowCardinality(String), p_brand LowCardinality(String), p_type LowCardinality(String), p_size Int32, p_container LowCardinality(String), p_retailprice ${NUM}, p_comment String" ;;
        partsupp) echo "ps_partkey Int64, ps_suppkey Int64, ps_availqty Int32, ps_supplycost ${NUM}, ps_comment String" ;;
    esac
}

order_by() {
    case "$1" in
        region) echo "r_regionkey" ;;
        nation) echo "n_nationkey" ;;
        supplier) echo "s_suppkey" ;;
        customer) echo "c_custkey" ;;
        part) echo "p_partkey" ;;
        partsupp) echo "(ps_partkey, ps_suppkey)" ;;
    esac
}

run_sql() {
    trino --server "${SERVER}" --execute "$1"
}

# Runs a statement in ClickHouse itself (DDL Trino has no syntax for).
clickhouse_execute() {
    run_sql "CALL clickhouse.system.execute(query => '$1')"
}

echo "=== ClickHouse TPC-H dimension seed (${SF} → clickhouse.${CH_SCHEMA}) ==="

echo "[1/2] Recreating database ${CH_SCHEMA}..."
clickhouse_execute "DROP DATABASE IF EXISTS ${CH_SCHEMA} SYNC"
clickhouse_execute "CREATE DATABASE ${CH_SCHEMA}"

echo "[2/2] Creating and filling tables from tpch.${SF}..."
for table in "${TABLES[@]}"; do
    echo "  ${table}..."
    clickhouse_execute "CREATE TABLE ${CH_SCHEMA}.${table} ($(columns "${table}")) ENGINE = MergeTree ORDER BY $(order_by "${table}")"
    run_sql "INSERT INTO clickhouse.${CH_SCHEMA}.${table} $(select_for_table "${table}")"
done

echo ""
echo "=== Seed complete: clickhouse.${CH_SCHEMA} ==="
for table in "${TABLES[@]}"; do
    count=$(run_sql "SELECT COUNT(*) FROM clickhouse.${CH_SCHEMA}.${table}" 2>/dev/null | tr -d '"')
    echo "  ${table}: ${count} rows"
done
