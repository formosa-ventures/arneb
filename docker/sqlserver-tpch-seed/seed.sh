#!/usr/bin/env bash
#
# Seed the TPC-H dimension tables into SQL Server via Trino CTAS, for the
# mixed (federated) layout with SQL Server in place of PostgreSQL: dimensions
# in SQL Server, facts (orders, lineitem) in Hive. See
# benchmarks/tpch/queries-mixed-sqlserver.
#
# Uses the same column definitions as the Hive seed (docker/tpch-seed/
# tables.sh), so both stores hold identical values. The tables go to the
# schema `<hive schema>_mixed` of the database `arneb` (the fixture already
# owns `tpch`).
#
# Environment:
#   TPCH_SF       - Scale factor (default: sf1). Must match the Hive seed.
#   TPCH_DECIMAL  - 1 = DECIMAL(15,2) money columns (tpch_decimal_mixed),
#                   matching TPCH_DECIMAL=1 on the Hive seed (default: 0)
#   TRINO_SERVER  - Trino server address (default: trino:8080)
#
# Usage:
#   docker compose up -d sqlserver trino
#   docker compose run --rm sqlserver-tpch-seed
#   TPCH_SF=sf10 docker compose run --rm sqlserver-tpch-seed

set -euo pipefail

SF="${TPCH_SF:-sf1}"
SERVER="${TRINO_SERVER:-trino:8080}"
if [[ "${TPCH_DECIMAL:-0}" == "1" ]]; then
    SCHEMA=tpch_decimal
else
    SCHEMA=tpch
fi
MS_SCHEMA="${SCHEMA}_mixed"

# shellcheck source=../tpch-seed/tables.sh
source /tables/tables.sh

TABLES=(region nation supplier customer part partsupp)

primary_key() {
    case "$1" in
        region) echo "r_regionkey" ;;
        nation) echo "n_nationkey" ;;
        supplier) echo "s_suppkey" ;;
        customer) echo "c_custkey" ;;
        part) echo "p_partkey" ;;
        partsupp) echo "ps_partkey ps_suppkey" ;;
    esac
}

run_sql() {
    # Skip the staging-table copy Trino's JDBC writer does by default: the
    # seed drops and recreates every table anyway.
    trino --server "${SERVER}" --session sqlserver.non_transactional_insert=true \
        --execute "$1"
}

# Runs a statement in SQL Server itself (DDL Trino has no syntax for).
sqlserver_execute() {
    run_sql "CALL sqlserver.system.execute(query => '$1')"
}

echo "=== SQL Server TPC-H dimension seed (${SF} → sqlserver.${MS_SCHEMA}) ==="

echo "[1/3] Creating schema ${MS_SCHEMA}..."
run_sql "CREATE SCHEMA IF NOT EXISTS sqlserver.${MS_SCHEMA}"

echo "[2/3] Creating tables via CTAS from tpch.${SF}..."
for table in "${TABLES[@]}"; do
    echo "  ${table}..."
    run_sql "DROP TABLE IF EXISTS sqlserver.${MS_SCHEMA}.${table}"
    run_sql "CREATE TABLE sqlserver.${MS_SCHEMA}.${table} AS $(select_for_table "${table}")"
done

# Primary keys give the connector its key-range splits.
echo "[3/3] Adding primary keys..."
for table in "${TABLES[@]}"; do
    read -ra key <<< "$(primary_key "${table}")"
    for column in "${key[@]}"; do
        sqlserver_execute "ALTER TABLE ${MS_SCHEMA}.${table} ALTER COLUMN ${column} bigint NOT NULL"
    done
    columns=$(IFS=,; echo "${key[*]}")
    sqlserver_execute "ALTER TABLE ${MS_SCHEMA}.${table} ADD PRIMARY KEY (${columns})"
done

echo ""
echo "=== Seed complete: sqlserver.${MS_SCHEMA} ==="
for table in "${TABLES[@]}"; do
    count=$(trino --server "${SERVER}" --execute "SELECT COUNT(*) FROM sqlserver.${MS_SCHEMA}.${table}" 2>/dev/null | tr -d '"')
    echo "  ${table}: ${count} rows"
done
