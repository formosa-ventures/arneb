#!/usr/bin/env bash
#
# Seed the TPC-H dimension tables into MySQL via Trino CTAS, for the mixed
# (federated) layout with MySQL in place of PostgreSQL: dimensions in MySQL,
# facts (orders, lineitem) in Hive. See benchmarks/tpch/queries-mixed-mysql.
#
# Uses the same column definitions as the Hive seed (docker/tpch-seed/
# tables.sh), so both stores hold identical values. The MySQL database is
# `<hive schema>_mixed` (the mysql fixture already owns `tpch`). It is
# created with the utf8mb4_0900_bin collation, so text columns compare
# bytes exactly and Arneb can push string predicates down (with MySQL's
# default case-insensitive collation they would stay in Arneb).
#
# Environment:
#   TPCH_SF       - Scale factor (default: sf1). Must match the Hive seed.
#   TPCH_DECIMAL  - 1 = DECIMAL(15,2) money columns (tpch_decimal_mixed),
#                   matching TPCH_DECIMAL=1 on the Hive seed (default: 0)
#   TRINO_SERVER  - Trino server address (default: trino:8080)
#
# Usage:
#   docker compose up -d mysql trino
#   docker compose run --rm mysql-tpch-seed
#   TPCH_SF=sf10 docker compose run --rm mysql-tpch-seed

set -euo pipefail

SF="${TPCH_SF:-sf1}"
SERVER="${TRINO_SERVER:-trino:8080}"
if [[ "${TPCH_DECIMAL:-0}" == "1" ]]; then
    SCHEMA=tpch_decimal
else
    SCHEMA=tpch
fi
MYSQL_SCHEMA="${SCHEMA}_mixed"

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
        partsupp) echo "ps_partkey, ps_suppkey" ;;
    esac
}

run_sql() {
    # Skip the staging-table copy Trino's JDBC writer does by default: the
    # seed drops and recreates every table anyway.
    trino --server "${SERVER}" --session mysql.non_transactional_insert=true \
        --execute "$1"
}

# Runs a statement in MySQL itself (DDL Trino has no syntax for).
mysql_execute() {
    run_sql "CALL mysql.system.execute(query => '$1')"
}

echo "=== MySQL TPC-H dimension seed (${SF} → mysql.${MYSQL_SCHEMA}) ==="

echo "[1/3] Recreating database ${MYSQL_SCHEMA}..."
mysql_execute "DROP DATABASE IF EXISTS ${MYSQL_SCHEMA}"
mysql_execute "CREATE DATABASE ${MYSQL_SCHEMA} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"

echo "[2/3] Creating tables via CTAS from tpch.${SF}..."
for table in "${TABLES[@]}"; do
    echo "  ${table}..."
    run_sql "CREATE TABLE mysql.${MYSQL_SCHEMA}.${table} AS $(select_for_table "${table}")"
done

# Primary keys give the connector its key-range splits. Adding one rebuilds
# the table, which also refreshes InnoDB's statistics, so
# information_schema.TABLES.TABLE_ROWS (the connector's row estimate)
# reflects the load. (ANALYZE TABLE returns a result set, which Trino's
# system.execute refuses.)
echo "[3/3] Adding primary keys..."
for table in "${TABLES[@]}"; do
    mysql_execute "ALTER TABLE ${MYSQL_SCHEMA}.${table} ADD PRIMARY KEY ($(primary_key "${table}"))"
done

echo ""
echo "=== Seed complete: mysql.${MYSQL_SCHEMA} ==="
for table in "${TABLES[@]}"; do
    count=$(trino --server "${SERVER}" --execute "SELECT COUNT(*) FROM mysql.${MYSQL_SCHEMA}.${table}" 2>/dev/null | tr -d '"')
    echo "  ${table}: ${count} rows"
done
