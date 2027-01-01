#!/usr/bin/env bash
#
# Seed the TPC-H dimension tables into Oracle via Trino CTAS, for the
# mixed (federated) layout with Oracle in place of PostgreSQL: dimensions
# in Oracle, facts (orders, lineitem) in Hive. See
# benchmarks/tpch/queries-mixed-oracle.
#
# Uses the same column definitions as the Hive seed (docker/tpch-seed/
# tables.sh), so both stores hold identical values. The tables go to the
# schema `<hive schema>_mixed`, a user the fixture creates.
#
# Environment:
#   TPCH_SF       - Scale factor (default: sf1). Must match the Hive seed.
#   TPCH_DECIMAL  - 1 = DECIMAL(15,2) money columns (tpch_decimal_mixed),
#                   matching TPCH_DECIMAL=1 on the Hive seed (default: 0)
#   TRINO_SERVER  - Trino server address (default: trino:8080)
#
# Usage:
#   docker compose up -d oracle trino
#   docker compose run --rm oracle-tpch-seed
#   TPCH_SF=sf10 docker compose run --rm oracle-tpch-seed

set -euo pipefail

SF="${TPCH_SF:-sf1}"
SERVER="${TRINO_SERVER:-trino:8080}"
if [[ "${TPCH_DECIMAL:-0}" == "1" ]]; then
    SCHEMA=tpch_decimal
else
    SCHEMA=tpch
fi
ORA_SCHEMA="${SCHEMA}_mixed"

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
    trino --server "${SERVER}" --session oracle.non_transactional_insert=true \
        --execute "$1"
}

# Runs a statement in Oracle itself (DDL Trino has no syntax for).
oracle_execute() {
    run_sql "CALL oracle.system.execute(query => '$1')"
}

echo "=== Oracle TPC-H dimension seed (${SF} → oracle.${ORA_SCHEMA}) ==="

echo "[1/2] Creating tables via CTAS from tpch.${SF}..."
for table in "${TABLES[@]}"; do
    echo "  ${table}..."
    run_sql "DROP TABLE IF EXISTS oracle.${ORA_SCHEMA}.${table}"
    run_sql "CREATE TABLE oracle.${ORA_SCHEMA}.${table} AS $(select_for_table "${table}")"
done

# Primary keys and row counts give the connector its key-range splits.
echo "[2/2] Adding primary keys and gathering statistics..."
for table in "${TABLES[@]}"; do
    read -ra key <<< "$(primary_key "${table}")"
    columns=$(IFS=,; echo "${key[*]}")
    oracle_execute "ALTER TABLE ${ORA_SCHEMA}.${table} ADD PRIMARY KEY (${columns})"
    oracle_execute "BEGIN DBMS_STATS.GATHER_TABLE_STATS(''${ORA_SCHEMA}'', ''${table}''); END;"
done

echo ""
echo "=== Seed complete: oracle.${ORA_SCHEMA} ==="
for table in "${TABLES[@]}"; do
    count=$(trino --server "${SERVER}" --execute "SELECT COUNT(*) FROM oracle.${ORA_SCHEMA}.${table}" 2>/dev/null | tr -d '"')
    echo "  ${table}: ${count} rows"
done
