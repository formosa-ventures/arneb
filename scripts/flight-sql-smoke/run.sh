#!/usr/bin/env bash
# Run the ignored ADBC and JDBC tests against the loopback Flight SQL service.
set -euo pipefail

cd "$(dirname "$0")/../.."

# Cargo succeeds when a filter matches no tests. Require both drivers.
drivers=(flight_sql::python_adbc flight_sql::java_jdbc)
tests=(cargo test --locked -p arneb-protocol --test protocol -- --ignored --exact "${drivers[@]}")
listed=$("${tests[@]}" --list)
for driver in "${drivers[@]}"; do
    if ! grep -Fxq "$driver: test" <<< "$listed"; then
        echo "Missing ignored test $driver" >&2
        exit 1
    fi
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if [[ -z ${ARNEB_FLIGHT_SQL_TEST_PYTHON:-} ]]; then
    python3 -m pip install --target "$work/python" \
        -r crates/protocol/tests/protocol/flight_sql/requirements.txt
    export PYTHONPATH="$work/python${PYTHONPATH:+:$PYTHONPATH}"
fi

version=18.3.0
jar=flight-sql-jdbc-driver-$version.jar
sha256=3f418b46c880e263558c5de669bdbede2c5d4375527ced116fb29f795b03704c
if [[ -z ${ARNEB_FLIGHT_SQL_TEST_JDBC_JAR:-} ]]; then
    export ARNEB_FLIGHT_SQL_TEST_JDBC_JAR="$work/$jar"
    curl -fsSL --retry 3 -o "$ARNEB_FLIGHT_SQL_TEST_JDBC_JAR" \
        "https://repo.maven.apache.org/maven2/org/apache/arrow/flight-sql-jdbc-driver/$version/$jar"
fi
printf '%s  %s\n' "$sha256" "$ARNEB_FLIGHT_SQL_TEST_JDBC_JAR" | sha256sum -c -

"${tests[@]}" --nocapture
