#!/usr/bin/env bash
#
# The SQL Server image has no init directory. This entrypoint starts the
# server with a certificate of its own, loads init/*.sql into an empty data
# volume, and creates the database `arneb_ready` last, which the health check
# waits for.

set -euo pipefail

DATA=/var/opt/mssql
sql() {
    /opt/mssql-tools18/bin/sqlcmd -C -b -f 65001 -l 5 -S 127.0.0.1 -U sa -P "$MSSQL_SA_PASSWORD" "$@"
}

# A CA, and a server certificate for 127.0.0.1 and `sqlserver` (not for
# `localhost`, which the connector's tests use as a name that does not
# match). The tests read the CA from arneb_test.tls_ca.
if [[ ! -f $DATA/tls/server.pem ]]; then
    mkdir -p $DATA/tls
    cd $DATA/tls
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=arneb fixture CA" \
        -addext "keyUsage=critical,keyCertSign" -keyout ca.key -out ca.pem
    openssl req -newkey rsa:2048 -nodes -subj "/CN=sqlserver" -keyout server.key -out server.csr
    printf 'subjectAltName=DNS:sqlserver,IP:127.0.0.1\n' > server.ext
    openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 3650 \
        -extfile server.ext -out server.pem
    chmod 600 ca.key server.key
    printf '[network]\ntlscert = %s\ntlskey = %s\n' $DATA/tls/server.pem $DATA/tls/server.key \
        > $DATA/mssql.conf
fi

/opt/mssql/bin/sqlservr &
server=$!
trap 'kill -TERM $server' TERM INT

until sql -Q "SELECT 1" > /dev/null 2>&1; do
    kill -0 $server
    sleep 1
done

if [[ $(sql -h -1 -W -Q "SET NOCOUNT ON; SELECT COUNT(*) FROM sys.databases WHERE name = 'arneb_ready'") == 0 ]]; then
    # A container stopped halfway through left a part of the fixture.
    sql -Q "DROP DATABASE IF EXISTS arneb"
    for file in /init/*.sql; do
        echo "loading $file"
        sql -i "$file"
    done
    sql -d arneb -Q "CREATE TABLE arneb_test.tls_ca (pem varchar(8000) NOT NULL);
        INSERT INTO arneb_test.tls_ca VALUES ('$(cat $DATA/tls/ca.pem)')"
    sql -Q "CREATE DATABASE arneb_ready"
fi
echo "arneb fixture ready"

# `wait` returns early when a signal arrives; the second one waits for the
# server to finish shutting down.
wait $server || wait $server
