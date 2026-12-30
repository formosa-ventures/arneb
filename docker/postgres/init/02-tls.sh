# TLS for the fixture: a CA and a server certificate for 127.0.0.1 and
# `postgres` (not for `localhost`, which the connector's tests use as a name
# that does not match). The entrypoint sources this file and restarts the
# server afterwards. The tests read the CA from $PGDATA/ca.crt over SQL.
(
    set -e
    cd "$PGDATA"
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=arneb fixture CA" \
        -addext "keyUsage=critical,keyCertSign" -keyout ca.key -out ca.crt
    openssl req -newkey rsa:2048 -nodes -subj "/CN=postgres" -keyout server.key -out server.csr
    printf 'subjectAltName=DNS:postgres,IP:127.0.0.1\n' > server.ext
    openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 3650 \
        -extfile server.ext -out server.crt
    chmod 600 ca.key server.key
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "ALTER SYSTEM SET ssl = on"
)
