# Replaces the certificates the server generated, which name no host, with a
# CA and a server certificate for 127.0.0.1 and `mysql` (not for `localhost`,
# which the connector's tests use as a name that does not match). The
# entrypoint sources this file and restarts the server afterwards. The tests
# read the CA from arneb_test.tls_ca.
(
    set -e
    cd /var/lib/mysql
    openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=arneb fixture CA" \
        -addext "keyUsage=critical,keyCertSign" -keyout ca-key.pem -out ca.pem
    openssl req -newkey rsa:2048 -nodes -subj "/CN=mysql" -keyout server-key.pem -out server.csr
    printf 'subjectAltName=DNS:mysql,IP:127.0.0.1\n' > server.ext
    openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 3650 \
        -extfile server.ext -out server-cert.pem
    chmod 600 ca-key.pem server-key.pem
    docker_process_sql <<SQL
CREATE TABLE arneb_test.tls_ca (pem TEXT NOT NULL);
INSERT INTO arneb_test.tls_ca VALUES ('$(cat ca.pem)');
SQL
)
