#!/bin/bash
# A single-node Kafka for the `kafka` connector and its live tests:
#
#   9092  plaintext, for other containers (kafka:9092)
#   9094  plaintext, for the host
#   9095  SASL without TLS, for the host
#   9096  SASL with TLS, for the host
#
# The SASL user is `arneb` with password `arneb` (PLAIN, SCRAM-SHA-256 and
# SCRAM-SHA-512). The server certificate names 127.0.0.1 and `kafka`, not
# `localhost`, which the tests use as a name that does not match; they read
# its CA from the topic `tls-ca`. DEV ONLY. Nothing is kept: a new container
# starts empty.
set -euo pipefail

bin=/opt/kafka/bin
dir=/tmp/arneb
rm -rf "$dir" && mkdir -p "$dir" && cd "$dir"

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=arneb fixture CA" \
    -addext "keyUsage=critical,keyCertSign" -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=kafka" -keyout server-key.pem -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:kafka,IP:127.0.0.1\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 3650 \
    -extfile server.ext -out server-cert.pem 2>/dev/null
cat server-key.pem server-cert.pem > server.pem

jaas=org.apache.kafka.common.security
cat > server.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://:9092,CONTROLLER://localhost:9093,HOST://:9094,SASL://:9095,TLS://:9096
advertised.listeners=INTERNAL://kafka:9092,HOST://127.0.0.1:${HOST_PORT:-9094},SASL://127.0.0.1:${SASL_PORT:-9095},TLS://127.0.0.1:${TLS_PORT:-9096}
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,SASL:SASL_PLAINTEXT,TLS:SASL_SSL
inter.broker.listener.name=INTERNAL
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512
$(for listener in sasl tls; do
    echo "listener.name.$listener.plain.sasl.jaas.config=$jaas.plain.PlainLoginModule required user_arneb=\"arneb\";"
    for scram in scram-sha-256 scram-sha-512; do
        echo "listener.name.$listener.$scram.sasl.jaas.config=$jaas.scram.ScramLoginModule required;"
    done
done)
listener.name.tls.ssl.keystore.type=PEM
listener.name.tls.ssl.keystore.location=$dir/server.pem
log.dirs=$dir/logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
share.coordinator.state.topic.replication.factor=1
share.coordinator.state.topic.min.isr=1
group.initial.rebalance.delay.ms=0
# On, as many clusters have it: the connector must not create a topic by
# looking for it.
auto.create.topics.enable=true
# Compaction soon after a segment closes, for the compacted topic.
log.cleaner.backoff.ms=500
log.cleaner.min.cleanable.ratio=0.01
# The tests write messages with old times.
log.retention.ms=-1
EOF

"$bin/kafka-storage.sh" format -t "$("$bin/kafka-storage.sh" random-uuid)" -c server.properties \
    --add-scram 'SCRAM-SHA-256=[name=arneb,password=arneb]' \
    --add-scram 'SCRAM-SHA-512=[name=arneb,password=arneb]'

# The CA goes into the topic once the server answers; the health check waits
# for it.
(
    until "$bin/kafka-topics.sh" --bootstrap-server localhost:9092 --create --topic tls-ca \
        --partitions 1 --if-not-exists >/dev/null 2>&1; do sleep 1; done
    # One message with the whole file, its line ends written as `~`.
    tr '\n' '~' < ca.pem | "$bin/kafka-console-producer.sh" --bootstrap-server localhost:9092 \
        --topic tls-ca
    touch "$dir/ready"
) &

exec "$bin/kafka-server-start.sh" server.properties
