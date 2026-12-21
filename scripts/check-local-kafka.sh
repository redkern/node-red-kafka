#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
fixture=$(mktemp -d "${TMPDIR:-/tmp}/redkern-kafka-release.XXXXXX")
broker="redkern-kafka-release-$$"
broker_created=0

cleanup() {
  result=$?
  trap - 0
  if [ "$broker_created" -eq 1 ]; then
    if ! docker stop --time 5 "$broker" >/dev/null; then
      echo "Could not stop local Kafka container $broker" >&2
      result=1
    fi
  fi
  rm -f "$fixture/password" "$fixture/key.pem" "$fixture/cert.pem" "$fixture/broker.p12" \
    "$fixture/jaas.conf" "$fixture/openssl.log" || result=1
  rmdir "$fixture" || result=1
  exit "$result"
}
trap cleanup 0
trap 'exit 1' 1 2 15

umask 077
openssl rand -hex 24 > "$fixture/password"
if ! openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=localhost' \
  -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
  -keyout "$fixture/key.pem" -out "$fixture/cert.pem" >"$fixture/openssl.log" 2>&1; then
  cat "$fixture/openssl.log" >&2
  exit 1
fi
openssl pkcs12 -export -in "$fixture/cert.pem" -inkey "$fixture/key.pem" \
  -out "$fixture/broker.p12" -name broker -passout "file:$fixture/password"
printf '%s\n' 'KafkaServer { org.apache.kafka.common.security.scram.ScramLoginModule required; };' > "$fixture/jaas.conf"
chmod 755 "$fixture"
chmod 644 "$fixture/cert.pem" "$fixture/broker.p12" "$fixture/jaas.conf"
password=$(cat "$fixture/password")
port=$(node -e "const s = require('node:net').createServer(); s.listen(0, '127.0.0.1', () => { process.stdout.write(String(s.address().port)); s.close(); });")

docker run -d --rm --name "$broker" -p "127.0.0.1:$port:9092" -v "$fixture:/fixtures:ro" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
  -e KAFKA_LISTENERS=INTERNAL://:9094,SECURE://:9092,CONTROLLER://:9093 \
  -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:9094,SECURE://127.0.0.1:$port" \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,SECURE:SASL_SSL,CONTROLLER:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
  -e KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512 \
  -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_KEYSTORE_LOCATION=/fixtures/broker.p12 \
  -e "KAFKA_SSL_KEYSTORE_PASSWORD=$password" -e "KAFKA_SSL_KEY_PASSWORD=$password" \
  -e KAFKA_OPTS=-Djava.security.auth.login.config=/fixtures/jaas.conf \
  -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
  -e 'KAFKA_SUPER_USERS=User:ANONYMOUS' \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_HEAP_OPTS='-Xms128m -Xmx384m' apache/kafka:4.0.0 >/dev/null
broker_created=1

ready=0
for attempt in $(seq 1 60); do
  if node -e "const s = require('node:net').connect(Number(process.argv[1]), '127.0.0.1'); s.on('connect', () => { s.destroy(); process.exit(0); }); s.on('error', () => process.exit(1)); s.setTimeout(1000, () => process.exit(1));" "$port" \
    && docker logs "$broker" 2>&1 | grep -q 'Kafka Server started'; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" -ne 1 ]; then
  docker logs --tail 60 "$broker" >&2
  echo 'Local Kafka secure listener did not start' >&2
  exit 1
fi

docker exec "$broker" /opt/kafka/bin/kafka-configs.sh --bootstrap-server 127.0.0.1:9094 --alter \
  --add-config "SCRAM-SHA-512=[password=$password]" --entity-type users --entity-name local-stage >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9094 --create \
  --topic redkern-local-it --partitions 4 --replication-factor 1 >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9094 --create \
  --topic redkern-local-lz4 --partitions 1 --replication-factor 1 --config compression.type=lz4 >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server 127.0.0.1:9094 --add \
  --allow-principal User:local-stage --operation Read --operation Write --operation Describe \
  --operation DescribeConfigs --topic redkern-local-it --topic redkern-local-lz4 >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server 127.0.0.1:9094 --add \
  --allow-principal User:local-stage --operation Read --operation Describe --resource-pattern-type prefixed \
  --group redkern-it- --group redkern-kafka-history- --group redkern-kafka-redrive- >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server 127.0.0.1:9094 --add \
  --allow-principal User:local-stage --operation Describe --operation IdempotentWrite --cluster >/dev/null

cd "$root"
REDKERN_IT_BROKERS="127.0.0.1:$port" REDKERN_IT_SASL_USERNAME=local-stage \
  REDKERN_IT_SASL_PASSWORD="$password" REDKERN_IT_SASL_MECHANISM=SCRAM-SHA-512 \
  REDKERN_IT_TLS_CA="$fixture/cert.pem" REDKERN_IT_TOPIC=redkern-local-it \
  REDKERN_IT_LZ4_TOPIC=redkern-local-lz4 node scripts/check-release-broker.js
