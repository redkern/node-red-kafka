#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
network="redkern-js-secure-$$"
broker="redkern-js-secure-broker-$$"
fixture=$(mktemp -d "${TMPDIR:-/tmp}/redkern-js-secure.XXXXXX")
network_created=0
broker_created=0
cleanup() {
  if [ "$broker_created" -eq 1 ]; then docker rm -f "$broker" >/dev/null; fi
  if [ "$network_created" -eq 1 ]; then docker network rm "$network" >/dev/null; fi
  rm -f "$fixture/key.pem" "$fixture/cert.pem" "$fixture/untrusted-key.pem" \
    "$fixture/untrusted-cert.pem" "$fixture/broker.p12" "$fixture/jaas.conf"
  rmdir "$fixture"
}
trap cleanup EXIT

chmod 755 "$fixture"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=broker' \
  -addext 'subjectAltName=DNS:broker' -keyout "$fixture/key.pem" \
  -out "$fixture/cert.pem" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=untrusted' \
  -keyout "$fixture/untrusted-key.pem" -out "$fixture/untrusted-cert.pem" >/dev/null 2>&1
openssl pkcs12 -export -in "$fixture/cert.pem" -inkey "$fixture/key.pem" \
  -out "$fixture/broker.p12" -name broker -passout pass:spike-only
printf '%s\n' 'KafkaServer { org.apache.kafka.common.security.scram.ScramLoginModule required; };' > "$fixture/jaas.conf"
chmod 644 "$fixture/cert.pem" "$fixture/untrusted-cert.pem" "$fixture/broker.p12" "$fixture/jaas.conf"

docker network create "$network" >/dev/null
network_created=1
docker run -d --name "$broker" --network "$network" --network-alias broker --cpus=2 --memory=1g \
  -v "$fixture:/fixtures:ro" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker:9093 \
  -e KAFKA_LISTENERS=INTERNAL://:9094,SECURE://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=INTERNAL://broker:9094,SECURE://broker:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,SECURE:SASL_SSL,CONTROLLER:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
  -e KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512 \
  -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_KEYSTORE_LOCATION=/fixtures/broker.p12 \
  -e KAFKA_SSL_KEYSTORE_PASSWORD=spike-only -e KAFKA_SSL_KEY_PASSWORD=spike-only \
  -e KAFKA_OPTS=-Djava.security.auth.login.config=/fixtures/jaas.conf \
  -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
  -e 'KAFKA_SUPER_USERS=User:ANONYMOUS' \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_HEAP_OPTS='-Xms128m -Xmx384m' apache/kafka:4.0.0 >/dev/null
broker_created=1

ready=0
for attempt in $(seq 1 60); do
  if docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9094 --list >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" -ne 1 ]; then
  docker logs --tail 60 "$broker" >&2
  exit 1
fi

docker exec "$broker" /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker:9094 --alter \
  --add-config 'SCRAM-SHA-512=[password=spike-only-password]' --entity-type users --entity-name spike >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server broker:9094 --add \
  --allow-principal User:spike --operation All --topic '*' --group '*' --cluster >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server broker:9094 --add \
  --allow-principal User:spike --operation All --transactional-id '*' >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server broker:9094 --add \
  --deny-principal User:spike --operation Describe --group redkern-spike-denied >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9094 --create \
  --topic redkern-spike-offset-denied --partitions 1 --replication-factor 1 >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server broker:9094 --add \
  --deny-principal User:spike --operation Describe --topic redkern-spike-offset-denied >/dev/null
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9094 --create \
  --topic redkern-it --partitions 4 --replication-factor 1 >/dev/null

case "${KAFKAJS_SPIKE_SUITE:-direct}" in
  direct) set -- test/spike/kafkajs-broker.test.js ;;
  behavior) set -- test/spike/kafkajs-consumer-behavior.test.js ;;
  batch-fence) set -- test/spike/palette-kafkajs-batch-fence.test.js ;;
  consumer-discovery) set -- test/spike/palette-kafkajs-regex.test.js ;;
  producer) set -- test/spike/kafkajs-general-producer.test.js ;;
  production-producer) set -- test/spike/kafkajs-production-producer.test.js ;;
  palette-real-broker) set -- test/integration/real-broker.test.js ;;
  *) echo "Unknown secure KAFKAJS_SPIKE_SUITE" >&2; exit 1 ;;
esac

if [ -n "${KAFKAJS_SPIKE_TEST_PATTERN:-}" ]; then
  set -- "--test-name-pattern=$KAFKAJS_SPIKE_TEST_PATTERN" "$@"
fi

docker run --rm --cpus=2 --memory=1g --network "$network" \
  -v "$root:/work:ro" -v "$fixture:/fixtures:ro" -w /work \
  -e KAFKAJS_SPIKE_BROKERS=broker:9092 -e KAFKAJS_SPIKE_SECURE=1 \
  -e KAFKAJS_SPIKE_CA=/fixtures/cert.pem -e KAFKAJS_SPIKE_UNTRUSTED_CA=/fixtures/untrusted-cert.pem \
  -e KAFKAJS_SPIKE_TLS_KEY=/fixtures/key.pem \
  -e KAFKAJS_SPIKE_USER=spike \
  -e KAFKAJS_SPIKE_PASSWORD=spike-only-password -e KAFKAJS_SPIKE_DENIED_GROUP=redkern-spike-denied \
  -e KAFKAJS_SPIKE_DENIED_TOPIC=redkern-spike-offset-denied \
  -e KAFKAJS_SPIKE_TRANSACTIONAL=1 \
  -e REDKERN_IT_BROKERS=broker:9092 -e REDKERN_IT_SASL_USERNAME=spike \
  -e REDKERN_IT_SASL_PASSWORD=spike-only-password -e REDKERN_IT_SASL_MECHANISM=SCRAM-SHA-512 \
  -e REDKERN_IT_TLS_CA=/fixtures/cert.pem -e REDKERN_IT_TOPIC=redkern-it \
  -e "KAFKAJS_SPIKE_IN_FLIGHT=${KAFKAJS_SPIKE_IN_FLIGHT:-1}" \
  "node:${KAFKAJS_SPIKE_NODE:-24}-bookworm-slim" \
  node --trace-warnings --unhandled-rejections=strict --test "$@"
