#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
network="redkern-js-multi-$$"
brokers="redkern-js-multi-broker1-$$ redkern-js-multi-broker2-$$ redkern-js-multi-broker3-$$"
fixture=$(mktemp -d "${TMPDIR:-/tmp}/redkern-js-multi.XXXXXX")
network_created=0
created=""
cleanup() {
  for broker in $created; do docker rm -f "$broker" >/dev/null 2>&1 || :; done
  if [ "$network_created" -eq 1 ]; then docker network rm "$network" >/dev/null 2>&1 || :; fi
  rm -f "$fixture/key.pem" "$fixture/cert.pem" "$fixture/broker.p12" "$fixture/jaas.conf"
  rmdir "$fixture"
}
trap cleanup EXIT

if [ "${KAFKAJS_SPIKE_SECURE:-0}" = 1 ]; then
  chmod 755 "$fixture"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=redkern-multi' \
    -addext 'subjectAltName=DNS:broker1,DNS:broker2,DNS:broker3' \
    -keyout "$fixture/key.pem" -out "$fixture/cert.pem" >/dev/null 2>&1
  openssl pkcs12 -export -in "$fixture/cert.pem" -inkey "$fixture/key.pem" \
    -out "$fixture/broker.p12" -name broker -passout pass:spike-only
  printf '%s\n' 'KafkaServer { org.apache.kafka.common.security.scram.ScramLoginModule required; };' > "$fixture/jaas.conf"
  chmod 644 "$fixture/cert.pem" "$fixture/broker.p12" "$fixture/jaas.conf"
  volume_args="-v $fixture:/fixtures:ro"
  listeners='INTERNAL://:9094,SECURE://:9092,CONTROLLER://:9093'
  protocol_map='INTERNAL:PLAINTEXT,SECURE:SASL_SSL,CONTROLLER:PLAINTEXT'
  internal_port=9094
  broker_secure_env="-e KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512 -e KAFKA_SSL_KEYSTORE_TYPE=PKCS12 -e KAFKA_SSL_KEYSTORE_LOCATION=/fixtures/broker.p12 -e KAFKA_SSL_KEYSTORE_PASSWORD=spike-only -e KAFKA_SSL_KEY_PASSWORD=spike-only -e KAFKA_OPTS=-Djava.security.auth.login.config=/fixtures/jaas.conf -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer -e KAFKA_SUPER_USERS=User:ANONYMOUS"
else
  volume_args=""
  listeners='INTERNAL://:9092,CONTROLLER://:9093'
  protocol_map='INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT'
  internal_port=9092
  broker_secure_env=""
fi

docker network create "$network" >/dev/null
network_created=1
node_id=1
for broker in $brokers; do
  alias_name="broker$node_id"
  advertised="INTERNAL://$alias_name:$internal_port"
  if [ "${KAFKAJS_SPIKE_SECURE:-0}" = 1 ]; then advertised="$advertised,SECURE://$alias_name:9092"; fi
  # These argument strings are assembled only from generated local fixture paths and fixed Kafka options.
  # shellcheck disable=SC2086
  docker run -d --name "$broker" --network "$network" --network-alias "$alias_name" --cpus=1 --memory=1g \
    $volume_args $broker_secure_env \
    -e KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
    -e "KAFKA_NODE_ID=$node_id" -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker1:9093,2@broker2:9093,3@broker3:9093 \
    -e "KAFKA_LISTENERS=$listeners" \
    -e "KAFKA_ADVERTISED_LISTENERS=$advertised" \
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=$protocol_map" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 \
    -e KAFKA_MIN_INSYNC_REPLICAS=2 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_HEAP_OPTS='-Xms128m -Xmx384m' apache/kafka:4.0.0 >/dev/null
  created="$created $broker"
  node_id=$((node_id + 1))
done

ready=0
for attempt in $(seq 1 90); do
  if docker exec "$(printf '%s' "$brokers" | cut -d' ' -f1)" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "broker1:$internal_port" --list >/dev/null 2>&1 &&
    docker exec "$(printf '%s' "$brokers" | cut -d' ' -f2)" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "broker2:$internal_port" --list >/dev/null 2>&1 &&
    docker exec "$(printf '%s' "$brokers" | cut -d' ' -f3)" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "broker3:$internal_port" --list >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" -ne 1 ]; then
  for broker in $created; do docker logs --tail 30 "$broker" >&2; done
  exit 1
fi

if [ "${KAFKAJS_SPIKE_SECURE:-0}" = 1 ]; then
  first_broker=$(printf '%s' "$brokers" | cut -d' ' -f1)
  docker exec "$first_broker" /opt/kafka/bin/kafka-configs.sh --bootstrap-server "broker1:$internal_port" --alter \
    --add-config 'SCRAM-SHA-512=[password=spike-only-password]' --entity-type users --entity-name spike >/dev/null
  docker exec "$first_broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server "broker1:$internal_port" --add \
    --allow-principal User:spike --operation All --topic '*' --group '*' --cluster >/dev/null
  docker exec "$first_broker" /opt/kafka/bin/kafka-acls.sh --bootstrap-server "broker1:$internal_port" --add \
    --allow-principal User:spike --operation All --transactional-id '*' >/dev/null
fi

topic="redkern-kafkajs-multibroker-$$"
docker exec "$(printf '%s' "$brokers" | cut -d' ' -f1)" \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "broker1:$internal_port" --create --topic "$topic" \
  --replica-assignment 1:2:3,2:3:1,3:1:2 --config min.insync.replicas=2 >/dev/null

docker stop "$(printf '%s' "$brokers" | cut -d' ' -f1)" >/dev/null

run_suite() {
  docker run --rm --cpus=2 --memory=1g --network "$network" \
    -v "$root:/work:ro" -v "$fixture:/fixtures:ro" -w /work \
    -e "KAFKAJS_SPIKE_BROKERS=broker1:9092,broker2:9092,broker3:9092" \
    -e "KAFKAJS_SPIKE_TOPIC=$topic" -e "KAFKAJS_SPIKE_RECOVERY=$1" \
    -e "KAFKAJS_SPIKE_SECURE=${KAFKAJS_SPIKE_SECURE:-0}" \
    -e KAFKAJS_SPIKE_CA=/fixtures/cert.pem -e KAFKAJS_SPIKE_USER=spike \
    -e KAFKAJS_SPIKE_TLS_KEY=/fixtures/key.pem \
    -e KAFKAJS_SPIKE_PASSWORD=spike-only-password \
    "node:${KAFKAJS_SPIKE_NODE:-24}-bookworm-slim" \
    node --trace-warnings --unhandled-rejections=strict --test test/spike/kafkajs-multibroker.test.js
}

run_suite 0
docker run --rm --cpus=2 --memory=1g --network "$network" \
  -v "$root:/work:ro" -v "$fixture:/fixtures:ro" -w /work \
  -e "KAFKAJS_SPIKE_BROKERS=broker1:9092,broker2:9092,broker3:9092" \
  -e KAFKAJS_SPIKE_REPLICATION_FACTOR=3 \
  -e "KAFKAJS_SPIKE_SECURE=${KAFKAJS_SPIKE_SECURE:-0}" \
  -e KAFKAJS_SPIKE_CA=/fixtures/cert.pem -e KAFKAJS_SPIKE_USER=spike \
  -e KAFKAJS_SPIKE_TLS_KEY=/fixtures/key.pem \
  -e KAFKAJS_SPIKE_PASSWORD=spike-only-password \
  "node:${KAFKAJS_SPIKE_NODE:-24}-bookworm-slim" \
  node --trace-warnings --unhandled-rejections=strict --test --test-concurrency=1 \
  --test-name-pattern="${KAFKAJS_SPIKE_TEST_PATTERN:-.*}" \
  test/spike/palette-kafkajs-batch-fence.test.js
docker start "$(printf '%s' "$brokers" | cut -d' ' -f1)" >/dev/null
run_suite 1
