#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/../.." && pwd)
network="redkern-js-spike-$$"
broker="redkern-js-broker-$$"
network_created=0
broker_created=0
cleanup() {
  if [ "$broker_created" -eq 1 ]; then docker rm -f "$broker" >/dev/null; fi
  if [ "$network_created" -eq 1 ]; then docker network rm "$network" >/dev/null; fi
}
trap cleanup EXIT

docker network create "$network" >/dev/null
network_created=1
docker run -d --name "$broker" --network "$network" --network-alias broker --cpus=2 --memory=1g \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker:9093 \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://broker:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_HEAP_OPTS='-Xms128m -Xmx384m' apache/kafka:4.0.0 >/dev/null
broker_created=1

ready=0
for attempt in $(seq 1 60); do
  if docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --list >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done
if [ "$ready" -ne 1 ]; then
  docker logs --tail 30 "$broker" >&2
  exit 1
fi

case "${KAFKAJS_SPIKE_SUITE:-all}" in
  all)
    set -- test/spike/kafkajs-broker.test.js test/spike/kafkajs-consumer-behavior.test.js \
      test/spike/kafkajs-batch-producer.test.js test/spike/kafkajs-crash.test.js \
      test/spike/kafkajs-commit-proxy.test.js \
      test/spike/kafkajs-general-producer.test.js \
      test/spike/kafkajs-production-producer.test.js \
      test/spike/palette-kafkajs.test.js \
      test/spike/palette-kafkajs-regex.test.js \
      test/spike/palette-kafkajs-batch-fence.test.js
    if [ "${KAFKAJS_SPIKE_PALETTE_LOAD:-0}" = 1 ]; then
      set -- "$@" test/spike/kafkajs-palette-load.test.js
    fi
    ;;
  load) set -- test/spike/kafkajs-palette-load.test.js ;;
  crash) set -- test/spike/kafkajs-crash.test.js ;;
  direct) set -- test/spike/kafkajs-broker.test.js ;;
  behavior) set -- test/spike/kafkajs-consumer-behavior.test.js ;;
  batch-fence) set -- test/spike/palette-kafkajs-batch-fence.test.js ;;
  consumer-discovery) set -- test/spike/palette-kafkajs-regex.test.js ;;
  consumer-discovery-context)
    set -- test/spike/palette-kafkajs.test.js test/spike/palette-kafkajs-regex.test.js ;;
  producer) set -- test/spike/kafkajs-general-producer.test.js ;;
  production-producer) set -- test/spike/kafkajs-production-producer.test.js ;;
  *) echo "Unknown KAFKAJS_SPIKE_SUITE" >&2; exit 1 ;;
esac

if [ -n "${KAFKAJS_SPIKE_TEST_PATTERN:-}" ]; then
  set -- "--test-name-pattern=$KAFKAJS_SPIKE_TEST_PATTERN" "$@"
fi

docker run --rm --cpus=2 --memory=1g --network "$network" \
  -v "$root:/work:ro" -w /work -e KAFKAJS_SPIKE_BROKERS=broker:9092 \
  -e "KAFKAJS_SPIKE_LOAD=${KAFKAJS_SPIKE_LOAD:-0}" \
  -e "KAFKAJS_SPIKE_IN_FLIGHT=${KAFKAJS_SPIKE_IN_FLIGHT:-1}" \
  -e "KAFKAJS_SPIKE_BATCH=${KAFKAJS_SPIKE_BATCH:-0}" \
  -e "KAFKAJS_SPIKE_PROTO_LOAD=${KAFKAJS_SPIKE_PROTO_LOAD:-0}" \
  "node:${KAFKAJS_SPIKE_NODE:-24}-bookworm-slim" \
  node --trace-warnings --unhandled-rejections=strict --test --test-concurrency=1 "$@"
