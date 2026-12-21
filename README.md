# @redkern/node-red-kafka

Kafka nodes for Node-RED with controlled delivery semantics: manual ACK with at-least-once delivery,
backpressure, Avro and Protobuf through Confluent Schema Registry, secrets kept in Node-RED credentials,
and consumer groups that behave correctly when Node-RED scales horizontally (Kubernetes HPA).

All production Kafka operations use [KafkaJS](https://kafka.js.org/), including producing, consuming,
group administration, history reads and redrive. The palette also uses
[@redkern/node-red-kit](https://github.com/redkern/node-red-kit).
Replaces `@yroshcha/node-red-contrib-kafka`; see
[docs/migration.md](https://github.com/redkern/node-red-kafka/blob/main/docs/migration.md).

> **Status:** 1.0.1. Local secure Kafka 4 qualification passed on Node.js 22 and 24;
> validate the target cluster and deployment separately before production.

## Requirements

- Node.js 22 or 24, Node-RED 4.1 to 5.x. Node.js 26 is not in the supported engine range.
- KafkaJS is pure JavaScript; no native Kafka addon or compiler is required in the runtime image.
- Kafka 2.8 or newer. Schema Registry for Avro and Protobuf.

## Install

After the npm release:

```sh
npm install @redkern/node-red-kafka
```

## Nodes

| Node | Purpose |
|---|---|
| broker (config) | Connection: brokers, SASL, TLS, client limits, shared producer settings |
| registry (config) | Schema Registry: one HTTP client and one schema cache for all nodes that use it |
| consumer | Reads topics in a consumer group; outputs records and, separately, records that failed to decode |
| producer | Writes records; completes after the broker acknowledges |
| ack | Marks a consumed record as processed (manual ACK) |
| dlq | Sends a consumed record to the consumer's dead-letter topic and acknowledges it |
| history | Reads a range by offset or time with a temporary group and without commits |
| redrive | Returns dead-letter records to their source topic at a limited rate |

## Broker

Brokers are `host:port` entries separated by commas. Put `${KAFKA_BROKERS}` in the field to take the value
from the environment; the flow in Git still shows where it comes from. SASL supports PLAIN, SCRAM-SHA-256
and SCRAM-SHA-512. Passwords, the key passphrase and PEM contents are credentials and never appear in the
flow export. TLS certificate verification can only be turned off with an explicit checkbox.

The client ID is `redkern-kafka-<pod name>`, so broker logs and metrics show which pod a connection
belongs to.

## Consumer

`msg` contract:

```js
msg.payload            // decoded value (JSON, string, Buffer, or Avro/Protobuf object)
msg.key                // string, Buffer or null
msg.redkern.kafka = { topic, partition, offset, timestamp, headers, groupId, consumer, deliveryId } // deliveryId in manual mode
```

The group ID is required. All pods with the same group ID share the partitions: scaling out splits the
load. The KafkaJS consumer uses its default `RoundRobin` assignment strategy. When replacing the legacy
palette, stop all old consumers in a group before starting the new ones; see the
[docs/migration.md](https://github.com/redkern/node-red-kafka/blob/main/docs/migration.md).

### Manual ACK

With `ackMode: manual` (the default) the consumer commits only records that reached an ack node. It commits
the offset after the last contiguous processed record (`offset + 1`), in batches every `commitIntervalMs`.

```
[consumer] -> [your flow] -> [ack]
                  |
              [catch] -> [dlq]
```

- `maxInFlight` (default 1000): when that many records wait for an ACK, the consumer stops delivering
  and continues at 80%. Partitions are processed in parallel, in order within each partition.
- `ackTimeoutMs` (default 5 min): a record without an ACK for that long either holds its partition with a
  red status and the `redkern_kafka_ack_timeouts_total` metric (`block`, default), or goes to `dlqTopic` so
  the commit moves on (`dlq`). Other partitions keep flowing.
- On a rebalance the in-flight records of revoked partitions are dropped; their late ACKs are ignored and
  counted.
- In manual mode keep `deliveryId` with the Kafka metadata when forwarding a message to ACK or DLQ.
  Each delivery has its own ID, so a late ACK cannot acknowledge a later delivery of the same offset.
  A manual ACK without it raises `KAFKA_ACK_NO_METADATA`.
- On close the consumer commits everything processed, then disconnects.

**At-least-once means duplicates are possible.** After a rebalance, redeploy or pod crash everything that
was not committed is read again. Make downstream processing idempotent (for example with a unique key in
the database).

`ackMode: auto` commits without waiting for the flow: at-most-once. Use it when that behavior is required,
including when manually converting a flow that relied on auto-commit.

### Consumer start and stop

A consumer can be stopped and started while Node-RED runs: send `msg.payload` `"start"` or `"stop"` to
its input, or press the button on the node (`POST /redkern/kafka/consumers/<node id>/control` with
`{"action":"start"|"stop"|"toggle"}`, permission `redkern.kafka.write`, like the inject button).

- Stop behaves like a close: delivery stops, in-flight records get `ackTimeoutMs` for their ACK, then
  `onAckTimeout` applies, processed offsets are committed and the consumer leaves the group. A stopped
  consumer holds no group membership and commits nothing. Start connects and subscribes again.
- The state survives a redeploy and is lost on restart. On process start `REDKERN_KAFKA_CONSUMERS_AUTOSTART`
  decides (`true` / `false`); unset or invalid means start, so a forgotten variable never stops production.
- `REDKERN_KAFKA_AUTOPAUSE_MIN` (unset = off) stops a consumer that many minutes after it was started.
- `REDKERN_KAFKA_SKIP_BACKLOG_ON_START=true` makes a start after a pause begin at the end of every assigned
  partition: records written during the pause are never delivered. Only for private dev groups, never for a
  shared group.
- Status: grey `paused (env)`, `paused`, `auto-paused`; green while running, with the autopause time when set.
  Every change writes a log line with its source (`env`, `msg`, `button`, `autopause`) and updates
  `redkern_kafka_consumer_enabled{node}` and `redkern_kafka_consumer_state_changes_total{node,source}`.

This is meant for personal dev instances: consumers off by default, the developer starts only what they test,
and a forgotten start goes off by itself. The switch acts only on the Node-RED process that receives the
command. On a multi-pod deployment it is not a kill switch for the service: the other pods keep consuming and
take over the partitions.

```bash
REDKERN_KAFKA_CONSUMERS_AUTOSTART=false REDKERN_KAFKA_AUTOPAUSE_MIN=60 REDKERN_KAFKA_SKIP_BACKLOG_ON_START=true node-red
```

### Formats

`json`, `string`, `buffer`, `auto` (JSON when it parses, else string) and `registry` (Avro or Protobuf by
the schema ID in the record). Records that fail to decode go to the second output with the raw payload and
`msg.error.code`, or to the DLQ with `deserializeErrors: dlq`. While Schema Registry is unreachable and the
schema is not cached, the consumer retries for `registryRetryMs` first.

## Producer

```js
msg.payload   // value
msg.topic     // used when the node has no topic
msg.key       // string, Buffer, number or object (sent as JSON)
msg.partition // optional
msg.headers   // { name: string | Buffer | number | boolean }
```

After the broker acknowledges, the message continues with `msg.redkern.kafka = { topic, partition, offset }`.
Errors reach Catch nodes; with `errorOutput` they go to the last port instead, which keeps a broker outage
from writing a log line per message.

With kit 1.4.0, the consumer extracts a valid W3C version 00 `traceparent` into
`msg.redkern.trace.traceparent`; the producer injects it unless `traceHeaders` is disabled.
Explicit headers take precedence, regardless of case, and are sent unchanged even if invalid.
Invalid trace context is not propagated as context and is logged without its value. This propagates
existing context; it does not create spans or handle tracestate.

Formats: `json`, `string`, `raw`, `avro` and `protobuf` through Schema Registry (subject
`<topic>-value` by default, version `latest` or a number), `protobuf-raw` from a .proto in the node.
`concurrency` (default 256) records wait for the broker at once and KafkaJS batches them. Records that
arrive before the producer is connected wait up to 30 s (`NODE_NOT_READY` after that). The bounded
`maxQueue` rejects excess input with `INPUT_QUEUE_FULL`; monitor
`redkern_kafka_producer_queue_rejections_total` and tune `concurrency` against measured broker latency.
Increasing `maxQueue` only delays rejection during sustained overload.

A payload that does not match the schema fails with `KAFKA_SERIALIZE_ERROR` and the path of the field,
without retries and without touching the schema cache. See [docs/protobuf.md](https://github.com/redkern/node-red-kafka/blob/main/docs/protobuf.md).

## History reader

Reads a range per partition: `fromOffset`/`toOffset`, `fromTime`/`toTime`, or the `last` N records,
limited by `maxMessages`. KafkaJS uses a short-lived, uniquely named consumer group for each read;
auto-commit is disabled, so no offsets are committed. Allow group Read for the `redkern-kafka-history-*`
and `redkern-kafka-redrive-*` prefixes. `msg.payload` can override the range. The output is one message
with an array of records.

## Dead-letter topics

A DLQ record keeps the original key, value bytes and headers and adds `redkern-dlq-source-topic`,
`-source-partition`, `-source-offset`, `-group`, `-reason` (`ack-timeout`, `deserialize`, `flow`), `-error`
(masked), `-failed-at` and `-redrives`.

## Redrive

The redrive node, or `POST /redkern/kafka/redrive` on the admin API (permission `redkern.kafka.data`),
reads a DLQ range, filters by `reason`, source topic and key, and publishes to the source topic or `target`
at `ratePerSec` (default 100). A record redriven `maxRedrives` times (default 3) is skipped. `dryRun`
returns the count and the metadata of the first 20 matches without payloads. Every run writes one audit
line to the log.

```sh
curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"dlqTopic":"orders.dlq","filter":{"reason":"flow"},"dryRun":true}' \
  https://node-red/redkern/kafka/redrive
```

A redriven record is another at-least-once delivery.

## Migration

The palette does not include an automated flow migrator or a migration descriptor. See
[docs/migration.md](https://github.com/redkern/node-red-kafka/blob/main/docs/migration.md) for manual
conversion guidance.

Admin routes need `adminAuth` in settings.js; without it they answer 503.

## Metrics

Metrics go to a redkern prometheus palette through the kit metrics protocol. Without one, set
`REDKERN_KAFKA_METRICS_TOKEN` to serve them on port 9555 (`REDKERN_KAFKA_INTERNAL_PORT` to change it):

```sh
curl -H "Authorization: Bearer $REDKERN_KAFKA_METRICS_TOKEN" http://pod:9555/metrics
```

Consumer: `redkern_kafka_consumer_lag{group,topic,partition}`, `redkern_kafka_in_flight{group}`,
`redkern_kafka_paused{group,reason}`, `redkern_kafka_rebalances_total{group,type}`,
`redkern_kafka_messages_consumed_total{group,topic}`, `redkern_kafka_deserialize_errors_total{topic}`,
`redkern_kafka_commit_duration_seconds{group}`, `redkern_kafka_ack_timeouts_total{group}`,
`redkern_kafka_message_age_seconds{group,topic}`, `redkern_kafka_consumer_enabled{node}`,
`redkern_kafka_consumer_state_changes_total{node,source}`. Producer: `redkern_kafka_messages_produced_total{topic}`,
`redkern_kafka_produce_errors_total{topic,code}`, `redkern_kafka_produce_duration_seconds{topic}`,
`redkern_kafka_producer_queue{node}`, `redkern_kafka_serialize_errors_total{topic}`,
`redkern_kafka_registry_requests_total{result}`. DLQ: `redkern_kafka_dlq_written_total`,
`redkern_kafka_redriven_total{topic,result}`.

Topic labels are capped at `REDKERN_KAFKA_MAX_TOPIC_LABELS` (default 100); the rest is `other`.
`observability/` holds a Grafana dashboard and a PrometheusRule (lag growing for 15 minutes, ACK-timeout
and maxInFlight pauses, frequent rebalances, produce errors, DLQ writes, serialization errors).

## Palette settings

| Environment | settings.js | Default |
|---|---|---|
| `REDKERN_KAFKA_ENABLED` | `redkernKafkaBrokerEnabled` | `true` |
| `REDKERN_KAFKA_MAX_TOPIC_LABELS` | `redkernKafkaBrokerMaxTopicLabels` | `100` |
| `REDKERN_KAFKA_METRICS_TOKEN` | `redkernKafkaBrokerMetricsToken` | unset |
| `REDKERN_KAFKA_INTERNAL_PORT` | `redkernKafkaBrokerInternalPort` | `9555` |
| `REDKERN_KAFKA_CONSUMERS_AUTOSTART` | (environment only) | `true` |
| `REDKERN_KAFKA_AUTOPAUSE_MIN` | (environment only) | unset (off) |
| `REDKERN_KAFKA_SKIP_BACKLOG_ON_START` | (environment only) | `false` |

## Kubernetes (Helm values)

```yaml
env:
  - name: UV_THREADPOOL_SIZE        # file, DNS and TLS work share the libuv pool; 16 for network volumes
    value: "16"
  - name: KAFKA_BROKERS
    value: "b-1.kafka:9096,b-2.kafka:9096"
  - name: REDKERN_KAFKA_METRICS_TOKEN
    valueFrom: { secretKeyRef: { name: node-red-kafka, key: metrics-token } }
lifecycle:
  preStop:
    exec:
      # give consumers time to commit processed offsets and leave the group before SIGTERM
      command: ["sh", "-c", "sleep 5"]
terminationGracePeriodSeconds: 30
readinessProbe:
  httpGet: { path: /, port: 1880 }
livenessProbe:
  httpGet: { path: /, port: 1880 }
  failureThreshold: 6
```

Node-RED closes every node within 15 seconds; the consumer budgets 4 seconds for the final commit and 4 for
disconnect, the shared producer 8 seconds for its flush.

Before going live, work through the [production checklist](https://github.com/redkern/node-red-kafka/blob/main/docs/production.md).

## Testing flows

```js
const testing = require('@redkern/node-red-kafka/testing');
const kafka = testing.createFakeKafka();
const registry = testing.createFakeRegistry();
testing.install(null, { kafka, registry });   // before loading the flow
kafka.produce('orders', { value: '{"id":1}' });
// ... load the flow with node-red-node-test-helper, then:
kafka.committed('orders-processor', 'orders', 0); // '1'
testing.metricsText();                              // Prometheus text
```

## Development

```sh
npm test                    # unit tests on the in-memory fake
npm run test:integration    # KafkaJS against the test-only Kafka protocol mock cluster and real Node-RED runtimes; no Docker
npm run check:editor && npm run check:pack && npm run verify:requirements
npm run validate            # node-red-dev validate (Flow Library scorecard)
```

`test:integration` covers the acceptance criteria of the specification. SASL SCRAM-SHA-512 with TLS,
rebalance behavior and time-range history reads need a real cluster:

```sh
REDKERN_IT_BROKERS=b-1:9096,b-2:9096 REDKERN_IT_SASL_USERNAME=svc-it REDKERN_IT_SASL_PASSWORD=... \
REDKERN_IT_TLS_CA=/path/ca.pem REDKERN_IT_TOPIC=redkern-it npm run test:integration
```

The test principal needs topic Read/Write, group Read on groups prefixed `redkern-it-`, and group Read
on `redkern-kafka-history-*` for the time-range history test and `redkern-kafka-redrive-*` for redrive.
History and redrive use short-lived unique groups and never commit offsets.

The release gate runs `sh scripts/check-local-kafka.sh` against an isolated Kafka 4 container.
For an external broker, additionally set `REDKERN_IT_LZ4_TOPIC` to a separate dedicated topic with
explicit `compression.type=lz4`; the principal also needs DescribeConfigs on that topic. See
[docs/production.md](https://github.com/redkern/node-red-kafka/blob/main/docs/production.md).

`REDKERN_IT_SOAK_MS=1800000 REDKERN_IT_REDRIVE_N=10000` run the soak and redrive criteria at full length.

Load acceptance counts broker-acknowledged records within the monotonic load window (97% tolerance),
not records delivered during the subsequent drain. It also checks
`offered = produced + inputErrors + rejected` and compares queue rejections with the palette counter.
Diagnostics include end-to-end success latency (queue, serialization, ACK and output scheduling),
drain time, CPU usage, event-loop and GC delays, generator bursts, process resource usage and the
worst rejection intervals. CPU and event-loop diagnostics include deployment and settling, not
just the load window. Queue samples match the exact metric name, so rejection counters are not
added to the queue gauge.

The baseline uses producer concurrency 256 and `maxQueue: 10000`. Use
`REDKERN_IT_PRODUCER_CONCURRENCY` only for experiments; increasing it is not a production fix for
sustained overload. `REDKERN_IT_FORCE_GC=0` disables the test's forced GC every two seconds; heap
samples then include normal GC noise. Run performance tests serially on an otherwise idle runner.
Kit 1.4.0 includes trace propagation as well as the earlier limiter optimization and `onError`
callback. Clean-install validation uses `npm ci` without a local kit link.

Requirements and their verification: [docs/spec.md](https://github.com/redkern/node-red-kafka/blob/main/docs/spec.md). Editor HTML and message catalogs are
generated from `scripts/gen/editor.py`; edit the spec there, not the generated files.

## Security and support

Report vulnerabilities through GitHub Private Vulnerability Reporting or to security@redkern.com. For
support, use GitHub issues or support@redkern.com. See [SECURITY.md](https://github.com/redkern/node-red-kafka/blob/main/SECURITY.md).

## License

Apache-2.0. See [LICENSE](https://github.com/redkern/node-red-kafka/blob/main/LICENSE) and [NOTICE](https://github.com/redkern/node-red-kafka/blob/main/NOTICE).
