# @redkern/node-red-kafka: specification

The full specification is the Claude Doc "ТЗ: @redkern/node-red-kafka". This file is the in-repo copy of
what the code is checked against (DoD: `docs/spec.md`, `check-req-ids`): every requirement with its
verification method, and every deviation from Node-RED rules or from the specification with its reason
(KIT-NR-17).

Verification methods: `unit` (a test in `test/unit` names the ID), `integration` (`test/integration`:
real clients against a librdkafka mock cluster over TCP, Schema Registry over HTTP, real Node-RED
runtimes; no Docker needed), `real-broker` (`test/integration/real-broker.test.js` against a real
cluster, enabled with `REDKERN_IT_BROKERS`), `ci` (a CI script), `review` (code review).

The production Kafka client is KafkaJS 2.2.4 with RoundRobin assignment. Producing, consuming, group
administration, offset lookup, history reads and redrive use KafkaJS. The integration mock-cluster
fixture may use the native Confluent client as a test-only broker implementation. KafkaJS has no
public manual-assignment API, so history and redrive use short-lived unique groups with auto-commit
disabled; they do not persist offsets. The consumer adapter still needs supported-Node real-broker
rebalance qualification. At-least-once delivery and safe ACKs remain mandatory.

## Requirements

| ID | Summary | Verification |
|---|---|---|
| KFK-SEC-1 | Secrets only in credentials (`password` type) | unit, integration (flows.json of a real runtime), review |
| KFK-SEC-2 | TLS by file path or PEM in credentials; verification off only by checkbox with warning | unit |
| KFK-SEC-3 | PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 | unit, real-broker (SCRAM-SHA-512 + TLS) |
| KFK-SEC-4 | Schema Registry in its own config node | unit |
| KFK-SEC-5 | Legacy plaintext read through kit with a warning | unit |
| KFK-CON-1 | groupId required, no start without it | unit |
| KFK-CON-2 | groupIdPrefix, empty for new nodes | unit |
| KFK-CON-3 | Topic list or regex | unit |
| KFK-CON-4 | fromBeginning only for a new group | integration, review (`auto.offset.reset`) |
| KFK-CON-5 | Deserialization errors on a separate output, marked processed in manual mode | unit |
| KFK-CON-6 | msg contract, legacyMsgFields | unit (legacy message-field expectations) |
| KFK-CON-7 | client.id from instanceId(); infra in config node; flow-only group/topics/ackMode/maxInFlight | unit, integration (`${KAFKA_BROKERS}` in a real runtime) |
| KFK-CON-8 | Target: RoundRobin assignment; fence previous ownership before commits under rebalance | unit, real-broker (join, session expiry and reassignment without foreign commits) |
| KFK-CON-9 | Consumer, history reader and redrive decode none/gzip/snappy/lz4 batches regardless of producer configuration in the process | unit, integration (librdkafka-produced lz4/snappy records mixed with uncompressed) |
| KFK-ACK-1 | manual default, auto for compatibility with existing at-most-once flows | unit |
| KFK-ACK-2 | manual: autoCommit off, in-flight per partition | unit |
| KFK-ACK-3 | ACK node, commit offset+1 batched, unknown consumer error | unit |
| KFK-ACK-4 | maxInFlight holds only the affected partition; resumes at 80% | unit, real-broker |
| KFK-ACK-5 | Revoked in-flight dropped, stale ACKs ignored with a counter; manual delivery IDs distinguish redeliveries | unit, integration and real-broker (no foreign commit under rebalance) |
| KFK-ACK-6 | Commit processed on close, then disconnect with timeout | unit |
| KFK-ACK-7 | ackTimeoutMs with onAckTimeout block or dlq | unit, integration |
| KFK-ACK-8 | At-least-once, idempotent downstream documented | review (README) |
| KFK-PRD-1 | raw, string, JSON, Avro, Protobuf via Registry, raw Protobuf | unit |
| KFK-PRD-2 | autoRegister off by default, once per subject and text | unit |
| KFK-PRD-3 | key, partition, headers from msg; acks, idempotence, compression from config | unit |
| KFK-PRD-4 | Queue before connect with limit | review (kit startup queue, `maxQueue`) |
| KFK-PRD-5 | done() after broker acknowledgement | unit |
| KFK-PRD-6 | k.onInput with concurrency 256, maxQueue 10 000, startQueueTimeoutMs 30 s, errorOutput | unit, integration (10 000 msg/s) |
| KFK-PRD-7 | One registry client per config node | unit |
| KFK-PRD-8 | Schema cache, latest refresh, single-flight, timeout, KAFKA_REGISTRY_UNAVAILABLE | unit, integration (registry down) |
| KFK-PRD-9 | KAFKA_SERIALIZE_ERROR with field path, no side effects | unit, integration (soak) |
| KFK-HST-1 | Range by offset or time, temporary unique group, no commits | unit, integration (offset), real-broker (time) |
| KFK-ARCH-1 | KafkaJS for all production Kafka operations; native client test-only | review, real-broker regression |
| KFK-ARCH-2 | All Kafka access through lib/client, in-memory fake | review, unit |
| KFK-ARCH-3 | kit bind; own classify hook | unit |
| KFK-ARCH-4 | Target: install and operate on supported x64 and arm64 images without a native Kafka addon | ci (image matrix), integration (this platform) |
| KFK-ARCH-5 | Explicit client memory and queue bounds | unit, load |
| KFK-ARCH-6 | Close through onClose with disconnect timeout | unit |
| KFK-ARCH-7 | Registry serdes compatible with current producers | unit (wire bytes), integration (Registry producer-consumer round trip) |
| KFK-OPS-1 | Node >= 22, Node-RED >= 4.1 < 6 | ci (matrix) |
| KFK-OPS-2 | Event-driven status, 1 s throttle, no status timers | review |
| KFK-OPS-3 | files whitelist; docs | ci (check-pack) |
| KFK-OPS-4 | Editor code in IIFE | ci (check-editor) |
| KFK-OPS-5 | Apache-2.0, written from scratch | review |
| KFK-UI-1 | kit 8.1 look, tabs, port labels from catalog | ci (check-editor) |
| KFK-NR-1 | Node-RED Creating Nodes rules (KIT-NR-1..17) | ci (node-red-dev validate, check-editor) |
| KFK-MET-1 | Metrics through kit metrics source; port 9555 with token | unit, review |
| KFK-MET-2 | Consumer metrics, lag from statistics | unit, integration (lag equals high watermark minus commit) |
| KFK-MET-3 | Producer, registry and queue-rejection metrics | unit, integration (queue-full count) |
| KFK-MET-4 | Message age, bounded cardinality | unit |
| KFK-MET-5 | Dashboard and PrometheusRule in observability/ | ci (check-pack) |
| KFK-DLQ-1 | DLQ record keeps bytes and adds redkern-dlq-* headers | unit |
| KFK-DLQ-2 | dlq node, ACK after broker confirmation | unit |
| KFK-DLQ-3 | redrive node and route, filters, ratePerSec, dryRun | unit, integration |
| KFK-DLQ-4 | maxRedrives | unit |
| KFK-DLQ-5 | Audit line and metric per run | unit |
| KFK-TRC-1 | extract/inject traceparent | integration with published kit 1.4.0, clean install |
| KFK-TRC-2 | inject off for compatibility with existing producer flows | integration |
| KFK-CTL-1 | Start state from REDKERN_KAFKA_CONSUMERS_AUTOSTART; unset or invalid starts; env only on first creation of an id | unit |
| KFK-CTL-2 | State in a Map in the consumer module closure; survives redeploy, not restart; never persisted | unit (redeploy through setFlows, restart through reload) |
| KFK-CTL-3 | msg.payload start / stop; editor button through an admin route with needsPermission | unit (input, route) |
| KFK-CTL-4 | Stop drains in-flight within ackTimeoutMs, then onAckTimeout, commit, disconnect; start = connect + subscribe | unit, integration (stop under load: no commit past an undelivered record, no commit after stop) |
| KFK-CTL-5 | maxInFlight hold only while running; its release never starts a stopped consumer | unit |
| KFK-CTL-6 | REDKERN_KAFKA_AUTOPAUSE_MIN stops a started consumer; deadline survives redeploy | unit |
| KFK-CTL-7 | REDKERN_KAFKA_SKIP_BACKLOG_ON_START: start after pause begins at partition end before the first fetch | unit, integration (real client, records of the pause not delivered) |
| KFK-CTL-8 | Status: grey paused (env) / paused / auto-paused, green running with autopause time | unit |
| KFK-CTL-9 | Audit log line per change with source; consumer_enabled and consumer_state_changes_total metrics | unit |
| KFK-CTL-10 | Process-local switch, not a service kill switch, stated in README | review (README) |

## Deviations (KIT-NR-17)

1. **KFK-DLQ-5 actor.** kit's route facade does not pass the authenticated user, so audit lines of runs
   through the admin route record `actor=admin-api`; runs from a flow record `flow:<node id>`.
   Needs a kit minor that exposes the user.
3. **KFK-MET-1 internal port.** kit makes a token route mandatory once declared, which would disable the
   whole palette without a token. Port 9555 is therefore declared only when
   `REDKERN_KAFKA_METRICS_TOKEN` (or setting `redkernKafkaBrokerMetricsToken`) is set; otherwise metrics
   go only through the kit metrics source to a redkern prometheus palette.
4. **KFK-ARCH-7 serdes.** `@confluentinc/schemaregistry` pulls AWS, Azure and GCP KMS SDKs, node-vault and
   jsonata, and its Protobuf serdes need generated descriptors. The palette uses the fallback from the
   spec: own serdes in `lib/serdes` (avsc, protobufjs) with a minimal REST client. Wire format: magic
   byte, 4-byte ID, Protobuf message indexes (`[0]` as a single 0x00), as the current producers write it.
5. **KFK-TRC-1/2.** Published kit 1.4.0 provides `k.trace.inject/extract`. The Kafka integration
   test passes on a clean install, including header precedence and producer opt-out.
   Older kits without this API log `TRACE_UNAVAILABLE`. Propagation covers W3C version 00
   traceparent only; span creation, tracestate and baggage are not implemented.
6. **KIT-TEST-1.** kit 1.1.0 as published has no `testing` module; the palette ships its own
   `@redkern/node-red-kafka/testing` with `install`, `createFakeKafka`, `createFakeRegistry`, `metricsText`.
7. **Runtime i18n (KIT-NR-12).** Status texts are short English state words (`consuming 1.2k`,
   `paused 300 pending`) and error codes, not catalog lookups, because kit's status API takes text and
   the codes are part of the contract. Editor texts are fully in message catalogs.
8. **Node files.** One file per node type, so `locales/en-US/<type>.html` (kit 8.1) and Node-RED's
   per-file help lookup agree. The shared context is keyed by `RED.events`, because Node-RED gives
   every node file its own `RED` wrapper.
9. **Catalog additions.** kit 8.1 has no rows for `redkern-kafka-dlq` (envelope) and
   `redkern-kafka-redrive` (circular arrow); the kit table needs these two rows.
10. **Ack timeout timer.** KFK-OPS-2 forbids timers for status. The consumer keeps one interval per node in
    manual mode for batched commits (KFK-ACK-3) and the ACK-timeout check (KFK-ACK-7); it never drives
    status by itself.
11. **Deserialization while Schema Registry is down.** A record whose schema is not cached is retried for
    `registryRetryMs` (30 s) before it goes to the error output, so a registry outage does not mark records
    processed.
12. **History reader output.** One message with an array of records (the old node emitted one message per
    record); migrate shows this as a warning.
13. **Keyword `node-red`.** Absent until 1.0.0 (KIT-NR-2); `node-red-dev validate` reports it for pre-releases.
14. **settings.js names (section 3).** The spec names the settings namespace `redkern.kafka`. Node-RED's
    Creating Nodes rules require palette settings to be top-level keys prefixed with the camel-cased
    node type, and kit derives them from `settingsType: 'redkern-kafka-broker'`, so the keys are
    `redkernKafkaBrokerEnabled`, `redkernKafkaBrokerMaxTopicLabels`, `redkernKafkaBrokerMetricsToken`,
    `redkernKafkaBrokerInternalPort`. Environment variables keep the `REDKERN_KAFKA_*` names.
16. **Integration environment (section 10).** The spec names testcontainers. The suite uses the
    librdkafka mock cluster (real Kafka protocol over TCP) so it runs in CI and locally without Docker;
    the mock has no SASL, TLS, CreateTopics or group protocol check, so those criteria
    run in `real-broker.test.js` against a real cluster. Load and soak durations are scaled down by
    default (`REDKERN_IT_SOAK_MS`, `REDKERN_IT_REDRIVE_N` restore the 30 min and 10 000 records).
17. **Partition backpressure (KFK-ACK-4, KFK-ACK-7, KFK-CTL-5).** The previous Confluent consumer
    could drop cached records when pausing, so it held workers before delivery instead. The
    production consumer now uses KafkaJS: when a partition gate is closed, the adapter pauses that
    partition in `eachBatch`, returns without resolving the held offset, and resumes it after the
    gate opens. Other assigned partitions can continue; `maxInFlight` opens at the 80% threshold.
    The unit suite verifies this through the fake client, but the KafkaJS pause/rebalance behavior
    still needs supported-Node real-broker qualification. Offsets below the expected position are
    re-reads and are fenced; higher offsets are normal gaps (compaction, transaction markers).
18. **Legacy `msg.highWaterOffset`.** The old palette copied `message.highWaterOffset`, which KafkaJS
    never sets, so the field was always `undefined`; `legacyMsgFields` keeps it `undefined`.
19. **History reader (KFK-HST-1).** Watermarks and time lookups use KafkaJS admin's Metadata and
    ListOffsets operations. Record reads use a short-lived unique KafkaJS group because KafkaJS
    exposes no public manual-assignment API; auto-commit is disabled and the consumer disconnects
    after the requested range. Timestamp results are bounded by the initial high offset, including
    when new records arrive during lookup. Offsets remain decimal strings and are not rounded through
    JavaScript numbers.
20. **KFK-CTL-3 button route.** The route is `POST /redkern/kafka/consumers/<node id>/control` with
    `{"action":"start"|"stop"|"toggle"}` and permission `redkern.kafka.write`. It is registered directly on
    `RED.httpAdmin` with `RED.auth.needsPermission`, like the core inject button, and not through kit's route
    registry: kit routes are static paths and fail closed without `adminAuth`, which would disable the button on
    the personal dev instances it exists for. Without `adminAuth` the route is as open as the inject button and
    the editor itself. The button sends `toggle`; the response carries the new state at once, while a stop keeps
    draining in-flight records.
21. **KFK-CTL-4 stop without client pause.** Stop does not call `pause()` (deviation 17). In manual mode
    records fetched after stop are not delivered and not tracked, so they are never committed and are read
    again after start; in auto mode delivery continues until disconnect, because the client commits records
    once they are handed over. A redeploy during a stop closes at once (KFK-ACK-6) and the node stays stopped.
22. **KFK-CTL-7 scope.** The end position applies to the first assignment after a start from pause (through
    the assignment returned from `rebalance_cb`, offset -1). Partitions assigned later in the same run (a
    rebalance, a new topic matching a regex) start at the committed position.
23. **KFK-CTL environment validation.** An invalid `REDKERN_KAFKA_CONSUMERS_AUTOSTART` starts consumers; an
    invalid or out-of-range `REDKERN_KAFKA_AUTOPAUSE_MIN` (above 10080 min) disables autopause; both log one
    warning. Status texts are limited to 19 characters by kit, so the running status reads `1.2k, pause 14:35`.
