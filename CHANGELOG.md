# Changelog

## 1.0.1 - 2026-12-21

### Fixed

- Consumer, history reader and redrive could not read LZ4/Snappy batches unless a producer with the same codec existed in the process.

### Changed

- Release qualification uses an isolated secure Kafka 4 broker in CI; target-cluster validation remains separate.

## 1.0.0 - 2026-12-10

Initial stable release. Local qualification passed on Node.js 22 and 24, including a 60-minute
Protobuf soak and Kafka 4 SCRAM/TLS acceptance. Validate broker-specific ACLs and deployment
behavior from the target cluster after rollout.

- Complete KafkaJS runtime migration: group administration, history reads and redrive now use
  KafkaJS. The Confluent native client is development-only for the mock-cluster integration fixture.
  History/redrive use unique temporary groups with auto-commit disabled; group Read ACLs are required.
- Producer: LZ4 compression now uses the prebuilt WASM/JavaScript codec and no longer requires
  installing or compiling the native `lz4` addon in Node-RED runtime images.
- Release preparation: restrict the declared Node.js versions to 22 and 24; Node.js 26 is outside
  the package engine range.
- KFK-CTL-1..10: consumer start/stop at runtime. Input `msg.payload` `"start"`/`"stop"` and a node button (`POST /redkern/kafka/consumers/<id>/control`); state per node survives redeploy, not restart; `REDKERN_KAFKA_CONSUMERS_AUTOSTART`, `REDKERN_KAFKA_AUTOPAUSE_MIN`, `REDKERN_KAFKA_SKIP_BACKLOG_ON_START`; stop drains in-flight records like close; grey `paused (env)` / `paused` / `auto-paused` statuses; audit log line and metrics `redkern_kafka_consumer_enabled{node}`, `redkern_kafka_consumer_state_changes_total{node,source}`. The consumer node now has one input.
- Specification: KFK-ACK-4 documents partition-local backpressure and resume at the 80% threshold; KFK-CTL-5 ensures gate release does not restart a stopped consumer.
- Consumer: production delivery now uses a KafkaJS `eachBatch` adapter. Backpressure and ACK-timeout holds pause only the affected partition and return without resolving its held offset, allowing other partitions to continue. Rebalance callbacks fence revoked deliveries without issuing revoke-time commits, including rejoin events without a preceding `REBALANCING` event.
- Consumer: KafkaJS crash events are surfaced through Node-RED status and logs; adapter unit tests cover callback failures, unresolved offsets, independent partition progress, rejoin fencing and error reporting. Staging real-broker qualification remains outstanding.
- Consumer: late commit responses cannot mark a reassigned partition's local tracker as committed. A revoked assignment cannot seek or resume after delayed assignment or watermark callbacks; assignment failures leave the partition paused and report an error.
- Consumer: records revoked during committed-offset lookup or deserialization are not resolved or sent to the flow after revocation.
- Consumer: a message offset is not resolved while an in-flight batch heartbeat is still pending; heartbeat failures are surfaced before resolving it.
- Consumer: a batch heartbeat failure or crash fences the previous assignment before reporting the failure. Acknowledged but uncommitted records may be redelivered on rebalance.
- Consumer: crash and restart status remains visible until a new assignment, instead of being overwritten by ordinary status refreshes.
- Consumer: shorten KafkaJS fetch wait to 500 ms so partitions resumed after backpressure are included in a new fetch sooner.
- Consumer: records the client re-reads after a seek are not delivered twice.
- Consumer: `resume` after disconnect no longer throws an uncaught exception that stopped Node-RED.
- History reader and redrive: the last batch before the end of a partition was dropped because the EOF event arrived before the batch; ranges now come from Metadata and ListOffsets without the admin client.
- `legacyMsgFields`: `msg.highWaterOffset` is `undefined`, as in the old palette.
- Broker editor: SASL defaults to `none` (as the runtime); the unused Registry field is removed.
- Pre-KafkaJS producer behavior: a fatal librdkafka error (for example an idempotent producer
  that lost sequence state) replaced the shared producer; before, every later send failed until
  a redeploy.
- Broker: the shared producer disconnect on close is bounded to 8 s, so an unreachable cluster no longer holds a redeploy.
- Alerts: `RedkernKafkaProduceErrors`, `RedkernKafkaMaxInFlightPause`, `RedkernKafkaDlqWrites`.
- Producer: count kit-reported `INPUT_QUEUE_FULL` rejections as `redkern_kafka_producer_queue_rejections_total{node}`, independent of `errorOutput`.
- Dependency: require published `@redkern/node-red-kit@^1.4.0` and lock the registry release, removing the local-link dependency for trace, `onError` and limiter performance. Repair a missing transitive peer entry in the lockfile; isolated `npm ci`, all 67 unit tests, package checks and JSON/Protobuf load acceptance pass.
- Palette load logs one error when the installed `@redkern/node-red-kit` is older than 1.3.0: older kits ignore `onError`, so the queue-rejection counter would stay at 0 without any other signal.
- Trace: use the kit's W3C trace API, preserve explicit headers case-insensitively and log `TRACE_UNAVAILABLE` when the installed kit lacks the required API. Require published `@redkern/node-red-kit@^1.4.0`; isolated clean-install trace acceptance and short JSON/Protobuf load tests pass.
- Integration: the load generator offers the rate by the clock (a late timer no longer lowers it); the soak allows the 5-minute `latest` schema refresh. Earlier full-length soak (2 x 30 min, 18 M offered records each): heap flat, no produce errors; its post-drain counts did not prove throughput within the load window.
- Load acceptance now counts ACKs within the monotonic load window, checks complete record accounting and queue-rejection metrics, and reports latency, drain, CPU and event-loop diagnostics. With the linked kit limiter optimization, default concurrency 256 passes JSON and five consecutive Protobuf runs locally; clean-install validation with published kit 1.3.0 also passes JSON and Protobuf. Full-length local mock-cluster soaks passed with kits 1.3.0 and 1.4.0; staging remains to be validated.
- Load diagnostics: select the exact queue gauge rather than also summing the similarly named rejection counter. Record generator bursts, GC pauses, process resource usage and the worst rejection intervals to help distinguish host stalls from sustained producer backlogs.
- Release workflow (tag = package version, GitHub Release for pre-releases, npm with provenance from 1.0.0), Dependabot, production checklist (`docs/production.md`).
- Integration suite for the acceptance criteria (mock cluster, real Node-RED runtimes, Confluent wire framing and legacy field expectations) and a real-broker suite for SASL/TLS and time-range reads.
- Local Kafka 3.9.1 passes all four real-broker tests with SCRAM-SHA-512, verified TLS and explicit ACLs. Document Describe access to native history/redrive group prefixes; history acceptance now surfaces producer/read errors instead of timing out without their cause.

## 1.0.0-alpha.1

First pre-release (GitHub Release tarball only; npm receives 1.0.0 and later).

- Broker and Schema Registry config nodes with secrets in credentials only (KFK-SEC-1..5).
- Producer with JSON, string, raw, Avro and Protobuf through Schema Registry and raw Protobuf, shared registry client and schema cache, broker-confirmed `done()` (KFK-PRD-1..9).
- Consumer with mandatory group ID, manual and auto ACK, backpressure, ACK timeouts, rebalance handling and legacy msg fields (KFK-CON-*, KFK-ACK-*).
- ACK, DLQ, history reader and redrive nodes; DLQ headers and redrive limits (KFK-HST-1, KFK-DLQ-1..5).
- Metrics KFK-MET-1..5.
- `@redkern/node-red-kafka/testing` with in-memory Kafka and Schema Registry.
