# Production checklist

What to settle before a flow with `@redkern/node-red-kafka` takes production traffic, and what to
watch afterwards. Requirement IDs refer to [spec.md](spec.md).

## KafkaJS cutover status

The production consumer now uses KafkaJS 2.2.4 through its public consumer API. It processes
`eachBatch` callbacks, pauses only the partition whose ACK/backpressure gate is closed, and returns
without resolving the held offset so other partitions can continue. Rebalance callbacks revoke
offset trackers without sending revoke-time commits; acknowledged but uncommitted records can
therefore be redelivered. A failed batch heartbeat also fences the current assignment. Focused
adapter and fake-broker unit tests pass, but the adapter has not completed staging qualification
or a full-duration rebalance/soak matrix.
Late commit responses are fenced from new local tracker instances, and stale asynchronous
assignment callbacks cannot seek or resume after revocation. The secure local Kafka 4 rebalance
suite exercises delayed commits and stale acknowledgements. External staging and production-like
soak qualification remain rollout checks; release CI does not enforce them.
The full integration suite passed on Node 22: 18 tests passed, none failed, and six real-broker
tests were skipped because staging credentials were not supplied. This includes history and
redrive against the local TCP mock cluster, plus backpressure and rebalance-under-load. The
backpressure test processed and committed 3,000 records. The shorter KafkaJS fetch wait increases
fetch frequency on quiet brokers; mock tests and their default 15-second soak do not replace
real-broker or full-duration soak testing.
On 2026-12-10, the six real-broker acceptance tests passed against an isolated Kafka 4.0.0
SCRAM-SHA-512/TLS broker on Node 22 and 24; the secure rebalance/commit-fencing suite passed 9/9 on
both runtimes, and the three-broker failover/rejoin suite passed on Node 22. Production LZ4
compression also round-tripped through the secure Kafka broker on Node 22 and 24. The packed
tarball installed in a clean directory and passed the official Node-RED 5.0 image smoke test
without native build tools. These local runs do not replace staging qualification. The production
dependency audit reports zero vulnerabilities; the full development tree still has advisories in
test-only dependencies, so review those separately from the published tree.

All production Kafka paths now use KafkaJS 2.2.4, including history reads and redrive. The palette
does not ship an automated migration plugin or group-description route. The native Confluent client
remains only in the integration test harness that starts a Kafka-protocol mock cluster; it is a
development dependency and is not installed with the palette.
History and redrive use short-lived unique KafkaJS groups with auto-commit disabled because KafkaJS
does not expose public manual assignment. Staging must grant Read access to those group prefixes.

Consumers, history readers and redrive read none, gzip, snappy and lz4 batches without compression
configuration, including mixed batches. ZSTD is not supported: a consumer encountering a ZSTD batch
reports an error and cannot advance past that offset. External staging qualification for Kafka 4
topic-level LZ4 recompression has not been performed.
On 2026-12-21, the broker-side recompression test passed against an isolated local Kafka 4.0.0
plaintext broker on Node 22 and 24, including repeated runs on the same topic. This does not
qualify staging, TLS or staging ACLs.
Later the same day, the full `check:release-broker` suite passed 3/3 on both Node 22 and 24
against an isolated local Kafka 4.0.0 broker using SCRAM-SHA-512, verified TLS and scoped test
ACLs. This local staging simulation does not qualify an external deployment or its ACLs.

## Historical native-client release investigation

The pending items in this archived investigation applied before KafkaJS covered every production
path. They are retained for context, not current release gates. The current production-only audit
is clean; the historical native-client `tar` findings do not apply to the published dependency tree.

- [x] Remove the native Kafka client from production; all runtime paths now use KafkaJS.
      The native DescribeGroups crash and its transitive `tar` advisories no longer affect the
      installed production dependency tree.
      Resolve a process crash in `@confluentinc/kafka-javascript` 1.11.0 before production.
      A per-group broker error reproduced `SIGSEGV` in the native `FromConsumerGroupDescription`
      conversion on Node.js 22 / macOS against Kafka 3.9.1 and 4.0.0. Upstream fix:
      [confluent-kafka-javascript#553](https://github.com/confluentinc/confluent-kafka-javascript/pull/553)
      (not yet released).
      Upstream 1.11.1, published 2026-12-03, adds Node.js 26 prebuilts but does not include
      this fix; the source change is absent from the comparison with 1.11.0. Its new prebuilts
      have not been independently tested here.
      An isolated source build with null guards passed real-broker checks, including SCRAM/TLS,
      missing, stable and empty groups on Kafka 3.9.1 and 4.0.0. On Node.js 22, Linux arm64
      and emulated Linux x64 source builds each passed all seven Kafka 4.0.0 real-broker tests,
      including a per-group error and an explicit deny ACL. These builds used dynamically linked
      system libraries and a test-only loader; they are not production prebuilt packages.
      The patched upstream DescribeGroups test file also passed all five tests against Kafka 4.0.0.
      Experimental fork prebuilts also passed all seven Kafka 4.0.0 tests after clean installation
      without build tools: Node 22/glibc and Node 24/musl, each on arm64 and emulated x64.
      These tests repacked the fork with a temporary HTTPS host and used a test-only loader;
      they did not test a published fork or the actual production images. Separate Node 22/musl
      and Node 24/glibc builds on arm64 and emulated x64 passed all seven Kafka 4.0.0 tests
      with SCRAM/TLS, a per-group error and an explicit deny ACL. Those four runs used a
      test-only loader and existing palette dependencies. Separate clean installs of all four
      used a repacked local candidate and temporary HTTPS binary host, without build tools;
      installed addon bytes and features matched. A missing binary failed rather than compiling.
      These were not installations from the intended registry or binary host.
      The binaries require compatible system OpenSSL 3, zstd
      and zlib; verify runtime libraries, licenses, notices and security updates.
      A later Node 24/musl arm64 run passed the seven tests via `check:release-broker` without
      a test loader. It used an isolated palette copy with locally installed fork source, a
      manually extracted prebuilt and a modified manifest; it did not test registry installation
      or the release lockfile.
      The fix is not the package dependency:
      select and verify a reproducibly distributed fixed build for the production Linux images before release.
      A controlled fork is permitted by KFK-ARCH-1; its unpublished candidate is not yet a release.
      On 2026-12-07, palette unit suites passed on Node 22 and 24; three targeted mock integration
      checks (native load, Protobuf round trip and trace propagation) passed on Node 22/macOS using
      the local fork via a test-only loader. These do not qualify the distributed fork.
      A later complete mock integration run on Node 22/macOS with the same loader and strict trace
      passed 18 tests; the seven real-broker tests were skipped in that run and passed separately
      on the Linux experiments above. JSON and Protobuf delivered all 100,000 and 150,000 valid
      records respectively with no queue rejections, at 9,952.3 and 9,952 within-window ACK/s.
      The legacy KafkaJS client logged a LeaveGroup parsing error during the passing migration test;
      this local result is not a production image or staging qualification.
      The tag-triggered release workflow rejects the current upstream dependency and requires
      the pinned fork identity. The release verify job now invokes `check:release-broker` with
      required staging secrets and an isolated topic variable; a missing credential or staging
      setting fails the tagged release rather than silently skipping the real-broker checks.
      The fork identity and staging gate still need an actual successful run before publication.
- Historical release blocker (closed for the published runtime when the native client became
  dev-only): high-severity `tar` advisories reported by `npm audit --omit=dev` on
      2026-12-08. The current upstream client depends on `tar` 7 through itself and
      `@mapbox/node-pre-gyp`; the client fork now directly uses tar 8 but still
      depends on the upstream installer and its tar 7.
      The fix requires tar 8, but a version override alone breaks the installer's extraction
      API. Upstream [node-pre-gyp PR 1032](https://github.com/mapbox/node-pre-gyp/pull/1032)
      and [issue 1033](https://github.com/mapbox/node-pre-gyp/issues/1033) were closed on
      2026-12-08 after the tar 8 migration merged; the published stable
      `@mapbox/node-pre-gyp@2.0.3` still declares `tar: ^7.4.0`, and
      `2.0.4-pre.0` also still declares `tar: ^7.4.0`. A consuming application's npm
      overrides cannot be assumed to inherit overrides from a dependency. Rechecked
      2026-12-09: the palette resolves Confluent 1.11.0, node-pre-gyp 2.0.3 and tar
      7.5.23; `npm audit --omit=dev` reports one HIGH tar advisory group covering
      extraction and denial-of-service issues. Do not force tar 8 without the compatible
      installer.
      The private local installer candidate has migrated install, package, testpackage and
      its archive-listing test to the tar 8 API; its test runner's missing direct `rimraf`
      dev dependency is now declared. On Node 24, the full installer suite passed 930/930,
      the focused tar 8 suite passed 8/8, and `npm audit --omit=dev --audit-level=high`
      reported zero vulnerabilities. The tar 8 suite also passed on Node 26, but that
      runtime is unsupported by the candidate and is not release evidence. These tests used
      `npm install` after adding the test dependency, not yet a final clean `npm ci` against
      the updated lockfile. The candidate is not published or integrated into the Kafka
      fork, so the final palette dependency tree remains vulnerable.
      A clean consumer install of the current palette also reports the high-severity `tar`
      finding. The release workflow audits both its lockfile and the smoke-installed package.
      A private local installer candidate supports tar 8. In temporary repacked client
      experiments using that installer and a local binary host, clean Node 24/glibc and
      Node 22/musl arm64 consumers installed without a compiler, matched existing native
      archives, loaded required features and reported zero production audit findings.
      These were not the actual palette dependency tree, published packages or remote host;
      the blocker remains open.
      On 2026-12-08, the local fork's prebuilt writer, package-content and required-feature
      tests passed 8/8 on Node 22 and 24, including exclusive creation, concurrent writers,
      checksum validation and partial-output cleanup. These are unit checks of unpublished
      fork changes; they do not resolve node-pre-gyp's tar 8 compatibility or qualify an
      install from a registry.
      The separate private node-pre-gyp tar 8 compatibility candidate also passed its
      seven focused package/install cases on Node 22 and 24 (8/8 including the parent
      suite), covering remote, local and authenticated S3 extraction, truncation,
      `testpackage`, and missing-binary failure without fallback. It remains unpublished;
      its own production dependency audit reports zero advisories. The palette still
      installs upstream node-pre-gyp 2.0.3 and tar 7.5.23.
- [ ] Resolve or explicitly exclude Node.js 26 from deployment. A local macOS arm64 source build of
      the patched client failed against Node.js 26.13.1 with NAN 2.30.0 because V8 APIs used by NAN
      are unavailable. The Node.js 22 build passed; this does not establish support for all newer versions.
- [x] Kit 1.4.0 is published; the dependency is `^1.4.0` and the lockfile resolves registry kit 1.4.0.
      An isolated `npm ci` without a local kit link passes unit, package, trace and JSON/Protobuf
      load checks. Keep both manifest and lockfile in the release. On a kit older than 1.3.0 the palette logs
      `@redkern/node-red-kit <version> is older than 1.3.0` once at startup.
- [x] KafkaJS runtime installs on supported Node.js 22/24 and Linux x64/arm64 images without a
      native Kafka addon (`image` CI job, KFK-ARCH-4).
- [ ] Broker config: `saslMechanism` and TLS set explicitly; secrets only in credentials or `${ENV}`
      (KFK-SEC-1..3). Export the flow once and check that it contains no password.
- [ ] Every consumer has its own `groupId`; two flows with one group split the partitions between them.
- [ ] `ackMode: manual` for anything that must not lose records. `auto` commits on a timer and can
      lose records that were in the flow when the process died.
- [ ] Every path of a manual-ack flow ends in an ACK node, a DLQ node or a Catch node that acks.
      A path without an ACK holds the partition after `ackTimeoutMs`.
- [ ] `onAckTimeout: dlq` with a `dlqTopic` for flows where one bad record must not stop a partition;
      `block` (default) when ordering matters more than progress.
- [ ] `maxInFlight` sized to memory: in-flight records stay in memory until acknowledged.
      The KafkaJS consumer fetch buffer also consumes memory; qualify the configured workload with
      a soak test before setting production limits.
- [ ] Producer: `acks: all` and `idempotent: true` (defaults). `maxQueue` bounds the messages waiting
      for a send slot, so a slow broker does not grow memory without limit. Monitor
      `redkern_kafka_producer_queue_rejections_total`; it counts `INPUT_QUEUE_FULL` rejections
      regardless of `errorOutput`. Handle the error output or connect a Catch node so rejected
      messages are not silently discarded by the flow.
- [ ] Schema Registry formats: the registry is reachable from the pod; `registryRetryMs` covers
      its usual restart time.
- [ ] Topics exist (the palette never creates topics) and ACLs allow Read on input topics and consumer
      groups, and Write on output and DLQ topics. History and redrive additionally need Read on the
      group prefixes
      `redkern-kafka-history-` and `redkern-kafka-redrive-`: these short-lived KafkaJS consumer
      groups read history without committing offsets.

## Kubernetes

- [ ] `terminationGracePeriodSeconds` of at least 30 and the `preStop` sleep from the README: the
      consumer commits processed offsets (4 s budget) and leaves the group (4 s) on shutdown;
      the shared producer flushes within 8 s.
- [ ] HPA scales on lag or CPU, never above the partition count of the busiest topic: extra pods
      get no partitions. `RedkernKafkaFrequentRebalances` fires when the HPA flaps.
- [ ] `UV_THREADPOOL_SIZE=16` when TLS, DNS and file work share the pod.
- [ ] Memory limit covers Node-RED, `maxInFlight` records, KafkaJS fetch batches and producer
      queues; check the heap
      after a soak at the expected rate.

## Observability

- [ ] Metrics scraped: through a redkern prometheus palette or the internal listener on port
      9555 with `REDKERN_KAFKA_METRICS_TOKEN` (KFK-MET-1).
- [ ] `observability/prometheus-rules.yaml` applied and routed; `grafana-dashboard.json` imported.
      Both files are included in the published package under `observability/`.
- [ ] Log shipping keeps the `KAFKA_*` keys; they are stable and safe to alert on.

| Alert | First thing to check |
|---|---|
| `RedkernKafkaAckTimeoutPause` | The flow path that drops messages without an ACK |
| `RedkernKafkaMaxInFlightPause` | Downstream latency; the flow is slower than the topic |
| `RedkernKafkaLagGrowing` | Throughput per pod, partition count, HPA limits |
| `RedkernKafkaProduceErrors` | `code` label: ACLs, broker health, `KAFKA_FATAL` |
| `RedkernKafkaProducerQueueRejections` | `INPUT_QUEUE_FULL` means offered rate exceeds available producer capacity |
| `RedkernKafkaFrequentRebalances` | Pod restarts, session timeouts, HPA flapping |
| `RedkernKafkaDlqWrites` | Read the DLQ with the history reader, fix, then redrive |
| `RedkernKafkaSerializeErrors` / `DeserializeErrors` | Payload builder or schema version |

## Known limits

- **Held partitions are not staging-qualified yet.** The KafkaJS adapter pauses the affected
  partition and returns from its batch callback without resolving the held offset; this is intended
  to let other partitions progress without holding a callback open. Fake-broker unit tests and the
  local Kafka 4 SCRAM/TLS rebalance/fencing suite cover the gate; a supported-Node staging rebalance
  and long-running soak are still needed before relying on this behavior in production.
- **At-least-once.** After a crash or a rebalance, records processed but not yet committed are
  delivered again. Flows must be idempotent per record.
- **KafkaJS producer recovery is not fully qualified.** The previous librdkafka fatal-error
  replacement path is not a KafkaJS recovery mechanism; KafkaJS 2.2.4 does not expose the same
  fatal marker. Send failures reach Catch, but recovery after unrecoverable producer state still
  needs a real-broker fault/restart test before release.
- **Trace propagation** (KFK-TRC-1/2) uses published kit 1.4.0 and passed integration on a clean
  install. Producer and consumer log `TRACE_UNAVAILABLE` when their trace capability is missing.
  Run the trace test with `REDKERN_IT_REQUIRE_TRACE=1` to fail rather than skip if the API is
  unavailable. Only W3C version 00 traceparent propagation is supported; no spans, tracestate or
  baggage are generated. See [kit-trace-spec.md](kit-trace-spec.md).

## Go-live steps

Before publishing to npm:

- [ ] Pass hosted CI and release-image checks before publication. Local unit, integration,
      SCRAM/TLS real-broker, package-install, production-audit and full-duration mock-cluster soak
      checks have passed. Production broker ACL and deployment behavior are validated from the
      target cluster after rollout. Finalize the matching changelog entry and package version;
      the release identity check rejects an unreleased status.
- [ ] Configure npm Trusted Publishing for the exact GitHub repository, release workflow and
      protected `npm` environment. Bootstrap a new package only after separately approving the
      method; do not assume a first prerelease with `--tag next` cannot become `latest`.
- [ ] After publication, verify the registry's version, dist-tags, provenance and nonempty README,
      then check the Node-RED catalog page. A README in the tarball alone does not prove registry
      metadata or catalog rendering.

The release image check now removes build tools, installs the packed palette as a non-root user,
and verifies that KafkaJS loads with no native Kafka dependency. The packed tarball passed a local
clean-install smoke test; the hosted release workflow's image and tarball checks and Trusted
Publishing setup remain release gates.

1. Before publication, release CI runs `sh scripts/check-local-kafka.sh`: an isolated Kafka 4
   container with SCRAM-SHA-512, TLS, scoped ACLs and a topic configured with
   `compression.type=lz4`. It generates and removes temporary credentials and runs
   `check:release-broker`. Docker, OpenSSL and Node.js 22 or 24 are required.
   This is a local simulation, not verification of the target cluster, network or ACLs.
   If external staging is available, also run `npm run check:release-broker` against it with
   `REDKERN_IT_BROKERS`, `REDKERN_IT_SASL_USERNAME`, `REDKERN_IT_SASL_PASSWORD`,
   `REDKERN_IT_TOPIC`, `REDKERN_IT_LZ4_TOPIC` and either `REDKERN_IT_TLS_CA` or `REDKERN_IT_TLS=1`.
   The topics must be separate, isolated from other workloads, and writable by the test principal.
   The LZ4 topic must explicitly set `compression.type=lz4` and allow DescribeConfigs. Previous
   test records may remain, but no other producers should write during the test.
   The check validates KafkaJS runtime dependencies, secure settings and supported Node versions,
   then runs the real-broker tests. Record any external staging result in this document.
   This broker check validates connectivity, security and ACLs for that deployment; it does not
   replace the hosted pre-publication distribution and target-image checks.
2. Soak at the expected rate for 30 minutes on the mock cluster
   (`REDKERN_IT_SOAK_MS=1800000 npm run test:integration`), then run the real flow on staging and
   compare heap at start and end.
3. Migrating from the old palette: follow [migration.md](migration.md); keep the two-phase
   whole-group migration until the new KafkaJS consumer is qualified with legacy members on a
   real broker.
4. Roll out one consumer group at a time; watch lag and rebalances for one hour before the next.
5. Rollback: stop the new consumers until the group is `Empty`, then redeploy the previous flow.
   Committed offsets stay with the group, so the previous palette continues from where the new one
   stopped. Do not mix old and new members until the real-broker compatibility test passes; the
   earlier native-client implementation did fail with `INCONSISTENT_GROUP_PROTOCOL`.

## Historical KafkaJS feasibility experiments

The production producer, consumer and history/redrive offset lookup paths use upstream KafkaJS
2.2.4. Group administration and history/redrive record reads still use the Confluent client.
The production consumer adapter is switched, but its broker/soak qualification is not complete.
Earlier KafkaJS experiments under
`test/spike/` include direct-client tests and a narrowly scoped, test-only adapter.
They do not qualify the current production adapter or establish that the full release tests pass.

The production producer adapter maps broker TLS/SASL settings, request limits, idempotence,
acks and none/gzip/snappy/LZ4 compression, and uses the bounded batch producer with public
KafkaJS admin metadata and the default partitioner. It preserves KafkaJS topic/partition/base
offset results, drains accepted batches on disconnect, and rejects sends after shutdown starts.
`linger.ms` has no upstream KafkaJS equivalent and is not currently applied. The production-factory
broker test covers plain, gzip, snappy, fire-and-forget, concurrent offsets and shutdown drain;
it also round-tripped LZ4 through Kafka 4.0.0 on Linux/glibc arm64 with Node 22 and 24, and
with SCRAM-SHA-512/TLS on Node 22. These isolated tests rebuilt the native LZ4 module from source;
they do not establish compiler-free installation, other architectures, or consumer-only codec
initialization. The production Node-RED 10,000
msg/s gate passed on Kafka 4.0.0 with Node 22 and 24: all 100,000 records were accounted for,
without queue rejections, and 98,913 / 99,552 were acknowledged within the 10-second window.
One earlier Node 22 run rejected 3,165 inputs and recorded a 324 ms maximum event-loop delay;
the cause is not established. These short runs do not replace a stable-runner soak or staging
qualification. Consumer group lifecycle, exact ACL error reporting, low-level history reads and
the KafkaJS idle request-queue timer remain migration gates.

The same production-factory load path passed the Node 22 Protobuf gate: all 150,000 valid records
were delivered with one Schema Registry request, 149,471 acknowledged within 15 seconds and no
queue rejections. All 150,000 invalid inputs became serialization errors and produced no Kafka
records. The registry was a local HTTP fake; these short runs are not a full soak.

- `sh test/spike/run-kafkajs-broker.sh` starts an isolated Kafka 4.0.0 broker. On Node 22
  and 24, direct KafkaJS tests passed idempotent produce, key/value/headers, manual
  commit and restart, watermarks and timestamp lookup, group state and two-member rebalance.
  A separate Node-RED flow using the test-only adapter also passed on both versions:
  three sequentially produced records in one partition were manually acknowledged out
  of order, and the committed offset remained behind the gap until it was acknowledged.
  In a separate unsafe-adapter characterization, a second group member took a partition,
  the old flow ACK committed that partition despite the new owner's unacknowledged
  delivery, and the record was skipped by a fresh consumer. This demonstrates that
  a simple KafkaJS adapter without revocation fencing is unsafe; it is not evidence
  that KafkaJS itself or the native production client always loses the record.
  The public asynchronous rebalance listener was also observed not to delay rejoin.
- With a separate consumer-only test adapter, killing the Node-RED worker before ACK
  replayed all 400 records to a replacement. A second run killed the worker after a
  partial commit; the replacement started at the committed offset and both workers
  together accounted for all 400 records. Both scenarios passed on Node 22 and 24.
  These isolated crash tests do not establish safe live partition revocation.
- The published `@yroshcha/node-red-contrib-kafka` 6.2.10 consumed and committed three
  records, left its group, and an experimental KafkaJS-backed redkern flow continued the
  same prefixed group at offset 3 and committed through offset 5. This passed on Node 22
  and 24 against the isolated broker. The new flow used manual ACK for the experiment;
  this does not verify descriptor-driven migration, auto-ACK parity, overlapping members
  or a production rollout.
- Direct-client tests on Node 22 and 24 found that a regex subscription did not discover
  a matching topic created later, even after waiting beyond `metadataMaxAge`. KafkaJS
  rejects `subscribe()` while its consumer group is running. With the chosen fixed
  30-second discovery policy, a public-API prototype polls `admin.listTopics()` and,
  only when it finds new matches, stops the consumer, subscribes to those topics and
  runs again. The broker test used a 250-ms interval for speed, first confirmed that
  the later topic was not consumed by the existing regex subscription, then verified
  on Node 22/24 that the committed record was not replayed and an uncommitted record
  was redelivered. The same prototype passed with two group members over both plaintext
  and SCRAM/TLS on Node 22/24; two new partitions were consumed once each and committed.
  Node-RED manual-ACK flow fixtures also passed on Node 22/24, with both one and two
  members in the consumer group. The test-only adapter scopes commits to the active
  `eachBatch` callback. A controlled stop wakes that callback, whose revoke handler
  completes before KafkaJS leaves the group. With two members, both poll for new topics;
  the test adapter serializes each group's stop/subscribe/run refresh to avoid concurrent
  coordinator transitions. The flow verified that the old delivery was
  fenced, its uncommitted record was redelivered with a new ID, a stale ACK did not
  move the committed offset, the previously committed record was not replayed, and
  ACKs committed both topics.
  A separate flow paused discovery immediately before its controlled stop, then joined
  an unrelated KafkaJS member while two unacknowledged partitions were active. The
  outsider received transferred uncommitted work. After discovery, the outsider left;
  the flow redelivered both partitions, rejected stale ACKs, and
  committed only the new deliveries. All three Node-RED discovery-flow tests passed
  on Node 22 and 24 against Kafka 4.0.0.
  This remains a test-only adapter, not production integration. KafkaJS's normal
  `REBALANCING` event listener is not awaited; arbitrary concurrent group rebalances,
  commit/revoke races, large-group churn, and long-running discovery still need broader
  validation. A held `eachMessage` without heartbeats lost its 6-second session and was
  replayed to another member; explicitly calling the supplied heartbeat maintained a
  single-member session for 8 seconds. These are isolated scenarios, not a complete
  rebalance or long-running soak proof.
  The batch-fencing fixture now uses a shared experimental batch scope. It limits commits
  to the active partition and records dispatched to its callback, rejects offset regression,
  fences queued commits on shutdown or heartbeat failure, and surfaces delivery and cleanup
  failures. Dispatch to the callback is not proof that a record reached the flow; ACK
  tracking still determines what may be committed. The nine batch-fencing scenarios passed
  again on Kafka 4.0.0 with Node 22/plaintext and Node 24/SCRAM-TLS, including delayed
  commit requests and responses. Those scenarios did not qualify the production adapter.
  The regex discovery fixture also uses this scope. Its three flow scenarios passed on
  Node 22/plaintext, but a Node 24/SCRAM-TLS run timed out waiting for a later topic while
  a prior record remained unacknowledged. A separate SCRAM/TLS broker test reproduced the
  underlying limitation: KafkaJS waits for all batches from a broker fetch to finish before
  fetching again, so a held batch can stall another partition on the same broker despite
  32 concurrent workers. The other partition resumed after the held offset was committed.
  The first regex test now acknowledges the redelivery before waiting for the later topic;
  the dedicated stall scenario records the limitation instead of claiming parallel progress.
  The reordered full regex suite has not yet been rerun on either supported runtime.
  The production adapter now returns from a held partition's batch rather than waiting inside
  it. The secure local Kafka 4 batch-fencing suite passed 9/9 on Node 22 and 24, including delayed
  commits and stale acknowledgements. Staging qualification for independent partition progress
  and a full soak remain before release.
- `sh test/spike/run-kafkajs-secure.sh` uses disposable SCRAM-SHA-512/TLS credentials
  and an explicit deny ACL. On Node 24, valid SCRAM/TLS, wrong-password rejection,
  untrusted-CA rejection and denial of a group description passed. KafkaJS returned
  `KafkaJSGroupCoordinatorNotFound` rather than the broker's
  `GROUP_AUTHORIZATION_FAILED`; a debug event recorded the actual authorization error.
  In KafkaJS 2.2.4, `brokerPool.withBroker` catches errors from each broker and
  returns null if none succeeds; the coordinator lookup then creates the generic
  error. Public `describeGroups` therefore cannot reliably distinguish that denial
  from other failed coordinator lookups. The debug log is not a safe error API.
  The spike suite characterizes this as a generic failure; the production acceptance
  test requires rejection rather than a success-shaped group response, not an exact
  broker error code. The latest secure runs on both Node 22 and 24 each passed 12 tests,
  failed the former exact-code assertion, and skipped the optional individual-send rate
  gate. The fixture now also grants access to
  disposable transactional IDs and runs the transactional Fetch check. Focused Node 22/24
  unit tests passed, as did SCRAM/TLS checks on Node 22 Alpine and Node 24 Debian for
  Stable/Empty and authorization denial using a local native fork and test-only loader.
  Palette error classification now follows nested KafkaJS retry causes and cleanup
  aggregates, and recognizes its SASL authentication error, preserving available topic
  ACL and configuration codes in status and logs.
  The complete 104-test unit suite passed on Node 22/24; after the latest nested-config
  mapping change, the 17 library and 28 node tests passed on each version. A Node 24 SCRAM/TLS
  real-broker topic denial and
  bad-password check passed.   
  The existing native consumer passed local mock-cluster crash/restart, rebalance under load,
  and stop-under-load checks on Node 22. The same Node 24 attempt could not load the locally
  installed native addon, which was built for the Node 22 ABI; it is not Node 24 evidence.
- The default KafkaJS assigner observed during rebalance was `RoundRobinAssigner`,
  the approved target in KFK-CON-8. The current KafkaJS consumer adapter uses this default;
  group assignment parity has not been qualified against the prior cooperative-sticky client.
  KafkaJS lacks the prior consumer's `assignment()` and `committed()` methods; the adapter
  now derives assignments from group events and reads committed positions with the public
  admin API. Rebalance, offset-fetch ACL and assignment parity still need real-broker validation.
- A separate partitioner characterization compared the current native palette client
  with KafkaJS on a four-partition librdkafka TCP mock cluster. Both chose the same
  partition for 54 keys, including empty strings, Unicode and binary keys; explicit
  partitions 0 through 3 overrode a key, and an explicitly partitioned null key
  also matched. Broker records confirmed the reported partitions and key bytes.
  The native client ran on Node 22; KafkaJS ran once on Node 22 and once in a
  separate Node 24 process against the same mock broker. Idempotence was disabled
  because this mock cluster's controller metadata prevented KafkaJS's idempotent
  producer from connecting. This does not establish parity for unkeyed automatic
  partitioning, other partition counts, idempotent producers or a real broker.
  Reproduce with `node --test test/spike/kafkajs-partitioner.test.js` under Node 22;
  set `KAFKAJS_PARTITION_NODE` to a Node 24 executable to use Node 24 for the
  KafkaJS side without replacing the native Node 22 addon.
- A disposable three-node Kafka 4.0.0 KRaft cluster tested KafkaJS after broker 1,
  initially the bootstrap and leader for one of three replicated partitions, was
  stopped. With replication factor 3 and minimum ISR 2, KafkaJS connected through
  the remaining bootstrap brokers, observed all partition leaders moved off broker 1,
  produced 15 records with `acks=all`, consumed them, and committed offsets for all
  partitions. Restarting broker 1 restored all three replicas to each ISR. Both
  phases passed on Node 22 and 24. With broker 1 still stopped, the Node-RED
  batch-fencing fixture also passed seven scenarios on both Node versions, using
  replication factor 3 and the two surviving brokers: ACK gaps/backpressure,
  live group rebalance fencing, held-delivery release, transaction filtering and
  timed-out commit fencing. Initially, the two delayed OffsetCommit proxy scenarios
  were skipped because the proxy targeted one broker. The proxy now uses a separate
  listener per advertised live broker, preserves the destination and TLS server name,
  and shares one commit-frame capture across all connections. Both delayed
  request/response scenarios passed on Node 22 and 24 over plaintext; the complete
  nine-scenario batch-fencing suite passed without skips on both Node versions over
  SCRAM-SHA-512/TLS, with broker 1 unavailable. A held request was rejected after
  reassignment without committing the new owner's unacknowledged record; a held
  response to an already accepted commit did not send queued retries in a later
  generation. Focused proxy tests also passed on both Node versions, verifying
  destination routing and a single capture even when connections reuse correlation
  IDs. Single-broker regression runs passed all nine scenarios on Node 22/plaintext
  and Node 24/SCRAM-TLS.
  The first Node 22 attempt exposed a topic-leader readiness race in the
  fixture setup; setup now waits for leaders and minimum ISR before tests begin.
  The same failover and seven batch-fencing scenarios passed on both Node versions
  with SCRAM-SHA-512/TLS and explicit topic/group/cluster ACLs, using a disposable
  certificate whose SAN covers all three broker names. Broker restart and full ISR
  recovery also passed in the secure matrix. These checks do not test a request
  interrupted mid-flight at the broker, repeated broker churn, every SASL/TLS
  configuration, or a production KafkaJS adapter.
  Reproduce with `KAFKAJS_SPIKE_NODE=22 sh test/spike/run-kafkajs-multibroker.sh`
  or set `KAFKAJS_SPIKE_NODE=24`; prefix with `KAFKAJS_SPIKE_SECURE=1` for the
  disposable SCRAM-SHA-512/TLS and ACL fixture. To run just the two network
  fencing cases within the batch suite, also set
  `KAFKAJS_SPIKE_TEST_PATTERN='delayed broker commit response|commit request delayed on the network'`;
  the broker-unavailable and ISR-recovery checks still run.
- A KafkaJS consumer can rejoin after session expiry without emitting `REBALANCING`.
  An asynchronous instrumentation listener also does not delay a rejoin. Consequently,
  those events alone cannot provide the awaitable ownership fence needed for safe commits.
  Manual deliveries now carry a unique `deliveryId`; stale ACKs and DLQ actions are
  rejected after the same offset is redelivered, including after a redeploy. This does
  not protect an old delivery if the client never reported its partition as revoked.
  Native mock-broker crash, rebalance, ACK timeout/DLQ and stop tests passed on Node 22.
  The Node 24 KafkaJS spike again reproduced a stale foreign commit with the unsafe
  adapter despite the delivery ID. The production adapter now fences the previous assignment
  when a new `GROUP_JOIN` arrives even without a preceding `REBALANCING` event; this path has
  unit coverage but remains unqualified against a real broker.
- A separate public-API experiment kept a commit inside its `eachBatch` callback. After
  the session expired and a second member received the record, the first member's
  batch-scoped commit failed with `UNKNOWN_MEMBER_ID`; the group offset stayed unset.
  The test invalidated the old ACK signal when the callback finished. In a separate
  two-partition test, one batch reported a heartbeat error while the other was held:
  rejoin waited for the held callback, and its attempted commit was rejected. Both
  experiments passed against Kafka 4.0.0 on Node 22 and 24. This is a promising
  no-fork design probe, not a production adapter or a general safety proof. The
  later fixture below covers heartbeat, backpressure, DLQ and group reassignment,
  including a three-broker cluster with one broker already unavailable; interrupted
  broker requests, all-brokers-active multi-broker churn, production shutdown and
  the complete Node-RED flow contract remain unverified.
- A further narrowly scoped Node-RED experiment uses the public `eachBatch` callback
  for commits and revokes its test scope before the callback exits. On Node 22 and 24,
  a three-record batch held at `maxInFlight=2`, resumed after an out-of-order ACK,
  and committed only through the contiguous ACK gap. After the next delivery's session
  expired and a second member received it, the old flow's commit failed with
  `UNKNOWN_MEMBER_ID`; a late ACK and DLQ request did not advance the group or write
  to the DLQ, and a fresh consumer replayed the record. After redeploy, the same
  offset received a new delivery ID: the old ACK and DLQ were rejected, while the
  new ACK committed it. The test also required
  `resolveOffset` after a successful commit to advance KafkaJS's local fetch position.
  An additional `maxInFlight=1` flow exposed that waiting for every delivery before
  handling batch commits can stall already acknowledged records. With a separate
  batch-scoped commit pump, the first offset committed while a later delivery remained
  blocked. Explicit public heartbeats kept that single-member group stable for eight
  seconds during the block with a six-second session timeout.
  In a separate live two-member rebalance across two partitions, the heartbeat error
  ended the old batch scopes. Late ACK and DLQ actions were rejected both for the
  transferred partition and for the retained partition's old delivery; the new
  retained delivery could be ACKed without committing the transferred partition.
  Another rebalance while `maxInFlight=1` held the next record released the blocked
  callback; the new member received both unacknowledged offsets and the stale ACK
  neither emitted the held record nor advanced the commit.
  A transactional flow consumed committed records at offsets 0 and 4, excluded the
  aborted record and control markers, preserved an out-of-order ACK gap, and then
  consumed and committed a non-transactional record at offset 6. Another test held
  a transaction open: the following non-transactional record stayed invisible until
  abort, after which the aborted data remained hidden and both subsequent records
  were processed. A commit deliberately held before the KafkaJS API exceeded the
  palette timeout, was retried, and resumed after reassignment; the old commit failed
  and did not advance the new owner's offset. In a separate network fault test, a
  local test proxy held the response to an already accepted broker commit until after
  reassignment. The first record had been ACKed before that commit; the new member
  started at the following offset, and queued retries sent no additional commit.
  Holding the actual OffsetCommit request until after reassignment produced
  `UNKNOWN_MEMBER_ID`; the second member received the uncommitted record and
  no queued retry was sent in the new generation.
  The proxy terminates and re-establishes TLS using the disposable test certificate
  for the secure run. All nine flow tests passed on Node 22 and 24 over plaintext
  and SCRAM-SHA-512/TLS.
  Reproduce with `KAFKAJS_SPIKE_SUITE=batch-fence sh test/spike/run-kafkajs-broker.sh`
  or `KAFKAJS_SPIKE_SUITE=batch-fence sh test/spike/run-kafkajs-secure.sh`.
  The first case deliberately disables heartbeats to induce session expiry; the
  other cases use them. The security fixture exercises one SASL/TLS configuration,
  not general security configuration parity. The single transaction scenario does
  not establish complete transaction handling, and production shutdown is not
  implemented in the fixture; it is not suitable for production.
- The default plaintext spike before the additional transactional flow test passed 26 tests per Node version with five skipped
  (four secure-only tests and the optional individual-send rate gate). This includes
  the intentionally unsafe adapter characterization, whose passing assertion confirms
  that adapter can commit a foreign partition. An earlier combined run exposed a test assumption about which
  member receives a single partition; the fixture now selects and asserts that
  assignment explicitly, and the complete Node 24 run was repeated successfully.
  Earlier combined runs exposed test isolation and ordering defects: unrelated test
  topics were included by the same regex and left unacknowledged records that starved
  later scenarios; simultaneous group-member refreshes could also race coordinator
  transitions. The fixtures now use per-scenario topic prefixes, serialize refreshes
  within a group, and wait for committed offsets before asserting them. The complete
  plaintext KafkaJS spike passed on Node 24 (38 passed, 5 secure-only/rate-gate skips).
  Node 22's full run still had one regex-flow timeout (37 passed, 1 failed, 5 skipped):
  the broker showed the new topic assigned, but its flow delivery did not arrive within
  the test deadline under the full-suite load. The Node 22 discovery-context run passed
  all five tests, the standalone three-flow discovery suite passed 3/3, and the direct
  consumer-behavior suite passed 8/8. Keep the full Node 22 matrix open until this
  resource-sensitive timeout is reproduced and explained.
  Reproduce the flow suite beside its preceding Node-RED flow tests with
  `KAFKAJS_SPIKE_SUITE=consumer-discovery-context sh test/spike/run-kafkajs-broker.sh`.
  The same three Node-RED flow cases also passed the secure SCRAM-SHA-512/TLS fixture
  on Node 22 and 24; standalone plaintext runs passed on both versions.
- A test using KafkaJS **private** cluster and broker APIs fetched a simple offset
  range without joining a group or changing commits on Node 22/24 and, on Node 24,
  SCRAM/TLS. This is a feasibility probe, not an implementation of KFK-HST-1.
  In a separate transactional test, raw `read_committed` Fetch included an aborted
  record along with aborted-transaction metadata; the normal KafkaJS consumer filtered
  it. A history implementation using raw Fetch must correctly handle filtering,
  control records, partial batches, leader changes, bounds and errors, and would depend
  on unstable internal APIs. Those cases and history-reader parity remain open.
- An open-transaction regression compared KafkaJS admin offset lookups with a locally
  built Confluent fork on Kafka 4.0.0, Node 24/Linux glibc arm64. Although a separate
  `readUncommitted` consumer read two records, both clients' default offset lookup
  returned an upper bound of `0` until the transaction ended. For a future timestamp,
  the native lookup returned `-1`, while KafkaJS returned `0`; the range resolver
  currently treats a negative result as the captured upper bound. The KafkaJS-only
  test also passed on Node 22/24 and with SCRAM/TLS on Node 22. This comparison does
  not by itself establish parity for concurrent writes, other errors, timeout behavior,
  or the actual published native dependency.
- Production offset lookups now use KafkaJS admin Metadata and ListOffsets without joining
  a group or creating topics. Timestamp results are bounded to the initial high offset so
  concurrent appends cannot extend the snapshot or move a last-N window past it. KafkaJS
  returns the high offset rather than `-1` for a timestamp without a match. Lookups use the
  configured per-request timeout (10 seconds by default) and no automatic retries; unlike
  the old native implementation, disconnect errors are surfaced. Focused Kafka 4.0.0
  tests passed on Node 22/24 with SCRAM-SHA-512/TLS and an explicit topic Describe denial,
  and on plaintext Node 22/24. Tests covered multiple and empty partitions, time windows,
  missing topics, no group creation, open transactions and concurrent-snapshot normalization.
  An unresponsive broker timeout and cleanup failures were also tested. History and redrive
  integration tests passed on Node 24 using a local Confluent fork and mock cluster. The
  Node-RED history time-range flow also passed against Kafka 4.0.0 with SCRAM/TLS on Node 22
  Alpine and Node 24 Debian, using a local fork and test-only loader. These checks do not
  qualify broker failover, the final native dependency or staging; record reads remain native.
- With `KAFKAJS_SPIKE_LOAD=1`, the direct-client 10-second saturated test uses one
  partition, 256 concurrent individual sends, idempotence and `acks=all`. On Node 24
  without TLS, it recorded 42,033 and 43,930 ACKs within the window with maximum
  one and five in-flight requests respectively, below the 97,000 threshold. It is
  not the Node-RED load harness and did not offer all 100,000 records, so this is not
  a like-for-like benchmark against the palette's mock-cluster results. Separately,
  explicit batches of 256 delivered 100,000 records in 1.91 seconds on one secure
  Node 24 run; this does not establish per-message ACK semantics, realistic offered
  load or 10,000 msg/s for the palette.
- The actual Node-RED JSON load harness was also run against the same isolated single
  broker, one partition, idempotence and `acks=all`. With individual sends on Node 24,
  it offered 100,000, acknowledged 23,208 within 10 seconds, and rejected 66,534 at the
  palette queue; it failed the gate. A separate experimental adapter batches up to 256
  records for one known single-partition topic. Its focused tests verify that per-record
  promises wait for the broker, errors reach all records, offsets are calculated exactly,
  and shutdown waits for the batch. A real-broker test also checked the returned offsets,
  keys, values and headers, including over SCRAM/TLS. With batching, one run each on Node 22 and 24
  acknowledged 98,869 and 99,274 respectively within the window, with all 100,000
  accounted for and no queue rejections. Some generator sends occurred after the window,
  and this is not a like-for-like comparison to the native mock cluster or proof of a
  general multi-topic/multi-partition batch implementation.
  Reproduce with `KAFKAJS_SPIKE_PALETTE_LOAD=1 KAFKAJS_SPIKE_BATCH=1 sh test/spike/run-kafkajs-broker.sh`.
- In the same single-partition setup, the Node-RED Protobuf harness offered and delivered
  150,000 valid records on each Node version, with 149,433 (Node 22) and 149,303 (Node 24)
  acknowledged within 15 seconds, no queue rejections and one mock Registry request each.
  All 150,000 invalid inputs in each run produced serialization errors without adding Kafka
  records; at least 145,500 errors completed inside the window. Broker high watermarks were
  checked. These are short local runs, not the full soak, and the Registry was a local HTTP
  fake. Reproduce with `KAFKAJS_SPIKE_SUITE=load KAFKAJS_SPIKE_PROTO_LOAD=1 KAFKAJS_SPIKE_BATCH=1 sh test/spike/run-kafkajs-broker.sh`.
- The bounded producer in `lib/client/batch-producer.js` is now wired into the production
  KafkaJS producer; consumer, group admin and history record reads still use the Confluent client, so this
  is not a completed migration. The core admits multi-record requests atomically against record and
  estimated-byte bounds, including active requests. Defaults are 10,000 records,
  32 MiB retained record estimates and chunks of at most 256 records / 1 MiB.
  Estimates include topic, key, value and headers with per-record/header overhead;
  they are not exact Kafka wire sizes or a process RSS limit. Message/header objects
  and header arrays are snapshotted, but callers must not mutate supplied Buffers.
  Chunks preserve per-partition FIFO, support multiple topics and partitions, and
  drain accepted work before disconnecting. Acknowledged results require matching
  topic/partition metadata and a decimal string base offset, with per-record offsets
  calculated using BigInt. With `acks=0`, no acknowledged offset is claimed.
  Failures reject affected records explicitly; a multi-record request can partially
  succeed before rejecting and must not be blindly replayed. Metadata is cached for
  30 seconds with at most 128 topics; a newly requested explicit partition or send
  failure invalidates the relevant entry.
- The candidate's 12 focused unit cases passed on Node 22 and 24, including
  partial-failure capacity accounting, header snapshots, invalid ACK metadata,
  partition additions and concurrent draining disconnect. Real Kafka 4 tests passed
  on both runtimes over plaintext and SCRAM-SHA-512/TLS: each run seeded eight
  records and verified 600 further records across two topics and four partitions
  per topic, including empty/Unicode/binary keys, headers, exact nonzero offsets,
  DefaultPartitioner selection, explicit partitions and immediate disconnect.
  Reproduce with `KAFKAJS_SPIKE_SUITE=producer KAFKAJS_SPIKE_NODE=22 sh test/spike/run-kafkajs-broker.sh`;
  use Node 24 and/or `run-kafkajs-secure.sh` for the other combinations.
  Final regression checks passed 91/91 unit tests on each runtime, editor and
  descriptor checks, all 71 requirement identifiers and the 75-file package check.
- General-batching JSON/Protobuf acceptance now passes in two consecutive complete
  Node 24 runs and one complete Node 22 run, with unchanged thresholds (97,000 JSON
  ACKs in 10 seconds; 145,500 valid Protobuf ACKs in 15 seconds), 150,000 records
  accounted for, no queue rejections, and broker high-watermark/invalid-input checks:
  - Node 24 run 1: JSON 98,804; valid Protobuf 149,084; invalid Protobuf 149,058
    serialization errors completed in-window.
  - Node 24 run 2: JSON 99,058; valid Protobuf 148,896; invalid Protobuf 149,046
    completed in-window.
  - Node 22: JSON 98,915; valid Protobuf 149,331; invalid Protobuf 148,859
    completed in-window.
  Both Node 24 runs used a sequential, single-broker suite; Node 22 also passed the
  same complete suite. All valid Protobuf runs made one local fake Registry request,
  and invalid inputs left Kafka offsets unchanged. The two successful Node 24
  Protobuf-only runs before the complete suites also passed (148,985 and 149,294
  valid ACKs in-window); a third isolated run passed with 149,165 valid ACKs and
  149,233 invalid serialization errors in-window. Failures earlier in this session occurred during shared-host
  load averages above 200, with long event-loop/GC stalls; a narrow-batching control
  also failed under that contention. These observations strongly suggest environmental
  contention affected those runs but do not prove causation. Limits and thresholds
  were not relaxed. Reproduce the full sequential suite with
  `KAFKAJS_SPIKE_SUITE=load KAFKAJS_SPIKE_BATCH=general KAFKAJS_SPIKE_PROTO_LOAD=1 KAFKAJS_SPIKE_NODE=24 sh test/spike/run-kafkajs-broker.sh`;
  use `KAFKAJS_SPIKE_TEST_PATTERN='Protobuf Node-RED load'` to isolate the Protobuf
  parent test.
- Node 24 emitted `TimeoutNegativeWarning` in KafkaJS's request queue. In KafkaJS
  2.2.4, `scheduleCheckPendingRequests` schedules a negative delay when the queue
  is empty and no throttle is active; Node clamps it to 1 ms, and the timer schedules
  itself again until the queue is destroyed. `node --test test/spike/kafkajs-idle-queue.test.js`
  reproduced repeated idle checks on Node 22 and 24 and confirmed they stop after destroy.
  A local one-second-per-case measurement with warnings suppressed and event-loop
  monitoring enabled recorded CPU time of 5/45/90/58 ms on Node 22 and
  5/53/42/101 ms on Node 24 for 0/1/10/100 idle queues, respectively.
  A repeat recorded 4/21/61/52 ms on Node 22 and 4/23/22/59 ms on Node 24; both
  runtimes made 80 empty-queue checks in 100 ms. These short, noisy isolated
  measurements include monitoring overhead, are not a production benchmark and
  show no reliable scaling trend. Reproduce with
  `NODE_NO_WARNINGS=1 node --test test/spike/kafkajs-idle-queue.test.js`.
  The published latest stable remains KafkaJS 2.2.4; inspection of the 2.3.0-beta.3
  package and current upstream `master` found the same empty-queue scheduling logic.
  There is no dependency upgrade that removes this behavior. Fixing it requires an
  upstream change or a maintained fork/patch; no global timer monkey-patch is used.
  Long soak, broad crash/rebalance recovery, DLQ/redrive, real Schema Registry,
  multi-partition load/failure soak, full palette integration and staging remain
  unverified on KafkaJS.

The secure and optional load commands currently exit nonzero when the parity
assertions fail; these failures are recorded rather than hidden.

## Local load verification

With Node.js 22 and the linked kit limiter optimization, the default concurrency 256 and
`maxQueue: 10000` passed the JSON 10-second acceptance run and five consecutive Protobuf
15-second runs. JSON delivered all 100,000 records; each Protobuf run delivered all 150,000 valid
records with zero queue rejections, and reported all 150,000 invalid inputs as serialization errors.
Protobuf ACK throughput within the window ranged from 9,711 to 9,967 msg/s (median 9,956), passing
the existing 97% tolerance. Heap checks passed and each valid run made one registry request.

These are local mock-cluster results, not cloud or production-cluster certification. The limiter
now shares one abort listener per queued signal rather than registering one per message; FIFO,
queued cancellation and active-task behavior are preserved. The corrected acceptance excludes
post-window drain from throughput. Full-length soaks with published kits 1.3.0 and 1.4.0 passed
as recorded below; validate the real staging flow before stable release.

A subsequent isolated clean install of published kit 1.3.0 passed all 66 unit tests, package/editor/
descriptor/requirement checks, and the JSON and Protobuf load tests. Window throughput was
9,947 ACK/s for JSON and 9,933 ACK/s for Protobuf, with all offered records accounted for and zero
queue rejections. This confirms the short-run results no longer depend on the local kit link;
the failed full-length runs and the subsequent pass are recorded below. Staging checks remain pending.

An isolated clean install of published kit 1.4.0 subsequently passed all 67 unit tests, package
checks, strict trace integration and short JSON/Protobuf load acceptance. Both load runs delivered
all offered records with zero queue rejections; within-window ACK rates were 9,938 and 9,942 msg/s
respectively. The 1.4.0 full-length result is recorded below.

Local Apache Kafka 3.9.1 (not the mock cluster), with SCRAM-SHA-512, certificate verification
and explicit ACLs, passes all four real-broker tests: round trip, Stable/Empty group states,
mixed-client group protocol rejection and timestamp history lookup. The history test confirmed
the additional Describe ACL above; producer/consumer access does not require superuser privileges.
The temporary broker and certificates were removed after validation. This does not replace
verification against the actual staging cluster, its network and its production ACLs.

### Full-length soak: failed

The subsequent 30-minute valid Protobuf run with published kit 1.3.0 offered 18,000,000 records,
delivered 17,027,687 and rejected 972,313 (5.4%) with `INPUT_QUEUE_FULL`. There were no other input
errors; output accounting and the rejection metric agreed exactly, so no records disappeared
from the test's accounting. Window ACK throughput was 9,459 msg/s, below the 9,700 msg/s threshold.
Maximum event-loop delay was 17.1 seconds and maximum successful-record latency was 40.7 seconds.

These measurements do not establish whether the long stalls came from the runtime or the shared
host. The drift-compensated generator catches up after timer delays, which can produce bursts
larger than the bounded queue. Diagnose the stalls before attributing the result to steady-state
Kafka capacity; do not raise the queue limit or relax acceptance to hide rejections.
The test stopped at the valid-input rejection assertion: the 30-minute invalid-input phase,
registry-request bound and heap acceptance were not evaluated in this run.

A subsequent investigation found and fixed a load-test metric parsing bug: queue samples and the
settling check had included the cumulative rejection counter because its name shares the gauge's
prefix. The original offered/produced/rejected totals and ACK-window measurements are unaffected,
and the failed soak remains failed. Diagnostics now include generator bursts, GC pauses, process
resource usage and the worst one-second rejection intervals.

On the shared 16 GiB host, approximately 20 GiB of swap was in use and swap I/O was active during
the investigation. A further 3-minute run rejected 17,927 of 1,800,000 records. In a separate
60-second run, 58,387 of 600,000 were rejected; queue samples reached the 10,000 limit, the
largest generator tick contained 11,529 records, and the maximum observed GC pause was 795 ms.
This is evidence of stalls and memory pressure, not proof of their root cause. A 15-second
JSON/Protobuf regression subsequently passed, but does not replace a full-length soak on a
quiet, adequately provisioned runner and a staging soak.

The full-length rerun with the corrected gauge and published kit 1.3.0 also failed: of 18,000,000
valid messages offered, 17,635,095 were delivered and 364,905 (2.03%) were rejected by the input
queue. All records were accounted for and the rejection counter agreed with the output. The
within-window ACK rate was 9,797 msg/s, above the 9,700 msg/s tolerance, but the separate
zero-rejection criterion failed. The largest generator tick offered 18,627 records, the maximum
event-loop delay was 1.86 s, and the maximum observed GC pause was 1.03 s. These diagnostics
do not establish the cause of the stalls. The valid-input failure stopped the test before the
30-minute invalid-input phase and before the registry-request and heap assertions.

### Full-length soak: subsequent pass

A later local mock-cluster rerun with published kit 1.3.0 passed both 30-minute phases. All
18,000,000 valid records were delivered with zero queue rejections; 17,999,406 were acknowledged
within the window (9,999.67 msg/s). Heap samples went from 46 to 38 MiB and the registry
received six requests. All 18,000,000 invalid records produced serialization errors with zero
queue rejections; heap samples went from 43 to 38 MiB. All accounting and acceptance assertions
passed. The host had no swap in use at the start; this result does not prove why earlier runs
failed or replace a production-like staging soak.

### Full-length soak: kit 1.4.0 pass

The full integration suite was rerun with the registry-installed kit 1.4.0 under Node.js 22.
Both 30-minute Protobuf phases passed: all 18,000,000 valid records were delivered with zero
queue rejections, and 17,999,161 were acknowledged within the load window (9,999.53 msg/s).
The Registry received six requests; heap samples went from 46 to 38 MiB. All 18,000,000 invalid
records produced `KAFKA_SERIALIZE_ERROR` with zero queue rejections; heap samples went from
43 to 38 MiB. The suite finished with 18 passed, 0 failed and 4 real-cluster tests skipped
because staging broker settings were not supplied. This is a local mock-cluster result, not a
staging certification.

### Fork candidate: Node 24 container check

An isolated Node-RED 5 Alpine arm64 container using the locally built fork passed all 71 unit
tests and 17 mock-cluster integration tests, including strict trace propagation. The full
integration run nevertheless failed the 15-second Protobuf load acceptance: 622 of 150,000
valid messages were rejected with `INPUT_QUEUE_FULL`. JSON passed with 100,000 delivered and
zero rejections. An immediate isolated rerun of the same Protobuf test passed both valid and
invalid phases, with 150,000 records accounted for in each and zero queue rejections.
The failed full-suite result is not erased by the rerun, and its cause is not established.
The full mock acceptance and a production-like soak with the distributed fork remain release
gates. The seven real-broker tests skipped in the mock run passed separately, as described above.

### Local revalidation: 2026-12-08

The integration suite passed on Node.js 22: 18 passed and 7 real-broker
checks skipped because staging settings were not supplied. The 10-second JSON load phase
delivered all 100,000 records with no queue rejections (9,926.5 within-window ACK/s); the
15-second Protobuf phase delivered all 150,000 valid records with no queue rejections (9,941.8
within-window ACK/s), and all 150,000 invalid payloads failed as `KAFKA_SERIALIZE_ERROR`.
Unit tests passed 79/79 on Node 22 and 24; editor, migration descriptor, package and requirement
checks passed. This is a short local mock-cluster validation, not staging or a 30-minute soak.
This run predates the full KafkaJS migration and does not qualify the current history/admin paths.

The installer-candidate audit above predates the KafkaJS migration. Since the native client is
development-only, its installer advisories are not in the production dependency graph. Re-run
`npm audit --omit=dev --audit-level=high` and the packed-tarball install before publication;
development dependency advisories still require separate review.
