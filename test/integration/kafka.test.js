'use strict';

/**
 * Acceptance criteria of spec section 10 (and sections 13-15) against real clients.
 *
 * Kafka is a librdkafka mock cluster (mock-cluster.js) reached over TCP by @confluentinc/kafka-javascript
 * and KafkaJS. Idempotence is disabled in this fixture because its controller metadata is incomplete;
 * the production KafkaJS producer's idempotent path is covered against real Kafka in test/spike/.
 * Schema Registry is the
 * in-memory registry over real HTTP. Criteria that need SASL, TLS, DescribeGroups or a real group
 * coordinator protocol check run in real-broker.test.js against a real cluster.
 *
 *   npm run test:integration
 *
 * Load and soak durations are scaled down by default; set REDKERN_IT_SOAK_MS=1800000 and
 * REDKERN_IT_REDRIVE_N=10000 for the full spec values. REDKERN_IT_PRODUCER_CONCURRENCY overrides
 * the producer concurrency for controlled capacity comparisons (default 256).
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { fork } = require('node:child_process');
const { once, EventEmitter } = require('node:events');
const helper = require('node-red-node-test-helper');
const testing = require('../../testing.js');
const { createClient } = require('../../lib/client/index.js');
const { buildDlqMessage } = require('../../lib/dlq.js');
const { startCluster, startRegistry, startWorker, waitFor, sleep } = require('./harness.js');

helper.init(require.resolve('node-red'));

const SOAK_MS = Number(process.env.REDKERN_IT_SOAK_MS) || 15000;
const REDRIVE_N = Number(process.env.REDKERN_IT_REDRIVE_N) || 300;
const RATE_TARGET = Number(process.env.REDKERN_IT_RATE) || 10000;
const PRODUCER_CONCURRENCY = Number(process.env.REDKERN_IT_PRODUCER_CONCURRENCY) || 256;

const NODES = ['broker', 'registry', 'consumer', 'producer', 'ack', 'history-reader', 'dlq', 'redrive']
  .map((name) => require(`../../nodes/redkern-kafka-${name}.js`));

const PROTO = `syntax = "proto3";
package uklon.rides;
message RideCreated {
  string ride_id = 1;
  int64 driver_id = 2;
  message Point { double lat = 1; double lng = 2; }
  Point pickup = 3;
  repeated string tags = 4;
}`;

let cluster;
let registry;

test.before(async () => {
  cluster = await startCluster();
  registry = await startRegistry();
});

test.after(async () => {
  await registry?.stop().catch(() => {});
  await cluster?.stop();
});

test.afterEach(async () => {
  await helper.unload();
  testing.uninstall(null);
});

function broker(extra = {}) {
  return { id: 'b1', type: 'redkern-kafka-broker', brokers: cluster.bootstrap, saslMechanism: 'none', idempotent: false, sessionTimeoutMs: 6000, statisticsIntervalMs: 0, ...extra };
}

function load(flow, credentials = {}) {
  const tab = [{ id: 'f', type: 'tab', label: 'it' }];
  return new Promise((resolve, reject) => {
    try { helper.load(NODES, [...tab, ...flow], credentials, resolve); } catch (error) { reject(error); }
  });
}

function collect(id) {
  const messages = [];
  helper.getNode(id).on('input', (msg) => messages.push(msg));
  return messages;
}

function values(count, prefix = '') {
  return Array.from({ length: count }, (_, index) => ({ key: `k${index}`, value: `${prefix}${index}` }));
}

function metricValue(text, pattern) {
  const line = text.split('\n').find((item) => pattern.test(item));
  return line === undefined ? undefined : Number(line.split(' ').pop());
}

// ---------------------------------------------------------------------------------------------------

test('KFK-ARCH-4: KafkaJS is the runtime client; the native mock helper is test-only', () => {
  const manifest = require('../../package.json');
  assert.equal(typeof require('kafkajs').Kafka, 'function');
  assert.ok(manifest.dependencies.kafkajs);
  assert.equal(manifest.dependencies['@confluentinc/kafka-javascript'], undefined);
  assert.equal(manifest.devDependencies['@confluentinc/kafka-javascript'], '1.11.0');
});

test('KFK-CON-9: consumer, history and redrive read mixed librdkafka batches without producer nodes', { timeout: 120000 }, async () => {
  const { CompressionCodecs, CompressionTypes } = require('kafkajs');
  const topic = await cluster.createTopic('it-mixed-codecs-dlq');
  const target = await cluster.createTopic('it-mixed-codecs-target');
  const codecs = ['none', 'gzip', 'snappy', 'lz4'];
  const expected = codecs.map((codec) => `${codec}-${'x'.repeat(4096)}`);
  for (let index = 0; index < codecs.length; index += 1) {
    const message = buildDlqMessage({ value: Buffer.from(expected[index]) }, {
      topic: target, partition: 0, offset: String(index), group: 'g', reason: 'flow', error: 'test'
    });
    await cluster.produceWithCodec(topic, [{ ...message, partition: 0 }], codecs[index]);
  }

  const original = new Map();
  const decoded = { gzip: 0, snappy: 0, lz4: 0 };
  for (const [name, type] of [['gzip', CompressionTypes.GZIP], ['snappy', CompressionTypes.Snappy], ['lz4', CompressionTypes.LZ4]]) {
    const factory = CompressionCodecs[type];
    original.set(type, factory);
    CompressionCodecs[type] = () => {
      const codec = factory();
      return { ...codec, async decompress(buffer) { decoded[name] += 1; return codec.decompress(buffer); } };
    };
  }
  const crashes = [];
  testing.install(null, {
    kafka: {
      createClient(config) {
        const client = createClient(config);
        const consumer = client.consumer;
        client.consumer = (options) => consumer({
          ...options,
          error_cb(error, state) {
            crashes.push(error);
            options.error_cb?.(error, state);
          }
        });
        return client;
      }
    }
  });
  try {
    await load([
      broker(),
      { id: 'mixed-c', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-mixed-codecs', fromBeginning: true, ackMode: 'manual', commitIntervalMs: 200, valueFormat: 'string', wires: [['mixed-out'], []] },
      { id: 'mixed-ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'mixed-h', type: 'redkern-kafka-history-reader', z: 'f', broker: 'b1', topic, partitions: '0', fromOffset: '0', maxMessages: 10, valueFormat: 'string', wires: [['mixed-history']] },
      { id: 'mixed-r', type: 'redkern-kafka-redrive', z: 'f', broker: 'b1', dlqTopic: topic, ratePerSec: 100, maxRedrives: 3, wires: [['mixed-redrive']] },
      { id: 'mixed-out', type: 'helper', z: 'f' },
      { id: 'mixed-history', type: 'helper', z: 'f' },
      { id: 'mixed-redrive', type: 'helper', z: 'f' }
    ]);
    const out = collect('mixed-out');
    const history = collect('mixed-history');
    const redrive = collect('mixed-redrive');
    await waitFor(() => out.length === expected.length || crashes.length, { timeout: 30000 });
    assert.deepEqual(crashes, []);
    assert.deepEqual(out.map((msg) => msg.payload), expected);
    for (const msg of out) helper.getNode('mixed-ack').receive(msg);
    await waitFor(async () => (await cluster.committed('it-mixed-codecs', topic))[0] === '4', { timeout: 30000 });
    for (const name of ['gzip', 'snappy', 'lz4']) assert.ok(decoded[name] > 0, `consumer decoded ${name}`);

    const afterConsumer = { ...decoded };
    helper.getNode('mixed-h').receive({});
    await waitFor(() => history.length === 1, { timeout: 30000 });
    assert.deepEqual(history[0].payload.map((record) => record.value), expected);
    for (const name of ['gzip', 'snappy', 'lz4']) assert.ok(decoded[name] > afterConsumer[name], `history decoded ${name}`);
    const afterHistory = { ...decoded };
    helper.getNode('mixed-r').receive({ payload: {} });
    await waitFor(() => redrive.length === 1, { timeout: 30000 });
    assert.equal(redrive[0].payload.redriven, 4);
    assert.equal(redrive[0].payload.failed, 0);
    const returned = await cluster.readAll(target);
    assert.deepEqual(returned.map((record) => record.value.toString()).sort(), [...expected].sort());
    for (const name of ['gzip', 'snappy', 'lz4']) assert.ok(decoded[name] > afterHistory[name], `redrive decoded ${name}`);
    assert.deepEqual(crashes, []);
  } finally {
    for (const [type, factory] of original) CompressionCodecs[type] = factory;
  }
});

test('manual ack: kill the process mid-processing, nothing lost after restart', { timeout: 120000 }, async () => {
  const topic = await cluster.createTopic('it-kill');
  await cluster.produce(topic, values(400));
  const options = { bootstrap: cluster.bootstrap, topic, groupId: 'it-kill', ackDelayMs: 3, maxInFlight: 50 };
  const first = startWorker(options);
  await first.waitFor((events) => events.filter((event) => event.type === 'processed').length >= 150);
  await first.kill('SIGKILL');
  const second = startWorker(options);
  const seen = () => new Set([...first.processed(), ...second.processed()].map((event) => event.value));
  await second.waitFor(() => seen().size === 400, 90000);
  assert.equal(seen().size, 400, 'every record was processed by one of the instances');
  assert.ok(second.processed().length > 0);
  await waitFor(async () => Object.values(await cluster.committed('it-kill', topic)).reduce((sum, value) => sum + Number(value), 0) === 400, { timeout: 30000 });
  await second.stop();
});

test('two instances with one groupId: records split, no duplicates in steady state', { timeout: 120000 }, async () => {
  const topic = await cluster.createTopic('it-pair');
  const options = { bootstrap: cluster.bootstrap, topic, groupId: 'it-pair', ackDelayMs: 0 };
  const a = startWorker(options);
  const b = startWorker(options);
  try {
    await Promise.all([a.waitFor((e) => e.some((x) => x.type === 'ready')), b.waitFor((e) => e.some((x) => x.type === 'ready'))]);
    // Warm up until both members own partitions: the rebalance is over once each has processed something.
    let round = 0;
    while (!(a.processed().length && b.processed().length)) {
      await cluster.produce(topic, values(8, `warm${round}-`).map((message, index) => ({ ...message, partition: index % 4 })));
      round += 1;
      await sleep(500);
      if (round > 120) throw new Error('the group did not settle');
    }
    await sleep(2000);
    await cluster.produce(topic, values(400, 'steady-').map((message, index) => ({ ...message, partition: index % 4 })));
    const steady = () => [...a.processed(), ...b.processed()].filter((event) => String(event.value).startsWith('steady-'));
    await waitFor(() => new Set(steady().map((event) => event.value)).size === 400, { timeout: 60000 });
    await sleep(500);
    const list = steady().map((event) => event.value);
    assert.equal(list.length, 400, `no duplicates in steady state (${list.length - new Set(list).size} duplicates)`);
    assert.ok(a.processed().some((event) => String(event.value).startsWith('steady-')), 'instance A got a share');
    assert.ok(b.processed().some((event) => String(event.value).startsWith('steady-')), 'instance B got a share');
  } finally {
    await Promise.all([a.stop(), b.stop()]);
  }
});

test('flows.json export contains no secret; ${VAR} brokers resolve in a real Node-RED runtime (KFK-SEC-1, KFK-CON-7)', { timeout: 90000 }, async () => {
  const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'redkern-kafka-it-'));
  const topic = await cluster.createTopic('it-runtime');
  await cluster.produce(topic, values(5));
  const child = fork(path.join(__dirname, 'runtime.js'), [JSON.stringify({ userDir, bootstrap: cluster.bootstrap, topic })], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  const [result] = await once(child, 'message');
  await once(child, 'exit');
  assert.equal(result.error, undefined, result.error);
  assert.deepEqual(result.missingTypes, [], 'every palette type registered in a real runtime');
  const flows = fs.readFileSync(path.join(userDir, 'flows.json'), 'utf8');
  const creds = fs.readFileSync(path.join(userDir, 'flows_cred.json'), 'utf8');
  for (const secret of result.secrets) {
    assert.equal(flows.includes(secret), false, 'secret in flows.json');
    assert.equal(result.exported.includes(secret), false, 'secret in the flow export');
  }
  assert.ok(creds.length > 2, 'secrets are kept in the Node-RED credential store');
  assert.match(flows, /\$\{KAFKA_BROKERS\}/, 'the flow keeps the variable, not the value');
  assert.equal(Object.values(await cluster.committed('it-runtime', topic)).reduce((sum, value) => sum + Math.max(0, Number(value)), 0), 5, 'consumer connected through ${KAFKA_BROKERS}');
  fs.rmSync(userDir, { recursive: true, force: true });
});

test('maxInFlight reached: consumption stops, memory stable, resumes at 80% (KFK-ACK-4)', { timeout: 90000 }, async () => {
  const topic = await cluster.createTopic('it-mif');
  await cluster.produce(topic, values(3000));
  await load([
    broker(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-mif', fromBeginning: true, ackMode: 'manual', maxInFlight: 100, commitIntervalMs: 200, valueFormat: 'string', wires: [['out'], []] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }
  ]);
  const out = collect('out');
  await waitFor(() => out.length >= 100);
  const heapBefore = process.memoryUsage().heapUsed;
  await sleep(3000);
  assert.ok(out.length <= 110, `paused at the limit, got ${out.length}`);
  assert.equal(metricValue(testing.metricsText(), /^redkern_kafka_paused\{group="it-mif",reason="max_in_flight"\}/), 1);
  assert.ok(process.memoryUsage().heapUsed - heapBefore < 32 * 1024 * 1024, 'heap stays flat while paused');
  let acked = 0;
  while (acked < 3000) {
    const batch = out.slice(acked);
    for (const msg of batch) helper.getNode('ack').receive(msg);
    acked += batch.length;
    if (acked < 3000) await waitFor(() => out.length > acked, { timeout: 20000 });
  }
  await waitFor(async () => Object.values(await cluster.committed('it-mif', topic)).reduce((sum, value) => sum + Number(value), 0) === 3000, { timeout: 20000 });
});

test('rebalance under load: RoundRobin reassignment commits no foreign partitions (KFK-ACK-5, KFK-CON-8)', { timeout: 120000 }, async () => {
  const topic = await cluster.createTopic('it-rebalance');
  const violations = [];
  const revokes = [];
  const assigns = [];
  testing.install(null, {
    kafka: {
      createClient(config) {
        const client = createClient(config);
        const makeConsumer = client.consumer;
        client.consumer = (extra) => {
          const userRebalance = extra.rebalance_cb;
          const owned = new Set();
          const wrapped = {
            ...extra,
            rebalance_cb: async (error, assignment, fns) => {
              const keys = assignment.map((item) => `${item.topic}:${item.partition}`);
              if (error.code === -175) {
                assigns.push(assignment.map((item) => item.partition));
                const result = await userRebalance(error, assignment, fns);
                for (const key of keys) owned.add(key);
                return result;
              }
              revokes.push(assignment.map((item) => item.partition));
              const result = await userRebalance(error, assignment, fns);
              for (const key of keys) owned.delete(key);
              return result;
            }
          };
          const consumer = makeConsumer(wrapped);
          const commit = consumer.commitOffsets.bind(consumer);
          consumer.commitOffsets = async (list) => {
            for (const item of list) if (!owned.has(`${item.topic}:${item.partition}`)) violations.push(item);
            return commit(list);
          };
          return consumer;
        };
        return client;
      }
    }
  });
  await load([
    broker(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-rebalance', fromBeginning: true, ackMode: 'manual', commitIntervalMs: 100, valueFormat: 'string', wires: [['out'], []] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }
  ]);
  const out = collect('out');
  helper.getNode('out').on('input', (msg) => setTimeout(() => helper.getNode('ack').receive(msg), 2));
  await waitFor(() => assigns.flat().length === 4, { timeout: 30000 });
  let other;
  let produced = 0;
  // Keep producing until the second member has joined and taken its share, then a bit longer.
  for (let round = 0, extra = 0; round < 400 && extra < 15; round += 1) {
    await cluster.produce(topic, values(50, `r${round}-`));
    produced += 50;
    if (round === 5) other = startWorker({ bootstrap: cluster.bootstrap, topic, groupId: 'it-rebalance', ackDelayMs: 2 });
    if (other?.processed().length) extra += 1;
    await sleep(100);
  }
  const seen = () => new Set([...out.map((msg) => msg.payload), ...other.processed().map((event) => event.value)]);
  await waitFor(() => seen().size === produced, { timeout: 60000 });
  await other.stop();
  assert.deepEqual(violations, [], 'commits only for partitions the member owned at commit time');
  assert.ok(revokes.length > 0, 'the second member triggered a revoke');
  assert.ok(assigns.length > 1, 'the second member triggered a reassignment');
});

test('Protobuf round trip through Registry with Confluent wire framing (KFK-PRD-1, KFK-ARCH-7)', { timeout: 60000 }, async () => {
  const topic = await cluster.createTopic('it-proto');
  const schemaId = registry.registry.register(`${topic}-value`, PROTO, 'PROTOBUF');
  const payload = { rideId: 'r1', driverId: 1234567, pickup: { lat: 50.45, lng: 30.52 }, tags: ['a', 'b'] };
  await load([
    broker(),
    { id: 'r1', type: 'redkern-kafka-registry', url: registry.url },
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', registry: 'r1', topic, valueFormat: 'protobuf', protoKeepCase: false, wires: [['sent']] },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', registry: 'r1', topics: topic, groupId: 'it-proto', fromBeginning: true, ackMode: 'auto', valueFormat: 'registry', protoKeepCase: false, wires: [['out'], ['bad']] },
    { id: 'sent', type: 'helper', z: 'f' },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);
  const out = collect('out');
  const bad = collect('bad');
  const sent = collect('sent');
  await sleep(1500);
  helper.getNode('p1').receive({ payload, key: 'new' });
  await waitFor(() => sent.length === 1 && out.length === 1, { timeout: 30000 });
  assert.deepEqual(bad, []);
  for (const msg of out) {
    assert.equal(msg.payload.rideId, 'r1');
    assert.equal(msg.payload.driverId, '1234567', 'int64 decoded as a string');
    assert.equal(msg.payload.pickup.lng, 30.52);
  }
  const records = await cluster.readAll(topic);
  const byKey = Object.fromEntries(records.map((record) => [record.key.toString(), record.value]));
  assert.equal(byKey.new[0], 0, 'Confluent magic byte');
  assert.equal(byKey.new.readUInt32BE(1), schemaId);
});

test('ACK timeout: block pauses with a red status; dlq writes and advances the commit (KFK-ACK-7, KFK-DLQ-1)', { timeout: 60000 }, async () => {
  const blockTopic = await cluster.createTopic('it-ackto-block');
  const dlqTopic = await cluster.createTopic('it-ackto-dlq');
  await cluster.createTopic('it-ackto-dlq.dlq');
  await cluster.produce(blockTopic, [{ key: 'b', value: '{}', partition: 0 }]);
  await cluster.produce(dlqTopic, [{ key: 'd', value: '{"x":1}', partition: 0, headers: { h: 'v' } }]);
  await load([
    broker(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: blockTopic, groupId: 'it-ackto-block', fromBeginning: true, ackMode: 'manual', ackTimeoutMs: 1000, commitIntervalMs: 200, wires: [[], []] },
    { id: 'c2', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: dlqTopic, groupId: 'it-ackto-dlq', fromBeginning: true, ackMode: 'manual', ackTimeoutMs: 1000, commitIntervalMs: 200, onAckTimeout: 'dlq', dlqTopic: 'it-ackto-dlq.dlq', wires: [[], []] }
  ]);
  const statuses = [];
  helper.getNode('c1').on('call:status', (call) => statuses.push(call.args[0]));
  await waitFor(() => statuses.some((status) => status.fill === 'red' && /ack timeout/.test(status.text)), { timeout: 20000 });
  assert.equal(metricValue(testing.metricsText(), /^redkern_kafka_paused\{group="it-ackto-block",reason="ack_timeout"\}/), 1);
  await waitFor(async () => (await cluster.committed('it-ackto-dlq', dlqTopic))[0] === '1', { timeout: 20000 });
  const dead = await cluster.readAll('it-ackto-dlq.dlq');
  assert.equal(dead.length, 1);
  assert.equal(dead[0].value.toString(), '{"x":1}');
  assert.equal(dead[0].headers['redkern-dlq-reason'].toString(), 'ack-timeout');
  assert.equal(dead[0].headers.h.toString(), 'v');
  assert.ok(Number((await cluster.committed('it-ackto-block', blockTopic))[0]) < 1, 'block keeps the commit where it is');
});

function runLoad(options) {
  const child = fork(path.join(__dirname, 'load.js'), [JSON.stringify({
    bootstrap: cluster.bootstrap, concurrency: PRODUCER_CONCURRENCY,
    forceGc: process.env.REDKERN_IT_FORCE_GC !== '0', ...options
  })], { execArgv: ['--expose-gc'], stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  return new Promise((resolve, reject) => {
    child.on('message', (result) => (result.error ? reject(new Error(result.error)) : resolve(result)));
    child.on('exit', (code) => { if (code) reject(new Error(`load child exited with ${code}`)); });
  });
}

function flatHeap(samples) {
  // Compare the first and last third: a leak shows as steady growth, GC noise does not.
  const third = Math.max(1, Math.floor(samples.length / 3));
  const head = Math.max(...samples.slice(0, third));
  const tail = Math.min(...samples.slice(-third));
  return { head, tail, grew: tail - head };
}

function assertLoadAccounting(result, expectedOffered) {
  const metricErrors = result.serializeErrors + Object.values(result.errorCodes).reduce((sum, value) => sum + value, 0);
  assert.equal(result.offered, expectedOffered, 'generator offered the expected number of records');
  assert.equal(result.observedProduced, result.produced, 'success output agrees with broker-acknowledged metrics');
  assert.equal(result.inputErrors, metricErrors, `all producer errors are reflected in metrics; error output: ${JSON.stringify(result.errorOutputCounts)}`);
  assert.equal(result.queueRejections, result.rejected, 'queue rejections are reflected in the palette metric');
  assert.equal(result.handled, result.offered, `offered = produced + input errors + queue rejections; queue rejections: ${result.rejected}`);
}

function diagnoseLoad(t, result) {
  t.diagnostic(`load performance: ${JSON.stringify({
    throughputPerSecond: result.throughputPerSecond, windowProduced: result.windowProduced,
    offeringMs: result.offeringMs, drainMs: result.drainMs, latency: result.latency,
    generator: result.generator, cpuPercent: result.cpuPercent, eventLoop: result.eventLoop,
    gc: result.gc, resourceUsage: result.resourceUsage, worstRejectionIntervals: result.worstRejectionIntervals
  })}`);
}

test(`producer with concurrency ${PRODUCER_CONCURRENCY} sends ${RATE_TARGET} msg/s without queue growth (KFK-PRD-6, KFK-MET-3)`, { timeout: 120000 }, async (t) => {
  const topic = await cluster.createTopic('it-rate');
  const durationMs = 10000;
  const result = await runLoad({ topic, format: 'json', rate: RATE_TARGET, durationMs });
  t.diagnostic(`json accounting: offered=${result.offered}, produced=${result.produced}, inputErrors=${result.inputErrors}, queueRejected=${result.rejected}, errorOutput=${JSON.stringify(result.errorOutputCounts)}`);
  diagnoseLoad(t, result);
  assertLoadAccounting(result, RATE_TARGET * durationMs / 1000);
  assert.deepEqual(result.errorCodes, {}, 'no INPUT_QUEUE_FULL or produce errors');
  assert.equal(result.rejected, 0, 'producer input queue did not reject records');
  assert.ok(result.windowProduced >= RATE_TARGET * (durationMs / 1000) * 0.97, `acknowledged ${result.windowProduced} within ${durationMs / 1000} s, not including drain`);
  const third = Math.floor(result.queue.length / 3);
  const early = Math.max(...result.queue.slice(0, third));
  const late = Math.max(...result.queue.slice(third, 2 * third));
  assert.ok(late <= Math.max(early * 1.5, RATE_TARGET / 10 * 2), `queue does not grow (early max ${early}, late max ${late})`);
  assert.equal(result.queue.at(-1), 0, 'queue drained');
});

test(`Protobuf producer at 10000 msg/s for ${SOAK_MS / 1000} s: registry requests flat, heap stable; invalid payloads only: every message KAFKA_SERIALIZE_ERROR`, { timeout: SOAK_MS * 2 + 120000 }, async (t) => {
  const topic = await cluster.createTopic('it-soak');
  registry.registry.register(`${topic}-value`, PROTO, 'PROTOBUF');
  const before = registry.requests;
  const valid = await runLoad({ topic, format: 'protobuf', registryUrl: registry.url, rate: 10000, durationMs: SOAK_MS });
  const validRequests = registry.requests - before;
  t.diagnostic(`protobuf accounting: offered=${valid.offered}, produced=${valid.produced}, inputErrors=${valid.inputErrors}, queueRejected=${valid.rejected}, errorOutput=${JSON.stringify(valid.errorOutputCounts)}`);
  diagnoseLoad(t, valid);
  assertLoadAccounting(valid, 10000 * SOAK_MS / 1000);
  assert.deepEqual(valid.errorCodes, {});
  assert.equal(valid.serializeErrors, 0);
  assert.equal(valid.rejected, 0, 'valid protobuf input did not overflow the producer queue');
  assert.ok(valid.windowProduced >= 10000 * (SOAK_MS / 1000) * 0.97, `acknowledged ${valid.windowProduced} within the load window, not including drain`);
  // "latest" refreshes in the background every schemaRefreshMs (5 min, KFK-PRD-8): requests grow with
  // time, never with messages.
  const allowedRequests = 2 + Math.floor(SOAK_MS / 300000);
  assert.ok(validRequests <= allowedRequests, `registry requests do not grow with messages (${validRequests} for ${valid.produced} records, allowed ${allowedRequests})`);
  const validHeap = flatHeap(valid.heap);
  t.diagnostic(`valid: ${valid.produced} records, ${validRequests} registry requests, heap ${Math.round(validHeap.head / 1048576)} -> ${Math.round(validHeap.tail / 1048576)} MB`);
  assert.ok(validHeap.grew < 32 * 1048576, `heap stable with valid payloads (${Math.round(validHeap.head / 1048576)} -> ${Math.round(validHeap.tail / 1048576)} MB)`);

  const beforeInvalid = registry.requests;
  const invalid = await runLoad({ topic, format: 'protobuf', registryUrl: registry.url, rate: 10000, durationMs: SOAK_MS, invalid: true });
  t.diagnostic(`invalid protobuf accounting: offered=${invalid.offered}, produced=${invalid.produced}, inputErrors=${invalid.inputErrors}, queueRejected=${invalid.rejected}, errorOutput=${JSON.stringify(invalid.errorOutputCounts)}`);
  diagnoseLoad(t, invalid);
  assertLoadAccounting(invalid, 10000 * SOAK_MS / 1000);
  assert.equal(invalid.produced, 0);
  assert.equal(invalid.rejected, 0, 'invalid protobuf input did not overflow the producer queue');
  assert.ok(invalid.serializeErrors >= 10000 * (SOAK_MS / 1000) * 0.97, `every message ended with KAFKA_SERIALIZE_ERROR (${invalid.serializeErrors})`);
  assert.ok(invalid.windowSerializeErrors >= 10000 * (SOAK_MS / 1000) * 0.97, 'serialization errors are processed within the load window');
  assert.deepEqual(invalid.errorCodes, {}, 'no other error codes');
  assert.ok(registry.requests - beforeInvalid <= allowedRequests, 'invalid payloads cause no registry traffic beyond the refresh');
  const invalidHeap = flatHeap(invalid.heap);
  t.diagnostic(`invalid: ${invalid.serializeErrors} serialize errors, heap ${Math.round(invalidHeap.head / 1048576)} -> ${Math.round(invalidHeap.tail / 1048576)} MB`);
  assert.ok(invalidHeap.grew < 32 * 1048576, `heap stable with invalid payloads (${Math.round(invalidHeap.head / 1048576)} -> ${Math.round(invalidHeap.tail / 1048576)} MB)`);
});

test('Schema Registry down with a warm cache: producer and consumer keep working (KFK-PRD-8)', { timeout: 60000 }, async () => {
  const topic = await cluster.createTopic('it-regdown');
  registry.registry.register(`${topic}-value`, PROTO, 'PROTOBUF');
  await load([
    broker(),
    { id: 'r1', type: 'redkern-kafka-registry', url: registry.url, timeoutMs: 500 },
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', registry: 'r1', topic, valueFormat: 'protobuf', wires: [[]] },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', registry: 'r1', topics: topic, groupId: 'it-regdown', fromBeginning: true, ackMode: 'auto', valueFormat: 'registry', wires: [['out'], ['bad']] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);
  const out = collect('out');
  const bad = collect('bad');
  helper.getNode('p1').receive({ payload: { ride_id: 'warm' } });
  await waitFor(() => out.length === 1, { timeout: 30000 });
  await registry.stop();
  try {
    for (let index = 0; index < 20; index += 1) helper.getNode('p1').receive({ payload: { ride_id: `down${index}` } });
    await waitFor(() => out.length === 21, { timeout: 30000 });
    assert.deepEqual(bad, []);
    assert.deepEqual(out.map((msg) => msg.payload.ride_id).sort(),
      ['warm', ...Array.from({ length: 20 }, (_, index) => `down${index}`)].sort());
  } finally {
    await registry.restart();
  }
});

test('lag metric matches the committed offsets and high watermarks within one statistics interval (KFK-MET-2)', { timeout: 60000 }, async () => {
  const topic = await cluster.createTopic('it-lag');
  for (let partition = 0; partition < 4; partition += 1) await cluster.produce(topic, Array.from({ length: 25 }, (_, index) => ({ value: `${partition}-${index}`, partition })));
  await load([
    broker({ statisticsIntervalMs: 1000 }),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-lag', fromBeginning: true, ackMode: 'manual', commitIntervalMs: 200, valueFormat: 'string', wires: [['out'], []] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }
  ]);
  const out = collect('out');
  await waitFor(() => out.length === 100, { timeout: 30000 });
  for (const msg of out) if (Number(msg.redkern.kafka.offset) < 10) helper.getNode('ack').receive(msg);
  await waitFor(async () => Object.values(await cluster.committed('it-lag', topic)).every((value) => value === '10'), { timeout: 20000 });
  await sleep(2500);
  const high = await cluster.highWatermarks(topic);
  const committed = await cluster.committed('it-lag', topic);
  const text = testing.metricsText();
  for (let partition = 0; partition < 4; partition += 1) {
    const expected = Number(high[partition]) - Number(committed[partition]);
    const actual = metricValue(text, new RegExp(`^redkern_kafka_consumer_lag\\{group="it-lag",topic="${topic}",partition="${partition}"\\}`));
    assert.equal(actual, expected, `lag of partition ${partition}`);
  }
});

test(`redrive ${REDRIVE_N} records at 100/s takes at least ${(REDRIVE_N - 1) / 100} s and skips records above maxRedrives (KFK-DLQ-3..5)`, { timeout: REDRIVE_N * 20 + 60000 }, async () => {
  const source = await cluster.createTopic('it-redrive-src');
  const dlq = await cluster.createTopic('it-redrive-src.dlq');
  const maxed = 5;
  const messages = [];
  for (let index = 0; index < REDRIVE_N + maxed; index += 1) {
    const raw = { key: Buffer.from(`k${index}`), value: Buffer.from(`v${index}`), headers: { 'redkern-dlq-redrives': index < maxed ? '3' : '0' } };
    messages.push(buildDlqMessage(raw, { topic: source, partition: 0, offset: String(index), group: 'g', reason: 'flow', error: 'boom' }));
  }
  await cluster.produce(dlq, messages);
  await load([
    broker(),
    { id: 'rd', type: 'redkern-kafka-redrive', z: 'f', broker: 'b1', dlqTopic: dlq, ratePerSec: 100, maxRedrives: 3, wires: [['out']] },
    { id: 'out', type: 'helper', z: 'f' }
  ]);
  const out = collect('out');
  helper.getNode('rd').receive({ payload: { dryRun: true } });
  await waitFor(() => out.length === 1, { timeout: 30000 });
  assert.equal(out[0].payload.matched, REDRIVE_N + maxed);
  assert.equal(out[0].payload.sample.length, 20);
  const started = Date.now();
  helper.getNode('rd').receive({ payload: {} });
  await waitFor(() => out.length === 2, { timeout: REDRIVE_N * 20 + 30000 });
  const elapsed = (Date.now() - started) / 1000;
  assert.equal(out[1].payload.redriven, REDRIVE_N);
  assert.equal(out[1].payload.skipped, maxed);
  assert.ok(elapsed >= (REDRIVE_N - 1) / 100, `took ${elapsed} s`);
  const returned = await cluster.readAll(source);
  assert.equal(returned.length, REDRIVE_N);
  assert.ok(returned.every((record) => record.headers['redkern-dlq-redrives'].toString() === '1'));
  assert.ok(returned.every((record) => record.headers['redkern-dlq-reason'] === undefined), 'dlq headers removed on the way back');
});

test('history reader reads offset and last-N ranges without commits (KFK-HST-1)', { timeout: 60000 }, async () => {
  const topic = await cluster.createTopic('it-history');
  await cluster.produce(topic, Array.from({ length: 10 }, (_, index) => ({ value: JSON.stringify({ i: index }), partition: 0 })));
  await load([
    broker(),
    { id: 'h', type: 'redkern-kafka-history-reader', z: 'f', broker: 'b1', topic, partitions: '0', fromOffset: '2', maxMessages: 3, wires: [['out']] },
    { id: 'out', type: 'helper', z: 'f' }
  ]);
  const out = collect('out');
  helper.getNode('h').receive({});
  await waitFor(() => out.length === 1, { timeout: 30000 });
  helper.getNode('h').receive({ payload: { last: 2, fromOffset: '' } });
  await waitFor(() => out.length === 2, { timeout: 30000 });
  assert.deepEqual(out[0].payload.map((record) => record.value.i), [2, 3, 4]);
  assert.equal(out[0].redkern.kafka.truncated, true);
  assert.deepEqual(out[1].payload.map((record) => record.value.i), [8, 9]);
});

test('consumer stop under load loses nothing and commits nothing after stop; a skip-backlog start begins at the end (KFK-CTL-4, KFK-CTL-7)', { timeout: 120000 }, async () => {
  const topic = await cluster.createTopic('it-ctl');
  await cluster.produce(topic, values(4000, 'a'));
  const saved = process.env.REDKERN_KAFKA_SKIP_BACKLOG_ON_START;
  const { Kafka } = require('kafkajs');
  const createConsumer = Kafka.prototype.consumer;
  process.env.REDKERN_KAFKA_SKIP_BACKLOG_ON_START = 'true';
  let pump;
  try {
    await load([
      broker(),
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-ctl', fromBeginning: true, ackMode: 'manual', maxInFlight: 200, commitIntervalMs: 200, valueFormat: 'string', wires: [['out'], []] },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }
    ]);
    const out = collect('out');
    const delivered = new Map();
    const payloads = [];
    // The flow acknowledges what it gets with a small delay, so records are in flight at stop.
    pump = setInterval(() => {
      for (const msg of out.splice(0)) {
        const { partition, offset } = msg.redkern.kafka;
        if (!delivered.has(partition)) delivered.set(partition, new Set());
        delivered.get(partition).add(Number(offset));
        payloads.push(msg.payload);
        setTimeout(() => helper.getNode('ack')?.receive(msg), 20);
      }
    }, 5);
    await waitFor(() => payloads.length >= 1000, { timeout: 30000 });
    helper.getNode('c1').receive({ payload: 'stop' });
    await waitFor(() => metricValue(testing.metricsText(), /^redkern_kafka_consumer_enabled\{node="c1"\}/) === 0);
    await waitFor(() => metricValue(testing.metricsText(), /^redkern_kafka_in_flight\{group="it-ctl"\}/) === 0, { timeout: 30000 });
    await sleep(2000);
    const atStop = await cluster.committed('it-ctl', topic);
    for (const [partition, value] of Object.entries(atStop)) {
      const offsets = delivered.get(Number(partition)) || new Set();
      for (let offset = 0; offset < Number(value); offset += 1) assert.ok(offsets.has(offset), `committed ${partition}:${value} passes undelivered offset ${offset}`);
    }
    assert.ok(payloads.length < 4000, 'stopped before the end of the backlog');
    await cluster.produce(topic, values(300, 'b'));
    await sleep(2000);
    assert.deepEqual(await cluster.committed('it-ctl', topic), atStop, 'a stopped consumer commits nothing');
    const beforeStart = payloads.length;
    let assignmentReady = false;
    // Observe the adapter's resume after it finishes seeking, rather than guessing the join time.
    Kafka.prototype.consumer = function (options) {
      const consumer = createConsumer.call(this, options);
      if (options.groupId === 'it-ctl') {
        const resume = consumer.resume;
        consumer.resume = (partitions) => {
          const result = resume(partitions);
          assignmentReady = true;
          return result;
        };
      }
      return consumer;
    };
    helper.getNode('c1').receive({ payload: 'start' });
    await waitFor(() => metricValue(testing.metricsText(), /^redkern_kafka_consumer_enabled\{node="c1"\}/) === 1);
    await waitFor(() => assignmentReady, { timeout: 30000 });
    await cluster.produce(topic, values(50, 'c'));
    await waitFor(() => payloads.slice(beforeStart).filter((value) => value.startsWith('c')).length === 50, { timeout: 30000 });
    assert.deepEqual(payloads.slice(beforeStart).filter((value) => !value.startsWith('c')), [], 'nothing written before or during the pause is delivered');
  } finally {
    clearInterval(pump);
    Kafka.prototype.consumer = createConsumer;
    if (saved === undefined) delete process.env.REDKERN_KAFKA_SKIP_BACKLOG_ON_START;
    else process.env.REDKERN_KAFKA_SKIP_BACKLOG_ON_START = saved;
  }
});

function kitHasTrace() {
  const node = new EventEmitter();
  node.id = 'trace-probe';
  node.status = () => {};
  const kit = require('@redkern/node-red-kit');
  const trace = kit.init({ settings: {}, log: {} }, { domain: 'kafkatrace' }).bind(node).trace;
  return typeof trace?.inject === 'function' && typeof trace?.extract === 'function';
}

test('missing kit trace capability is reported without warning on disabled injection', async () => {
  const topic = await cluster.createTopic('trace-warning');
  await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic, wires: [['sent']] },
    { id: 'p2', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic, traceHeaders: false, wires: [['sent']] },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'trace-warning', fromBeginning: true, ackMode: 'auto', wires: [['out'], []] },
    { id: 'sent', type: 'helper', z: 'f' },
    { id: 'out', type: 'helper', z: 'f' }
  ]);
  const sent = collect('sent');
  const out = collect('out');
  helper.getNode('p1').receive({ payload: { id: 1 } });
  helper.getNode('p2').receive({ payload: { id: 2 } });
  await waitFor(() => sent.length === 2 && out.length === 2, { timeout: 30000 });
  const warnings = (id) => {
    const node = helper.getNode(id);
    return node.warn.getCalls().filter((call) => call.thisValue === node && String(call.args[0]).includes('TRACE_UNAVAILABLE'));
  };
  assert.equal(warnings('p1').length, kitHasTrace() ? 0 : 1);
  assert.equal(warnings('c1').length, kitHasTrace() ? 0 : 1);
  assert.equal(warnings('p2').length, 0);
});

test('traceparent propagates through Kafka, preserving explicit headers and opt-out (KFK-TRC-1/2)',
  { skip: kitHasTrace() || process.env.REDKERN_IT_REQUIRE_TRACE === '1' ? false : 'requires a published kit release with k.trace', timeout: 60000 }, async () => {
    assert.ok(kitHasTrace(), 'installed kit must provide k.trace for release acceptance');
    const topic = await cluster.createTopic('it-trace');
    const first = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
    const second = '00-11111111111111111111111111111111-2222222222222222-00';
    await load([
      broker(),
      { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic, valueFormat: 'json', wires: [['sent']] },
      { id: 'p2', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic, valueFormat: 'json', traceHeaders: false, wires: [['sent']] },
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId: 'it-trace', fromBeginning: true, ackMode: 'auto', valueFormat: 'json', wires: [['out'], ['bad']] },
      { id: 'sent', type: 'helper', z: 'f' },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'bad', type: 'helper', z: 'f' }
    ]);
    const sent = collect('sent');
    const out = collect('out');
    const bad = collect('bad');
    helper.getNode('p1').receive({ payload: { id: 'injected' }, redkern: { trace: { traceparent: first } } });
    helper.getNode('p1').receive({ payload: { id: 'explicit' }, redkern: { trace: { traceparent: first } }, headers: { TraceParent: second } });
    helper.getNode('p1').receive({ payload: { id: 'invalid' }, redkern: { trace: { traceparent: 'invalid' } } });
    helper.getNode('p1').receive({ payload: { id: 'bad-header' }, headers: { traceparent: 'invalid' } });
    helper.getNode('p2').receive({ payload: { id: 'disabled' }, redkern: { trace: { traceparent: first } } });
    helper.getNode('p2').receive({ payload: { id: 'disabled-explicit' }, headers: { traceparent: second } });
    await waitFor(() => sent.length === 6 && out.length === 6, { timeout: 30000 });
    assert.deepEqual(bad, []);
    const received = Object.fromEntries(out.map((msg) => [msg.payload.id, msg]));
    assert.equal(received.injected.redkern.trace.traceparent, first);
    assert.equal(received.explicit.redkern.trace.traceparent, second);
    assert.equal(received['disabled-explicit'].redkern.trace.traceparent, second);
    for (const id of ['invalid', 'bad-header', 'disabled']) assert.equal(received[id].redkern.trace, undefined);
    const records = await cluster.readAll(topic);
    assert.equal(records.length, 6);
    const byId = Object.fromEntries(records.map((record) => [JSON.parse(record.value.toString()).id, record]));
    assert.equal(byId.injected.headers.traceparent.toString(), first);
    assert.equal(byId.explicit.headers.TraceParent.toString(), second);
    assert.equal(byId.explicit.headers.traceparent, undefined);
    assert.equal(byId.disabled.headers?.traceparent, undefined);
    assert.equal(byId['bad-header'].headers.traceparent.toString(), 'invalid');
  });
