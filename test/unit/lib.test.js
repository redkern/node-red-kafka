'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createRegistry } = require('../../lib/metrics.js');
const { buildDlqMessage, readDlqMeta, buildRedriveMessage, maskError } = require('../../lib/dlq.js');
const { classifyKafkaError, rdCode, shortCode, RD } = require('../../lib/errors.js');
const { buildBrokerConfig, consumerTuning, SCHEMA } = require('../../lib/broker-config.js');
const kit = require('@redkern/node-red-kit');
const { abbreviate, normalizeHeaders, toKey } = require('../../lib/format.js');
const { redrive } = require('../../lib/redrive.js');
const { createFakeKafka } = require('../../lib/client/fake.js');
const { buildKafkaJSConfig, buildProducerOptions, COMPRESSION } = require('../../lib/client/kafkajs-config.js');

test('KFK-MET-4: topic labels are capped by maxTopicLabels', () => {
  const r = createRegistry({ maxTopicLabels: 2 });
  assert.equal(r.topicLabel('a'), 'a');
  assert.equal(r.topicLabel('b'), 'b');
  assert.equal(r.topicLabel('c'), 'other');
  assert.equal(r.topicLabel('a'), 'a');
});

test('KFK-MET-1: metrics render Prometheus text 0.0.4 with escaped labels', () => {
  const r = createRegistry();
  const c = r.counter('x_total', 'help', ['topic']);
  c.inc({ topic: 'a"b' });
  const h = r.histogram('d_seconds', 'help', ['topic'], [1]);
  h.observe({ topic: 't' }, 0.5);
  const text = r.render();
  assert.match(text, /x_total\{topic="a\\"b"\} 1/);
  assert.match(text, /d_seconds_bucket\{topic="t",le="1"\} 1/);
  assert.match(text, /d_seconds_count\{topic="t"\} 1/);
});

test('KFK-DLQ-1/4: DLQ headers, masking, redrive counter', () => {
  const dlq = buildDlqMessage({ key: Buffer.from('k'), value: Buffer.from([1, 2]), headers: { traceparent: 'x', 'redkern-dlq-redrives': '1' } },
    { topic: 'orders', partition: 3, offset: '42', group: 'g', reason: 'flow', error: 'auth failed password=hunter2 for s3cr3t', secrets: ['s3cr3t'] });
  assert.deepEqual(dlq.value, Buffer.from([1, 2]));
  assert.equal(dlq.headers.traceparent, 'x');
  assert.equal(dlq.headers['redkern-dlq-source-offset'], '42');
  assert.equal(dlq.headers['redkern-dlq-redrives'], '1');
  assert.doesNotMatch(dlq.headers['redkern-dlq-error'], /hunter2|s3cr3t/);
  const meta = readDlqMeta(dlq);
  assert.equal(meta.reason, 'flow');
  assert.equal(buildRedriveMessage(dlq, meta).headers['redkern-dlq-redrives'], '2');
  assert.equal(buildRedriveMessage(dlq, meta).headers['redkern-dlq-reason'], undefined);
  assert.ok(maskError('x'.repeat(2000)).length <= 512);
});

test('KFK-ARCH-3: SASL errors classify as auth, ACL errors as config', () => {
  assert.equal(classifyKafkaError({ code: RD.SASL_AUTHENTICATION_FAILED }), 'auth');
  assert.equal(classifyKafkaError({ code: RD.AUTHENTICATION }), 'auth');
  assert.equal(classifyKafkaError({ code: RD.TOPIC_AUTHORIZATION_FAILED }), 'config');
  assert.equal(classifyKafkaError({ code: RD.GROUP_AUTHORIZATION_FAILED }), 'config');
  assert.equal(classifyKafkaError({ code: RD.TRANSPORT }), undefined);
  assert.equal(classifyKafkaError({ code: 'KAFKA_BROKER_MISSING' }), 'config');
});

test('KFK-ARCH-3: KafkaJS retry causes preserve broker error classification', () => {
  const { KafkaJSProtocolError, KafkaJSNumberOfRetriesExceeded, KafkaJSSASLAuthenticationError,
    KafkaJSGroupCoordinatorNotFound } = require('kafkajs');
  const denied = new KafkaJSProtocolError({
    message: 'denied', type: 'TOPIC_AUTHORIZATION_FAILED', code: RD.TOPIC_AUTHORIZATION_FAILED, retriable: false
  });
  const wrapped = new KafkaJSNumberOfRetriesExceeded(denied, { retryCount: 1, retryTime: 1 });
  assert.equal(rdCode(wrapped), RD.TOPIC_AUTHORIZATION_FAILED);
  assert.equal(classifyKafkaError(wrapped), 'config');
  assert.equal(shortCode(wrapped), 'KAFKA_TOPIC_AUTHORIZATION_FAILED');
  const cleanup = Object.assign(new Error('disconnect failed'), { code: RD.TRANSPORT });
  const failedCleanup = new AggregateError([wrapped, cleanup], 'connect and cleanup failed');
  assert.equal(classifyKafkaError(failedCleanup), 'config');
  assert.equal(shortCode(failedCleanup), 'KAFKA_TOPIC_AUTHORIZATION_FAILED');
  const invalidConfig = Object.assign(new Error('invalid settings'), { code: 'CONFIG_INVALID' });
  const configCleanup = new AggregateError([invalidConfig, cleanup], 'connect and cleanup failed');
  assert.equal(classifyKafkaError(configCleanup), 'config');
  assert.equal(shortCode(configCleanup), 'CONFIG_INVALID');
  const sasl = new KafkaJSSASLAuthenticationError('bad credentials');
  assert.equal(classifyKafkaError(new KafkaJSNumberOfRetriesExceeded(sasl, { retryCount: 1, retryTime: 1 })), 'auth');
  assert.equal(classifyKafkaError(new KafkaJSGroupCoordinatorNotFound('no coordinator')), undefined);
  const cyclic = {};
  cyclic.cause = cyclic;
  assert.equal(rdCode(cyclic), undefined);
});

test('KFK-SEC-1..3, KFK-CON-7: broker config builds KafkaJS connection settings', () => {
  const parsed = kit.parseConfig({ brokers: 'a:9092, b:9093', saslMechanism: 'SCRAM-SHA-512', saslUsername: 'svc', useTls: true, tlsCaPath: '/ca.pem', tlsRejectUnauthorized: false }, SCHEMA);
  assert.equal(parsed.ok, true);
  const config = buildBrokerConfig({ value: parsed.value, secrets: { saslPassword: 'pw', tlsKey: 'PEM' } });
  assert.equal(config['bootstrap.servers'], 'a:9092,b:9093');
  assert.equal(config['security.protocol'], 'sasl_ssl');
  assert.equal(config['sasl.mechanisms'], 'SCRAM-SHA-512');
  assert.equal(config['ssl.ca.location'], '/ca.pem');
  assert.equal(config['ssl.key.pem'], 'PEM');
  assert.equal(config['enable.ssl.certificate.verification'], false);
  assert.equal(config['queued.max.messages.kbytes'], undefined, 'consumer-only limits stay off the producer');
  assert.equal(consumerTuning(parsed.value)['fetch.max.bytes'], 33554432);
  assert.equal(consumerTuning(parsed.value)['message.max.bytes'], 1048576);
  assert.match(config['client.id'], /^redkern-kafka-/);
  assert.throws(() => buildBrokerConfig({ value: parsed.value, secrets: {} }), { code: 'CONFIG_INVALID' });
  const bad = kit.parseConfig({ brokers: 'http://x' }, SCHEMA);
  assert.throws(() => buildBrokerConfig({ value: bad.value, secrets: {} }), { code: 'CONFIG_INVALID' });
});

test('KFK-ARCH-1: maps broker security and producer settings to KafkaJS', () => {
  const caPath = require.resolve('kafkajs/package.json');
  const config = {
    'bootstrap.servers': 'a:9092,b:9093',
    'client.id': 'redkern-kafka-test',
    'security.protocol': 'sasl_ssl',
    'socket.connection.setup.timeout.ms': 12000,
    'socket.timeout.ms': 45000,
    'sasl.mechanisms': 'SCRAM-SHA-512',
    'sasl.username': 'svc',
    'sasl.password': 'secret',
    'ssl.ca.location': caPath,
    'ssl.key.pem': 'private-key',
    'ssl.key.password': 'passphrase',
    'enable.ssl.certificate.verification': false,
    'message.max.bytes': 2097152
  };
  const kafka = buildKafkaJSConfig(config);
  assert.deepEqual(kafka.brokers, ['a:9092', 'b:9093']);
  assert.equal(kafka.clientId, 'redkern-kafka-test');
  assert.equal(kafka.connectionTimeout, 12000);
  assert.equal(kafka.requestTimeout, 45000);
  assert.deepEqual(kafka.sasl, { mechanism: 'scram-sha-512', username: 'svc', password: 'secret' });
  assert.equal(kafka.ssl.rejectUnauthorized, false);
  assert.deepEqual(kafka.ssl.ca, [require('node:fs').readFileSync(caPath)]);
  assert.equal(kafka.ssl.key, 'private-key');
  assert.equal(kafka.ssl.passphrase, 'passphrase');
  const producer = buildProducerOptions(config, {
    acks: -1,
    'enable.idempotence': true,
    'compression.codec': 'snappy'
  });
  assert.equal(producer.idempotent, true);
  assert.equal(producer.maxInFlightRequests, 1);
  assert.equal(producer.maxRequestSize, 2097152);
  assert.equal(producer.compression, COMPRESSION.snappy);
  assert.equal(producer.acks, -1);
  assert.throws(() => buildKafkaJSConfig({ 'bootstrap.servers': '' }), { code: 'CONFIG_INVALID' });
  assert.throws(() => buildProducerOptions(config, { 'compression.codec': 'unsupported' }), { code: 'CONFIG_INVALID' });
});

test('KFK-PRD-2: LZ4 compression uses the native-free KafkaJS codec', async () => {
  buildProducerOptions({}, { 'compression.codec': 'lz4' });
  const { CompressionCodecs, CompressionTypes } = require('kafkajs');
  const codec = CompressionCodecs[CompressionTypes.LZ4]();
  for (const payload of [Buffer.alloc(0), Buffer.from('kafka lz4 payload'), Buffer.alloc(65536, 0x5a)]) {
    const compressed = await codec.compress({ buffer: payload });
    const decompressed = await codec.decompress(compressed);
    assert.deepEqual(Buffer.from(decompressed), payload);
  }
});

test('format helpers', () => {
  assert.equal(abbreviate(1234), '1.2k');
  assert.equal(abbreviate(3400000), '3.4M');
  assert.equal(abbreviate(12), '12');
  assert.deepEqual(normalizeHeaders({ a: 1, b: true, c: 'x', d: null }), { a: '1', b: 'true', c: 'x' });
  assert.throws(() => normalizeHeaders({ a: {} }), { code: 'KAFKA_SERIALIZE_ERROR' });
  assert.equal(toKey({ a: 1 }), '{"a":1}');
  assert.equal(toKey(7), '7');
  assert.equal(toKey(null), null);
});

test('load metrics select the exact metric, not similarly named rejection counters', () => {
  const { metric } = require('../integration/load-metrics.js');
  const text = [
    'redkern_kafka_producer_queue{node="p1"} 2',
    'redkern_kafka_producer_queue{node="p2"} 3',
    'redkern_kafka_producer_queue_rejections_total{node="p1"} 100',
    'redkern_kafka_producer_queue_rejections_total{node="p2"} 200'
  ].join('\n');
  assert.equal(metric(text, 'redkern_kafka_producer_queue'), 5);
  assert.equal(metric(text, 'redkern_kafka_producer_queue', 'node="p1"'), 2);
  assert.equal(metric(text, 'redkern_kafka_producer_queue_rejections_total'), 300);
  assert.equal(metric('plain_total 7', 'plain_total'), 7);
});

test('KFK-DLQ-3..5: redrive respects filters, maxRedrives, dryRun and audits', async () => {
  const kafka = createFakeKafka();
  const client = kafka.createClient();
  const producer = client.producer();
  await producer.connect();
  const mk = (reason, redrives, key) => buildDlqMessage({ key, value: Buffer.from('v'), headers: { 'redkern-dlq-redrives': String(redrives) } },
    { topic: 'orders', partition: 0, offset: '1', group: 'g', reason, error: 'e' });
  await producer.send({ topic: 'orders.dlq', messages: [mk('flow', 0, 'a'), mk('deserialize', 0, 'b'), mk('flow', 3, 'c'), mk('flow', 1, 'd')] });
  const lines = [];
  const log = { info: (line) => lines.push(line), warn() {} };
  const metrics = { topicLabel: (t) => t, redriven: { inc() {} } };
  const dry = await redrive({ client, producer, metrics, log }, { dlqTopic: 'orders.dlq', filter: { reason: 'flow' }, dryRun: true });
  assert.equal(dry.matched, 3);
  assert.equal(dry.sample.length, 3);
  assert.equal(dry.sample[0].value, undefined, 'dryRun never returns payloads');
  const started = Date.now();
  const run = await redrive({ client, producer, metrics, log }, { dlqTopic: 'orders.dlq', filter: { reason: 'flow' }, ratePerSec: 20 });
  assert.equal(run.redriven, 2);
  assert.equal(run.skipped, 1, 'record with redrives >= maxRedrives is skipped');
  assert.ok(Date.now() - started >= 45, 'rate limit spaces records');
  assert.equal(kafka.topic('orders')[0].length, 2);
  assert.equal(kafka.topic('orders')[0][0].headers['redkern-dlq-redrives'], '1');
  assert.equal(lines.filter((line) => line.startsWith('Redrive audit')).length, 2);
});

test('KFK-HST-1: ranges by offset, time, last and partition subset', async () => {
  const { resolveRanges } = require('../../lib/ranges.js');
  const kafka = createFakeKafka({ defaultPartitions: 2 });
  for (let i = 0; i < 10; i += 1) kafka.produce('t', { value: String(i), partition: i % 2, timestamp: 1000 + i * 100 });
  const client = kafka.createClient();
  assert.deepEqual(await resolveRanges(client, 't', {}), [{ partition: 0, from: '0', to: '5' }, { partition: 1, from: '0', to: '5' }]);
  assert.deepEqual(await resolveRanges(client, 't', { fromOffset: '2', toOffset: '4', partitions: [1] }), [{ partition: 1, from: '2', to: '4' }]);
  assert.deepEqual(await resolveRanges(client, 't', { last: 2 }), [{ partition: 0, from: '3', to: '5' }, { partition: 1, from: '3', to: '5' }]);
  // Partition 0 holds timestamps 1000,1200,...,1800; partition 1 holds 1100,...,1900.
  assert.deepEqual(await resolveRanges(client, 't', { fromTime: 1500, toTime: new Date(1800).toISOString() }), [{ partition: 0, from: '3', to: '4' }, { partition: 1, from: '2', to: '4' }]);
  assert.deepEqual(await resolveRanges(client, 't', { fromTime: 99999 }), [], 'no record after fromTime gives an empty read');
  await assert.rejects(resolveRanges(client, 'missing', {}), { code: 'KAFKA_TOPIC_MISSING' });
  await assert.rejects(resolveRanges(client, 't', { fromTime: 'yesterday' }), { code: 'CONFIG_INVALID' });
});

test('KafkaJS offset lookup preserves the snapshot when timestamp results advance', async () => {
  const { readOffsets } = require('../../lib/client/kafkajs-offsets.js');
  const { resolveRanges } = require('../../lib/ranges.js');
  let disconnected = false;
  const admin = {
    async connect() {},
    async disconnect() { disconnected = true; },
    async fetchTopicOffsets() {
      return [{ partition: 1, low: '0', high: '2' }, { partition: 0, low: '0', high: '10' }];
    },
    async fetchTopicOffsetsByTimestamp() {
      return [{ partition: 0, offset: '20' }, { partition: 1, offset: '1' }, { partition: 2, offset: '0' }];
    }
  };
  const offsets = await readOffsets(admin, 't', { times: [999] });
  assert.deepEqual(offsets.byTime[999], [{ partition: 0, offset: '10' }, { partition: 1, offset: '1' }]);
  assert.deepEqual(await resolveRanges({ offsets: async () => offsets }, 't', { toTime: 999, last: 2 }), [
    { partition: 0, from: '8', to: '10' }, { partition: 1, from: '0', to: '1' }
  ]);
  assert.equal(disconnected, true);
});

test('KafkaJS offset lookup reports missing partitions and cleanup errors', async () => {
  const { readOffsets } = require('../../lib/client/kafkajs-offsets.js');
  let disconnected = false;
  const admin = {
    async connect() {},
    async disconnect() { disconnected = true; },
    async fetchTopicOffsets() { return [{ partition: 0, low: '0', high: '1' }]; },
    async fetchTopicOffsetsByTimestamp() { return []; }
  };
  await assert.rejects(readOffsets(admin, 't', { times: [1] }), /Missing timestamp offset/);
  assert.equal(disconnected, true);
  const protocolError = Object.assign(new Error('unknown topic'), { type: 'UNKNOWN_TOPIC_OR_PARTITION' });
  const failure = new Error('lookup failed', { cause: protocolError });
  admin.fetchTopicOffsets = async () => { throw failure; };
  await assert.rejects(readOffsets(admin, 'missing'), { code: 'KAFKA_TOPIC_MISSING', cause: failure });
  admin.disconnect = async () => { throw new Error('disconnect failed'); };
  await assert.rejects(readOffsets(admin, 'missing'), (error) =>
    error instanceof AggregateError && error.errors[0].code === 'KAFKA_TOPIC_MISSING' &&
    error.errors[1].message === 'disconnect failed');
});

test('KafkaJS offset lookup times out against an unresponsive broker', { timeout: 10000 }, async () => {
  const net = require('node:net');
  const { createClient } = require('../../lib/client/index.js');
  const sockets = new Set();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const client = createClient({ 'bootstrap.servers': `127.0.0.1:${server.address().port}` });
    const started = Date.now();
    await assert.rejects(client.offsets('t', { timeoutMs: 500 }));
    assert.ok(Date.now() - started < 5000, 'offset request timeout is bounded');
  } finally {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});

test('KIT-ARCH-1: every node file shares one palette although Node-RED gives each its own RED wrapper', () => {
  const { getPalette } = require('../../lib/palette.js');
  const { EventEmitter } = require('node:events');
  const events = new EventEmitter();
  const base = { events, settings: {}, log: { warn() {}, info() {}, error() {}, debug() {} }, nodes: {}, httpAdmin: { get() {}, post() {} }, auth: { needsPermission: () => () => {} } };
  const a = getPalette({ ...base });
  const b = getPalette({ ...base });
  assert.equal(a, b);
  assert.equal(a.state.consumers, b.state.consumers);
});

test('kit version guard: onError requires kit 1.3.0 or later', () => {
  const { kitVersionAtLeast, checkKitVersion, MIN_KIT_VERSION } = require('../../lib/palette.js');
  assert.equal(MIN_KIT_VERSION, '1.3.0');
  for (const version of ['1.3.0', '1.3.0-alpha.1', '1.3.1', '1.10.0', '2.0.0']) assert.equal(kitVersionAtLeast(version), true, version);
  for (const version of ['1.1.0', '1.2.0', '1.2.9', '0.9.9', undefined, 'latest']) assert.equal(kitVersionAtLeast(version), false, String(version));

  const errors = [];
  const RED = { log: { error: (text) => errors.push(text) } };
  assert.equal(checkKitVersion(RED, '1.3.0'), true);
  assert.equal(errors.length, 0);
  assert.equal(checkKitVersion(RED, '1.1.0'), false);
  assert.equal(errors.length, 1);
  assert.match(errors[0], /node-red-kit 1\.1\.0 is older than 1\.3\.0/);
  assert.match(errors[0], /redkern_kafka_producer_queue_rejections_total/);
  assert.equal(checkKitVersion({}, null), false);
});
