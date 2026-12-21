'use strict';

/**
 * Acceptance criteria that the mock cluster cannot cover: SASL SCRAM-SHA-512 with TLS and
 * timestamp lookups (KFK-HST-1 by time). Runs against a real cluster, for example staging:
 *
 *   REDKERN_IT_BROKERS=b-1.kafka:9096,b-2.kafka:9096 \
 *   REDKERN_IT_SASL_USERNAME=svc-it REDKERN_IT_SASL_PASSWORD=... \
 *   REDKERN_IT_TLS_CA=/path/ca.pem \
 *   REDKERN_IT_TOPIC=redkern-it \
 *   npm run test:integration
 *
 * REDKERN_IT_TOPIC must exist before the test; the SASL user needs topic read/write and group Read ACLs
 * for its consumers, history and redrive.
 * The history test also needs Read access to temporary groups prefixed redkern-kafka-history-.
 * KFK-CON-9 additionally uses a dedicated REDKERN_IT_LZ4_TOPIC with explicit compression.type=lz4
 * and DescribeConfigs permission; it can contain records from previous runs.
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const helper = require('node-red-node-test-helper');
const { waitFor, sleep } = require('./harness.js');
const testing = require('../../testing.js');
const { createClient } = require('../../lib/client/index.js');

const BROKERS = process.env.REDKERN_IT_BROKERS;
const skip = BROKERS ? false : 'set REDKERN_IT_BROKERS (and SASL/TLS variables) to run against a real cluster';
const securitySkip = skip || (
  process.env.REDKERN_IT_SASL_USERNAME && process.env.REDKERN_IT_SASL_PASSWORD &&
  (process.env.REDKERN_IT_TLS_CA || process.env.REDKERN_IT_TLS === '1') &&
  (process.env.REDKERN_IT_SASL_MECHANISM || 'SCRAM-SHA-512') === 'SCRAM-SHA-512'
    ? false
    : 'requires SCRAM-SHA-512 credentials and TLS'
);
const TOPIC = process.env.REDKERN_IT_TOPIC || 'redkern-it';
const RUN = `${Date.now()}`;

helper.init(require.resolve('node-red'));
const NODES = ['broker', 'consumer', 'producer', 'history-reader', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));

function brokerNode() {
  const mechanism = process.env.REDKERN_IT_SASL_MECHANISM || (process.env.REDKERN_IT_SASL_USERNAME ? 'SCRAM-SHA-512' : 'none');
  return {
    node: {
      id: 'b1', type: 'redkern-kafka-broker', brokers: BROKERS, saslMechanism: mechanism, saslUsername: process.env.REDKERN_IT_SASL_USERNAME || '',
      useTls: Boolean(process.env.REDKERN_IT_TLS_CA || process.env.REDKERN_IT_TLS === '1'), tlsCaPath: process.env.REDKERN_IT_TLS_CA || '',
      sessionTimeoutMs: 10000, statisticsIntervalMs: 0
    },
    credentials: { b1: { saslPassword: process.env.REDKERN_IT_SASL_PASSWORD || '' } }
  };
}

function load(flow) {
  const { node, credentials } = brokerNode();
  return new Promise((resolve) => helper.load(NODES, [{ id: 'f', type: 'tab' }, node, ...flow], credentials, resolve));
}

test.afterEach(async () => {
  await helper.unload();
  testing.uninstall(null);
});

test('KFK-CON-9: Kafka topic recompresses uncompressed producer batches as LZ4', {
  skip: skip || (!process.env.REDKERN_IT_LZ4_TOPIC && 'set REDKERN_IT_LZ4_TOPIC to a dedicated LZ4 topic'),
  timeout: 120000
}, async () => {
  const { Kafka, CompressionCodecs, CompressionTypes, logLevel } = require('kafkajs');
  const topic = process.env.REDKERN_IT_LZ4_TOPIC;
  const groupId = `redkern-it-lz4-${RUN}`;
  const mechanism = process.env.REDKERN_IT_SASL_MECHANISM || 'SCRAM-SHA-512';
  const kafka = new Kafka({
    brokers: BROKERS.split(','),
    logLevel: logLevel.NOTHING,
    ...(process.env.REDKERN_IT_TLS_CA || process.env.REDKERN_IT_TLS === '1'
      ? { ssl: process.env.REDKERN_IT_TLS_CA ? { ca: [fs.readFileSync(process.env.REDKERN_IT_TLS_CA, 'utf8')] } : true } : {}),
    ...(process.env.REDKERN_IT_SASL_USERNAME ? {
      sasl: { mechanism: mechanism.toLowerCase(), username: process.env.REDKERN_IT_SASL_USERNAME, password: process.env.REDKERN_IT_SASL_PASSWORD }
    } : {})
  });
  const admin = kafka.admin();
  const producer = kafka.producer();
  require('../../lib/client/kafkajs-config.js');
  const factory = CompressionCodecs[CompressionTypes.LZ4];
  const crashes = [];
  let lz4Batches = 0;
  try {
    await admin.connect();
    const config = await admin.describeConfigs({ resources: [{ type: 2, name: topic, configNames: ['compression.type'] }] });
    const entry = config.resources[0].configEntries.find((item) => item.configName === 'compression.type');
    assert.equal(entry?.configValue, 'lz4');
    assert.equal(entry?.configSource, 1, 'compression.type must be explicitly configured on the topic');
    const offsets = await admin.fetchTopicOffsets(topic);
    assert.ok(offsets.some((item) => item.partition === 0), 'the dedicated topic must have partition 0');
    await producer.connect();
    const expected = Array.from({ length: 4 }, (_, index) => `${RUN}-${index}-${'x'.repeat(4096)}`);
    const response = await producer.send({
      topic, compression: CompressionTypes.None,
      messages: expected.map((value) => ({ partition: 0, value }))
    });
    const expectedCommit = (BigInt(response[0].baseOffset) + BigInt(expected.length)).toString();
    CompressionCodecs[CompressionTypes.LZ4] = () => {
      const codec = factory();
      return {
        ...codec,
        async decompress(buffer) {
          const records = await codec.decompress(buffer);
          if (Buffer.from(records).includes(Buffer.from(`${RUN}-`))) lz4Batches += 1;
          return records;
        }
      };
    };
    testing.install(null, {
      kafka: {
        createClient(config) {
          const client = createClient(config);
          const consumer = client.consumer;
          client.consumer = (options) => consumer({
            ...options,
            error_cb(error, state) { crashes.push(error); options.error_cb?.(error, state); }
          });
          return client;
        }
      }
    });
    await load([
      { id: 'lz4-c', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId, ackMode: 'manual', commitIntervalMs: 200, valueFormat: 'string', fromBeginning: true, wires: [['lz4-out'], []] },
      { id: 'lz4-ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'lz4-out', type: 'helper', z: 'f' }
    ]);
    const out = [];
    helper.getNode('lz4-out').on('input', (msg) => {
      if (typeof msg.payload === 'string' && msg.payload.startsWith(`${RUN}-`)) out.push(msg.payload);
      helper.getNode('lz4-ack').receive(msg);
    });
    await waitFor(() => out.length === expected.length || crashes.length, { timeout: 60000 });
    assert.deepEqual(crashes, []);
    assert.deepEqual(out, expected);
    assert.ok(lz4Batches > 0, 'broker returned an LZ4-compressed batch');
    await waitFor(async () => {
      const result = await admin.fetchOffsets({ groupId, topics: [topic] });
      return result[0].partitions.find((item) => item.partition === 0)?.offset === expectedCommit;
    }, { timeout: 30000 });
    assert.deepEqual(crashes, []);
  } finally {
    CompressionCodecs[CompressionTypes.LZ4] = factory;
    await producer.disconnect();
    await admin.disconnect();
  }
});

test('connects with SASL SCRAM-SHA-512 and TLS; producer to consumer round trip (KFK-SEC-2, KFK-SEC-3)', { skip: securitySkip, timeout: 120000 }, async () => {
  const groupId = `redkern-it-scram-${RUN}`;
  await load([
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: TOPIC, valueFormat: 'json', wires: [['sent']] },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: TOPIC, groupId, ackMode: 'auto', valueFormat: 'json', fromBeginning: true, wires: [['out'], []] },
    { id: 'sent', type: 'helper', z: 'f' },
    { id: 'out', type: 'helper', z: 'f' }
  ]);
  const out = [];
  helper.getNode('out').on('input', (msg) => out.push(msg));
  await sleep(10000);
  helper.getNode('p1').receive({ payload: { run: RUN } });
  await waitFor(() => out.some((msg) => msg.payload?.run === RUN), { timeout: 60000 });
});

test('history reader reads a time range (KFK-HST-1)', { skip, timeout: 120000 }, async () => {
  await load([
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: TOPIC, valueFormat: 'json', wires: [['sent']] },
    { id: 'h', type: 'redkern-kafka-history-reader', z: 'f', broker: 'b1', topic: TOPIC, maxMessages: 1000, valueFormat: 'json', wires: [['out']] },
    { id: 'sent', type: 'helper', z: 'f' },
    { id: 'out', type: 'helper', z: 'f' }
  ]);
  const sent = [];
  const out = [];
  const errors = [];
  helper.getNode('sent').on('input', (msg) => sent.push(msg));
  helper.getNode('out').on('input', (msg) => out.push(msg));
  for (const id of ['p1', 'h']) {
    helper.getNode(id).on('call:error', (call) => errors.push(`${id}: ${call.args[0]?.message || call.args[0]}`));
  }
  await sleep(5000);
  const from = Date.now();
  for (let index = 0; index < 5; index += 1) helper.getNode('p1').receive({ payload: { run: RUN, index } });
  await waitFor(() => sent.length === 5 || errors.length > 0, { timeout: 60000 });
  assert.deepEqual(errors, [], 'producer completed without errors');
  helper.getNode('h').receive({ payload: { fromTime: from - 1000, toTime: Date.now() + 1000 } });
  await waitFor(() => out.length === 1 || errors.length > 0, { timeout: 60000 });
  assert.deepEqual(errors, [], 'history read completed without errors');
  const mine = out[0].payload.filter((record) => record.value?.run === RUN).map((record) => record.value.index).sort();
  assert.deepEqual(mine, [0, 1, 2, 3, 4]);
});
