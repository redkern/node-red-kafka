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
 */
const test = require('node:test');
const assert = require('node:assert/strict');
const helper = require('node-red-node-test-helper');
const { waitFor, sleep } = require('./harness.js');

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
const NODES = ['broker', 'consumer', 'producer', 'history-reader'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));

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

test.afterEach(() => helper.unload());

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
