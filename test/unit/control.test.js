'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { helper, load, unload, broker, waitFor, collect, testing } = require('./helpers.js');
const { readControlEnv, parseCommand, createControlStore, stateLabel, ENV } = require('../../lib/control.js');

const saved = {};
test.beforeEach(() => { for (const name of Object.values(ENV)) { saved[name] = process.env[name]; delete process.env[name]; } });
test.afterEach(async () => {
  await unload();
  for (const name of Object.values(ENV)) {
    if (saved[name] === undefined) delete process.env[name];
    else process.env[name] = saved[name];
  }
});

const tab = { id: 'f', type: 'tab', label: 'test' };
const sinks = [{ id: 'out', type: 'helper', z: 'f' }, { id: 'bad', type: 'helper', z: 'f' }, { id: 'caught', type: 'helper', z: 'f' }];
const ackNode = { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] };

function consumer(extra = {}) {
  return { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: 'orders', groupId: 'g1', fromBeginning: true,
    ackMode: 'manual', commitIntervalMs: 100, wires: [['out'], ['bad']], ...extra };
}

function produce(kafka, count, from = 0) {
  for (let i = from; i < from + count; i += 1) kafka.produce('orders', { value: JSON.stringify({ i }) });
}

function watchStatus(node) {
  const seen = [];
  const original = node.status.bind(node);
  node.status = (status) => { seen.push(status); return original(status); };
  return { last: () => seen[seen.length - 1], seen };
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

test('KFK-CTL-1: env parsing - unset or invalid autostart starts, false pauses; autopause and skip-backlog validated', () => {
  assert.equal(readControlEnv({}).autostart, true);
  assert.equal(readControlEnv({ [ENV.autostart]: 'FALSE' }).autostart, false);
  const invalid = readControlEnv({ [ENV.autostart]: 'nope', [ENV.autopause]: '-5', [ENV.skipBacklog]: 'yes' });
  assert.equal(invalid.autostart, true, 'a typo never stops production');
  assert.equal(invalid.autopauseMs, undefined);
  assert.equal(invalid.skipBacklog, false);
  assert.equal(invalid.warnings.length, 3);
  assert.equal(readControlEnv({ [ENV.autopause]: '1.5' }).autopauseMs, 90000);
  assert.equal(readControlEnv({ [ENV.skipBacklog]: 'true' }).skipBacklog, true);
  assert.equal(parseCommand(' Start '), 'start');
  assert.equal(parseCommand('pause'), null);
  assert.equal(parseCommand({}), null);
});

test('KFK-CTL-1/KFK-CTL-2/KFK-CTL-8: env applies only on first creation of a node id; labels per source', () => {
  const store = createControlStore();
  const first = store.ensure('n1', { autostart: false });
  assert.equal(first.created, true);
  assert.equal(stateLabel(first.entry), 'paused (env)');
  first.entry.enabled = true;
  first.entry.source = 'msg';
  const second = store.ensure('n1', { autostart: false });
  assert.equal(second.created, false);
  assert.equal(second.entry.enabled, true, 'state kept, env ignored');
  assert.equal(stateLabel({ enabled: false, source: 'autopause' }), 'auto-paused');
  assert.equal(stateLabel({ enabled: false, source: 'button' }), 'paused');
  assert.equal(stateLabel({ enabled: true, source: 'env' }), 'running');
  const timed = createControlStore().ensure('n2', { autostart: true, autopauseMs: 1000 }, 5000);
  assert.equal(timed.entry.autopauseAt, 6000);
});

test('KFK-CTL-1/KFK-CTL-8/KFK-CTL-9: AUTOSTART=false keeps the consumer out of the group with a grey paused (env) status', async () => {
  process.env[ENV.autostart] = 'false';
  const kafka = testing.createFakeKafka();
  produce(kafka, 3);
  const { get } = await load([broker(), consumer(), ackNode, ...sinks], { kafka });
  const status = watchStatus(get('c1'));
  const out = collect(get('out'));
  await sleep(200);
  assert.equal(out.length, 0);
  assert.equal(kafka.members('g1'), 0, 'a paused consumer does not join the group');
  await waitFor(() => status.last()?.text === 'paused (env)', { timeout: 3000 });
  assert.equal(status.last().fill, 'grey');
  const text = testing.metricsText();
  assert.match(text, /redkern_kafka_consumer_enabled\{node="c1"\} 0/);
  assert.match(text, /redkern_kafka_consumer_state_changes_total\{node="c1",source="env"\} 1/);
});

test('KFK-CTL-1: without the variable the consumer starts', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 2);
  const { get } = await load([broker(), consumer(), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 2);
  assert.match(testing.metricsText(), /redkern_kafka_consumer_enabled\{node="c1"\} 1/);
});

test('KFK-CTL-3/KFK-CTL-4/KFK-CTL-9: stop drains in-flight records, commits and leaves the group; start rejoins', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 3);
  const { get } = await load([broker(), consumer({ commitIntervalMs: 60000 }), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 3);
  get('c1').receive({ payload: 'stop' });
  await sleep(150);
  assert.equal(kafka.members('g1'), 1, 'still a member while ACKs are pending');
  produce(kafka, 2, 3);
  await sleep(150);
  assert.equal(out.length, 3, 'nothing new is delivered while stopping');
  for (const msg of out.splice(0)) get('ack').receive(msg);
  await waitFor(() => kafka.members('g1') === 0);
  assert.equal(kafka.committed('g1', 'orders', 0), '3', 'processed offsets committed on stop; the undelivered ones stay');
  produce(kafka, 1, 5);
  await sleep(150);
  assert.equal(out.length, 0, 'a stopped consumer reads nothing');
  assert.equal(kafka.committed('g1', 'orders', 0), '3', 'and commits nothing');
  get('c1').receive({ payload: 'start' });
  await waitFor(() => out.length === 3);
  assert.deepEqual(out.map((msg) => msg.payload.i), [3, 4, 5], 'records of the pause are read after start');
  const text = testing.metricsText();
  assert.match(text, /redkern_kafka_consumer_state_changes_total\{node="c1",source="msg"\} 2/);
});

test('KFK-CTL-4: stop with a lost ACK waits ackTimeoutMs, applies onAckTimeout block and commits below it', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 3);
  const { get } = await load([broker(), consumer({ ackTimeoutMs: 1000 }), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 3);
  get('ack').receive(out[0]);
  get('ack').receive(out[2]);
  const started = Date.now();
  get('c1').receive({ payload: 'stop' });
  await waitFor(() => kafka.members('g1') === 0, { timeout: 4000 });
  assert.ok(Date.now() - started >= 800, 'waited for the ACK timeout');
  assert.equal(kafka.committed('g1', 'orders', 0), '1', 'commit stops below the record without ACK');
  assert.match(testing.metricsText(), /redkern_kafka_ack_timeouts_total\{group="g1"\} 1/);
});

test('KFK-CTL-4: stop with onAckTimeout dlq sends the lost record to the DLQ and commits past it', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 2);
  const { get } = await load([broker(), consumer({ ackTimeoutMs: 1000, onAckTimeout: 'dlq', dlqTopic: 'orders.dlq' }), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 2);
  get('ack').receive(out[0]);
  get('c1').receive({ payload: 'stop' });
  await waitFor(() => kafka.members('g1') === 0, { timeout: 4000 });
  assert.equal(kafka.topic('orders.dlq')[0].length, 1);
  assert.equal(kafka.committed('g1', 'orders', 0), '2');
});

test('KFK-CTL-3: an invalid control payload ends with KAFKA_CONTROL_INVALID', async () => {
  const kafka = testing.createFakeKafka();
  const { get } = await load([broker(), consumer(), ackNode, { id: 'k1', type: 'catch', z: 'f', scope: ['c1'], uncaught: false, wires: [['caught']] }, ...sinks], { kafka });
  const caught = collect(get('caught'));
  get('c1').receive({ payload: 'pause' });
  await waitFor(() => caught.length === 1);
  assert.match(caught[0].error.message, /start" or "stop/);
  assert.equal(kafka.members('g1'), 1, 'state unchanged');
});

test('KFK-CTL-3/KFK-CTL-9: the editor button route toggles the state with source button', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 1);
  const { get } = await load([broker(), consumer({ ackMode: 'auto' }), ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  const stopped = await helper.request().post('/redkern/kafka/consumers/c1/control').send({ action: 'toggle' }).expect(200);
  assert.equal(stopped.body.state, 'paused');
  await waitFor(() => kafka.members('g1') === 0);
  await helper.request().post('/redkern/kafka/consumers/c1/control').send({ action: 'start' }).expect(200);
  await waitFor(() => kafka.members('g1') === 1);
  await helper.request().post('/redkern/kafka/consumers/nope/control').send({ action: 'stop' }).expect(404);
  await helper.request().post('/redkern/kafka/consumers/c1/control').send({ action: 'pause' }).expect(400);
  assert.match(testing.metricsText(), /redkern_kafka_consumer_state_changes_total\{node="c1",source="button"\} 2/);
});

test('KFK-CTL-2: the state survives a redeploy; a restart applies env again', async () => {
  process.env[ENV.autostart] = 'false';
  const kafka = testing.createFakeKafka();
  produce(kafka, 2);
  const flow = [tab, broker(), consumer({ ackMode: 'auto' }), ...sinks];
  const { get } = await load(flow, { kafka });
  get('c1').receive({ payload: 'start' });
  await waitFor(() => kafka.members('g1') === 1);
  await helper.setFlows([tab, broker(), consumer({ ackMode: 'auto', name: 'changed' }), ...sinks], 'full');
  await sleep(200);
  assert.equal(kafka.members('g1'), 1, 'a started consumer stays started after redeploy');
  helper.getNode('c1').receive({ payload: 'stop' });
  await waitFor(() => kafka.members('g1') === 0);
  delete process.env[ENV.autostart];
  await helper.setFlows([tab, broker(), consumer({ ackMode: 'auto', name: 'again' }), ...sinks], 'full');
  await sleep(200);
  assert.equal(kafka.members('g1'), 0, 'a stopped consumer stays stopped after redeploy, env not re-read');
  await unload();
  process.env[ENV.autostart] = 'false';
  await load(flow, { kafka });
  await sleep(200);
  assert.equal(kafka.members('g1'), 0, 'after a restart env decides again');
});

test('KFK-CTL-6/KFK-CTL-8: autopause stops a started consumer after REDKERN_KAFKA_AUTOPAUSE_MIN', async () => {
  process.env[ENV.autostart] = 'false';
  process.env[ENV.autopause] = '0.04';
  const kafka = testing.createFakeKafka();
  const { get } = await load([broker(), consumer({ ackMode: 'auto' }), ...sinks], { kafka });
  const status = watchStatus(get('c1'));
  get('c1').receive({ payload: 'start' });
  await waitFor(() => kafka.members('g1') === 1);
  await waitFor(() => kafka.members('g1') === 0, { timeout: 5000 });
  await waitFor(() => status.last()?.text === 'auto-paused', { timeout: 3000 });
  assert.match(testing.metricsText(), /redkern_kafka_consumer_state_changes_total\{node="c1",source="autopause"\} 1/);
  assert.ok(status.seen.some((item) => /pause \d\d:\d\d$/.test(item.text || '') && item.fill === 'green'), 'running status shows the autopause time');
});

test('KFK-CTL-7: with SKIP_BACKLOG_ON_START a start after pause skips records written during the pause', async () => {
  process.env[ENV.autostart] = 'false';
  process.env[ENV.skipBacklog] = 'true';
  const kafka = testing.createFakeKafka();
  produce(kafka, 5);
  const { get } = await load([broker(), consumer(), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  get('c1').receive({ payload: 'start' });
  await waitFor(() => kafka.members('g1') === 1);
  await sleep(150);
  assert.equal(out.length, 0, 'backlog skipped');
  produce(kafka, 1, 5);
  await waitFor(() => out.length === 1);
  assert.equal(out[0].payload.i, 5);
  get('ack').receive(out[0]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '6');
});

test('KFK-CTL-5: releasing maxInFlight backpressure never restarts a stopped consumer', async () => {
  const kafka = testing.createFakeKafka();
  produce(kafka, 10);
  const { get } = await load([broker(), consumer({ maxInFlight: 2 }), ackNode, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 2);
  get('c1').receive({ payload: 'stop' });
  for (const msg of out.splice(0)) get('ack').receive(msg);
  await waitFor(() => kafka.members('g1') === 0);
  await sleep(200);
  assert.equal(out.length, 0, 'gate release delivered nothing after stop');
  assert.equal(kafka.committed('g1', 'orders', 0), '2');
});
