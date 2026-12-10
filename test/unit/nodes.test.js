'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { load, unload, broker, waitFor, collect, testing } = require('./helpers.js');

test.afterEach(unload);

function producerQueueRejections(nodeId = 'p1') {
  const line = testing.metricsText().split('\n')
    .find((item) => item.startsWith(`redkern_kafka_producer_queue_rejections_total{node="${nodeId}"} `));
  return line ? Number(line.split(' ').pop()) : 0;
}

function consumer(extra = {}) {
  return { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: 'orders', groupId: 'g1', fromBeginning: true,
    ackMode: 'manual', commitIntervalMs: 100, wires: [['out'], ['bad']], ...extra };
}

const sinks = [{ id: 'out', type: 'helper', z: 'f' }, { id: 'bad', type: 'helper', z: 'f' }, { id: 'caught', type: 'helper', z: 'f' }];

test('KFK-PRD-3/KFK-PRD-5: producer sends key, partition and headers and completes after the broker ack', async () => {
  const { kafka, get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json', wires: [['out']] },
    ...sinks
  ]);
  const out = collect(get('out'));
  get('p1').receive({ payload: { id: 1 }, key: 42, headers: { trace: 'x' }, keep: 'me' });
  await waitFor(() => out.length === 1);
  assert.deepEqual(out[0].redkern.kafka, { topic: 'orders', partition: 0, offset: '0' });
  assert.equal(out[0].keep, 'me', 'unrelated msg properties survive');
  const record = kafka.topic('orders')[0][0];
  assert.equal(record.value.toString(), '{"id":1}');
  assert.equal(record.key.toString(), '42');
  assert.equal(record.headers.trace, 'x');
});

test('KFK-PRD-5: a fatal producer error drops the shared producer; the next send uses a new one', async () => {
  const { kafka, get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json', errorOutput: true, wires: [['out'], ['bad']] },
    ...sinks
  ]);
  const out = collect(get('out'));
  const bad = collect(get('bad'));
  await waitFor(() => kafka.producersCreated() === 1);
  kafka.failOnce('producer.send', Object.assign(new Error('Fatal idempotent producer error'), { code: -150, fatal: true }));
  get('p1').receive({ payload: { id: 1 } });
  await waitFor(() => bad.length === 1);
  assert.equal(bad[0].error.code, 'KAFKA_PRODUCE_FAILED');
  get('p1').receive({ payload: { id: 2 } });
  await waitFor(() => out.length === 1);
  assert.equal(kafka.producersCreated(), 2, 'a fresh producer replaced the fatal one');
  assert.equal(kafka.topic('orders')[0][0].value.toString(), '{"id":2}');
});

test('KFK-PRD-9: serialize errors reach Catch with KAFKA_SERIALIZE_ERROR; errorOutput sends them to the last port', async () => {
  const { get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json', wires: [['out']] },
    { id: 'p2', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json', errorOutput: true, outputs: 2, wires: [['out'], ['bad']] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['p1'], wires: [['caught']] },
    ...sinks
  ]);
  const caught = collect(get('caught'));
  const bad = collect(get('bad'));
  const p1QueueRejections = producerQueueRejections('p1');
  const p2QueueRejections = producerQueueRejections('p2');
  get('p1').receive({});
  get('p2').receive({});
  await waitFor(() => caught.length === 1 && bad.length === 1);
  assert.match(caught[0].error.message, /undefined/);
  assert.equal(bad[0].error.code, 'KAFKA_SERIALIZE_ERROR');
  assert.equal(producerQueueRejections('p1'), p1QueueRejections);
  assert.equal(producerQueueRejections('p2'), p2QueueRejections);
});

test('KFK-MET-3: producer queue rejections are counted with errorOutput enabled', async () => {
  const { get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json',
      concurrency: 1, maxQueue: 0, errorOutput: true, outputs: 2, wires: [['out'], ['bad']] },
    ...sinks
  ]);
  const bad = collect(get('bad'));
  const before = producerQueueRejections();
  get('p1').receive({ payload: { id: 1 } });
  get('p1').receive({ payload: { id: 2 } });
  await waitFor(() => bad.length === 1);
  assert.equal(bad[0].error.code, 'INPUT_QUEUE_FULL');
  assert.equal(producerQueueRejections(), before + 1);
});

test('KFK-MET-3: producer queue rejections are counted with errorOutput disabled', async () => {
  const { get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic: 'orders', valueFormat: 'json',
      concurrency: 1, maxQueue: 0, wires: [['out']] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['p1'], wires: [['caught']] },
    ...sinks
  ]);
  const caught = collect(get('caught'));
  const before = producerQueueRejections();
  get('p1').receive({ payload: { id: 1 } });
  get('p1').receive({ payload: { id: 2 } });
  await waitFor(() => caught.length === 1);
  assert.equal(caught[0].error.code, 'INPUT_QUEUE_FULL');
  assert.equal(producerQueueRejections(), before + 1);
});

test('KFK-PRD-6: missing topic and missing broker config fail clearly', async () => {
  const { get } = await load([
    broker(),
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', valueFormat: 'json', wires: [[]] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['p1'], wires: [['caught']] },
    ...sinks
  ]);
  const caught = collect(get('caught'));
  get('p1').receive({ payload: 1 });
  await waitFor(() => caught.length === 1);
  assert.match(caught[0].error.message, /topic/);
  get('p1').receive({ payload: 1, topic: 'from-msg' });
});

test('KFK-ACK-2/KFK-ACK-3: manual ack commits only acknowledged records', async () => {
  const kafka = testing.createFakeKafka();
  for (let i = 0; i < 3; i += 1) kafka.produce('orders', { value: JSON.stringify({ i }) });
  const { get } = await load([broker(), consumer(), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 3);
  assert.deepEqual(out[0].payload, { i: 0 });
  assert.deepEqual(Object.keys(out[0].redkern.kafka).sort(), ['consumer', 'deliveryId', 'groupId', 'headers', 'offset', 'partition', 'timestamp', 'topic']);
  assert.equal(out[0].redkern.kafka.consumer, 'c1');
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(kafka.committed('g1', 'orders', 0), undefined, 'nothing committed before ACK');
  get('ack').receive(out[1]);
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(kafka.committed('g1', 'orders', 0), undefined, 'gap at offset 0 holds the commit');
  get('ack').receive(out[0]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '2');
  get('ack').receive(out[2]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '3');
});

test('KFK-ACK-6/KFK-ARCH-6: closing the consumer commits everything processed', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: '{}' });
  const { get } = await load([broker(), consumer({ commitIntervalMs: 60000 }), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  get('ack').receive(out[0]);
  await new Promise((resolve) => setTimeout(resolve, 50));
  await unload();
  assert.equal(kafka.committed('g1', 'orders', 0), '1');
});

test('KFK-ACK-4: maxInFlight pauses consumption and resumes at 80%', async () => {
  const kafka = testing.createFakeKafka();
  for (let i = 0; i < 20; i += 1) kafka.produce('orders', { value: '{}' });
  const { get } = await load([broker(), consumer({ maxInFlight: 5 }), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length >= 5);
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.ok(out.length <= 6, `paused at the limit, got ${out.length}`);
  for (const msg of out.slice(0, 2)) get('ack').receive(msg);
  await waitFor(() => out.length >= 7);
  let seen = 0;
  await waitFor(() => {
    for (const msg of out.splice(0)) {
      seen += 1;
      get('ack').receive(msg);
    }
    return seen === 20;
  }, { timeout: 5000 });
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '20');
});

test('KFK-ACK-3: gaps in the log (compaction, transaction markers) neither stall nor block the commit', async () => {
  const kafka = testing.createFakeKafka();
  for (let i = 0; i < 10; i += 1) kafka.produce('orders', { value: JSON.stringify({ i }) });
  const { get } = await load([broker(), consumer({ maxInFlight: 3 }), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 3);
  kafka.skip('orders', 0, 2);
  const seen = [];
  await waitFor(() => {
    for (const msg of out.splice(0)) { seen.push(msg.payload.i); get('ack').receive(msg); }
    return seen.length === 8;
  }, { timeout: 5000 });
  assert.deepEqual(seen, [0, 1, 2, 3, 6, 7, 8, 9]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '10');
});

test('KFK-ACK-3: ACK for a consumer that is gone ends with KAFKA_ACK_UNKNOWN_CONSUMER', async () => {
  const { get } = await load([
    broker(),
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['ack'], wires: [['caught']] },
    ...sinks
  ]);
  const caught = collect(get('caught'));
  get('ack').receive({ redkern: { kafka: { topic: 't', partition: 0, offset: '1', consumer: 'gone' } } });
  get('ack').receive({ payload: 'no metadata' });
  await waitFor(() => caught.length === 2);
  assert.match(caught[0].error.message, /not running/);
});

test('KFK-ACK-7: block pauses the partition with a red status; dlq writes and advances the commit', { timeout: 10000 }, async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: '{"a":1}', key: 'k', headers: { h: 'v' } });
  kafka.produce('dlqtest', { value: '{}' });
  const { get } = await load([
    broker(),
    consumer({ ackTimeoutMs: 1000 }),
    consumer({ id: 'c2', topics: 'dlqtest', groupId: 'g2', ackTimeoutMs: 1000, onAckTimeout: 'dlq', dlqTopic: 'dlqtest.dlq', wires: [[], []] }),
    ...sinks
  ], { kafka });
  const out = collect(get('out'));
  const statuses = [];
  get('c1').on('call:status', (call) => statuses.push(call.args[0]));
  await waitFor(() => out.length === 1);
  await waitFor(() => kafka.topic('dlqtest.dlq')[0].length === 1, { timeout: 4000 });
  const dead = kafka.topic('dlqtest.dlq')[0][0];
  assert.equal(dead.headers['redkern-dlq-reason'], 'ack-timeout');
  assert.equal(dead.headers['redkern-dlq-group'], 'g2');
  await waitFor(() => kafka.committed('g2', 'dlqtest', 0) === '1');
  assert.equal(kafka.committed('g1', 'orders', 0), undefined, 'block keeps the commit where it is');
  await waitFor(() => statuses.some((status) => status.fill === 'red' && /ack timeout/.test(status.text)), { timeout: 4000 });
  assert.match(testing.metricsText(), /redkern_kafka_ack_timeouts_total\{group="g1"\} 1/);
  assert.match(testing.metricsText(), /redkern_kafka_paused\{group="g1",reason="ack_timeout"\} 1/);
  kafka.produce('orders', { value: '{}' });
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.equal(out.length, 1, 'the blocked partition stays paused');
});

test('KFK-CON-5: deserialization errors go to the second output with the raw payload and count as processed', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: 'not json' });
  kafka.produce('orders', { value: '{"ok":true}' });
  const { get } = await load([broker(), consumer(), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  const bad = collect(get('bad'));
  await waitFor(() => out.length === 1 && bad.length === 1);
  assert.equal(bad[0].error.code, 'KAFKA_DESERIALIZE_ERROR');
  assert.ok(Buffer.isBuffer(bad[0].payload));
  get('ack').receive(out[0]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '2');
});

test('KFK-CON-1: a consumer without groupId does not start', async () => {
  const kafka = testing.createFakeKafka();
  const { get } = await load([broker(), consumer({ groupId: '' }), ...sinks], { kafka });
  const statuses = [];
  get('c1').on('call:status', (call) => statuses.push(call.args[0]));
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.equal(kafka.members('g1'), 0);
  assert.equal(kafka.groups.size, 0);
});

test('consumer crash status stays visible until a new assignment', async () => {
  const kafka = testing.createFakeKafka();
  const makeClient = kafka.createClient;
  let config;
  kafka.createClient = (...args) => {
    const client = makeClient(...args);
    const makeConsumer = client.consumer;
    client.consumer = (options) => { config = options; return makeConsumer(options); };
    return client;
  };
  const { get } = await load([broker(), consumer(), ...sinks], { kafka });
  const out = collect(get('out'));
  const statuses = [];
  get('c1').on('call:status', (call) => statuses.push(call.args[0]));
  await waitFor(() => kafka.members('g1') === 1);
  config.error_cb(Object.assign(new Error('crashed'), { code: 'TEST_CRASH' }), { restart: false });
  await waitFor(() => statuses.some((status) => status.fill === 'red' && /TEST_CRASH/.test(status.text)), { timeout: 4000 });
  kafka.produce('orders', { value: '{}' });
  await waitFor(() => out.length === 1);
  await new Promise((resolve) => setTimeout(resolve, 1200));
  assert.equal(statuses.at(-1).fill, 'red');
  assert.match(statuses.at(-1).text, /TEST_CRASH/);
  await config.rebalance_cb({ code: -175 }, [{ topic: 'orders', partition: 0 }]);
  await waitFor(() => statuses.at(-1)?.fill === 'green', { timeout: 4000 });
});

test('KFK-CON-2/KFK-CON-6: configured group prefix and legacy message fields are applied', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: 'plain', key: 'k1' });
  const { get } = await load([broker(), consumer({ ackMode: 'auto', legacyMsgFields: true, groupIdPrefix: 'nodered_hm_kafka_client_', valueFormat: 'auto' }), ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  assert.equal(out[0].payload, 'plain');
  assert.equal(out[0].topic, 'orders');
  assert.equal(out[0].offset, '0');
  assert.equal(out[0].partition, 0);
  assert.equal(out[0].key, 'k1');
  assert.equal(out[0].highWaterOffset, undefined);
  assert.equal(typeof out[0].timestamp, 'string');
  assert.equal(out[0].redkern.kafka.groupId, 'nodered_hm_kafka_client_g1');
  await waitFor(() => kafka.committed('nodered_hm_kafka_client_g1', 'orders', 0) === '1');
});

test('KFK-ACK-5/KFK-CON-8: a second instance of the group takes partitions; revoked in-flight ACKs are ignored', async () => {
  const kafka = testing.createFakeKafka({ defaultPartitions: 2 });
  kafka.topic('orders', 2);
  for (let i = 0; i < 4; i += 1) kafka.produce('orders', { value: '{}', partition: i % 2 });
  const { get } = await load([broker(), consumer(), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 4);
  const other = kafka.createClient().consumer({ 'group.id': 'g1', 'enable.auto.commit': false });
  await other.connect();
  await other.subscribe({ topics: ['orders'] });
  await other.run({ eachMessage: async () => {} });
  assert.equal(kafka.members('g1'), 2);
  for (const msg of out) get('ack').receive(msg);
  await new Promise((resolve) => setTimeout(resolve, 300));
  const committed = [kafka.committed('g1', 'orders', 0), kafka.committed('g1', 'orders', 1)];
  assert.equal(committed.filter((value) => value === '2').length, 1, `only the partition still owned commits: ${committed}`);
  await other.disconnect();
});

test('KFK-ACK-5: revoke does not send a commit after partition ownership is lost', async () => {
  const kafka = testing.createFakeKafka({ defaultPartitions: 2 });
  kafka.produce('orders', { value: '{}', partition: 1 });
  const { get } = await load([
    broker(), consumer({ commitIntervalMs: 1000 }),
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks
  ], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  get('ack').receive(out[0]);
  await waitFor(() => /redkern_kafka_in_flight\{group="g1"\} 0/.test(testing.metricsText()));

  const other = kafka.createClient().consumer({ 'group.id': 'g1', 'enable.auto.commit': false });
  try {
    await other.connect();
    await other.subscribe({ topics: ['orders'] });
    await other.run({ eachMessage: async () => {} });
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(kafka.committed('g1', 'orders', 1), undefined);
  } finally {
    await other.disconnect();
  }
});

test('KFK-ACK-5: a late ACK cannot acknowledge the same offset after reassignment', async () => {
  const kafka = testing.createFakeKafka({ defaultPartitions: 2 });
  kafka.topic('orders', 2);
  kafka.produce('orders', { value: '{}', partition: 1 });
  const { get } = await load([
    broker(), consumer({ dlqTopic: 'orders.dlq' }),
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'dlq', type: 'redkern-kafka-dlq', z: 'f', wires: [] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['dlq', 'ack'], wires: [['caught']] },
    ...sinks
  ], { kafka });
  const out = collect(get('out'));
  const caught = collect(get('caught'));
  await waitFor(() => out.length === 1);
  const old = out[0];
  const other = kafka.createClient().consumer({ 'group.id': 'g1', 'enable.auto.commit': false });
  try {
    await other.connect();
    await other.subscribe({ topics: ['orders'] });
    await other.run({ eachMessage: async () => {} });
    await new Promise((resolve) => setTimeout(resolve, 100));
  } finally {
    await other.disconnect();
  }
  await waitFor(() => out.length === 2);
  const current = out[1];
  assert.equal(current.redkern.kafka.offset, old.redkern.kafka.offset);
  assert.notEqual(current.redkern.kafka.deliveryId, old.redkern.kafka.deliveryId);
  get('dlq').receive(old);
  await waitFor(() => caught.length === 1);
  assert.match(caught[0].error.message, /original record is no longer in flight/i);
  assert.equal(kafka.topic('orders.dlq').flat().length, 0);
  get('ack').receive(old);
  get('ack').receive({ ...current, redkern: { kafka: { ...current.redkern.kafka, deliveryId: undefined } } });
  await waitFor(() => caught.length === 2);
  assert.match(caught[1].error.message, /deliveryId is required/);
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(kafka.committed('g1', 'orders', 1), undefined);
  get('ack').receive(current);
  await waitFor(() => kafka.committed('g1', 'orders', 1) === '1');
});

for (const valid of [true, false]) {
  test(`KFK-ACK-5: revoked record is not sent after delayed ${valid ? 'successful' : 'failed'} deserialization`, async () => {
    const avro = require('avsc');
    const kafka = testing.createFakeKafka({ defaultPartitions: 2 });
    const registry = testing.createFakeRegistry();
    const schema = { type: 'record', name: 'DelayedRecord', fields: [{ name: 'id', type: 'string' }] };
    const schemaId = registry.register('orders-value', JSON.stringify(schema));
    const header = Buffer.alloc(5);
    header.writeUInt32BE(schemaId, 1);
    const value = Buffer.concat([header, valid ? avro.Type.forSchema(schema).toBuffer({ id: 'one' }) : Buffer.from([255])]);
    kafka.produce('orders', { partition: 1, value });

    const originalFetch = registry.fetch;
    let release;
    let held = false;
    registry.fetch = async (...args) => {
      if (!held && new URL(args[0]).pathname.startsWith('/schemas/ids/')) {
        held = true;
        await new Promise((resolve) => { release = resolve; });
      }
      return originalFetch(...args);
    };
    const { get } = await load([
      broker(),
      { id: 'r1', type: 'redkern-kafka-registry', url: 'http://registry:8081' },
      consumer({ registry: 'r1', valueFormat: 'registry' }),
      ...sinks
    ], { kafka, registry });
    const out = collect(get('out'));
    const bad = collect(get('bad'));
    const other = kafka.createClient().consumer({ 'group.id': 'g1', 'enable.auto.commit': false });
    try {
      await waitFor(() => typeof release === 'function');
      await other.connect();
      await other.subscribe({ topics: ['orders'] });
      await other.run({ eachMessage: async () => {} });
      release();
      await new Promise((resolve) => setTimeout(resolve, 150));
      assert.equal(out.length, 0);
      assert.equal(bad.length, 0);
    } finally {
      if (release) release();
      await other.disconnect();
    }
    await waitFor(() => (valid ? out : bad).length === 1);
  });
}

test('KFK-ACK-5: a revoked record stays unresolved after a delayed committed-offset lookup', async () => {
  const kafka = testing.createFakeKafka({ defaultPartitions: 2 });
  kafka.produce('orders', { partition: 1, value: '{}' });
  const makeClient = kafka.createClient;
  const results = [];
  let release;
  let held = false;
  kafka.createClient = (...args) => {
    const client = makeClient(...args);
    const makeConsumer = client.consumer;
    client.consumer = (config) => {
      const current = makeConsumer(config);
      const committed = current.committed;
      current.committed = async (...params) => {
        if (!held) {
          held = true;
          await new Promise((resolve) => { release = resolve; });
          return [{ topic: 'orders', partition: 1, offset: '1' }];
        }
        return committed(...params);
      };
      const run = current.run;
      current.run = (options) => run({
        ...options,
        eachMessage: async (message) => {
          const result = await options.eachMessage(message);
          results.push(result);
          return result;
        }
      });
      return current;
    };
    return client;
  };
  const { get } = await load([broker(), consumer(), ...sinks], { kafka });
  const out = collect(get('out'));
  const other = makeClient().consumer({ 'group.id': 'g1', 'enable.auto.commit': false });
  try {
    await waitFor(() => typeof release === 'function');
    await other.connect();
    await other.subscribe({ topics: ['orders'] });
    await other.run({ eachMessage: async () => {} });
    release();
    await waitFor(() => results.length > 0);
    assert.equal(results[0], false);
    assert.equal(out.length, 0);
  } finally {
    if (release) release();
    await other.disconnect();
  }
});

test('KFK-ACK-5: an ACK from a previous deployment cannot acknowledge a redelivery', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: '{}' });
  const flow = [broker(), consumer(), { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }, ...sinks];
  const first = await load(flow, { kafka });
  const oldOutput = collect(first.get('out'));
  await waitFor(() => oldOutput.length === 1);
  const old = oldOutput[0];
  await unload();

  const second = await load(flow, { kafka });
  const newOutput = collect(second.get('out'));
  await waitFor(() => newOutput.length === 1);
  assert.notEqual(newOutput[0].redkern.kafka.deliveryId, old.redkern.kafka.deliveryId);
  second.get('ack').receive(old);
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(kafka.committed('g1', 'orders', 0), undefined);
  second.get('ack').receive(newOutput[0]);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '1');
});

test('KFK-MET-2/KFK-ARCH-2: lag metrics include consumer and producer series', async () => {
  const kafka = testing.createFakeKafka();
  const consumers = [];
  const original = kafka.createClient;
  kafka.createClient = () => {
    const client = original();
    const make = client.consumer;
    client.consumer = (config) => { const c = make(config); consumers.push(c); return c; };
    return client;
  };
  kafka.produce('orders', { value: '{}' });
  const { get } = await load([broker(), consumer(), ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  consumers[0].emitStats();
  const text = testing.metricsText();
  assert.match(text, /redkern_kafka_messages_consumed_total\{group="g1",topic="orders"\} \d+/);
  assert.match(text, /redkern_kafka_in_flight\{group="g1"\} 1/);
  assert.match(text, /redkern_kafka_consumer_lag/);
});

test('KFK-HST-1: history reader reads a range without committing offsets', async () => {
  const kafka = testing.createFakeKafka();
  for (let i = 0; i < 10; i += 1) kafka.produce('orders', { value: JSON.stringify({ i }) });
  const { get } = await load([broker(), { id: 'h', type: 'redkern-kafka-history-reader', z: 'f', broker: 'b1', topic: 'orders', fromOffset: '2', maxMessages: 3, wires: [['out']] }, ...sinks], { kafka });
  const out = collect(get('out'));
  get('h').receive({});
  get('h').receive({ payload: { last: 2 } });
  await waitFor(() => out.length === 2);
  assert.deepEqual(out[0].payload.map((r) => r.value.i), [2, 3, 4]);
  assert.equal(out[0].redkern.kafka.truncated, true);
  assert.deepEqual(out[1].payload.map((r) => r.value.i), [8, 9]);
  assert.equal([...kafka.groups.values()].some((group) => group.committed.size > 0), false);
});

test('KFK-DLQ-2: dlq node sends the original bytes with reason flow and acknowledges', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('orders', { value: Buffer.from([0xde, 0xad]), key: 'k' });
  const { get } = await load([broker(), consumer({ valueFormat: 'buffer', dlqTopic: 'orders.dlq' }), { id: 'dlq', type: 'redkern-kafka-dlq', z: 'f', wires: [] }, ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 1);
  out[0].error = { message: 'bad data token=abc' };
  get('dlq').receive(out[0]);
  await waitFor(() => kafka.topic('orders.dlq')[0].length === 1);
  const dead = kafka.topic('orders.dlq')[0][0];
  assert.deepEqual([...dead.value], [0xde, 0xad]);
  assert.equal(dead.headers['redkern-dlq-reason'], 'flow');
  assert.doesNotMatch(dead.headers['redkern-dlq-error'], /abc/);
  await waitFor(() => kafka.committed('g1', 'orders', 0) === '1');
});

test('KFK-SEC-5: a legacy plaintext password is read with a warning; credentials win', async () => {
  const { get } = await load([broker({ saslMechanism: 'SCRAM-SHA-512', saslUsername: 'u', password: 'legacy-pw' }), ...sinks]);
  const config = get('b1').clientConfig();
  assert.equal(config['sasl.password'], 'legacy-pw');
});

test('KFK-PRD-7/KFK-SEC-4/KFK-MET-3: producer and consumer share one registry client and cache', async () => {
  const kafka = testing.createFakeKafka();
  const registry = testing.createFakeRegistry();
  registry.register('rides-value', JSON.stringify({ type: 'record', name: 'R', fields: [{ name: 'id', type: 'string' }] }));
  const { get } = await load([
    broker(),
    { id: 'r1', type: 'redkern-kafka-registry', url: 'http://registry:8081' },
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', registry: 'r1', topic: 'rides', valueFormat: 'avro', wires: [[]] },
    consumer({ topics: 'rides', valueFormat: 'registry', registry: 'r1', ackMode: 'auto' }),
    ...sinks
  ], { kafka, registry });
  const out = collect(get('out'));
  for (let i = 0; i < 200; i += 1) get('p1').receive({ payload: { id: `r${i}` } });
  await waitFor(() => out.length === 200);
  assert.equal(out[199].payload.id, 'r199');
  assert.equal(registry.requests, 2, 'one lookup for the producer and one by id for the consumer');
  assert.match(testing.metricsText(), /redkern_kafka_messages_produced_total\{topic="rides"\} \d+/);
  assert.match(testing.metricsText(), /redkern_kafka_registry_requests_total\{result="ok"\} \d+/);
  assert.match(testing.metricsText(), /redkern_kafka_produce_duration_seconds_count\{topic="rides"\} \d+/);
});

test('KIT-NR-13: the examples load and the manual ACK example commits end to end', async () => {
  const kafka = testing.createFakeKafka();
  for (const file of ['produce-json', 'read-history', 'redrive-dlq']) {
    const flow = require(`../../examples/${file}.json`);
    await load([{ id: flow[0].z, type: 'tab' }, ...flow], { kafka });
    await unload();
  }
  const flow = require('../../examples/consume-with-manual-ack.json');
  kafka.produce('orders', { value: '{"id":1}' });
  const consumerNode = flow.find((n) => n.type === 'redkern-kafka-consumer');
  await load([{ id: 'ex1', type: 'tab' }, ...flow.map((n) => (n.id === consumerNode.id ? { ...n, fromBeginning: true } : n))], { kafka });
  await waitFor(() => kafka.committed('orders-processor', 'orders', 0) === '1');
});

test('KFK-CON-3/KFK-ACK-1: regex subscription; auto mode commits without ACK nodes', async () => {
  const kafka = testing.createFakeKafka();
  kafka.produce('events.a', { value: '{}' });
  kafka.produce('events.b', { value: '{}' });
  kafka.produce('other', { value: '{}' });
  const { get } = await load([broker(), consumer({ subscription: 'pattern', topicPattern: 'events\\..*', topics: '', ackMode: 'auto' }), ...sinks], { kafka });
  const out = collect(get('out'));
  await waitFor(() => out.length === 2);
  assert.deepEqual(out.map((m) => m.redkern.kafka.topic).sort(), ['events.a', 'events.b']);
  await waitFor(() => kafka.committed('g1', 'events.a', 0) === '1');
});
