'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Kafka, logLevel } = require('kafkajs');
const helper = require('node-red-node-test-helper');
const testing = require('../../testing.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');

const id = randomUUID();
const topic = `redkern-flow-spike-${id}`;
const groupId = `redkern-flow-spike-${id}`;
const kafka = new Kafka({ brokers, clientId: 'redkern-flow-spike', logLevel: logLevel.NOTHING });
const admin = kafka.admin();
const joins = [];

// This adapter is limited to the single-member test below. It does not implement
// revocation handling, range reads, security configuration or other palette APIs.
function createClient(config) {
  assert.equal(config['security.protocol'], 'plaintext');
  return {
    producer(options) {
      assert.equal(options['compression.codec'], 'none');
      const producer = kafka.producer({ idempotent: options['enable.idempotence'], maxInFlightRequests: 1 });
      return {
        connect: () => producer.connect(),
        disconnect: () => producer.disconnect(),
        send: (record) => producer.send({ ...record, acks: options.acks })
      };
    },
    consumer(options) {
      assert.equal(options['group.id'], groupId);
      assert.equal(options['enable.auto.commit'], false);
      const consumer = kafka.consumer({ groupId, sessionTimeout: options['session.timeout.ms'] });
      consumer.on(consumer.events.GROUP_JOIN, (event) => { joins.push(event.payload); });
      return {
        connect: () => consumer.connect(),
        subscribe: ({ topics }) => consumer.subscribe({ topics, fromBeginning: options['auto.offset.reset'] === 'earliest' }),
        run: (settings) => consumer.run({ ...settings, autoCommit: false }),
        commitOffsets: (offsets) => consumer.commitOffsets(offsets),
        async committed(partitions) {
          const result = await admin.fetchOffsets({ groupId, topics: [...new Set(partitions.map((item) => item.topic))] });
          return partitions.map((item) => result.find((entry) => entry.topic === item.topic).partitions.find((entry) => entry.partition === item.partition));
        },
        disconnect: () => consumer.disconnect()
      };
    }
  };
}

async function waitFor(predicate, timeout = 30000) {
  const until = Date.now() + timeout;
  while (Date.now() < until) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for flow condition');
}

async function committed(partition = 0) {
  return (await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions
    .find((entry) => entry.partition === partition).offset;
}

helper.init(require.resolve('node-red'));
test.before(async () => {
  await admin.connect();
  await admin.createTopics({ topics: [{ topic, numPartitions: 4, replicationFactor: 1 }] });
  testing.install(null, { kafka: { createClient } });
});
test.after(async () => {
  await helper.unload();
  testing.uninstall(null);
  await admin.deleteTopics({ topics: [topic] });
  await admin.disconnect();
});

test('single-member Node-RED flow keeps commits behind an unacknowledged gap', { timeout: 90000 }, async () => {
  const nodes = ['broker', 'consumer', 'producer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await new Promise((resolve) => helper.load(nodes, [
    { id: 'f', type: 'tab' },
    { id: 'b1', type: 'redkern-kafka-broker', brokers: brokers.join(','), saslMechanism: 'none', statisticsIntervalMs: 0 },
    { id: 'p1', type: 'redkern-kafka-producer', z: 'f', broker: 'b1', topic, valueFormat: 'json', wires: [['sent']] },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId, fromBeginning: true,
      ackMode: 'manual', commitIntervalMs: 100, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'sent', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ], resolve));
  const received = [];
  const sent = [];
  const errors = [];
  helper.getNode('out').on('input', (message) => received.push(message));
  helper.getNode('sent').on('input', (message) => sent.push(message));
  helper.getNode('bad').on('input', (message) => errors.push(message));
  await waitFor(() => joins.length === 1);
  for (let index = 0; index < 3; index += 1) {
    helper.getNode('p1').receive({ payload: { index }, partition: 0 });
    await waitFor(() => sent.length === index + 1);
  }
  await waitFor(() => received.length === 3 && sent.length === 3, 60000);
  assert.deepEqual(received.map((message) => message.payload.index), [0, 1, 2]);
  assert.deepEqual(received.map((message) => message.redkern.kafka.offset), ['0', '1', '2']);
  assert.deepEqual(sent.map((message) => message.redkern.kafka.offset), ['0', '1', '2']);
  assert.deepEqual(errors, []);
  assert.equal(await committed(), '-1');
  helper.getNode('ack').receive(received[1]);
  await new Promise((resolve) => setTimeout(resolve, 400));
  assert.equal(await committed(), '-1');
  helper.getNode('ack').receive(received[0]);
  await waitFor(async () => await committed() === '2');
  helper.getNode('ack').receive(received[2]);
  await waitFor(async () => await committed() === '3');
  assert.equal(joins.length, 1, 'this experiment does not support a rebalance');
});

test('characterizes a stale ACK after reassignment with the unsafe test adapter', { timeout: 90000 }, async () => {
  const received = [];
  const sent = [];
  helper.getNode('out').on('input', (message) => received.push(message));
  helper.getNode('sent').on('input', (message) => sent.push(message));
  for (let partition = 0; partition < 4; partition += 1) {
    helper.getNode('p1').receive({ payload: { partition }, partition });
    await waitFor(() => sent.length === partition + 1);
  }
  await waitFor(() => received.length === 4);
  const second = kafka.consumer({ groupId });
  const secondJoins = [];
  const secondReceived = [];
  let secondConnected = false;
  second.on(second.events.GROUP_JOIN, (event) => secondJoins.push(event.payload));
  try {
    await second.connect();
    secondConnected = true;
    await second.subscribe({ topic, fromBeginning: true });
    await second.run({
      autoCommit: false,
      eachMessage: async (record) => { secondReceived.push(record); }
    });
    await waitFor(() => joins.length >= 2 && secondJoins.length >= 1);
    const newAssignment = joins[joins.length - 1].memberAssignment[topic] || [];
    const secondAssignment = secondJoins[secondJoins.length - 1].memberAssignment[topic] || [];
    assert.equal(newAssignment.length, 2);
    assert.equal(secondAssignment.length, 2);
    const revoked = secondAssignment[0];
    const stale = received.find((message) => message.redkern.kafka.partition === revoked);
    assert.ok(stale);
    await waitFor(() => secondReceived.some((record) => record.partition === revoked
      && record.message.offset === stale.redkern.kafka.offset));
    const before = await committed(revoked);
    assert.ok(BigInt(before) <= BigInt(stale.redkern.kafka.offset));
    helper.getNode('ack').receive(stale);
    const next = (BigInt(stale.redkern.kafka.offset) + 1n).toString();
    await waitFor(async () => await committed(revoked) === next);
    console.log(`Unsafe adapter committed ${topic}:${revoked}:${next} after reassignment without the new owner's ACK`);
    await helper.unload();
    await second.disconnect();
    secondConnected = false;

    const verifierProducer = kafka.producer();
    const verifier = kafka.consumer({ groupId });
    const replayed = [];
    try {
      await verifierProducer.connect();
      await verifierProducer.send({ topic, messages: [{ partition: revoked, value: 'restart-sentinel' }] });
      await verifier.connect();
      await verifier.subscribe({ topic, fromBeginning: true });
      await verifier.run({ autoCommit: false, eachMessage: async (record) => { replayed.push(record); } });
      await waitFor(() => replayed.some((record) => record.partition === revoked
        && record.message.value.toString() === 'restart-sentinel'));
      assert.equal(replayed.some((record) => record.partition === revoked
        && record.message.offset === stale.redkern.kafka.offset), false,
      'the unacknowledged record was skipped on restart after the stale commit');
    } finally {
      await verifier.disconnect();
      await verifierProducer.disconnect();
    }
  } finally {
    if (secondConnected) await second.disconnect();
  }
});
