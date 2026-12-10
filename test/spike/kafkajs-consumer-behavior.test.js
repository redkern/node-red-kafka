'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { readFileSync } = require('node:fs');
const { Kafka, logLevel } = require('kafkajs');
const { startTopicDiscovery } = require('./kafkajs-topic-discovery.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');

const id = randomUUID();
const prefix = `redkern-behavior-${id}`;
const blockedTopic = `${prefix}-blocked`;
const kafkaOptions = { brokers, clientId: prefix, logLevel: logLevel.NOTHING };
if (process.env.KAFKAJS_SPIKE_SECURE === '1') {
  kafkaOptions.ssl = { ca: [readFileSync(process.env.KAFKAJS_SPIKE_CA, 'utf8')] };
  kafkaOptions.sasl = { mechanism: 'scram-sha-512', username: process.env.KAFKAJS_SPIKE_USER,
    password: process.env.KAFKAJS_SPIKE_PASSWORD };
}
const kafka = new Kafka(kafkaOptions);
const admin = kafka.admin();
const producer = kafka.producer();

async function waitFor(predicate, timeout = 30000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for Kafka condition');
}

test.before(async () => {
  await admin.connect();
  await admin.createTopics({ topics: [{ topic: blockedTopic, numPartitions: 1, replicationFactor: 1 }] });
  await producer.connect();
});

test.after(async () => {
  await producer.disconnect();
  await admin.deleteTopics({ topics: [blockedTopic] });
  await admin.disconnect();
});

test('periodic public topic discovery preserves commits and redelivers unfinished work', { timeout: 90000 }, async () => {
  const groupId = `${prefix}-regex`;
  const pattern = new RegExp(`^${prefix}-regex-`);
  const first = `${prefix}-regex-initial`;
  const later = `${prefix}-regex-later`;
  // Use dedicated names so the initial subscription and later addition are unambiguous.
  await admin.createTopics({ topics: [{ topic: first, numPartitions: 1, replicationFactor: 1 }] });
  const firstConsumer = kafka.consumer({ groupId, metadataMaxAge: 1000, maxWaitTimeInMs: 1000 });
  const received = [];
  let discovery;
  try {
    await firstConsumer.connect();
    await firstConsumer.subscribe({ topic: pattern, fromBeginning: true });
    await firstConsumer.run({ autoCommit: false, eachMessage: async (record) => { received.push(record); } });
    await producer.send({ topic: first, messages: [{ value: 'initial' }] });
    await waitFor(() => received.some((record) => record.topic === first));
    await firstConsumer.commitOffsets([{ topic: first, partition: 0, offset: '1' }]);
    await producer.send({ topic: first, messages: [{ value: 'pending' }] });
    await waitFor(() => received.some((record) => record.message.value.toString() === 'pending'));
    await admin.createTopics({ topics: [{ topic: later, numPartitions: 1, replicationFactor: 1 }] });
    await producer.send({ topic: later, messages: [{ value: 'later' }] });
    assert.ok((await admin.listTopics()).includes(later));
    await new Promise((resolve) => setTimeout(resolve, 2000));
    assert.equal(received.some((record) => record.topic === later), false);
    discovery = startTopicDiscovery({
      consumer: firstConsumer,
      admin,
      subscribedTopics: new Set([first]),
      pattern,
      intervalMs: 250,
      runOptions: { autoCommit: false, eachMessage: async (record) => { received.push(record); } }
    });
    await waitFor(() => {
      if (discovery.error()) throw discovery.error();
      return received.some((record) => record.topic === later);
    });
    await waitFor(() => received.filter((record) => record.message.value.toString() === 'pending').length === 2);
    assert.equal(received.filter((record) => record.message.value.toString() === 'initial').length, 1);
    assert.equal(received.filter((record) => record.message.value.toString() === 'pending').length, 2);
    assert.equal((await admin.fetchOffsets({ groupId, topics: [first] }))[0].partitions[0].offset, '1');
  } finally {
    await discovery?.stop();
    await firstConsumer.disconnect();
    const topics = await admin.listTopics();
    const created = [first, later].filter((topic) => topics.includes(topic));
    if (created.length) await admin.deleteTopics({ topics: created });
  }
});

test('multiple group members discover a topic without losing committed records', { timeout: 90000 }, async () => {
  const groupId = `${prefix}-regex-members`;
  const pattern = new RegExp(`^${prefix}-regex-members-`);
  const first = `${prefix}-regex-members-initial`;
  const later = `${prefix}-regex-members-later`;
  const consumers = [0, 1].map(() => kafka.consumer({ groupId, metadataMaxAge: 1000, maxWaitTimeInMs: 1000 }));
  const received = [];
  const discoveries = [];
  try {
    await admin.createTopics({ topics: [{ topic: first, numPartitions: 2, replicationFactor: 1 }] });
    for (const consumer of consumers) {
      await consumer.connect();
      await consumer.subscribe({ topic: pattern, fromBeginning: true });
      await consumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          received.push({ topic, partition, value: message.value.toString() });
          await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
        }
      });
    }
    await waitFor(async () => (await admin.describeGroups([groupId])).groups[0]?.members.length === 2);
    await admin.createTopics({ topics: [{ topic: later, numPartitions: 2, replicationFactor: 1 }] });
    await producer.send({ topic: later, messages: [
      { partition: 0, value: 'partition-0' }, { partition: 1, value: 'partition-1' }
    ] });
    discoveries.push(...consumers.map((consumer) => startTopicDiscovery({
      consumer,
      admin,
      subscribedTopics: new Set([first]),
      pattern,
      intervalMs: 250,
      runOptions: {
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {
          received.push({ topic, partition, value: message.value.toString() });
          await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
        }
      }
    })));
    await waitFor(() => {
      const discovered = received.filter((record) => record.topic === later);
      const values = new Set(discovered.map((record) => record.value));
      return values.has('partition-0') && values.has('partition-1');
    });
    const records = received.filter((record) => record.topic === later);
    assert.deepEqual(records.map(({ value }) => value).sort(), ['partition-0', 'partition-1']);
    await waitFor(async () => {
      const currentOffsets = await admin.fetchOffsets({ groupId, topics: [later] });
      return currentOffsets[0].partitions.every(({ offset }) => offset === '1');
    });
    const offsets = await admin.fetchOffsets({ groupId, topics: [later] });
    assert.deepEqual(offsets[0].partitions.map(({ partition, offset }) => [partition, offset]).sort(),
      [[0, '1'], [1, '1']]);
  } finally {
    await Promise.all(discoveries.map((discovery) => discovery.stop()));
    await Promise.all(consumers.map((consumer) => consumer.disconnect()));
    const topics = await admin.listTopics();
    const created = [first, later].filter((topic) => topics.includes(topic));
    if (created.length) await admin.deleteTopics({ topics: created });
  }
});

test('blocked eachMessage without heartbeats can lose its session and replay', { timeout: 90000 }, async () => {
  const groupId = `${prefix}-blocked`;
  const options = { groupId, sessionTimeout: 6000, rebalanceTimeout: 15000, heartbeatInterval: 1000 };
  const first = kafka.consumer(options);
  const second = kafka.consumer(options);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let blocked = false;
  const replayed = [];
  try {
    await producer.send({ topic: blockedTopic, messages: [{ value: 'held-record' }] });
    await first.connect();
    await first.subscribe({ topic: blockedTopic, fromBeginning: true });
    await first.run({ autoCommit: false, eachMessage: async () => {
      blocked = true;
      await gate;
      blocked = false;
    } });
    await waitFor(() => blocked);
    await second.connect();
    await second.subscribe({ topic: blockedTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { replayed.push(record); } });
    await waitFor(() => replayed.some((record) => record.message.value.toString() === 'held-record'));
    assert.equal(blocked, true, 'the first handler must still be held when its record is replayed');
    assert.equal((await admin.fetchOffsets({ groupId, topics: [blockedTopic] }))[0].partitions[0].offset, '-1');
  } finally {
    release();
    await second.disconnect();
    await first.disconnect();
  }
});

test('explicit heartbeats keep a held handler in its group', { timeout: 60000 }, async () => {
  const groupId = `${prefix}-heartbeat`;
  const consumer = kafka.consumer({ groupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let released = false;
  let blocked = false;
  let heartbeats = 0;
  consumer.on(consumer.events.HEARTBEAT, () => { heartbeats += 1; });
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: blockedTopic, fromBeginning: true });
    await consumer.run({ autoCommit: false, eachMessage: async ({ heartbeat }) => {
      blocked = true;
      while (!released) {
        await Promise.race([gate, new Promise((resolve) => setTimeout(resolve, 500))]);
        if (!released) await heartbeat();
      }
    } });
    await waitFor(() => blocked);
    await new Promise((resolve) => setTimeout(resolve, 8000));
    const description = (await admin.describeGroups([groupId])).groups[0];
    assert.equal(description.state, 'Stable');
    assert.equal(description.members.length, 1);
    assert.ok(heartbeats >= 3, `expected repeated heartbeats, got ${heartbeats}`);
  } finally {
    released = true;
    release();
    await consumer.disconnect();
  }
});

test('async rebalance event listener does not delay a group rejoin', { timeout: 90000 }, async () => {
  const groupId = `${prefix}-events`;
  const first = kafka.consumer({ groupId });
  const second = kafka.consumer({ groupId });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let entered = false;
  let completed = false;
  let joins = 0;
  first.on(first.events.GROUP_JOIN, () => { joins += 1; });
  first.on(first.events.REBALANCING, async () => {
    entered = true;
    await gate;
    completed = true;
  });
  try {
    await first.connect();
    await first.subscribe({ topic: blockedTopic, fromBeginning: true });
    await first.run({ autoCommit: false, eachMessage: async () => {} });
    await waitFor(() => joins === 1);
    await second.connect();
    await second.subscribe({ topic: blockedTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async () => {} });
    await waitFor(() => entered && joins >= 2);
    assert.equal(completed, false, 'rejoin finished before the async rebalance listener');
  } finally {
    release();
    await second.disconnect();
    await first.disconnect();
  }
});

test('session expiry can rejoin without a rebalance instrumentation event', { timeout: 60000 }, async () => {
  const groupId = `${prefix}-expired`;
  const consumer = kafka.consumer({ groupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let held = false;
  let joins = 0;
  let rebalances = 0;
  consumer.on(consumer.events.GROUP_JOIN, () => { joins += 1; });
  consumer.on(consumer.events.REBALANCING, () => { rebalances += 1; });
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: blockedTopic, fromBeginning: true });
    await consumer.run({ autoCommit: false, eachMessage: async () => {
      if (!held) {
        held = true;
        await gate;
      }
    } });
    await waitFor(() => held && joins === 1);
    await waitFor(async () => (await admin.describeGroups([groupId])).groups[0].state === 'Empty', 20000);
    release();
    await waitFor(() => joins >= 2, 30000);
    assert.equal(rebalances, 0, 'UNKNOWN_MEMBER_ID can rejoin without REBALANCING');
  } finally {
    release();
    await consumer.disconnect();
  }
});

test('a batch-scoped commit is rejected after session expiry and cannot be reused after rejoin', { timeout: 90000 }, async (t) => {
  const topic = `${prefix}-batch-fence`;
  const groupId = `${prefix}-batch-fence`;
  const options = { groupId, sessionTimeout: 6000, rebalanceTimeout: 15000, heartbeatInterval: 1000 };
  const first = kafka.consumer(options);
  const second = kafka.consumer(options);
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  let scopeActive = false;
  const requestAck = () => {
    if (!scopeActive) return false;
    release();
    return true;
  };
  let firstBatch;
  let failure;
  let finished = false;
  let joins = 0;
  let secondDelivered = false;
  first.on(first.events.GROUP_JOIN, () => { joins += 1; });
  await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
  try {
    await producer.send({ topic, messages: [{ value: 'unacknowledged' }] });
    await first.connect();
    await first.subscribe({ topic, fromBeginning: true });
    await first.run({ autoCommit: false, eachBatchAutoResolve: false, eachBatch: async ({ batch, commitOffsetsIfNecessary }) => {
      if (firstBatch) return;
      firstBatch = batch;
      scopeActive = true;
      try {
        await gate;
        try {
          await commitOffsetsIfNecessary({
            topics: [{ topic, partitions: [{ partition: batch.partition, offset: '1' }] }]
          });
        } catch (error) {
          failure = error;
        }
      } finally {
        scopeActive = false;
        finished = true;
      }
    } });
    await waitFor(() => scopeActive && joins === 1);
    await second.connect();
    await second.subscribe({ topic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async () => { secondDelivered = true; } });
    await waitFor(() => secondDelivered, 30000);
    assert.equal(firstBatch.messages[0].offset, '0');
    assert.equal(requestAck(), true);
    await waitFor(() => finished);
    assert.ok(failure, 'the expired member must not commit the new owner’s unacknowledged record');
    assert.equal(failure.type, 'UNKNOWN_MEMBER_ID');
    t.diagnostic(`Batch-scoped commit rejected: ${failure.type || failure.name}`);
    assert.equal((await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions[0].offset, '-1');
    await waitFor(() => joins >= 2, 30000);
    assert.equal(requestAck(), false, 'a completed batch must never accept another ACK');
    assert.equal((await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions[0].offset, '-1');
  } finally {
    release();
    await first.disconnect();
    await second.disconnect();
    await admin.deleteTopics({ topics: [topic] });
  }
});

test('a concurrent batch remains fenced until other failed batches finish before rejoin', { timeout: 90000 }, async () => {
  const topic = `${prefix}-concurrent-fence`;
  const groupId = `${prefix}-concurrent-fence`;
  const options = { groupId, sessionTimeout: 6000, rebalanceTimeout: 15000, heartbeatInterval: 1000 };
  const first = kafka.consumer(options);
  const second = kafka.consumer(options);
  let releaseHeartbeat;
  let releaseCommit;
  const heartbeatGate = new Promise((resolve) => { releaseHeartbeat = resolve; });
  const commitGate = new Promise((resolve) => { releaseCommit = resolve; });
  const held = new Set();
  const replayed = new Set();
  let heartbeatFailure;
  let commitFailure;
  let joins = 0;
  first.on(first.events.GROUP_JOIN, () => { joins += 1; });
  await admin.createTopics({ topics: [{ topic, numPartitions: 2, replicationFactor: 1 }] });
  try {
    await producer.send({
      topic,
      messages: [{ partition: 0, value: 'zero' }, { partition: 1, value: 'one' }]
    });
    await first.connect();
    await first.subscribe({ topic, fromBeginning: true });
    await first.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 2,
      eachBatch: async ({ batch, heartbeat, commitOffsetsIfNecessary }) => {
        if (held.has(batch.partition)) return;
        held.add(batch.partition);
        if (batch.partition === 0) {
          await heartbeatGate;
          try {
            await heartbeat();
          } catch (error) {
            heartbeatFailure = error;
            throw error;
          }
        } else {
          await commitGate;
          try {
            await commitOffsetsIfNecessary({
              topics: [{ topic, partitions: [{ partition: 1, offset: '1' }] }]
            });
          } catch (error) {
            commitFailure = error;
          }
        }
      }
    });
    await waitFor(() => held.size === 2 && joins === 1);
    await second.connect();
    await second.subscribe({ topic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async ({ partition }) => { replayed.add(partition); } });
    await waitFor(() => replayed.size === 2, 30000);
    releaseHeartbeat();
    await waitFor(() => heartbeatFailure);
    await new Promise((resolve) => setTimeout(resolve, 1500));
    assert.equal(joins, 1, 'rejoin must wait for the other batch to finish');
    releaseCommit();
    await waitFor(() => commitFailure);
    const offsets = (await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions;
    assert.equal(offsets.find(({ partition }) => partition === 1).offset, '-1');
    await waitFor(() => joins >= 2, 30000);
  } finally {
    releaseHeartbeat();
    releaseCommit();
    await first.disconnect();
    await second.disconnect();
    await admin.deleteTopics({ topics: [topic] });
  }
});
