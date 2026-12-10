'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const { Kafka, logLevel } = require('kafkajs');
const { batchProducer } = require('./kafkajs-batch-producer.js');
const { createClient } = require('../../lib/client/index.js');
const { classifyKafkaError, shortCode } = require('../../lib/errors.js');
const { resolveRanges } = require('../../lib/ranges.js');
const Cluster = require('kafkajs/src/cluster');
const socketFactory = require('kafkajs/src/network/socketFactory');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) {
  throw new Error('KAFKAJS_SPIKE_BROKERS must identify an isolated test broker');
}

const secure = process.env.KAFKAJS_SPIKE_SECURE === '1';
const coordinatorErrors = [];
const kafkaOptions = {
  clientId: 'redkern-kafkajs-spike',
  brokers,
  logLevel: secure ? logLevel.DEBUG : logLevel.NOTHING,
  logCreator: () => ({ log }) => {
    if (log.message === 'Tried to find group coordinator' && log.error?.type) {
      coordinatorErrors.push(log.error.type);
    }
  }
};
if (secure) {
  const { KAFKAJS_SPIKE_CA, KAFKAJS_SPIKE_USER, KAFKAJS_SPIKE_PASSWORD } = process.env;
  if (!KAFKAJS_SPIKE_CA || !KAFKAJS_SPIKE_USER || !KAFKAJS_SPIKE_PASSWORD) {
    throw new Error('Secure spike requires CA, username and password');
  }
  kafkaOptions.ssl = { ca: [fs.readFileSync(KAFKAJS_SPIKE_CA, 'utf8')] };
  kafkaOptions.sasl = { mechanism: 'scram-sha-512', username: KAFKAJS_SPIKE_USER, password: KAFKAJS_SPIKE_PASSWORD };
}
const kafka = new Kafka(kafkaOptions);
const suffix = randomUUID();
const topic = `redkern-spike-${suffix}`;
const groupId = `redkern-spike-${suffix}`;
const rebalanceTopic = `redkern-spike-rebalance-${suffix}`;
const batchTopic = `redkern-spike-batch-${suffix}`;
const transactionalTopic = `redkern-spike-transaction-${suffix}`;
const admin = kafka.admin();
const inFlight = Number(process.env.KAFKAJS_SPIKE_IN_FLIGHT || 1);
if (!Number.isInteger(inFlight) || inFlight < 1 || inFlight > 5) {
  throw new Error('KAFKAJS_SPIKE_IN_FLIGHT must be an integer between 1 and 5');
}
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: inFlight });
let consumer;
const extraConsumers = [];

function paletteClientConfig() {
  const config = {
    'bootstrap.servers': brokers.join(','),
    'security.protocol': secure ? 'sasl_ssl' : 'plaintext'
  };
  if (secure) Object.assign(config, {
    'sasl.mechanisms': 'SCRAM-SHA-512',
    'sasl.username': process.env.KAFKAJS_SPIKE_USER,
    'sasl.password': process.env.KAFKAJS_SPIKE_PASSWORD,
    'ssl.ca.location': process.env.KAFKAJS_SPIKE_CA
  });
  return config;
}

async function waitFor(predicate, timeout = 30000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error('Timed out waiting for Kafka condition');
}

test.before(async () => {
  await admin.connect();
  await admin.createTopics({ topics: [
    { topic, numPartitions: 1, replicationFactor: 1 },
    { topic: rebalanceTopic, numPartitions: 4, replicationFactor: 1 },
    { topic: batchTopic, numPartitions: 1, replicationFactor: 1 },
    { topic: transactionalTopic, numPartitions: 1, replicationFactor: 1 }
  ] });
  await producer.connect();
});

test.after(async () => {
  if (consumer) await consumer.disconnect();
  for (const extra of extraConsumers) await extra.disconnect();
  await producer.disconnect();
  await admin.deleteTopics({ topics: [topic, rebalanceTopic, batchTopic, transactionalTopic] });
  await admin.disconnect();
});

test('idempotent producer delivers key, value and headers', { timeout: 60000 }, async () => {
  const messages = ['one', 'two', 'three'].map((value) => ({
    key: 'key', value, headers: { traceparent: 'trace-fixture' }
  }));
  await producer.send({ topic, messages, acks: -1 });
  const received = [];
  consumer = kafka.consumer({ groupId });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({ autoCommit: false, eachMessage: async ({ message }) => {
    received.push(message);
  } });
  await waitFor(() => received.length === messages.length);
  assert.deepEqual(received.map((message) => message.value.toString()), ['one', 'two', 'three']);
  assert.equal(received[0].key.toString(), 'key');
  assert.equal(received[0].headers.traceparent.toString(), 'trace-fixture');
  await consumer.commitOffsets([{ topic, partition: 0, offset: '1' }]);
  const offsets = await admin.fetchOffsets({ groupId, topics: [topic] });
  assert.equal(offsets[0].partitions[0].offset, '1');
  const groups = await admin.describeGroups([groupId]);
  assert.equal(groups.groups[0].state, 'Stable');
  assert.equal(groups.groups[0].members.length, 1);
  await consumer.disconnect();
  consumer = undefined;
});

test('only committed offset survives restart', { timeout: 60000 }, async () => {
  const received = [];
  consumer = kafka.consumer({ groupId });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({ autoCommit: false, eachMessage: async ({ message }) => {
    received.push(message.value.toString());
  } });
  await waitFor(() => received.length === 2);
  assert.deepEqual(received, ['two', 'three']);
  await consumer.disconnect();
  consumer = undefined;
  await waitFor(async () => (await admin.describeGroups([groupId])).groups[0].state === 'Empty');
});

test('admin reads watermarks and timestamp offsets', { timeout: 60000 }, async () => {
  const offsets = await admin.fetchTopicOffsets(topic);
  assert.equal(offsets[0].low, '0');
  assert.equal(offsets[0].high, '3');
  const byTime = await admin.fetchTopicOffsetsByTimestamp(topic, 0);
  assert.equal(byTime[0].partition, 0);
  assert.equal(byTime[0].offset, '0');
});

test('production offset adapter resolves snapshots and timestamps without a consumer group', { timeout: 90000 }, async () => {
  const offsetTopic = `${topic}-offsets`;
  const client = createClient(paletteClientConfig());
  const start = Date.now() - 5000;
  try {
    await admin.createTopics({ topics: [{ topic: offsetTopic, numPartitions: 3, replicationFactor: 1 }] });
    await producer.send({ topic: offsetTopic, messages: [
      { partition: 0, timestamp: String(start), value: 'p0-first' },
      { partition: 0, timestamp: String(start + 2000), value: 'p0-second' },
      { partition: 1, timestamp: String(start + 1000), value: 'p1-first' },
      { partition: 1, timestamp: String(start + 3000), value: 'p1-second' }
    ] });
    const groupsBefore = (await admin.listGroups()).groups.map(({ groupId: id }) => id).sort();
    const lookup = await client.offsets(offsetTopic, { times: [start + 1500, start + 86400000] });
    assert.deepEqual(lookup.partitions, [
      { partition: 0, low: '0', high: '2' },
      { partition: 1, low: '0', high: '2' },
      { partition: 2, low: '0', high: '0' }
    ]);
    assert.deepEqual(lookup.byTime[start + 1500], [
      { partition: 0, offset: '1' }, { partition: 1, offset: '1' }, { partition: 2, offset: '0' }
    ]);
    assert.deepEqual(lookup.byTime[start + 86400000], [
      { partition: 0, offset: '2' }, { partition: 1, offset: '2' }, { partition: 2, offset: '0' }
    ]);
    assert.deepEqual(await resolveRanges(client, offsetTopic, { fromTime: start + 1500 }), [
      { partition: 0, from: '1', to: '2' }, { partition: 1, from: '1', to: '2' }
    ]);
    assert.deepEqual(await resolveRanges(client, offsetTopic, { toTime: start + 86400000, last: 1 }), [
      { partition: 0, from: '1', to: '2' }, { partition: 1, from: '1', to: '2' }
    ]);
    assert.deepEqual((await admin.listGroups()).groups.map(({ groupId: id }) => id).sort(), groupsBefore);
    await assert.rejects(client.offsets(`${offsetTopic}-missing`), { code: 'KAFKA_TOPIC_MISSING' });
    assert.equal((await admin.listTopics()).includes(`${offsetTopic}-missing`), false);
  } finally {
    await admin.deleteTopics({ topics: [offsetTopic] });
  }
});

test('production offset adapter preserves denied topic errors', {
  timeout: 60000, skip: secure && process.env.KAFKAJS_SPIKE_DENIED_TOPIC ? false : 'requires the denied-topic fixture'
}, async () => {
  const client = createClient(paletteClientConfig());
  await assert.rejects(client.offsets(process.env.KAFKAJS_SPIKE_DENIED_TOPIC), (error) => {
    let cause = error;
    while (cause && cause.type !== 'TOPIC_AUTHORIZATION_FAILED') cause = cause.cause;
    assert.ok(cause, 'broker authorization error must remain visible');
    assert.notEqual(error.code, 'KAFKA_TOPIC_MISSING');
    assert.equal(classifyKafkaError(error), 'config');
    assert.equal(shortCode(error), 'KAFKA_TOPIC_AUTHORIZATION_FAILED');
    return true;
  });
});

test('admin high watermark stops at an open transaction despite readable later records', {
  timeout: 90000, skip: secure && process.env.KAFKAJS_SPIKE_TRANSACTIONAL !== '1' ? 'requires transactional-id access' : false
}, async (t) => {
  const txnTopic = `${transactionalTopic}-open-watermark`;
  const writer = kafka.producer({ transactionalId: `${groupId}-open-watermark`, idempotent: true, maxInFlightRequests: 1 });
  const reader = kafka.consumer({ groupId: `${groupId}-open-watermark`, readUncommitted: true });
  let transaction;
  let nativeConsumer;
  try {
    await admin.createTopics({ topics: [{ topic: txnTopic, numPartitions: 1, replicationFactor: 1 }] });
    await writer.connect();
    transaction = await writer.transaction();
    await transaction.send({ topic: txnTopic, messages: [{ value: 'transactional' }] });
    await producer.send({ topic: txnTopic, messages: [{ value: 'later' }] });

    const received = [];
    await reader.connect();
    await reader.subscribe({ topic: txnTopic, fromBeginning: true });
    await reader.run({ autoCommit: false, eachMessage: async ({ message }) => {
      received.push(message.value.toString());
    } });
    await waitFor(() => received.length === 2);
    assert.deepEqual(received, ['transactional', 'later']);
    assert.equal((await admin.fetchTopicOffsets(txnTopic))[0].high, '0');
    const future = Date.now() + 86400000;
    assert.equal((await admin.fetchTopicOffsetsByTimestamp(txnTopic, future))[0].offset, '0');
    const snapshot = await createClient(paletteClientConfig()).offsets(txnTopic, { times: [future] });
    assert.deepEqual(snapshot.partitions, [{ partition: 0, low: '0', high: '0' }]);
    assert.deepEqual(snapshot.byTime[future], [{ partition: 0, offset: '0' }]);

    if (process.env.KAFKAJS_SPIKE_NATIVE_PATH) {
      const { KafkaConsumer } = require(process.env.KAFKAJS_SPIKE_NATIVE_PATH);
      const config = {
        'bootstrap.servers': brokers.join(','),
        'group.id': `${groupId}-native-watermark`,
        'enable.auto.commit': false
      };
      if (secure) Object.assign(config, {
        'security.protocol': 'sasl_ssl',
        'sasl.mechanisms': 'SCRAM-SHA-512',
        'sasl.username': process.env.KAFKAJS_SPIKE_USER,
        'sasl.password': process.env.KAFKAJS_SPIKE_PASSWORD,
        'ssl.ca.location': process.env.KAFKAJS_SPIKE_CA
      });
      nativeConsumer = new KafkaConsumer(config, {});
      const call = (fn) => new Promise((resolve, reject) => fn((error, result) => error ? reject(error) : resolve(result)));
      await call((cb) => nativeConsumer.connect({ timeout: 10000 }, cb));
      const marks = await call((cb) => nativeConsumer.queryWatermarkOffsets(txnTopic, 0, 10000, cb));
      assert.equal(marks.highOffset, 0);
      const byTime = await call((cb) => nativeConsumer.offsetsForTimes(
        [{ topic: txnTopic, partition: 0, offset: future }], 10000, cb
      ));
      assert.equal(byTime[0].offset, -1);
      t.diagnostic('Native and KafkaJS high offsets matched; a missing timestamp returned -1 and 0 respectively');
    } else {
      t.diagnostic('Native comparison not run; set KAFKAJS_SPIKE_NATIVE_PATH to a compatible client');
    }

    await transaction.abort();
    transaction = undefined;
    await waitFor(async () => (await admin.fetchTopicOffsets(txnTopic))[0].high === '3');
  } finally {
    await reader.disconnect();
    if (transaction) await transaction.abort();
    if (nativeConsumer?.isConnected()) {
      await new Promise((resolve, reject) => nativeConsumer.disconnect((error) => error ? reject(error) : resolve()));
    }
    await writer.disconnect();
    await admin.deleteTopics({ topics: [txnTopic] });
  }
});

function privateCluster() {
  const logger = { info() {}, debug() {}, warn() {}, error() {}, namespace() { return logger; }, setLogLevel() {} };
  return new Cluster({
    logger, socketFactory: socketFactory(), brokers, clientId: 'redkern-private-fetch-spike',
    connectionTimeout: 1000, requestTimeout: 30000, enforceRequestTimeout: true,
    metadataMaxAge: 300000, allowAutoTopicCreation: false, isolationLevel: 1,
    ssl: kafkaOptions.ssl,
    sasl: secure ? {
      mechanism: 'scram-sha-512', username: process.env.KAFKAJS_SPIKE_USER, password: process.env.KAFKAJS_SPIKE_PASSWORD
    } : undefined
  });
}

test('private KafkaJS broker API fetches explicit offsets without a group', { timeout: 60000 }, async () => {
  const cluster = privateCluster();
  const groupNames = async () => (await admin.listGroups()).groups.map((group) => group.groupId).sort();
  const before = await groupNames();
  try {
    await cluster.connect();
    await cluster.addTargetTopic(topic);
    const leaders = cluster.findLeaderForPartitions(topic, [0]);
    const nodeId = Object.keys(leaders)[0];
    assert.ok(nodeId);
    const broker = await cluster.findBroker({ nodeId });
    const response = await broker.fetch({
      isolationLevel: 1, maxWaitTime: 1000, minBytes: 1,
      topics: [{ topic, partitions: [{ partition: 0, fetchOffset: '1', maxBytes: 1048576 }] }]
    });
    const partition = response.responses.find((item) => item.topicName === topic).partitions[0];
    assert.equal(partition.errorCode, 0);
    const range = partition.messages.filter((message) => BigInt(message.offset) >= 1n && BigInt(message.offset) < 3n);
    assert.deepEqual(range.map((message) => message.value.toString()), ['two', 'three']);
    assert.deepEqual(await groupNames(), before);
    assert.equal((await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions[0].offset, '1');
  } finally {
    await cluster.disconnect();
  }
});

test('private fetch needs transaction filtering before exposing history records', {
  timeout: 90000, skip: secure && process.env.KAFKAJS_SPIKE_TRANSACTIONAL !== '1' ? 'requires transactional-id access' : false
}, async () => {
  const writer = kafka.producer({ transactionalId: `${groupId}-transaction`, idempotent: true, maxInFlightRequests: 1 });
  const reader = kafka.consumer({ groupId: `${groupId}-transaction-reader` });
  const cluster = privateCluster();
  try {
    await writer.connect();
    for (const [value, commit] of [['visible-one', true], ['aborted', false], ['visible-two', true]]) {
      const transaction = await writer.transaction();
      await transaction.send({ topic: transactionalTopic, messages: [{ value }] });
      if (commit) await transaction.commit();
      else await transaction.abort();
    }
    await cluster.connect();
    await cluster.addTargetTopic(transactionalTopic);
    const nodeId = Object.keys(cluster.findLeaderForPartitions(transactionalTopic, [0]))[0];
    const broker = await cluster.findBroker({ nodeId });
    const response = await broker.fetch({
      isolationLevel: 1, maxWaitTime: 1000, minBytes: 1,
      topics: [{ topic: transactionalTopic, partitions: [{ partition: 0, fetchOffset: '0', maxBytes: 1048576 }] }]
    });
    const partition = response.responses.find((item) => item.topicName === transactionalTopic).partitions[0];
    assert.ok(partition.abortedTransactions.length > 0);
    assert.ok(partition.messages.some((message) => message.value?.toString() === 'aborted'),
      'raw fetch contains data from an aborted transaction');
    const visible = [];
    await reader.connect();
    await reader.subscribe({ topic: transactionalTopic, fromBeginning: true });
    await reader.run({ autoCommit: false, eachMessage: async ({ message }) => { visible.push(message.value.toString()); } });
    await waitFor(() => visible.length === 2);
    assert.deepEqual(visible, ['visible-one', 'visible-two']);
  } finally {
    await reader.disconnect();
    await cluster.disconnect();
    await writer.disconnect();
  }
});

test('experimental batch reports the broker offsets and preserves records', { timeout: 60000 }, async () => {
  const batched = batchProducer(kafka.producer({ idempotent: true, maxInFlightRequests: 1 }), batchTopic);
  const reader = kafka.consumer({ groupId: `${groupId}-batch` });
  const received = [];
  try {
    await batched.connect();
    const sent = await Promise.all(Array.from({ length: 20 }, (_, index) => batched.send({
      topic: batchTopic,
      messages: [{ key: `key-${index}`, value: `value-${index}`, headers: { trace: `trace-${index}` } }]
    })));
    assert.deepEqual(sent.map((result) => result[0].offset), Array.from({ length: 20 }, (_, index) => String(index)));
    await reader.connect();
    await reader.subscribe({ topic: batchTopic, fromBeginning: true });
    await reader.run({ autoCommit: false, eachMessage: async (record) => { received.push(record.message); } });
    await waitFor(() => received.length === 20);
    for (let index = 0; index < 20; index += 1) {
      assert.equal(received[index].offset, sent[index][0].offset);
      assert.equal(received[index].key.toString(), `key-${index}`);
      assert.equal(received[index].value.toString(), `value-${index}`);
      assert.equal(received[index].headers.trace.toString(), `trace-${index}`);
    }
  } finally {
    await reader.disconnect();
    await batched.disconnect();
  }
});

test('invalid SCRAM credentials are rejected', {
  timeout: 60000,
  skip: secure ? false : 'requires the isolated SCRAM/TLS broker'
}, async () => {
  const bad = new Kafka({
    ...kafkaOptions,
    sasl: {
      mechanism: 'scram-sha-512',
      username: process.env.KAFKAJS_SPIKE_USER,
      password: `${process.env.KAFKAJS_SPIKE_PASSWORD}-invalid`
    },
    retry: { retries: 0 }
  }).admin();
  try {
    await assert.rejects(async () => {
      await bad.connect();
      await bad.listTopics();
    }, (error) => {
      console.log(`Bad credentials rejected: ${error.name}, ${error.type || 'no type'}, ${error.cause?.type || 'no cause'}`);
      assert.equal(classifyKafkaError(error), 'auth');
      return error.name === 'KafkaJSSASLAuthenticationError';
    });
  } finally {
    await bad.disconnect();
  }
});

test('untrusted TLS certificate is rejected', {
  timeout: 60000,
  skip: secure ? false : 'requires the isolated SCRAM/TLS broker'
}, async () => {
  assert.ok(process.env.KAFKAJS_SPIKE_UNTRUSTED_CA);
  const bad = new Kafka({
    ...kafkaOptions,
    ssl: { ca: [fs.readFileSync(process.env.KAFKAJS_SPIKE_UNTRUSTED_CA, 'utf8')] },
    sasl: {
      mechanism: 'scram-sha-512',
      username: process.env.KAFKAJS_SPIKE_USER,
      password: process.env.KAFKAJS_SPIKE_PASSWORD
    },
    retry: { retries: 0 }
  }).admin();
  try {
    await assert.rejects(bad.connect(), /certificate|self.signed/i);
  } finally {
    await bad.disconnect();
  }
});

test('broker rejects Describe on an explicitly denied group', {
  timeout: 60000,
  skip: secure ? false : 'requires the isolated SCRAM/TLS broker'
}, async () => {
  const denied = process.env.KAFKAJS_SPIKE_DENIED_GROUP;
  assert.ok(denied, 'KAFKAJS_SPIKE_DENIED_GROUP is required');
  const allowed = await admin.describeGroups([`${groupId}-missing`]);
  assert.equal(allowed.groups[0].state, 'Dead');
  await assert.rejects(admin.describeGroups([denied]), (error) => {
    console.log(`Denied group response: ${error.name}, ${error.type || 'no type'}`);
    return error.name === 'KafkaJSGroupCoordinatorNotFound' || error.type === 'GROUP_AUTHORIZATION_FAILED';
  });
  assert.ok(coordinatorErrors.includes('GROUP_AUTHORIZATION_FAILED'), 'broker authorization failure was logged internally');
});

test('denied group fails closed when KafkaJS normalizes the authorization code', {
  timeout: 60000,
  skip: secure ? false : 'requires the isolated SCRAM/TLS broker'
}, async () => {
  await assert.rejects(admin.describeGroups([process.env.KAFKAJS_SPIKE_DENIED_GROUP]),
    (error) => {
      assert.equal(error.name, 'KafkaJSGroupCoordinatorNotFound');
      assert.notEqual(error.type, 'GROUP_AUTHORIZATION_FAILED');
      return true;
    });
});

test('two consumers rebalance using the advertised KafkaJS assigner', { timeout: 90000 }, async () => {
  const joins = [[], []];
  for (let index = 0; index < 2; index += 1) {
    const member = kafka.consumer({ groupId: `${groupId}-rebalance` });
    extraConsumers.push(member);
    member.on(member.events.GROUP_JOIN, (event) => joins[index].push(event.payload));
    await member.connect();
    await member.subscribe({ topic: rebalanceTopic, fromBeginning: true });
    await member.run({ eachMessage: async () => {} });
    if (index === 0) {
      await waitFor(() => joins[0].some((join) => join.memberAssignment[rebalanceTopic]?.length === 4));
    }
  }
  await waitFor(() => joins.every((events) => events.some(
    (join) => join.memberAssignment[rebalanceTopic]?.length === 2
  )));
  const latest = joins.map((events) => events[events.length - 1]);
  assert.deepEqual(latest.map((join) => join.groupProtocol), ['RoundRobinAssigner', 'RoundRobinAssigner']);
  const assigned = latest.flatMap((join) => join.memberAssignment[rebalanceTopic]).sort();
  assert.deepEqual(assigned, [0, 1, 2, 3]);
  for (const member of extraConsumers.splice(0)) await member.disconnect();
});

test('measures 10000 individually acknowledged sends', { timeout: 120000 }, async () => {
  const count = 10000;
  const concurrency = 256;
  let next = 0;
  const start = performance.now();
  await Promise.all(Array.from({ length: concurrency }, async () => {
    while (true) {
      const current = next++;
      if (current >= count) break;
      await producer.send({ topic, messages: [{ value: String(current) }], acks: -1 });
    }
  }));
  const seconds = (performance.now() - start) / 1000;
  const offsets = await admin.fetchTopicOffsets(topic);
  assert.equal(offsets[0].high, String(count + 3));
  console.log(`KafkaJS individual ACKs (maxInFlightRequests=${inFlight}): ${count} in ${seconds.toFixed(2)}s, ${(count / seconds).toFixed(0)} msg/s`);
});

test('measures 100000 records sent in explicit batches', { timeout: 120000 }, async () => {
  const count = 100000;
  const batchSize = 256;
  const before = BigInt((await admin.fetchTopicOffsets(topic))[0].high);
  const start = performance.now();
  for (let offset = 0; offset < count; offset += batchSize) {
    const length = Math.min(batchSize, count - offset);
    const messages = Array.from({ length }, (_, index) => ({ value: String(offset + index) }));
    await producer.send({ topic, messages, acks: -1 });
  }
  const seconds = (performance.now() - start) / 1000;
  const after = BigInt((await admin.fetchTopicOffsets(topic))[0].high);
  assert.equal(after - before, BigInt(count));
  console.log(`KafkaJS explicit batches: ${count} in ${seconds.toFixed(2)}s, ${(count / seconds).toFixed(0)} msg/s`);
});

test('saturated 10-second individual ACK rate meets 9700/s', {
  timeout: 60000,
  skip: process.env.KAFKAJS_SPIKE_LOAD !== '1' ? 'set KAFKAJS_SPIKE_LOAD=1 for the rate gate' : false
}, async () => {
  const durationMs = 10000;
  const start = performance.now();
  let acknowledged = 0;
  let offered = 0;
  await Promise.all(Array.from({ length: 256 }, async () => {
    while (performance.now() - start < durationMs && offered < 100000) {
      const current = offered++;
      await producer.send({ topic, messages: [{ value: String(current) }], acks: -1 });
      if (performance.now() - start <= durationMs) acknowledged += 1;
    }
  }));
  console.log(`KafkaJS 10s (maxInFlightRequests=${inFlight}): offered=${offered}, acknowledgedInWindow=${acknowledged}`);
  assert.ok(acknowledged >= 97000, `expected >=97000 ACKs in 10 seconds, got ${acknowledged}`);
});
