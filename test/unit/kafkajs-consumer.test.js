'use strict';

const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const test = require('node:test');
const { createKafkaJSConsumer } = require('../../lib/client/kafkajs-consumer.js');
const { createClient } = require('../../lib/client/index.js');
const { RD } = require('../../lib/errors.js');

function fixture(config = {}) {
  const raw = new EventEmitter();
  raw.events = { REBALANCING: 'rebalancing', GROUP_JOIN: 'group_join', CRASH: 'crash' };
  raw.seeks = [];
  raw.pauses = [];
  raw.resumes = [];
  raw.connect = async () => {};
  raw.disconnect = async () => {};
  raw.subscribe = async (options) => { raw.subscription = options; };
  raw.run = async (options) => { raw.runOptions = options; };
  raw.commitOffsets = async (offsets) => { raw.commits = offsets; };
  raw.seek = (offset) => raw.seeks.push(offset);
  raw.pause = (partitions) => raw.pauses.push(partitions);
  raw.resume = (partitions) => raw.resumes.push(partitions);
  const admin = {
    connect: async () => {},
    disconnect: async () => {},
    fetchOffsets: async () => [],
    fetchTopicOffsets: async () => [{ partition: 0, offset: '20' }]
  };
  const kafka = {
    consumer(options) { raw.options = options; return raw; },
    admin() { return admin; }
  };
  const client = createKafkaJSConsumer(kafka, {
    'group.id': 'orders-group',
    'session.timeout.ms': 9000,
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': false,
    ...config
  });
  return { client, raw, admin };
}

function batch(topic, partition, offsets) {
  return {
    topic,
    partition,
    messages: offsets.map((offset) => ({ offset: String(offset) }))
  };
}

function batchContext(value, resolved, pause = () => () => {}) {
  return {
    batch: value,
    resolveOffset: (offset) => resolved.push(offset),
    heartbeat: async () => {},
    pause,
    isRunning: () => true,
    isStale: () => false
  };
}

test('production client factory creates consumers through the KafkaJS adapter', () => {
  const client = createClient({
    'bootstrap.servers': '127.0.0.1:9092',
    'client.id': 'adapter-factory-test',
    'security.protocol': 'plaintext'
  });
  const consumer = client.consumer({ 'group.id': 'adapter-factory-test' });

  assert.equal(typeof consumer.connect, 'function');
  assert.equal(typeof consumer.subscribe, 'function');
  assert.equal(typeof consumer.run, 'function');
  assert.equal(typeof consumer.committed, 'function');
  assert.equal(typeof consumer.commitOffsets, 'function');
  assert.equal(typeof consumer.seek, 'function');
  assert.equal(consumer.assignment, undefined);
});

test('consumer fetch limits map to KafkaJS byte bounds', () => {
  const { raw } = fixture({ 'fetch.max.bytes': 8_388_608, 'message.max.bytes': 2_097_152 });
  assert.equal(raw.options.maxBytes, 8_388_608);
  assert.equal(raw.options.maxBytesPerPartition, 2_097_152);
});

test('KafkaJS batch adapter leaves a deferred offset unresolved and continues other partitions', async () => {
  const { client, raw } = fixture();
  await client.connect();
  await client.subscribe({ topics: ['orders'] });
  await client.run({
    partitionsConsumedConcurrently: 32,
    async eachMessage({ topic, pause }) {
      if (topic === 'blocked') {
        pause();
        return false;
      }
      return true;
    }
  });

  const blockedOffsets = [];
  const flowingOffsets = [];
  await Promise.all([
    raw.runOptions.eachBatch(batchContext(batch('blocked', 0, [10, 11]), blockedOffsets)),
    raw.runOptions.eachBatch(batchContext(batch('flowing', 0, [20]), flowingOffsets))
  ]);

  assert.deepEqual(blockedOffsets, []);
  assert.deepEqual(flowingOffsets, ['20']);
  assert.equal(raw.options.groupId, 'orders-group');
  assert.equal(raw.subscription.fromBeginning, true);
  assert.equal(raw.runOptions.autoCommit, false);
  assert.equal(raw.runOptions.eachBatchAutoResolve, false);
  await client.disconnect();
});

test('KafkaJS batch adapter surfaces callback failures without resolving their offsets', async () => {
  const { client, raw } = fixture();
  await client.connect();
  await client.subscribe({ topics: ['orders'] });
  await client.run({
    async eachMessage() {
      throw Object.assign(new Error('delivery failed'), { code: 'DELIVERY_FAILED' });
    }
  });
  const resolved = [];

  await assert.rejects(
    raw.runOptions.eachBatch(batchContext(batch('orders', 0, [10]), resolved)),
    { code: 'DELIVERY_FAILED' }
  );
  assert.deepEqual(resolved, []);
  await client.disconnect();
});

test('a pending heartbeat failure prevents resolving the processed offset', async () => {
  const rebalances = [];
  const { client, raw } = fixture({
    'session.timeout.ms': 3000,
    rebalance_cb: (error, assignment) => { rebalances.push({ code: error.code, assignment }); }
  });
  let releaseDelivery;
  let rejectHeartbeat;
  let heartbeatStarted;
  const started = new Promise((resolve) => { heartbeatStarted = resolve; });
  const failure = new Error('heartbeat failed');
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  await client.run({
    eachMessage: () => new Promise((resolve) => { releaseDelivery = resolve; })
  });
  const resolved = [];
  const context = batchContext(batch('orders', 0, [10]), resolved);
  context.heartbeat = () => {
    heartbeatStarted();
    return new Promise((resolve, reject) => { rejectHeartbeat = reject; });
  };
  const processing = raw.runOptions.eachBatch(context);
  let timeout;
  try {
    await Promise.race([
      started,
      new Promise((resolve, reject) => { timeout = setTimeout(() => reject(new Error('heartbeat did not start')), 3000); })
    ]);
  } finally {
    clearTimeout(timeout);
  }
  releaseDelivery(true);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(resolved, []);
  rejectHeartbeat(failure);
  await assert.rejects(processing, (error) => error === failure);
  assert.deepEqual(resolved, []);
  assert.deepEqual(rebalances.map((entry) => entry.code), [RD.ASSIGN_PARTITIONS, RD.REVOKE_PARTITIONS]);
  await client.disconnect();
});

test('KafkaJS group events synchronously fence revoked partitions and seek replacements', async () => {
  const calls = [];
  const { client, raw } = fixture({
    rebalance_cb: async (error, assignment) => {
      calls.push({ code: error.code, assignment });
      if (error.code === RD.ASSIGN_PARTITIONS) {
        return assignment.map((item) => ({ ...item, offset: -1 }));
      }
      return undefined;
    }
  });
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  raw.emit(raw.events.REBALANCING, { payload: {} });

  assert.equal(calls[0].code, RD.ASSIGN_PARTITIONS);
  assert.deepEqual(calls[0].assignment, [{ topic: 'orders', partition: 0 }]);
  assert.deepEqual(raw.seeks, [{ topic: 'orders', partition: 0, offset: '20' }]);
  assert.equal(calls[1].code, RD.REVOKE_PARTITIONS);
  assert.deepEqual(calls[1].assignment, [{ topic: 'orders', partition: 0 }]);
  assert.deepEqual(raw.pauses, [[{ topic: 'orders', partitions: [0] }]]);
  assert.deepEqual(raw.resumes, [[{ topic: 'orders', partitions: [0] }]]);
  await client.disconnect();
});

test('KafkaJS group join fences the prior assignment even if REBALANCING was not emitted', async () => {
  const calls = [];
  let releaseRevoke;
  const { client, raw } = fixture({
    rebalance_cb: async (error, assignment) => {
      calls.push({ code: error.code, assignment });
      if (error.code === RD.REVOKE_PARTITIONS) {
        await new Promise((resolve) => { releaseRevoke = resolve; });
      }
    }
  });
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  calls.length = 0;

  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  assert.equal(calls[0].code, RD.REVOKE_PARTITIONS);
  assert.equal(calls.length, 1);
  releaseRevoke();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(calls[1].code, RD.ASSIGN_PARTITIONS);
  await client.disconnect();
});

test('revoked assignment cannot seek or resume after an asynchronous assignment callback', async () => {
  let releaseAssignment;
  const { client, raw } = fixture({
    rebalance_cb: async (error, assignment) => {
      if (error.code === RD.ASSIGN_PARTITIONS) {
        await new Promise((resolve) => { releaseAssignment = resolve; });
        return assignment.map((item) => ({ ...item, offset: -1 }));
      }
    }
  });
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  raw.emit(raw.events.REBALANCING, { payload: {} });
  releaseAssignment();
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(raw.seeks, []);
  assert.deepEqual(raw.resumes, []);
  await client.disconnect();
});

test('revoked assignment cannot seek or resume after a delayed watermark lookup', async () => {
  let releaseLookup;
  const { client, raw, admin } = fixture({
    rebalance_cb: async (error, assignment) =>
      error.code === RD.ASSIGN_PARTITIONS
        ? assignment.map((item) => ({ ...item, offset: -1 }))
        : undefined
  });
  admin.fetchTopicOffsets = () => new Promise((resolve) => { releaseLookup = resolve; });
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  raw.emit(raw.events.REBALANCING, { payload: {} });
  releaseLookup([{ partition: 0, offset: '20' }]);
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(raw.seeks, []);
  assert.deepEqual(raw.resumes, []);
  await client.disconnect();
});

test('assignment failures leave the partition paused and surface the error', async () => {
  const failure = new Error('watermark unavailable');
  const reports = [];
  const { client, raw, admin } = fixture({
    rebalance_cb: async (error, assignment) =>
      error.code === RD.ASSIGN_PARTITIONS
        ? assignment.map((item) => ({ ...item, offset: -1 }))
        : undefined,
    error_cb: (error, state) => reports.push({ error, state })
  });
  admin.fetchTopicOffsets = async () => { throw failure; };
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));

  assert.deepEqual(raw.resumes, []);
  assert.equal(reports[0].error, failure);
  assert.equal(reports[0].state.restart, false);
  await client.disconnect();
});

test('KafkaJS crash events surface the original error and restart state', async () => {
  const reports = [];
  const rebalances = [];
  const { client, raw } = fixture({
    rebalance_cb: (error) => { rebalances.push(error.code); },
    error_cb: (error, state) => reports.push({ error, state })
  });
  await client.connect();
  raw.emit(raw.events.GROUP_JOIN, { payload: { memberAssignment: { orders: [0] } } });
  await new Promise((resolve) => setImmediate(resolve));
  const error = Object.assign(new Error('group authorization denied'), {
    code: RD.GROUP_AUTHORIZATION_FAILED
  });
  raw.emit(raw.events.CRASH, { payload: { error, restart: false } });

  assert.equal(reports[0].error, error);
  assert.deepEqual(reports[0].state, { error, restart: false });
  assert.deepEqual(rebalances, [RD.ASSIGN_PARTITIONS, RD.REVOKE_PARTITIONS]);
  await client.disconnect();
});

test('KafkaJS committed offsets are returned in request order with missing offsets marked unset', async () => {
  const { client, admin } = fixture();
  admin.fetchOffsets = async () => [{
    topic: 'orders',
    partitions: [{ partition: 1, offset: '17' }]
  }];
  await client.connect();

  assert.deepEqual(await client.committed([
    { topic: 'orders', partition: 1 },
    { topic: 'orders', partition: 2 }
  ]), [
    { topic: 'orders', partition: 1, offset: '17' },
    { topic: 'orders', partition: 2, offset: '-1' }
  ]);
  await client.disconnect();
});
