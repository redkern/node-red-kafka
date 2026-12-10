'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createBatchScope } = require('../../lib/client/kafkajs-batch-scope.js');

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

function fixture(overrides = {}) {
  const committed = [];
  const resolved = [];
  let closed = 0;
  const scope = createBatchScope({
    batch: { topic: 't', partition: 0, messages: [{ offset: '0' }, { offset: '1' }] },
    async eachMessage() {},
    async heartbeat() {},
    async commitOffsetsIfNecessary(value) { committed.push(value.topics[0].partitions[0].offset); },
    resolveOffset(offset) { resolved.push(offset); },
    async onClose() { closed += 1; },
    ...overrides
  });
  return { scope, committed, resolved, closed: () => closed };
}

test('batch scope commits acknowledged records while later delivery is held', async () => {
  const held = deferred();
  const entered = deferred();
  const { scope, committed, resolved, closed } = fixture({
    async eachMessage({ message }) {
      if (message.offset === '1') {
        entered.resolve();
        await held.promise;
      }
    }
  });
  const running = scope.run();
  await entered.promise;
  await scope.commit({ topic: 't', partition: 0, offset: '1' });
  assert.deepEqual(committed, ['1']);
  assert.deepEqual(resolved, ['0']);
  held.resolve();
  await scope.commit({ topic: 't', partition: 0, offset: '2' });
  await running;
  assert.deepEqual(resolved, ['0', '1']);
  assert.equal(closed(), 1);
  await assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '2' }), /closed/);
});

test('closing a scope rejects queued commits before releasing held delivery', async () => {
  const held = deferred();
  const entered = deferred();
  const inFlight = deferred();
  const commitStarted = deferred();
  const { scope, committed } = fixture({
    async eachMessage({ message }) {
      if (message.offset === '1') {
        entered.resolve();
        await held.promise;
      }
    },
    async commitOffsetsIfNecessary(value) {
      committed.push(value.topics[0].partitions[0].offset);
      commitStarted.resolve();
      await inFlight.promise;
    },
    async onClose() { held.resolve(); }
  });
  const running = scope.run();
  await entered.promise;
  const first = scope.commit({ topic: 't', partition: 0, offset: '1' });
  await commitStarted.promise;
  const queued = assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '2' }), /closed/);
  scope.stop();
  inFlight.resolve();
  await first;
  await queued;
  await running;
  assert.deepEqual(committed, ['1']);
  await assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '2' }), /closed/);
});

test('heartbeat failure fences the scope and rejects invalid commits', async () => {
  const failure = new Error('heartbeat failed');
  const held = deferred();
  const entered = deferred();
  const { scope, committed } = fixture({
    heartbeatIntervalMs: 1,
    async heartbeat() { throw failure; },
    async eachMessage() {
      entered.resolve();
      await held.promise;
    },
    async onClose() { held.resolve(); }
  });
  const running = scope.run();
  const rejection = assert.rejects(running, (error) => error === failure);
  await entered.promise;
  await assert.rejects(scope.commit({ topic: 't', partition: 1, offset: '1' }), /outside/);
  await assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '3' }), /outside/);
  await rejection;
  assert.deepEqual(committed, []);
  await assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '1' }), /closed/);
});

test('commit cannot pass dispatched records or regress a queued position', async () => {
  const held = deferred();
  const entered = deferred();
  const { scope } = fixture({
    async eachMessage() {
      entered.resolve();
      await held.promise;
    },
    async onClose() { held.resolve(); }
  });
  const offset = (value) => ({ topic: 't', partition: 0, offset: value });
  await assert.rejects(scope.commit(offset('1')), /not started/);
  const running = scope.run();
  await entered.promise;
  await assert.rejects(scope.commit(offset('2')), /outside/);
  await scope.commit(offset('1'));
  await assert.rejects(scope.commit(offset('0')), /outside/);
  scope.stop();
  await running;
});

test('shutdown surfaces delivery and cleanup failures', async () => {
  const held = deferred();
  const entered = deferred();
  const deliveryFailure = new Error('delivery failed');
  const cleanupFailure = new Error('cleanup failed');
  const { scope } = fixture({
    async eachMessage() {
      entered.resolve();
      await held.promise;
      throw deliveryFailure;
    },
    async onClose() {
      held.resolve();
      throw cleanupFailure;
    }
  });
  const running = scope.run();
  const rejection = assert.rejects(running, (error) =>
    error instanceof AggregateError && error.errors.includes(deliveryFailure) && error.errors.includes(cleanupFailure));
  await entered.promise;
  scope.stop();
  await rejection;
});

test('heartbeat failure during an in-flight commit fences queued commits', async () => {
  const held = deferred();
  const entered = deferred();
  const inFlight = deferred();
  const commitStarted = deferred();
  const heartbeatStarted = deferred();
  const failHeartbeat = deferred();
  const failure = new Error('heartbeat failed');
  const { scope } = fixture({
    heartbeatIntervalMs: 1,
    async eachMessage({ message }) {
      if (message.offset === '1') {
        entered.resolve();
        await held.promise;
      }
    },
    async heartbeat() {
      heartbeatStarted.resolve();
      await failHeartbeat.promise;
      throw failure;
    },
    async commitOffsetsIfNecessary() {
      commitStarted.resolve();
      await inFlight.promise;
    },
    async onClose() { held.resolve(); }
  });
  const running = scope.run();
  const failed = assert.rejects(running, (error) => error === failure);
  await entered.promise;
  const first = scope.commit({ topic: 't', partition: 0, offset: '1' });
  await commitStarted.promise;
  const queued = assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '2' }), /closed/);
  await heartbeatStarted.promise;
  failHeartbeat.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  await assert.rejects(scope.commit({ topic: 't', partition: 0, offset: '2' }), /closed/);
  inFlight.resolve();
  await first;
  await queued;
  await failed;
});

test('queued commits retain the validated partition and offset', async () => {
  const held = deferred();
  const commitStarted = deferred();
  const committed = [];
  const { scope } = fixture({
    async commitOffsetsIfNecessary(value) {
      committed.push(value.topics[0].partitions[0]);
      if (committed.length === 1) {
        commitStarted.resolve();
        await held.promise;
      }
    }
  });
  const running = scope.run();
  const first = scope.commit({ topic: 't', partition: 0, offset: '1' });
  await commitStarted.promise;
  const offset = { topic: 't', partition: 0, offset: '2' };
  const second = scope.commit(offset);
  offset.partition = 1;
  offset.offset = '99';
  held.resolve();
  await Promise.all([first, second, running]);
  assert.deepEqual(committed, [{ partition: 0, offset: '1' }, { partition: 0, offset: '2' }]);
});
