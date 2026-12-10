'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { batchProducer } = require('../../lib/client/batch-producer.js');

const tick = () => new Promise((resolve) => setImmediate(resolve));
const partitions = [0, 1, 2].map((partitionId) => ({ partitionId, leader: 1 }));

function fixture(send, options = {}) {
  const calls = [];
  let disconnected = false;
  const producer = batchProducer({
    connect: async () => {},
    disconnect: async () => { disconnected = true; },
    send: async (request) => { calls.push(request); return send(request); }
  }, {
    getPartitions: async () => partitions,
    partitioner: ({ message }) => Number(message.key || 0) % 3,
    ...options
  });
  return { producer, calls, disconnected: () => disconnected };
}

function metadata({ topic, messages }, baseOffset = '0') {
  return [{ topicName: topic, partition: messages[0].partition, baseOffset }];
}

test('KFK-PRD-3/5: mixed topics and partitions resolve exact per-record offsets only after ACK', async () => {
  const releases = [];
  const { producer, calls } = fixture((request) => new Promise((resolve) => {
    releases.push(() => resolve(metadata(request, '9007199254740993')));
  }));
  let settled = false;
  const result = Promise.all([
    producer.send({ topic: 'first', messages: [{ key: '2', value: 'a' }, { key: '0', value: 'b' }] }),
    producer.send({ topic: 'second', messages: [{ key: '0', value: 'c', partition: 1 }] }),
    producer.send({ topic: 'first', messages: [{ key: '2', value: 'd', headers: { h: 'x' } }] })
  ]).then((value) => { settled = true; return value; });
  await tick();
  assert.equal(calls.length, 3);
  assert.equal(settled, false);
  releases.forEach((release) => release());
  assert.deepEqual(await result, [
    [{ topic: 'first', partition: 2, offset: '9007199254740993' },
      { topic: 'first', partition: 0, offset: '9007199254740993' }],
    [{ topic: 'second', partition: 1, offset: '9007199254740993' }],
    [{ topic: 'first', partition: 2, offset: '9007199254740994' }]
  ]);
  assert.deepEqual(calls.find(({ topic, messages }) => topic === 'first' && messages[0].partition === 2)
    .messages.map(({ value }) => value), ['a', 'd']);
  await producer.disconnect();
});

test('KFK-ARCH-5: active records count toward queue limits and rejected sends have no effects', async () => {
  let release;
  const { producer, calls } = fixture((request) => new Promise((resolve) => {
    release = () => resolve(metadata(request));
  }), { maxRecords: 2 });
  const first = producer.send({ topic: 't', messages: [{ value: 'first' }, { value: 'second' }] });
  await tick();
  assert.throws(() => producer.send({ topic: 't', messages: [{ value: 'overflow' }] }),
    { code: 'KAFKA_PRODUCER_QUEUE_FULL' });
  assert.equal(calls.length, 1);
  release();
  await first;
  await producer.disconnect();
});

test('KFK-ARCH-5: byte limits include headers, release after failures, and bound individual records', async () => {
  const failure = new Error('broker failed');
  const { producer } = fixture(async () => { throw failure; }, { maxBytes: 120, batchBytes: 120 });
  const input = { topic: 't', messages: [{ value: 'a', headers: { h: Buffer.alloc(20) } }] };
  const rejected = assert.rejects(producer.send(input), (error) => error === failure);
  assert.throws(() => producer.send(input), { code: 'KAFKA_PRODUCER_QUEUE_FULL' });
  assert.throws(() => producer.send({ topic: 't', messages: [{ value: Buffer.alloc(121) }] }),
    { code: 'KAFKA_RECORD_TOO_LARGE' });
  await rejected;
  await assert.rejects(producer.send(input), (error) => error === failure);
  await producer.disconnect();
});

test('batches preserve per-partition FIFO and split on record and byte bounds', async () => {
  const { producer, calls } = fixture((request) => metadata(request), { batchSize: 2, batchBytes: 140 });
  await producer.send({ topic: 't', messages: [
    { value: '0' }, { value: '1' }, { value: '2' }, { value: '3' }, { value: '4' }
  ] });
  assert.deepEqual(calls.map(({ messages }) => messages.map(({ value }) => value)), [['0', '1'], ['2', '3'], ['4']]);
  const before = calls.length;
  await producer.send({ topic: 't', messages: [
    { value: 'x'.repeat(30) }, { value: 'y'.repeat(30) }
  ] });
  assert.equal(calls.length - before, 2);
  await producer.disconnect();
});

test('broker or metadata failures reject affected records without failing successful partitions or topics', async () => {
  const denied = new Error('partition denied');
  const missing = new Error('topic metadata unavailable');
  const { producer } = fixture((request) => {
    if (request.messages[0].partition === 1) throw denied;
    return metadata(request, '9');
  }, { getPartitions: async (topic) => {
    if (topic === 'missing') throw missing;
    return partitions;
  } });
  const results = await Promise.allSettled([
    producer.send({ topic: 't', messages: [{ partition: 1, value: 'fail' }] }),
    producer.send({ topic: 't', messages: [{ partition: 2, value: 'ok' }] }),
    producer.send({ topic: 'missing', messages: [{ value: 'fail' }] })
  ]);
  assert.equal(results[0].reason, denied);
  assert.deepEqual(results[1].value, [{ topic: 't', partition: 2, offset: '9' }]);
  assert.equal(results[2].reason, missing);
  await producer.disconnect();
});

test('a partially failed request retains capacity for its still-active records until they finish', async () => {
  const denied = new Error('partition denied');
  let release;
  const { producer } = fixture((request) => {
    if (request.messages[0].partition === 0) throw denied;
    if (request.messages[0].partition === 1) return new Promise((resolve) => {
      release = () => resolve(metadata(request));
    });
    return metadata(request);
  }, { maxRecords: 2 });
  await assert.rejects(producer.send({ topic: 't', messages: [
    { partition: 0, value: 'failed' }, { partition: 1, value: 'still active' }
  ] }), (error) => error === denied);
  assert.throws(() => producer.send({ topic: 't', messages: [{ value: 'one' }, { value: 'two' }] }),
    { code: 'KAFKA_PRODUCER_QUEUE_FULL' });
  release();
  await tick();
  await producer.send({ topic: 't', messages: [
    { partition: 2, value: 'capacity' }, { partition: 2, value: 'released' }
  ] });
  await producer.disconnect();
});

test('invalid acknowledgement metadata is rejected rather than inventing offsets', async () => {
  for (const result of [null, [], [null], [{ partition: 0, topicName: 't', baseOffset: 9007199254740992 }],
    [{ partition: 0, topicName: 'wrong', baseOffset: '0' }],
    [{ partition: 2, topicName: 't', baseOffset: '0' }],
    [{ partition: 0, topicName: 't', baseOffset: '-1' }]]) {
    const { producer } = fixture(() => result);
    await assert.rejects(producer.send({ topic: 't', messages: [{ value: 'x' }] }),
      { code: 'KAFKA_PRODUCE_METADATA' });
    await producer.disconnect();
  }
});

test('KFK-ARCH-6: disconnect drains queued batches and is shared by concurrent callers', async () => {
  let release;
  const { producer, calls, disconnected } = fixture((request) => new Promise((resolve) => {
    release = () => resolve(metadata(request));
  }), { batchSize: 1 });
  const sending = producer.send({ topic: 't', messages: [{ value: '0' }, { value: '1' }] });
  await tick();
  const closing = producer.disconnect();
  assert.equal(producer.disconnect(), closing);
  assert.equal(disconnected(), false);
  assert.throws(() => producer.send({ topic: 't', messages: [{ value: 'late' }] }),
    { code: 'KAFKA_PRODUCER_CLOSING' });
  release();
  await tick();
  assert.equal(calls.length, 2);
  assert.equal(disconnected(), false);
  release();
  await sending;
  await closing;
  assert.equal(disconnected(), true);
});

test('unacknowledged sends do not claim a broker offset', async () => {
  const { producer } = fixture(() => [], { acks: 0 });
  assert.deepEqual(await producer.send({ topic: 't', messages: [{ value: 'x' }] }),
    [{ topic: 't', partition: 0, offset: undefined }]);
  await producer.disconnect();
});

test('invalid multi-record input is rejected before any record is queued', async () => {
  const { producer, calls } = fixture((request) => metadata(request));
  assert.throws(() => producer.send({ topic: 't', messages: [{ value: 'ok' }, { value: 42 }] }),
    { code: 'CONFIG_INVALID' });
  await assert.rejects(producer.send({ topic: 't', messages: [{ partition: 8, value: 'x' }] }),
    { code: 'CONFIG_INVALID' });
  assert.equal(calls.length, 0);
  await producer.disconnect();
});

test('refreshes cached metadata when an explicit partition was added', async () => {
  let lookups = 0;
  const { producer } = fixture((request) => metadata(request), { getPartitions: async () => {
    lookups += 1;
    return lookups === 1 ? partitions.slice(0, 1) : partitions;
  } });
  await producer.send({ topic: 't', messages: [{ partition: 0, value: 'before' }] });
  const result = await producer.send({ topic: 't', messages: [{ partition: 2, value: 'after' }] });
  assert.equal(lookups, 2);
  assert.equal(result[0].partition, 2);
  await producer.disconnect();
});

test('queued records snapshot headers and release admission capacity after success', async () => {
  const { producer, calls } = fixture((request) => metadata(request), { maxRecords: 1 });
  const message = { value: 'before', headers: { repeated: ['first', 'second'], single: 'before' } };
  const sending = producer.send({ topic: 't', messages: [message] });
  message.value = 'after';
  message.headers.repeated.push('third');
  message.headers.single = 'after';
  await sending;
  assert.equal(calls[0].messages[0].value, 'before');
  assert.deepEqual(calls[0].messages[0].headers, { repeated: ['first', 'second'], single: 'before' });
  await producer.send({ topic: 't', messages: [{ value: 'capacity available' }] });
  assert.equal(calls.length, 2);
  await producer.disconnect();
});
