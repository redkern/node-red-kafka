'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { batchProducer } = require('./kafkajs-batch-producer.js');

test('batch resolves each record only after broker acknowledgement with its own offset', async () => {
  let acknowledge;
  const sent = [];
  const client = {
    connect: async () => {},
    disconnect: async () => {},
    send: (record) => {
      sent.push(record);
      return new Promise((resolve) => { acknowledge = resolve; });
    }
  };
  const producer = batchProducer(client, 'one-partition');
  let settled = 0;
  const results = [0, 1, 2].map((value) => producer.send({
    topic: 'one-partition', messages: [{ value: String(value) }]
  }).then((result) => { settled += 1; return result; }));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sent.length, 1);
  assert.deepEqual(sent[0].messages.map((message) => message.value), ['0', '1', '2']);
  assert.equal(settled, 0);
  acknowledge([{ partition: 0, baseOffset: '9007199254740993' }]);
  assert.deepEqual((await Promise.all(results)).map((result) => result[0].offset),
    ['9007199254740993', '9007199254740994', '9007199254740995']);
  await producer.disconnect();
});

test('batch error reaches every record and disconnect waits for the pending batch', async () => {
  const failure = new Error('broker rejected batch');
  let rejectBatch;
  let disconnected = false;
  const producer = batchProducer({
    send: () => new Promise((_resolve, reject) => { rejectBatch = reject; }),
    disconnect: async () => { disconnected = true; }
  }, 'one-partition');
  const records = [0, 1].map(() => producer.send({ topic: 'one-partition', messages: [{ value: 'x' }] }));
  const outcomes = Promise.allSettled(records);
  await new Promise((resolve) => setImmediate(resolve));
  const closing = producer.disconnect();
  assert.equal(disconnected, false);
  assert.throws(() => producer.send({ topic: 'one-partition', messages: [{ value: 'x' }] }), /closing/);
  rejectBatch(failure);
  assert.deepEqual((await outcomes).map((outcome) => outcome.reason), [failure, failure]);
  await closing;
  assert.equal(disconnected, true);
});
