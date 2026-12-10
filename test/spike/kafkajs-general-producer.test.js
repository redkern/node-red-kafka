'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { randomUUID } = require('node:crypto');
const { Kafka, logLevel, Partitioners } = require('kafkajs');
const { generalBatchProducer } = require('./kafkajs-batch-producer.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const options = { brokers, clientId: 'redkern-general-batch', logLevel: logLevel.NOTHING };
if (process.env.KAFKAJS_SPIKE_SECURE === '1') {
  options.ssl = { ca: [readFileSync(process.env.KAFKAJS_SPIKE_CA, 'utf8')] };
  options.sasl = { mechanism: 'scram-sha-512', username: process.env.KAFKAJS_SPIKE_USER,
    password: process.env.KAFKAJS_SPIKE_PASSWORD };
}

test('bounded batching delivers multiple topics and partitions with exact offsets, keys and headers', {
  timeout: 90000
}, async () => {
  const kafka = new Kafka(options);
  const admin = kafka.admin();
  const producer = generalBatchProducer(kafka);
  const topicNames = [`redkern-general-${randomUUID()}`, `redkern-general-${randomUUID()}`];
  const reader = kafka.consumer({ groupId: `redkern-general-${randomUUID()}` });
  const received = [];
  let topicsCreated = false;
  try {
    await admin.connect();
    await admin.createTopics({ topics: topicNames.map((topic) => ({
      topic, numPartitions: 4, replicationFactor: 1
    })) });
    topicsCreated = true;
    await producer.connect();
    await Promise.all(topicNames.flatMap((topic) => Array.from({ length: 4 }, (_, partition) =>
      producer.send({ topic, messages: [{ partition, value: 'seed' }] }))));
    const records = topicNames.flatMap((topic) => Array.from({ length: 300 }, (_, index) => {
      const key = index % 3 === 0 ? Buffer.from([0, index % 256, 255]) : index % 3 === 1 ? '' : `ключ-${index}`;
      const message = { key, value: `${topic}-record-${index}`, headers: { trace: `trace-${index}` } };
      if (index % 2 === 0) message.partition = index % 4;
      return { topic, message, index };
    }));
    const expectedPartitioner = Partitioners.DefaultPartitioner();
    const partitionMetadata = [0, 1, 2, 3].map((partitionId) => ({ partitionId, leader: 1 }));
    const expectedPartitions = records.map(({ topic, message }) => message.partition ??
      expectedPartitioner({ topic, partitionMetadata, message }));
    const sends = records.map(({ topic, message }) => producer.send({ topic, messages: [message] }));
    // Disconnect must flush every accepted record; no separate send or manual flush is allowed.
    const closing = producer.disconnect();
    const results = await Promise.all(sends);
    await closing;
    await reader.connect();
    await reader.subscribe({ topics: topicNames, fromBeginning: true });
    await reader.run({ autoCommit: false, eachMessage: async (record) => { received.push(record); } });
    const deadline = Date.now() + 30000;
    while (received.length < records.length + 8 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.equal(received.length, records.length + 8);
    const byValue = new Map(received.map((record) => [record.message.value.toString(), record]));
    for (const [index, { topic, message, index: topicIndex }] of records.entries()) {
      const actual = byValue.get(message.value);
      assert.ok(actual, `missing ${message.value}`);
      assert.equal(actual.topic, topic);
      assert.equal(actual.partition, expectedPartitions[index]);
      assert.deepEqual(results[index], [{
        topic, partition: actual.partition, offset: actual.message.offset
      }]);
      assert.ok(BigInt(actual.message.offset) >= 1n);
      assert.deepEqual(actual.message.key, Buffer.isBuffer(message.key) ? message.key : Buffer.from(message.key));
      assert.equal(actual.message.headers.trace.toString(), `trace-${topicIndex}`);
    }
  } finally {
    await reader.disconnect();
    await producer.disconnect();
    if (topicsCreated) await admin.deleteTopics({ topics: topicNames });
    await admin.disconnect();
  }
});
