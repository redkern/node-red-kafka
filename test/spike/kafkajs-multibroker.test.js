'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { Kafka, logLevel } = require('kafkajs');
const { readFileSync } = require('node:fs');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
const topic = process.env.KAFKAJS_SPIKE_TOPIC;
const recovery = process.env.KAFKAJS_SPIKE_RECOVERY === '1';
const secure = process.env.KAFKAJS_SPIKE_SECURE === '1';
if (!brokers?.length || !brokers[0] || !topic) throw new Error('Multi-broker fixture configuration is required');

function kafkaOptions(clientId) {
  const options = { brokers, clientId, logLevel: logLevel.NOTHING,
    connectionTimeout: 2000, requestTimeout: 10000, retry: { initialRetryTime: 250, retries: 12 } };
  if (secure) {
    options.ssl = { ca: [readFileSync(process.env.KAFKAJS_SPIKE_CA, 'utf8')] };
    options.sasl = { mechanism: 'scram-sha-512', username: process.env.KAFKAJS_SPIKE_USER,
      password: process.env.KAFKAJS_SPIKE_PASSWORD };
  }
  return options;
}

test('discovers and produces through surviving brokers after a partition leader and bootstrap broker stop', {
  timeout: 120000, skip: recovery
}, async () => {
  const kafka = new Kafka(kafkaOptions('redkern-kafkajs-multibroker'));
  const admin = kafka.admin();
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  const groupId = `redkern-kafkajs-multibroker-${process.pid}`;
  let consumer;
  try {
    await admin.connect();
    const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
    const partitions = metadata.topics[0]?.partitions || [];
    assert.equal(partitions.length, 3);
    for (const partition of partitions) {
      assert.notEqual(partition.leader, 1, `partition ${partition.partitionId} still has stopped broker as leader`);
      assert.ok(partition.isr.length >= 2, `partition ${partition.partitionId} lost the required ISR`);
      assert.equal(partition.replicas.length, 3);
    }

    await producer.connect();
    for (const partition of partitions) {
      await producer.send({
        topic,
        acks: -1,
        messages: Array.from({ length: 5 }, (_, index) => ({
          partition: partition.partitionId,
          key: `p${partition.partitionId}-key`,
          value: `p${partition.partitionId}-record-${index}`
        }))
      });
    }

    consumer = kafka.consumer({ groupId, sessionTimeout: 10000, heartbeatInterval: 3000 });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    const received = [];
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ topic: receivedTopic, partition, message }) => {
        received.push({ topic: receivedTopic, partition, value: message.value.toString() });
      }
    });

    const deadline = Date.now() + 30000;
    while (received.length < 15 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.equal(received.length, 15, 'consumer did not read all replicated records');
    assert.deepEqual(received.map(({ partition, value }) => `${partition}:${value}`).sort(),
      partitions.flatMap(({ partitionId }) =>
        Array.from({ length: 5 }, (_, index) => `${partitionId}:p${partitionId}-record-${index}`)).sort());
    await consumer.commitOffsets(partitions.map(({ partitionId }) => ({
      topic, partition: partitionId, offset: '5'
    })));
    const committed = await admin.fetchOffsets({ groupId, topics: [topic] });
    assert.deepEqual(committed[0].partitions.map(({ partition, offset }) => [partition, offset]).sort(),
      partitions.map(({ partitionId }) => [partitionId, '5']).sort());
  } finally {
    if (consumer) await consumer.disconnect();
    await producer.disconnect().catch(() => {});
    await admin.disconnect().catch(() => {});
  }
});

test('replicates all partitions again after the stopped broker rejoins', {
  timeout: 120000, skip: !recovery
}, async () => {
  const kafka = new Kafka(kafkaOptions('redkern-kafkajs-recovery'));
  const admin = kafka.admin();
  try {
    await admin.connect();
    const deadline = Date.now() + 90000;
    let partitions = [];
    while (Date.now() < deadline) {
      const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
      partitions = metadata.topics[0]?.partitions || [];
      if (partitions.length === 3 && partitions.every(({ replicas, isr }) =>
        replicas.length === 3 && isr.length === 3)) break;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
    assert.equal(partitions.length, 3);
    for (const partition of partitions) {
      assert.equal(partition.isr.length, 3, `partition ${partition.partitionId} did not fully replicate`);
      assert.ok(partition.replicas.includes(partition.leader));
    }
  } finally {
    await admin.disconnect().catch(() => {});
  }
});
