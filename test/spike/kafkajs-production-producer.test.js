'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const { Kafka, logLevel } = require('kafkajs');
const { createClient } = require('../../lib/client/index.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');

const suffix = randomUUID();
const topic = `redkern-production-producer-${suffix}`;
const secure = process.env.KAFKAJS_SPIKE_SECURE === '1';
const clientConfig = {
  'bootstrap.servers': brokers.join(','),
  'client.id': 'redkern-production-producer-adapter',
  'security.protocol': secure ? 'sasl_ssl' : 'plaintext',
  'socket.connection.setup.timeout.ms': 10000,
  'socket.timeout.ms': 30000,
  'message.max.bytes': 1048576
};
const kafkaOptions = {
  brokers,
  clientId: 'redkern-production-producer-verify',
  logLevel: logLevel.NOTHING
};
if (secure) {
  const { KAFKAJS_SPIKE_CA, KAFKAJS_SPIKE_USER, KAFKAJS_SPIKE_PASSWORD } = process.env;
  if (!KAFKAJS_SPIKE_CA || !KAFKAJS_SPIKE_USER || !KAFKAJS_SPIKE_PASSWORD) {
    throw new Error('Secure producer verification requires CA, username and password');
  }
  const ca = fs.readFileSync(KAFKAJS_SPIKE_CA);
  clientConfig['sasl.mechanisms'] = 'SCRAM-SHA-512';
  clientConfig['sasl.username'] = KAFKAJS_SPIKE_USER;
  clientConfig['sasl.password'] = KAFKAJS_SPIKE_PASSWORD;
  clientConfig['ssl.ca.pem'] = ca;
  kafkaOptions.ssl = { ca: [ca] };
  kafkaOptions.sasl = { mechanism: 'scram-sha-512', username: KAFKAJS_SPIKE_USER, password: KAFKAJS_SPIKE_PASSWORD };
}
const kafka = new Kafka(kafkaOptions);
const admin = kafka.admin();
const client = createClient(clientConfig);
let consumer;

async function waitFor(predicate, timeout = 30000) {
  const until = Date.now() + timeout;
  while (Date.now() < until) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for Kafka producer records');
}

test.before(async () => {
  await admin.connect();
  await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
});

test.after(async () => {
  if (consumer) await consumer.disconnect();
  await admin.deleteTopics({ topics: [topic] });
  await admin.disconnect();
});

test('production factory producer writes plain, gzip, snappy and LZ4 records with KafkaJS', { timeout: 60000 }, async () => {
  let offset = 0;
  for (const codec of ['none', 'gzip', 'snappy', 'lz4']) {
    const producer = client.producer({
      acks: -1,
      'enable.idempotence': true,
      'compression.codec': codec
    });
    try {
      await producer.connect();
      const [result] = await producer.send({
        topic,
        messages: [{ key: codec, value: `value-${codec}`, headers: { codec } }]
      });
      assert.equal(result.topicName, topic);
      assert.equal(result.partition, 0);
      assert.equal(result.baseOffset, String(offset));
      offset += 1;
    } finally {
      await producer.disconnect();
    }
  }

  const drainingProducer = client.producer({ acks: -1, 'enable.idempotence': true });
  await drainingProducer.connect();
  const sends = Array.from({ length: 16 }, (_, index) => drainingProducer.send({
    topic, messages: [{ key: `batch-${index}`, value: `value-batch-${index}` }]
  }));
  const disconnecting = drainingProducer.disconnect();
  const batchResults = await Promise.all(sends);
  await disconnecting;
  assert.deepEqual(batchResults.map(([result]) => result.baseOffset),
    Array.from({ length: 16 }, (_, index) => String(index + offset)));

  const noAckProducer = client.producer({ acks: 0, 'compression.codec': 'none' });
  try {
    await noAckProducer.connect();
    await noAckProducer.send({ topic, messages: [{ key: 'no-ack', value: 'value-no-ack' }] });
  } finally {
    await noAckProducer.disconnect();
  }

  consumer = kafka.consumer({ groupId: `redkern-production-producer-${suffix}` });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  const received = [];
  await consumer.run({ eachMessage: async ({ message }) => {
    received.push({ key: message.key.toString(), value: message.value.toString(), header: message.headers.codec?.toString() });
  } });
  await waitFor(() => received.length === offset + 17);
  assert.deepEqual(received, [
    { key: 'none', value: 'value-none', header: 'none' },
    { key: 'gzip', value: 'value-gzip', header: 'gzip' },
    { key: 'snappy', value: 'value-snappy', header: 'snappy' },
    { key: 'lz4', value: 'value-lz4', header: 'lz4' },
    ...Array.from({ length: 16 }, (_, index) => ({
      key: `batch-${index}`, value: `value-batch-${index}`, header: undefined
    })),
    { key: 'no-ack', value: 'value-no-ack', header: undefined }
  ]);
});
