'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { Kafka, logLevel } = require('kafkajs');
const { startCluster } = require('../integration/harness.js');

test('native palette and KafkaJS agree on keyed and explicit partitions', { timeout: 120000 }, async () => {
  const cluster = await startCluster();
  const topic = `redkern-partitioner-${randomUUID()}`;
  const native = cluster.client.producer({ 'enable.idempotence': false, acks: -1, 'compression.codec': 'none' });
  const kafka = new Kafka({ brokers: cluster.bootstrap.split(','), clientId: 'redkern-partitioner-spike', logLevel: logLevel.NOTHING });
  const javascript = kafka.producer({ maxInFlightRequests: 1 });
  let nativeConnected = false;
  let javascriptConnected = false;
  try {
    await cluster.createTopic(topic);
    await native.connect();
    nativeConnected = true;
    if (!process.env.KAFKAJS_PARTITION_NODE) {
      await javascript.connect();
      javascriptConnected = true;
    }
    const keys = [
      ...Array.from({ length: 48 }, (_, index) => `customer-${index}`),
      '', 'ключ', 'é', '日本語', Buffer.from([0, 1, 127, 128, 255]), Buffer.alloc(0)
    ];
    const inputs = [
      ...keys.map((key) => ({ key })),
      ...Array.from({ length: 4 }, (_, partition) => ({ key: 'customer-0', partition })),
      { key: null, partition: 2 }
    ];
    const actual = [];
    for (const [index, input] of inputs.entries()) {
      const nativeResult = await native.send({ topic, messages: [{ ...input, value: `native-${index}` }] });
      actual.push({ ...input, native: nativeResult[0].partition });
    }
    if (process.env.KAFKAJS_PARTITION_NODE) {
      const child = spawnSync(process.env.KAFKAJS_PARTITION_NODE, [path.join(__dirname, 'kafkajs-partitioner-worker.js')], {
        input: JSON.stringify({ brokers: cluster.bootstrap.split(','), topic, inputs }),
        encoding: 'utf8',
        timeout: 90000
      });
      if (child.error) throw child.error;
      assert.equal(child.status, 0, `KafkaJS worker failed: ${child.stderr}`);
      const partitions = JSON.parse(child.stdout);
      assert.equal(partitions.length, inputs.length);
      for (const [index, partition] of partitions.entries()) actual[index].javascript = partition;
    } else {
      for (const [index, input] of inputs.entries()) {
        const jsResult = await javascript.send({ topic, messages: [{ ...input, value: `js-${index}` }], acks: -1 });
        actual[index].javascript = jsResult[0].partition;
      }
    }
    const mismatches = actual.filter((entry) => entry.native !== entry.javascript);
    assert.deepEqual(mismatches, [], `partition mappings differ for ${mismatches.length} records`);
    const records = await cluster.readAll(topic);
    assert.equal(records.length, inputs.length * 2);
    for (const [index, { key, partition }] of inputs.entries()) {
      const first = records.find((record) => record.value.toString() === `native-${index}`);
      const second = records.find((record) => record.value.toString() === `js-${index}`);
      assert.ok(first && second);
      assert.equal(first.partition, actual[index].native);
      assert.equal(second.partition, actual[index].javascript);
      if (partition !== undefined) assert.equal(first.partition, partition);
      assert.deepEqual(first.key, key === null ? null : Buffer.isBuffer(key) ? key : Buffer.from(key));
      assert.deepEqual(second.key, first.key);
    }
  } finally {
    if (javascriptConnected) await javascript.disconnect();
    if (nativeConnected) await native.disconnect();
    await cluster.stop();
  }
});
