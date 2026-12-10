'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const http = require('node:http');
const path = require('node:path');
const { Kafka, logLevel } = require('kafkajs');
const { createFakeRegistry } = require('../../lib/fake-registry.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const topic = `redkern-flow-load-${randomUUID()}`;

function createAdmin() {
  return new Kafka({ brokers, clientId: 'redkern-flow-load-admin', logLevel: logLevel.NOTHING }).admin();
}

function runLoad(testTopic, options) {
  const child = fork(path.join(__dirname, '../integration/load.js'), [JSON.stringify({
    bootstrap: brokers.join(','), topic: testTopic, rate: 10000, concurrency: 256, forceGc: true, ...options
  })], {
    execArgv: ['--expose-gc', '--require', path.join(__dirname, 'kafkajs-load-register.js')],
    stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    env: { ...process.env, KAFKAJS_SPIKE_TOPIC: testTopic }
  });
  return new Promise((resolve, reject) => {
    child.on('message', (message) => message.error ? reject(new Error(message.error)) : resolve(message));
    child.on('error', reject);
    child.on('exit', (code) => {
      if (code !== 0) reject(new Error(`load child exited with ${code}`));
    });
  });
}

test('JSON Node-RED load gate with KafkaJS', { timeout: 120000 }, async (t) => {
  const admin = createAdmin();
  await admin.connect();
  try {
    await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
    const result = await runLoad(topic, { format: 'json', durationMs: 10000 });
    t.diagnostic(JSON.stringify({
      batch: process.env.KAFKAJS_SPIKE_BATCH || false, offered: result.offered,
      observedProduced: result.observedProduced, produced: result.produced,
      handled: result.handled, windowProduced: result.windowProduced, rejected: result.rejected,
      inputErrors: result.inputErrors, errorCodes: result.errorCodes, offeringMs: result.offeringMs,
      drainMs: result.drainMs, generator: result.generator, cpuPercent: result.cpuPercent,
      eventLoop: result.eventLoop, maxQueue: Math.max(...result.queue)
    }));
    assert.equal(result.offered, 100000);
    assert.equal(result.observedProduced, result.produced);
    assert.equal(result.queueRejections, result.rejected);
    assert.equal(result.handled, result.offered);
    assert.deepEqual(result.errorCodes, {});
    assert.equal(result.rejected, 0);
    assert.ok(result.windowProduced >= 97000, `only ${result.windowProduced} ACKs within 10 seconds`);
    const third = Math.floor(result.queue.length / 3);
    const early = Math.max(...result.queue.slice(0, third));
    const late = Math.max(...result.queue.slice(third, 2 * third));
    assert.ok(late <= Math.max(early * 1.5, 2000), `queue grew from ${early} to ${late}`);
    assert.equal(result.queue.at(-1), 0);
    assert.equal((await admin.fetchTopicOffsets(topic))[0].high, '100000');
  } finally {
    await admin.deleteTopics({ topics: [topic] });
    await admin.disconnect();
  }
});

test('Protobuf Node-RED load and invalid-input gates with KafkaJS', {
  timeout: 180000, skip: process.env.KAFKAJS_SPIKE_PROTO_LOAD === '1' ? false : 'set KAFKAJS_SPIKE_PROTO_LOAD=1'
}, async (t) => {
  const protoTopic = `${topic}-proto`;
  const admin = createAdmin();
  const registry = createFakeRegistry();
  registry.register(`${protoTopic}-value`, `syntax = "proto3";
    package uklon.rides;
    message RideCreated {
      string ride_id = 1;
      int64 driver_id = 2;
      message Point { double lat = 1; double lng = 2; }
      Point pickup = 3;
      repeated string tags = 4;
    }`, 'PROTOBUF');
  // The shared integration harness loads the host's native addon, unavailable in this container.
  const server = http.createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    const result = await registry.fetch(`http://registry${request.url}`, { method: request.method, body: body || undefined });
    response.writeHead(result.status, { 'content-type': 'application/vnd.schemaregistry.v1+json' });
    response.end(JSON.stringify(await result.json()));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  let connected = false;
  let created = false;
  try {
    await admin.connect();
    connected = true;
    await admin.createTopics({ topics: [{ topic: protoTopic, numPartitions: 1, replicationFactor: 1 }] });
    created = true;
    const registryUrl = `http://127.0.0.1:${server.address().port}`;
    const before = registry.requests;
    const valid = await runLoad(protoTopic, { format: 'protobuf', durationMs: 15000, registryUrl });
    const requests = registry.requests - before;
    t.diagnostic(`valid protobuf: ${JSON.stringify({
      offered: valid.offered, produced: valid.produced, windowProduced: valid.windowProduced,
      rejected: valid.rejected, inputErrors: valid.inputErrors, registryRequests: requests,
      generator: valid.generator, drainMs: valid.drainMs, cpuPercent: valid.cpuPercent,
      eventLoop: valid.eventLoop, gc: valid.gc, resourceUsage: valid.resourceUsage,
      worstRejectionIntervals: valid.worstRejectionIntervals
    })}`);
    await t.test('valid records meet the delivery and throughput gates', async () => {
      assert.equal(valid.offered, 150000);
      assert.equal(valid.observedProduced, valid.produced);
      assert.equal(valid.handled, valid.offered);
      assert.equal(valid.queueRejections, valid.rejected);
      assert.equal(valid.rejected, 0);
      assert.equal(valid.serializeErrors, 0);
      assert.deepEqual(valid.errorCodes, {});
      assert.ok(valid.windowProduced >= 145500, `only ${valid.windowProduced} ACKs within 15 seconds`);
      assert.ok(requests <= 2, `unexpected Schema Registry requests: ${requests}`);
      assert.equal((await admin.fetchTopicOffsets(protoTopic))[0].high, '150000');
      const validThird = Math.max(1, Math.floor(valid.heap.length / 3));
      assert.ok(Math.min(...valid.heap.slice(-validThird)) - Math.max(...valid.heap.slice(0, validThird)) < 32 * 1048576);
    });

    const beforeInvalid = registry.requests;
    const offsetsBeforeInvalid = await admin.fetchTopicOffsets(protoTopic);
    const invalid = await runLoad(protoTopic, { format: 'protobuf', durationMs: 15000, registryUrl, invalid: true });
    t.diagnostic(`invalid protobuf: ${JSON.stringify({
      offered: invalid.offered, produced: invalid.produced, serializeErrors: invalid.serializeErrors,
      windowSerializeErrors: invalid.windowSerializeErrors, rejected: invalid.rejected
    })}`);
    assert.equal(invalid.offered, 150000);
    assert.equal(invalid.handled, invalid.offered);
    assert.equal(invalid.queueRejections, invalid.rejected);
    assert.equal(invalid.produced, 0);
    assert.equal(invalid.rejected, 0);
    assert.equal(invalid.serializeErrors, 150000);
    assert.deepEqual(invalid.errorCodes, {});
    assert.ok(registry.requests - beforeInvalid <= 2);
    assert.deepEqual(await admin.fetchTopicOffsets(protoTopic), offsetsBeforeInvalid);
    const invalidThird = Math.max(1, Math.floor(invalid.heap.length / 3));
    assert.ok(Math.min(...invalid.heap.slice(-invalidThird)) - Math.max(...invalid.heap.slice(0, invalidThird)) < 32 * 1048576);
    assert.ok(invalid.windowSerializeErrors >= 145500);
  } finally {
    if (created) await admin.deleteTopics({ topics: [protoTopic] });
    if (connected) await admin.disconnect();
    server.closeAllConnections();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
});
