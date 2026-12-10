'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { fork } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const path = require('node:path');
const { Kafka, logLevel } = require('kafkajs');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const id = randomUUID();
const topic = `redkern-crash-spike-${id}`;
const groupId = `redkern-crash-spike-${id}`;
const kafka = new Kafka({ brokers, clientId: 'redkern-crash-spike', logLevel: logLevel.NOTHING });
const admin = kafka.admin();
const producer = kafka.producer();

async function waitFor(predicate, timeout = 30000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for crash/restart condition');
}

function startWorker(ackDelayMs, overrides = {}) {
  const options = { bootstrap: brokers.join(','), topic, groupId, ackDelayMs, maxInFlight: 200, sessionTimeoutMs: 6000, ...overrides };
  const child = fork(path.join(__dirname, '../integration/worker.js'), [JSON.stringify(options)], {
    execArgv: ['--require', path.join(__dirname, 'kafkajs-worker-register.js')],
    stdio: ['ignore', 'inherit', 'inherit', 'ipc']
  });
  const events = [];
  child.on('message', (event) => events.push(event));
  return { child, events };
}

test('unacknowledged flow records replay after a killed Node-RED process', { timeout: 120000 }, async () => {
  let first;
  let second;
  let partialFirst;
  let partialSecond;
  const partialTopic = `${topic}-partial`;
  const partialGroup = `${groupId}-partial`;
  await admin.connect();
  await producer.connect();
  try {
    await admin.createTopics({ topics: [topic, partialTopic].map((name) => ({
      topic: name, numPartitions: 1, replicationFactor: 1
    })) });
    await producer.send({ topic, messages: Array.from({ length: 400 }, (_, index) => ({ value: String(index) })) });
    first = startWorker(60000);
    await waitFor(() => first.events.filter((event) => event.type === 'processed').length >= 150);
    const firstExit = once(first.child, 'exit');
    assert.equal(first.child.kill('SIGKILL'), true);
    assert.equal((await firstExit)[1], 'SIGKILL');
    assert.equal((await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions[0].offset, '-1');

    second = startWorker(3);
    await waitFor(() => new Set(second.events.filter((event) => event.type === 'processed').map((event) => event.value)).size === 400, 90000);
    await waitFor(async () => (await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions[0].offset === '400');
    const stopped = once(second.child, 'exit');
    second.child.send({ type: 'stop' });
    assert.equal((await stopped)[0], 0);
    console.log(`Replayed all 400 records after kill; first process had delivered ${first.events.filter((event) => event.type === 'processed').length}`);

    await producer.send({ topic: partialTopic, messages: Array.from({ length: 400 }, (_, index) => ({ value: String(index) })) });
    const overrides = { topic: partialTopic, groupId: partialGroup, maxInFlight: 50 };
    partialFirst = startWorker(250, overrides);
    await waitFor(async () => Number((await admin.fetchOffsets({ groupId: partialGroup, topics: [partialTopic] }))[0].partitions[0].offset) >= 50);
    assert.ok(partialFirst.events.filter((event) => event.type === 'processed').length < 400);
    const partialExit = once(partialFirst.child, 'exit');
    assert.equal(partialFirst.child.kill('SIGKILL'), true);
    assert.equal((await partialExit)[1], 'SIGKILL');
    const offsetAfterKill = Number((await admin.fetchOffsets({ groupId: partialGroup, topics: [partialTopic] }))[0].partitions[0].offset);
    assert.ok(offsetAfterKill >= 50 && offsetAfterKill < 400);
    partialSecond = startWorker(3, overrides);
    const allValues = () => new Set([...partialFirst.events, ...partialSecond.events]
      .filter((event) => event.type === 'processed').map((event) => event.value));
    await waitFor(() => allValues().size === 400, 90000);
    await waitFor(async () => (await admin.fetchOffsets({ groupId: partialGroup, topics: [partialTopic] }))[0].partitions[0].offset === '400');
    const replay = partialSecond.events.filter((event) => event.type === 'processed');
    assert.equal(Number(replay[0].offset), offsetAfterKill);
    const partialStopped = once(partialSecond.child, 'exit');
    partialSecond.child.send({ type: 'stop' });
    assert.equal((await partialStopped)[0], 0);
    console.log(`Restart resumed from committed offset ${offsetAfterKill} and accounted for all 400 records`);
  } finally {
    for (const worker of [first, second, partialFirst, partialSecond]) {
      if (worker && worker.child.exitCode === null && worker.child.signalCode === null) {
        const exited = once(worker.child, 'exit');
        worker.child.kill('SIGKILL');
        await exited;
      }
    }
    await producer.disconnect();
    await admin.deleteTopics({ topics: [topic, partialTopic] });
    await admin.disconnect();
  }
});
