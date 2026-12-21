'use strict';

/**
 * Integration harness (spec section 10). Real @confluentinc/kafka-javascript clients talk to a librdkafka
 * mock cluster over TCP; Schema Registry is the in-memory registry served over real HTTP; Node-RED
 * runs through node-red-node-test-helper or, for crash tests, in child processes (worker.js).
 */
const path = require('node:path');
const http = require('node:http');
const { spawn, fork } = require('node:child_process');
const { once } = require('node:events');
const { createFakeRegistry } = require('../../lib/fake-registry.js');
const { createClient } = require('../../lib/client/index.js');

const silentLogger = { info() {}, debug() {}, warn() {}, error() {}, namespace() { return silentLogger; }, setLogLevel() {} };

async function startCluster({ brokers = 3 } = {}) {
  const { KafkaJS, Producer: RawProducer, KafkaConsumer: RawConsumer } = require('@confluentinc/kafka-javascript');
  const child = spawn(process.execPath, [path.join(__dirname, 'mock-cluster.js'), String(brokers)], { stdio: ['pipe', 'pipe', 'inherit'] });
  let buffer = '';
  const bootstrap = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('mock cluster did not start')), 20000);
    child.stdout.on('data', (chunk) => {
      buffer += chunk;
      const line = buffer.split('\n').find((item) => item.startsWith('{'));
      if (line) {
        clearTimeout(timer);
        resolve(JSON.parse(line).bootstrap);
      }
    });
    child.on('exit', (code) => reject(new Error(`mock cluster exited with ${code}`)));
  });
  const kafka = new KafkaJS.Kafka({ kafkaJS: { logger: silentLogger } });
  const admin = kafka.admin({ 'bootstrap.servers': bootstrap });
  await admin.connect();
  const producer = kafka.producer({ 'bootstrap.servers': bootstrap, 'linger.ms': 5 });
  await producer.connect();
  const client = createClient({ 'bootstrap.servers': bootstrap });

  return {
    bootstrap,
    admin,
    /**
     * The mock cluster has no CreateTopics: a producer metadata request auto-creates the topic with
     * 4 partitions (consumers never auto-create, which is what the history reader relies on).
     */
    async createTopic(topic) {
      const raw = new RawProducer({ 'bootstrap.servers': bootstrap });
      await new Promise((resolve, reject) => raw.connect({}, (error) => (error ? reject(error) : resolve())));
      await new Promise((resolve, reject) => raw.getMetadata({ topic, timeout: 5000 }, (error) => (error ? reject(error) : resolve())));
      await new Promise((resolve) => raw.disconnect(resolve));
      await waitFor(async () => (await client.offsets(topic)).partitions.length > 0, { timeout: 10000, interval: 100 });
      return topic;
    },
    async produce(topic, messages) {
      for (let index = 0; index < messages.length; index += 500) {
        await producer.send({ topic, messages: messages.slice(index, index + 500) });
      }
    },
    async produceWithCodec(topic, messages, codec) {
      const compressed = kafka.producer({ 'bootstrap.servers': bootstrap, 'compression.codec': codec });
      await compressed.connect();
      try {
        await compressed.send({ topic, messages });
      } finally {
        await compressed.disconnect();
      }
    },
    /** Committed offsets of a group per partition, as strings ('-1001' when none). OffsetFetch without joining. */
    async committed(groupId, topic) {
      const { partitions } = await client.offsets(topic);
      const raw = new RawConsumer({ 'bootstrap.servers': bootstrap, 'group.id': groupId, 'enable.auto.commit': false }, {});
      await new Promise((resolve, reject) => raw.connect({ timeout: 10000 }, (error) => (error ? reject(error) : resolve())));
      try {
        const list = await new Promise((resolve, reject) => raw.committed(partitions.map((item) => ({ topic, partition: item.partition })), 10000, (error, value) => (error ? reject(error) : resolve(value))));
        return Object.fromEntries(list.map((item) => [item.partition, item.offset === undefined || item.offset === null ? '-1001' : String(item.offset)]));
      } finally {
        await new Promise((resolve) => raw.disconnect(resolve));
      }
    },
    async highWatermarks(topic) {
      const { partitions } = await client.offsets(topic);
      return Object.fromEntries(partitions.map((item) => [item.partition, item.high]));
    },
    async readAll(topic, { timeoutMs = 10000 } = {}) {
      const { partitions } = await client.offsets(topic);
      const total = partitions.reduce((sum, item) => sum + Number(item.high) - Number(item.low), 0);
      const consumer = kafka.consumer({ 'bootstrap.servers': bootstrap, 'group.id': `reader-${process.hrtime.bigint()}`, 'auto.offset.reset': 'earliest', 'enable.auto.commit': false });
      await consumer.connect();
      await consumer.subscribe({ topics: [topic] });
      const records = [];
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, timeoutMs);
        consumer.run({
          eachMessage: async ({ partition, message }) => {
            records.push({ partition, ...message });
            if (records.length >= total) { clearTimeout(timer); resolve(); }
          }
        });
      });
      await consumer.disconnect();
      return records;
    },
    client,
    async stop() {
      await producer.disconnect().catch(() => {});
      await admin.disconnect().catch(() => {});
      child.stdin.end();
      child.kill('SIGTERM');
      await once(child, 'exit').catch(() => {});
    }
  };
}

/** Confluent Schema Registry REST API over real HTTP, backed by lib/fake-registry.js. */
async function startRegistry() {
  const registry = createFakeRegistry();
  let server;
  let port = 0;
  async function listen() {
    server = http.createServer(async (request, response) => {
      let body = '';
      for await (const chunk of request) body += chunk;
      const result = await registry.fetch(`http://registry${request.url}`, { method: request.method, body: body || undefined });
      response.writeHead(result.status, { 'content-type': 'application/vnd.schemaregistry.v1+json' });
      response.end(JSON.stringify(await result.json()));
    });
    server.listen(port, '127.0.0.1');
    await once(server, 'listening');
    port = server.address().port;
  }
  await listen();
  return {
    registry,
    get url() { return `http://127.0.0.1:${port}`; },
    get requests() { return registry.requests; },
    async stop() {
      server.closeAllConnections?.();
      await new Promise((resolve) => server.close(resolve));
    },
    restart: listen
  };
}

/** Starts a Node-RED worker process (worker.js) and returns an event collector. */
function startWorker(options) {
  const child = fork(path.join(__dirname, 'worker.js'), [JSON.stringify(options)], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  const events = [];
  const waiters = new Set();
  child.on('message', (event) => {
    events.push(event);
    for (const waiter of [...waiters]) if (waiter.predicate(events)) { waiters.delete(waiter); waiter.resolve(); }
  });
  return {
    child,
    events,
    processed: () => events.filter((event) => event.type === 'processed'),
    waitFor(predicate, timeoutMs = 60000) {
      if (predicate(events)) return Promise.resolve();
      return new Promise((resolve, reject) => {
        const waiter = { predicate, resolve };
        waiters.add(waiter);
        setTimeout(() => { if (waiters.delete(waiter)) reject(new Error(`worker wait timed out (${events.length} events)`)); }, timeoutMs).unref();
      });
    },
    kill(signal = 'SIGKILL') { child.kill(signal); return once(child, 'exit'); },
    async stop() {
      if (child.exitCode !== null || child.signalCode) return;
      child.send({ type: 'stop' });
      await Promise.race([once(child, 'exit'), new Promise((resolve) => setTimeout(resolve, 20000))]);
      if (child.exitCode === null && !child.signalCode) child.kill('SIGKILL');
    }
  };
}

function waitFor(predicate, { timeout = 30000, interval = 25 } = {}) {
  const started = Date.now();
  return new Promise((resolve, reject) => {
    (async function check() {
      let value;
      try { value = await predicate(); } catch { value = false; }
      if (value) return resolve(value);
      if (Date.now() - started > timeout) return reject(new Error('waitFor timed out'));
      setTimeout(check, interval);
    })();
  });
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

module.exports = { startCluster, startRegistry, startWorker, waitFor, sleep, silentLogger };
