'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { randomUUID } = require('node:crypto');
const { Kafka, logLevel } = require('kafkajs');
const helper = require('node-red-node-test-helper');
const testing = require('../../testing.js');
const { RD } = require('../../lib/errors.js');
const { createBatchScope } = require('../../lib/client/kafkajs-batch-scope.js');
const { startTopicDiscovery } = require('./kafkajs-topic-discovery.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');

const id = randomUUID();
const prefix = `redkern-flow-regex-${id}`;
const singleTopicPrefix = `${prefix}-single-`;
const multiTopicPrefix = `${prefix}-multi-`;
const outsiderTopicPrefix = `${prefix}-outsider-`;
const secure = process.env.KAFKAJS_SPIKE_SECURE === '1';
const initialTopic = `${singleTopicPrefix}initial`;
const laterTopic = `${singleTopicPrefix}later`;
const multiInitialTopic = `${multiTopicPrefix}initial`;
const multiLaterTopic = `${multiTopicPrefix}later`;
const multiLaterTopicAgain = `${multiTopicPrefix}later-again`;
const rebalanceInitialTopic = `${outsiderTopicPrefix}rebalance-initial`;
const rebalanceLaterTopic = `${outsiderTopicPrefix}rebalance-later`;
const stalledFirstTopic = `${prefix}-stalled-first`;
const stalledSecondTopic = `${prefix}-stalled-second`;
const groupId = `${prefix}-group`;
function kafkaOptions(clientId, config) {
  const options = { brokers, clientId, logLevel: logLevel.NOTHING };
  if (secure) {
    const caPath = config ? config['ssl.ca.location'] : process.env.KAFKAJS_SPIKE_CA;
    const username = config ? config['sasl.username'] : process.env.KAFKAJS_SPIKE_USER;
    const password = config ? config['sasl.password'] : process.env.KAFKAJS_SPIKE_PASSWORD;
    if (!caPath || !username || !password) throw new Error('Secure regex flow requires CA, username and password');
    options.ssl = { ca: [fs.readFileSync(caPath, 'utf8')] };
    options.sasl = { mechanism: 'scram-sha-512', username, password };
  }
  return options;
}
const kafka = new Kafka(kafkaOptions(prefix));
const admin = kafka.admin();
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
const joins = [];
const discoveries = [];
const adapterErrors = [];
const discoveryQueues = new Map();
let beforeDiscoveryStop;

function serializeDiscovery(group, operation) {
  const previous = discoveryQueues.get(group) || Promise.resolve();
  const current = previous.then(operation);
  discoveryQueues.set(group, current.catch(() => {}));
  return current;
}

function createClient(config) {
  assert.equal(config['security.protocol'], secure ? 'sasl_ssl' : 'plaintext');
  if (secure) assert.equal(config['sasl.mechanisms'], 'SCRAM-SHA-512');
  return {
    consumer(options) {
      assert.equal(options['enable.auto.commit'], false);
      const currentGroupId = options['group.id'];
      const flowKafka = new Kafka(kafkaOptions(prefix, config));
      const consumer = flowKafka.consumer({ groupId: currentGroupId, sessionTimeout: options['session.timeout.ms'] });
      const scopes = new Map();
      const key = (topic, partition) => `${topic}\0${partition}`;
      let topics = [];
      let topicPatterns = [];
      let discovery;
      consumer.on(consumer.events.GROUP_JOIN, (event) => {
        joins.push(event.payload);
      });
      const api = {
        connect: () => consumer.connect(),
        async subscribe(subscription) {
          const requestedPatterns = subscription.topics.filter((topic) => topic instanceof RegExp);
          if (requestedPatterns.length) topicPatterns = requestedPatterns;
          topics = requestedPatterns.length
            ? [...new Set([
              ...subscription.topics.filter((topic) => typeof topic === 'string'),
              ...(await admin.listTopics()).filter((name) => topicPatterns.some((pattern) => pattern.test(name)))
            ])]
            : [...new Set(subscription.topics)];
          await consumer.subscribe({
            topics,
            fromBeginning: options['auto.offset.reset'] === 'earliest'
          });
        },
        async run(settings) {
          const runOptions = {
            autoCommit: false,
            eachBatchAutoResolve: false,
            partitionsConsumedConcurrently: settings.partitionsConsumedConcurrently,
            eachBatch: async ({ batch, commitOffsetsIfNecessary, resolveOffset, heartbeat }) => {
              if (!batch.messages.length) return;
              const id = key(batch.topic, batch.partition);
              const scope = createBatchScope({
                batch,
                eachMessage: settings.eachMessage,
                heartbeat,
                heartbeatIntervalMs: 500,
                async commitOffsetsIfNecessary(offsets) {
                  try {
                    await commitOffsetsIfNecessary(offsets);
                  } catch (error) {
                    adapterErrors.push(error);
                    throw error;
                  }
                },
                resolveOffset,
                async onClose() {
                  scopes.delete(id);
                  await options.rebalance_cb(
                    { code: RD.REVOKE_PARTITIONS },
                    [{ topic: batch.topic, partition: batch.partition }]
                  );
                }
              });
              scopes.set(id, scope);
              await scope.run();
            }
          };
          await consumer.run(runOptions);
          if (topicPatterns.length && !discovery) {
            discovery = startTopicDiscovery({
              admin,
              consumer: api,
              subscribedTopics: new Set(topics),
              pattern: topicPatterns[0],
              serialize: (operation) => serializeDiscovery(currentGroupId, operation),
              beforeStop: () => beforeDiscoveryStop?.(),
              intervalMs: 250,
              runOptions: settings
            });
            discoveries.push(discovery);
          }
        },
        async commitOffsets(offsets) {
          await Promise.all(offsets.map((offset) => {
            const scope = scopes.get(key(offset.topic, offset.partition));
            if (!scope) throw new Error('No active eachBatch scope for commit');
            return scope.commit(offset);
          }));
        },
        async stop() {
          for (const scope of scopes.values()) scope.stop();
          await consumer.stop();
        },
        async committed(partitions) {
          const result = await admin.fetchOffsets({
            groupId: currentGroupId,
            topics: [...new Set(partitions.map((item) => item.topic))]
          });
          return partitions.map((item) =>
            result.find((entry) => entry.topic === item.topic)?.partitions
              .find((entry) => entry.partition === item.partition));
        },
        async disconnect() {
          for (const scope of scopes.values()) scope.stop();
          await discovery?.stop();
          await consumer.disconnect();
        }
      };
      return api;
    }
  };
}

async function waitFor(predicate, timeout = 30000) {
  const until = Date.now() + timeout;
  while (Date.now() < until) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for regex flow condition');
}

async function waitForDiscovery(predicate, timeout = 30000) {
  try {
    return await waitFor(() => {
      const error = adapterErrors[0] || discoveries.map((discovery) => discovery.error()).find(Boolean);
      if (error) throw error;
      return predicate();
    }, timeout);
  } catch (error) {
    const state = {
      discovered: discoveries.map((discovery) => [...discovery.subscribedTopics]),
      discoveryErrors: discoveries.map((discovery) => discovery.error()?.message),
      joins: joins.map(({ groupId: joinedGroup, memberId, memberAssignment }) =>
        ({ groupId: joinedGroup, memberId, memberAssignment })),
      adapterErrors: adapterErrors.map((failure) => failure.message)
    };
    throw new Error(`${error.message}; ${JSON.stringify(state)}`);
  }
}

async function waitForFlowMessage(value, received, currentGroupId, discoveryStart, joinStart, timeout = 30000) {
  try {
    await waitFor(() => received.some((message) => message.payload.value === value), timeout);
  } catch (error) {
    const state = {
      groupId: currentGroupId,
      received: received.map((message) => message.payload.value),
      discovered: discoveries.slice(discoveryStart)
        .map((discovery) => [...discovery.subscribedTopics]),
      joins: joins.slice(joinStart).map(({ memberId, memberAssignment }) => ({ memberId, memberAssignment })),
      adapterErrors: adapterErrors.map((failure) => failure.message)
    };
    throw new Error(`${error.message}; ${JSON.stringify(state)}`);
  }
}

async function waitForGroupAssignment(topic, joinStart) {
  await waitFor(() => joins.slice(joinStart).some(({ memberAssignment }) =>
    memberAssignment?.[topic]?.length > 0));
}

async function committed(topic, currentGroupId = groupId) {
  const result = await admin.fetchOffsets({ groupId: currentGroupId, topics: [topic] });
  return result[0]?.partitions[0]?.offset ?? '-1';
}

async function committedPartition(topic, partition, currentGroupId = groupId) {
  const result = await admin.fetchOffsets({ groupId: currentGroupId, topics: [topic] });
  return result[0]?.partitions.find((entry) => entry.partition === partition)?.offset ?? '-1';
}

function brokerNode() {
  return {
    id: 'b1',
    type: 'redkern-kafka-broker',
    brokers: brokers.join(','),
    sessionTimeoutMs: 6000,
    statisticsIntervalMs: 0,
    saslMechanism: secure ? 'SCRAM-SHA-512' : 'none',
    saslUsername: secure ? process.env.KAFKAJS_SPIKE_USER : '',
    useTls: secure,
    tlsCaPath: secure ? process.env.KAFKAJS_SPIKE_CA : ''
  };
}

function load(nodes, flow) {
  const credentials = secure ? { b1: { saslPassword: process.env.KAFKAJS_SPIKE_PASSWORD } } : {};
  return new Promise((resolve) => helper.load(nodes, flow, credentials, resolve));
}

helper.init(require.resolve('node-red'));
test.before(async () => {
  await admin.connect();
  await producer.connect();
  await admin.createTopics({ topics: [{ topic: initialTopic, numPartitions: 1, replicationFactor: 1 }] });
  testing.install(null, { kafka: { createClient } });
});

test.after(async () => {
  await helper.unload();
  await Promise.all(discoveries.map((discovery) => discovery.stop()));
  testing.uninstall(null);
  const topics = await admin.listTopics();
  const created = [initialTopic, laterTopic, multiInitialTopic, multiLaterTopic, multiLaterTopicAgain,
    rebalanceInitialTopic, rebalanceLaterTopic, stalledFirstTopic, stalledSecondTopic]
    .filter((topic) => topics.includes(topic));
  if (created.length) await admin.deleteTopics({ topics: created });
  await producer.disconnect();
  await admin.disconnect();
});

test('held batch stalls later fetches from the same broker despite concurrent workers', { timeout: 60000 }, async () => {
  const consumer = kafka.consumer({ groupId: `${groupId}-stalled`, sessionTimeout: 6000, heartbeatInterval: 1000 });
  let releaseFirst;
  const firstReceived = new Promise((resolve) => { releaseFirst = resolve; });
  let releaseSecond;
  const secondReceived = new Promise((resolve) => { releaseSecond = resolve; });
  let firstScope;
  await admin.createTopics({ topics: [stalledFirstTopic, stalledSecondTopic]
    .map((topic) => ({ topic, numPartitions: 1, replicationFactor: 1 })) });
  try {
    await consumer.connect();
    await consumer.subscribe({ topics: [stalledFirstTopic, stalledSecondTopic], fromBeginning: true });
    await consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 32,
      eachBatch: async ({ batch, heartbeat, commitOffsetsIfNecessary, resolveOffset }) => {
        if (batch.topic === stalledSecondTopic) {
          releaseSecond();
          return;
        }
        firstScope = createBatchScope({
          batch, heartbeat, commitOffsetsIfNecessary, resolveOffset,
          heartbeatIntervalMs: 500,
          async eachMessage() { releaseFirst(); },
          async onClose() {}
        });
        await firstScope.run();
      }
    });
    await producer.send({ topic: stalledFirstTopic, messages: [{ value: 'held' }] });
    await firstReceived;
    await producer.send({ topic: stalledSecondTopic, messages: [{ value: 'later' }] });
    const outcome = await Promise.race([
      secondReceived.then(() => 'delivered'),
      new Promise((resolve) => setTimeout(() => resolve('stalled'), 1500))
    ]);
    assert.equal(outcome, 'stalled', 'the outstanding batch prevents the next fetch');
    await firstScope.commit({ topic: stalledFirstTopic, partition: 0, offset: '1' });
    await Promise.race([
      secondReceived,
      new Promise((_, reject) => {
        setTimeout(() => reject(new Error('later batch did not resume')), 10000).unref();
      })
    ]);
  } finally {
    firstScope?.stop();
    await consumer.disconnect();
  }
});

test('Node-RED manual ACK and fencing survive public regex topic discovery', { timeout: 90000 }, async () => {
  const currentGroupId = `${groupId}-single`;
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  const joinStart = joins.length;
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    {
      id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1',
      subscription: 'pattern', topicPattern: singleTopicPrefix, groupId: currentGroupId, fromBeginning: true,
      ackMode: 'manual', commitIntervalMs: 100, ackTimeoutMs: 10000, valueFormat: 'json',
      wires: [['out'], ['bad']]
    },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);

  const received = [];
  const errors = [];
  helper.getNode('out').on('input', (message) => received.push(message));
  helper.getNode('bad').on('input', (message) => errors.push(message));
  try {
    await waitFor(() => joins.length > joinStart);
    await waitForGroupAssignment(initialTopic, joinStart);
    await producer.send({ topic: initialTopic, messages: [{ value: JSON.stringify({ value: 'initial' }) }] });
    await waitFor(() => received.some((message) => message.payload.value === 'initial'));
    const initial = received.find((message) => message.payload.value === 'initial');
    helper.getNode('ack').receive(initial);
    await waitFor(async () => await committed(initialTopic, currentGroupId) === '1');

    await producer.send({ topic: initialTopic, messages: [{ value: JSON.stringify({ value: 'pending' }) }] });
    await waitFor(() => received.some((message) => message.payload.value === 'pending'));
    await admin.createTopics({ topics: [{ topic: laterTopic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.send({ topic: laterTopic, messages: [{ value: JSON.stringify({ value: 'later' }) }] });
    await waitForDiscovery(() => received.filter((message) => message.payload.value === 'pending').length === 2, 60000);

    const pending = received.filter((message) => message.payload.value === 'pending');
    const redelivery = pending.find((message) =>
      message.redkern.kafka.deliveryId !== pending[0].redkern.kafka.deliveryId);
    assert.ok(redelivery, 'redelivery gets a new delivery ID');
    assert.equal(received.filter((message) => message.payload.value === 'initial').length, 1);
    assert.ok(joins.length >= 2, 'new topic discovery caused a group rejoin');
    assert.deepEqual(errors, []);

    helper.getNode('ack').receive(pending[0]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(initialTopic, currentGroupId), '1', 'stale ACK cannot commit after reassignment');
    helper.getNode('ack').receive(redelivery);
    await waitFor(async () => await committed(initialTopic, currentGroupId) === '2');
    await waitForDiscovery(() => received.some((message) => message.payload.value === 'later'), 60000);
    helper.getNode('ack').receive(received.find((message) => message.payload.value === 'later'));
    await waitFor(async () => await committed(laterTopic, currentGroupId) === '1');
    assert.deepEqual(errors, []);
  } finally {
    await helper.unload();
  }
});

test('two Node-RED group members discover a topic and fence pending ACKs', { timeout: 90000 }, async () => {
  const currentGroupId = `${groupId}-multi`;
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  const discoveryStart = discoveries.length;
  const joinStart = joins.length;
  await admin.createTopics({ topics: [{ topic: multiInitialTopic, numPartitions: 1, replicationFactor: 1 }] });
  await waitFor(async () => (await admin.listTopics()).includes(multiInitialTopic));
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    {
      id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1',
      subscription: 'pattern', topicPattern: multiTopicPrefix, groupId: currentGroupId, fromBeginning: true,
      ackMode: 'manual', commitIntervalMs: 100, ackTimeoutMs: 10000, valueFormat: 'json',
      wires: [['out'], ['bad']]
    },
    {
      id: 'c2', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1',
      subscription: 'pattern', topicPattern: multiTopicPrefix, groupId: currentGroupId, fromBeginning: true,
      ackMode: 'manual', commitIntervalMs: 100, ackTimeoutMs: 10000, valueFormat: 'json',
      wires: [['out'], ['bad']]
    },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);

  const received = [];
  const errors = [];
  helper.getNode('out').on('input', (message) => {
    received.push(message);
    if (message.payload.value.startsWith('multi-later')) helper.getNode('ack').receive(message);
  });
  helper.getNode('bad').on('input', (message) => errors.push(message));
  try {
    await waitFor(() => new Set(joins.slice(joinStart).map((join) => join.memberId)).size === 2);
    await waitForDiscovery(() => discoveries.slice(discoveryStart).length === 2
      && discoveries.slice(discoveryStart).every((discovery) => discovery.subscribedTopics.has(multiInitialTopic)));
    await waitForGroupAssignment(multiInitialTopic, joinStart);
    const joinsBeforeDiscovery = joins.length;
    await producer.send({
      topic: multiInitialTopic,
      messages: [{ value: JSON.stringify({ value: 'multi-pending' }) }]
    });
    await waitForFlowMessage('multi-pending', received, currentGroupId, discoveryStart, joinStart);

    await admin.createTopics({ topics: [{ topic: multiLaterTopic, numPartitions: 1, replicationFactor: 1 }] });
    await producer.send({ topic: multiLaterTopic, messages: [{ value: JSON.stringify({ value: 'multi-later' }) }] });
    await waitForDiscovery(() => discoveries.slice(discoveryStart).length === 2
      && discoveries.slice(discoveryStart).every((discovery) => discovery.subscribedTopics.has(multiLaterTopic)));
    await waitForDiscovery(() => received.some((message) => message.payload.value === 'multi-later')
      && received.filter((message) => message.payload.value === 'multi-pending').length >= 2, 60000);
    await waitFor(async () => await committed(multiLaterTopic, currentGroupId) === '1');
    await waitFor(() => joins.length > joinsBeforeDiscovery);

    await admin.createTopics({ topics: [{ topic: multiLaterTopicAgain, numPartitions: 1, replicationFactor: 1 }] });
    await producer.send({
      topic: multiLaterTopicAgain,
      messages: [{ value: JSON.stringify({ value: 'multi-later-again' }) }]
    });
    await waitForDiscovery(() => discoveries.slice(discoveryStart)
      .every((discovery) => discovery.subscribedTopics.has(multiLaterTopicAgain)));
    await waitFor(() => received.some((message) => message.payload.value === 'multi-later-again'));
    await waitFor(async () => await committed(multiLaterTopicAgain, currentGroupId) === '1');
    assert.equal(received.filter((message) => message.payload.value === 'multi-later').length, 1);
    assert.equal(await committed(multiLaterTopic, currentGroupId), '1',
      'a second refresh retains the first discovered subscription');

    await producer.send({
      topic: multiLaterTopic,
      messages: [{ value: JSON.stringify({ value: 'multi-later-followup' }) }]
    });
    await waitFor(() => received.some((message) => message.payload.value === 'multi-later-followup'), 60000);
    await waitFor(async () => await committed(multiLaterTopic, currentGroupId) === '2');

    const pending = received.filter((message) => message.payload.value === 'multi-pending');
    const redelivery = pending.at(-1);
    assert.notEqual(redelivery.redkern.kafka.deliveryId, pending[0].redkern.kafka.deliveryId);
    assert.equal(received.filter((message) => message.payload.value === 'multi-later').length, 1);
    assert.ok(joins.length > joinsBeforeDiscovery, 'topic discovery caused group rejoin(s)');
    assert.deepEqual(errors, []);

    helper.getNode('ack').receive(pending[0]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(multiInitialTopic, currentGroupId), '-1',
      'stale ACK cannot commit after reassignment');
    for (const message of pending.slice(1)) helper.getNode('ack').receive(message);
    await waitFor(async () => await committed(multiInitialTopic, currentGroupId) === '1');
    assert.deepEqual(errors, []);
  } finally {
    await helper.unload();
  }
});

test('an unrelated member rebalance during discovery cannot commit held flow records', { timeout: 90000 }, async () => {
  const currentGroupId = `${groupId}-outsider`;
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  const discoveryStart = discoveries.length;
  const joinStart = joins.length;
  let signalRefresh;
  const refreshStarted = new Promise((resolve) => { signalRefresh = resolve; });
  let releaseRefresh;
  const refreshGate = new Promise((resolve) => { releaseRefresh = resolve; });
  let refreshReleased = false;
  let outsider;
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    {
      id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1',
      subscription: 'pattern', topicPattern: outsiderTopicPrefix, groupId: currentGroupId, fromBeginning: true,
      ackMode: 'manual', commitIntervalMs: 100, ackTimeoutMs: 10000, valueFormat: 'json',
      wires: [['out'], ['bad']]
    },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);

  const received = [];
  const errors = [];
  helper.getNode('out').on('input', (message) => received.push(message));
  helper.getNode('bad').on('input', (message) => errors.push(message));
  try {
    await waitFor(() => joins.length > joinStart);
    await admin.createTopics({
      topics: [{ topic: rebalanceInitialTopic, numPartitions: 2, replicationFactor: 1 }]
    });
    await waitForDiscovery(() => discoveries.slice(discoveryStart).length === 1
      && discoveries[discoveryStart].subscribedTopics.has(rebalanceInitialTopic));
    await waitForGroupAssignment(rebalanceInitialTopic, joinStart);
    await producer.send({
      topic: rebalanceInitialTopic,
      messages: [0, 1].map((partition) => ({
        partition,
        value: JSON.stringify({ value: `rebalance-pending-${partition}` })
      }))
    });
    await Promise.all([0, 1].map((partition) => waitForFlowMessage(
      `rebalance-pending-${partition}`, received, currentGroupId, discoveryStart, joinStart, 60000
    )));

    beforeDiscoveryStop = async () => {
      signalRefresh();
      await refreshGate;
    };
    await admin.createTopics({
      topics: [{ topic: rebalanceLaterTopic, numPartitions: 1, replicationFactor: 1 }]
    });
    await producer.send({
      topic: rebalanceLaterTopic,
      messages: [{ value: JSON.stringify({ value: 'rebalance-later' }) }]
    });
    await refreshStarted;

    const outsiderRecords = [];
    outsider = kafka.consumer({ groupId: currentGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
    await outsider.connect();
    await outsider.subscribe({ topics: [rebalanceInitialTopic], fromBeginning: true });
    await outsider.run({
      autoCommit: false,
      eachMessage: async ({ topic, partition, message }) => {
        outsiderRecords.push({ topic, partition, message });
      }
    });
    await waitFor(() => outsiderRecords.length > 0);
    assert.equal(await committedPartition(rebalanceInitialTopic, 0, currentGroupId), '-1');
    assert.equal(await committedPartition(rebalanceInitialTopic, 1, currentGroupId), '-1');

    releaseRefresh();
    refreshReleased = true;
    await waitForDiscovery(() => discoveries[discoveryStart].subscribedTopics.has(rebalanceLaterTopic));
    await outsider.disconnect();
    outsider = undefined;
    await waitFor(() => received.some((message) => message.payload.value === 'rebalance-later'), 60000);
    const later = received.find((message) => message.payload.value === 'rebalance-later');
    helper.getNode('ack').receive(later);
    await waitFor(async () => await committed(rebalanceLaterTopic, currentGroupId) === '1');

    await waitFor(() => [0, 1].every((partition) =>
      received.filter((message) => message.payload.value === `rebalance-pending-${partition}`).length >= 2));
    const firstDeliveries = [0, 1].map((partition) =>
      received.find((message) => message.payload.value === `rebalance-pending-${partition}`));
    const currentDeliveries = [0, 1].map((partition) =>
      received.filter((message) => message.payload.value === `rebalance-pending-${partition}`).at(-1));
    for (let partition = 0; partition < 2; partition += 1) {
      assert.notEqual(
        currentDeliveries[partition].redkern.kafka.deliveryId,
        firstDeliveries[partition].redkern.kafka.deliveryId
      );
      helper.getNode('ack').receive(firstDeliveries[partition]);
    }
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committedPartition(rebalanceInitialTopic, 0, currentGroupId), '-1',
      'stale ACK cannot commit partition 0');
    assert.equal(await committedPartition(rebalanceInitialTopic, 1, currentGroupId), '-1',
      'stale ACK cannot commit partition 1');
    for (const message of currentDeliveries) helper.getNode('ack').receive(message);
    await waitFor(async () => await committedPartition(rebalanceInitialTopic, 0, currentGroupId) === '1');
    await waitFor(async () => await committedPartition(rebalanceInitialTopic, 1, currentGroupId) === '1');
    assert.ok(outsiderRecords.length > 0, 'the unrelated member consumed transferred uncommitted work');
    assert.deepEqual(errors, []);
  } finally {
    if (!refreshReleased) releaseRefresh();
    beforeDiscoveryStop = undefined;
    await outsider?.disconnect();
    await helper.unload();
  }
});
