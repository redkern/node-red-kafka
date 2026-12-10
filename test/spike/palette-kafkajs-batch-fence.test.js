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
const { holdFirstCommit } = require('./kafkajs-commit-proxy.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const suffix = randomUUID();
const topic = `redkern-batch-flow-${suffix}`;
const dlqTopic = `${topic}-dlq`;
const heldTopic = `${topic}-held`;
const rebalanceTopic = `${topic}-rebalance`;
const gatedTopic = `${topic}-gated`;
const transactionalTopic = `${topic}-transactional`;
const openTransactionTopic = `${topic}-open-transaction`;
const delayedCommitTopic = `${topic}-delayed-commit`;
const delayedResponseTopic = `${topic}-delayed-response`;
const delayedRequestTopic = `${topic}-delayed-request`;
const groupId = `redkern-batch-flow-${suffix}`;
const replicationFactor = Number(process.env.KAFKAJS_SPIKE_REPLICATION_FACTOR || 1);
if (!Number.isInteger(replicationFactor) || replicationFactor < 1 || replicationFactor > 3) {
  throw new Error('KAFKAJS_SPIKE_REPLICATION_FACTOR must be an integer between 1 and 3');
}
const heldGroupId = `${groupId}-held`;
const rebalanceGroupId = `${groupId}-rebalance`;
const gatedGroupId = `${groupId}-gated`;
const transactionalGroupId = `${groupId}-transactional`;
const openTransactionGroupId = `${groupId}-open-transaction`;
const delayedCommitGroupId = `${groupId}-delayed-commit`;
const delayedResponseGroupId = `${groupId}-delayed-response`;
const delayedRequestGroupId = `${groupId}-delayed-request`;
const secure = process.env.KAFKAJS_SPIKE_SECURE === '1';
function kafkaOptions(clientId, config) {
  const options = { brokers, clientId, logLevel: logLevel.NOTHING };
  if (secure) {
    const caPath = config ? config['ssl.ca.location'] : process.env.KAFKAJS_SPIKE_CA;
    const username = config ? config['sasl.username'] : process.env.KAFKAJS_SPIKE_USER;
    const password = config ? config['sasl.password'] : process.env.KAFKAJS_SPIKE_PASSWORD;
    if (!caPath || !username || !password) throw new Error('Secure batch flow requires CA, username and password');
    options.ssl = { ca: [fs.readFileSync(caPath, 'utf8')] };
    options.sasl = { mechanism: 'scram-sha-512', username, password };
  }
  return options;
}
const kafka = new Kafka(kafkaOptions('redkern-batch-flow'));
const admin = kafka.admin();
const producer = kafka.producer();
const failures = [];
const joins = [];
const batchSizes = [];
const heartbeatFailures = [];
let releaseDelayedCommit;
let delayedCommitStarted = false;
let delayedCommitRequests = 0;
let delayedResponseRequests = 0;
let delayedRequestRequests = 0;
const delayedCommitGate = new Promise((resolve) => { releaseDelayedCommit = resolve; });
let commitProxy;

// Deliberately narrow test fixture: no general security options or production shutdown.
// Commits are performed only by the callback that delivered the corresponding batch.
function createClient(config) {
  assert.equal(config['security.protocol'], secure ? 'sasl_ssl' : 'plaintext');
  if (secure) assert.equal(config['sasl.mechanisms'], 'SCRAM-SHA-512');
  return {
    consumer(options) {
      assert.equal(options['enable.auto.commit'], false);
      const currentGroup = options['group.id'];
      const clientOptions = kafkaOptions('redkern-batch-flow', config);
      if (currentGroup === delayedResponseGroupId || currentGroup === delayedRequestGroupId) {
        if (!commitProxy) throw new Error('The delayed-response test requires the Kafka proxy');
        clientOptions.brokers = commitProxy.brokers;
        clientOptions.socketFactory = commitProxy.socketFactory;
      }
      const flowKafka = new Kafka(clientOptions);
      const consumer = flowKafka.consumer({ groupId: currentGroup, sessionTimeout: options['session.timeout.ms'], heartbeatInterval: 1000 });
      const scopes = new Map();
      const key = (topicName, partition) => `${topicName}\0${partition}`;
      consumer.on(consumer.events.GROUP_JOIN, (event) => joins.push(event.payload));

      return {
        connect: () => consumer.connect(),
        subscribe: ({ topics }) => consumer.subscribe({ topics, fromBeginning: true }),
        async committed(partitions) {
          const result = await admin.fetchOffsets({ groupId: currentGroup, topics: [...new Set(partitions.map((p) => p.topic))] });
          return partitions.map((p) => result.find((t) => t.topic === p.topic).partitions.find((v) => v.partition === p.partition));
        },
        async commitOffsets(offsets) {
          await Promise.all(offsets.map((offset) => {
            const scope = scopes.get(key(offset.topic, offset.partition));
            if (!scope) throw new Error('No active batch for commit');
            if (currentGroup === delayedCommitGroupId) delayedCommitRequests += 1;
            if (currentGroup === delayedResponseGroupId) delayedResponseRequests += 1;
            if (currentGroup === delayedRequestGroupId) delayedRequestRequests += 1;
            return scope.commit(offset);
          }));
        },
        run: ({ eachMessage, partitionsConsumedConcurrently }) => consumer.run({
          autoCommit: false,
          eachBatchAutoResolve: false,
          partitionsConsumedConcurrently,
          eachBatch: async ({ batch, commitOffsetsIfNecessary, resolveOffset, heartbeat }) => {
            batchSizes.push(batch.messages.length);
            const id = key(batch.topic, batch.partition);
            const useHeartbeats = currentGroup === heldGroupId || currentGroup === rebalanceGroupId ||
              currentGroup === gatedGroupId || currentGroup === transactionalGroupId ||
              currentGroup === openTransactionGroupId;
            const scope = createBatchScope({
              batch,
              eachMessage,
              heartbeatIntervalMs: useHeartbeats ? 500 : 0,
              async heartbeat() {
                try {
                  await heartbeat();
                } catch (error) {
                  heartbeatFailures.push({ group: currentGroup, error });
                  throw error;
                }
              },
              async commitOffsetsIfNecessary(offsets) {
                try {
                  if (currentGroup === delayedCommitGroupId) {
                    delayedCommitStarted = true;
                    await delayedCommitGate;
                  }
                  await commitOffsetsIfNecessary(offsets);
                } catch (error) {
                  failures.push(error);
                  throw error;
                }
              },
              resolveOffset,
              async onClose() {
                scopes.delete(id);
                await options.rebalance_cb({ code: RD.REVOKE_PARTITIONS }, [{ topic: batch.topic, partition: batch.partition }]);
              }
            });
            scopes.set(id, scope);
            await scope.run();
          }
        }),
        async disconnect() {
          for (const scope of scopes.values()) scope.stop();
          await consumer.disconnect();
        }
      };
    }
  };
}

async function waitFor(predicate, timeout = 30000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error('Timed out waiting for batch-fenced flow');
}

async function committed(currentGroup = groupId, currentTopic = topic) {
  return (await admin.fetchOffsets({ groupId: currentGroup, topics: [currentTopic] }))[0].partitions[0].offset;
}

function brokerNode() {
  return {
    id: 'b1', type: 'redkern-kafka-broker', brokers: brokers.join(','), sessionTimeoutMs: 6000, statisticsIntervalMs: 0,
    saslMechanism: secure ? 'SCRAM-SHA-512' : 'none', saslUsername: secure ? process.env.KAFKAJS_SPIKE_USER : '',
    useTls: secure, tlsCaPath: secure ? process.env.KAFKAJS_SPIKE_CA : ''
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
  const topicConfigs = [
    ...[topic, dlqTopic, heldTopic, gatedTopic, transactionalTopic, openTransactionTopic, delayedCommitTopic,
      delayedResponseTopic, delayedRequestTopic]
      .map((name) => ({ topic: name, numPartitions: 1, replicationFactor })),
    { topic: rebalanceTopic, numPartitions: 2, replicationFactor }
  ];
  await admin.createTopics({ topics: topicConfigs, waitForLeaders: replicationFactor === 1 });
  if (replicationFactor > 1) {
    const deadline = Date.now() + 30000;
    let lastTransientError;
    let leadersReady = false;
    while (Date.now() < deadline) {
      try {
        const metadata = await admin.fetchTopicMetadata({ topics: topicConfigs.map(({ topic: name }) => name) });
        if (metadata.topics.length === topicConfigs.length &&
            metadata.topics.every((item) => item.partitions.length > 0 &&
              item.partitions.every(({ leader, isr }) => leader >= 0 && isr.length >= 2))) {
          leadersReady = true;
          break;
        }
      } catch (error) {
        if (!['UNKNOWN_TOPIC_OR_PARTITION', 'LEADER_NOT_AVAILABLE', 'NOT_LEADER_FOR_PARTITION'].includes(error.type)) {
          throw error;
        }
        lastTransientError = error;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    if (!leadersReady) {
      throw new Error('Replicated batch-fencing topics did not elect available leaders', { cause: lastTransientError });
    }
  }
  testing.install(null, { kafka: { createClient } });
});
test.after(async () => {
  await helper.unload();
  testing.uninstall(null);
  await producer.disconnect();
  await admin.deleteTopics({
    topics: [topic, dlqTopic, heldTopic, gatedTopic, rebalanceTopic, transactionalTopic, openTransactionTopic,
      delayedCommitTopic, delayedResponseTopic, delayedRequestTopic]
  });
  await admin.disconnect();
});

test('batch flow respects backpressure and ACK gaps, and rejects late ACK after reassignment', { timeout: 120000 }, async () => {
  const nodes = ['broker', 'consumer', 'ack', 'dlq'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await producer.send({ topic, messages: [0, 1, 2].map((number) => ({ value: JSON.stringify({ number }) })) });
  const flow = [
    { id: 'f', type: 'tab' },
    brokerNode(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: topic, groupId, fromBeginning: true,
      ackMode: 'manual', maxInFlight: 2, commitIntervalMs: 100, ackTimeoutMs: 300000, dlqTopic, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'dlq', type: 'redkern-kafka-dlq', z: 'f', wires: [] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['dlq'], wires: [['caught']] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' },
    { id: 'caught', type: 'helper', z: 'f' }
  ];
  await load(nodes, flow);
  const old = [];
  const caught = [];
  helper.getNode('out').on('input', (message) => old.push(message));
  helper.getNode('caught').on('input', (message) => caught.push(message));
  await waitFor(() => old.length === 2 && joins.length === 1);
  assert.equal(batchSizes[0], 3, 'the ACK-gap exercise must use a single batch');
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(old.length, 2, 'maxInFlight must hold the third record');
  helper.getNode('ack').receive(old[1]);
  await waitFor(() => old.length === 3);
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(await committed(), '-1');
  helper.getNode('ack').receive(old[0]);
  await waitFor(async () => await committed() === '2');
  helper.getNode('ack').receive(old[2]);
  await waitFor(async () => await committed() === '3');
  await producer.send({ topic, messages: [{ value: '{"number":3}' }] });
  await waitFor(() => old.length === 4);
  const stale = old[3];
  const second = kafka.consumer({ groupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  const replayed = [];
  let secondConnected = false;
  try {
    await second.connect();
    secondConnected = true;
    await second.subscribe({ topic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { replayed.push(record); } });
    await waitFor(() => replayed.some((record) => record.message.offset === stale.redkern.kafka.offset));
    helper.getNode('ack').receive(stale);
    await waitFor(() => failures.length > 0);
    assert.equal(failures[0].type, 'UNKNOWN_MEMBER_ID');
    assert.equal(await committed(), '3');
    await waitFor(() => joins.length >= 2);
    helper.getNode('ack').receive(stale);
    helper.getNode('dlq').receive(stale);
    await waitFor(() => caught.length === 1);
    assert.match(caught[0].error.message, /original record is no longer in flight/i);
    assert.equal((await admin.fetchTopicOffsets(dlqTopic))[0].high, '0');
    assert.equal(await committed(), '3');
    await helper.unload();
    await second.disconnect();
    secondConnected = false;

    const verifier = kafka.consumer({ groupId });
    const afterRestart = [];
    try {
      await verifier.connect();
      await verifier.subscribe({ topic, fromBeginning: true });
      await verifier.run({ autoCommit: false, eachMessage: async (record) => { afterRestart.push(record); } });
      await waitFor(() => afterRestart.some((record) => record.message.offset === stale.redkern.kafka.offset));
    } finally {
      await verifier.disconnect();
    }

    await load(nodes, flow);
    const redeployed = [];
    const redeployErrors = [];
    helper.getNode('out').on('input', (message) => redeployed.push(message));
    helper.getNode('caught').on('input', (message) => redeployErrors.push(message));
    await waitFor(() => redeployed.length === 1);
    assert.equal(redeployed[0].redkern.kafka.offset, stale.redkern.kafka.offset);
    assert.notEqual(redeployed[0].redkern.kafka.deliveryId, stale.redkern.kafka.deliveryId);
    helper.getNode('ack').receive(stale);
    helper.getNode('dlq').receive(stale);
    await waitFor(() => redeployErrors.length === 1);
    assert.match(redeployErrors[0].error.message, /original record is no longer in flight/i);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(), '3');
    assert.equal((await admin.fetchTopicOffsets(dlqTopic))[0].high, '0');
    helper.getNode('ack').receive(redeployed[0]);
    await waitFor(async () => await committed() === '4');
  } finally {
    await helper.unload();
    if (secondConnected) await second.disconnect();
  }
});

test('a held batch can commit already acknowledged records before later delivery resumes', { timeout: 60000 }, async () => {
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await producer.send({ topic: heldTopic, messages: [0, 1, 2].map((number) => ({ value: JSON.stringify({ number }) })) });
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: heldTopic, groupId: heldGroupId, fromBeginning: true,
      ackMode: 'manual', maxInFlight: 1, commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);
  const received = [];
  helper.getNode('out').on('input', (message) => received.push(message));
  try {
    await waitFor(() => received.length === 1);
    helper.getNode('ack').receive(received[0]);
    await waitFor(() => received.length === 2);
    await waitFor(async () => await committed(heldGroupId, heldTopic) === '1', 3000);
    assert.equal(received.length, 2, 'the next unacknowledged delivery still holds the third record');
    await new Promise((resolve) => setTimeout(resolve, 8000));
    const description = (await admin.describeGroups([heldGroupId])).groups[0];
    assert.equal(description.state, 'Stable');
    assert.equal(description.members.length, 1);
    assert.equal(received.length, 2);
    helper.getNode('ack').receive(received[1]);
    await waitFor(() => received.length === 3);
    helper.getNode('ack').receive(received[2]);
    await waitFor(async () => await committed(heldGroupId, heldTopic) === '3');
  } finally {
    await helper.unload();
  }
});

test('heartbeats fence both flow batches during a live two-member rebalance', { timeout: 90000 }, async () => {
  const nodes = ['broker', 'consumer', 'ack', 'dlq'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await producer.send({
    topic: rebalanceTopic,
    messages: [{ partition: 0, value: '{"number":0}' }, { partition: 1, value: '{"number":1}' }]
  });

  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: rebalanceTopic, groupId: rebalanceGroupId,
      fromBeginning: true, ackMode: 'manual', maxInFlight: 10, commitIntervalMs: 100, ackTimeoutMs: 300000,
      dlqTopic, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'dlq', type: 'redkern-kafka-dlq', z: 'f', wires: [] },
    { id: 'catcher', type: 'catch', z: 'f', scope: ['dlq'], wires: [['caught']] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' },
    { id: 'caught', type: 'helper', z: 'f' }
  ]);
  const output = [];
  const caught = [];
  helper.getNode('out').on('input', (message) => output.push(message));
  helper.getNode('caught').on('input', (message) => caught.push(message));
  const second = kafka.consumer({ groupId: rebalanceGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  let connected = false;
  const received = [];
  try {
    await waitFor(() => output.length === 2);
    const original = [...output];
    await second.connect();
    connected = true;
    await second.subscribe({ topic: rebalanceTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { received.push(record); } });
    await waitFor(() => received.length > 0);
    await waitFor(() => heartbeatFailures.some((item) => item.group === rebalanceGroupId));
    const reassigned = received[0].partition;
    const stale = original.find((message) => message.redkern.kafka.partition === reassigned);
    assert.ok(stale);
    helper.getNode('ack').receive(stale);
    helper.getNode('dlq').receive(stale);
    await waitFor(() => caught.length === 1);
    assert.match(caught[0].error.message, /original record is no longer in flight/i);
    const retained = 1 - reassigned;
    const oldRetained = original.find((message) => message.redkern.kafka.partition === retained);
    await waitFor(() => output.some((message) => message.redkern.kafka.partition === retained
      && message.redkern.kafka.deliveryId !== oldRetained.redkern.kafka.deliveryId));
    const newRetained = output.find((message) => message.redkern.kafka.partition === retained
      && message.redkern.kafka.deliveryId !== oldRetained.redkern.kafka.deliveryId);
    helper.getNode('ack').receive(oldRetained);
    helper.getNode('dlq').receive(oldRetained);
    await waitFor(() => caught.length === 2);
    assert.match(caught[1].error.message, /original record is no longer in flight/i);
    const offsets = () => admin.fetchOffsets({ groupId: rebalanceGroupId, topics: [rebalanceTopic] })
      .then((result) => result[0].partitions);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal((await offsets()).find((entry) => entry.partition === reassigned).offset, '-1');
    assert.equal((await offsets()).find((entry) => entry.partition === retained).offset, '-1');
    assert.equal((await admin.fetchTopicOffsets(dlqTopic))[0].high, '0');
    helper.getNode('ack').receive(newRetained);
    await waitFor(async () => (await offsets()).find((entry) => entry.partition === retained).offset === '1');
    assert.equal((await offsets()).find((entry) => entry.partition === reassigned).offset, '-1');
  } finally {
    await helper.unload();
    if (connected) await second.disconnect();
  }
});

test('rebalance releases a backpressured batch without committing or emitting its held record', { timeout: 90000 }, async () => {
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await producer.send({ topic: gatedTopic, messages: [0, 1, 2].map((number) => ({ value: JSON.stringify({ number }) })) });
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: gatedTopic, groupId: gatedGroupId, fromBeginning: true,
      ackMode: 'manual', maxInFlight: 1, commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);
  const output = [];
  helper.getNode('out').on('input', (message) => output.push(message));
  const secondKafka = new Kafka(kafkaOptions('a-redkern-batch-flow'));
  const second = secondKafka.consumer({ groupId: gatedGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  let connected = false;
  const received = [];
  const assignments = [];
  second.on(second.events.GROUP_JOIN, (event) => assignments.push(event.payload.memberAssignment));
  try {
    await waitFor(() => output.length === 1);
    helper.getNode('ack').receive(output[0]);
    await waitFor(() => output.length === 2);
    await waitFor(async () => await committed(gatedGroupId, gatedTopic) === '1');
    await second.connect();
    connected = true;
    await second.subscribe({ topic: gatedTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { received.push(record.message.offset); } });
    await waitFor(() => assignments.some((assignment) => assignment[gatedTopic]?.includes(0)));
    await waitFor(() => received.includes('1') && received.includes('2'));
    await waitFor(() => heartbeatFailures.some((item) => item.group === gatedGroupId));
    helper.getNode('ack').receive(output[1]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(output.length, 2);
    assert.equal(await committed(gatedGroupId, gatedTopic), '1');
  } finally {
    await helper.unload();
    if (connected) await second.disconnect();
  }
});

test('transactional flow filters aborted records and advances over control offsets', { timeout: 90000 }, async () => {
  const writer = kafka.producer({ transactionalId: `${transactionalGroupId}-writer`, idempotent: true, maxInFlightRequests: 1 });
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await writer.connect();
  try {
    for (const [value, commit] of [['visible-one', true], ['aborted', false], ['visible-two', true]]) {
      const transaction = await writer.transaction();
      await transaction.send({ topic: transactionalTopic, messages: [{ value }] });
      if (commit) await transaction.commit();
      else await transaction.abort();
    }
    await load(nodes, [
      { id: 'f', type: 'tab' },
      brokerNode(),
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: transactionalTopic,
        groupId: transactionalGroupId, fromBeginning: true, ackMode: 'manual', maxInFlight: 10,
        commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'string', wires: [['out'], ['bad']] },
      { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'bad', type: 'helper', z: 'f' }
    ]);
    const received = [];
    helper.getNode('out').on('input', (message) => received.push(message));
    await waitFor(() => received.length === 2);
    assert.deepEqual(received.map((message) => message.payload), ['visible-one', 'visible-two']);
    assert.deepEqual(received.map((message) => message.redkern.kafka.offset), ['0', '4']);
    helper.getNode('ack').receive(received[1]);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(transactionalGroupId, transactionalTopic), '-1');
    helper.getNode('ack').receive(received[0]);
    await waitFor(async () => await committed(transactionalGroupId, transactionalTopic) === '5');

    await producer.send({ topic: transactionalTopic, messages: [{ value: 'after-control' }] });
    await waitFor(() => received.length === 3);
    assert.equal(received[2].payload, 'after-control');
    assert.equal(received[2].redkern.kafka.offset, '6');
    helper.getNode('ack').receive(received[2]);
    await waitFor(async () => await committed(transactionalGroupId, transactionalTopic) === '7');
  } finally {
    await helper.unload();
    await writer.disconnect();
  }
});

test('open transaction blocks later records until abort, without exposing aborted data', { timeout: 90000 }, async () => {
  const writer = kafka.producer({ transactionalId: `${openTransactionGroupId}-writer`, idempotent: true, maxInFlightRequests: 1 });
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  let transaction;
  await writer.connect();
  try {
    transaction = await writer.transaction();
    await transaction.send({ topic: openTransactionTopic, messages: [{ value: 'must-abort' }] });
    await producer.send({ topic: openTransactionTopic, messages: [{ value: 'after-open' }] });
    await load(nodes, [
      { id: 'f', type: 'tab' },
      brokerNode(),
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: openTransactionTopic,
        groupId: openTransactionGroupId, fromBeginning: true, ackMode: 'manual', maxInFlight: 10,
        commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'string', wires: [['out'], ['bad']] },
      { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'bad', type: 'helper', z: 'f' }
    ]);
    const received = [];
    helper.getNode('out').on('input', (message) => received.push(message));
    await waitFor(() => joins.some((join) => join.groupId === openTransactionGroupId));
    await new Promise((resolve) => setTimeout(resolve, 2000));
    assert.deepEqual(received, []);
    assert.equal(await committed(openTransactionGroupId, openTransactionTopic), '-1');
    await transaction.abort();
    transaction = undefined;

    await waitFor(() => received.length === 1);
    assert.equal(received[0].payload, 'after-open');
    assert.equal(received[0].redkern.kafka.offset, '1');
    helper.getNode('ack').receive(received[0]);
    await waitFor(async () => await committed(openTransactionGroupId, openTransactionTopic) === '2');
    await producer.send({ topic: openTransactionTopic, messages: [{ value: 'after-abort' }] });
    await waitFor(() => received.length === 2);
    assert.equal(received[1].payload, 'after-abort');
    assert.equal(received[1].redkern.kafka.offset, '3');
    helper.getNode('ack').receive(received[1]);
    await waitFor(async () => await committed(openTransactionGroupId, openTransactionTopic) === '4');
  } finally {
    await helper.unload();
    if (transaction) await transaction.abort();
    await writer.disconnect();
  }
});

test('a timed-out commit cannot cross a reassignment even when it later resumes', { timeout: 90000 }, async () => {
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  await producer.send({ topic: delayedCommitTopic, messages: [{ value: '{"number":1}' }] });
  await load(nodes, [
    { id: 'f', type: 'tab' },
    brokerNode(),
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: delayedCommitTopic,
      groupId: delayedCommitGroupId, fromBeginning: true, ackMode: 'manual', maxInFlight: 10,
      commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'json', wires: [['out'], ['bad']] },
    { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
    { id: 'out', type: 'helper', z: 'f' },
    { id: 'bad', type: 'helper', z: 'f' }
  ]);
  const output = [];
  helper.getNode('out').on('input', (message) => output.push(message));
  const second = kafka.consumer({ groupId: delayedCommitGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  const received = [];
  const previousFailures = failures.length;
  let connected = false;
  try {
    await waitFor(() => output.length === 1);
    helper.getNode('ack').receive(output[0]);
    await waitFor(() => delayedCommitStarted);
    await second.connect();
    connected = true;
    await second.subscribe({ topic: delayedCommitTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { received.push(record.message.offset); } });
    await waitFor(() => received.includes('0'));
    await waitFor(() => delayedCommitRequests >= 2);
    assert.equal(await committed(delayedCommitGroupId, delayedCommitTopic), '-1');
    releaseDelayedCommit();
    await waitFor(() => failures.length > previousFailures);
    assert.equal(failures[previousFailures].type, 'UNKNOWN_MEMBER_ID');
    await waitFor(() => joins.filter((join) => join.groupId === delayedCommitGroupId).length >= 2);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(delayedCommitGroupId, delayedCommitTopic), '-1');
  } finally {
    releaseDelayedCommit();
    await helper.unload();
    if (connected) await second.disconnect();
  }
});

async function openCommitProxy(mode) {
  const cluster = await admin.describeCluster();
  assert.ok(cluster.brokers.length >= Math.min(replicationFactor, 2));
  if (secure && !process.env.KAFKAJS_SPIKE_TLS_KEY) throw new Error('Secure Kafka proxy requires a test TLS key');
  const tlsOptions = secure ? {
    key: fs.readFileSync(process.env.KAFKAJS_SPIKE_TLS_KEY),
    cert: fs.readFileSync(process.env.KAFKAJS_SPIKE_CA)
  } : undefined;
  return holdFirstCommit({ brokers: cluster.brokers, tlsOptions, mode });
}

test('a delayed broker commit response does not trigger a new-generation retry', {
  timeout: 90000
}, async () => {
  commitProxy = await openCommitProxy('response');
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  const second = kafka.consumer({ groupId: delayedResponseGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  const received = [];
  const assignments = [];
  let connected = false;
  let responseHeld = false;
  let responseReleased = false;
  commitProxy.frameHeld.then(() => { responseHeld = true; });
  second.on(second.events.GROUP_JOIN, (event) => assignments.push(event.payload.memberAssignment));
  try {
    await producer.send({ topic: delayedResponseTopic, messages: [{ value: '{"number":0}' }] });
    await load(nodes, [
      { id: 'f', type: 'tab' },
      brokerNode(),
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: delayedResponseTopic,
        groupId: delayedResponseGroupId, fromBeginning: true, ackMode: 'manual', maxInFlight: 10,
        commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'json', wires: [['out'], ['bad']] },
      { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'bad', type: 'helper', z: 'f' }
    ]);
    const output = [];
    helper.getNode('out').on('input', (message) => output.push(message));
    await waitFor(() => output.length === 1);
    helper.getNode('ack').receive(output[0]);
    await waitFor(() => responseHeld);
    await waitFor(async () => await committed(delayedResponseGroupId, delayedResponseTopic) === '1');
    await second.connect();
    connected = true;
    await second.subscribe({ topic: delayedResponseTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { received.push(record.message.offset); } });
    await waitFor(() => assignments.some((assignment) => assignment[delayedResponseTopic]?.includes(0)));
    await producer.send({ topic: delayedResponseTopic, messages: [{ value: '{"number":1}' }] });
    await waitFor(() => received.includes('1'));
    await waitFor(() => delayedResponseRequests >= 2);
    assert.equal(received.includes('0'), false);
    assert.equal(await committed(delayedResponseGroupId, delayedResponseTopic), '1');
    assert.equal(commitProxy.commitRequests, 1);
    commitProxy.release();
    responseReleased = true;
    await waitFor(() => joins.filter((join) => join.groupId === delayedResponseGroupId).length >= 2);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(delayedResponseGroupId, delayedResponseTopic), '1');
    assert.equal(commitProxy.commitRequests, 1, 'timed-out retries must not reach a later generation');
    assert.deepEqual(commitProxy.errors, []);
  } finally {
    if (responseHeld && !responseReleased) commitProxy.release();
    await helper.unload();
    if (connected) await second.disconnect();
    await commitProxy.close();
    commitProxy = undefined;
  }
});

test('a commit request delayed on the network cannot cross a group reassignment', {
  timeout: 90000
}, async () => {
  commitProxy = await openCommitProxy('request');
  const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));
  const second = kafka.consumer({ groupId: delayedRequestGroupId, sessionTimeout: 6000, heartbeatInterval: 1000 });
  const received = [];
  const previousFailures = failures.length;
  let connected = false;
  let requestHeld = false;
  let requestReleased = false;
  commitProxy.frameHeld.then(() => { requestHeld = true; });
  try {
    await producer.send({ topic: delayedRequestTopic, messages: [{ value: '{"number":0}' }] });
    await load(nodes, [
      { id: 'f', type: 'tab' },
      brokerNode(),
      { id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: delayedRequestTopic,
        groupId: delayedRequestGroupId, fromBeginning: true, ackMode: 'manual', maxInFlight: 10,
        commitIntervalMs: 100, ackTimeoutMs: 300000, valueFormat: 'json', wires: [['out'], ['bad']] },
      { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] },
      { id: 'out', type: 'helper', z: 'f' },
      { id: 'bad', type: 'helper', z: 'f' }
    ]);
    const output = [];
    helper.getNode('out').on('input', (message) => output.push(message));
    await waitFor(() => output.length === 1);
    helper.getNode('ack').receive(output[0]);
    await waitFor(() => requestHeld);
    await second.connect();
    connected = true;
    await second.subscribe({ topic: delayedRequestTopic, fromBeginning: true });
    await second.run({ autoCommit: false, eachMessage: async (record) => { received.push(record.message.offset); } });
    await waitFor(() => received.includes('0'));
    await waitFor(() => delayedRequestRequests >= 2);
    assert.equal(await committed(delayedRequestGroupId, delayedRequestTopic), '-1');
    assert.equal(commitProxy.commitRequests, 1);
    commitProxy.release();
    requestReleased = true;
    await waitFor(() => failures.length > previousFailures);
    assert.equal(failures[previousFailures].type, 'UNKNOWN_MEMBER_ID');
    await waitFor(() => joins.filter((join) => join.groupId === delayedRequestGroupId).length >= 2);
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(await committed(delayedRequestGroupId, delayedRequestTopic), '-1');
    assert.equal(commitProxy.commitRequests, 1, 'timed-out retries must not reach a later generation');
    assert.deepEqual(commitProxy.errors, []);
  } finally {
    if (requestHeld && !requestReleased) commitProxy.release();
    await helper.unload();
    if (connected) await second.disconnect();
    await commitProxy.close();
    commitProxy = undefined;
  }
});
