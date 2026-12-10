'use strict';

/**
 * A Node-RED instance in its own process, for tests that kill or scale instances.
 * Flow: consumer (manual ack) -> collector -> ack after ackDelayMs. Every processed record and every
 * ACK is reported to the parent over IPC: { type: 'processed', partition, offset, value }.
 */
const helper = require('node-red-node-test-helper');

helper.init(require.resolve('node-red'));
const options = JSON.parse(process.argv[2]);
const nodes = ['broker', 'consumer', 'ack'].map((name) => require(`../../nodes/redkern-kafka-${name}.js`));

const flow = [
  { id: 'f', type: 'tab', label: 'worker' },
  { id: 'b1', type: 'redkern-kafka-broker', brokers: options.bootstrap, saslMechanism: 'none', sessionTimeoutMs: options.sessionTimeoutMs || 6000, statisticsIntervalMs: 0 },
  {
    id: 'c1', type: 'redkern-kafka-consumer', z: 'f', broker: 'b1', topics: options.topic, groupId: options.groupId,
    fromBeginning: true, ackMode: 'manual', commitIntervalMs: options.commitIntervalMs || 200, maxInFlight: options.maxInFlight || 1000,
    valueFormat: 'string', wires: [['out'], []]
  },
  { id: 'out', type: 'helper', z: 'f' },
  { id: 'ack', type: 'redkern-kafka-ack', z: 'f', wires: [] }
];

helper.load(nodes, flow, {}, () => {
  const out = helper.getNode('out');
  const ack = helper.getNode('ack');
  out.on('input', (msg) => {
    const meta = msg.redkern.kafka;
    process.send({ type: 'processed', partition: meta.partition, offset: meta.offset, value: msg.payload, pid: process.pid });
    setTimeout(() => ack.receive(msg), options.ackDelayMs || 0);
  });
  process.send({ type: 'ready', pid: process.pid });
});

process.on('message', async (message) => {
  if (message.type === 'stop') {
    await helper.unload();
    process.exit(0);
  }
});
