'use strict';

const assert = require('node:assert/strict');
const { Kafka, logLevel } = require('kafkajs');
const testing = require('../../testing.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const kafka = new Kafka({ brokers, clientId: 'redkern-flow-worker-spike', logLevel: logLevel.NOTHING });

// Crash/restart fixture only: no rebalance fencing or general client APIs.
testing.install(null, { kafka: { createClient(config) {
  assert.equal(config['security.protocol'], 'plaintext');
  return {
    consumer(options) {
      assert.equal(options['enable.auto.commit'], false);
      const groupId = options['group.id'];
      const admin = kafka.admin();
      const consumer = kafka.consumer({ groupId, sessionTimeout: options['session.timeout.ms'], heartbeatInterval: 1000 });
      return {
        async connect() { await admin.connect(); await consumer.connect(); },
        subscribe: ({ topics }) => consumer.subscribe({ topics, fromBeginning: options['auto.offset.reset'] === 'earliest' }),
        run: (settings) => consumer.run({ ...settings, autoCommit: false }),
        commitOffsets: (offsets) => consumer.commitOffsets(offsets),
        async committed(partitions) {
          const result = await admin.fetchOffsets({ groupId, topics: [...new Set(partitions.map((item) => item.topic))] });
          return partitions.map((item) => result.find((entry) => entry.topic === item.topic).partitions.find((entry) => entry.partition === item.partition));
        },
        async disconnect() { await consumer.disconnect(); await admin.disconnect(); }
      };
    }
  };
} } });
