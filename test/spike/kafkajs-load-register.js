'use strict';

const assert = require('node:assert/strict');
const { Kafka, logLevel } = require('kafkajs');
const testing = require('../../testing.js');
const { batchProducer, generalBatchProducer } = require('./kafkajs-batch-producer.js');

const brokers = process.env.KAFKAJS_SPIKE_BROKERS?.split(',');
if (!brokers?.length || !brokers[0]) throw new Error('KAFKAJS_SPIKE_BROKERS is required');
const kafka = new Kafka({ brokers, clientId: 'redkern-flow-load-spike', logLevel: logLevel.NOTHING });

// Producer-only fixture for the existing JSON load harness, not a production client.
testing.install(null, { kafka: { createClient(config) {
  assert.equal(config['security.protocol'], 'plaintext');
  return {
    producer(options) {
      assert.equal(options['compression.codec'], 'none');
      assert.equal(options['enable.idempotence'], true);
      assert.equal(options.acks, -1);
      if (process.env.KAFKAJS_SPIKE_BATCH === 'production') {
        const { createClient } = require('../../lib/client/index.js');
        return createClient(config).producer(options);
      }
      if (process.env.KAFKAJS_SPIKE_BATCH === 'general') return generalBatchProducer(kafka);
      const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
      if (process.env.KAFKAJS_SPIKE_BATCH === '1') {
        if (!process.env.KAFKAJS_SPIKE_TOPIC) throw new Error('KAFKAJS_SPIKE_TOPIC is required for batching');
        return batchProducer(producer, process.env.KAFKAJS_SPIKE_TOPIC);
      }
      return {
        connect: () => producer.connect(),
        disconnect: () => producer.disconnect(),
        send: (record) => producer.send({ ...record, acks: -1 })
      };
    }
  };
} } });
