'use strict';

// Restricted to one known, single-partition topic for the load experiment.
function batchProducer(producer, topic) {
  const pending = [];
  let worker;
  let accepting = true;

  function schedule() {
    if (worker) return;
    worker = new Promise((resolve) => setImmediate(resolve)).then(async () => {
      while (pending.length) {
        const batch = pending.splice(0, 256);
        try {
          const result = await producer.send({
            topic, acks: -1,
            messages: batch.map(({ message }) => ({ ...message, partition: 0 }))
          });
          if (result.length !== 1 || result[0].partition !== 0 || !/^\d+$/.test(result[0].baseOffset)) {
            throw new Error('Unexpected KafkaJS batch metadata');
          }
          const base = BigInt(result[0].baseOffset);
          batch.forEach((entry, index) => entry.resolve([{
            topic, partition: 0, offset: (base + BigInt(index)).toString()
          }]));
        } catch (error) {
          batch.forEach((entry) => entry.reject(error));
        }
      }
    }).finally(() => {
      worker = undefined;
      if (pending.length) schedule();
    });
  }

  return {
    connect: () => producer.connect(),
    async disconnect() {
      accepting = false;
      while (worker) await worker;
      await producer.disconnect();
    },
    send(record) {
      if (!accepting) throw new Error('Batch producer is closing');
      if (record.topic !== topic || record.messages.length !== 1
        || (record.messages[0].partition !== undefined && record.messages[0].partition !== 0)) {
        throw new Error('Batch experiment only supports one record on the single-partition test topic');
      }
      return new Promise((resolve, reject) => {
        pending.push({ message: record.messages[0], resolve, reject });
        schedule();
      });
    }
  };
}

function generalBatchProducer(kafka, producerOptions = {}) {
  const { Partitioners } = require('kafkajs');
  const { batchProducer: boundedBatchProducer } = require('../../lib/client/batch-producer.js');
  const admin = kafka.admin();
  const producer = boundedBatchProducer(kafka.producer({
    idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false, ...producerOptions
  }), {
    getPartitions: async (topicName) => {
      const { topics } = await admin.fetchTopicMetadata({ topics: [topicName] });
      return topics.find(({ name }) => name === topicName)?.partitions;
    },
    partitioner: Partitioners.DefaultPartitioner()
  });
  let closing;
  return {
    async connect() {
      await admin.connect();
      try {
        await producer.connect();
      } catch (error) {
        try {
          await admin.disconnect();
        } catch (cleanupError) {
          throw new AggregateError([error, cleanupError], 'Producer connection and admin cleanup failed');
        }
        throw error;
      }
    },
    send: (record) => producer.send(record),
    disconnect() {
      if (!closing) closing = (async () => {
        const errors = [];
        try { await producer.disconnect(); } catch (error) { errors.push(error); }
        try { await admin.disconnect(); } catch (error) { errors.push(error); }
        if (errors.length) throw new AggregateError(errors, 'Batch producer disconnect failed');
      })();
      return closing;
    }
  };
}

module.exports = { batchProducer, generalBatchProducer };
