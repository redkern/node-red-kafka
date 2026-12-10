'use strict';

const { randomUUID } = require('node:crypto');

/**
 * The only module that talks to the Kafka client library (KFK-ARCH-1, KFK-ARCH-2).
 * Nodes go through this interface; testing.js swaps the factory for an in-memory fake.
 *
 * Interface returned by createClient(clientConfig):
 *   producer(extraConfig)  -> { connect(), send({ topic, messages }), disconnect() }
 *   consumer(extraConfig)  -> KafkaJS consumer adapter: connect, subscribe, run, committed,
 *                             commitOffsets, seek, disconnect
 *   admin()                -> KafkaJS admin
 *   offsets(topic, { times })
 *                          -> { partitions: [{ partition, low, high }], byTime: { [ts]: [{ partition, offset }] } }
 *                             through Metadata and ListOffsets only (no group)
 *   readRange(options)     -> records of explicit partition ranges using a temporary group, no commits
 */
const silentLogger = {
  info() {}, debug() {}, warn() {}, error() {},
  namespace() { return silentLogger; },
  setLogLevel() {}
};
const { createKafkaJSConsumer } = require('./kafkajs-consumer.js');

function createClient(clientConfig, { logger } = {}) {
  const { Kafka: KafkaJS, Partitioners } = require('kafkajs');
  const { buildKafkaJSConfig, buildProducerOptions } = require('./kafkajs-config.js');
  const { batchProducer } = require('./batch-producer.js');
  const { readOffsets } = require('./kafkajs-offsets.js');
  let kafka;

  function getKafkaJS() {
    if (!kafka) kafka = new KafkaJS(buildKafkaJSConfig(clientConfig, logger || silentLogger));
    return kafka;
  }

  return {
    producer(extra = {}) {
      const options = buildProducerOptions(clientConfig, extra);
      const kafkaJS = getKafkaJS();
      const admin = kafkaJS.admin();
      const producer = kafkaJS.producer({
        idempotent: options.idempotent,
        maxInFlightRequests: options.maxInFlightRequests,
        maxRequestSize: options.maxRequestSize
      });
      const batched = batchProducer(producer, {
        acks: options.acks,
        compression: options.compression,
        getPartitions: async (topic) => {
          const { topics } = await admin.fetchTopicMetadata({ topics: [topic] });
          return topics.find((entry) => entry.name === topic)?.partitions;
        },
        partitioner: Partitioners.DefaultPartitioner()
      });
      let connected = false;
      let disconnecting;
      return {
        async connect() {
          await admin.connect();
          try {
            await batched.connect();
            connected = true;
          } catch (error) {
            const cleanupErrors = [error];
            try { await batched.disconnect(); } catch (cleanupError) { cleanupErrors.push(cleanupError); }
            try { await admin.disconnect(); } catch (cleanupError) { cleanupErrors.push(cleanupError); }
            if (cleanupErrors.length > 1) throw new AggregateError(cleanupErrors, 'Producer connect and cleanup failed');
            throw error;
          }
        },
        send(record) {
          if (!connected || disconnecting) throw new Error('Producer is not connected');
          return batched.send(record).then((results) => {
            const partitions = new Map();
            for (const result of results) {
              const key = `${result.topic}\u0000${result.partition}`;
              if (!partitions.has(key)) {
                partitions.set(key, {
                  topicName: result.topic,
                  partition: result.partition,
                  baseOffset: result.offset
                });
              }
            }
            return [...partitions.values()];
          });
        },
        disconnect() {
          if (!disconnecting) {
            connected = false;
            disconnecting = (async () => {
              const errors = [];
              try { await batched.disconnect(); } catch (error) { errors.push(error); }
              try { await admin.disconnect(); } catch (error) { errors.push(error); }
              if (errors.length === 1) throw errors[0];
              if (errors.length > 1) throw new AggregateError(errors, 'Producer disconnect failed');
            })();
          }
          return disconnecting;
        }
      };
    },
    consumer(extra = {}) {
      return createKafkaJSConsumer(getKafkaJS(), { ...clientConfig, ...extra }, { logger });
    },
    admin() {
      return getKafkaJS().admin();
    },
    offsets(topic, { times = [], timeoutMs = 10000 } = {}) {
      if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
        throw Object.assign(new Error('Offset lookup timeout must be positive'), { code: 'CONFIG_INVALID' });
      }
      const config = buildKafkaJSConfig(clientConfig, logger || silentLogger);
      const kafkaJS = new KafkaJS({
        ...config,
        connectionTimeout: Math.min(config.connectionTimeout ?? timeoutMs, timeoutMs),
        requestTimeout: timeoutMs,
        retry: { retries: 0 }
      });
      return readOffsets(kafkaJS.admin({ retry: { retries: 0 } }), topic, { times });
    },
    readRange(options) {
      return readRange(getKafkaJS(), options);
    }
  };
}

/**
 * KafkaJS has no public manual-assignment API, so range reads use an isolated short-lived group.
 * Auto-commit is disabled and the consumer disconnects as soon as the requested range is read.
 */
function readRange(kafka, { topic, ranges, limit, timeoutMs = 30000, signal, groupId = 'redkern-kafka-history' }) {
  const targets = new Map(ranges
    .filter((range) => BigInt(range.from) < BigInt(range.to))
    .map((range) => [range.partition, { from: BigInt(range.from), to: BigInt(range.to) }]));
  if (!targets.size) return Promise.resolve({ records: [], truncated: false });
  if (!Number.isInteger(limit) || limit < 1) {
    return Promise.reject(Object.assign(new Error('History read limit must be a positive integer'), { code: 'CONFIG_INVALID' }));
  }
  if (signal?.aborted) {
    return Promise.reject(Object.assign(new Error('History read aborted'), { name: 'AbortError' }));
  }

  const consumer = kafka.consumer({
    groupId: `${groupId}-${randomUUID()}`,
    allowAutoTopicCreation: false,
    maxWaitTimeInMs: 500
  });
  return new Promise((resolve, reject) => {
    const records = [];
    let finished = false;
    let startupSettled = false;
    let connected = false;
    let disconnecting;
    let finalizing = false;
    let completion;
    const timer = setTimeout(() => finish(null, true), timeoutMs);
    const onAbort = () => finish(Object.assign(new Error('History read aborted'), { name: 'AbortError' }));
    signal?.addEventListener('abort', onAbort, { once: true });

    function finish(error, truncated = false) {
      if (finished) return;
      finished = true;
      completion = { error, truncated };
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      if (startupSettled) finalize();
    }

    function finalize() {
      if (finalizing) return;
      finalizing = true;
      setImmediate(async () => {
        try {
          if (connected) {
            if (!disconnecting) disconnecting = consumer.disconnect();
            await disconnecting;
          }
        } catch (cleanupError) {
          completion.error = completion.error
            ? new AggregateError([completion.error, cleanupError], 'History read and disconnect failed')
            : cleanupError;
        }
        if (completion.error) reject(completion.error);
        else resolve({ records, truncated: completion.truncated || records.length >= limit });
      });
    }

    consumer.on(consumer.events.GROUP_JOIN, (event) => {
      try {
        const assignment = event?.payload?.memberAssignment || {};
        for (const [assignedTopic, partitions] of Object.entries(assignment)) {
          const selected = [];
          for (const partition of partitions) {
            const range = assignedTopic === topic ? targets.get(partition) : undefined;
            if (range) {
              consumer.seek({ topic: assignedTopic, partition, offset: range.from.toString() });
              selected.push(partition);
            } else {
              consumer.pause([{ topic: assignedTopic, partitions: [partition] }]);
            }
          }
          if (!selected.length) consumer.pause([{ topic: assignedTopic }]);
        }
      } catch (error) {
        finish(error);
      }
    });
    if (consumer.events.CRASH) {
      consumer.on(consumer.events.CRASH, (event) => finish(event?.payload?.error || new Error('KafkaJS history consumer crashed')));
    }

    async function start() {
      try {
        await consumer.connect();
        connected = true;
        if (!finished) {
          await consumer.subscribe({ topic, fromBeginning: true });
          if (!finished) {
            await consumer.run({
              autoCommit: false,
              eachBatchAutoResolve: false,
              partitionsConsumedConcurrently: Math.max(1, targets.size),
              eachBatch: async ({ batch, resolveOffset, isStale }) => {
                if (finished || isStale()) return;
                const range = batch.topic === topic ? targets.get(batch.partition) : undefined;
                if (!range) return;
                for (const message of batch.messages) {
                  if (finished || isStale()) return;
                  const offset = BigInt(message.offset);
                  if (offset < range.from) continue;
                  if (offset >= range.to) {
                    targets.delete(batch.partition);
                    consumer.pause([{ topic: batch.topic, partitions: [batch.partition] }]);
                    break;
                  }
                  records.push(fromKafkaJSMessage(batch.topic, batch.partition, message));
                  resolveOffset(message.offset);
                  if (offset + 1n >= range.to) {
                    targets.delete(batch.partition);
                    consumer.pause([{ topic: batch.topic, partitions: [batch.partition] }]);
                    break;
                  }
                  if (records.length >= limit) return finish(null, true);
                }
                if (!targets.size) finish(null);
              }
            });
          }
        }
      } catch (error) {
        if (finished) {
          completion.error = new AggregateError([completion.error, error].filter(Boolean), 'History read startup failed');
        } else {
          finish(error);
        }
      } finally {
        startupSettled = true;
        if (finished) finalize();
      }
    }
    start();
  });
}

function fromKafkaJSMessage(topic, partition, message) {
  return {
    topic,
    partition,
    offset: String(message.offset),
    timestamp: message.timestamp === undefined ? undefined : String(message.timestamp),
    key: message.key ?? null,
    value: message.value ?? null,
    headers: message.headers || {}
  };
}

module.exports = { createClient };
