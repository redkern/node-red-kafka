'use strict';

const { RD } = require('../errors.js');

function createKafkaJSConsumer(kafka, config, { logger } = {}) {
  const groupId = config['group.id'];
  if (typeof groupId !== 'string' || !groupId) {
    throw Object.assign(new Error('A consumer group id is required'), { code: 'CONFIG_INVALID' });
  }

  const sessionTimeout = Number(config['session.timeout.ms']) || 30000;
  const heartbeatInterval = Math.min(3000, Math.max(1000, Math.floor(sessionTimeout / 3)));
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout,
    heartbeatInterval,
    maxBytes: Number(config['fetch.max.bytes']) || undefined,
    maxBytesPerPartition: Number(config['message.max.bytes']) || undefined,
    // Bound the delay before a fetch can include a partition resumed after backpressure.
    maxWaitTimeInMs: 500
  });
  const admin = kafka.admin();
  const rebalance = config.rebalance_cb;
  const reportError = config.error_cb;
  const onError = (error) => {
    logger?.error?.(`KafkaJS consumer lifecycle failed: ${error?.message || 'unknown error'}`);
  };

  let assigned = [];
  let generation = 0;
  let connected = false;
  let statsTimer;
  let statsRequest = Promise.resolve();

  function asTopicPartitions(assignment) {
    const topics = new Map();
    for (const item of assignment) {
      if (!topics.has(item.topic)) topics.set(item.topic, []);
      topics.get(item.topic).push(item.partition);
    }
    return [...topics].map(([topic, partitions]) => ({ topic, partitions }));
  }

  function flattenAssignment(memberAssignment = {}) {
    return Object.entries(memberAssignment).flatMap(([topic, partitions]) =>
      partitions.map((partition) => ({ topic, partition }))
    );
  }

  function onRebalancing() {
    generation += 1;
    const revoked = assigned;
    assigned = [];
    if (revoked.length && typeof rebalance === 'function') {
      Promise.resolve(rebalance({ code: RD.REVOKE_PARTITIONS }, revoked)).catch(onError);
    }
  }

  async function applyAssignment(event) {
    const assignmentGeneration = ++generation;
    const current = flattenAssignment(event?.payload?.memberAssignment);
    const previous = assigned;
    const revocation = previous.length && typeof rebalance === 'function'
      ? Promise.resolve(rebalance({ code: RD.REVOKE_PARTITIONS }, previous)).catch(onError)
      : Promise.resolve();
    assigned = current;
    if (!current.length) {
      await revocation;
      return;
    }

    const partitions = asTopicPartitions(current);
    consumer.pause(partitions);
    let ready = false;
    try {
      await revocation;
      if (assignmentGeneration !== generation) return;
      const replacement = typeof rebalance === 'function'
        ? await rebalance({ code: RD.ASSIGN_PARTITIONS }, current)
        : undefined;
      if (assignmentGeneration !== generation) return;
      if (Array.isArray(replacement)) {
        const latestByTopic = new Map();
        for (const item of replacement) {
          let offset = String(item.offset);
          if (Number(offset) === -1) {
            if (!latestByTopic.has(item.topic)) {
              latestByTopic.set(item.topic, await admin.fetchTopicOffsets(item.topic));
            }
            if (assignmentGeneration !== generation) return;
            const latest = latestByTopic.get(item.topic).find((entry) => entry.partition === item.partition);
            if (!latest) throw new Error(`KafkaJS returned no high watermark for ${item.topic}:${item.partition}`);
            offset = latest.offset;
          }
          consumer.seek({ topic: item.topic, partition: item.partition, offset });
        }
      }
      ready = true;
    } finally {
      if (ready && assignmentGeneration === generation) consumer.resume(partitions);
    }
  }

  function onCrash(event) {
    onRebalancing();
    const error = event?.payload?.error || new Error('KafkaJS consumer crashed');
    if (typeof reportError === 'function') {
      reportError(error, event?.payload || {});
      return;
    }
    onError(error);
  }

  consumer.on(consumer.events.REBALANCING, onRebalancing);
  consumer.on(consumer.events.GROUP_JOIN, (event) => {
    applyAssignment(event).catch((error) => {
      onError(error);
      if (typeof reportError === 'function') reportError(error, { restart: false });
    });
  });
  if (consumer.events.CRASH) consumer.on(consumer.events.CRASH, onCrash);

  async function committed(partitions) {
    if (!partitions.length) return [];
    const topics = [...new Set(partitions.map(({ topic }) => topic))];
    const offsets = await admin.fetchOffsets({ groupId, topics });
    return partitions.map(({ topic, partition }) => {
      const topicOffsets = offsets.find((item) => item.topic === topic);
      const entry = topicOffsets?.partitions.find((item) => item.partition === partition);
      return { topic, partition, offset: entry?.offset ?? '-1' };
    });
  }

  async function refreshStats() {
    const active = assigned;
    if (!active.length || typeof config.stats_cb !== 'function') return;
    const topics = [...new Set(active.map(({ topic }) => topic))];
    const offsets = await admin.fetchOffsets({ groupId, topics });
    const topicStats = {};
    for (const topic of topics) {
      const [highs, committedOffsets] = await Promise.all([
        admin.fetchTopicOffsets(topic),
        Promise.resolve(offsets.find((entry) => entry.topic === topic)?.partitions || [])
      ]);
      const partitions = {};
      for (const { partition } of active.filter((entry) => entry.topic === topic)) {
        const high = highs.find((entry) => entry.partition === partition)?.offset;
        const committedOffset = committedOffsets.find((entry) => entry.partition === partition)?.offset;
        if (high === undefined || committedOffset === undefined || BigInt(committedOffset) < 0n) continue;
        const lag = BigInt(high) - BigInt(committedOffset);
        partitions[partition] = { consumer_lag: Number(lag > 0n ? lag : 0n) };
      }
      topicStats[topic] = { partitions };
    }
    config.stats_cb(JSON.stringify({ topics: topicStats }));
  }

  function scheduleStats() {
    const interval = Number(config['statistics.interval.ms']);
    if (!Number.isFinite(interval) || interval <= 0 || typeof config.stats_cb !== 'function') return;
    statsTimer = setInterval(() => {
      statsRequest = statsRequest.then(refreshStats).catch((error) => {
        logger?.warn?.(`KafkaJS lag refresh failed: ${error?.message || 'unknown error'}`);
      });
    }, interval);
    statsTimer.unref?.();
  }

  return {
    async connect() {
      await consumer.connect();
      try {
        await admin.connect();
        connected = true;
        scheduleStats();
      } catch (error) {
        try {
          await consumer.disconnect();
        } catch (cleanupError) {
          throw new AggregateError([error, cleanupError], 'KafkaJS consumer connect and cleanup failed');
        }
        throw error;
      }
    },
    subscribe(options) {
      return consumer.subscribe({ ...options, fromBeginning: config['auto.offset.reset'] === 'earliest' });
    },
    async run({ eachMessage, partitionsConsumedConcurrently }) {
      return consumer.run({
        autoCommit: config['enable.auto.commit'] !== false,
        autoCommitInterval: Number(config['auto.commit.interval.ms']) || 5000,
        eachBatchAutoResolve: false,
        partitionsConsumedConcurrently,
        eachBatch: async ({ batch, resolveOffset, heartbeat, pause, isRunning, isStale }) => {
          const batchGeneration = generation;
          let heartbeatError;
          let heartbeatTask = Promise.resolve();
          const heartbeatTimer = setInterval(() => {
            heartbeatTask = heartbeatTask.then(() => heartbeat()).catch((error) => {
              if (!heartbeatError) {
                heartbeatError = error;
                if (batchGeneration === generation) onRebalancing();
              }
            });
          }, heartbeatInterval);
          heartbeatTimer.unref?.();
          try {
            for (const message of batch.messages) {
              if (!isRunning() || isStale()) return;
              const processed = await eachMessage({
                topic: batch.topic,
                partition: batch.partition,
                message,
                heartbeat,
                pause
              });
              await heartbeatTask;
              if (heartbeatError) throw heartbeatError;
              if (processed === false) return;
              resolveOffset(message.offset);
            }
          } finally {
            clearInterval(heartbeatTimer);
            await heartbeatTask;
          }
        }
      });
    },
    committed,
    commitOffsets(offsets) {
      return consumer.commitOffsets(offsets);
    },
    seek(offset) {
      return consumer.seek(offset);
    },
    async disconnect() {
      generation += 1;
      clearInterval(statsTimer);
      const errors = [];
      try {
        if (connected) await consumer.disconnect();
      } catch (error) {
        errors.push(error);
      }
      try {
        if (connected) await admin.disconnect();
      } catch (error) {
        errors.push(error);
      }
      connected = false;
      await statsRequest;
      if (errors.length === 1) throw errors[0];
      if (errors.length > 1) throw new AggregateError(errors, 'KafkaJS consumer disconnect failed');
    }
  };
}

module.exports = { createKafkaJSConsumer };
