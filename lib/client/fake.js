'use strict';

const { RD } = require('../errors.js');

/**
 * In-memory Kafka for unit tests and for flow tests through @redkern/node-red-kafka/testing
 * (KIT-TEST-1). It implements the lib/client interface: topics with partitions, consumer groups
 * with committed offsets and a simple even assignment, rebalance callbacks, pause/resume,
 * KafkaJS-style statistics on demand, and failure injection.
 */
function createFakeKafka({ defaultPartitions = 1 } = {}) {
  const topics = new Map();
  const groups = new Map();
  const failures = new Map();
  const skips = new Map();
  const sent = [];
  let producersCreated = 0;

  function topic(name, partitions = defaultPartitions) {
    if (!topics.has(name)) topics.set(name, Array.from({ length: partitions }, () => []));
    return topics.get(name);
  }

  function failOnce(operation, error) {
    const list = failures.get(operation) || [];
    list.push(error);
    failures.set(operation, list);
  }

  function takeFailure(operation) {
    const list = failures.get(operation);
    if (list?.length) return list.shift();
    return undefined;
  }

  function append(topicName, message) {
    const partitions = topic(topicName);
    const partition = Number.isInteger(message.partition) ? message.partition
      : message.key !== null && message.key !== undefined ? hash(String(message.key)) % partitions.length
        : partitions.reduce((best, list, index) => (list.length < partitions[best].length ? index : best), 0);
    if (!partitions[partition]) throw Object.assign(new Error('Unknown partition'), { code: RD.UNKNOWN_TOPIC_OR_PART });
    const log = partitions[partition];
    const record = {
      offset: String(log.length),
      key: toBuffer(message.key),
      value: toBuffer(message.value),
      headers: message.headers || {},
      timestamp: String(message.timestamp ?? Date.now())
    };
    log.push(record);
    for (const group of groups.values()) for (const member of group.members) member.wake();
    return { topicName: topicName, partition, errorCode: 0, offset: record.offset, baseOffset: record.offset };
  }

  function group(id) {
    if (!groups.has(id)) groups.set(id, { id, committed: new Map(), members: [] });
    return groups.get(id);
  }

  function rebalance(g) {
    const allPartitions = new Set();
    for (const member of g.members) {
      for (const name of member.subscribedTopics()) topic(name).forEach((_, partition) => allPartitions.add(`${name}\u0000${partition}`));
    }
    const sorted = [...allPartitions].sort();
    const next = new Map(g.members.map((member) => [member, new Set()]));
    sorted.forEach((key, index) => next.get(g.members[index % g.members.length]).add(key));
    for (const member of g.members) member.applyAssignment(next.get(member));
  }

  function producer() {
    producersCreated += 1;
    let connected = false;
    let fatal;
    return {
      async connect() {
        const failure = takeFailure('producer.connect');
        if (failure) throw failure;
        connected = true;
      },
      async send({ topic: topicName, messages }) {
        if (!connected) throw Object.assign(new Error('Producer is not connected'), { code: RD.TRANSPORT });
        if (fatal) throw fatal;
        const failure = takeFailure('producer.send');
        // A fatal error (librdkafka ERR__FATAL) leaves the instance unusable, as in the real client.
        if (failure?.fatal) fatal = failure;
        if (failure) throw failure;
        const results = messages.map((message) => append(topicName, message));
        sent.push(...messages.map((message, index) => ({ topic: topicName, ...message, partition: results[index].partition, offset: results[index].offset })));
        return results;
      },
      async disconnect() { connected = false; }
    };
  }

  function consumer(config = {}) {
    const groupId = config['group.id'];
    const autoCommit = config['enable.auto.commit'] !== false;
    const reset = config['auto.offset.reset'] || 'latest';
    const subscriptions = [];
    let handler;
    let running = false;
    let connected = false;
    let wakeTimer;
    let loopActive = false;
    const assigned = new Set();
    const paused = new Set();
    const positions = new Map();
    const self = {
      clientId: config['client.id'],
      subscribedTopics() {
        const names = [];
        for (const subscription of subscriptions) {
          if (subscription instanceof RegExp) for (const name of topics.keys()) { if (subscription.test(name)) names.push(name); }
          else { topic(subscription); names.push(subscription); }
        }
        return [...new Set(names)];
      },
      applyAssignment(keys) {
        const revoked = [...assigned].filter((key) => !keys.has(key));
        const added = [...keys].filter((key) => !assigned.has(key));
        const cb = config.rebalance_cb;
        if (revoked.length) {
          for (const key of revoked) { assigned.delete(key); paused.delete(key); positions.delete(key); }
          if (cb) cb({ code: RD.REVOKE_PARTITIONS }, revoked.map(toTopicPartition), {});
        }
        if (added.length) {
          const result = cb ? cb({ code: RD.ASSIGN_PARTITIONS }, added.map(toTopicPartition), {}) : undefined;
          // Like the real client, an assignment returned by rebalance_cb replaces the default one;
          // offset -1 (end) positions the partition at its end before the first fetch.
          const apply = (replacement) => {
            if (Array.isArray(replacement)) {
              for (const item of replacement) {
                const key = `${item.topic}\u0000${item.partition}`;
                if (Number(item.offset) === -1) positions.set(key, topic(item.topic)[Number(item.partition)].length);
                else if (Number(item.offset) >= 0) positions.set(key, Number(item.offset));
              }
            }
            for (const key of added) assigned.add(key);
            self.wake();
          };
          if (result && typeof result.then === 'function') result.then(apply, () => apply());
          else apply(result);
          return;
        }
        self.wake();
      },
      wake() {
        if (!running || wakeTimer) return;
        wakeTimer = setTimeout(() => { wakeTimer = undefined; loop(); }, 1);
        wakeTimer.unref?.();
      }
    };

    function position(key) {
      if (positions.has(key)) return positions.get(key);
      const g = group(groupId);
      const [name, partition] = key.split('\u0000');
      const committed = g.committed.get(key);
      const start = committed !== undefined ? Number(committed) : reset === 'earliest' ? 0 : topic(name)[Number(partition)].length;
      positions.set(key, start);
      return start;
    }

    async function loop() {
      if (loopActive || !running) return;
      loopActive = true;
      try {
        let delivered = true;
        while (running && delivered) {
          delivered = false;
          for (const key of [...assigned]) {
            if (!running) break;
            if (paused.has(key) || !assigned.has(key)) continue;
            const [name, partitionText] = key.split('\u0000');
            const partition = Number(partitionText);
            const offset = position(key);
            const gap = skips.get(key) || 0;
            const record = topic(name)[partition][offset];
            if (!record) continue;
            const messageOffset = offset + gap;
            positions.set(key, messageOffset + 1);
            delivered = true;
            const result = await handler({
              topic: name,
              partition,
              message: { ...record, offset: String(messageOffset) },
              heartbeat: async () => {},
              pause: () => {
                paused.add(key);
                return () => {
                  positions.set(key, offset);
                  paused.delete(key);
                  self.wake();
                };
              }
            });
            if (result !== false && gap) skips.delete(key);
            if (result !== false && autoCommit && assigned.has(key)) {
              group(groupId).committed.set(key, String(offset + 1));
            }
          }
        }
      } finally {
        loopActive = false;
      }
    }

    return {
      async connect() {
        const failure = takeFailure('consumer.connect');
        if (failure) throw failure;
        connected = true;
      },
      async subscribe({ topics: list }) {
        if (!connected) throw new Error('Consumer is not connected');
        subscriptions.push(...list);
      },
      async run({ eachMessage }) {
        handler = eachMessage;
        running = true;
        const g = group(groupId);
        g.members.push(self);
        rebalance(g);
      },
      async commitOffsets(list) {
        const failure = takeFailure('consumer.commit');
        if (failure) throw failure;
        const g = group(groupId);
        for (const item of list) g.committed.set(`${item.topic}\u0000${item.partition}`, String(item.offset));
      },
      pause(list) {
        for (const item of list) for (const partition of item.partitions || []) paused.add(`${item.topic}\u0000${partition}`);
      },
      resume(list) {
        for (const item of list) for (const partition of item.partitions || []) paused.delete(`${item.topic}\u0000${partition}`);
        self.wake();
      },
      paused() {
        return [...paused].map(toTopicPartition);
      },
      async committed(list) {
        const g = group(groupId);
        return list.map((item) => ({ ...item, offset: g.committed.get(`${item.topic}\u0000${item.partition}`) ?? '-1001' }));
      },
      assignment() {
        return [...assigned].map(toTopicPartition);
      },
      async disconnect() {
        running = false;
        connected = false;
        clearTimeout(wakeTimer);
        const g = group(groupId);
        const index = g.members.indexOf(self);
        if (index !== -1) {
          g.members.splice(index, 1);
          self.applyAssignment(new Set());
          if (g.members.length) rebalance(g);
        }
      },
      /** Test hook: emits KafkaJS adapter statistics through stats_cb. */
      emitStats() {
        if (typeof config.stats_cb !== 'function') return;
        const stats = { topics: {} };
        for (const key of assigned) {
          const [name, partition] = key.split('\u0000');
          const high = topic(name)[Number(partition)].length;
          const committed = Number(group(groupId).committed.get(key) ?? -1001);
          stats.topics[name] = stats.topics[name] || { partitions: {} };
          stats.topics[name].partitions[partition] = { hi_offset: high, committed_offset: committed, consumer_lag: committed < 0 ? -1 : high - committed };
        }
        config.stats_cb(JSON.stringify(stats));
      }
    };
  }

  function admin() {
    return {
      async connect() {},
      async disconnect() {},
      async fetchTopicOffsets(name) {
        return topic(name).map((log, partition) => ({ partition, offset: String(log.length), high: String(log.length), low: '0' }));
      },
      async fetchTopicOffsetsByTimestamp(name, timestamp) {
        return topic(name).map((log, partition) => {
          const index = log.findIndex((record) => Number(record.timestamp) >= timestamp);
          return { partition, offset: String(index === -1 ? log.length : index) };
        });
      }
    };
  }

  async function offsets(name, { times = [] } = {}) {
    if (!topics.has(name)) throw Object.assign(new Error(`Topic ${name} does not exist`), { code: 'KAFKA_TOPIC_MISSING' });
    const logs = topic(name);
    const byTime = {};
    for (const time of times) {
      byTime[time] = logs.map((log, partition) => {
        const index = log.findIndex((record) => Number(record.timestamp) >= time);
        return { partition, offset: String(index) };
      });
    }
    return { partitions: logs.map((log, partition) => ({ partition, low: '0', high: String(log.length) })), byTime };
  }

  async function readRange({ topic: name, ranges, limit }) {
    const records = [];
    for (const range of ranges) {
      const log = topic(name)[range.partition] || [];
      for (let offset = Number(range.from); offset < Number(range.to) && offset < log.length; offset += 1) {
        if (records.length >= limit) return { records, truncated: true };
        records.push({ topic: name, partition: range.partition, ...log[offset] });
      }
    }
    return { records, truncated: false };
  }

  return {
    createClient(baseConfig = {}) {
      return {
        producer: (extra) => producer({ ...baseConfig, ...extra }),
        consumer: (extra) => consumer({ ...baseConfig, ...extra }),
        admin,
        offsets,
        readRange
      };
    },
    topic,
    groups,
    sent,
    failOnce,
    /** Makes the next fetch of a partition skip `count` offsets, like a compacted log or transaction markers. */
    skip(topicName, partition, count) { skips.set(`${topicName}\u0000${partition}`, count); },
    produce(topicName, message) { return append(topicName, message); },
    committed(groupId, topicName, partition) { return groups.get(groupId)?.committed.get(`${topicName}\u0000${partition}`); },
    members(groupId) { return groups.get(groupId)?.members.length || 0; },
    /** Producer instances created so far (shared-producer reuse and fatal-error recovery). */
    producersCreated() { return producersCreated; }
  };
}

function toTopicPartition(key) {
  const [topicName, partition] = key.split('\u0000');
  return { topic: topicName, partition: Number(partition) };
}

function toBuffer(value) {
  if (value === null || value === undefined) return null;
  return Buffer.isBuffer(value) ? value : Buffer.from(String(value));
}

function hash(text) {
  let h = 0;
  for (let i = 0; i < text.length; i += 1) h = (h * 31 + text.charCodeAt(i)) | 0;
  return Math.abs(h);
}

module.exports = { createFakeKafka };
