'use strict';

const { kafkaError } = require('../errors.js');

function batchProducer(producer, { getPartitions, partitioner, acks = -1, compression = 0,
  maxRecords = 10000, maxBytes = 32 * 1048576, batchSize = 256, batchBytes = 1048576 } = {}) {
  if (typeof getPartitions !== 'function' || typeof partitioner !== 'function') {
    throw kafkaError('CONFIG_INVALID', 'Batch producer requires partition metadata and a partitioner');
  }
  for (const [name, value] of Object.entries({ maxRecords, maxBytes, batchSize, batchBytes })) {
    if (!Number.isSafeInteger(value) || value < 1) throw kafkaError('CONFIG_INVALID', `${name} must be a positive safe integer`);
  }
  if (![-1, 0, 1].includes(acks)) throw kafkaError('CONFIG_INVALID', 'acks must be -1, 0 or 1');
  const pending = [];
  const metadata = new Map();
  let records = 0;
  let bytes = 0;
  let worker;
  let disconnecting;
  let accepting = true;

  async function partitionsFor(topic) {
    const cached = metadata.get(topic);
    if (cached && Date.now() - cached.at < 30000) return cached.partitions;
    const partitions = await getPartitions(topic);
    if (!Array.isArray(partitions) || !partitions.length ||
        partitions.some(({ partitionId }) => !Number.isInteger(partitionId) || partitionId < 0)) {
      throw kafkaError('KAFKA_TOPIC_MISSING', 'No valid partition metadata for the output topic');
    }
    if (metadata.size >= 128) metadata.delete(metadata.keys().next().value);
    metadata.set(topic, { at: Date.now(), partitions });
    return partitions;
  }

  function finish(entry, error, result) {
    records -= 1;
    bytes -= entry.bytes;
    const request = entry.request;
    if (error) request.reject(error);
    else request.results[entry.index] = result;
    request.remaining -= 1;
    if (request.remaining === 0) request.resolve(request.results);
  }

  async function flush(batch) {
    const topics = new Map();
    for (const entry of batch) {
      if (!topics.has(entry.topic)) topics.set(entry.topic, []);
      topics.get(entry.topic).push(entry);
    }
    await Promise.all([...topics].map(async ([topic, entries]) => {
      let partitions;
      try {
        partitions = await partitionsFor(topic);
        if (entries.some(({ message }) => message.partition !== undefined &&
            !partitions.some(({ partitionId }) => partitionId === message.partition))) {
          metadata.delete(topic);
          partitions = await partitionsFor(topic);
        }
      } catch (error) {
        for (const entry of entries) finish(entry, error);
        return;
      }
      const groups = new Map();
      for (const entry of entries) {
        try {
          const partition = entry.message.partition ?? partitioner({
            topic, partitionMetadata: partitions, message: entry.message
          });
          if (!Number.isInteger(partition) || !partitions.some(({ partitionId }) => partitionId === partition)) {
            throw kafkaError('CONFIG_INVALID', 'Output partition is not present in the topic metadata');
          }
          if (!groups.has(partition)) groups.set(partition, []);
          groups.get(partition).push(entry);
        } catch (error) {
          finish(entry, error);
        }
      }
      await Promise.all([...groups].map(async ([partition, group]) => {
        let results;
        try {
          results = await producer.send({
            topic, acks, compression,
            messages: group.map(({ message }) => ({ ...message, partition }))
          });
          if (acks !== 0 && (!Array.isArray(results) || results.length !== 1 || results[0]?.partition !== partition ||
              results[0].topicName !== topic || typeof results[0].baseOffset !== 'string' ||
              !/^\d+$/.test(results[0].baseOffset))) {
            throw kafkaError('KAFKA_PRODUCE_METADATA', 'Kafka returned invalid batch acknowledgement metadata');
          }
        } catch (error) {
          metadata.delete(topic);
          for (const entry of group) finish(entry, error);
          return;
        }
        const base = acks === 0 ? undefined : BigInt(results[0].baseOffset);
        group.forEach((entry, index) => finish(entry, null, {
          topic, partition, offset: base === undefined ? undefined : (base + BigInt(index)).toString()
        }));
      }));
    }));
  }

  function schedule() {
    if (worker) return;
    worker = new Promise((resolve) => setImmediate(resolve)).then(async () => {
      while (pending.length) {
        const batch = [];
        let size = 0;
        while (pending.length && batch.length < batchSize && size + pending[0].bytes <= batchBytes) {
          const entry = pending.shift();
          batch.push(entry);
          size += entry.bytes;
        }
        await flush(batch);
      }
    }).finally(() => {
      worker = undefined;
      if (pending.length) schedule();
    });
  }

  return {
    connect: () => producer.connect(),
    disconnect() {
      if (!disconnecting) {
        accepting = false;
        disconnecting = (async () => {
          while (worker) await worker;
          metadata.clear();
          await producer.disconnect();
        })();
      }
      return disconnecting;
    },
    send({ topic, messages }) {
      if (!accepting) throw kafkaError('KAFKA_PRODUCER_CLOSING', 'Batch producer is closing');
      if (typeof topic !== 'string' || !topic || !Array.isArray(messages) || !messages.length) {
        throw kafkaError('CONFIG_INVALID', 'A topic and a nonempty messages array are required');
      }
      if (messages.length > maxRecords - records) {
        throw kafkaError('KAFKA_PRODUCER_QUEUE_FULL', 'Batch producer record limit exceeded');
      }
      const entries = messages.map((message) => {
        if (!message || typeof message !== 'object') throw kafkaError('CONFIG_INVALID', 'Invalid Kafka record');
        if (message.partition !== undefined && (!Number.isInteger(message.partition) || message.partition < 0)) {
          throw kafkaError('CONFIG_INVALID', 'Record partition must be a non-negative integer');
        }
        const size = recordBytes(message) + Buffer.byteLength(topic);
        if (size > batchBytes) throw kafkaError('KAFKA_RECORD_TOO_LARGE', 'Record exceeds the batch byte limit');
        const snapshot = { ...message };
        if (message.headers !== undefined) {
          snapshot.headers = Object.fromEntries(Object.entries(message.headers)
            .map(([key, value]) => [key, Array.isArray(value) ? [...value] : value]));
        }
        return { topic, message: snapshot, bytes: size };
      });
      const size = entries.reduce((sum, entry) => sum + entry.bytes, 0);
      if (records + entries.length > maxRecords || bytes + size > maxBytes) {
        throw kafkaError('KAFKA_PRODUCER_QUEUE_FULL', 'Batch producer record or byte limit exceeded');
      }
      records += entries.length;
      bytes += size;
      return new Promise((resolve, reject) => {
        const request = { resolve, reject, remaining: entries.length, results: new Array(entries.length) };
        entries.forEach((entry, index) => pending.push({ ...entry, request, index }));
        schedule();
      });
    }
  };
}

function recordBytes(message) {
  function size(value) {
    if (value === undefined || value === null) return 0;
    if (Buffer.isBuffer(value)) return value.length;
    if (typeof value === 'string') return Buffer.byteLength(value);
    throw kafkaError('CONFIG_INVALID', 'Record keys, values and headers must be strings or buffers');
  }
  let bytes = 64 + size(message.key) + size(message.value);
  if (message.headers !== undefined) {
    if (!message.headers || typeof message.headers !== 'object' || Array.isArray(message.headers)) {
      throw kafkaError('CONFIG_INVALID', 'Record headers must be an object');
    }
    for (const [key, value] of Object.entries(message.headers)) {
      const values = Array.isArray(value) ? value : [value];
      for (const item of values) bytes += 16 + Buffer.byteLength(key) + size(item);
    }
  }
  return bytes;
}

module.exports = { batchProducer };
