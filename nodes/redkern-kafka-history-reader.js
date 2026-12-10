'use strict';

const { getPalette, requireConfigNode } = require('../lib/palette.js');
const { createDeserializer } = require('../lib/serdes/index.js');
const { resolveRanges } = require('../lib/ranges.js');
const { CODES, kafkaError, classifyKafkaError } = require('../lib/errors.js');
const { headersToObject, isPlainObject, abbreviate } = require('../lib/format.js');

const SCHEMA = Object.freeze({
  broker: { type: 'str', required: true },
  registry: { type: 'str', default: '' },
  topic: { type: 'str', default: '' },
  partitions: { type: 'str', default: '' },
  fromOffset: { type: 'str', default: '' },
  toOffset: { type: 'str', default: '' },
  fromTime: { type: 'str', default: '' },
  toTime: { type: 'str', default: '' },
  last: { type: 'int', min: 0, max: 100000, default: 0 },
  maxMessages: { type: 'int', min: 1, max: 100000, default: 1000 },
  valueFormat: { type: 'enum', values: ['buffer', 'string', 'json', 'auto', 'registry'], default: 'json' },
  keyFormat: { type: 'enum', values: ['string', 'buffer'], default: 'string' },
  protoKeepCase: { type: 'bool', default: true },
  timeoutMs: { type: 'int', min: 1000, max: 600000, default: 30000 }
});
const OVERRIDES = ['topic', 'partitions', 'fromOffset', 'toOffset', 'fromTime', 'toTime', 'last', 'limit'];

module.exports = function (RED) {
  const palette = getPalette(RED);

  /**
   * Reads a range of a topic by offset or time, without commits and without joining a consumer
   * group (KFK-HST-1). Each input message triggers one read; the result is one message with an array.
   */
  function KafkaHistoryReaderNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    if (!parsed.ok) {
      k.onInput(async () => {}, { concurrency: 1, maxQueue: 0 });
      return;
    }
    const s = parsed.value;
    let deserialize;
    let broker;
    k.onStart(async () => {
      broker = requireConfigNode(RED, s.broker, 'redkern-kafka-broker', CODES.BROKER_MISSING);
      broker.assertValid();
      const registry = s.valueFormat === 'registry' ? requireConfigNode(RED, s.registry, 'redkern-kafka-registry', CODES.REGISTRY_MISSING) : undefined;
      deserialize = createDeserializer({ format: s.valueFormat, schemas: registry?.schemas(), keepCase: s.protoKeepCase });
    }, { classify: classifyKafkaError });

    k.onInput(async (msg, send) => {
      const request = { ...s, limit: s.maxMessages };
      if (isPlainObject(msg.payload)) {
        for (const key of OVERRIDES) if (msg.payload[key] !== undefined) request[key] = msg.payload[key];
      }
      if (!request.topic) throw kafkaError(CODES.TOPIC_MISSING, 'No topic: set it in the node or in msg.payload.topic');
      const limit = Math.min(Number(request.limit) || s.maxMessages, 100000);
      const partitions = Array.isArray(request.partitions) ? request.partitions
        : String(request.partitions || '').split(',').map((item) => item.trim()).filter(Boolean).map(Number);
      const client = broker.client();
      k.status('warn', 'reading');
      const ranges = await resolveRanges(client, request.topic, {
        partitions, fromOffset: request.fromOffset, toOffset: request.toOffset,
        fromTime: request.fromTime, toTime: request.toTime, last: Number(request.last) || undefined
      });
      let result;
      try {
        result = await client.readRange({ topic: request.topic, ranges, limit, timeoutMs: s.timeoutMs, signal: k.signal, groupId: 'redkern-kafka-history' });
      } catch (error) {
        throw kafkaError(CODES.HISTORY_FAILED, `History read failed: ${error.code || error.message}`, { cause: error });
      }
      const records = [];
      for (const record of result.records) {
        const item = {
          topic: record.topic,
          partition: record.partition,
          offset: String(record.offset),
          timestamp: record.timestamp,
          key: record.key === null || record.key === undefined ? null : s.keyFormat === 'buffer' ? record.key : Buffer.from(record.key).toString('utf8'),
          headers: headersToObject(record.headers)
        };
        try {
          item.value = await deserialize(record.value);
        } catch (error) {
          item.value = record.value;
          item.error = { code: error.code || CODES.DESERIALIZE_ERROR, message: error.message };
        }
        records.push(item);
      }
      msg.payload = records;
      msg.redkern = isPlainObject(msg.redkern) ? msg.redkern : {};
      msg.redkern.kafka = { topic: request.topic, count: records.length, truncated: Boolean(result.truncated), ranges };
      k.status('ok', `read ${abbreviate(records.length)}`);
      send(msg);
    }, { concurrency: 1, maxQueue: 10, startQueueTimeoutMs: 30000 });
  }

  RED.nodes.registerType('redkern-kafka-history-reader', KafkaHistoryReaderNode);
};
