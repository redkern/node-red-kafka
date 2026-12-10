'use strict';

const { getPalette, requireConfigNode } = require('../lib/palette.js');
const { createSerializer } = require('../lib/serdes/index.js');
const { CODES, kafkaError, classifyKafkaError, shortCode } = require('../lib/errors.js');
const { normalizeHeaders, toKey, isPlainObject, abbreviate } = require('../lib/format.js');

const SCHEMA = Object.freeze({
  broker: { type: 'str', required: true },
  registry: { type: 'str', default: '' },
  topic: { type: 'str', default: '' },
  valueFormat: { type: 'enum', values: ['raw', 'string', 'json', 'avro', 'protobuf', 'protobuf-raw'], default: 'json' },
  subject: { type: 'str', default: '' },
  schemaVersion: { type: 'str', default: 'latest' },
  messageType: { type: 'str', default: '' },
  protoSchema: { type: 'str', default: '' },
  protoKeepCase: { type: 'bool', default: true },
  autoRegister: { type: 'bool', default: false },
  schemaText: { type: 'str', default: '' },
  concurrency: { type: 'int', min: 1, max: 10000, default: 256 },
  maxQueue: { type: 'int', min: 0, max: 1000000, default: 10000 },
  errorOutput: { type: 'bool', default: false },
  traceHeaders: { type: 'bool', default: true },
  legacyMsgFields: { type: 'bool', default: false }
});
const START_QUEUE_TIMEOUT_MS = 30000;

module.exports = function (RED) {
  const palette = getPalette(RED);
  const { metrics } = palette;

  function KafkaProducerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    const settings = parsed.ok ? parsed.value : SCHEMA_DEFAULTS();
    const version = settings.schemaVersion === 'latest' || settings.schemaVersion === '' ? 'latest' : Number(settings.schemaVersion);
    let producer;
    let serializer;
    let sent = 0;
    let inputApi;

    if (parsed.ok) {
      if (settings.traceHeaders && typeof k.trace?.inject !== 'function') {
        k.log.warn('TRACE_UNAVAILABLE: installed kit does not support trace header injection', { key: 'TRACE_UNAVAILABLE' });
      }
      k.onStart(async (attempt) => {
        if (!Number.isInteger(version) && version !== 'latest') throw kafkaError('CONFIG_INVALID', 'schemaVersion must be "latest" or a version number');
        if ((settings.valueFormat === 'avro' || settings.valueFormat === 'protobuf') && !settings.registry) {
          throw kafkaError(CODES.REGISTRY_MISSING, 'Schema Registry config node is required for this format');
        }
        if (settings.autoRegister && !settings.schemaText) throw kafkaError('CONFIG_INVALID', 'schemaText is required when autoRegister is on');
        const broker = requireConfigNode(RED, settings.broker, 'redkern-kafka-broker', CODES.BROKER_MISSING);
        broker.assertValid();
        const registry = settings.registry ? requireConfigNode(RED, settings.registry, 'redkern-kafka-registry', CODES.REGISTRY_MISSING) : undefined;
        serializer = createSerializer({
          format: settings.valueFormat,
          schemas: registry?.schemas(),
          subject: settings.subject,
          version,
          messageType: settings.messageType,
          keepCase: settings.protoKeepCase,
          protoSchema: settings.protoSchema,
          autoRegister: settings.autoRegister,
          schemaText: settings.schemaText
        });
        producer = await broker.acquireProducer();
        attempt.onClose(() => producer.release());
      }, { classify: classifyKafkaError });

      inputApi = k.onInput(async (msg, send) => {
        const topic = resolveTopic(settings, msg);
        const started = process.hrtime.bigint();
        const label = metrics.topicLabel(topic);
        let record;
        try {
          const headers = normalizeHeaders(msg.headers);
          if (settings.traceHeaders && typeof k.trace?.inject === 'function') {
            k.trace.inject(msg, headers);
          }
          record = { key: toKey(msg.key), value: await serializer.serialize(msg.payload, topic), headers };
          if (msg.partition !== undefined && msg.partition !== null && msg.partition !== '') {
            const partition = Number(msg.partition);
            if (!Number.isInteger(partition) || partition < 0) throw kafkaError(CODES.SERIALIZE_ERROR, 'msg.partition must be a non-negative integer', { path: 'msg.partition' });
            record.partition = partition;
          }
        } catch (error) {
          if (error.code === CODES.SERIALIZE_ERROR) {
            metrics.serializeErrors.inc({ topic: label });
            if (settings.errorOutput && error instanceof Error) {
              // Error-output messages expose the message and code, not the stack.
              error.stack = '';
            }
          } else metrics.produceErrors.inc({ topic: label, code: shortCode(error) });
          throw error;
        }
        let result;
        try {
          [result] = await producer.send({ topic, messages: [record] });
        } catch (error) {
          metrics.produceErrors.inc({ topic: label, code: shortCode(error) });
          throw kafkaError(CODES.PRODUCE_FAILED, `Kafka rejected the record: ${shortCode(error)}`, { cause: error });
        }
        sent += 1;
        metrics.produced.inc({ topic: label });
        metrics.produceDuration.observe({ topic: label }, Number(process.hrtime.bigint() - started) / 1e9);
        const meta = { topic, partition: result?.partition, offset: result?.offset ?? result?.baseOffset };
        msg.redkern = isPlainObject(msg.redkern) ? msg.redkern : {};
        msg.redkern.kafka = { ...(isPlainObject(msg.redkern.kafka) ? msg.redkern.kafka : {}), ...meta };
        if (settings.legacyMsgFields) {
          msg.payload = { topic, messageCount: sent, timestamp: Date.now(), serialization: legacySerialization(settings.valueFormat) };
        }
        k.status('ok', `sent ${abbreviate(sent)}`);
        send(settings.errorOutput ? [msg, null] : msg);
      }, {
        concurrency: settings.concurrency,
        maxQueue: settings.maxQueue,
        startQueueTimeoutMs: START_QUEUE_TIMEOUT_MS,
        errorOutput: settings.errorOutput,
        outputCount: settings.errorOutput ? 2 : 1,
        onError: (_error, { stage, code }) => {
          if (code === 'INPUT_QUEUE_FULL' && (stage === 'queue' || stage === 'startup_queue')) {
            metrics.producerQueueRejections.inc({ node: node.id });
          }
        }
      });
    } else {
      inputApi = k.onInput(async () => {}, { concurrency: 1, maxQueue: 0 });
    }

    palette.state.producers.set(node.id, {
      id: node.id,
      queued: () => {
        const stats = inputApi?.stats();
        return stats ? stats.queued + stats.starting : 0;
      }
    });
    k.onClose(() => palette.state.producers.delete(node.id));
  }

  function resolveTopic(settings, msg) {
    const fromMsg = typeof msg.topic === 'string' && msg.topic.trim() ? msg.topic.trim() : '';
    const topic = settings.legacyMsgFields ? (fromMsg || settings.topic) : (settings.topic || fromMsg);
    if (!topic) throw kafkaError(CODES.TOPIC_MISSING, 'No topic: set it in the node or in msg.topic');
    return topic;
  }

  RED.nodes.registerType('redkern-kafka-producer', KafkaProducerNode);
};

function SCHEMA_DEFAULTS() {
  return Object.fromEntries(Object.entries(SCHEMA).map(([key, value]) => [key, value.default]));
}

function legacySerialization(format) {
  if (format === 'avro') return 'avro';
  if (format === 'protobuf') return 'protobuf-registry';
  if (format === 'protobuf-raw') return 'protobuf-raw';
  return undefined;
}
