'use strict';

const { getPalette, requireConfigNode } = require('../lib/palette.js');
const { redrive } = require('../lib/redrive.js');
const { CODES, kafkaError, classifyKafkaError } = require('../lib/errors.js');
const { isPlainObject } = require('../lib/format.js');

const SCHEMA = Object.freeze({
  broker: { type: 'str', required: true },
  dlqTopic: { type: 'str', default: '' },
  target: { type: 'str', default: '' },
  reason: { type: 'enum', values: ['', 'ack-timeout', 'deserialize', 'flow'], default: '' },
  ratePerSec: { type: 'int', min: 1, max: 10000, default: 100 },
  maxRedrives: { type: 'int', min: 1, max: 100, default: 3 },
  limit: { type: 'int', min: 1, max: 1000000, default: 100000 }
});
const OVERRIDES = ['dlqTopic', 'target', 'filter', 'fromOffset', 'toOffset', 'fromTime', 'toTime', 'partitions', 'ratePerSec', 'maxRedrives', 'dryRun', 'limit'];

module.exports = function (RED) {
  const palette = getPalette(RED);

  /**
   * Returns dead-letter records to their source topic (KFK-DLQ-3..5). Runs from an input message or
   * from POST /redkern/kafka/redrive; one run at a time per node.
   */
  function KafkaRedriveNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    if (!parsed.ok) {
      k.onInput(async () => {}, { concurrency: 1, maxQueue: 0 });
      return;
    }
    const s = parsed.value;
    let broker;
    let running = false;

    async function run(input, { actor, signal }) {
      if (running) throw new palette.kit.PublicError(409, 'A redrive is already running on this node', { code: CODES.REDRIVE_BUSY });
      if (!broker) throw kafkaError(CODES.BROKER_MISSING, 'The redrive node has not started');
      running = true;
      let producer;
      try {
        const options = { dlqTopic: s.dlqTopic, target: s.target, ratePerSec: s.ratePerSec, maxRedrives: s.maxRedrives, limit: s.limit, filter: s.reason ? { reason: s.reason } : {} };
        if (isPlainObject(input)) for (const key of OVERRIDES) if (input[key] !== undefined) options[key] = input[key];
        options.actor = actor;
        if (!options.dryRun) producer = await broker.acquireProducer();
        k.status('warn', options.dryRun ? 'dry run' : 'redriving');
        const summary = await redrive({ client: broker.client(), producer, metrics: palette.metrics, log: k.log, signal }, options);
        k.status('ok', `${options.dryRun ? 'matched' : 'redriven'} ${options.dryRun ? summary.matched : summary.redriven}`);
        return summary;
      } finally {
        producer?.release();
        running = false;
      }
    }

    k.onStart(async () => {
      broker = requireConfigNode(RED, s.broker, 'redkern-kafka-broker', CODES.BROKER_MISSING);
      broker.assertValid();
      if (palette.redriveRoute.available) {
        palette.redriveRoute.add(node.id, { run: (body, options) => run(body, { ...options, signal: mergeSignals(options.signal, k.signal) }) });
      }
    }, { classify: classifyKafkaError });
    k.onClose(() => palette.redriveRoute.remove(node.id));

    k.onInput(async (msg, send) => {
      msg.payload = await run(msg.payload, { actor: `flow:${node.id}`, signal: k.signal });
      send(msg);
    }, { concurrency: 1, maxQueue: 1, startQueueTimeoutMs: 30000 });
  }

  function mergeSignals(a, b) {
    if (!a) return b;
    return AbortSignal.any([a, b]);
  }

  RED.nodes.registerType('redkern-kafka-redrive', KafkaRedriveNode);
};
