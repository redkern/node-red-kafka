'use strict';

const { getPalette } = require('../lib/palette.js');
const { CODES, kafkaError } = require('../lib/errors.js');
const { abbreviate } = require('../lib/format.js');

module.exports = function (RED) {
  const palette = getPalette(RED);

  /**
   * Sends a consumed record to the consumer's dead-letter topic from the flow, for example after a
   * Catch node (KFK-DLQ-2). The record keeps its original key, value bytes and headers and gets the
   * redkern-dlq-* headers with reason "flow"; once the broker confirms, the original is acknowledged.
   * Requires a consumer in manual ack mode with dlqTopic set, since only it still holds the raw bytes.
   */
  function KafkaDlqNode(config) {
    RED.nodes.createNode(this, config);
    const k = palette.rk.bind(this);
    let written = 0;
    k.onInput(async (msg) => {
      const meta = msg?.redkern?.kafka;
      if (!meta || meta.offset === undefined) throw kafkaError(CODES.ACK_NO_METADATA, 'msg.redkern.kafka is missing; DLQ needs a message from a Kafka consumer');
      const consumer = palette.state.consumers.get(meta.consumer);
      if (!consumer) throw kafkaError(CODES.ACK_UNKNOWN_CONSUMER, 'The consumer of this message is not running (redeployed or stopped)');
      const reason = msg.error?.message ?? msg.error ?? 'flow';
      await consumer.deadLetter(meta, 'flow', typeof reason === 'string' ? reason : JSON.stringify(reason));
      written += 1;
      k.status('ok', `dlq ${abbreviate(written)}`);
    }, { concurrency: 16, maxQueue: 10000 });
  }

  RED.nodes.registerType('redkern-kafka-dlq', KafkaDlqNode);
};
