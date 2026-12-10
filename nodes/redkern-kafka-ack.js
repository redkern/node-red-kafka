'use strict';

const { getPalette } = require('../lib/palette.js');
const { CODES, kafkaError } = require('../lib/errors.js');
const { abbreviate } = require('../lib/format.js');

module.exports = function (RED) {
  const palette = getPalette(RED);

  /**
   * Marks a consumed record as processed (KFK-ACK-3). The consumer is found by
   * msg.redkern.kafka.consumer in the palette's registry; a consumer that is gone (for example after
   * a redeploy) ends the message with KAFKA_ACK_UNKNOWN_CONSUMER. The commit itself is batched by the
   * consumer every commitIntervalMs.
   */
  function KafkaAckNode(config) {
    RED.nodes.createNode(this, config);
    const k = palette.rk.bind(this);
    let acked = 0;
    k.onInput(async (msg) => {
      const meta = msg?.redkern?.kafka;
      if (!meta || typeof meta !== 'object' || meta.topic === undefined || meta.partition === undefined || meta.offset === undefined) {
        throw kafkaError(CODES.ACK_NO_METADATA, 'msg.redkern.kafka is missing; ACK needs a message from a Kafka consumer');
      }
      const consumer = palette.state.consumers.get(meta.consumer);
      if (!consumer) throw kafkaError(CODES.ACK_UNKNOWN_CONSUMER, 'The consumer of this message is not running (redeployed or stopped)');
      if (consumer.ackMode === 'manual' && (typeof meta.deliveryId !== 'string' || !meta.deliveryId)) {
        throw kafkaError(CODES.ACK_NO_METADATA, 'msg.redkern.kafka.deliveryId is required for a manual ACK');
      }
      consumer.ack(meta);
      acked += 1;
      if (acked % 100 === 1) k.status('ok', `acked ${abbreviate(acked)}`);
    }, { concurrency: 64, maxQueue: 100000 });
  }

  RED.nodes.registerType('redkern-kafka-ack', KafkaAckNode);
};
