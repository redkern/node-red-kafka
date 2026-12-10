'use strict';

const { getPalette } = require('../lib/palette.js');
const { SCHEMA, buildBrokerConfig, consumerTuning } = require('../lib/broker-config.js');
const { classifyKafkaError, shortCode, RD, rdCode } = require('../lib/errors.js');

// Within Node-RED's 15 s close budget, after the nodes that use the producer have finished.
const DISCONNECT_TIMEOUT_MS = 8000;

function isFatal(error) {
  return error?.fatal === true || rdCode(error) === RD.FATAL;
}

const CREDENTIALS = {
  saslPassword: { type: 'password' },
  tlsKeyPassphrase: { type: 'password' },
  tlsCa: { type: 'password' },
  tlsCert: { type: 'password' },
  tlsKey: { type: 'password' }
};

module.exports = function (RED) {
  const palette = getPalette(RED);

  function KafkaBrokerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    const legacy = {};
    if (typeof config.password === 'string' && config.password) legacy.saslPassword = config.password;
    if (typeof config.passphrase === 'string' && config.passphrase) legacy.tlsKeyPassphrase = config.passphrase;
    const secrets = {};
    for (const field of Object.keys(CREDENTIALS)) secrets[field] = k.readSecret(field, { legacyConfig: legacy });

    let clientConfig;
    let configError;
    if (parsed.ok) {
      try { clientConfig = buildBrokerConfig({ value: parsed.value, secrets }); } catch (error) { configError = error; }
    } else {
      configError = new palette.kit.ConfigError(parsed.errors);
    }
    if (configError) k.log.error(configError, { key: 'KAFKA_BROKER_CONFIG' });

    let client;
    let sharedProducer;
    // KafkaJS log lines reach the Node-RED log through kit (redacted and throttled by key).
    const clientLogger = {
      error: (message) => k.log.error(`client: ${String(message)}`, { key: 'KAFKA_CLIENT_ERROR' }),
      warn: (message) => k.log.warn(`client: ${String(message)}`, { key: 'KAFKA_CLIENT_WARN' }),
      info() {},
      debug() {},
      namespace() { return clientLogger; },
      setLogLevel() {}
    };
    let producerPromise;
    let producerUsers = 0;

    node.settings = parsed.ok ? parsed.value : {};
    node.consumerTuning = () => (parsed.ok ? consumerTuning(parsed.value) : {});
    node.secretValues = () => Object.values(secrets).filter(Boolean);
    node.assertValid = () => {
      if (configError) throw configError;
      if (!palette.rk.enabled) throw Object.assign(new Error('Kafka palette is disabled'), { code: 'PALETTE_DISABLED' });
    };
    node.clientConfig = () => {
      node.assertValid();
      return { ...clientConfig };
    };
    node.client = () => {
      node.assertValid();
      if (!client) client = palette.createClient(clientConfig, { logger: clientLogger });
      return client;
    };

    /**
     * One producer per broker config node, shared by producer, dlq and redrive nodes and by
     * consumer DLQ writes (KFK-ACK-7 "producer of the same config node"). Callers hold a lease.
     * A lease always sends through the current producer. If the client marks an error as fatal,
     * discard that instance so later sends connect a fresh producer.
     */
    function currentProducer() {
      if (!producerPromise) {
        const value = node.settings;
        const producer = node.client().producer({
          acks: value.acks === 'all' ? -1 : Number(value.acks),
          'enable.idempotence': value.idempotent && value.acks === 'all',
          'compression.codec': value.compression,
          'linger.ms': value.lingerMs
        });
        const pending = producer.connect().then(() => { sharedProducer = producer; return producer; });
        producerPromise = pending;
        pending.catch(() => { if (producerPromise === pending) producerPromise = undefined; });
      }
      return producerPromise;
    }

    function dropFatalProducer(producer, error) {
      if (sharedProducer !== producer) return;
      sharedProducer = undefined;
      producerPromise = undefined;
      k.log.error(`Shared producer hit a fatal error (${shortCode(error)}); a new producer connects on the next send`, { key: 'KAFKA_PRODUCER_FATAL' });
      palette.kit.withTimeout(producer.disconnect(), DISCONNECT_TIMEOUT_MS, { code: 'KAFKA_DISCONNECT_TIMEOUT' }).catch(() => {});
    }

    async function send(record) {
      const producer = await currentProducer();
      try {
        return await producer.send(record);
      } catch (error) {
        if (isFatal(error)) dropFatalProducer(producer, error);
        throw error;
      }
    }

    node.acquireProducer = async () => {
      producerUsers += 1;
      try {
        await currentProducer();
        let released = false;
        return {
          send,
          release() {
            if (released) return;
            released = true;
            producerUsers -= 1;
          }
        };
      } catch (error) {
        producerUsers -= 1;
        throw error;
      }
    };

    node.classify = classifyKafkaError;

    palette.state.brokers.set(node.id, node);
    k.onClose(async () => {
      palette.state.brokers.delete(node.id);
      if (sharedProducer) {
        const producer = sharedProducer;
        sharedProducer = undefined;
        producerPromise = undefined;
        // A broker that is gone must not hold the redeploy: flush what it can within the budget.
        await palette.kit.withTimeout(producer.disconnect(), DISCONNECT_TIMEOUT_MS, { code: 'KAFKA_DISCONNECT_TIMEOUT' })
          .catch((error) => k.log.warn(`Shared producer disconnect: ${shortCode(error)}`, { key: 'KAFKA_PRODUCER_DISCONNECT' }));
      }
    });
  }

  RED.nodes.registerType('redkern-kafka-broker', KafkaBrokerNode, { credentials: CREDENTIALS });
};
