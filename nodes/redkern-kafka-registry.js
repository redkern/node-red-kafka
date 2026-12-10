'use strict';

const { getPalette } = require('../lib/palette.js');
const { createRegistryClient } = require('../lib/serdes/registry-client.js');
const { createSchemaCache } = require('../lib/serdes/schema-cache.js');

const SCHEMA = Object.freeze({
  url: { type: 'str', required: true, min: 8, max: 2048 },
  username: { type: 'str', default: '' },
  timeoutMs: { type: 'int', min: 100, max: 120000, default: 5000 },
  schemaRefreshMs: { type: 'int', min: 1000, max: 86400000, default: 300000 }
});

module.exports = function (RED) {
  const palette = getPalette(RED);

  /**
   * Schema Registry config node (KFK-SEC-4, KFK-PRD-7): one REST client and one schema cache,
   * created once and shared by every producer and consumer that points here.
   */
  function KafkaRegistryNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    const legacy = typeof config.registryPassword === 'string' && config.registryPassword ? { password: config.registryPassword } : {};
    const password = k.readSecret('password', { legacyConfig: legacy });
    let schemas;
    let client;
    let configError;
    if (parsed.ok) {
      try {
        client = createRegistryClient({
          url: parsed.value.url,
          username: parsed.value.username,
          password,
          timeoutMs: parsed.value.timeoutMs,
          fetchImpl: palette.registryFetch || globalThis.fetch,
          onRequest: (result) => palette.metrics.registryRequests.inc({ result })
        });
        schemas = createSchemaCache({ client, schemaRefreshMs: parsed.value.schemaRefreshMs, log: k.log });
      } catch (error) {
        configError = error;
        k.log.error(error, { key: 'KAFKA_REGISTRY_CONFIG' });
      }
    } else {
      configError = new palette.kit.ConfigError(parsed.errors);
    }

    node.secretValues = () => (password ? [password] : []);
    node.schemas = () => {
      if (configError) throw configError;
      return schemas;
    };
    k.onClose(() => client?.close());
  }

  RED.nodes.registerType('redkern-kafka-registry', KafkaRegistryNode, {
    credentials: { password: { type: 'password' } }
  });
};
