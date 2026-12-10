'use strict';

const { createFakeKafka } = require('./lib/client/fake.js');
const { createFakeRegistry } = require('./lib/fake-registry.js');
const { setTestOverrides, latestMetricsText } = require('./lib/palette.js');

/**
 * @redkern/node-red-kafka/testing (KIT-TEST-1): in-memory Kafka and Schema Registry for flow tests.
 *
 *   const testing = require('@redkern/node-red-kafka/testing');
 *   const kafka = testing.createFakeKafka();
 *   testing.install(null, { kafka, registry });   // before the flow is loaded
 *
 * Flows stay unchanged; the palette's client factory and registry fetch are replaced in-process.
 * Pass RED instead of null to also switch a palette that is already initialized.
 */
function install(RED, { kafka, registry } = {}) {
  setTestOverrides(RED, {
    clientFactory: kafka ? (rdkafkaConfig) => kafka.createClient(rdkafkaConfig) : undefined,
    registryFetch: registry ? registry.fetch : undefined
  });
}

function uninstall(RED) {
  setTestOverrides(RED, { clientFactory: null, registryFetch: null });
}

/** Prometheus text of the palette initialized last, to assert on metrics in flow tests. */
function metricsText() {
  return latestMetricsText();
}

module.exports = { createFakeKafka, createFakeRegistry, install, uninstall, metricsText };
