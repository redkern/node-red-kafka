'use strict';

const kit = require('@redkern/node-red-kit');
const { createClient } = require('./client/index.js');
const { createPaletteMetrics, CONTENT_TYPE } = require('./metrics.js');
const { runRedrive } = require('./admin-routes.js');

const palettes = new WeakMap();
// Test hook used only by testing.js (KIT-TEST-1): replaces the client factory and registry fetch.
const testOverrides = { clientFactory: undefined, registryFetch: undefined };
const METRICS_PORT = 9555;
// First kit release whose onInput calls onError; older kits ignore the option silently.
const MIN_KIT_VERSION = '1.3.0';

/**
 * Compares release cores only, so prereleases of the minimum (1.3.0-alpha.1) count as compatible.
 * An unparseable version is treated as incompatible.
 */
function kitVersionAtLeast(version, minimum = MIN_KIT_VERSION) {
  const parse = (value) => /^(\d+)\.(\d+)\.(\d+)/.exec(String(value))?.slice(1).map(Number);
  const actual = parse(version);
  const required = parse(minimum);
  if (!actual) return false;
  for (let index = 0; index < 3; index += 1) {
    if (actual[index] !== required[index]) return actual[index] > required[index];
  }
  return true;
}

/**
 * Logs once per runtime when the installed kit predates onError: the producer queue-rejection
 * counter would otherwise stay at 0 without any other signal.
 */
function checkKitVersion(RED, version = readKitVersion()) {
  if (kitVersionAtLeast(version)) return true;
  RED.log?.error?.(`[redkern-kafka] @redkern/node-red-kit ${version ?? 'unknown'} is older than ${MIN_KIT_VERSION}: `
    + 'input onError is not supported, so redkern_kafka_producer_queue_rejections_total stays at 0. '
    + `Install @redkern/node-red-kit@^${MIN_KIT_VERSION}.`);
  return false;
}

function readKitVersion() {
  try {
    return require('@redkern/node-red-kit/package.json').version;
  } catch {
    return undefined;
  }
}

/**
 * Palette context shared by every node file of the package (one per RED runtime, KIT-ARCH-1).
 * Holds the kit context, the metrics registry, the consumer registry used by ack/dlq nodes, and
 * the client factory that the testing subpath can replace.
 */
function getPalette(RED) {
  // Node-RED hands every node file its own RED wrapper; runtime.events is the shared object behind
  // them, so all eight node files of the package end up in one palette context.
  const key = RED.events || RED;
  let palette = palettes.get(key);
  if (palette) return palette;

  const state = { consumers: new Map(), consumerControls: new Map(), producers: new Map(), brokers: new Map(), redrives: new Map() };
  const metricsToken = metricsTokenConfigured(RED);
  let metrics;
  const options = {
    domain: 'kafka',
    settingsType: 'redkern-kafka-broker',
    params: { maxTopicLabels: { type: 'int', min: 1, max: 10000, default: 100 } },
    redact: ['saslPassword', 'tlsKeyPassphrase', 'tlsKey', 'password'],
    statusOptions: { minIntervalMs: 1000 },
    metrics: { contentType: CONTENT_TYPE, metrics: () => metrics.registry.render() }
  };
  if (metricsToken) {
    options.secrets = { metrics: { required: true } };
    options.internalServer = {
      port: METRICS_PORT,
      routes: [{
        method: 'GET',
        path: '/metrics',
        auth: { token: 'metrics' },
        handler: async (_request, response) => response.text(metrics.registry.render(), CONTENT_TYPE)
      }]
    };
  }
  const rk = kit.init(RED, options);
  const kitSupportsInputOnError = checkKitVersion(RED);
  const maxTopicLabels = rk.config.ok ? rk.config.value.maxTopicLabels : 100;
  metrics = createPaletteMetrics({ maxTopicLabels, state });

  palette = {
    RED,
    rk,
    kit,
    state,
    metrics,
    names: rk.names,
    exposeMetrics: Boolean(metricsToken),
    kitSupportsInputOnError,
    clientFactory: createClient,
    get registryFetch() { return testOverrides.registryFetch || undefined; },
    createClient(clientConfig, options) {
      return (testOverrides.clientFactory || palette.clientFactory)(clientConfig, options);
    }
  };

  // KFK-DLQ-3: POST /redkern/kafka/redrive with the redkern.kafka.data permission.
  palette.redriveRoute = rk.createRouteRegistry({
    method: 'POST',
    path: '/redrive',
    permission: rk.names.permData,
    handlerTimeoutMs: 600000,
    handler: (request, response, redrives) => runRedrive(palette, request, response, redrives)
  });

  palettes.set(key, palette);
  testOverrides.latest = palette;
  return palette;
}

function metricsTokenConfigured(RED) {
  const fromEnv = process.env.REDKERN_KAFKA_METRICS_TOKEN;
  const fromSettings = RED.settings?.redkernKafkaBrokerMetricsToken;
  return (typeof fromEnv === 'string' && fromEnv.trim() !== '') || (typeof fromSettings === 'string' && fromSettings.trim() !== '');
}

/**
 * Looks up a config node and reports a missing one as a startup config error, so the node shows
 * a red status instead of crashing (KIT-NR-7).
 */
function requireConfigNode(RED, id, type, code) {
  const node = id ? RED.nodes.getNode(id) : null;
  if (!node || node.type !== type) {
    throw Object.assign(new Error(`${type} config node is not configured`), { code });
  }
  return node;
}

function setTestOverrides(RED, overrides) {
  // Overrides are read on every client creation, so they apply to palettes created before install too.
  void RED;
  Object.assign(testOverrides, overrides);
}

/** Test hook: Prometheus text of the most recently initialized palette in this process. */
function latestMetricsText() {
  return testOverrides.latest ? testOverrides.latest.metrics.registry.render() : '';
}

module.exports = { getPalette, requireConfigNode, setTestOverrides, latestMetricsText, METRICS_PORT, MIN_KIT_VERSION, kitVersionAtLeast, checkKitVersion };
