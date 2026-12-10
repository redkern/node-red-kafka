'use strict';

const helper = require('node-red-node-test-helper');
const testing = require('../../testing.js');

helper.init(require.resolve('node-red'));

const NODES = ['broker', 'registry', 'consumer', 'producer', 'ack', 'history-reader', 'dlq', 'redrive']
  .map((name) => require(`../../nodes/redkern-kafka-${name}.js`))
  .concat(require('@node-red/nodes/core/common/25-catch.js'), require('@node-red/nodes/core/function/15-change.js'),
    require('@node-red/nodes/core/common/21-debug.js'), require('@node-red/nodes/core/common/20-inject.js'), require('@node-red/nodes/core/common/90-comment.js'));

function broker(extra = {}) {
  return { id: 'b1', type: 'redkern-kafka-broker', brokers: 'localhost:9092', saslMechanism: 'none', statisticsIntervalMs: 0, ...extra };
}

async function load(flow, { kafka = testing.createFakeKafka(), registry, credentials = {} } = {}) {
  testing.install(null, { kafka, registry });
  await new Promise((resolve, reject) => {
    const tab = flow.some((item) => item.type === 'tab') ? [] : [{ id: 'f', type: 'tab', label: 'test' }];
    try { helper.load(NODES, [...tab, ...flow], credentials, resolve); } catch (error) { reject(error); }
  });
  return { kafka, registry, get: (id) => helper.getNode(id) };
}

async function unload() {
  await helper.unload();
  testing.uninstall(null);
}

function waitFor(predicate, { timeout = 3000, interval = 10 } = {}) {
  const started = Date.now();
  return new Promise((resolve, reject) => {
    (function check() {
      let value;
      try { value = predicate(); } catch (error) { value = false; }
      if (value) return resolve(value);
      if (Date.now() - started > timeout) return reject(new Error('waitFor timed out'));
      setTimeout(check, interval);
    })();
  });
}

function collect(node) {
  const messages = [];
  node.on('input', (msg) => messages.push(msg));
  return messages;
}

module.exports = { helper, testing, load, unload, broker, waitFor, collect };
