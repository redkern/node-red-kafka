'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { preflight, releaseTestEnvironment } = require('../../scripts/check-release-broker');
const { clientPreflight } = require('../../scripts/check-release-client');

function candidate() {
  return {
    env: {
      REDKERN_IT_BROKERS: 'broker:9093',
      REDKERN_IT_SASL_USERNAME: 'test',
      REDKERN_IT_SASL_PASSWORD: 'secret',
      REDKERN_IT_TLS: '1',
      REDKERN_IT_TOPIC: 'test-topic',
      REDKERN_IT_LZ4_TOPIC: 'test-lz4-topic'
    },
    manifest: {
      dependencies: { kafkajs: '2.2.4' },
      devDependencies: { '@confluentinc/kafka-javascript': '1.11.0' }
    },
    nodeMajor: 24
  };
}

test('broker release check accepts KafkaJS and secure staging settings', () => {
  assert.deepEqual(preflight(candidate()), []);
});

test('runtime client check rejects a missing KafkaJS or a native Kafka dependency', () => {
  const input = candidate();
  assert.deepEqual(clientPreflight(input), []);
  input.manifest.dependencies['@confluentinc/kafka-javascript'] = '1.11.0';
  assert.match(clientPreflight(input).join('\n'), /must not be a runtime dependency/);
  delete input.manifest.dependencies.kafkajs;
  assert.match(clientPreflight(input).join('\n'), /must depend on KafkaJS/);
});

test('broker release check requires staging ACL, topic and TLS credentials on a supported Node version', () => {
  const input = candidate();
  delete input.env.REDKERN_IT_TOPIC;
  delete input.env.REDKERN_IT_LZ4_TOPIC;
  delete input.env.REDKERN_IT_TLS;
  input.env.REDKERN_IT_SASL_MECHANISM = 'PLAIN';
  input.nodeMajor = 26;
  const errors = preflight(input).join('\n');
  for (const expected of ['REDKERN_IT_TOPIC', 'REDKERN_IT_LZ4_TOPIC', 'REDKERN_IT_TLS', 'SCRAM-SHA-512', 'Node.js 22 or 24']) {
    assert.match(errors, new RegExp(expected));
  }
});

test('broker release check requires a separate LZ4 topic', () => {
  const input = candidate();
  input.env.REDKERN_IT_LZ4_TOPIC = ' test-topic ';
  assert.match(preflight(input).join('\n'), /REDKERN_IT_LZ4_TOPIC must differ/);
});

test('broker release tests preserve the supplied staging environment', () => {
  const env = { REDKERN_IT_TOPIC: 'isolated-topic' };
  assert.deepEqual(releaseTestEnvironment(env), env);
});
