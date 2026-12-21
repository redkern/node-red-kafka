'use strict';

const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { clientPreflight } = require('./check-release-client');

function preflight({ env, manifest, nodeMajor }) {
  const errors = clientPreflight({ manifest });
  if (![22, 24].includes(nodeMajor)) errors.push('broker release check requires Node.js 22 or 24');
  for (const key of ['REDKERN_IT_BROKERS', 'REDKERN_IT_SASL_USERNAME', 'REDKERN_IT_SASL_PASSWORD', 'REDKERN_IT_TOPIC', 'REDKERN_IT_LZ4_TOPIC']) {
    if (!env[key]?.trim()) errors.push(`${key} is required`);
  }
  if (env.REDKERN_IT_TOPIC?.trim() && env.REDKERN_IT_LZ4_TOPIC?.trim() === env.REDKERN_IT_TOPIC.trim()) {
    errors.push('REDKERN_IT_LZ4_TOPIC must differ from REDKERN_IT_TOPIC');
  }
  if (!env.REDKERN_IT_TLS_CA?.trim() && env.REDKERN_IT_TLS !== '1') {
    errors.push('REDKERN_IT_TLS_CA or REDKERN_IT_TLS=1 is required');
  }
  if (env.REDKERN_IT_SASL_MECHANISM && env.REDKERN_IT_SASL_MECHANISM !== 'SCRAM-SHA-512') {
    errors.push('broker release check requires SCRAM-SHA-512');
  }
  return errors;
}

function releaseTestEnvironment(env) {
  return { ...env };
}

if (require.main === module) {
  const root = path.join(__dirname, '..');
  const manifest = require('../package.json');
  const errors = preflight({
    env: process.env, manifest,
    nodeMajor: Number(process.versions.node.split('.')[0])
  });
  if (errors.length) {
    console.error(errors.join('\n'));
    process.exit(1);
  }
  const result = spawnSync(process.execPath, ['--test', 'test/integration/real-broker.test.js'], {
    cwd: root, env: releaseTestEnvironment(process.env), stdio: 'inherit'
  });
  if (result.error) {
    console.error(`Cannot run broker tests: ${result.error.message}`);
    process.exit(1);
  }
  if (result.signal) {
    console.error(`Broker tests terminated by ${result.signal}`);
    process.exit(1);
  }
  process.exit(result.status === 0 ? 0 : 1);
}

module.exports = { preflight, releaseTestEnvironment };
