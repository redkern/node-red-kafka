'use strict';

/**
 * Tarball check (KFK-OPS-3, KIT-NR-2): only whitelisted files ship; no tests, CI, compose files, reports
 * or stray copies; required docs present; package.json carries the Node-RED metadata.
 */
const { execFileSync } = require('node:child_process');
const pkg = require('../package.json');

const errors = [];
const output = execFileSync('npm', ['pack', '--dry-run', '--json'], { encoding: 'utf8' });
const files = JSON.parse(output)[0].files.map((file) => file.path);
const forbidden = [/^test\//, /^\.github\//, /docker-compose/, /^scripts\//, /^docs\//, /REPORT/i, / \d\.\w+$/, /\.tgz$/, /^node_modules\//];
for (const file of files) if (forbidden.some((pattern) => pattern.test(file))) errors.push(`forbidden in tarball: ${file}`);
for (const required of ['README.md', 'LICENSE', 'NOTICE', 'CHANGELOG.md', 'SECURITY.md', 'package.json', 'testing.js',
  'observability/prometheus-rules.yaml', 'observability/grafana-dashboard.json']) {
  if (!files.includes(required)) errors.push(`missing from tarball: ${required}`);
}
for (const file of Object.values(pkg['node-red'].nodes)) {
  if (!files.includes(file)) errors.push(`node file missing: ${file}`);
  const html = file.replace(/\.js$/, '.html');
  if (!files.includes(html)) errors.push(`editor file missing: ${html}`);
}
if (!files.some((file) => file.startsWith('examples/'))) errors.push('examples/ missing');
if (pkg.dependencies?.['node-red'] || pkg.peerDependencies?.['node-red']) errors.push('node-red must not be a dependency');
if (Object.values(pkg.dependencies || {}).some((v) => /^(git|https?|file):/.test(v))) errors.push('URL dependencies are not allowed');
if (!pkg['node-red']?.version) errors.push('node-red.version is required');
if (!pkg.engines?.node) errors.push('engines.node is required');
if (pkg.publishConfig?.access !== 'public') errors.push('publishConfig.access must be public');
if (!/github\.com\/redkern\/node-red-kafka/.test(pkg.repository?.url || '')) errors.push('repository.url must point at github.com/redkern/node-red-kafka');
const stable = /^\d+\.\d+\.\d+$/.test(pkg.version);
if (stable && !pkg.keywords.includes('node-red')) errors.push('stable releases need the node-red keyword');
if (!stable && pkg.keywords.includes('node-red')) errors.push('pre-releases must not carry the node-red keyword');
if (errors.length) {
  console.error(errors.join('\n'));
  process.exit(1);
}
console.log(`pack ok: ${files.length} files`);
