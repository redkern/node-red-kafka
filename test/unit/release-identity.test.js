'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { releaseIdentityErrors } = require('../../scripts/check-release-identity');

function release() {
  const root = { name: '@redkern/node-red-kafka', version: '1.0.0', engines: { node: '^22.0.0 || ^24.0.0' } };
  return {
    pkg: { ...root, repository: { url: 'git+https://github.com/redkern/node-red-kafka.git' } },
    lock: { name: root.name, version: root.version, packages: { '': root } },
    tag: 'v1.0.0', repository: 'redkern/node-red-kafka',
    readme: '> **Status:** stable',
    changelog: '## 1.0.0 - 2026-12-08\n'
  };
}

test('release metadata accepts matching identity and finalized publication status', () => {
  assert.deepEqual(releaseIdentityErrors(release()), []);
});

test('release metadata rejects unpublished status and wrong or missing changelog version', () => {
  const input = release();
  input.readme = '> **Status:** unreleased.';
  input.changelog = '## 1.0.0-alpha.1 - 2026-12-08\n## 1.0.0 - unreleased';
  assert.match(releaseIdentityErrors(input).join('\n'), /README still marks/);
  assert.match(releaseIdentityErrors(input).join('\n'), /CHANGELOG needs a released entry/);
  input.changelog = '## 1.0.0-alpha.1 - 2026-12-08';
  assert.match(releaseIdentityErrors(input).join('\n'), /CHANGELOG needs a released entry/);
});

test('release metadata rejects mismatched tag, repository and lockfile', () => {
  const input = release();
  input.tag = 'v1.0.1';
  input.repository = 'other/repository';
  input.lock.packages[''] = { ...input.lock.packages[''], version: '1.0.1', engines: { node: '>=22' } };
  const errors = releaseIdentityErrors(input).join('\n');
  for (const expected of ['Tag', 'identity', 'engine', 'Repository']) assert.match(errors, new RegExp(expected));
});
