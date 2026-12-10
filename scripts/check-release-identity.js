'use strict';

const fs = require('node:fs');
const path = require('node:path');

function releaseIdentityErrors({ pkg, lock, tag, repository, readme, changelog }) {
  const errors = [];
  if (`v${pkg.version}` !== tag) errors.push('Tag does not match package version');
  if (lock.name !== pkg.name || lock.version !== pkg.version ||
      lock.packages?.['']?.name !== pkg.name || lock.packages?.['']?.version !== pkg.version) {
    errors.push('Package and lockfile identity do not match');
  }
  if (lock.packages?.['']?.engines?.node !== pkg.engines?.node) errors.push('Node.js engine does not match the lockfile');
  if (pkg.repository?.url !== `git+https://github.com/${repository}.git`) errors.push('Repository URL does not match');
  const heading = changelog.split(/\r?\n/).find((line) =>
    line.startsWith(`## ${pkg.version} `) || line === `## ${pkg.version}`);
  if (!heading || /\bunreleased\b/i.test(heading)) errors.push('CHANGELOG needs a released entry for this version');
  if (/^>\s*\*\*Status:\*\*\s*unreleased\b/im.test(readme)) errors.push('README still marks this package as unreleased');
  return errors;
}

if (require.main === module) {
  const root = path.join(__dirname, '..');
  const errors = releaseIdentityErrors({
    pkg: require('../package.json'),
    lock: require('../package-lock.json'),
    tag: process.env.GITHUB_REF_NAME,
    repository: process.env.GITHUB_REPOSITORY,
    readme: fs.readFileSync(path.join(root, 'README.md'), 'utf8'),
    changelog: fs.readFileSync(path.join(root, 'CHANGELOG.md'), 'utf8')
  });
  if (errors.length) {
    console.error(errors.join('\n'));
    process.exit(1);
  }
  console.log('Release identity and publication status verified');
}

module.exports = { releaseIdentityErrors };
