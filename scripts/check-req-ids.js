'use strict';

/** Every KFK-* requirement in docs/spec.md has a method; "unit" ones are named in a unit test. */
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const spec = fs.readFileSync(path.join(root, 'docs/spec.md'), 'utf8');
const tests = fs.readdirSync(path.join(root, 'test/unit')).map((f) => fs.readFileSync(path.join(root, 'test/unit', f), 'utf8')).join('\n');
const covered = new Set();
for (const m of tests.matchAll(/KFK-([A-Z]+)-(\d+)(?:\.\.(\d+))?/g)) {
  const end = Number(m[3] || m[2]);
  for (let i = Number(m[2]); i <= end; i += 1) covered.add(`KFK-${m[1]}-${i}`);
}
const errors = [];
let count = 0;
for (const m of spec.matchAll(/^\| (KFK-[A-Z]+-\d+) \|[^|]+\| ([^|]+) \|$/gm)) {
  count += 1;
  const method = m[2];
  if (!/unit|integration|real-broker|ci|review/.test(method)) errors.push(`${m[1]}: no verification method`);
  if (/\bunit\b/.test(method) && !covered.has(m[1])) errors.push(`${m[1]}: marked unit but no test names it`);
}
if (!count) errors.push('no requirements found');
if (errors.length) {
  console.error(errors.join('\n'));
  process.exit(1);
}
console.log(`requirements ok: ${count}, unit-covered ${[...covered].length}`);
