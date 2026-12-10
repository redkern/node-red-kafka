'use strict';

/**
 * Editor conformance (kit standard 8.1, KIT-NR-5/9/11/12): domain color, 40x60 white icons,
 * paletteLabel up to 14 chars, help per type with the required sections, every data-i18n and
 * this._() key present in the message catalog, IIFE strict-mode definitions.
 */
const fs = require('node:fs');
const path = require('node:path');

const root = path.join(__dirname, '..');
const pkg = require('../package.json');
const COLOR = '#C3C7EC';
const errors = [];

function get(object, dotted) {
  return dotted.split('.').reduce((value, part) => (value === undefined ? undefined : value[part]), object);
}

for (const [type, file] of Object.entries(pkg['node-red'].nodes)) {
  const html = fs.readFileSync(path.join(root, file.replace(/\.js$/, '.html')), 'utf8');
  const catalog = JSON.parse(fs.readFileSync(path.join(root, 'nodes/locales/en-US', `${type}.json`), 'utf8'));
  const help = fs.readFileSync(path.join(root, 'nodes/locales/en-US', `${type}.html`), 'utf8');
  if (!/<script type="text\/javascript">\s*\(function \(\) \{\s*"use strict";/.test(html)) errors.push(`${type}: definition is not a strict-mode IIFE`);
  if (!html.includes(`registerType("${type}"`)) errors.push(`${type}: registerType name mismatch`);
  if (!html.includes(`data-template-name="${type}"`)) errors.push(`${type}: template name mismatch`);
  if (!help.includes(`data-help-name="${type}"`)) errors.push(`${type}: help name mismatch`);
  if (!html.includes(`color: "${COLOR}"`)) errors.push(`${type}: color is not ${COLOR}`);
  const isConfig = html.includes('category: "config"');
  if (!isConfig) {
    if (!html.includes('category: "redkern kafka"')) errors.push(`${type}: category`);
    const icon = html.match(/icon: "([^"]+)"/)?.[1];
    if (!icon) errors.push(`${type}: no icon`);
    else {
      const svg = fs.readFileSync(path.join(root, 'nodes/icons', icon), 'utf8');
      if (!svg.includes('viewBox="0 0 40 60"')) errors.push(`${icon}: viewBox must be 40x60`);
      const colors = [...svg.matchAll(/(?:fill|stroke)="([^"]+)"/g)].map((m) => m[1]).filter((c) => c !== 'none' && c.toLowerCase() !== '#fff' && c.toLowerCase() !== '#ffffff');
      if (colors.length) errors.push(`${icon}: non-white colors ${colors}`);
    }
    for (const section of ['<h3>Details</h3>', '<h3>References</h3>']) if (!help.includes(section)) errors.push(`${type}: help lacks ${section}`);
    if (/<(b|i|strong|em)>/.test(help)) errors.push(`${type}: help uses bold or italic`);
  }
  const keys = new Set([...html.matchAll(/data-i18n="(?:\[[a-z]+\])?([^"]+)"/g)].map((m) => m[1]).concat([...html.matchAll(/_\("([^"]+)"\)/g)].map((m) => m[1])));
  for (const key of [...html.matchAll(/node\._\("([^"]+)" \+ name\)/g)]) for (const name of ['general', 'reliability', 'advanced']) keys.add(`${key[1]}${name}`);
  for (const key of keys) {
    if (key.includes('" +')) continue;
    if (get(catalog, key) === undefined) errors.push(`${type}: catalog lacks ${key}`);
  }
  const short = Object.keys(catalog)[0];
  const label = catalog[short].paletteLabel;
  if (!label || label.length > 14 || label !== label.toLowerCase()) errors.push(`${type}: paletteLabel "${label}" must be lower case and at most 14 characters`);
}
if (errors.length) {
  console.error(errors.join('\n'));
  process.exit(1);
}
console.log('editor ok');
