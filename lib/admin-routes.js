'use strict';

const { PublicError } = require('@redkern/node-red-kit');

function pickEntry(entries, id, kind) {
  if (id) {
    const entry = entries.get(String(id));
    if (!entry) throw new PublicError(404, `Unknown ${kind}`, { code: 'NOT_FOUND' });
    return entry;
  }
  if (entries.size === 1) return entries.values().next().value;
  throw new PublicError(400, `Several ${kind} nodes are deployed; pass its id`, { code: 'AMBIGUOUS' });
}

/** KFK-DLQ-3: redrive through the admin API, executed by a deployed redrive node. */
async function runRedrive(palette, request, response, redrives) {
  const body = request.body && typeof request.body === 'object' ? request.body : {};
  const node = pickEntry(redrives, body.node, 'redrive');
  const summary = await node.run(body, { actor: 'admin-api', signal: request.signal });
  response.json(summary);
}

module.exports = { runRedrive };
