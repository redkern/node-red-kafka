'use strict';

/**
 * Consumer state control (KFK-CTL-1..10): environment parsing and the per-node state store.
 * The store lives in the closure of the consumer module, so it survives redeploys (nodes are
 * recreated, the module is not) and is lost on a process restart. It is never written to
 * flows.json, credentials or context.
 */
const ENV = Object.freeze({
  autostart: 'REDKERN_KAFKA_CONSUMERS_AUTOSTART',
  autopause: 'REDKERN_KAFKA_AUTOPAUSE_MIN',
  skipBacklog: 'REDKERN_KAFKA_SKIP_BACKLOG_ON_START'
});
const SOURCES = Object.freeze(['env', 'msg', 'button', 'autopause']);
// setTimeout holds at most 2^31 - 1 ms (about 24.8 days); a week is far beyond any dev session.
const MAX_AUTOPAUSE_MIN = 10080;

function parseBool(value) {
  if (value === undefined || value === null) return undefined;
  const text = String(value).trim().toLowerCase();
  if (text === '') return undefined;
  if (text === 'true') return true;
  if (text === 'false') return false;
  return null;
}

/**
 * KFK-CTL-1, KFK-CTL-6, KFK-CTL-7. A missing or invalid AUTOSTART starts consumers, so a forgotten
 * variable in production never stops processing; an invalid AUTOPAUSE_MIN disables autopause.
 */
function readControlEnv(env = process.env) {
  const warnings = [];
  const autostart = parseBool(env[ENV.autostart]);
  if (autostart === null) warnings.push(`${ENV.autostart} must be true or false; consumers start`);
  const skipBacklog = parseBool(env[ENV.skipBacklog]);
  if (skipBacklog === null) warnings.push(`${ENV.skipBacklog} must be true or false; backlog is kept`);
  let autopauseMs;
  const raw = env[ENV.autopause];
  if (raw !== undefined && String(raw).trim() !== '') {
    const minutes = Number(String(raw).trim());
    if (Number.isFinite(minutes) && minutes > 0 && minutes <= MAX_AUTOPAUSE_MIN) autopauseMs = Math.round(minutes * 60000);
    else warnings.push(`${ENV.autopause} must be a number of minutes between 0 and ${MAX_AUTOPAUSE_MIN}; autopause is off`);
  }
  return { autostart: autostart !== false, autopauseMs, skipBacklog: skipBacklog === true, warnings };
}

/** `start` or `stop` from msg.payload (KFK-CTL-3); anything else is null. */
function parseCommand(payload) {
  if (typeof payload !== 'string') return null;
  const command = payload.trim().toLowerCase();
  return command === 'start' || command === 'stop' ? command : null;
}

function createControlStore() {
  const entries = new Map();
  return {
    /**
     * Returns the entry for a node id; env applies only when the id is seen for the first time in
     * this process (KFK-CTL-1).
     */
    ensure(id, env, now = Date.now()) {
      let entry = entries.get(id);
      if (entry) return { entry, created: false };
      entry = {
        enabled: env.autostart,
        source: 'env',
        autopauseAt: env.autostart && env.autopauseMs ? now + env.autopauseMs : undefined,
        skipBacklogPending: false
      };
      entries.set(id, entry);
      return { entry, created: true };
    },
    get(id) {
      return entries.get(id);
    },
    delete(id) {
      return entries.delete(id);
    },
    get size() {
      return entries.size;
    }
  };
}

/** KFK-CTL-8 state words; `running` covers every enabled state. */
function stateLabel(entry) {
  if (entry.enabled) return 'running';
  if (entry.source === 'env') return 'paused (env)';
  if (entry.source === 'autopause') return 'auto-paused';
  return 'paused';
}

module.exports = { ENV, SOURCES, MAX_AUTOPAUSE_MIN, readControlEnv, parseCommand, createControlStore, stateLabel };
