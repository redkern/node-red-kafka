'use strict';

const PREFIX = 'redkern-dlq-';
const HEADERS = Object.freeze({
  sourceTopic: `${PREFIX}source-topic`,
  sourcePartition: `${PREFIX}source-partition`,
  sourceOffset: `${PREFIX}source-offset`,
  group: `${PREFIX}group`,
  reason: `${PREFIX}reason`,
  error: `${PREFIX}error`,
  failedAt: `${PREFIX}failed-at`,
  redrives: `${PREFIX}redrives`
});
const REASONS = Object.freeze(['ack-timeout', 'deserialize', 'flow']);
const MAX_ERROR_LENGTH = 512;

/** Masks credentials in a DLQ error header (KIT-SEC-3): known secrets plus generic key=value patterns. */
function maskError(text, secrets = []) {
  let value = String(text ?? '');
  for (const secret of secrets) if (typeof secret === 'string' && secret.length) value = value.split(secret).join('[REDACTED]');
  value = value.replace(/((?:password|token|secret|authorization|cookie|private[_-]?key|api[_-]?key)\s*[:=]\s*)([^\s,;]+)/gi, '$1[REDACTED]')
    .replace(/(Bearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1[REDACTED]');
  return value.length > MAX_ERROR_LENGTH ? `${value.slice(0, MAX_ERROR_LENGTH - 3)}...` : value;
}

function headerString(value) {
  if (value === undefined || value === null) return undefined;
  if (Array.isArray(value)) return headerString(value[value.length - 1]);
  return Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
}

/**
 * Builds the dead-letter record (KFK-DLQ-1): original key, value bytes and headers, plus the
 * redkern-dlq-* headers. The redrive counter is carried over from a record that was redriven before.
 */
function buildDlqMessage(raw, { topic, partition, offset, group, reason, error, secrets }) {
  if (!REASONS.includes(reason)) throw new TypeError(`Unknown DLQ reason ${reason}`);
  const headers = {};
  for (const [name, value] of Object.entries(raw.headers || {})) {
    if (!name.startsWith(PREFIX)) headers[name] = value;
  }
  headers[HEADERS.sourceTopic] = String(topic);
  headers[HEADERS.sourcePartition] = String(partition);
  headers[HEADERS.sourceOffset] = String(offset);
  headers[HEADERS.group] = String(group || '');
  headers[HEADERS.reason] = reason;
  headers[HEADERS.error] = maskError(error, secrets);
  headers[HEADERS.failedAt] = new Date().toISOString();
  headers[HEADERS.redrives] = String(Number(headerString(raw.headers?.[HEADERS.redrives])) || 0);
  return { key: raw.key ?? null, value: raw.value ?? null, headers };
}

/** Reads the redkern-dlq-* metadata of a DLQ record for redrive filtering (KFK-DLQ-3, KFK-DLQ-4). */
function readDlqMeta(record) {
  const h = record.headers || {};
  return {
    sourceTopic: headerString(h[HEADERS.sourceTopic]),
    sourcePartition: Number(headerString(h[HEADERS.sourcePartition])),
    sourceOffset: headerString(h[HEADERS.sourceOffset]),
    group: headerString(h[HEADERS.group]),
    reason: headerString(h[HEADERS.reason]),
    failedAt: headerString(h[HEADERS.failedAt]),
    redrives: Number(headerString(h[HEADERS.redrives])) || 0
  };
}

/** Record re-published by redrive: original key/value/headers without dlq headers, redrives + 1. */
function buildRedriveMessage(record, meta) {
  const headers = {};
  for (const [name, value] of Object.entries(record.headers || {})) {
    if (!name.startsWith(PREFIX)) headers[name] = value;
  }
  headers[HEADERS.redrives] = String(meta.redrives + 1);
  return { key: record.key ?? null, value: record.value ?? null, headers };
}

module.exports = { HEADERS, REASONS, buildDlqMessage, readDlqMeta, buildRedriveMessage, maskError, headerString };
