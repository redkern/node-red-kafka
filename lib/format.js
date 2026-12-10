'use strict';

/** Abbreviates counters for status text (KIT-NR-10): 1234 -> 1.2k, 3400000 -> 3.4M. */
function abbreviate(value) {
  const number = Number(value) || 0;
  const abs = Math.abs(number);
  if (abs < 1000) return String(Math.round(number));
  if (abs < 1e6) return `${trim(number / 1e3)}k`;
  if (abs < 1e9) return `${trim(number / 1e6)}M`;
  return `${trim(number / 1e9)}G`;
}

function trim(value) {
  const fixed = Math.abs(value) >= 100 ? value.toFixed(0) : value.toFixed(1);
  return fixed.endsWith('.0') ? fixed.slice(0, -2) : fixed;
}

function isPlainObject(value) {
  if (value === null || typeof value !== 'object') return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/** Converts Kafka header values (Buffer | string | array) to strings for msg; binary-safe for DLQ through raw copies. */
function headersToObject(headers) {
  const out = {};
  if (!headers || typeof headers !== 'object') return out;
  for (const [name, value] of Object.entries(headers)) {
    out[name] = Array.isArray(value) ? value.map(headerValueToString) : headerValueToString(value);
  }
  return out;
}

function headerValueToString(value) {
  if (value === undefined || value === null) return value;
  return Buffer.isBuffer(value) ? value.toString('utf8') : String(value);
}

/** Normalizes msg.headers into the producer's header map; values must be string, Buffer, number or boolean. */
function normalizeHeaders(headers) {
  if (headers === undefined || headers === null) return {};
  if (!isPlainObject(headers)) {
    throw Object.assign(new Error('msg.headers must be an object'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'msg.headers' });
  }
  const out = {};
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined || value === null) continue;
    if (Buffer.isBuffer(value) || typeof value === 'string') out[name] = value;
    else if (typeof value === 'number' || typeof value === 'boolean') out[name] = String(value);
    else if (Array.isArray(value)) out[name] = value.map((item) => (Buffer.isBuffer(item) ? item : String(item)));
    else throw Object.assign(new Error(`msg.headers.${name} must be a string, Buffer, number or boolean`), { code: 'KAFKA_SERIALIZE_ERROR', path: `msg.headers.${name}` });
  }
  return out;
}

/** Converts msg.key of any type into a Kafka key (KIT-NR-1: tolerant to property types). */
function toKey(key) {
  if (key === undefined || key === null) return null;
  if (Buffer.isBuffer(key)) return key;
  if (typeof key === 'string') return key;
  if (typeof key === 'number' || typeof key === 'boolean' || typeof key === 'bigint') return String(key);
  return JSON.stringify(key);
}

module.exports = { abbreviate, isPlainObject, headersToObject, normalizeHeaders, toKey };
