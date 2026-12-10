'use strict';

/**
 * Error codes exposed to flows through done(err) and msg.error.code.
 * The palette never puts raw broker or registry responses into an error message:
 * kit redaction still runs on top, but the message text is built here.
 */
const CODES = Object.freeze({
  ACK_UNKNOWN_CONSUMER: 'KAFKA_ACK_UNKNOWN_CONSUMER',
  ACK_NO_METADATA: 'KAFKA_ACK_NO_METADATA',
  REGISTRY_UNAVAILABLE: 'KAFKA_REGISTRY_UNAVAILABLE',
  REGISTRY_MISSING: 'KAFKA_REGISTRY_MISSING',
  SCHEMA_NOT_FOUND: 'KAFKA_SCHEMA_NOT_FOUND',
  SERIALIZE_ERROR: 'KAFKA_SERIALIZE_ERROR',
  DESERIALIZE_ERROR: 'KAFKA_DESERIALIZE_ERROR',
  BROKER_MISSING: 'KAFKA_BROKER_MISSING',
  TOPIC_MISSING: 'KAFKA_TOPIC_MISSING',
  PRODUCE_FAILED: 'KAFKA_PRODUCE_FAILED',
  DLQ_SOURCE_UNAVAILABLE: 'KAFKA_DLQ_SOURCE_UNAVAILABLE',
  HISTORY_FAILED: 'KAFKA_HISTORY_FAILED',
  REDRIVE_BUSY: 'KAFKA_REDRIVE_BUSY',
  CONTROL_INVALID: 'KAFKA_CONTROL_INVALID'
});

function kafkaError(code, message, extra = {}) {
  return Object.assign(new Error(message), { code }, extra);
}

/** librdkafka error numbers the palette reacts to (KafkaJS-compatible API keeps them in error.code). */
const RD = Object.freeze({
  TRANSPORT: -195,
  FATAL: -150,
  ALL_BROKERS_DOWN: -187,
  TIMED_OUT: -185,
  ASSIGN_PARTITIONS: -175,
  REVOKE_PARTITIONS: -174,
  AUTHENTICATION: -169,
  UNKNOWN_TOPIC_OR_PART: 3,
  TOPIC_AUTHORIZATION_FAILED: 29,
  GROUP_AUTHORIZATION_FAILED: 30,
  CLUSTER_AUTHORIZATION_FAILED: 31,
  SASL_AUTHENTICATION_FAILED: 58,
  INCONSISTENT_GROUP_PROTOCOL: 23
});

function rdCode(error) {
  for (const current of errorChain(error)) {
    if (typeof current.code === 'number') return current.code;
    if (typeof current.errno === 'number') return current.errno;
  }
  return undefined;
}

function* errorChain(error) {
  const pending = [error];
  const seen = new Set();
  while (pending.length) {
    const current = pending.pop();
    if (!current || typeof current !== 'object' || seen.has(current)) continue;
    seen.add(current);
    yield current;
    if (current instanceof AggregateError) {
      for (let index = current.errors.length - 1; index >= 0; index -= 1) pending.push(current.errors[index]);
    }
    pending.push(current.cause, current.origin);
  }
}

/**
 * Startup classifier hook for kit onStart (KIT-LIFE-3, KFK-ARCH-3):
 * SASL authentication -> auth (retried with red status, a password rotation can fix it);
 * missing topic/group/cluster ACLs and an inconsistent group protocol -> config (no retries);
 * everything else falls through to kit's base classifier.
 */
function classifyKafkaError(error) {
  for (const current of errorChain(error)) {
    if (current.name === 'ConfigError' || current.code === 'CONFIG_INVALID') return 'config';
    if (typeof current.code === 'string' &&
        /^KAFKA_(BROKER_MISSING|TOPIC_MISSING|REGISTRY_MISSING)$/.test(current.code)) return 'config';
    const code = typeof current.code === 'number' ? current.code : current.errno;
    if (code === RD.AUTHENTICATION || code === RD.SASL_AUTHENTICATION_FAILED) return 'auth';
    if (code === RD.TOPIC_AUTHORIZATION_FAILED || code === RD.GROUP_AUTHORIZATION_FAILED ||
        code === RD.CLUSTER_AUTHORIZATION_FAILED || code === RD.INCONSISTENT_GROUP_PROTOCOL) return 'config';
    if (current.name === 'KafkaJSSASLAuthenticationError') return 'auth';
  }
  if (/sasl|authenticat/i.test(String(error?.message || ''))) return 'auth';
  return undefined;
}

/** A short, stable code for status text and logs. */
function shortCode(error) {
  for (const current of errorChain(error)) {
    if (typeof current.code === 'string' && current.code) return current.code;
    const code = typeof current.code === 'number' ? current.code : current.errno;
    if (typeof code !== 'number') continue;
    const name = Object.entries(RD).find(([, value]) => value === code)?.[0];
    return name ? `KAFKA_${name}` : `KAFKA_${code}`;
  }
  return 'KAFKA_ERROR';
}

module.exports = { CODES, RD, kafkaError, classifyKafkaError, rdCode, shortCode };
