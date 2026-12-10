'use strict';

const kit = require('@redkern/node-red-kit');

const SCHEMA = Object.freeze({
  brokers: { type: 'list', required: true, min: 1, max: 64 },
  saslMechanism: { type: 'enum', values: ['none', 'PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'], default: 'none' },
  saslUsername: { type: 'str', default: '' },
  useTls: { type: 'bool', default: false },
  tlsCaPath: { type: 'str', default: '' },
  tlsCertPath: { type: 'str', default: '' },
  tlsKeyPath: { type: 'str', default: '' },
  tlsRejectUnauthorized: { type: 'bool', default: true },
  connectionTimeoutMs: { type: 'int', min: 1000, max: 300000, default: 10000 },
  requestTimeoutMs: { type: 'int', min: 1000, max: 300000, default: 30000 },
  sessionTimeoutMs: { type: 'int', min: 6000, max: 300000, default: 45000 },
  fetchMaxBytes: { type: 'int', min: 1048576, max: 2147483135, default: 33554432 },
  messageMaxBytes: { type: 'int', min: 1000, max: 1000000000, default: 1048576 },
  statisticsIntervalMs: { type: 'int', min: 0, max: 3600000, default: 15000 },
  acks: { type: 'enum', values: ['all', '1', '0'], default: 'all' },
  idempotent: { type: 'bool', default: true },
  compression: { type: 'enum', values: ['none', 'gzip', 'snappy', 'lz4'], default: 'none' },
  lingerMs: { type: 'int', min: 0, max: 900000, default: 5 }
});

const BROKER_PATTERN = /^[A-Za-z0-9.-]+:\d{1,5}$|^\[[0-9A-Fa-f:]+\]:\d{1,5}$/;

/**
 * Builds the shared KafkaJS connection configuration of a broker config node (KFK-SEC-1..3, KFK-CON-7).
 * Secrets come from credentials only; legacy plaintext fields are read through kit with a warning.
 */
function buildBrokerConfig({ value, secrets }) {
  for (const broker of value.brokers) {
    if (!BROKER_PATTERN.test(broker)) {
      throw new kit.ConfigError([{ field: 'brokers', code: 'INVALID_BROKER', message: 'brokers must be host:port entries separated by commas' }]);
    }
  }
  const sasl = value.saslMechanism !== 'none';
  const config = {
    'bootstrap.servers': value.brokers.join(','),
    'client.id': `redkern-kafka-${kit.instanceId()}`,
    'security.protocol': value.useTls ? (sasl ? 'sasl_ssl' : 'ssl') : (sasl ? 'sasl_plaintext' : 'plaintext'),
    'socket.connection.setup.timeout.ms': value.connectionTimeoutMs,
    'socket.timeout.ms': value.requestTimeoutMs,
    'message.max.bytes': value.messageMaxBytes
  };
  if (sasl) {
    if (!value.saslUsername) throw new kit.ConfigError([{ field: 'saslUsername', code: 'REQUIRED', message: 'SASL username is required' }]);
    if (!secrets.saslPassword) throw new kit.ConfigError([{ field: 'saslPassword', code: 'SECRET_REQUIRED', message: 'SASL password is required' }]);
    config['sasl.mechanisms'] = value.saslMechanism;
    config['sasl.username'] = value.saslUsername;
    config['sasl.password'] = secrets.saslPassword;
  }
  if (value.useTls) {
    setTls(config, 'ca', value.tlsCaPath, secrets.tlsCa);
    setTls(config, 'certificate', value.tlsCertPath, secrets.tlsCert);
    setTls(config, 'key', value.tlsKeyPath, secrets.tlsKey);
    if (secrets.tlsKeyPassphrase) config['ssl.key.password'] = secrets.tlsKeyPassphrase;
    if (!value.tlsRejectUnauthorized) config['enable.ssl.certificate.verification'] = false;
  }
  return config;
}

/** KafkaJS fetch bounds for consumers (KFK-ARCH-5). */
function consumerTuning(value) {
  return {
    'fetch.max.bytes': Math.max(value.fetchMaxBytes, value.messageMaxBytes),
    'message.max.bytes': value.messageMaxBytes
  };
}

function setTls(config, kind, path, pem) {
  if (pem) config[`ssl.${kind}.pem`] = pem;
  else if (path) config[`ssl.${kind}.location`] = path;
}

module.exports = { SCHEMA, buildBrokerConfig, consumerTuning };
