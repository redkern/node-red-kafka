'use strict';

const fs = require('node:fs');
const { CompressionCodecs, CompressionTypes, logLevel } = require('kafkajs');
let lz4Promise;

CompressionCodecs[CompressionTypes.Snappy] = require('kafkajs-snappy');
CompressionCodecs[CompressionTypes.LZ4] = () => ({
  async compress(encoder) {
    const { lz4js } = await getLz4();
    return lz4js.compress(encoder.buffer, { frameInfo: { blockMode: 1 } });
  },
  async decompress(buffer) {
    const { lz4js } = await getLz4();
    return lz4js.decompress(buffer);
  }
});

function getLz4() {
  if (!lz4Promise) {
    lz4Promise = Promise.resolve().then(async () => {
      const wasmBinary = fs.readFileSync(require.resolve('lz4-asm/dist/_lz4.wasm'));
      const wasmModule = await WebAssembly.compile(wasmBinary);
      let instantiationError;
      // The bundled Emscripten loader aborts on asynchronous WASM errors.
      const ready = require('lz4-asm')({
        instantiateWasm(imports, receiveInstance) {
          try {
            const instance = new WebAssembly.Instance(wasmModule, imports);
            receiveInstance(instance);
            return instance.exports;
          } catch (error) {
            instantiationError = error;
            return {};
          }
        }
      });
      if (instantiationError) throw instantiationError;
      return ready;
    }).catch((error) => {
      lz4Promise = undefined;
      throw new Error(`LZ4 codec initialization failed: ${error.message}`, { cause: error });
    });
  }
  return lz4Promise;
}

const COMPRESSION = Object.freeze({
  none: CompressionTypes.None,
  gzip: CompressionTypes.GZIP,
  snappy: CompressionTypes.Snappy,
  lz4: CompressionTypes.LZ4
});

function buildKafkaJSConfig(config, logger) {
  const brokers = String(config['bootstrap.servers'] || '').split(',').filter(Boolean);
  if (!brokers.length) throw configError('At least one Kafka broker is required');

  const protocol = config['security.protocol'] || 'plaintext';
  const secure = protocol.endsWith('_ssl') || protocol === 'ssl';
  const saslEnabled = protocol.startsWith('sasl_');
  if (!['plaintext', 'ssl', 'sasl_plaintext', 'sasl_ssl'].includes(protocol)) {
    throw configError(`Unsupported Kafka security protocol: ${protocol}`);
  }

  const options = {
    brokers,
    clientId: config['client.id'],
    connectionTimeout: config['socket.connection.setup.timeout.ms'],
    requestTimeout: config['socket.timeout.ms'],
    logLevel: logLevel.WARN,
    logCreator: () => ({ namespace, label, log }) => {
      const method = { ERROR: 'error', WARN: 'warn', INFO: 'info', DEBUG: 'debug' }[label];
      if (method) logger?.[method]?.(`client: ${namespace}: ${log.message}`);
    }
  };

  if (secure) {
    options.ssl = {
      rejectUnauthorized: config['enable.ssl.certificate.verification'] !== false
    };
    const ca = pemOrFile(config, 'ssl.ca.pem', 'ssl.ca.location');
    const cert = pemOrFile(config, 'ssl.certificate.pem', 'ssl.certificate.location');
    const key = pemOrFile(config, 'ssl.key.pem', 'ssl.key.location');
    if (ca !== undefined) options.ssl.ca = [ca];
    if (cert !== undefined) options.ssl.cert = cert;
    if (key !== undefined) options.ssl.key = key;
    if (config['ssl.key.password']) options.ssl.passphrase = config['ssl.key.password'];
  }

  if (saslEnabled) {
    const mechanism = String(config['sasl.mechanisms'] || '').toLowerCase();
    if (!['plain', 'scram-sha-256', 'scram-sha-512'].includes(mechanism)) {
      throw configError('A supported SASL mechanism is required');
    }
    options.sasl = {
      mechanism,
      username: config['sasl.username'],
      password: config['sasl.password']
    };
  }

  return options;
}

function buildProducerOptions(config, extra = {}) {
  const codec = String(extra['compression.codec'] || 'none').toLowerCase();
  if (!Object.hasOwn(COMPRESSION, codec)) throw configError(`Unsupported Kafka compression codec: ${codec}`);
  const idempotent = extra['enable.idempotence'] === true;
  return {
    idempotent,
    ...(idempotent ? { maxInFlightRequests: 1 } : {}),
    maxRequestSize: Number(config['message.max.bytes']) || 1048576,
    compression: COMPRESSION[codec],
    acks: extra.acks ?? -1
  };
}

function pemOrFile(config, pemKey, pathKey) {
  if (config[pemKey]) return config[pemKey];
  if (config[pathKey]) return fs.readFileSync(config[pathKey]);
  return undefined;
}

function configError(message) {
  return Object.assign(new Error(message), { code: 'CONFIG_INVALID' });
}

module.exports = { buildKafkaJSConfig, buildProducerOptions, COMPRESSION };
