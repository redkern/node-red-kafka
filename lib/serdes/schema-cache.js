'use strict';

const { compileAvro } = require('./avro.js');
const { compileProtobuf } = require('./protobuf.js');
const { CODES, kafkaError } = require('../errors.js');

const MAX_IDS = 1000;

/**
 * Schema cache shared by every producer and consumer that points at one registry config node
 * (KFK-PRD-7, KFK-PRD-8). It keeps the schema ID and the compiled codec per subject; "latest"
 * entries refresh in the background once they are older than schemaRefreshMs, checked lazily on
 * use so no timer runs. A cold cache makes concurrent messages wait for one shared request.
 * If the registry is down the cached codec keeps working; without one the message fails with
 * KAFKA_REGISTRY_UNAVAILABLE.
 */
function createSchemaCache({ client, schemaRefreshMs = 300000, log = { warn() {} }, now = () => Date.now() }) {
  const produce = new Map();
  const loading = new Map();
  const byId = new Map();
  const references = new Map();

  function resolveReference(reference) {
    const key = `${reference.subject}:${reference.version}`;
    if (!references.has(key)) {
      const promise = client.getVersion(reference.subject, reference.version);
      references.set(key, promise);
      promise.catch(() => references.delete(key));
    }
    return references.get(key);
  }

  async function compile(record, options) {
    if (record.schemaType === 'PROTOBUF') return compileProtobuf(record, resolveReference, options);
    if (record.schemaType === 'AVRO') return compileAvro(record, resolveReference);
    throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Schema type ${record.schemaType} is not supported`);
  }

  async function loadForProduce(spec) {
    let record;
    if (spec.autoRegister) {
      const id = await client.register(spec.subject, { schema: spec.autoRegister, schemaType: spec.format });
      record = { ...(await client.getById(id)), id };
    } else {
      record = await client.getVersion(spec.subject, spec.version);
    }
    if (record.schemaType !== spec.format) {
      throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Subject ${spec.subject} holds a ${record.schemaType} schema, the node expects ${spec.format}`);
    }
    const codec = await compile(record, { messageType: spec.messageType, keepCase: spec.keepCase });
    return { id: record.id, version: record.version, codec };
  }

  function keyOf(spec) {
    return [spec.subject, spec.version, spec.format, spec.messageType || '', spec.keepCase !== false, spec.autoRegister || ''].join('\u0000');
  }

  async function forProduce(spec) {
    const key = keyOf(spec);
    const entry = produce.get(key);
    if (entry) {
      if (spec.version === 'latest' && !spec.autoRegister && !entry.refreshing && now() - entry.loadedAt >= schemaRefreshMs) {
        entry.refreshing = loadForProduce(spec).then((value) => {
          produce.set(key, { value, loadedAt: now(), refreshing: null });
        }, (error) => {
          entry.loadedAt = now();
          entry.refreshing = null;
          log.warn(`Schema refresh for ${spec.subject} failed, the cached version stays in use: ${error.code || error.message}`, { key: 'KAFKA_SCHEMA_REFRESH_FAILED' });
        });
      }
      return entry.value;
    }
    if (!loading.has(key)) {
      const promise = loadForProduce(spec).then((value) => {
        produce.set(key, { value, loadedAt: now(), refreshing: null });
        return value;
      }).finally(() => loading.delete(key));
      loading.set(key, promise);
    }
    return loading.get(key);
  }

  function forConsume(id, options = {}) {
    const key = `${id}:${options.keepCase !== false}`;
    let promise = byId.get(key);
    if (!promise) {
      promise = client.getById(id).then((record) => compile({ ...record, id }, { keepCase: options.keepCase }));
      byId.set(key, promise);
      promise.catch(() => byId.delete(key));
      if (byId.size > MAX_IDS) byId.delete(byId.keys().next().value);
    }
    return promise;
  }

  return { forProduce, forConsume, size: () => produce.size + byId.size };
}

module.exports = { createSchemaCache };
