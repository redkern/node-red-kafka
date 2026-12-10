'use strict';

const { CODES, kafkaError } = require('../errors.js');

const ACCEPT = 'application/vnd.schemaregistry.v1+json, application/json';

/**
 * Minimal Confluent Schema Registry REST client (KFK-ARCH-7, KFK-PRD-7, KFK-PRD-8).
 *
 * One instance per redkern-kafka-registry config node. Every HTTP call has a timeout, identical
 * concurrent lookups share one request (single-flight), and the result counter feeds
 * redkern_kafka_registry_requests_total so the "requests do not grow with messages" criterion is
 * observable. Error messages never contain credentials or response bodies.
 */
function createRegistryClient({ url, username, password, timeoutMs = 5000, fetchImpl = globalThis.fetch, onRequest = () => {} }) {
  if (typeof url !== 'string' || !/^https?:\/\//i.test(url)) throw kafkaError('CONFIG_INVALID', 'Schema Registry URL must start with http:// or https://');
  const base = url.replace(/\/+$/, '');
  const authorization = username ? `Basic ${Buffer.from(`${username}:${password || ''}`).toString('base64')}` : undefined;
  const inflight = new Map();
  let closed = false;

  async function request(path, { method = 'GET', body } = {}) {
    if (closed) throw kafkaError(CODES.REGISTRY_UNAVAILABLE, 'Schema Registry client is closed');
    const headers = { accept: ACCEPT };
    if (authorization) headers.authorization = authorization;
    if (body !== undefined) headers['content-type'] = 'application/vnd.schemaregistry.v1+json';
    let response;
    try {
      response = await fetchImpl(`${base}${path}`, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs)
      });
    } catch (error) {
      onRequest('error');
      const timeout = error?.name === 'TimeoutError' || error?.name === 'AbortError';
      throw kafkaError(CODES.REGISTRY_UNAVAILABLE, timeout ? 'Schema Registry request timed out' : 'Schema Registry is unreachable');
    }
    let data;
    try { data = await response.json(); } catch { data = undefined; }
    if (response.ok) {
      onRequest('ok');
      return data;
    }
    const registryCode = Number(data?.error_code);
    if (response.status === 404) {
      onRequest('not_found');
      throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Schema Registry has no such schema (${registryCode || 404})`, { registryCode });
    }
    if (response.status === 401 || response.status === 403) {
      onRequest('auth');
      throw kafkaError(CODES.REGISTRY_UNAVAILABLE, `Schema Registry rejected the credentials (${response.status})`, { status: response.status });
    }
    if (response.status === 409 || response.status === 422) {
      onRequest('rejected');
      throw kafkaError(CODES.SERIALIZE_ERROR, `Schema Registry rejected the schema (${registryCode || response.status})`, { registryCode });
    }
    onRequest('error');
    throw kafkaError(CODES.REGISTRY_UNAVAILABLE, `Schema Registry answered ${response.status}`, { status: response.status });
  }

  function single(key, fn) {
    const existing = inflight.get(key);
    if (existing) return existing;
    const promise = Promise.resolve().then(fn).finally(() => inflight.delete(key));
    inflight.set(key, promise);
    return promise;
  }

  const enc = encodeURIComponent;
  return {
    /** GET /schemas/ids/{id}: { schema, schemaType, references } */
    getById(id) {
      return single(`id:${id}`, async () => normalize(await request(`/schemas/ids/${Number(id)}`), { id: Number(id) }));
    },
    /** GET /subjects/{subject}/versions/{version|latest}: { id, version, subject, schema, schemaType, references } */
    getVersion(subject, version) {
      const spec = version === 'latest' ? 'latest' : String(Number(version));
      return single(`v:${subject}:${spec}`, async () => normalize(await request(`/subjects/${enc(subject)}/versions/${spec}`)));
    },
    /** POST /subjects/{subject}/versions: returns the schema ID (idempotent on the registry side). */
    register(subject, { schema, schemaType, references }) {
      const body = { schema, schemaType: schemaType === 'AVRO' ? undefined : schemaType, references: references?.length ? references : undefined };
      return single(`r:${subject}:${schema}`, async () => Number((await request(`/subjects/${enc(subject)}/versions`, { method: 'POST', body })).id));
    },
    close() {
      closed = true;
      inflight.clear();
    }
  };
}

function normalize(data, extra = {}) {
  if (!data || typeof data.schema !== 'string') throw kafkaError(CODES.REGISTRY_UNAVAILABLE, 'Schema Registry returned an unexpected response');
  return {
    id: data.id !== undefined ? Number(data.id) : extra.id,
    version: data.version,
    subject: data.subject,
    schema: data.schema,
    schemaType: data.schemaType || 'AVRO',
    references: Array.isArray(data.references) ? data.references : []
  };
}

module.exports = { createRegistryClient };
