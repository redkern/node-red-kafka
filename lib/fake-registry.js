'use strict';

/**
 * In-memory Confluent Schema Registry exposed as a fetch() implementation, for tests of flows
 * that use Avro or Protobuf through redkern-kafka-registry.
 */
function createFakeRegistry() {
  const schemas = [];
  const subjects = new Map();
  let available = true;
  let requests = 0;

  function register(subject, schema, schemaType = 'AVRO', references = []) {
    let id = schemas.findIndex((item) => item.schema === schema && item.schemaType === schemaType) + 1;
    if (!id) {
      schemas.push({ schema, schemaType, references });
      id = schemas.length;
    }
    const versions = subjects.get(subject) || [];
    if (!versions.includes(id)) versions.push(id);
    subjects.set(subject, versions);
    return id;
  }

  function json(status, body) {
    return { ok: status >= 200 && status < 300, status, json: async () => body };
  }

  async function fetchImpl(url, { method = 'GET', body } = {}) {
    requests += 1;
    if (!available) throw Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' });
    const path = new URL(url).pathname;
    let match = path.match(/^\/schemas\/ids\/(\d+)$/);
    if (match) {
      const item = schemas[Number(match[1]) - 1];
      return item ? json(200, { schema: item.schema, schemaType: item.schemaType === 'AVRO' ? undefined : item.schemaType, references: item.references }) : json(404, { error_code: 40403 });
    }
    match = path.match(/^\/subjects\/([^/]+)\/versions\/(latest|\d+)$/);
    if (match) {
      const subject = decodeURIComponent(match[1]);
      const versions = subjects.get(subject);
      if (!versions) return json(404, { error_code: 40401 });
      const version = match[2] === 'latest' ? versions.length : Number(match[2]);
      const id = versions[version - 1];
      if (!id) return json(404, { error_code: 40402 });
      const item = schemas[id - 1];
      return json(200, { subject, version, id, schema: item.schema, schemaType: item.schemaType === 'AVRO' ? undefined : item.schemaType, references: item.references });
    }
    match = path.match(/^\/subjects\/([^/]+)\/versions$/);
    if (match && method === 'POST') {
      const data = JSON.parse(body);
      return json(200, { id: register(decodeURIComponent(match[1]), data.schema, data.schemaType || 'AVRO', data.references || []) });
    }
    return json(404, { error_code: 404 });
  }

  return {
    register,
    fetch: fetchImpl,
    setAvailable(value) { available = value; },
    get requests() { return requests; }
  };
}

module.exports = { createFakeRegistry };
