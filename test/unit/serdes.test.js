'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const wire = require('../../lib/serdes/wire.js');
const { createSerializer, createDeserializer } = require('../../lib/serdes/index.js');
const { createRegistryClient } = require('../../lib/serdes/registry-client.js');
const { createSchemaCache } = require('../../lib/serdes/schema-cache.js');
const { createFakeRegistry } = require('../../lib/fake-registry.js');

const AVRO = JSON.stringify({ type: 'record', name: 'Ride', fields: [{ name: 'id', type: 'string' }, { name: 'km', type: 'double' }] });
const PROTO = `syntax = "proto3";
package uklon.rides;
import "google/protobuf/timestamp.proto";
message RideCreated {
  string ride_id = 1;
  int64 driver_id = 2;
  Status status = 3;
  google.protobuf.Timestamp created_at = 4;
  message Point { double lat = 1; double lng = 2; }
  Point pickup = 5;
  repeated string tags = 6;
  enum Status { UNKNOWN = 0; ACTIVE = 1; }
}
message RideCancelled { string ride_id = 1; }`;

function setup() {
  const registry = createFakeRegistry();
  const results = [];
  const client = createRegistryClient({ url: 'http://registry:8081', fetchImpl: registry.fetch, onRequest: (r) => results.push(r) });
  const schemas = createSchemaCache({ client, schemaRefreshMs: 60000 });
  return { registry, client, schemas, results };
}

test('KFK-ARCH-7 wire format: magic byte, big-endian schema id, protobuf index [0] as single 0x00', () => {
  const framed = wire.frame(258, Buffer.from([1, 2]), [0]);
  assert.deepEqual([...framed], [0, 0, 0, 1, 2, 0, 1, 2]);
  const { schemaId, body } = wire.parse(framed);
  assert.equal(schemaId, 258);
  assert.deepEqual(wire.decodeIndexes(body), { indexes: [0], rest: Buffer.from([1, 2]) });
  const nested = wire.encodeIndexes([1, 0]);
  assert.deepEqual([...nested], [4, 2, 0], 'count 2 -> zigzag 4, index 1 -> 2, index 0 -> 0');
  assert.deepEqual(wire.decodeIndexes(Buffer.concat([nested, Buffer.from([9])])).indexes, [1, 0]);
});

test('KFK-PRD-1/KFK-CON-5: Avro round trip through Registry', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', AVRO);
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest' });
  const bytes = await ser.serialize({ id: 'r1', km: 3.5 }, 'rides');
  assert.equal(bytes[0], 0);
  const de = createDeserializer({ format: 'registry', schemas });
  assert.deepEqual({ ...(await de(bytes)) }, { id: 'r1', km: 3.5 });
});

test('KFK-PRD-1: Protobuf round trip with well-known imports and nested message indexes', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', PROTO, 'PROTOBUF');
  const ser = createSerializer({ format: 'protobuf', schemas, version: 'latest', keepCase: true });
  const payload = { ride_id: 'r1', driver_id: '9007199254740993', status: 'ACTIVE', created_at: { seconds: 1, nanos: 0 }, pickup: { lat: 50.4, lng: 30.5 }, tags: ['a'] };
  const bytes = await ser.serialize(payload, 'rides');
  assert.deepEqual([...bytes.subarray(0, 6)], [0, 0, 0, 0, 1, 0], 'header plus message index 0x00 as the old producer wrote it');
  const decoded = await createDeserializer({ format: 'registry', schemas })(bytes);
  assert.equal(decoded.ride_id, 'r1');
  assert.equal(decoded.driver_id, '9007199254740993');
  assert.equal(decoded.status, 'ACTIVE');
  assert.equal(decoded.pickup.lng, 30.5);

  const second = createSerializer({ format: 'protobuf', schemas, version: 'latest', messageType: 'uklon.rides.RideCancelled' });
  const cancelled = await second.serialize({ ride_id: 'r2' }, 'rides');
  assert.deepEqual([...cancelled.subarray(5, 7)], [2, 2], 'indexes [1] -> count 1 (2), index 1 (2)');
  assert.equal((await createDeserializer({ format: 'registry', schemas })(cancelled)).ride_id, 'r2');
});

test('KFK-PRD-9: invalid payloads fail with KAFKA_SERIALIZE_ERROR and a field path', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', PROTO, 'PROTOBUF');
  registry.register('avro-value', AVRO);
  const proto = createSerializer({ format: 'protobuf', schemas, version: 'latest' });
  await assert.rejects(proto.serialize(undefined, 'rides'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'msg.payload' });
  await assert.rejects(proto.serialize({ ride_id: 5 }, 'rides'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'ride_id' });
  await assert.rejects(proto.serialize({ pickup: { lat: 'x' } }, 'rides'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'pickup.lat' });
  await assert.rejects(proto.serialize({ nope: 1 }, 'rides'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'nope' });
  await assert.rejects(proto.serialize({ status: 'GONE' }, 'rides'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'status' });
  const avro = createSerializer({ format: 'avro', schemas, version: 'latest' });
  await assert.rejects(avro.serialize({ id: 'x' }, 'avro'), { code: 'KAFKA_SERIALIZE_ERROR', path: 'km' });
});

test('KFK-PRD-7/KFK-PRD-8: registry requests do not grow with messages; cold cache is single-flight', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', AVRO);
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest' });
  const before = registry.requests;
  await Promise.all(Array.from({ length: 500 }, (_, i) => ser.serialize({ id: String(i), km: i }, 'rides')));
  for (let i = 0; i < 500; i += 1) await ser.serialize({ id: 'x', km: 1 }, 'rides');
  assert.equal(registry.requests - before, 1, 'one GET for 1000 messages');
  await Promise.all(Array.from({ length: 50 }, (_, i) => ser.serialize({ id: String(i), km: i }, 'rides')).map((p) => p.catch(() => {})));
  const de = createDeserializer({ format: 'registry', schemas });
  const bytes = await ser.serialize({ id: 'a', km: 1 }, 'rides');
  await Promise.all(Array.from({ length: 100 }, () => de(bytes)));
  assert.equal(registry.requests - before, 2, 'plus one GET by id for consumers');
});

test('KFK-PRD-9: serialize errors leave the cache intact', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', AVRO);
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest' });
  await ser.serialize({ id: 'a', km: 1 }, 'rides');
  const before = registry.requests;
  for (let i = 0; i < 1000; i += 1) await assert.rejects(ser.serialize({ id: 1 }, 'rides'));
  assert.equal(registry.requests, before);
});

test('KFK-PRD-8: registry down with warm cache keeps working; cold cache fails with KAFKA_REGISTRY_UNAVAILABLE', async () => {
  const { registry, schemas } = setup();
  registry.register('rides-value', AVRO);
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest' });
  const bytes = await ser.serialize({ id: 'a', km: 1 }, 'rides');
  await createDeserializer({ format: 'registry', schemas })(bytes);
  registry.setAvailable(false);
  assert.ok(await ser.serialize({ id: 'b', km: 2 }, 'rides'));
  assert.ok(await createDeserializer({ format: 'registry', schemas })(bytes));
  const cold = setup();
  cold.registry.setAvailable(false);
  const coldSer = createSerializer({ format: 'avro', schemas: cold.schemas, version: 'latest' });
  await assert.rejects(coldSer.serialize({ id: 'a', km: 1 }, 'rides'), { code: 'KAFKA_REGISTRY_UNAVAILABLE' });
});

test('KFK-PRD-8: latest refreshes in the background after schemaRefreshMs', async () => {
  const registry = createFakeRegistry();
  let now = 0;
  const client = createRegistryClient({ url: 'http://r', fetchImpl: registry.fetch });
  const schemas = createSchemaCache({ client, schemaRefreshMs: 1000, now: () => now });
  registry.register('t-value', AVRO);
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest' });
  const first = await ser.serialize({ id: 'a', km: 1 }, 't');
  registry.register('t-value', JSON.stringify({ type: 'record', name: 'Ride', fields: [{ name: 'id', type: 'string' }, { name: 'km', type: 'double' }, { name: 'x', type: ['null', 'int'], default: null }] }));
  now = 2000;
  const during = await ser.serialize({ id: 'a', km: 1 }, 't');
  assert.equal(during.readUInt32BE(1), first.readUInt32BE(1), 'cached version stays in use while refreshing');
  await new Promise((resolve) => setTimeout(resolve, 10));
  const after = await ser.serialize({ id: 'a', km: 1, x: null }, 't');
  assert.equal(after.readUInt32BE(1), 2);
});

test('KFK-PRD-2: autoRegister registers once per subject and schema text', async () => {
  const registry = createFakeRegistry();
  const client = createRegistryClient({ url: 'http://r', fetchImpl: registry.fetch });
  const schemas = createSchemaCache({ client });
  const ser = createSerializer({ format: 'avro', schemas, version: 'latest', autoRegister: true, schemaText: AVRO });
  for (let i = 0; i < 20; i += 1) await ser.serialize({ id: 'a', km: 1 }, 'new');
  assert.equal(registry.requests, 2, 'POST register + GET by id');
});

test('plain formats: json, string, raw, auto, buffer and tombstones', async () => {
  assert.equal((await createSerializer({ format: 'json' }).serialize({ a: 1 })).toString(), '{"a":1}');
  assert.equal((await createSerializer({ format: 'string' }).serialize(5)).toString(), '5');
  await assert.rejects(createSerializer({ format: 'raw' }).serialize({}), { code: 'KAFKA_SERIALIZE_ERROR' });
  assert.deepEqual(await createDeserializer({ format: 'json' })(Buffer.from('{"a":1}')), { a: 1 });
  assert.equal(await createDeserializer({ format: 'auto' })(Buffer.from('plain')), 'plain');
  assert.equal(await createDeserializer({ format: 'json' })(null), null);
  await assert.rejects(createDeserializer({ format: 'json' })(Buffer.from('{')), { code: 'KAFKA_DESERIALIZE_ERROR' });
  await assert.rejects(createDeserializer({ format: 'registry', schemas: {} })(Buffer.from('x')), { code: 'KAFKA_DESERIALIZE_ERROR' });
});

test('registry client never puts credentials into errors', async () => {
  const client = createRegistryClient({ url: 'http://r', username: 'u', password: 'p@ss-secret', fetchImpl: async () => ({ ok: false, status: 401, json: async () => ({}) }) });
  await assert.rejects(client.getById(1), (error) => !error.message.includes('p@ss-secret') && error.code === 'KAFKA_REGISTRY_UNAVAILABLE');
});
