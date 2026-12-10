'use strict';

const protobuf = require('protobufjs');
const { CODES, kafkaError } = require('../errors.js');

const INT32 = new Set(['int32', 'sint32', 'sfixed32', 'uint32', 'fixed32']);
const INT64 = new Set(['int64', 'sint64', 'sfixed64', 'uint64', 'fixed64']);
const FLOAT = new Set(['double', 'float']);

/** Lists messages of the main .proto file in declaration order, nested ones under their parent. */
function declaredMessages(text, keepCase) {
  const parsed = protobuf.parse(text, new protobuf.Root(), { keepCase });
  const scope = parsed.package ? parsed.root.lookup(parsed.package) : parsed.root;
  function walk(namespace) {
    return (namespace?.nestedArray || []).filter((item) => item instanceof protobuf.Type)
      .map((type) => ({ name: type.name, fullName: type.fullName.replace(/^\./, ''), children: walk(type) }));
  }
  return { messages: walk(scope), imports: [...(parsed.imports || []), ...(parsed.weakImports || [])] };
}

function indexesFor(messages, fullName) {
  function search(list, path) {
    for (let index = 0; index < list.length; index += 1) {
      const item = list[index];
      if (item.fullName === fullName) return [...path, index];
      const nested = search(item.children, [...path, index]);
      if (nested) return nested;
    }
    return null;
  }
  return search(messages, []);
}

function nameForIndexes(messages, indexes) {
  let list = messages;
  let item;
  for (const index of indexes) {
    item = list[index];
    if (!item) return null;
    list = item.children;
  }
  return item ? item.fullName : null;
}

/**
 * Compiles a Protobuf schema from Schema Registry (with references and google/protobuf well-known
 * imports) into a codec. messageType picks the producer message; by default the first one.
 */
async function compileProtobuf(record, resolveReference, { messageType, keepCase = true } = {}) {
  const root = new protobuf.Root();
  const loaded = new Set();
  async function addReferences(references) {
    for (const reference of references || []) {
      if (loaded.has(reference.name)) continue;
      loaded.add(reference.name);
      const referenced = await resolveReference(reference);
      await addReferences(referenced.references);
      protobuf.parse(referenced.schema, root, { keepCase });
    }
  }
  let declared;
  try {
    declared = declaredMessages(record.schema, keepCase);
    await addReferences(record.references);
    for (const file of declared.imports) {
      if (loaded.has(file)) continue;
      const common = protobuf.common.get(file);
      if (common) {
        root.addJSON(common.nested);
        loaded.add(file);
      }
    }
    protobuf.parse(record.schema, root, { keepCase });
    root.resolveAll();
  } catch (error) {
    if (error?.code) throw error;
    throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Protobuf schema could not be parsed: ${error.message}`);
  }
  if (!declared.messages.length) throw kafkaError(CODES.SCHEMA_NOT_FOUND, 'Protobuf schema declares no message');

  const producerName = messageType ? messageType.replace(/^\./, '') : declared.messages[0].fullName;
  const producerIndexes = indexesFor(declared.messages, producerName);
  if (!producerIndexes) throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Message ${producerName} is not declared in the schema`);
  const producerType = root.lookupType(producerName);
  const decodeTypes = new Map();

  return {
    kind: 'PROTOBUF',
    messageIndexes: producerIndexes,
    encode(value) {
      validateMessage(producerType, value, '');
      return Buffer.from(producerType.encode(producerType.fromObject(value)).finish());
    },
    decode(body, indexes) {
      const key = indexes.join('.');
      let type = decodeTypes.get(key);
      if (!type) {
        const name = nameForIndexes(declared.messages, indexes);
        if (!name) throw kafkaError(CODES.DESERIALIZE_ERROR, `No message at index ${key} in the schema`);
        type = root.lookupType(name);
        decodeTypes.set(key, type);
      }
      return type.toObject(type.decode(body), { longs: String, enums: String, bytes: Buffer, defaults: true, oneofs: true });
    }
  };
}

function fail(path, message) {
  const at = path || '(root)';
  throw kafkaError(CODES.SERIALIZE_ERROR, `Payload does not match the Protobuf schema at ${at}: ${message}`, { path: at });
}

function join(path, name) {
  return path ? `${path}.${name}` : name;
}

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value) && !Buffer.isBuffer(value);
}

/** Strict structural check before fromObject, which would otherwise silently coerce wrong types. */
function validateMessage(type, value, path) {
  if (!isObject(value)) fail(path, 'object expected');
  for (const key of Object.keys(value)) {
    if (!type.fields[key] && value[key] !== undefined) fail(join(path, key), 'unknown field');
  }
  for (const field of type.fieldsArray) {
    const fieldPath = join(path, field.name);
    const fieldValue = value[field.name];
    if (fieldValue === undefined || fieldValue === null) {
      if (field.required) fail(fieldPath, 'required field is missing');
      continue;
    }
    if (field.map) {
      if (!isObject(fieldValue)) fail(fieldPath, 'object expected for map');
      for (const [mapKey, mapValue] of Object.entries(fieldValue)) validateValue(field, mapValue, `${fieldPath}.${mapKey}`);
    } else if (field.repeated) {
      if (!Array.isArray(fieldValue)) fail(fieldPath, 'array expected');
      fieldValue.forEach((item, index) => validateValue(field, item, `${fieldPath}.${index}`));
    } else {
      validateValue(field, fieldValue, fieldPath);
    }
  }
}

function validateValue(field, value, path) {
  const resolved = field.resolvedType;
  if (resolved instanceof protobuf.Type) return validateMessage(resolved, value, path);
  if (resolved instanceof protobuf.Enum) {
    if (typeof value === 'string' ? !Object.hasOwn(resolved.values, value) : !Number.isInteger(value)) fail(path, 'enum value expected');
    return;
  }
  const kind = field.type;
  if (INT32.has(kind)) {
    if (!Number.isInteger(value)) fail(path, 'integer expected');
  } else if (INT64.has(kind)) {
    const ok = Number.isInteger(value) || typeof value === 'bigint' || (typeof value === 'string' && /^-?\d+$/.test(value)) || protobuf.util.isInteger(value?.low);
    if (!ok) fail(path, 'integer expected');
  } else if (FLOAT.has(kind)) {
    if (typeof value !== 'number') fail(path, 'number expected');
  } else if (kind === 'bool') {
    if (typeof value !== 'boolean') fail(path, 'boolean expected');
  } else if (kind === 'string') {
    if (typeof value !== 'string') fail(path, 'string expected');
  } else if (kind === 'bytes') {
    if (!Buffer.isBuffer(value) && !(value instanceof Uint8Array) && typeof value !== 'string') fail(path, 'bytes expected');
  }
}

/** Raw Protobuf (no registry) codec from a .proto text configured in the node (KFK-PRD-1). */
function compileRawProtobuf(text, messageType, keepCase = true) {
  let root;
  try {
    root = protobuf.parse(text, new protobuf.Root(), { keepCase }).root;
    root.resolveAll();
  } catch (error) {
    throw kafkaError('CONFIG_INVALID', `Protobuf schema could not be parsed: ${error.message}`);
  }
  const declared = declaredMessages(text, keepCase);
  const name = messageType ? messageType.replace(/^\./, '') : declared.messages[0]?.fullName;
  if (!name) throw kafkaError('CONFIG_INVALID', 'Protobuf schema declares no message');
  const type = root.lookupType(name);
  return {
    kind: 'PROTOBUF_RAW',
    encode(value) {
      validateMessage(type, value, '');
      return Buffer.from(type.encode(type.fromObject(value)).finish());
    }
  };
}

module.exports = { compileProtobuf, compileRawProtobuf, validateMessage };
