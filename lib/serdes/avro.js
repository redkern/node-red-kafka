'use strict';

const avro = require('avsc');
const { CODES, kafkaError } = require('../errors.js');

/**
 * Compiles an Avro schema from Schema Registry, including schema references, into a codec.
 * resolveReference(ref) returns the referenced registry record ({ schema, references }).
 */
async function compileAvro(record, resolveReference) {
  const registry = {};
  const seen = new Set();
  async function addReferences(references) {
    for (const reference of references || []) {
      const key = `${reference.subject}:${reference.version}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const referenced = await resolveReference(reference);
      await addReferences(referenced.references);
      avro.Type.forSchema(JSON.parse(referenced.schema), { registry });
    }
  }
  await addReferences(record.references);
  let type;
  try {
    type = avro.Type.forSchema(JSON.parse(record.schema), { registry });
  } catch (error) {
    throw kafkaError(CODES.SCHEMA_NOT_FOUND, `Avro schema could not be parsed: ${error.message}`);
  }
  return {
    kind: 'AVRO',
    encode(value) {
      let failedPath;
      const valid = type.isValid(value, {
        errorHook(path) {
          if (failedPath === undefined) failedPath = path.length ? path.join('.') : '(root)';
        }
      });
      if (!valid) throw kafkaError(CODES.SERIALIZE_ERROR, `Payload does not match the Avro schema at ${failedPath}`, { path: failedPath });
      return type.toBuffer(value);
    },
    decode(body) {
      return type.fromBuffer(body);
    }
  };
}

module.exports = { compileAvro };
