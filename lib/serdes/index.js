'use strict';

const wire = require('./wire.js');
const { compileRawProtobuf } = require('./protobuf.js');
const { CODES, kafkaError } = require('../errors.js');

/**
 * Producer value serializer (KFK-PRD-1, KFK-PRD-9). Formats: raw (Buffer/string as is), string,
 * json, avro and protobuf through Schema Registry, protobuf-raw from a .proto in the node.
 */
function createSerializer(options) {
  const { format } = options;
  if (format === 'protobuf-raw') {
    const codec = compileRawProtobuf(options.protoSchema, options.messageType, options.keepCase);
    return { serialize: async (value) => codec.encode(requireValue(value)) };
  }
  if (format === 'avro' || format === 'protobuf') {
    if (!options.schemas) throw kafkaError(CODES.REGISTRY_MISSING, 'Schema Registry config node is required for this format');
    const registryFormat = format === 'avro' ? 'AVRO' : 'PROTOBUF';
    return {
      async serialize(value, topic) {
        requireValue(value);
        const subject = options.subject || `${topic}-value`;
        const { id, codec } = await options.schemas.forProduce({
          subject, version: options.version, format: registryFormat, messageType: options.messageType,
          keepCase: options.keepCase, autoRegister: options.autoRegister ? options.schemaText : undefined
        });
        const body = codec.encode(value);
        return registryFormat === 'PROTOBUF' ? wire.frame(id, body, codec.messageIndexes) : wire.frame(id, body);
      }
    };
  }
  return {
    async serialize(value) {
      switch (format) {
        case 'raw':
          if (Buffer.isBuffer(value)) return value;
          if (typeof value === 'string') return Buffer.from(value);
          throw kafkaError(CODES.SERIALIZE_ERROR, 'raw format expects msg.payload as a Buffer or string', { path: 'msg.payload' });
        case 'string':
          requireValue(value);
          if (Buffer.isBuffer(value)) return value;
          return Buffer.from(typeof value === 'string' ? value : typeof value === 'object' ? JSON.stringify(value) : String(value));
        case 'json': {
          requireValue(value);
          let text;
          try { text = JSON.stringify(value); } catch (error) {
            throw kafkaError(CODES.SERIALIZE_ERROR, `msg.payload cannot be serialized to JSON: ${error.message}`, { path: 'msg.payload' });
          }
          return Buffer.from(text);
        }
        default:
          throw kafkaError('CONFIG_INVALID', `Unknown value format ${format}`);
      }
    }
  };
}

function requireValue(value) {
  if (value === undefined) throw kafkaError(CODES.SERIALIZE_ERROR, 'msg.payload is undefined', { path: 'msg.payload' });
  return value;
}

/**
 * Consumer value deserializer (KFK-CON-5). Formats: buffer, string, json and registry (Avro or
 * Protobuf, picked by the schema ID in the wire header). Null values (tombstones) stay null.
 */
function createDeserializer(options) {
  const { format } = options;
  return async function deserialize(value) {
    if (value === null || value === undefined) return null;
    switch (format) {
      case 'buffer': return value;
      case 'string': return value.toString('utf8');
      case 'auto': {
        // Legacy flow compatibility: parse JSON when possible, otherwise retain the string.
        const text = value.toString('utf8');
        try { return JSON.parse(text); } catch { return text; }
      }
      case 'json': {
        try { return JSON.parse(value.toString('utf8')); } catch (error) {
          throw kafkaError(CODES.DESERIALIZE_ERROR, `Value is not valid JSON: ${error.message}`);
        }
      }
      case 'registry': {
        if (!options.schemas) throw kafkaError(CODES.REGISTRY_MISSING, 'Schema Registry config node is required for this format');
        const { schemaId, body } = wire.parse(value);
        let codec;
        try {
          codec = await options.schemas.forConsume(schemaId, { keepCase: options.keepCase });
        } catch (error) {
          if (error.code === CODES.REGISTRY_UNAVAILABLE) throw error;
          throw kafkaError(CODES.DESERIALIZE_ERROR, `Schema ${schemaId} cannot be used: ${error.message}`);
        }
        try {
          if (codec.kind === 'PROTOBUF') {
            const { indexes, rest } = wire.decodeIndexes(body);
            return codec.decode(rest, indexes);
          }
          return codec.decode(body);
        } catch (error) {
          if (error.code === CODES.DESERIALIZE_ERROR) throw error;
          throw kafkaError(CODES.DESERIALIZE_ERROR, `Value does not match schema ${schemaId}: ${error.message}`);
        }
      }
      default:
        throw kafkaError('CONFIG_INVALID', `Unknown value format ${format}`);
    }
  };
}

module.exports = { createSerializer, createDeserializer };
