'use strict';

/**
 * Confluent wire format: magic byte 0x00, 4-byte big-endian schema ID, then the body.
 * Protobuf bodies start with the message-index path: a zigzag varint count followed by zigzag
 * varint indexes, with [0] (first top-level message) written as a single 0x00 byte.
 * This is the format the current production producers emit (KFK-ARCH-7, section 3).
 */
const MAGIC = 0;

function frame(schemaId, body, messageIndexes) {
  const header = Buffer.alloc(5);
  header.writeUInt8(MAGIC, 0);
  header.writeUInt32BE(schemaId, 1);
  if (messageIndexes === undefined) return Buffer.concat([header, body]);
  return Buffer.concat([header, encodeIndexes(messageIndexes), body]);
}

function parse(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 5 || buffer.readUInt8(0) !== MAGIC) {
    throw Object.assign(new Error('Value is not in Confluent wire format'), { code: 'KAFKA_DESERIALIZE_ERROR' });
  }
  return { schemaId: buffer.readUInt32BE(1), body: buffer.subarray(5) };
}

function zigzag(value) {
  return (value << 1) ^ (value >> 31);
}

function unzigzag(value) {
  return (value >>> 1) ^ -(value & 1);
}

function writeVarint(value, out) {
  let rest = zigzag(value) >>> 0;
  while (rest > 0x7f) {
    out.push((rest & 0x7f) | 0x80);
    rest >>>= 7;
  }
  out.push(rest);
}

function readVarint(buffer, position) {
  let result = 0;
  let shift = 0;
  let index = position;
  for (;;) {
    if (index >= buffer.length || shift > 28) {
      throw Object.assign(new Error('Invalid Protobuf message index'), { code: 'KAFKA_DESERIALIZE_ERROR' });
    }
    const byte = buffer[index];
    index += 1;
    result |= (byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) break;
    shift += 7;
  }
  return { value: unzigzag(result), next: index };
}

function encodeIndexes(indexes) {
  if (indexes.length === 1 && indexes[0] === 0) return Buffer.from([0]);
  const out = [];
  writeVarint(indexes.length, out);
  for (const index of indexes) writeVarint(index, out);
  return Buffer.from(out);
}

function decodeIndexes(body) {
  const count = readVarint(body, 0);
  if (count.value === 0) return { indexes: [0], rest: body.subarray(count.next) };
  if (count.value < 0 || count.value > 32) {
    throw Object.assign(new Error('Invalid Protobuf message index count'), { code: 'KAFKA_DESERIALIZE_ERROR' });
  }
  const indexes = [];
  let position = count.next;
  for (let i = 0; i < count.value; i += 1) {
    const item = readVarint(body, position);
    indexes.push(item.value);
    position = item.next;
  }
  return { indexes, rest: body.subarray(position) };
}

module.exports = { frame, parse, encodeIndexes, decodeIndexes };
