'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { CompressionCodecs, CompressionTypes } = require('kafkajs');
const Decoder = require('kafkajs/src/protocol/decoder');
const decodeRecord = require('kafkajs/src/protocol/recordBatch/record/v0/decoder');

const fixtures = path.join(__dirname, '../fixtures');
const expected = [Buffer.alloc(0), Buffer.from('short'), Buffer.alloc(65536, 0x5a)];

function decodeValues(buffer) {
  const decoder = new Decoder(buffer);
  const values = [];
  while (decoder.offset < buffer.length) {
    const record = decodeRecord(new Decoder(decoder.readVarIntBytes()), { firstOffset: '0', firstTimestamp: '0' });
    values.push(record.value);
  }
  return values;
}

test('KFK-CON-9: codecs register eagerly but LZ4 initializes lazily and retries failures', async () => {
  const readFileSync = fs.readFileSync;
  const WasmInstance = WebAssembly.Instance;
  const unhandled = [];
  let wasmReads = 0;
  let mode = 'fail';
  const onUnhandled = (error) => unhandled.push(error);
  process.on('unhandledRejection', onUnhandled);
  fs.readFileSync = function (file, ...args) {
    if (String(file).endsWith('_lz4.wasm')) {
      wasmReads += 1;
      if (mode === 'fail') throw new Error('test WASM read failure');
      if (mode === 'invalid') return Buffer.from('invalid WASM');
    }
    return readFileSync.call(this, file, ...args);
  };
  try {
    const config = require('../../lib/client/kafkajs-config.js');
    const lz4Factory = CompressionCodecs[CompressionTypes.LZ4];
    const snappyFactory = CompressionCodecs[CompressionTypes.Snappy];
    assert.equal(require('../../lib/client/kafkajs-config.js'), config);
    assert.equal(CompressionCodecs[CompressionTypes.LZ4], lz4Factory);
    assert.equal(CompressionCodecs[CompressionTypes.Snappy], snappyFactory);
    assert.equal(wasmReads, 0, 'loading the module does not read WASM');
    for (const [name, type] of [['none', CompressionTypes.None], ['gzip', CompressionTypes.GZIP], ['snappy', CompressionTypes.Snappy], ['lz4', CompressionTypes.LZ4]]) {
      assert.equal(config.buildProducerOptions({}, { 'compression.codec': name }).compression, type);
    }
    assert.equal(CompressionCodecs[CompressionTypes.LZ4], lz4Factory);
    assert.equal(CompressionCodecs[CompressionTypes.Snappy], snappyFactory);
    assert.equal(wasmReads, 0, 'producer configuration does not initialize WASM');

    const fixture = readFileSync(path.join(fixtures, 'librdkafka-lz4.bin'));
    const lz4 = lz4Factory();
    assert.equal(wasmReads, 0, 'creating a codec does not read WASM');
    const failures = await Promise.allSettled([lz4.decompress(fixture), lz4.compress({ buffer: Buffer.alloc(0) })]);
    for (const result of failures) {
      assert.equal(result.status, 'rejected');
      assert.match(result.reason.message, /LZ4 codec initialization failed: test WASM read failure/);
    }
    assert.equal(wasmReads, 1, 'concurrent initialization shares one attempt');
    mode = 'invalid';
    await assert.rejects(lz4.decompress(fixture), /LZ4 codec initialization failed:.*(?:Wasm|wasm|WebAssembly)/);
    mode = 'ok';
    WebAssembly.Instance = function () { throw new Error('test WASM link failure'); };
    await assert.rejects(lz4.decompress(fixture), /LZ4 codec initialization failed: test WASM link failure/);
    WebAssembly.Instance = WasmInstance;
    assert.deepEqual(decodeValues(await lz4.decompress(fixture)), expected);
    assert.equal(wasmReads, 4, 'failed attempts are retried');
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(unhandled, []);

    const snappy = snappyFactory();
    const raw = readFileSync(path.join(fixtures, 'librdkafka-snappy.bin'));
    const recordBytes = await snappy.decompress(raw);
    assert.deepEqual(decodeValues(recordBytes), expected);
    const size = Buffer.alloc(4);
    size.writeUInt32BE(raw.length);
    const xerial = Buffer.concat([Buffer.from('82534e41505059000000000100000001', 'hex'), size, raw]);
    assert.deepEqual(decodeValues(await snappy.decompress(xerial)), expected);

    for (const payload of expected) {
      assert.deepEqual(Buffer.from(await lz4.decompress(await lz4.compress({ buffer: payload }))), payload);
      assert.deepEqual(Buffer.from(await snappy.decompress(await snappy.compress({ buffer: payload }))), payload);
    }
  } finally {
    fs.readFileSync = readFileSync;
    WebAssembly.Instance = WasmInstance;
    process.removeListener('unhandledRejection', onUnhandled);
  }
});
