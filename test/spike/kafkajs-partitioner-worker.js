'use strict';

const { readFileSync } = require('node:fs');
const { Kafka, logLevel } = require('kafkajs');

async function main() {
  const { brokers, topic, inputs } = JSON.parse(readFileSync(0, 'utf8'));
  const producer = new Kafka({ brokers, clientId: 'redkern-partitioner-worker', logLevel: logLevel.NOTHING })
    .producer({ maxInFlightRequests: 1 });
  await producer.connect();
  try {
    const partitions = [];
    for (const [index, input] of inputs.entries()) {
      const key = input.key === null || typeof input.key === 'string' ? input.key : Buffer.from(input.key.data);
      const result = await producer.send({ topic, messages: [{ ...input, key, value: `js-${index}` }], acks: -1 });
      partitions.push(result[0].partition);
    }
    process.stdout.write(JSON.stringify(partitions));
  } finally {
    await producer.disconnect();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
