'use strict';

/**
 * Child process that hosts a librdkafka mock cluster (test.mock.num.brokers). The mock brokers speak
 * the real Kafka protocol on localhost TCP ports, so any client in any process (librdkafka or KafkaJS)
 * can connect to them. Prints {"bootstrap": "127.0.0.1:p1,..."} once ready and runs until killed or
 * until its stdin closes.
 *
 * The mock cluster covers produce, fetch, consumer groups (classic protocol), offset commits, admin
 * metadata and offsets. It has no SASL and no TLS; those run against a real broker (real-broker.test.js).
 */
const { Producer } = require('@confluentinc/kafka-javascript');

const brokers = Number(process.argv[2]) || 3;
const host = new Producer({
  'bootstrap.servers': 'mock:9092',
  'test.mock.num.brokers': brokers,
  'client.id': 'redkern-kafka-mock-host'
});

host.connect({}, (error) => {
  if (error) {
    process.stderr.write(`mock cluster failed: ${error.message}\n`);
    process.exit(1);
  }
  host.getMetadata({ timeout: 10000 }, (metadataError, metadata) => {
    if (metadataError) {
      process.stderr.write(`mock metadata failed: ${metadataError.message}\n`);
      process.exit(1);
    }
    const bootstrap = metadata.brokers.map((broker) => `${broker.host}:${broker.port}`).join(',');
    process.stdout.write(`${JSON.stringify({ bootstrap })}\n`);
  });
});

function stop() {
  host.disconnect(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.stdin.on('end', stop);
process.stdin.resume();
process.on('SIGTERM', stop);
