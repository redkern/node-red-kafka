'use strict';

function clientPreflight({ manifest }) {
  const errors = [];
  if (!manifest.dependencies?.kafkajs) errors.push('palette must depend on KafkaJS');
  if (manifest.dependencies?.['@confluentinc/kafka-javascript']) {
    errors.push('native Confluent Kafka client must not be a runtime dependency');
  }
  return errors;
}

if (require.main === module) {
  const manifest = require('../package.json');
  const errors = clientPreflight({ manifest });
  if (errors.length) {
    console.error(errors.join('\n'));
    process.exit(1);
  }
  console.log('KafkaJS runtime dependency check passed');
}

module.exports = { clientPreflight };
