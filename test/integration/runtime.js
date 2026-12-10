'use strict';

/**
 * Starts a real Node-RED runtime with this package installed in its userDir, deploys a broker with
 * secrets in credentials and brokers given as ${KAFKA_BROKERS}, waits for the consumer to commit,
 * then reports to the parent and exits. The parent inspects flows.json and flows_cred.json.
 */
const fs = require('node:fs');
const path = require('node:path');
const http = require('node:http');

const options = JSON.parse(process.argv[2]);
const root = path.join(__dirname, '..', '..');
const secrets = ['Sasl-Secret-0f3a', 'Registry-Secret-77c1', '-----BEGIN PRIVATE KEY-----it'];

async function main() {
  const { userDir, bootstrap, topic } = options;
  fs.mkdirSync(path.join(userDir, 'node_modules', '@redkern'), { recursive: true });
  fs.symlinkSync(root, path.join(userDir, 'node_modules', '@redkern', 'node-red-kafka'), 'dir');
  fs.writeFileSync(path.join(userDir, 'package.json'), JSON.stringify({ name: 'it', version: '1.0.0', dependencies: { '@redkern/node-red-kafka': '*' } }));
  process.env.KAFKA_BROKERS = bootstrap;

  const RED = require('node-red');
  const server = http.createServer();
  RED.init(server, {
    userDir,
    flowFile: 'flows.json',
    credentialSecret: 'integration-test-credential-secret',
    httpAdminRoot: false,
    httpNodeRoot: false,
    editorTheme: { projects: { enabled: false } },
    logging: { console: { level: process.env.IT_LOG || 'warn' } }
  });
  await RED.start();
  const types = ['redkern-kafka-broker', 'redkern-kafka-registry', 'redkern-kafka-consumer', 'redkern-kafka-producer', 'redkern-kafka-ack', 'redkern-kafka-history-reader', 'redkern-kafka-dlq', 'redkern-kafka-redrive'];
  const missingTypes = types.filter((type) => !RED.nodes.getType(type));

  const flows = [
    { id: 'tab1', type: 'tab', label: 'it' },
    // Credentials travel inside the nodes, as the editor sends them on deploy.
    { id: 'b1', type: 'redkern-kafka-broker', name: 'it', brokers: '${KAFKA_BROKERS}', saslMechanism: 'none', sessionTimeoutMs: 6000, statisticsIntervalMs: 0, credentials: { saslPassword: secrets[0], tlsKey: secrets[2] } },
    { id: 'r1', type: 'redkern-kafka-registry', url: 'http://127.0.0.1:1', username: 'svc', credentials: { password: secrets[1] } },
    { id: 'c1', type: 'redkern-kafka-consumer', z: 'tab1', broker: 'b1', topics: topic, groupId: 'it-runtime', fromBeginning: true, ackMode: 'auto', commitIntervalMs: 200, valueFormat: 'string', wires: [[], []] }
  ];
  await RED.runtime.flows.setFlows({ flows: { flows }, deploymentType: 'full' });
  await new Promise((resolve) => setTimeout(resolve, 6000));
  // What the editor's Export and the admin API return.
  const exported = JSON.stringify(await RED.runtime.flows.getFlows({}));
  await RED.stop();
  process.send({ missingTypes, secrets, exported }, () => process.exit(0));
}

main().catch((error) => process.send({ error: String(error?.stack || error), secrets }, () => process.exit(1)));
