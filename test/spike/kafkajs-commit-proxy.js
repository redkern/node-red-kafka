'use strict';

const net = require('node:net');
const tls = require('node:tls');

// Test-only Kafka proxy. It holds one OffsetCommit request or response while
// continuing to forward other requests and responses.
async function holdFirstCommit({ brokers, tlsOptions, mode = 'response' }) {
  if (mode !== 'request' && mode !== 'response') throw new Error('Invalid Kafka proxy hold mode');
  const sockets = new Set();
  const listeners = new Map();
  const errors = [];
  let held;
  let selected = false;
  let captured = false;
  let commitRequests = 0;
  let notifyHeld;
  const responseHeld = new Promise((resolve) => { notifyHeld = resolve; });
  const onConnection = (host, port, client) => {
    const upstream = tlsOptions
      ? tls.connect({ host, port, ca: tlsOptions.cert, servername: host })
      : net.connect({ host, port });
    sockets.add(client);
    sockets.add(upstream);
    for (const socket of [client, upstream]) {
      socket.on('close', () => sockets.delete(socket));
      socket.on('error', (error) => {
        errors.push(error);
        client.destroy();
        upstream.destroy();
      });
    }

    let requests = Buffer.alloc(0);
    let responses = Buffer.alloc(0);
    let targetCorrelation;
    client.on('data', (data) => {
      requests = Buffer.concat([requests, data]);
      while (requests.length >= 4) {
        const length = requests.readInt32BE(0);
        if (length < 8 || length > 104857600) {
          client.destroy(new Error('Invalid Kafka request frame'));
          return;
        }
        if (requests.length < length + 4) break;
        const frame = requests.subarray(0, length + 4);
        if (frame.readInt16BE(4) === 8) {
          commitRequests += 1;
          if (!selected) {
            selected = true;
            targetCorrelation = frame.readInt32BE(8);
            if (mode === 'request') {
              captured = true;
              held = { socket: upstream, frame };
              notifyHeld();
              requests = requests.subarray(length + 4);
              continue;
            }
          }
        }
        upstream.write(frame);
        requests = requests.subarray(length + 4);
      }
    });
    upstream.on('data', (data) => {
      responses = Buffer.concat([responses, data]);
      while (responses.length >= 4) {
        const length = responses.readInt32BE(0);
        if (length < 4 || length > 104857600) {
          upstream.destroy(new Error('Invalid Kafka response frame'));
          return;
        }
        if (responses.length < length + 4) break;
        const frame = responses.subarray(0, length + 4);
        const correlation = frame.readInt32BE(4);
        if (!captured && targetCorrelation !== undefined && correlation === targetCorrelation) {
          captured = true;
          held = { socket: client, frame };
          notifyHeld();
        } else {
          client.write(frame);
        }
        responses = responses.subarray(length + 4);
      }
    });
    client.on('end', () => upstream.end());
    upstream.on('end', () => client.end());
  };
  async function close() {
    for (const socket of sockets) socket.destroy();
    await Promise.all([...listeners.values()].map(({ server }) =>
      new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())))));
  }
  try {
    for (const { host, port } of brokers) {
      const onClient = (client) => onConnection(host, port, client);
      const server = tlsOptions
        ? tls.createServer({ key: tlsOptions.key, cert: tlsOptions.cert }, onClient)
        : net.createServer(onClient);
      if (tlsOptions) server.on('tlsClientError', (error) => { errors.push(error); });
      await new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', resolve);
      });
      const address = server.address();
      if (!address || typeof address === 'string') throw new Error('Kafka proxy did not bind a TCP port');
      listeners.set(`${host}:${port}`, { server, port: address.port });
    }
  } catch (error) {
    await close();
    throw error;
  }
  return {
    brokers: brokers.map(({ host, port }) => `${host}:${port}`),
    socketFactory({ host, port, ssl, onConnect }) {
      const listener = listeners.get(`${host}:${port}`);
      if (!listener) throw new Error(`Kafka proxy has no route for ${host}:${port}`);
      return ssl
        ? tls.connect({ ...ssl, host: '127.0.0.1', port: listener.port, servername: host }, onConnect)
        : net.connect({ host: '127.0.0.1', port: listener.port }, onConnect);
    },
    errors,
    frameHeld: responseHeld,
    get commitRequests() { return commitRequests; },
    release() {
      if (!held) throw new Error('No OffsetCommit frame is held');
      held.socket.write(held.frame);
      held = undefined;
    },
    close
  };
}

module.exports = { holdFirstCommit };
