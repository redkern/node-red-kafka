'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const net = require('node:net');
const { once } = require('node:events');
const { holdFirstCommit } = require('./kafkajs-commit-proxy.js');

async function broker(t, id) {
  const sockets = new Set();
  const requests = [];
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    let pending = Buffer.alloc(0);
    socket.on('data', (data) => {
      pending = Buffer.concat([pending, data]);
      while (pending.length >= 4 && pending.length >= pending.readInt32BE(0) + 4) {
        const size = pending.readInt32BE(0) + 4;
        const request = pending.subarray(0, size);
        pending = pending.subarray(size);
        requests.push(request.readInt16BE(4));
        const response = Buffer.alloc(12);
        response.writeInt32BE(8, 0);
        response.writeInt32BE(request.readInt32BE(8), 4);
        response.writeInt32BE(id, 8);
        socket.write(response);
      }
    });
  });
  t.after(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return { host: '127.0.0.1', port: server.address().port, requests };
}

function request(socket, api, correlation) {
  const response = once(socket, 'data').then(([data]) => {
    assert.equal(data.readInt32BE(4), correlation);
    return data.readInt32BE(8);
  });
  const frame = Buffer.alloc(12);
  frame.writeInt32BE(8, 0);
  frame.writeInt16BE(api, 4);
  frame.writeInt32BE(correlation, 8);
  socket.write(frame.subarray(0, 3));
  socket.write(frame.subarray(3));
  return response;
}

for (const mode of ['request', 'response']) {
  test(`multi-broker proxy routes sockets and holds one commit ${mode} across all brokers`, {
    timeout: 5000
  }, async (t) => {
    const first = await broker(t, 1);
    const second = await broker(t, 2);
    const proxy = await holdFirstCommit({ brokers: [first, second], mode });
    const clients = [];
    t.after(async () => {
      for (const client of clients) client.destroy();
      await proxy.close();
    });
    for (const endpoint of [first, second]) {
      const socket = proxy.socketFactory({ ...endpoint, onConnect() {} });
      clients.push(socket);
      await once(socket, 'connect');
    }
    assert.equal(await request(clients[0], 3, 10), 1);
    let completed = false;
    const held = request(clients[1], 8, 20).then((value) => { completed = true; return value; });
    await proxy.frameHeld;
    assert.equal(completed, false);
    assert.deepEqual(second.requests, mode === 'request' ? [] : [8]);
    // Both connections deliberately use the same correlation id.
    assert.equal(await request(clients[0], 8, 20), 1);
    assert.equal(proxy.commitRequests, 2);
    proxy.release();
    assert.equal(await held, 2);
    assert.deepEqual(first.requests, [3, 8]);
    assert.deepEqual(second.requests, [8]);
    assert.deepEqual(proxy.errors, []);
    assert.throws(() => proxy.socketFactory({ host: 'unrouted', port: 9092 }), /no route/);
  });
}
