'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { monitorEventLoopDelay } = require('node:perf_hooks');
const RequestQueue = require('kafkajs/src/network/requestQueue');

test('characterizes KafkaJS idle request-queue timer until destroy', async () => {
  const queue = new RequestQueue({ logger: { debug() {} } });
  let checks = 0;
  const check = queue.checkPendingRequests.bind(queue);
  queue.checkPendingRequests = () => {
    checks += 1;
    check();
  };
  try {
    queue.checkPendingRequests();
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.ok(checks > 1, `expected repeated checks on an empty queue, got ${checks}`);
    assert.equal(queue.pending.length, 0);
    console.log(`KafkaJS empty-queue checks in 100ms: ${checks}`);
  } finally {
    queue.destroy();
  }
  const stoppedAt = checks;
  await new Promise((resolve) => setTimeout(resolve, 30));
  assert.equal(checks, stoppedAt);
});

test('measures idle queue overhead without imposing a performance threshold', { timeout: 10000 }, async () => {
  for (const count of [0, 1, 10, 100]) {
    const queues = Array.from({ length: count }, () => new RequestQueue({ logger: { debug() {} } }));
    const delay = monitorEventLoopDelay({ resolution: 10 });
    delay.enable();
    try {
      for (const queue of queues) queue.checkPendingRequests();
      const start = process.hrtime.bigint();
      const cpuStart = process.cpuUsage();
      await new Promise((resolve) => setTimeout(resolve, 1000));
      const cpu = process.cpuUsage(cpuStart);
      const wallMs = Number(process.hrtime.bigint() - start) / 1e6;
      console.log(JSON.stringify({
        idleQueues: count,
        wallMs: Math.round(wallMs),
        cpuMs: Math.round((cpu.user + cpu.system) / 1000),
        eventLoopP99Ms: Number((delay.percentile(99) / 1e6).toFixed(2))
      }));
    } finally {
      for (const queue of queues) queue.destroy();
      delay.disable();
    }
  }
});
