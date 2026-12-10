'use strict';

/**
 * Load child for spec section 10: a real Node-RED runtime (no test helper, no spies) with a function
 * node that offers `rate` msg/s in 100 ms ticks to a producer for `durationMs`. Reports the producer
 * metrics, the node queue sampled every tick and heap usage to the parent.
 */
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const { performance, monitorEventLoopDelay, PerformanceObserver, constants } = require('node:perf_hooks');
const { metric } = require('./load-metrics.js');

const options = JSON.parse(process.argv[2]);
const root = path.join(__dirname, '..', '..');
const loadStats = { offered: 0, outputErrors: {}, produced: 0, windowProduced: 0, windowSerializeErrors: 0,
  started: null, finishedOffering: null, lastCompletion: null, latencySumMs: 0, latencyMaxMs: 0,
  maxTickIntervalMs: 0, maxTickBurst: 0, offeredAfterWindow: 0 };
const latencyBounds = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 20000, Infinity];
const latencyCounts = latencyBounds.map(() => 0);

function recordOutcome(msg, failed) {
  const now = performance.now();
  loadStats.lastCompletion = now;
  const inWindow = now <= loadStats.started + options.durationMs;
  if (failed) {
    const code = msg.error?.code || 'UNKNOWN';
    loadStats.outputErrors[code] = (loadStats.outputErrors[code] || 0) + 1;
    if (inWindow && code === 'KAFKA_SERIALIZE_ERROR') loadStats.windowSerializeErrors += 1;
  } else {
    loadStats.produced += 1;
    if (inWindow) loadStats.windowProduced += 1;
    const latency = now - msg._loadOfferedAt;
    loadStats.latencySumMs += latency;
    loadStats.latencyMaxMs = Math.max(loadStats.latencyMaxMs, latency);
    latencyCounts[latencyBounds.findIndex((bound) => latency <= bound)] += 1;
  }
}

async function main() {
  const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'redkern-kafka-load-'));
  fs.mkdirSync(path.join(userDir, 'node_modules', '@redkern'), { recursive: true });
  fs.symlinkSync(root, path.join(userDir, 'node_modules', '@redkern', 'node-red-kafka'), 'dir');
  fs.writeFileSync(path.join(userDir, 'package.json'), JSON.stringify({ name: 'load', version: '1.0.0', dependencies: { '@redkern/node-red-kafka': '*' } }));

  const RED = require('node-red');
  RED.init(http.createServer(), {
    userDir, flowFile: 'flows.json', credentialSecret: false, httpAdminRoot: false, httpNodeRoot: false,
    editorTheme: { projects: { enabled: false } }, logging: { console: { level: 'error' } },
    functionGlobalContext: { loadStats, recordOutcome, loadClock: () => performance.now() }
  });
  await RED.start();
  const { metricsText } = require('../../testing.js');

  const valid = options.format === 'protobuf'
    ? 'msg.payload = { ride_id: "r" + n, driver_id: String(n), pickup: { lat: 50.45, lng: 30.52 } };'
    : 'msg.payload = { n: n, at: Date.now() };';
  const invalid = 'msg.payload = n % 2 ? { ride_id: n } : undefined;';
  const generator = `
    // Drift-compensated: each tick offers what is due by the clock, so a late timer on a busy
    // runner does not lower the offered rate (the producer queue still shows a producer that lags).
    const rate = ${options.rate};
    const duration = ${options.durationMs};
    let n = 0;
    const clock = global.get("loadClock");
    const stats = global.get("loadStats");
    const started = clock();
    let lastTick = started;
    stats.started = started;
    const timer = setInterval(() => {
      const now = clock();
      stats.maxTickIntervalMs = Math.max(stats.maxTickIntervalMs, now - lastTick);
      lastTick = now;
      const elapsed = Math.min(now - started, duration);
      const due = Math.floor(elapsed * rate / 1000);
      stats.maxTickBurst = Math.max(stats.maxTickBurst, due - n);
      while (n < due) {
        const msg = {}; ${options.invalid ? invalid : valid}
        msg._loadOfferedAt = clock();
        if (msg._loadOfferedAt > started + duration) stats.offeredAfterWindow += 1;
        n += 1;
        stats.offered += 1;
        node.send(msg);
      }
      if (elapsed >= duration) {
        stats.finishedOffering = clock();
        clearInterval(timer);
      }
    }, 100);
  `;
  const flows = [
    { id: 'tab1', type: 'tab', label: 'load' },
    { id: 'b1', type: 'redkern-kafka-broker', brokers: options.bootstrap, saslMechanism: 'none', idempotent: false, statisticsIntervalMs: 0 },
    ...(options.registryUrl ? [{ id: 'r1', type: 'redkern-kafka-registry', url: options.registryUrl }] : []),
    { id: 'gen', type: 'function', z: 'tab1', func: 'return null;', initialize: generator, outputs: 1, wires: [['p1']] },
    {
      id: 'p1', type: 'redkern-kafka-producer', z: 'tab1', broker: 'b1', registry: options.registryUrl ? 'r1' : '', topic: options.topic,
      valueFormat: options.format, concurrency: options.concurrency ?? 256, maxQueue: 10000, errorOutput: true, outputs: 2, wires: [['s1'], ['e1']]
    },
    { id: 's1', type: 'function', z: 'tab1', func: 'global.get("recordOutcome")(msg, false); return null;', outputs: 1, wires: [[]] },
    {
      id: 'e1', type: 'function', z: 'tab1', func: `
        global.get("recordOutcome")(msg, true);
        return null;
      `, outputs: 1, wires: [[]]
    }
  ];
  const heap = [];
  const queue = [];
  const eventLoop = monitorEventLoopDelay({ resolution: 20 });
  const intervalEventLoop = monitorEventLoopDelay({ resolution: 20 });
  const worstIntervals = [];
  const gc = { count: 0, totalMs: 0, maxMs: 0, majorCount: 0, majorMaxMs: 0 };
  const gcObserver = new PerformanceObserver((entries) => {
    for (const entry of entries.getEntries()) {
      gc.count += 1;
      gc.totalMs += entry.duration;
      gc.maxMs = Math.max(gc.maxMs, entry.duration);
      if (entry.detail.kind === constants.NODE_PERFORMANCE_GC_MAJOR) {
        gc.majorCount += 1;
        gc.majorMaxMs = Math.max(gc.majorMaxMs, entry.duration);
      }
    }
  });
  gcObserver.observe({ entryTypes: ['gc'] });
  const cpuStarted = process.cpuUsage();
  const measurementStarted = performance.now();
  eventLoop.enable();
  intervalEventLoop.enable();
  await RED.runtime.flows.setFlows({ flows: { flows }, deploymentType: 'full' });
  const started = Date.now();
  let intervalQueueMax = 0;
  let previousInterval = { at: performance.now(), offered: 0, produced: 0, rejected: 0,
    gcMs: 0, cpu: process.cpuUsage(), majorPageFault: process.resourceUsage().majorPageFault };
  const sampler = setInterval(() => {
    const queued = metric(metricsText(), 'redkern_kafka_producer_queue', 'node="p1"');
    queue.push(queued);
    intervalQueueMax = Math.max(intervalQueueMax, queued);
  }, 100);
  const intervalSampler = setInterval(() => {
    const at = performance.now();
    const cpu = process.cpuUsage();
    const majorPageFault = process.resourceUsage().majorPageFault;
    const rejected = loadStats.outputErrors.INPUT_QUEUE_FULL || 0;
    const interval = {
      elapsedMs: loadStats.started === null ? null : at - loadStats.started,
      durationMs: at - previousInterval.at,
      offered: loadStats.offered - previousInterval.offered,
      produced: loadStats.produced - previousInterval.produced,
      rejected: rejected - previousInterval.rejected,
      queueMax: intervalQueueMax,
      eventLoopMaxMs: intervalEventLoop.max / 1e6,
      gcMs: gc.totalMs - previousInterval.gcMs,
      cpuPercent: ((cpu.user - previousInterval.cpu.user) + (cpu.system - previousInterval.cpu.system)) / ((at - previousInterval.at) * 10),
      majorPageFaults: majorPageFault - previousInterval.majorPageFault
    };
    if (interval.rejected) {
      worstIntervals.push(interval);
      worstIntervals.sort((a, b) => b.rejected - a.rejected);
      worstIntervals.length = Math.min(worstIntervals.length, 5);
    }
    previousInterval = { at, offered: loadStats.offered, produced: loadStats.produced, rejected,
      gcMs: gc.totalMs, cpu, majorPageFault };
    intervalQueueMax = 0;
    intervalEventLoop.reset();
  }, 1000);
  const heapSampler = setInterval(() => {
    if (options.forceGc) global.gc?.();
    heap.push(process.memoryUsage().heapUsed);
  }, 2000);
  await new Promise((resolve) => setTimeout(resolve, options.durationMs + 300));
  // Let the last records reach the broker.
  const settleUntil = Date.now() + 20000;
  let previous = -1;
  for (;;) {
    const text = metricsText();
    const outputErrors = Object.values(loadStats.outputErrors).reduce((sum, value) => sum + value, 0);
    const done = loadStats.produced + outputErrors;
    if ((loadStats.finishedOffering !== null && done === loadStats.offered && done === previous && metric(text, 'redkern_kafka_producer_queue') === 0) || Date.now() > settleUntil) break;
    previous = done;
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  const elapsed = (Date.now() - started) / 1000;
  clearInterval(sampler);
  clearInterval(intervalSampler);
  clearInterval(heapSampler);
  eventLoop.disable();
  intervalEventLoop.disable();
  gcObserver.disconnect();
  const cpu = process.cpuUsage(cpuStarted);
  const measurementMs = performance.now() - measurementStarted;
  const text = metricsText();
  const errorCodes = {};
  for (const line of text.split('\n').filter((item) => item.startsWith('redkern_kafka_produce_errors_total{'))) {
    const code = /code="([^"]+)"/.exec(line)[1];
    errorCodes[code] = (errorCodes[code] || 0) + Number(line.split(' ').pop());
  }
  const produced = metric(text, 'redkern_kafka_messages_produced_total');
  const serializeErrors = metric(text, 'redkern_kafka_serialize_errors_total');
  const rejected = loadStats.outputErrors.INPUT_QUEUE_FULL || 0;
  const errorOutputCounts = { ...loadStats.outputErrors };
  const outputErrorCount = Object.values(errorOutputCounts).reduce((sum, value) => sum + value, 0);
  const inputErrors = outputErrorCount - rejected;
  const queueRejections = metric(text, 'redkern_kafka_producer_queue_rejections_total', 'node="p1"');
  const result = {
    offered: loadStats.offered,
    handled: produced + inputErrors + rejected,
    produced,
    observedProduced: loadStats.produced,
    windowProduced: loadStats.windowProduced,
    windowSerializeErrors: loadStats.windowSerializeErrors,
    throughputPerSecond: loadStats.windowProduced * 1000 / options.durationMs,
    offeringMs: loadStats.finishedOffering === null ? null : loadStats.finishedOffering - loadStats.started,
    generator: { maxTickIntervalMs: loadStats.maxTickIntervalMs, maxTickBurst: loadStats.maxTickBurst,
      offeredAfterWindow: loadStats.offeredAfterWindow },
    drainMs: loadStats.lastCompletion === null ? null : Math.max(0, loadStats.lastCompletion - loadStats.started - options.durationMs),
    latency: {
      meanMs: loadStats.produced ? loadStats.latencySumMs / loadStats.produced : null,
      maxMs: loadStats.produced ? loadStats.latencyMaxMs : null,
      buckets: latencyBounds.map((upperMs, index) => ({ upperMs: Number.isFinite(upperMs) ? upperMs : null, count: latencyCounts[index] }))
    },
    cpuPercent: (cpu.user + cpu.system) / (measurementMs * 10),
    eventLoop: { p99Ms: eventLoop.percentile(99) / 1e6, maxMs: eventLoop.max / 1e6 },
    gc,
    worstRejectionIntervals: worstIntervals,
    resourceUsage: process.resourceUsage(),
    serializeErrors,
    inputErrors,
    queueRejections,
    rejected,
    outputErrorCount,
    errorOutputCounts,
    errorCodes,
    queue,
    heap,
    elapsed
  };
  await RED.stop();
  fs.rmSync(userDir, { recursive: true, force: true });
  process.send(result, () => process.exit(0));
}

main().catch((error) => process.send({ error: String(error?.stack || error) }, () => process.exit(1)));
