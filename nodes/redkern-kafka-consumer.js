'use strict';

const { randomUUID } = require('node:crypto');
const { getPalette, requireConfigNode } = require('../lib/palette.js');
const { createDeserializer } = require('../lib/serdes/index.js');
const { OffsetTracker } = require('../lib/offsets.js');
const { buildDlqMessage } = require('../lib/dlq.js');
const { CODES, RD, kafkaError, classifyKafkaError, rdCode, shortCode } = require('../lib/errors.js');
const { abbreviate, headersToObject } = require('../lib/format.js');
const { readControlEnv, parseCommand, createControlStore, stateLabel } = require('../lib/control.js');

const SCHEMA = Object.freeze({
  broker: { type: 'str', required: true },
  registry: { type: 'str', default: '' },
  subscription: { type: 'enum', values: ['topics', 'pattern'], default: 'topics' },
  topics: { type: 'str', default: '' },
  topicPattern: { type: 'str', default: '' },
  groupId: { type: 'str', required: true, min: 1, max: 200 },
  groupIdPrefix: { type: 'str', default: '' },
  fromBeginning: { type: 'bool', default: false },
  ackMode: { type: 'enum', values: ['manual', 'auto'], default: 'manual' },
  maxInFlight: { type: 'int', min: 1, max: 1000000, default: 1000 },
  commitIntervalMs: { type: 'int', min: 100, max: 60000, default: 1000 },
  ackTimeoutMs: { type: 'int', min: 1000, max: 86400000, default: 300000 },
  onAckTimeout: { type: 'enum', values: ['block', 'dlq'], default: 'block' },
  dlqTopic: { type: 'str', default: '' },
  deserializeErrors: { type: 'enum', values: ['output', 'dlq'], default: 'output' },
  valueFormat: { type: 'enum', values: ['buffer', 'string', 'json', 'auto', 'registry'], default: 'json' },
  keyFormat: { type: 'enum', values: ['string', 'buffer'], default: 'string' },
  protoKeepCase: { type: 'bool', default: true },
  registryRetryMs: { type: 'int', min: 0, max: 240000, default: 30000 },
  legacyMsgFields: { type: 'bool', default: false }
});
const RESUME_RATIO = 0.8;
const CLOSE_STEP_MS = 4000;
const MAX_TIMEOUTS_PER_TICK = 1000;
// Partitions are processed by parallel workers (order is kept within a partition), so a partition
// held back by an ACK timeout does not stop the others.
const WORKERS = 32;
const COMMITTED_LOOKUP_MS = 10000;
const DRAIN_POLL_MS = 50;
// librdkafka logical offset: the end of the partition (KFK-CTL-7).
const OFFSET_END = -1;

module.exports = function (RED) {
  const palette = getPalette(RED);
  const { metrics, kit } = palette;
  // KFK-CTL-2: consumer state by node id in the module closure. Node-RED loads a node module once
  // per process, so the state survives redeploys and is lost on restart.
  const controls = createControlStore();
  const controlEnv = readControlEnv();
  let envWarned = false;

  function KafkaConsumerNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;
    const k = palette.rk.bind(node);
    const parsed = k.configure(config, SCHEMA);
    if (!parsed.ok) {
      k.onInput(async () => {}, { concurrency: 1, maxQueue: 0 });
      return;
    }
    const s = parsed.value;
    if (typeof k.trace?.extract !== 'function') {
      k.log.warn('TRACE_UNAVAILABLE: installed kit does not support trace header extraction', { key: 'TRACE_UNAVAILABLE' });
    }
    const groupId = `${s.groupIdPrefix}${s.groupId}`;
    const manual = s.ackMode === 'manual';
    const tracker = new OffsetTracker();
    const blocked = new Set();
    const lag = new Map();
    const waiters = new Set();
    const pausedPartitions = new Map();
    let consumer;
    let consumerFailure;
    let broker;
    let subscription;
    let dlqProducer;
    let deserialize;
    let pausedForInFlight = false;
    let delivered = 0;
    let commitTimer;
    let committing = Promise.resolve();
    let closing = false;
    let stopping = false;
    let started = false;
    let skipBacklog = false;
    let autopauseTimer;
    let transitions = Promise.resolve();

    if (!envWarned) {
      envWarned = true;
      for (const warning of controlEnv.warnings) k.log.warn(warning, { key: 'KAFKA_CONTROL_ENV_INVALID' });
    }
    const { entry: control, created } = controls.ensure(node.id, controlEnv);
    if (created) audit(undefined, control.enabled, 'env');

    const controller = {
      id: node.id,
      groupId,
      ackMode: s.ackMode,
      inFlight: () => tracker.total,
      pausedFor: (reason) => (reason === 'max_in_flight' ? pausedForInFlight : blocked.size > 0),
      lagSamples: () => [...lag.values()],
      ack,
      record(meta) {
        const entry = tracker.get(meta.topic, meta.partition)?.get(meta.offset);
        return entry && entry.deliveryId === meta.deliveryId ? entry.record : undefined;
      },
      async deadLetter(meta, reason, errorText) {
        if (!manual || !s.dlqTopic) throw kafkaError(CODES.DLQ_SOURCE_UNAVAILABLE, 'The consumer needs manual ack and a dlqTopic for the DLQ node');
        const record = controller.record(meta);
        if (!record) throw kafkaError(CODES.DLQ_SOURCE_UNAVAILABLE, 'The original record is no longer in flight (auto ack, revoked or already acknowledged)');
        await writeDlq(meta, record, reason, errorText);
        return ack(meta);
      }
    };
    // KFK-CTL-3, KFK-CTL-9: the editor button route and the enabled gauge find the node here.
    const controlEntry = {
      id: node.id,
      enabled: () => control.enabled,
      state: () => stateLabel(control),
      set: (command, source) => setEnabled(command === 'start', source)
    };
    palette.state.consumerControls.set(node.id, controlEntry);
    k.onClose(() => {
      if (palette.state.consumerControls.get(node.id) === controlEntry) palette.state.consumerControls.delete(node.id);
    });

    k.onStart(async (attempt) => {
      closing = false;
      broker = requireConfigNode(RED, s.broker, 'redkern-kafka-broker', CODES.BROKER_MISSING);
      broker.assertValid();
      subscription = parseSubscription(s);
      const registry = s.valueFormat === 'registry'
        ? requireConfigNode(RED, s.registry, 'redkern-kafka-registry', CODES.REGISTRY_MISSING)
        : undefined;
      deserialize = createDeserializer({ format: s.valueFormat, schemas: registry?.schemas(), keepCase: s.protoKeepCase });
      if ((s.onAckTimeout === 'dlq' || s.deserializeErrors === 'dlq') && !s.dlqTopic) {
        throw kafkaError('CONFIG_INVALID', 'dlqTopic is required when ACK timeouts or deserialization errors go to a DLQ');
      }
      if (s.onAckTimeout === 'dlq' || s.deserializeErrors === 'dlq') {
        dlqProducer = await broker.acquireProducer();
        attempt.onClose(() => dlqProducer?.release());
      }
      attempt.onClose(async () => {
        closing = true;
        clearTimeout(autopauseTimer);
        autopauseTimer = undefined;
        openGates();
        palette.state.consumers.delete(node.id);
        const current = takeConsumer();
        if (current) await shutdown(current);
      }, { force: () => { consumer?.disconnect().catch(() => {}); } });
      palette.state.consumers.set(node.id, controller);
      // KFK-CTL-6: an autopause deadline that passed during a redeploy stops the consumer before it starts.
      if (control.enabled && control.autopauseAt !== undefined && Date.now() >= control.autopauseAt) {
        changeState(false, 'autopause');
      }
      if (control.enabled) await connectConsumer();
      started = true;
      scheduleAutopause();
    }, { classify: classifyKafkaError }).then(() => { if (started) refreshStatus(); });

    // KFK-CTL-3: msg.payload "start" | "stop". done() follows the finished transition.
    k.onInput(async (msg) => {
      const command = parseCommand(msg.payload);
      if (!command) throw kafkaError(CODES.CONTROL_INVALID, 'msg.payload must be "start" or "stop"');
      await setEnabled(command === 'start', 'msg');
    }, { concurrency: 1, maxQueue: 10, startQueueTimeoutMs: 30000 });

    /** Records the new state, writes the audit line and metric, and runs the transition in order. */
    function setEnabled(enabled, source) {
      if (closing) return Promise.resolve(stateLabel(control));
      if (control.enabled !== enabled) {
        changeState(enabled, source);
        if (enabled) control.skipBacklogPending = controlEnv.skipBacklog;
        scheduleAutopause();
        refreshStatus();
        if (started) enqueue(enabled ? startConsumer : stopConsumer);
      }
      return enqueue(async () => stateLabel(control));
    }

    function changeState(enabled, source) {
      const before = control.enabled;
      control.enabled = enabled;
      control.source = source;
      control.autopauseAt = enabled && controlEnv.autopauseMs ? Date.now() + controlEnv.autopauseMs : undefined;
      if (!enabled) control.skipBacklogPending = false;
      audit(before, enabled, source);
    }

    function audit(before, enabled, source) {
      metrics.consumerStateChanges.inc({ node: node.id, source });
      const from = before === undefined ? 'process start' : before ? 'running' : 'paused';
      k.log.info(`Consumer state ${from} -> ${enabled ? 'running' : 'paused'} (source=${source}, group=${groupId})`, { key: 'KAFKA_CONSUMER_STATE' });
    }

    function enqueue(fn) {
      const next = transitions.then(fn);
      transitions = next.catch(() => {});
      return next;
    }

    /** KFK-CTL-6: one timer per node instance; the deadline itself lives in the state store. */
    function scheduleAutopause() {
      clearTimeout(autopauseTimer);
      autopauseTimer = undefined;
      if (closing || !control.enabled || control.autopauseAt === undefined) return;
      autopauseTimer = setTimeout(() => {
        autopauseTimer = undefined;
        setEnabled(false, 'autopause').catch(() => {});
      }, Math.max(0, control.autopauseAt - Date.now()));
      autopauseTimer.unref?.();
    }

    /** KFK-CTL-4: start = connect and subscribe. */
    async function startConsumer() {
      if (closing || consumer || !control.enabled) return;
      try {
        await connectConsumer();
      } catch (error) {
        const current = takeConsumer();
        if (current) await current.disconnect().catch(() => {});
        k.log.error(`Consumer start failed: ${shortCode(error)}`, { key: 'KAFKA_CONSUMER_START_FAILED' });
        k.status('error', `start ${shortCode(error)}`);
        throw error;
      }
      refreshStatus();
    }

    /**
     * KFK-CTL-4: stop behaves like close. Fetching stops (no client pause, KFK-ACK-4), in-flight
     * records get ackTimeoutMs for their ACK, then the onAckTimeout policy applies, processed
     * offsets are committed and the consumer leaves the group through disconnect.
     */
    async function stopConsumer() {
      if (!consumer || control.enabled) return;
      stopping = true;
      openGates();
      refreshStatus();
      try {
        if (manual) {
          const deadline = Date.now() + s.ackTimeoutMs;
          while (!closing && tracker.total > 0 && Date.now() < deadline) {
            try { await kit.sleep(DRAIN_POLL_MS, k.signal); } catch { break; }
            refreshStatus();
          }
          if (!closing && tracker.total > 0) {
            await committing.catch(() => {});
            await handleAckTimeouts();
          }
        }
        const current = takeConsumer();
        if (current) await shutdown(current);
      } finally {
        stopping = false;
        refreshStatus();
      }
    }

    function takeConsumer() {
      const current = consumer;
      consumer = undefined;
      consumerFailure = undefined;
      for (const [key, entry] of pausedPartitions) {
        if (entry.current === current) pausedPartitions.delete(key);
      }
      clearInterval(commitTimer);
      commitTimer = undefined;
      return current;
    }

    async function connectConsumer() {
      const settings = broker.settings;
      skipBacklog = control.skipBacklogPending;
      control.skipBacklogPending = false;
      const created = broker.client().consumer({
        ...broker.consumerTuning(),
        'group.id': groupId,
        'enable.auto.commit': !manual,
        'auto.commit.interval.ms': s.commitIntervalMs,
        'auto.offset.reset': s.fromBeginning ? 'earliest' : 'latest',
        'session.timeout.ms': settings.sessionTimeoutMs,
        'statistics.interval.ms': settings.statisticsIntervalMs,
        stats_cb: onStats,
        error_cb: (error, state = {}) => {
          if (created !== consumer) return;
          const code = shortCode(error);
          consumerFailure = { code, restarting: Boolean(state.restart) };
          if (state.restart) {
            k.log.warn(`KafkaJS consumer restarting after ${code}`, { key: 'KAFKA_CONSUMER_RESTARTING' });
          } else {
            k.log.error(`KafkaJS consumer stopped after ${code}`, { key: 'KAFKA_CONSUMER_CRASH' });
          }
          refreshStatus();
        },
        rebalance_cb: (error, assignment) => onRebalance(created, error, assignment)
      });
      consumer = created;
      delivered = 0;
      await created.connect();
      await created.subscribe({ topics: subscription });
      await created.run({ partitionsConsumedConcurrently: WORKERS, eachMessage: (payload) => onMessage(created, payload) });
      if (manual && !commitTimer) {
        commitTimer = setInterval(() => { committing = committing.then(tick, () => tick()); }, s.commitIntervalMs);
        commitTimer.unref?.();
      }
    }

    function accepting(current) {
      // In manual mode a record fetched during stop is not delivered: it is not tracked, so it is
      // never committed and is read again after start. Auto mode keeps delivering until disconnect,
      // because its offsets are committed by the client once the record is handed over.
      return !closing && current === consumer && !(stopping && manual);
    }

    async function onMessage(current, { topic, partition, message, pause }) {
      if (!accepting(current)) return true;
      const offset = String(message.offset);
      let partitionTracker;
      if (manual) {
        partitionTracker = tracker.get(topic, partition) || tracker.assign(topic, partition);
        if (partitionTracker.nextOffset === null && !partitionTracker.positionChecked) {
          partitionTracker.positionChecked = true;
          partitionTracker.expect(await committedOffset(current, topic, partition));
        }
        if (!accepting(current) || tracker.get(topic, partition) !== partitionTracker) return false;
        if (partitionTracker.isRedelivery(offset)) {
          metrics.ackIgnored.inc({ group: groupId, reason: 'redelivered' });
          return true;
        }
        const key = OffsetTracker.key(topic, partition);
        if (!gateOpen(key) && typeof pause === 'function') {
          pausePartition(current, key, pause);
          return false;
        }
        await waitGate(key);
        if (!accepting(current) || tracker.get(topic, partition) !== partitionTracker) return false;
      }
      delivered += 1;
      const topicLabel = metrics.topicLabel(topic);
      metrics.consumed.inc({ group: groupId, topic: topicLabel });
      const timestamp = Number(message.timestamp);
      if (Number.isFinite(timestamp) && timestamp > 0) metrics.messageAge.observe({ group: groupId, topic: topicLabel }, Math.max(0, (Date.now() - timestamp) / 1000));
      const meta = {
        topic,
        partition,
        offset,
        timestamp: message.timestamp === undefined ? undefined : String(message.timestamp),
        headers: headersToObject(message.headers),
        groupId,
        consumer: node.id
      };
      const raw = { key: message.key ?? null, value: message.value ?? null, headers: message.headers || {} };
      if (manual) {
        meta.deliveryId = randomUUID();
        tracker.deliver(topic, partition, offset, raw, meta.deliveryId);
      }
      const msg = { _msgid: RED.util.generateId(), key: decodeKey(raw.key), redkern: { kafka: meta } };
      if (typeof k.trace?.extract === 'function') k.trace.extract(msg, meta.headers);
      if (s.legacyMsgFields) applyLegacyFields(msg, meta, raw);
      try {
        msg.payload = await decodeWithRetry(raw.value);
      } catch (error) {
        if (manual && tracker.get(topic, partition) !== partitionTracker) return false;
        await onDeserializeError(msg, meta, raw, error);
        refreshStatus();
        return true;
      }
      if (manual && tracker.get(topic, partition) !== partitionTracker) return false;
      node.send([msg, null]);
      refreshStatus();
      return true;
    }

    /** The committed position of a partition, the first offset this member expects after assignment. */
    async function committedOffset(current, topic, partition) {
      try {
        const [entry] = await current.committed([{ topic, partition }], COMMITTED_LOOKUP_MS);
        const value = entry?.offset;
        return value === undefined || value === null || Number(value) < 0 ? undefined : String(value);
      } catch {
        return undefined;
      }
    }

    /**
     * The KafkaJS adapter pauses the affected partition and returns without resolving its held
     * offset. Fake clients without a pause hook use this wait path. KFK-CTL-5: opening a gate never
     * starts a consumer stopped through KFK-CTL.
     */
    function gateOpen(key) {
      if (stopping || closing) return true;
      if (blocked.has(key)) return false;
      if (pausedForInFlight) return tracker.total <= Math.floor(s.maxInFlight * RESUME_RATIO);
      return tracker.total < s.maxInFlight;
    }

    async function waitGate(key) {
      while (!gateOpen(key)) {
        if (!pausedForInFlight && tracker.total >= s.maxInFlight) {
          pausedForInFlight = true;
          refreshStatus();
        }
        await new Promise((resolve) => waiters.add(resolve));
      }
      if (pausedForInFlight && tracker.total <= Math.floor(s.maxInFlight * RESUME_RATIO)) {
        pausedForInFlight = false;
        refreshStatus();
      }
    }

    function openGates() {
      const list = [...waiters];
      waiters.clear();
      for (const resolve of list) resolve();
      for (const [key, entry] of pausedPartitions) {
        if (entry.current !== consumer) {
          pausedPartitions.delete(key);
          continue;
        }
        if (gateOpen(key)) {
          pausedPartitions.delete(key);
          entry.resume();
        }
      }
    }

    function pausePartition(current, key, pause) {
      if (pausedPartitions.has(key)) return;
      if (!pausedForInFlight && tracker.total >= s.maxInFlight) {
        pausedForInFlight = true;
        refreshStatus();
      }
      pausedPartitions.set(key, { current, resume: pause() });
    }

    async function decodeWithRetry(value) {
      const deadline = Date.now() + s.registryRetryMs;
      let delay = 250;
      for (;;) {
        try {
          return await deserialize(value);
        } catch (error) {
          if (error.code !== CODES.REGISTRY_UNAVAILABLE || Date.now() + delay > deadline || closing) throw error;
          k.status('warn', 'registry retry');
          await kit.sleep(delay, k.signal);
          delay = Math.min(delay * 2, 5000);
        }
      }
    }

    async function onDeserializeError(msg, meta, raw, error) {
      metrics.deserializeErrors.inc({ topic: metrics.topicLabel(meta.topic) });
      const code = typeof error.code === 'string' ? error.code : CODES.DESERIALIZE_ERROR;
      k.log.warn(`Record ${meta.topic}:${meta.partition}:${meta.offset} could not be deserialized: ${code}`, { key: `KAFKA_DESERIALIZE_${code}` });
      if (s.deserializeErrors === 'dlq') {
        try {
          await writeDlq(meta, raw, 'deserialize', error.message);
        } catch (dlqError) {
          // The record stays in flight: the ACK timeout policy or a redeploy handles it.
          k.log.error(`DLQ write for ${meta.topic}:${meta.partition}:${meta.offset} failed: ${shortCode(dlqError)}`, { key: 'KAFKA_DLQ_WRITE_FAILED' });
          return;
        }
      } else {
        msg.payload = raw.value;
        msg.error = { message: error.message, code, source: { id: node.id, type: node.type, name: node.name, count: 1 } };
        node.send([null, msg]);
      }
      // KFK-CON-5: in manual mode the failed record is marked processed so the partition keeps committing.
      if (manual) ack(meta);
    }

    function decodeKey(key) {
      if (key === null || key === undefined) return null;
      return s.keyFormat === 'buffer' ? key : key.toString('utf8');
    }

    function applyLegacyFields(msg, meta, raw) {
      msg.topic = meta.topic;
      msg.offset = meta.offset;
      msg.partition = meta.partition;
      // The old palette copied message.highWaterOffset, which KafkaJS never sets: always undefined.
      msg.highWaterOffset = undefined;
      msg.key = raw.key === null ? null : raw.key.toString('utf8');
      msg.timestamp = meta.timestamp;
    }

    /** @returns {'acked' | 'duplicate' | 'unknown' | 'revoked' | 'auto'} */
    function ack(meta) {
      if (!manual) return 'auto';
      const result = tracker.ack(meta.topic, meta.partition, meta.offset, undefined, meta.deliveryId);
      if (result === 'revoked' || result === 'duplicate' || result === 'unknown') {
        metrics.ackIgnored.inc({ group: groupId, reason: result });
        return result;
      }
      const key = OffsetTracker.key(meta.topic, meta.partition);
      if (blocked.has(key)) {
        const front = tracker.get(meta.topic, meta.partition)?.oldestPending();
        if (!front || Date.now() - front.deliveredAt < s.ackTimeoutMs) blocked.delete(key);
      }
      if (pausedForInFlight && tracker.total <= Math.floor(s.maxInFlight * RESUME_RATIO)) pausedForInFlight = false;
      if (waiters.size || pausedPartitions.size) openGates();
      refreshStatus();
      return result;
    }

    async function onRebalance(current, error, assignment) {
      if (current !== consumer) return undefined;
      const code = rdCode(error);
      let replacement;
      if (code === RD.ASSIGN_PARTITIONS) {
        consumerFailure = undefined;
        metrics.rebalances.inc({ group: groupId, type: 'assign' });
        if (manual) for (const item of assignment) tracker.assign(item.topic, item.partition);
        // KFK-CTL-7: the first assignment after a start from pause begins at the end of each
        // partition, before the first fetch. Later assignments of this run keep the committed position.
        if (skipBacklog) {
          skipBacklog = false;
          replacement = assignment.map((item) => ({ topic: item.topic, partition: item.partition, offset: OFFSET_END }));
          k.log.info(`Backlog skipped on start for ${assignment.length} partition(s) (group=${groupId})`, { key: 'KAFKA_CONSUMER_BACKLOG_SKIPPED' });
        }
      } else if (code === RD.REVOKE_PARTITIONS) {
        metrics.rebalances.inc({ group: groupId, type: 'revoke' });
        if (manual) {
          for (const item of assignment) {
            const key = OffsetTracker.key(item.topic, item.partition);
            tracker.revoke(item.topic, item.partition);
            blocked.delete(key);
            lag.delete(key);
            pausedPartitions.delete(key);
          }
          openGates();
        }
      }
      refreshStatus();
      return replacement;
    }

    function onStats(json) {
      let stats;
      try { stats = JSON.parse(typeof json === 'string' ? json : json?.message ?? '{}'); } catch { return; }
      lag.clear();
      for (const [topic, topicStats] of Object.entries(stats.topics || {})) {
        for (const [partition, partitionStats] of Object.entries(topicStats.partitions || {})) {
          if (partition === '-1') continue;
          if (Number.isFinite(partitionStats.consumer_lag) && partitionStats.consumer_lag >= 0) {
            lag.set(`${topic}\u0000${partition}`, { labels: { group: groupId, topic: metrics.topicLabel(topic), partition }, value: partitionStats.consumer_lag });
          }
        }
      }
    }

    async function commit(filter, current = consumer) {
      const list = tracker.committable(filter);
      if (!list.length || !current) return;
      await commitList(list, current);
    }

    async function commitList(list, current) {
      if (!list.length || !current) return;
      const commitStarted = process.hrtime.bigint();
      const markCommitted = tracker.commitSnapshot(list);
      try {
        await kit.withTimeout(current.commitOffsets(list), CLOSE_STEP_MS, { code: 'KAFKA_COMMIT_TIMEOUT' });
        markCommitted();
        metrics.commitDuration.observe({ group: groupId }, Number(process.hrtime.bigint() - commitStarted) / 1e9);
      } catch (error) {
        k.log.warn(`Offset commit failed: ${shortCode(error)}`, { key: 'KAFKA_COMMIT_FAILED' });
      }
    }

    async function tick() {
      if (closing) return;
      await handleAckTimeouts();
      await commit();
    }

    /** KFK-ACK-7: records older than ackTimeoutMs are handled by the onAckTimeout policy. */
    async function handleAckTimeouts() {
      let handled = 0;
      for (;;) {
        const expired = tracker.expired(s.ackTimeoutMs).filter(({ tracker: partitionTracker }) => !blocked.has(OffsetTracker.key(partitionTracker.topic, partitionTracker.partition)));
        if (!expired.length || handled >= MAX_TIMEOUTS_PER_TICK) return;
        for (const { tracker: partitionTracker, entry } of expired) {
          handled += 1;
          metrics.ackTimeouts.inc({ group: groupId });
          const meta = { topic: partitionTracker.topic, partition: partitionTracker.partition, offset: entry.offset.toString(), deliveryId: entry.deliveryId };
          if (s.onAckTimeout === 'dlq') {
            try {
              await writeDlq(meta, entry.record, 'ack-timeout', `No ACK within ${s.ackTimeoutMs} ms`);
              ack(meta);
              continue;
            } catch (error) {
              k.log.error(`DLQ write after ACK timeout failed: ${shortCode(error)}`, { key: 'KAFKA_DLQ_WRITE_FAILED' });
            }
          }
          blocked.add(OffsetTracker.key(meta.topic, meta.partition));
          k.log.error(`No ACK for ${meta.topic}:${meta.partition}:${meta.offset} within ${s.ackTimeoutMs} ms; partition held`, { key: 'KAFKA_ACK_TIMEOUT' });
        }
        refreshStatus();
        if (s.onAckTimeout !== 'dlq') return;
      }
    }

    async function writeDlq(meta, raw, reason, errorText) {
      if (!dlqProducer) dlqProducer = await broker.acquireProducer();
      const message = buildDlqMessage(raw || {}, {
        topic: meta.topic, partition: meta.partition, offset: meta.offset, group: groupId, reason, error: errorText,
        secrets: broker.secretValues()
      });
      await dlqProducer.send({ topic: s.dlqTopic, messages: [message] });
      metrics.dlqWritten.inc({ topic: metrics.topicLabel(s.dlqTopic), reason });
    }

    /** KFK-CTL-8 and KFK-OPS-2: status from events only; the autopause time is a clock time, not a countdown. */
    function refreshStatus() {
      if (!control.enabled && !stopping) k.status('idle', stateLabel(control));
      else if (stopping) k.status('warn', `stopping ${abbreviate(tracker.total)}`);
      else if (!consumer) k.status('starting', 'starting');
      else if (consumerFailure) {
        k.status(consumerFailure.restarting ? 'warn' : 'error',
          `${consumerFailure.restarting ? 'restarting' : 'consumer'} ${consumerFailure.code}`);
      } else if (blocked.size) k.status('error', `ack timeout ${blocked.size}p`);
      else if (pausedForInFlight) k.status('paused', `paused ${abbreviate(tracker.total)} pending`);
      else if (control.autopauseAt !== undefined) k.status('ok', `${abbreviate(delivered)}, pause ${clock(control.autopauseAt)}`);
      else k.status('ok', `consuming ${abbreviate(delivered)}`);
    }

    /** KFK-ACK-6: commit everything processed, then disconnect with a timeout. */
    async function shutdown(current) {
      if (manual) {
        await committing.catch(() => {});
        await commit(undefined, current);
      }
      try {
        await kit.withTimeout(current.disconnect(), CLOSE_STEP_MS, { code: 'KAFKA_DISCONNECT_TIMEOUT' });
      } catch (error) {
        if (error?.code === 'KAFKA_DISCONNECT_TIMEOUT') throw error;
        k.log.debug(`disconnect: ${shortCode(error)}`);
      } finally {
        tracker.clear();
        blocked.clear();
        lag.clear();
        pausedForInFlight = false;
        openGates();
      }
    }
  }

  function clock(ms) {
    const date = new Date(ms);
    return `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`;
  }

  function parseSubscription(s) {
    if (s.subscription === 'pattern') {
      if (!s.topicPattern) throw kafkaError('CONFIG_INVALID', 'topicPattern is required');
      try {
        return [new RegExp(s.topicPattern.startsWith('^') ? s.topicPattern : `^${s.topicPattern}`)];
      } catch {
        throw kafkaError('CONFIG_INVALID', 'topicPattern is not a valid regular expression');
      }
    }
    const topics = s.topics.split(',').map((item) => item.trim()).filter(Boolean);
    if (!topics.length) throw kafkaError(CODES.TOPIC_MISSING, 'At least one topic is required');
    return topics;
  }

  /**
   * KFK-CTL-3: the editor button. Registered like the core inject button (RED.httpAdmin and
   * RED.auth.needsPermission), not through kit's route registry, which fails closed without
   * adminAuth and so would disable the button on the personal dev instances it exists for.
   */
  function registerControlRoute() {
    if (!RED.httpAdmin || typeof RED.auth?.needsPermission !== 'function') return;
    RED.httpAdmin.post(`${palette.names.routeBase}/consumers/:id/control`, RED.auth.needsPermission(palette.names.permWrite), (request, response) => {
      const target = palette.state.consumerControls.get(String(request.params.id));
      if (!target) {
        response.status(404).json({ error: 'Unknown consumer', code: 'NOT_FOUND' });
        return;
      }
      const action = request.body?.action;
      const command = action === 'toggle' ? (target.enabled() ? 'stop' : 'start') : parseCommand(action);
      if (!command) {
        response.status(400).json({ error: 'action must be start, stop or toggle', code: CODES.CONTROL_INVALID });
        return;
      }
      target.set(command, 'button').catch(() => {});
      // The state is recorded at once; the transition itself (a stop drains in-flight records) runs on.
      response.json({ id: target.id, state: target.state() });
    });
  }

  registerControlRoute();
  RED.nodes.registerType('redkern-kafka-consumer', KafkaConsumerNode);
};
