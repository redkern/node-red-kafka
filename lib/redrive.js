'use strict';

const { sleep } = require('@redkern/node-red-kit');
const { readDlqMeta, buildRedriveMessage } = require('./dlq.js');
const { resolveRanges } = require('./ranges.js');

const DRY_RUN_SAMPLE = 20;

/**
 * Redrive of a dead-letter topic (KFK-DLQ-3..5). Reads a DLQ range with the history-reader
 * mechanism (temporary group, no commits), filters by reason, source topic and key, and publishes to the
 * source topic (or a given target) at ratePerSec. Records above maxRedrives are skipped and counted.
 * dryRun returns only the count and metadata of the first 20 matches, never payloads.
 */
async function redrive({ client, producer, metrics, log, signal }, options) {
  const {
    dlqTopic, filter = {}, target, ratePerSec = 100, maxRedrives = 3, dryRun = false, limit = 100000, actor = 'unknown'
  } = options;
  if (typeof dlqTopic !== 'string' || !dlqTopic) throw Object.assign(new Error('dlqTopic is required'), { code: 'CONFIG_INVALID' });
  if (!Number.isFinite(ratePerSec) || ratePerSec <= 0 || ratePerSec > 10000) throw Object.assign(new Error('ratePerSec must be between 1 and 10000'), { code: 'CONFIG_INVALID' });
  const ranges = await resolveRanges(client, dlqTopic, options);
  const { records, truncated } = await client.readRange({ topic: dlqTopic, ranges, limit, signal, groupId: 'redkern-kafka-redrive' });
  const summary = { dlqTopic, matched: 0, redriven: 0, skipped: 0, failed: 0, truncated, dryRun, sample: [] };
  const interval = 1000 / ratePerSec;
  let nextAt = Date.now();
  for (const record of records) {
    if (signal?.aborted) break;
    const meta = readDlqMeta(record);
    if (!matches(record, meta, filter)) continue;
    summary.matched += 1;
    const destination = target || meta.sourceTopic;
    if (dryRun) {
      if (summary.sample.length < DRY_RUN_SAMPLE) {
        summary.sample.push({ partition: record.partition, offset: record.offset, reason: meta.reason, sourceTopic: meta.sourceTopic, sourceOffset: meta.sourceOffset, failedAt: meta.failedAt, redrives: meta.redrives, target: destination || null });
      }
      continue;
    }
    if (meta.redrives >= maxRedrives || !destination) {
      summary.skipped += 1;
      metrics.redriven.inc({ topic: metrics.topicLabel(dlqTopic), result: 'skipped' });
      continue;
    }
    const wait = nextAt - Date.now();
    if (wait > 0) await sleep(wait, signal);
    nextAt = Math.max(nextAt + interval, Date.now());
    try {
      await producer.send({ topic: destination, messages: [buildRedriveMessage(record, meta)] });
      summary.redriven += 1;
      metrics.redriven.inc({ topic: metrics.topicLabel(dlqTopic), result: 'redriven' });
    } catch (error) {
      summary.failed += 1;
      metrics.redriven.inc({ topic: metrics.topicLabel(dlqTopic), result: 'failed' });
      log.warn(`Redrive of ${dlqTopic}:${record.partition}:${record.offset} failed: ${error.code || error.message}`, { key: 'KAFKA_REDRIVE_FAILED' });
    }
  }
  // KFK-DLQ-5: one audit line per run, without payloads.
  log.info(`Redrive audit: actor=${actor} at=${new Date().toISOString()} dlqTopic=${dlqTopic} ranges=${JSON.stringify(ranges)} filter=${JSON.stringify(filter)} target=${target || 'source-topic'} dryRun=${dryRun} matched=${summary.matched} redriven=${summary.redriven} skipped=${summary.skipped} failed=${summary.failed} truncated=${truncated}`, { key: `KAFKA_REDRIVE_AUDIT_${Date.now()}` });
  return summary;
}

function matches(record, meta, filter) {
  if (filter.reason && meta.reason !== filter.reason) return false;
  if (filter.sourceTopic && meta.sourceTopic !== filter.sourceTopic) return false;
  if (filter.key !== undefined && filter.key !== null && filter.key !== '') {
    const key = record.key === null || record.key === undefined ? null : Buffer.isBuffer(record.key) ? record.key.toString('utf8') : String(record.key);
    if (key !== String(filter.key)) return false;
  }
  return true;
}

module.exports = { redrive, DRY_RUN_SAMPLE };
