'use strict';

/**
 * Resolves a read window into explicit per-partition [from, to) offset ranges (KFK-HST-1).
 * Window options: fromOffset/toOffset (per partition, absolute), fromTime/toTime (ms epoch or ISO),
 * last (N newest records per partition), partitions (subset). Without a lower bound the read starts
 * at the low watermark; without an upper bound it stops at the high watermark seen at the start.
 * Uses client.offsets() (Metadata and ListOffsets only); record reads happen separately.
 */
async function resolveRanges(client, topic, options = {}) {
  const fromTime = toTime(options.fromTime);
  const toTimeValue = toTime(options.toTime);
  const times = [fromTime, toTimeValue].filter((value) => value !== undefined);
  const { partitions, byTime } = await client.offsets(topic, { times });
  const wanted = Array.isArray(options.partitions) && options.partitions.length ? new Set(options.partitions.map(Number)) : null;
  const ranges = [];
  for (const mark of partitions) {
    if (wanted && !wanted.has(mark.partition)) continue;
    const low = BigInt(mark.low ?? 0);
    const high = BigInt(mark.high);
    let from = low;
    let to = high;
    if (isSet(options.fromOffset)) from = BigInt(options.fromOffset);
    if (isSet(options.toOffset)) to = BigInt(options.toOffset);
    if (fromTime !== undefined) from = offsetFor(byTime[fromTime], mark.partition, high);
    if (toTimeValue !== undefined) to = offsetFor(byTime[toTimeValue], mark.partition, high);
    if (Number.isInteger(options.last) && options.last > 0) from = to - BigInt(options.last);
    if (from < low) from = low;
    if (to > high) to = high;
    if (from < to) ranges.push({ partition: mark.partition, from: from.toString(), to: to.toString() });
  }
  return ranges;
}

function isSet(value) {
  return value !== undefined && value !== null && value !== '';
}

/** A negative timestamp offset means no match; the range ends at the captured high watermark. */
function offsetFor(list, partition, fallback) {
  const item = (list || []).find((entry) => entry.partition === partition);
  if (!item || item.offset === undefined || item.offset === null || Number(item.offset) < 0) return fallback;
  return BigInt(item.offset);
}

function toTime(value) {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value === 'number') return value;
  const parsed = Date.parse(value);
  if (Number.isNaN(parsed)) throw Object.assign(new Error(`Invalid time ${value}`), { code: 'CONFIG_INVALID' });
  return parsed;
}

module.exports = { resolveRanges };
