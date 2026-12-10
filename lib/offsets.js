'use strict';

/**
 * In-flight offset bookkeeping for manual ack (KFK-ACK-2, KFK-ACK-3, KFK-ACK-5).
 *
 * Records of one partition are delivered in offset order. The committable offset is the first
 * record that is still unacknowledged, or last delivered + 1 when nothing is in flight; Kafka
 * expects "next offset to read", hence +1. Offsets are kept as BigInt because Kafka offsets are
 * int64 and the client hands them over as strings.
 */
class PartitionTracker {
  constructor(topic, partition, epoch) {
    this.topic = topic;
    this.partition = partition;
    this.epoch = epoch;
    this.queue = [];
    this.head = 0;
    this.byOffset = new Map();
    this.nextOffset = null;
    this.startOffset = null;
    this.committedOffset = null;
    this.pending = 0;
  }

  /** Sets the expected first offset (the committed position) before anything was delivered. */
  expect(offset) {
    if (this.nextOffset !== null || offset === undefined || offset === null) return;
    const value = BigInt(offset);
    if (value < 0n) return;
    this.nextOffset = value;
    this.startOffset = value;
  }

  /**
   * An offset below the next expected one was already delivered (the client re-read it after a seek).
   * Offsets above it are normal: compaction and transaction markers leave gaps in the log.
   */
  isRedelivery(offset) {
    return this.nextOffset !== null && BigInt(offset) < this.nextOffset;
  }

  deliver(offset, record, deliveryId) {
    const value = BigInt(offset);
    const entry = { offset: value, acked: false, deliveredAt: Date.now(), record, deliveryId };
    this.queue.push(entry);
    this.byOffset.set(value, entry);
    this.pending += 1;
    if (this.startOffset === null) this.startOffset = value;
    this.nextOffset = value + 1n;
    return entry;
  }

  /** @returns {'acked' | 'duplicate' | 'unknown'} */
  ack(offset) {
    const value = BigInt(offset);
    const entry = this.byOffset.get(value);
    if (!entry) return 'unknown';
    if (entry.acked) return 'duplicate';
    entry.acked = true;
    entry.record = undefined;
    this.byOffset.delete(value);
    this.pending -= 1;
    this.compact();
    return 'acked';
  }

  compact() {
    while (this.head < this.queue.length && this.queue[this.head].acked) this.head += 1;
    if (this.head > 1024 && this.head * 2 > this.queue.length) {
      this.queue = this.queue.slice(this.head);
      this.head = 0;
    }
  }

  oldestPending() {
    return this.head < this.queue.length ? this.queue[this.head] : undefined;
  }

  get(offset) {
    return this.byOffset.get(BigInt(offset));
  }

  /** Offset to commit now, or null when nothing new is committable. */
  committable() {
    if (this.nextOffset === null) return null;
    const front = this.oldestPending();
    const candidate = front ? front.offset : this.nextOffset;
    if (this.committedOffset !== null && candidate <= this.committedOffset) return null;
    // Committing the first delivered offset itself would only restate the start position.
    if (this.committedOffset === null && candidate === this.startOffset) return null;
    return candidate;
  }

  markCommitted(offset) {
    const value = BigInt(offset);
    if (this.committedOffset === null || value > this.committedOffset) this.committedOffset = value;
  }
}

class OffsetTracker {
  constructor() {
    this.partitions = new Map();
    this.epoch = 0;
    this.total = 0;
  }

  static key(topic, partition) {
    return `${topic}\u0000${partition}`;
  }

  assign(topic, partition) {
    const key = OffsetTracker.key(topic, partition);
    if (this.partitions.has(key)) return this.partitions.get(key);
    this.epoch += 1;
    const tracker = new PartitionTracker(topic, partition, this.epoch);
    this.partitions.set(key, tracker);
    return tracker;
  }

  /** Drops a revoked partition; its in-flight records no longer count and their ACKs are ignored. */
  revoke(topic, partition) {
    const key = OffsetTracker.key(topic, partition);
    const tracker = this.partitions.get(key);
    if (!tracker) return 0;
    this.partitions.delete(key);
    this.total -= tracker.pending;
    return tracker.pending;
  }

  get(topic, partition) {
    return this.partitions.get(OffsetTracker.key(topic, partition));
  }

  deliver(topic, partition, offset, record, deliveryId) {
    const tracker = this.get(topic, partition) || this.assign(topic, partition);
    tracker.deliver(offset, record, deliveryId);
    this.total += 1;
    return tracker.epoch;
  }

  /** @returns {'acked' | 'duplicate' | 'unknown' | 'revoked'} */
  ack(topic, partition, offset, epoch, deliveryId) {
    const tracker = this.get(topic, partition);
    if (!tracker || (epoch !== undefined && tracker.epoch !== epoch)) return 'revoked';
    const entry = tracker.get(offset);
    if (entry?.deliveryId !== undefined && entry.deliveryId !== deliveryId) return 'revoked';
    const result = tracker.ack(offset);
    if (result === 'acked') this.total -= 1;
    return result;
  }

  /** Commit list for the client: [{ topic, partition, offset }]. */
  committable(filter) {
    const list = [];
    for (const tracker of this.partitions.values()) {
      if (filter && !filter(tracker)) continue;
      const offset = tracker.committable();
      if (offset !== null) list.push({ topic: tracker.topic, partition: tracker.partition, offset: offset.toString() });
    }
    return list;
  }

  markCommitted(list) {
    for (const item of list) this.get(item.topic, item.partition)?.markCommitted(item.offset);
  }

  commitSnapshot(list) {
    const entries = list.map((item) => ({
      topic: item.topic,
      partition: item.partition,
      offset: item.offset,
      tracker: this.get(item.topic, item.partition)
    }));
    return () => {
      for (const item of entries) {
        if (item.tracker && this.get(item.topic, item.partition) === item.tracker) {
          item.tracker.markCommitted(item.offset);
        }
      }
    };
  }

  /** Partition trackers whose oldest pending record is older than ageMs. */
  expired(ageMs, now = Date.now()) {
    const list = [];
    for (const tracker of this.partitions.values()) {
      const front = tracker.oldestPending();
      if (front && now - front.deliveredAt >= ageMs) list.push({ tracker, entry: front });
    }
    return list;
  }

  clear() {
    this.partitions.clear();
    this.total = 0;
  }
}

module.exports = { OffsetTracker, PartitionTracker };
