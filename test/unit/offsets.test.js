'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { OffsetTracker } = require('../../lib/offsets.js');

test('KFK-ACK-3: commits the next offset after the largest contiguous acknowledged record', () => {
  const t = new OffsetTracker();
  t.assign('a', 0);
  for (const offset of ['10', '11', '12', '13']) t.deliver('a', 0, offset, {});
  assert.deepEqual(t.committable(), [], 'nothing processed yet');
  t.ack('a', 0, '11');
  t.ack('a', 0, '12');
  assert.deepEqual(t.committable(), [], 'gap at 10 blocks the commit');
  t.ack('a', 0, '10');
  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '13' }]);
  t.markCommitted(t.committable());
  assert.deepEqual(t.committable(), [], 'nothing new to commit');
  t.ack('a', 0, '13');
  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '14' }]);
  assert.equal(t.total, 0);
});

test('KFK-ACK-5: ACKs for revoked partitions are ignored and in-flight drops', () => {
  const t = new OffsetTracker();
  t.deliver('a', 1, '5', {});
  t.deliver('a', 1, '6', {});
  assert.equal(t.total, 2);
  assert.equal(t.revoke('a', 1), 2);
  assert.equal(t.total, 0);
  assert.equal(t.ack('a', 1, '5'), 'revoked');
});

test('KFK-ACK-5: a late commit response cannot mark a reassigned partition as committed', () => {
  const t = new OffsetTracker();
  t.deliver('a', 0, '10', {});
  t.ack('a', 0, '10');
  const markOldCommit = t.commitSnapshot(t.committable());

  t.revoke('a', 0);
  t.deliver('a', 0, '10', {});
  t.ack('a', 0, '10');
  markOldCommit();

  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '11' }]);
  t.commitSnapshot(t.committable())();
  assert.deepEqual(t.committable(), []);
});

test('KFK-ACK-5: a commit started without an assignment cannot mark a later one', () => {
  const t = new OffsetTracker();
  const mark = t.commitSnapshot([{ topic: 'a', partition: 0, offset: '11' }]);
  t.deliver('a', 0, '10', {});
  t.ack('a', 0, '10');
  mark();
  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '11' }]);
});

test('duplicate and unknown ACKs are reported, not counted twice', () => {
  const t = new OffsetTracker();
  t.deliver('a', 0, '1', {});
  assert.equal(t.ack('a', 0, '1'), 'acked');
  assert.equal(t.ack('a', 0, '1'), 'unknown');
  assert.equal(t.total, 0);
});

test('int64 offsets beyond Number precision stay exact', () => {
  const t = new OffsetTracker();
  t.deliver('a', 0, '9223372036854775806', {});
  t.ack('a', 0, '9223372036854775806');
  assert.equal(t.committable()[0].offset, '9223372036854775807');
});

test('KFK-ACK-7: expired returns the oldest pending record per partition', () => {
  const t = new OffsetTracker();
  t.deliver('a', 0, '1', { value: 'x' });
  const entry = t.get('a', 0).oldestPending();
  entry.deliveredAt -= 10000;
  const expired = t.expired(5000);
  assert.equal(expired.length, 1);
  assert.equal(expired[0].entry.offset, 1n);
  assert.deepEqual(t.expired(20000), []);
});

test('long queues compact without losing order', () => {
  const t = new OffsetTracker();
  for (let i = 0; i < 5000; i += 1) t.deliver('a', 0, String(i), {});
  for (let i = 0; i < 4000; i += 1) t.ack('a', 0, String(i));
  assert.equal(t.committable()[0].offset, '4000');
  assert.equal(t.total, 1000);
});

test('KFK-ACK-3: the expected position comes from the commit; re-read offsets are recognised, log gaps are normal', () => {
  const t = new OffsetTracker();
  const p = t.assign('a', 0);
  p.expect('10');
  assert.equal(p.isRedelivery('10'), false);
  t.deliver('a', 0, '10', {});
  assert.deepEqual(t.committable(), [], 'the committed position itself is not committed again');
  t.ack('a', 0, '10');
  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '11' }]);
  assert.equal(p.isRedelivery('9'), true);
  assert.equal(p.isRedelivery('10'), true);
  assert.equal(p.isRedelivery('13'), false, 'compaction and transaction markers leave gaps');
  t.deliver('a', 0, '13', {});
  t.ack('a', 0, '13');
  assert.deepEqual(t.committable(), [{ topic: 'a', partition: 0, offset: '14' }]);
  p.expect('99');
  assert.equal(p.nextOffset, 14n, 'expect only applies before the first delivery');
});
