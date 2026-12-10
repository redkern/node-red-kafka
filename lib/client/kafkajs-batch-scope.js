'use strict';

function createBatchScope({ batch, eachMessage, heartbeat, commitOffsetsIfNecessary, resolveOffset,
  onClose, heartbeatIntervalMs = 0 }) {
  if (!batch.messages.length) throw new Error('Cannot scope an empty batch');
  const startOffset = BigInt(batch.messages[0].offset);
  const endOffset = BigInt(batch.messages[batch.messages.length - 1].offset) + 1n;
  const requests = [];
  let wake;
  let closing = false;
  let closed = false;
  let started = false;
  let dispatchedOffset;
  let lastRequestedOffset;

  function signal() {
    const resolve = wake;
    wake = undefined;
    resolve?.();
  }

  function stop() {
    closing = true;
    signal();
  }

  function commit(offset) {
    if (closing || closed) return Promise.reject(new Error('Batch closed before commit'));
    if (!started) return Promise.reject(new Error('Batch scope has not started'));
    if (!offset || offset.topic !== batch.topic || offset.partition !== batch.partition ||
        typeof offset.offset !== 'string' || !/^\d+$/.test(offset.offset)) {
      return Promise.reject(new Error('Commit is outside the active batch'));
    }
    const position = BigInt(offset.offset);
    if (position < startOffset || position > endOffset || dispatchedOffset === undefined ||
        position > dispatchedOffset + 1n || (lastRequestedOffset !== undefined && position < lastRequestedOffset)) {
      return Promise.reject(new Error('Commit is outside the active batch'));
    }
    lastRequestedOffset = position;
    return new Promise((resolve, reject) => {
      requests.push({ offset: { topic: offset.topic, partition: offset.partition, offset: offset.offset }, resolve, reject });
      signal();
    });
  }

  async function run() {
    if (started) throw new Error('Batch scope already started');
    started = true;
    let deliveryError;
    let heartbeatError;
    let stopHeartbeat = false;
    let heartbeatTimer;
    let wakeHeartbeat;
    const errors = [];
    const heartbeats = (async () => {
      if (!heartbeatIntervalMs) return;
      while (!stopHeartbeat) {
        await new Promise((resolve) => {
          wakeHeartbeat = resolve;
          heartbeatTimer = setTimeout(resolve, heartbeatIntervalMs);
        });
        if (stopHeartbeat) return;
        try {
          await heartbeat();
        } catch (error) {
          heartbeatError = error;
          stop();
          return;
        }
      }
    })();
    const delivery = (async () => {
      try {
        for (const message of batch.messages) {
          if (closing) return;
          dispatchedOffset = BigInt(message.offset);
          await eachMessage({ topic: batch.topic, partition: batch.partition, message });
        }
      } catch (error) {
        deliveryError = error;
        stop();
      } finally {
        signal();
      }
    })();
    try {
      while (!closing) {
        if (deliveryError) throw deliveryError;
        if (heartbeatError) throw heartbeatError;
        if (!requests.length) {
          await new Promise((resolve) => { wake = resolve; });
          continue;
        }
        const request = requests.shift();
        try {
          await commitOffsetsIfNecessary({
            topics: [{ topic: request.offset.topic, partitions: [{ partition: request.offset.partition, offset: request.offset.offset }] }]
          });
          const resolved = batch.messages.filter((message) => BigInt(message.offset) < BigInt(request.offset.offset)).at(-1);
          if (resolved) resolveOffset(resolved.offset);
          request.resolve();
          if (BigInt(request.offset.offset) >= endOffset) {
            await delivery;
            return;
          }
        } catch (error) {
          request.reject(error);
          throw error;
        }
      }
    } catch (error) {
      errors.push(error);
    } finally {
      closing = true;
      closed = true;
      stopHeartbeat = true;
      clearTimeout(heartbeatTimer);
      wakeHeartbeat?.();
      for (const request of requests) request.reject(new Error('Batch closed before commit'));
      try {
        await onClose();
      } catch (error) {
        errors.push(error);
      }
      await Promise.all([heartbeats, delivery]);
    }
    for (const error of [deliveryError, heartbeatError]) {
      if (error && !errors.includes(error)) errors.push(error);
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Batch scope failed');
  }

  return { commit, run, stop };
}

module.exports = { createBatchScope };
