'use strict';

async function readOffsets(admin, topic, { times = [] } = {}) {
  let failure;
  try {
    await admin.connect();
    let marks;
    try {
      marks = await admin.fetchTopicOffsets(topic);
    } catch (error) {
      if (hasErrorType(error, 'UNKNOWN_TOPIC_OR_PARTITION')) throw missingTopic(topic, error);
      throw error;
    }
    if (!marks.length) throw missingTopic(topic);
    const partitions = marks
      .map(({ partition, low, high }) => ({ partition, low, high }))
      .sort((a, b) => a.partition - b.partition);
    const byTime = {};
    for (const time of times) {
      const entries = await admin.fetchTopicOffsetsByTimestamp(topic, time);
      const offsets = new Map(entries.map(({ partition, offset }) => [partition, offset]));
      byTime[time] = partitions.map(({ partition, high }) => {
        const offset = offsets.get(partition);
        if (offset === undefined) throw new Error(`Missing timestamp offset for ${topic} partition ${partition}`);
        return { partition, offset: BigInt(offset) >= BigInt(high) ? high : offset };
      });
    }
    return { partitions, byTime };
  } catch (error) {
    failure = error;
    throw failure;
  } finally {
    try {
      await admin.disconnect();
    } catch (error) {
      if (failure) throw new AggregateError([failure, error], 'Offset lookup and disconnect failed');
      throw error;
    }
  }
}

function hasErrorType(error, type) {
  const seen = new Set();
  while (error && typeof error === 'object' && !seen.has(error)) {
    if (error.type === type) return true;
    seen.add(error);
    error = error.cause;
  }
  return false;
}

function missingTopic(topic, cause) {
  return Object.assign(new Error(`Topic ${topic} does not exist`, { cause }), { code: 'KAFKA_TOPIC_MISSING' });
}

module.exports = { readOffsets };
