'use strict';

function startTopicDiscovery({ admin, consumer, subscribedTopics, pattern, fromBeginning = true,
  runOptions, beforeStop, afterRun, serialize, intervalMs = 30_000 }) {
  let error;
  let refresh = Promise.resolve();
  const timer = setInterval(() => {
    if (error) return;
    const refreshOnce = async () => {
      const newTopics = (await admin.listTopics())
        .filter((name) => pattern.test(name) && !subscribedTopics.has(name));
      if (!newTopics.length) return;
      await beforeStop?.();
      await consumer.stop();
      await consumer.subscribe({
        topics: [...new Set([...subscribedTopics, ...newTopics])],
        fromBeginning
      });
      await consumer.run(runOptions);
      await afterRun?.();
      for (const name of newTopics) subscribedTopics.add(name);
    };
    refresh = refresh.then(() => serialize ? serialize(refreshOnce) : refreshOnce())
      .catch((failure) => { error = failure; });
  }, intervalMs);
  return {
    subscribedTopics,
    error: () => error,
    async stop() {
      clearInterval(timer);
      await refresh;
    }
  };
}

module.exports = { startTopicDiscovery };
