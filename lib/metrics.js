'use strict';

const CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';
const DEFAULT_BUCKETS = Object.freeze([0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]);
const AGE_BUCKETS = Object.freeze([0.1, 0.5, 1, 5, 15, 60, 300, 900, 3600, 21600, 86400]);

function escapeLabel(value) {
  return String(value).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function labelKey(labelNames, labels) {
  return labelNames.map((name) => String(labels?.[name] ?? '')).join('\u0000');
}

function renderLabels(labelNames, values, extra) {
  const parts = labelNames.map((name, index) => `${name}="${escapeLabel(values[index])}"`);
  if (extra) parts.push(extra);
  return parts.length ? `{${parts.join(',')}}` : '';
}

/**
 * Palette-local metrics registry (KFK-MET-1). Rendered as Prometheus text 0.0.4 and handed to
 * kit's metrics source protocol, so a redkern prometheus palette aggregates it; without one the
 * optional internal listener serves it on its own port.
 */
function createRegistry({ maxTopicLabels = 100 } = {}) {
  const metrics = [];
  const knownTopics = new Set();

  function topicLabel(topic) {
    if (knownTopics.has(topic)) return topic;
    if (knownTopics.size < maxTopicLabels) {
      knownTopics.add(topic);
      return topic;
    }
    return 'other';
  }

  function counter(name, help, labelNames = []) {
    const values = new Map();
    const metric = {
      name, help, type: 'counter',
      inc(labels = {}, amount = 1) {
        const key = labelKey(labelNames, labels);
        const entry = values.get(key);
        if (entry) entry.value += amount;
        else values.set(key, { labels: labelNames.map((label) => labels[label] ?? ''), value: amount });
      },
      get(labels = {}) { return values.get(labelKey(labelNames, labels))?.value || 0; },
      render() {
        return [...values.values()].map((entry) => `${name}${renderLabels(labelNames, entry.labels)} ${entry.value}`);
      }
    };
    metrics.push(metric);
    return metric;
  }

  /** Gauges are collected from live state so closed consumers never leave stale series behind. */
  function gauge(name, help, labelNames, collect) {
    const metric = {
      name, help, type: 'gauge',
      render() {
        const lines = [];
        for (const sample of collect()) {
          lines.push(`${name}${renderLabels(labelNames, labelNames.map((label) => sample.labels?.[label] ?? ''))} ${Number(sample.value) || 0}`);
        }
        return lines;
      }
    };
    metrics.push(metric);
    return metric;
  }

  function histogram(name, help, labelNames = [], buckets = DEFAULT_BUCKETS) {
    const values = new Map();
    const metric = {
      name, help, type: 'histogram',
      observe(labels = {}, value) {
        if (!Number.isFinite(value)) return;
        const key = labelKey(labelNames, labels);
        let entry = values.get(key);
        if (!entry) {
          entry = { labels: labelNames.map((label) => labels[label] ?? ''), counts: new Array(buckets.length).fill(0), sum: 0, count: 0 };
          values.set(key, entry);
        }
        for (let index = 0; index < buckets.length; index += 1) if (value <= buckets[index]) entry.counts[index] += 1;
        entry.sum += value;
        entry.count += 1;
      },
      count(labels = {}) { return values.get(labelKey(labelNames, labels))?.count || 0; },
      render() {
        const lines = [];
        for (const entry of values.values()) {
          buckets.forEach((bound, index) => {
            lines.push(`${name}_bucket${renderLabels(labelNames, entry.labels, `le="${bound}"`)} ${entry.counts[index]}`);
          });
          lines.push(`${name}_bucket${renderLabels(labelNames, entry.labels, 'le="+Inf"')} ${entry.count}`);
          lines.push(`${name}_sum${renderLabels(labelNames, entry.labels)} ${entry.sum}`);
          lines.push(`${name}_count${renderLabels(labelNames, entry.labels)} ${entry.count}`);
        }
        return lines;
      }
    };
    metrics.push(metric);
    return metric;
  }

  function render() {
    const lines = [];
    for (const metric of metrics) {
      lines.push(`# HELP ${metric.name} ${metric.help}`);
      lines.push(`# TYPE ${metric.name} ${metric.type}`);
      lines.push(...metric.render());
    }
    return `${lines.join('\n')}\n`;
  }

  return { counter, gauge, histogram, render, topicLabel };
}

/** Declares every metric of the palette in one place (KFK-MET-2..4, KFK-ACK-7, KFK-PRD-9, KFK-DLQ-5, KFK-CTL-9). */
function createPaletteMetrics({ maxTopicLabels, state }) {
  const registry = createRegistry({ maxTopicLabels });
  const t = registry.topicLabel;
  const m = {
    registry,
    topicLabel: t,
    consumed: registry.counter('redkern_kafka_messages_consumed_total', 'Records delivered to the flow by consumers.', ['group', 'topic']),
    deserializeErrors: registry.counter('redkern_kafka_deserialize_errors_total', 'Records that failed deserialization.', ['topic']),
    ackTimeouts: registry.counter('redkern_kafka_ack_timeouts_total', 'In-flight records older than ackTimeoutMs.', ['group']),
    ackIgnored: registry.counter('redkern_kafka_ack_ignored_total', 'ACKs ignored because the partition was revoked or the record was already acknowledged.', ['group', 'reason']),
    rebalances: registry.counter('redkern_kafka_rebalances_total', 'Partition assignment changes seen by consumers.', ['group', 'type']),
    commitDuration: registry.histogram('redkern_kafka_commit_duration_seconds', 'Duration of offset commits.', ['group']),
    messageAge: registry.histogram('redkern_kafka_message_age_seconds', 'Read time minus the Kafka record timestamp.', ['group', 'topic'], AGE_BUCKETS),
    produced: registry.counter('redkern_kafka_messages_produced_total', 'Records acknowledged by the broker.', ['topic']),
    produceErrors: registry.counter('redkern_kafka_produce_errors_total', 'Records that failed to produce.', ['topic', 'code']),
    producerQueueRejections: registry.counter('redkern_kafka_producer_queue_rejections_total', 'Producer inputs rejected because the bounded input queue was full.', ['node']),
    produceDuration: registry.histogram('redkern_kafka_produce_duration_seconds', 'Time from input to broker acknowledgement.', ['topic']),
    serializeErrors: registry.counter('redkern_kafka_serialize_errors_total', 'Payloads that did not match the schema or format.', ['topic']),
    registryRequests: registry.counter('redkern_kafka_registry_requests_total', 'HTTP requests made to Schema Registry.', ['result']),
    dlqWritten: registry.counter('redkern_kafka_dlq_written_total', 'Records written to a dead-letter topic.', ['topic', 'reason']),
    redriven: registry.counter('redkern_kafka_redriven_total', 'Dead-letter records processed by redrive.', ['topic', 'result']),
    consumerStateChanges: registry.counter('redkern_kafka_consumer_state_changes_total', 'Consumer start/stop state changes by source (env, msg, button, autopause).', ['node', 'source'])
  };
  registry.gauge('redkern_kafka_consumer_lag', 'High watermark minus committed offset, from KafkaJS admin data.', ['group', 'topic', 'partition'], () => {
    const samples = [];
    for (const consumer of state.consumers.values()) samples.push(...consumer.lagSamples());
    return samples;
  });
  registry.gauge('redkern_kafka_in_flight', 'Records delivered and not yet acknowledged.', ['group'], () => {
    const totals = new Map();
    for (const consumer of state.consumers.values()) totals.set(consumer.groupId, (totals.get(consumer.groupId) || 0) + consumer.inFlight());
    return [...totals].map(([group, value]) => ({ labels: { group }, value }));
  });
  registry.gauge('redkern_kafka_paused', 'Consumers paused for backpressure or an ACK timeout (1 = paused).', ['group', 'reason'], () => {
    const samples = [];
    for (const consumer of state.consumers.values()) {
      for (const reason of ['max_in_flight', 'ack_timeout']) samples.push({ labels: { group: consumer.groupId, reason }, value: consumer.pausedFor(reason) ? 1 : 0 });
    }
    return samples;
  });
  registry.gauge('redkern_kafka_consumer_enabled', 'Consumer state control: 1 = running, 0 = paused (KFK-CTL).', ['node'], () => {
    return [...(state.consumerControls?.values() || [])].map((control) => ({ labels: { node: control.id }, value: control.enabled() ? 1 : 0 }));
  });
  registry.gauge('redkern_kafka_producer_queue', 'Messages waiting in a producer node queue.', ['node'], () => {
    return [...state.producers.values()].map((producer) => ({ labels: { node: producer.id }, value: producer.queued() }));
  });
  return m;
}

module.exports = { CONTENT_TYPE, createRegistry, createPaletteMetrics, escapeLabel };
