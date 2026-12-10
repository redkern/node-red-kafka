# Kit trace propagation contract

Status: implemented in published kit 1.4.0 and verified through Kafka with a clean npm install.
This implements Kafka KFK-TRC-1/2 propagation without adding a tracing backend.

## Scope

Add a shared `trace` API to the object returned by `rk.bind(node)`. The Kafka palette already
calls `k.trace.inject(msg, carrier)` and `k.trace.extract(msg, headers)` when present.
Do not add a palette-specific fallback or change producer delivery/error semantics.

The first implementation propagates W3C `traceparent` version `00` only. Creating spans,
generating trace IDs, OpenTelemetry exporters, `tracestate` and `baggage` are out of scope.
Other versions must be reported as unsupported rather than interpreted as version `00`.

## Message and carrier contract

Store the context at `msg.redkern.trace`:

```js
{
  traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
}
```

Do not modify `msg.payload`, `msg.headers`, `msg.redkern.kafka` or other application fields.
Context belongs to the message, not shared runtime state or a global current span.
Two concurrent messages must never inherit each other's trace context.

Carriers are plain header objects; incoming values can be strings or Buffers.
Read header names case-insensitively, write the lowercase name `traceparent`.
Ambiguous duplicate traceparent names or multiple values are invalid.

## API

- `k.trace.extract(msg, carrier): boolean`
  - Validate the incoming header before attaching context.
  - Return `true` when valid context was attached.
  - Return `false` when the header is absent; do not create a new trace.
  - Clear previous trace context on absent or invalid input so a reused message cannot retain it.
- `k.trace.inject(msg, carrier): boolean`
  - Validate `msg.redkern.trace.traceparent` before writing it.
  - Preserve trace ID, parent ID and flags exactly; propagation does not create a child span.
  - Return `true` when a header was written.
  - Return `false` without a context or if the carrier already contains a traceparent header;
    never overwrite an explicit application header.

For version `00`, require exactly 55 characters, lowercase hexadecimal IDs and flags,
a nonzero 32-character trace ID and a nonzero 16-character parent ID.
Reject whitespace, extensions, all-zero IDs and unsupported versions.

Malformed trace data must not fail Kafka delivery. Return `false` and use the bound logger's
existing deduplication/rate-limiting behavior for `TRACE_CONTEXT_INVALID`, with a reason only:
never log the header or payload. Missing context is normal and produces no warning.
Invalid API arguments (non-object message or carrier) raise `TypeError`.

## Compatibility and types

- No new external dependency, network call, timer or listener per message.
- Keep existing init/onInput/bind options and behavior unchanged.
- Export the context and trace API types through the kit's existing declaration pipeline.
- Include the API in the bound-node declarations and add a consumer type fixture.
- `traceHeaders: false` remains a Kafka producer switch: it suppresses automatic injection;
  explicitly supplied `msg.headers` remain untouched. Migrated producers keep it disabled.

## Acceptance

1. Kit unit tests: string/Buffer extraction, injection, absent/malformed context, nonzero IDs,
   explicit-header preservation, stale-context removal and isolation of concurrent messages.
2. Kit typecheck, consumer type tests and existing unit suite all pass.
3. Use a published compatible kit release containing the API and validate the release through
   a clean install, not a local link.
4. Run Kafka's producer-to-consumer integration acceptance with `REDKERN_IT_REQUIRE_TRACE=1`:
   inject from message context, inspect the Kafka record header and assert the consumed
   message has the same traceparent. No mocked trace implementation.
5. Verify `traceHeaders: false`, explicit header precedence and malformed headers without
   changing payload delivery or broker-acknowledged completion.
6. Repeat clean-install and load acceptance with that published kit.

This contract covers propagation only, not end-to-end span recording or exporter readiness.
