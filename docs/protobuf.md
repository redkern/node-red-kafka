# Protobuf and Schema Registry

## Producer

Set the value format to `protobuf`, pick a `redkern-kafka-registry` config node and, if needed, the subject
(default `<topic>-value`), the version (`latest` or a number) and the message type (full name such as
`uklon.rides.RideCreated`; default the first message of the schema).

```js
msg.payload = { ride_id: 'r1', driver_id: '123', status: 'ACTIVE', pickup: { lat: 50.45, lng: 30.52 } };
```

- Field names follow the .proto (`protoKeepCase: true`, default). Migrated producers that used the old
  palette's camelCase encoding get `protoKeepCase: false`.
- int64 fields accept numbers, digit strings and BigInt; enums accept names or numbers.
- Unknown fields, wrong types and missing proto2 `required` fields fail with `KAFKA_SERIALIZE_ERROR` and the
  path (`pickup.lat`). Nothing is coerced silently.
- `google/protobuf/*.proto` well-known imports and Schema Registry schema references are resolved.

Wire format: `0x00`, 4-byte big-endian schema ID, message-index path (`[0]` is a single `0x00` byte), Protobuf
body. This is the format current producers emit, so consumers outside Node-RED keep working.

## Why not a function node

Encoding in a function node created a registry client and called `register()` per message, without a
schema cache; a stream of invalid payloads drove the kafka worker into an OOM loop (incident 2026-11-06).
In the palette one client and cache serve every node that uses the registry config node: registry requests
depend on the number of subjects and versions, not on message volume, and failed payloads keep nothing in
memory.

## Schema versions

`latest` refreshes in the background every `schemaRefreshMs` (default 5 min), checked when a message
arrives; the cached version stays in use until a refresh succeeds. With the registry down, cached schemas
keep working; without a cached schema the message fails with `KAFKA_REGISTRY_UNAVAILABLE`.

`autoRegister` (off by default) registers the schema text from the node once per subject and text.

## Consumer

Value format `registry` decodes Avro and Protobuf by the schema ID in each record. Protobuf int64 values come
out as strings, enums as names, bytes as Buffers.

## Raw Protobuf

`protobuf-raw` encodes with a .proto pasted into the producer, without a registry and without a wire header.
