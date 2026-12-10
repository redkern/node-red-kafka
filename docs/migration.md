# Manual migration from @yroshcha/node-red-contrib-kafka

The palette does not provide an automated flow migrator. This guide describes a manual conversion from
`@yroshcha/node-red-contrib-kafka` 6.x; the old palette is not a dependency of the new one.

## Before changing production

- Back up flows and credentials, and rehearse the conversion on a staging Node-RED instance.
- Convert all consumers sharing a group as one operation. Do not run old and new consumers in the same
  group concurrently; mixed-client assignment compatibility is not supported.
- Preserve the committed group ID exactly. For legacy consumers, configure the original short group ID
  and set `groupIdPrefix` to `nodered_hm_kafka_client_`. Verify the group is inactive with your Kafka
  administration tooling before starting the new consumers.
- Existing committed offsets are reused. Records processed but not committed by the old consumer may be
  delivered again.

## Node mapping

| Old node | New node |
|---|---|
| `yroshcha-kafka-broker` | `redkern-kafka-broker` |
| `yroshcha-kafka-consumer` | `redkern-kafka-consumer` |
| `yroshcha-kafka-producer` | `redkern-kafka-producer` |
| `yroshcha-kafka-history-reader` | `redkern-kafka-history-reader` |
| Registry settings on old nodes | Shared `redkern-kafka-registry` config node |
| No equivalent | `redkern-kafka-ack`, `redkern-kafka-dlq`, `redkern-kafka-redrive` |

Review each converted node's settings; field names and delivery behavior are not a drop-in match.
Re-enter credentials in Node-RED rather than copying secrets into exported flows.

## Consumer behavior

- Set `ackMode: auto` to retain the old at-most-once behavior. The default `manual` mode requires wiring
  successful processing through `redkern-kafka-ack` and provides at-least-once delivery.
- Set `legacyMsgFields: true` to retain the old `msg.topic`, `msg.partition`, `msg.offset`, `msg.key`,
  `msg.timestamp` and `msg.payload` layout. `msg.highWaterOffset` remains undefined.
- Keep the existing group ID and prefix to resume its committed offsets. A missing group ID is not
  generated automatically.
- Deserialization errors use the new second output. Review error handling before enabling the flow.

## Producer and history differences

- Producer output remains Confluent wire format. Registry subject names should be kept; registry
  connection settings move to the shared registry config node.
- Producer acknowledgements, compression and timeouts are configured on the broker node. Defaults use
  `acks=all` and idempotence.
- The history reader emits one message containing an array of records. Use its `last` option instead of
  the old `direction: backward`.
- IoT field mapping and validate-only mode have no equivalent and need a separate redesign.

After conversion, deploy the new flow, verify group offsets and downstream message handling, and monitor
consumer lag, redeliveries and producer errors before declaring the migration complete.
