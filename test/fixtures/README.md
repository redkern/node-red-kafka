# Compression fixtures

`librdkafka-lz4.bin` and `librdkafka-snappy.bin` are compressed Kafka record
batch payloads captured from librdkafka 2.16.0 via
`@confluentinc/kafka-javascript` 1.11.0 and its mock cluster. Each batch contains
three records in one partition: an empty value, `short`, and 65,536 `Z` bytes.
The Snappy payload is raw Snappy; the unit test also wraps it in an Xerial frame.
