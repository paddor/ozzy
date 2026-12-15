# Kafka records in Ozzy

How the Kafka gateway (`gateways/kafka`) keeps a Kafka record as an Ozzy
record. Native readers of a topic that Kafka producers write to need this
layout. So do native producers that want Kafka consumers to see a key.

## Record

One Kafka record is one Ozzy record with three parts.

| Part | Content |
| --- | --- |
| 0 | The value. Empty when the value is null |
| 1 | The key. Empty when the key is null |
| 2 | The trailer |

- Part 0 is the plain value, so a native reader can use it as it is.
- A record with any other shape was written by a native producer. A
  Kafka consumer gets its parts joined as the value, with no key, no
  headers, and timestamp -1.

## Trailer

Integers are big-endian. A count or length is an unsigned LEB128 varint.

| Field | Size | Content |
| --- | --- | --- |
| Magic | 4 | `O`, `Z`, `K`, 1. The last byte is the layout's version |
| Flags | 1 | Bit 0: the value is null. Bit 1: the key is null |
| Timestamp | 8 | The producer's timestamp, signed, in Unix milliseconds |
| Headers | varint | Number of headers, plus 1 |
| Header key | varint, bytes | Length plus 1, then the key |
| Header value | varint, bytes | Length plus 1, then the value. 0 is null |

- Headers keep their order. A key may repeat.
- Nothing follows the last header.
- A trailer that does not read whole marks a native record.

## Message ID

- A record of an idempotent Kafka producer gets a derived message ID, so a
  retried batch repeats its IDs through any gateway.
- A record of any other Kafka producer gets a fresh UUIDv7.

| Bytes | Content |
| --- | --- |
| 0 to 1 | `K`, 1 |
| 2 to 3 | Producer epoch |
| 4 to 11 | Producer ID |
| 12 to 15 | Sequence of the record: the batch's base sequence plus the record's position, modulo 2^31 |
