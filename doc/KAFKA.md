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

## Groups topic

The gateways keep Kafka consumer groups in the topic `kafka-groups`.

- The deployment TOML declares it, like any topic. Without it the gateways
  serve no consumer groups.
- Retention by `max_bytes` only, at least 8 segments per partition. No
  `max_age_secs`, so the groups of idle or stopped gateways stay. No delay.
- A group's partition is `coordinator_number(group, partitioner_seed,
  partitions)` in `ozzy_runtime::topic_metadata`: XXH3 of the group name.
- The gateway beside a partition's leader coordinates its groups.

### Records

A record has two parts: the key, then the value. A record with only the
key deletes it. Of the records with one key, the last in offset order
counts. A record whose key does not start with the magic is not the
gateway's and is skipped. One that the gateway writes [again](#retention) has a
third part: the offset of the original as an `int64`. It counts as from there.

Fields use Kafka's fixed-width encoding, big-endian:

- A string is an `int16` length, then UTF-8 bytes. A length of -1 is null.
- Bytes are an `int32` length, then the bytes.
- An array is an `int32` count, then the entries.

Key:

| Field | Size | Content |
| --- | --- | --- |
| Magic | 4 | `O`, `Z`, `K`, `G` |
| Version | 1 | 1 |
| Kind | 1 | 1: a group. 2: a committed offset. 3: an offset that waits for its transaction. 4: a transaction's outcome |
| Group | string | The group's name |
| Producer ID | `int64` | Kinds 3 and 4 only: the transaction's producer |
| Topic | string | Kinds 2 and 3 only: the topic |
| Partition | `int32` | Kinds 2 and 3 only: the partition |

Value of a group:

| Field | Type | Content |
| --- | --- | --- |
| Generation | `int32` | The last completed generation |
| Protocol type | nullable string | Such as `consumer` |
| Protocol | nullable string | The chosen assignor, such as `range` |
| Leader | nullable string | The leader's member ID |
| Members | array | Each member, in join order |

Each member:

| Field | Type | Content |
| --- | --- | --- |
| Member ID | string | |
| Instance ID | nullable string | Set for a static member |
| Client ID | string | |
| Host | string | The client's address, as `/address` |
| Session timeout | `int32` | Milliseconds |
| Rebalance timeout | `int32` | Milliseconds |
| Subscription | bytes | The member's metadata for the chosen protocol |
| Assignment | bytes | What the leader assigned it |

- A group record is written when a generation completes, once the leader
  has sent the assignments, and when the group becomes empty.
- A group too large for one record is written with empty subscriptions
  and assignments. After a takeover its members keep their generation,
  and a `SyncGroup` gets them an empty assignment.

Value of a committed offset:

| Field | Type | Content |
| --- | --- | --- |
| Offset | `int64` | The next offset the group reads, as committed |
| Leader epoch | `int32` | The epoch the client sent, or -1 |
| Metadata | string | The client's metadata; empty when it sent none |
| Commit time | `int64` | Unix milliseconds, from the gateway's clock |

The value of an offset that waits for its transaction is the producer's epoch
as an `int16`, then the same fields.

Value of a transaction's outcome:

| Field | Type | Content |
| --- | --- | --- |
| Number | `int64` | Higher for a later transaction of the producer. Only the first record with a number counts |
| Epoch | `int16` | The producer's epoch from then on |
| Committed | boolean | 1 if the transaction was committed, 0 if it was aborted |
| Time | `int64` | Unix milliseconds |

- An offset is stored as committed: a lower one or one past the end too.
- Records of one key are written one at a time, so the partition holds
  them in the order they were made. A commit is answered once its
  records are confirmed.

### Retention

Retention deletes whole segments, so the gateway writes live records
again before it reaches them.

- The gateway counts the bytes written to the partition after each live
  record: its parts plus 256 per record.
- Once a quarter of `max_bytes` came after a live record, the gateway
  writes it again, unless a newer one of its key is on the way.
- Live records may take an eighth of `max_bytes`. Beyond that a commit
  of an offset not stored yet answers error -1. Raise `max_bytes` then.

### Expiry

As Kafka does by default (`offsets.retention.minutes`):

- A group with members keeps its offsets.
- An offset of a group without members is deleted 7 days after its
  commit, and after the group was first seen empty. A gateway that loads
  a partition sees its empty groups empty from then.
- A group without members and without offsets is deleted.
- Deletion writes the key alone, once a minute for what is due.
- `DeleteGroups` and `OffsetDelete` write the keys they delete alone
  too, at once.

### Loading

- A gateway whose broker comes to lead a partition reads it from its
  first record to the end it had when the read began.
- Restored members keep their generation and assignment, with a fresh
  session, so a takeover needs no rebalance.
- Until the read is done, the partition's groups answer error 14
  (`COORDINATOR_LOAD_IN_PROGRESS`).
- A gateway whose broker loses the lead drops the partition's groups.
  Their waiting requests answer error 16 (`NOT_COORDINATOR`).
- Nothing fences a gateway that still believes it coordinates. Records it
  writes after another gateway loaded are read at the next load. At
  worst a group rebalances.

## Transactions topic

The gateways keep Kafka transactions in the topic `kafka-transactions`.

- What a transaction's producer sends waits here. Once the transaction is
  committed, the records are written to the topics they are for. So a topic
  never holds a record of an open or aborted transaction, and no reader has to
  know of transactions, native ones included.
- The deployment TOML declares it, with the same retention rules as the groups
  topic. Without it the gateways refuse transactions. It needs the groups topic.
- A transactional ID's partition is chosen as a group's is, by its name. All
  that is said of the ID and staged for it is in that partition, and its order
  decides what counts.
- The gateway beside the partition's leader coordinates its IDs.

### Records

A record starts with these fields. One that does not start with the magic is
skipped.

| Field | Type | Content |
| --- | --- | --- |
| Magic | 4 bytes | `O`, `Z`, `K`, `T` |
| Version | 1 byte | 1 |
| Kind | 1 byte | 1 to 4: a decision. 5: a staged record |
| ID | string | The transactional ID |

A decision has one part, and goes on with a number and its time:

| Field | Type | Content |
| --- | --- | --- |
| Number | `int64` | One more than that of the ID's last decision, from 1 |
| Time | `int64` | Unix milliseconds |

| Kind | Says | Fields |
| --- | --- | --- |
| 1 | The ID has this producer and no transaction | Producer ID `int64`, epoch `int16`, the epoch it had when it asked for this one `int16`, timeout in milliseconds `int32`, the last transaction `int8`: 1 committed, 0 aborted, -1 none |
| 2 | Its transaction begins, or takes one more group | The group, a nullable string |
| 3 | Its transaction ends | Committed `int8`: 1, or 0 if it is aborted. The producer's epoch from then on `int16` |
| 4 | The ID is dropped | |

A decision counts only if its number is the next one and it follows from the
last: 2 after 1 or 2, 3 after 2, 1 after 1 or 3, and 4 after 1. So of two
gateways that both take themselves for the coordinator, one decides. A decision
of kind 1 with the number of the last one repeats it.

A staged record goes on with these fields, and has the three parts of a
[Kafka record](#record) behind this one:

| Field | Type | Content |
| --- | --- | --- |
| Producer ID | `int64` | |
| Epoch | `int16` | |
| Sequence | `int32` | The record's own: the batch's base sequence plus its position |
| Topic | string | The topic it is for |
| Partition | `int32` | |

It is part of the transaction if it is between the transaction's begin and its
end, has its producer and epoch, and has a sequence that did not come before in
the epoch. The gateways store the records of a partition in the order of their
sequences: none that comes behind a refused one. So a sequence that is missing
is one that a producer left out, and its transaction can only be aborted.

### From the end to the topics

- The coordinator writes each partition's records once and in the order of their
  sequences, with the [message IDs](#message-id) that Produce would have given
  them. It has those of a small transaction in memory. For any other it reads
  the partition again from the transaction's first record to its end.
- Then it writes a mark for each group whose offsets the transaction commits.
- `EndTxn` is answered once all of that is confirmed. Last comes a decision of
  kind 1, which no request waits for: a gateway that takes over without it finds
  everything written, and comes to the same.
- A topic that is gone by then is left out. For anything else that keeps a record
  from its topic, the coordinator tries again for as long as it is the
  coordinator.
- A gateway that takes over looks up by these message IDs how much of each
  partition is there already, and goes on after it.
- A gateway that lost the lead stops as soon as it knows. What it had on its way
  can still land after the next one looked. A topic with deduplication stores
  those records once. Another can get some of them twice.

### Bounds in time and bytes

- A transaction that is open for longer than its timeout is aborted, and its
  producer's epoch raised, so whatever it still sends is refused or ignored.
- So is one whose first record has half of `max_bytes` behind it in the
  partition: retention must not reach it before it is over.
- The record of an ID without a transaction is written again once a quarter of
  `max_bytes` came after it. After 7 days without a transaction the ID is
  dropped.
