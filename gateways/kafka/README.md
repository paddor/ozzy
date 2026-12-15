# ozzy-kafka

Kafka protocol gateway for [Ozzy](https://github.com/paddor/ozzy). Kafka
clients point `bootstrap.servers` at it; it translates their requests into
`ozzy` SDK calls. It owns no journal: Ozzy keeps record identity, retries,
persistence, and confirmation.

Status: in progress. Clients can find the cluster, produce, and fetch
through it. Consumer groups do not work through it yet.

## Shape

- One gateway runs beside each broker and listens on plain TCP.
- It reaches its own broker over the broker's `local` endpoints (`ipc://`)
  when the broker has them, otherwise over its main endpoints. It reaches
  the other brokers over their main endpoints.
- It is a client of the `ozzy` SDK. It never reaches into broker internals,
  journals, or storage.

## Configuration

The gateway reads the deployment TOML and the shared identity file:

| Key in `[brokers.NAME.endpoints]` | Use |
| --- | --- |
| `kafka` | `tcp://` address the gateway beside this broker listens on. A wildcard address needs `kafka_advertised` |
| `kafka_advertised` | `tcp://` address Kafka clients reach that gateway at, when it differs |
| `[brokers.NAME.endpoints.local]` | The broker's endpoints for clients on its host |

Every broker sets `kafka`, or none does.

```sh
ozzy-kafka --config deployment.toml --identity shared.identity \
  --broker broker-1 --trusted-transport
```

`--trusted-transport` is required: the gateway speaks plaintext to Kafka
clients and to brokers, and authenticates neither.

`--compression raw|lz4|zstd` picks how the gateway's APPENDs are stored,
LZ4 by default. Each codec is used only when it makes an APPEND smaller.
It does not depend on how producers compress their batches.

SIGINT or SIGTERM stops it: it closes its Kafka connections and broker
links, then exits 0.

## Containers

- The gateway reads the deployment TOML and the shared identity file. It
  writes nothing to disk.
- In its own network namespace: leave out the broker's `local` endpoints.
  The gateway links to it over the main `tcp://` endpoints.
- Beside the broker in its network namespace (a pod sidecar, or
  `--network container:NAME`): abstract `ipc://@name` local endpoints
  work. Abstract names belong to one network namespace; `ipc://` paths need
  a shared volume instead.
- Listen on a wildcard, such as `kafka = "tcp://0.0.0.0:9092"`, and set
  `kafka_advertised` to the address clients reach.

## What Kafka clients see

- One Kafka broker per Ozzy broker: the gateway beside it. Its node ID is
  the broker's position in the order of broker names, from 0.
- The leader of a partition is the gateway beside the partition's Ozzy
  leader. Every gateway reads leaders from the SDK, so every gateway gives
  the same answer.
- A partition's leader epoch is its Ozzy election view.
- Every copy is listed as a replica and as in sync. No copy is offline.
- The cluster ID is the deployment's cluster ID.
- A client that asks for every topic gets the topics of the deployment
  TOML. Topics created later answer by name.
- An unknown topic answers error 3. Metadata never creates a topic.
- A partition without a known leader answers error 5 after a short wait
  for one. Clients ask again.

## APIs

| API | Versions |
| --- | --- |
| Produce (0) | 3 to 9 |
| Fetch (1) | 4 to 12 |
| `ListOffsets` (2) | 1 to 6 |
| Metadata (3) | 4 to 9 |
| `ApiVersions` (18) | 0 to 3 |
| `InitProducerId` (22) | 0 to 4 |

- A version is listed once a test covers it.
- An `ApiVersions` request of another version gets the version 0 answer
  with error 35 and this table, as Kafka brokers send it.
- Any other API or version closes the connection. So does a request that
  is not what its header says.

## Produce

One Kafka record becomes one Ozzy record. [doc/KAFKA.md](../../doc/KAFKA.md)
owns how it is stored.

- Only the gateway beside a partition's leader takes its records. Any
  other answers error 6 (`NOT_LEADER_OR_FOLLOWER`), and the client asks
  Metadata again.
- `acks=all` and `acks=1` are answered after Ozzy confirms every record
  of the request, never sooner. The base offset is the first record's
  partition offset.
- `acks=0` gets no answer. The records are sent all the same.
- Records not confirmed within the request's timeout (30 s at most)
  answer error 7. Their outcome is unknown: the gateway's writer keeps
  them and goes on trying.
- A partition's records must be one batch of format 2, uncompressed or
  compressed with gzip, snappy, LZ4, or Zstd. Snappy comes as one raw
  block or in the xerial framing; gzip in one member or several.
- The gateway decodes each batch once and keeps each record as its own
  Ozzy record. The SDK compresses each APPEND whole, as `--compression`
  says. An APPEND holds up to 1024 records or 1 MiB of one partition;
  records of several batches may share one.

| Refused | Error |
| --- | --- |
| Wrong checksum or length | 2 |
| Unknown topic or partition | 3 |
| A record larger than the gateway's writer takes (1 MiB) | 10 |
| A batch over 8 MiB decoded, or over 32,768 records | 10 |
| `acks` other than -1, 0, 1 | 21 |
| Batch of an older format | 43 |
| Transactional or control batch | 48 |
| Request with a transactional ID | 53 |
| Batch compressed with a codec Kafka does not define | 76 |
| No batch, several batches, or an empty one | 87 |

- A refused batch appends nothing. Other partitions of the request are
  not affected. A producer splits a batch refused with error 10 and
  sends the halves.
- `InitProducerId` gives a random positive ID with epoch 0. With a
  transactional ID it answers error 53.
- An idempotent producer's records get message IDs derived from producer
  ID, epoch, and sequence. On a topic with deduplication a retried batch
  is stored once, through any gateway. On any other topic a retry can
  store it twice.
- The gateway does not check sequence numbers. A producer without an ID
  gets a fresh message ID per record.
- The records of one batch get adjacent offsets unless a native producer
  or a scheduled release appends to the partition in between.
- The gateway holds one Ozzy writer per topic. When that writer holds
  64 MiB of unconfirmed records, producers of the topic wait: their
  connections are not read, and TCP holds the clients back.

## Fetch

- Any gateway serves a partition's records, whoever leads it. It reads
  them through the SDK from the brokers.
- A connection keeps a reader per partition between Fetch requests. A
  Fetch at the offset where the last stopped goes on; one at any other
  offset opens the reader again there.
- A Fetch waits up to its `max_wait_ms` (30 s at most) until it has its
  `min_bytes`. It stops early once a record does not fit its byte bounds
  or a partition fails.
- Each partition's records come as one batch of format 2, uncompressed,
  with leader epoch -1 and no producer. The first record of an answer
  comes even when it is larger than the bounds, as Kafka sends it.
- The high watermark is the confirmed end the reader knows. Records past
  it are never served. The last stable offset is the same; the log start
  offset is -1.
- There are no fetch sessions: the answer's session ID is 0, and each
  Fetch names its partitions in full. The isolation level, rack, and
  leader epochs in a request are not checked.

| Answer | Error |
| --- | --- |
| Offset before the first kept record or past the end | 1 |
| Unknown topic or partition | 3 |
| No reader free, no known leader, or a reader failed | 6 |

- After error 1 a consumer asks `ListOffsets` for a new start, as its
  `auto.offset.reset` says.
- After error 6 it asks Metadata again and retries.

## `ListOffsets`

| Asked | Answer |
| --- | --- |
| -2 (earliest) | The first kept offset |
| -1 (latest) | The confirmed end |
| A time, in Unix ms | The first offset whose broker append time is not before it, with the time asked |
| A time no record reaches | Offset -1 and timestamp -1 |

- The time is the broker's append time, not the producer's timestamp.
- The leader epoch is -1.

## Clients

`scripts/check-kafka.sh` runs these clients against gateways beside real
brokers over TCP, with one broker and with three. Each one produces with
no codec, gzip, snappy, LZ4, and Zstd, then reads every partition from its
start without a consumer group.

| Client | Version | Notes |
| --- | --- | --- |
| Java `kafka-clients` | 4.4.0 | 3.6.1 also checked by hand |
| franz-go | 1.22.4 | |
| Sarama | 1.62.0 | Default protocol version |
| kafka-python | 3.0.13 | |
| librdkafka | 2.16.0, through confluent-kafka 2.16.2 | Sends LZ4 batches uncompressed (see below) |

- librdkafka uses LZ4 only with a broker that answers `FindCoordinator`,
  which this gateway does not do yet. Zstd works.
- A librdkafka consumer needs a `group.id` even when it assigns its own
  partitions. Without commits, it works without groups.

## Bounds

| Bound | Default |
| --- | --- |
| Connections served at once | 1,024. Further clients wait in the listen queue |
| Request bytes | 4 MiB, checked before the request is read |
| Request bytes held by all connections | 64 MiB. A request beyond that waits unread |
| Topics named by one Metadata request | 1,024 |
| Partitions named by one Produce, Fetch, or `ListOffsets` request | 1,024 |
| Requests one connection works on at once | 8. A connection reads no more until one is answered |
| Decoded batch bytes held until confirmed | 64 MiB, plus a fixed cost per record. A batch beyond that waits |
| Topics with an open writer | 1,024. An idle one closes for the next |
| Partition readers of one gateway | 1,024. A Fetch that gets none answers error 6 |
| Partition readers of one connection | 1,024. The one used least recently closes for the next |
| Time a reader stays open while no Fetch names it | 60 s |
| Record bytes of one Fetch answer | 8 MiB, less when the Fetch asks for less |
| Time without a completed request | 10 minutes, then the connection closes |

- A connection works on several requests at once and answers them in
  order. It reads the next request once the records of the one before
  are admitted, so records keep their order, and once a Fetch before it
  is answered. A producer with 5 requests
  in flight (the Kafka default) gets about twice the rate of one at a
  time.
- No length in a request is trusted. A count must fit the bytes that
  follow it, so a request's size bounds what reading it allocates.
