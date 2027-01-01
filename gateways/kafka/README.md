# ozzy-kafka

Kafka protocol gateway for [Ozzy](https://github.com/paddor/ozzy). Kafka
clients point `bootstrap.servers` at it; it translates their requests into
`ozzy` SDK calls. It owns no journal: Ozzy keeps record identity, retries,
persistence, and confirmation. Install with `cargo install ozzy-kafka`.

Status: in progress. Clients can find the cluster, produce, fetch, use
transactions, join consumer groups, commit offsets, delete groups, and create
and delete topics through it.

## Shape

- One gateway runs beside each broker and listens on TCP, with TLS when
  [users](#users) sign in.
- It reaches its own broker over the broker's `local` endpoints (`ipc://`)
  when the broker has them, otherwise over its main endpoints. It reaches
  the other brokers over their main endpoints.
- It is a client of the `ozzy` SDK. It never reaches into broker internals,
  journals, or storage.
- For topic administration it is a client of its broker's admin endpoint.

## Configuration

The gateway reads the deployment TOML and the shared identity file:

| Key in `[brokers.NAME.endpoints]` | Use |
| --- | --- |
| `kafka` | `tcp://` address the gateway beside this broker listens on. A wildcard address needs `kafka_advertised` |
| `kafka_advertised` | `tcp://` address Kafka clients reach that gateway at, when it differs |
| `[brokers.NAME.endpoints.local]` | The broker's endpoints for clients on its host |
| `admin` | The broker's admin endpoint. With it, Kafka clients create, change, and delete topics in the room `[runtime_topics]` gives |

Every broker sets `kafka`, or none does.

```sh
ozzy-kafka --config deployment.toml --identity shared.identity \
  --broker broker-1 --trusted-transport
```

Either `--trusted-transport` or `--tls-cert` with `--tls-key` is required:

| Flags | Kafka clients | Needs |
| --- | --- | --- |
| `--trusted-transport` | Plaintext. Every client may do what the gateway may | A trusted network |
| `--tls-cert FILE --tls-key FILE` | TLS. [Users](#users) sign in and have rights of their own | `--key`, and an `admin` endpoint on the gateway's broker |

`--key FILE` names the gateway's secret key file, in a deployment whose brokers
have a `public_key`. The gateway then acts as the principal that holds the key.
Give that principal no more than its Kafka clients may do together, and `read`
and `write` on `kafka-groups` for consumer groups and on `kafka-transactions`
for [transactions](#transactions). For topics created at run
time it needs `observe` to see them, and `manage` to create and delete them.

`--compression raw|lz4|zstd` picks how the gateway's APPENDs are stored,
LZ4 by default. Each codec is used only when it makes an APPEND smaller.
It does not depend on how producers compress their batches.

`--workers N` sets the threads that serve Kafka connections, 1 by
default. The gateway hands each connection it accepts to the next worker,
where it stays. A worker takes 1024 connections. More wait, which the gateway
logs, and time out in the client unless others close in time. The gateway
raises its limit of open files to the hard limit for them. Consumer groups and
transactions keep a thread of their own, which every worker sends their requests
to.

The certificate and key files are PEM. The certificate comes first in its file,
then those that lead to a root. The gateway looks for changed files every
30 seconds and uses them for the connections that come after. While they do not
load, it says so in its log, keeps the old ones, and tries again.

SIGINT or SIGTERM stops it: it closes its Kafka connections and broker
links, then exits 0.

## Users

A user is a [principal](https://github.com/paddor/ozzy/blob/main/doc/RUNTIME.md#principals) with a password. An
admin makes the gateways' principal, then one for each user:

```sh
ozzy-admin --config deployment.toml --broker broker-1 --key admin.key \
  set-principal gateways --public-key '<printed by ozzy keygen>' --gateway \
  --read '*' --read kafka-groups --read kafka-transactions \
  --write '*' --write kafka-groups --write kafka-transactions \
  --manage '*' --observe
ozzy-admin --config deployment.toml --broker broker-1 --key admin.key \
  set-principal billing --password-file billing.password \
  --read 'invoices.*' --write audit --group 'billing-*'
```

The user signs in with its name and password:

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="billing" password="...";
```

- `SCRAM-SHA-256`, `SCRAM-SHA-512`, and `PLAIN` work, over TLS only.
- `--gateway` lets the gateways' principal list the users. Each gateway asks its
  broker once a second.
- The gateway also needs every right that any of its users has. A user can do
  no more than both allow. `*` does not cover `kafka-groups` and
  `kafka-transactions`, which only the gateways should have rights on.

| Right | Requests |
| --- | --- |
| `write` | Produce, and the topics of `AddPartitionsToTxn` |
| `read` | Fetch, `ListOffsets`, and the topics of `OffsetCommit`, `TxnOffsetCommit`, `OffsetFetch`, and `OffsetDelete` |
| `manage` | `CreateTopics`, `CreatePartitions`, `DeleteTopics`, `AlterConfigs`, `IncrementalAlterConfigs` |
| any of these on a topic | Metadata, `DescribeConfigs` |
| a `--group` pattern that covers the group | Every request about a consumer group |
| a `--group` pattern that covers the transactional ID | Every request about a transaction |
| none | `ApiVersions`, `InitProducerId` without a transactional ID, `DescribeCluster` |

- A topic without the right answers error 29, whether or not it exists. It is
  not in the list of every topic. Deleting it by ID answers error 100, as for no
  topic's ID.
- A group without the right answers error 30 and is not listed. A transactional
  ID without it answers error 53.
- When a user's principal changes in any way or is removed, its connections
  close. Clients connect again, under the new rights.
- Without a list from its broker for 30 to 35 seconds, the gateway closes every
  connection and lets nobody in until it gets one: it could miss that a right
  was taken away. A broker that reaches no other broker gives no list. Clients
  keep trying.
- A wrong name or password answers error 58. The answer does not say which, and
  the gateway logs failed sign-ins, at most one line per worker in 10 seconds.
- SCRAM shows a salt before it checks anything. For a name that is no user the
  gateway makes one up from its own key, the same one each time. Give every
  gateway the same `--key` file, or a client that asks two of them can tell which
  names are users.
- A client has 15 seconds to finish TLS and the sign-in, in requests of at most
  16 KiB. At most 512 clients do so at once, 128 from one address. Further
  connections close, and signed-in clients keep the other half.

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
- The controller, where admin clients send their requests, is the gateway
  beside the first broker of the deployment that the answering gateway
  has a link to. So a client creates, lists, and deletes a topic through
  one broker, which applies its own changes before it answers. Every
  gateway still answers topic administration.
- `DescribeCluster` names the same gateways, cluster ID, and controller.
  Gateways are broker endpoints: one asked for controllers answers error
  114 (`MISMATCHED_ENDPOINT_TYPE`), as a Kafka broker does.
- A client that asks for every topic gets the topics of the deployment
  TOML and those created at run time.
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
| `OffsetCommit` (8) | 2 to 9, with groups |
| `OffsetFetch` (9) | 1 to 9, with groups |
| `FindCoordinator` (10) | 0 to 4, with groups |
| `JoinGroup` (11) | 0 to 9, with groups |
| `Heartbeat` (12) | 0 to 4, with groups |
| `LeaveGroup` (13) | 0 to 5, with groups |
| `SyncGroup` (14) | 0 to 5, with groups |
| `DescribeGroups` (15) | 0 to 6, with groups |
| `ListGroups` (16) | 0 to 5, with groups |
| `SaslHandshake` (17) | 1, with users |
| `ApiVersions` (18) | 0 to 3 |
| `CreateTopics` (19) | 0 to 7 |
| `DeleteTopics` (20) | 0 to 6 |
| `InitProducerId` (22) | 0 to 5 |
| `AddPartitionsToTxn` (24) | 0 to 3, with transactions |
| `AddOffsetsToTxn` (25) | 0 to 3, with transactions |
| `EndTxn` (26) | 0 to 3, with transactions |
| `TxnOffsetCommit` (28) | 0 to 3, with transactions |
| `DescribeConfigs` (32) | 0 to 4 |
| `AlterConfigs` (33) | 0 to 2 |
| `SaslAuthenticate` (36) | 0 to 2, with users |
| `CreatePartitions` (37) | 0 to 3 |
| `DeleteGroups` (42) | 0 to 2, with groups |
| `IncrementalAlterConfigs` (44) | 0 to 1 |
| `OffsetDelete` (47) | 0, with groups |
| `DescribeCluster` (60) | 0 to 2 |

- A version is listed once a test covers it.
- "With groups": only when the deployment has a groups topic. Without
  one these APIs are not listed and close the connection.
- "With transactions": only when it has a transactions topic too.
- "With users": only when users sign in. Once a client has, they close its
  connection.
- An `ApiVersions` request of another version gets the version 0 answer
  with error 35 and this table, as Kafka brokers send it.
- Any other API or version closes the connection. So does a request that
  is not what its header says.

## Produce

One Kafka record becomes one Ozzy record. [doc/KAFKA.md](https://github.com/paddor/ozzy/blob/main/doc/KAFKA.md)
owns how it is stored.

- Only the gateway beside a partition's leader takes its records. Any
  other answers error 6 (`NOT_LEADER_OR_FOLLOWER`), and the client asks
  Metadata again.
- `acks=all` and `acks=1` are answered after Ozzy confirms every record
  of the request, never sooner. The base offset is the first record's
  partition offset.
- `acks=0` gets no answer. The records are sent all the same. A partition
  refused, by error 6 for one, closes the connection, as Kafka does, so
  the producer asks Metadata again.
- Records not confirmed within the request's timeout (30 s at most)
  answer error 7. Their outcome is unknown: the gateway's writer keeps
  them and goes on trying.
- A partition's records must be one batch of format 2, uncompressed or
  compressed with gzip, snappy, LZ4, or Zstd. Snappy comes as one raw
  block or in the xerial framing; gzip in one member or several.
- The gateway decodes each batch once and keeps each record as its own
  Ozzy record. The SDK compresses each APPEND whole, as `--compression`
  says. An APPEND holds up to 1024 records or 1 MiB of one partition;
  records of several batches may share one. A record takes three parts
  of an APPEND, so the broker's default bound of 2048 parts holds 682.

| Refused | Error |
| --- | --- |
| Wrong checksum or length | 2 |
| Unknown topic or partition | 3 |
| Batch of an idempotent producer behind one that was refused | 5 |
| A record larger than the gateway's writer takes (1 MiB) | 10 |
| A batch over 8 MiB decoded, or over 32,768 records | 10 |
| `acks` other than -1, 0, 1 | 21 |
| Batch of an older format | 43 |
| Control batch, or a transactional batch in a request without a transactional ID | 48 |
| Request with a transactional ID, without a transactions topic | 53 |
| Batch compressed with a codec Kafka does not define | 76 |
| No batch, several batches, or an empty one | 87 |

- A refused batch appends nothing. Other partitions of the request are
  not affected. A producer splits a batch refused with error 10 and
  sends the halves.
- `InitProducerId` gives a random positive ID with epoch 0. For one with a
  transactional ID see [transactions](#transactions).
- An idempotent producer's records get message IDs derived from producer
  ID, epoch, and sequence. On a topic with deduplication a retried batch
  is stored once, through any gateway. On any other topic a retry can
  store it twice.
- Behind a refused batch of an idempotent producer the gateway stores no later
  one of that partition until the refused one comes again. The producer retries
  on error 5. The gateway does not check sequence numbers beyond that.
- A producer without an ID gets a fresh message ID per record.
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
  or a partition fails. A Fetch that names no partition, as a consumer sends
  when it closes, is answered at once.
- Each partition's records come as one batch of format 2, uncompressed,
  with leader epoch -1 and no producer. The first record of an answer
  comes even when it is larger than the bounds, as Kafka sends it.
- The high watermark is the confirmed end the reader knows. Records past
  it are never served. The last stable offset is the same, since a topic has
  no records of open transactions; the log start offset is -1.
- There are no fetch sessions: the answer's session ID is 0, and each
  Fetch names its partitions in full. The rack and leader epochs in a request
  are not checked, and every consumer gets what one with
  `isolation.level=read_committed` does.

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

## `DescribeConfigs`

A topic of the deployment TOML answers with what it sets, read-only:

| Config | Value |
| --- | --- |
| `segment.bytes` | The topic's `segment_bytes` |
| `retention.ms` | `retention.max_age_secs` in ms, or -1 |
| `retention.bytes` | `retention.max_bytes`, per partition, or -1 |
| `cleanup.policy` | `delete`: Ozzy drops whole segments, never compacts |
| `min.insync.replicas` | 1 on a single broker, 2 of 3 in disk quorum |
| `message.timestamp.type` | `CreateTime`: fetched records keep the producer's time |
| `unclean.leader.election.enable` | `false` |

- Values set by the TOML have source `DYNAMIC_TOPIC_CONFIG`, as Kafka
  marks a topic's own settings; the rest are Kafka's defaults.
- A topic created at run time answers with its retention and the
  `[runtime_topics]` segment size. Its retention is not read-only.
- Any other topic answers error 3.
- A broker resource with an empty name or the gateway's own node ID
  answers no configs. Another node ID, or another resource type, answers
  error 42, as Kafka does.
- No synonyms and no documentation.

## Topic administration

`CreateTopics`, `CreatePartitions`, `DeleteTopics`, `AlterConfigs`, and
`IncrementalAlterConfigs` go to the broker's admin endpoint, and the brokers'
catalog orders them across the brokers. They need the broker's `admin` endpoint and
room in `[runtime_topics]`; without the endpoint every topic answers error 44
(`POLICY_VIOLATION`).

| A new topic's | Rule |
| --- | --- |
| Name | 1 to 128 bytes of `a-z`, `0-9`, `.`, `_`, `-`, starting with a letter or digit. Kafka also takes capitals and a leading `_`; here they answer error 17 |
| Partitions | -1 means 1. At most 1,024, fewer with a `max_append_bytes` of `[runtime_topics]` below 123 KiB |
| Replication factor | -1, or the broker count: every broker holds every partition. Else error 38 |
| Replica assignment | Refused with error 39: the brokers place partitions |
| Room | `max_topics` and `max_partitions` of `[runtime_topics]`. Beyond them error 44 |
| Segment size | `segment_bytes` of `[runtime_topics]` |
| Deduplication | `[runtime_topics.deduplication]`, the same for every created topic. Without it, none |

| Config | Effect |
| --- | --- |
| `retention.ms` | Retention age, in whole seconds rounded up; -1 for none |
| `retention.bytes` | Retention per partition, between one segment and 224 of them; -1 for none |
| `cleanup.policy`, `message.timestamp.type`, `unclean.leader.election.enable`, `min.insync.replicas` | Taken when they say what the gateway does: `delete`, `CreateTime`, `false`, at most the confirming copies |
| `segment.bytes`, `segment.ms`, `segment.index.bytes`, `segment.jitter.ms`, `flush.messages`, `flush.ms`, `compression.type`, `max.message.bytes`, `index.interval.bytes`, `file.delete.delay.ms`, `preallocate` | Ignored |
| Any other | Error 40 (`INVALID_CONFIG`) |

- A name a live topic has answers error 36. Two clients racing for one
  name: one creates it, the other gets 36.
- `validate_only` checks without creating.
- A request waits for its broker to serve the topic, up to its timeout
  between 1 and 120 s. Past it, error 7: the topic may still appear.
- Another gateway serves the topic once its broker took the catalog
  entry; until then it answers error 3, and clients ask again.
- Kafka has no config for deduplication, so `[runtime_topics]` sets it
  for every created topic. Without it, the gateway warns at start: on a
  created topic an idempotent producer's retry can be stored twice.
- Each created partition reserves its identity index up front, as a
  configured topic's does (see the `ozzy-config` deduplication rules).
  An identity stays for the whole window, so a partition takes at most
  `max_entries` records per window: 1M entries and a 120 s window give
  about 8,300 records/s. A full index holds producers back until
  identities expire. Kafka producers retry within `delivery.timeout.ms`,
  120 s by default.
- `IncrementalAlterConfigs` changes the configs it names of a created topic, by
  the rules of the table above. Setting one to its default (`DELETE`) removes a
  retention limit. Adding to and taking from a list answer error 40.
- `AlterConfigs` sets all configs anew: a limit it does not name is gone. Prefer
  the incremental one.
- Records beyond a shorter retention are removed for good.
- The configs of a topic of the TOML and of a broker answer error 44.
- `CreatePartitions` gives a created topic more partitions, within
  `max_partitions`. As in Kafka, a count that is not higher answers error 37, as
  does one above 1,024, and keys then go to other partitions. An assignment to
  brokers answers error 39, a topic of the TOML error 44. The other gateways serve
  the added partitions once their brokers do. Until then they answer error 3 or 5,
  and clients ask again.
- `DeleteTopics` finds a topic by name or, from version 6, by ID. The ID
  is the one `CreateTopics` 7 gives. Only created topics are deleted; one
  of the TOML answers error 44. An unknown name answers 3, an unknown ID
  100.
- A name means the topic that has it when it is deleted, also when the broker was
  down and still lists an earlier topic of that name.
- The commits of a deleted topic stay in its groups; Kafka drops them.
- A name is free again once its topic is deleted. The new topic starts at
  offset 0.
- Metadata never creates a topic.

## Consumer groups

The gateways keep consumer groups in the topic `kafka-groups`. Declare it
in the deployment TOML; without it the gateway serves no groups and says
so at start. It is the gateway's own: Kafka clients cannot list, read, or
write it, and naming it gets error 3, or 29 from a user without a right on it.

```toml
[topics.kafka-groups]
partitions = 16
segment_bytes = 8_388_608        # 8 MiB
max_append_bytes = 1_048_576     # 1 MiB

[topics.kafka-groups.retention]
max_bytes = 67_108_864           # 64 MiB: 8 segments
```

- Retention by `max_bytes` only, over at least 8 segments. The gateway
  refuses to start with `max_age_secs` or a delay on this topic.
- Kafka clients do not see this topic: Metadata does not list it.
- [doc/KAFKA.md](https://github.com/paddor/ozzy/blob/main/doc/KAFKA.md#groups-topic) owns its records.

A group is the "classic" Kafka group protocol, as Kafka 4 still runs it by
default:

- A group's coordinator is the gateway beside the leader of the group's
  partition of `kafka-groups`. `FindCoordinator` names it. Any other
  gateway answers error 16 (`NOT_COORDINATOR`); the client asks again.
- While that partition has no known leader, as during an election,
  `FindCoordinator` waits for one as Metadata does, then answers error
  15 (`COORDINATOR_NOT_AVAILABLE`). On error 15 Sarama sleeps 2 s.
- Members join (`JoinGroup`), the leader assigns partitions, and each
  member gets its share (`SyncGroup`). The gateway keeps the assignment;
  it does not read it.
- A member that sends no `Heartbeat` within its session timeout leaves.
  The others rejoin. A member whose join waits for the others stays, unless
  its connection closed.
- Static members (`group.instance.id`) keep their place across restarts.
- A completed generation is stored in `kafka-groups` before members get
  their assignments.
- When the leader of a partition moves, the gateway beside the new leader
  reads it back. Members carry on in their generation, without a
  rebalance. Meanwhile they get error 14 and ask again.
- Offsets are committed as Kafka commits them: by a member of the current
  generation, or with generation -1 to a group without members, as admin
  tools and consumers without a group do. A commit is answered once its
  offsets are stored.
- `OffsetFetch` gives -1 for a partition without a committed offset, and
  the consumer starts as its `auto.offset.reset` says.
- An offset of a group without members expires after 7 days. A group
  with members keeps its offsets.
- `ListGroups` lists the groups this gateway coordinates. Admin tools ask
  every gateway, as they ask every Kafka broker.
- `DescribeGroups` gives an unknown group as `Dead`; from version 6 with
  error 69 (`GROUP_ID_NOT_FOUND`), as Kafka 4 does.
- `DeleteGroups` deletes a group without members, with its offsets. A
  group with members answers error 68. Each deletion is answered once
  stored.
- `OffsetDelete` deletes a group's offsets, except those of topics its
  members read: they answer error 86. Until a rebalance completes, that
  is every topic.
- The new consumer protocol (`ConsumerGroupHeartbeat`, KIP-848) is not
  served. Kafka 4 clients use the classic one unless set to
  `group.protocol=consumer`. `OffsetCommit` 9 and `OffsetFetch` 9 serve
  classic members as 8 does; a classic member sends no member epoch.

| Group bound | Default |
| --- | --- |
| Session timeout | 6 s to 30 min |
| Wait for more members when a group forms | 3 s, up to the rebalance timeout |
| Members of one group | 1,000. A new member beyond that gets error 81 |
| Groups of one `kafka-groups` partition | 65,536. A new group beyond that gets error 15 |
| Metadata of one member | 1 MiB. A join with more gets error 42 |
| Metadata and assignments of all members of one `kafka-groups` partition | 64 MiB. A join beyond that gets error 15 |
| Metadata of one committed offset | 4,096 bytes. Longer gets error 12 |
| Wait for the brokers to take a `kafka-groups` record, and again to confirm it | 15 s each. Past it the request gets error 15; the record may still land |
| Records of one `kafka-groups` partition | An eighth of its `max_bytes`, 8 MiB for 64 MiB. A new offset beyond that gets error -1 |

## Transactions

The gateways keep transactions in the topic `kafka-transactions`. Declare it in
the deployment TOML, beside the groups topic. Without it the gateway refuses
transactional producers and says so at start. Kafka clients cannot list, read,
or write it.

```toml
[topics.kafka-transactions]
partitions = 16
segment_bytes = 67_108_864       # 64 MiB
max_append_bytes = 1_048_576     # 1 MiB

[topics.kafka-transactions.retention]
max_bytes = 536_870_912          # 512 MiB: 8 segments
```

- What a transaction sends is stored in this topic first. `EndTxn` with a commit
  has the gateway write it to its topics and commit the offsets, and is answered
  once all of that is stored. An aborted transaction never reaches a topic.
- The gateway keeps what transactions of up to 256 KiB sent in memory until their
  commit, 16 MiB of all together. It reads others from this topic again.
- So no reader sees a record of an open or aborted transaction, native readers
  included, and none has to wait for open transactions. A consumer needs no
  `isolation.level`.
- Each transactional record is written twice. It becomes visible at the commit,
  not when it was sent, so its offset is not known before: Produce answers with
  offset -1.
- A transaction that lacks a record its producer numbered can only be aborted:
  `EndTxn` with a commit answers error 48 then.
- A commit takes longer the more the transaction sent. Kafka clients wait
  `max.block.ms` (60 s) for it and then ask again.
- `max_bytes` holds what is sent within transactions, committed or not. One whose
  first record has half of it behind it in the partition is aborted. Give it at
  least twice of what all transactions of a partition send in the time that the
  longest is open.
- A transactional ID's coordinator is the gateway beside the leader of its
  partition of `kafka-transactions`. When the leader moves, the gateway beside
  the new one goes on with its transactions, also one that was half-way to its
  topics. It first reads all of the partition, as after a restart, and has
  clients wait until then: about 2 s for each GiB on a fast disk.
- A new producer with an ID fences the one before: its requests answer error 90,
  or 47 in older versions, and what it still sends is ignored.
- On topics with deduplication each record of a transaction is stored once, also
  when the coordinator moves during the commit. On others some can be stored
  twice then.
- Topics that were deleted before the commit are left out of it. A topic made
  again under the same name gets the records.
- Transactions of KIP-890, where a client leaves out `AddPartitionsToTxn`, are not
  offered. Kafka 4 clients use the older ones then.
- [doc/KAFKA.md](https://github.com/paddor/ozzy/blob/main/doc/KAFKA.md#transactions-topic) owns the records.

| Transaction bound | Default |
| --- | --- |
| Timeout a producer may ask for | 15 min. More answers error 50 |
| Transactional IDs of one `kafka-transactions` partition | 65,536. A new one beyond that gets error 15 |
| Time an ID is kept without transactions | 7 days |
| Wait for a decision, or for the end of the ID's last transaction | 5 s. Past it the request gets error 51, and the client asks again |
| Transactions brought to their topics at once | 32 |
| Record bytes | 1 MiB less the staged record's header: the names of its ID and topic, and 28 bytes |

## Clients

`scripts/check-kafka.sh` runs these clients against gateways beside real
brokers over TCP, with one broker and with three, and the topics of groups and
transactions. Each one:

- produces with no codec, gzip, snappy, LZ4, and Zstd
- reads every partition from its start without a consumer group
- reads its records again as a consumer group, one member after another:
  the first reads half and commits, the second resumes at the commit
- checks the group and its offsets with its admin client, then deletes
  one offset and the group (all but franz-go; librdkafka's Python
  binding deletes no offsets)
- Java and librdkafka also check the group's lag as monitoring tools work
  it out: the admin client's latest offsets less the commits
- checks the topic's `cleanup.policy` and `segment.bytes` through
  `DescribeConfigs`
- creates a topic of two partitions with `retention.ms`, checks that a
  second create answers error 36 and that Metadata lists it, changes its
  retention, gives it two more partitions (all but franz-go), then deletes it.
  franz-go also produces to it, reads it back, and deletes it by ID
- uses transactions: an aborted one never shows, three committed ones do once
  and in order, with the offsets that they commit, and a second producer with
  the ID fences the first. franz-go instead copies its records to another topic
  as a group member, commits how far it read with them, and aborts once
- through `DescribeCluster`, franz-go checks the gateways and cluster ID
  against Metadata, and franz-go and Java check that the controller is
  one of the gateways (librdkafka answers its cluster call from Metadata)

A fault run with three brokers has two franz-go members share a group:

- one member is killed with SIGKILL; the other takes its partitions once
  the 6 s session timeout passes, about 6.5 s after the kill
- the broker beside the group's coordinator stops; the next leader's
  gateway takes the group over and answers with the same commits about
  1.2 s later, and every new record is read within about 1.6 s,
  partition failover included
- the other member commits and leaves; a fresh one resumes at the
  commits
- every record is read, and the coordinator moved
- all through the takeover, an idempotent producer writes to a topic
  with deduplication; a read of that topic finds each of its records
  exactly once

The same run with one broker restarts the gateway instead: the new one
loads the group from the groups topic, stays its coordinator, and serves
new records within about 0.3 s. Without deduplication the producer's
retries through the restart store some records twice. There the kill
takes about 10 s to move partitions: the member keeps its own, and
franz-go adds the new ones only once its held Fetch for the old ones
ends, after `FetchMaxWait` (5 s).

A gateway whose broker stopped answers from memory until it sees the
group's partition move, so the check waits for `FindCoordinator` to name
the new gateway.

| Client | Version | Notes |
| --- | --- | --- |
| Java `kafka-clients` | 4.4.0 | 3.6.1 also checked by hand |
| franz-go | 1.22.4 | |
| Sarama | 1.62.0 | Default protocol version |
| kafka-python | 3.0.13 | |
| librdkafka | 2.16.0, through confluent-kafka 2.16.2 | |

- librdkafka compresses with LZ4 only when the broker answers
  `FindCoordinator`. Without a groups topic, it sends LZ4 batches
  uncompressed.
- A librdkafka consumer needs a `group.id` even when it assigns its own
  partitions. Without commits, it works without groups.
- A group's first rebalance waits 3 s for more members, as Kafka's
  `group.initial.rebalance.delay.ms` does.

## Bounds

| Bound | Default |
| --- | --- |
| Connections served at once | 1,024. Further clients wait in the listen queue |
| Request bytes | 4 MiB, checked before the request is read |
| Request bytes held by all connections | 64 MiB. A request beyond that waits unread |
| Topics or resources named by one Metadata, `CreateTopics`, `CreatePartitions`, `DeleteTopics`, or configs request | 1,024 |
| Admin requests waiting at once | 64. One beyond that answers error 7 |
| Partitions of created topics one gateway routes | `max_partitions` of `[runtime_topics]` at once. A deleted topic gives its room back, and so does one whose name another topic took |
| Partitions named by one Produce, Fetch, or `ListOffsets` request | 1,024 |
| Requests one connection works on at once | 8. A connection reads no more until one is answered |
| Decoded batch bytes held until confirmed | 64 MiB, plus a fixed cost per record. A batch beyond that waits |
| Partitions of topics with an open writer | As many as the deployment has room for. The writer unused the longest closes for the next |
| Partition readers of one gateway | 1,024. A Fetch that gets none answers error 6 |
| Partition readers of one connection | 1,024. The one used least recently closes for the next |
| Time a reader stays open while no Fetch names it | 60 s |
| Record bytes of one Fetch answer | 8 MiB, less when the Fetch asks for less |
| Time without a completed request | 10 minutes, then the connection closes |
| Time to write one answer | 30 s, then the connection closes and frees the answer's bytes |

- With several workers, each takes an even share of the connections, the
  request bytes held, the decoded batch bytes, and the partition readers.
  Each opens writers of its own, so a topic has one writer per worker.

- A connection works on several requests at once and answers them in
  order. It reads the next request once the records of the one before
  are admitted, so records keep their order, and once a Fetch before it
  is answered. A producer with 5 requests
  in flight (the Kafka default) gets about twice the rate of one at a
  time.
- No length in a request is trusted. A count must fit the bytes that
  follow it, so a request's size bounds what reading it allocates.
