# Protocol

This page defines the Ozzy wire protocol: socket planes, exact bytes, commands,
sessions, and errors. It is for SDK, broker, and tool authors. Terms are defined
in [Overview](OVERVIEW.md#terms).

Ozzy commands are ordinary OMQ messages. OMQ routing frames sit outside the
Ozzy frames. Transport receipt is never record confirmation.

## Socket planes

| Socket | Carries |
| --- | --- |
| Control PEER | HELLO/WELCOME, NACK, topic lookup, routing watches, producer open, APPENDED, subscription control and ACK, progress, groups |
| Data PEER | APPEND, RECORDS replay |
| Reader PUB | RECORDS_PUB |
| Broker PEER | HELLO/WELCOME, replica control, CLOCK_SAMPLE, BEAT; PREPARE_FLOW, OPS, and SNAPSHOT_CHUNK on [repair connections](REPLICATION.md#receipt-and-repair) |
| Follower PUB | PREPARE_PUB |
| Admin PEER | [Admin console](#admin-console) requests and replies, outside the envelope |

- An SDK opens one control and one data PEER socket for all brokers, and
  another pair per [further owner](RUNTIME.md#threads-and-owners); partitions
  add no sockets. A pair shares one identity and one session per broker, with
  separate capacity. Data connections never negotiate a session.
- Two brokers have one connection for control, which holds their session. The
  broker with the lower node ID dials it. Repair comes only over connections of
  its own, which share that session.
- There is no wire credit or grant. A full receiver pauses its exact source.
  [Runtime](RUNTIME.md) says when a full reader gives up its replay instead.
- `lz4+tcp://` and `zstd+tcp://` change only the transport.
  [Runtime](RUNTIME.md#deployment-configuration) owns their configuration.

## Topic and routing contract

- A topic binds an immutable ID, partition order, XXH3-64 seed, limits, and
  per-partition group, configuration epoch, incarnation, and policy. Topic
  config `partitions` sets the partition count (default 16).
- A topic [created at run time](RUNTIME.md#runtime-topics) can get more
  partitions, never fewer. The ones it had keep their numbers and records. Keys
  then go to other partitions: records of one key from before and after are in no
  order, and a retry of a record that already has a partition stays there.
- Keyed routing is `XXH3-64(key, seed) % count`. Keyless placement is sticky
  for one SDK batch target of bytes, then moves to another partition at
  random. It starts at the partition the producer ID routes to as a key. An
  explicit numeric partition bypasses both choices; an unknown number fails
  locally before admission, without fallback.
  Routing precedes sequencing; retries keep the partition across leader changes.
- One APPEND carries one producer, epoch, and partition. Producers share
  partition offsets but keep independent sequences.
- HELLO establishes a broker link, not partition ownership. Groups have one
  broker (local durable) or exactly three. Shard IDs never reach the wire.
- Wrong-leader replies are scoped hints. Brokers do not forward SDK APPENDs.
- Topics come from the deployment or are
  [created at run time](RUNTIME.md#runtime-topics). A client looks up a topic by
  its name. The set of brokers never changes while they run. No command lists
  topics to clients.

## Envelope and primitive encoding

Full commands have three frames after OMQ routing frames:
`[64-byte envelope] [metadata] [payload]`. Empty frames remain present.

| Offset | Width | Envelope field |
| ---: | ---: | --- |
| 0 | 4 | Magic `OZY` followed by zero |
| 4 | 1 | [Protocol version](#versions), `1` |
| 5 | 1 | Opcode |
| 6 | 2 | Flags; bit 0 response, others zero |
| 8 | 16 | Request ID; zero only for uncorrelated notifications |
| 24 | 16 | Sender node ID |
| 40 | 16 | Negotiated link session ID; zero for HELLO, PREPARE_PUB, and RECORDS_PUB |
| 56 | 4 | Metadata frame length |
| 60 | 4 | Payload frame length |

- Integers are unsigned big-endian. IDs are 16-byte UUIDs; digests are 32
  bytes. `text/blob = u32 length + bytes`; text is UTF-8.
- `list<T> = u32 count + items`; `optional<T> = u8 tag (0/1) + value if
  present`. Fields appear in listed order without alignment. No JSON.
- All lengths are bounded before decoding or allocation. Unsupported versions,
  flags, tags, opcodes, overflow, malformed lengths, and trailing bytes fail.
- Sender is nonzero. A response needs a request ID. Only HELLO, PREPARE_PUB,
  and RECORDS_PUB omit the session, and a broker's answer to another
  [version](#versions); the two publications also omit the request ID.
- OMQ routing label: a node ID with a leading zero byte uses `0x01 || node_id`
  (17 bytes); others use their 16 bytes. Only canonical labels are accepted.

## Versions

The protocol version is a number of its own, `ozzy_proto::VERSION`. It changes only
when programs of two releases could misread each other, so most releases keep it.

| Protocol version | Releases |
| ---: | --- |
| 1 | 0.18.0 and later |

0.17.1 and older say 1 too, but have other layouts. Never mix them with later ones.

Brokers, clients, gateways, and consoles of one protocol version work together,
whatever their releases are. Nothing speaks two versions: with a new one, everything
changes at once ([upgrade](../GETTING_STARTED.md#upgrade)).

It covers everything one program writes and another one reads:

- every message in this document, and who may send it when;
- the operations in the logs, which brokers copy from each other;
- the state of a partition in a checkpoint, which a broker may take from another one;
- the entries of the catalog;
- the Kafka gateway's own records ([Kafka](KAFKA.md)).

Raise it, once per release, when a program of an earlier release with the same
version could not read something, or would take it for something else. What a program
never gets unasked needs no new version, such as a new admin request.

- `samples::messages` fails when the bytes of a message differ from those of a
  release with the same version, or when there is a new one. It cannot see a new
  meaning of the same bytes, or the gateway's records.
- The files that one broker keeps to itself have versions of their own. The
  [samples](../ozzy-sim/samples/README.md) show that a release opens the stores of
  earlier ones, whatever their protocol version.

Programs of two versions tell each other, and this part stays as it is in every
version: a HELLO has three frames, and its envelope has the magic, the version, the
opcode, the request ID, and the sender where they are today. A broker answers a HELLO
of another version with the envelope of a NACK in its own version: same request ID,
no session, no metadata, and no payload. It logs that once a minute and counts each
as `version_refusal`.

- A client whose brokers all answer that ends with an error that names both
  versions.
- A broker goes on without the other one, and both log it.
- The admin console asks for the [version](#admin-console) first.

## Handshake and sessions

HELLO metadata is `instance_id:u128, hello_nonce:u128, properties`, both
nonzero. HELLO has a request ID, no session, no response flag, and no payload.
WELCOME is the correlated response: it carries the responder's own
`instance_id`, echoes `hello_nonce`, and sets a fresh nonzero session in its
envelope. Later traffic uses that session.

Properties are `u8 ASCII-name length, name, u32 value length, value`, with no
outer count. At most 32 properties; case-insensitive duplicates fail; unknown
names are ignored. All listed properties except `superseded-hello` are
required.

| Property | Value encoding |
| --- | --- |
| `versions` | `u32` count + `u8` majors; must include 1; WELCOME selects exactly 1 |
| `capabilities` | `u32` count + strictly ascending `u16` IDs, at most 64 |
| `required-capabilities` | Same encoding; selected set must contain all |
| `max-metadata-bytes` | `u32`, at least 512 |
| `max-payload-bytes` | `u32` |
| `max-record-bytes` | `u32`, total payload across one record's parts |
| `max-batch-records` | `u32` |
| `max-payload-parts` | `u32` |
| `roles` | `u32` bit set, bits 0..4: producer, consumer, owner, replica, directory |
| `superseded-hello` | `u128`, WELCOME only |
| `store-origin` | `u128`, nonzero, optional; a broker names the stores it serves |
| `store-replacement` | `u8` 1, or one to seven nonzero `u128`; optional, only with `store-origin`; the broker lost stores |

- Receive bounds are nonzero and directional; each side advertises its own.
- Roles are nonzero and advertise behavior, not authorization.
- The selected set is the intersection and must hold every capability either
  side requires. WELCOME's `capabilities` is the selected set.
- IDs above 14 are ignored in `capabilities` and fail in
  `required-capabilities`.
- `store-replacement` of `u8` 1 says that the broker lost every store. A list
  comes from one that kept some: the origins it had with these since it began
  to replace the others. Whoever recorded another origin of it links it only
  in the first case, or if the list names the recorded one. See
  [replacing a broker](REPLICATION.md#replacing-a-broker).

| Capability | Meaning |
| ---: | --- |
| 1 | Owner append |
| 2 | Confirmed progress |
| 3 | Durable inbox |
| 4 | Durable VSR |
| 6 | Snapshot transfer |
| 7 | Directory state |
| 8 | Consumer-group membership and source activation; requires 12 |
| 9 | Replica receipt flow |
| 10 | Owner authority hints |
| 11 | Reader delivery/volatile progress |
| 12 | Durable consumer progress; requires 11 |
| 13 | Streaming append; requires 1 |

- Capabilities 5 and 14 are unassigned. Brokers advertise 1, 8, 10, 11, 12,
  and 13 and require none; the other IDs have no implementation.
- Brokers accept APPEND only on links that selected 13. Group-aware writers
  also require 10. Reader-only links need no writer capabilities.

Link rules:

- States: `Disconnected -> Negotiating -> Established -> Closing`.
- An identical HELLO reuses its session. A newer nonce from the same instance
  gets a new session; older nonces are dropped.
- Simultaneous HELLO: the lower node ID wins. WELCOME may name the abandoned
  nonce in `superseded-hello`.
- START_VIEW_CHANGE, DO_VIEW_CHANGE, and RECOVERY of one partition arrive in
  the order they were sent within a session, or not at all. There is no order
  between them and data or receipts, nor between two sessions.
  [Recovery](REPLICATION.md#nonvoting-recovery) relies on the first.
- Replacement drops correlation and subscriptions; the client renegotiates and
  resubscribes. Retry identities survive.
- Unknown, pre-handshake, and stale-session packets are dropped. Malformed
  requests on an established link get a typed NACK where possible.
- Negotiation is not authentication. Cancellation stops observation, not
  admitted work.

## Common records

| Type | Ordered fields |
| --- | --- |
| Authority | group_id:u128, config_epoch:u64, view:u64 |
| Partition | incarnation:u128 |
| AppendKey | producer_id:u128, producer_epoch:u64, first_sequence:u64 |
| Position | optional<u64> |
| OpPosition | op:u64, digest:32 bytes |

- Operations start at 1; genesis is op 0 with zero digest. Partition offsets
  start at 0. `u64::MAX` is not an admissible operation position.
- Policy IDs: 1 local durable, 2 disk quorum. Other values fail. Group
  configuration fixes the policy; requests cannot weaken it.

`Records = count:u32 + descriptors`. Descriptor:
`message_id:u128, part_count:u32, lengths:u32[part_count]`.

- Each record has at least one part. The payload concatenates parts exactly;
  empty parts remain distinct.
- Single records are never compressed by themselves, only whole payloads: the
  message says with which codec.

## Command allocation

| Opcodes (hex) | Commands in ascending order |
| --- | --- |
| `01..02` | HELLO, WELCOME |
| `10..15` | APPEND, APPENDED, unassigned, unassigned, OPEN_PRODUCER, PRODUCER_OPENED |
| `20..28` | SUBSCRIBE, SUBSCRIBED, RECORDS, ACK, PROGRESS_COMMIT, PROGRESS_COMMITTED, unassigned, UNSUBSCRIBE, UNSUBSCRIBED |
| `30..3d` | REPLICA_OPEN, REPLICA_STATE, unassigned, PREPARE_OK, COMMIT, START_VIEW_CHANGE, DO_VIEW_CHANGE, START_VIEW, RECOVERY, RECOVERY_STATE, FETCH_OPS, OPS, SNAPSHOT_BEGIN, SNAPSHOT_CHUNK |
| `40..43` | STATE_SNAPSHOT_REQUEST, STATE_SNAPSHOT, STATE_UPDATE, STATE_RESYNC |
| `50..5a` | EXIT_VIEW, PREPARE_FLOW, PREPARE_PUB, RECORDS_PUB, unassigned, HISTORY_RETIRED, CLOCK_SAMPLE, REST, REST_OK, BEAT, HISTORY_PENDING |
| `60..67` | GROUP_JOIN, GROUP_JOINED, GROUP_ASSIGN, GROUP_ASSIGNED, GROUP_INSPECT, GROUP_INSPECTED, GROUP_DELETE, GROUP_DELETED |
| `7f` | NACK |

- Unknown opcodes fail. Wire major 1 is the sole decoder. Only negotiated
  command families are usable.
- General directory revision and update services are reserved.

## Topic lookup

STATE_SNAPSHOT_REQUEST/STATE_SNAPSHOT tag 0 carries topic pages on control
PEER. Payload is empty. Request: tag `u8=0`, name length `u8`, ASCII name,
first partition `u32`, maximum entries `u16` (nonzero). Response, in order:

1. Tag `u8=0`, topic ID `16`, name (`u8` length + ASCII), algorithm `u8=1`,
   seed `u64`, partition count, coordinating partitions, and first partition
   `u32` each, policy `u8`, maximum delay in milliseconds `u64` (zero for a
   topic without delay), broker count `u8`.
2. Broker entries: node ID `16`, two `u16`-length UTF-8 endpoints (control
   PEER, reader PUB).
3. Entry count `u16`; contiguous entries: number `u32`, group ID `16`, config
   epoch `u64`, incarnation `16`, member count `u8`, ordered member IDs `16`
   each.

- Topic names are 1..128 bytes of `a-z`, `0-9`, `-`, `_`, `.`, starting with a
  letter or digit. A leading `_` marks a topic the brokers keep for
  themselves, such as `__catalog`. An unknown topic fails with code 18.
  A broker that still brings back its created topics after a start
  answers it as retry after backoff: the client asks that broker again
  within its request deadline.
- One broker requires policy 1; three brokers require 2. Each partition
  lists every page broker once, in the order in which they lead views.
- Endpoints use `tcp`, `lz4+tcp`, `zstd+tcp`, `ipc`, or `inproc` and are at
  most 1,024 bytes.
- Pages shrink to negotiated bounds. Clients advance by the returned count and
  compare repeated topic fields. With another ID or partition count on a later
  page, they start over.
- The coordinating partitions are the first ones, as many as the topic was created
  with. They [coordinate its consumer groups](#consumer-groups).
- Pages carry no data PEER endpoint and no shard placement. SDK configuration
  supplies data endpoints.

## Routing interests

Watch tag 1 carries session-scoped leader hints, never authority. Payload is
empty.

| Command | Metadata after tag `u8=1` | Envelope request ID |
| --- | --- | --- |
| `STATE_SNAPSHOT_REQUEST` | watch ID `16`, group count `u16`, group IDs `16` each | required request |
| `STATE_SNAPSHOT` | watch ID `16`, topic's partition count `u32`, route count `u16`, route entries | required response |
| `STATE_UPDATE` | watch ID `16`, topic's partition count `u32`, one route entry | absent notification |
| `STATE_RESYNC` | watch ID `16` | absent notification |

Route entry: group ID `16`, config epoch `u64`, incarnation `16`, member count
`u8`, ordered member IDs `16` each, view `u64`, leader ID `16` (zero unknown).

- Watch ID and config epoch are nonzero. Member counts are 1, 3, or 6; six
  defines no quorum policy.
- Views compare only within matching group, incarnation, configuration, and
  membership. Equal-view conflicting leaders fail; an unknown leader may
  become known.
- Clients use the highest view naming a leader. A newer view with no leader
  hides it only once a majority of members report newer views, because one
  copy in recovery can report a view no other broker joined. A leader that
  itself reports the view without a leader has yet to start it, so clients wait
  for its own notice instead of having their requests refused.
- The partition count is what the broker serves the topic of these groups with,
  the largest one if there are several topics, or 0 if it does not tell. When a
  topic gets more, the broker repeats the routes of its watched partitions. A client
  that knows of fewer looks the topic up again.
- Updates coalesce; overflow emits STATE_RESYNC. Lost notices, timeouts, or
  wrong-leader replies trigger a fresh snapshot. Replacement drops interests.

## Producer exchange

Producer commands need the producer role (else code 3). Every layout starts
with tag `u8=1`. Payload is empty except for APPEND.

| Command | Metadata |
| --- | --- |
| OPEN_PRODUCER (90 bytes) | tag, Authority, partition incarnation, producer ID, mode `u8`, expected epoch `u64` (0 absent), operation ID `16` |
| PRODUCER_OPENED (90 bytes) | tag, Authority, partition incarnation, producer ID, epoch `u64`, next sequence `u64`, retry floor `u64`, policy `u8` |
| APPEND | tag, Authority, partition incarnation, owner epoch `u64`, AppendKey, policy `u8`, payload codec `u8`, decoded payload bytes `u32`, Records |

OPEN_PRODUCER:

- Mode `0` resume returns the current session, or creates one when none is
  live: epoch 1, or one above every retired epoch on the partition. An
  expected epoch must match. Mode `1` fence requires an expected epoch and
  commits a newer one. Mode `2` create forbids an expected epoch and rejects
  existing identities.
- The leader retires a session with no open or append for the topic's
  `producer_idle_secs`, retry results included. Its later requests fail with
  code 6, like a fenced session's.
- Retries keep the operation ID. The latest transition identity survives
  checkpoints and history retirement; an older one lasts until the
  [operation floor](STORAGE.md#record-identity-and-deduplication) passes
  it. The reply follows confirmation.
- The retry floor (at most the next sequence) is the exclusive sequence below
  which exact retry results are gone. Newer epochs fence old ones.

APPEND:

- Metadata is 99 fixed bytes plus `20 + 4*part_count` per descriptor.
- IDs, epochs, and message IDs are nonzero. Count is nonzero; sequence and
  offset exclusive ends must fit `u64`.
- Descriptors are raw. Codec 0 payload equals the decoded bytes. Codec 1 is
  one nonempty raw LZ4 block. Codec 2 is one dictionary-free Zstd frame.
  Both cover all parts and must produce exactly the declared byte count.
- Writers try LZ4 from 2 KiB and Zstd from 384 bytes, measured across the
  whole APPEND. They keep a frame when it saves bytes including the nine
  bytes of codec metadata. The leader validates LZ4 syntax without
  materializing output and Zstd by bounded decoding before admission.
  Followers, recovery, and reads check descriptors and lengths only; the
  journal checksum covers the stored bytes.
- Brokers may pack a fresh raw APPEND before canonical hashing. Retries and
  replicated canonical bodies keep their exact encoding.
- Policy must equal the partition policy (else code 2).
- Retries match on message IDs, part boundaries, and bytes. Accepted-only
  matches await confirmation; confirmed matches return original offsets;
  conflicts fail with code 8, expired history with code 9.
- Timeout or cancellation leaves the outcome unknown, including for an
  earlier successful attempt.
- Tag 2 is a scheduled APPEND: the same layout, then one due time `u64` per
  record, in absolute Unix milliseconds. Readers see its records only once
  due. The partition must enable delay and the payload must be raw (else
  code 2). A due time past acceptance plus the maximum delay fails with
  code 21; a full schedule capacity with code 10, and a batch above the
  held-record limit with code 1. A retry must repeat the tag and due
  times.

### Streaming writer profile

Capability 13 selects consecutive record-based APPEND and range confirmation.
Negotiated bounds apply. Packet boundaries imply no transaction. APPENDED has
107 metadata bytes and empty payload:

| Offset | Width | Field |
| ---: | ---: | --- |
| 0 | 1 | Group tag, 1 |
| 1 | 88 | Authority, partition, owner epoch, append key |
| 89 | 8 | Exclusive confirmed sequence end |
| 97 | 8 | First confirmed partition offset |
| 105 | 1 | Disposition: stored 0, duplicate 1, scheduled 2 |
| 106 | 1 | Achieved policy |

- A nonempty range binds one producer, epoch, partition, owner, policy, and
  disposition. It may confirm part of a request, span requests, or overlap a
  confirmed prefix; it never skips records.
- The request ID names a live APPEND holding part of the range. Clients check
  sender, session, authority, sent bounds, and the sequence-to-offset mapping.
- Duplicates return original offsets, which may repeat or move backward
  across ranges. Disposition and offset never change for a confirmed sequence.
- Scheduled ranges carry schedule sequences in the offset field. Their
  records get offsets later, at release.
- Disk quorum replies follow applied synchronized history.
- Reconnect discards correlation; unresolved records retry unchanged.
  [Runtime](RUNTIME.md#sdk-protocol-batching) owns SDK batching defaults.

### Producer resume

```mermaid
sequenceDiagram
    participant A as Application
    participant P as Producer SDK
    participant B as Broker
    A->>P: Resume saved topic/producer identity
    loop Every topic partition
        P->>B: PEER control: OPEN_PRODUCER, stable operation ID
        B-->>P: PRODUCER_OPENED: epoch, next sequence, retry floor
    end
    A->>P: Record
    P->>B: PEER data: APPEND with resumed sequence
    B-->>P: PEER control: APPENDED range
    P-->>A: Confirmed receipt
```

## Reader exchange

Capability 11 provides confirmed delivery and volatile progress. Reader
commands need the consumer role (else code 3).

- Subscription is `(id:u128, generation:u128)`, both fresh and nonzero.
- Source is tag `u8` 1, Authority, incarnation `u128`, owner_epoch `u64`.

| Command | Metadata fields |
| --- | --- |
| SUBSCRIBE | Subscription, Source, Start |
| SUBSCRIBED | Subscription, Source, resolved offset:u64, confirmed end:u64 |
| RECORDS | Subscription, Source, first offset:u64, payload codec:u8, decoded payload bytes:u32, Records |
| ACK | Subscription, Source, received:optional<u64>, processed:optional<u64> |
| UNSUBSCRIBE / UNSUBSCRIBED | Subscription, Source, resolved offset:u64, confirmed end:u64, cancel:u8 (0 subscription, 1 replay only) |

| Start tag | Selector/result |
| ---: | --- |
| 0 | Earliest retained offset |
| 1 | Current confirmed end |
| 2 | Exact offset:u64 |
| 3 | Unix append time:u64 milliseconds; lowest qualifying confirmed retained offset, else end |
| 4 | Record ID:16, duplicate policy:u8 (0 unique, 1 first retained, 2 last retained) |

- Selectors resolve once. Reconnect and repair use the next undelivered
  offset. Identical SUBSCRIBE keeps state; changes need a fresh generation.
- SUBSCRIBE starts persistent pushed replay; there is no READ/FETCH. RECORDS
  is an uncorrelated notification of whole contiguous records through applied
  confirmation. Every delivery checks session, generation, and source.
- RECORDS uses APPEND's outer codec, or codec 3: several batches one after the
  other, each as `codec:u8, encoded bytes:u32, decoded bytes:u32` and then its
  encoded bytes, with codec 0 to 2. The descriptors cover all of them, and the
  decoded sizes add up to the declared one. APPEND refuses codec 3.
- A stored block of 16 KiB or more goes alone and unchanged. Smaller ones that
  wait share a message with codec 3, also unchanged. Partial or packet-limited
  reads send raw records.
- Missing or reordered replay opens a fresh generation. Retention and oversize
  errors are explicit; records are never split or skipped.
- ACK positions are inclusive, volatile, and processed <= received. ACK is an
  uncorrelated notification or a correlated request the broker echoes. It
  grants no capacity, write confirmation, or durable progress. A correlated
  ACK of an unknown or replaced subscription gets code 15; one past the
  delivered records gets code 7.

### Consumer history selection

```mermaid
sequenceDiagram
    participant A as Application
    participant C as Consumer SDK
    participant B as Broker
    A->>C: Earliest/latest, offset, timestamp, or record ID
    C->>B: PEER control: SUBSCRIBE with selector
    B-->>C: PEER control: SUBSCRIBED with resolved offset and confirmed end
    B-->>C: PEER data: RECORDS replay
    B-->>C: Reader PUB: RECORDS_PUB live records
    C-->>A: Ordered records per partition
    C->>B: PEER control: SUBSCRIBE to repair a live gap
    Note over C,B: Repair starts at the next undelivered offset
```

### Durable consumer progress

Capability 12 uses correlated control requests on the source link and needs a
current source assignment.

| Command | Metadata after source tag `u8=1` | Payload |
| --- | --- | --- |
| PROGRESS_COMMIT | Authority, partition incarnation, consumer group ID, member ID, assignment epoch:u64, policy:u8, cursor tag:u8, cursor:u64 | Empty |
| PROGRESS_COMMITTED | Same identity/policy fields, cursor:u64, retained floor:u64, confirmed end:u64 | Empty |

- Metadata is 99/114 bytes. IDs and assignment epochs are nonzero.
- Queries use tag/value `0/0`. Updates use tag `1` and an exclusive cursor,
  including zero.
- Member, epoch, authority, and policy are fenced before admission. Updates
  cannot exceed the confirmed record end.
- Covered retries wait for their accepted prefix without appending. Queries
  read confirmed state.
- Resuming below retained history fails with code 9 and detail
  `cursor:u64, retained floor:u64`. A covered update may confirm a cursor
  below the floor; that does not claim the history is replayable.
- Confirmation proves the source policy boundary, never exactly-once
  application processing.

### Consumer groups

Capability 8 adds membership and activation. All group commands are
correlated control requests with empty payloads. IDs are nonzero unless
stated.

| Command | Metadata bytes | Metadata after source tag `u8=1` |
| --- | --- | --- |
| GROUP_JOIN | 112 + name + 32/owned | Authority, coordinator incarnation, name (`u8` length, UTF-8), member ID, join ID, group ID, mode `u8`, start selector, owned list |
| GROUP_JOINED | 78 + 46/target | Authority, coordinator incarnation, group ID, revision `u64`, status `u8`, target list |
| GROUP_ASSIGN | 100 | Authority, source incarnation, group ID, member ID, plan revision `u64`, start selector, reset `u8`, policy `u8` |
| GROUP_ASSIGNED | 122 | Authority, source incarnation, group ID, member ID, epoch `u64`, plan revision `u64`, cursor `u64`, retained floor `u64`, confirmed end `u64`, policy `u8` |
| GROUP_INSPECT | 50 + name | Authority, coordinator incarnation, name |
| GROUP_INSPECTED | 90 + 48/member + 44/target | Authority, coordinator incarnation, group ID, revision `u64`, start selector, member list, target list |
| GROUP_DELETE | 66 + name | Authority, coordinator incarnation, group ID, name |
| GROUP_DELETED | 66 | Authority, coordinator incarnation, group ID, status `u8` |

- Names are 1..255 bytes. Lists are a `u32` count plus entries:
  - Owned (at most 1,024): partition incarnation, plan revision, epoch.
  - Joined target (at most 1,024): partition incarnation, number `u32`, plan
    revision, activatable `u8`, added `u8`, prior member ID or zero.
  - Inspected member (at most 256): member, node, and join IDs.
  - Inspected target: partition incarnation, number `u32`, plan revision,
    member ID or zero.
- Join modes: `0` heartbeat, `1` join, `2` leave.
- Start selector (9 bytes): tag `0` earliest, `1` latest, or `2` plus an exact
  offset `u64`. It applies only to a source without persisted progress and is
  fixed at group creation. That of a reset applies in any case.
- Join group ID: the incarnation the instance first joined, or zero.
- Joined status: `0` member (targets follow); `1` joining, `2` unknown, `3`
  deleted (no targets). A zero group ID appears only while the group is being
  created or after deletion.
- Deleted status: `0` this request retired the incarnation, `1` already gone.

Rules:

- A group belongs to one topic. Its coordinator is partition
  `XXH3-64(name, topic seed) % coordinating partitions`, whose journal holds
  membership and plans. Replies follow the coordinator or source confirmation
  boundary.
- A group reads the partitions its topic got after the group was created from
  their first record, whatever its start selector says. Their targets are marked
  added. A member that does not know one of them yet looks the topic up again and
  sends heartbeats meanwhile.
- Members join on the coordinator leader, then relay each committed target to
  its source leader with GROUP_ASSIGN. The source allocates the epoch,
  captures the resume cursor, and fences older revisions.
- A later join of the same member ID fences the earlier instance. A
  coordinator that no longer holds the join's group ID replies status `3`.
- A target is activatable once every older owner released it, left, timed
  out, or passed the drain deadline. The owner can be older than the prior
  member when a target moves again before it activates. A new coordinator
  leader treats each member's ownership as unknown until its report or a
  full drain deadline.
- A repeated plan revision returns the original epoch and cursor. Older
  revisions and fenced joins fail with code 6; a different owner for the same
  revision with code 8; a creation offset outside confirmed retained history
  with code 7.
- A zero member ID revokes the source. Deletion revokes at plan revision
  `u64::MAX`, fencing every plan, epoch, and progress update of that
  incarnation.
- A reset is a revocation that also moves the group's progress to its start
  selector, backward or forward within confirmed retained history. It needs a
  plan revision after that of the last owner, and may repeat it while nobody
  owns the source. The next owner's plan is later still, so a reset never
  passes an activation. Clients take the group's revision once it has no
  members, which the last one to leave advanced, and reset every source or one.
- GROUP_INSPECT reads the committed image; an unknown name yields a zero group
  ID, revision zero, and empty lists.
- GROUP_DELETE retires the incarnation if the name still holds it; a plan or
  deletion in flight fails with code 10. Clients revoke every source first.
- A coordinator tracks at most 65,536 groups at once and commits at most
  as many. A GROUP_JOIN that would start another fails with code 10, retry
  after backoff.
- A member may own every partition of the topic. A GROUP_JOIN from a client whose
  metadata limit cannot hold a GROUP_JOINED with all of them fails with code 1,
  permanently.

### Live reader publication

| Frame | Contents |
| --- | --- |
| 0 | Topic: group ID (16 bytes), then partition incarnation (16 bytes) |
| 1 | `RECORDS_PUB` (`0x53`) envelope, no link session or request ID |
| 2 | Source, first offset:u64, payload codec:u8, decoded payload bytes:u32, record descriptors |
| 3 | Packed raw payload, one exact producer LZ4 block or Zstd frame, or batches (codec 3 of RECORDS) |

- RECORDS_PUB is RECORDS without Subscription. Only group sources (tag 1)
  publish, including single-broker durable.
- Confirmed applied records are published once, in offset order.
- The reader PUB admits a SUBSCRIBE only for an exact 32-byte topic whose
  partition holds a subscription of the SUB's node, its routing identity.
  Bare group and empty prefixes are refused. The broker grants the topic
  before it replies SUBSCRIBED, so readers subscribe after that reply.
- In a deployment with keys, CURVE proves the node. Without, it is a claim: any
  peer that knows a subscribed node ID can make it.
- An admitted SUB receives the topic until it cancels, disconnects, or its
  node's subscription ends. A connection that still holds the topic at two
  checks a second apart is closed; its SUB reconnects and admission checks
  the replayed SUBSCRIBEs. When the rights behind the node change, the
  connection closes at once.
- A reader that goes live cancels only its replay stream. Its node keeps the
  grant until it cancels the subscription, its link session ends, or a view
  change fences the partition's subscriptions. Live readers count toward the
  partition's subscription bound. A topic whose partition incarnation ended here is
  never published again, so holding it costs nothing.

| State | Delivers | Replay subscription |
| --- | --- | --- |
| Replay | SUBSCRIBE at the next offset, bounded replay | Open |
| Live | Publications only | Canceled with UNSUBSCRIBE, replay only |

- A publication covering the next offset ends replay and drops overlap. A
  later one is held while PEER repairs the gap. Quiet loss returns to replay.
- SUBSCRIBED carries the confirmed end when the start resolved; replay
  delivers at least up to it. A replay quiet short of it, or of a held
  publication, is replaced by a SUBSCRIBE of a new generation from the next
  offset.
- Every source is validated against SUBSCRIBED. A newer source discards held
  state and reopens; an older one is dropped. Expired repair returns NACK 14.

## Replica exchange

Replica metadata starts with 80 bytes: Authority, voter ID `u128`,
configuration digest `32`. The authenticated peer, envelope sender, embedded
voter, session, and configuration must match. Decoding grants no trust.

| Command | Metadata bytes | Fields after common replica prefix |
| --- | ---: | --- |
| REPLICA_OPEN | 120 | Accepted tail `OpPosition`; nonzero request ID in envelope |
| REPLICA_STATE | 204 | Receive epoch `u128`, revision `u64`, base/received `OpPosition`, received body bytes `u64`, repair limit `u64`, compact handle `u32` |
| PREPARE_PUB | 164 + 86*N | First op, predecessor digest, commit position, list of canonical operation descriptors |
| PREPARE_FLOW | 180 + 86*N | Receive epoch `u128`, then the same fields as PREPARE_PUB |
| OPS | 196 + 86*N | Source descriptor, predecessor op position, list of canonical operation descriptors |
| PREPARE_OK | 120 | Contiguous durable op position |
| COMMIT | 120 | Committed op position |
| REST | 132 | Committed op position, sender's [beat source](#beats) `u32`, its epoch `u64` |
| REST_OK | 132 | Contiguous durable op position, sender's beat source `u32`, its epoch `u64` |
| EXIT_VIEW | 80 | View to leave in Authority: the sender's current view, or an older view it left, answering a peer's request; volatile suspicion, no additional fields |
| START_VIEW_CHANGE | 80 | Proposed view in Authority; no additional fields |
| DO_VIEW_CHANGE | 184 | Frozen writer generation `u128`, last normal view `u64`, accepted end, commit floor |
| START_VIEW | 176 | Installed writer generation `u128`, selected accepted end, commit floor |
| RECOVERY | 97 | Fresh recovery-attempt nonce `u128`, nonvoting `u8` (0 a copy that still votes, 1 nonvoting copy, 2 nonvoting newcomer of an [expansion](REPLICATION.md#expanding-a-single-broker)); correlated request ID in envelope |
| RECOVERY_STATE | 97, 194, or 350 | Echoed nonce `u128`, primary tag `u8`; if primary: writer generation `u128`, accepted and commit `OpPosition` |
| FETCH_OPS | 200 | Source descriptor, predecessor op position, maximum operations `u32`, maximum canonical body bytes `u32` |

PREPARE_FLOW, PREPARE_PUB, and OPS payloads concatenate canonical
bodies; all other replica payloads are empty. Descriptor (86 bytes):
`op:u64, original_view:u64, kind:u16, canonical_body_bytes:u32, body_digest:32, op_digest:32`.

- Operations chain consecutively by number and digest. Original views survive
  new-view forwarding. The canonical schema matches disk, not its padding.
- The receiver's operation limit bounds each PREPARE or OPS, independent of
  record count.
- PREPARE variants, PREPARE_OK, COMMIT, REST, REST_OK, EXIT_VIEW, and election
  commands are uncorrelated. PREPARE_OK is cumulative.
- REST is a COMMIT and REST_OK a PREPARE_OK that also name the sender's
  [beat source](#beats). See [rest](REPLICATION.md#rest).
- Election generations are nonzero `u128` incarnations. Proposed views exceed
  the last normal view; commits never pass or conflict with accepted history.
- [Replication](REPLICATION.md) owns voting, election, and
  [repair](REPLICATION.md#receipt-and-repair) rules.

### Live replica publication

| Frame | Contents |
| --- | --- |
| 0 | Group ID (16 bytes), the common SUB topic |
| 1 | `PREPARE_PUB` (`0x52`) envelope, no link session or request ID |
| 2 | PREPARE_PUB metadata, including leader view and configuration digest |
| 3 | Shared canonical operation bodies |

- One publication reaches both followers without recipient masks or credits.
- The follower PUB admits only SUBs whose routing identity is a configured
  peer broker, for any prefix.
- Publisher, leader, view, group, and configuration checks precede hashing.
  Only contiguous suffixes are admitted; gaps drop. Receipt never votes.

### Receipt and repair flow

Brokers do not negotiate capability 9.

| REPLICA_STATE field | Offset / size |
| --- | --- |
| Receive epoch | 80 / 16 |
| Revision | 96 / 8 |
| Base / received OpPosition | 104 / 40; 144 / 40 |
| Cumulative body bytes | 184 / 8 |
| Repair ceiling (`u64::MAX` absent) | 192 / 8 |

- Epoch and revision are nonzero. Correlated replies echo the probe;
  same-epoch unsolicited reports are uncorrelated. Same-epoch counters never
  retract or wrap. The ceiling grants no capacity or history.
- PREPARE_FLOW receivers check their locally issued epoch before hashing.

History source is `voter_id:u128, writer_generation:u128, accepted:OpPosition`.

- FETCH_OPS is correlated. OPS echoes the request ID with the response flag,
  comes from that source, and matches scope, session, predecessor, and limits.
- Nonzero count and byte limits are ceilings. Empty responses and requests at
  or beyond the tail fail.
- A history lookup starts at the prefix it expects. A source that does not
  hold that predecessor answers HISTORY_RETIRED with its retained boundary,
  possibly genesis, and the lookup rescans from there.
- The leader of the view answers from its log for each of its incarnations in
  that view, if the log holds the accepted position that the source names.
- A request may name an end that the log does not hold, or take less than the
  next operation. It gets no answer and never stops the source.
- Verified transfer is neither installation nor commit.

### Lost-state recovery

RECOVERY_STATE echoes request ID and nonce under the responder's normal view.
Who answers depends on the nonvoting byte of the RECOVERY:

- 1 or 2, a copy without a vote: the view is a hint. Only active normal voters
  answer. A voter in an election treats the request from that view's primary as
  suspicion of the view.
- 0, a voter that wants the checkpoint of its own view's primary: only the
  primary of exactly the scope it names answers, once it installed that view,
  whether active or not. The request is no suspicion.

| RECOVERY_STATE field | Offset / size |
| --- | --- |
| Nonce | 80 / 16 |
| Primary tag | 96 / 1 (0 backup, 1 primary) |
| Primary generation | 97 / 16 |
| Accepted / commit positions | 113 / 40; 153 / 40 |
| Checkpoint presence | 193 / 1 |
| Optional checkpoint | Predecessor/position 40 each, schema/state digests 32 each, length 8, chunk bound 4 |

- Backup metadata ends at 97; primary at 194, or 350 with a checkpoint.
- An active primary's answer to a voter has its commit position as the accepted
  position.
- The nonce survives reconnect; request and session fences change.
- Replication owns how [recovery](REPLICATION.md#nonvoting-recovery) uses this
  evidence, and what a primary
  [offers a voter](REPLICATION.md#checkpoint-for-a-voter).

### Checkpoint state transfer

- SNAPSHOT_BEGIN/SNAPSHOT_CHUNK use 180 metadata bytes: common prefix, nonce
  `16`, exact source `72`, offset `u64`, byte bound `u32`.
- SNAPSHOT_BEGIN is the correlated request on control PEER. SNAPSHOT_CHUNK is
  the response on data PEER with a nonempty payload within the bound.
- Session, request, source, nonce, and next offset all match. State stays
  private until schema, digest, and original anchor validate.
- HISTORY_RETIRED (`0x55`) is uncorrelated, with 137 metadata bytes and empty
  payload: common prefix, fence tag `u8` (0 receive epoch, 1 fetch ID),
  receive epoch or fetch ID `16`, retained predecessor `40`. Only a fetch
  fence may name genesis. It tells a receiver that it needs a checkpoint, or a
  new receive epoch when it holds the boundary already, and tells a lookup to
  rescan from the boundary. An elected primary that cannot install from the
  boundary gives its view to the sender. It grants no authority. See
  [retained history](REPLICATION.md#retained-history).
- HISTORY_PENDING (`0x5a`) is a response on control PEER, with the common prefix
  as its only metadata and empty payload. It names a RECOVERY, SNAPSHOT_BEGIN or
  FETCH_OPS that the sender received again and has yet to pin or read for. It
  promises no answer. See
  [checkpoint for a voter](REPLICATION.md#checkpoint-for-a-voter).

### Clock samples

- CLOCK_SAMPLE (`0x56`) is uncorrelated, with 8 metadata bytes and empty payload:
  the sender's wall time in Unix milliseconds, `u64`.
- One broker sends it to another on their established session about once per
  second, and at once on a new session. Only configured brokers may send it.
- The dispatcher consumes it. It names no partition, is lossy, and grants no
  authority. See the [clock guard](REPLICATION.md#clock-guard).

### Beats

- BEAT (`0x59`) is uncorrelated, with empty payload. Its metadata lists up to
  4096 beat sources, 12 bytes each: source number `u32`, source epoch `u64`.
  A shard has 16 sources, each for a part of its partitions. A source number
  means nothing on another broker.
- One broker sends it to another on their established session every 100 ms.
  Only configured brokers may send it. It lists the sources of the shards that
  took a turn within the last 500 ms. Of a broker with more than 256 shards it
  covers the first 256; the partitions of the others keep their heartbeats.
- The dispatcher consumes it. It names no partition, is lossy, and grants no
  authority. See [rest](REPLICATION.md#rest).

## Admin console

The optional `admin` endpoint is a PEER that announces the broker's peer
identity, as the control PEER does. A client PEER learns it from the
handshake, sends one request to it, and waits for the reply with the same ID.
Replies are observations, never authority. `ozzy-tui` from the `ozzy-ui` crate
is the terminal client.

The SDK's client sends a ZMTP PING every 2 s and ends the connection after 5 s
without anything from the broker. OMQ answers the PING, so only a broker that
hangs or whose host is gone loses its client.

Without keys in the deployment, any client that connects is an admin. With them,
the client's node ID names its key, and each request needs a
[right](RUNTIME.md#rights). Without it the broker refuses.

Each message is one frame: kind `u8`, ID `u64`, body. The table names the body
of the requests that have one. Requests are at most 16 KiB. Integers are
big-endian, IDs 16 bytes, public keys 32 bytes. A string is a `u16` length plus
UTF-8; a list is a `u32` count plus items.

| Kind | Request | Reply body |
| --- | --- | --- |
| 1 | Broker | name, ID, pid `u32`, uptime ms `u64`, `max_clients` `u32`, shards `u32`, whether clients need keys, brokers (name, ID), partitions (group, topic, partition `u32`, shard `u32`) |
| 2 | Counters | uptime ms `u64`, events (name, kind `u8`: 0 count, 1 peak, 2 gauge), totals (`u64` per event), threads (name, `u64` per event) |
| 3 | Partitions | uptime ms `u64`, missing shards `u32`, topics revision `u64`, replacing `u8`, rows |
| 4 | Connections | other brokers (ID, link up `u8`), connected clients `u32`, clock paused `u8`, fresh clock offsets (ID, milliseconds `i64`, peer minus local) |
| 5 | Delete group: topic, name | deleted `u8`, then the group ID when 1 |
| 6 | Logs | entries, oldest first (broker uptime ms `u64`, level `u8`: 0 info, 1 warn, 2 error, thread, message) |
| 7 | Topics | topics revision `u64`, `max_topics` `u32`, `max_partitions` `u32`, topic rows |
| 8 | Create topic: name, partitions `u32`, policy | the new topic ID |
| 9 | Delete topic: topic ID | `u8`: 1 when the topic was there until now, 0 when it was deleted before |
| 10 | Principals | principals by name, each a version `u64` and the principal |
| 11 | Set principal: replaced `u8`, the version `u64` it replaces when 1, principal | empty |
| 12 | Remove principal: version `u64`, name | empty |
| 13 | Reset principals | empty |
| 14 | Clients | clients with a session, by ID (ID, whose key it holds, IP address, milliseconds connected `u64`, writes `u8`, reads `u8`); the two strings are empty when there is none |
| 15 | Devices | storage devices by name (name, directory, shards `u32` each, known `u8`, then the file system's bytes `u64` and those left for the broker `u64` when 1) |
| 16 | Move leader: group ID and the ID of the broker to lead it, asked of the leader | empty, as the move starts |
| 17 | Set retention: topic ID, then the seconds and the bytes to keep, each a `u8` and, when it is 1, a `u64`: 0 for no limit. A limit without a value stays as it is | empty |
| 18 | Reset group: topic, name, one partition `u8`, its number `u32` or 0 for all, start selector | found `u8`, then the partitions reset (number `u32`, offset `u64`) when 1 |
| 19 | Add partitions: topic ID, then the partition count `u32` it has from then on | empty |
| 20 | Version | protocol version `u8`, release as a string |
| 255 | none | [refusal](#refusals): kind `u8`, message |

A principal is:

| Field | Encoding |
| --- | --- |
| name, keys | string, list of keys |
| read, write, manage | a list of topic patterns each, as strings |
| groups | list of consumer group patterns, as strings |
| observe, gateway | `u8` each: 0 or 1 |
| password | `u8`: 0 for none; after 1, the iterations `u32`, the salt (16 bytes), and the stored key and server key of SCRAM-SHA-256 (32 bytes each), then of SCRAM-SHA-512 (64 bytes each) |

A partition row:

| Field | Encoding |
| --- | --- |
| group | ID |
| state | `u8`: 0 local, 1 normal, 2 electing, 3 catching up with its leader's checkpoint; 4, 5, and 6 the same, but it waits for room, for memory, or for a checkpoint it can take |
| flags | `u8`: 1 ready, 2 disk pending, 4 leader known, 8 log follows |
| view, leader | `u64`, ID (zero when unknown) |
| positions | `u64` each: accepted, committed, applied, pending operations, pending body bytes, validation cycles, reclaimed bytes, written, durable, leader commit |
| followers | list of (ID, acknowledged `u64`); a leader lists both followers, others none |
| log | only with flag 8: first offset `u64`, next offset `u64`, producers `u32`, limits, groups, cursors |

A topic row:

| Field | Encoding |
| --- | --- |
| ID, name, partitions | ID, string, `u32` |
| origin | `u8`: 0 configured, 1 created at run time |
| state | `u8`: 0 creating, 1 ready, 2 deleting |
| policy | `u64` each: retention age s, retention bytes, deduplication window ms, deduplication entries, deduplication bytes, delay maximum s, delay entries |

- A zero in a policy means the limit or feature is off.
- The topics revision changes when a created topic, a runtime log, or one
  of their partitions comes, becomes ready, or goes on the answering
  broker: ask for the broker facts and the topics again. It starts at 0
  with each broker process. `max_topics` is 0 without `[runtime_topics]`.
- Broker facts list the partitions of created topics and of `__catalog`
  beside the configured ones.
- Create topic and delete topic go through the catalog, as
  `Broker::create_topic` does. The broker picks the topic ID. The reply
  comes once the answering broker serves the topic or removed its copy,
  after other replies; the other brokers follow. A request the catalog
  cannot take is answered with an error after 30 seconds and may still take
  effect. Only created topics can be deleted. A deleted topic leaves the
  list once the answering broker removed its copy.
- A broker that was down can list a deleted topic whose name another one has by
  now. It has caught up once it answers that the topic was deleted before: a
  client that deletes by name then looks the name up again.
- Principals go through the catalog too, in a deployment whose brokers have
  keys; others answer with an error. The version is the catalog offset of the
  entry that set the principal last. A request that names another one is refused:
  list the principals and decide again. Setting what is already set succeeds.
- Positions are operation numbers. Only the log has record offsets.
- Limits are retention age ms `u64`, retention bytes `u64`, policy revision
  `u64`, segments `u32`, segment bytes `u64`, retained dedup identities
  `u64`, and the dedup identity limit `u64`. A zero limit means none; zero
  segments means the journal is being installed. Segment bytes sum the
  segment capacities, the size retention bytes limit.
- Groups are the consumer groups this partition coordinates: group ID, name,
  plan revision `u64`, members (member ID, client ID).
- Cursors are the groups reading this partition: group ID, flags `u8`
  (1 member, 2 offset), then the active member's ID and the exclusive
  committed offset `u64` when flagged.
- A partition whose journal is busy answers without its log; ask again.
- Delete group fences the group on every partition, then frees its name,
  like `BrokerLinks::delete_group`. Deleted 0 means no group has that name.
  Reset group moves a group without members, like `BrokerLinks::reset_group`.
  The reply comes when the change ends, after other replies; another change
  of a group meanwhile is refused as busy.
- Anyone who can connect may ask for the version. The SDK's client does so first on
  each connection, and sends nothing else to a broker of another
  [protocol version](#versions). This request and its reply never change. 0.18.0
  does not know it, and refuses it as invalid.
- An unknown kind is refused as invalid, with the request's ID.
- A reply the client cannot take is dropped; the client times out.
- The last thread in a counters reply, `exited`, combines ended threads.

### Refusals

A program goes by the kind of a refusal; the message is for people and may change.

| Kind | Name | Meaning |
| --- | --- | --- |
| 0 | failed | Something went wrong; a change may still take effect |
| 1 | busy | Not now; the same request may work later |
| 2 | invalid | It asks for something that cannot be |
| 3 | not allowed | The caller has no right to it |
| 4 | unknown | What it names is not there |
| 5 | exists | Something else has the name, or a changed version is there |
| 6 | full | The deployment holds as many as it may |

## Errors

Typed NACK is a correlated response with no payload. Metadata:
`code:u16, retry_class:u8, detail:blob, diagnostic:text`, 11 fixed bytes.
Retry classes: 1 permanent, 2 backoff, 4 authority refresh, 5 unknown
outcome; 3 is unassigned. Each NACK carries its class; the table shows the
usual one. Diagnostics never determine behavior; unknown codes keep raw detail.

| Code | Meaning | Retry class |
| ---: | --- | --- |
| 1 | Malformed or oversized command, including an invalid dedup batch or a scheduled batch above the held-record limit | permanent |
| 2 | Unsupported command or policy | permanent |
| 3 | Source/producer identity not authorized | permanent |
| 5 | Stale/foreign group, configuration, or view | after-authority-refresh |
| 6 | Unknown partition or fenced owner/producer/consumer assignment | permanent |
| 7 | Invalid sequence, processing cursor, or group start outside confirmed retained history | permanent |
| 8 | Retry identity conflicts with retained records | permanent |
| 9 | Retry or processing history expired | permanent |
| 10 | Capacity unavailable, including a full partition journal, dedup identity capacity, scheduled-record capacity, or earlier writer sequences missing | after-backoff |
| 11 | Storage/validation uncertainty | unknown-outcome |
| 12 | Writer not admitted by current primary, or reader broker unavailable | after-authority-refresh |
| 13 | Authority changed after admission | unknown-outcome |
| 14 | Reader offset/retention gap | permanent |
| 15 | Unknown or replaced subscription generation | permanent |
| 16 | Requested offset beyond local confirmed end | permanent |
| 17 | Next indivisible record exceeds read bounds | permanent |
| 18 | Unknown topic, metadata partition, or routing-watch group | permanent |
| 18 | Command for a partition this broker still has to create, or deleted | after-authority-refresh |
| 19 | Record ID missing | permanent |
| 20 | Record ID ambiguous | permanent |
| 21 | Due time past the partition's maximum delay by the leader's clock | after-backoff |

- Code 4 reserves stale-session rejection; native stale traffic is dropped.
- With capability 10, codes 5, 12, and 13 carry exactly 48 detail bytes:
  `group_id:u128, config_epoch:u64, observed_view:u64, primary_id:u128`.
  IDs and config epoch are nonzero. View 0 is valid and may name an
  unfinished election.
- Clients accept a hint only for the configured group, membership, and
  primary selection, and never for an older view. Hints grant no activation.

| Code | Native detail |
| ---: | --- |
| 9 (progress) | Cursor:u64, retained floor:u64 |
| 14 / 19 | Earliest retained offset:u64 |
| 16 | Confirmed end:u64 |
| 7 (group start) | Cursor:u64, retained floor:u64, confirmed end:u64 |
| 17 | Payload bytes:u64, parts:u64 |
| 20 | First/last matching offsets:u64 each |

Other details are empty.

## Limits

`DataLimits::default`: 64 KiB metadata, 16 MiB payload, 1 MiB/record, 1,000
records/APPEND, 4,000 parts. Negotiation and configuration may lower these.

- Every atomic record or operation must fit all required replica limits,
  including metadata.
- Decode, decompression, and scheduling have independent count and byte
  budgets. [Runtime](RUNTIME.md#backpressure-isolation) owns progress
  isolation.

## In the code

- `ozzy-proto/src/envelope.rs`, `handshake.rs`, `nack.rs`: envelope, opcodes,
  HELLO/WELCOME, NACK.
- `ozzy-proto/src/data/`, `append/`, `producer.rs`: records and producer
  commands.
- `ozzy-proto/src/reader/`, `progress.rs`, `group/`: reader, progress, groups.
- `ozzy-proto/src/directory/`: topic lookup and routing watches.
- `ozzy-proto/src/admin.rs`: admin console.
- `ozzy-replication/src/wire/`: replica commands.
- `ozzy-runtime/src/peer_sessions.rs`, `transport.rs`: link negotiation and
  OMQ routing labels.
