# Storage and recovery

This page owns Ozzy's on-disk formats, write barriers, retention, recovery, and
the supported failure model. Terms are defined in
[the overview](OVERVIEW.md#terms).

Both confirmation modes use one append-only segment journal per partition
per broker. Storage backends own file handles and physical jobs; no filesystem
call runs on a shard.

## Partition directory layout

Each partition store lives in
`<device-root>/topics/<topic>/partitions/<partition>/`.

| Path | Contents |
| --- | --- |
| `group.lock` | Exclusive ownership |
| `identity` | Group, broker, volume, store, and store generation |
| `CONFIGURATION` | Group configuration (at most 4096 bytes) or a recovery marker |
| `MANIFEST.<generation>` | Immutable selection of exact segment and checkpoint incarnations |
| `CURRENT` | Selects one manifest by generation and digest |
| `DURABLE` | Synchronized accepted-prefix evidence |
| `segments/<id>.log`, `segments/<id>.<generation>.log` | Operations and payloads; the second form is a replacement |
| `segments/spare.log` | The next new segment's file: a retired segment, or preallocated space |
| `indexes/<segment-id>-<segment-digest-hex>.idx` | Derived, rebuildable lookup |
| `checkpoints/<id-hex>/` | `manifest` plus `CHUNK.<8-hex-ordinal>` files |
| `staging/` | Unselected work (`index-*`, `.checkpoint-*.tmp`) |

Metadata temporaries are `.CURRENT.<generation>.tmp` and `.DURABLE.tmp`. A
manifest needs none: it counts once `CURRENT` names it. A publication skips the
generation of a manifest that an interrupted one left, whatever that file holds.

| File | Magic | Bytes |
| --- | --- | --- |
| `identity` | `OZYIDENT` | 4096 |
| `CURRENT` | `OZYCUR\0\0` | 128 |
| `MANIFEST.<generation>` | `OZYMAN\0\0` | 384 plus 120 per segment |
| `DURABLE` | `OZYDUR\0\0` | Two 192-byte records, 64 KiB apart |
| Recovery marker in `CONFIGURATION` | `OZYRECOV` | 64 |

`identity`, `CURRENT`, and manifests use metadata version 2.

- Shard numbers and producer IDs never appear in paths or storage identity.
- Persisted incarnations stop a reused name from adopting an older partition.
- Formatting is explicit. A missing or corrupt file never triggers reformatting.
- Partitions keep independent histories and recovery. A shared device is still
  a shared failure and bandwidth domain.

A runtime log's store has the same layout in `<device-root>/logs/<id>/`,
named by its log ID in hex. Beside it, `<id>.record` is the broker's
record of the log: IDs, members, store, class sizes, and state.

A partition of a topic created at run time is such a log. Its record also
holds the topic: ID, name, partition count and number, partitioner seed,
and policies, and for a topic that got more partitions, how many it was created
with. A broker lists its created topics from these records.

The record of a catalog or created topic that started in an
[expansion](REPLICATION.md#expanding-a-single-broker) names the source, and
says whether this copy is a `newcomer`: one that never finished a recovery.
A copy that finished one while the device had no room for the record still says
so, and corrects it at a later start.

| State | Meaning at start |
| --- | --- |
| `creating` | The store may be partial. It never served: store and record are removed |
| `ready` | The store is opened |
| `deleting` | The store, or `<id>.trash/` after its rename, is removed. A `<id>.trash/` beside a `ready` record says the same |
| `deleted` | Tombstone of an embedder log. The ID is never formatted here again |

A topic partition leaves no tombstone: its record goes with its store, and
the catalog keeps the topic deleted. A record is replaced through
`<id>.staged`: written, synced, renamed, and the directory synced.

Deleting a topic frees space, so it needs none: without room for the
`deleting` record, the rename of the store alone decides it. The files in
`<id>.trash/` go first, for good, then the record, then the empty directory.
A creation
that fails while the broker runs is undone in the same way.

`<device-root>/logs/stops/<shard>` holds the clean stops of a shard's
replicated logs: for each log this broker led with everything durable when
it stopped, the view and the end of the log. A start takes the files of
the whole device and removes them before it opens a log. Without room for a
file the broker stops without it. See
[restart](REPLICATION.md#restart).

## Volumes and exclusive ownership

- Each device root holds a checksummed `OZZY_VOLUME` marker binding cluster,
  broker, and volume IDs. Startup checks it before opening any journal.
- A broker with peers keeps `OZZY_PEERS` on its first device: the store
  origin of each peer, recorded before the first link to it. Only a peer that
  announces a [replacement](REPLICATION.md#replacing-a-broker) of the stores
  behind it gets another one.
- A missing or mismatched marker fails closed. Initialization never creates
  roots or replaces a marker, even a damaged one.
- `group.lock` cannot fence copies elsewhere; persisted placement selects the
  writable store. Opening an existing store cannot create even a missing lock.
- Runtime log stores live in `<device-root>/logs/<log-id>/` and have no
  `group.lock`. One `<device-root>/logs/volume.lock`, held while the broker
  runs, guards all log stores of the device, so an idle log holds no
  descriptor.
- `CURRENT` is written to a temporary, synchronized, then published. An
  interrupted temporary selects nothing; a retry recreates it.
- Relocation is offline: stop the owner, verify and sync the copy, publish the
  placement, then retire the source.

## Integrity

- Checksums are domain-separated XXH3-128, seeded with XXH3-64 of the domain's
  UTF-8 bytes.
- A 32-byte digest slot holds the big-endian 16-byte result plus 16 zeros. The
  zeros add no strength. An object's own digest field hashes as zeros.
- Length and decoded-size bounds are checked before allocation. Framing, body
  digest, and chain must all validate.
- Checksums give no authentication, authority, or rollback protection.

## Segment layout

A segment is a 4096-byte header (`OZYSEG\0\0`, version 4), then physical write
groups, then unused capacity. Each group ends with padding and a 96-byte seal
(`OZYSEAL\0`); its size is a multiple of 4096. A group can hold several
canonical operations.

Before padding and seal, a group repeats for each operation: a 192-byte entry
header (`OZJE`), the body, and padding to 8 bytes.

- The segment header binds group ID, segment ID, predecessor ID, the chain
  digest before the segment, capacity, and file generation (zero for the
  original file).
- Open checks every selected header. A manifest publication checks only the
  segments it adds or changes, or whose predecessor changed; the journal
  never rewrites a selected header or shortens its file.
- Entry headers carry kind, operation identity, chain and body digests,
  lengths, and codec. The one codec is 0: bodies are stored as they are.
- A seal records group number, start and end offsets, entry count, a durable
  mark, and a group digest. The mark is the highest group number already
  durable when this group was prepared; the digest covers it.
- Group numbers rise through the log. A packed segment's groups can end
  before the next segment's first.
- Unknown versions, codecs, flags, or nonzero reserved bytes fail validation.
- Unused capacity holds zeros, preallocated space, or groups from an earlier
  use of the file, which never validate against the new header. Readers of a
  sealed segment read only its sealed bytes.

Exact layout: [segment codec](../ozzy-journal-segment/src/codec.rs).

### Compression

- Producers compress. The journal stores their blocks as they come and
  compresses nothing itself.
- APPEND and OMQ transport compression are independent. Both keep record
  boundaries, retry identity, and confirmation policy.
- Reads can pass whole producer blocks through; partial reads decode only the
  selected extent.

### Reads from files

- A read ends with the stored operation that fills the reply. It does not load
  what the next reply would carry.
- Small operations that lie next to each other load together. What a load read
  too far serves the next one.
- A reader that goes on in the same segment does not load the segment header
  again. The digest of each operation proves its bytes.

## Canonical operations

| Kind | Operation | Kind | Operation |
| ---: | --- | ---: | --- |
| 1 | `CreatePartition` | 8 | `Barrier` |
| 2 | `OpenProducer` | 9 | `ProducerResultFloor` |
| 3 | `Append` | 10 | `ResolvedAppend` |
| 4 | `Progress` | 11 | `DedupWatermark` |
| 5 | `Assign` | 12 | `GroupPlan` |
| 6 | `Trim` | 13 | `GroupDelete` |
| 7 | `PartitionPolicy` | 14 | `RetireProducer` |
| | | 15 | `Schedule` |
| | | 16 | `Release` |
| | | 17 | `Carry` |

Integers are big-endian, IDs 16 bytes, counts and text lengths `u32`. Exact
schema: [operation codec](../ozzy-journal/src/operation/codec/).

### APPEND body

Batch count `u32`, then complete batches: a 76-byte header, descriptors, then
payloads.

| Batch header field, in order | Bytes |
| --- | ---: |
| Partition incarnation | 16 |
| Owner epoch | 8 |
| Producer ID | 16 |
| Producer epoch | 8 |
| First sequence | 8 |
| First partition offset | 8 |
| Append timestamp, Unix milliseconds | 8 |
| Record count; high bit compact lengths, next bit encoded payload | 4 |

Single-part payloads of at most 255 bytes use contiguous message IDs
(`16*N` bytes), lengths (`N` bytes), then payloads. Zero length means one empty
part. General descriptors use:

| Field | Bytes |
| --- | ---: |
| Message ID | 16 |
| Part count | 4 |
| Part lengths | 4/part |

- Sequence and offset equal the batch's first values plus the record index.
- Producer LZ4 and Zstd batches use clear general descriptors, codec `u8`,
  decoded and encoded lengths (`u32` each), and the exact producer block.
- Journal validation checks those descriptors and lengths, never the block.
  The leader decoded it at admission.

### Other bodies

- `ResolvedAppend` (kind 10): exactly one batch, then logical time `u64`,
  attempt count `u32`, run count `u32`, outcome runs, and one 32-byte BLAKE3
  fingerprint per duplicate. A run is disposition `u8` (0 stored, 1
  duplicate), first offset `u64`, and count `u32`.
- Stored outcomes consume offsets; every attempt consumes a producer sequence.
  An all-duplicate batch has record count zero and no descriptors or payload.
  Ordinary APPEND batches must be nonempty.
- An owner batch is an APPEND (kind 3) batch with zero producer fields,
  written by a partition's one embedded writer. It starts at the next offset
  and keeps no producer state. A partition with delay or deduplication
  refuses it.
- `DedupWatermark` (kind 11): partition incarnation, owner epoch `u64`, logical
  milliseconds `u64`.
- `GroupPlan` (kind 12): format `u8` (1 or 2), coordinator and group incarnations,
  name, expected and new revision, creation selector (`u8` tag, `u64`), members
  sorted by ID (member, node, join ID), one target per topic partition in
  numeric order (partition, last changing revision, desired member, prior
  member; each member optional), operation ID. Format 2 is that of a topic that got
  partitions after the group was created. It ends with how many targets, the first
  ones, the group was created with, `u32`.
- `GroupDelete` (kind 13): format `u8` (1), coordinator and group incarnations,
  the committed revision it retires, operation ID.
- `CreatePartition` stores the dedup window, then the maximum delay, as
  `u64` milliseconds; zero disables each. A partition cannot enable both.
  Then comes the number of its retention policy, `u64`; zero leaves it at 1.
- `Trim` (kind 6): partition incarnation, expected and new record floor
  `u64`, expected and new operation floor `u64`, operation ID. Either floor
  may stay; one must advance. The operation floor never passes the trim's
  own operation.
- `RetireProducer` (kind 14): partition incarnation, producer ID, epoch
  `u64`, next sequence `u64`. It has no operation ID: the epoch and next
  sequence fence it against any open or append ordered first.
- `Schedule` (kind 15): exactly one nonempty producer batch with first
  offset zero and the acceptance timestamp, then first schedule sequence
  `u64`, then one due time `u64` (Unix milliseconds) per record. It
  consumes producer and schedule sequences but no offsets.
- `Release` (kind 16): exactly one nonempty batch with zero producer fields,
  the next offsets, and the release timestamp, then the release key of its
  last record: time `u64`, schedule sequence `u64`.
- `Carry` (kind 17): exactly one batch, possibly empty, with zero producer
  fields, first offset zero, and the carry timestamp; then the carry floor
  before and after it, each an operation `u64` and record index `u32`;
  then one release key per record. It consumes no offsets or sequences.

### Scheduled records

- A held record's release key is `(max(due, acceptance), schedule
  sequence)`. Every schedule or release timestamp is at least the
  partition's latest one, so a new key sorts after every released key.
- Partition state holds only the last released key, the carry floor, and
  the count and encoded bytes (descriptor, part lengths, payload) of held
  records. Payloads stay in the `Schedule` operation, or the `Carry` that
  last copied them, until release.
- A `Carry` copies held records from the carry floor on, in position order,
  with their keys, and moves the floor to its end. Every held record before
  the floor was released or carried. Partition state checks the floor, a
  timestamp of at least the partition's latest one, keys past the last
  release with issued schedule sequences, an end no later than the `Carry`
  itself, and record and byte counts within the held totals. Totals do not
  change.
- Each copy keeps a held index of the rest: key, `Schedule` or `Carry`
  operation, record index, encoded bytes, and message ID. Rows before the
  carry floor are skipped; a carried record's row moves to its `Carry`.
  Rows of the active segment
  and later operations stay in memory. Once 262144 are, a copy rolls its
  segment before its next write when it has room to roll, so they move to
  its index file. A retention turn rolls it too when no write did, such as
  after a copy installed a suffix: installation fills segments by capacity
  alone. Otherwise that copy, as primary, would see no segment for a byte
  target to carry or retire, and the other copies would stay over theirs.
  Of sealed segments, only the next rows after the last
  release are loaded from their index files, 65536 by default. A row's
  place is certain once every row before it is loaded, and the primary
  releases only certain rows.
- A `Release` copies exactly the held records through its key, in key order.
  Each copy checks message IDs and encoded byte counts against its held
  index and the `Schedule` operations before it in the same batch, first
  loading sealed rows the release passes. Validation of that batch waits for
  those reads. Segments differ between copies, so a release can pass more
  sealed rows than the window; they stay loaded until it applies. Partition
  state then checks the totals, a key past the last release, a timestamp
  that reaches the key's time, and the next offsets. A repeated release does
  not pass the last one and fails.
- Each copy checks a `Carry` against the held rows in its range, read from
  index files and memory: keys, message IDs, and encoded byte counts, in
  position order, after releases and with schedules and carries before it
  in the same batch. Validation of that batch waits for the read.
- A scheduled attempt's retry result names its `Schedule` operation and maps
  the sequence to its schedule sequence.
- Retention keeps the oldest segment that reaches the committed carry floor
  and whose last scheduled-record key is past the last committed release,
  and every later segment. A segment wholly before the floor holds no record;
  one the floor splits stays. Checkpoints do not
  hold held records, so retirement checks the same segment floor. A
  `Schedule` acceptance time counts toward its segment's age, so retries of a
  released schedule resolve for the retention age. A `Carry` timestamp
  counts too, so carried records stay for the age.
- When an age or byte target would retire a sealed, committed segment that
  held records keep, the primary carries them forward to the segment's end.
  A carry ends where its records stop fitting one operation, and the next
  one starts there. Retention then trims and retires the segment like any
  other. A byte target carries only while the held records fill at most
  half the segment, so a carry frees more than it writes; otherwise byte
  retention waits.
- Readers and indexes treat a `Release` batch like an APPEND batch.
  `Schedule` and `Carry` records have no offsets; indexes list them by
  release key only.
- Scheduled payloads are raw, so a release can copy any prefix of held
  records without recompressing.

## Record identity and deduplication

- Producers supply message IDs, part boundaries, and bytes. Brokers assign
  offsets, append timestamps, operation numbers, and digests.
- Producer epochs and sequences are per partition; producers share offsets.
- Exact sequence-to-offset retry ranges survive checkpoints and leader changes.
  Ranges merge only when both sequences and offsets are adjacent. Expired retry
  results fail explicitly.
- A partition keeps the ranges of a producer's last 64 APPENDs, as many as it may
  have unconfirmed. With deduplication one APPEND can add many ranges, and only
  the limit below holds.
- At most 1,048,576 ranges are kept across a journal's partitions, and
  checkpoints fit them all. At that limit a new range drops the oldest range
  of the same producer and raises its retry floor; a producer without one is
  refused.
- A leader retires sessions idle for `producer_idle_secs` with their ranges.
  Idleness is the leader's own observation: a new leader starts every session
  with a full expiry. The partition keeps the highest retired epoch, and a
  recreated session starts above it.
- Deduplication is a per-topic option over nonzero message IDs. The first
  record wins within the window, which is fixed at partition creation.
- A duplicate stores only its outcome and a BLAKE3 fingerprint of message ID,
  encoding, part count, part lengths, and bytes. It never refreshes the ID.
  Checkpoints keep its reference to that fingerprint operation and its logical
  acceptance time.
- A retry of an accepted, unconfirmed original waits until the original is
  applied. That producer's later requests stay in order behind it.
- A full index holds new unique requests until expiry frees room. Live
  identities are never evicted.
- Expiry follows committed logical time only. A discarded `DedupWatermark`
  changes nothing. Followers apply confirmed time before admitting new IDs.
- A leader's logical time is the accepted time when its view began, plus the
  monotonic time since, as its journal clock reads it. Wall clock steps never
  move it.
- Both modes keep live IDs after their payloads retire.
- An operation with an operation ID claims it at its operation number. Each
  copy finds claims through its retained segment indexes.
- Canonical state keeps an operation floor. A claim before it counts as
  absent on every copy, whatever history that copy still holds, so copies
  that retire on their own schedules agree. `Trim` raises the floor;
  retirement never passes it.
- A retry from before the floor counts as new: the fences of its kind
  (expected epoch, revision, or floor) decide it again, and a barrier runs
  again.

## Consumer progress and groups

Commands are in [the protocol](PROTOCOL.md). Stored state:

- `Progress` stores the exclusive next offset, which may equal the record end.
  Replicas validate it against the records ordered before it. Leaders admit
  only cursors over confirmed records.
- Group progress carries the assignment epoch and member ID. Revoked or
  mismatched assignments cannot move the cursor.
- `Assign` persists the initial cursor before any acknowledgment. Checkpoints
  preserve assignment fences.
- An `Assign` that resets the group names no member. It sets the progress to its
  resume cursor, anywhere in the retained records. Any other resumes at the
  progress there is.
- Retention never replaces a group's cursor. An expired resume cursor returns
  `HistoryExpired`, with no reset to the floor.
- A `GroupPlan` revision supersedes the previous image even if not every source
  confirmed it; sources fence older revisions.
- `GroupDelete` applies only at exactly its revision and frees the name. Sources
  are first revoked by an `Assign` with no member at revision `u64::MAX`.

## Writes, barriers, and roll

1. Validate authority, retry identity, and limits; assign offsets; freeze bytes.
2. Write physical groups; resume short or interrupted writes until complete.
3. Install completions in order for the matching generation. An ambiguous
   failure fences the writer.
4. Satisfy the policy, then apply and reply. `DURABLE` evidence follows on its
   own; no vote or confirmation waits for it.

Segment writes use `O_DSYNC` in both modes. Each completed write is durable
and confirms or votes at once.

With the `aio` backend (the Linux default), segment data writes use a separate
`O_DIRECT` handle. Headers, metadata, and reads stay buffered.

- A write group takes the ready operations; there is no fill delay.
- Preallocation reserves the full capacity; appends advance a logical prefix.
- Where Linux, the filesystem, and the device support `FALLOC_FL_WRITE_ZEROES`
  (ext4 since Linux 6.17, XFS since 7.3, devices with unmap write zeroes),
  the device zeroes the reserved space past the file length instead. It
  becomes written blocks, and the file takes its full length. Bytes below
  the length never change. Elsewhere the space stays unwritten extents.
- The first write into an unwritten extent costs a metadata commit; on XFS a
  4 KiB `O_DSYNC` write took 1.6 ms there and 0.65 ms into written blocks. So
  every new segment, from a roll or from a log a new view installs, takes the
  spare when there is one.
- A job beside writes allocates the spare at full capacity once the active
  segment is a quarter full, or when a write or retention waits for it to
  roll. Until then every append fits the active segment beside the reserve a
  missing spare calls for, and an empty partition holds one segment. A roll
  waits for the spare, so it needs no new space. The job runs on the data
  workers, so roll publications on the progress workers never queue behind an
  allocation.
- Preallocation keeps the file length, so an append past it extends the
  file. ext4 runs such a direct write synchronously in `io_submit`, under the
  exclusive inode lock, so a device's appends run one at a time. Below the
  length, an append into reserved space runs concurrently.
- On btrfs, `io_submit` blocks for the whole of every `O_DSYNC` write, so a
  device's partitions write one after another: on one VM, eight confirmed in
  74 ms where one took 11 ms. Use ext4 or XFS for data directories.
- A second job beside writes keeps the active segment's length 32 MiB ahead
  of its written and queued bytes: once less than 16 MiB remains, it grows
  the length over the reserved space (`fallocate` without
  `FALLOC_FL_KEEP_SIZE`, which never shrinks) and syncs it. No write waits
  for it; an append past the length still extends the file. Recovery reads
  the zero tail up to the length, so the window stays small.
- `format` writes up to 128 MiB of zeros once, past the file length, into
  the first segment, where a new store's first appends land. A replicated
  store keeps it through its first view change. A nonvoting copy gets
  none: its recovery stages the history it takes in new segments.
- `O_DSYNC` is not multi-write atomicity. AIO completion alone is no barrier.
  Metadata files and directories need their own syncs.
- Cancellation releases observation only. Buffers, handles, and admission stay
  held until the physical job completes.

### Segment roll

1. Create the successor with a new ID, move the allocated spare over it, and
   sync it.
2. Write and sync its header, which binds the predecessor ID and the chain
   digest before the successor.
3. Sync the predecessor and the `segments/` directory.
4. Publish the new manifest, then `CURRENT`. The manifest also commits the
   owner's applied prefix when that is newer than its commit.

Selected files are immutable. Replacement uses a fresh `<id>.<generation>.log`.
An unselected successor is a leftover for cleanup. Reads keep their original
generation.

## Durable recovery evidence

- Every store has `DURABLE`. It holds the synchronized accepted prefix,
  including operations without a commit announcement. It is published after
  the writes it covers, off the confirmation path; until then, later group
  seals mark those writes durable.
- A partition publishes it after 500 ms with no write in flight, after half a
  window of writes, when maintenance is due, and before elections and
  shutdown. Reads of history that a follower waits for publish it once no write
  is in flight. So it does not compete with every write for the disk, neither
  under load nor when records are sparse.
- Each copy sits in one 512-byte sector. A publication rewrites both in place,
  older first, under one data barrier and without rename. Sector writes are
  assumed atomic. The writes and the barrier are one job for a disk worker, so
  many quiet partitions cost one round trip each.
- Evidence binds group, store, store generation, configuration epoch, manifest
  generation, active segment, accepted position, broker, and volume.
- Recovery takes the newest intact in-scope copy and repairs the other before
  writes. Two damaged copies fail startup.
- A changed selected manifest fences an in-flight publication. Recovery never
  falls back to an older manifest or temporary.
- Authorized replacement with a new active segment ID supersedes older evidence
  under protected-history rules.

## Recovery

| Condition | Action |
| --- | --- |
| Normal open | Verify identities, authority, selected files, seals, chain, and anchors |
| Zero or stale suffix | Unused capacity |
| Active damage after durable prefix | End the log at the damaged group; later groups of this use lose their seals; restore allocation |
| Valid active group above a limit the configuration lowered | Refuse without changing bytes |
| Damage at/before durable prefix, or marked durable by a later valid group | Refuse without changing bytes |
| Sealed/installed damage | Refuse strict open; authorized sealed repair may apply |
| Corrupt or missing index | Rebuild from validated segment bytes |
| Corrupt authority / lost store | Fail closed or stay nonvoting for recovery |

- Recovery reads the active segment one transfer chunk at a time and checks
  each group as it decodes, so a full length segment, such as a reused or
  write-zeroed one, never sits in memory whole. It still reads to the end of
  the file, since a later group may mark a damaged one durable.
- Opening checks every sealed segment against its manifest digest the same
  way, one transfer chunk at a time. Opening time still grows with the
  retained log. Such a scan opens its file for one pass, and the disk thread has
  the kernel read 1 MiB ahead of it.
- Writes in flight can complete out of order. A valid group after a damaged
  one that does not mark it durable followed an unfinished write; recovery
  discards both. Overwriting the later group's seal stops a byte-identical
  rewrite of the damaged group from chaining into it again.
- Replication authorizes suffix replacement; see [replication](REPLICATION.md).
  Protected committed fragments survive physical regrouping. A request may
  keep a longer verified prefix, never past its commit; its exact position
  must be in local history.
- Replacements are staged, validated, synchronized, and selected atomically.
  The old selection stays authoritative until then. Shutdown aborts unpublished
  work without lowering a durable promise.
- A request whose selected log ends at the copy's own durable end, digest
  included, stages no segment when the segment size stays. One manifest
  publication installs it, and the active segment continues under the new
  writer generation.
- An intact voter whose commit ends before the history its source retains can
  replace its whole log: by the source's checkpoint and the operations after
  the retained boundary. It keeps its configuration, and so its vote. Its own
  commit must lie before that boundary, and its promised view must not fall.
  One `CURRENT` switch selects the checkpoint and the new segments. A crash
  before it leaves the old log and files nothing selects.
- The received checkpoint and its source manifest are protected from cleanup
  until they are selected. Such a replacement does not start beside a cleanup
  job, whose older selection does not know the new checkpoint.
- An interrupted replacement can leave more segments than the next one steps
  past, 16 names. So a voter removes everything its store does not select before
  it stages a log; pinned files and running index builds stay.
- Quarantine replaces `CONFIGURATION` with the `OZYRECOV` marker, removing
  voting eligibility. Old files stay for inspection until normal cleanup.
- The nonvoting copy selects a new, empty log, whose segment ID is above every
  ID in the store. Each further attempt goes on with that log and creates
  nothing, as long as the segment and `DURABLE` show that it never held a
  group. Opening the store for it removes segments, manifests, and staged files
  newer than that selection, which an interrupted attempt left. Older files
  stay. An attempt without room for its log leaves no file.
- Recovery transfers checkpoint state, required retained operations, and the
  full accepted suffix. Schema, digest, anchor, chain, and destination
  publication all validate before voting.

### Repairing sealed segments

- Sealed repair is copy-on-write. It keeps valid identity, configuration,
  selection, and durability evidence.
- Fresh authority from both other brokers allows a bounded inventory and
  missing-range fetches from one frozen donor.
- Validated local operations may be reused; replacement keeps the original
  canonical boundaries.
- New generations are synchronized, selected, and replayed privately before a
  fenced restart or election. Damaged originals stay until safe cleanup. An
  abandoned repair removes the generations it wrote.
- Active damage or an unavailable range needs full recovery or refusal.

### Storage check

Opening a store reads all of it. While a broker runs, it reads a sealed segment
again only for a reader, a recovery, or packing. Bytes that a device lost or
changed meanwhile stay unnoticed until then, when the other copies may be gone
too. With `check` on a device, its shards read every sealed segment again once
per interval:

- It compares the bytes with their checksums, the operation chain, and the digest
  in the manifest. It leaves the active segment out, which still changes, and
  derived files, which can be built again.
- It reads from the device, not from the page cache, and leaves nothing in the
  cache (`ReadStored`). Only Linux can do that. Elsewhere it may read from memory.
- Each shard reads one segment at a time in steps of 256 KiB, beside writes, and
  waits between them, so that all shards of a device stay below its
  `bytes_per_second`. It holds one step in memory.
- A pass reads the segments of a partition that are sealed when it gets there.
  It skips one that packing or retention takes away meanwhile.
- A damaged segment stops nothing by itself. The copy goes on, and the segment is
  logged, counted (`damaged_segments` in the admin row), and shown as a problem. A
  reader that needs its bytes still fails closed, and so does the next start.
- Three brokers: [repair the segment](#repairing-sealed-segments) from the others
  with `recover --quarantine`. A single broker cannot repair it.
- A check that cannot read for another reason, such as too many open files, is no
  damage. It tries again for a minute, then leaves the partition out until the
  next pass, and says so.

## Indexes, checkpoints, and retention

### Indexes and reads

Index files bind one sealed source by name. Header: 4096 bytes, `OZYIDX01`,
format 7. Rows: batches 64 bytes, operation IDs 80, a dense 56-byte numeric
selector for every canonical operation, including payload-free duplicate
results, and 64-byte scheduled records. The ID filters of the batches follow.

- The header holds the records' partition, so rows do not repeat it. One index
  holds one partition, as a journal does.
- A batch row holds the batch's first offset, append time, operation, batch
  index, and record count, and the lowest and highest message ID in it. A
  record's location comes from its batch row and that operation's numeric
  selector, so a segment of many small records keeps one row per batch.
- A batch whose ID range says little has a filter, a Bloom filter over its
  message IDs: 12 bits per record, at least 8 bytes, 8 probes from XXH3. It never
  denies an ID the batch holds, and admits about one other in 300. A row says
  where its filter ends; it starts where the one before ends.
- A batch gets no filter if its IDs are on average at most 256 apart, or if they
  begin with 48-bit Unix milliseconds, as UUIDv7 and ULID do, within a second of
  each other and a day of the append. The range tells such batches apart.
- An operation row holds a control operation's ID, number, location, and
  digest, sorted by ID, then number. An ID retried after the operation floor
  forgot it has one row per claim; a lookup takes the newest at or before
  its bound.
- Scheduled-record rows sort by partition, release key, then operation and
  record index, since a carried copy keeps its original's key. Each holds
  the key, its `Schedule` or `Carry` operation, record index, encoded bytes,
  and message ID, so held records after a release key can be listed without
  reading payloads.

- An index build writes batch rows and numeric selectors straight to their
  sections, since they arrive in order. It sorts other rows into `staging/` runs
  and merges them as they build up, so a segment of many control operations stays
  within the staging bound.
- The last merge writes each section straight into the complete index file.
  The build validates the bytes it wrote, then links the file under its final
  name, without reading it back.
- Index files are not synced. Their digest refuses a file that a crash tore;
  the next build of that index validates the segment, then replaces the file.
- A build starts writeback of the complete file, and of each staging run,
  every 256 KiB and waits for the range before, without a barrier. The kernel
  would otherwise flush every index of a roll, or the runs of every
  partition, in one burst seconds later, and appends would queue behind it.
- A broker stages the rows of each segment it writes, from the segment's
  first operation. The buffer spills to a sorted run beside later writes, so
  the build after a roll merges the last runs without reading the segment.
  It spills once it holds between three quarters and all of its bytes, at a
  point the group ID picks, so partitions under even load spill and merge
  at different moments. A gap, a writer restart, or replaced history drops the staged
  rows; that segment's index then builds from its file. A build from staged
  rows counts its segment as validated, since this broker wrote it.
- A missing or corrupt index is rebuilt from validated segment bytes. An intact
  one stays when a store opens, since opening validated its segment. A
  background job builds each sealed segment's index beside later writes; a
  build validates the segment once. A view change or other snapshot build waits
  for a running job instead of building that index again.
- Identity lookups keep each sealed index's operation IDs resident (up to
  64Ki IDs), so a miss skips reading that index.
- The operation IDs of the active segment stay in memory. The index of a sealed
  segment answers for its IDs once the partition holds 2,048 or more: it stops
  briefly, reads the indexes of the segments sealed since, and forgets those
  IDs. It reads no segment, and waits for a background build of an index.
- Numeric lookup revalidates the operation's framing and digest before use.
- Time seeks use APPEND-head timestamps.
- An ID seek needs an explicit duplicate policy. It reads the stored records of
  each batch whose ID range and filter admit the ID, from the oldest or the
  newest end of the retained history, and stops at the first match. Requiring one
  match takes a search from each end.
- Few batches qualify, so a seek reads little of the history besides its indexes:
  generated IDs ascend with time, and filters tell random ones apart.
- An ID seek reads in the bulk I/O class, beside writes and other reads, two per
  partition at a time. It goes on when its client gives up waiting and asks
  again, and it ends with the subscription. It delays the deletion of the
  segments it captured.
- An older durable source can be read while later writes are unsynchronized,
  without exposing them or advancing durable evidence.
- Captured reads and donor snapshots delay deletion; subscription cursors do
  not. Read caches are bounded by the shard's `budget.read_bytes` share. Beside
  it, a partition keeps what its last cold read took too far, 64 KiB, or up to
  256 KiB if its share for indexes is as large.

### Checkpoints

`checkpoints/<id>/manifest` has a 4096-byte header (`OZYCHK01`, version 2) and
64-byte chunk descriptors; `CHUNK.<ordinal>` files hold the image.

Canonical checkpoint images start with a 104-byte `OZYCIMG\0` header: version
`u16` (1), six zero bytes, core snapshot length `u64`, partition incarnation
(16 bytes), and the 64-byte dedup index header. The last 80 bytes are zero
without an identity section. The core snapshot (`OZYSTA01`, version 7,
256-byte header, which holds the operation floor) follows, then identity
rows. Bare snapshots and other versions are rejected. Coordinator group images
are each a `u32` length plus the `GroupPlan` body.

The dedup index header is 64 bytes: `OZYDIDX\0`, version `u16` (1), six zero
bytes, then six `u64` values: canonical operation, logical time, window, first
live offset, exclusive record end, and row count. Each 32-byte row is message
ID, offset, and logical acceptance time. The enclosing checkpoint supplies
integrity and partition authority.

- Checkpoints hold state, producer coordinates, retry floors, the operation
  floor, live confirmed identities, the last released key, carry floor, and
  held-record totals, and the original committed operation and digest. Never
  payloads.
- Failed or canceled builds never select themselves. Installation checks the
  captured position and source lineage.
- Decoded state stays private until every chunk and the state digest match.
- Restore checks policy, offset order, unique IDs, and the window. An invalid
  or incomplete identity image supplies no admission state.
- Recovery restores the matching identity image before admission. Canonical
  state alone cannot authorize an empty index.
- Restore replays the operations after the checkpoint, or all of them
  without one, in runs of up to 256 operations or 1 MiB from one segment.
  Each run costs one length check and one read. The payloads of appends stay
  packed.
- Received checkpoints stage privately; limits apply before allocation.
  Unselected input authorizes neither voting nor admission.

### Retention

Topics set `retention.max_age_secs` and `retention.max_bytes`; see
[`ozzy-config`](../ozzy-config/README.md).

- Retention removes whole sealed segments, oldest first. An aged active segment
  rolls first. Held scheduled records are carried forward first; see
  [scheduled records](#scheduled-records).
- Age uses each segment's newest append time, so backward clocks cannot expire
  newer records early. A broker whose clock disagrees with the others stops
  expiring by age; see the [clock guard](REPLICATION.md#clock-guard).
- Byte targets count active and sealed capacities per partition per broker.
- Order: confirm `ProducerResultFloor` and `Trim` operations, sync and select
  a checkpoint, publish a manifest without the prefix, then delete files.
  Payloads and duplicate proof operations go only after their producer result
  floors confirm.
- A copy retires a segment only when all its operations lie before the
  operation floor. The leader's `Trim` raises the floor to the end of the
  prefix it retires, so a copy whose segment ends later waits for a later
  trim.
- Retention debt runs in bounded steps between foreground turns. The periodic
  interval applies only after catching up.
- A due turn waits for accepted operations to apply. New proposals wait with
  it; replay, repair, and recovery donor work go on, since the operations may
  commit only through a lagging or recovering copy.
- A view change abandons unfinished retirement, and so does a checkpoint that
  replaces the log within its view. The files become unselected leftovers,
  which the next cleanup removes. A checkpoint build that finds no room removes
  what it staged itself, since cleanup never looks into `staging/`.
- Policy changes become canonical `PartitionPolicy` operations; confirmation
  waits for application. A leader proposes one when it finds a partition with
  other targets than it is told to give it.
- A change raises the policy's number. For a created topic, that is the
  catalog offset of the change plus one, so a leader that missed a change
  cannot bring older targets back. For a configured topic, it is one more than
  before.
- A turn waits until all writes are on the disk, and new records wait for it.
  A partition with a limit takes one at least every second while there may be
  something to do. After a turn that found nothing, the next one comes once a
  segment was added or removed, the policy changed, or a segment may have
  reached the age limit, and after a minute at the latest. Partitions with delays
  or deduplication keep their turn every second.
- A partition without a limit takes a turn as often as idle producers are looked
  for.
- Retirement never changes application state. Surviving predecessor digests
  are never renumbered. Expired readers receive explicit gaps.
- After a crash, a retry whose confirmation was lost resolves to its original
  offset from the checkpoint plus the replayed suffix.
- Cleanup reclaims unselected segments, indexes, manifests, temporaries, and
  checkpoints in bounded batches. It never removes a selected or pinned object
  and changes no record or retry floor. A background job removes only objects
  older than its captured selection, and only while `CURRENT` names that
  generation or a newer one. A failed cleanup job fences the owner.
- Cleanup reads directories in pages, so no number of leftovers is too many. An
  installation that packs a long log leaves the segments it packed until the
  new log is selected, often more than a partition may hold.
- A pass runs in a retention turn. A partition without a retention limit
  takes a turn at start and after each view change it activates, and repeats
  it until a pass leaves nothing. A view change that replaced no segment only
  leaves old manifests, so its turn comes up to a second later, after clients.
- A copy's last election source stays pinned until its next election or
  retirement, so the segment a view change replaced can outlive cleanup. A
  checkpoint that replaces the log releases the source at once, and the next
  cleanup removes the old log.
- Cleanup renames one unselected segment file to `segments/spare.log` instead
  of unlinking it, unless a spare with written bytes exists. It replaces a
  preallocated spare, which has none. So a byte-limited partition can use one
  segment more than `max_bytes` on disk. A partition whose active segment
  is under a quarter full wants no spare and unlinks instead.
- Only a segment older than the active one becomes the spare. A file an
  interrupted attempt left behind can have an ID that the next segment takes
  again. Under an equal header its groups would validate after the new ones,
  so it is unlinked.
- Opening a store removes recognized `staging/` leftovers.

### Full partitions

A leader fills at most 256 segments of `segment_bytes`. A store may hold 512.

- The other half is for a copy that was away. It has records that the others
  retired since, and it adds what it missed before it can retire them. In a new
  view it even installs all of that at once.
- With less than a sixteenth of the 256 left, the partition refuses new
  records with NACK 10 (retry after backoff). With less than a sixty-fourth
  left, it also refuses producer opens, consumer progress, and assignments.
- Records and control requests also leave room to release every held
  scheduled record: its encoded bytes plus a `Release` frame, entry, and write
  group of its own, and one write group per segment the releases fill. A
  `Release` needs only the sixty-fourth, so held records can always leave and
  end their retention hold. A `Carry` needs the sixty-fourth and that room,
  since its sources stay until retention frees them.
- Trims and policy changes always pass, so retention can still free space.
- A retention byte target covers at most 224 segments, so retention that lags
  a few segments still frees space before refusals start.
- Followers group the same operations on their own timing and can need more
  space than the leader. Packing gives that space back.
- Beyond 256 segments a copy retires before it takes more. Each further segment
  makes a retention turn due at once, and no new record is taken while that
  turn, its cleanup, or its retirement is on. A retirement frees one segment
  and needs a settled log, so a fast repair would otherwise outrun it.
- A store that fills anyway holds its writes until a pack or a retirement frees
  a segment, instead of failing. A log with held writes is not settled, so then
  only a pack can.

### Full devices

A spare the device has no room for (`ENOSPC`, `EDQUOT`) is no fault.

- Without an allocated spare, the partition refuses new records once less than
  a sixteenth of its active segment is left, and producer opens, consumer
  progress, and assignments below a sixty-fourth. New work must leave that room
  free, beside the segment limit reserves. Trims and policy changes still
  pass.
- Until an allocation has failed the spare is only not ready yet, as after a roll
  or a cleanup. Proposals then wait for it at the end of the segment instead.
- Writes that reach the end of the active segment hold until the spare is
  allocated. Followers hold the same way.
- Allocation retries a second after the failure, or at once after cleanup.
- A roll writes a manifest besides. Without room for that the segment it took is
  the spare again, and the journal goes on in the active one. Until the next try
  a second later the spare counts as missing. Only a barrier for the old segment
  that reports lack of room is a fault: some of its bytes may be lost.
- Retention frees segments, but it needs room for a checkpoint and a manifest
  first. Without that it leaves nothing behind, says so in the log, and tries
  again after ten seconds. If there is a spare, it goes, and the next attempt
  has its space at once: that is enough for all but large images, and the first
  retired segment is the next spare. A pack without room for its manifest
  removes the segment it wrote.
- Opening a store records where its log ends, and builds the indexes that its
  sealed segments lack. Without room for that the spare goes too, so a broker
  whose partitions have their spares starts on a full device.
- A partition without a spare opens with the space of the shard's reserve: the
  file `shard-<id>.reserve` in the root of its device, an eighth of the largest
  segment size in the deployment. The shard gives it up for a store that finds
  no room to open, and while it serves for a copy that waits for room. So brokers
  whose devices are all full still elect leaders, and topics can be deleted. The
  shard makes the reserve again once two segments beside it are free, and looks
  for that every minute. Without the reserve and any room such a partition does
  not open, and keeps all it had.
- A journal that closes with held writes still allocates the spare for them. If
  nothing it has started can make room, it ends without them and reports a
  failure. It acknowledged none of them, so that is no worse than a crash.
- A log that is staged to replace the selected one, and a checkpoint that is
  received for it, answer lack of room instead of failing, at every step before
  the `CURRENT` rename. The indexes of its sealed segments count too: one can be
  as large as its segment, so they are built before that rename. What is staged
  can then only be given up. That removes each of its files, also the one the
  device had no room for, and leaves the selected log as it was. An owner that
  installs a checkpoint beside its intact log gives up like that by itself, and
  takes another attempt later. An owner whose begin was refused still serves the
  old log. When the copy tries again is part of
  [replication](REPLICATION.md#checkpoint-for-a-voter).
- The same holds for what a change of the leader writes: the manifest of a
  promise, the log of the new view with its indexes, and the manifest that
  activates it. Without room the owner keeps the log and the promise it had, and
  answers so. A new view that keeps the whole log needs no segment, only a
  manifest. Before any log is selected, sealed segments that stay in it get the
  indexes they still lack, unless the copy goes on with the log it served: a
  background job builds them then. The copy [tries
  again](REPLICATION.md#a-leader-change-without-room).
- A log that needs more segments than the 512 of a store is no fault either
  while it is staged. More space does not help it, so the copy waits longer
  before it tries again.
- A copy that takes a whole log from another one can wait for room, and others
  on the device cannot. A voter keeps its log until the switch, and a copy in
  recovery has no vote to lose. Each segment it stages, each pack, and both
  copies of the checkpoint image count as no room when less than a reserve would
  stay free. The reserve is the largest checkpoint the partition's limits allow
  plus one segment. Partitions that find no space for their checkpoints cannot
  free any, and a real image is far below its limit, so the reserve covers
  several that write one meanwhile. The segment is the spare one of them needs
  next. The check is a query on the storage workers before the allocation, so
  growth between the two uses up the reserve and not the last space.
- The size of an index is known only once it is there. So one is built when the
  reserve is free, and may cut into it.
- So the device needs free space for the largest log that the partition retains
  with its indexes, its spare, both copies of the checkpoint image, and the
  reserve: 72 MiB for the retry spans and the fixed state, 32 bytes for each
  deduplication entry, and one segment. Each image has those 32 bytes too, and
  otherwise far less than its limit. A copy that waits for it keeps its old log
  and its vote, and frees nothing. Only space from elsewhere ends that, or an
  operator who [gives up the old log
  first](../GETTING_STARTED.md#a-copy-without-room-to-catch-up).
- A view change's installation has no intact log to go on with. It may use the
  last space, and lack of it fences the owner.
- A quarantined copy has its old files until it publishes the recovered log, so
  the device must hold both. `--quarantine` compares the free space with the
  old log, its indexes, and the reserve before it takes the vote. Damage that
  only sealed files have needs room for those instead. With less the broker does
  not start, and the store is as it was.
- A recovery that runs out of room later gives up like the installation of a
  voter, and its marker and old files stay. That holds for the empty log it
  begins with, for sealed-file repair, and for the configuration that gives the
  vote back. That last file is written before the replay, which can take long.
  If even it finds no room, the recovered log is selected already and stays
  until a later attempt succeeds. A start creates none of these files, so a
  broker with such a copy starts on a full device.
- Removing files that nothing selects goes on without room. A segment that
  cannot take the spare's name is unlinked. A removal whose directory sync
  finds no room may be undone by a power loss, and a later cleanup repeats it.
  A new store synchronizes its configuration before its first cleanup. The
  cleanup ahead of a staged log answers lack of room there too.
- Other writes that need new space, such as checkpoints, still fence the
  owner on `ENOSPC`.

### Packing

A replica with more than 231 segments packs sparse sealed segments.

- It picks the run of adjacent sealed segments that frees the most segments
  per byte rewritten. The run must fit one segment and free at least what it
  rewrites.
- A job beside writes measures the run, then rewrites its operations into
  groups of at most 8 MiB. It reads and writes at most 8 MiB at a time. One
  manifest publication between writes selects the packed segment in place of
  the run.
- The packed segment is a new file generation of the run's last segment ID,
  so the next segment's header still names its predecessor. Its groups number
  from the run's first.
- Operations, digests, and the chain do not change. A crash before the
  publication leaves an unselected file for cleanup.
- A pack starts and installs only while no retirement or cleanup runs, and
  retirement waits for a pack. A view change abandons an unfinished pack.
- Suffix installation into a full store packs the best sealed run of its
  new selection, kept or staged, before it rolls. Reads and groups stay
  within the staging bounds. A replaced kept segment stays selected until
  publication and is cleaned up after; a replaced staged one is removed at
  once.
- A staged log takes hardly more segments than its source. Transfer chunks are
  smaller than the groups of a loaded primary, so small chunks wait in memory
  and share a write group. The group is written once it has as many operations
  as a group may, or 128 KiB of bodies, or the log ends. One that does not fit
  the rest of a segment is split there. Where the source wrote larger groups,
  the padding of the smaller ones can take one segment in thirty more. That is
  less than the sixteenth that a leader keeps free of records. Only operations
  of a large part of a segment, which filled the source's segments to the end,
  can need more than that.

## Operator tuning

Defaults live in [`ozzy-config`](../ozzy-config/README.md).

| Key | Tradeoff |
| --- | --- |
| `topics.<t>.segment_bytes` | Fewer rolls and syncs versus coarser retention, RAM, and recovery work |
| `topics.<t>.max_append_bytes` | Largest APPEND (at most 8 MiB); record, operation, and segment limits must all fit it |
| `devices.<d>.workers.backend` | `aio`: Linux AIO with `O_DIRECT` data writes; `pool`: blocking workers |
| `workers.aio_depth` | Kernel-outstanding direct writes, shared by every partition on the controller. More helps only a disk that works on several at once, with several busy partitions; on others each write just takes longer |
| `workers.max_inflight`, `queued_jobs`, `queued_bytes` | Ordinary device jobs: throughput versus RAM |
| `workers.progress_jobs`, `progress_bytes` | Capacity reserved for progress jobs. A leader change writes metadata with them, one job at a time per partition: with few of them, a broker that led hundreds of partitions takes longer to replace |
| Shard `budget` | Backlog of accepted work: burst and stall tolerance versus RAM |

- A segment rolls at its physical or decoded limit, whichever comes first,
  or early at its held-record bound. A store's first segment also ends
  early, between half and all of its capacity at a point its group ID
  picks, so partitions under even load roll and retire apart.
- Backlog must cover write and roll stalls. It cannot fix a sustained disk
  deficit. Transport aliases, reads, and dirty pages need additional RAM.

See the [calibration commands](../ozzy-bench/README.md#disk-calibration).

## Supported failure model

- Supported: Linux local filesystems and process crashes. Other targets refuse
  `O_DSYNC` and `O_DIRECT` opens.
- Barriers rely on filesystem and device honesty and on atomic sector writes.
- `SIGKILL` keeps the OS page cache; it does not model power loss.
- Surviving group authority can permit selected repairs.
- A valid-looking rollback of authority metadata or of a whole store is outside
  the supported model.

## In the code

- `ozzy-journal-segment/src/`: segment codec, metadata, `DURABLE`, indexes,
  checkpoints, recovery.
- `ozzy-journal/src/operation/`: canonical operation bodies.
- `ozzy-core/src/checkpoint.rs`, `dedup/`, `state/snapshot.rs`: checkpoint
  image sections.
- `ozzy-runtime/src/replica_journal/owned/retention/`: retention and cleanup.
- `ozzy-io`, `ozzy-io-aio`, `ozzy-io-pool`: file jobs and backends.
