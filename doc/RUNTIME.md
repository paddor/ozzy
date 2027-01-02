# Runtime

This page covers which thread owns what, when the SDK and broker batch and
confirm, how pressure shows up, and the deployment and telemetry settings.
[Protocol](PROTOCOL.md) owns wire layouts. [Storage](STORAGE.md) owns file
formats. [Overview](OVERVIEW.md) defines the terms.

## Threads and owners

| Thread | Count | Owns |
| --- | --- | --- |
| Dispatcher `ozzy/dispatch` | One per broker | Sockets, sessions, and rights of clients, routing, source pause and resume |
| Broker dispatcher `ozzy/brokers` | One per broker of three | The same for the other brokers: control, repair, and publications between brokers, clock samples, beats |
| OMQ I/O `ozzy/omq/IO/N` | `topology.omq.io_threads` per broker | Connections, framing, socket queues |
| Shard `ozzy/shard/N` | One per `topology.shards` entry | Partition actors, journals, readers, group coordinators |
| Disk worker `ozzy/disk/N` | `write_threads` per `controller` | Segment data writes; with `aio`, only those without `O_DIRECT`. Index build reads and writes |
| Disk progress worker `ozzy/disk/pN` | Up to two per `controller` | Syncs, reads, opens, directory listings, metadata; never queued behind segment data or index builds |
| AIO writer `ozzy/disk/aio` | One per controller with `backend = "aio"` | Linux AIO submission and completion |
| Log writer `ozzy/log` | One per `ozzy serve` or `recover` | Writes what the process logs to stderr |
| Admin owner `ozzy/admin` | One per broker with an `admin` endpoint | Admin endpoint; asks shards for partition status, reads counters and links, deletes consumer groups, has shards move leaders, hands topic and principal requests to the catalog owner |
| SDK owner `ozzy/sdk` | One per `WriterRuntime`; one in a broker after its first admin group deletion | Links, routing, batching, compression, retries, receipts, reader inboxes |
| SDK owner `ozzy/sdk/N` | `owners - 1` per `WriterRuntime::with_owners` | One writer lane: its links, and batching, compression, retries, and receipts of the partition writers placed on it |
| SDK OMQ I/O | `OMQ_IO_THREADS` for `WriterRuntime::new` | SDK connections |

- Each thread owns its mutable state. Partition actors are tasks on a shard.
- Shards are symmetric. Shard 0 has no special duties.
- One `BrokerLinks` holds a control PEER and a data PEER across all brokers,
  plus one SUB per broker for live reads.
- With several SDK owners, writing `BrokerLinks` open one writer lane per
  further owner: its own control and data PEER and link sessions under a
  fresh local identity. A topic writer places its partition writers on the
  first owner and the lanes in turn. APPEND replies return on the lane that
  sent the request, so reply correlation never leaves its owner thread.
  Each lane reserves the configured APPEND limits on its own. Reads,
  groups, and metadata stay on the first owner.
- Dropping an observer, such as a future or a pending record, never cancels
  admitted work.
- Deadlines use monotonic time. Append and retention timestamps use Unix time.

```mermaid
flowchart LR
    C[SDK owner] -->|control and data PEER| D[Dispatcher]
    B[Other brokers] -->|broker PEER and follower PUB| E[Broker dispatcher]
    D -->|inproc lanes| S[Application shards]
    E -->|inproc lanes| S
    S -->|replies and PUB| D
    S -->|replication and PUB| E
    S -->|file jobs| IO[Storage backend]
    IO -->|completions| S
```

## Confirmation boundaries

`cluster.mode` fixes when a writer gets its receipt.

| `cluster.mode` | Evidence before apply and reply |
| --- | --- |
| `single` | Local durable prefix on the sole broker |
| `three` | Matching durable history on the leader and one follower |

- A partition applies records only after the mode's evidence exists. A
  storage wait on one partition leaves the others on the shard runnable.
- Group progress updates wait for the same boundary. Updates that arrive
  while a partition's progress proposal is in flight share the next one.

## Writers

- `send` waits for bounded local admission. Canceling it before admission
  assigns nothing.
- `send_to_partition(record, number)` uses the same admission path for an
  exact zero-based numeric partition. Unknown numbers fail before admission
  or sequence assignment. It never hashes or falls back to another partition.
- Dropping the pending record stops observation only. The record still goes
  out. `confirmed` resolves at the confirmation boundary.
- A waiting `confirmed` wakes only when its own record confirms or the writer
  fails. Simultaneous observers of one record share the per-confirmation
  broadcast that `flush` uses.
- `flush` captures every record admitted before the call, even before it is
  first polled.
- `close` seals admission and confirms the captured prefix. Canceling `close`
  leaves admission sealed.
- Retries keep record identity, multipart boundaries, destination, and bytes.
  Request and session IDs may change.
- A duplicate retry is checked against the original attempt's persisted
  fingerprint, without the original payload or a dedup window. It returns
  the original offsets after the confirmation boundary.
- A retry check reads one operation through the partition's read selectors. A
  new leader loads the newest sealed segment's selectors once. A stored record
  older than that still falls back to a full index snapshot.

### SDK protocol batching

Callers submit individual records. The SDK routes each record to a partition,
then batches per partition. One APPEND holds one partition.
Explicit, keyed, and keyless writes to the same partition share sequences,
batches, and limits. Explicit and keyed sends do not select or move the
keyless partition.

| Rule | Behavior |
| --- | --- |
| Collection delay | None. The SDK never waits to fill a batch. |
| Nothing in flight | Ready records go at once, even a single record |
| APPEND in flight | A partial batch keeps collecting until it is full or that APPEND is confirmed. A record wakes the SDK thread when the batch is probably full, judged by the shape of the records before it, or cannot take it because one of the two is scheduled |
| Full batch or `flush` | Goes at once into a free APPEND slot |
| Records per APPEND | Negotiated limit, capped at 2,048 (`MAX_APPEND_RECORDS`) |
| Large record | A permitted record above the byte target goes alone |
| Oversized record | Over the client's or broker's limits, it fails its `send` with `RecordLimits` |
| Keyless records | Stick to one partition until one batch target of keyless bytes went there, then move to another partition at random; each producer starts at the partition its ID hashes to |

- Every batch is bounded by record count and bytes.
- A partial reply keeps its request slot until all its records confirm.
- Batching never changes retry identity.

`SharedTopicWriterConfig::new` sets four outstanding APPENDs per partition and a
64 KiB target.

- Per-partition intake bounds add up over a producer's partitions.
  `pending_bytes` caps the sum, so a saturated SDK owner makes `send` wait
  instead of queueing records behind it for hundreds of milliseconds.
- Each handle, including a `try_clone`, has its own budget. Confirmations
  return its bytes; failed and canceled sends never keep them.
- `copy_record` copies a record into one of the handle's reused 64 KiB
  buffers instead of an allocation of its own; the Java SDK's `send` uses it.
  The SDK owner that drops a confirmed record then frees nothing, and the
  handle reuses a buffer once all its records are gone. One held record keeps
  its whole buffer, so a handle keeps at most `pending_bytes` of buffers
  (4 MiB without it). Past that, and for records over 16 KiB, a copy gets its
  own allocation. Records up to 128 bytes stay inline.

| Field | Effect |
| --- | --- |
| `batch_target_bytes` | Uncompressed grouping target |
| `inflight_appends` | Outstanding APPENDs per partition, including partial replies: 1 to 64, since brokers keep the results of that many for retries |
| `pending_bytes` | Admitted, unconfirmed bytes per producer handle across its partitions. `send` waits beyond it; an empty budget admits any record. `None` (the default) bounds each partition only. |
| `compress_payloads` | Try the runtime handle's whole-APPEND codec (default LZ4). Turn off when the transport handles compression. |

`WriterRuntime::with_zstd()` selects dictionary-free Zstd at level -4
(`ZSTD_LEVEL`). `with_zstd_level(level)` selects another level from -7
through 4. Zstd tries APPENDs of at least 384 bytes and sends raw if
compression would expand them or break even. Scheduled batches stay raw.

- Zstd APPENDs are experimental: less tested and measured than LZ4.
- On JSON records at high rates, Zstd sent about 12% fewer bytes than LZ4,
  for more producer and consumer CPU and a lower maximum rate. Small
  APPENDs at low rates gained nothing.
- It suits producers that pay per byte or have slow links or small disks,
  and have CPU to spare.

## Python bindings

[BINDINGS.md](BINDINGS.md) owns the contract every binding keeps; this
section and the next hold the Python and Java details.

`bindings/python` delegates log operations to `ozzy`'s `BrokerLinks`,
`SharedTopicWriter`, and `TopicReader`. Both Python APIs share those Rust
implementations and the existing owned SDK runtime. Python adds input conversion,
typed values, context managers, and interpreter scheduling only.

Python `ClientConfig.compression` maps `lz4` (the default), `zstd`
(experimental), and `raw` to the writer runtime's codec and
`SharedTopicWriterConfig.compress_payloads`. Adaptive packing, fallback,
and decoding remain in Rust. Python wheels include OMQ LZ4 transport support;
endpoint schemes select transport compression independently of APPEND packing.
`reader_queue_messages` defaults to 32 and accepts 1 through 64. The Rust
reader reservation charges its queues and retained aliases before opening.
Producer `max_records` and `max_parts` do not limit inbound publications.
`reader_max_records` and `reader_max_parts` independently bound receive frames,
defaulting to 2,048 each; receive reservations use these bounds. Raw broker
publications may combine more records than any one producer APPEND.

Ready blocking sends, receives, and confirmations poll inline with a cached
caller waker; waiting releases the GIL, remains interruptible, and accepts a
timeout that cancels the SDK future. Native awaitables poll SDK futures from
asyncio and implement the coroutine protocol. Their wakers never take the GIL:
a woken task queues itself and signals one socket per event loop, whose reader
resolves every queued asyncio future in one pass. SDK and transport threads
therefore never wait for Python. Lifecycle awaitables poll and drop with the
GIL released because dropping SDK owners joins threads.
The asyncio facade probes Rust admission, ready records, and confirmations
directly; it creates a native awaitable only when the operation would wait.
An admission probe that cannot proceed assigns no sequence and retains no input.
An exclusive lease moves a mutable SDK handle out of its Python object for any
operation that may wait, blocking or asyncio, then returns it on completion,
timeout, or cancellation. Other operations borrow the handle only for Rust
work that runs no Python code, so a lease dropped by garbage collection always
finds its owner unborrowed. `SyncWrapper` requires exclusive Rust access
without a mutex. Concurrent operations on a leased handle raise `BusyError`;
immutable receipt observers may run together. A flush captures its prefix,
then waits without a lease. Producer and consumer opens clone the client's
shared links and wait without its lease, so threads and tasks may open handles
concurrently; connect and close lease the client. SDK admission, identity, retry, checkpoint, and
close semantics remain owned by the Rust implementation.
Native handle destruction releases the GIL while dropping Rust state.
Owners record the process's fork generation, advanced by
`os.register_at_fork`; a child rejects and never drops inherited owners.
`bytes` inputs copy directly into Rust SDK storage, keeping small records
inline; other buffers are copied once and their storage moves into admission.
Receipts retain native IDs and format only requested properties. Records copy
payload parts into Python bytes on delivery, so retained records hold no
receive frame.
Python `Consumer.stats()` exposes the Rust reader's live deliveries, replayed
records, and live gap transitions, including its final counters after close.

## Java bindings

`bindings/java` calls the same `BrokerLinks`, `SharedTopicWriter`, and
`TopicReader` as Python. Both bindings share `bindings/common`
(`ozzy_bindings`): checked reservations, the client session, opens, send
routing, the probe, and group acknowledgment. JNI handles lifecycle, multipart conversion, and async setup;
FFM polls ready single-buffer admission, reads, and confirmations directly.
Java adds no network queues, protocol codecs, retry state, or batching worker.

Java atomically leases one mutable native handle per operation. JNI moves its
owned box into a Rust SDK future and restores it before returning the lease.
A flush captures its prefix during the call and waits without the lease.
Producer and consumer opens clone the client's shared links during the call,
so concurrent opens on one client proceed.
One fixed binding executor polls waiting futures; it owns no transport state.
A blocking read on a platform thread skips it: the caller polls the read in a
downcall, parked between polls and woken by the SDK directly. Each downcall
returns within 50 ms, so interruption still ends the read. Virtual threads use
the executor and keep their carriers free.
Client close joins SDK and transport threads on a blocking thread, never on
that executor. Cancellation waits for lease return. If Rust already produced a
result, cancellation loses and the future delivers it, preserving reader
progress. Timeouts cancel on the completion pool, so a lease wait never stalls
a shared timer thread. Close seals admission before waiting, and canceled closes
remain sealed.

Native callbacks prepare values and release leases before completing Java
futures. A result produced during the starting call completes inline, before
any continuation exists; a blocking waiter completes its own future; other
completions run on the binding's completion pool (`ozzy-callback-N`, sized
like the common pool). Common-pool workers erase thread locals after each
task, which would reset or leak per-thread state of user callbacks on every
completion. User callbacks never execute on SDK owner or binding executor
threads. A native operation that ends without a result, such as a failed
delivery, completes exceptionally. Pending confirmations are
immutable shared observers; reachability fences prevent their native storage
from being reclaimed during concurrent calls. Explicit close cleans mutable
handles; Cleaner is their leak fallback.
Each pending handle is one strong count of the Rust observer. Handles share one
Cleaner registration per group of at most 64 admissions, released in one
native call. The producer's existing lease serializes group construction;
each observer keeps its group reachable during native calls. Group cleanup
owns each handle exactly once. One retained observer can retain up to 64 native
observation handles, never their payloads. Closing the producer drops its
current group reference without invalidating surviving observers.

FFM copies single inputs directly into Rust SDK storage; multipart inputs pack
into one Java array copied once into native storage. Receive calls expose
payload views only while Java holds the consumer lease; Java copies them before
returning an immutable record. Native receive backing remains bounded to one
cached record, and no native payload pointer escapes. UUIDs remain two integers
until requested, and unsigned offsets/epochs retain their bits in Java longs.
Scalar failures use caller-owned output storage, including on virtual threads.

## Readers

[Protocol](PROTOCOL.md) owns the reader exchange and its socket planes.

| Event | Behavior |
| --- | --- |
| Subscribe | Resolve the start selector once, then read confirmed history |
| Applied end | Wait for the next append; no polling |
| Live record | Arrives over PUB; only confirmed, applied records are published |
| Gap, reconnect, or silence | Resubscribe over PEER from the next undelivered offset |
| Behind retention | Fail with `TopicReaderError::RetentionGap`; readers do not extend retention |

- PUB and PEER replay merge by offset. The reader drops duplicates.
- The SDK thread hands out all publications that are ready, up to 32 or 2 MiB,
  and then wakes each of their readers once. With many small publications the
  wakes cost more than the publications, and a late SDK thread falls behind
  further with a wake for each.
- An inbox wakes only its own reader: for input, and for a released frame once
  the reader waits for one to subscribe with. Room in an inbox and a canceled
  replay wake only the SDK thread, which may try a paused source again. A signal
  shared by all readers would wake hundreds of threads each time one goes live.
- One poll of a reader visits all its partitions, and those that took
  something again. It waits only once none has anything left to take. A wake
  names no partition, so a round spread over several polls would miss the
  partitions it had passed.
- A reader's SUB joins a partition's live topic once the broker replies
  SUBSCRIBED, which admits it. The reader goes live after eight publications
  in a row, each within 20 times `refresh` of the one before: 2 s by default.
  A partition with rarer records keeps its replay and gets every record on
  both paths. To cancel the replay for each record, and to open another after
  the silence, took more messages.
- A publication that finds the reader's own inbox full returns it to replay
  at once, and so does one with more records or bytes than the client's receive
  limits. The SUB itself accepts the largest APPEND a topic may have: OMQ closes
  the connection for a message above its limit. Any other lost publication shows as a gap when the next one comes,
  or as the silence after it.
- Going live cancels only the replay stream, so the grant and the SUBSCRIBE
  stay. An acceptance after a reset or a quiet refresh renews the SUBSCRIBE,
  which the broker may have refused or revoked meanwhile; a replay that
  repairs a gap keeps it. Readers of one partition share the SUBSCRIBE of
  their SUB, so a renewal sends another one and no CANCEL: the topic's other
  readers miss nothing. The SUB cancels the topic once its last subscription
  ends, before the broker closes a connection that keeps it.
- `TopicReaderConfig::refresh` sets how often a partition without a leader
  asks for its route. A live partition checks for a lost final record after
  20 of these intervals without one. Brokers report a new leader on their own, and refuse requests
  for partitions they do not lead. So a partition that a broker serves asks
  only after 64 of these intervals without a record.
- SUBSCRIBED reports the confirmed end. A replay that stays quiet short of
  it, or of a held publication, lost its final frame, as when the data
  connection was still reconnecting. The reader subscribes again from its
  next offset. The wait starts at `refresh`, or at four times what the replay's
  messages lately took, and doubles, up to 64 times `refresh`, until replay
  delivers again. A busy broker is not taken for a lost frame that way.
- When a new data connection to a broker is ready, every replay from it ends, and
  its reader subscribes again. A reader that has everything up to the confirmed
  end would not notice that a later record went down with the old connection.
- A SUBSCRIBE that replaces a replay takes over the storage read that runs for
  the same offset, so a reader that asks too early costs no second read.
- Closing a known subscription waits for earlier replay cancellation, then
  requests full release even if the earlier request failed. Close fails if
  the full release cannot be confirmed.
- Reader ACK observes delivery, not application processing. Save a
  checkpoint only after processing.

### Consumer groups

- `GroupReader` heartbeats from the SDK owner, even while the application
  does not poll.
- Each owned partition has a processing window (`GroupReaderConfig::window`,
  4,096 records by default). Records leave it once their progress commit
  is durable, so the window must cover the commit round trip and the commit
  interval at full rate. A full window stops delivery for that partition
  only.
- Acknowledgments advance a contiguous cursor. An unacknowledged record
  holds the cursor and is redelivered to the partition's next owner.
- Each partition has one progress commit in flight, carrying every
  acknowledgment since the previous one. Commits start
  `GroupReaderConfig::commit_interval` apart (50 ms by default), so the
  acknowledgments of one interval share one broker journal write. Zero
  commits as soon as the previous commit confirms.
- A commit starts before the interval ends once a quarter of the window
  waits for it, so a busy partition keeps room to deliver. A partition idle
  for an interval commits its next acknowledgment at once.
- Revocation stops delivery at once. The member keeps the partition until its
  submitted acknowledgments confirm or `GroupReaderConfig::drain` passes. A
  revoked partition commits without waiting for the interval.
- `close` waits only for submitted acknowledgments, then leaves, so partitions
  move without a membership timeout.
- `BrokerLinks::delete_group` is idempotent; a retry completes a failed
  delete. Readers of the deleted group stop with `GroupReaderError::Deleted`.
- `BrokerLinks::reset_group` has a group go on from another offset, on one
  partition or on all. It refuses a group whose members do not leave within
  a second. A retry completes a failed reset; members that join meanwhile
  keep the partitions they already got where they are, and the reset fails
  there.

### Follower catch-up

Normal replication uses PUB/SUB. Votes, probes, and bounded repair use the
broker PEER, repair over connections of its own. [Replication](REPLICATION.md#receipt-and-repair)
owns receipt and vote evidence.

## Backpressure isolation

Transport pressure controls flow. No owner waits on a full destination while
other work is ready.

On the broker:

- Clients and the other brokers have a dispatcher each, with its own sockets,
  lanes, and queues. So traffic between brokers, which carries the votes of all
  partitions, never waits behind that of clients, nor the other way round.
- Each shard has two input lanes from each dispatcher, visited in this order:
  broker control, client control, broker data, producer data. Each visit is
  bounded by count and bytes.
- Data and control have separate shard budgets. Data cannot borrow control
  capacity.
- A full lane for a PEER input pauses that one connection. Other connections
  keep flowing. The transport carries the pause back to the sender.
- The dispatcher answers topic lookups and routing watches itself. While a
  peer's control replies fill their queue, its next such request pauses that
  connection until a reply leaves. No answer is dropped for room.
- A full lane for follower PUB input drops the frame. The follower repairs
  over PEER.
- A full PUB socket keeps its refused frame until OMQ reports space. That
  socket takes no other frame meanwhile, so the shards behind it hold
  intake. Inside OMQ a slow subscriber still loses frames and repairs over
  PEER.
- A dispatcher takes up to 16 messages from a socket at a time, and up to 2 MiB.
- A reply to a full destination waits for that destination's send progress.
  Later replies to it keep their order. Other destinations continue.
- For each destination the dispatcher queues as many control replies as all
  shards hand over at once. A shard sets a destination whose queue is full aside
  and offers its oldest reply again 10 ms later, then after twice the time, up to
  160 ms. Its later replies wait behind that one. A destination set aside costs
  the others no turns, however many there are. When a shard's port to the
  dispatcher is full, it goes on as soon as there is room.
- Partitions whose message finds no room line up for that destination. Room
  that gets free wakes as many of them as it fits, oldest first. So a client
  that reads hundreds of a shard's partitions slowly costs the shard no more
  visits than its messages.
- Dequeue frees a queue slot. Bytes return when the last payload alias drops.
- The dispatcher queues copies of control frames up to 4 KiB, so frames that wait
  there or in OMQ for a stalled peer hold no shard budget. The bounds of both
  queues limit them.
- A shard sends up to 64 publications before subscribers release the first, and
  no more bytes than two of the largest messages. The dispatcher answers none.
  One that finds no room for a second drops. PEER repairs it.
- A subscriber that takes nothing keeps up to 64 messages in OMQ. Publications
  that are out for 100 ms therefore no longer count towards that limit, but
  towards one of 1,024 messages and four times the bytes. Without that, one
  stopped consumer would end live delivery for all.
- A shard hands over what is for the other brokers first, since writes wait for
  them. To each dispatcher it sends control replies such as confirmations, then
  publications, which cost OMQ one write per subscriber, and then replayed records
  or repair.
- A partition's next small publication waits until the last one is released, so
  records that come meanwhile share it, but for 20 ms at most. Compressed batches
  below 16 KiB of records are copied into it as stored, still compressed. After a
  message with 16 KiB or more the next one follows at once, up to eight of them.
- OMQ provides fairness between connections inside each socket.
- Both ends of a TCP or IPC connection send OMQ heartbeats every 5 s, and close
  it after 15 s without an answer. A host that lost its power or its network
  closes nothing itself. Its clients would keep their places in `max_clients`,
  and a client would wait forever on a connection its restarted broker does not
  know.

On the SDK:

- `send` waits while the writer's local intake is full.
- A request to a broker takes one of a fixed number of slots until its reply.
  A caller that finds none free waits in a task of the SDK owner, so one that
  is no longer polled takes no slot from the others. A slot that comes after
  the caller gave up goes to the next.
- A full live lane drops publications. The reader repairs them over PEER.
- A full replay lane pauses that broker source. Readers sharing a connection
  share that pressure. `ReaderLinkLimits` bounds both lanes.
- The pause ends after 50 ms when another reader waits for records of that
  broker: the SDK cancels the replay of the full reader. That one keeps what
  it has queued, and subscribes again from its position once it is read. So
  a reader nobody reads cannot hold up the others.
- PUB owns separate backing and drops under pressure, so a slow consumer
  cannot pin writer memory.
- The partitions of a shard write messages for readers to one buffer. Up to
  64 KiB leave as a copy of their size. A larger message takes the buffer
  along, up to eight at a time, and more leave as copies. So a partition with
  little traffic does not cost a buffer for the largest message.

## Partition scheduling

- Each partition wakes on its own events: storage completions, proposals,
  returned buffers, delivered input, and its next timer.
- A shard turn delivers input first, then visits the marked partitions.
  A visit repeats, up to four rounds, while the partition makes progress or
  wakes itself, instead of waiting for later turns.
- An input that its partition has no room for waits, and so do the later ones
  of its lane. Any visit that got a partition on may have made room, so the
  shard then turns once more and offers the input again.
- Freed reply slots and returned port capacity wake the shard only after a
  send was refused.
- All readers of a partition share one read buffer, one read at a time. A
  reader holds it only while its read runs or its records are on their way
  out. When the journal takes no read at the moment, it gives the buffer back.
- A partition checks which clients are still connected when a link changed,
  not at each visit.
- Detached storage jobs, such as sealed index builds, get two polls per
  journal turn, each at most two cooperative steps. A long build runs
  between partition steps instead of holding the shard for tens of
  milliseconds.
- Sealed index builds of all partitions on a shard share two polls per
  shard turn; a build waiting for I/O spends none. Partitions that roll
  together then do not stretch every turn, and the rolls still running,
  which wait for a turn between their metadata writes, finish sooner. A
  journal driven outside a turn, such as one draining for shutdown, builds
  without the allowance.
- A partition whose leader suspects stalled storage wakes when the shard's
  storage lane completes any job, also one of another partition.
- The shard finds marked partitions in a bit set and due timers in an
  ordered set, so a turn costs what it visits, not what the shard holds.
  After a turn it looks only at the partitions it visited for a new leader, a
  route to tell clients, or progress that needs a first start.
- A periodic safety sweep visits the next sixteen partitions, so a shard
  with more takes several intervals to see each once. Work that only the
  sweep finds counts as `partition_sweep_progress`; a nonzero value means a
  missed wakeup.
- A partition with held scheduled records wakes when the earliest
  committed one is due, by the journal clock. While the
  [clock guard](REPLICATION.md#clock-guard) pauses, it checks once per second.
- The guard signals the shards when the clocks agree again, or when its look
  finds this clock stepped forward since the last look or since any reading
  in between. A shard then visits every partition, which re-arms its release,
  age retention, and idle expiry timers by the clock as it is now. The guard
  looks at least once per second.

### Release steps

Only the leader releases, one step at a time.

- The owner picks the due records from its held index.
- A detached job reads their `Schedule` or `Carry` operations beside writes.
- The `Release` waits for pipeline room, then validates before queued
  producer requests. In disk quorum it also waits for a free live slot,
  since it holds no ingress permit.
- The next step starts once this `Release` commits. Under load, each step
  takes more records.
- A step fills at most one proposal arena from at most 1024 operations, and
  reads at most 16 MiB of them from storage.
- It waits for shard memory when none is free. That wait is no stalled
  storage, so the leader keeps its view. It ends when the broker stops or
  another copy leads.
- Each delay partition keeps up to 4 MiB of held operation bodies in
  memory, so most steps read no storage.
- Held state also keeps where up to 65536 held operations per partition
  were written. Steps read those there, in the detached job. One read takes
  operations that lie close together, up to 256 KiB, and up to 8 reads run at
  the same time. A step reads the header of each segment once.
- Other operations, as after a restart or a pack, are read through a
  journal index snapshot. Steps reuse it while it covers their operations.
  It pins its segments until the next build or storage cleanup.
- With no sealed held record loaded, a step loads the next ones from the
  sealed indexes. The next step starts at once.
- Loads read only sealed indexes this owner validated, with no scan of the
  active segment. They reuse the opened indexes until a segment seals or
  retires, or storage cleanup runs.
- Every copy, leader or follower, also loads the next sealed held rows
  beside writes once at most half its window is loaded. It reads only the
  rows the window lacks, one such load at a time. Steps and follower checks
  then rarely wait for a load.
- A follower loads inline when a `Release` passes held rows it has not
  loaded.
- A load read before another one installed, or before the held index was
  rebuilt, is dropped.
- A due retention turn goes first.
- A step that builds nothing, or is not admitted, waits 10 ms. A refused
  one waits 100 ms.
- A leader's retention turn can name a carry target. Steps then carry held
  rows up to it, in position order, into one `Carry` per step. A `Carry` is
  timestamped at validation. Carrying and releasing alternate.

## Storage backends

- Backends own file handles, buffers, admission, and execution. Shards make no
  filesystem calls.
- `backend = "aio"` uses Linux AIO for direct writes plus blocking helpers for
  other file work. `backend = "pool"` uses blocking workers for everything.
  Both keep the same contract. Ozzy does not use io_uring.
- Devices with the same `controller` share one backend and its budgets.
- Queued, running, and canceled-but-unsettled jobs stay charged. Cancellation
  never frees a running job's buffers or handles.
- Only completions that match the current journal generation advance journal
  state.
- Segment write handles stay open until roll or shutdown.
- A handle holds a descriptor only while its shard's share of
  `open_handles` has room. When the share is spent, the handles used
  longest ago give their descriptors up and open their paths again at the
  next use. The backend follows its own renames and removals. A file whose
  name is gone and a locked file keep their descriptors. A locked file, one
  per configured partition, takes no share. Another file at a
  parked handle's path fails the next use.
- A leader keeps its latest committed batches for a copy that lacks some. All
  partitions of a shard share an eighth of the leader memory for that, in bytes
  and in buffers. What is not kept is read from disk. At rest a partition keeps
  none.
- Follower replay buffers take a bounded share of the shard's
  `budget.resident_bytes`. Partition readers split `budget.read_bytes`,
  reserved beside it.

## Local ring exceptions

Cross-thread work uses OMQ inproc sockets, including dispatcher-shard lanes.
Four places use typed local queues instead:

- SDK caller lanes. Application handles pass owned Rust values (records,
  commands, receipts) to the SDK owner over bounded typed queues.
- SDK reader inboxes. The SDK owner passes each followed partition's replay
  and publications to its reader over two bounded `yring` queues. It owns
  the sending ends, the reader the receiving ones. A client may follow
  thousands of partitions, and two socket pairs for each took hundreds of
  KiB per partition.
- Storage jobs. Shards submit jobs to a backend and receive completions over
  bounded rings. The backend's fixed workers share its file table.
- Embedder logs. A `Log` handle from `Broker::log` sends owned requests
  (record batches, reads, trims, step-downs) over one bounded queue per
  partition. The shard polls it under the partition's waker and answers
  on one-shot channels; the partition's role goes out on a watch channel.
  A partition without a retention policy keeps every segment until its
  writer trims. Each copy then schedules a retention turn when it sees the
  floor move and retires the sealed segments wholly below it.

## Runtime logs

An embedder creates and deletes logs while the broker runs, with
`Broker::create_log` and `Broker::delete_log`. A runtime log is one
partition with one writer, reached only through its `Log` handle from
`Broker::runtime_log`: it has no client intake, readers, or consumer groups.

- The embedder orders creation and deletion across brokers and gives every
  member the same spec: log ID, incarnation, and one or three members. Ozzy
  keeps no cluster-wide catalog.
- One member makes a single durable log on that broker alone. Three members
  make a replicated group, which elects once two copies exist. A log never
  changes between the two.
- The log's shard on each broker follows from its ID and that broker's devices
  and shards, so every broker knows where each copy lives without asking. The
  ID chooses the device, then one of its shards: a store stays where it is when
  the shards change. A broker does not start with a store on the wrong device.
- A command goes to the owning shard over a bounded queue. The shard records
  the log, formats its store, starts its actor, and publishes its broker
  route and handle. Storage steps run as shard jobs beside the partitions.
- Deletion withdraws the route, takes the actor out of the shard, drains
  it, and removes the store. Open requests end; the handle reports
  `Stopped`. The record stays as a tombstone: an ID is formatted at most
  once per broker.
- At start a shard opens its recorded logs again, eight at a time, finishes
  interrupted deletions, and discards creations that never finished.
  `Broker::ready` waits for them. A recorded log that cannot open stops
  the shard, with one exception: a replicated log whose store is gone, or
  was left half made or in the middle of a recovery, comes back as a
  nonvoting copy.
- A broker that [replaces a lost one](REPLICATION.md#replacing-a-broker)
  creates every replicated log as a nonvoting copy until
  `Broker::end_replacement`. `Broker::replaced` tells when that is safe.
- The `[logs]` class sets the append bound, the number of logs per broker,
  and the segment size of a log whose spec names none. A spec may name its
  own: small segments for many idle logs, large ones for a busy or large
  log. A log keeps the sizes it was created with.
- An empty log, like any partition, holds one segment. Its spare is allocated
  once the active segment is a quarter full.
- Only the broker dispatcher routes to a runtime log. It holds no leader
  observations. Followers check the view of every PREPARE.

## Runtime topics

With `[runtime_topics]`, topics are created, given other retention or more
partitions, and deleted while the brokers run: by `Broker::create_topic`,
`Broker::set_retention`, `Broker::add_partitions`, and `Broker::delete_topic`, or
over the [admin endpoint](PROTOCOL.md#admin-console). A created topic serves SDK
clients as a configured one does: lookup, writers, readers, consumer
groups, retention, deduplication, delay.

- A created topic lives on every broker. Its partitions are runtime logs
  with a client intake: one store, record, and actor each, placed on a
  shard by the partition's group ID.
- The catalog orders these changes. It is the topic `__catalog`:
  one partition that every broker with `[runtime_topics]` or a
  `public_key` creates at start. Its entries are create (the whole topic:
  ID, name, partition count, policies), set retention (the topic ID and the
  targets that change), add partitions (the topic ID and the new count), delete
  (the topic ID), and set and remove [principal](#principals).
- Each broker runs one catalog owner thread (`ozzy/catalog`). It reaches
  the catalog as an SDK client does: it links to every broker, appends
  the requests of its own broker, and reads every entry in offset order.
  It counts as one client of each broker.
- A broker applies an entry by creating or deleting its own copies of the
  topic's partitions. The entries alone decide whether a create or delete
  is accepted (name taken, class full, unknown or deleted ID), so every
  broker decides alike. A creation carries the limits and sizes in the class
  of the broker that was asked: an entry means the same after the class
  changed, and a copy made later has the sizes of the others. The catalog
  topic has sizes of its own, which no configuration changes. Clients negotiate
  the smallest append bound of all topics with a broker, so a topic created with
  a smaller one takes appends up to that.
- New retention targets first go into each broker's record of the partition.
  The partition's leader then proposes them to its copies; see
  [retention](STORAGE.md#retention). The offset of the catalog entry orders
  them, so a broker that was down cannot undo a change it missed. A target that an
  entry leaves out stays as the entries before it made it, so changes of one topic
  through two brokers do not undo each other. The targets of a configured topic
  change with the configuration, at a restart.
- A topic gets more partitions within `max_partitions` of the class that the asked
  broker has, never fewer. As many as it has changes nothing. The count of a
  configured topic comes from the configuration, which a restart does not change.
- A broker makes the added partitions first, then has the records of the others say
  the new count. It serves the old count until it has all of them. After a restart
  between the two it goes on from the catalog.
- Clients that use a partition of the topic hear of the new count, look the topic
  up again, and use it: writers for the next record, readers of the whole topic from
  the first record of an added partition, groups the same. A reader of named
  partitions stays with those. A client whose own bounds are too small for the added
  partitions gets an error from the next call.
- A broker that is behind answers a lookup with the count it has. A client that
  heard of more, or whose checkpoint or filter names more, waits for the other
  brokers, also for those it is not connected to yet, until its request timeout, and
  takes the largest count. Otherwise it starts with what it was told and gets the
  rest as added partitions, read from their first record.
- A request answers once its entry is confirmed and the answering broker
  applied it. The other brokers follow; a new topic serves once two
  copies of a partition exist. The same create again answers the same.
- A broker whose storage cannot make its copy of a topic or of an added partition,
  remove that of a deleted one, or record new retention targets, logs it, goes on with other
  topics, and tries again every 5 seconds. What it made of a new copy is
  discarded first. Until then an existing copy keeps its old targets, and a new
  topic that needs the deleted one's name or room waits there. The copy of the
  catalog itself is made again in the same way: without it the broker takes no
  requests and no entries. A copy that was made and could not be put into
  service stays missing until a restart.
- A request the catalog cannot take within 30 seconds, for example
  without a quorum, fails. Its entry may still be confirmed later: ask
  again or list the topics.
- A broker that was down applies what it missed when it returns. At each
  start a broker decides the catalog from its first entry to the end it
  finds, then makes its copies match: it removes the copies of topics
  deleted meanwhile, then creates the missing ones. A copy that no entry
  accounts for stays, and the broker logs it. A topic created and
  deleted while it was down never touches its disk. Its own requests wait
  until then.
- A broker that cannot create its copy of an accepted topic (storage, or
  a bound of its own) logs the reason, goes on with later entries, and
  tries again as above.
- Deletion withdraws the routes, ends open requests, stops the actors,
  and removes the stores and their records. Consumer groups of the topic
  end with it. IDs are never reused: the catalog keeps the IDs of deleted
  topics. A deleted topic's name is free again. Configured topics cannot
  be deleted.
- The class bounds what one broker holds: `max_topics` and
  `max_partitions`, with the append bound and default segment size of
  every created topic. The dispatchers size their routes for them at start.
- Without keys any client that can produce may append to `__catalog`; with
  keys only brokers may. An entry that does not decode is skipped, except
  as [principals](#principals) need it.
- One task makes and removes a broker's copies, in the order of the entries.
  Entries for principals do not wait for it, so a device that hangs delays no
  revocation. Requests for topics take at most 48 of the 64 places in a
  broker's catalog owner.

## Principals

A principal is a client's name, its public keys, and its rights per topic.
Brokers with a `public_key` hold the principals in the catalog. One with a
password in place of keys, or beside them, is a user of the
[Kafka gateway](../gateways/kafka/README.md#users).

- Every socket such a broker binds is a CURVE server. Its authenticator admits
  a broker's node ID and repair labels only with that broker's key, and any
  other identity only with the known key the node ID names
  (`ozzy_runtime::security`). It reads the policy of the moment.
- A dialing socket names the key of each broker it connects to. Broker and SDK
  sockets never fall back to an open connection.
- A socket whose key a broker refuses dials it again every second: the broker
  may be starting, or an admin adds the key later.
- The refused end only sees that nobody answers. The broker logs the key, where
  it came from, and why, once in ten minutes per key and for 32 keys at most, and
  counts each refusal as `client_key_refusal`. Before it has read the catalog it
  does so only for a peer with a broker's node ID: any other key may be a
  principal's.
- Simulated brokers use inproc, which proves nothing. They believe the key a
  node ID names. The rest of the design: [AUTH.md](AUTH.md).

- An admin sets, removes, and lists them over the
  [admin endpoint](PROTOCOL.md#admin-console). A change names the version
  it replaces, the offset of the entry that set the principal last. The
  entries alone decide whether it is accepted (version, key held by
  another principal, 1,024 principals), so every broker decides alike.
- The broker that takes a request first refuses a malformed principal and
  a key that its own configuration gives to a broker or an admin. If
  another broker admits such a key, the configuration wins here.
- The catalog owner publishes brokers, admins, and principals as one
  immutable policy: once it decided the entries it found at start, and
  after each accepted change, before it answers. Until then the policy
  holds what the configuration names.
- An entry that does not decode may have taken rights away. From there on
  the broker gives no principal any right, logs the entry's offset as an
  error, and refuses to list or change principals. Topics work on. A reset,
  an entry of its own, removes every principal and ends this.
- A broker that is connected to no other one refuses to list principals: its
  list may be old, and a Kafka gateway signs users in by it.

### Rights

A client's node ID starts with the tag of its public key, so the ID names the
principal, admin, or broker that holds the key.

| Right | Client commands | Admin requests |
| --- | --- | --- |
| `write` | OPEN_PRODUCER, APPEND | |
| `read` | SUBSCRIBE, ACK, UNSUBSCRIBE, GROUP_JOIN, GROUP_ASSIGN, GROUP_INSPECT, PROGRESS_COMMIT | |
| `manage` | GROUP_INSPECT, GROUP_DELETE, and the GROUP_ASSIGN that retires or resets a group | delete group, reset group, create topic, set retention, add partitions, delete topic, move leader |
| `observe` | | broker, counters, partitions, connections, clients, devices, logs, topics |
| any of the first three | topic lookup, routing watch | |
| `gateway` | | principals |

- `write`, `read`, and `manage` hold for the topics their patterns name. A
  pattern is an exact name, or a prefix and `*`. None covers a topic whose name
  starts with `_`: those are for brokers. `kafka-groups` and
  `kafka-transactions` need their exact names.
- Admins, whom the configuration names, have every right, and only they set and
  remove principals. A `gateway` lists them, to know its Kafka users.
- Brokers do not use `groups`, the consumer groups a user may use through a
  gateway, nor the password: gateways check those.
- The dispatcher checks each command before it reaches a shard, by the topic of
  the partition it names. Without the right it answers NACK 3, permanent. A
  lookup gets that answer whether or not the topic exists.
- A broker does not answer the HELLO of a node ID it does not know. Such a
  client takes no place in `max_clients`. Principals leave an eighth of these
  places, at most 32, to admins and brokers.
- When the policy changes, the dispatcher closes the connections of the clients
  whose principal changed in any way or is gone, and those of their live
  readers, which ends their sessions and subscriptions. The SDK connects again
  and works on under the new rights.
- `read` covers all SDK consumer groups of a topic: its readers can disturb each
  other's groups.

## Shutdown and failure

- On `SIGINT` or `SIGTERM` a broker of three first hands what it leads to the
  other two, as `Broker::leave` does. Each shard moves four partitions at first,
  and one more at once for each that another broker serves. It tries every other
  broker once, since a try holds writes for up to a second. After five seconds
  the broker stops with what it still leads, and those partitions wait for an
  election.
- Then, or on `Broker::shutdown` alone, the dispatchers and shards stop. Shards
  drain accepted journal work. The backend then finishes accepted
  physical jobs and stops its workers.
- An unexpected exit of a shard or a dispatcher starts the same drain. The
  broker then reports the failure.

## Deployment configuration

One TOML file describes the whole deployment. Each broker process selects its
entry with `--broker NAME`. The [`ozzy-config` README](../ozzy-config/README.md)
owns the key reference, defaults, and validation rules; this section covers
what the keys mean at runtime.

### Endpoints

| Key in `[brokers.NAME.endpoints]` | Socket |
| --- | --- |
| `peer` | Control PEER: sessions, confirmations, subscription control |
| `data_peer` | Data PEER: APPENDs and replay |
| `reader_pub` | PUB for live consumer records |
| `broker_peer` | PEER for the other brokers: votes, acknowledgements, and repair; required with `mode = "three"` |
| `follower_pub` | PUB for live follower replication; required with `mode = "three"` |
| `admin` | Optional PEER for the [admin console](PROTOCOL.md#admin-console). `ipc://` or `inproc://`; brokers with a `public_key` also allow `tcp://` |
| `local.peer`, `local.data_peer`, `local.reader_pub` | Optional second endpoint of the first three sockets, for clients on the broker's host |
| `kafka`, `kafka_advertised` | Optional TCP listener of the Kafka gateway beside the broker, and the address Kafka clients reach it at |

- Each endpoint is both the bind and the connect address. Schemes are
  `tcp://`, `ipc://`, and `inproc://`.
- A socket with a local endpoint binds both. Topic metadata keeps naming
  the main endpoints. A client on the broker's host is configured with the
  local ones for that broker (`ozzy::deployment::Deployment::brokers`) and
  reads live records from the local `reader_pub`.
- Local endpoints share their socket's receive buffers: `ipc://` beside
  plain `tcp://` or `ipc://`. Compressed deployments have none.
- `lz4+tcp://` and `zstd+tcp://` compress each connection on its OMQ I/O
  thread, separate from APPEND and segment compression. They need the broker
  feature `lz4-transport` or `zstd-transport`.
- A deployment compresses every endpoint or none, because a broker receives
  through one buffer profile.

### Limits

`[limits]` bounds topics, partitions, and clients. One `BrokerLinks` counts
once against `max_clients` per broker, however many readers and writers it
runs. A HELLO beyond `max_clients` is dropped, counted as
`client_limit_refusal`, and logged. The client times out.

### Topology

| Key in `[brokers.NAME.topology]` | Meaning |
| --- | --- |
| `omq.io_threads` | OMQ I/O threads; unset: 2, or an injected context's count |
| `omq.ingress.bytes_per_second`, `.burst_bytes` | Aggregate incoming network rate and burst |
| `omq.egress.bytes_per_second`, `.burst_bytes` | Aggregate outgoing network rate and burst |
| `dispatcher.cpu`, `dispatcher.numa_node` | Affinity of the dispatcher for clients |
| `broker_dispatcher.cpu`, `broker_dispatcher.numa_node` | Affinity of the dispatcher for the other brokers |
| `shards[].id`, `shards[].device` | Shard ID and the device it writes to |
| `shards[].affinity.cpu`, `shards[].affinity.numa_node` | Shard affinity |
| `shards[].budget.append_slots`, `.resident_bytes` | Data admission: APPENDs and retained bytes |
| `shards[].budget.read_bytes` | Written operations kept for readers, beside `.resident_bytes`; `"auto"` (default) splits host memory / 128 across the shards, at least 64 MiB each |
| `shards[].budget.control_slots`, `.control_bytes` | Control admission, separate from data |
| `memory_pools[].numa_node`, `memory_pools[].bytes` | NUMA allocation domains |
| `partitions[].topic`, `.partition`, `.shard` | Partition placement override |

- Omitting `shards` gives one shard on the sole device. Multiple devices need
  explicit shard assignments, and each at least one shard.
- CPU and NUMA values are OS IDs. NUMA placement needs an explicit CPU.

### Network byte limits

Each optional direction sets positive `bytes_per_second` and `burst_bytes`.
Omission disables that direction. Buckets start full and refill up to the burst;
exhaustion backpressures transport I/O. Changes take effect on broker restart.

OMQ owns one allowance per broker context, shared across every socket and I/O
thread. All network traffic on that context counts, including control, readers,
replication, and repair. Accounting uses transport bytes after framing and
compression; each PUB subscriber copy counts separately. TCP setup and lower
network-layer overhead are exempt, as are IPC, inproc, and SHM.

Embedded brokers sharing an injected OMQ context share its allowance. Configure
limits before its first socket, or supply a context whose limits already match
the broker plan. Startup rejects conflicting active contexts.

### Devices

`[brokers.NAME.devices.DEV]` sets `root` and `controller`. Devices that share a
`controller` must use identical `workers` settings.

| Key in `workers` | Meaning |
| --- | --- |
| `backend` | `aio` (Linux default) or `pool` |
| `write_threads` | Ordinary blocking workers |
| `cpus`, `progress_cpu`, `aio_cpu` | Worker CPU pinning; empty `cpus` means none |
| `aio_depth` | Kernel-outstanding direct writes |
| `max_inflight` | Ordinary physical jobs in execution |
| `queued_jobs`, `queued_bytes` | Retained ordinary jobs and bytes, 256 and 128 MiB unless set. More where many shards share the controller: each takes at least two jobs, and room for twice the largest APPEND |
| `progress_jobs`, `progress_bytes` | Reserved progress jobs and bytes, 256 and 8 MiB unless set; at least two jobs per shard |
| `open_handles` | Open file and directory descriptors besides locks; idle handles give theirs up |

`[brokers.NAME.devices.DEV.check]` turns on the
[storage check](STORAGE.md#storage-check), which is off without it:

| Key in `check` | Meaning |
| --- | --- |
| `interval_secs` | From the start of one pass to the next (604800: a week). The first begins this long after the start |
| `bytes_per_second` | What all shards of the device read at most (16777216: 16 MiB) |

A pass takes the stored bytes divided by `bytes_per_second`: 17 hours for 1 TB
with the default. If that is more than the interval, the next one follows at once.

A controller divides its jobs evenly among its shards. Each shard has two of
each kind at least, also when `queued_jobs` or `progress_jobs` is lower.

A broker raises its process's limit of open files to the hard limit. It does
not start if that is below the `open_handles` of its controllers, one lock for
each configured partition, four connections for each of `max_clients`, and 256
more: 8448 and the partitions with the defaults and one controller.

[Storage](STORAGE.md#operator-tuning) covers the tradeoffs.

## Telemetry

Event counters always count, per thread. Stage timing and PUB snapshots are
optional and off by default.

| Variable | Effect |
| --- | --- |
| `OZZY_TELEMETRY_ENDPOINT` | Publish to this OMQ endpoint, such as `ipc://@ozzy-telemetry` |
| `OZZY_BENCH_PROFILE=stages` | Stage timing without an endpoint, for benchmark tools |

- Each instrumented thread connects its own PUB socket to the endpoint. One
  external SUB collector aggregates them. Publishers share one OMQ I/O thread
  per process, independent of `OMQ_IO_THREADS`.
- Each snapshot is one JSON message with `pid`, `thread`, `thread_name`,
  `sequence`, `elapsed_ms`, `events`, `stages`, and `logs`.
- Delivery is best effort and nonblocking. Sequence gaps show lost snapshots.
- Telemetry carries no payloads, record identities, or file paths. It proves
  no confirmation.
- A counter update is a relaxed store to a thread-owned atomic. An idle enabled
  thread adds no wakeups.
- Two times are always counted. A storage worker times each physical read,
  write, and sync (`io_read_us`, `io_write_us`, `io_sync_us`, and `io_slow` for
  those of 100 ms and more). A partition times one append at a time, from its
  admission to its confirmation (`append_confirm_us` over `append_timed`).
  Without stage timing or an endpoint, no other path reads the clock for
  telemetry.
- `ozzy_telemetry::totals` sums the counters across all threads, including
  exited ones. `ozzy_telemetry::threads` lists them by thread; the admin
  endpoint serves both.
- `ozzy_telemetry::log` always keeps the process's last 64 diagnostics for
  `ozzy_telemetry::recent_logs`, which the admin endpoint serves. Publishing
  them stays optional. Logging is rare, so one lock guards that list.
- `ozzy serve` writes them to stderr too, from a thread of its own: a shard
  never waits for whoever reads stderr, and a process that ends waits a second at
  most. If the list turns over before that thread gets to it, a line says how
  many were lost. An embedder can do the same with
  `ozzy_telemetry::wait_for_log`.
- What a shard logs while it visits a partition starts with that partition, as in
  `orders/3: ...`, or `l-ID/0` for a log an embedder created. A condition that
  lasts is logged when it begins, or once a minute, never on each retry.
- `io_failed` counts storage errors. An open, metadata, remove, rename, or
  directory creation that finds a path absent or present counts as
  `io_probe_missed` instead; startup probes and segments made before a spare
  file exists produce these.
- Shards answer admin requests for status and for moving a leader between
  turns. A full admin lane drops
  the answer, and the admin owner reports that shard as missing.
- A partition's committed state (offsets, retention policy, segments, dedup
  fill, groups, cursors) is read from its journal owner without I/O or a
  read ticket, so followers answer too. A journal busy with a command
  answers without it.
- Link state comes from the link observations that each dispatcher publishes
  and hands to the admin owner at startup.
- Brokers never send group requests to each other, so the admin owner
  resets and deletes groups through its own `BrokerLinks` to every broker's
  `peer` endpoint, as the SDK does. The link takes one client slot per broker
  while it runs. One change runs at a time, beside other admin requests, and
  gives up after 60 s; the same change again finishes it.
- [Benchmark tools](../ozzy-bench/README.md) describe collection and event
  names.

## In the code

- Broker threads, serving, and drain: `ozzy-broker/src/frontend/`,
  `ozzy-broker/src/serving/`, `ozzy-broker/src/shards.rs`
- Dispatcher and shard lanes: `ozzy-runtime/src/frontend/`
- SDK owner, writers, readers, groups: `ozzy-runtime/src/replicated/`
- Storage backends: `ozzy-io/`, `ozzy-io-pool/`, `ozzy-io-aio/`
- Deployment schema and validation: `ozzy-config/src/`
- Telemetry: `ozzy-telemetry/src/`
- Admin owner: `ozzy-broker/src/admin.rs`
- Runtime logs and topics: `ozzy-broker/src/logs/`,
  `ozzy-broker/src/serving/shard/logs.rs`
- Catalog owner and model: `ozzy-broker/src/catalog/`
