# Replication and recovery

Who may confirm a record in each mode, how leaders change, and how a broker's
partition copy restarts or recovers. For operators and contributors.
[Protocol](PROTOCOL.md) owns the wire bytes; [overview](OVERVIEW.md) owns the
terms.

## Authority

- Single durable confirms its applied local durable prefix. It has no votes,
  elections, or failover.
- Disk quorum (DQ) uses three fixed brokers. Confirmation needs two of three
  eligible copies.
- A failed replicated group never becomes a single-broker group.
- Each replicated partition is its own Viewstamped Replication group, with its
  own journal and view. All three brokers store it.
- The leader of view `v` is `brokers[v % 3]` in the persisted member order.
  Only an election activates it. `init` rotates the order per partition to
  spread leaders.
- A runtime log names its own members: one broker makes it single durable
  on that broker, three make it a group of its own. Brokers that are not
  members hold no copy and drop its traffic.
- A topic created at run time lives on every broker, as a configured one
  does. The [catalog](RUNTIME.md#runtime-topics) orders its creation. Its
  partitions elect once two copies exist; a broker that was down creates
  its copies when it returns and takes the history by repair.
- One remaining broker never confirms. There is no forced promotion, lower
  quorum, or discard of confirmed history.
- `CONFIGURATION` (256 bytes replicated, 128 bytes single durable) binds group
  identity, members and principals, versions, and integrity profile.
  One mode's record never decodes as the other's.
- Missing or invalid configuration fails closed. Roll, retention, and suffix
  replacement never change membership.
- Hints, endpoints, and shard IDs grant no authority. Routing IDs need an
  independently trusted peer binding.
- Asynchronous work is fenced by configuration, view, session, receive epoch,
  and writer incarnation. Stale completions never advance state.

## Confirmation

- A vote reports the durable prefix of completed `O_DSYNC` writes.
- The leader commits through its own durable prefix and one matching
  follower vote. A follower applies through the announced commit, capped by
  its durable prefix.
- The storage deadline resets on durable progress.
- The leader freezes offsets, canonical bytes, and digest before any
  asynchronous work. Followers check authority, chain, schema, application
  transition, and bounds before accepting.
- Votes are cumulative and cannot skip a predecessor or change a digest. So are
  commits. A newer one replaces an unsent older one: a busy link carries fewer, and
  not outdated ones.
- Transport receipt, queued I/O, and page-cache completion are not disk votes.
- The leader replies from applied state, possibly before it announces COMMIT.
  Elections preserve that history. A retry after a leader change gets its
  original result, rebuilt from canonical records.

## Live replication

- The leader publishes each PREPARE once on PUB to both followers. There are no
  recipient masks or follower credits.
- A full leader PUB socket delays publications. Full subscriber queues and
  gaps drop them; PEER repair fills them. Follower and reader publications
  use separate backing.
- OMQ keeps frames queued for a stalled subscriber, and they hold the shard's
  publication budget. After one second of refusal, publications drop until
  the budget has room. Writes continue with the other follower over PEER.
- Repair uses one connection per destination shard to the broker PEER, up to 64 for each
  broker. A full shard pauses only that source; control and healthy copies
  continue. The receiver finds the shard by the partition. The brokers may have
  different shards for it while a new configuration reaches one after the other.
- A source answers a request for more than its own limits allow at once with
  what they do allow.
- If both followers stall, the unconfirmed window fills and producers see
  backpressure.

## Receipt and repair

```mermaid
sequenceDiagram
    participant L as Leader
    participant F as Follower
    L--xF: PREPARE_PUB lost
    L->>F: REPLICA_OPEN with accepted tail (control PEER)
    F-->>L: REPLICA_STATE with prefix and epoch (control PEER)
    L->>F: PREPARE_FLOW for the gap (repair connection)
    F-->>L: Receipt, then PREPARE_OK after O_DSYNC
```

- Followers keep only a contiguous prefix. Leader probes find gaps, including
  a lost final publication.
- A follower's PREPARE_OK proves receipt of what it covers, so PUB data gets
  no receipt of its own. Followers send unasked receipts for PEER data (the
  leader frees PEER credit only through one) and for a new receive epoch.
- The leader probes a follower only after it trailed the accepted prefix for
  50 ms without durable progress. Unasked receipt progress also holds the
  next probe one probe delay.
- Votes go out when they change. Every PREPARE carries the commit, so a
  COMMIT goes alone only to a follower that heard no commit for 10 ms while
  it lags. The heartbeat and retransmit timers repeat both, which covers a
  lost packet.
- Only an answered probe starts payload repair. Repaired operations get the
  same validation as live ones.
- A receipt reports a retained prefix and cumulative bytes. It grants no vote,
  capacity, or durability.
- Receive epochs are fresh and nonzero. Reset, view change, or restart fences
  old repair; a reconnect alone keeps retained work. An activated follower
  stages nothing until its receipt restarts for the new view.
- A new epoch needs a correlated probe and verified history. A report of one
  ends the repair of the old epoch, which would hold that probe up. Counters
  within an epoch never retract or wrap.
- A channel's base is verified once, at open, so retention may retire it. Later
  receipts verify only the received prefix, and one journal lookup answers one
  report. A leader that restarted has no open channel, and cannot verify a base
  it retired. It says so, and a follower whose log reaches past that boundary
  starts a new epoch, with a base that the leader still has.
- The leader keeps one window in flight past its announced commit. Followers
  admit only inside it, and every owner of accepted but unapplied state holds
  up to two windows.
- A receipt releases sender metadata, never bodies the receiver still needs.
  Recent repair uses a bounded cache that never waits for slow followers; older
  repair reads the journal.
- A journal repair reads only the missed operations: the partition's segment
  selectors locate them, and one read covers them. The active and newest
  sealed segments keep their selectors in memory; an older segment's load
  into a bounded cache. One too large for its share leaves a window of the
  operations from the one asked for, so repeated lookups there, such as
  flow checks once writes settle, load it once. Each operation is checked
  against its selector, and the first must continue the follower's prefix.
  A predecessor outside the selectors, such as a retired one, falls back to
  a captured history, which loads and checks its whole segment.

## Leader change

A broker suspects the leader when contact, commit progress, or storage progress
times out. Any current-view COMMIT from the leader is contact, even one past
the operations this copy holds. A broken link to the leader is no proof that it
is gone, but a process that dies closes its connections at once. So a follower
that loses the link waits for contact for a quarter of the primary timeout at
most. A leader that still runs has a new link by then. A host without power or
network closes nothing, and its silence takes the whole timeout to notice.
Storage stalls when a journal command, such as a sync or maintenance step, is
pending and the shard's storage lane completes no job for the primary timeout;
such a command can hold new writes back. A long command whose jobs complete is
not a stall, nor is one that completes a job after the timeout passed. A
suspicious leader stops heartbeats.

Silence and stalled storage count after the primary timeout of 1 s. Slowness
gets 4 s: an admitted write that stays undurable, or a ready view that commits
nothing it accepted, while the leader is heard. Both happen when a disk works
off a long queue, such as when many partitions get their first records at once.
Another leader makes no disk faster, and each election costs every copy more
writes. With 1 s for both, a busy disk moved leaders again and again, and
those moves kept it busy.

The event counters `suspected_silent_leader`, `suspected_silent_followers`,
`suspected_stalled_storage`, `suspected_not_durable`, and
`suspected_not_committed` tell why copies suspected their view. In an election,
a nonvoting recovery request from the view's primary is suspicion too: that
primary cannot install its view.

A ready leader that gets no acknowledgment from either follower for the
primary timeout is in doubt. Doubt alone moves no view: it only tells an
embedder's log to refuse appends, which could not commit. After a second
such timeout the leader suspects itself. Its frames may still reach the
followers, and its heartbeats would keep them in a view in which nothing can
commit. It stops them and sends EXIT_VIEW, so followers that reach each other
elect. An acknowledgment in the view ends doubt and suspicion. The source of
an [expansion](#expanding-a-single-broker) never suspects itself for this: no
newcomer votes yet.

A ready leader with nothing uncommitted may step down: it leaves its view
for the next one a named follower leads, and the ordinary election runs.
The follower leads only once it installs that view. The source of an
[expansion](#expanding-a-single-broker) does not step down before a newcomer
has its copy.

An operator moves a leader through the admin endpoint while clients use the
partition. The leader refuses a follower without a link, or one that misses
more operations than its pipeline holds. Otherwise it proposes nothing new,
waits until that follower acknowledged everything accepted, and steps down.
Producers retry what waited with the next leader. After one second without
that acknowledgment the leader goes on in its view.

Leaders return the same way without an operator. By default a partition is led
by the broker that led it when it was new, which takes turns by partition, so
that every broker leads equally many. A minute after a broker got a new link to
another one, each of its shards hands over the partitions it leads that another
broker leads by default, one after the other. It tries those whose broker misses
too much again a minute later. Once all are back it does nothing until the next
new link, so a leader that an operator moved stays until then. Copies that catch
up end views too, so this looks at all partitions, not only at those of the
broker that was away.

| Step | Gate |
| --- | --- |
| Suspicion | Two brokers send EXIT_VIEW for the current view |
| Promise | Stop old-view admission and replies, sync accepted history, persist the promise |
| Reports | START_VIEW_CHANGE from two brokers; DO_VIEW_CHANGE from the new leader and one other |
| Selection | Highest last normal view, then longest accepted prefix |
| Installation | Fetch and validate the selected history, install it durably, send START_VIEW |
| Activation | A new-view follower vote covers the selected tail before the leader serves |

- EXIT_VIEW is volatile suspicion, never a vote. One timeout cannot advance
  views. A suspicious broker repeats it every retransmission interval, and a
  peer's request counts for one primary timeout, so a recovered peer's
  request lapses. A broker whose promise is not durable yet sends none at its
  election deadline: it knows nothing about the view, and with stalled
  storage it would help one peer's timeout end views the others install.
- A broker asked to leave a view it already left answers the sender, at most
  once per retransmission interval: with EXIT_VIEW for that view while its
  own promise is pending, or with its current view's START_VIEW_CHANGE once
  that view is installed. Only a leader sends normal traffic, so a broker
  that missed a view and cannot hear its leader learns of it this way.
  Otherwise, with that leader gone, the other two could not form a view.
- A normal broker asked to leave a newer view answers the sender, at most
  once per retransmission interval, with EXIT_VIEW for its own view, and the
  sender's fence brings it into the newer view. The request is no evidence
  about either view. It covers a leader that missed a view: an idle leader
  has no timeout of its own, so it would otherwise never leave its old view.
- A lagging copy fetches and replays its missed suffix inside the view
  change. Each verified lookup batch, staged chunk, or running installation
  step pushes its election deadline out by one election delay, so a
  catch-up longer than any timeout still finishes. A running promise does
  the same, so a slow disk does not end the view as its promise lands.
  Starting an installation, and each step of it, withdraws the broker's
  own EXIT_VIEW for that view, so a timeout raised before START_VIEW
  cannot join the leader's progress timeout mid-install. Peer suspicion
  still counts.
- A read of retained history never waits for shard memory, which could keep the
  broker from promising a view or from stopping. A source without memory sends
  nothing, and the copy asks again. A copy that stages its own history reads it
  again after a retransmission interval. A leader repeats a journal repair once
  there is memory, unless its view ends first. That wait is no stalled storage.
- A copy that served before the election finds a position, or the operations
  after it, with the read index of its log. The committed position that its
  promise names is one of them. Any other copy, such as one that just started,
  scans its log for a lookup from the checked prefix to its exact tail, and
  records every report position it passes, so a lagging copy's commit and accept
  cost one scan.
- A backup looks up neither its commit nor a higher announced commit. Its
  installation streams the source from its commit to the exact tail and
  checks both on the way. A lower announced commit is checked locally, unless
  the backup retired it: then its own commit in the source stands for it.
- When the source retired a staging start, a copy that holds the source's
  retained boundary proves the start through it and stages its own history
  that far. The source supplies the rest, so operations of its own past the
  boundary do not matter. Otherwise it needs a
  [checkpoint](#retained-history). A new leader gets none and gives its view
  to the source.
- Installation keeps local history through the longest prefix verified in
  the selected source, at most the selected commit: the new leader's own
  accepted prefix when it shares the source's normal view, otherwise its
  commit. Only the rest is fetched and staged.
- A copy whose whole log the view selects goes on with what it served that log
  with: its state, its read index, and its identities, which it set aside with
  the promise. It reads none of its log again, so the change takes as long with
  full segments as with empty ones. A copy that started since, or whose log
  changes, replays the operations after its commit first.
- A higher durable promise fences old authority at once.
- Selection keeps every reported commit and every accepted prefix from the
  selected normal view. Only older uncertain suffixes may be dropped.
- Equal-ranked reports with different digests halt selection. Missing
  ancestry is never an empty suffix. What the source
  [retired](#retained-history) is no longer missing once it says so.

### A leader change without room

A copy whose device is full keeps its shard and its other partitions running:

- It promises nothing it could not store. It tries again about every primary
  timeout, and votes once the promise is durable.
- A follower without room for the log of the view stays in that view with the
  log it had. It acknowledges nothing, and does not vote to leave while its
  primary shows itself. It installs the same selection again after one to two of
  the longest election timeouts, or after eight times that if the log exceeds
  its limits. A later view, or a checkpoint of its primary, replaces the wait.
- A primary without room for that log cannot lead. It hands over at once to the
  voter whose log was selected, which has it whole. If that is the primary
  itself, the view ends at the election timeout.
- Activation is tried again like a promise. Meanwhile the copy serves the log it
  installed to others that need it.

So the other two go on without the copy. If one of them is down as well, the
partition stands still until there is room, and then goes on by itself. A shard
gives up its [reserve](STORAGE.md#full-devices) for that, so devices that are
all full do not leave the partitions without leaders.

## Rest

An idle partition sends nothing. Its brokers prove each other alive with one
[BEAT](PROTOCOL.md#beats) per broker pair every 100 ms instead of heartbeats
and votes per partition.

- A shard divides its partitions into 16 parts, each with an epoch of its own.
- A leader with nothing uncommitted, unapplied, or undurable sends REST as
  its heartbeat. REST names the leader's part and its epoch. A follower in the
  same state at the same commit answers REST_OK with its own. Each side then
  rests toward the other.
- A resting follower expects no contact and sends no vote. A leader sends a
  resting follower no heartbeat and no START_VIEW, and is not in doubt. Once
  every follower rests or has no link, the leader's heartbeat timer stops.
- A side trusts the other while that broker's beats arrive on the same
  session, name the agreed part and epoch, and the last one is younger than
  the primary timeout. When that fails, contact and doubt count from the last
  beat or from later traffic of the partition. So when a broker falls silent,
  its resting partitions fail over as fast as its busy ones.
- Any other replica control from the peer ends the rest, and so does local
  work: an accepted operation makes the leader and its followers speak again.
  Its PREPARE is the first thing the leader says; the next heartbeat follows one
  interval later. A rest that ends for any other reason sends one at once.
- A voter that leaves its view, its role, or its shard while a peer may still
  trust it changes the epoch of its part. A shard makes such changes at most
  once per beat interval. One that fails changes all its epochs at once. A
  broker that stops changes none, because its beats end. A new epoch ends
  every rest agreed under the old one; healthy partitions agree again on
  their next heartbeat.
- A beat lists only shards that took a turn within half the primary timeout,
  so a stalled shard ends the rests of its partitions. Contact then counts
  from the first beat without the shard, so they fail over about half that
  timeout later than busy ones.

## Restart

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Election: serve
    [*] --> Voting: serve, copy rejoins its view
    [*] --> Nonvoting: recover
    Election --> Voting: view installed and activated
    Voting --> Election: view change
    Voting --> Voting: leader's checkpoint taken
    Nonvoting --> Election: recovered history published
```

- `format` creates a group. `serve` never creates missing identity or history.
- `provision` formats for a broker without a local identity, which it
  publishes last.
- A broker names its store origin in HELLO and WELCOME: a hash of its
  volume IDs, the same in every run on those stores. Each peer records
  the first origin it sees, durably and before the link, and gives no
  link to another one. A broker that lost its local identity and stores
  provisions like a new one, but under a new origin: it cannot vote,
  acknowledge, or count toward a quorum, and the other two keep serving.
  It returns with its old local identity, or as a
  [replacement](#replacing-a-broker).
- The record starts at the first link. A broker emptied before a peer
  ever linked to it is not told apart by that peer.
- An intact reopen validates configuration, history, promises, and installed
  lineage, and takes a fresh writer incarnation.
- A leader may have sent operations it never stored, so a restarted
  leader without evidence of a clean stop requests the next view. A copy
  with an uninstalled promise resumes that election. A promise alone grants
  no authority.
- A follower of its last installed view rejoins that view. It installs its
  own log there: the committed prefix stays, the tail after it is staged
  again, and both publish atomically. Then it votes as before and catches
  up from the leader. No view changes, so the leader keeps serving.
- Rejoining is safe because a follower's restart is a pause. It
  acknowledged only what its disk holds, and it promised no later view, or
  the reopen would have found that promise. So its log still holds every
  operation the leader counted its vote for, in the lineage the leader
  wrote.
- The right to rejoin ends when a peer shows a later view or the attempt
  fails. The copy then requests the next view. A rejoined follower whose
  leader is gone times out like any other.
- A leader that stops cleanly, with its whole log durable, leaves evidence
  of it: the view, the end of its log, and how much of it was committed. A shard writes the evidence of
  its runtime logs once it has stopped, and the next start removes it from
  the disk before any log opens, so only that one start can use it. A
  leader that finds its log as the evidence names it rejoins its view the
  same way and leads it again. It stored everything it sent, so its
  restart is a pause too.
- A resumed leader announces its log under its new writer incarnation with
  START_VIEW, also in view zero. Followers that kept running take it as
  contact. A copy that never installed the view installs that log, which
  may hold operations of the view itself.
- A copy that was installing the view when the leader stopped goes on with
  the log it began, and the resumed leader still serves that one. Its own
  log starts with the same operations, which the digest at the named end
  proves. The copy takes the rest as any follower does.
- A resumed leader starts with the commit its evidence names, which may
  be ahead of the one its journal recorded. When that is its whole log, a
  quorum held the log before the stop. The leader then serves as soon as
  one follower answers in the view, and replays from disk what that
  follower lacks.
- That commit may lie past the log a follower installed in the view, and
  the follower may never have heard that its own log is committed. A commit
  past the end of a follower's log commits all of that log: the leader's
  log starts with it.
- A resumed leader whose log ends in uncommitted operations waits until a
  follower acknowledges the whole log, and sends nothing before. It holds
  that log on disk only, so what a follower acknowledges inside it counts
  for nothing.
- A follower that lacks the end of such a log fetches it. START_VIEW
  names the log and its commit, the follower asks the leader for the
  operations after its own with FETCH_OPS, as an installing copy does,
  and admits them as it admits prepares. Each chunk goes into a fresh
  receive epoch. A leader that leads again answers that the history is
  retired, and sends the rest itself.
- A view that an election installed starts with its whole log applied on
  every follower, and a leader replays nothing at or below it. A resumed
  leader replays from wherever a follower's receipt stands.
- Each segment roll publishes the applied prefix as the commit. After a
  restart, installation keeps local history through it and fetches only the
  rest, and replays only after the state the reopen rebuilt.
- Lost, rolled-back, or ambiguous stores stay nonvoting. Damage found while
  serving fails closed and never triggers automatic repair.

## Nonvoting recovery

The `recover` subcommand serves with selected partitions nonvoting. See
[getting started](../GETTING_STARTED.md) for the full command.

| Flag | Required state | Effect |
| --- | --- | --- |
| `--replace TOPIC/PARTITION` | Absent store | New store with the existing identity |
| `--quarantine TOPIC/PARTITION` | Established store | Durably drop voting eligibility, keep old files |
| `--resume TOPIC/PARTITION` | Unfinished recovery marker | Continue; allows sealed-file repair |
| `--resume-full TOPIC/PARTITION` | Unfinished recovery marker | Continue with full history transfer |

- Single-durable partitions cannot be selected.
- Every start resumes each recovery that a stop interrupted, as `--resume`
  does. `--quarantine` of such a store resumes it too.
- `--resume` of a copy that recovered already fails the start and changes
  nothing. That copy votes, and `serve` opens it.
- Nothing else recovers without a selection. A damaged or missing store fails
  the start, and the error names the command that recovers it.
- Authority needs fresh, nonce-scoped replies from both other brokers in
  normal operation, including the highest view's primary. Replies are not
  votes.
- The source is that primary's frozen full accepted tail. Accepted-only
  operations stay because the lost copy's pre-crash votes may confirm them.
- A primary answers one nonce in one view with the same tail each time. If it
  restarts and [resumes the view](#restart), it answers as a new writer with
  the same tail or a longer one, and that answer replaces the first. Any other
  change of an answer stops the recovering copy.
- A donor without memory for a checkpoint chunk sends nothing and goes on. The
  copy asks again.
- A copy without memory to begin a checkpoint transfer, or for the image once
  its header arrived, changes nothing and tries again within a second.
- A copy without room on its device removes what it staged, waits 10 to 20
  seconds, and tries again. It remembers how much an attempt lacked. A log with
  the same start does not begin again before there is that much, so it is not
  copied over and over. The broker serves its other partitions meanwhile. See
  [storage](STORAGE.md#full-devices) for what must stay free.
- A copy that cannot take the checkpoint, or a log that needs more segments than
  its store may hold, removes what it staged and waits 80 seconds before its
  next attempt.
- The copy stays nonvoting until it syncs the selected history, replays it
  privately, and publishes it atomically. A marker or checksum alone never
  restores voting.
- After publication the copy enters ordinary election, never same-view voting.
  That holds as well when it heard of a newer view while it published.
- If it stops before its next promise is durable, it restarts like any other
  copy, and may [rejoin the view](#restart) of the history it published. That
  is as safe as after an ordinary restart. The history holds everything the
  copy acknowledged in that view, and its earlier votes for later views count
  nowhere. A newcomer to an [expansion](#expanding-a-single-broker) is the
  exception: nothing commits in the expansion view, so it asks for the next
  one again.
- Publication can lower the view the copy promised. Without that, a copy that
  alone promised a later view could never join the two that stayed. It is safe
  because of the links: control messages of one link session arrive in the
  order they were sent, or not at all, and a new session drops what is left of
  the old one. So a broker that gets the request has already acted on every
  vote of the copy that it will ever get from before. One for a later view made
  it leave, and it does not answer from the older one.
- A newer view abandons the attempt, and so do donors that bring it no
  further for ten seconds. The next one uses a fresh nonce. Time in which the
  copy's own storage works, or refuses for lack of memory, does not count:
  another attempt would find the same disk and the same memory. An attempt that
  staged nothing leaves nothing on the disk, however long a donor is away.

Sealed-file repair:

- Applies only to damage confined to sealed segments. `--quarantine` and
  `--resume` allow it; `--resume-full` uses full transfer.
- Uses the same authority and donor. It reuses validated local operations but
  keeps original manifest boundaries and full private replay.
- Active-segment damage, a disagreeing donor, or a stall falls back to full
  transfer with fresh authority.

## Replacing a broker

A broker that lost its local identity and stores may have voted in any
replicated log, and its new stores do not say in which. `ozzy replace`, or
`provision_replacement` in place of `provision`, makes it ready. The
[commands](../GETTING_STARTED.md#replace-a-broker-or-a-disk) are in getting
started.

- It formats no replicated store. At start, every replicated partition
  without a store begins as `--replace` does. So does one whose store a stop
  left half made, without `CURRENT`: it never opened, and is made anew.
- Every replicated runtime log it is told to create begins the same way:
  a nonvoting copy that takes the log of the other two, then asks for the
  next view.
- It says in HELLO and WELCOME that it lost every store. Its peers keep the
  new origin in place of the old and link it.
- A broker with `[runtime_topics]` takes its catalog topic the same way
  and then creates every topic the catalog holds.
- A marker on its first device keeps all of this up across restarts until
  `Broker::end_replacement`. Later logs are created as voting copies.
- `Broker::replaced` resolves once every copy votes and every topic of the
  catalog is created here. The broker's own copy of the catalog says which
  those are, once it votes. A leader does not: it may have lost the lead
  without knowing, and lack a topic that the lost broker voted in.
- `ozzy serve` ends the replacement then. An embedder with logs of its own
  first has to create every one that existed when the broker started.
- Recovery needs both other brokers in normal operation. While one of
  them is down the replacement votes in nothing, so it cannot help elect
  a leader that lacks what the lost stores had acknowledged.
- Partitions no other broker holds are formatted empty.
- A broker that still has its local identity keeps the voting copies on the
  devices it did not lose. `ozzy replace` checks those before it writes
  anything, sets the marker, gives the lost devices new volume and store IDs
  in the local identity, and binds them. The rest is the same.
- Such a broker does not say that it lost every store. It names the origins it
  had since the replacement began, at most seven. A peer keeps its new origin
  only in place of one of those. If it recorded another one, it knows other
  stores than those the broker kept, as after somebody provisioned the broker
  like a new one. The kept copies would vote without what the lost ones
  acknowledged. So the peer refuses the link, and logs what to do: empty all
  devices, and replace them in one command.
- The marker holds these origins. It names the current one before the local
  identity gets new volumes, and says that every store was lost only after
  that. Until then a disk that is mounted again still belongs to the broker,
  and its copies vote.
- With the new IDs, a lost disk that comes back is foreign and fails the start.
  Its copies do not know what the broker voted for since. They also change
  the store origin, so the replacement ends only once both other brokers had
  a link to this one.
- `format` refuses during a replacement: its copies would vote.
- `init-volumes` gives one of three brokers new volume IDs each time it binds
  its device roots. A broker that lost its disks but not its local identity,
  and is provisioned like a new one, gets no link. The former local identity
  stays beside the new one until the broker is replaced. If a disk was only
  not mounted, its error names that file: with it in the place of the new one,
  the broker serves its old stores again. A single broker has no peers that
  could trust empty copies, so it keeps its volume IDs.

A replicated runtime log whose own store is gone or half made at start, while
its record is there, comes back the same way without any of this. A lost
single log fails the start.

## Expanding a single broker

`expand` turns a stopped single broker into the first of three. It keeps
its stores, and the two new brokers take their history from it. See
[getting started](../GETTING_STARTED.md#expand-a-single-broker) for the
commands.

```mermaid
sequenceDiagram
    participant S as Source
    participant N as Newcomer
    N->>S: RECOVERY as a newcomer
    S-->>N: RECOVERY_STATE: primary of the expansion view
    N->>S: FETCH_OPS, SNAPSHOT_BEGIN
    S-->>N: The source's history
    N->>S: START_VIEW_CHANGE for the next view
    Note over S,N: Ordinary election, then writes commit
```

- `cluster.expanded_from` names the source. The three-broker identity keeps
  every ID of the single one: cluster, source broker and principal, topics,
  groups, incarnations, configuration epoch. Member order rotates as `init`
  rotates it.
- A group's expansion view is the view its source leads first: the source's
  position in the member order. `expand` makes each store normal in that
  view, with everything the single broker confirmed committed. It refuses a
  broker that holds runtime logs.
- The catalog topic expands too, with the principals and all other entries it
  holds. In a deployment with `expanded_from` it always starts at the source: a
  source without one makes it empty in the expansion view, and the other two
  take their copies from it. A newcomer cannot tell whether the source holds
  entries, and two that voted at once could elect a leader without them. So
  finish a [replacement](#replacing-a-broker) of the source before you first
  add `[runtime_topics]` or keys: a replacement makes no first copy.
- Created topics expand as the catalog topic does. The catalog entry that
  creates a topic says whether a single broker made it. If so, the source holds
  its history: the other two make their copies as newcomers, also when the
  request is repeated later. The source makes such a topic empty in the
  expansion view if it stopped before it had its copy. The entries that add
  partitions say it too. Topics created and partitions added afterwards have
  three ordinary copies from the start. `expand` refuses a
  `[runtime_topics]` without room for the topics the source holds.
- `expand` converts every store, then publishes the new identity. Each store
  takes two atomic steps, metadata first. A stop leaves the single broker,
  or stores that `serve` refuses in either mode and the next `expand`
  finishes.
- The new brokers format each partition store as a nonvoting copy, which
  [recovers](#nonvoting-recovery) when the broker serves. A marker on the
  first device lists the groups whose copies have not finished a recovery
  since. Every start resumes those copies, and drops from the marker each
  group whose store finished or is missing: such a copy may have voted.
  The marker goes once it lists none. A missing store fails the start, as
  on any broker. For the catalog and created topics their
  [log records](STORAGE.md) say the same: a start that finds the store
  finished or missing clears `newcomer`.
- `format` refuses the source and a newcomer that served. Either one that
  loses its stores is a [replacement](#replacing-a-broker), whose copies
  recover from both other brokers.

In the expansion view:

- No newcomer votes. A copy that publishes its recovery asks for the next
  view, so its first vote is in a later one. Two newcomers alone never elect
  before one of them holds the source's history.
- A copy that restarts with its recovered store still in the expansion
  view asks for the next view again. It never rejoins the expansion view
  as a follower: nothing commits there, so the group would wait forever.
- A copy the marker lists never voted. While its store promised no later
  view, it may start its transfer on the source's response alone, when
  that response is the primary's in the expansion view and no reply showed
  a later one. Every later view needs the source or this copy, so the
  source's log is complete. Any other copy needs both other brokers.
- The source proposes nothing: no copy could vote for it. Writes, group
  changes, and maintenance wait for the next view, whose leader commits
  them with a newcomer's vote.
- The source refuses to hand the group over or to step down. No other copy
  votes yet, and a source that left the view is no longer enough for the
  first newcomer to recover from.
- The source leads the view again after every restart. It serves once a
  newcomer asks it for recovery: while one recovers, the other two cannot
  have formed a later view. From then on it serves reads of what it held.
- The election after the first recovery is the ordinary one, so leadership
  may move. A minute after the last newcomer has its links, leaders spread as
  they do [after any new link](#leader-change).
- There is no way back: a failed group never becomes single.

## Retained history

A copy never votes across a gap in its history. A follower that needs what its
leader retired takes the leader's checkpoint and keeps its vote. A copy that
was elected to lead has nobody to take one from. It gives its view to the copy
that has the history, and follows that one.

- A follower told `HISTORY_RETIRED` for its next needed operation, or for one
  that an installation needs, asks for a [checkpoint](#checkpoint-for-a-voter).
  The leader tells it again at most once per retransmission interval, in case
  the notice was lost.
- A restarted copy rejoins its view or takes part in the election, and learns
  that it fell behind when it is told, as a copy that kept running does.
- In an election, a report may name a commit below the selected source's
  retained boundary. A frozen donor that holds that boundary proves it:
  digests chain, so both logs share everything before the boundary. The
  donor's tail after it may differ, as that of a former leader does. Each
  report's log is tried in turn. If the source retires more meanwhile, the
  proof starts over at the new boundary.
- A retired position that no donor proves does not hold the election up. The
  proof only confirms what the quorums imply. The selected report ranks
  highest, so its log holds every confirmed operation, and every accepted one
  of its own normal view. A voter retires only what it knows as committed, so
  selection insists that the position lies before the source's commit.
- That is no proof for the copy that reported the position, which nothing in
  the election needs. A copy installs a log only from a prefix that the
  source's own operations continue, or with a checkpoint.
- Evidence that contradicts a report still halts selection. A source whose log
  does not hold the boundary it named proves nothing, not even that it retired
  something. An elected leader then installs nothing, and its view ends at the
  deadline. A backup takes the whole log of that source, with a checkpoint.
- An elected leader that cannot install the selected log yields: it asks for
  the first later view that the source leads. This costs one more promise of
  each copy, not a timeout. It stages nothing, reports the log it always had,
  and takes the checkpoint as a follower of that view.
- Yielding ends. It needs an answer from the source in the current view, and
  the source ranks higher than the copy that yields. A third report may outrank
  that source and cause one more yield. If the source is gone, or the request
  is lost, the view goes on like any other: requests repeat, and only
  election deadlines end it.

### Checkpoint for a voter

A primary also offers its checkpoint and retained log to a voter of its own
view. That voter lost nothing and keeps its promise, so one answer is enough.

The voter:

- It asks its primary with RECOVERY, and goes on as it was until the offer
  comes. If it was about to install the view, it removes what it staged for
  that, since the primary retired the rest. Only that primary can bring it
  further. So every notice, offer, and even suspicion from that primary counts
  as contact, and the view stays.
- It drops an offer whose boundary its log has reached meanwhile. For any other
  it settles its writes and leaves its role, but not its view. From then on it
  acknowledges nothing until it has the new log.
- It stages the checkpoint and then the log beside its own log, which stays
  selected until the new one is whole. A crash leaves it one of the two. While
  it has the old one, it reports that one in an election.
- It gives up and asks with a new nonce when the link is lost, or when nothing
  came for half an election timeout. That time doubles up to half the longest
  one, but not for a copy without memory of its own. A view change also ends the
  attempt: the copy takes part, and asks the next primary if it still needs to.
- It repeats a request several times before it gives up. HISTORY_PENDING for what
  it still waits for starts that time again, and keeps the view as a part of the
  log would. So a slow disk may take longer than any timeout. For one request
  that counts for eight of the longest election timeouts. Then the attempt ends,
  and other copies get the turn. That limit doubles each time it was reached, up
  to 64 of them. A copy without memory of its own does not wait longer for it.
- Without room for a second log it waits for one to two of the longest election
  timeouts, and without memory for a primary timeout. It removes what it staged
  first. It remembers how much it lacked, as a copy in recovery does: a log with
  the same start does not begin again before there is that much. The group decides how long the wait for room is, so copies in different
  shards do not run out of the same room together each time. An offer above its
  limits, or with another schema, is one it can never take, and so is a log that
  needs more segments than its store may hold. It
  keeps its role then, and asks again after eight of the longest timeouts, since
  a later checkpoint may fit. The log says once what it waits for. Its
  [partition row](PROTOCOL.md#admin-console) says so for as long as it waits,
  and before that that it catches up.
- At most two copies of a shard take a checkpoint at a time, and the others
  wait in line. A copy that waits for something else, or hears nothing from its
  primary, lets the next one go once it has nothing staged. A copy that lacked
  room takes its next turn alone: there may be enough for one log, but not two.

The primary:

- The primary answers once it installed the view. It may need this very voter
  to become active, so it also serves before its first backup acknowledged,
  and while it suspects the view. A copy without a vote still gets an answer
  only from active voters: it would otherwise vote on the word of one broker.
- An active primary offers what it committed. A later commit could name a
  position inside an unconfirmed tail, for which the voter would have no
  digest. A primary that is not active yet offers its whole log, which it
  commits only whole.
- The offer pins that log and its checkpoint, as for a copy in recovery. It
  stays valid when the primary becomes active, commits more, or retires more.
- A primary has one slot and one pin for each peer, whether that peer votes or
  not, so a voter never takes the place of a copy in recovery. An offer to a
  voter never answers a request without a vote, even with the same nonce.
- The pin ends when the voter acknowledges the offered end in that view.
  Otherwise it would last as long as the view. It also ends with the view, with
  the link, and with the voter's next nonce. After a lost link the primary
  ignores the old nonce.
- A voter that acknowledged everything the primary would offer gets no answer.
- It reads once for a request and the repeats that come until it has read. A
  later repeat brings another read, since the answer got lost. It answers a
  repeat with HISTORY_PENDING while its journal has yet to pin the log or read
  what the voter asked for, unless its storage finished nothing for a primary
  timeout. So a lost pin or a disk that hangs ends the attempt of the voter soon,
  and one job that hangs beside others after the limit above. The view ends as
  before when two others leave it.
- The other follower may need less to become the first backup. Until one is,
  its fetch of the view's log goes before the next read for the voter.

## Read authority

- Readers see only confirmed, applied records.
- Only the current leader serves SUBSCRIBE, live records, appends, and
  retries. Other brokers reject with an authority hint.
- Retention gaps are explicit errors. Readers never hold back retention.

## Clock guard

Delayed release, age retention, and producer idle expiry follow the leader's
wall clock. A broker whose clock disagrees with the others stops them.

- Each broker sends its wall time to each other broker once per second as
  [CLOCK_SAMPLE](PROTOCOL.md#clock-samples). It keeps each peer's latest offset,
  peer minus local at receipt.
- A sample counts for 5 s of monotonic time. The median of zero (this clock) and
  the fresh offsets decides, within `cluster.max_clock_offset_millis`:

| Fresh samples | Agrees when | Why |
| --- | --- | --- |
| Two | Absolute median within the limit | One bad clock is outvoted, whichever it is |
| One | Absolute offset within the limit | Neither clock can outvote the other |
| None | Never | Without a second copy nothing commits anyway |

- A broker with peers starts paused until samples arrive.
- Each clock read also compares wall minus monotonic time with its value when the
  clocks last agreed. A step past the limit pauses on the next read, and drops the
  offsets measured before it.
- While paused, nothing held comes due and the age target and age roll are off.
  No producer session retires by idle time.
- While paused, a leader refuses new scheduled records with NACK 10 and producers
  retry. Their stamp keys the records and never goes back, so a fast clock would
  hold that partition's records until real time caught up. A carry or a release
  already under way keeps the partition's latest time instead of the clock's.
- Other writes, reads, byte retention and its carries, and deduplication continue.
  Followers need no check: only the leader proposes these.
- A paused leader holds due records until its clock is fixed or leadership moves.
  Once the clocks agree again, records that came due meanwhile release at once.
  A paused leader does not give up its view.
- A disagreement lasting a sample interval warns once in the log, and again when
  it ends. Startup and lost peers pause without a warning.
- Admin Connections reports the pause and the offsets. `ozzy-tui` shows them while
  paused.
- A single broker has no peers and no guard.

## Limits

- Crash failures only: no Byzantine peers or reconstruction from arbitrary
  distributed corruption.
- Recovery requires both other brokers in normal operation.
- The [clock guard](#clock-guard) sees clock drift, and a bad clock at startup,
  only by samples. Two bad clocks that agree outvote a good one.
- Append stamps written while a clock was bad stay. Stamps ahead delay age expiry
  until real time catches up.
- Producer and reader clocks stay outside the guard.
- The deduplication window uses logical time and is not affected.
- No online membership change, larger groups, partition movement, or follower
  reads. [Expansion](#expanding-a-single-broker) is offline and one way.
- [Storage](STORAGE.md#supported-failure-model) defines physical failure
  assumptions.

## In the code

- `ozzy-replication/src/`: votes (`normal/`), elections (`driver/`,
  `view_change/`), installation of a view's log or of its leader's checkpoint
  (`installation/`), recovery (`recovery/`), repair (`flow/`), single durable
  (`local.rs`), the expansion view (`normal/resume.rs`).
- `ozzy-runtime/src/replica_actor/` and `replica_journal/`: actors, donors,
  promises, installation, writeback, rest (`rest.rs`,
  `partitions/resting.rs`).
- `ozzy-runtime/src/frontend/service/beats.rs`: beats.
- `ozzy-broker/src/journals/recovery.rs`: `recover` intents.
- `ozzy-broker/src/expand.rs`, `joining.rs`: `expand` and newcomers.
