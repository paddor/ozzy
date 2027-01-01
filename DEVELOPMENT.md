# Development

How to check, test, and soak Ozzy changes. For contributors. Release steps live
in [RELEASING.md](RELEASING.md); benchmark rules live in
[BENCHMARKS.md](BENCHMARKS.md) and [ozzy-bench](ozzy-bench/README.md).

## Requirements

- Rust 1.93 or newer, edition 2024, ASCII-only source.
- [`cargo-nextest`](https://nexte.st/).
- CPython 3.12+ and its development library for the Python binding workspace
  member. Select the interpreter with `PYO3_PYTHON` when needed.
- Optional, for [verification](#verification): Kani, ripgrep, and the
  TLA+ tools jar.
- JDK 22+ for the Java binding workspace member; Maven for packaged JAR checks.

## Local checks

```sh
./scripts/test-all.sh          # full gate: every check below
./scripts/test-all.sh lint     # format, file shape, Clippy
./scripts/test-all.sh tests    # Nextest; in parts with `tests 2/3`
./scripts/test-all.sh docs     # doctests, API docs

# The same checks one at a time:
source scripts/ozzy_tools.sh   # artifact paths, see below
cargo fmt --all -- --check
scripts/check-shape.sh
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo nextest run --workspace --test-threads 8
cargo test --workspace --doc
RUSTDOCFLAGS='-D warnings' cargo doc -p ozzy -p ozzy-runtime -p ozzy-proto --no-deps
```

- `scripts/ozzy_cargo <args>` runs Cargo with the same artifact paths.
- `ozzy-bench` is not a default member. A plain `cargo build` skips it; use
  `cargo build -p ozzy-bench` or `--workspace`.

`scripts/check-python.sh` uses uv to select Python, keeps its virtual environment
and wheels under `OZZY_ARTIFACT_ROOT`, and runs Python lint/type checks, inproc
memory-broker tests, and installed-wheel TCP process tests in both broker modes.
Set `OZZY_PYTHON_VERSION=3.14` to test another supported interpreter. TCP/process
tests are opt-in through `wheel-tests` and run in the extended Nextest profile.

`scripts/check-java.sh` compiles Java with warnings as errors, generates Javadoc,
builds native platform JARs, and runs the Java inproc matrix and packaged-JAR
TCP/process tests. Set `OZZY_JAVA_RELEASE=1` for release native libraries and
`OZZY_MAVEN_ATTEMPTS=N` to repeat a failed Maven package step (CI uses 3).
Cargo compiles Java test classes under its artifact directory; Nextest starts
a JVM per case over the same real-broker memory harness. `package-tests` enables
the separate-JVM layer in the extended profile. Test Java 22 and a newer JDK.

`scripts/check-kafka.sh` builds the Kafka gateway's client programs in
`gateways/kafka/clients`: franz-go and Sarama (Go), kafka-python and
confluent-kafka (Python), and the Java client. It runs them against gateways
beside real TCP brokers on memory storage, in both broker modes. It needs
`go`, `uv`, `mvn`, and `java`. `client-tests` enables the target in the
extended profile.

### Artifact paths

`scripts/ozzy_tools.sh` sets these. An explicit value always wins.

| Variable | Default |
| --- | --- |
| `OZZY_ARTIFACT_ROOT` | `$TMPDIR`, else `/tmp`; a relative path resolves from the repo root |
| `CARGO_TARGET_DIR` | `$OZZY_ARTIFACT_ROOT/cargo-target/checkouts/<checkout hash>` |
| `TMPDIR` | `$OZZY_ARTIFACT_ROOT` |

### Code limits

Clippy and `scripts/check-shape.sh` enforce these:

- Product code has no `unwrap`, `expect`, `panic!`, `unreachable!`, `todo!`,
  or `unimplemented!`. Test builds allow them.
- A function has at most 60 code lines and 5 arguments besides `self`
  (`clippy.toml`).
- A Rust file has at most 600 lines; tests and simulation support have 1000.
- `scripts/check-shape.allow` lists exempt files. Remove an entry once its file
  fits, or the check fails.
- A product type has at most 60 inherent methods, inherent impls in 6 files,
  and 15 struct fields. `scripts/check-types.allow` records the counts of older
  types. A count may only shrink, and the entry must record it.
- Test targets and tools use the `ozzy_` prefix. The broker command is `ozzy`.

## CI

| Workflow | Runs on | Jobs |
| --- | --- | --- |
| `ci.yml` | Pull requests, pushes to `main`, manual | `test-all.sh lint`, then `test-all.sh tests` in three parts, build plus `test-all.sh docs`, MSRV `cargo check` on Rust 1.93, `cargo publish --dry-run`, and the Python and Java checks. A pull request that changes only Markdown which no crate includes gets the lint alone |
| `extended.yml` | Sundays 03:00 UTC, manual | `test-all.sh lint`, then the `extended` profile with 6 campaign seeds and `scripts/test.sh loom` |
| `release-plz.yml` | After a green `main` CI run | Release PRs and publishing, see [RELEASING.md](RELEASING.md) |

CI builds with `-C target-cpu=x86-64`. Local builds use `target-cpu=native`
from `.cargo/config.toml`.
Release builds use ThinLTO, which increases link time.

## Nextest profiles

`.config/nextest.toml` owns the split and the timeouts.

| Profile | Runs | When |
| --- | --- | --- |
| `default` | Fast suite, a few minutes: unit, core, simulation, inproc broker/SDK over memory storage | Every PR and push |
| `extended` | System tests: TCP, processes, physical disk, `stress` modules, exhaustive crash cuts, timed bench cohorts | Weekly CI; locally when a change touches TCP, processes, physical storage, or startup |

```sh
cargo nextest run --workspace --test-threads 8 --profile extended
```

- An integration case in the default profile finishes in about ten seconds.
- Put TCP/process, physical-disk, long, and exhaustive cases in a `stress`
  module or the `extended` filter.
- Command-line filters intersect with the profile filter. To select a system
  test by name, add `--profile extended` or `--ignore-default-filter`.

### Focused scopes

`scripts/test.sh <scope> [filters]` runs one slice, such as `core`, `storage`,
or `replication`. `scripts/test.sh --help` lists the scopes, and the script
shows what each selects. A scope ignores the default filter, so it includes the
system tests in that slice.

## Test layers

| Layer | Proves | Lives in | Profile |
| --- | --- | --- | --- |
| Unit and core | Codecs, state transitions, bounds, authority fences | `src/` and `tests/` of `ozzy-proto`, `ozzy-core`, `ozzy-journal`, `ozzy-journal-segment`, `ozzy-replication`, `ozzy-config` | `default` |
| Core simulation | Replayable protocol fault schedules with gated time, messages, and file jobs | `ozzy-sim/tests/` | `default`; `stress` in `extended` |
| Seeded actor cluster | Production partition shards of three brokers, each with two partitions on one device, on one thread from one seed: link, disk, client, and clock faults, scripted leader loss, slow links, a permanent outsider, power loss and restart, lost and distrusted stores, clean stops, per-tick history checks, record, release, dedup, idle expiry, and read checks, convergence, missed wakeups | `ozzy-sim/tests/actor_cluster/` | `default`; seed campaign in `extended` |
| Seeded partition copies | The production actors of one partition's three copies, from one seed: crashes, clean stops, lost links and messages, a full device, retirement, view changes; checkpoints and hand-overs between copies that fell behind | `healthy_pair/chaos.rs` in `ozzy-runtime` | `default`; many seeds in `extended` |
| Messages | No message changed without a new [protocol version](doc/PROTOCOL.md#versions) | `ozzy-sim/tests/broker/samples/messages.rs` | `default` |
| Inproc integration | Real SDKs and brokers over OMQ inproc and memory file jobs; owner lifecycle | `ozzy-broker/tests/journals/serving/`, `ozzy-sim/tests/broker/` | `default`; `stress` in `extended` |
| Samples | The stores each release left still open, with everything in them | `ozzy-sim/tests/broker/samples.rs`, [`ozzy-sim/samples/`](ozzy-sim/samples/README.md) | `default` |
| Full-product simulator | Sustained workload and fault churn over real owners, SDKs, and brokers | `ozzy-sim` `ozzy_sim` binary | Short gate in `default`; long runs manual |
| Backend conformance | The same owned file operations on the pool and AIO backends | `ozzy-io-pool/tests/`, `ozzy-io-aio/tests/` | `default` |
| File-model power cuts | Dirty and durable bytes, file lengths, namespace barriers | `ozzy-io` `simulation` backend; crash-cut tests in `ozzy-journal-segment` and `ozzy-sim` | `default`; exhaustive cuts in `extended` |
| TCP and process | Framing, pressure, reconnect, SIGKILL and restart | `ozzy-broker/tests/process/` | `extended` |
| Upgrade | Three brokers of the latest release get this tree's program, one at a time if the protocol version is the same, and lose nothing | `ozzy-broker/tests/process/upgrade.rs` | None; `scripts/check-upgrade.sh`, weekly CI |
| Disk lifecycle | Broker startup, format, and recovery over real device pools | `ozzy-broker/tests/journals/startup.rs` | `extended` |
| Loom | Shared counters and wakeup protocols | `tests/loom.rs` in `ozzy-io`, `ozzy-runtime`, `ozzy-broker` | None; `scripts/test.sh loom` |
| Soaks | Hours of churn over processes or memory-only brokers | Ignored tests, see [Soaks](#soaks-and-simulator-runs) | None; manual |

What a layer does not prove:

- Unit and core: only finite state and format cases.
- Core simulation: only within model bounds and injected faults.
- Seeded actor cluster: modeled links with OMQ semantics, no sockets or
  SDKs. Of the broker frontend, only the clock guard, client links, and
  reader grants run.
- Inproc: no ZMTP wire and no physical disk. Threaded scheduling stays
  nondeterministic.
- Simulator: seed replay reproduces the fault prefix, not the transport
  schedule.
- Backend conformance: kernel and filesystem evidence, not hardware power loss.
- File model: a file-level model, not a complete filesystem.
- TCP and process: SIGKILL keeps the OS page cache, so this is not power loss.

### Test rules

- Integration tests embed the real broker over OMQ inproc and the memory file
  backend. No other product mode.
- Control execution and completion as separate steps. Aliased or canceled jobs
  keep their physical charges.
- Check with independent oracles: message IDs, multipart boundaries, payload
  bytes, sequence numbers, and offsets.
- Poll for conditions. Never sleep a fixed time. Drive long timers with manual
  broker time.
- In `ozzy-sim/tests/broker/`, `progress` steps manual broker time only once
  no broker, storage, or SDK thread of the process can run, then to the next
  deadline anything waits for, at most 20 ms per 2 ms. A loaded host slows
  broker time instead of outrunning the brokers. Other tests' threads in the
  same process hold it back too, so run these under Nextest, one process per
  test. Wait for a broker time with a clock deadline, as `wait_until` does, so
  a step stops there.
- `broker::Cluster::cut`, `cut_one_way`, and `isolate` drop broker traffic
  between live brokers, as a network partition would. Client links stay up,
  and a cut outlasts restarts.
- Test under bounded load first.
- A crate's tests are one program, `tests/main.rs`, with a module per subject
  and the fixtures they share. Add a second program only for tests that need
  other features, another build (Loom), or a process of their own.
- Run builds, heavy checks, benchmarks, and profiling serially.

## Loom

```sh
scripts/test.sh loom [filters]
```

The scope builds with `--cfg ozzy_loom` and runs the `tests/loom.rs` models of
`ozzy-io`, `ozzy-runtime`, and `ozzy-broker`. Models compile the production
atomics and cover Ozzy-owned shared counters and wakeup protocols: storage
signals, SDK capacity, receipts, replica wakeups, and broker shutdown. Each
model file lists its cases.

Outside Loom: Tokio `Notify` internals, Tokio wakes, OMQ internals, physical
I/O, and complete replication.

## Required coverage

A change keeps or adds cases for each area it touches:

- **Identity and order:** exact bytes, parts, and message IDs; shared offsets;
  independent producer epochs; unchanged retries.
- **Confirmation:** local durability; two durable disk quorum copies;
  reply-before-COMMIT failover.
- **Authority:** configuration, view, session, incarnation, and receive-epoch
  fencing; stale work after replacement.
- **Pressure:** full-backing charges through aliases and cancellation;
  separate control capacity; slow readers and followers.
- **Repair:** lost, duplicate, and reordered PUB; quiet final loss; bounded
  PEER repair; unavailable quorum.
- **Storage:** short and torn writes; reversed results; failed barriers; roll
  and checkpoint cuts; captured-source pins.
- **Recovery:** nonvoting damage; frozen donors; private replay; bounded
  transfer; interrupted publication.
- **SDK lifecycle:** resume and takeover; control-slot reuse; idle readers;
  detached close; lost replies.
- **Retention:** confirmed retry and record floors; repeated retirement;
  checkpoints; cold replay; ancient replicas.

## Jepsen

`jepsen/` tests the production DQ broker through the packaged Java SDK. It
uses Jepsen 0.3.14 Kafka/Elle analysis plus an independent record checker.
The lab has a controller and three broker VMs, separate management/test
networks, and disposable ext4 volumes. It requires Linux x86_64, KVM,
membership in the `kvm` and `libvirt` groups, `virt-install`,
`qemu-img`, `cloud-localds`, curl, jq, SSH, JDK 22+, Maven, and Leiningen.
Debian 13 host setup:

```sh
sudo apt-get install qemu-system-x86 qemu-utils libvirt-daemon-system \
  libvirt-clients virt-install cloud-image-utils curl jq openssh-client \
  openjdk-25-jdk-headless maven leiningen
sudo usermod -aG kvm,libvirt "$USER"
sudo systemctl enable --now libvirtd.socket
sudo loginctl enable-linger "$USER"
```

VM defaults require 20 GiB available RAM and 256 GiB free artifact space.
The controller gets 4 GiB with a 2 GiB Java heap; each broker gets 2 GiB.
Jepsen history scratch files use the controller's results disk through
`OZZY_JEPSEN_TMPDIR`; Debian's RAM-backed `/tmp` can exhaust a small guest
while saving a pressure history. Local runs default Java scratch files to
`OZZY_ARTIFACT_ROOT`.
The controller uses `lein trampoline run` so the launcher JVM exits before
the workload JVM starts.
The controller's sparse results disk is 256 GiB; each broker's data disk is
64 GiB. Keep room for binary histories and both text exports across the matrix.
Each QEMU process has a hard limit of guest RAM plus 1 GiB.
Preflight reserves another 6 GiB for the host. Guests boot and finish package
installation one at a time. These limits protect the host; a VM hitting its
limit fails the run. Startup verifies the actual cgroup limit and zero swapped
bytes. A host memory watcher stops this lab's owned VMs if available host RAM
falls below 6 GiB or machine-slice host swap usage becomes nonzero. The watcher
runs as a systemd user service, independently of the SSH or terminal session;
preflight requires a running systemd user manager.
Start a fresh login after changing groups. The runner uses `qemu:///system`
and shares caller-owned images with QEMU through its service group.
Guests require KVM explicitly. They have a virtual VGA device for the Debian
cloud image's BIOS boot and expose no graphical listener.
If QEMU or unrelated host processes stay in `D` state at
`kvm_async_pf_task_wait_schedule`, collect the outer kernel's task stacks.
That is a KVM asynchronous page-fault stall, which can occur with normal guest
memory counters. Booting the outer VM with
[`no-kvmapf`](https://docs.kernel.org/admin-guide/kernel-parameters.html)
disables this paravirtualized path. It requires an outer VM reboot; changing a
broker guest's command line does not configure its host.
Set `OZZY_JEPSEN_LAB` to a disk-backed filesystem with enough space; the
default artifact root may be tmpfs. Provisioning fetches the Debian 13 cloud
image, verifies its published SHA-512, and retains it;
set `OZZY_JEPSEN_IMAGE_URL` to an immutable image URL for repeat campaigns.

```sh
scripts/ozzy-jepsen build
scripts/ozzy-jepsen local-test
scripts/ozzy-jepsen adapter-test       # physical I/O, TCP, three child brokers
scripts/ozzy-jepsen preflight
scripts/ozzy-jepsen up
scripts/ozzy-jepsen test --backend aio --fault network --time-limit 600
scripts/ozzy-jepsen witness
scripts/ozzy-jepsen qualify
scripts/ozzy-jepsen campaign
scripts/ozzy-jepsen collect
scripts/ozzy-jepsen down
```

`--fault` selects `none`, `process`, `network`, `clock`, `storage`,
`recovery`, `combined`, or `power`. `--inflight 16 --rate 500 --slow-readers`
adds bounded pressure. Every run provisions fresh stores; restarts preserve
them. Before creating a cluster, broker clocks are aligned to the controller.
Clock faults and healing preserve fractional seconds so repeated cuts do not
accumulate rounding drift. Witnesses test each serving pair, overlapping-pair failover, minority
and lone-copy confirmation, nonvoting recovery, and producer resume/takeover.
Recovery faults block a donor, verify the nonvoting marker and the live actor's
admin row after all shards load, then kill, resume, or pause that recovering
copy before healing the cut.
Process kill faults send SIGKILL immediately. Restart and cache loss wait for
the entire old process to exit; a zombie leader alone does not release its
worker threads' journal locks. Combined storage stalls are healed before that
restart wait.
Final scans must reach per-partition markers before and after a full restart.
With LazyFS, the cold scan loses all three file caches after the warm scan,
so the confirmed marker records also cross a cache-loss boundary.
Each final scan emits bounded poll results into the history as it progresses.
Each broker records its admin status around every fault in `snapshots.jsonl`
and once a second, through witnesses and final scans, in `samples.jsonl`.
Witness and marker writes carry wall-clock `:start-ms` and `:end-ms`. A close
that times out on a pending record keeps the write's failure as the error.
Scripted witnesses emit their complete observations through a one-slot queue
into successive Jepsen operations. The worker retains only its latest batch;
one large witness completion would exceed the controller's memory while
decoding or exporting a pressure history.
The harness writes history chunks of 256 operations; the upstream 16K default
can retain gigabytes of multipart reads in one decoded chunk. The record
checker traverses evidence without caching the expanded history or final scans.
Writer generators retain their position instead of caching emitted payloads.
Kafka/Elle receives operation intervals, IDs, and offsets; the record oracle
checks every payload and part boundary.
`--recovery-timeout` sets each final confirmation/scan deadline (300 seconds).
Each SSH node command has a separate 360-second controller deadline; a stalled
guest fails the run instead of holding its control channel indefinitely.
SDK cleanup attempts every handle even when one close fails. A failed drain
remains an availability failure, and teardown still permits history analysis.
The reconnecting SDK session is reusable after an indeterminate operation.
Closing it during Jepsen's logical process replacement could wait for quorum
and prevent the generator from issuing the heal. Final drains still run after
healing and require cleanup to finish.
Unknown write outcomes remain possible records. Separate reader sessions
may intentionally replay them.

Power tests require `--backend pool --lazyfs`. Qualification uses actual pool
operations and checks loss of unsynced overwrites and preservation of
`O_DSYNC`, data/file syncs, preallocation, and a synchronized rename. A failed
qualification blocks power tests without weakening broker I/O. Upstream
LazyFS 0.3.1 has no allocation handler, and libfuse's `subdir` module does
not forward `fallocate`. The lab pins `lazyfs_commit` from the `paddor/lazyfs`
fork of 0.3.1. It adds `FALLOC_FL_KEEP_SIZE` preallocation, directory sync,
native backing-path translation, fault-worker shutdown on unmount, and one
backing write for each run of blocks written past a full cache.
Power tests require an injector that passes the complete qualifier.
LazyFS memory grows to about twice its cache size, so 2 GiB brokers use a
128 MiB cache without eviction. Synced pages stay cached; a full cache writes
through until the next cache loss. Upstream writes each 4 KiB block through
with its own `pwrite`; with `O_DSYNC` that was about 50 times slower and
stalled view-change installation for minutes. Eviction keeps writes fast but
LazyFS exited after a cache loss. LazyFS does not log each file operation.
It also keeps about 240 KB for each file it has stat'ed until the next cache
loss. Walking a whole store through the mount, as `du` does, exhausts a broker
guest; inspect the `backing` directory instead.
LazyFS models file cache loss; it does not establish namespace rollback,
AIO power-loss, or hardware behavior. Process kills retain the OS page cache. A passing run
is bounded evidence, not an independent Jepsen audit or an exactly-once claim.

VMs, build products, histories, source archives, and logs use
`OZZY_ARTIFACT_ROOT/ozzy-jepsen/`; command results append to
`~/.cache/ozzy/jepsen.jsonl`. `OZZY_JEPSEN_LAB` selects the lab directory.
Collection preserves logs and VM definitions; `down` retains disk images.
Each broker records the LazyFS revision, local source patch, and executable
checksum beside its qualification result.
Use a fresh lab directory after `down`. On the controller, `check` invokes
Jepsen's offline `analyze` command and returns nonzero unless the history passes.
`check --test DIR` takes the controller-side
run directory containing `test.jepsen`. Keep failures and reduce them into the
controlled Rust harness before changing replication. Jepsen is outside the
default Nextest suite; no charts are rendered by the checker.

## Verification

```sh
scripts/verify-rust.sh     # Kani proofs
scripts/verify-models.sh   # TLC models and negative controls
```

Tool versions, setup, and claim limits:
[verification/README.md](verification/README.md). The scripts download
nothing. Do not run them alongside benchmarks.

## Soaks and simulator runs

Long runs are ignored tests or the `ozzy_sim` binary. Neither profile runs
them. Write results as JSONL under `~/.cache/ozzy/`. Run one at a time on idle
hosts. `OZZY_SOAK_TRACE=1` prints producer reopen steps in any soak.

### Full-product simulator

```sh
scripts/ozzy_cargo run -p ozzy-sim --features broker --bin ozzy_sim -- \
  --mode disk-quorum --seed 42 --duration 28800 \
  --artifacts tmp/ozzy-sim-dq-42
```

Flags, actions, artifacts, and replay: [ozzy-sim/README.md](ozzy-sim/README.md).

### Seeded actor cluster

A seed campaign over every profile (`none`, `light`, `heavy`, `swarm`, and
`slow` disks) and scenario: `random` faults only; `failover`, which also cuts
the leader off and requires a new one before it rejoins; `slow-follower`,
where one follower's disk takes 16 ms per job, so once the leader is lost
the new one commits only through it; `full`, which fills a journal of six
32 KiB segments until it refuses proposals, then loses the leader;
`sparse-followers`, where both followers write one operation per group while
proposals carry four, so they converge only by packing; and
`sparse-rejoin`, where such a follower misses about 1300
operations, then rejoins as the leader is lost, so the view change installs
a suffix that outlasts any election timeout and passes the segment limit;
`crash`, where a follower and then the leader lose power and restart
over what reached their disks, with fresh writer generations and link
sessions; `disk-error`, where a follower's disk and then the leader's fail
every write and sync, so each broker stops as its process exits, then
restarts and rejoins; `kill`, as `crash` but only the processes die, so
restarts see what the disks cached and queued writes may still land;
`power-loss`, where all three lose power at once mid-traffic;
`recovery-crash`, where power fails again at a seeded tick of that recovery;
`torn-write`, where every disk stops completing jobs and power then fails
with the queued writes in flight; `disk-stall`, where the leader's disk
completes nothing for 15 s while its links stay up, and another broker must
take over; `pause`, where the leader's process runs nothing for 15 s, then
resumes into a newer view; `one-way`, where the leader first hears
nothing, then a later leader can send nothing; `slow-link`, where a
follower's frames, then the frames it receives, take 3 s longer for 10 s,
past the election timeout, and the leader must keep its view and commit
through the other follower; `skew`, where the leader's clock runs 5 s ahead
for 15 s; and `chaos`, where random overlapping faults
hit any broker: power loss, kills, pauses, disk stalls and failures, cuts
in either direction, broker or client connection resets that drop queued
frames, and clock steps on one host at a time, within the 1000 ms tolerance
or far past it. Up to two brokers are down at once, so only
safety holds until the drain ends every fault. `outsider` and
`chaos-outsider` follow profile or random overlapping faults with
[TigerBeetle's liveness mode](https://tigerbeetle.com/blog/2023-07-06-simulation-testing-for-liveness/):
30 s before the drain every fault ends, but one broker stays down, paused,
stalled, deaf, or mute for good. Clients give up on it once it stops
answering, and the other two must keep confirming proposals and records and
converge without it. A broker that dies loses frames sent to it, but frames
it already sent still arrive, after its peers saw the links drop. A power
loss puts some queued writes in the cache unreported, even `O_DSYNC` ones,
then lets a seeded share of cached 512-byte sectors reach media, so unsynced
writes tear and land out of order. The power-loss fast test also bounds the
outage, which grows when a restart refetches or replays all history. The
sparse, full, and retention scenarios skip `heavy` and `swarm`, which make
too little progress to fill a journal or retire a segment.
`slow-link` skips them too. There a follower that hears late gets too few
COMMITs through its full 3 s path and suspects the leader, and PUB loss can
stall the leader's commit for 1 s while a gap repairs. Two suspicions end
the view.

In `losses` and `losses-retention`, brokers lose their stores, have an
operator distrust them, and stop in order, one at a time, so copies recover
from the others while leaders resume their views. They skip `heavy` and
`swarm` too. With retention, a copy that was away can fall behind the
retained history. It takes a checkpoint from its leader, or hands its view
over if it leads, also while another copy recovers. Every run must converge.

Each broker runs the production clock guard, sampling its
host's wall clock against its peers over the modeled control links at the
guard's own deadlines, and its journals decide clock-driven work only
while the guard trusts that clock. The guard resuming, or seeing a forward
step, wakes every partition, as the broker shard does. A step stays unseen
until the guard's next look, so a safety sweep that finds work within 1 s
of a step only counts in `Report::clock_wakeups`; any other sweep that finds
work fails the run.
Each broker's shard hosts two partitions on one device. Beside barrier
proposals on the first, four producers append records through each broker's
production native intake, and four consumers read the partitions as the SDK
does, two of each per partition: replay through the leader's production
reader service, then its live topic, merged by the production `LiveCursor`.
A live copy goes only to a consumer the broker's reader grants admit and
drops on a full queue or by the profile's PUB loss; a gap holds it and
replays up to it. A leader change or silence replays from the next offset
again. The first partition has delay: a third of its batches are
scheduled, each record due between 0.5 s ago and 3 s ahead. The second
deduplicates within 5 s, as no topic does both, and retires producer
sessions idle for 3 s. Its producers sometimes restart with a batch in
flight, resuming and fencing a new epoch as the SDK takeover does, and send
the batch again from sequence zero; some pause for 1.5 to 4.5 s and resume
a fresh epoch after NACK 6. Every confirmation and delivery goes through one
ledger per partition: one offset and schedule sequence per record, one
record per offset and schedule sequence, each producer's unscheduled
records in order, scheduled ones released in order of due time, then
schedule sequence, never more than the tolerance early by true time, and
payloads as sent. A resend found stored names the original offset; a second
offset is allowed only once the window, less twice the largest host clock
offset so far, passed since the first send. No session retires before its
idle time, less that slack, since it surely last changed. At the end the consumers
must have read every copy's whole log, every confirmed record among it,
scheduled ones too, and an unconfirmed record only from a batch whose
outcome stayed unknown. In `retention`, both partitions retire records 2 s
old in 32 KiB segments, below the latest due time, so held records are
carried. A consumer told of a retention gap reads on from the earliest
retained offset, and a producer whose resend finds its batch retired moves
on. Every record a copy's log start or a gap passes must be the age old,
less twice that slack, since its first send, or since its due time less
the tolerance for a released one; the end check starts at the highest such
floor.
`sparse-rejoin` runs without records: they fill the leader, and a sparse
copy of a full leader does not fit. Scripted cases in the fast suite host
one partition, with two producers and two consumers, to stay near ten
seconds; campaigns run every scenario over both. In the negative control
`rewound_disks_fail_the_run`, every disk restarts from a copy taken 5 s
before a power loss, and the checks must fail; in
`unguarded_skewed_leader_releases_early`, the skewed leader decides without
the guard and must be caught releasing early; in
`partition_without_dedup_stores_resends_twice` a restart's resend must be
caught at a second offset; in `early_idle_expiry_fails_the_run` sessions
retire after 0.5 s and must be caught; in `young_retention_fails_the_run`
records retire after 0.5 s and must be caught.

A failing seed prints its parameters, schedule hash, and this command with
`OZZY_ACTOR_SIM_SEED`, `OZZY_ACTOR_SIM_PROFILE`,
`OZZY_ACTOR_SIM_SCENARIO`, and `OZZY_ACTOR_SIM_PARTITIONS` set. A run whose faults left too little progress
to prove much is vacuous: the campaign lists it and fails only above one in
twenty. It runs 12 seeds unless `OZZY_ACTOR_SIM_SEEDS` sets another count.
Runs spread over one thread per core; `OZZY_ACTOR_SIM_THREADS` sets the
count. The fast suite also loses the leader after a long history and
repeatedly; `seeded::stress` adds a very long history.
`OZZY_ACTOR_SIM_TRACE=1` prints each broker's view and positions as they
change. `OZZY_ACTOR_SIM_WIRE=0` or `=1` prints each replica message of that
partition as a broker receives it, with its view, prefixes, and fetch range.

```sh
OZZY_ACTOR_SIM_SEEDS=1000 cargo nextest run -p ozzy-sim \
  --test ozzy_actor_cluster --profile extended seeded::stress::campaign
```

### Seeded partition copies

The three copies of one partition, as production actors over a modeled broker
transport and memory files: far smaller than the actor cluster, so thousands of
runs take minutes. They crash, stop in order, lose links and messages, retire
records, and change views at random moments. Their device may lack the room for a
checkpoint, and the shard of one of them the memory. Two copies that have each
other must serve, and in the end all three have one log, which holds everything
that was confirmed. The fast suite runs a few seeds. A failing one prints what
happened, and how to repeat it.

```sh
OZZY_COPY_CHAOS_SEEDS=0..10000 cargo nextest run -p ozzy-runtime \
  --features simulation --profile extended chaos::stress
```

### Memory-only broker churn

Real inproc brokers and SDKs over the memory backend.
`OZZY_SOAK_POLICY` is `single` or `dq`.

```sh
OZZY_SOAK_POLICY=dq OZZY_SOAK_SECONDS=3600 \
OZZY_SOAK_RESULTS=$HOME/.cache/ozzy/churn-dq.jsonl \
  scripts/ozzy_cargo test -p ozzy-broker --test ozzy_broker_config \
  journals::serving::simulated::churn::memory_only_varied_churn_soak \
  -- --ignored --exact --nocapture
```

### Core fault churn

Seeded storage and recovery schedules over the core simulation.

```sh
OZZY_CHURN_SECONDS=3600 OZZY_CHURN_SEED=1 \
OZZY_CHURN_RESULTS=$HOME/.cache/ozzy/core-churn.jsonl \
  scripts/ozzy_cargo test -p ozzy-sim --test ozzy_protocol_simulation \
  lifecycle::churn::long_running_accelerated_fault_churn -- --ignored --exact --nocapture
```

### Single-broker disk soak

One durable broker process on physical storage. Single durable has no
failover; the soak restarts its only broker. `OZZY_SOAK_BROKER_BINARY` pins
the `ozzy` binary; the default is the one Cargo builds.

```sh
OZZY_SOAK_SECONDS=3600 OZZY_SOAK_RESULTS=$HOME/.cache/ozzy/single.jsonl \
  scripts/ozzy_cargo test -p ozzy-broker --test ozzy_broker_config \
  process::soak::single::single_broker_varied_io_soak \
  -- --ignored --exact --nocapture
```

### Cross-host crash soak

Broker processes on three hosts (disk quorum) or one
host (single durable), with SIGKILL and orderly restarts. These are
process-crash tests, not power-loss tests.

1. Create a fresh directory per broker with the same `ozzy` binary,
   `deployment.toml`, and `shared.identity`, plus that broker's
   `local.identity`. Provision as in [GETTING_STARTED.md](GETTING_STARTED.md).
2. Use topic `orders` with four partitions and bounded retention.
3. Give the controller `ssh` key login to every host. It starts each broker
   with `taskset`.
4. Run a short gate first, then the full run.

```sh
source scripts/ozzy_tools.sh
taskset -c 4,5 cargo test -p ozzy-broker --test ozzy_broker_config \
  process::soak::three_host_crash_soak -- --ignored --exact --nocapture
```

Use `process::soak::cross_host_single_crash_soak` for single durable.

| Variable | Meaning |
| --- | --- |
| `OZZY_SOAK_CONFIG` | Controller's deployment file |
| `OZZY_SOAK_DIRS` | Comma-separated broker directories, in host order |
| `OZZY_SOAK_HOSTS` | Host order; default `si-dev,wu-dev,er-dev` |
| `OZZY_SOAK_LOGS` | Broker log directory |
| `OZZY_SOAK_RESULTS` | JSONL results file |
| `OZZY_SOAK_SECONDS` | Duration; default 3600 |
| `OZZY_SOAK_IDENTITY` | Controller's `shared.identity` when the first broker is remote |
| `OZZY_SOAK_MEMORY` | `1` runs memory-only brokers, see below |
| `OZZY_SOAK_RATE` | Unique records per second, in larger packets; default is about 300/s at most, in small packets |
| `OZZY_SOAK_MIX` | With a rate: `small` (0 B-1 KiB, default) or `large` (0 B-64 KiB, about 6 KiB mean) |
| `OZZY_SOAK_FAULT` | `kill` (default), or `pause` to `SIGSTOP` a broker for 15 s |
| `OZZY_SOAK_DEDUP` | With a rate: `1` adds a second producer repeating every record; the topic needs `deduplication` |

- On separate hosts, brokers use core 0 and the SDK uses cores 4-5.
- For three local processes, set all hosts to `si-dev` and use distinct
  directories and endpoints. Brokers then use cores 0, 1, and 2.
- Single durable restarts its only broker before it waits for progress.
- Process failure, or 30 seconds without progress, fails the run.
- With a rate, the retention-gap check writes up to `max_bytes` plus two
  segments of 1 KiB records. Set any dedup `max_entries` above that count.

With `OZZY_SOAK_MEMORY=1`, copy the `ozzy_broker_config` test executable as
`memory-broker` into every directory. Each broker then runs over TCP with
simulated files. A restart loses that broker's store, so recovery needs both
other copies, also for disk quorum. This is a test harness, not a storage mode
or a durability claim.
