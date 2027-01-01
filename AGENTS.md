# AGENTS.md

Rules for anyone, human or agent, changing Ozzy. Read `DESIGN.md` before an
architecture change. Skills for common tasks live in `.claude/skills/`.

## Fundamental rules

- Ozzy is a broker-owned, segment-only log above OMQ. SDKs own neither journals
  nor bound broker sockets. Tests embed the real broker, not another product mode.
- Use OMQ for networked queues, routing, reconnects, framing, fairness, coalescing,
  and transport backpressure. Do not rebuild that machinery in Ozzy; changes
  there belong upstream in [OMQ](https://github.com/paddor/omq.rs).
- Message passing can lose messages. Ozzy owns record identity, retries, gap repair,
  persistence, and confirmation. Transport receipt and optional OMQ QoS prove none
  of those. Never claim exactly-once application processing.
- Prefer OMQ inproc sockets over raw fanring/yring for cross-thread work.
  Call owners directly within one thread. Do not queue work back to its own owner.
  Use a raw ring only for a concrete gap OMQ cannot handle; keep the exception local.
- PEER carries addressed data/control. PUB/SUB carries live follower and consumer
  traffic; PEER repairs gaps. Keep control/progress capacity separate from bulk data.
- Producer and consumer SDKs keep separate owners and role state. Share common
  session/transport code rather than copying it for each role or mode.
- Shared nothing: each thread owns its mutable state. No cross-thread Mutex/RwLock
  for hot routing, sessions, storage, or admission. Immutable Arc/Bytes may cross.
- Partitions are shared by producers. Offsets are partition-global; retry identity
  is per producer/partition. Each partition owns its journal and replication state.
  Shards are symmetric; public sockets belong to transport owners, not shard 0.
- Keep one intake, journal, reader, and storage pipeline across all modes. Share
  state/algorithms; isolate real policy differences. New abstractions must remove
  duplicate implementations, not add forwarding layers.
- Two explicit modes: single-broker durable and disk quorum. Single-broker has
  no failover. A failed three-broker group never becomes one. Disk quorum
  requires two of three eligible copies; preserve its durability boundary.
  Membership/election/recovery rules are not cleanup work.
- Batch ready work naturally. Sparse traffic sends promptly; load creates larger
  batches without an artificial wait. Callers submit individual records. Route
  before batching; one APPEND contains one partition. Retry identity is independent
  of batching. Bound every drain by count and bytes so all ready work progresses.
- Let transport pressure control flow. Keep owner-local count/byte limits for
  queued work, decoding, retained backing, and physical I/O. Queue dequeue does not
  release payload memory. Never await a full destination and stall unrelated work.
- Storage backends own file handles, physical jobs, and fixed workers per device.
  No filesystem calls, kernel submission/reaping, or blocking close on shards.
  Keep segment handles open across operations. Cancellation does not free a running
  job's buffers/handles; only matching completions may advance journal state.
- No io_uring. Use Linux AIO and/or explicit bounded blocking workers.
- Keep wire codecs and replication/core state sans-I/O. Payloads stay opaque outside
  their defined metadata. Preserve integrity checks, stale-work fencing, and
  fail-closed recovery. No compatibility/versioning scaffolding for older
  formats until the project says otherwise. Raise `ozzy_proto::VERSION`, once per
  release, when earlier releases could misread a message or an operation.
- Broker/SDK integration tests use OMQ inproc and memory-only file I/O. Control
  execution, completion, and faults explicitly; test under bounded load first.
  Reuse one broker/storage test harness across modes/backends. Keep
  independent record/format evidence and a small TCP/process-crash layer; inproc
  cannot prove wire behavior or power-loss safety.
- The default Nextest profile is the fast suite and must cover most features in
  a few minutes. Integration cases there use inproc and memory storage and take
  about ten seconds: poll conditions, never sleep a fixed time, and drive long
  timers with manual broker time. Put TCP/process, physical-disk, longer
  repetitions, and exhaustive cuts in `stress` modules or the `extended` profile.
- Use Loom for Ozzy-owned shared counters and wakeup protocols when ordering
  matters. Model real code; use controlled message/disk schedules for actors.

## Bindings, connectors, and gateways

- Language bindings follow [doc/BINDINGS.md](doc/BINDINGS.md): they build on
  `ozzy_bindings` (`bindings/common`) and add value conversion and scheduling
  only. Behavior two bindings need goes into `ozzy_bindings`.
- Connectors are separate programs on the `ozzy` SDK. They never reach into
  broker internals, journals, or storage. See the `ozzy-connector` skill.
- Gateways (`gateways/`) speak another system's wire protocol to its clients
  and the `ozzy` SDK to brokers. One runs beside each broker and reaches it
  over the broker's `local` endpoints. Same rule: no broker internals.

## Working rules

- `CHANGELOG.md` records only user-facing SDK and broker code changes. Exclude
  documentation, charts, benchmarks, tests/simulator changes, CI, release
  automation, and internal-only refactors. Use applicable categorized subsections
  and omit empty ones. Preserve existing published version sections.
- Mermaid belongs in Markdown files only. No handoff or work-log files.
- Follow `BENCHMARKS.md` for CPU/storage isolation. Benchmark the current tree
  against cached results; build a historical baseline only when asked.
- Build/benchmark/profile artifacts use `OZZY_ARTIFACT_ROOT`; result JSONL under
  `~/.cache/ozzy/`. Benchmark/chart tools use Rust. Regenerate charts only when
  asked, preserve comparison series, and put SVGs in `doc/charts/single/` or
  `cluster/`.
- Update the owning reference when a contract changes. READMEs describe usage.
  Use released OMQ crates from crates.io; use a checkout only for OMQ work.
  Never add user-global overrides.
- When a file or function hits its limit, extract a type that owns the fields
  the moved code touches, with those methods. Another file of `impl X` for an
  existing type is a split, not an extraction.
- Rust 2024, MSRV 1.93, ASCII-only source.

## References

`DESIGN.md` owns architecture and crate layout. `doc/OVERVIEW.md` owns terms.
`doc/PROTOCOL.md`, `doc/STORAGE.md`, `doc/REPLICATION.md`, `doc/RUNTIME.md`,
and `doc/BINDINGS.md` own their contracts. `DEVELOPMENT.md` owns contributor
checks and test guidance. Benchmark commands: `ozzy-bench/README.md`.
Keep details there rather than repeating them here.

## Checks

```sh
cargo fmt --all -- --check
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo nextest run --workspace --test-threads 8
cargo test --workspace --doc
RUSTDOCFLAGS='-D warnings' cargo doc -p ozzy -p ozzy-runtime -p ozzy-proto --no-deps
scripts/check-shape.sh
```

Bindings: `scripts/check-java.sh`, `scripts/check-python.sh`.
Kafka gateway clients: `scripts/check-kafka.sh`.
System tests: `cargo nextest run --workspace --test-threads 8 --profile extended`.
Run them when a change touches TCP, processes, physical storage, or startup.
