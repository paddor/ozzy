# Language bindings

The contract every language binding keeps. `bindings/java` and
`bindings/python` follow it; language details stay in
[RUNTIME.md](RUNTIME.md#python-bindings) and each binding's README.

## Layers

| Layer | Owns | Where |
| --- | --- | --- |
| SDK | Admission, batching, retries, identity, checkpoints, reads, transport | `ozzy` |
| Shared binding layer | Checked configuration, the client session, handle opens, send routing, the non-blocking probe, group acknowledgment by partition and offset, error kinds | `bindings/common` (`ozzy_bindings`) |
| Binding | Value conversion, scheduling (blocking, async), leases, the language's errors and lifetimes | `bindings/<language>` |

- A binding adds no network queues, codecs, retry state, batching, or log
  state. Behavior two bindings need goes into `ozzy_bindings`, not into both.
- `ozzy_bindings::Session` holds a client's runtime and links. `open()`
  returns an `Open` (cloned links and producer configuration) for producer,
  reader, and group opens, so opens run without the client's lease.
- `Session::shutdown` returns the SDK owners. Dropping them joins SDK and
  transport threads: drop them where the binding may block, never on its
  executor or with an interpreter lock held.
- `send` takes a `Route`: `Auto` (keyless), `Key`, or `Partition`. A
  partition wins over a key only where a language allows both.
- `probe` polls a future once and drops it if it would wait. A send probe that
  would wait assigns no sequence and keeps no input.
- `ozzy_bindings::Group` keeps each delivered record's processing token by
  partition and offset; the language acknowledges with those two numbers.
- `ozzy_bindings::Error` kinds map to the language's errors: `Closed` to its
  closed error, `Invalid` to its argument error, `Sdk` to its base SDK error.
  A lease conflict is the binding's busy error.

## Handles and leases

- One mutable SDK handle per open client, producer, or consumer.
- An operation that may wait leases the handle exclusively: it moves the
  handle out and returns it on completion, timeout, or cancellation.
- An overlapping operation on a leased handle fails with the busy error.
  Opens may overlap. Confirmation observers are immutable and shared.
- A flush captures its prefix under the lease, then waits without it.
- A lease returns its handle before the language sees the result, including
  when the result is dropped or garbage collected.

## Fast paths and copies

- Probe ready work first: admission, a buffered record, a confirmation.
  Create a waiting task only when the probe would wait.
- Copy a single payload once, with `SharedTopicWriter::copy_record`, which
  uses the producer's reused buffers. Multipart input packs into one copy.
- Inputs are snapshotted before `send` returns; callers may reuse them.
- Received payloads are exposed only under the consumer lease, or copied out.

## Threads and callbacks

- SDK owner threads and the binding's executor never wait for the language
  runtime (an interpreter lock, a JVM safepoint) and never run user code.
- User callbacks run on a binding-owned pool or the caller's thread.
- Blocking waits accept the language's interruption and a timeout, and cancel
  the SDK future when they end early. Where the language's futures have
  timeouts of their own, as in Java, the blocking calls need none.

## Cancellation and close

- Canceling a send never withdraws an admitted record: a returned pending
  observer still confirms or fails it.
- If Rust already produced a result, cancellation loses and the result is
  delivered, so reader progress is never lost.
- Close seals admission before it waits. A canceled close stays sealed.
- Close producers and consumers before their client. A finalizer or
  cleaner is only a fallback.

## Values

- Offsets, epochs, and sequences are unsigned 64-bit; keep their bits.
- Message IDs are nonzero 16 bytes (UUIDv7 when generated). Producer
  identities are 32 opaque bytes that resume or take over a producer.
- Configuration builds one `ozzy::client::Config` (`ozzy_bindings`
  re-exports it); its bounds reserve memory before opening, and invalid
  bounds fail at construction.
- Compression `lz4` is the default. `zstd` is experimental. Use `raw` with
  `lz4+tcp://` endpoints.

## Tests

- Rust tests drive the language's scenario files through Nextest against
  the embedded broker: OMQ inproc and memory storage, built by `ozzy-sim`.
  See `bindings/java/native/src/tests.rs` and `bindings/python/src/tests.rs`.
- Every scenario runs on a single broker and on disk quorum, with `raw`,
  `lz4`, and `zstd`, blocking and asynchronous where the language has both.
- Scenarios cover at least: round trips with empty, small, large, and
  multipart payloads; keyed, keyless, and explicit routing; checkpoints and
  resume; consumer groups and acknowledgment; message and producer
  identities; invalid input; handle lifetimes and close; delayed records;
  cancellation of every waiting operation; admission pressure; many
  confirmation observers; concurrent operations and the busy error.
- A packaged layer in the `extended` profile runs the built package over TCP
  in a separate process.
- Each binding has `scripts/check-<language>.sh` and a CI job, and the
  scenario files run in the default Nextest profile in a few minutes.

## Adding a binding

1. Add `bindings/<language>` as a workspace member with `publish = false`
   for its Rust crate; versions follow the workspace.
2. Build on `ozzy_bindings` and the `ozzy` SDK types only.
3. Port the scenario list above and wire it into Nextest and CI.
4. Add the binding's row to [DESIGN.md](../DESIGN.md), its section to
   [RUNTIME.md](RUNTIME.md), a README with usage, and packaging to
   [RELEASING.md](../RELEASING.md).
