---
name: ozzy-binding
description: Add or change an Ozzy language binding (a new language SDK, or the Java or Python one). Use before writing binding code, porting scenarios, or wiring a binding into tests, CI, and releases.
---

# Ozzy language binding

A binding exposes the Rust SDK to one language. It converts values and
schedules waits; everything else stays in Rust.

## Read first

1. `doc/BINDINGS.md`: the contract (layers, leases, fast paths, threads,
   cancellation, values, tests). Every rule there applies.
2. `bindings/common/src/` (`ozzy_bindings`): `Session`, `Open`, `send` and
   `Route`, `probe`, `Group`, `Error`, `Config`. Build on these.
3. One existing binding as a model: `bindings/python` (PyO3, blocking and
   asyncio) or `bindings/java` (JNI for setup, FFM for fast calls).
4. `AGENTS.md` for the project rules.

## Rules that are easy to get wrong

- Do not reimplement SDK behavior: no queues, retries, batching, codecs, or
  routing in the binding. If two bindings need the same logic, add it to
  `ozzy_bindings` and use it from both.
- An operation that may wait leases its handle exclusively; an overlapping
  call fails with the busy error. Opens and confirmation observers do not
  lease. Return the handle before the language sees the result.
- Probe first with `ozzy_bindings::probe`; schedule a wait only when the
  probe is pending. A pending send probe assigns nothing.
- Copy single payloads with `SharedTopicWriter::copy_record`.
- Never wait for the language runtime on SDK threads, and never run user code
  there. Drop `Session::shutdown`'s owners where blocking is allowed.
- Cancellation never withdraws an admitted record; a result Rust already
  produced is delivered.
- Keep the unsigned bits of offsets, epochs, and sequences.

## Steps

1. Create `bindings/<language>` (workspace member; its Rust crate has
   `publish = false`; version from the workspace).
2. Map `ozzy_bindings::Config`, the handles (client, producer, consumer,
   group consumer), and `ozzy_bindings::Error` kinds to the language.
3. Port the scenarios listed in `doc/BINDINGS.md` and drive them from a Rust
   test file through Nextest against the embedded broker, as
   `bindings/python/src/tests.rs` does: single broker and disk quorum, `raw`,
   `lz4`, and `zstd`, blocking and async.
4. Add `scripts/check-<language>.sh` (lint, type checks, build, tests) and a
   CI job in `.github/workflows/ci.yml`.
5. Document: a row in `DESIGN.md`, a section in `doc/RUNTIME.md`, a README
   with usage, packaging in `RELEASING.md`. Add a `CHANGELOG.md` entry for the
   new SDK.

## Checks

Run the `AGENTS.md` checks, the new check script, and
`scripts/check-java.sh` and `scripts/check-python.sh` when `ozzy_bindings`
changed.
