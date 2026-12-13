---
name: ozzy-connector
description: Build or change an Ozzy connector, a program that moves records between Ozzy topics and another system (a source into Ozzy, or a sink out of it). Use before designing, writing, or testing one.
---

# Ozzy connector

A connector is a separate program on the `ozzy` Rust SDK. It reads from or
writes to Ozzy like any application and moves the records to or from one
external system.

## Read first

1. `AGENTS.md`, especially: never claim exactly-once; bound every drain by
   count and bytes; no cross-thread locks on hot paths.
2. `doc/OVERVIEW.md` for the terms: message ID, dedup window, producer
   identity, consumer group, checkpoint.
3. `doc/RUNTIME.md`: writers (`SharedTopicWriter`, `pending_bytes`), readers
   (`TopicReader`), consumer groups (`GroupReader`, acknowledgment).
4. `ozzy/README.md` for SDK usage.

## Shape

- Put it in `connectors/<name>` as a workspace member. Use only the public
  `ozzy` API: no broker internals, journals, storage, or private modules.
- Configuration is a file or flags with explicit bounds: batch records and
  bytes, in-flight bytes (`SharedTopicWriterConfig::pending_bytes`), retry
  limits, timeouts.
- Shut down in order: stop taking input, flush the producer, acknowledge what
  is done, close the reader or group, then close the links.
- Move shared code (config, retries, metrics, shutdown) into a common crate
  only when a second connector needs it.

## Sources (external system into Ozzy)

- Delivery is at least once. A restart replays from the last durable source
  position, so the same record can be sent twice.
- Derive each record's message ID from its source identity (for example the
  source partition and offset, or a stable key), never at random, and enable
  topic deduplication with a window longer than the longest replay. The first
  record with an ID wins within the window.
- Save the producer identity (`SharedTopicWriter::identity`) and resume it
  after a restart.
- Commit the source position only after the records up to it are confirmed
  (`SharedTopicPendingRecord::confirmed`). Let `send` wait on `pending_bytes` instead of
  buffering without a bound.

## Sinks (Ozzy into an external system)

- Use a consumer group (`GroupReader`) and acknowledge a record only after the
  external write is durable. Unacknowledged records are delivered again after
  a restart or rebalance.
- Make external writes idempotent, keyed by message ID or by topic,
  partition, and offset, because redelivery happens.
- Batch external writes by count and bytes; a slow external system must slow
  reading, not grow memory.

## Tests

- Run against the embedded broker (OMQ inproc and memory storage, from
  `ozzy-sim`) and a fake or in-process external system, in the default
  Nextest profile within seconds: poll conditions, never sleep fixed times.
- Cover: a round trip; a restart mid-batch with replay and no loss; duplicate
  delivery handled by dedup (source) or idempotent writes (sink); a slow or
  failing external system with bounded memory; shutdown without loss.
- Put real-system and long-running tests in the `extended` profile.

## Checks

Run the `AGENTS.md` checks. Document the connector in its README and add a
row to `DESIGN.md`.
