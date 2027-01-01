# ozzy

Rust SDK for [Ozzy](https://github.com/paddor/ozzy), a broker-owned,
segment-only event log over OMQ. Brokers own storage and confirmation; the SDK
owns no journal and binds no broker socket.

## Entry points

| Type | Use |
| --- | --- |
| `WriterRuntime` | Owned SDK and OMQ threads; any caller executor works. `with_owners(n)` spreads partition writers over `n` SDK threads |
| `BrokerLinks` | Shared connections to one or three brokers |
| `SharedTopicWriter` | Send by optional key or explicit partition; await confirmation |
| `TopicReader` | Read every partition from a chosen start |
| `GroupReader` | Divide a topic's partitions among group members |
| `admin::Admin` | Ask a broker's admin endpoint for its facts, or to create and delete topics and groups |

## Connect

Requires Rust 1.93+ and a running broker; see
[getting started](https://github.com/paddor/ozzy/blob/main/GETTING_STARTED.md).

1. Create a `WriterRuntime::new()?`.
2. Fill a `BrokerLinksConfig`. Each `BrokerAddress` takes a broker ID from the
   shared identity file and the broker's configured `peer` and `data_peer`.
   With feature `deployment`, `deployment::Deployment::load` reads both
   files and `brokers(beside)` returns the addresses. Name the broker a
   client shares a host with, and it uses that broker's `local` endpoints.
3. `BrokerLinks::connect(&runtime, config).await?`. Clones share its sockets.
4. `links.shutdown().await?` before exit.

Pick `parameters` by use and add `handshake::OWNER_ROUTING` to `capabilities`:

- Writers and readers: `Parameters::streaming(limits, PRODUCER | CONSUMER)`
  plus `OWNER_READ`, with `append` and `reader` limits.
- Readers: `Parameters::reader(limits, CONSUMER)`, with `reader` limits.
- Consumer groups: `Parameters::group(limits, CONSUMER)`, with `reader` limits.

Size `control_bytes` with `control_reservation_bytes()` and `reader.bytes` with
`ReaderLinkLimits::reservation_bytes`; `validate()` opens no sockets. Feature
`lz4-transport` adds `lz4+tcp://` endpoints. `client::Config::new` does this
sizing for a client that produces and consumes, from a few bounds.

## Produce

`send` picks a partition by optional key. `send_to_partition` writes to an
exact numeric partition. Both return after local admission. `confirmed()`
waits for the cluster mode's confirmation policy, never transport receipt.

```rust,no_run
use ozzy::{
    BrokerLinks, DataLimits, MessageId, RecordInput, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig,
};

async fn write(links: &BrokerLinks, limits: DataLimits) -> Result<(), Box<dyn std::error::Error>> {
    let config = SharedTopicWriterConfig::new(limits);
    let mut writer = SharedTopicWriter::open(links, "orders", config, RetryPolicy::default()).await?;
    let record = RecordInput::copy_from_slice(MessageId::new(), b"order-42");
    let pending = writer.send(record, Some(b"customer-17")).await?;
    let receipt = pending.confirmed().await?;
    println!("partition={} offset={}", receipt.partition, receipt.record.offset);
    let record = RecordInput::copy_from_slice(MessageId::new(), b"order-43");
    let pending = writer.send_to_partition(record, 0).await?;
    let receipt = pending.confirmed().await?;
    assert_eq!(receipt.partition, 0);
    writer.close().await?;
    Ok(())
}
```

- Keep many records in flight; awaiting each confirmation serializes writes.
- Partition numbers are zero-based and match `writer.metadata().partition(number)`.
  An unknown number returns `TopicWriterError::UnknownPartition` before admission.
- Explicit and automatic routing share partition-local sequences and batches.
  Retries keep their destination across leader changes.
- Dropping a `confirmed()` future does not withdraw the record.
- An error after `send` leaves the outcome unknown.

## Resume a producer

Save `writer.identity().to_bytes()` once (32 bytes). Restore it with
`ProducerIdentity::from_bytes`.

| API | Use |
| --- | --- |
| `SharedTopicWriter::resume` | Continue after the old process has stopped |
| `SharedTopicWriter::takeover` | Fence the old producer explicitly |

Both resolve every partition before returning. A failed takeover may already
have fenced some partitions; retrying it is safe. The SDK has no durable
outbox: a crash can lose unconfirmed input, and resubmission can repeat records.

## Deduplication

A topic with `[topics.NAME.deduplication]` stores only the first record per
`MessageId` within its window. Every sender of that ID gets the original
offset; `disposition` says whether this attempt stored it.

```rust,no_run
use ozzy::{AppendDisposition, SharedTopicPendingRecord};

async fn confirm(pending: SharedTopicPendingRecord) -> Result<(), Box<dyn std::error::Error>> {
    let receipt = pending.confirmed().await?;
    if receipt.record.disposition == AppendDisposition::Duplicate {
        println!("already stored at offset {}", receipt.record.offset);
    }
    Ok(())
}
```

Message IDs must be nonzero and unique per event. After the window, a repeat is
stored again.

## Delayed delivery

A topic with `[topics.NAME.delay]` holds a record with a due time until
then. The receipt carries its schedule sequence, not an offset; readers see
the record once the leader releases it.

```rust,no_run
use ozzy::{AppendDisposition, MessageId, RecordInput, SharedTopicWriter};

async fn remind(writer: &mut SharedTopicWriter, due_millis: u64) -> Result<(), Box<dyn std::error::Error>> {
    let record = RecordInput::copy_from_slice(MessageId::new(), b"reminder")
        .with_due_millis(due_millis);
    let receipt = writer.send(record, None).await?.confirmed().await?;
    assert_eq!(receipt.record.disposition, AppendDisposition::Scheduled);
    Ok(())
}
```

- Due times are absolute Unix milliseconds, compared with the leader's clock.
  A due time already past releases at once.
- `send` fails with `WriterError::DueTime` for a due time later than now plus
  the topic's `max_secs`, or any on a topic without delay. The writer goes on.
- Keep clocks in sync: when the client's is ahead, a due time close to
  `max_secs` holds its partition's writer until the leader's clock allows it.
- Cancel and deduplication are up to the application.

## Consume

`TopicReader` reads every partition from the earliest retained offset by
default and repairs live-stream gaps itself. Order holds per partition only.

```rust,no_run
use ozzy::{BrokerLinks, ReaderStart, TopicCheckpoint, TopicReader, TopicReaderConfig};

async fn read(
    links: BrokerLinks,
    saved: Option<TopicCheckpoint>,
) -> Result<TopicCheckpoint, Box<dyn std::error::Error>> {
    let start = saved.map_or(ReaderStart::Earliest, ReaderStart::Checkpoint);
    let config = TopicReaderConfig { start, ..Default::default() };
    let mut reader = TopicReader::open(links, "orders", config).await?;
    let record = reader.next().await?;
    println!("partition={} offset={}", record.partition, record.offset.get());
    // Process the record, then persist the checkpoint.
    let checkpoint = reader.checkpoint();
    reader.close().await?;
    Ok(checkpoint)
}
```

`try_next` returns a record that is ready without waiting, or `None`. Drain
ready records with it and await `next` once it returns `None`.

Save a checkpoint only after processing succeeds; it does not make side effects
transactional. Other starts: `Latest`, `Timestamp` (broker append time, Unix
ms), and `ReaderStart::record_id`, for generated message IDs and your own.

To learn where a start resolved, await `subscribed`, then read
`position(partition)`: the offset the reader starts at and the confirmed end it
knows of. A start past the end fails with `nack::code::BEYOND_END`.

## Consumer groups

`GroupReader` divides a topic's partitions among a named group's members. Each
partition resumes at the group's confirmed cursor.

```rust,no_run
use ozzy::{BrokerLinks, ConsumerMemberId, GroupReader, GroupReaderConfig};

async fn work(links: BrokerLinks, member: ConsumerMemberId) -> Result<(), Box<dyn std::error::Error>> {
    let config = GroupReaderConfig::new(member);
    let mut reader = GroupReader::open(links, "orders", "billing", config).await?;
    let delivered = reader.next().await?;
    // Process delivered.record, then acknowledge it.
    let pending = reader.acknowledge(delivered.token)?;
    pending.confirmed().await?;
    reader.close().await?;
    Ok(())
}
```

- Keep `member` stable across restarts of one worker.
- Unacknowledged records go to the partition's next owner: at-least-once.
- A topic may get more partitions while its clients run. A `SharedTopicWriter` then
  spreads keys over all of them. A `TopicReader` of the whole topic and a
  `GroupReader` read the added ones from their first record. Give
  `client::Config::new`, or `maximum_partitions` with the `append` and `reader`
  limits, room for the partitions a topic may get: a client without it fails its
  next call.
- `BrokerLinks::inspect_group` shows members and partition ownership.
- `BrokerLinks::delete_group` fences members, drops cursors, and frees the
  name. Its readers stop with `GroupReaderError::Deleted`.

## Admin endpoint

`Admin::connect(&context, endpoint)` opens a PEER socket to a broker's
`admin` endpoint. Without keys in the deployment, whoever connects is an admin.
With keys, pass an `admin::Address` that holds the client's key and the broker's.

- `ask(&request, deadline)` sends one `admin::Request` and waits for its
  `Reply`, and for the broker's handshake if it has not finished yet.
- Requests from many tasks of one thread share the socket; at most 64 wait
  at once. A dropped call leaves nothing behind.
- `Unanswered::TimedOut` does not mean the request failed: a create or
  delete may still take effect.
- [PROTOCOL.md](https://github.com/paddor/ozzy/blob/main/doc/PROTOCOL.md#admin-console)
  lists the requests and replies.

## Docs

- [Overview](https://github.com/paddor/ozzy/blob/main/doc/OVERVIEW.md): terms,
  record flow, broker modes.
- [Runtime](https://github.com/paddor/ozzy/blob/main/doc/RUNTIME.md#sdk-protocol-batching):
  SDK batching, admission, cancellation, bounds.
- Rustdoc of each `*Config` type for every bound.
