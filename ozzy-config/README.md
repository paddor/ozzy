# ozzy-config

Parses and validates the shared deployment TOML of
[Ozzy](https://github.com/paddor/ozzy): brokers, storage, topics, and
confirmation policies. It opens no files and starts no brokers.

## Owns

- The TOML schema. Unknown fields fail parsing.
- Deployment-wide validation: membership, names, endpoints, budgets.
- One broker's local placement against its host CPUs and NUMA nodes.
- Shared and broker-local identity records: created once, checked on restart.

## Entry points

| Item | Use |
| --- | --- |
| `Deployment::parse(text)?.validate()?` | Parse and check a deployment |
| `ValidatedDeployment::broker_plan` | Resolve one broker's placement on its host |
| `initialize` / `check_identity` | Create or verify the shared `DeploymentIdentity` |
| `expand_identity` | The three-broker identity that keeps every ID of `expanded_from`'s single one |
| `derive_identity` | The shared identity that follows from `cluster.id`, equal on every broker |
| `initialize_broker_identity` / `check_broker_identity` | Create or verify one broker's `BrokerIdentity` |
| `encode` / `decode` on both identities | Checksummed TOML identity records |

Generate identities once, keep them with the data, and give every broker the
same shared identity, or set `cluster.id` and let each broker derive it. `ozzy --config FILE validate --broker NAME` runs the
checks from the shell.

## Examples

| File | Use |
| --- | --- |
| [`single.toml`](https://github.com/paddor/ozzy/blob/main/ozzy-config/examples/single.toml) | One durable broker |
| [`cluster.toml`](https://github.com/paddor/ozzy/blob/main/ozzy-config/examples/cluster.toml) | Three brokers on separate hosts |
| [`three.toml`](https://github.com/paddor/ozzy/blob/main/ozzy-broker/three.toml) | Three processes on loopback |

Every broker reads the same file and selects its entry with `--broker NAME`.
Three brokers may take a changed file one after the other, without a stop of the
cluster. Wait until the Replication screen of `ozzy-tui` shows every copy of the
restarted broker as `follower` or `leader` before the next. Clients may send
records above an old `max_append_bytes` once every broker has the new one.

## Names

Table keys like `my_server`, `my_ssd`, `my_controller`, and `orders` are your
labels. Field names and enum values are fixed.

- Broker, device, controller, and topic names: 1-128 bytes of `a-z`, `0-9`,
  `-`, `_`, `.`, starting with a letter or digit.
- Endpoints are real addresses: the broker binds them and clients connect.
- `root` is the real local data directory: absolute, normalized, and not
  overlapping another device root.
- `controller` names a broker-local group of storage workers and budgets. It
  discovers no hardware. Devices sharing it must have identical `workers`.
- Optional `id` keys pin the UUIDs that initialization would generate. Omit
  them.
- CPU and NUMA values are OS IDs.
- `max_clock_offset_millis` is how far broker clocks may disagree before the
  [clock guard](../doc/REPLICATION.md#clock-guard) pauses clock-driven decisions.
  It may change on restart. A single broker has no peers and ignores it.

## Keys

| Table | Keys (default) |
| --- | --- |
| `[cluster]` | `mode`: `"single"` or `"three"`; `max_clock_offset_millis` (1000); `expanded_from` (unset) |
| `[limits]` | `max_topics` (1024), `max_partitions` (65536), `max_clients` (1024, at most 4096) |
| `[brokers.NAME]` | `public_key` (unset): on every broker or on none; see [keys](../GETTING_STARTED.md#authenticate-with-keys) |
| `[admins.NAME]` | `keys`: needs brokers with a `public_key` |
| `[brokers.NAME.endpoints]` | `peer` (control), `data_peer` (APPEND, replay), `reader_pub` (live records); with three brokers `broker_peer` and `follower_pub`, which only the other brokers use; optional `admin`, `kafka`, `kafka_advertised` |
| `[brokers.NAME.endpoints.local]` | Optional `peer`, `data_peer`, `reader_pub` for clients on the broker's host; all three |
| `[brokers.NAME.devices.DEVICE]` | `root`, `controller` |
| `[brokers.NAME.devices.DEVICE.workers]` | `backend` (`"aio"` on Linux, else `"pool"`), worker, CPU, job, byte, and handle bounds |
| `[brokers.NAME.devices.DEVICE.check]` | `interval_secs` (604800), `bytes_per_second` (16777216): read what is stored again to [find damage](../doc/STORAGE.md#storage-check); unset: off |
| `[brokers.NAME.topology]` | `omq.io_threads` (2; an injected OMQ context's count), `dispatcher`, `broker_dispatcher`, `shards`, `memory_pools`, `partitions` |
| `[brokers.NAME.topology.omq.ingress]`, `[brokers.NAME.topology.omq.egress]` | Positive `bytes_per_second`, `burst_bytes` (unset: unlimited) |
| `[topics.NAME]` | `partitions` (16), `partitioner_seed` (0), `segment_bytes` (256 MiB), `max_append_bytes` (8 MiB), `producer_idle_secs` (604800) |
| `[topics.NAME.retention]` | `max_age_secs`, `max_bytes` (unset: keep all) |
| `[topics.NAME.deduplication]` | `window_millis` (300000), `max_entries`, `max_bytes` |
| `[topics.NAME.delay]` | `max_secs`, `max_entries` (100000) |
| `[logs]` | `max_logs`, `segment_bytes` (2 MiB), `max_append_bytes` (1 MiB) |
| `[runtime_topics]` | `max_topics`, `max_partitions`, `segment_bytes` (64 MiB), `max_append_bytes` (1 MiB) |
| `[runtime_topics.deduplication]` | `window_millis` (300000), `max_entries`, `max_bytes` (unset: none) |

The rustdoc of each field in `src/schema.rs` and `src/retention.rs` lists the
rest, including `workers` and shard `budget` defaults.

Optional network limits share one allowance across all broker sockets and I/O
threads. Rates count transport bytes after compression, including each PUB
copy; IPC, inproc, and SHM are exempt. Exhaustion backpressures network I/O.

```toml
[brokers.laptop.topology.omq.ingress]
bytes_per_second = 100000000
burst_bytes = 1000000

[brokers.laptop.topology.omq.egress]
bytes_per_second = 100000000
burst_bytes = 1000000
```

Room for topics created while the brokers run:

```toml
[runtime_topics]
max_topics = 64
max_partitions = 1024
segment_bytes = 67108864
max_append_bytes = 1048576
```

## Confirmation

`cluster.mode` fixes confirmation for every topic; a send cannot choose
another policy. `single` needs exactly one broker and confirms local durable.
`three` needs exactly three brokers and confirms by disk quorum. The
[overview](https://github.com/paddor/ozzy/blob/main/doc/OVERVIEW.md#modes)
says what each mode confirms.

## Validation rules

- Every endpoint is unique in the deployment. TCP endpoints need a fixed
  nonzero port and a connectable address.
- `admin` must be `ipc://` or `inproc://`. Without keys, anyone who can connect
  is an admin. An `ipc://@name` endpoint is in the Linux abstract namespace,
  open to every local user; a path uses file permissions. Brokers with a
  `public_key` also allow plain `tcp://`, and admins prove a key there.
- `local` endpoints use `ipc://` beside plain `tcp://` or `ipc://` main
  endpoints (`inproc://` beside `inproc://`). The broker binds them on the
  same sockets. Like `admin`, they are as open as their path or name.
- `kafka` is the plain `tcp://` address the Kafka gateway beside the broker
  listens on. Every broker sets it, or none. A wildcard address such as
  `tcp://0.0.0.0:9092` needs `kafka_advertised`, the address Kafka clients
  connect to. Advertised addresses are unique in the deployment.
- One device gets one shard by default. Several devices need explicit `shards`,
  at least one each. Created topics spread evenly over the devices, then over
  the shards of each.
- `segment_bytes` is at least 1 MiB, a multiple of 4096, and at least twice
  `max_append_bytes`. `max_append_bytes` is at most 8 MiB. Both may change at a
  restart. A broker does not start with one below the segments or appends its
  logs hold, and changes nothing. Small appends keep half their bytes for
  payload. A record in the log above that stays there, but consumers cannot
  read past it until `max_append_bytes` is raised again.
- One topic has at most 1,024 partitions, because a consumer group plans all of
  them together. Such a plan is one append of 122 bytes per partition and 389
  more, so a smaller `max_append_bytes` allows fewer: 533 with 64 KiB.
- One broker can hold about 10,000 partitions over all its topics. An idle one
  takes about 100 KB of memory, and an empty one a whole `segment_bytes` on
  disk. The default of 256 MiB would take 2.5 TB for 10,000, so give topics with
  many partitions a small one.
- `[logs]` is the class of every log an embedder creates at run time. Its
  sizes follow the topic rules, and `max_logs` plus the configured
  partitions fit `max_partitions`. Without the table a broker creates none.
  A log may be created with its own `segment_bytes` under the same rules.
- `[runtime_topics]` is the class of every topic created at run time:
  how many such topics and partitions one broker holds, their append
  bound, and the segment size of a topic that names none. Its sizes
  follow the topic rules. Beside the configured topics, the runtime logs,
  and the brokers' own `__catalog` topic (one topic, one partition), the
  class fits `max_topics` and `max_partitions`. Without the table no
  topic is created at run time. See
  [runtime topics](../doc/RUNTIME.md#runtime-topics).
- `[runtime_topics.deduplication]` follows the topic rules. The Kafka
  gateway gives it to every topic a Kafka client creates; other creators
  name their own. Its `max_entries` caps the records of one APPEND, as a
  topic's does.
- With `[runtime_topics]` or keys, every broker has the `__catalog` topic,
  which takes one topic and one partition of the limits, and its catalog
  owner is one client of each broker: count them in `max_clients`.
- The sizes and room of `[runtime_topics]` may change at a restart of the
  brokers, and the table may be added later. They hold for topics created from
  then on. A broker does not start while every `max_append_bytes` is below the
  one a topic was created with, or every one is above half that topic's
  `segment_bytes`. It does not start either with more partitions of created
  topics than `max_partitions` allows, or with any and without the table. The
  same holds for `max_logs` and `[logs]`.
- `ozzy expand` carries the catalog and the created topics over, with the sizes
  they have.
- Topic names start with a letter or digit. Names with a leading `_`
  belong to the brokers.
- `producer_idle_secs` is positive. A producer session with no open or append
  that long retires; resuming its identity starts fresh sequences.
- Shard and device byte budgets must cover the largest `max_append_bytes`.
- `expanded_from` names a broker of a three-broker deployment: the single
  broker it grew from, which `ozzy expand` converts. Its topics, partition
  counts, `partitioner_seed`, deduplication windows, and `delay.max_secs`
  stay those of the single broker. See
  [expanding a single broker](../doc/REPLICATION.md#expanding-a-single-broker).
- Restart rejects changed mode, `expanded_from`, brokers, topics, partition counts,
  `partitioner_seed`, deduplication window, or `delay.max_secs`. Local
  shards, CPUs, and worker budgets may change.

## Retention

```toml
[topics.orders.retention]
max_age_secs = 86400
max_bytes = 1073741824
```

- Either limit expires the oldest sealed segments; both can be omitted.
- `max_bytes` counts segment capacities per partition per broker, including the
  active segment. It must fit at least one segment and at most 224, seven
  eighths of the partition limit. A retired file kept for the next new
  segment adds one segment on disk.
- Active work and captured reads can delay deletion.
- Age follows the leader's clock, so keep broker clocks in sync. A leader whose
  clock disagrees with the other brokers stops expiring by age until it is fixed;
  see the [clock guard](../doc/REPLICATION.md#clock-guard). `max_bytes` still applies.
- A partition holds at most 256 segments. Near that limit, with or without
  retention, it refuses new records with NACK 10 until segments retire; see
  [full partitions](../doc/STORAGE.md#full-partitions).

## Deduplication

```toml
[topics.orders.deduplication]
window_millis = 300000
max_entries = 200000
max_bytes = 268435456
```

- Off unless the topic sets it. Whether it is on, and its window, are fixed
  at initialization.
- `max_entries` and `max_bytes` bound each partition's identity index. The
  index reserves its budget up front: about 1 KiB per entry, so 1M entries
  need about 1 GiB per partition. `ozzy validate` reports the exact minimum.
- A full index makes producers retry later. It never evicts a live identity.
- Set `max_entries` above the partition's unique records per window. After a
  stall, a backlog drains only as old identities expire, so the spare entries
  set how fast it catches up: with 10% spare, at a tenth of the normal rate.

## Delay

```toml
[topics.orders.delay]
max_secs = 86400
max_entries = 100000
```

- Off unless the topic sets it. Whether it is on, and `max_secs`, are fixed
  at initialization. A topic cannot have both delay and deduplication.
- A producer gives a record an absolute due time. One past acceptance plus
  `max_secs` fails; a past one releases at once.
- The leader's clock decides when a due time is reached, so keep producer and
  broker clocks in sync. A reader can see a record early or late by the
  difference between its clock and the leader's. A leader whose clock disagrees
  with the other brokers holds due records until it is fixed; see the
  [clock guard](../doc/REPLICATION.md#clock-guard).
- `max_entries` (at most 4294967296) bounds held records per partition. A
  full partition makes producers retry later. Held records stay on disk; each
  copy keeps the next 65536 sealed ones and up to 262144 of the active
  segment in memory, and rolls the segment early past that. The limit may
  change on restart; a partition holding more than the new limit takes no
  new schedules until releases drain it.
- `max_secs` may exceed `retention.max_age_secs`. Before retention retires a
  segment that holds records, the leader copies them forward, so each held
  record is rewritten about once per `max_age_secs`. A delay of ten times
  the retention age writes a record about ten times.
- Byte retention copies only from a segment that held records fill at most
  half. A segment fuller than that stays until releases thin it, and a
  partition at its segment limit refuses new records until then.
- Each held record keeps room to release it: its size plus up to about 4.5
  KiB of framing. A partition near its segment limit refuses new records and
  control requests first, so releases always fit.

## Docs

- [Getting started](https://github.com/paddor/ozzy/blob/main/GETTING_STARTED.md):
  provisioning and startup commands.
- [Deployment configuration](https://github.com/paddor/ozzy/blob/main/doc/RUNTIME.md#deployment-configuration):
  endpoint schemes, compression, and `max_clients`.
- [Operator tuning](https://github.com/paddor/ozzy/blob/main/doc/STORAGE.md#operator-tuning):
  storage worker bounds.
- [Retention](https://github.com/paddor/ozzy/blob/main/doc/STORAGE.md#indexes-checkpoints-and-retention):
  when segments are deleted.
