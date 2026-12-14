# Benchmarks

Four charts compare Ozzy with Iggy and Redpanda in each mode: throughput at
saturation and latency at fixed load. A fifth compares Ozzy with Iggy in the
OpenMessaging Benchmark on AWS. To reproduce them, use the
[benchmark commands](ozzy-bench/README.md) and follow its
[measurement rules](ozzy-bench/README.md#measurement-rules).

## Conditions

| Condition | Value |
| --- | --- |
| Topic | 8 partitions, 1 GiB segments, the same SSD for every system |
| Clients | 8 writers in 4 writer processes and 8 verified readers; each process on one client core in turn |
| CPUs | Single broker: 2 broker cores. Three brokers: 1 core each. Clients use separate cores |
| Records | 128 B, 1 KiB, or 8 KiB: an 8-byte clock plus varying JSON event text |
| Saturation | 2 s warmup, 8 s measurement, two repetitions; four for Ozzy at 128 B |
| Fixed load | 2 s warmup, 100/s for 30 s, then 1k/s, 10k/s, 100k/s, and for 128 B 1M/s, 8 s each |
| Fixed-load repetitions | Two for Ozzy, one for Iggy and Redpanda |
| Fixed-load ceiling | 1M/s for 128 B (Ozzy only), 100k/s for 1 KiB, 10k/s for 8 KiB |
| Latency | From the scheduled arrival, including any wait |
| Rates | Records and raw payload bytes |

- Runs are serial on an idle machine. Hardware appears below each chart title.
- Event text shares keys, so it compresses, but bodies differ within each
  APPEND and LZ4 window. LZ4 keeps about 26% of raw bytes.
- Every system receives the same bytes, and readers verify all of them.
- Captions show batching, compression, and outstanding requests. Legends show
  the compared versions.
- Failed loads and latency above the 400 ms axis are labeled.

## Single broker: durable

![Single-broker durable saturation](doc/charts/single/durable.svg)

![Single-broker durable fixed load](doc/charts/single/durable-fixed-load.svg)

## Three brokers: disk quorum

![Three-broker disk-quorum saturation](doc/charts/cluster/disk-quorum.svg)

![Three-broker disk-quorum fixed load](doc/charts/cluster/disk-quorum-fixed-load.svg)

## Single broker on AWS: OpenMessaging Benchmark

![Single broker on AWS: OpenMessaging Benchmark](doc/charts/single/omb.svg)

- [OpenMessaging Benchmark](https://github.com/paddor/openmessaging-benchmark/tree/ozzy)
  with its `driver-ozzy`, running the 25 workloads of the Iggy suite on
  Iggy's reference hardware.
- Iggy runs as one node with topic durability `persisted`. Both systems
  acknowledge a publish only after the broker has it on disk.
- With LZ4, Ozzy sends 0.3-0.4 of its JSON payload on the wire, 0.8 for
  100-byte messages. Iggy sends slightly more than its payload, 1.5x for
  100-byte messages.
- An i4i.4xlarge sustains about 1172 MB/s and bursts above that only while
  AWS burst credits last. On this data, Ozzy carries about 3x the payload
  before the link limits it. Payloads that are already compressed or
  encrypted gain nothing.

## Three brokers on AWS: OpenMessaging Benchmark

![Three brokers on AWS: OpenMessaging Benchmark](doc/charts/cluster/omb.svg)

- The same workloads and hardware with three brokers. Iggy runs as a
  three-node cluster with topic durability `persisted`. Both systems
  acknowledge a publish only after two of three brokers have it on disk.
