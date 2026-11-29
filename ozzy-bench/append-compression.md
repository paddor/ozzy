# APPEND compression POC measurements

## Fixed Zstd levels on si-dev

LZ4 confirmed 898k records/s on a single durable broker. The fastest fixed
Zstd level tested, -7, confirmed 710k/s and wrote 49 fewer journal bytes per
record. Level -3 saved the most journal space at 654k/s. Adaptive Zstd still
needs a broker measurement.

| Writer mode | Runs | Confirmed records/s | ACK p99 (ms) | Journal B/record | Guest writes B/record |
| --- | ---: | ---: | ---: | ---: | ---: |
| LZ4 | 2 | 897,687 | 42.2 | 300.3 | 422.6 |
| Zstd -3 | 2 | 653,748 | 58.7 | 177.3 | 342.8 |
| Zstd -4 | 2 | 659,361 | 59.2 | 181.5 | 345.6 |
| Zstd -5 | 3 | 669,448 | 57.7 | 197.1 | 359.3 |
| Zstd -6 before trim | 3 | 667,266 | 58.2 | 206.8 | 369.1 |
| Zstd -6 after trim | 3 | 670,754 | 58.2 | 206.8 | 368.6 |
| Zstd -7 after trim | 3 | 709,800 | 54.5 | 251.1 | 404.6 |

Values are medians from one release worker built from the source at
`6948eb8` (Rust 1.99.1). That writer used a 2 KiB cutoff for both codecs.
Each run used plain TCP, eight partitions, 1 KiB varying JSON records,
an 832 KiB APPEND target, two broker cores and four client cores.
Each repetition started after a 60-second pause, memory
compaction and the runner's disk-settling check. Throughput counts
confirmations in the eight-second measurement window after two seconds of
warmup. Byte counts cover the whole run, including drain. Guest writes
include filesystem traffic. Every submitted record was read and verified.

The si-dev ledger records these runs under worker SHA-256
`7f22ec7d95d48e99818417306f4d3ed6be8c8746b5daf2041bd1e85f6abb4406`.
To measure the adaptive writer, use the same placement and batching settings.
Run each repetition separately with the pause and compaction above.

```sh
ozzy_compare --impl ozzy --modes durable --sizes 1024 --patterns events \
  --partitions 8 --segment-mib 1024 --broker-cpus 0,1 --client-cpus 2,3,4,5 \
  --aio-depth 8 --writer-inflight-appends 3 --request-records 2048 \
  --writer-batch-target-kib 832 --warmup 2 --duration 8 --repetitions 1 \
  --payload-compression zstd --no-build
```

Inspect `adaptive_zstd_attempts_by_level` in each writer lane to see which
levels actually encoded APPENDs.
