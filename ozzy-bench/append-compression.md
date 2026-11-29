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

## LZ4 cutoff for small APPENDs on wu-dev

**768 bytes is a candidate for sparse JSON writes.** Every single-record
sample at that size shrank, saving 272 bytes on average. Across the two
si-dev LZ4 saturation runs, all 21,667 APPENDs already reached the current
2 KiB cutoff. Those runs cannot distinguish the two cutoffs.

| Single-record APPEND (B) | Kept (%) | Mean bytes saved | Estimated serial break-even (MiB/s) |
| ---: | ---: | ---: | ---: |
| 384 | 97.4 | 66.9 | 93 |
| 512 | 99.4 | 124.9 | 110 |
| 640 | 99.9 | 204.1 | 125 |
| 768 | 100 | 272.2 | 143 |
| 1,024 | 100 | 405.0 | 160 |
| 2,048 | 100 | 972.1 | 185 |

The estimate divides mean bytes saved, including the writer's nine-byte
metadata allowance, by the time for one encode plus one verify and one decode
of each retained block. Below that rate, transferring the saved bytes once
costs more time than those codec stages combined. Sequential direct writes
on wu-dev measured 105–126 MiB/s. Pipeline overlap, filesystem alignment and
durability waits require a broker measurement.

The probe uses 1,024 inputs per size and corpus. It checks every retained
block against the original bytes before timing. At 512 bytes, batches of
128-byte JSON records saved 166 bytes on average, compared with 125 for a
single JSON record. All deterministic random inputs fell back to raw.

To repeat the three sweeps from the repository root on the benchmark VM,
build once, then run each sweep on the same idle core. Each CSV row gives the
total bytes saved, count of retained blocks and nanoseconds per codec stage.

```sh
source scripts/ozzy_tools.sh
scripts/ozzy_cargo build --release --locked -p ozzy-bench --example lz4_threshold
for round in 1 2 3; do
  sleep 60
  /usr/local/bin/compact-memory
  taskset -c 3 "$CARGO_TARGET_DIR/release/examples/lz4_threshold" "$round" \
    > "$OZZY_ARTIFACT_ROOT/lz4-threshold-$round.csv"
done
```
