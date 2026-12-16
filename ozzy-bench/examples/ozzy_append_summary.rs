//! Measure the CPU cost of validating a journal APPEND body into its summary.
//!
//! Each case times `decode_append_summary` and
//! `decode_append_summary_and_view` over one encoded body, seven times, and
//! prints the median nanoseconds per call. No broker, I/O, or allocation
//! counting is involved.
//!
//! For an A/B, build this example on both trees, copy each binary aside,
//! and run them interleaved on one idle core:
//!
//! ```sh
//! cargo build --release -p ozzy-bench --example ozzy_append_summary
//! taskset -c 3 "$CARGO_TARGET_DIR/release/examples/ozzy_append_summary"
//! ```

use std::{hint::black_box, time::Instant};

use ozzy_bench::BenchResult;
use ozzy_journal::operation::{
    Append, AppendBatch, AppendRecord, OperationBody, OperationLimits, decode_append_summary,
    decode_append_summary_and_view, encode_operation_body,
};
use ozzy_proto::{
    MessageId, Offset, OwnerEpoch, PartitionIncarnation, ProducerEpoch, ProducerId,
    ProducerSequence,
};

/// Bytes of each record's one payload part.
const PAYLOAD_BYTES: usize = 128;
/// Timed runs per case and decoder; the median is printed.
const RUNS: usize = 7;
/// A timed run doubles its call count until it lasts this long.
const RUN_MILLIS: u128 = 300;
/// Batches and records per batch of each case. 682 is the most Kafka
/// records one gateway APPEND carries.
const CASES: &[(usize, u128)] = &[(1, 1), (1, 64), (1, 682), (6, 64)];

/// An APPEND body of `batches` batches, each from its own producer, of
/// `records` records with one payload part each.
fn body(batches: usize, records: u128) -> BenchResult<Vec<u8>> {
    let payload = [7_u8; PAYLOAD_BYTES];
    let batch = |number: u8| AppendBatch {
        partition: PartitionIncarnation::from_bytes([1; 16]),
        owner_epoch: OwnerEpoch::new(1),
        producer_id: ProducerId::from_bytes([number + 2; 16]),
        producer_epoch: ProducerEpoch::new(1),
        first_sequence: ProducerSequence::new(0),
        first_offset: Offset::ZERO,
        append_timestamp_millis: 42,
        records: (0..records)
            .map(|index| AppendRecord {
                encoding: ozzy_proto::data::Encoding::Raw,
                message_id: MessageId::from_bytes((index + 1).to_be_bytes()),
                parts: std::iter::once(payload.as_slice()).collect(),
            })
            .collect(),
    };
    let numbers = 0..u8::try_from(batches)?;
    let body = OperationBody::Append(Append {
        batches: numbers.map(batch).collect(),
    });
    Ok(encode_operation_body(&body, OperationLimits::default())?)
}

/// Nanoseconds per call of `run` on `body`, over at least `RUN_MILLIS`.
fn time(body: &[u8], run: impl Fn(&[u8]) -> usize) -> f64 {
    let mut calls = 1_u32;
    loop {
        let start = Instant::now();
        for _ in 0..calls {
            black_box(run(black_box(body)));
        }
        let elapsed = start.elapsed();
        if elapsed.as_millis() >= RUN_MILLIS {
            return elapsed.as_nanos() as f64 / f64::from(calls);
        }
        calls = calls.saturating_mul(2);
    }
}

/// The median of `times`.
fn median(mut times: Vec<f64>) -> f64 {
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

fn main() -> BenchResult<()> {
    let limits = OperationLimits::default();
    println!("batches,records,summary_ns,summary_and_view_ns");
    for &(batches, records) in CASES {
        let body = body(batches, records)?;
        decode_append_summary(&body, limits)?;
        let (mut summary, mut view) = (Vec::new(), Vec::new());
        for _ in 0..RUNS {
            summary.push(time(&body, |body| {
                decode_append_summary(body, limits).map_or(0, |summary| summary.batches().len())
            }));
            view.push(time(&body, |body| {
                let decoded = decode_append_summary_and_view(body, limits);
                decoded.map_or(0, |(summary, _)| summary.batches().len())
            }));
        }
        let (summary, view) = (median(summary), median(view));
        println!("{batches},{records},{summary:.1},{view:.1}");
    }
    Ok(())
}
