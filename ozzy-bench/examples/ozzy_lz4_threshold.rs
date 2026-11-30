//! Measure LZ4 APPEND savings and the CPU cost of packing, verifying and decoding.

use std::{hint::black_box, time::Instant};

use clap::Parser;
use lz4rip::block::Compressor;
use ozzy_bench::{BenchResult, workload::append_json_record};
use ozzy_proto::append::PayloadEncoding;

const BATCHES: usize = 1024;
// The writer charges this many metadata bytes when deciding whether to keep a block.
const CODEC_METADATA_BYTES: usize = 9;
const SIZES: &[usize] = &[
    64, 96, 128, 160, 192, 224, 256, 288, 320, 352, 384, 448, 512, 640, 768, 1024, 1536, 2048, 4096,
];

#[derive(Parser)]
struct Args {
    /// Sweep number. Each sweep rotates the case order over the same inputs.
    #[arg(value_parser = clap::value_parser!(u8).range(1..=3))]
    round: u8,
}

#[derive(Clone, Copy)]
enum Corpus {
    Json,
    GroupedJson,
    Random,
}

impl Corpus {
    fn name(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::GroupedJson => "json128",
            Self::Random => "random",
        }
    }

    fn record_size(self, bytes: usize) -> usize {
        match self {
            Self::GroupedJson => 128,
            Self::Json | Self::Random => bytes,
        }
    }

    fn batch(self, size: usize, index: usize) -> Vec<u8> {
        let record_size = self.record_size(size);
        let records = size / record_size;
        let mut plain = Vec::with_capacity(size);
        for item in 0..records {
            let number = (index * records + item) as u64;
            plain.extend_from_slice(&(1_100_000_000_000 + number * 701).to_be_bytes());
            if matches!(self, Self::Random) {
                let mut state = number;
                for offset in (8..record_size).step_by(8) {
                    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                    let mut value = state;
                    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    value ^= value >> 31;
                    plain.extend_from_slice(&value.to_le_bytes()[..(record_size - offset).min(8)]);
                }
            } else {
                append_json_record(&mut plain, record_size - 8, number);
            }
        }
        assert_eq!(plain.len(), size);
        plain
    }
}

fn stored_size(ctx: &mut Compressor, plain: &[u8], out: &mut Vec<u8>) -> BenchResult<usize> {
    out.resize(lz4rip::get_maximum_output_size(plain.len()), 0);
    let bytes = ctx.compress_into(plain, out)?;
    if bytes + CODEC_METADATA_BYTES < plain.len() {
        out.truncate(bytes);
        Ok(bytes + CODEC_METADATA_BYTES)
    } else {
        out.clear();
        Ok(plain.len())
    }
}

fn ns_per_call(calls: usize, mut action: impl FnMut(usize) -> BenchResult<()>) -> BenchResult<f64> {
    for i in 0..1024 {
        action(i)?;
    }
    let start = Instant::now();
    for i in 0..calls {
        action(i)?;
    }
    Ok(start.elapsed().as_secs_f64() * 1e9 / calls as f64)
}

fn measure(round: u8, corpus: Corpus, size: usize) -> BenchResult<()> {
    let plain: Vec<_> = (0..BATCHES).map(|i| corpus.batch(size, i)).collect();
    let mut ctx = Compressor::new();
    let mut out = Vec::with_capacity(lz4rip::get_maximum_output_size(size));
    let mut frames = Vec::new();
    let mut saved = 0;
    let mut decoded = Vec::with_capacity(size);
    for batch in &plain {
        let stored = stored_size(&mut ctx, batch, &mut out)?;
        saved += size - stored;
        if stored < size {
            assert!(PayloadEncoding::Lz4.is_valid(&out, size));
            PayloadEncoding::Lz4.decode_into(&out, size, &mut decoded)?;
            assert_eq!(batch, &decoded);
            frames.push(out.clone());
        }
    }

    let calls = (8 * 1024 * 1024 / size).max(8192);
    let encode_ns = ns_per_call(calls, |i| {
        let batch = black_box(&plain[i % plain.len()]);
        black_box(stored_size(&mut ctx, batch, black_box(&mut out))?);
        black_box(out.as_slice());
        Ok(())
    })?;
    let mut verify_ns = 0.0;
    let mut decode_ns = 0.0;
    if !frames.is_empty() {
        verify_ns = ns_per_call(calls, |i| {
            assert!(PayloadEncoding::Lz4.is_valid(black_box(&frames[i % frames.len()]), size));
            Ok(())
        })?;
        decode_ns = ns_per_call(calls, |i| {
            PayloadEncoding::Lz4.decode_into(
                black_box(&frames[i % frames.len()]),
                size,
                &mut decoded,
            )?;
            black_box(decoded.as_slice());
            Ok(())
        })?;
    }
    println!(
        "{round},{},{},{size},{BATCHES},{},{saved},{encode_ns:.2},{verify_ns:.2},{decode_ns:.2}",
        corpus.name(),
        size / corpus.record_size(size),
        frames.len()
    );
    Ok(())
}

fn main() -> BenchResult<()> {
    let round = Args::parse().round;
    let mut cases = Vec::new();
    for &size in SIZES {
        cases.extend([(Corpus::Json, size), (Corpus::Random, size)]);
        if size >= 256 && size.is_multiple_of(128) {
            cases.push((Corpus::GroupedJson, size));
        }
    }
    let shift = usize::from(round - 1) * cases.len() / 3;
    cases.rotate_left(shift);
    if round == 2 {
        cases.reverse();
    }
    println!(
        "round,shape,records_per_batch,raw_bytes,batches,packed,saved_bytes_total,encode_ns_per_attempt,verify_ns_per_kept,decode_ns_per_kept"
    );
    for (corpus, size) in cases {
        measure(round, corpus, size)?;
    }
    Ok(())
}
