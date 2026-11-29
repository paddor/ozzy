//! Adaptive whole-APPEND compression. Encoded bytes enter retry ownership once.

use std::sync::Arc;
use std::time::Instant;

use omq_tokio::message::{Payload, PayloadOwner};

use super::WriterError;
use ozzy_proto::append::{ADAPTIVE_LZ4_THRESHOLD, PayloadEncoding, ZSTD_THRESHOLD};
mod feedback;
mod level_walk;
use feedback::Feedback;

const CODEC_METADATA_BYTES: usize = 9;

pub(super) struct Compressor {
    codec: Codec,
    slots: Vec<Arc<Slot>>,
}

enum Codec {
    Lz4(lz4rip::block::Compressor),
    Zstd(Box<zrip::CompressContext>, Option<Box<Feedback>>),
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Packing {
    Lz4,
    Zstd(i32),
    AdaptiveZstd,
}

impl Codec {
    fn encode(
        &mut self,
        body: &[u8],
        output: &mut [u8],
        sample_input: impl FnOnce(i32) -> bool,
    ) -> Option<usize> {
        match self {
            Self::Lz4(encoder) => encoder.compress_into(body, output).ok(),
            Self::Zstd(ctx, None) => ctx.compress_into(body, output).ok(),
            Self::Zstd(ctx, Some(feedback)) => {
                let begin = Instant::now();
                let bytes = ctx.compress_into(body, output).ok()?;
                let interval = begin..Instant::now();
                let stored = body.len().min(bytes.saturating_add(CODEC_METADATA_BYTES));
                let level = ctx.level();
                let next = feedback.record(body.len(), stored, interval, sample_input(level));
                if next != level {
                    ctx.set_level(next).ok()?;
                }
                Some(bytes)
            }
        }
    }
}

struct Slot(Vec<u8>);

impl AsRef<[u8]> for Slot {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl PayloadOwner for Slot {
    fn release(self: Arc<Self>) {
        drop(self);
    }
}

impl Compressor {
    pub(super) fn new(slots: usize, packing: Packing) -> Result<Self, WriterError> {
        let zstd = |level| {
            zrip::CompressContext::new(level)
                .map(Box::new)
                .map_err(|_| WriterError::Compression)
        };
        let codec = match packing {
            Packing::Lz4 => Codec::Lz4(lz4rip::block::Compressor::new()),
            Packing::Zstd(level) => Codec::Zstd(zstd(level)?, None),
            Packing::AdaptiveZstd => {
                let feedback = Box::new(Feedback::new());
                Codec::Zstd(zstd(feedback.level())?, Some(feedback))
            }
        };
        Ok(Self {
            codec,
            slots: (0..slots).map(|_| Arc::new(Slot(Vec::new()))).collect(),
        })
    }

    pub(super) fn encoding(&self) -> PayloadEncoding {
        match self.codec {
            Codec::Lz4(_) => PayloadEncoding::Lz4,
            Codec::Zstd(..) => PayloadEncoding::Zstd,
        }
    }

    pub(super) fn feedback(&mut self) -> Option<&mut Feedback> {
        match &mut self.codec {
            Codec::Zstd(_, feedback) => feedback.as_deref_mut(),
            Codec::Lz4(_) => None,
        }
    }

    /// Return compressed group only when block plus codec metadata is smaller.
    pub(super) fn prepare(
        &mut self,
        body: &[u8],
        sample_input: impl FnOnce(i32) -> bool,
    ) -> Result<Option<Payload>, WriterError> {
        let threshold = match self.codec {
            Codec::Lz4(_) => ADAPTIVE_LZ4_THRESHOLD,
            Codec::Zstd(..) => ZSTD_THRESHOLD,
        };
        if body.len() < threshold {
            return Ok(None);
        }
        let started = crate::profiling::start();
        let maximum = match self.codec {
            Codec::Lz4(_) => lz4rip::get_maximum_output_size(body.len()),
            Codec::Zstd(..) => zrip::compress_bound(body.len()),
        };
        let reusable = self
            .slots
            .iter_mut()
            .enumerate()
            .find_map(|(index, slot)| Some((index, Arc::get_mut(slot)?)));
        let mut fallback = Vec::new();
        let (reusable, output) = match reusable {
            Some((index, slot)) => (Some(index), &mut slot.0),
            None => (None, &mut fallback),
        };
        output.resize(maximum, 0);
        let encoded = self.codec.encode(body, output, sample_input);
        let Some(encoded_bytes) = encoded else {
            crate::profiling::finish(crate::profiling::Stage::SdkCompression, started);
            return Err(WriterError::Compression);
        };
        let packed = encoded_bytes
            .checked_add(CODEC_METADATA_BYTES)
            .is_some_and(|bytes| bytes < body.len());
        crate::profiling::compression(
            crate::profiling::CompressionSite::Sdk,
            packed,
            body.len(),
            encoded_bytes,
        );
        crate::profiling::finish(crate::profiling::Stage::SdkCompression, started);
        if !packed {
            output.clear();
            return Ok(None);
        }
        output.truncate(encoded_bytes);
        match reusable {
            Some(index) => Ok(Some(Payload::from_shared_owner(self.slots[index].clone()))),
            None => Ok(Some(Payload::from_bytes(bytes::Bytes::from(fallback)))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_zstd_updates_the_context_between_independent_frames() {
        use omq_tokio::proto::transform::ADAPT_WINDOW;
        let mut compressor = Compressor::new(1, Packing::AdaptiveZstd).unwrap();
        let start = Instant::now().checked_sub(ADAPT_WINDOW).unwrap();
        compressor
            .feedback()
            .unwrap()
            .record(384, 80, start..start, true);
        let body = vec![42; zrip::adaptive::MIN_WINDOW_BYTES as usize];
        let mut retained = Vec::new();
        for expected in [-1, -2] {
            let frame = compressor
                .prepare(&body, |actual| {
                    assert_eq!(actual, expected);
                    true
                })
                .unwrap()
                .unwrap();
            retained.push(frame);
        }
        for frame in retained {
            let mut decoded = Vec::new();
            PayloadEncoding::Zstd
                .decode_into(frame.as_slice(), body.len(), &mut decoded)
                .unwrap();
            assert_eq!(decoded, body);
        }
    }

    #[test]
    fn mixed_groups_keep_retry_backing_until_all_aliases_retire() {
        let mut compressor = Compressor::new(1, Packing::Lz4).unwrap();
        let bodies: Vec<Vec<u8>> = (0..4)
            .map(|seed| {
                (0..8192)
                    .map(|index| ((index / 128 + seed * 17) % 251) as u8)
                    .collect()
            })
            .collect();
        let held = compressor.prepare(&bodies[0], |_| false).unwrap().unwrap();
        let retry = held.clone();
        let pointer = held.as_slice().as_ptr();
        for body in &bodies[1..] {
            let encoded = compressor.prepare(body, |_| false).unwrap().unwrap();
            assert_ne!(encoded.as_slice().as_ptr(), pointer);
            assert_eq!(
                lz4rip::block::decompress(encoded.as_slice(), body.len()).unwrap(),
                *body
            );
        }
        drop(held);
        assert_eq!(
            lz4rip::block::decompress(retry.as_slice(), bodies[0].len()).unwrap(),
            bodies[0]
        );
        drop(retry);
        let reused = compressor.prepare(&bodies[1], |_| false).unwrap().unwrap();
        assert_eq!(reused.as_slice().as_ptr(), pointer);
    }

    #[test]
    fn threshold_and_incompressible_groups_fall_back_to_raw() {
        for (packing, expected, threshold) in [
            (Packing::Lz4, PayloadEncoding::Lz4, ADAPTIVE_LZ4_THRESHOLD),
            (Packing::Zstd(-3), PayloadEncoding::Zstd, ZSTD_THRESHOLD),
            (Packing::AdaptiveZstd, PayloadEncoding::Zstd, ZSTD_THRESHOLD),
        ] {
            let mut compressor = Compressor::new(2, packing).unwrap();
            assert_eq!(compressor.encoding(), expected);
            let small = vec![7; threshold - 1];
            assert!(compressor.prepare(&small, |_| false).unwrap().is_none());
            for size in [threshold, threshold + 1, 2 * threshold] {
                let encoded = compressor
                    .prepare(&vec![7; size], |_| false)
                    .unwrap()
                    .unwrap();
                assert!(encoded.len() < size);
                let mut decoded = Vec::new();
                expected
                    .decode_into(encoded.as_slice(), size, &mut decoded)
                    .unwrap();
                assert_eq!(decoded, vec![7; size]);
            }
            let mut rng = 0x0917_5348_abcd_ef12_u64;
            let noise: Vec<u8> = (0..threshold * 2)
                .map(|_| {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    rng as u8
                })
                .collect();
            assert!(compressor.prepare(&noise, |_| false).unwrap().is_none());
        }
    }
}
