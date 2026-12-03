//! Adaptive whole-APPEND compression. Encoded bytes enter retry ownership once.

use std::sync::Arc;

use omq_tokio::message::{Payload, PayloadOwner};

use super::WriterError;
use ozzy_proto::append::{ADAPTIVE_LZ4_THRESHOLD, PayloadEncoding, ZSTD_THRESHOLD};

const CODEC_METADATA_BYTES: usize = 9;

pub(super) struct Compressor {
    codec: Codec,
    slots: Vec<Arc<Slot>>,
}

enum Codec {
    Lz4(lz4rip::block::Compressor),
    Zstd(Box<zrip::CompressContext>),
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
    pub(super) fn new(slots: usize, level: Option<i32>) -> Result<Self, WriterError> {
        let codec = match level {
            Some(level) => Codec::Zstd(Box::new(
                zrip::CompressContext::new(level).map_err(|_| WriterError::Compression)?,
            )),
            None => Codec::Lz4(lz4rip::block::Compressor::with_profile(
                lz4rip::block::Profile::Standard,
            )),
        };
        Ok(Self {
            codec,
            slots: (0..slots).map(|_| Arc::new(Slot(Vec::new()))).collect(),
        })
    }

    pub(super) fn encoding(&self) -> PayloadEncoding {
        match self.codec {
            Codec::Lz4(_) => PayloadEncoding::Lz4,
            Codec::Zstd(_) => PayloadEncoding::Zstd,
        }
    }

    /// Return compressed group only when block plus codec metadata is smaller.
    pub(super) fn prepare(&mut self, body: &[u8]) -> Result<Option<Payload>, WriterError> {
        let threshold = match self.codec {
            Codec::Lz4(_) => ADAPTIVE_LZ4_THRESHOLD,
            Codec::Zstd(_) => ZSTD_THRESHOLD,
        };
        if body.len() < threshold {
            return Ok(None);
        }
        let started = crate::profiling::start();
        let maximum = match self.codec {
            Codec::Lz4(_) => lz4rip::get_maximum_output_size(body.len()),
            Codec::Zstd(_) => zrip::compress_bound(body.len()),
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
        let encoded = match &mut self.codec {
            Codec::Lz4(encoder) => encoder.compress_into(body, output).ok(),
            Codec::Zstd(encoder) => encoder.compress_into(body, output).ok(),
        };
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
    fn mixed_groups_keep_retry_backing_until_all_aliases_retire() {
        let mut compressor = Compressor::new(1, None).unwrap();
        let bodies: Vec<Vec<u8>> = (0..4)
            .map(|seed| {
                (0..8192)
                    .map(|index| ((index / 128 + seed * 17) % 251) as u8)
                    .collect()
            })
            .collect();
        let held = compressor.prepare(&bodies[0]).unwrap().unwrap();
        let retry = held.clone();
        let pointer = held.as_slice().as_ptr();
        for body in &bodies[1..] {
            let encoded = compressor.prepare(body).unwrap().unwrap();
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
        let reused = compressor.prepare(&bodies[1]).unwrap().unwrap();
        assert_eq!(reused.as_slice().as_ptr(), pointer);
    }

    #[test]
    fn threshold_and_incompressible_groups_fall_back_to_raw() {
        for (level, expected, threshold) in [
            (None, PayloadEncoding::Lz4, ADAPTIVE_LZ4_THRESHOLD),
            (Some(-3), PayloadEncoding::Zstd, ZSTD_THRESHOLD),
            (Some(-4), PayloadEncoding::Zstd, ZSTD_THRESHOLD),
        ] {
            let mut compressor = Compressor::new(2, level).unwrap();
            assert_eq!(compressor.encoding(), expected);
            let small = vec![7; threshold - 1];
            assert!(compressor.prepare(&small).unwrap().is_none());
            for size in [threshold, threshold + 1, 2 * threshold] {
                let encoded = compressor.prepare(&vec![7; size]).unwrap().unwrap();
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
            assert!(compressor.prepare(&noise).unwrap().is_none());
        }
    }
}
