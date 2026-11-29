//! APPEND payload frame encoding: concatenated raw parts or one whole-group
//! LZ4 block or Zstd frame, with validation and bounded decoding.

use super::{CodecError, DataLimits};
use crate::layout::Reader;

/// Encoding of one complete APPEND payload frame.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum PayloadEncoding {
    /// Concatenated original record parts.
    #[default]
    Raw = 0,
    /// One raw LZ4 block over all concatenated record parts.
    Lz4 = 1,
    /// One dictionary-free Zstd frame over all concatenated record parts.
    Zstd = 2,
}

/// Raw APPEND payload size where SDKs and brokers begin adaptive LZ4 packing.
/// Sparse writers are never delayed to reach this threshold.
pub const ADAPTIVE_LZ4_THRESHOLD: usize = 2 * 1024;

/// Minimum raw APPEND payload the native writer tries to pack with Zstd.
pub const ZSTD_THRESHOLD: usize = 384;

impl TryFrom<u8> for PayloadEncoding {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Raw),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Zstd),
            _ => Err(CodecError::Profile),
        }
    }
}

thread_local! {
    static ZSTD_DECODER: std::cell::RefCell<zrip::DecompressContext> =
        std::cell::RefCell::new(zrip::DecompressContext::new());
    static VERIFY_BUFFER: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl PayloadEncoding {
    /// Verify a frame and its exact output size. The caller bounds `expected`
    /// against its negotiated or journal limit before calling.
    pub fn is_valid(self, frame: &[u8], expected: usize) -> bool {
        match self {
            Self::Raw => frame.len() == expected,
            Self::Lz4 => lz4_block_is_valid(frame, expected),
            Self::Zstd => {
                VERIFY_BUFFER.with_borrow_mut(|out| self.decode_into(frame, expected, out).is_ok())
            }
        }
    }

    /// Replace `out` with exactly `expected` bytes, bounded by the caller.
    pub fn decode_into(
        self,
        frame: &[u8],
        expected: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        out.clear();
        match self {
            Self::Raw if frame.len() == expected => out.extend_from_slice(frame),
            Self::Raw => return Err(CodecError::Length),
            Self::Lz4 => {
                out.try_reserve_exact(expected)
                    .map_err(|_| CodecError::Limit)?;
                lz4rip::block::decompress_append(frame, out, expected)
                    .map_err(|_| CodecError::Length)?;
            }
            Self::Zstd => {
                let header = zrip::frame::header::parse_frame_header(frame)
                    .map_err(|_| CodecError::Length)?;
                if header.dict_id.is_some()
                    || header
                        .frame_content_size
                        .is_some_and(|size| size != expected as u64)
                {
                    return Err(CodecError::Length);
                }
                out.try_reserve_exact(expected)
                    .map_err(|_| CodecError::Limit)?;
                let read = ZSTD_DECODER
                    .with_borrow_mut(|decoder| decoder.decompress_frame_into(frame, out, expected))
                    .map_err(|_| CodecError::Length)?;
                if read.consumed != frame.len() {
                    return Err(CodecError::Length);
                }
            }
        }
        if out.len() != expected {
            return Err(CodecError::Length);
        }
        Ok(())
    }
}

/// Check LZ4 block syntax and exact decoded length without materializing bytes.
/// The fast path validates the common block layout. The reference validator
/// handles any valid form the fast path cannot recognize.
pub fn lz4_block_is_valid(input: &[u8], expected: usize) -> bool {
    fast_lz4_block_is_valid(input, expected)
        || lz4rip::block::validate_block(input, expected).is_ok()
}

fn fast_lz4_block_is_valid(input: &[u8], expected: usize) -> bool {
    lz4_sequences(input, expected).is_some()
}

/// Walk an LZ4 block's sequences. `Some` only when every literal run and
/// match fits and the block decodes to exactly `expected` bytes.
fn lz4_sequences(input: &[u8], expected: usize) -> Option<()> {
    let mut rest = input;
    let mut produced = 0_usize;
    loop {
        let (&token, tail) = rest.split_first()?;
        rest = tail;
        let literals = lz4_length(&mut rest, token >> 4)?;
        rest = rest.get(literals..)?;
        produced = produced.checked_add(literals)?;
        if rest.is_empty() {
            return (produced == expected).then_some(());
        }
        let (offset, tail) = rest.split_first_chunk::<2>()?;
        rest = tail;
        let offset = usize::from(u16::from_le_bytes(*offset));
        if offset == 0 || offset > produced {
            return None;
        }
        // Every match copies at least four bytes beyond its nibble.
        let matched = lz4_length(&mut rest, token & 15)?.checked_add(4)?;
        // Lengths only increase, so exact length at the final literal run
        // also bounds every prefix. No decoded allocation is made here.
        produced = produced.checked_add(matched)?;
    }
}

/// One 4-bit LZ4 length, extended by following bytes while they read 255.
fn lz4_length(rest: &mut &[u8], nibble: u8) -> Option<usize> {
    let mut length = usize::from(nibble);
    if nibble == 15 {
        let (&extra, tail) = rest.split_first()?;
        *rest = tail;
        // One extension byte cannot overflow a four-bit initial length.
        length = length.saturating_add(usize::from(extra));
        if extra == 255 {
            return lz4_long_length(rest, length);
        }
    }
    Some(length)
}

#[cold]
fn lz4_long_length(rest: &mut &[u8], mut length: usize) -> Option<usize> {
    loop {
        let (&extra, tail) = rest.split_first()?;
        *rest = tail;
        length = length.checked_add(usize::from(extra))?;
        if extra != 255 {
            return Some(length);
        }
    }
}

pub(crate) fn encode_payload_encoding(
    output: &mut Vec<u8>,
    encoding: PayloadEncoding,
    decoded_bytes: usize,
) -> Result<(), CodecError> {
    output.push(encoding as u8);
    output.extend_from_slice(
        &u32::try_from(decoded_bytes)
            .map_err(|_| CodecError::Limit)?
            .to_be_bytes(),
    );
    Ok(())
}

pub(crate) fn validate_payload_encoding(
    encoding: PayloadEncoding,
    decoded_bytes: usize,
    encoded_bytes: usize,
    limits: DataLimits,
) -> Result<(), CodecError> {
    if decoded_bytes > limits.envelope.max_payload_bytes {
        return Err(CodecError::Limit);
    }
    match encoding {
        PayloadEncoding::Raw if encoded_bytes == decoded_bytes => Ok(()),
        PayloadEncoding::Lz4 | PayloadEncoding::Zstd if encoded_bytes != 0 => Ok(()),
        _ => Err(CodecError::Length),
    }
}

/// Read the payload encoding and decoded byte count, checked against a payload
/// frame of `encoded_bytes`.
pub(crate) fn read_payload_encoding(
    cursor: &mut Reader<'_>,
    encoded_bytes: usize,
    limits: DataLimits,
) -> Result<(PayloadEncoding, usize), CodecError> {
    let encoding = PayloadEncoding::try_from(cursor.u8()?)?;
    let decoded_bytes = cursor.u32()? as usize;
    validate_payload_encoding(encoding, decoded_bytes, encoded_bytes, limits)?;
    Ok((encoding, decoded_bytes))
}

pub(crate) fn decode_payload_encoding<'a>(
    cursor: &mut Reader<'a>,
    encoded: &'a [u8],
    scratch: &'a mut Vec<u8>,
    limits: DataLimits,
) -> Result<(PayloadEncoding, &'a [u8]), CodecError> {
    let (encoding, decoded_bytes) = read_payload_encoding(cursor, encoded.len(), limits)?;
    if encoding == PayloadEncoding::Raw {
        return Ok((encoding, encoded));
    }
    encoding.decode_into(encoded, decoded_bytes, scratch)?;
    Ok((encoding, scratch))
}

/// Retain the raw frame or decompress its payload into a fresh allocation.
pub(crate) fn decode_owned_payload(
    cursor: &mut Reader<'_>,
    frame: &bytes::Bytes,
    limits: DataLimits,
) -> Result<(PayloadEncoding, bytes::Bytes), CodecError> {
    let (encoding, decoded_bytes) = read_payload_encoding(cursor, frame.len(), limits)?;
    if encoding == PayloadEncoding::Raw {
        return Ok((encoding, frame.clone()));
    }
    let mut decoded = Vec::new();
    encoding.decode_into(frame, decoded_bytes, &mut decoded)?;
    Ok((encoding, bytes::Bytes::from(decoded)))
}

#[cfg(test)]
mod owned_payload_tests {
    use super::*;

    #[test]
    fn zstd_checks_contents_consumption_and_decoded_length() {
        let raw = vec![0xa5; 16 * 1024];
        let frame = zrip::compress(&raw, -4).unwrap();
        let mut wrong_checksum = frame.clone();
        *wrong_checksum.last_mut().unwrap() ^= 1;
        let skippable_header = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
        for bad in [
            wrong_checksum,
            frame[..frame.len() - 1].to_vec(),
            [frame.as_slice(), &[0]].concat(),
            [frame.as_slice(), &frame].concat(),
            [skippable_header.as_slice(), &frame].concat(),
        ] {
            assert!(!PayloadEncoding::Zstd.is_valid(&bad, raw.len()));
        }
        assert!(!PayloadEncoding::Zstd.is_valid(&frame, raw.len() - 1));
        assert!(!PayloadEncoding::Zstd.is_valid(&frame, raw.len() + 1));
        assert!(PayloadEncoding::Zstd.is_valid(&frame, raw.len()));
    }

    #[test]
    fn zstd_streaming_frame_may_advertise_a_larger_window_than_its_output() {
        // No content size, a 1 KiB window, and one final RLE block of eight bytes.
        let magic = zrip::frame::ZSTD_MAGIC.to_le_bytes();
        let frame = [magic.as_slice(), &[0, 0, 67, 0, 0, b'x']].concat();
        let mut out = Vec::new();
        PayloadEncoding::Zstd
            .decode_into(&frame, 8, &mut out)
            .unwrap();
        assert_eq!(out, [b'x'; 8]);
        assert!(!PayloadEncoding::Zstd.is_valid(&frame, 7));
    }

    fn decode(
        body: &[u8],
        decoded_bytes: usize,
    ) -> Result<(PayloadEncoding, bytes::Bytes), CodecError> {
        let mut header = Vec::new();
        encode_payload_encoding(&mut header, PayloadEncoding::Lz4, decoded_bytes)?;
        let frame = bytes::Bytes::from(lz4rip::block::compress(body));
        decode_owned_payload(&mut Reader::new(&header), &frame, DataLimits::default())
    }

    #[test]
    fn retained_payloads_stay_intact_and_lengths_must_match() {
        let (encoding, first) = decode(&[1; 4096], 4096).unwrap();
        assert_eq!(encoding, PayloadEncoding::Lz4);
        let (_, second) = decode(&[2; 4096], 4096).unwrap();
        assert_ne!(first.as_ptr(), second.as_ptr());
        assert!(first.iter().all(|&byte| byte == 1));
        assert!(second.iter().all(|&byte| byte == 2));
        assert!(decode(&[4; 4096], 4097).is_err());
    }
}

#[cfg(test)]
mod lz4_validation_tests {
    use super::*;

    fn equivalent(input: &[u8], decoded_bytes: usize) {
        let reference = lz4rip::block::validate_block(input, decoded_bytes).is_ok();
        assert_eq!(fast_lz4_block_is_valid(input, decoded_bytes), reference);
        assert_eq!(lz4_block_is_valid(input, decoded_bytes), reference);
    }

    #[test]
    fn fast_validator_agrees_on_blocks_and_mutations() {
        let mut state = 0x85a3_08d3_2f6e_5c41_u64;
        for decoded_bytes in [0, 1, 15, 16, 256, 4096, 851_968] {
            let mut raw = Vec::with_capacity(decoded_bytes);
            for _ in 0..decoded_bytes {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                raw.push(b'a' + (state % 26) as u8);
            }
            let block = lz4rip::block::compress(&raw);
            equivalent(&block, decoded_bytes);
            equivalent(&block, decoded_bytes.saturating_add(1));
            if decoded_bytes > 0 {
                equivalent(&block, decoded_bytes - 1);
            }
            for _ in 0..100 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let mut changed = block.clone();
                let index = state as usize % changed.len();
                changed[index] ^= ((state >> 32) as u8) | 1;
                equivalent(&changed, decoded_bytes);
                equivalent(&changed, decoded_bytes.saturating_add(1));
            }
        }
    }

    #[test]
    fn fast_validator_agrees_on_arbitrary_input() {
        let mut state = 0x636e_38a2_9d71_4b52_u64;
        let mut bytes = [0_u8; 96];
        for _ in 0..10_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let length = state as usize % (bytes.len() + 1);
            for byte in &mut bytes[..length] {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = state as u8;
            }
            equivalent(&bytes[..length], (state >> 32) as usize % 256);
        }
        equivalent(&[0x10, b'a', 1, 0, 0], usize::MAX);
    }

    #[test]
    fn fast_validator_agrees_on_short_blocks_and_long_matches() {
        for first in 0..=u8::MAX {
            for second in 0..=u8::MAX {
                let input = [first, second];
                for expected in [0, 1, 4, 19, 20, 255, 256, usize::MAX] {
                    equivalent(&input, expected);
                }
            }
        }
        let block = lz4rip::block::compress(&vec![b'x'; 851_968]);
        equivalent(&block, 851_968);
        for cut in (0..block.len()).step_by(17) {
            equivalent(&block[..cut], 851_968);
        }

        let mut literals = vec![0xf0, 255, 255, 255, 244];
        literals.extend_from_slice(&[b'x'; 1024]);
        equivalent(&literals, 1024);
        equivalent(&literals[..literals.len() - 1], 1024);
        equivalent(&literals, 1025);
    }
}
