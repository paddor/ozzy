//! The codecs a producer compresses a batch's records with, decoded under
//! a byte limit.

use super::Invalid;
use std::io::Read;

/// How the records of a batch are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Not at all.
    None,
    /// Gzip: one member, or several in a row.
    Gzip,
    /// Snappy: one raw block, or the xerial framing of the Java client.
    Snappy,
    /// The LZ4 frame format.
    Lz4,
    /// Zstandard frames.
    Zstd,
}

/// Starts the xerial framing. Two big-endian `i32` versions follow, then
/// raw blocks, each after its big-endian `i32` length.
const XERIAL_MAGIC: [u8; 8] = [0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0];

/// The two version fields after [`XERIAL_MAGIC`]. They are not checked.
const XERIAL_VERSIONS: usize = 8;

impl Codec {
    /// The codec batch `attributes` name, if Kafka defines it.
    pub(super) const fn of(attributes: i16) -> Result<Self, Invalid> {
        match attributes & 0x07 {
            0 => Ok(Self::None),
            1 => Ok(Self::Gzip),
            2 => Ok(Self::Snappy),
            3 => Ok(Self::Lz4),
            4 => Ok(Self::Zstd),
            _ => Err(Invalid::Codec),
        }
    }

    /// Append `sent` decoded to `decoded`, if that takes at most `limit`
    /// bytes. `decoded` grows by at most about `limit`.
    pub(super) fn decode(
        self,
        sent: &[u8],
        decoded: &mut Vec<u8>,
        limit: usize,
    ) -> Result<(), Invalid> {
        let most = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
        match self {
            Self::None if sent.len() > limit => return Err(Invalid::TooLarge),
            Self::None => decoded.extend_from_slice(sent),
            Self::Gzip => {
                let start = decoded.len();
                let members = flate2::read::MultiGzDecoder::new(sent);
                members
                    .take(most)
                    .read_to_end(decoded)
                    .map_err(|_| Invalid::Corrupt)?;
                if decoded.len() - start > limit {
                    return Err(Invalid::TooLarge);
                }
            }
            Self::Snappy => match sent.strip_prefix(&XERIAL_MAGIC) {
                Some(framed) => xerial(framed, decoded, limit)?,
                None => snappy(sent, decoded, limit)?,
            },
            Self::Lz4 => {
                let options = lz4rip::frame::FrameDecoderOptions {
                    dictionary: None,
                    max_output: Some(limit),
                };
                let frames = lz4rip::frame::FrameDecoder::with_options(sent, options);
                // The decoder sizes its own reads by the frame's block size,
                // so `decoded` grows only as the output does.
                let read = frames.take(most).read_to_end(decoded);
                read.map_err(|failure| match lz4rip::frame::Error::from(failure) {
                    lz4rip::frame::Error::DecompressedSizeLimit { .. } => Invalid::TooLarge,
                    _ => Invalid::Corrupt,
                })?;
            }
            Self::Zstd => {
                let mut context = zrip::DecompressContext::new();
                let read = context.decompress_into_with_limit(sent, decoded, limit);
                read.map_err(|failure| match failure {
                    zrip::DecompressError::OutputTooSmall => Invalid::TooLarge,
                    _ => Invalid::Corrupt,
                })?;
            }
        }
        Ok(())
    }
}

/// Decode the blocks of the xerial framing after its magic.
fn xerial(framed: &[u8], decoded: &mut Vec<u8>, limit: usize) -> Result<(), Invalid> {
    let mut blocks = framed.get(XERIAL_VERSIONS..).ok_or(Invalid::Corrupt)?;
    let start = decoded.len();
    while let Some((length, rest)) = blocks.split_first_chunk::<4>() {
        let length = usize::try_from(i32::from_be_bytes(*length)).map_err(|_| Invalid::Corrupt)?;
        let (block, rest) = rest.split_at_checked(length).ok_or(Invalid::Corrupt)?;
        let left = limit - (decoded.len() - start);
        snappy(block, decoded, left)?;
        blocks = rest;
    }
    if blocks.is_empty() {
        Ok(())
    } else {
        Err(Invalid::Corrupt)
    }
}

/// Decode one raw snappy block. Its header gives its decoded length, which
/// is checked before `decoded` grows.
fn snappy(block: &[u8], decoded: &mut Vec<u8>, limit: usize) -> Result<(), Invalid> {
    let length = snap::raw::decompress_len(block).map_err(|_| Invalid::Corrupt)?;
    if length > limit {
        return Err(Invalid::TooLarge);
    }
    let start = decoded.len();
    decoded.resize(start + length, 0);
    let written = snap::raw::Decoder::new().decompress(block, &mut decoded[start..]);
    match written {
        Ok(written) if written == length => Ok(()),
        _ => Err(Invalid::Corrupt),
    }
}
