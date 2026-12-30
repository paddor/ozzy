//! Stored batches one after the other in the payload of a delivery, each in
//! the encoding it was stored in. The broker neither unpacks nor packs them.

use super::CodecError;
use crate::append::PayloadEncoding;
use crate::layout::Reader;
use bytes::Bytes;

/// Payload codec of a delivery that carries batches. An APPEND has none.
pub(super) const TAG: u8 = 3;
/// Bytes before every batch: codec, encoded bytes, and decoded bytes.
pub(super) const HEAD_BYTES: usize = 9;

/// How the payload of a delivery holds its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryEncoding {
    /// One payload over all records, as in an APPEND.
    Whole(PayloadEncoding),
    /// Several batches, each in its own encoding.
    Batches,
}

pub(super) fn head(
    encoding: PayloadEncoding,
    encoded: usize,
    decoded: usize,
) -> Result<[u8; HEAD_BYTES], CodecError> {
    let mut head = [encoding as u8; HEAD_BYTES];
    crate::layout::patch(&mut head, 1, crate::data::count(encoded)?.to_be_bytes())?;
    crate::layout::patch(&mut head, 5, crate::data::count(decoded)?.to_be_bytes())?;
    Ok(head)
}

/// Unpack all batches into one allocation of exactly `expected` bytes, which
/// the caller checked against its limit.
pub(super) fn decode(frame: &[u8], expected: usize) -> Result<Bytes, CodecError> {
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(expected)
        .map_err(|_| CodecError::Limit)?;
    let mut cursor = Reader::new(frame);
    while !cursor.rest().is_empty() {
        let encoding = PayloadEncoding::try_from(cursor.u8()?)?;
        let (packed, bytes) = (cursor.u32()? as usize, cursor.u32()? as usize);
        if bytes > expected.saturating_sub(decoded.len()) {
            return Err(CodecError::Length);
        }
        encoding.decode_append(cursor.take(packed)?, bytes, &mut decoded)?;
    }
    if decoded.len() != expected {
        return Err(CodecError::Length);
    }
    Ok(Bytes::from(decoded))
}
