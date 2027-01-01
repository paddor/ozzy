//! The records of one delivery, which keep the reservation of its input.

use crate::memory::hold;
use bytes::Bytes;
use ozzy_proto::{
    append::PayloadEncoding,
    data::{OwnedRecordIter, OwnedRecords},
    reader::DeliveryEncoding,
};

/// The records of a delivery with the header frame `header`. Every frame of it
/// carries the same input reservation: raw payloads alias the payload frame,
/// and decompressed ones get a hold on `header`.
pub(super) fn held(
    records: OwnedRecords,
    encoding: DeliveryEncoding,
    header: &Bytes,
) -> OwnedRecords {
    if encoding == DeliveryEncoding::Whole(PayloadEncoding::Raw) {
        records
    } else {
        records.with_payload_owner(|bytes| hold(bytes, header.clone()))
    }
}

/// The records after the first `skip`.
pub(super) fn after(records: &OwnedRecords, skip: u64) -> OwnedRecordIter {
    let skip = usize::try_from(skip).unwrap_or(usize::MAX);
    records.skip(skip).into_records()
}

#[cfg(test)]
mod tests;
