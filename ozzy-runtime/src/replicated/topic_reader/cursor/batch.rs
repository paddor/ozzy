//! Encoded and decoded record aliases retain the same bounded input reservation.

use super::Decoder;
use crate::memory::hold;
use bytes::Bytes;
use ozzy_proto::{
    append::PayloadEncoding,
    data::{DataLimits, Encoding, OwnedRecord, OwnedRecordIter, OwnedRecords},
    reader::DeliveryEncoding,
};

pub(super) struct FrameRecords {
    records: OwnedRecords,
    owner: Bytes,
}

pub(super) struct Batch {
    records: OwnedRecordIter,
    owner: Bytes,
}

impl FrameRecords {
    /// Records decoded from a delivery, kept alive with its header frame.
    /// Every received frame carries the same input reservation: raw payloads
    /// alias the payload frame, and a decompressed delivery shares one owner.
    pub(super) fn new(records: OwnedRecords, encoding: DeliveryEncoding, owner: Bytes) -> Self {
        let records = if encoding == DeliveryEncoding::Whole(PayloadEncoding::Raw) {
            records
        } else {
            records.with_payload_owner(|bytes| hold(bytes, owner.clone()))
        };
        Self { records, owner }
    }

    pub(super) fn into_batch(self, skip: u64) -> Batch {
        let mut records = self.records.into_records();
        for _ in 0..skip {
            if records.next().is_none() {
                break;
            }
        }
        Batch {
            records,
            owner: self.owner,
        }
    }
}

impl Batch {
    #[inline]
    pub(super) fn next(
        &mut self,
        decoder: &mut Decoder,
        limits: DataLimits,
    ) -> Result<Option<OwnedRecord>, crate::replicated::TopicReaderError> {
        let Some(record) = self.records.next() else {
            return Ok(None);
        };
        // Only a compressed record decodes into new storage. A raw record
        // skips the decoder so it is not moved through another call.
        if record.encoding == Encoding::Raw {
            return Ok(Some(record));
        }
        let mut record = decoder.decode(record, limits)?;
        for bytes in &mut record.payload {
            // The header frame holds the reservation of the whole message.
            *bytes = hold(std::mem::take(bytes), self.owner.clone());
        }
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests;
