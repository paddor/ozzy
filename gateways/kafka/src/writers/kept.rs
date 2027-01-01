//! A batch's records as they are kept, before a writer takes them.

use super::Target;
use crate::api::error;
use crate::batch::{Batch, Producer, Record};
use crate::record;
use ozzy::{DataLimits, MessageId, RecordInput, SharedTopicWriter};

/// The records of one batch, and what the gateway adds to each.
pub(super) struct Kept<'a> {
    records: Vec<Record<'a>>,
    producer: Option<Producer>,
    /// Whether they wait in the transactions topic, behind a header.
    staged: bool,
    /// Of each record its header, if it is staged, and its trailer.
    added: Vec<u8>,
    /// Where these two end for each record.
    ends: Vec<[usize; 2]>,
}

impl<'a> Kept<'a> {
    /// What a record takes here besides its bytes.
    pub(super) const RECORD: usize = size_of::<Record<'static>>() + size_of::<[usize; 2]>();

    /// The `records` of `batch`, for `to`. The error is the Kafka code: one of
    /// them is over `limits`, or staged without a producer.
    pub(super) fn new(
        records: Vec<Record<'a>>,
        batch: &Batch<'_>,
        to: &Target<'_>,
        limits: DataLimits,
    ) -> Result<Self, i16> {
        let mut added = Vec::new();
        let mut ends = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            let start = added.len();
            if let Target::Staged(staging) = to {
                added.extend_from_slice(&staging.header(batch, index)?);
            }
            let header = added.len();
            record::trailer(record, &mut added);
            ends.push([header, added.len()]);
            let sent = [record.value, record.key].into_iter().flatten();
            let bytes = added.len() - start + sent.map(<[u8]>::len).sum::<usize>();
            if bytes > limits.max_record_bytes {
                return Err(error::MESSAGE_TOO_LARGE);
            }
        }
        let staged = matches!(to, Target::Staged(_));
        if limits.max_parts < if staged { 4 } else { 3 } {
            return Err(error::MESSAGE_TOO_LARGE);
        }
        Ok(Self {
            records,
            producer: batch.producer,
            staged,
            added,
            ends,
        })
    }

    pub(super) const fn len(&self) -> usize {
        self.records.len()
    }

    /// Record `index`, copied into the buffers of `writer`.
    pub(super) fn input(&self, index: usize, writer: &mut SharedTopicWriter) -> RecordInput {
        let start = index
            .checked_sub(1)
            .map_or(0, |before| self.ends[before][1]);
        let [header, trailer] = self.ends[index];
        let trailer = &self.added[header..trailer];
        let [value, key, trailer] = record::parts(&self.records[index], trailer);
        let parts = [&self.added[start..header], value, key, trailer];
        match self.producer {
            // Its sequence, which the header has, tells one that comes again.
            _ if self.staged => writer.copy_parts(MessageId::new(), &parts),
            // A retried batch of an idempotent producer repeats its IDs.
            Some(producer) => writer.copy_parts(record::message_id(producer, index), &parts[1..]),
            None => writer.copy_parts(MessageId::new(), &parts[1..]),
        }
    }
}
