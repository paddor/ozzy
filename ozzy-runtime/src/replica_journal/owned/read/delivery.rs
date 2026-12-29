//! Reuse native reader delivery for the new journal placement. Resident SDK
//! batches retain their encoded backing; cold reads load whole operations and
//! share them the same way.

use super::{
    JournalError, OwnedJournal, PartitionReadCursor, PartitionReadError, PartitionReadLimits,
    PreparedRead, Rc, Source, read_fault,
};
use crate::replica_journal::read::delivery::{ReadDelivery, ResidentPartition, ResidentSource};

/// Read selection awaiting the same owner checks as copied historical reads.
#[derive(Debug)]
pub struct CompletedDelivery {
    key: Rc<()>,
    cursor: PartitionReadCursor,
    limits: PartitionReadLimits,
    result: Result<ReadDelivery, JournalError>,
}

/// Owner-checked records retaining the subscriber's output admission. Encoding
/// shares whole resident SDK batches when message capacity permits, including LZ4 bytes.
#[derive(Debug)]
pub struct PartitionDelivery {
    read: ReadDelivery,
    limits: PartitionReadLimits,
}

impl PartitionDelivery {
    pub(in crate::replica_journal) fn into_native(self) -> ReadDelivery {
        self.read
    }

    /// Encode through the existing reader contract. `maximum` is the reader's
    /// whole message bound; a fitting compressed batch waits for enough room
    /// instead of being decompressed merely because remaining message capacity is smaller.
    /// The encoder's remaining capacity must fit the captured read limits.
    pub fn encode(
        self,
        output: &mut ozzy_proto::reader::RecordsEncoder<'_>,
        maximum: ozzy_proto::data::DataLimits,
    ) -> Result<PartitionReadCursor, JournalError> {
        let remaining = output.remaining();
        if remaining.max_records > self.limits.max_records
            || remaining.max_parts > self.limits.max_parts
            || remaining.envelope.max_payload_bytes > self.limits.max_payload_bytes
        {
            return Err(PartitionReadError::Limits.into());
        }
        self.read.encode(output, maximum)
    }
}

/// The records of a selection held in memory, without file work or payload
/// copying. Returns the read that must load them otherwise.
#[expect(
    clippy::result_large_err,
    reason = "return the read without an allocation per cold read"
)]
fn in_memory(
    source: Source,
) -> Result<Option<ResidentSource>, ozzy_journal_segment::PartitionRead> {
    match source {
        Source::Empty => Ok(None),
        Source::Memory(records) => Ok(Some(ResidentSource::Pending(records))),
        Source::Stored(records) => records
            .into_resident()
            .map(|records| Some(ResidentSource::Stored(records))),
    }
}

impl PreparedRead {
    fn delivered(self, records: Result<Option<ResidentSource>, JournalError>) -> CompletedDelivery {
        let cursor = self.cursor;
        CompletedDelivery {
            key: self.key,
            cursor,
            limits: self.limits,
            result: records.map(|records| {
                ReadDelivery::Resident(ResidentPartition {
                    cursor,
                    _lease: self.buffer,
                    records,
                })
            }),
        }
    }

    /// Resolve a selection held in memory. Returns this read when its records
    /// must be loaded.
    #[expect(
        clippy::result_large_err,
        reason = "return the read without an allocation per cold read"
    )]
    pub fn read_resident(mut self) -> Result<CompletedDelivery, Self> {
        match in_memory(std::mem::replace(&mut self.source, Source::Empty)) {
            Ok(records) => Ok(self.delivered(Ok(records))),
            Err(records) => {
                self.source = Source::Stored(records);
                Err(self)
            }
        }
    }

    /// Resolve resident captures, or load cold ones through the shared
    /// backend and deliver them the same way, compressed batches unchanged.
    /// Neither path advances a reader until the owner checks the result and
    /// transport encoding succeeds.
    pub async fn read_delivery(mut self) -> CompletedDelivery {
        let records = match in_memory(std::mem::replace(&mut self.source, Source::Empty)) {
            Ok(records) => Ok(records),
            Err(records) => {
                crate::profiling::event(crate::profiling::Event::HistoricalReadDelivery);
                records
                    .load()
                    .await
                    .map(|records| Some(ResidentSource::Stored(records)))
                    .map_err(JournalError::from)
            }
        };
        self.delivered(records)
    }
}

impl OwnedJournal {
    /// Recheck scope, generation, retained range and owner before giving native
    /// output encoding access to a detached result. Stale results grant nothing.
    pub fn complete_delivery(
        &mut self,
        done: CompletedDelivery,
    ) -> Result<PartitionDelivery, JournalError> {
        self.healthy()?;
        if !Rc::ptr_eq(&self.read_key, &done.key) {
            return Err(PartitionReadError::Fenced.into());
        }
        self.check_reader(done.cursor)?;
        self.faulted |= done.result.as_ref().err().is_some_and(read_fault);
        done.result.map(|read| PartitionDelivery {
            read,
            limits: done.limits,
        })
    }
}
