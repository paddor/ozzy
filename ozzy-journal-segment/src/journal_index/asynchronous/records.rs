//! Record reads by offset.

use super::super::{
    IndexedOffsetLocation, IndexedRecord, JournalIndexError as Error, LogPosition, Offset,
    PartitionIncarnation, ReadLimits,
};
use super::Snapshot;

impl Snapshot {
    async fn offset_location(
        &self,
        partition: PartitionIncarnation,
        offset: Offset,
    ) -> Result<Option<IndexedOffsetLocation>, Error> {
        if let Some(active) = &self.active
            && let Some(entry) = active.find_offset(partition, offset)
            && entry.location.operation.op_number <= self.through.op_number
        {
            return Ok(Some(IndexedOffsetLocation {
                source: active.source(),
                entry,
            }));
        }
        Ok(self
            .sealed
            .find_offset(partition, offset, self.through.op_number)
            .await?)
    }

    /// Read selected offsets in caller order, retaining each exact operation
    /// position. Count and byte limits bound the returned prefix. Noncontiguous
    /// offsets in one operation share its authoritative read and decoding.
    pub async fn read_offsets_with_positions(
        &self,
        partition: PartitionIncarnation,
        offsets: &[Offset],
        limits: ReadLimits,
    ) -> Result<Vec<(IndexedRecord, LogPosition)>, Error> {
        if limits.max_records == 0 || limits.max_bytes == 0 {
            return Err(Error::InvalidReadLimits);
        }
        let mut locations = Vec::with_capacity(offsets.len().min(limits.max_records));
        for &offset in offsets.iter().take(limits.max_records) {
            locations.push(
                self.offset_location(partition, offset)
                    .await?
                    .ok_or(Error::MissingOffset(offset))?,
            );
        }
        self.read_locations(&locations, limits).await
    }

    /// Read the records at `locations` in order. Neighbors in one operation
    /// need one read. Stops before the byte limit; a first record over it is an
    /// error.
    async fn read_locations(
        &self,
        locations: &[IndexedOffsetLocation],
        limits: ReadLimits,
    ) -> Result<Vec<(IndexedRecord, LogPosition)>, Error> {
        let mut records = Vec::with_capacity(locations.len());
        let mut payload_bytes = 0usize;
        let mut first = 0;
        while first < locations.len() {
            let location = locations[first];
            let mut end = first + 1;
            while end < locations.len()
                && locations[end].source == location.source
                && locations[end].entry.location.operation == location.entry.location.operation
            {
                end += 1;
            }
            let operation = location.entry.location.operation;
            let position = LogPosition {
                op_number: operation.op_number,
                digest: operation.operation_digest,
            };
            let entries = locations[first..end]
                .iter()
                .map(|location| location.entry)
                .collect::<Vec<_>>();
            let decoded = self.reader(location.source)?.records(&entries).await?;
            for record in decoded {
                let bytes = record.payload_bytes();
                if records.is_empty() && bytes > limits.max_bytes {
                    return Err(Error::RecordExceedsReadLimit {
                        actual: bytes,
                        limit: limits.max_bytes,
                    });
                }
                if bytes > limits.max_bytes - payload_bytes {
                    return Ok(records);
                }
                records.push((record, position));
                payload_bytes += bytes;
            }
            first = end;
        }
        Ok(records)
    }
}
