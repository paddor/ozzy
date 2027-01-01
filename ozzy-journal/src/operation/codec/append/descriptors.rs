//! Descriptor tables of APPEND batches: tiny-record and general validation.

use super::{OperationCodecError, OperationLimits, ReadFields, Reader, enforce_limit};
use ozzy_proto::data::SingleRawParts;

/// A tiny-record descriptor table: 16-byte IDs, then one length byte per record.
#[derive(Debug, Clone, Copy)]
pub(in crate::operation) struct TinyTable<'a> {
    ids: &'a [u8],
    lengths: &'a [u8],
}

impl<'a> TinyTable<'a> {
    /// Both columns, checked to hold exactly `count` records.
    pub(in crate::operation) fn new(
        ids: &'a [u8],
        lengths: &'a [u8],
        count: usize,
    ) -> Result<Self, OperationCodecError> {
        if ids.len()
            != count
                .checked_mul(16)
                .ok_or(OperationCodecError::LengthOverflow)?
            || lengths.len() != count
        {
            return Err(OperationCodecError::LengthOverflow);
        }
        Ok(Self { ids, lengths })
    }
}

/// Returns the payload bytes, and whether all message IDs are nonzero.
pub(in crate::operation) fn validate_tiny_descriptors(
    table: TinyTable<'_>,
    totals: &mut AppendTotals,
) -> Result<(usize, bool), OperationCodecError> {
    let TinyTable { ids, lengths } = table;
    totals.add_parts(lengths.len())?;
    let mut bytes = 0_usize;
    for &len in lengths {
        bytes = bytes
            .checked_add(len as usize)
            .ok_or(OperationCodecError::LengthOverflow)?;
    }
    totals.add_payload(bytes)?;
    Ok((
        bytes,
        ids.as_chunks::<16>().0.iter().all(|id| id != &[0; 16]),
    ))
}

/// Identity, payload encoding, and part count opening a general descriptor.
pub(in crate::operation) struct DescriptorHead {
    pub(in crate::operation) id: [u8; 16],
    pub(in crate::operation) encoding: ozzy_proto::data::Encoding,
    pub(in crate::operation) parts: usize,
}

pub(in crate::operation) fn read_descriptor_head(
    decoder: &mut Reader<'_>,
) -> Result<DescriptorHead, OperationCodecError> {
    let id = decoder.id()?;
    let tagged = decoder.u32()?;
    let encoding = match tagged >> 24 {
        0 => ozzy_proto::data::Encoding::Raw,
        1 => ozzy_proto::data::Encoding::Lz4 {
            decoded_bytes: decoder.u32()?,
        },
        _ => return Err(OperationCodecError::InvalidRecordEncoding),
    };
    Ok(DescriptorHead {
        id,
        encoding,
        parts: (tagged & 0x00ff_ffff) as usize,
    })
}

/// Check `record_count` general descriptors and move past them. Returns the
/// payload bytes, whether all message IDs are nonzero, whether all records are
/// raw, and the part length if each record is one raw part of the same length.
/// Single raw parts take a faster way with the same result as the walk.
pub(in crate::operation) fn validate_append_descriptors(
    decoder: &mut Reader<'_>,
    record_count: usize,
    totals: &mut AppendTotals,
) -> Result<(usize, bool, bool, Option<usize>), OperationCodecError> {
    if let Some(single) = SingleRawParts::scan(decoder.rest(), record_count) {
        totals.add_parts(record_count)?;
        totals.add_payload(single.bytes)?;
        decoder.take(record_count * SingleRawParts::ENTRY_BYTES)?;
        let uniform = single.uniform.map(|bytes| bytes as usize);
        return Ok((single.bytes, single.nonzero_message_ids, true, uniform));
    }
    walk_append_descriptors(decoder, record_count, totals)
}

/// Check every descriptor by itself, whatever parts and encoding it has.
fn walk_append_descriptors(
    decoder: &mut Reader<'_>,
    record_count: usize,
    totals: &mut AppendTotals,
) -> Result<(usize, bool, bool, Option<usize>), OperationCodecError> {
    let mut batch_payload_bytes = 0_usize;
    let mut nonzero_message_ids = true;
    let mut all_raw = true;
    let mut uniform_part_bytes = None;
    let limits = totals.limits();
    for index in 0..record_count {
        let payload_start = batch_payload_bytes;
        let DescriptorHead {
            id,
            encoding,
            parts: part_count,
        } = read_descriptor_head(decoder)?;
        nonzero_message_ids &= id != [0; 16];
        all_raw &= encoding == ozzy_proto::data::Encoding::Raw;
        if part_count == 0 {
            return Err(OperationCodecError::EmptyRecordParts);
        }
        if !encoding.validate(part_count, limits.max_parts, limits.max_payload_bytes) {
            return Err(OperationCodecError::InvalidRecordEncoding);
        }
        totals.add_parts(part_count)?;
        for _ in 0..part_count {
            let length = decoder.u32()? as usize;
            totals.add_payload(length)?;
            batch_payload_bytes = batch_payload_bytes
                .checked_add(length)
                .ok_or(OperationCodecError::LengthOverflow)?;
        }
        let single = (part_count == 1 && encoding == ozzy_proto::data::Encoding::Raw)
            .then_some(batch_payload_bytes - payload_start);
        if index == 0 {
            uniform_part_bytes = single;
        } else if uniform_part_bytes != single {
            uniform_part_bytes = None;
        }
    }
    Ok((
        batch_payload_bytes,
        nonzero_message_ids,
        all_raw,
        uniform_part_bytes,
    ))
}

/// Running totals of one APPEND, checked against the limits of its operation.
#[derive(Debug)]
pub(in crate::operation) struct AppendTotals {
    limits: OperationLimits,
    records: usize,
    parts: usize,
    pub(in crate::operation) payload_bytes: usize,
}

impl AppendTotals {
    pub(in crate::operation) const fn new(limits: OperationLimits) -> Self {
        Self {
            limits,
            records: 0,
            parts: 0,
            payload_bytes: 0,
        }
    }

    pub(in crate::operation) const fn limits(&self) -> OperationLimits {
        self.limits
    }

    pub(in crate::operation) fn add_records(
        &mut self,
        count: usize,
    ) -> Result<(), OperationCodecError> {
        self.records = self
            .records
            .checked_add(count)
            .ok_or(OperationCodecError::LengthOverflow)?;
        enforce_limit("append record count", self.records, self.limits.max_records)
    }

    pub(in crate::operation) fn add_parts(
        &mut self,
        count: usize,
    ) -> Result<(), OperationCodecError> {
        self.parts = self
            .parts
            .checked_add(count)
            .ok_or(OperationCodecError::LengthOverflow)?;
        enforce_limit("append part count", self.parts, self.limits.max_parts)
    }

    pub(in crate::operation) fn add_payload(
        &mut self,
        bytes: usize,
    ) -> Result<(), OperationCodecError> {
        self.payload_bytes = self
            .payload_bytes
            .checked_add(bytes)
            .ok_or(OperationCodecError::LengthOverflow)?;
        enforce_limit(
            "append payload bytes",
            self.payload_bytes,
            self.limits.max_payload_bytes,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operation::AppendRecordDescriptors;

    fn entry(id: u8, tag: u32, words: &[u32]) -> Vec<u8> {
        let mut entry = vec![id; 16];
        entry.extend(tag.to_be_bytes());
        entry.extend(words.iter().flat_map(|word| word.to_be_bytes()));
        entry
    }

    fn tables() -> [Vec<Vec<u8>>; 7] {
        let single = |id, length| entry(id, 1, &[length]);
        [
            vec![single(5, 100), single(2, 100), single(7, 100)],
            vec![single(1, 0), single(0, 300)],
            vec![single(1, 90), entry(9, 2, &[5, 6]), single(3, 5)],
            vec![single(1, 90), entry(2, 1 << 24 | 1, &[9, 5])],
            vec![entry(2, 0, &[])],
            vec![single(1, 700), single(2, 700)],
            vec![single(4, 1); 6],
        ]
    }

    #[test]
    fn single_parts_are_taken_as_the_walk_takes_them() {
        let limits = OperationLimits {
            max_parts: 5,
            max_payload_bytes: 1000,
            ..OperationLimits::default()
        };
        for entries in tables() {
            let (count, table) = (entries.len(), entries.concat());
            for cut in [0, 1, 24] {
                let table = &table[..table.len().saturating_sub(cut)];
                let (mut fast, mut slow) = (Reader::new(table), Reader::new(table));
                let mut totals = [AppendTotals::new(limits), AppendTotals::new(limits)];
                let taken = validate_append_descriptors(&mut fast, count, &mut totals[0]);
                let walked = walk_append_descriptors(&mut slow, count, &mut totals[1]);
                assert_eq!(taken.is_ok(), walked.is_ok(), "{table:?}");
                if taken.is_ok() {
                    assert_eq!(taken, walked);
                    assert_eq!(fast.rest(), slow.rest());
                    assert_eq!(totals[0].parts, totals[1].parts);
                    assert_eq!(totals[0].payload_bytes, totals[1].payload_bytes);
                }
            }
        }
    }

    #[test]
    fn id_bounds_are_those_of_the_remaining_records() {
        let same = |mut records: AppendRecordDescriptors<'_>| {
            loop {
                let ids: Vec<_> = records.clone().map(|record| record.message_id).collect();
                let bounds = ids.iter().min().copied().zip(ids.iter().max().copied());
                assert_eq!(records.message_id_bounds(), bounds);
                if records.next().is_none() {
                    break;
                }
            }
        };
        for entries in &tables()[..4] {
            same(AppendRecordDescriptors::new(
                &entries.concat(),
                None,
                entries.len(),
            ));
        }
        let ids = [[5; 16], [1; 16], [9; 16]].concat();
        same(AppendRecordDescriptors::new(&ids, Some(&[1, 2, 3]), 3));
    }
}
