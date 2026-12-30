//! Contiguous selected records keep their encoded descriptors and payload span.

use super::{Bytes, CachedBatch, DecodedCell, Range, RecordView};
use ozzy_proto::Offset;
use ozzy_proto::reader::PreparedBlock;

/// A bounded range within one immutable canonical batch. No new payload owners.
#[derive(Debug)]
pub struct RecordSpan<'a> {
    pub(super) body: &'a Bytes,
    pub(super) shared_backing_bytes: Option<usize>,
    pub(super) batch: &'a CachedBatch,
    pub(super) decoded: &'a DecodedCell,
    pub(super) range: Range<usize>,
}

impl<'a> RecordSpan<'a> {
    /// Whole producer payload and its canonical codec.
    pub fn prepared_payload(
        &self,
        maximum: usize,
    ) -> Option<(ozzy_proto::append::PayloadEncoding, PreparedBlock<'a>)> {
        if self.shared_backing_bytes? > maximum {
            return None;
        }
        self.whole_block()
    }

    /// The same for a message that copies the payload.
    pub fn whole_block(&self) -> Option<(ozzy_proto::append::PayloadEncoding, PreparedBlock<'a>)> {
        if self.range.start != 0 || self.range.end != self.batch.records.len() {
            return None;
        }
        let prepared = self.batch.prepared.as_ref()?;
        Some((
            prepared.encoding,
            PreparedBlock {
                descriptors: &self.body[prepared.descriptors.clone()],
                decoded_bytes: prepared.decoded_bytes,
                body: self.body,
                encoded: prepared.encoded_payload.clone(),
            },
        ))
    }

    /// Whether this batch stores one compressed producer block.
    pub fn is_prepared(&self) -> bool {
        self.batch.prepared.is_some()
    }

    /// Whether the span starts at its batch's first record.
    pub fn starts_batch(&self) -> bool {
        self.range.start == 0
    }

    /// Whether this is the start of a compressed batch too large to be copied
    /// into a message with others.
    pub fn goes_alone(&self) -> bool {
        self.starts_batch() && self.batch.goes_alone()
    }

    /// Records, decoded payload bytes, and parts of the whole batch.
    pub fn batch_totals(&self) -> (usize, usize, usize) {
        let records = self.batch.records.len();
        let bytes = self.batch.prepared.as_ref().map_or_else(
            || {
                Self {
                    range: 0..records,
                    ..*self
                }
                .payload_bytes()
            },
            |prepared| prepared.decoded_bytes,
        );
        (records, bytes, self.batch.records.parts())
    }

    /// Combined payload bytes in this selected record or span.
    pub fn payload_bytes(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        self.batch.records.payload_range(self.range.clone()).len()
    }

    pub(crate) fn limit(mut self, records: usize, bytes: usize) -> Self {
        self.range.end = self
            .range
            .end
            .min(self.range.start + records.min(self.len()));
        if self.payload_bytes() <= bytes {
            return self;
        }
        let mut low = self.range.start;
        let mut high = self.range.end;
        let mut selected = self.range.end;
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            self.range.end = middle;
            if self.payload_bytes() <= bytes {
                low = middle;
            } else {
                high = middle - 1;
            }
            selected = low;
        }
        self.range.end = selected;
        self
    }

    /// Number of selected records.
    pub fn len(&self) -> usize {
        self.range.len()
    }

    /// Whether no selected records remain.
    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }

    /// First partition-global offset in this selected record span.
    pub fn first_offset(&self) -> Offset {
        Offset::new(self.batch.summary.first_offset.get() + self.range.start as u64)
    }

    /// Primary-resolved Unix time of the span's batch, in milliseconds.
    pub fn append_timestamp_millis(&self) -> u64 {
        self.batch.timestamp_millis
    }

    /// Iterate borrowed selected records in offset order.
    pub fn records(&self) -> impl ExactSizeIterator<Item = RecordView<'a>> + '_ {
        self.range.clone().map(|index| RecordView {
            body: self.body,
            shared_backing_bytes: self.shared_backing_bytes,
            batch: self.batch,
            decoded: self.decoded,
            record: self.batch.records.record(index, self.body),
            index: index as u64,
        })
    }

    /// General descriptors have the same wire layout. Tiny packed records use
    /// ordinary record visitation. The complete backing must fit the reply budget.
    pub fn encoded_backing(&self, maximum: usize) -> Option<(&'a [u8], &'a Bytes, Range<usize>)> {
        if self.is_empty() || self.batch.prepared.is_some() || self.shared_backing_bytes? > maximum
        {
            return None;
        }
        let descriptors = self.batch.records.descriptor_range(self.range.clone())?;
        Some((
            &self.body[descriptors],
            self.body,
            self.batch.records.payload_range(self.range.clone()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_journal::operation::{
        Append, AppendBatch, AppendRecord, OperationBody, OperationLimits, decode_append_batches,
        encode_operation_body,
    };
    use ozzy_proto::data::{DataLimits, Encoding, Record};
    use ozzy_proto::{
        MessageId, OwnerEpoch, PartitionIncarnation, ProducerEpoch, ProducerId, ProducerSequence,
    };

    fn encoding(i: usize) -> Encoding {
        if i == 5 {
            Encoding::Lz4 { decoded_bytes: 7 }
        } else {
            Encoding::Raw
        }
    }

    fn id(i: usize) -> MessageId {
        MessageId::from_bytes([i as u8 + 1; 16])
    }

    fn input() -> (Vec<Vec<Vec<u8>>>, Bytes) {
        let parts: Vec<Vec<Vec<u8>>> = (0..12)
            .map(|i| {
                if i == 5 {
                    vec![vec![0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0xff]]
                } else {
                    vec![vec![], vec![i as u8; i * 37], vec![]]
                }
            })
            .collect();
        let body = Bytes::from(
            encode_operation_body(
                &OperationBody::Append(Append {
                    batches: vec![AppendBatch {
                        partition: PartitionIncarnation::new(),
                        owner_epoch: OwnerEpoch::INITIAL,
                        producer_id: ProducerId::new(),
                        producer_epoch: ProducerEpoch::INITIAL,
                        first_sequence: ProducerSequence::new(0),
                        first_offset: Offset::new(30),
                        append_timestamp_millis: 0,
                        records: parts
                            .iter()
                            .enumerate()
                            .map(|(i, parts)| AppendRecord {
                                encoding: encoding(i),
                                message_id: id(i),
                                parts: parts.iter().map(Vec::as_slice).collect(),
                            })
                            .collect(),
                    }],
                }),
                OperationLimits::default(),
            )
            .unwrap(),
        );
        (parts, body)
    }

    /// The record table and payload of a RECORDS message.
    fn frames(records: &[Record<'_>], limits: DataLimits) -> (Vec<u8>, Vec<u8>) {
        use ozzy_proto::reader::{self, RecordHeader, RecordsEncoder, Source, Subscription};
        let envelope = ozzy_proto::Envelope {
            opcode: ozzy_proto::Opcode::Records,
            response: false,
            request_id: None,
            sender: ozzy_proto::NodeId::from_bytes([1; 16]),
            session: Some(ozzy_proto::LinkSessionId::from_bytes([2; 16])),
        };
        let header = RecordHeader {
            subscription: Subscription {
                id: ozzy_proto::SubscriptionId::from_bytes([3; 16]),
                generation: 1,
            },
            source: Source {
                authority: ozzy_proto::data::Authority {
                    group_id: ozzy_proto::GroupId::from_bytes([4; 16]),
                    config_epoch: 1,
                    view: 1,
                },
                partition: ozzy_proto::PartitionIncarnation::from_bytes([5; 16]),
                owner_epoch: 1,
            },
            first_offset: 0,
        };
        let mut metadata = Vec::with_capacity(limits.envelope.max_metadata_bytes);
        let mut payload = Vec::with_capacity(limits.envelope.max_payload_bytes);
        RecordsEncoder::new(envelope, header, &mut metadata, &mut payload, limits).unwrap();
        let header_bytes = metadata.len();
        let frames = ozzy_proto::Frames {
            metadata: &mut metadata,
            payload: &mut payload,
        };
        reader::encode_records(envelope, header, records, frames, limits).unwrap();
        (metadata.split_off(header_bytes), payload)
    }

    #[test]
    fn every_partial_span_matches_wire_descriptors_and_respects_byte_limits() {
        let (parts, body) = input();
        let decoded = decode_append_batches(&body, OperationLimits::default()).unwrap();
        let batch = super::super::cache_batch(&body, &decoded[0]).unwrap();
        let decoded = DecodedCell::default();
        let span = |range| RecordSpan {
            body: &body,
            shared_backing_bytes: Some(body.len()),
            batch: &batch,
            decoded: &decoded,
            range,
        };
        for start in 0..12 {
            for end in start + 1..=12 {
                let selected = span(start..end);
                let owned_parts: Vec<Vec<&[u8]>> = parts[start..end]
                    .iter()
                    .map(|p| p.iter().map(Vec::as_slice).collect())
                    .collect();
                let wire: Vec<_> = owned_parts
                    .iter()
                    .enumerate()
                    .map(|(i, parts)| Record {
                        encoding: encoding(start + i),
                        message_id: id(start + i),
                        parts,
                    })
                    .collect();
                let limits = DataLimits {
                    envelope: ozzy_proto::EnvelopeLimits {
                        max_metadata_bytes: 4096,
                        max_payload_bytes: 4096,
                    },
                    ..DataLimits::default()
                };
                let (descriptors, payload) = frames(&wire, limits);
                let (actual, backing, range) = selected.encoded_backing(body.len()).unwrap();
                assert_eq!(actual, descriptors);
                assert_eq!(backing[range], payload);
                assert_eq!(selected.payload_bytes(), payload.len());
                assert_eq!(selected.first_offset().get(), 30 + start as u64);
                assert!(selected.encoded_backing(body.len() - 1).is_none());
                for max_records in [0, 1, selected.len(), usize::MAX] {
                    for max_bytes in [
                        0,
                        1,
                        payload.len().saturating_sub(1),
                        payload.len(),
                        usize::MAX,
                    ] {
                        let mut bytes = 0;
                        let count = wire
                            .iter()
                            .take(max_records)
                            .take_while(|r| {
                                let size = r.parts.iter().map(|p| p.len()).sum::<usize>();
                                if size > max_bytes - bytes {
                                    false
                                } else {
                                    bytes += size;
                                    true
                                }
                            })
                            .count();
                        let limited = span(start..end).limit(max_records, max_bytes);
                        assert_eq!(limited.len(), count);
                        assert_eq!(limited.payload_bytes(), bytes);
                    }
                }
            }
        }
    }

    #[test]
    fn full_span_exposes_exact_prepared_group_but_partial_span_does_not() {
        for codec in [
            ozzy_proto::append::PayloadEncoding::Lz4,
            ozzy_proto::append::PayloadEncoding::Zstd,
        ] {
            let (body, decoded, encoded, batch) = prepared_batch(codec);
            let full = RecordSpan {
                body: &body,
                shared_backing_bytes: Some(body.len()),
                batch: &batch,
                decoded: &DecodedCell::default(),
                range: 0..1024,
            };
            let (tag, block) = full.prepared_payload(body.len()).unwrap();
            assert_eq!(tag, codec);
            assert_ne!(block.descriptors.len(), 0);
            assert_eq!(block.decoded_bytes, decoded.len());
            assert_eq!(&block.body[block.encoded.clone()], encoded);
            forward_prepared(block, &full, tag);
            let partial = RecordSpan {
                range: 1..2,
                ..full
            };
            assert!(partial.prepared_payload(body.len()).is_none());
            assert_eq!(
                partial.records().next().unwrap().parts().next().unwrap(),
                &decoded[128..256]
            );
        }
    }

    #[test]
    fn prepared_record_cache_retains_positions_and_borrows_descriptors() {
        let (body, payload, _, batch) = prepared_batch(ozzy_proto::append::PayloadEncoding::Lz4);
        assert!(batch.records.retained_bytes() <= 1025 * 2 * size_of::<usize>());
        let decoded = DecodedCell::default();
        let span = RecordSpan {
            body: &body,
            shared_backing_bytes: Some(body.len()),
            batch: &batch,
            decoded: &decoded,
            range: 0..1024,
        };
        assert!(body.is_unique(), "selectors must borrow the operation body");
        assert_eq!(span.batch_totals(), (1024, payload.len(), 1024));
        for (index, record) in span.records().enumerate() {
            assert_eq!(record.offset(), Offset::new(8 + index as u64));
            assert_eq!(
                record.message_id(),
                MessageId::from_bytes(((index + 1) as u128).to_be_bytes())
            );
            assert_eq!(record.encoding(), Encoding::Raw);
            assert_eq!(record.payload_bytes(), 128);
            assert_eq!(
                record.parts().collect::<Vec<_>>(),
                [&payload[index * 128..(index + 1) * 128]]
            );
        }
    }

    fn prepared_batch(
        codec: ozzy_proto::append::PayloadEncoding,
    ) -> (Bytes, Vec<u8>, Vec<u8>, CachedBatch) {
        use ozzy_journal::operation::{AppendHeader, WireBatch, append_wire_record_batch};
        let payloads: Vec<_> = (0..1024)
            .map(|index| vec![b'a' + (index % 4) as u8; 128])
            .collect();
        let decoded = payloads.concat();
        let mut table = 1024_u32.to_be_bytes().to_vec();
        for (index, payload) in payloads.iter().enumerate() {
            table.extend_from_slice(&((index + 1) as u128).to_be_bytes());
            table.extend_from_slice(&1u32.to_be_bytes());
            table.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        }
        let records = ozzy_proto::data::decode_record_descriptors(
            &table,
            decoded.len(),
            7,
            DataLimits {
                max_records: 1024,
                ..DataLimits::default()
            },
        )
        .unwrap();
        let encoded = if codec == ozzy_proto::append::PayloadEncoding::Lz4 {
            lz4rip::block::compress(&decoded)
        } else {
            zrip::compress(&decoded, -3).unwrap()
        };
        let mut body = Vec::new();
        append_wire_record_batch(
            &mut body,
            WireBatch {
                header: AppendHeader {
                    partition: ozzy_proto::PartitionIncarnation::from_bytes([3; 16]),
                    owner_epoch: ozzy_proto::OwnerEpoch::new(4),
                    producer_id: ozzy_proto::ProducerId::from_bytes([5; 16]),
                    producer_epoch: ozzy_proto::ProducerEpoch::new(6),
                    first_sequence: ozzy_proto::ProducerSequence::new(7),
                    first_offset: Offset::new(8),
                    append_timestamp_millis: 9,
                },
                records,
                encoding: codec,
                payload: &encoded,
            },
            OperationLimits::default(),
        )
        .unwrap();
        let body = Bytes::from(body);
        let batch = {
            let decoded_batches = decode_append_batches(&body, OperationLimits::default()).unwrap();
            super::super::cache_batch(&body, &decoded_batches[0]).unwrap()
        };
        (body, decoded, encoded, batch)
    }

    fn forward_prepared(
        block: PreparedBlock<'_>,
        full: &RecordSpan<'_>,
        codec: ozzy_proto::append::PayloadEncoding,
    ) {
        let decoded_bytes = block.decoded_bytes;
        let limits = DataLimits {
            max_records: 1024,
            ..DataLimits::default()
        };
        let source = ozzy_proto::reader::Source {
            authority: ozzy_proto::data::Authority {
                group_id: ozzy_proto::GroupId::from_bytes([11; 16]),
                config_epoch: 1,
                view: 1,
            },
            partition: ozzy_proto::PartitionIncarnation::from_bytes([3; 16]),
            owner_epoch: 4,
        };
        let envelope = ozzy_proto::Envelope {
            opcode: ozzy_proto::Opcode::RecordsPub,
            response: false,
            request_id: None,
            sender: ozzy_proto::NodeId::from_bytes([12; 16]),
            session: None,
        };
        let mut metadata = Vec::with_capacity(limits.envelope.max_metadata_bytes);
        let mut payload = Vec::with_capacity(limits.envelope.max_payload_bytes);
        let mut output = ozzy_proto::reader::RecordsEncoder::publication(
            envelope,
            ozzy_proto::reader::PublicationHeader {
                source,
                first_offset: 8,
            },
            &mut metadata,
            &mut payload,
            limits,
        )
        .unwrap();
        output.allow_shared_payload();
        assert_eq!(
            output.extend_shared_prepared(codec, block, full.len()),
            Ok(true)
        );
        assert_eq!(output.remaining().max_records, 0);
        assert_eq!(output.decoded_payload_bytes(), decoded_bytes);
        assert!(output.push_raw(MessageId::new(), b"later").is_err());
        let (header, forwarded) = output.finish_with_payload().unwrap();
        let forwarded = forwarded.unwrap();
        let metadata = bytes::Bytes::from(metadata);
        let packet =
            ozzy_proto::decode_packet(&[&header, &metadata, &forwarded], limits.envelope).unwrap();
        let publication =
            ozzy_proto::reader::decode_publication(packet, &metadata, &forwarded, limits).unwrap();
        let whole = ozzy_proto::reader::DeliveryEncoding::Whole(codec);
        assert_eq!(publication.payload_encoding, whole);
        assert_eq!(publication.records.len(), 1024);
    }
}
