use super::*;
use crate::replica_journal::OwnedPartitionDelivery;
use ozzy_proto::append::PayloadEncoding::Lz4;
use ozzy_proto::reader::{DeliveryEncoding, RecordHeader, RecordsEncoder, Source, Subscription};
use ozzy_proto::{LinkSessionId, SubscriptionId, data::DataLimits};

fn wire_limits(bytes: usize) -> DataLimits {
    DataLimits {
        envelope: ozzy_proto::EnvelopeLimits {
            max_metadata_bytes: 4096,
            max_payload_bytes: bytes,
        },
        max_records: 8,
        max_parts: 16,
        max_record_bytes: 8192,
    }
}

/// What one message carries: its payload, how that is encoded, and the size
/// of each record.
type Carried = (bytes::Bytes, DeliveryEncoding, Vec<usize>);

fn encode(delivery: OwnedPartitionDelivery, credit: DataLimits) -> Result<Carried, JournalError> {
    const WINDOW: usize = 8192;
    let mut metadata = Vec::with_capacity(4096);
    let mut payload = Vec::with_capacity(WINDOW);
    let mut encoder = RecordsEncoder::new(
        ozzy_proto::Envelope {
            opcode: ozzy_proto::Opcode::Records,
            response: false,
            request_id: None,
            sender: NodeId::from_bytes([1; 16]),
            session: Some(LinkSessionId::from_bytes([3; 16])),
        },
        RecordHeader {
            subscription: Subscription {
                id: SubscriptionId::from_bytes([4; 16]),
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
        },
        &mut metadata,
        &mut payload,
        credit,
    )
    .unwrap();
    encoder.allow_shared_payload();
    let cursor = delivery.encode(&mut encoder, wire_limits(WINDOW))?;
    let (header, shared) = encoder.finish_with_payload().unwrap();
    let copied = payload.len();
    let payload = shared.unwrap_or_else(|| payload.into());
    let metadata = bytes::Bytes::from(metadata);
    let limits = wire_limits(WINDOW);
    let packet =
        ozzy_proto::decode_packet(&[&header, &metadata, &payload], limits.envelope).unwrap();
    let read = ozzy_proto::reader::decode_records(packet, &metadata, &payload, limits).unwrap();
    let mut sizes = Vec::new();
    for record in read.records.as_records().iter() {
        let [part] = record.parts.collect::<Vec<_>>()[..] else {
            panic!("each record has one part");
        };
        assert!(part.iter().all(|&byte| byte == 7));
        sizes.push(part.len());
    }
    assert_eq!(cursor.next_offset(), Offset::new(sizes.len() as u64));
    let encoding = read.payload_encoding;
    assert!(
        copied == 0 || encoding == DeliveryEncoding::Batches,
        "a batch that goes alone is not copied"
    );
    Ok((payload, encoding, sizes))
}

/// Admit two LZ4-packed records of `size` bytes at offsets `first` and
/// `first + 1`.
fn compressed(
    controller: &mut Controller,
    replica: &mut Replica,
    first: u8,
    size: usize,
) -> (JournalCompletion<WriteTicket>, Vec<u8>) {
    use ozzy_journal::operation::{
        AppendPackResult, AppendPackScratch, decode_append_view, pack_append_payload,
    };
    let body = OperationBody::Append(Append {
        batches: vec![AppendBatch {
            partition: partition(),
            owner_epoch: OwnerEpoch::INITIAL,
            producer_id: ProducerId::from_bytes([12; 16]),
            producer_epoch: ProducerEpoch::INITIAL,
            first_sequence: ProducerSequence::new(first.into()),
            first_offset: Offset::new(first.into()),
            append_timestamp_millis: 123,
            records: (0..2)
                .map(|index| AppendRecord {
                    encoding: ozzy_proto::data::Encoding::Raw,
                    message_id: MessageId::from_bytes([first + index + 14; 16]),
                    parts: vec![&[7; 2048][..size]].into(),
                })
                .collect::<Vec<_>>()
                .into(),
        }],
    });
    let limits = replica.config.limits.operations;
    let mut body = encode_operation_body(&body, limits).unwrap();
    // Fixture supplies the already-compressed SDK body to normal admission.
    assert!(matches!(
        pack_append_payload(&mut body, limits, &mut AppendPackScratch::new(8192)).unwrap(),
        AppendPackResult::Packed { .. }
    ));
    let encoded = decode_append_view(&body, limits)
        .unwrap()
        .batches()
        .next()
        .unwrap()
        .prepared_payload()
        .unwrap()
        .encoded
        .to_vec();
    let receipt = admit_encoded(
        controller,
        replica,
        [(ozzy_journal::operation::OperationKind::Append, body)],
    )
    .2;
    (receipt, encoded)
}

#[test]
fn owned_delivery_preserves_sdk_lz4_in_installed_records() {
    let (mut controller, io) = setup();
    let mut primary = replica(&mut controller, io.clone(), 0, 8192);
    let mut backup = replica(&mut controller, io, 1, 8192);
    let initial1 = initialize_writer(&mut controller, &mut primary);
    let initial2 = initialize_writer(&mut controller, &mut backup);
    let (receipt1, expected) = compressed(&mut controller, &mut primary, 0, 2048);
    let (receipt2, _) = compressed(&mut controller, &mut backup, 0, 2048);
    for voter in [&mut primary, &mut backup] {
        let work = prepare(voter);
        finish(&mut controller, voter, work);
    }
    settle(&mut primary, initial1);
    settle(&mut primary, receipt1);
    settle(&mut backup, initial2);
    settle(&mut backup, receipt2);
    synchronize(&mut controller, &mut primary);
    synchronize(&mut controller, &mut backup);
    confirm(&mut primary, &backup);
    let mut limits = bounds();
    limits.max_payload_bytes = 4096;
    let work = capture(&primary, 0, limits);
    let done = drive(&mut controller, work.read_delivery());
    let delivery = primary.journal.complete_delivery(done).unwrap();
    assert!(matches!(
        encode(delivery, wire_limits(8192)),
        Err(JournalError::Read(PartitionReadError::Limits))
    ));
    for credit in [2048, 8192] {
        let work = capture(&primary, 0, bounds());
        let mut jobs = 0;
        let done = drive_except(&mut controller, work.read_delivery(), None, |_| {
            jobs += 1;
            Effect::Normal
        });
        assert_eq!(jobs, 0);
        let delivery = primary.journal.complete_delivery(done).unwrap();
        let result = encode(delivery, wire_limits(credit));
        if credit == 2048 {
            assert!(matches!(
                result,
                Err(JournalError::Read(
                    PartitionReadError::RecordTooLarge { .. }
                ))
            ));
        } else {
            let (payload, encoding, sizes) = result.unwrap();
            assert_eq!(sizes, [2048; 2]);
            assert_eq!(encoding, DeliveryEncoding::Whole(Lz4));
            assert_eq!(payload.as_ref(), expected);
        }
    }
    let work = capture(&primary, 0, bounds());
    let done = drive(&mut controller, work.read_delivery());
    assert!(backup.journal.complete_delivery(done).is_err());
    assert!(!backup.journal.is_faulted());
    drive(&mut controller, primary.journal.shutdown()).unwrap();
    drive(&mut controller, backup.journal.shutdown()).unwrap();
}

/// Deliver at most `records` from the start of two batches, the first of which
/// no longer is in memory. Returns the first batch's block too.
fn deliver_cold(records: usize) -> (Carried, Vec<u8>) {
    let (mut controller, io) = setup();
    let [mut primary, mut backup] = [0, 1].map(|index| {
        let mut config = replica_config(index, 8192, 16);
        // Retain only the newest operation, so the first is read from its file.
        config.reads.max_resident_operations = 1;
        open_replica(&mut controller, io.clone(), index, config)
    });
    let mut block = Vec::new();
    for voter in [&mut primary, &mut backup] {
        let initial = initialize_writer(&mut controller, voter);
        let first = compressed(&mut controller, voter, 0, 1024);
        let (second, _) = compressed(&mut controller, voter, 2, 1024);
        let work = prepare(voter);
        finish(&mut controller, voter, work);
        for receipt in [initial, first.0, second] {
            settle(voter, receipt);
        }
        synchronize(&mut controller, voter);
        block = first.1;
    }
    confirm(&mut primary, &backup);
    let mut limits = bounds();
    limits.max_records = records;
    let work = capture(&primary, 0, limits);
    let mut jobs = 0;
    let done = drive_except(&mut controller, work.read_delivery(), None, |_| {
        jobs += 1;
        Effect::Normal
    });
    assert!(
        jobs > 0,
        "the evicted operation comes from its segment file"
    );
    let delivery = primary.journal.complete_delivery(done).unwrap();
    let carried = encode(
        delivery,
        DataLimits {
            max_records: records,
            ..wire_limits(8192)
        },
    )
    .unwrap();
    drive(&mut controller, primary.journal.shutdown()).unwrap();
    drive(&mut controller, backup.journal.shutdown()).unwrap();
    (carried, block)
}

#[test]
fn owned_cold_delivery_shares_sdk_lz4_from_segment_files() {
    let ((payload, encoding, sizes), block) = deliver_cold(2);
    assert_eq!(encoding, DeliveryEncoding::Whole(Lz4));
    assert_eq!(sizes, [1024; 2]);
    assert_eq!(payload.as_ref(), block);
}

#[test]
fn small_compressed_batches_that_wait_share_a_message() {
    let ((payload, encoding, sizes), block) = deliver_cold(8);
    assert_eq!(encoding, DeliveryEncoding::Batches);
    assert_eq!(sizes, [1024; 4]);
    // Each batch as stored, behind its head.
    assert_eq!(payload.len(), 2 * (9 + block.len()));
    assert_eq!(payload[9..][..block.len()], block);
}
