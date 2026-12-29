use super::*;
use crate::replica_journal::OwnedPartitionDelivery;
use ozzy_proto::reader::{RecordHeader, RecordsEncoder, Source, Subscription};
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

fn encode(
    delivery: OwnedPartitionDelivery,
    credit: usize,
) -> Result<(bytes::Bytes, ozzy_proto::append::PayloadEncoding), JournalError> {
    let mut metadata = Vec::with_capacity(4096);
    let mut payload = Vec::with_capacity(8192);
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
        wire_limits(credit),
    )
    .unwrap();
    encoder.allow_shared_payload();
    let cursor = delivery.encode(&mut encoder, wire_limits(8192))?;
    assert_eq!(cursor.next_offset(), Offset::new(2));
    let (header, shared) = encoder.finish_with_payload().unwrap();
    let shared = shared.expect("resident block shares original payload");
    assert!(
        payload.is_empty(),
        "never copy resident payload before sharing"
    );
    let metadata = bytes::Bytes::from(metadata);
    let packet =
        ozzy_proto::decode_packet(&[&header, &metadata, &shared], wire_limits(8192).envelope)
            .unwrap();
    let read =
        ozzy_proto::reader::decode_records(packet, &metadata, &shared, wire_limits(8192)).unwrap();
    assert_eq!(read.records.len(), 2);
    for record in read.records.as_records().iter() {
        assert_eq!(record.parts.collect::<Vec<_>>(), [&[7; 2048][..]]);
    }
    let encoding = read.payload_encoding;
    Ok((shared, encoding))
}

/// Admit two LZ4-packed records at offsets `first` and `first + 1`.
fn compressed(
    controller: &mut Controller,
    replica: &mut Replica,
    first: u8,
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
                    parts: vec![&[7; 2048][..]].into(),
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
    let (receipt1, expected) = compressed(&mut controller, &mut primary, 0);
    let (receipt2, _) = compressed(&mut controller, &mut backup, 0);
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
        encode(delivery, 8192),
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
        let result = encode(delivery, credit);
        if credit == 2048 {
            assert!(matches!(
                result,
                Err(JournalError::Read(
                    PartitionReadError::RecordTooLarge { .. }
                ))
            ));
        } else {
            let (payload, encoding) = result.unwrap();
            assert_eq!(encoding, ozzy_proto::append::PayloadEncoding::Lz4);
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

#[test]
fn owned_cold_delivery_shares_sdk_lz4_from_segment_files() {
    let (mut controller, io) = setup();
    let [mut primary, mut backup] = [0, 1].map(|index| {
        let mut config = replica_config(index, 8192, 16);
        // Retain only the newest operation, so the first is read from its file.
        config.reads.max_resident_operations = 1;
        open_replica(&mut controller, io.clone(), index, config)
    });
    let mut expected = Vec::new();
    for voter in [&mut primary, &mut backup] {
        let initial = initialize_writer(&mut controller, voter);
        let (first, block) = compressed(&mut controller, voter, 0);
        let (second, _) = compressed(&mut controller, voter, 2);
        let work = prepare(voter);
        finish(&mut controller, voter, work);
        for receipt in [initial, first, second] {
            settle(voter, receipt);
        }
        synchronize(&mut controller, voter);
        expected = block;
    }
    confirm(&mut primary, &backup);
    let work = capture(&primary, 0, bounds());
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
    let (payload, encoding) = encode(delivery, 8192).unwrap();
    assert_eq!(encoding, ozzy_proto::append::PayloadEncoding::Lz4);
    assert_eq!(payload.as_ref(), expected);
    drive(&mut controller, primary.journal.shutdown()).unwrap();
    drive(&mut controller, backup.journal.shutdown()).unwrap();
}
