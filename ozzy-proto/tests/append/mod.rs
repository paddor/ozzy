//! APPEND wire layout: fixed bytes, compressed payloads and due times.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use ozzy_proto::append::{
    Append, AppendKey, Authority, CodecError, DataLimits, PayloadEncoding, Policy, PreparedPayload,
    Record, encode_append, route, validate_append,
};
use ozzy_proto::data::decode_records;
use ozzy_proto::{
    ENVELOPE_BYTES, Envelope, EnvelopeLimits, GroupId, LinkSessionId, MessageId, NodeId, Opcode,
    Packet, PartitionIncarnation, ProducerId, RequestId, decode_packet,
};

mod validation;

fn envelope() -> Envelope {
    Envelope {
        opcode: Opcode::Append,
        response: false,
        request_id: Some(RequestId::from_bytes([1; 16])),
        sender: NodeId::from_bytes([2; 16]),
        session: Some(LinkSessionId::from_bytes([3; 16])),
    }
}

fn request<'a>(records: &'a [Record<'a>]) -> Append<'a> {
    Append {
        authority: Authority {
            group_id: GroupId::from_bytes([4; 16]),
            config_epoch: 1,
            view: 2,
        },
        partition: PartitionIncarnation::from_bytes([5; 16]),
        owner_epoch: 3,
        key: AppendKey {
            producer_id: ProducerId::from_bytes([6; 16]),
            producer_epoch: 4,
            first_sequence: 5,
        },
        policy: Policy::QuorumDurable,
        due_millis: None,
        records,
    }
}

fn packet<'a>(metadata: &'a [u8], payload: &'a [u8]) -> Packet<'a> {
    Packet {
        envelope: envelope(),
        metadata,
        payload,
    }
}

/// A raw payload frame of the four bytes most of these records hold.
const RAW: PreparedPayload = PreparedPayload {
    encoding: PayloadEncoding::Raw,
    encoded_bytes: 4,
};

/// Encode `append` and join its record parts into the raw payload frame.
fn raw(
    append: Append<'_>,
    metadata: &mut Vec<u8>,
    payload: &mut Vec<u8>,
    limits: DataLimits,
) -> Result<[u8; ENVELOPE_BYTES], CodecError> {
    payload.clear();
    for part in append.records.iter().flat_map(|record| record.parts) {
        payload.extend_from_slice(part);
    }
    encode_append(
        envelope(),
        append,
        metadata,
        PreparedPayload {
            encoding: PayloadEncoding::Raw,
            encoded_bytes: payload.len(),
        },
        limits,
    )
}

#[test]
fn append_wire_preserves_multipart_identity_without_assigned_offsets() {
    let parts: [&[u8]; 3] = [b"ab", b"", b"cd"];
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &parts,
    }];
    let append = request(&records);
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let header = raw(append, &mut metadata, &mut payload, DataLimits::default()).unwrap();
    // Independently specified fixed fields, then one descriptor with three parts.
    let mut expected = vec![1];
    expected.extend_from_slice(&[4; 16]);
    expected.extend_from_slice(&1_u64.to_be_bytes());
    expected.extend_from_slice(&2_u64.to_be_bytes());
    expected.extend_from_slice(&[5; 16]);
    expected.extend_from_slice(&3_u64.to_be_bytes());
    expected.extend_from_slice(&[6; 16]);
    expected.extend_from_slice(&4_u64.to_be_bytes());
    expected.extend_from_slice(&5_u64.to_be_bytes());
    expected.push(2);
    expected.push(0);
    expected.extend_from_slice(&4_u32.to_be_bytes());
    expected.extend_from_slice(&1_u32.to_be_bytes());
    expected.extend_from_slice(&[7; 16]);
    expected.extend_from_slice(&3_u32.to_be_bytes());
    expected.extend_from_slice(&2_u32.to_be_bytes());
    expected.extend_from_slice(&0_u32.to_be_bytes());
    expected.extend_from_slice(&2_u32.to_be_bytes());
    assert_eq!(metadata, expected);
    assert_eq!(payload, b"abcd");
    assert_eq!(metadata.len(), 131);
    let packet = decode_packet(&[&header, &metadata, &payload], EnvelopeLimits::default()).unwrap();
    let decoded = validate_append(packet, DataLimits::default()).unwrap();
    assert_eq!(decoded.authority, append.authority);
    assert_eq!(decoded.partition, append.partition);
    assert_eq!(decoded.owner_epoch, append.owner_epoch);
    assert_eq!(decoded.key, append.key);
    assert_eq!(decoded.policy, append.policy);
    let decoded = decode_records(&metadata[95..], &payload, 5, DataLimits::default()).unwrap();
    let record = decoded.iter().next().unwrap();
    assert_eq!(record.message_id, records[0].message_id);
    let decoded_parts: Vec<_> = record.parts.collect();
    assert_eq!(decoded_parts, parts);
    assert_eq!(decoded_parts[0].as_ptr(), payload.as_ptr());
    assert_eq!(decoded_parts[2].as_ptr(), payload[2..].as_ptr());
}

#[test]
fn compressed_group_validates_once_and_restores_clear_record_boundaries() {
    let large = vec![b'x'; 2048];
    let records = [
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([7; 16]),
            parts: &[b"", &large],
        },
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([8; 16]),
            parts: &[&large, b"end"],
        },
    ];
    let append = request(&records);
    let decoded = [b"".as_slice(), &large, &large, b"end"].concat();
    for (encoding, encoded) in [
        (PayloadEncoding::Lz4, lz4rip::block::compress(&decoded)),
        (PayloadEncoding::Zstd, zrip::compress(&decoded, -3).unwrap()),
    ] {
        let limits = DataLimits::default();
        let mut metadata = Vec::with_capacity(1024);
        encode_append(
            envelope(),
            append,
            &mut metadata,
            PreparedPayload {
                encoding,
                encoded_bytes: encoded.len(),
            },
            limits,
        )
        .unwrap();
        assert_eq!(metadata[90], encoding as u8);
        assert_eq!(
            u32::from_be_bytes(metadata[91..95].try_into().unwrap()) as usize,
            decoded.len()
        );
        let packet = Packet {
            envelope: envelope(),
            metadata: &metadata,
            payload: &encoded,
        };
        let validated = validate_append(packet, limits).unwrap();
        assert_eq!(validated.payload_encoding, encoding);
        assert_eq!(validated.encoded_payload, encoded);
        assert_eq!(validated.records.len(), records.len());
        assert_eq!(validated.records.payload_bytes(), decoded.len());
        for (actual, expected) in validated.records.iter().zip(records) {
            assert_eq!(actual.message_id, expected.message_id);
            let lengths = expected.parts.iter().map(|part| part.len() as u32);
            assert!(
                actual
                    .part_lengths
                    .iter()
                    .map(|&n| u32::from_be_bytes(n))
                    .eq(lengths)
            );
        }
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one malformed compressed APPEND fixture and its boundary mutations"
)]
fn compressed_group_rejects_bad_codec_lengths_syntax_and_trailing_input() {
    let body = vec![7; 4096];
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[&body],
    }];
    let append = request(&records);
    let encoded = lz4rip::block::compress(&body);
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(1024);
    encode_append(
        envelope(),
        append,
        &mut metadata,
        PreparedPayload {
            encoding: PayloadEncoding::Lz4,
            encoded_bytes: encoded.len(),
        },
        limits,
    )
    .unwrap();
    for claimed in [body.len() - 1, body.len() + 1] {
        let mut bad = metadata.clone();
        bad[91..95].copy_from_slice(&(claimed as u32).to_be_bytes());
        assert!(
            validate_append(
                Packet {
                    envelope: envelope(),
                    metadata: &bad,
                    payload: &encoded,
                },
                limits,
            )
            .is_err()
        );
    }
    let bounded = DataLimits {
        envelope: EnvelopeLimits {
            max_payload_bytes: body.len() - 1,
            ..limits.envelope
        },
        ..limits
    };
    assert!(
        validate_append(
            Packet {
                envelope: envelope(),
                metadata: &metadata,
                payload: &encoded,
            },
            bounded
        )
        .is_err()
    );
    let mut unknown = metadata.clone();
    unknown[90] = 255;
    assert!(
        validate_append(
            Packet {
                envelope: envelope(),
                metadata: &unknown,
                payload: &encoded,
            },
            limits
        )
        .is_err()
    );
    for bad in [
        &encoded[..encoded.len() - 1],
        &[encoded.as_slice(), &[0]].concat(),
    ] {
        assert!(
            validate_append(
                Packet {
                    envelope: envelope(),
                    metadata: &metadata,
                    payload: bad,
                },
                limits,
            )
            .is_err()
        );
    }
    assert!(
        encode_append(
            envelope(),
            append,
            &mut metadata,
            PreparedPayload {
                encoding: PayloadEncoding::Lz4,
                encoded_bytes: body.len(),
            },
            limits,
        )
        .is_err()
    );
}

#[test]
fn scheduled_append_carries_one_due_time_per_record() {
    let parts: [&[u8]; 1] = [b"ab"];
    let records = [
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([7; 16]),
            parts: &parts,
        },
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([8; 16]),
            parts: &parts,
        },
    ];
    let due = [1_700_000_060_000, 1_700_000_000_000];
    let append = Append {
        due_millis: Some(&due),
        ..request(&records)
    };
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let header = raw(append, &mut metadata, &mut payload, limits).unwrap();
    // Profile tag 2, then the immediate layout, then the due times.
    assert_eq!(metadata[0], 2);
    let mut trailer = Vec::new();
    for value in due {
        trailer.extend_from_slice(&value.to_be_bytes());
    }
    assert!(metadata.ends_with(&trailer));
    let mut immediate = Vec::with_capacity(1024);
    let immediate_header = encode_append(
        envelope(),
        Append {
            due_millis: None,
            ..append
        },
        &mut immediate,
        RAW,
        limits,
    )
    .unwrap();
    assert_eq!(metadata[1..metadata.len() - 16], immediate[1..]);

    let packet = decode_packet(&[&header, &metadata, &payload], EnvelopeLimits::default()).unwrap();
    let validated = validate_append(packet, limits).unwrap();
    assert_eq!(validated.records.len(), 2);
    assert_eq!(
        validated.due_millis.unwrap().iter().collect::<Vec<_>>(),
        due
    );
    let plain = decode_packet(
        &[&immediate_header, &immediate, &payload],
        EnvelopeLimits::default(),
    )
    .unwrap();
    assert!(validate_append(plain, limits).unwrap().due_millis.is_none());

    // One due time per record, on both sides.
    assert!(
        encode_append(
            envelope(),
            Append {
                due_millis: Some(&due[..1]),
                ..append
            },
            &mut Vec::with_capacity(1024),
            RAW,
            limits,
        )
        .is_err()
    );
    let short = &metadata[..metadata.len() - 8];
    let header = envelope()
        .encode_header(short.len(), payload.len(), limits.envelope)
        .unwrap();
    let packet = decode_packet(&[&header, short, &payload], EnvelopeLimits::default()).unwrap();
    assert!(validate_append(packet, limits).is_err());
    let mut unknown = metadata.clone();
    unknown[0] = 3;
    let packet = decode_packet(&[&header, &unknown, &payload], EnvelopeLimits::default());
    assert!(packet.is_err() || validate_append(packet.unwrap(), limits).is_err());
}
