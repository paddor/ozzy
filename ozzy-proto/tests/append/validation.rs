//! Malformed, oversized and misrouted APPEND frames, and failed encoding.

use super::*;

#[test]
fn append_routing_reads_only_fixed_destination_and_writer_prefix() {
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[b"abcd"],
    }];
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let expected = request(&records);
    raw(expected, &mut metadata, &mut payload, limits).unwrap();
    let destination = route(packet(&metadata, &payload), limits.envelope).unwrap();
    assert_eq!(destination.authority, expected.authority);
    assert_eq!(destination.partition, expected.partition);
    assert_eq!(destination.owner_epoch, expected.owner_epoch);
    assert_eq!(destination.key, expected.key);
    for length in 0..89 {
        assert!(route(packet(&metadata[..length], &payload), limits.envelope).is_err());
    }
    // Dispatch cannot establish canonical validity. Invalid payload encoding is
    // rejected by the destination, after the same fixed routing prefix.
    metadata[90] = 255;
    assert_eq!(
        route(packet(&metadata, &payload), limits.envelope).unwrap(),
        destination
    );
    assert!(validate_append(packet(&metadata, &payload), limits).is_err());
    let small = EnvelopeLimits {
        max_payload_bytes: 3,
        ..limits.envelope
    };
    assert!(route(packet(&metadata, &payload), small).is_err());
    for range in [1..17, 17..25, 33..49, 49..57, 57..73, 73..81] {
        let mut invalid = metadata.clone();
        invalid[range].fill(0);
        assert!(route(packet(&invalid, &payload), limits.envelope).is_err());
    }
}

#[test]
fn append_rejects_truncation_trailing_bytes_forged_counts_and_sequence_overflow() {
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[b"abcd"],
    }];
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    raw(request(&records), &mut metadata, &mut payload, limits).unwrap();
    for length in 0..metadata.len() {
        assert!(
            validate_append(packet(&metadata[..length], &payload), limits).is_err(),
            "metadata length {length}"
        );
    }
    let mut extra = metadata.clone();
    extra.push(0);
    assert!(validate_append(packet(&extra, &payload), limits).is_err());
    for bytes in [b"".as_slice(), b"abc", b"abcde"] {
        assert!(validate_append(packet(&metadata, bytes), limits).is_err());
    }
    for offset in [91, 95, 115, 119] {
        let mut bad = metadata.clone();
        bad[offset..offset + 4].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(
            validate_append(packet(&bad, &payload), limits).is_err(),
            "field {offset}"
        );
    }
    for range in [
        1..17,
        17..25,
        33..49,
        49..57,
        57..73,
        73..81,
        95..99,
        115..119,
    ] {
        let mut bad = metadata.clone();
        bad[range.clone()].fill(0);
        assert!(
            validate_append(packet(&bad, &payload), limits).is_err(),
            "zero field {range:?}"
        );
    }
    for policy in [0, 7, 255] {
        let mut bad = metadata.clone();
        bad[89] = policy;
        assert!(validate_append(packet(&bad, &payload), limits).is_err());
    }
    let mut bad = metadata.clone();
    bad[81..89].copy_from_slice(&u64::MAX.to_be_bytes());
    assert!(validate_append(packet(&bad, &payload), limits).is_err());
}

#[test]
fn append_requires_request_correlation_session_and_directional_limits() {
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[b"abcd"],
    }];
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    raw(request(&records), &mut metadata, &mut payload, limits).unwrap();
    for bad_envelope in [
        Envelope {
            opcode: Opcode::Appended,
            ..envelope()
        },
        Envelope {
            response: true,
            ..envelope()
        },
        Envelope {
            request_id: None,
            ..envelope()
        },
        Envelope {
            session: None,
            ..envelope()
        },
        Envelope {
            sender: NodeId::from_bytes([0; 16]),
            ..envelope()
        },
    ] {
        assert!(
            validate_append(
                Packet {
                    envelope: bad_envelope,
                    metadata: &metadata,
                    payload: &payload
                },
                limits
            )
            .is_err()
        );
    }
    for restricted in [
        DataLimits {
            max_records: 0,
            ..limits
        },
        DataLimits {
            max_parts: 0,
            ..limits
        },
        DataLimits {
            envelope: EnvelopeLimits {
                max_metadata_bytes: metadata.len() - 1,
                ..limits.envelope
            },
            ..limits
        },
        DataLimits {
            envelope: EnvelopeLimits {
                max_payload_bytes: payload.len() - 1,
                ..limits.envelope
            },
            ..limits
        },
    ] {
        assert!(
            validate_append(
                Packet {
                    envelope: envelope(),
                    metadata: &metadata,
                    payload: &payload
                },
                restricted
            )
            .is_err()
        );
    }
}

#[test]
fn encoding_reuses_its_buffer() {
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[b"abcd"],
    }];
    let mut metadata = Vec::with_capacity(123);
    let before = (metadata.as_ptr(), metadata.capacity());
    for _ in 0..32 {
        encode_append(
            envelope(),
            request(&records),
            &mut metadata,
            RAW,
            DataLimits::default(),
        )
        .unwrap();
    }
    assert_eq!(before, (metadata.as_ptr(), metadata.capacity()));
}

#[test]
fn encoding_preserves_the_previous_frame_on_every_bound_failure() {
    let records = [Record {
        encoding: ozzy_proto::data::Encoding::Raw,
        message_id: MessageId::from_bytes([7; 16]),
        parts: &[b"ab", b"", b"cd"],
    }];
    let limits = DataLimits::default();
    let mut metadata = Vec::with_capacity(131);
    encode_append(envelope(), request(&records), &mut metadata, RAW, limits).unwrap();
    let original = metadata.clone();
    let pointer = metadata.as_ptr();
    for restricted in [
        DataLimits {
            max_records: 0,
            ..limits
        },
        DataLimits {
            max_parts: 2,
            ..limits
        },
        DataLimits {
            envelope: EnvelopeLimits {
                max_metadata_bytes: 124,
                ..limits.envelope
            },
            ..limits
        },
        DataLimits {
            envelope: EnvelopeLimits {
                max_payload_bytes: 3,
                ..limits.envelope
            },
            ..limits
        },
    ] {
        assert!(
            encode_append(
                envelope(),
                request(&records),
                &mut metadata,
                RAW,
                restricted
            )
            .is_err()
        );
        assert_eq!(metadata, original);
        assert_eq!(metadata.as_ptr(), pointer);
    }
    let no_parts = [Record {
        parts: &[],
        ..records[0]
    }];
    for invalid in [
        request(&[]),
        request(&no_parts),
        Append {
            owner_epoch: 0,
            ..request(&records)
        },
        Append {
            key: AppendKey {
                first_sequence: u64::MAX,
                ..request(&records).key
            },
            ..request(&records)
        },
    ] {
        assert!(encode_append(envelope(), invalid, &mut metadata, RAW, limits).is_err());
        assert_eq!(metadata, original);
    }
    let mut small = vec![99];
    assert_eq!(
        encode_append(envelope(), request(&records), &mut small, RAW, limits),
        Err(CodecError::Capacity)
    );
    assert_eq!(small, [99]);
}

#[test]
fn record_iterators_are_independent_and_preserve_empty_records() {
    let records = [
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([7; 16]),
            parts: &[b"a", b"b"],
        },
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([8; 16]),
            parts: &[b""],
        },
        Record {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([9; 16]),
            parts: &[b"c", b"", b"d"],
        },
    ];
    let mut metadata = Vec::with_capacity(1024);
    let mut payload = Vec::with_capacity(1024);
    let limits = DataLimits {
        max_records: 3,
        max_parts: 6,
        ..DataLimits::default()
    };
    let header = raw(request(&records), &mut metadata, &mut payload, limits).unwrap();
    let packet = decode_packet(&[&header, &metadata, &payload], limits.envelope).unwrap();
    let decoded = decode_records(&metadata[95..], &payload, 5, limits).unwrap();
    assert_eq!(decoded.len(), 3);
    let mut iter = decoded.iter();
    let mut first = iter.next().unwrap();
    assert_eq!(first.parts.next(), Some(b"a".as_slice()));
    assert_eq!(
        iter.next().unwrap().parts.collect::<Vec<_>>(),
        [b"".as_slice()]
    );
    assert_eq!(
        iter.next().unwrap().parts.collect::<Vec<_>>(),
        [b"c".as_slice(), b"", b"d"]
    );
    assert!(iter.next().is_none());
    assert!(iter.next().is_none());
    assert_eq!(first.parts.next(), Some(b"b".as_slice()));
    assert!(first.parts.next().is_none());
    assert!(
        validate_append(
            packet,
            DataLimits {
                max_parts: 5,
                ..limits
            }
        )
        .is_err()
    );
    assert!(
        validate_append(
            packet,
            DataLimits {
                max_records: 2,
                ..limits
            }
        )
        .is_err()
    );
}
