use super::*;

fn idle() -> Idle {
    Idle {
        producer: 258,
        epoch: 3,
        before: 2,
        timeout_ms: 60_000,
        committed: Some(true),
    }
}

/// `what` with the documented bytes of its kind and its fields.
fn decisions() -> Vec<(What, u8, &'static [u8])> {
    let open = |group: Option<&str>| What::Open {
        group: group.map(str::to_owned),
    };
    let end = |commit| What::End { commit, epoch: 3 };
    let never = Idle::new(258, 60_000);
    #[rustfmt::skip]
    let decisions: Vec<(What, u8, &[u8])> = vec![
        (What::Idle(idle()), 1, &[
            0, 0, 0, 0, 0, 0, 1, 2, // producer ID
            0, 3, // epoch
            0, 2, // epoch before
            0, 0, 0xea, 0x60, // timeout
            1, // the last transaction was committed
        ]),
        (What::Idle(never), 1, &[
            0, 0, 0, 0, 0, 0, 1, 2, 0, 0, 0xff, 0xff, 0, 0, 0xea, 0x60, 0xff,
        ]),
        (open(Some("g")), 2, b"\0\x01g"),
        (open(None), 2, &[0xff, 0xff]),
        (end(true), 3, &[1, 0, 3]),
        (end(false), 3, &[0, 0, 3]),
        (What::Forget, 4, &[]),
    ];
    decisions
}

#[test]
fn decisions_have_the_documented_layout() {
    for (what, kind, fields) in decisions() {
        let made = Decision {
            number: 5,
            time: 1000,
            what,
        };
        let bytes = decision("tx", &made);
        let mut expected = b"OZKT\x01".to_vec();
        expected.push(kind);
        expected.extend_from_slice(b"\0\x02tx");
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 5]); // number
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0x03, 0xe8]); // time
        expected.extend_from_slice(fields);
        assert_eq!(&bytes[..], expected, "{made:?}");
        let parts = [bytes];
        assert_eq!(read(&parts), Ok(Some(Said::Decision("tx", made))));
    }
}

#[test]
fn a_staged_record_has_the_documented_header() {
    let header = Staged {
        id: "tx",
        producer: Producer {
            id: 258,
            epoch: 3,
            sequence: 9,
        },
        topic: "t",
        partition: 7,
    };
    let bytes = staged(&header);
    let expected: &[u8] = &[
        b'O', b'Z', b'K', b'T', 1, 5, // magic, version, kind
        0, 2, b't', b'x', // transactional ID
        0, 0, 0, 0, 0, 0, 1, 2, // producer ID
        0, 3, // epoch
        0, 0, 0, 9, // sequence
        0, 1, b't', // topic
        0, 0, 0, 7, // partition
    ];
    assert_eq!(&bytes[..], expected);
    let parts = [bytes, Bytes::from_static(b"value")];
    assert_eq!(read(&parts), Ok(Some(Said::Staged(header))));
}

#[test]
fn foreign_records_are_skipped_and_damaged_ones_refused() {
    assert_eq!(read(&[]), Ok(None));
    assert_eq!(read(&[Bytes::from_static(b"native")]), Ok(None));
    for (what, ..) in decisions() {
        let made = Decision {
            number: 5,
            time: 1000,
            what,
        };
        let whole = decision("tx", &made);
        for cut in 4..whole.len() {
            let parts = [whole.slice(..cut)];
            assert_eq!(read(&parts), Err(Malformed), "{made:?} cut at {cut}");
        }
        let with = |at: usize, byte: u8| {
            let mut bytes = whole.to_vec();
            bytes[at] = byte;
            Bytes::from(bytes)
        };
        assert_eq!(read(&[with(4, 2)]), Err(Malformed), "a later version");
        assert_eq!(read(&[with(5, 9)]), Err(Malformed), "an unknown kind");
        let longer = [&whole[..], &[0]].concat();
        assert_eq!(read(&[longer.into()]), Err(Malformed));
    }
}
