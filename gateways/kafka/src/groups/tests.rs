//! The groups topic's records and rules.

use super::record::{
    self, Committed, Key, Mark, MarkKey, OffsetKey, Pending, PendingKey, Said, Value,
};
use crate::api::sentinel;
use crate::declared::Declared;
use crate::groups::record::{Image, ImageMember};
use crate::wire::Malformed;
use bytes::Bytes;
use std::time::Duration;

fn image() -> Image {
    Image {
        group: "g".to_owned(),
        generation: 3,
        protocol_type: Some("consumer".to_owned()),
        protocol: Some("range".to_owned()),
        leader: Some("m".to_owned()),
        members: vec![ImageMember {
            member: "m".to_owned(),
            instance: None,
            client: "c".to_owned(),
            host: "/h".to_owned(),
            session: Duration::from_secs(45),
            rebalance: Duration::from_mins(5),
            subscription: Bytes::from_static(b"s"),
            assignment: Bytes::from_static(b"a"),
        }],
    }
}

fn group_key() -> Key {
    Key::Group("g".to_owned())
}

fn offset_key() -> Key {
    Key::Offset(OffsetKey {
        group: "g".to_owned(),
        topic: "t".to_owned(),
        partition: 7,
    })
}

fn committed() -> Committed {
    Committed {
        offset: 42,
        epoch: sentinel::NO_EPOCH,
        metadata: "m".to_owned(),
        time: 1000,
    }
}

fn pending_key() -> Key {
    Key::Pending(PendingKey {
        group: "g".to_owned(),
        producer: 258,
        topic: "t".to_owned(),
        partition: 7,
    })
}

fn pending() -> Pending {
    Pending {
        epoch: 3,
        offset: committed(),
    }
}

fn mark_key() -> Key {
    Key::Mark(MarkKey {
        group: "g".to_owned(),
        producer: 258,
    })
}

const MARK: Mark = Mark {
    number: 4,
    epoch: 3,
    committed: true,
    time: 1000,
};

/// A record of each kind.
fn samples() -> [(Key, Value); 4] {
    [
        (group_key(), Value::Group(image())),
        (offset_key(), Value::Offset(committed())),
        (pending_key(), Value::Pending(pending())),
        (mark_key(), Value::Mark(MARK)),
    ]
}

/// What a record says that repeats none.
fn said(key: &Key, value: Option<Value>) -> Said {
    Said {
        key: key.clone(),
        value,
        repeats: None,
    }
}

/// The parts of a record that sets `key` to `value`.
fn parts(key: &Key, value: &Value) -> [Bytes; 2] {
    let parts = record::encode(key, Some(value), usize::MAX);
    parts.try_into().unwrap()
}

#[test]
fn a_group_record_has_the_documented_layout() {
    let [key, value] = parts(&group_key(), &Value::Group(image()));
    assert_eq!(&key[..], b"OZKG\x01\x01\x00\x01g");
    let expected: &[u8] = &[
        0, 0, 0, 3, // generation
        0, 8, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r', // protocol type
        0, 5, b'r', b'a', b'n', b'g', b'e', // protocol
        0, 1, b'm', // leader
        0, 0, 0, 1, // members
        0, 1, b'm', // member ID
        0xff, 0xff, // no instance ID
        0, 1, b'c', // client ID
        0, 2, b'/', b'h', // host
        0, 0, 0xaf, 0xc8, // session timeout, 45000
        0, 4, 0x93, 0xe0, // rebalance timeout, 300000
        0, 0, 0, 1, b's', // subscription
        0, 0, 0, 1, b'a', // assignment
    ];
    assert_eq!(&value[..], expected);
}

#[test]
fn an_offset_record_has_the_documented_layout() {
    let [key, value] = parts(&offset_key(), &Value::Offset(committed()));
    assert_eq!(&key[..], b"OZKG\x01\x02\x00\x01g\x00\x01t\x00\x00\x00\x07");
    let expected: &[u8] = &[
        0, 0, 0, 0, 0, 0, 0, 42, // offset
        0xff, 0xff, 0xff, 0xff, // leader epoch
        0, 1, b'm', // metadata
        0, 0, 0, 0, 0, 0, 0x03, 0xe8, // commit time
    ];
    assert_eq!(&value[..], expected);
}

#[test]
fn records_about_transactions_have_the_documented_layout() {
    let [key, value] = parts(&pending_key(), &Value::Pending(pending()));
    let expected = b"OZKG\x01\x03\x00\x01g\0\0\0\0\0\0\x01\x02\x00\x01t\x00\x00\x00\x07";
    assert_eq!(&key[..], expected);
    let expected: &[u8] = &[
        0, 3, // producer epoch
        0, 0, 0, 0, 0, 0, 0, 42, // offset
        0xff, 0xff, 0xff, 0xff, // leader epoch
        0, 1, b'm', // metadata
        0, 0, 0, 0, 0, 0, 0x03, 0xe8, // commit time
    ];
    assert_eq!(&value[..], expected);
    let [key, value] = parts(&mark_key(), &Value::Mark(MARK));
    assert_eq!(&key[..], b"OZKG\x01\x04\x00\x01g\0\0\0\0\0\0\x01\x02");
    let expected: &[u8] = &[
        0, 0, 0, 0, 0, 0, 0, 4, // number
        0, 3, // producer epoch from then on
        1, // committed
        0, 0, 0, 0, 0, 0, 0x03, 0xe8, // time
    ];
    assert_eq!(&value[..], expected);
}

#[test]
fn only_a_first_mark_is_another_gateway_s() {
    for (key, value) in samples() {
        let mut parts = parts(&key, &value).to_vec();
        let mark = matches!(key, Key::Mark(_));
        assert_eq!(record::marks(&parts), mark, "{key:?}");
        assert!(!record::marks(&parts[..1]), "a deletion");
        parts.push(record::repeated(9));
        assert!(!record::marks(&parts), "a repeated one");
    }
    assert!(!record::marks(&[]));
}

#[test]
fn records_read_back_whole_or_without_blobs() {
    for (key, value) in samples() {
        let mut parts = parts(&key, &value).to_vec();
        let read = record::read(&parts);
        assert_eq!(read, Ok(Some(said(&key, Some(value.clone())))));
        let deleted = record::read(&parts[..1]);
        assert_eq!(deleted, Ok(Some(said(&key, None))), "a key alone deletes");
        assert_eq!(record::encode(&key, None, usize::MAX), &parts[..1]);
        parts.push(record::repeated(258));
        let mut again = said(&key, Some(value));
        again.repeats = Some(258);
        assert_eq!(record::read(&parts), Ok(Some(again)));
    }
    let kept = image();
    let mut slim = kept.clone();
    slim.members[0].subscription = Bytes::new();
    slim.members[0].assignment = Bytes::new();
    let whole = parts(&group_key(), &Value::Group(kept.clone()));
    let most = whole[0].len() + whole[1].len() - 1;
    let cut = record::encode(&group_key(), Some(&Value::Group(kept)), most);
    let read = Ok(Some(said(&group_key(), Some(Value::Group(slim)))));
    assert_eq!(record::read(&cut), read, "too long: without blobs");
}

#[test]
fn foreign_records_are_skipped_and_damaged_ones_refused() {
    assert_eq!(record::read(&[]), Ok(None));
    assert_eq!(record::read(&[Bytes::from_static(b"native")]), Ok(None));
    for (key, value) in samples() {
        let [key, value] = parts(&key, &value);
        for cut in 4..key.len() {
            let read = record::read(&[key.slice(..cut), value.clone()]);
            assert_eq!(read, Err(Malformed), "key cut at {cut}");
        }
        for cut in 0..value.len() {
            let read = record::read(&[key.clone(), value.slice(..cut)]);
            assert_eq!(read, Err(Malformed), "value cut at {cut}");
        }
        let mut longer = value.to_vec();
        longer.push(0);
        assert_eq!(record::read(&[key.clone(), longer.into()]), Err(Malformed));
        let mut later = key.to_vec();
        later[4] = 2;
        assert_eq!(record::read(&[later.into(), value.clone()]), Err(Malformed));
        let mut kind = key.to_vec();
        kind[5] = 9;
        assert_eq!(record::read(&[kind.into(), value.clone()]), Err(Malformed));
        let short = Bytes::from_static(b"1234567");
        let read = record::read(&[key.clone(), value.clone(), short]);
        assert_eq!(read, Err(Malformed), "no offset");
        let four = [key, value, record::repeated(1), Bytes::new()];
        assert_eq!(record::read(&four), Err(Malformed));
    }
}

#[test]
fn a_hostile_member_count_is_refused_before_it_allocates() {
    let [key, _] = parts(&group_key(), &Value::Group(image()));
    let mut value = vec![0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    value.extend_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(record::read(&[key, value.into()]), Err(Malformed));
}

#[test]
fn the_groups_topic_keeps_by_bytes_over_eight_segments() {
    let good = Declared {
        partitions: 16,
        segment_bytes: 8 << 20,
        max_age_secs: None,
        max_bytes: Some(64 << 20),
        delayed: false,
    };
    assert_eq!(good.check("kafka-groups"), Ok(()));
    let refused = [
        Declared {
            max_age_secs: Some(86_400),
            ..good
        },
        Declared {
            max_bytes: None,
            ..good
        },
        Declared {
            max_bytes: Some((64 << 20) - 1),
            ..good
        },
        Declared {
            delayed: true,
            ..good
        },
        Declared {
            partitions: 0,
            ..good
        },
    ];
    for declared in refused {
        assert!(declared.check("kafka-groups").is_err(), "{declared:?}");
    }
}
