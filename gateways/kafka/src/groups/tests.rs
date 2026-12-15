//! The groups topic's records and rules.

use super::record::{self, Entry};
use super::topic::Declared;
use crate::coordinator::{Image, ImageMember};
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

#[test]
fn a_group_record_has_the_documented_layout() {
    let [key, value] = record::group(&image(), true);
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
fn group_records_read_back_whole_or_without_blobs() {
    let kept = image();
    let parts = record::group(&kept, true);
    assert_eq!(
        record::read(&parts),
        Ok(Some(Entry::Group("g".to_owned(), Some(kept.clone()))))
    );
    let mut slim = kept.clone();
    slim.members[0].subscription = Bytes::new();
    slim.members[0].assignment = Bytes::new();
    let parts = record::group(&kept, false);
    assert_eq!(
        record::read(&parts),
        Ok(Some(Entry::Group("g".to_owned(), Some(slim))))
    );
    let key = parts[0].clone();
    assert_eq!(
        record::read(&[key]),
        Ok(Some(Entry::Group("g".to_owned(), None))),
        "a key alone deletes the group"
    );
}

#[test]
fn foreign_records_are_skipped_and_damaged_ones_refused() {
    assert_eq!(record::read(&[]), Ok(None));
    assert_eq!(record::read(&[Bytes::from_static(b"native")]), Ok(None));
    let [key, value] = record::group(&image(), true);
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
    let third = Bytes::new();
    assert_eq!(record::read(&[key, value, third]), Err(Malformed));
}

#[test]
fn a_hostile_member_count_is_refused_before_it_allocates() {
    let [key, _] = record::group(&image(), true);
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
    assert_eq!(good.check(), Ok(()));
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
        assert!(declared.check().is_err(), "{declared:?}");
    }
}
