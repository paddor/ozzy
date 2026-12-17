//! `DeleteGroups` and `OffsetDelete` against hand-written bytes from
//! Kafka's schemas, and reading consumer subscriptions.

use super::*;
use crate::api::error;

fn groups_request(version: i16, groups: &[&str]) -> Vec<u8> {
    let flexible = Api::DeleteGroups.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.count(Some(groups.len()), flexible);
    for group in groups {
        writer.string(group, flexible);
    }
    writer.tags(flexible);
    out
}

#[test]
fn delete_groups_requests_are_read_in_every_version() {
    for version in 0..=2 {
        let bytes = groups_request(version, &["a", "bb"]);
        let mut reader = Reader::new(&bytes);
        assert_eq!(read_groups(&mut reader, version, 2), Ok(vec!["a", "bb"]));
        assert_eq!(reader.remaining(), 0);
        let read = read_groups(&mut Reader::new(&bytes), version, 1);
        assert_eq!(read, Err(Malformed), "over the bound");
        for cut in 0..bytes.len() {
            let read = read_groups(&mut Reader::new(&bytes[..cut]), version, 2);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

#[test]
fn delete_groups_answers_have_kafkas_layout() {
    let answer = |version| {
        let mut out = Vec::new();
        write_groups(
            &mut Writer::new(&mut out),
            version,
            &[("g", error::GROUP_ID_NOT_FOUND)],
        );
        out
    };
    // Throttle, one result: group "g", error 69.
    let v0 = [0, 0, 0, 0, 0, 0, 0, 1, 0, 1, b'g', 0, 69];
    assert_eq!(answer(0), v0);
    assert_eq!(answer(1), v0);
    // Compact array and string, a tag buffer per result and at the end.
    assert_eq!(answer(2), [0, 0, 0, 0, 2, 2, b'g', 0, 69, 0, 0]);
}

/// An `OffsetDelete` of group "g": topic "t", partitions 1 and 2.
const OFFSET_DELETE: [u8; 22] = [
    0, 1, b'g', 0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 2,
];

#[test]
fn offset_delete_requests_are_read_within_bounds() {
    let bytes = OFFSET_DELETE;
    let mut reader = Reader::new(&bytes);
    let read = OffsetDelete::read(&mut reader, 2);
    let expected = OffsetDelete {
        group: "g",
        topics: vec![("t", vec![1, 2])],
    };
    assert_eq!(read, Ok(expected));
    assert_eq!(reader.remaining(), 0);
    assert_eq!(
        OffsetDelete::read(&mut Reader::new(&bytes), 1),
        Err(Malformed)
    );
    for cut in 0..bytes.len() {
        let read = OffsetDelete::read(&mut Reader::new(&bytes[..cut]), 2);
        assert_eq!(read, Err(Malformed), "cut at {cut}");
    }
}

#[test]
fn offset_delete_answers_have_kafkas_layout() {
    let mut out = Vec::new();
    write_offsets(
        &mut Writer::new(&mut out),
        error::NONE,
        &[(
            "t",
            vec![(1, error::NONE), (2, error::GROUP_SUBSCRIBED_TO_TOPIC)],
        )],
    );
    let expected = [
        0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 2, 0, 86,
    ];
    assert_eq!(out, expected);
}

/// Kafka's consumer subscription: version 1, the topics, user data.
fn subscription(topics: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.i16(1);
    writer.count(Some(topics.len()), false);
    for topic in topics {
        writer.string(topic, false);
    }
    writer.nullable_bytes(None, false);
    out
}

#[test]
fn subscriptions_name_their_topics() {
    let bytes = subscription(&["orders", "audit"]);
    assert!(subscribes(&bytes, "audit"));
    assert!(subscribes(&bytes, "orders"));
    assert!(!subscribes(&bytes, "other"));
    assert!(!subscribes(&subscription(&[]), "orders"));
    assert!(
        subscribes(b"\x00", "orders"),
        "unreadable names every topic"
    );
}
