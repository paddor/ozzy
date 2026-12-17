//! `DescribeGroups` and `ListGroups` in every version, against hand-written
//! bytes from Kafka's schemas.

use super::*;
use crate::groups::record::ImageMember;
use bytes::Bytes;
use std::time::Duration;

fn describe_request(version: i16, groups: &[&str]) -> Vec<u8> {
    let flexible = Api::DescribeGroups.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.count(Some(groups.len()), flexible);
    for group in groups {
        writer.string(group, flexible);
    }
    if version >= 3 {
        writer.bool(true);
    }
    writer.tags(flexible);
    out
}

#[test]
fn describe_requests_are_read_in_every_version() {
    for version in 0..=6 {
        let bytes = describe_request(version, &["a", "b"]);
        let mut reader = Reader::new(&bytes);
        assert_eq!(read_describe(&mut reader, version, 2), Ok(vec!["a", "b"]));
        assert_eq!(reader.remaining(), 0);
        let read = read_describe(&mut Reader::new(&bytes), version, 1);
        assert_eq!(read, Err(Malformed), "over the bound");
        for cut in 0..bytes.len() {
            let read = read_describe(&mut Reader::new(&bytes[..cut]), version, 2);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

fn described() -> Described {
    Described {
        state: "Stable",
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
        members: vec![ImageMember {
            member: "m".to_owned(),
            instance: Some("i".to_owned()),
            client: "c".to_owned(),
            host: "/h".to_owned(),
            session: Duration::from_secs(10),
            rebalance: Duration::from_secs(10),
            subscription: Bytes::from_static(b"s"),
            assignment: Bytes::from_static(b"a"),
        }],
    }
}

#[test]
fn describe_answers_have_kafkas_layout() {
    let answer = |version| {
        let mut out = Vec::new();
        write_describe(
            &mut Writer::new(&mut out),
            version,
            &[("g", 0, described())],
        );
        out
    };
    let group: &[u8] = &[
        0, 0, // error
        0, 1, b'g', // group
        0, 6, b'S', b't', b'a', b'b', b'l', b'e', // state
        0, 8, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r', // protocol type
        0, 5, b'r', b'a', b'n', b'g', b'e', // protocol
        0, 0, 0, 1, // members
        0, 1, b'm', // member
    ];
    let rest: &[u8] = &[
        0, 1, b'c', // client
        0, 2, b'/', b'h', // host
        0, 0, 0, 1, b's', // metadata
        0, 0, 0, 1, b'a', // assignment
    ];
    let v0 = [&[0, 0, 0, 1][..], group, rest].concat();
    assert_eq!(answer(0), v0);
    let v1 = [&[0, 0, 0, 0][..], &v0].concat();
    assert_eq!(answer(1), v1);
    let operations = i32::MIN.to_be_bytes();
    let v3 = [&v1[..], &operations].concat();
    assert_eq!(answer(3), v3);
    let instance: &[u8] = &[0, 1, b'i'];
    let v4 = [
        &[0, 0, 0, 0, 0, 0, 0, 1][..],
        group,
        instance,
        rest,
        &operations,
    ]
    .concat();
    assert_eq!(answer(4), v4);
    let v5 = answer(5);
    assert_eq!(&v5[..6], &[0, 0, 0, 0, 2, 0], "compact counts");
    assert_eq!(v5.last(), Some(&0), "tagged fields");
    // Version 6 adds a null message after the error.
    let mut v6 = v5.clone();
    v6.insert(7, 0);
    assert_eq!(answer(6), v6);
}

#[test]
fn an_unknown_group_is_dead_and_from_version_6_not_found() {
    let unknown = [("g", error::GROUP_ID_NOT_FOUND, Described::dead())];
    for version in 0..=6 {
        let mut out = Vec::new();
        write_describe(&mut Writer::new(&mut out), version, &unknown);
        let flexible = Api::DescribeGroups.flexible(version);
        let mut reader = Reader::new(&out);
        if version >= 1 {
            assert_eq!(reader.i32(), Ok(0));
        }
        assert_eq!(reader.count(flexible, 1), Ok(Some(1)));
        let code = reader.i16().unwrap();
        if version >= 6 {
            assert_eq!(code, error::GROUP_ID_NOT_FOUND);
            assert!(reader.nullable_string(flexible).unwrap().is_some());
        } else {
            assert_eq!(code, error::NONE, "version {version}");
        }
        assert_eq!(reader.string(flexible), Ok("g"));
        assert_eq!(reader.string(flexible), Ok("Dead"));
    }
}

fn list_request(version: i16, list: &List<'_>) -> Vec<u8> {
    let flexible = Api::ListGroups.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    let mut names = |names: &[&str]| {
        writer.count(Some(names.len()), flexible);
        for name in names {
            writer.string(name, flexible);
        }
    };
    if version >= 4 {
        names(&list.states);
    }
    if version >= 5 {
        names(&list.types);
    }
    writer.tags(flexible);
    out
}

#[test]
fn list_requests_are_read_in_every_version() {
    for version in 0..=5 {
        let list = List {
            states: if version >= 4 { vec!["Stable"] } else { vec![] },
            types: if version >= 5 {
                vec!["classic"]
            } else {
                vec![]
            },
        };
        let bytes = list_request(version, &list);
        let mut reader = Reader::new(&bytes);
        assert_eq!(List::read(&mut reader, version, 1), Ok(list));
        assert_eq!(reader.remaining(), 0);
        for cut in 0..bytes.len() {
            let read = List::read(&mut Reader::new(&bytes[..cut]), version, 1);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

#[test]
fn list_filters_admit_by_state_and_type() {
    let listed = Listed {
        group: "g".to_owned(),
        protocol_type: "consumer".to_owned(),
        state: "Stable",
    };
    let admits = |states: Vec<&str>, types: Vec<&str>| List { states, types }.admits(&listed);
    assert!(admits(vec![], vec![]));
    assert!(
        admits(vec!["stable"], vec![]),
        "Kafka matches states without case"
    );
    assert!(!admits(vec!["Empty"], vec![]));
    assert!(admits(vec![], vec!["Classic"]));
    assert!(!admits(vec![], vec!["consumer"]));
}

#[test]
fn list_answers_have_kafkas_layout() {
    let listed = [Listed {
        group: "g".to_owned(),
        protocol_type: "consumer".to_owned(),
        state: "Empty",
    }];
    let answer = |version, error| {
        let mut out = Vec::new();
        write_list(&mut Writer::new(&mut out), version, error, &listed);
        out
    };
    let group: &[u8] = &[
        0, 1, b'g', 0, 8, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r',
    ];
    let v0 = [&[0, 14, 0, 0, 0, 1][..], group].concat();
    assert_eq!(answer(0, error::COORDINATOR_LOAD_IN_PROGRESS), v0);
    let v1 = [&[0, 0, 0, 0][..], &v0].concat();
    assert_eq!(answer(1, error::COORDINATOR_LOAD_IN_PROGRESS), v1);
    let v5: &[u8] = &[
        0, 0, 0, 0, 0, 0, 2, // throttle, error, groups
        2, b'g', 9, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r', // name, type
        6, b'E', b'm', b'p', b't', b'y', // state
        8, b'c', b'l', b'a', b's', b's', b'i', b'c', 0, // group type, tags
        0,
    ];
    assert_eq!(answer(5, error::NONE), v5);
}
