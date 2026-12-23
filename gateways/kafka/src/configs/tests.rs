use super::*;

const ORDERS: Topic = Topic {
    segment_bytes: 1 << 30,
    retention_secs: Some(86_400),
    retention_bytes: None,
    copies: 2,
    created: false,
};

/// A request body asking for `resources`, written by the gateway's own
/// writer.
fn request(version: i16, resources: &[(i8, &str, Option<&[&str]>)]) -> Vec<u8> {
    let flexible = Api::DescribeConfigs.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.count(Some(resources.len()), flexible);
    for (kind, name, names) in resources {
        writer.i8(*kind);
        writer.string(name, flexible);
        writer.count(names.map(<[&str]>::len), flexible);
        for name in names.unwrap_or_default() {
            writer.string(name, flexible);
        }
        writer.tags(flexible);
    }
    if version >= 1 {
        writer.bool(true);
    }
    if version >= 3 {
        writer.bool(true);
    }
    writer.tags(flexible);
    out
}

#[test]
fn requests_are_read_in_kafkas_layouts() {
    #[rustfmt::skip]
    let version_0 = [
        0x00, 0x00, 0x00, 0x02,             // two resources
        0x02, 0x00, 0x01, b't',             // topic "t"
        0xff, 0xff, 0xff, 0xff,             // every config
        0x04, 0x00, 0x01, b'0',             // broker "0"
        0x00, 0x00, 0x00, 0x01,             // one config name
        0x00, 0x02, b'a', b'b',             // "ab"
    ];
    #[rustfmt::skip]
    let version_4 = [
        0x03,                               // two resources, compact
        0x02, 0x02, b't', 0x00, 0x00,       // topic "t", every config, tags
        0x04, 0x02, b'0', 0x02, 0x03, b'a', b'b', 0x00, // broker "0", "ab", tags
        0x01, 0x00,                         // synonyms, documentation
        0x00,                               // tags
    ];
    let expected = vec![
        Resource {
            kind: TOPIC,
            name: "t",
            names: None,
        },
        Resource {
            kind: BROKER,
            name: "0",
            names: Some(vec!["ab"]),
        },
    ];
    for (version, bytes) in [(0, &version_0[..]), (4, &version_4[..])] {
        let mut reader = Reader::new(bytes);
        assert_eq!(
            read(&mut reader, version, 8),
            Ok(expected.clone()),
            "version {version}"
        );
        assert_eq!(reader.remaining(), 0, "version {version}");
    }
}

#[test]
fn requests_are_read_in_every_version_and_cut_ones_refused() {
    let asked: [(i8, &str, Option<&[&str]>); 2] = [
        (TOPIC, "orders", Some(&["segment.bytes", "retention.ms"])),
        (BROKER, "", None),
    ];
    for version in 0..=4 {
        let bytes = request(version, &asked);
        let mut reader = Reader::new(&bytes);
        let read = read(&mut reader, version, 8).unwrap();
        assert_eq!(reader.remaining(), 0, "version {version}");
        let expected: Vec<_> = (asked.iter())
            .map(|&(kind, name, asked)| Resource {
                kind,
                name,
                names: asked.map(<[&str]>::to_vec),
            })
            .collect();
        assert_eq!(read, expected, "version {version}");
        for end in 0..bytes.len() {
            let mut reader = Reader::new(&bytes[..end]);
            assert_eq!(
                read_cut(&mut reader, version),
                Err(Malformed),
                "version {version} cut at {end}"
            );
        }
    }
}

fn read_cut(reader: &mut Reader<'_>, version: i16) -> Result<(), Malformed> {
    read(reader, version, 8).map(drop)
}

#[test]
fn requests_past_their_bounds_are_refused() {
    let names: Vec<&str> = vec!["a"; 3];
    for version in 0..=4 {
        let three = request(version, &[(TOPIC, "a", None); 3]);
        assert_eq!(read(&mut Reader::new(&three), version, 2), Err(Malformed));
        assert!(read(&mut Reader::new(&three), version, 3).is_ok());
        let long = request(version, &[(TOPIC, "a", Some(&names))]);
        assert_eq!(read(&mut Reader::new(&long), version, 2), Err(Malformed));
        assert!(read(&mut Reader::new(&long), version, 3).is_ok());
    }
}

#[test]
fn a_topic_tells_what_the_deployment_sets_and_kafkas_defaults_otherwise() {
    let entries = ORDERS.entries();
    let found = |name| entries.iter().find(|entry| entry.name == name).unwrap();
    assert_eq!(
        *found("retention.ms"),
        Entry {
            name: "retention.ms",
            value: "86400000".to_owned(),
            source: SET_FOR_TOPIC,
            kind: LONG,
            read_only: true,
        }
    );
    assert_eq!(found("retention.bytes").value, "-1");
    assert_eq!(found("retention.bytes").source, DEFAULT);
    assert_eq!(found("segment.bytes").value, "1073741824");
    assert_eq!(found("min.insync.replicas").value, "2");
    assert_eq!(found("cleanup.policy").value, "delete");
    assert!(entries.is_sorted_by_key(|entry| entry.name));
}

#[test]
fn resources_are_described_as_kafka_answers_them() {
    let asked = [
        Resource {
            kind: TOPIC,
            name: "orders",
            names: Some(vec!["segment.bytes", "no.such.config"]),
        },
        Resource {
            kind: TOPIC,
            name: "unknown",
            names: None,
        },
        Resource {
            kind: BROKER,
            name: "",
            names: None,
        },
        Resource {
            kind: BROKER,
            name: "1",
            names: None,
        },
        Resource {
            kind: BROKER,
            name: "2",
            names: None,
        },
        // A group's configs.
        Resource {
            kind: 32,
            name: "g",
            names: None,
        },
    ];
    let topic = |name: &str| {
        (name == "orders")
            .then_some(ORDERS)
            .ok_or(error::UNKNOWN_TOPIC_OR_PARTITION)
    };
    let described = describe(&asked, topic, 1);
    let codes: Vec<_> = described.iter().map(|one| (one.kind, one.error)).collect();
    assert_eq!(
        codes,
        [
            (TOPIC, error::NONE),
            (TOPIC, error::UNKNOWN_TOPIC_OR_PARTITION),
            (BROKER, error::NONE),
            (BROKER, error::NONE),
            (BROKER, error::INVALID_REQUEST),
            (32, error::INVALID_REQUEST),
        ]
    );
    let names: Vec<_> = described[0]
        .entries
        .iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(names, ["segment.bytes"]);
    assert!(described[1..].iter().all(|one| one.entries.is_empty()));
    assert!(described[4].message.is_some());
    let all = describe(&asked[..1], |_| Ok(ORDERS), 1);
    assert_eq!(all[0].entries.len(), 1);
    let every = [Resource {
        names: None,
        ..asked[0].clone()
    }];
    assert_eq!(describe(&every, topic, 1)[0].entries, ORDERS.entries());
}

#[test]
fn answers_are_written_in_kafkas_layouts() {
    let described = [Described {
        error: error::NONE,
        message: None,
        kind: TOPIC,
        name: "t",
        entries: vec![Entry {
            name: "a",
            value: "1".to_owned(),
            source: DEFAULT,
            kind: INT,
            read_only: true,
        }],
    }];
    let answer = |version| {
        let mut out = Vec::new();
        write(&mut Writer::new(&mut out), version, &described);
        out
    };
    #[rustfmt::skip]
    let version_0 = [
        0x00, 0x00, 0x00, 0x00,             // throttle time
        0x00, 0x00, 0x00, 0x01,             // one resource
        0x00, 0x00, 0xff, 0xff,             // no error, no message
        0x02, 0x00, 0x01, b't',             // topic "t"
        0x00, 0x00, 0x00, 0x01,             // one config
        0x00, 0x01, b'a', 0x00, 0x01, b'1', // "a" = "1"
        0x01, 0x01, 0x00,                   // read-only, default, not sensitive
    ];
    assert_eq!(answer(0), version_0);
    #[rustfmt::skip]
    let version_1 = [
        0x00, 0x00, 0x00, 0x00,             // throttle time
        0x00, 0x00, 0x00, 0x01,             // one resource
        0x00, 0x00, 0xff, 0xff,             // no error, no message
        0x02, 0x00, 0x01, b't',             // topic "t"
        0x00, 0x00, 0x00, 0x01,             // one config
        0x00, 0x01, b'a', 0x00, 0x01, b'1', // "a" = "1"
        0x01, 0x05, 0x00,                   // read-only, Kafka's default, not sensitive
        0x00, 0x00, 0x00, 0x00,             // no synonyms
    ];
    assert_eq!(answer(1), version_1);
    #[rustfmt::skip]
    let version_4 = [
        0x00, 0x00, 0x00, 0x00,             // throttle time
        0x02,                               // one resource, compact
        0x00, 0x00, 0x00,                   // no error, no message
        0x02, 0x02, b't',                   // topic "t"
        0x02,                               // one config
        0x02, b'a', 0x02, b'1',             // "a" = "1"
        0x01, 0x05, 0x00,                   // read-only, Kafka's default, not sensitive
        0x01,                               // no synonyms
        0x03, 0x00,                         // an int, no documentation
        0x00,                               // config tags
        0x00,                               // resource tags
        0x00,                               // tags
    ];
    assert_eq!(answer(4), version_4);
}
