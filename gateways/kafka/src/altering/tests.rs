use super::*;
use crate::configs::{BROKER, TOPIC};

const APIS: [(Api, i16); 2] = [(Api::AlterConfigs, 2), (Api::IncrementalAlterConfigs, 1)];

fn set<'a>(name: &'a str, value: &'a str) -> Change<'a> {
    Change {
        name,
        operation: Operation::Set,
        value: Some(value),
    }
}

/// Bytes written out by hand from Kafka's protocol guide.
#[test]
fn requests_are_read_in_kafkas_layouts() {
    #[rustfmt::skip]
    let whole_0 = [
        0x00, 0x00, 0x00, 0x02,             // two resources
        0x02, 0x00, 0x01, b't',             // topic "t"
        0x00, 0x00, 0x00, 0x01,             // one config
        0x00, 0x02, b'a', b'b',             // "ab"
        0x00, 0x01, b'7',                   // "7"
        0x04, 0x00, 0x01, b'0',             // broker "0"
        0x00, 0x00, 0x00, 0x00,             // no config
        0x01,                               // validate only
    ];
    #[rustfmt::skip]
    let whole_2 = [
        0x03,                               // two resources, compact
        0x02, 0x02, b't', 0x02,             // topic "t", one config
        0x03, b'a', b'b', 0x02, b'7', 0x00, // "ab", "7", tags
        0x00,                               // tags
        0x04, 0x02, b'0', 0x01, 0x00,       // broker "0", no config, tags
        0x01, 0x00,                         // validate only, tags
    ];
    let expected = Alter {
        resources: vec![
            Alterable {
                kind: TOPIC,
                name: "t",
                changes: vec![set("ab", "7")],
            },
            Alterable {
                kind: BROKER,
                name: "0",
                changes: Vec::new(),
            },
        ],
        replaces: true,
        validate_only: true,
    };
    for (version, bytes) in [(0, &whole_0[..]), (1, &whole_0), (2, &whole_2)] {
        let mut reader = Reader::new(bytes);
        let read = Alter::read(&mut reader, Api::AlterConfigs, version, 2);
        assert_eq!(read.as_ref(), Ok(&expected), "version {version}");
        assert_eq!(reader.remaining(), 0);
    }

    #[rustfmt::skip]
    let some_0 = [
        0x00, 0x00, 0x00, 0x01,             // one resource
        0x02, 0x00, 0x01, b't',             // topic "t"
        0x00, 0x00, 0x00, 0x03,             // three configs
        0x00, 0x01, b'a', 0x00, 0x00, 0x01, b'7', // set "a" to "7"
        0x00, 0x01, b'b', 0x01, 0xff, 0xff, // delete "b", no value
        0x00, 0x01, b'c', 0x02, 0x00, 0x01, b'8', // append "8" to "c"
        0x00,                               // do it
    ];
    #[rustfmt::skip]
    let some_1 = [
        0x02,                               // one resource, compact
        0x02, 0x02, b't', 0x04,             // topic "t", three configs
        0x02, b'a', 0x00, 0x02, b'7', 0x00, // set "a" to "7", tags
        0x02, b'b', 0x01, 0x00, 0x00,       // delete "b", no value, tags
        0x02, b'c', 0x02, 0x02, b'8', 0x00, // append "8" to "c", tags
        0x00, 0x00, 0x00,                   // tags, do it, tags
    ];
    let expected = Alter {
        resources: vec![Alterable {
            kind: TOPIC,
            name: "t",
            changes: vec![
                set("a", "7"),
                Change {
                    name: "b",
                    operation: Operation::Delete,
                    value: None,
                },
                Change {
                    name: "c",
                    operation: Operation::Other,
                    value: Some("8"),
                },
            ],
        }],
        replaces: false,
        validate_only: false,
    };
    for (version, bytes) in [(0, &some_0[..]), (1, &some_1)] {
        let read = |bytes, most| {
            let mut reader = Reader::new(bytes);
            Alter::read(&mut reader, Api::IncrementalAlterConfigs, version, most)
        };
        assert_eq!(read(bytes, 3).as_ref(), Ok(&expected), "version {version}");
        // Three configs in all are one too many for two.
        assert_eq!(read(bytes, 2), Err(Malformed));
        for cut in 0..bytes.len() {
            assert_eq!(read(&bytes[..cut], 3), Err(Malformed), "{cut} bytes");
        }
    }
}

#[test]
fn answers_are_written_in_kafkas_layouts() {
    let altered = [
        Altered {
            error: 0,
            message: None,
            kind: TOPIC,
            name: "t",
        },
        Altered {
            error: 40,
            message: Some("no".to_owned()),
            kind: TOPIC,
            name: "u",
        },
    ];
    #[rustfmt::skip]
    let fixed = [
        0x00, 0x00, 0x00, 0x00,             // throttle time
        0x00, 0x00, 0x00, 0x02,             // two resources
        0x00, 0x00, 0xff, 0xff,             // no error, no message
        0x02, 0x00, 0x01, b't',             // topic "t"
        0x00, 0x28, 0x00, 0x02, b'n', b'o', // error 40, "no"
        0x02, 0x00, 0x01, b'u',             // topic "u"
    ];
    #[rustfmt::skip]
    let compact = [
        0x00, 0x00, 0x00, 0x00,             // throttle time
        0x03,                               // two resources, compact
        0x00, 0x00, 0x00,                   // no error, no message
        0x02, 0x02, b't', 0x00,             // topic "t", tags
        0x00, 0x28, 0x03, b'n', b'o',       // error 40, "no"
        0x02, 0x02, b'u', 0x00,             // topic "u", tags
        0x00,                               // tags
    ];
    for (api, last) in APIS {
        assert_eq!(api.versions(), (0, last));
        for version in 0..=last {
            let mut out = Vec::new();
            write(&mut Writer::new(&mut out), api, version, &altered);
            let expected = if version == last {
                &compact[..]
            } else {
                &fixed
            };
            assert_eq!(out, expected, "{api:?} {version}");
        }
    }
}
