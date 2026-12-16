use super::*;

/// The body of a Metadata request for `topics`, or for every topic.
pub(crate) fn body(writer: &mut Writer<'_>, version: i16, topics: Option<&[&str]>) {
    let flexible = version >= 9;
    writer.count(topics.map(<[&str]>::len), flexible);
    for topic in topics.unwrap_or_default() {
        writer.string(topic, flexible);
        writer.tags(flexible);
    }
    writer.bool(true);
    if version >= 8 {
        writer.bool(false);
        writer.bool(false);
    }
    writer.tags(flexible);
}

/// A Metadata answer as a client reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Answer {
    pub(crate) brokers: Vec<Broker>,
    pub(crate) cluster: Option<String>,
    pub(crate) controller: i32,
    pub(crate) topics: Vec<Topic>,
}

fn ids(reader: &mut Reader<'_>, flexible: bool) -> Vec<i32> {
    let count = reader.count(flexible, 4).unwrap().unwrap();
    (0..count).map(|_| reader.i32().unwrap()).collect()
}

/// Read a whole Metadata answer body by the schema of `version`.
pub(crate) fn answer(reader: &mut Reader<'_>, version: i16) -> Answer {
    let flexible = version >= 9;
    let tags = |reader: &mut Reader<'_>| {
        reader.tags(flexible).unwrap();
    };
    assert_eq!(reader.i32(), Ok(0), "no throttling");
    let mut brokers = Vec::new();
    for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
        brokers.push(Broker {
            id: reader.i32().unwrap(),
            host: reader.string(flexible).unwrap().to_owned(),
            port: reader.i32().unwrap(),
        });
        assert_eq!(reader.nullable_string(flexible), Ok(None), "no rack");
        tags(reader);
    }
    let cluster = reader.nullable_string(flexible).unwrap().map(str::to_owned);
    let controller = reader.i32().unwrap();
    let mut topics = Vec::new();
    for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
        let error = reader.i16().unwrap();
        let name = reader.string(flexible).unwrap().to_owned();
        assert_eq!(reader.bool(), Ok(false), "no internal topics");
        let mut partitions = Vec::new();
        for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
            let error = reader.i16().unwrap();
            let index = reader.i32().unwrap();
            let leader = reader.i32().unwrap();
            let epoch = if version >= 7 {
                reader.i32().unwrap()
            } else {
                sentinel::NO_EPOCH
            };
            let replicas = ids(reader, flexible);
            assert_eq!(ids(reader, flexible), replicas, "every copy is in sync");
            if version >= 5 {
                assert_eq!(ids(reader, flexible), [0; 0], "no offline copies");
            }
            tags(reader);
            partitions.push(Partition {
                error,
                index,
                leader,
                epoch,
                replicas,
            });
        }
        if version >= 8 {
            assert_eq!(reader.i32(), Ok(i32::MIN));
        }
        tags(reader);
        topics.push(Topic {
            error,
            name,
            partitions,
        });
    }
    if version >= 8 {
        assert_eq!(reader.i32(), Ok(i32::MIN));
    }
    tags(reader);
    assert_eq!(reader.remaining(), 0);
    Answer {
        brokers,
        cluster,
        controller,
        topics,
    }
}

fn written(version: i16, topics: Option<&[&str]>) -> Vec<u8> {
    let mut out = Vec::new();
    body(&mut Writer::new(&mut out), version, topics);
    out
}

#[test]
fn a_request_names_topics_or_asks_for_all_in_every_version() {
    for version in 4..=9 {
        for topics in [None, Some(&[][..]), Some(&["orders", "payments"][..])] {
            let bytes = written(version, topics);
            let mut reader = Reader::new(&bytes);
            let request = Request::read(&mut reader, version, 2).unwrap();
            assert_eq!(request.topics.as_deref(), topics);
            assert_eq!(reader.remaining(), 0);
        }
    }
}

#[test]
fn a_request_is_bounded_by_its_bytes_and_the_topic_limit() {
    for version in 4..=9 {
        // One topic more than the limit.
        let bytes = written(version, Some(&["a", "b", "c"]));
        let over = Request::read(&mut Reader::new(&bytes), version, 2);
        assert_eq!(over, Err(Malformed));
        // Cut short anywhere.
        let bytes = written(version, Some(&["orders"]));
        for length in 0..bytes.len() {
            let cut = Request::read(&mut Reader::new(&bytes[..length]), version, 2);
            assert_eq!(cut, Err(Malformed), "version {version} cut at {length}");
        }
    }
    // A count the request cannot hold, in both encodings.
    let mut classic = i32::MAX.to_be_bytes().to_vec();
    classic.extend_from_slice(&[0; 64]);
    let huge = Request::read(&mut Reader::new(&classic), 4, usize::MAX);
    assert_eq!(huge, Err(Malformed));
    let mut compact = Vec::new();
    Writer::new(&mut compact).uvarint(u32::MAX);
    compact.extend_from_slice(&[0; 64]);
    let huge = Request::read(&mut Reader::new(&compact), 9, usize::MAX);
    assert_eq!(huge, Err(Malformed));
}

#[test]
fn an_answer_reads_back_in_every_version() {
    let brokers = [
        Broker {
            id: 0,
            host: "a.example".to_owned(),
            port: 9092,
        },
        Broker {
            id: 1,
            host: "::1".to_owned(),
            port: 19092,
        },
    ];
    let partition = |index, leader, error| Partition {
        error,
        index,
        leader,
        epoch: 7,
        replicas: vec![0, 1],
    };
    let topics = vec![
        Topic {
            error: error::NONE,
            name: "orders".to_owned(),
            partitions: vec![
                partition(0, 1, error::NONE),
                partition(1, sentinel::NO_NODE, error::LEADER_NOT_AVAILABLE),
            ],
        },
        Topic {
            error: error::UNKNOWN_TOPIC_OR_PARTITION,
            name: "missing".to_owned(),
            partitions: Vec::new(),
        },
    ];
    for version in 4..=9 {
        let response = Response {
            nodes: Nodes {
                brokers: &brokers,
                cluster: "cluster-1",
                controller: 1,
            },
            topics: topics.clone(),
        };
        let mut out = Vec::new();
        response.write(&mut Writer::new(&mut out), version);
        let read = answer(&mut Reader::new(&out), version);
        assert_eq!(read.brokers, brokers);
        assert_eq!(read.cluster.as_deref(), Some("cluster-1"));
        assert_eq!(read.controller, 1);
        let mut expected = topics.clone();
        if version < 7 {
            for partition in &mut expected[0].partitions {
                partition.epoch = sentinel::NO_EPOCH;
            }
        }
        assert_eq!(read.topics, expected);
    }
}

/// Bytes written out by hand from Kafka's protocol guide.
#[test]
fn the_layouts_match_kafka_byte_for_byte() {
    // Version 4: one topic "ab", auto-creation allowed.
    let classic = [0x00, 0x00, 0x00, 0x01, 0x00, 0x02, b'a', b'b', 0x01];
    let request = Request::read(&mut Reader::new(&classic), 4, 8).unwrap();
    assert_eq!(request.topics, Some(vec!["ab"]));
    // Version 9: the same, compact, with tags and the two flags of 8.
    let compact = [0x02, 0x03, b'a', b'b', 0x00, 0x01, 0x00, 0x00, 0x00];
    let request = Request::read(&mut Reader::new(&compact), 9, 8).unwrap();
    assert_eq!(request.topics, Some(vec!["ab"]));
    // Version 9, every topic: a null array.
    let all = [0x00, 0x01, 0x00, 0x00, 0x00];
    let request = Request::read(&mut Reader::new(&all), 9, 8).unwrap();
    assert_eq!(request.topics, None);

    let brokers = [Broker {
        id: 2,
        host: "h".to_owned(),
        port: 9092,
    }];
    let response = Response {
        nodes: Nodes {
            brokers: &brokers,
            cluster: "c",
            controller: 2,
        },
        topics: vec![Topic {
            error: error::NONE,
            name: "t".to_owned(),
            partitions: vec![Partition {
                error: error::NONE,
                index: 0,
                leader: 2,
                epoch: 5,
                replicas: vec![2],
            }],
        }],
    };
    let written = |version| {
        let mut out = Vec::new();
        response.write(&mut Writer::new(&mut out), version);
        out
    };
    #[rustfmt::skip]
    let version_4 = [
        0x00, 0x00, 0x00, 0x00,                         // throttle time
        0x00, 0x00, 0x00, 0x01,                         // one broker
        0x00, 0x00, 0x00, 0x02, 0x00, 0x01, b'h',       // node 2, host
        0x00, 0x00, 0x23, 0x84, 0xff, 0xff,             // port 9092, no rack
        0x00, 0x01, b'c',                               // cluster ID
        0x00, 0x00, 0x00, 0x02,                         // controller
        0x00, 0x00, 0x00, 0x01,                         // one topic
        0x00, 0x00, 0x00, 0x01, b't', 0x00,             // no error, name, not internal
        0x00, 0x00, 0x00, 0x01,                         // one partition
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,             // no error, partition 0
        0x00, 0x00, 0x00, 0x02,                         // leader 2
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02, // replicas
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02, // in sync
    ];
    assert_eq!(written(4), version_4);
    #[rustfmt::skip]
    let version_9 = [
        0x00, 0x00, 0x00, 0x00,                         // throttle time
        0x02,                                           // one broker
        0x00, 0x00, 0x00, 0x02, 0x02, b'h',             // node 2, host
        0x00, 0x00, 0x23, 0x84, 0x00, 0x00,             // port 9092, no rack, tags
        0x02, b'c',                                     // cluster ID
        0x00, 0x00, 0x00, 0x02,                         // controller
        0x02,                                           // one topic
        0x00, 0x00, 0x02, b't', 0x00,                   // no error, name, not internal
        0x02,                                           // one partition
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,             // no error, partition 0
        0x00, 0x00, 0x00, 0x02,                         // leader 2
        0x00, 0x00, 0x00, 0x05,                         // leader epoch 5
        0x02, 0x00, 0x00, 0x00, 0x02,                   // replicas
        0x02, 0x00, 0x00, 0x00, 0x02,                   // in sync
        0x01, 0x00,                                     // none offline, tags
        0x80, 0x00, 0x00, 0x00, 0x00,                   // topic operations, tags
        0x80, 0x00, 0x00, 0x00, 0x00,                   // cluster operations, tags
    ];
    assert_eq!(written(9), version_9);
}

/// A `DescribeCluster` answer as a client reads it: error code and
/// message, endpoint type (-1 before version 1), cluster ID, controller,
/// and brokers.
pub(crate) fn described(
    reader: &mut Reader<'_>,
    version: i16,
) -> (i16, Option<String>, i8, String, i32, Vec<Broker>) {
    assert_eq!(reader.i32().unwrap(), 0);
    let code = reader.i16().unwrap();
    let message = reader.nullable_string(true).unwrap().map(str::to_owned);
    let endpoints = if version >= 1 {
        reader.i8().unwrap()
    } else {
        -1
    };
    let cluster = reader.string(true).unwrap().to_owned();
    let controller = reader.i32().unwrap();
    let count = reader.count(true, 1).unwrap().unwrap();
    let brokers = (0..count)
        .map(|_| {
            let id = reader.i32().unwrap();
            let host = reader.string(true).unwrap().to_owned();
            let port = reader.i32().unwrap();
            assert_eq!(reader.nullable_string(true).unwrap(), None);
            if version >= 2 {
                assert!(!reader.bool().unwrap());
            }
            reader.tags(true).unwrap();
            Broker { id, host, port }
        })
        .collect();
    assert_eq!(reader.i32().unwrap(), NO_OPERATIONS);
    reader.tags(true).unwrap();
    assert_eq!(reader.remaining(), 0);
    (code, message, endpoints, cluster, controller, brokers)
}

/// Bytes written out by hand from Kafka's `DescribeCluster` schema.
#[test]
fn describe_cluster_layouts_match_kafka_byte_for_byte() {
    let read = |bytes: &[u8], version| Describe::read(&mut Reader::new(bytes), version);
    // Version 0: no operations asked for, tags.
    assert_eq!(read(&[0x00, 0x00], 0), Ok(Describe { endpoints: BROKERS }));
    // Version 1: operations asked for, controllers.
    let controllers = Describe {
        endpoints: CONTROLLERS,
    };
    assert_eq!(read(&[0x01, 0x02, 0x00], 1), Ok(controllers));
    // Version 2: brokers, fenced ones too, tags.
    let whole = [0x00, 0x01, 0x01, 0x00];
    assert_eq!(read(&whole, 2), Ok(Describe { endpoints: BROKERS }));
    for length in 0..whole.len() {
        assert_eq!(read(&whole[..length], 2), Err(Malformed), "cut at {length}");
    }

    let brokers = [Broker {
        id: 2,
        host: "h".to_owned(),
        port: 9092,
    }];
    let nodes = Nodes {
        brokers: &brokers,
        cluster: "c",
        controller: 2,
    };
    let written = |version, endpoints| {
        let mut out = Vec::new();
        nodes.describe(&mut Writer::new(&mut out), version, Describe { endpoints });
        out
    };
    #[rustfmt::skip]
    let version_0 = [
        0x00, 0x00, 0x00, 0x00, // throttle time
        0x00, 0x00, 0x00,       // no error, null message
        0x02, b'c',             // cluster ID
        0x00, 0x00, 0x00, 0x02, // controller
        0x02,                   // one broker
        0x00, 0x00, 0x00, 0x02, // its ID
        0x02, b'h',             // host
        0x00, 0x00, 0x23, 0x84, // port 9092
        0x00, 0x00,             // null rack, tags
        0x80, 0x00, 0x00, 0x00, // no operations told
        0x00,                   // tags
    ];
    assert_eq!(written(0, BROKERS), version_0);
    // Version 1 adds the endpoint type after the message.
    let mut version_1 = version_0.to_vec();
    version_1.insert(7, BROKERS.to_be_bytes()[0]);
    assert_eq!(written(1, BROKERS), version_1);
    // Version 2 adds each broker's fenced flag after its rack.
    let mut version_2 = version_1.clone();
    version_2.insert(26, 0x00);
    assert_eq!(written(2, BROKERS), version_2);
    for version in 0..=2 {
        let read = described(&mut Reader::new(&written(version, BROKERS)), version);
        assert_eq!(read.4, 2);
        assert_eq!(read.5, brokers);
    }
}

#[test]
fn describe_cluster_names_no_controllers() {
    let brokers = [Broker {
        id: 0,
        host: "a.example".to_owned(),
        port: 9092,
    }];
    let nodes = Nodes {
        brokers: &brokers,
        cluster: "cluster-1",
        controller: 0,
    };
    for (endpoints, code) in [
        (CONTROLLERS, error::MISMATCHED_ENDPOINT_TYPE),
        (7, error::UNSUPPORTED_ENDPOINT_TYPE),
    ] {
        for version in 1..=2 {
            let mut out = Vec::new();
            nodes.describe(&mut Writer::new(&mut out), version, Describe { endpoints });
            let (read, message, echoed, cluster, controller, listed) =
                described(&mut Reader::new(&out), version);
            assert_eq!(
                (read, echoed, controller),
                (code, endpoints, sentinel::NO_NODE)
            );
            assert!(message.is_some());
            assert_eq!(cluster, "cluster-1");
            assert_eq!(listed, []);
        }
    }
}
