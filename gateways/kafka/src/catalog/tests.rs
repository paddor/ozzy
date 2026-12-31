//! What the catalog takes from a request that creates, changes, or deletes
//! topics before it asks the broker.

use super::*;
use crate::altering::{Change, Operation};
use crate::topics::Growable;
use ozzy_proto::admin::{TopicPolicy, TopicState};

/// Three brokers, 4 MiB segments, and deduplication.
fn class() -> Class {
    Class::new(3, 4 << 20, Some([120_000, 4096, 4 << 20]))
}

fn row(name: &str, id: u8, origin: TopicOrigin, state: TopicState, partitions: u32) -> TopicRow {
    TopicRow {
        id: ozzy::TopicId::from_bytes([id; 16]),
        name: name.to_owned(),
        partitions,
        origin,
        state,
        policy: TopicPolicy::default(),
    }
}

/// Room for two created topics of six partitions: `orders` configured,
/// `events` created with three.
fn topics() -> Topics {
    Topics {
        revision: 4,
        max_topics: 2,
        max_partitions: 6,
        rows: vec![
            row("orders", 1, TopicOrigin::Configured, TopicState::Ready, 4),
            row("events", 2, TopicOrigin::Created, TopicState::Ready, 3),
        ],
    }
}

fn asked<'a>(
    name: &'a str,
    partitions: i32,
    configs: &[(&'a str, Option<&'a str>)],
) -> Creatable<'a> {
    Creatable {
        name,
        partitions,
        replication: sentinel::NO_REPLICATION,
        assigned: false,
        configs: configs.to_vec(),
    }
}

fn catalog() -> Catalog {
    Catalog::new(Vec::new(), None, class())
}

#[test]
fn names_are_those_kafka_and_the_brokers_both_take() {
    for name in ["a", "orders-2", "x.y_z", "0day", &"a".repeat(128)] {
        assert!(valid_name(name), "{name}");
    }
    for name in [
        "",
        "Orders",
        "_internal",
        ".",
        "..",
        "-x",
        "a b",
        "\u{e4}",
        &"a".repeat(129),
    ] {
        assert!(!valid_name(name), "{name}");
    }
}

#[test]
fn a_topic_gets_more_partitions_within_the_room_for_created_topics() {
    let topics = topics();
    let grown = |name, partitions, assigned| {
        let asked = Growable {
            name,
            partitions,
            assigned,
        };
        growing(&asked, &topics, &Rights::Trusted).map_err(|(code, _)| code)
    };
    let events = topics.rows[1].id;
    assert_eq!(grown("events", 4, false), Ok((events, 4)));
    assert_eq!(grown("events", 6, false), Ok((events, 6)));
    assert_eq!(grown("events", 7, false), Err(error::POLICY_VIOLATION));
    // Kafka takes neither fewer nor as many as there are.
    for partitions in [3, 2, 0, -1] {
        let refused = Err(error::INVALID_PARTITIONS);
        assert_eq!(grown("events", partitions, false), refused);
    }
    let placed = Err(error::INVALID_REPLICA_ASSIGNMENT);
    assert_eq!(grown("events", 4, true), placed);
    assert_eq!(grown("orders", 5, false), Err(error::POLICY_VIOLATION));
    let unknown = Err(error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(grown("nothing", 5, false), unknown);
}

#[test]
fn a_topic_is_checked_against_the_deployment() {
    let catalog = catalog();
    let topics = topics();
    let code = |topic: &Creatable<'_>| catalog.check(topic, &topics).map_err(|(code, _)| code);
    // A free name, and -1 asks for one partition.
    let created = code(&asked("old", sentinel::NO_PARTITIONS, &[])).unwrap();
    assert_eq!((created.name.as_str(), created.partitions), ("old", 1));
    assert_eq!(
        code(&asked("orders", 1, &[])),
        Err(error::TOPIC_ALREADY_EXISTS)
    );
    assert_eq!(
        code(&asked("events", 1, &[])),
        Err(error::TOPIC_ALREADY_EXISTS)
    );
    assert_eq!(
        code(&asked("Big", 1, &[])),
        Err(error::INVALID_TOPIC_EXCEPTION)
    );
    // The gateways' own topic, which only the deployment declares.
    assert_eq!(
        code(&asked(crate::groups::topic::NAME, 1, &[])),
        Err(error::INVALID_TOPIC_EXCEPTION)
    );
    for partitions in [0, -2, i32::MIN] {
        assert_eq!(
            code(&asked("new", partitions, &[])),
            Err(error::INVALID_PARTITIONS)
        );
    }
    for replication in [1, 2, 4] {
        let topic = Creatable {
            replication,
            ..asked("new", 1, &[])
        };
        assert_eq!(code(&topic), Err(error::INVALID_REPLICATION_FACTOR));
    }
    let three = Creatable {
        replication: 3,
        ..asked("new", 1, &[])
    };
    assert!(code(&three).is_ok());
    let placed = Creatable {
        assigned: true,
        ..asked("new", 1, &[])
    };
    assert_eq!(code(&placed), Err(error::INVALID_REPLICA_ASSIGNMENT));
    // Three of six partitions are free, and one of two topics.
    assert!(code(&asked("new", 3, &[])).is_ok());
    assert_eq!(code(&asked("new", 4, &[])), Err(error::POLICY_VIOLATION));
    let mut full = topics.clone();
    full.rows.push(row(
        "more",
        4,
        TopicOrigin::Created,
        TopicState::Creating,
        1,
    ));
    let refused = catalog.check(&asked("new", 1, &[]), &full);
    assert_eq!(
        refused.map_err(|(code, _)| code),
        Err(error::POLICY_VIOLATION)
    );
    // Without room for created topics, nothing is created.
    let none = Topics {
        max_topics: 0,
        max_partitions: 0,
        ..topics.clone()
    };
    let refused = catalog.check(&asked("new", 1, &[]), &none);
    assert_eq!(
        refused.map_err(|(code, _)| code),
        Err(error::POLICY_VIOLATION)
    );
}

#[test]
fn configs_set_retention_on_the_class_policy_and_others_are_checked_ignored_or_refused() {
    let set = |configs: &[(&str, Option<&str>)]| class().with(configs);
    let policy = set(&[
        ("retention.ms", Some("1500")),
        ("retention.bytes", Some("8388608")),
        ("cleanup.policy", Some("delete")),
        ("min.insync.replicas", Some("2")),
        ("segment.bytes", Some("1024")),
        ("compression.type", Some("zstd")),
        ("max.message.bytes", None),
    ])
    .unwrap();
    // Ages are whole seconds, rounded up.
    assert_eq!(
        (policy.retention_age_secs, policy.retention_bytes),
        (2, 8 << 20)
    );
    // Kafka has no config for deduplication: every topic gets the class's.
    let dedup = |policy: &TopicPolicy| {
        let TopicPolicy {
            dedup_window_millis,
            dedup_entries,
            dedup_bytes,
            ..
        } = *policy;
        (dedup_window_millis, dedup_entries, dedup_bytes)
    };
    assert_eq!(dedup(&policy), (120_000, 4096, 4 << 20));
    let unbounded = set(&[
        ("retention.ms", Some("-1")),
        ("retention.bytes", Some("-1")),
    ]);
    assert_eq!(unbounded, Ok(class().policy));
    for refused in [
        ("retention.ms", "0"),
        ("retention.ms", "-2"),
        ("retention.bytes", "lots"),
        ("cleanup.policy", "compact"),
        ("cleanup.policy", "compact,delete"),
        ("message.timestamp.type", "LogAppendTime"),
        ("min.insync.replicas", "3"),
        ("min.insync.replicas", "0"),
        ("unclean.leader.election.enable", "true"),
        ("remote.storage.enable", "true"),
        ("no.such.config", "1"),
    ] {
        let (name, value) = refused;
        assert!(set(&[(name, Some(value))]).is_err(), "{name}={value}");
    }
    // A created topic tells what it was given.
    let config = class().config(&policy);
    assert_eq!(config.retention_secs, Some(2));
    assert_eq!(config.retention_bytes, Some(8 << 20));
    assert_eq!((config.segment_bytes, config.copies), (4 << 20, 2));
}

#[test]
fn changes_name_the_limits_that_change_or_all() {
    let altered = |replaces, changes: &[(&str, Operation, Option<&str>)]| {
        let changes = changes.iter().map(|&(name, operation, value)| Change {
            name,
            operation,
            value,
        });
        let asked = Alterable {
            kind: configs::TOPIC,
            name: "events",
            changes: changes.collect(),
        };
        let limits = class().altered(&asked, replaces);
        limits
            .map(|limits| (limits.age_secs, limits.bytes))
            .map_err(|(code, _)| code)
    };
    let age = ("retention.ms", Operation::Set, Some("5000"));
    assert_eq!(altered(false, &[age]), Ok((Some(5), None)));
    assert_eq!(altered(true, &[age]), Ok((Some(5), Some(0))));
    assert_eq!(altered(false, &[]), Ok((None, None)));
    assert_eq!(altered(true, &[]), Ok((Some(0), Some(0))));
    let delete = |name| (name, Operation::Delete, None);
    assert_eq!(
        altered(false, &[delete("retention.bytes")]),
        Ok((None, Some(0)))
    );
    let layout = [delete("segment.ms"), delete("cleanup.policy")];
    assert_eq!(altered(false, &layout), Ok((None, None)));

    let refused = |change| altered(false, &[change]).unwrap_err();
    assert_eq!(refused(delete("no.such.config")), error::INVALID_CONFIG);
    let list = ("cleanup.policy", Operation::Other, Some("delete"));
    assert_eq!(refused(list), error::INVALID_CONFIG);
    let compact = ("cleanup.policy", Operation::Set, Some("compact"));
    assert_eq!(refused(compact), error::INVALID_CONFIG);
    let nothing = ("retention.ms", Operation::Set, None);
    assert_eq!(refused(nothing), error::INVALID_REQUEST);
    assert_eq!(altered(false, &[age, age]), Err(error::INVALID_REQUEST));
}

#[test]
fn a_topic_created_again_is_found_before_the_deleted_one_of_its_name() {
    let events = |id, state| row("events", id, TopicOrigin::Created, state, 1);
    let topic = Deletable {
        name: Some("events"),
        id: [0; 16],
    };
    let mut rows = [
        events(1, TopicState::Deleting),
        events(2, TopicState::Ready),
        events(3, TopicState::Deleting),
    ];
    let found = |rows: &[TopicRow]| *find(rows, &topic, &Rights::Trusted).unwrap().id.as_bytes();
    assert_eq!(found(&rows), [2; 16]);
    rows.swap(0, 1);
    assert_eq!(found(&rows), [2; 16]);
    // Deleting one that is being deleted waits for it.
    assert_eq!(found(&rows[1..2]), [1; 16]);
}

#[test]
fn a_deleted_topic_is_found_by_id_or_by_name_and_only_if_created() {
    let topics = topics();
    let by_name = |name| Deletable {
        name: Some(name),
        id: [0; 16],
    };
    let by_id = |id| Deletable {
        name: None,
        id: [id; 16],
    };
    let found = |topic: &Deletable<'_>| {
        find(&topics.rows, topic, &Rights::Trusted).map(|row| row.name.as_str())
    };
    let code = |topic: &Deletable<'_>| {
        find(&topics.rows, topic, &Rights::Trusted).map_err(|(code, _)| code)
    };
    assert_eq!(found(&by_name("events")), Ok("events"));
    assert_eq!(found(&by_id(2)), Ok("events"));
    // An ID wins over a name.
    let both = Deletable {
        name: Some("orders"),
        id: [2; 16],
    };
    assert_eq!(found(&both), Ok("events"));
    assert_eq!(code(&by_name("orders")), Err(error::POLICY_VIOLATION));
    assert_eq!(code(&by_id(1)), Err(error::POLICY_VIOLATION));
    assert_eq!(
        code(&by_name("old")),
        Err(error::UNKNOWN_TOPIC_OR_PARTITION)
    );
    assert_eq!(code(&by_id(3)), Err(error::UNKNOWN_TOPIC_ID));
    assert_eq!(code(&by_id(9)), Err(error::UNKNOWN_TOPIC_ID));
    let nothing = Deletable {
        name: None,
        id: [0; 16],
    };
    assert_eq!(code(&nothing), Err(error::INVALID_REQUEST));
}

#[tokio::test(flavor = "current_thread")]
async fn without_an_admin_endpoint_the_deployments_topics_are_all() {
    let listed = configs::Topic {
        segment_bytes: 1 << 20,
        retention_secs: None,
        retention_bytes: None,
        copies: 1,
        created: false,
    };
    let catalog = Catalog::new(vec![("orders".to_owned(), listed)], None, class());
    assert_eq!(catalog.names().await, ["orders"]);
    assert_eq!(
        catalog.configs(&["orders", "events"]).await,
        [Some(listed), None]
    );
    let create = Create {
        topics: vec![asked("events", 1, &[])],
        timeout_ms: 0,
        validate_only: false,
    };
    let made = catalog.create(&create, &Rights::Trusted).await;
    assert_eq!(made[0].error, error::POLICY_VIOLATION);
}

#[test]
fn a_busy_broker_asks_to_try_again() {
    assert_eq!(code(RefusalKind::Busy), error::REQUEST_TIMED_OUT);
    assert_eq!(code(RefusalKind::Failed), error::UNKNOWN_SERVER_ERROR);
    assert_eq!(code(RefusalKind::Invalid), error::INVALID_CONFIG);
}

#[test]
fn a_byte_target_the_brokers_refuse_makes_no_topic() {
    let (catalog, topics) = (catalog(), topics());
    let code = |value| {
        let created = asked("new", 1, &[("retention.bytes", Some(value))]);
        let created = catalog.check(&created, &topics).map(drop);
        created.map_err(|(code, _)| code)
    };
    // One segment of 4 MiB at least, and seven eighths of 256 at most.
    for taken in ["4194304", "939524096", "-1"] {
        assert_eq!(code(taken), Ok(()), "{taken}");
    }
    for refused in ["1000", "4194303", "939524097"] {
        assert_eq!(code(refused), Err(error::INVALID_CONFIG), "{refused}");
    }
}

#[test]
fn a_change_goes_to_the_broker_although_it_lists_the_topic_with_it() {
    let topics = topics();
    assert_eq!(topics.rows[1].policy.retention_age_secs, 0);
    let asked = Alterable {
        kind: configs::TOPIC,
        name: "events",
        changes: vec![Change {
            name: "retention.ms",
            operation: Operation::Set,
            value: Some("-1"),
        }],
    };
    let request = catalog().altering(&asked, false, &topics, &Rights::Trusted);
    assert!(request.unwrap().is_some());
}

mod stale;
