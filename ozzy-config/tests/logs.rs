#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    reason = "test code"
)]

use ozzy_config::{
    CATALOG_TOPIC, CatalogEntry, Deployment, LogClass, RecordedTopic, RetentionChange,
    TopicRetention, catalog_topic_id,
};
use uuid::Uuid;

const SINGLE: &str = include_str!("fixtures/single.toml");

fn enabled() -> Deployment {
    Deployment::parse(&format!("{SINGLE}\n[logs]\nmax_logs = 8\n")).unwrap()
}

#[test]
fn the_log_class_is_opt_in_with_small_default_sizes() {
    let disabled = Deployment::parse(SINGLE).unwrap().validate().unwrap();
    assert!(disabled.deployment().logs.is_none());
    assert!(
        disabled
            .log_placement("laptop", Uuid::from_u128(1))
            .is_err()
    );
    let logs = enabled().validate().unwrap().deployment().logs.unwrap();
    assert_eq!(
        logs,
        LogClass {
            segment_bytes: 2 * 1024 * 1024,
            max_append_bytes: 1024 * 1024,
            max_logs: 8,
        }
    );
    for fields in ["", "max_logs = 1\nretention = 1"] {
        assert!(Deployment::parse(&format!("{SINGLE}\n[logs]\n{fields}\n")).is_err());
    }
}

#[test]
fn the_log_class_obeys_topic_size_rules_and_the_partition_bound() {
    for case in 0..6 {
        let mut deployment = enabled();
        let partitions: usize = deployment
            .topics
            .values()
            .map(|topic| topic.partitions as usize)
            .sum();
        let logs = deployment.logs.as_mut().unwrap();
        match case {
            0 => logs.max_logs = 0,
            1 => logs.max_logs = deployment.limits.max_partitions - partitions + 1,
            2 => logs.max_append_bytes = 0,
            3 => logs.max_append_bytes = ozzy_config::MAX_APPEND_BYTES + 1,
            4 => logs.segment_bytes = 1024 * 1024 + 1,
            _ => logs.max_append_bytes = logs.segment_bytes / 2 + 1,
        }
        assert!(deployment.validate().is_err(), "accepted case {case}");
    }
    let mut deployment = enabled();
    let logs = deployment.logs.as_mut().unwrap();
    logs.max_append_bytes = 8 * 1024 * 1024;
    logs.segment_bytes = 16 * 1024 * 1024;
    // The largest append of any topic or log bounds the transport.
    assert_eq!(deployment.max_append_bytes(), 8 * 1024 * 1024);
    deployment.validate().unwrap();
}

#[test]
fn a_log_is_placed_by_its_id_alone() {
    let deployment = enabled().validate().unwrap();
    let shards: Vec<u32> = deployment
        .partition_placements("laptop")
        .unwrap()
        .iter()
        .map(|placement| placement.shard)
        .collect();
    let mut used = std::collections::BTreeSet::new();
    for id in 1..64 {
        let id = Uuid::from_u128(id);
        let placement = deployment.log_placement("laptop", id).unwrap();
        assert_eq!(placement, deployment.log_placement("laptop", id).unwrap());
        assert!(shards.contains(&placement.shard));
        assert_eq!(placement.partition, 0);
        assert_eq!(placement.topic, format!("l-{}", id.simple()));
        assert!(
            placement
                .directory
                .ends_with(format!("logs/{}", id.simple()))
        );
        let store =
            std::path::Path::new(ozzy_config::LOG_DIRECTORY).join(ozzy_config::log_label(id));
        assert!(placement.directory.ends_with(store));
        assert!(placement.deduplication.is_none() && placement.delay.is_none());
        assert_eq!(placement.retention, ozzy_config::TopicRetention::default());
        used.insert(placement.shard);
    }
    let all: std::collections::BTreeSet<u32> = shards.into_iter().collect();
    assert_eq!(used, all);
    assert!(
        deployment
            .log_placement("nobody", Uuid::from_u128(1))
            .is_err()
    );
}

#[test]
fn a_log_stays_on_its_device_when_the_shards_change() {
    let placed = |shards: &[(u32, &str)]| -> Vec<_> {
        let mut deployment = enabled();
        let broker = deployment.brokers.get_mut("laptop").unwrap();
        let (_, device) = broker.devices.pop_first().unwrap();
        for name in ["first", "second"] {
            let mut device = device.clone();
            device.root = std::path::Path::new("/ozzy").join(name);
            broker.devices.insert(name.into(), device);
        }
        let shard = |&(id, device): &(u32, &str)| ozzy_config::Shard {
            id,
            device: device.into(),
            affinity: ozzy_config::Affinity::default(),
            budget: ozzy_config::QueueBudget::default(),
        };
        broker.topology.shards = shards.iter().map(shard).collect();
        broker.topology.partitions.clear();
        let deployment = deployment.validate().unwrap();
        let place = |id| deployment.log_placement("laptop", Uuid::from_u128(id));
        (0..256).map(|id| place(id).unwrap()).collect()
    };
    let before = placed(&[(0, "first"), (1, "second")]);
    let after = placed(&[(0, "first"), (1, "second"), (2, "first"), (3, "first")]);
    for (before, after) in before.iter().zip(&after) {
        assert_eq!(before.directory, after.directory);
    }
    for id in 0..4 {
        let held = after.iter().filter(|placement| placement.shard == id);
        assert!(held.count() > 16, "shard {id} has too few logs");
    }
}

#[test]
fn a_log_record_survives_encoding_and_detects_damage() {
    use ozzy_config::{LogRecord, LogState};
    let record = LogRecord {
        cluster: Uuid::from_u128(1),
        broker: Uuid::from_u128(2),
        log: Uuid::from_u128(3),
        incarnation: Uuid::from_u128(4),
        members: vec![Uuid::from_u128(2), Uuid::from_u128(5), Uuid::from_u128(6)],
        volume: Uuid::from_u128(7),
        store: Uuid::from_u128(8),
        generation: 1,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 1024 * 1024,
        state: LogState::Creating,
        expansion: None,
        topic: None,
    };
    let encoded = record.encode().unwrap();
    assert_eq!(LogRecord::decode(&encoded).unwrap(), record);
    assert!(LogRecord::decode(&encoded.replace("creating", "ready")).is_err());
    assert!(ozzy_config::VolumeIdentity::decode(&encoded).is_err());
    // A later state or another store is still the same log.
    let ready = LogRecord {
        state: LogState::Ready,
        store: Uuid::from_u128(9),
        ..record.clone()
    };
    assert!(record.same_log(&ready));
    assert!(LogState::Creating < LogState::Ready && LogState::Deleting < LogState::Deleted);
    for change in 0..4 {
        let mut other = record.clone();
        match change {
            0 => other.incarnation = Uuid::from_u128(40),
            1 => other.members.reverse(),
            2 => other.segment_bytes *= 2,
            _ => other.log = Uuid::from_u128(30),
        }
        assert!(!record.same_log(&other), "accepted change {change}");
    }
}

#[test]
fn a_log_record_keeps_its_part_in_an_expansion() {
    use ozzy_config::{LogExpansion, LogRecord};
    let (source, broker) = (Uuid::from_u128(2), Uuid::from_u128(5));
    let newcomer = LogRecord {
        cluster: Uuid::from_u128(1),
        broker,
        log: Uuid::from_u128(3),
        incarnation: Uuid::from_u128(4),
        members: vec![source, broker, Uuid::from_u128(6)],
        volume: Uuid::from_u128(7),
        store: Uuid::from_u128(8),
        generation: 1,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 1024 * 1024,
        state: ozzy_config::LogState::Ready,
        expansion: Some(LogExpansion {
            source,
            newcomer: true,
        }),
        topic: None,
    };
    let decoded = LogRecord::decode(&newcomer.encode().unwrap()).unwrap();
    assert_eq!(decoded, newcomer);
    // Once it may have voted it is the same log, and never a newcomer again.
    let voter = newcomer.voter();
    assert!(voter.same_log(&newcomer) && !voter.expansion.unwrap().newcomer);
    assert_eq!(voter.voter(), voter);
    // A copy that started empty is another log's.
    let empty = LogRecord {
        expansion: None,
        ..newcomer.clone()
    };
    assert!(!empty.same_log(&newcomer));
    let alone = newcomer.alone();
    assert_eq!((alone.members, alone.expansion), (vec![broker], None));
}

fn with_topics(fields: &str) -> Deployment {
    Deployment::parse(&format!("{SINGLE}\n[runtime_topics]\n{fields}\n")).unwrap()
}

#[test]
fn the_runtime_topic_class_is_opt_in_and_shares_the_topic_and_partition_bounds() {
    let disabled = Deployment::parse(SINGLE).unwrap().validate().unwrap();
    assert!(disabled.deployment().runtime_topics.is_none());
    let enabled = with_topics("max_topics = 4\nmax_partitions = 64");
    let class = enabled.clone().validate().unwrap();
    let class = class.deployment().runtime_topics.unwrap();
    assert_eq!(
        class,
        ozzy_config::TopicClass {
            max_topics: 4,
            max_partitions: 64,
            segment_bytes: 64 * 1024 * 1024,
            max_append_bytes: 1024 * 1024,
            deduplication: None,
        }
    );
    // The class alone places partitions by their ID.
    let validated = enabled.clone().validate().unwrap();
    assert!(
        validated
            .log_placement("laptop", Uuid::from_u128(1))
            .is_ok()
    );
    assert!(Deployment::parse(&format!("{SINGLE}\n[runtime_topics]\nmax_topics = 1\n")).is_err());
    let partitions: usize = enabled
        .topics
        .values()
        .map(|topic| topic.partitions as usize)
        .sum();
    for case in 0..7 {
        let mut deployment = enabled.clone();
        let (topics, limits) = (deployment.topics.len(), deployment.limits.clone());
        let class = deployment.runtime_topics.as_mut().unwrap();
        match case {
            0 => class.max_topics = 0,
            // The catalog topic takes one topic and one partition.
            1 => class.max_topics = limits.max_topics - topics,
            2 => class.max_partitions = 0,
            3 => class.max_partitions = limits.max_partitions - partitions,
            4 => class.max_append_bytes = ozzy_config::MAX_APPEND_BYTES + 1,
            5 => class.segment_bytes = 1024 * 1024 + 1,
            _ => {
                // Runtime logs take their part of the partition bound.
                class.max_partitions = limits.max_partitions - partitions - 1;
                deployment.logs = Some(LogClass {
                    segment_bytes: 2 * 1024 * 1024,
                    max_append_bytes: 1024 * 1024,
                    max_logs: 1,
                });
            }
        }
        assert!(deployment.validate().is_err(), "accepted case {case}");
    }
    let mut full = enabled.clone();
    let (topics, limits) = (full.topics.len(), full.limits.clone());
    let class = full.runtime_topics.as_mut().unwrap();
    class.max_topics = limits.max_topics - topics - 1;
    class.max_partitions = limits.max_partitions - partitions - 1;
    assert!(full.validate().is_ok());
}

#[test]
fn the_runtime_topic_class_deduplicates_by_the_topic_rules() {
    let class = "max_topics = 4\nmax_partitions = 64\n[runtime_topics.deduplication]";
    let deduplicating = with_topics(&format!("{class}\nmax_entries = 4096\nmax_bytes = 1048576"));
    let validated = deduplicating.validate().unwrap();
    assert_eq!(
        validated.deployment().runtime_topics.unwrap().deduplication,
        Some(ozzy_config::TopicDeduplication {
            window_millis: 300_000,
            max_entries: 4096,
            max_bytes: 1024 * 1024,
        })
    );
    for refused in [
        "window_millis = 0\nmax_entries = 4096\nmax_bytes = 1048576",
        "max_entries = 0\nmax_bytes = 1048576",
        // Less than 32 bytes an identity.
        "max_entries = 4096\nmax_bytes = 131071",
    ] {
        let deployment = with_topics(&format!("{class}\n{refused}"));
        assert!(deployment.validate().is_err(), "accepted {refused:?}");
    }
}

#[test]
fn a_runtime_topic_partition_derives_its_ids_from_its_topic() {
    let topic = Uuid::from_u128(7);
    let (group, incarnation) = ozzy_config::runtime_partition_ids(topic, 0);
    assert_eq!(
        ozzy_config::runtime_partition_ids(topic, 0),
        (group, incarnation)
    );
    let mut seen = std::collections::BTreeSet::from([group, incarnation]);
    for (id, number) in [(topic, 1), (Uuid::from_u128(8), 0)] {
        let (group, incarnation) = ozzy_config::runtime_partition_ids(id, number);
        assert!(seen.insert(group) && seen.insert(incarnation));
    }
}

#[test]
fn a_log_record_keeps_the_topic_of_a_runtime_topic_partition() {
    let topic = Uuid::from_u128(7);
    let (group, incarnation) = ozzy_config::runtime_partition_ids(topic, 1);
    let facts = ozzy_config::RecordedTopic {
        id: topic,
        name: "created".into(),
        partitions: 2,
        first_partitions: None,
        number: 1,
        partitioner_seed: 3,
        producer_idle_secs: 60,
        retention_revision: std::num::NonZeroU64::MIN,
        retention: ozzy_config::TopicRetention {
            max_age_secs: Some(60),
            max_bytes: None,
        },
        deduplication: None,
        delay: Some(ozzy_config::TopicDelay {
            max_secs: 5,
            max_entries: 100,
        }),
    };
    assert!(facts.validate(1024 * 1024).is_ok());
    for case in 0..5 {
        let mut bad = facts.clone();
        match case {
            0 => bad.name = "Created".into(),
            1 => bad.number = 2,
            2 => bad.id = Uuid::nil(),
            3 => bad.retention.max_bytes = Some(1),
            _ => bad.producer_idle_secs = 0,
        }
        assert!(bad.validate(1024 * 1024).is_err(), "accepted case {case}");
    }
    let record = ozzy_config::LogRecord {
        cluster: Uuid::from_u128(1),
        broker: Uuid::from_u128(2),
        log: group,
        incarnation,
        members: vec![Uuid::from_u128(2)],
        volume: Uuid::from_u128(3),
        store: Uuid::from_u128(4),
        generation: 1,
        segment_bytes: 1024 * 1024,
        max_append_bytes: 64 * 1024,
        state: ozzy_config::LogState::Ready,
        expansion: None,
        topic: Some(facts),
    };
    let decoded = ozzy_config::LogRecord::decode(&record.encode().unwrap()).unwrap();
    assert_eq!(decoded, record);
    // A log without a topic keeps the record it had.
    let plain = ozzy_config::LogRecord {
        topic: None,
        ..record.clone()
    };
    assert!(!plain.encode().unwrap().contains("topic"));
    assert!(!plain.same_log(&record));
}

/// The groups of a topic keep their coordinators: the partitions the topic was
/// created with.
#[test]
fn a_topic_with_more_partitions_is_the_same_one_and_newer() {
    let created = RecordedTopic {
        id: Uuid::from_u128(7),
        name: "created".into(),
        partitions: 2,
        first_partitions: None,
        number: 1,
        partitioner_seed: 3,
        producer_idle_secs: 60,
        retention_revision: std::num::NonZeroU64::MIN,
        retention: TopicRetention::default(),
        deduplication: None,
        delay: None,
    };
    let grown = created.grown(5).grown(9);
    assert_eq!((created.coordinators(), grown.coordinators()), (2, 2));
    assert_eq!(grown.partitions, 9);
    assert!(grown.validate(1 << 20).is_ok());
    assert!(created.same_topic(&grown) && grown.same_topic(&created));
    // One created with as many is another topic.
    let other = RecordedTopic {
        partitions: 9,
        ..created.clone()
    };
    assert!(!other.same_topic(&grown) && !other.same_topic(&created));
    let shrunk = RecordedTopic {
        partitions: 1,
        number: 0,
        ..grown.clone()
    };
    assert!(shrunk.validate(1 << 20).is_err());

    let (group, incarnation) = ozzy_config::runtime_partition_ids(created.id, 1);
    let old = ozzy_config::LogRecord {
        cluster: Uuid::from_u128(1),
        broker: Uuid::from_u128(2),
        log: group,
        incarnation,
        members: vec![Uuid::from_u128(2)],
        volume: Uuid::from_u128(3),
        store: Uuid::from_u128(4),
        generation: 1,
        segment_bytes: 1024 * 1024,
        max_append_bytes: 64 * 1024,
        state: ozzy_config::LogState::Ready,
        expansion: None,
        topic: Some(created),
    };
    let new = ozzy_config::LogRecord {
        topic: Some(grown),
        ..old.clone()
    };
    assert!(old.same_log(&new));
    assert_eq!(old.with_newer_topic(&new).as_ref(), Some(&new));
    assert_eq!(new.with_newer_topic(&old), None);
    let text = new.encode().unwrap();
    assert_eq!(ozzy_config::LogRecord::decode(&text).unwrap(), new);
}

#[test]
fn a_catalog_entry_survives_its_encoding_and_refuses_damage() {
    let topic = RecordedTopic {
        id: Uuid::from_bytes([3; 16]),
        name: "orders".into(),
        partitions: 4,
        first_partitions: None,
        number: 0,
        partitioner_seed: 9,
        producer_idle_secs: 60,
        retention_revision: std::num::NonZeroU64::MIN,
        retention: TopicRetention {
            max_age_secs: Some(3600),
            max_bytes: None,
        },
        deduplication: None,
        delay: None,
    };
    let room = ozzy_config::TopicRoom {
        max_topics: 2,
        max_partitions: 5,
    };
    let class = ozzy_config::CATALOG_SIZES;
    let entries = [
        CatalogEntry::Create {
            topic: topic.clone(),
            segment_bytes: Some(1 << 20),
            class,
            single: true,
            room,
        },
        CatalogEntry::Create {
            topic,
            segment_bytes: None,
            class,
            single: false,
            room,
        },
        CatalogEntry::SetRetention {
            topic: Uuid::from_bytes([3; 16]),
            retention: RetentionChange {
                max_age_secs: Some(3600),
                max_bytes: None,
            },
        },
        CatalogEntry::SetRetention {
            topic: Uuid::from_bytes([3; 16]),
            retention: TopicRetention::default().into(),
        },
        CatalogEntry::AddPartitions {
            topic: Uuid::from_bytes([3; 16]),
            partitions: 5,
            room,
        },
        CatalogEntry::Delete(Uuid::from_bytes([3; 16])),
    ];
    for entry in entries {
        let text = entry.encode().unwrap();
        assert_eq!(CatalogEntry::decode(&text).unwrap(), entry);
        assert!(CatalogEntry::decode(&text.replace('3', "4")).is_err());
    }
    assert!(CatalogEntry::decode("").is_err());
}

#[test]
fn a_retention_change_leaves_alone_what_it_does_not_name() {
    let targets = |max_age_secs, max_bytes| TopicRetention {
        max_age_secs,
        max_bytes,
    };
    let change = |max_age_secs, max_bytes| RetentionChange {
        max_age_secs,
        max_bytes,
    };
    let now = targets(Some(60), None);
    for (asked, then) in [
        (change(None, None), now),
        (change(None, Some(5)), targets(Some(60), Some(5))),
        (change(Some(0), None), targets(None, None)),
        (change(Some(90), Some(0)), targets(Some(90), None)),
        (targets(None, Some(5)).into(), targets(None, Some(5))),
    ] {
        assert_eq!(asked.of(now), then, "{asked:?}");
    }
}

#[test]
fn the_catalog_topic_follows_from_the_cluster_and_keeps_its_own_name() {
    let (one, other) = (Uuid::from_bytes([1; 16]), Uuid::from_bytes([2; 16]));
    assert_eq!(catalog_topic_id(one), catalog_topic_id(one));
    assert_ne!(catalog_topic_id(one), catalog_topic_id(other));
    let catalog = RecordedTopic {
        id: catalog_topic_id(one),
        name: CATALOG_TOPIC.into(),
        partitions: 1,
        first_partitions: None,
        number: 0,
        partitioner_seed: 0,
        producer_idle_secs: 60,
        retention_revision: std::num::NonZeroU64::MIN,
        retention: TopicRetention::default(),
        deduplication: None,
        delay: None,
    };
    assert!(catalog.validate(1 << 20).is_ok());
    // No other name may start as the catalog's does.
    let hidden = RecordedTopic {
        name: "_hidden".into(),
        ..catalog
    };
    assert!(hidden.validate(1 << 20).is_err());
}
