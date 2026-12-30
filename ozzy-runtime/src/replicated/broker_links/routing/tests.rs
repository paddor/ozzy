use super::*;
use ozzy_proto::{PartitionIncarnation, append::Policy, directory};

fn topic(id: u8, count: u32, seed: u64) -> TopicMetadata {
    grouped(id, id, count, seed)
}

/// A topic whose groups are those of topic `groups`.
fn grouped(id: u8, groups: u8, count: u32, seed: u64) -> TopicMetadata {
    let node = NodeId::from_bytes([1; 16]);
    TopicMetadata::from_pages(
        [directory::TopicPage {
            id: TopicId::from_bytes([id; 16]),
            name: format!("topic{id}"),
            partitioner_seed: seed,
            total: count,
            policy: Policy::LocalDurable,
            max_delay_millis: None,
            brokers: vec![directory::BrokerEndpoint {
                node,
                peer: "inproc://broker".into(),
                reader_pub: "inproc://reader".into(),
                follower_pub: None,
            }],
            first: 0,
            partitions: (0..count)
                .map(|number| directory::TopicPartition {
                    number,
                    group: GroupId::from_bytes([groups * 16 + number as u8; 16]),
                    config_epoch: 1,
                    incarnation: PartitionIncarnation::from_bytes([id * 16 + number as u8; 16]),
                    members: vec![node],
                })
                .collect(),
        }],
        count as usize,
    )
    .unwrap()
}

#[test]
fn cached_idle_topics_share_identity_and_preserve_aggregate_partition_capacity() {
    let mut registry = Registry::new(4, 65536);
    let first = registry.topic(topic(1, 2, 7)).unwrap();
    assert!(Arc::ptr_eq(
        &first,
        &registry.topic(topic(1, 2, 7)).unwrap()
    ));
    assert!(matches!(
        registry.topic(topic(1, 2, 8)),
        Err(BrokerLinkError::Response)
    ));
    registry.topic(topic(2, 2, 7)).unwrap();
    assert!(matches!(
        registry.topic(topic(3, 1, 7)),
        Err(BrokerLinkError::Partitions { .. })
    ));
    assert_eq!(registry.partitions, 4);
    assert_eq!(registry.used, 40960);
    assert!(
        first
            .partitions
            .iter()
            .all(|partition| partition.interest.revision() == 0),
        "metadata lookup installed eager interests"
    );
}

#[test]
fn routing_byte_refusal_does_not_consume_another_topics_capacity() {
    let mut registry = Registry::new(4, 20479);
    assert!(matches!(
        registry.topic(topic(1, 2, 7)),
        Err(BrokerLinkError::Partitions {
            partitions: 2,
            maximum: 1,
        })
    ));
    assert_eq!((registry.used, registry.partitions), (0, 0));
    registry.topic(topic(2, 1, 7)).unwrap();
    assert_eq!((registry.used, registry.partitions), (18432, 1));
    assert!(Registry::new(4, 0).topic(topic(1, 1, 7)).is_err());
}

#[test]
fn a_topic_sharing_another_topics_group_is_refused() {
    let mut registry = Registry::new(4, 65536);
    let first = registry.topic(topic(1, 2, 7)).unwrap();
    assert!(matches!(
        registry.topic(grouped(2, 1, 1, 7)),
        Err(BrokerLinkError::Response)
    ));
    assert_eq!((registry.partitions, registry.groups.len()), (2, 2));
    assert!(
        registry
            .groups
            .values()
            .all(|state| Arc::ptr_eq(state, &first))
    );
}

#[test]
fn a_forgotten_topic_gives_back_its_room_and_its_groups() {
    let mut registry = Registry::new(4, 65536);
    let first = registry.topic(topic(1, 3, 7)).unwrap();
    assert!(matches!(
        registry.topic(topic(2, 2, 7)),
        Err(BrokerLinkError::Partitions { .. })
    ));
    let forgotten = registry.forget(TopicId::from_bytes([1; 16])).unwrap();
    assert!(Arc::ptr_eq(&forgotten, &first));
    assert_eq!((registry.used, registry.partitions), (0, 0));
    assert!(registry.groups.is_empty());
    assert!(registry.forget(TopicId::from_bytes([1; 16])).is_none());
    // The room serves other topics, the forgotten ID too.
    registry.topic(topic(2, 2, 7)).unwrap();
    let again = registry.topic(topic(1, 2, 7)).unwrap();
    assert!(!Arc::ptr_eq(&again, &first));
    assert_eq!(registry.partitions, 4);
}

#[test]
fn a_changed_route_wakes_the_waiters_of_its_partition_alone() {
    let mut registry = Registry::new(4, 1 << 20);
    let state = registry.topic(topic(1, 3, 1)).unwrap();
    let group = state.topic.groups().nth(1).unwrap();
    let broker = state.topic.brokers()[0].node;
    let generations = || -> Vec<u64> {
        let partitions = state.partitions.iter();
        partitions.map(|it| it.changed.generation()).collect()
    };

    state.publish_route(group, broker, LinkSessionId::from_bytes([1; 16]), None);

    assert_eq!(generations(), [0, 1, 0]);
    assert_eq!(state.changed.generation(), 1);
    // Nothing to forget, so nobody wakes.
    state.clear_rejection(group, broker);
    assert_eq!(generations(), [0, 1, 0]);
    assert_eq!(state.changed.generation(), 1);
}
