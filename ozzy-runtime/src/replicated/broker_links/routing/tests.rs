use super::*;
use ozzy_proto::{PartitionIncarnation, append::Policy, directory};

fn topic(id: u8, count: u32, seed: u64) -> TopicMetadata {
    grouped(id, id, count, seed)
}

/// Topic `id` with more partitions than the two it was created with.
fn grown(id: u8, count: u32) -> TopicMetadata {
    created(id, id, (count, 2), 7)
}

/// A topic whose groups are those of topic `groups`.
fn grouped(id: u8, groups: u8, count: u32, seed: u64) -> TopicMetadata {
    created(id, groups, (count, count), seed)
}

/// A topic with `count` partitions, the first `coordinators` from the start.
fn created(id: u8, groups: u8, (count, coordinators): (u32, u32), seed: u64) -> TopicMetadata {
    let node = NodeId::from_bytes([1; 16]);
    TopicMetadata::from_pages(
        [directory::TopicPage {
            id: TopicId::from_bytes([id; 16]),
            name: format!("topic{id}"),
            partitioner_seed: seed,
            total: count,
            coordinators,
            policy: Policy::LocalDurable,
            max_delay_millis: None,
            brokers: vec![directory::BrokerEndpoint {
                node,
                peer: "inproc://broker".into(),
                reader_pub: "inproc://reader".into(),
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

/// Whoever holds the routes of a topic finds the state that took the place of
/// theirs. It shares the partitions they know, and takes room for the others
/// alone.
#[test]
fn a_topic_with_more_partitions_replaces_the_one_known() {
    let mut registry = Registry::new(5, 1 << 20);
    let first = registry.topic(topic(1, 2, 7)).unwrap();
    assert!(first.grown().unwrap().is_none());
    registry.topic(topic(2, 1, 7)).unwrap();
    let used = registry.used;

    let second = registry.topic(grown(1, 3)).unwrap();
    let third = registry.topic(grown(1, 4)).unwrap();
    for state in [&first, &second] {
        let newest = state.grown().unwrap().unwrap();
        assert!(Arc::ptr_eq(&newest, &third) && newest.same_topic(state));
    }
    assert_eq!(first.changed.generation(), 2);
    assert_eq!((first.partitions.len(), third.partitions.len()), (2, 4));
    for (old, new) in first.partitions.iter().zip(&third.partitions) {
        assert!(Arc::ptr_eq(old, new));
    }
    assert_eq!(registry.partitions, 5);
    let added =
        TopicRoutes::reservation_bytes(4).unwrap() - TopicRoutes::reservation_bytes(2).unwrap();
    assert_eq!(registry.used, used + added);
    let groups = |state: &Arc<State>| {
        let states = registry.groups.values();
        states.filter(|held| Arc::ptr_eq(held, state)).count()
    };
    assert_eq!((groups(&first), groups(&third)), (0, 4));

    // A broker that is behind answered with fewer: nothing goes back.
    for behind in [topic(1, 2, 7), grown(1, 3)] {
        assert!(Arc::ptr_eq(&registry.topic(behind).unwrap(), &third));
    }
    // One that differs in anything else is no later state of this topic.
    for other in [grouped(1, 3, 5, 7), created(1, 1, (5, 2), 8)] {
        assert!(matches!(
            registry.topic(other),
            Err(BrokerLinkError::Response)
        ));
    }
    // Without room for the others, it stays as it was and says why.
    let full = |known: Result<_, _>| matches!(known, Err(BrokerLinkError::Partitions { .. }));
    assert!(full(registry.topic(grown(1, 5)).map(Some)));
    assert_eq!((registry.partitions, third.changed.generation()), (5, 3));
    assert!(full(third.grown()));
    assert!(Arc::ptr_eq(&first.grown().unwrap().unwrap(), &third));
    // Another topic may give its room back.
    registry.forget(TopicId::from_bytes([2; 16])).unwrap();
    let fourth = registry.topic(grown(1, 5)).unwrap();
    for state in [&first, &third] {
        assert!(Arc::ptr_eq(&state.grown().unwrap().unwrap(), &fourth));
    }
}

/// A topic may get more partitions while the ones before are looked up. That
/// lookup then has too few, and nobody tells of the others again.
#[test]
fn each_count_a_broker_tells_of_is_looked_up_once() {
    let mut registry = Registry::new(5, 1 << 20);
    let first = registry.topic(topic(1, 2, 7)).unwrap();
    let asked = |watched, partitions| {
        let behind = State::behind(watched, partitions);
        behind.map(|(state, partitions)| (state.partitions.len(), partitions))
    };
    assert_eq!(asked(&first, 2), None);
    assert_eq!(asked(&first, 3), Some((2, 3)));
    assert_eq!(asked(&first, 3), None);
    assert_eq!(asked(&first, 5), Some((2, 5)));
    assert_eq!(asked(&first, 4), None);
    // A watch goes on with the state it began with.
    registry.topic(grown(1, 3)).unwrap();
    assert_eq!(asked(&first, 3), None);
    assert_eq!(asked(&first, 4), Some((3, 4)));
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
