use super::*;
use ozzy_proto::{NodeId, append::Policy, directory::BrokerEndpoint};

fn page(first: u32, count: u32) -> directory::TopicPage {
    let node = NodeId::from_bytes([1; 16]);
    directory::TopicPage {
        id: TopicId::from_bytes([2; 16]),
        name: "orders".to_owned(),
        partitioner_seed: 3,
        total: 4,
        coordinators: 4,
        policy: Policy::LocalDurable,
        max_delay_millis: None,
        brokers: vec![BrokerEndpoint {
            node,
            peer: "inproc://peer".to_owned(),
            reader_pub: "inproc://readers".to_owned(),
        }],
        first,
        partitions: (first..first + count)
            .map(|number| directory::TopicPartition {
                number,
                group: GroupId::from_bytes([number as u8 + 1; 16]),
                config_epoch: 1,
                incarnation: PartitionIncarnation::from_bytes([number as u8 + 20; 16]),
                members: vec![node],
            })
            .collect(),
    }
}

#[test]
fn serves_arbitrary_ranges_and_shrinks_to_reply_limit() {
    let catalog = TopicCatalog::new([page(0, 2), page(2, 2)], 1, 4).unwrap();
    let request = directory::TopicRequest {
        name: "orders".to_owned(),
        first: 1,
        maximum: 4,
    };
    let first = catalog.page(&request, 4096).unwrap();
    assert_eq!(first.first, 1);
    assert_eq!(first.partitions.len(), 3);
    assert_eq!(first.total, 4);
    let last_request = directory::TopicRequest {
        first: 2,
        ..request
    };
    let last = catalog.page(&last_request, 4096).unwrap();
    assert_eq!(last.partitions.len(), 2);
    let shrunk = catalog
        .page(&last_request, catalog.largest_single_bytes())
        .unwrap();
    assert_eq!(shrunk.partitions.len(), 1);
    assert_eq!(
        catalog.page(&last_request, catalog.largest_single_bytes() - 1),
        Err(CatalogError::Size)
    );
}

#[test]
fn rejects_gaps_duplicate_groups_and_changed_topic_header() {
    assert!(matches!(
        TopicCatalog::new([page(0, 2), page(3, 1)], 1, 4),
        Err(CatalogError::Invalid)
    ));
    let mut duplicate = page(2, 2);
    duplicate.partitions[0].group = page(0, 2).partitions[0].group;
    assert!(matches!(
        TopicCatalog::new([page(0, 2), duplicate], 1, 4),
        Err(CatalogError::Invalid)
    ));
    let mut changed = page(2, 2);
    changed.partitioner_seed += 1;
    assert!(matches!(
        TopicCatalog::new([page(0, 2), changed], 1, 4),
        Err(CatalogError::Invalid)
    ));
}

/// A topic that gets more partitions is served with those it had until all the
/// new ones are present. It is not served with fewer once it loses one.
#[test]
fn a_growing_topic_is_served_with_what_it_had_until_all_is_there() {
    let part = |total: u32, first: u32, count: u32| directory::TopicPage {
        total,
        coordinators: 2,
        ..page(first, count)
    };
    let mut catalog = TopicCatalog::empty(1, 4).unwrap();
    let request = directory::TopicRequest {
        name: "orders".to_owned(),
        first: 0,
        maximum: 8,
    };
    let group = page(0, 1).partitions[0].group;
    assert_eq!(catalog.insert(&part(2, 0, 2)), Ok(false));
    assert_eq!(catalog.insert(&part(4, 3, 1)), Ok(false));
    assert_eq!(catalog.partitions(group), Some(2));
    let served = catalog.page(&request, 4096).unwrap();
    assert_eq!((served.total, served.partitions.len()), (2, 2));
    let beyond = directory::TopicRequest {
        first: 2,
        ..request.clone()
    };
    assert_eq!(catalog.page(&beyond, 4096), Err(CatalogError::Unknown));

    assert_eq!(catalog.insert(&part(4, 2, 1)), Ok(true));
    assert_eq!(catalog.partitions(group), Some(4));
    let served = catalog.page(&request, 4096).unwrap();
    assert_eq!((served.total, served.partitions.len()), (4, 4));

    assert!(catalog.remove(page(3, 1).partitions[0].group));
    assert_eq!(catalog.partitions(group), None);
    assert_eq!(catalog.page(&request, 4096), Err(CatalogError::Unknown));
    // A page with other coordinators is not of this topic.
    let other = directory::TopicPage {
        coordinators: 3,
        ..part(4, 3, 1)
    };
    assert_eq!(catalog.insert(&other), Err(CatalogError::Invalid));
}

/// Partitions join one page at a time in any order. The topic is served
/// once all are present, hidden when one leaves, and forgotten with its
/// last one. Bounds and identities hold across topics.
#[test]
fn partitions_join_and_leave_within_fixed_bounds() {
    let mut catalog = TopicCatalog::empty(1, 4).unwrap();
    let request = directory::TopicRequest {
        name: "orders".to_owned(),
        first: 0,
        maximum: 8,
    };
    for first in [3, 0, 2] {
        catalog.insert(&page(first, 1)).unwrap();
        assert_eq!(catalog.page(&request, 4096), Err(CatalogError::Unknown));
    }
    // A present partition, a changed header, and a reused group are refused.
    assert_eq!(catalog.insert(&page(2, 1)), Err(CatalogError::Invalid));
    let mut changed = page(1, 1);
    changed.partitioner_seed += 1;
    assert_eq!(catalog.insert(&changed), Err(CatalogError::Invalid));
    let mut reused = page(1, 1);
    reused.partitions[0].group = page(0, 1).partitions[0].group;
    assert_eq!(catalog.insert(&reused), Err(CatalogError::Invalid));
    let mut other = page(0, 1);
    other.name = "payments".to_owned();
    other.id = TopicId::from_bytes([9; 16]);
    (other.total, other.coordinators) = (1, 1);
    other.partitions[0].group = GroupId::from_bytes([90; 16]);
    other.partitions[0].incarnation = PartitionIncarnation::from_bytes([91; 16]);
    assert_eq!(catalog.insert(&other), Err(CatalogError::Full));
    catalog.insert(&page(1, 1)).unwrap();
    let served = catalog.page(&request, 4096).unwrap();
    assert_eq!(served.partitions, page(0, 4).partitions);
    assert_eq!(served.first, 0);

    let group = page(2, 1).partitions[0].group;
    assert!(catalog.remove(group));
    assert!(!catalog.remove(group));
    assert_eq!(catalog.page(&request, 4096), Err(CatalogError::Unknown));
    catalog.insert(&page(2, 1)).unwrap();
    assert_eq!(catalog.page(&request, 4096).unwrap().partitions.len(), 4);
    for partition in page(0, 4).partitions {
        assert!(catalog.remove(partition.group));
    }
    // The name, the topic ID, and every partition identity are free again.
    other.total = 4;
    other.id = page(0, 1).id;
    other.partitions = page(0, 1).partitions;
    catalog.insert(&other).unwrap();
    assert_eq!(catalog.insert(&page(1, 1)), Err(CatalogError::Invalid));
}
