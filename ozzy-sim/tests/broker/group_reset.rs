//! An operator moves a consumer group to other records.

use super::runtime_topic_groups::{member_links, work};
use super::*;
use ozzy_proto::{Offset, group::Start};
use ozzy_runtime::replicated::{BrokerLinkError, BrokerLinks};
use std::collections::BTreeMap;

/// The first offset that a new member of "workers" gets on each partition
/// with records left, of `count` records in all.
async fn starts(links: &BrokerLinks, count: usize) -> BTreeMap<u32, u64> {
    let mut reader = work(links, "orders", 0).await;
    let mut starts = BTreeMap::new();
    for _ in 0..count {
        let record = reader.next().await.unwrap().record;
        let first = starts
            .entry(record.partition)
            .or_insert(record.offset.get());
        *first = record.offset.get().min(*first);
    }
    // It processed none of them, so the group stays where it is.
    reader.close().await.unwrap();
    starts
}

/// Four records on each of the four partitions, all processed. The group goes
/// back to the first ones, to the end, and to an offset of one partition.
#[tokio::test(flavor = "current_thread")]
async fn a_group_without_members_goes_on_where_it_is_told() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = broker::Cluster::new(mode).await;
            for broker in &cluster.brokers {
                broker.ready().await.unwrap();
            }
            let checked = &cluster.configs[0].0;
            let mut writer = Client::open_with_runtime(checked, &cluster.runtime).await;
            let pending = writer.queue(0).await;
            let written = pending.len();
            writer.confirm(pending).await;
            writer.close().await;
            let links = member_links(&cluster).await;
            let reset = async |only, to| links.reset_group("orders", "workers", only, to).await;
            assert_eq!(reset(None, Start::Latest).await.unwrap(), None);

            let reader = work(&links, "orders", written).await;
            let refused = reset(None, Start::Earliest).await;
            assert!(
                matches!(refused, Err(BrokerLinkError::GroupMembers(1))),
                "{refused:?}"
            );
            reader.close().await.unwrap();

            let all = |offset| Some((0..4).map(|one| (one, Offset::new(offset))).collect());
            let end = written as u64 / 4;
            assert_eq!(reset(None, Start::Earliest).await.unwrap(), all(0));
            let first = (0..4).map(|one| (one, 0)).collect();
            assert_eq!(starts(&links, written).await, first);
            // Without a new member in between, twice in a row.
            assert_eq!(reset(None, Start::Earliest).await.unwrap(), all(0));
            assert_eq!(reset(None, Start::Latest).await.unwrap(), all(end));
            let last = Offset::new(end - 1);
            let one = reset(Some(2), Start::Offset(last)).await.unwrap();
            assert_eq!(one, Some(vec![(2, last)]));
            assert_eq!(starts(&links, 1).await, [(2, end - 1)].into());

            let past = reset(Some(2), Start::Offset(Offset::new(end + 1))).await;
            assert!(
                matches!(past, Err(BrokerLinkError::InitialPosition(_))),
                "{past:?}"
            );
            let unknown = reset(Some(4), Start::Latest).await;
            assert!(
                matches!(unknown, Err(BrokerLinkError::Partition(4))),
                "{unknown:?}"
            );
            links.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a group reset made no bounded progress");
}
